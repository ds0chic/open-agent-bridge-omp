//! The client supplies a stable *intent*, not an execution journal. A request
//! key and its actual message(s) are inserted by one IMMEDIATE transaction.
use crate::{
    controls::open_control, message_payload, receipts::insert_ack, BridgeStore,
    ConversationIdentityConflict, ReceiptRoute,
};
use anyhow::{ensure, Context, Result};
use oab_protocol::api::{parse_peer_target, ReplyRequest};
use oab_protocol::compat::{valid_native_id, ChannelAck, ChannelDeliveryState, ChannelMessage};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::fmt;

pub const CLIENT_REQUEST_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientRequest {
    pub identity: String,
    pub actor_id: String,
    pub client_message_id: String,
    /// Stable input arguments, including the operation, before target resolution.
    /// Do not include generated message IDs, timestamps or transport credentials.
    pub intent: serde_json::Value,
}

#[derive(Debug, Clone, Copy)]
pub struct RequestConflict;

impl fmt::Display for RequestConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Message or client request ID is already bound to a different intent")
    }
}
impl std::error::Error for RequestConflict {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryBinding {
    pub session_id: String,
    pub session_epoch: u64,
    pub delivery_token: String,
}

fn identity(msg: &ChannelMessage) -> &str {
    msg.identity.as_deref().unwrap_or("global")
}

fn check_owner(req: &ClientRequest, msg: &ChannelMessage) -> Result<()> {
    ensure!(
        identity(msg) == req.identity && msg.from_agent_id == req.actor_id,
        RequestConflict
    );
    Ok(())
}

impl ClientRequest {
    /// A bare REST reply keeps the panel's retry namespace even after the
    /// pending question disappears. Only a scoped inbound mesh question can
    /// supply its actual sender. Check before the peer write and again in SQL.
    pub fn check_peer_reply(
        &self,
        question: &ChannelMessage,
        reply: &ChannelMessage,
    ) -> Result<()> {
        if self.actor_id == reply.from_agent_id {
            return check_owner(self, reply);
        }
        ensure!(
            self.actor_id == "oab-panel" && self.intent["operation"] == "reply",
            RequestConflict
        );
        let input: ReplyRequest =
            serde_json::from_value(self.intent["request"].clone()).map_err(|_| RequestConflict)?;
        ensure!(
            input.from_agent_id.is_none()
                && input.identity.as_deref().unwrap_or("global") == self.identity
                && identity(reply) == self.identity
                && identity(question) == self.identity
                && question.expects_response != Some(false)
                && question.conversation_id == reply.conversation_id
                && reply.reply_to.as_ref() == Some(&question.message_id)
                && question.to_agent_id.as_ref() == Some(&reply.from_agent_id)
                && reply.to_agent_id.as_ref() == Some(&question.from_agent_id)
                && valid_native_id(&reply.from_agent_id)
                && !reply.from_agent_id.contains("::")
                && parse_peer_target(&question.from_agent_id)
                    .is_some_and(|(peer, _)| peer != "local")
                && input.message == reply.content
                && input
                    .conversation_id
                    .as_ref()
                    .is_none_or(|v| v == &question.conversation_id)
                && input
                    .reply_to
                    .as_ref()
                    .is_none_or(|v| v == &question.message_id)
                && input
                    .agent_id
                    .as_ref()
                    .is_none_or(|v| v == &question.from_agent_id),
            RequestConflict
        );
        Ok(())
    }
}

fn check_row_owner(
    conn: &Connection,
    req: &ClientRequest,
    kind: &str,
    msg: &ChannelMessage,
) -> Result<()> {
    if kind != "reply" || req.actor_id == msg.from_agent_id {
        return check_owner(req, msg);
    }
    let id = msg.reply_to.as_deref().ok_or(RequestConflict)?;
    let question = stored_message(conn, id)?.ok_or(RequestConflict)?;
    req.check_peer_reply(&question, msg)
}

fn intent_digest(req: &ClientRequest) -> Result<[u8; 32]> {
    // Do not duplicate message bodies, transport details or the tool call in
    // SQLite. Whitespace and JSON member insertion order are not meaningful.
    let mut stable = req.intent.clone();
    stable.sort_all_objects();
    Ok(Sha256::digest(serde_json::to_vec(&stable)?).into())
}

fn request_root(
    conn: &Connection,
    request: &ClientRequest,
    kind: Option<&str>,
) -> Result<Option<ChannelMessage>> {
    ensure!(
        valid_native_id(&request.client_message_id)
            && !request.identity.is_empty()
            && !request.actor_id.is_empty()
            && !request.intent.is_null(),
        "Invalid client request"
    );
    let row: Option<(Vec<u8>, String, Option<String>)> = conn
        .query_row(
            "SELECT r.intent, r.kind, m.payload_json FROM oab_client_requests r
         LEFT JOIN channel_messages m ON m.message_id=r.message_id
         WHERE r.identity=?1 AND r.actor_id=?2 AND r.client_message_id=?3",
            params![
                request.identity,
                request.actor_id,
                request.client_message_id
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((intent, actual, payload)) = row else {
        return Ok(None);
    };
    ensure!(
        kind.map_or(actual != "broadcast", |k| k == actual) && intent == intent_digest(request)?,
        RequestConflict
    );
    let msg: ChannelMessage = serde_json::from_str(&payload.context("Request lost its message")?)?;
    check_row_owner(conn, request, &actual, &msg)?;
    Ok(Some(msg))
}

fn bind_request(
    tx: &Transaction<'_>,
    req: &ClientRequest,
    kind: &str,
    msg: &ChannelMessage,
) -> Result<()> {
    check_row_owner(tx, req, kind, msg)?;
    tx.execute(
        "INSERT INTO oab_client_requests(identity,actor_id,client_message_id,intent,kind,message_id,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![req.identity, req.actor_id, req.client_message_id, intent_digest(req)?.as_slice(), kind, msg.message_id, crate::now_ms()],
    )?;
    Ok(())
}

fn stored_message(conn: &Connection, id: &str) -> Result<Option<ChannelMessage>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT payload_json FROM channel_messages WHERE message_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
}

fn insert_message(
    tx: &Transaction<'_>,
    msg: &ChannelMessage,
    route: Option<ReceiptRoute>,
    keyed: bool,
) -> Result<(ChannelMessage, bool)> {
    insert_message_with_pending_peer_reply(tx, msg, route, keyed, false)
}

fn insert_message_with_pending_peer_reply(
    tx: &Transaction<'_>,
    msg: &ChannelMessage,
    route: Option<ReceiptRoute>,
    keyed: bool,
    pending_peer_reply: bool,
) -> Result<(ChannelMessage, bool)> {
    let requested = identity(msg);
    let conflict = |existing: &str| ConversationIdentityConflict {
        conversation_id: msg.conversation_id.clone(),
        existing_identity: existing.into(),
        requested_identity: requested.into(),
    };
    if let Some(prior) = stored_message(tx, &msg.message_id)? {
        if prior.conversation_id != msg.conversation_id || identity(&prior) != requested {
            return Err(conflict(identity(&prior)).into());
        }
        // An unrelated fresh request must not silently adopt somebody else's
        // message ID. For legacy message-ID replays compare business input,
        // not the generated clock, the current attempt or its refreshed TTL.
        ensure!(
            !keyed
                && prior.from_agent_id == msg.from_agent_id
                && prior.to_agent_id == msg.to_agent_id
                && prior.content == msg.content
                && prior.reply_to == msg.reply_to
                && prior.kind == msg.kind
                && prior.expects_response == msg.expects_response
                && prior.requires_ack == msg.requires_ack
                && prior.task_id == msg.task_id
                && prior.meta == msg.meta,
            RequestConflict
        );
        return Ok((prior, false));
    }
    let owner: Option<String> = tx
        .query_row(
            "SELECT identity FROM channel_heads WHERE conversation_id=?1",
            [&msg.conversation_id],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(existing) = owner.filter(|owner| owner != requested) {
        return Err(conflict(&existing).into());
    }
    open_control(tx, &msg.conversation_id, requested)?;
    let mut payload = message_payload(msg, route)?;
    if pending_peer_reply {
        let mut value: serde_json::Value = serde_json::from_str(&payload)?;
        value["_oabPeerReplyPending"] = serde_json::Value::Bool(true);
        payload = serde_json::to_string(&value)?;
    }
    tx.execute(
        "INSERT INTO channel_messages (message_id, conversation_id, created_at, payload_json)
         VALUES (?1, ?2, ?3, ?4)",
        params![
            msg.message_id,
            msg.conversation_id,
            msg.created_at,
            payload
        ],
    )?;
    Ok((msg.clone(), true))
}

fn saved_answer(conn: &Connection, reply: &ChannelMessage) -> Result<ChannelAck> {
    let raw: String = conn
        .query_row(
            "SELECT payload_json FROM oab_receipt_source WHERE conversation_id=?1 AND message_id=?2
         AND json_extract(payload_json,'$.state')='answered'
         AND json_extract(payload_json,'$.actorId')=?3 ORDER BY timestamp,seq LIMIT 1",
            params![reply.conversation_id, reply.reply_to, reply.from_agent_id],
            |row| row.get(0),
        )
        .context("Committed reply has no corresponding answer acknowledgement")?;
    Ok(serde_json::from_str(&raw)?)
}

fn broadcast(conn: &Connection, req: &ClientRequest) -> Result<Option<Vec<ChannelMessage>>> {
    let Some(root) = request_root(conn, req, Some("broadcast"))? else {
        return Ok(None);
    };
    let mut rows = conn.prepare(
        "SELECT m.payload_json FROM oab_broadcast_rows r LEFT JOIN channel_messages m ON m.message_id=r.message_id
         WHERE root_id=?1 ORDER BY ordinal")?;
    let mut rows = rows.query([&root.message_id])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        let msg: ChannelMessage = serde_json::from_str(&row.get::<_, String>(0)?)?;
        check_owner(req, &msg)?;
        result.push(msg);
    }
    ensure!(
        result
            .first()
            .is_some_and(|m| m.message_id == root.message_id),
        "Incomplete broadcast request"
    );
    Ok(Some(result))
}

impl BridgeStore {
    /// Fast path before resolving an automatic reply/target. The committing
    /// transaction checks again, so concurrent first calls cannot dispatch twice.
    pub fn lookup_request(&self, req: &ClientRequest) -> Result<Option<ChannelMessage>> {
        self.with_conn(|conn| request_root(conn, req, None))
    }

    pub fn lookup_broadcast(&self, req: &ClientRequest) -> Result<Option<Vec<ChannelMessage>>> {
        self.with_conn(|conn| broadcast(conn, req))
    }

    /// Persist the original ordered fanout in full before dispatch, or none of
    /// it. A retry with the same request returns those same recipients, never
    /// newly connected sessions.
    pub fn create_broadcast_once(
        &self,
        messages: Vec<(ChannelMessage, ReceiptRoute)>,
        request: Option<&ClientRequest>,
    ) -> Result<(Vec<ChannelMessage>, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(req) = request {
                if let Some(saved) = broadcast(&tx, req)? {
                    return Ok((saved, false));
                }
            }
            let (root, _) = messages.first().context("Broadcast has no recipients")?;
            let mut recipients = std::collections::HashSet::new();
            let mut result = Vec::with_capacity(messages.len());
            for (i, (msg, route)) in messages.iter().enumerate() {
                let target = msg
                    .to_agent_id
                    .as_deref()
                    .context("Broadcast needs exact recipients")?;
                ensure!(
                    recipients.insert(target) && msg.content == root.content,
                    RequestConflict
                );
                let (saved, _) = insert_message(&tx, msg, Some(*route), true)?;
                if let Some(req) = request {
                    check_owner(req, msg)?;
                    tx.execute(
                        "INSERT INTO oab_broadcast_rows(root_id,ordinal,message_id) VALUES(?1,?2,?3)",
                        params![root.message_id, i as i64, saved.message_id],
                    )?;
                }
                result.push(saved);
            }
            if let Some(req) = request {
                bind_request(&tx, req, "broadcast", root)?;
            }
            tx.commit()?;
            Ok((result, true))
        })
    }

    pub fn create_message(&self, msg: ChannelMessage) -> Result<(ChannelMessage, bool)> {
        self.create_routed_message(msg, None)
    }

    pub fn create_routed_message(
        &self,
        msg: ChannelMessage,
        route: Option<ReceiptRoute>,
    ) -> Result<(ChannelMessage, bool)> {
        self.create_routed_message_once(msg, route, None)
    }

    pub fn create_routed_message_once(
        &self,
        msg: ChannelMessage,
        route: Option<ReceiptRoute>,
        request: Option<&ClientRequest>,
    ) -> Result<(ChannelMessage, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(req) = request {
                check_owner(req, &msg)?;
                if let Some(saved) = request_root(&tx, req, Some("send"))? {
                    ensure!(saved.content == msg.content, RequestConflict);
                    return Ok((saved, false));
                }
            }
            let result = insert_message(&tx, &msg, route, request.is_some())?;
            if let Some(req) = request {
                bind_request(&tx, req, "send", &msg)?;
            }
            tx.commit()?;
            Ok(result)
        })
    }

    pub fn create_reply(
        &self,
        msg: ChannelMessage,
        answered: ChannelAck,
    ) -> Result<(ChannelMessage, ChannelAck, bool)> {
        self.create_routed_reply(msg, answered, None)
    }

    pub fn create_routed_reply(
        &self,
        msg: ChannelMessage,
        answered: ChannelAck,
        route: Option<ReceiptRoute>,
    ) -> Result<(ChannelMessage, ChannelAck, bool)> {
        self.create_routed_reply_once(msg, answered, route, None)
    }

    /// The boolean indicates a *new message*, never the creation of a second
    /// answer fact. Dispatch only when true.
    pub fn create_routed_reply_once(
        &self,
        msg: ChannelMessage,
        answered: ChannelAck,
        route: Option<ReceiptRoute>,
        request: Option<&ClientRequest>,
    ) -> Result<(ChannelMessage, ChannelAck, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(req) = request {
                if route.is_some() {
                    check_owner(req, &msg)?;
                } else {
                    check_row_owner(&tx, req, "reply", &msg)?;
                }
                if let Some(saved) = request_root(&tx, req, Some("reply"))? {
                    ensure!(saved.content == msg.content, RequestConflict);
                    let ack = saved_answer(&tx, &saved)?;
                    return Ok((saved, ack, false));
                }
            }
            let (saved, created) = insert_message(&tx, &msg, route, request.is_some())?;
            if !created {
                let ack = saved_answer(&tx, &saved)?;
                return Ok((saved, ack, false));
            }
            let original = stored_message(&tx, &answered.message_id)?.ok_or(RequestConflict)?;
            ensure!(
                answered.state == ChannelDeliveryState::Answered
                    && answered.refusal.is_none()
                    && answered.actor_id == msg.from_agent_id
                    && answered.conversation_id == msg.conversation_id
                    && msg.reply_to.as_deref() == Some(answered.message_id.as_str())
                    && identity(&original) == identity(&msg)
                    && original.conversation_id == msg.conversation_id
                    && original.message_id != msg.message_id
                    && original.expects_response != Some(false)
                    && original.attempt_count.unwrap_or(1) == answered.attempt_count.unwrap_or(1),
                RequestConflict
            );
            let (ack, _) = insert_ack(&tx, &answered)?;
            if let Some(req) = request {
                bind_request(&tx, req, "reply", &msg)?;
            }
            tx.commit()?;
            Ok((saved, ack, true))
        })
    }

    /// Outbox-first cross-device reply: persists the reply message and binds the
    /// client request in one IMMEDIATE transaction WITHOUT inserting `Answered` ACK yet.
    pub fn create_pending_peer_reply_once(
        &self,
        msg: ChannelMessage,
        original_message_id: &str,
        original_attempt: Option<u32>,
        request: Option<&ClientRequest>,
    ) -> Result<(ChannelMessage, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(req) = request {
                check_row_owner(&tx, req, "reply", &msg)?;
                if let Some(saved) = request_root(&tx, req, Some("reply"))? {
                    ensure!(saved.content == msg.content, RequestConflict);
                    return Ok((saved, false));
                }
            }
            let (saved, created) =
                insert_message_with_pending_peer_reply(&tx, &msg, None, request.is_some(), true)?;
            if !created {
                return Ok((saved, false));
            }
            let original = stored_message(&tx, original_message_id)?.ok_or(RequestConflict)?;
            ensure!(
                msg.reply_to.as_deref() == Some(original_message_id)
                    && identity(&original) == identity(&msg)
                    && original.conversation_id == msg.conversation_id
                    && original.message_id != msg.message_id
                    && original.expects_response != Some(false)
                    && original.attempt_count.unwrap_or(1) == original_attempt.unwrap_or(1),
                RequestConflict
            );
            if let Some(req) = request {
                bind_request(&tx, req, "reply", &msg)?;
            }
            tx.commit()?;
            Ok((saved, true))
        })
    }

    /// Clear `_oabPeerReplyPending` once remote peer confirms receipt of the reply.
    pub fn confirm_peer_reply(&self, message_id: &str) -> Result<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE channel_messages SET payload_json=json_remove(payload_json,'$._oabPeerReplyPending')
                 WHERE message_id=?1 AND json_type(payload_json,'$._oabPeerReplyPending') IS 'true'",
                params![message_id],
            )?;
            Ok(())
        })
    }

    /// Pin a delivery *before* enqueueing the frame. Attempt identity and the
    /// original connection epoch are immutable. A duplicate pin is not a lease
    /// to enqueue a second frame.
    pub fn pin_delivery(&self, msg: &ChannelMessage, binding: &DeliveryBinding) -> Result<bool> {
        if binding.session_epoch == 0
            || !valid_native_id(&binding.session_id)
            || !valid_native_id(&binding.delivery_token)
        {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn,TransactionBehavior::Immediate)?;
            let Some(current) = current_target(&tx,msg)? else { return Ok(false) };
            if target_sid(&current).is_some_and(|sid| sid != binding.session_id) {
                return Ok(false);
            }
            // Neither an unbound receipt that won a race nor a prior refusal
            // grants permission for a first pin on an already settled attempt.
            let settled: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM channel_acks WHERE message_id=?1
                    AND conversation_id=?2 AND coalesce(json_extract(payload_json,'$.attemptCount'),1)=?3
                    AND json_extract(payload_json,'$.state') != 'queued')",
                params![msg.message_id, msg.conversation_id, msg.attempt_count.unwrap_or(1)],
                |r| r.get(0),
            )?;
            if settled { return Ok(false); }
            let inserted = tx.execute(
                "INSERT INTO oab_delivery_bindings(conversation_id,message_id,attempt,identity,actor_id,
                    session_id,session_epoch,delivery_token) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT DO NOTHING",
                params![msg.conversation_id,msg.message_id,msg.attempt_count.unwrap_or(1),identity(msg),
                    msg.to_agent_id,binding.session_id,binding.session_epoch.to_string(),binding.delivery_token],
            )?;
            tx.commit()?;
            Ok(inserted == 1)
        })
    }

    pub fn delivery_binding(&self, msg: &ChannelMessage) -> Result<Option<DeliveryBinding>> {
        self.with_conn(|conn| {
            if current_target(conn, msg)?.is_none() {
                return Ok(None);
            }
            binding_for(conn, msg)
        })
    }

    pub fn prune_expired_client_requests(&self, before_ms: i64) -> Result<usize> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let deleted = tx.execute(
                "DELETE FROM oab_client_requests
                 WHERE created_at < ?1
                   AND NOT EXISTS (
                       SELECT 1 FROM channel_pending p
                       WHERE p.message_id = oab_client_requests.message_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM oab_broadcast_rows b
                       JOIN channel_pending p ON p.message_id = b.message_id
                       WHERE b.root_id = oab_client_requests.message_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM channel_messages m
                       WHERE m.message_id = oab_client_requests.message_id
                         AND json_valid(m.payload_json)
                         AND json_type(m.payload_json, '$._oabPeerReplyPending') = 'true'
                   )",
                [before_ms],
            )?;
            tx.execute(
                "DELETE FROM oab_broadcast_rows
                 WHERE NOT EXISTS (
                     SELECT 1 FROM oab_client_requests r
                     WHERE r.message_id = oab_broadcast_rows.root_id
                 )",
                [],
            )?;
            tx.commit()?;
            Ok(deleted)
        })
    }
}

fn current_target(conn: &Connection, msg: &ChannelMessage) -> Result<Option<ChannelMessage>> {
    Ok(stored_message(conn, &msg.message_id)?.filter(|current| {
        current.conversation_id == msg.conversation_id
            && current.message_id == msg.message_id
            && current.to_agent_id.is_some()
            && current.to_agent_id == msg.to_agent_id
            && current.attempt_count.unwrap_or(1) > 0
            && current.attempt_count.unwrap_or(1) == msg.attempt_count.unwrap_or(1)
            && identity(current) == identity(msg)
    }))
}

pub(crate) fn target_sid(msg: &ChannelMessage) -> Option<&str> {
    msg.meta.as_ref()?.get("targetSessionId")?.as_str()
}

pub(crate) fn binding_for(
    conn: &Connection,
    msg: &ChannelMessage,
) -> Result<Option<DeliveryBinding>> {
    let row: Option<(String, String, String)> = conn
        .query_row(
            "SELECT session_id,session_epoch,delivery_token FROM oab_delivery_bindings
         WHERE conversation_id=?1 AND message_id=?2 AND attempt=?3 AND identity=?4 AND actor_id=?5",
            params![
                msg.conversation_id,
                msg.message_id,
                msg.attempt_count.unwrap_or(1),
                identity(msg),
                msg.to_agent_id
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    row.map(|(session_id, epoch, delivery_token)| {
        Ok(DeliveryBinding {
            session_id,
            session_epoch: epoch.parse()?,
            delivery_token,
        })
    })
    .transpose()
}
