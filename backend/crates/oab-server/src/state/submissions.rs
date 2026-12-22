//! Keep transport credentials out of durable intent keys. A retry is
//! recognized before discovery or pending-question selection; SQLite makes
//! the final decision in the same transaction that creates the message.
use super::*;
use axum::http::HeaderMap;
use oab_protocol::compat::{short_id_of, valid_native_id};
use oab_protocol::mcp::HEADER_CLIENT_MESSAGE_ID;
use registry::SessionBinding;

type Error = (StatusCode, String);
type Outcome = Result<Submission, Error>;

pub(crate) fn client_key(
    headers: &HeaderMap,
    supplied: Option<&Value>,
) -> Result<Option<String>, StatusCode> {
    let mut values = headers.get_all(HEADER_CLIENT_MESSAGE_ID).iter();
    let header = values
        .next()
        .map(|h| h.to_str().map_err(|_| StatusCode::BAD_REQUEST))
        .transpose()?;
    let provided = supplied
        .map(|v| v.as_str().ok_or(StatusCode::BAD_REQUEST))
        .transpose()?;
    if values.next().is_some() || (header.is_some() && provided.is_some() && header != provided) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let value = header.or(provided);
    if value.is_some_and(|k| !valid_native_id(k)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(value.map(str::to_owned))
}

// The remote peer still sees the existing V2 message ID, not a new RPC or
// token. A lost response must not mint a second ID for an identical retry.
pub(super) fn peer_message_id(peer: &str, request: Option<&ClientRequest>) -> String {
    request
        .map_or_else(Uuid::new_v4, |r| {
            Uuid::new_v5(
                &Uuid::NAMESPACE_URL,
                json!([
                    "oab-v4/peer",
                    peer,
                    r.identity,
                    r.actor_id,
                    r.client_message_id
                ])
                .to_string()
                .as_bytes(),
            )
        })
        .to_string()
}

impl AppState {
    /// Scope is supplied by the current socket, not untrusted tool arguments.
    /// Anonymous legacy sessions cannot name a live modern principal.
    pub(crate) async fn bind_actor(
        &self,
        auth: Option<&(String, SessionBinding)>,
        actor: &mut Option<String>,
        identity: &mut Option<String>,
    ) -> Result<(), StatusCode> {
        let index = self.registry.read().await;
        if let Some((aid, principal)) = auth {
            if actor.as_ref().is_some_and(|s| s != aid)
                || identity.as_ref().is_some_and(|s| s != &principal.identity)
                || !(index.binding(aid) == Some(principal)
                    || (index.dsh_owner(aid, &principal.identity) == Some(principal.connection)
                        && index
                            .dsh_conns
                            .get(&principal.connection)
                            .is_some_and(|c| c.token == principal.token)))
            {
                return Err(StatusCode::FORBIDDEN);
            }
            *actor = Some(aid.clone());
            *identity = Some(principal.identity.clone());
        } else if let Some(aid) = actor {
            if index.bindings.contains_key(aid) || index.dsh_session_ws.contains_key(aid) {
                return Err(StatusCode::UNAUTHORIZED);
            }
        }
        if actor.as_deref().is_some_and(|s| !valid_native_id(s))
            || identity.as_deref().is_some_and(|s| !valid_native_id(s))
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(())
    }

    pub(super) async fn replayed(&self, msg: &ChannelMessage) -> Outcome {
        let mut receipt = self
            .stored_ack_for_attempt(msg)
            .await
            .map_err(internal_error)?;
        let peer = msg
            .to_agent_id
            .as_deref()
            .and_then(parse_peer_target)
            .map(|(peer, _)| peer);
        if let Some(peer) = peer {
            let self_pid = self.tailscale.self_peer_id().await;
            let needs_reconcile = receipt.as_ref().is_none_or(|ack| {
                ack.state == ChannelDeliveryState::Queued
                    || oab_protocol::compat::is_unknown_failure(ack)
            });
            if peer != "local" && self_pid.as_deref() != Some(peer) && needs_reconcile {
                let _ = self.reconcile_remote_peer_status(peer, msg).await;
                receipt = self
                    .stored_ack_for_attempt(msg)
                    .await
                    .map_err(internal_error)?;
            }
        }
        let state = receipt.map_or(ChannelDeliveryState::Queued, |r| r.state);
        Ok(Submission::direct(msg, peer, state))
    }

    pub(super) async fn broadcast_result(
        self: &Arc<Self>,
        saved: Vec<ChannelMessage>,
        created: Option<(Vec<Route>, Vec<Value>)>,
    ) -> Outcome {
        let (routes, skipped) = created.unzip();
        let mut failed = 0;
        let mut deliveries = Vec::with_capacity(saved.len());
        for (i, msg) in saved.into_iter().enumerate() {
            let state = match routes.as_ref().and_then(|r| r.get(i)) {
                Some(route) => self
                    .dispatch_checked(&msg, *route)
                    .await
                    .map_err(internal_error)?,
                None => self
                    .stored_ack_for_attempt(&msg)
                    .await
                    .map_err(internal_error)?
                    .map_or(ChannelDeliveryState::Queued, |a| a.state),
            };
            failed += usize::from(state == ChannelDeliveryState::Failed);
            let seed = msg
                .meta
                .as_ref()
                .and_then(|m| m.get("targetSessionId"))
                .and_then(Value::as_str)
                .or(msg.to_agent_id.as_deref())
                .unwrap_or("");
            deliveries.push(
                json!({"targetAgentId":msg.to_agent_id,"shortId":short_id_of(seed),"message":msg}),
            );
        }
        Ok(Submission::Broadcast {
            deliveries,
            failed,
            skipped,
        })
    }

    pub(crate) async fn replay_submission(
        self: &Arc<Self>,
        key: Option<&ClientRequest>,
        broadcast: bool,
    ) -> Result<Option<Submission>, Error> {
        let Some(key) = key.cloned() else {
            return Ok(None);
        };
        if broadcast {
            let messages = self
                .db(move |db| db.lookup_broadcast(&key))
                .await
                .map_err(store_write_error)?;
            if let Some(messages) = messages {
                return self
                    .broadcast_result(messages, None)
                    .await
                    .map(Some);
            }
        } else {
            let msg = self
                .db(move |db| db.lookup_request(&key))
                .await
                .map_err(store_write_error)?;
            if let Some(msg) = msg {
                return self.replayed(&msg).await.map(Some);
            }
        }
        Ok(None)
    }

    pub(crate) async fn submit_send_once(
        self: &Arc<Self>,
        req: SendRequest,
        key: Option<ClientRequest>,
    ) -> Outcome {
        self.submit_send_with_policy(req, key, false).await
    }

    pub(crate) async fn submit_send_with_policy(
        self: &Arc<Self>,
        req: SendRequest,
        key: Option<ClientRequest>,
        local_dsh_only: bool,
    ) -> Outcome {
        let broadcast = req.broadcast.unwrap_or(false);
        if let Some(result) = self.replay_submission(key.as_ref(), broadcast).await? {
            return Ok(result);
        }
        let result = self.submit_new_send(req, key.clone(), local_dsh_only).await;
        if matches!(
            result,
            Err((StatusCode::CONFLICT | StatusCode::NOT_FOUND, _))
        ) {
            if let Some(replay) = self.replay_submission(key.as_ref(), broadcast).await? {
                return Ok(replay);
            }
        }
        result
    }

    pub(crate) async fn submit_reply_once(
        self: &Arc<Self>,
        req: ReplyRequest,
        key: Option<ClientRequest>,
    ) -> Outcome {
        if let Some(result) = self.replay_submission(key.as_ref(), false).await? {
            return Ok(result);
        }
        let result = self.submit_new_reply(req, key.clone()).await;
        // Another handler may have committed the same key while we were
        // resolving the *now answered* pending question.
        if matches!(
            result,
            Err((StatusCode::CONFLICT | StatusCode::NOT_FOUND, _))
        ) {
            if let Some(replay) = self.replay_submission(key.as_ref(), false).await? {
                return Ok(replay);
            }
        }
        result
    }
}
