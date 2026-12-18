//! The key is global to a single scoped message attempt and actor. A key hit
//! is *not* sufficient: typed proof, failure provenance and actor type must
//! also agree. Original historical facts remain available even on collisions.
use crate::{
    requests::{binding_for, target_sid},
    BridgeStore, DeliveryBinding, NativeInsertionProof, ReceiptAccess, ReceiptRoute, StoredMessage,
};
use anyhow::{ensure, Result};
use oab_protocol::compat::{
    decisive_ack, is_resendable_failure, ChannelAck, ChannelDeliveryState as State, ChannelMessage,
    DELIVERY_UNKNOWN,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;
use uuid::Uuid;

pub(crate) fn ack_key(ack: &ChannelAck, expiry: bool) -> serde_json::Result<String> {
    let mut key = serde_json::to_string(&(
        &ack.conversation_id,
        &ack.message_id,
        ack.attempt_count.unwrap_or(1),
        &ack.state,
        &ack.actor_id,
    ))?;
    if expiry {
        key.push_str(":expiry");
    }
    Ok(key)
}

fn equivalent(
    raw: &str,
    ack: &ChannelAck,
    witness: Option<&NativeInsertionProof>,
    expiry: bool,
) -> Result<Option<ChannelAck>> {
    let value: Value = serde_json::from_str(raw)?;
    let stored_proof = value
        .get("_oabNativeInsertionV4")
        .or_else(|| value.get("_oabNativeInsertionV3"));
    if value
        .get("_oabExpiryV1")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        != expiry
        || stored_proof != witness.map(serde_json::to_value).transpose()?.as_ref()
    {
        return Ok(None);
    }
    let saved: ChannelAck = serde_json::from_value(value)?;
    // A new server timestamp after a lost HTTP response is not a new fact.
    // Also treat an explicit Unknown re-report as equivalent to a legacy
    // Failed(delivery_unknown:...) receipt with identical provenance.
    let state_matches = saved.state == ack.state
        || (saved.state == State::Failed
            && ack.state == State::Unknown
            && saved.refusal.is_none()
            && ack.refusal.is_none()
            && saved
                .detail
                .as_deref()
                .is_some_and(|d| d.starts_with(DELIVERY_UNKNOWN)))
        || (saved.state == State::Unknown
            && ack.state == State::Failed
            && saved.refusal.is_none()
            && ack.refusal.is_none()
            && ack
                .detail
                .as_deref()
                .is_some_and(|d| d.starts_with(DELIVERY_UNKNOWN)));
    let exact = saved.conversation_id == ack.conversation_id
        && saved.message_id == ack.message_id
        && saved.attempt_count.unwrap_or(1) == ack.attempt_count.unwrap_or(1)
        && saved.actor_id == ack.actor_id
        && saved.actor_type == ack.actor_type
        && state_matches
        && saved.detail == ack.detail
        && saved.refusal == ack.refusal;
    Ok(exact.then_some(saved))
}

fn scan_equivalent(
    conn: &Connection,
    ack: &ChannelAck,
    witness: Option<&NativeInsertionProof>,
    expiry: bool,
) -> Result<Option<ChannelAck>> {
    let mut stmt = conn.prepare_cached(
        "SELECT payload_json FROM channel_acks WHERE message_id=?1 AND conversation_id=?2
         AND coalesce(json_extract(payload_json,'$.attemptCount'),1)=?3
         AND json_extract(payload_json,'$.actorId')=?4 ORDER BY timestamp,rowid",
    )?;
    let mut rows = stmt.query(params![
        ack.message_id,
        ack.conversation_id,
        ack.attempt_count.unwrap_or(1),
        ack.actor_id
    ])?;
    while let Some(row) = rows.next()? {
        if let Some(saved) = equivalent(&row.get::<_, String>(0)?, ack, witness, expiry)? {
            return Ok(Some(saved));
        }
    }
    Ok(None)
}

enum Prior {
    New,
    Exact(ChannelAck),
    Conflict,
}

fn prior(
    conn: &Connection,
    ack: &ChannelAck,
    witness: Option<&NativeInsertionProof>,
    expiry: bool,
) -> Result<Prior> {
    let raw: Option<String> = conn.query_row(
        "SELECT a.payload_json FROM channel_ack_dedup d JOIN channel_acks a USING(ack_id) WHERE d.dedup_key=?1",
        [ack_key(ack,expiry)?],|row|row.get(0)).optional()?;
    if let Some(raw) = raw {
        if let Some(saved) = equivalent(&raw, ack, witness, expiry)? {
            return Ok(Prior::Exact(saved));
        }
        // Only a conflicting lookup needs the slower scan, bounded by this
        // message. Legacy databases could contain multiple facts for one key.
        if let Some(saved) = scan_equivalent(conn, ack, witness, expiry)? {
            return Ok(Prior::Exact(saved));
        }
        return Ok(Prior::Conflict);
    }
    if ack.state == State::Unknown
        && ack.refusal.is_none()
        && ack
            .detail
            .as_deref()
            .is_some_and(|d| d.starts_with(DELIVERY_UNKNOWN))
    {
        if let Some(saved) = scan_equivalent(conn, ack, witness, expiry)? {
            return Ok(Prior::Exact(saved));
        }
    }
    Ok(Prior::New)
}

fn append(
    tx: &Transaction<'_>,
    ack: &ChannelAck,
    witness: Option<&NativeInsertionProof>,
    expiry: bool,
) -> Result<(ChannelAck, bool)> {
    let mut value = serde_json::to_value(ack)?;
    if let Some(proof) = witness {
        value["_oabNativeInsertionV4"] = serde_json::to_value(proof)?;
    }
    if expiry {
        value["_oabExpiryV1"] = Value::Bool(true);
    }
    let id = Uuid::new_v4().to_string();
    tx.execute(
        "INSERT INTO channel_acks(ack_id,conversation_id,message_id,timestamp,payload_json) VALUES(?1,?2,?3,?4,?5)",
        params![id,ack.conversation_id,ack.message_id,ack.timestamp,serde_json::to_string(&value)?])?;
    tx.execute(
        "INSERT INTO channel_ack_dedup(dedup_key,ack_id,conversation_id) VALUES(?1,?2,?3)
         ON CONFLICT(dedup_key) DO NOTHING",
        params![ack_key(ack, expiry)?, id, ack.conversation_id],
    )?;
    Ok((ack.clone(), true))
}

pub(crate) fn insert_ack(tx: &Transaction<'_>, ack: &ChannelAck) -> Result<(ChannelAck, bool)> {
    insert_receipt(tx, ack, false)
}

pub(crate) fn insert_receipt(
    tx: &Transaction<'_>,
    ack: &ChannelAck,
    expiry: bool,
) -> Result<(ChannelAck, bool)> {
    ensure!(
        ack.state != State::NativeInserted,
        "Native insertion requires a scoped branch witness"
    );
    if let Prior::Exact(saved) = prior(tx, ack, None, expiry)? {
        return Ok((saved, false));
    }
    // Internal evidence (e.g. a later unknown after a proven refusal) must
    // not disappear just because it shares an older key. External receipt
    // writes take the strict path below and cannot append a conflicting key.
    append(tx, ack, None, expiry)
}

fn may_advance(tx: &Transaction<'_>, msg: &ChannelMessage, ack: &ChannelAck) -> Result<bool> {
    let facts = crate::message_status::receipt_rows(tx, msg)?;
    let actor_facts = facts
        .iter()
        .filter(|fact| msg.to_agent_id.is_some() || fact.actor_id == ack.actor_id);
    let decisive = decisive_ack(actor_facts, msg.attempt_count.unwrap_or(1));
    let next = &ack.state;
    Ok(match decisive.map(|a| &a.state) {
        Some(State::Answered) => *next == State::Answered,
        Some(State::DisplayedToClient) => {
            matches!(next, State::Answered | State::DisplayedToClient)
        }
        Some(State::NativeInserted) => matches!(next, State::Answered | State::DisplayedToClient),
        Some(State::Accepted) => {
            matches!(
                next,
                State::NativeInserted
                    | State::DisplayedToClient
                    | State::Answered
                    | State::Unknown
            ) || (*next == State::Failed && !is_resendable_failure(ack))
        }
        Some(State::Unknown) | Some(State::Failed) => matches!(
            next,
            State::NativeInserted | State::DisplayedToClient | State::Answered
        ),
        Some(State::DeliveredToBridge) => *next != State::Queued,
        _ => true,
    })
}

impl BridgeStore {
    /// Trusted bridge-local facts only. Network receipts must use a scoped method.
    pub fn add_ack(&self, ack: ChannelAck) -> Result<(ChannelAck, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let result = insert_ack(&tx, &ack)?;
            tx.commit()?;
            Ok(result)
        })
    }

    /// Only the actor authenticated by the Hub is allowed to present the
    /// immutable original binding. Validation, replay and commit are atomic.
    pub fn record_bound_ack(
        &self,
        expected: &ChannelMessage,
        ack: &ChannelAck,
        witness: Option<&NativeInsertionProof>,
        binding: &DeliveryBinding,
    ) -> Result<Option<(ChannelAck, bool)>> {
        self.commit_ack(expected, ack, witness, Some(binding), |_| {
            ReceiptAccess::Accept
        })
    }

    /// Legacy durable inbox and other unpinned client routes. They cannot
    /// race with a direct delivery and stand in for its proof-bearing client.
    pub fn record_routed_ack(
        &self,
        expected: &ChannelMessage,
        ack: &ChannelAck,
        access: impl Fn(Option<ReceiptRoute>) -> ReceiptAccess,
        committed: impl Fn(&ChannelAck),
    ) -> Result<Option<(ChannelAck, bool)>> {
        let result = self.commit_ack(expected, ack, None, None, access)?;
        if let Some((ref saved, true)) = result {
            committed(saved);
        }
        Ok(result)
    }

    fn commit_ack(
        &self,
        expected: &ChannelMessage,
        ack: &ChannelAck,
        witness: Option<&NativeInsertionProof>,
        binding: Option<&DeliveryBinding>,
        access: impl Fn(Option<ReceiptRoute>) -> ReceiptAccess,
    ) -> Result<Option<(ChannelAck, bool)>> {
        if (ack.state == State::NativeInserted) != witness.is_some()
            || witness.is_some_and(|proof| !proof.valid())
            || ack.refusal.is_some() && !is_resendable_failure(ack)
            || ack.actor_id.is_empty()
            || ack.actor_type.is_empty()
        {
            return Ok(None);
        }
        self.with_conn(|conn| {
            let tx=Transaction::new_unchecked(conn,TransactionBehavior::Immediate)?;
            let raw:Option<String> = tx.query_row(
                "SELECT payload_json FROM channel_messages WHERE message_id=?1 AND conversation_id=?2",
                params![ack.message_id,ack.conversation_id],|r|r.get(0)).optional()?;
            let Some(raw) = raw else {return Ok(None)};
            let stored:StoredMessage<ChannelMessage>=serde_json::from_str(&raw)?;
            let current=&stored.message;
            let attempt = current.attempt_count.unwrap_or(1);
            if current.message_id != expected.message_id || current.message_id != ack.message_id
                || current.conversation_id != expected.conversation_id || current.conversation_id != ack.conversation_id
                || current.identity != expected.identity || current.to_agent_id != expected.to_agent_id
                || current.to_agent_id.as_ref().is_some_and(|to| to != &ack.actor_id)
                || attempt==0 || attempt != expected.attempt_count.unwrap_or(1)
                || attempt != ack.attempt_count.unwrap_or(1) {
                return Ok(None);
            }
            let route = match stored.admission {
                Some((n,route)) if n==attempt => Some(route),
                Some(_) => return Ok(None),
                None => None,
            };
            let access = access(route);
            if matches!(access, ReceiptAccess::Refuse) || binding_for(&tx,current)?.as_ref() != binding {
                return Ok(None);
            }
            if let Some(pin) = binding {
                if ack.actor_type != "client" || ack.attempt_count != Some(attempt)
                    || target_sid(current).is_some_and(|sid| sid != pin.session_id)
                    || witness.is_some_and(|p| p.native_session_id != pin.session_id) {
                    return Ok(None);
                }
            } else if witness.is_some() {
                return Ok(None);
            }
            match prior(&tx,ack,witness,false)? {
                Prior::Exact(saved)=>return Ok(Some((saved,false))),
                Prior::Conflict=>return Ok(None),
                Prior::New=>{}
            }
            if matches!(access,ReceiptAccess::ExistingOnly) || !may_advance(&tx,current,ack)? {
                return Ok(None);
            }
            let result=append(&tx,ack,witness,false)?;
            tx.commit()?;
            Ok(Some(result))
        })
    }
}
