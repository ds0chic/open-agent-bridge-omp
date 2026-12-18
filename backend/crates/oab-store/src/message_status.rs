use crate::{payloads, BridgeStore};
use anyhow::{Context, Result};
use oab_protocol::compat::{
    decisive_ack, is_resendable_failure, is_unknown_failure, ChannelAck,
    ChannelConversationSnapshot, ChannelDeliveryState, ChannelMessage, MessageAckSummary,
    MessageStatusView,
};
use rusqlite::{params, OptionalExtension};

/// All attempts of a single message, in the same order as the full conversation.
#[derive(Debug)]
pub struct MessageReceipts {
    pub message: ChannelMessage,
    pub acknowledgements: Vec<ChannelAck>,
}

impl MessageReceipts {
    pub fn status(&self, live: bool, reason: Option<&str>) -> MessageStatusView {
        compute_message_status(&self.acknowledgements, &self.message, Some(live), reason)
    }
}

pub(crate) fn receipt_rows(
    conn: &rusqlite::Connection,
    msg: &ChannelMessage,
) -> Result<Vec<ChannelAck>> {
    payloads(
        conn,
        "SELECT ack_id,payload_json FROM oab_receipt_source
         WHERE message_id=?1 AND conversation_id=?2 ORDER BY timestamp,seq",
        params![msg.message_id, msg.conversation_id],
    )
}

impl BridgeStore {
    /// Status and resend also work for archived conversations. Keep the existing
    /// head-identity scope and read both rows and receipts from one SQLite snapshot.
    pub fn message_receipts(
        &self,
        conversation_id: &str,
        message_id: &str,
        scope: Option<&str>,
    ) -> Result<Option<MessageReceipts>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let raw: Option<String> = tx.prepare_cached(
                "SELECT m.payload_json FROM channel_messages m JOIN channel_heads h USING(conversation_id)
                 WHERE m.message_id=?1 AND m.conversation_id=?2 AND (?3 IS NULL OR h.identity=?3)"
            )?.query_row(params![message_id, conversation_id, scope], |row| row.get(0)).optional()?;
            let Some(raw) = raw else { return Ok(None) };
            let message: ChannelMessage = serde_json::from_str(&raw)
                .with_context(|| format!("Invalid payload in row {message_id}"))?;
            if message.message_id != message_id || message.conversation_id != conversation_id
                || scope.is_some_and(|id| message.identity.as_deref().unwrap_or("global") != id) {
                return Ok(None);
            }
            let acknowledgements = receipt_rows(&tx,&message)?;
            tx.commit()?;
            Ok(Some(MessageReceipts { message, acknowledgements }))
        })
    }
}

/// Compatibility entry point for callers that already hold the full thread.
pub fn classify_message_status(
    snapshot: &ChannelConversationSnapshot,
    message: &ChannelMessage,
    target_live: Option<bool>,
    target_reason: Option<&str>,
) -> MessageStatusView {
    compute_message_status(
        &snapshot.acknowledgements,
        message,
        target_live,
        target_reason,
    )
}

/// One effective state for details, inbox heads, retry decisions and the
/// panel. Expiry bookkeeping is excluded by oab_receipt_source at read time.
pub fn compute_message_status(
    receipts: &[ChannelAck],
    message: &ChannelMessage,
    target_live: Option<bool>,
    target_reason: Option<&str>,
) -> MessageStatusView {
    let acks: Vec<&ChannelAck> = receipts
        .iter()
        .filter(|a| {
            a.message_id == message.message_id && a.conversation_id == message.conversation_id
        })
        .collect();
    let attempt = message.attempt_count.unwrap_or(1);
    let delivered_earlier = acks.iter().any(|a| {
        matches!(
            a.state,
            ChannelDeliveryState::Answered | ChannelDeliveryState::DisplayedToClient
        )
    });

    let effective = decisive_ack(acks.iter().copied(), attempt);
    let state = match effective.map(|a| &a.state) {
        Some(ChannelDeliveryState::Answered) => "answered",
        Some(ChannelDeliveryState::DisplayedToClient) => "displayed",
        Some(ChannelDeliveryState::Accepted) => "accepted",
        Some(ChannelDeliveryState::DeliveredToBridge) => "dispatched",
        Some(ChannelDeliveryState::Queued) | None => "queued",
        Some(ChannelDeliveryState::NativeInserted) => "native_inserted",
        Some(ChannelDeliveryState::Unknown) => "unknown",
        Some(ChannelDeliveryState::Failed) if !effective.is_some_and(is_unknown_failure) => {
            "failed"
        }
        Some(ChannelDeliveryState::Failed) => "unknown",
    };

    let pre_native_failure = effective.is_some_and(is_resendable_failure);
    let resend_block_reason = if delivered_earlier {
        Some("Message was already delivered; re-injection is forbidden.".to_string())
    } else if state == "native_inserted" {
        Some("Native insertion was observed; re-injection is forbidden.".to_string())
    } else if state == "unknown" {
        Some("Delivery outcome is UNKNOWN; query again instead of resending.".to_string())
    } else if state == "failed" && !pre_native_failure {
        Some("Failure followed native acceptance; it is not resendable.".to_string())
    } else if !pre_native_failure {
        Some("No proof of pre-native refusal; do not inject again.".to_string())
    } else if message.to_agent_id.is_none() {
        Some("Broadcast message has no single target.".to_string())
    } else if target_live == Some(false) {
        Some(
            target_reason
                .unwrap_or("Original target is not live.")
                .to_string(),
        )
    } else {
        None
    };

    let resendable = state == "failed"
        && !delivered_earlier
        && pre_native_failure
        && message.to_agent_id.is_some()
        && target_live != Some(false);

    let target_session_id = message
        .meta
        .as_ref()
        .and_then(|m| m.get("targetSessionId"))
        .and_then(|v| v.as_str())
        .map(str::to_string);

    let ack_summaries = acks
        .iter()
        .rev()
        .take(5)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .map(|a| MessageAckSummary {
            state: a.state.clone(),
            actor_id: a.actor_id.clone(),
            detail: a.detail.clone(),
            timestamp: a.timestamp,
            attempt_count: a.attempt_count,
        })
        .collect();

    MessageStatusView {
        conversation_id: message.conversation_id.clone(),
        message_id: message.message_id.clone(),
        state: state.to_string(),
        last_ack_state: effective.map(|a| a.state.clone()),
        last_ack_detail: effective.and_then(|a| a.detail.clone()),
        last_ack_at: effective.map(|a| a.timestamp),
        from_agent_id: message.from_agent_id.clone(),
        to_agent_id: message.to_agent_id.clone(),
        target_session_id,
        attempt_count: attempt,
        created_at: message.created_at,
        expires_at: message.expires_at,
        content_preview: message.content.chars().take(200).collect(),
        delivered_earlier,
        target_live,
        resendable,
        resend_block_reason,
        acks: ack_summaries,
    }
}
