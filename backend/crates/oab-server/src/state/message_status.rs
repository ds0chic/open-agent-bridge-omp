use super::{internal_error, message_identity, AppState};
use axum::http::StatusCode;
use oab_protocol::api::{parse_peer_target, qualify_peer_target, PeerMessageStatusResponse};
use oab_protocol::compat::{ChannelAck, ChannelDeliveryState, ChannelMessage, MessageStatusView};
use oab_store::MessageReceipts;

impl AppState {
    pub async fn message_status_view(
        &self,
        conv_id: &str,
        msg_id: &str,
        scope: Option<&str>,
    ) -> Result<Option<MessageStatusView>, (StatusCode, String)> {
        let Some(receipts) = self
            .store
            .message_receipts(conv_id, msg_id, scope)
            .map_err(internal_error)?
        else {
            return Ok(None);
        };
        let msg = &receipts.message;
        if let Some((peer, _)) = msg.to_agent_id.as_deref().and_then(parse_peer_target) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer != "local"
                && self_pid.as_deref() != Some(peer)
                && receipts.status(true, None).state != "delivered"
            {
                if let Some(remote) = self
                    .tailscale
                    .fetch_peer_message_status(peer, conv_id, msg_id, message_identity(msg))
                    .await
                {
                    self.merge_peer_receipts(peer, &receipts, remote.acks)
                        .map_err(internal_error)?;
                    let refreshed = self
                        .store
                        .message_receipts(conv_id, msg_id, scope)
                        .map_err(internal_error)?;
                    return Ok(refreshed
                        .map(|r| r.status(remote.target_live, remote.target_reason.as_deref())));
                }
            }
        }
        let (live, reason) = self.message_target_liveness(msg).await;
        Ok(Some(receipts.status(live, reason.as_deref())))
    }

    fn merge_peer_receipts(
        &self,
        peer: &str,
        local: &MessageReceipts,
        updates: Vec<ChannelAck>,
    ) -> anyhow::Result<()> {
        let mut floor_ts = local.acknowledgements.last().map_or(0, |a| a.timestamp);
        for mut ack in updates.into_iter().take(32) {
            if ack.conversation_id != local.message.conversation_id
                || ack.message_id != local.message.message_id
                || ack.state == ChannelDeliveryState::Answered
            {
                continue;
            }
            match parse_peer_target(&ack.actor_id) {
                Some((p, _)) if p == peer => {}
                Some(_) => continue,
                None => ack.actor_id = qualify_peer_target(peer, &ack.actor_id),
            }
            floor_ts = ack.timestamp.max(floor_ts.saturating_add(1));
            ack.timestamp = floor_ts;
            self.record_and_broadcast_ack(ack)?;
        }
        Ok(())
    }

    pub async fn peer_scoped_message_status(
        &self,
        caller_peer_id: &str,
        conv_id: &str,
        msg_id: &str,
        identity: &str,
    ) -> Result<Option<PeerMessageStatusResponse>, (StatusCode, String)> {
        let Some(receipts) = self
            .store
            .message_receipts(conv_id, msg_id, Some(identity))
            .map_err(internal_error)?
        else {
            return Ok(None);
        };
        let msg = &receipts.message;
        let prefix = format!("{caller_peer_id}::");
        let is_participant = msg.from_agent_id.starts_with(&prefix)
            || msg
                .to_agent_id
                .as_deref()
                .is_some_and(|t| t.starts_with(&prefix));
        if !is_participant {
            return Ok(None);
        }
        let (live, reason) = self.message_target_liveness(msg).await;
        let classified = receipts.status(live, reason.as_deref());
        Ok(Some(PeerMessageStatusResponse {
            message_id: classified.message_id,
            conversation_id: classified.conversation_id,
            state: classified.state,
            attempt_count: classified.attempt_count,
            target_live: live,
            target_reason: reason,
            acks: receipts.acknowledgements,
        }))
    }

    pub(super) fn stored_ack_for_attempt(
        &self,
        msg: &ChannelMessage,
    ) -> anyhow::Result<Option<ChannelAck>> {
        let attempt = msg.attempt_count.unwrap_or(1);
        Ok(self
            .store
            .message_receipts(
                &msg.conversation_id,
                &msg.message_id,
                Some(message_identity(msg)),
            )?
            .and_then(|r| {
                r.acknowledgements
                    .into_iter()
                    .rfind(|ack| ack.attempt_count.unwrap_or(1) == attempt)
            }))
    }
}
