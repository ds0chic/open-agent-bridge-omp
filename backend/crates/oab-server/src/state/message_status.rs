use super::{internal_error, message_identity, AppState};
use axum::http::StatusCode;
use oab_protocol::api::{parse_peer_target, qualify_peer_target, PeerMessageStatusResponse};
use oab_protocol::compat::{decisive_ack, ChannelAck, ChannelDeliveryState, ChannelMessage, MessageStatusView};
use oab_store::MessageReceipts;

impl AppState {
    pub async fn message_status_view(
        &self,
        conv_id: &str,
        msg_id: &str,
        scope: Option<&str>,
    ) -> Result<Option<MessageStatusView>, (StatusCode, String)> {
        let Some(receipts) = self.receipts(conv_id, msg_id, scope).await
            .map_err(internal_error)?
        else {
            return Ok(None);
        };
        let msg = &receipts.message;
        if let Some((peer, _)) = msg.to_agent_id.as_deref().and_then(parse_peer_target) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer != "local"
                && self_pid.as_deref() != Some(peer)
                && !matches!(receipts.status(true, None).state.as_str(), "displayed" | "answered")
            {
                if let Some(remote) = self
                    .tailscale
                    .fetch_peer_message_status(peer, conv_id, msg_id, message_identity(msg))
                    .await
                {
                    self.merge_peer_receipts(peer, &receipts, remote.acks).await
                        .map_err(internal_error)?;
                    let refreshed = self.receipts(conv_id, msg_id, scope).await
                        .map_err(internal_error)?;
                    return Ok(refreshed
                        .map(|r| r.status(remote.target_live, remote.target_reason.as_deref())));
                }
            }
        }
        let (live, reason) = self.message_target_liveness(msg).await;
        Ok(Some(receipts.status(live, reason.as_deref())))
    }

    pub(crate) async fn reconcile_remote_peer_status(
        &self,
        peer: &str,
        msg: &ChannelMessage,
    ) -> anyhow::Result<bool> {
        let Some(receipts) = self
            .receipts(&msg.conversation_id, &msg.message_id, Some(message_identity(msg)))
            .await?
        else {
            return Ok(false);
        };
        let Some(remote) = self
            .tailscale
            .fetch_peer_message_status(
                peer,
                &msg.conversation_id,
                &msg.message_id,
                message_identity(msg),
            )
            .await
        else {
            return Ok(false);
        };
        self.merge_peer_receipts(peer, &receipts, remote.acks.clone()).await?;
        if let Some(orig_id) = msg.reply_to.clone() {
            let confirmed = !remote.acks.is_empty()
                && !remote.acks.iter().all(|a| {
                    a.state == ChannelDeliveryState::Failed && !oab_protocol::compat::is_unknown_failure(a)
                });
            if confirmed {
                let mid = msg.message_id.clone();
                let _ = self.db(move |db| db.confirm_peer_reply(&mid)).await;
                let answered = ChannelAck {
                    refusal: None,
                    conversation_id: msg.conversation_id.clone(),
                    message_id: orig_id,
                    state: ChannelDeliveryState::Answered,
                    actor_id: msg.from_agent_id.clone(),
                    actor_type: "client".into(),
                    timestamp: oab_store::now_ms(),
                    detail: Some("replied across Tailscale".into()),
                    attempt_count: Some(1),
                };
                self.record_and_broadcast_ack(answered).await?;
            }
        }
        Ok(true)
    }

    async fn merge_peer_receipts(
        &self,
        peer: &str,
        local: &MessageReceipts,
        updates: Vec<ChannelAck>,
    ) -> anyhow::Result<()> {
        let mut floor_ts = local.acknowledgements.last().map_or(0, |a| a.timestamp);
        for mut ack in updates.into_iter().rev().take(32).rev() {
            // A proof from another Hub cannot authorize a local retry.
            ack.refusal = None;
            if ack.conversation_id != local.message.conversation_id
                || ack.message_id != local.message.message_id
                || matches!(ack.state, ChannelDeliveryState::Answered | ChannelDeliveryState::NativeInserted)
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
            self.record_and_broadcast_ack(ack).await?;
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
        let Some(receipts) = self.receipts(conv_id, msg_id, Some(identity)).await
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

    pub(crate) async fn stored_ack_for_attempt(
        &self,
        msg: &ChannelMessage,
    ) -> anyhow::Result<Option<ChannelAck>> {
        let attempt = msg.attempt_count.unwrap_or(1);
        Ok(self.receipts(
                &msg.conversation_id,
                &msg.message_id,
                Some(message_identity(msg)),
            ).await?
            .and_then(|r| decisive_ack(&r.acknowledgements, attempt).cloned()))
    }
}
