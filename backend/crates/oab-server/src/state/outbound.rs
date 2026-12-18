//! The bounded WS queue is still Hub work, not evidence of delivery.
//! A canceled submitter detaches the receipt task; it cannot abandon its
//! permit, queued frame or SQLite outcome. We never await an external ACK.
use super::{AppState, ChannelAck, ChannelDeliveryState as State, ChannelMessage, RefusalProof};
use anyhow::Result;
use oab_protocol::compat::{DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE};
use std::{future::Future, sync::Arc};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

enum Outcome {
    NotWritten,
    Written,
    Unknown,
}

pub(crate) struct Outbound {
    text: String,
    completion: Option<oneshot::Sender<Outcome>>,
}

impl From<String> for Outbound {
    fn from(text: String) -> Self {
        Self {
            text,
            completion: None,
        }
    }
}

impl Drop for Outbound {
    fn drop(&mut self) {
        // Only an untouched frame may prove the writer never tried to send.
        if let Some(tx) = self.completion.take() {
            let _ = tx.send(Outcome::NotWritten);
        }
    }
}

impl Outbound {
    pub(crate) async fn write_with<F: Future<Output = bool>>(
        mut self,
        write: impl FnOnce(String) -> F,
    ) -> bool {
        // Once armed, even cancellation during write/flush is ambiguous. A
        // dropped sender below is decoded as Unknown, never as a refusal.
        let completion = self.completion.take();
        let ok = write(std::mem::take(&mut self.text)).await;
        if let Some(tx) = completion {
            let _ = tx.send(if ok {
                Outcome::Written
            } else {
                Outcome::Unknown
            });
        }
        ok
    }
}

#[derive(Clone, Copy)]
pub(super) enum Path {
    Bound,
    Dsh,
    LegacyNative,
    LegacyInbox,
}

impl AppState {
    // Called with the registry read guard: reserve the exact connection and
    // its original work continuation, then release the guard before waiting.
    pub(super) fn queue_delivery(
        self: &Arc<Self>,
        tx: &mpsc::Sender<Outbound>,
        text: String,
        msg: &ChannelMessage,
        path: Path,
    ) -> Option<JoinHandle<Result<State>>> {
        let slot = tx.try_reserve().ok()?;
        let permit = match self.drain.get() {
            Some(gate) => Some(gate.continuation()?),
            None => None,
        };
        let mut ack = ChannelAck {
            conversation_id: msg.conversation_id.clone(),
            message_id: msg.message_id.clone(),
            attempt_count: msg.attempt_count,
            actor_id: match path {
                Path::Dsh => "hub".into(),
                _ => msg.to_agent_id.clone()?,
            },
            actor_type: "bridge".into(),
            state: State::Failed,
            timestamp: 0,
            refusal: None,
            detail: None,
        };
        let (completion, result) = oneshot::channel();
        slot.send(Outbound {
            text,
            completion: Some(completion),
        });
        let state = Arc::clone(self);
        Some(tokio::spawn(async move {
            let _permit = permit;
            ack.detail = Some(match result.await.unwrap_or(Outcome::Unknown) {
                Outcome::Written => {
                    ack.state = State::DeliveredToBridge;
                    match path {
                        Path::Dsh => "routed to DSH WebSocket".into(),
                        Path::Bound => "Dispatched to session WebSocket".into(),
                        // Legacy clients write their own bridge receipt.
                        Path::LegacyInbox | Path::LegacyNative => return Ok(State::Queued),
                    }
                }
                // An independently readable inbox must not become retryable.
                Outcome::NotWritten if matches!(path, Path::LegacyInbox) => {
                    return Ok(State::Queued)
                }
                Outcome::NotWritten => {
                    ack.refusal = ack.attempt_count.map(RefusalProof::NotQueued);
                    format!("{PRE_NATIVE_FAILURE} WebSocket closed before writing the delivery")
                }
                Outcome::Unknown => {
                    ack.state = State::Unknown;
                    format!("{DELIVERY_UNKNOWN} WebSocket write not confirmed")
                }
            });
            ack.timestamp = oab_store::now_ms();
            let outcome = ack.state.clone();
            state.record_and_broadcast_ack(ack).await?;
            Ok(outcome)
        }))
    }
}
