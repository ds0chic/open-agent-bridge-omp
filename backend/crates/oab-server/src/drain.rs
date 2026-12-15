//! Managed-Hub admission. Keep the state check and permit acquisition under
//! one short lock so accepted work cannot fall through the drain boundary.
use oab_protocol::compat::{is_unknown_failure, ChannelAck, ChannelDeliveryState, ChannelMessage};
use std::{collections::HashMap, sync::{Arc, Mutex}, time::Duration};

use tokio::{sync::{watch, Notify}, time::{timeout_at, Instant}};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Starting,
    Ready,
    Draining,
    Closing,
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Work,
    Receipt,
    Socket,
}

// Bound both simultaneous and unresolved handoffs. A disconnect cannot prove
// what was injected, so do not time out individual entries or replay them.
const MAX_PENDING_NATIVE: usize = 1024;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct NativeReceipt {
    identity: String,
    conversation: String,
    message: String,
    recipient: String,
    attempt: u32,
}

impl NativeReceipt {
    pub(crate) fn for_message(msg: &ChannelMessage) -> Option<Self> {
        Some(Self {
            identity: msg.identity.as_deref().unwrap_or("global").into(),
            conversation: msg.conversation_id.clone(),
            message: msg.message_id.clone(),
            recipient: msg.to_agent_id.clone()?,
            attempt: msg.attempt_count?,
        })
    }
}

struct State {
    phase: Phase,
    work: usize,
    receipts: usize,
    sockets: usize,
    pending: HashMap<NativeReceipt, uuid::Uuid>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum NativeReservationError {
    Unavailable,
    AlreadyPending,
}

pub(crate) struct Drain {
    state: Mutex<State>,
    phase: watch::Sender<Phase>,
    changed: Notify,
}

pub(crate) struct Permit {
    owner: Arc<Drain>,
    kind: Kind,
}

impl Drain {
    fn with_phase(phase: Phase) -> Self {
        Self {
            state: Mutex::new(State { phase, work: 0, receipts: 0, sockets: 0, pending: HashMap::new() }),
            phase: watch::channel(phase).0,
            changed: Notify::new(),
        }
    }

    pub(crate) fn starting() -> Self {
        Self::with_phase(Phase::Starting)
    }

    pub(crate) fn activate(&self) {
        let mut state = self.state.lock().expect("drain mutex");
        if state.phase == Phase::Starting {
            state.phase = Phase::Ready;
            self.phase.send_replace(Phase::Ready);
        }
    }

    pub(crate) fn status(&self) -> &'static str {
        match *self.phase.borrow() {
            Phase::Starting => "starting",
            Phase::Ready => "ok",
            Phase::Draining | Phase::Closing => "draining",
        }
    }

    pub(crate) fn closing(&self) -> bool {
        *self.phase.borrow() == Phase::Closing
    }

    pub(crate) fn enter(self: &Arc<Self>, kind: Kind) -> Option<Permit> {
        let mut state = self.state.lock().expect("drain mutex");
        if matches!(state.phase, Phase::Starting | Phase::Closing)
            || (state.phase == Phase::Draining && !matches!(kind, Kind::Receipt))
        {
            return None;
        }
        match kind {
            Kind::Work => state.work += 1,
            Kind::Receipt => state.receipts += 1,
            Kind::Socket => state.sockets += 1,
        }
        Some(Permit { owner: self.clone(), kind })
    }

    /// An already admitted operation can hand work to a detached task, but
    /// must obtain the child permit before releasing its own.
    pub(crate) fn continuation(self: &Arc<Self>) -> Option<Permit> {
        let mut state = self.state.lock().expect("drain mutex");
        if matches!(state.phase, Phase::Starting | Phase::Closing) || (state.phase == Phase::Draining && state.work == 0) {
            return None;
        }
        state.work += 1;
        Some(Permit { owner: self.clone(), kind: Kind::Work })
    }

    pub(crate) fn reserve_native(&self, key: &NativeReceipt) -> Result<uuid::Uuid, NativeReservationError> {
        let mut state = self.state.lock().expect("drain mutex");
        if state.pending.contains_key(key) {
            return Err(NativeReservationError::AlreadyPending);
        }
        if !matches!(state.phase, Phase::Ready | Phase::Draining) || state.work == 0
            || state.pending.len() >= MAX_PENDING_NATIVE
        {
            return Err(NativeReservationError::Unavailable);
        }
        let proof = uuid::Uuid::new_v4();
        state.pending.insert(key.clone(), proof);
        Ok(proof)
    }

    /// Release only for a handoff which definitively did not enter a queue.
    pub(crate) fn reject_native(&self, key: &NativeReceipt) {
        if self.state.lock().expect("drain mutex").pending.remove(key).is_some() {
            self.changed.notify_waiters();
        }
    }

    /// An opaque proof travels only in the direct outbound WS frame to the
    /// exact reserved native route, not in message history or watcher events.
    pub(crate) fn owns_native(&self, msg: &ChannelMessage, proof: uuid::Uuid) -> bool {
        NativeReceipt::for_message(msg).is_some_and(|key| {
            self.state.lock().expect("drain mutex").pending.get(&key) == Some(&proof)
        })
    }

    /// Call strictly after persisting a terminal ACK from the approved route.
    pub(crate) fn persisted_native(&self, msg: &ChannelMessage, ack: &ChannelAck, proof: uuid::Uuid) {
        if msg.message_id != ack.message_id || msg.conversation_id != ack.conversation_id
            || msg.to_agent_id.as_deref() != Some(ack.actor_id.as_str())
            || msg.attempt_count != ack.attempt_count
            || !matches!(ack.state, ChannelDeliveryState::DisplayedToClient | ChannelDeliveryState::Failed)
            || is_unknown_failure(ack.detail.as_deref()) || !self.owns_native(msg, proof)
        {
            return;
        }
        if let Some(key) = NativeReceipt::for_message(msg) {
            self.reject_native(&key);
        }
    }

    pub(crate) async fn close_when_idle(&self, budget: Duration) -> bool {
        {
            let mut state = self.state.lock().expect("drain mutex");
            if state.phase != Phase::Ready {
                return false;
            }
            state.phase = Phase::Draining;
            self.phase.send_replace(Phase::Draining);
        }
        let deadline = Instant::now() + budget;
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().expect("drain mutex");
                if state.work == 0 && state.receipts == 0 && state.pending.is_empty() {
                    state.phase = Phase::Closing;
                    self.phase.send_replace(Phase::Closing);
                    return true;
                }
            }
            if timeout_at(deadline, changed).await.is_err() {
                let mut state = self.state.lock().expect("drain mutex");
                state.phase = Phase::Ready;
                self.phase.send_replace(Phase::Ready);
                return false;
            }
        }
    }

    pub(crate) async fn wait_for_sockets(&self, budget: Duration) -> bool {
        let deadline = Instant::now() + budget;
        loop {
            let changed = self.changed.notified();
            if self.state.lock().expect("drain mutex").sockets == 0 {
                return true;
            }
            if timeout_at(deadline, changed).await.is_err() {
                return false;
            }
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.owner.state.lock().expect("drain mutex");
        match self.kind {
            Kind::Work => state.work -= 1,
            Kind::Receipt => state.receipts -= 1,
            Kind::Socket => state.sockets -= 1,
        }
        self.owner.changed.notify_waiters();
    }
}

pub(crate) async fn closing_signal(drain: Option<&Arc<Drain>>) {
    if let Some(drain) = drain {
        let mut phase = drain.phase.subscribe();
        let _ = phase.wait_for(|p| *p == Phase::Closing).await;
    } else {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt_fixture() -> (ChannelMessage, ChannelAck) {
        let msg = serde_json::from_value::<ChannelMessage>(serde_json::json!({
            "messageId": "native-message",
            "conversationId": "native-conversation",
            "identity": "local-dev",
            "fromAgentId": "synthetic-sender",
            "toAgentId": "synthetic-recipient",
            "content": "ordinary collaboration",
            "createdAt": 1,
            "attemptCount": 2,
            "expectsResponse": false
        })).unwrap();
        let ack = ChannelAck {
            conversation_id: msg.conversation_id.clone(),
            message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::DisplayedToClient,
            actor_id: msg.to_agent_id.clone().unwrap(),
            actor_type: "client".into(),
            timestamp: 1,
            detail: None,
            attempt_count: msg.attempt_count,
        };
        (msg, ack)
    }

    #[tokio::test]
    async fn intermediate_and_wrong_attempt_keep_drain_open_until_matching_terminal() {
        let gate = Arc::new(Drain::starting());
        gate.activate();
        let (msg, mut ack) = receipt_fixture();
        let work = gate.enter(Kind::Work).unwrap();
        let key = NativeReceipt::for_message(&msg).unwrap();
        let proof = gate.reserve_native(&key).unwrap();
        assert_eq!(gate.reserve_native(&key), Err(NativeReservationError::AlreadyPending));
        drop(work);
        let mut phase = gate.phase.subscribe();
        let ctrl = gate.clone();
        let closer = tokio::spawn(async move { ctrl.close_when_idle(Duration::from_secs(2)).await });
        phase.wait_for(|p| *p == Phase::Draining).await.unwrap();
        ack.state = ChannelDeliveryState::DeliveredToBridge;
        gate.persisted_native(&msg, &ack, proof);
        ack.state = ChannelDeliveryState::DisplayedToClient;
        ack.attempt_count = Some(1);
        gate.persisted_native(&msg, &ack, proof);
        assert_eq!(gate.state.lock().unwrap().pending.len(), 1);
        let receipt_execution = gate.enter(Kind::Receipt).unwrap();
        ack.attempt_count = msg.attempt_count;
        gate.persisted_native(&msg, &ack, proof);
        assert_eq!(gate.status(), "draining");
        drop(receipt_execution);
        assert!(closer.await.unwrap());
    }

    #[tokio::test]
    async fn full_queue_is_rejected_but_disconnect_after_enqueue_stays_unresolved() {
        let gate = Arc::new(Drain::starting());
        gate.activate();
        let (msg, mut ack) = receipt_fixture();
        let work = gate.enter(Kind::Work).unwrap();
        let socket = gate.enter(Kind::Socket).unwrap();
        let key = NativeReceipt::for_message(&msg).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.try_send("existing event").unwrap();
        assert!(gate.reserve_native(&key).is_ok());
        assert!(matches!(tx.try_send("delivery"), Err(tokio::sync::mpsc::error::TrySendError::Full(_))));
        gate.reject_native(&key);
        assert!(gate.state.lock().unwrap().pending.is_empty());

        let (tx, rx2) = tokio::sync::mpsc::channel(1);
        let proof = gate.reserve_native(&key).unwrap();
        tx.try_send("delivery").unwrap();
        drop(rx2);
        drop(rx);
        drop(socket);
        drop(work);

        ack.state = ChannelDeliveryState::Failed;
        ack.detail = Some("delivery_unknown: connector disconnected after handoff".into());
        gate.persisted_native(&msg, &ack, proof);
        assert!(!gate.close_when_idle(Duration::from_millis(1)).await);
        assert_eq!(gate.status(), "ok");
        assert_eq!(gate.state.lock().unwrap().pending.len(), 1);
    }


    #[test]
    fn prepared_instance_admits_no_work_until_activation() {
        let gate = Arc::new(Drain::starting());
        assert_eq!(gate.status(), "starting");
        assert!(gate.enter(Kind::Work).is_none());
        assert!(gate.enter(Kind::Receipt).is_none());
        assert!(gate.enter(Kind::Socket).is_none());
        gate.activate();
        assert!(gate.enter(Kind::Work).is_some());
    }

    #[tokio::test]
    async fn drain_counts_detached_work_and_receipts_and_seals_admission() {
        let gate = { let gate = Arc::new(Drain::starting()); gate.activate(); gate };
        let work = gate.enter(Kind::Work).unwrap();
        let socket = gate.enter(Kind::Socket).unwrap();
        let mut phase = gate.phase.subscribe();
        let ctrl = gate.clone();
        let drain = tokio::spawn(async move { ctrl.close_when_idle(Duration::from_secs(2)).await });
        phase.wait_for(|p| *p == Phase::Draining).await.unwrap();
        assert!(gate.enter(Kind::Work).is_none());
        let receipt = gate.enter(Kind::Receipt).unwrap();
        let finish = gate.continuation().unwrap();
        drop(work);
        drop(finish);
        assert!(!drain.is_finished());
        drop(receipt);
        assert!(drain.await.unwrap());
        assert!(gate.enter(Kind::Receipt).is_none());
        assert!(gate.enter(Kind::Socket).is_none());
        assert!(!gate.wait_for_sockets(Duration::from_millis(1)).await);
        drop(socket);
        assert!(gate.wait_for_sockets(Duration::from_millis(20)).await);
    }

    #[tokio::test]
    async fn deadline_reopens_admission_without_stopping_active_work() {
        let gate = { let gate = Arc::new(Drain::starting()); gate.activate(); gate };
        let work = gate.enter(Kind::Work).unwrap();
        assert!(!gate.close_when_idle(Duration::from_millis(1)).await);
        assert_eq!(gate.status(), "ok");
        assert!(gate.enter(Kind::Work).is_some());
        drop(work);
    }
}
