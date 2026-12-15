//! Managed-Hub admission. Keep the state check and permit acquisition under
//! one short lock so accepted work cannot fall through the drain boundary.
use std::{sync::{Arc, Mutex}, time::Duration};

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

struct State {
    phase: Phase,
    work: usize,
    receipts: usize,
    sockets: usize,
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
            state: Mutex::new(State { phase, work: 0, receipts: 0, sockets: 0 }),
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
                if state.work == 0 && state.receipts == 0 {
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
