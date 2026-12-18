//! Admission counts server work, not open sockets or outstanding external turns.
//! A permit passed to a DB or other detached worker lives until that worker ends.
use std::{
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{timeout_at, Instant},
};

const STARTING: u8 = 0;
const READY: u8 = 1;
const DRAINING: u8 = 2;
const CLOSING: u8 = 3;

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Work,
    Receipt,
    Socket,
}

pub(crate) struct Drain {
    // Every transition and admission is serialized with the same short lock.
    // Health reads only this atomic. No database or network calls under work.
    phase: AtomicU8,
    // Only startup publication and its cancellation contend here. A slow
    // runtime-file sync must not hold the work/admission lock.
    startup: Mutex<()>,
    work: Mutex<usize>,
    changed: Notify,
    drain_started: Notify,
}

pub(crate) struct Permit(Option<Arc<Drain>>);

/// A timeout, cancellation or failed backup drops the provisional seal. No
/// admission is possible during the final backup, even at zero pending work.
pub(crate) struct Seal<'a> {
    gate: &'a Drain,
    committed: bool,
}

impl Seal<'_> {
    pub(crate) fn commit(mut self) {
        let _guard = self.gate.work.lock().expect("drain work");
        self.gate.phase.store(CLOSING, Ordering::Release);
        self.committed = true;
        self.gate.changed.notify_waiters();
    }
}

impl Drop for Seal<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _guard = self.gate.work.lock().expect("drain work");
            self.gate.phase.store(READY, Ordering::Release);
            self.gate.changed.notify_waiters();
        }
    }
}

impl Drain {
    pub(crate) fn starting() -> Self {
        Self {
            phase: AtomicU8::new(STARTING),
            startup: Mutex::new(()),
            work: Mutex::new(0),
            changed: Notify::new(),
            drain_started: Notify::new(),
        }
    }
    pub(crate) fn activate_with<E>(
        &self,
        publish: impl FnOnce() -> Result<(), E>,
    ) -> Result<bool, E> {
        let _startup = self.startup.lock().expect("startup");
        if self.phase.load(Ordering::Acquire) != STARTING {
            return Ok(false);
        }
        publish()?;
        let _guard = self.work.lock().expect("drain work");
        self.phase.store(READY, Ordering::Release);
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn activate(&self) -> bool {
        self.activate_with(|| Ok::<_, std::convert::Infallible>(()))
            .unwrap()
    }

    pub(crate) fn cancel_starting(&self) -> bool {
        let _startup = self.startup.lock().expect("startup");
        let _guard = self.work.lock().expect("drain work");
        if self
            .phase
            .compare_exchange(STARTING, CLOSING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        self.changed.notify_waiters();
        true
    }

    pub(crate) fn status(&self) -> &'static str {
        match self.phase.load(Ordering::Acquire) {
            STARTING => "starting",
            READY => "ok",
            _ => "draining",
        }
    }
    pub(crate) fn closing(&self) -> bool {
        self.phase.load(Ordering::Acquire) == CLOSING
    }

    pub(crate) fn enter(self: &Arc<Self>, kind: Kind) -> Option<Permit> {
        let mut work = self.work.lock().expect("drain work");
        if self.phase.load(Ordering::Acquire) != READY {
            return None;
        }
        if matches!(kind, Kind::Socket) {
            return Some(Permit(None));
        }
        *work += 1;
        Some(Permit(Some(Arc::clone(self))))
    }

    // Obtain before relinquishing the parent's work permit. This is not a
    // separate admission path for new requests, WS frames or scheduled jobs.
    pub(crate) fn continuation(self: &Arc<Self>) -> Option<Permit> {
        let mut work = self.work.lock().expect("drain work");
        match self.phase.load(Ordering::Acquire) {
            READY => {}
            DRAINING if *work != 0 => {}
            _ => return None,
        }
        *work += 1;
        Some(Permit(Some(Arc::clone(self))))
    }

    pub(crate) async fn seal(&self, budget: Duration) -> Option<Seal<'_>> {
        {
            let _guard = self.work.lock().expect("drain work");
            self.phase
                .compare_exchange(READY, DRAINING, Ordering::AcqRel, Ordering::Acquire)
                .ok()?;
        }
        let seal = Seal {
            gate: self,
            committed: false,
        };
        let deadline = Instant::now() + budget;
        self.drain_started.notify_waiters();
        loop {
            // Register before checking the predicate; notify_waiters also
            // covers already-created futures in the pinned Tokio release.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if *self.work.lock().expect("drain work") == 0 {
                return Some(seal);
            }
            if timeout_at(deadline, changed).await.is_err() {
                let idle = *self.work.lock().expect("drain work") == 0;
                return idle.then_some(seal);
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn close_when_idle(&self, budget: Duration) -> bool {
        let Some(seal) = self.seal(budget).await else {
            return false;
        };
        seal.commit();
        true
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(gate) = &self.0 {
            let mut work = gate.work.lock().expect("drain work");
            *work -= 1;
            if *work == 0 && gate.phase.load(Ordering::Acquire) == DRAINING {
                drop(work);
                gate.changed.notify_waiters();
            }
        }
    }
}

/// Only for an optional external receipt wait, never for a write or a socket.
pub(crate) async fn draining_signal(drain: Option<&Arc<Drain>>) {
    let Some(gate) = drain else {
        return std::future::pending::<()>().await;
    };
    // Arm before reading the phase: the switch can race dispatch completion.
    let started = gate.drain_started.notified();
    tokio::pin!(started);
    started.as_mut().enable();
    if gate.phase.load(Ordering::Acquire) == READY {
        started.await;
    }
}

pub(crate) async fn closing_signal(drain: Option<&Arc<Drain>>) {
    let Some(gate) = drain else {
        return std::future::pending::<()>().await;
    };
    loop {
        let changed = gate.changed.notified();
        if gate.closing() {
            return;
        }
        changed.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ready() -> Arc<Drain> {
        let gate = Arc::new(Drain::starting());
        assert!(gate.enter(Kind::Work).is_none());
        assert!(gate.activate());
        assert!(!gate.activate());
        gate
    }
    #[tokio::test]
    async fn drain_waits_for_detached_writes_not_external_clients() {
        let gate = ready();
        let _socket = gate.enter(Kind::Socket).unwrap();
        let work = gate.enter(Kind::Work).unwrap();
        let g = Arc::clone(&gate);
        let finish = tokio::spawn(async move { g.close_when_idle(Duration::from_secs(1)).await });
        while gate.status() == "ok" {
            tokio::task::yield_now().await;
        }
        assert!(gate.enter(Kind::Work).is_none());
        assert!(gate.enter(Kind::Receipt).is_none());
        assert!(gate.seal(Duration::ZERO).await.is_none());
        let write = gate.continuation().unwrap();
        drop(work);
        assert!(!finish.is_finished());
        drop(write);
        assert!(finish.await.unwrap());
        assert!(gate.continuation().is_none());
        closing_signal(Some(&gate)).await;
    }
    #[tokio::test]
    async fn timeout_backup_failure_and_cancellation_reopen_admission() {
        let gate = ready();
        let work = gate.enter(Kind::Work).unwrap();
        assert!(!gate.close_when_idle(Duration::from_millis(1)).await);
        assert_eq!(gate.status(), "ok");
        let g = Arc::clone(&gate);
        let finish = tokio::spawn(async move { g.close_when_idle(Duration::from_secs(1)).await });
        while gate.status() == "ok" {
            tokio::task::yield_now().await;
        }
        finish.abort();
        let _ = finish.await;
        assert_eq!(gate.status(), "ok");
        drop(work);
        let provisional = gate.seal(Duration::ZERO).await.unwrap();
        assert!(gate.enter(Kind::Work).is_none());
        assert!(gate.continuation().is_none());
        drop(provisional);
        assert_eq!(gate.status(), "ok");
        assert!(gate.close_when_idle(Duration::ZERO).await);
        gate.activate();
        assert!(gate.closing());
    }
}
