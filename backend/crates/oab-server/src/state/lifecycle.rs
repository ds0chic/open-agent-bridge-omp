//! A lease is independent of the active routing state. The activity table only
//! supplies a clock for a currently registered session; it is never enumerated.
use super::*;
use oab_protocol::api::{SessionLifecycle, WakeRequest, WakeResponse};

const SLEEP_MS: i64 = 180 * 60 * 1000;
const DEEP_SLEEP_MS: i64 = 7 * 24 * 60 * 60 * 1000;

fn project(last_activity_at: i64, now: i64, floor: i64) -> SessionLifecycle {
    let state = match now.saturating_sub(last_activity_at).max(floor) {
        DEEP_SLEEP_MS.. => LifecycleState::DeepSleep,
        SLEEP_MS.. => LifecycleState::Sleeping,
        _ => LifecycleState::Active,
    };
    SessionLifecycle {
        state,
        last_activity_at,
        wakeable: state != LifecycleState::Active,
    }
}

fn threshold(state: LifecycleState) -> i64 {
    match state {
        LifecycleState::Active => 0,
        LifecycleState::Sleeping => SLEEP_MS,
        LifecycleState::DeepSleep => DEEP_SLEEP_MS,
    }
}

pub(super) fn asleep(entry: &RegistryEntry) -> bool {
    entry
        .lifecycle
        .is_some_and(|l| l.state != LifecycleState::Active)
}

fn next_tier(entry: &RegistryEntry, now: i64) -> Option<SessionLifecycle> {
    let current = entry.lifecycle?;
    let next = project(current.last_activity_at, now, threshold(current.state));
    (current.state != next.state).then_some(next)
}

fn key(reg: &AgentRegistration) -> Option<(&str, &str, &str)> {
    let s = reg.session.as_ref()?;
    (reg.entry_type.as_deref() == Some("client")
        && reg.session_status.as_deref() != Some("unbound")
        && !s.client.trim().is_empty()
        && !s.id.trim().is_empty())
    .then_some((
        reg.identity.as_deref().unwrap_or("global"),
        &s.client,
        &s.id,
    ))
}

impl AppState {
    fn activity_now(&self) -> i64 {
        #[cfg(test)]
        {
            let clock = self
                .test_activity_clock
                .load(std::sync::atomic::Ordering::Relaxed);
            if clock != 0 {
                return clock;
            }
        }
        now_ms()
    }

    pub(super) fn initial_lifecycle(
        &self,
        reg: &AgentRegistration,
    ) -> anyhow::Result<Option<SessionLifecycle>> {
        let Some((identity, client, sid)) = key(reg) else {
            return Ok(None);
        };
        let now = self.activity_now();
        let (last, floor) = self.store.session_clock(identity, client, sid, now)?;
        let state = project(last, now, floor);
        if threshold(state.state) > floor {
            self.store
                .mark_dormant(identity, client, sid, threshold(state.state))?;
        }
        Ok(Some(state))
    }

    /// Every observing path latches a transition, including reads just before a
    /// wall-clock rollback. A healthy check or a reconnect cannot clear it.
    fn observe(&self, entry: &mut RegistryEntry, now: i64) {
        let Some(next) = next_tier(entry, now) else {
            return;
        };
        let Some((ns, client, sid)) = key(&entry.registration) else {
            return;
        };
        if let Err(e) = self
            .store
            .mark_dormant(ns, client, sid, threshold(next.state))
        {
            // Never let a write failure reopen the in-memory route.
            tracing::error!("unable to persist session dormancy: {e}");
        }
        entry.lifecycle = Some(next);
        self.publish(ns, Some(vec![]), "session.lifecycle", Value::Null);
    }

    /// Snapshot readers stay shared unless a new threshold is crossed.
    pub(super) async fn observed_agents(
        &self,
    ) -> tokio::sync::RwLockReadGuard<'_, HashMap<String, RegistryEntry>> {
        let read = self.agents.read().await;
        let now = self.activity_now();
        if !read.values().any(|entry| next_tier(entry, now).is_some()) {
            return read;
        }
        drop(read);
        let mut entries = self.agents.write().await;
        for entry in entries.values_mut() {
            self.observe(entry, now);
        }
        tokio::sync::RwLockWriteGuard::downgrade(entries)
    }

    /// The sweep also invalidates stale physical leases. Do not use the
    /// synthetic lifecycle clock for actual transport heartbeats.
    pub(crate) async fn lifecycle_invalidations(&self) {
        let mut agents = self.agents.write().await;
        let now = self.activity_now();
        let heartbeat_now = now_ms();
        for entry in agents.values_mut() {
            self.observe(entry, now);
            let reg = &entry.registration;
            if entry.lifecycle.is_some()
                && entry.healthy
                && reg.url != "dsh://ws"
                && reg.url != SURROGATE_URL
                && heartbeat_now.saturating_sub(entry.last_heartbeat) > 60_000
            {
                entry.healthy = false;
                self.publish(
                    reg.identity.as_deref().unwrap_or("global"),
                    Some(vec![]),
                    "session.lifecycle",
                    Value::Null,
                );
            }
        }
    }

    pub(super) async fn sleep_error(&self, aid: &str, identity: &str) -> Option<String> {
        let mut agents = self.agents.write().await;
        let entry = agents.get_mut(aid)?;
        if entry.registration.identity.as_deref().unwrap_or("global") != identity {
            return None;
        }
        self.observe(entry, self.activity_now());
        asleep(entry).then(|| format!(
            "Session {aid} is sleeping. Use wake_session(target=\"{aid}\") on this Hub first; no automatic wake or replay."
        ))
    }

    /// Only accepted direct traffic counts. Reading the registry/inbox, transport
    /// heartbeats, retries that failed to route and metadata edits are not activity.
    /// Do not turn a receipt database error into an invitation to duplicate a send.
    pub(super) async fn record_routed_activity(
        &self,
        msg: &ChannelMessage,
        outcome: &ChannelDeliveryState,
    ) {
        if *outcome == ChannelDeliveryState::Failed {
            return;
        }
        let Some(to) = msg.to_agent_id.as_deref() else {
            return;
        };
        let identity = message_identity(msg);
        let mut agents = self.agents.write().await;
        let now = self.activity_now();
        // Peer-qualified identities belong to their own Hub. Self-send is one event.
        for aid in std::iter::once(to)
            .chain((msg.from_agent_id != to).then_some(msg.from_agent_id.as_str()))
        {
            if parse_peer_target(aid).is_some() {
                continue;
            }
            let Some(entry) = agents.get_mut(aid) else {
                continue;
            };
            self.observe(entry, now);
            let Some((ns, client, sid)) = key(&entry.registration) else {
                continue;
            };
            if ns != identity || asleep(entry) {
                continue;
            }
            if aid == to
                && msg
                    .meta
                    .as_ref()
                    .and_then(|m| m.get("targetSessionId"))
                    .and_then(Value::as_str)
                    .is_some_and(|target| target != sid)
            {
                continue;
            }
            if let Err(e) = self.store.record_activity(ns, client, sid, now) {
                tracing::warn!("failed to persist session activity: {e}");
                continue;
            }
            if let Some(l) = entry.lifecycle.as_mut() {
                l.last_activity_at = l.last_activity_at.max(now);
            }
        }
    }

    /// The wire caller must already have been admitted as local. Namespace is a
    /// filter, not authentication; a named MCP caller cannot cross its namespace.
    pub(crate) async fn wake_session(
        &self,
        req: WakeRequest,
        caller: Option<&str>,
    ) -> Result<WakeResponse, (StatusCode, String)> {
        let target = req.target.as_str();
        let identity = req.identity.as_deref().unwrap_or("global");
        if target.is_empty()
            || target.trim() != target
            || target.contains("::")
            || identity.trim().is_empty()
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "Use one exact local agentId; peer targets are not accepted.".into(),
            ));
        }
        let unavailable = || {
            (
            StatusCode::CONFLICT,
            String::from("No live bound local session with this exact agentId in this identity. Open the client first; wake never launches a process."),
        )
        };
        // Native I/O may block. Take a copy first; revalidate both the binding
        // and the entire mount (including process generation) under lock below.
        let candidate = self
            .agents
            .read()
            .await
            .get(target)
            .map(|entry| entry.registration.clone())
            .filter(|reg| key(reg).is_some_and(|(ns, _, _)| ns == identity))
            .ok_or_else(unavailable)?;
        if self.omp_switched(&candidate) {
            return Err(unavailable());
        }
        let verified = if candidate.url == SURROGATE_URL {
            let m = self
                .surrogates
                .read()
                .await
                .get(target)
                .cloned()
                .filter(|m| m.matches(&candidate))
                .ok_or_else(unavailable)?;
            match self.exact_presence(&m).await {
                Presence::Verified => Some(m),
                Presence::Gone => return Err(unavailable()),
                Presence::Unknown => return Err((
                    StatusCode::CONFLICT,
                    "Cannot confirm this exact open native session. Reconnect its client first; a running process alone is insufficient.".into()
                )),
            }
        } else {
            None
        };
        // Keep ownership stable through the transition. WS identify takes
        // agent_ws before ws_clients; DSH retirement takes dsh_conns before agents.
        let ws = self.agent_ws.read().await;
        let clients = self.ws_clients.read().await;
        let surrogates = self.surrogates.read().await;
        let dsh = self.dsh_conns.read().await;
        let dsh_owner = self.dsh_session_ws.read().await;
        let mut agents = self.agents.write().await;
        let now = now_ms();
        let live = |entry: &RegistryEntry| -> bool {
            let reg = &entry.registration;
            let id = &reg.agent_id;
            if !entry.healthy
                || reg.identity.as_deref().unwrap_or("global") != identity
                || (reg.entry_type.as_deref() == Some("client") && key(reg).is_none())
            {
                return false;
            }
            if reg.url == SURROGATE_URL {
                return id == target
                    && verified
                        .as_ref()
                        .is_some_and(|m| m.matches(reg) && surrogates.get(id) == Some(m));
            }
            let open = |conn: &usize| clients.get(conn).is_some_and(|tx| !tx.is_closed());
            if reg.url == "dsh://ws" {
                return dsh_owner.get(id).is_some_and(|conn| {
                    open(conn)
                        && dsh
                            .get(conn)
                            .is_some_and(|c| c.identity == identity && c.sessions.contains(id))
                });
            }
            now.saturating_sub(entry.last_heartbeat) <= 60_000 && ws.get(id).is_some_and(open)
        };
        if caller.is_some_and(|id| {
            !agents
                .get(id)
                .is_some_and(|e| e.registration.url != SURROGATE_URL && live(e))
        }) {
            return Err((
                StatusCode::FORBIDDEN,
                "The named MCP caller must be connected in the same identity.".into(),
            ));
        }
        let entry = agents
            .get_mut(target)
            .filter(|e| {
                let reg = &e.registration;
                key(reg) == key(&candidate)
                    && reg.pid == candidate.pid
                    && reg.url == candidate.url
                    && reg.registered_at == candidate.registered_at
                    && live(e)
            })
            .ok_or_else(unavailable)?;
        let now = self.activity_now();
        self.observe(entry, now);
        let (ns, client, sid) = key(&entry.registration).ok_or_else(unavailable)?;
        let changed = asleep(entry);
        if changed {
            self.store
                .reactivate_session(ns, client, sid, now)
                .map_err(internal_error)?;
            entry.lifecycle = Some(project(now, now, 0));
            self.publish(identity, Some(vec![]), "session.lifecycle", Value::Null);
        }
        Ok(WakeResponse {
            ok: true,
            changed,
            agent_id: target.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn precise_inactivity_boundaries_and_clock_rollback() {
        let last = 1_800_000_000_000;
        for (age, expected) in [
            (-1, LifecycleState::Active),
            (SLEEP_MS - 1, LifecycleState::Active),
            (SLEEP_MS, LifecycleState::Sleeping),
            (DEEP_SLEEP_MS - 1, LifecycleState::Sleeping),
            (DEEP_SLEEP_MS, LifecycleState::DeepSleep),
        ] {
            let actual = project(last, last + age, 0);
            assert_eq!(actual.state, expected);
            assert_eq!(actual.wakeable, expected != LifecycleState::Active);
            assert_eq!(actual.last_activity_at, last);
        }
    }
}
