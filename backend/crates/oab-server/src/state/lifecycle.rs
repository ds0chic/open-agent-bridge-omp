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
    pub(super) fn activity_now(&self) -> i64 {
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
        store: &BridgeStore, reg: &AgentRegistration, now: i64,
    ) -> anyhow::Result<Option<SessionLifecycle>> {
        let Some((identity, client, sid)) = key(reg) else { return Ok(None) };
        let (last, floor) = store.session_clock(identity, client, sid, now)?;
        let state = project(last, now, floor);
        if threshold(state.state) > floor {
            store.mark_dormant(identity, client, sid, threshold(state.state))?;
        }
        Ok(Some(state))
    }

    // Queue lifecycle transitions in registry order. The job is synchronous
    // only on the DB thread. It never waits for registry access.
    fn observe(&self, entry: &mut RegistryEntry, now: i64, jobs: &mut Vec<db::Pending<()>>) {
        let Some(next) = next_tier(entry, now) else { return };
        let Some((ns, client, sid)) = key(&entry.registration) else { return };
        let (identity, client, sid) = (ns.to_owned(),client.to_owned(),sid.to_owned());
        match self.enqueue(move |db| db.mark_dormant(&identity,&client,&sid,threshold(next.state))) {
            Ok(job) => jobs.push(job),
            Err(e) => tracing::error!("unable to queue session dormancy: {e}"),
        }
        entry.lifecycle = Some(next);
        self.publish(ns, Some(vec![]), "session.lifecycle", Value::Null);
    }

    async fn finish_clocks(jobs: Vec<db::Pending<()>>) {
        for job in jobs {
            if let Err(e) = job.wait().await {
                tracing::warn!("failed to persist session clock: {e}");
            }
        }
    }

    pub(super) async fn observed_agents(&self) -> HashMap<String, RegistryEntry> {
        let now = self.activity_now();
        let index = self.registry.read().await;
        if !index.agents.values().any(|entry| next_tier(entry, now).is_some()) {
            return index.agents.clone();
        }
        drop(index);
        let mut jobs = Vec::new();
        let entries = {
            let mut index = self.registry.write().await;
            for entry in index.agents.values_mut() { self.observe(entry, now, &mut jobs); }
            index.agents.clone()
        };
        Self::finish_clocks(jobs).await;
        entries
    }

    pub(crate) async fn lifecycle_invalidations(&self) {
        let mut jobs = Vec::new();
        {
            let mut index = self.registry.write().await;
            let now = self.activity_now();
            let heartbeat_now = now_ms();
            for entry in index.agents.values_mut() {
                self.observe(entry, now, &mut jobs);
                let reg = &entry.registration;
                if entry.lifecycle.is_some() && entry.healthy && reg.url != "dsh://ws"
                    && reg.url != SURROGATE_URL && heartbeat_now.saturating_sub(entry.last_heartbeat) > 60_000
                {
                    entry.healthy = false;
                    self.publish(reg.identity.as_deref().unwrap_or("global"),Some(vec![]),"session.lifecycle",Value::Null);
                }
            }
        }
        Self::finish_clocks(jobs).await;
    }

    pub(super) async fn sleep_error(&self, aid: &str, identity: &str) -> Option<String> {
        let mut jobs = Vec::new();
        let sleeping = {
            let mut index = self.registry.write().await;
            let entry = index.agents.get_mut(aid)?;
            if entry.registration.identity.as_deref().unwrap_or("global") != identity { return None; }
            self.observe(entry, self.activity_now(), &mut jobs);
            asleep(entry)
        };
        Self::finish_clocks(jobs).await;
        sleeping.then(|| format!("Session {aid} is sleeping; this message was not delivered and is not replayed. A new `send` addressed to it reactivates it."))
    }

    pub(crate) async fn touch_trusted_activity(&self, agent_id: &str, identity: &str) {
        let mut jobs = Vec::new();
        {
            let mut index = self.registry.write().await;
            let now = self.activity_now();
            let Some(entry) = index.agents.get_mut(agent_id) else {
                return;
            };
            if !entry.healthy {
                return;
            }
            let Some((ns, client, sid)) = key(&entry.registration) else {
                return;
            };
            if ns != identity {
                return;
            }
            let (ns_owned, client_owned, sid_owned) =
                (ns.to_owned(), client.to_owned(), sid.to_owned());
            self.observe(entry, now, &mut jobs);
            let was_asleep = asleep(entry);
            if was_asleep {
                match self.enqueue(move |db| db.reactivate_session(&ns_owned, &client_owned, &sid_owned, now)) {
                    Ok(job) => jobs.push(job),
                    Err(e) => {
                        tracing::warn!("failed to queue trusted activity reactivation: {e}");
                        return;
                    }
                }
                entry.lifecycle = Some(project(now, now, 0));
                self.publish(identity, Some(vec![]), "session.lifecycle", Value::Null);
            } else {
                match self.enqueue(move |db| db.record_activity(&ns_owned, &client_owned, &sid_owned, now)) {
                    Ok(job) => jobs.push(job),
                    Err(e) => {
                        tracing::warn!("failed to queue trusted activity: {e}");
                        return;
                    }
                }
                if let Some(l) = entry.lifecycle.as_mut() {
                    l.last_activity_at = l.last_activity_at.max(now);
                }
            }
        }
        Self::finish_clocks(jobs).await;
    }

    pub(super) async fn auto_reactivate_for_delivery(
        &self,
        aid: &str,
        identity: &str,
    ) -> Result<bool, (StatusCode, String)> {
        let now = self.activity_now();
        let mut jobs = Vec::new();
        let activation = {
            let mut index = self.registry.write().await;
            let Some(entry) = index.agents.get_mut(aid) else {
                return Ok(false);
            };
            let Some((ns, client, sid)) = key(&entry.registration) else {
                return Ok(false);
            };
            if ns != identity {
                return Ok(false);
            }
            let (ns_owned, client_owned, sid_owned) =
                (ns.to_owned(), client.to_owned(), sid.to_owned());
            self.observe(entry, now, &mut jobs);
            if !asleep(entry) {
                None
            } else {
                Some((
                    ns_owned.clone(),
                    client_owned.clone(),
                    sid_owned.clone(),
                    self.enqueue(move |db| {
                        let (last, floor) = db.session_clock(&ns_owned, &client_owned, &sid_owned, now)?;
                        if project(last, now, floor).state == LifecycleState::Active {
                            return Ok((last, false));
                        }
                        db.reactivate_session(&ns_owned, &client_owned, &sid_owned, now)?;
                        Ok((now, true))
                    })
                    .map_err(internal_error)?,
                ))
            }
        };
        Self::finish_clocks(jobs).await;
        if let Some((ns_owned, client_owned, sid_owned, job)) = activation {
            let (activated, consumed) = job.wait().await.map_err(internal_error)?;
            let mut index = self.registry.write().await;
            if let Some(entry) = index.agents.get_mut(aid) {
                if key(&entry.registration) == Some((ns_owned.as_str(), client_owned.as_str(), sid_owned.as_str()))
                    && asleep(entry)
                {
                    entry.lifecycle = Some(project(activated, now, 0));
                    self.publish(identity, Some(vec![]), "session.lifecycle", Value::Null);
                }
            }
            return Ok(consumed);
        }
        Ok(false)
    }

    pub(crate) async fn record_routed_activity(&self, msg: &ChannelMessage, outcome: &ChannelDeliveryState) {
        if matches!(outcome, ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown) { return; }
        let Some(to) = msg.to_agent_id.as_deref() else { return };
        let identity = message_identity(msg);
        let mut jobs = Vec::new();
        {
            let mut index = self.registry.write().await;
            let now = self.activity_now();
            for aid in std::iter::once(to).chain((msg.from_agent_id != to).then_some(msg.from_agent_id.as_str())) {
                if parse_peer_target(aid).is_some() { continue; }
                let Some(entry) = index.agents.get_mut(aid) else { continue; };
                self.observe(entry, now, &mut jobs);
                let Some((ns, client, sid)) = key(&entry.registration) else { continue };
                if ns != identity || asleep(entry) { continue; }
                if aid == to && msg.meta.as_ref().and_then(|m| m.get("targetSessionId"))
                    .and_then(Value::as_str).is_some_and(|target| target != sid) { continue; }
                let (ns,client,sid) = (ns.to_owned(),client.to_owned(),sid.to_owned());
                match self.enqueue(move |db| db.record_activity(&ns,&client,&sid,now)) {
                    Ok(job) => jobs.push(job),
                    Err(e) => { tracing::warn!("failed to queue session activity: {e}"); continue; }
                }
                if let Some(l) = entry.lifecycle.as_mut() {
                    l.last_activity_at = l.last_activity_at.max(now);
                }
            }
        }
        Self::finish_clocks(jobs).await;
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
            .registry.read().await.agents
            .get(target)
            .map(|entry| entry.registration.clone())
            .filter(|reg| key(reg).is_some_and(|(ns, _, _)| ns == identity))
            .ok_or_else(unavailable)?;
        let verified = if candidate.url == SURROGATE_URL {
            let m = self
                .registry.read().await.surrogates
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
        // Check all route indexes under one short guard.
        let mut registry = self.registry.write().await;
        let registry::RegistryState {agent_ws:ws,ws_clients:clients,surrogates,dsh_conns:dsh,
            dsh_session_ws:dsh_owner,agents,..} = &mut *registry;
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
        let mut jobs = Vec::new();
        self.observe(entry, now, &mut jobs);
        let mut changed = asleep(entry);
        let activation = if changed {
            let (ns,client,sid) = key(&entry.registration).ok_or_else(unavailable)?;
            let (ns,client,sid) = (ns.to_owned(),client.to_owned(),sid.to_owned());
            Some(self.enqueue(move |db| {
                // Two concurrent wake calls may both observe the dormant
                // projection before SQLite replies. Only the first queued
                // operation can consume the durable dormancy floor.
                let (last, floor)=db.session_clock(&ns,&client,&sid,now)?;
                if project(last,now,floor).state==LifecycleState::Active {return Ok((last,false));}
                db.reactivate_session(&ns,&client,&sid,now)?;
                Ok((now,true))
            }).map_err(internal_error)?)
        } else { None };
        drop(registry);
        Self::finish_clocks(jobs).await;
        if let Some(activation) = activation {
            let (activated,consumed)=activation.wait().await.map_err(internal_error)?;
            let mut registry = self.registry.write().await;
            let entry = registry.agents.get_mut(target)
                .filter(|e| key(&e.registration) == key(&candidate)
                    && e.registration.pid == candidate.pid
                    && e.registration.url == candidate.url
                    && e.registration.registered_at == candidate.registered_at)
                .ok_or_else(unavailable)?;
            changed=consumed;
            if asleep(entry) {
                entry.lifecycle = Some(project(activated, now, 0));
                self.publish(identity,Some(vec![]),"session.lifecycle",Value::Null);
            }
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
