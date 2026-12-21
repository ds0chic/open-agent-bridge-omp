//! A single short-lived in-memory owner for registrations AND all routes.
//! Secondary maps are indexes, not independently locked owners. A connection
//! replacement, a release and a direct enqueue each linearize at this lock.
use super::*;
use oab_protocol::api::{LinkChange, LinkEvent};
use std::collections::VecDeque;
use std::{
    ops::{Deref, DerefMut},
    sync::atomic::Ordering,
};
use tokio::sync::{watch, RwLock, RwLockReadGuard, RwLockWriteGuard};

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct SessionBinding {
    pub connection: usize,
    pub identity: String,
    pub session: String,
    pub epoch: u64,
    pub token: String,
    pub direct_omp: bool,
}

#[derive(Default)]
pub(crate) struct RegistryState {
    pub links: RecentLinks,
    pub agents: HashMap<String, RegistryEntry>,
    pub agent_ws: HashMap<String, usize>,
    pub ws_clients: HashMap<usize, mpsc::Sender<outbound::Outbound>>,
    pub bindings: HashMap<String, SessionBinding>,
    pub cancel: HashMap<usize, watch::Sender<bool>>,
    pub dsh_conns: HashMap<usize, DshConnState>,
    pub dsh_session_ws: HashMap<String, usize>,
    pub surrogates: HashMap<String, SurrogateTarget>,
}

#[derive(Default)]
pub(crate) struct Registry {
    inner: RwLock<RegistryState>,
    agents: AtomicUsize,
    sockets: AtomicUsize,
    surrogates: AtomicUsize,
}

impl Registry {
    pub async fn read(&self) -> RwLockReadGuard<'_, RegistryState> {
        self.inner.read().await
    }
    pub async fn write(&self) -> Write<'_> {
        Write(self.inner.write().await, self)
    }
    pub fn counts(&self) -> (usize, usize, usize) {
        (
            self.agents.load(Ordering::Relaxed),
            self.sockets.load(Ordering::Relaxed),
            self.surrogates.load(Ordering::Relaxed),
        )
    }
}
pub(crate) struct Write<'a>(RwLockWriteGuard<'a, RegistryState>, &'a Registry);
impl Deref for Write<'_> {
    type Target = RegistryState;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl DerefMut for Write<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
impl Drop for Write<'_> {
    fn drop(&mut self) {
        self.1.agents.store(self.0.agents.len(), Ordering::Relaxed);
        self.1
            .sockets
            .store(self.0.ws_clients.len(), Ordering::Relaxed);
        self.1
            .surrogates
            .store(self.0.surrogates.len(), Ordering::Relaxed);
    }
}
#[derive(Default)]
pub(crate) struct RecentLinks(VecDeque<(String, LinkEvent)>);

impl RecentLinks {
    pub fn note(&mut self, reg: &AgentRegistration, change: LinkChange) {
        let Some(s) = reg.session.as_ref() else { return };
        let identity = reg.identity.as_deref().unwrap_or("global");
        // Cap retained identifiers independently of the registering adapter, never truncate or conflate them.
        if ![identity, &reg.agent_id, &s.id, &s.client].into_iter().all(|key| key.len() <= 1024 && oab_protocol::compat::valid_native_id(key)) { return; }
        if self.0.len() == 96 { self.0.pop_front(); }
        self.0.push_back((identity.to_owned(), LinkEvent {
            at: now_ms(), change, agent_id: reg.agent_id.clone(), session_id: s.id.clone(), harness: s.client.clone(),
        }));
    }

    pub fn visible_links(&self, identity: &str, sessions: &[DiscoveredSession]) -> Vec<LinkEvent> {
        if self.0.is_empty() { return Vec::new(); }
        let keys: HashSet<_> = sessions.iter().filter(|s| s.peer_id.is_none() && s.identity==identity)
            .filter_map(|s| Some((s.agent_id.as_deref()?, s.native_session_id.as_deref()?, s.harness.as_str()))).collect();
        self.0.iter().filter(|(ns,e)| ns==identity &&
            keys.contains(&(e.agent_id.as_str(),e.session_id.as_str(),e.harness.as_str())))
            .map(|(_,e)| e.clone()).collect()
    }

}

impl RegistryState {
    fn note_owner_loss(&mut self, id: &str, change: LinkChange) {
        if let Some(entry) = self.agents.get(id) { self.links.note(&entry.registration, change); }
    }

    pub fn dsh_owner(&self, id: &str, identity: &str) -> Option<usize> {
        let owner = *self.dsh_session_ws.get(id)?;
        let conn = self.dsh_conns.get(&owner)?;
        let reg = &self.agents.get(id)?.registration;
        (conn.identity == identity
            && conn.sessions.contains(id)
            && reg.url == "dsh://ws"
            && reg.identity.as_deref().unwrap_or("global") == identity
            && self
                .ws_clients
                .get(&owner)
                .is_some_and(|tx| !tx.is_closed()))
        .then_some(owner)
    }

    pub fn binding(&self, id: &str) -> Option<&SessionBinding> {
        let b = self.bindings.get(id)?;
        let e = self.agents.get(id)?;
        let reg = &e.registration;
        (self.agent_ws.get(id) == Some(&b.connection)
            && self
                .ws_clients
                .get(&b.connection)
                .is_some_and(|tx| !tx.is_closed())
            && reg.identity.as_deref().unwrap_or("global") == b.identity
            && reg
                .session
                .as_ref()
                .map_or(b.session.is_empty(), |s| s.id == b.session)
            && (!b.direct_omp || reg.session.as_ref().is_some_and(|s| s.client == "omp")))
        .then_some(b)
    }

    pub fn remove(&mut self, id: &str) -> Option<RegistryEntry> {
        if self.agent_ws.contains_key(id) || self.dsh_session_ws.contains_key(id) {
            self.note_owner_loss(id, LinkChange::Released);
        }
        self.remove_entry(id)
    }

    fn remove_entry(&mut self, id: &str) -> Option<RegistryEntry> {
        self.bindings.remove(id);
        self.agent_ws.remove(id);
        self.surrogates.remove(id);
        if let Some(owner) = self.dsh_session_ws.remove(id) {
            if let Some(conn) = self.dsh_conns.get_mut(&owner) {
                conn.sessions.remove(id);
            }
        }
        self.agents.remove(id)
    }

    /// A stale reader can never detach the successor that already owns an ID.
    pub fn release(&mut self, id: &str, conn: usize) -> Option<String> {
        self.release_with(id, conn, LinkChange::Released)
    }

    fn release_with(&mut self, id: &str, conn: usize, change: LinkChange) -> Option<String> {
        if self.agent_ws.get(id) != Some(&conn) {
            return None;
        }
        self.note_owner_loss(id, change);
        self.agent_ws.remove(id);
        self.bindings.remove(id);
        let entry = self.agents.get_mut(id)?;
        let identity = entry
            .registration
            .identity
            .clone()
            .unwrap_or_else(|| "global".into());
        if entry.registration.entry_type.as_deref() == Some("client") {
            self.agents.remove(id);
        } else {
            entry.healthy = false;
        }
        Some(identity)
    }

    pub fn retire(&mut self, conn: usize, change: LinkChange) -> Vec<(String, String)> {
        if let Some(cancel) = self.cancel.remove(&conn) {
            if matches!(change, LinkChange::Superseded | LinkChange::StaleClaim) {
                cancel.send_replace(true);
            }
        }
        self.ws_clients.remove(&conn);
        let ids: Vec<String> = self
            .agent_ws
            .iter()
            .filter(|(_, owner)| **owner == conn)
            .map(|(id, _)| id.clone())
            .collect();
        let mut offline = Vec::new();
        for id in ids {
            if let Some(identity) = self.release_with(&id, conn, change) {
                offline.push((identity, id));
            }
        }
        if let Some(dsh) = self.dsh_conns.remove(&conn) {
            for id in dsh.sessions {
                if self.dsh_session_ws.get(&id) == Some(&conn) {
                    self.note_owner_loss(&id, change);
                    self.remove_entry(&id);
                    offline.push((dsh.identity.clone(), id));
                }
            }
        }
        offline
    }
}

impl AppState {
    pub(crate) fn notify_offline(&self, offline: Vec<(String, String)>) {
        for (identity, id) in offline {
            self.publish(&identity, None, "agent.offline", json!({"agentId":id}));
            self.publish(&identity, None, "agent.deregistered", json!({"agentId":id}));
        }
    }

    pub(crate) fn profile(&self) -> &str {
        self.runtime.get().map_or("default", |r| r.profile.as_str())
    }
    pub(crate) fn instance(&self) -> &str {
        self.runtime
            .get()
            .map_or(&self.fallback_instance, |r| &r.instance_id)
    }

    /// Legacy anonymous HTTP tools remain available. A credential, or a name
    /// reserved by a live V4 socket, must resolve to that exact current owner.
    pub(crate) async fn authenticate(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> Result<Option<(String, SessionBinding)>, StatusCode> {
        use oab_protocol::mcp::{HEADER_AGENT_ID, HEADER_SESSION_TOKEN};
        let get = |key: &str| -> Result<Option<&str>, StatusCode> {
            let mut values = headers.get_all(key).iter();
            let v = values
                .next()
                .map(|s| s.to_str().map_err(|_| StatusCode::BAD_REQUEST))
                .transpose()?;
            if values.next().is_some() || v.is_some_and(|s| s.is_empty()) {
                return Err(StatusCode::BAD_REQUEST);
            }
            Ok(v)
        };
        if get("x-oab-profile")?.is_some_and(|v| !self.profile().eq_ignore_ascii_case(v)) {
            return Err(StatusCode::FORBIDDEN);
        }
        let plain = get(HEADER_AGENT_ID)?;
        let encoded = get(oab_protocol::mcp::HEADER_AGENT_ID_ENCODED)?;
        if plain.is_some() && encoded.is_some() {
            return Err(StatusCode::BAD_REQUEST);
        }
        let decoded = encoded
            .map(|v| oab_protocol::mcp::decode_header_utf8(v).ok_or(StatusCode::BAD_REQUEST))
            .transpose()?;
        let agent = plain.or(decoded.as_deref());
        if agent.is_some_and(|id| !oab_protocol::compat::valid_native_id(id)) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let token = get(HEADER_SESSION_TOKEN)?;
        let Some(agent) = agent else {
            return if token.is_some() {
                Err(StatusCode::UNAUTHORIZED)
            } else {
                Ok(None)
            };
        };
        let registry = self.registry.read().await;
        if let Some(owner) = registry.dsh_session_ws.get(agent).copied() {
            let conn = registry
                .dsh_conns
                .get(&owner)
                .ok_or(StatusCode::UNAUTHORIZED)?;
            if registry.dsh_owner(agent, &conn.identity) != Some(owner)
                || token != Some(conn.token.as_str())
                || headers.contains_key(axum::http::header::ORIGIN)
            {
                return Err(StatusCode::UNAUTHORIZED);
            }
            return Ok(Some((
                agent.into(),
                SessionBinding {
                    connection: owner,
                    identity: conn.identity.clone(),
                    session: agent.into(),
                    epoch: 0,
                    token: conn.token.clone(),
                    direct_omp: false,
                },
            )));
        }
        let Some(binding) = registry.binding(agent) else {
            if token.is_some()
                || registry.dsh_session_ws.contains_key(agent)
                || registry.bindings.contains_key(agent)
            {
                return Err(StatusCode::UNAUTHORIZED);
            }
            return Ok(None);
        };
        if token != Some(binding.token.as_str()) || headers.contains_key(axum::http::header::ORIGIN)
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(Some((agent.to_owned(), binding.clone())))
    }
}

#[cfg(test)]
mod recent_links_tests {
    use super::*;

    #[test]
    fn recent_links_drop_oldest_and_skip_unbounded_keys() {
        let mut reg: AgentRegistration = serde_json::from_value(serde_json::json!({"agentId":"agent","name":"test","session":{"id":"sid","client":"omp"}})).unwrap();
        let mut history = RecentLinks::default();
        history.note(&reg, LinkChange::Connected);
        for _ in 0..96 { history.note(&reg, LinkChange::Unknown); }
        reg.agent_id = "x".repeat(1025);
        history.note(&reg, LinkChange::Released);
        assert_eq!(history.0.len(), 96);
        assert!(history.0.iter().all(|(_, e)| e.change == LinkChange::Unknown));
    }
}
