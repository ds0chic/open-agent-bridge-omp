mod lifecycle;
mod native_presence;
use native_presence::Presence;
mod message_status;
use lifecycle::asleep;
use oab_protocol::api::LifecycleState;

use crate::tailscale::{AuthorizedPeer, TailscaleConfig, TailscaleManager};
use axum::http::StatusCode;
use oab_connectors::prompt::build_injection_prompt;
use oab_connectors::selector::resolve_target;
use oab_connectors::{
    surrogate_registration, ConnectorRegistry, DeliveryEndpoint, HealPlan, PipeOutcomeKind,
    SurrogateRegistrationArgs, SystemSnapshot, SURROGATE_URL,
};
use oab_protocol::api::{
    parse_peer_target, qualify_peer_target, BridgeState, ConnectorSetupRequest,
    ConnectorSetupResponse, DiscoveredSession, GcReport, HarnessDescriptor, HealOutcome,
    HealReport, MetadataUpdateRequest, PeerBridgeState, PeerDeliverRequest, PeerDeliverResponse,
    ReplyRequest, SendRequest, ServerStatusResponse, StatusCounts,
    StatusSnapshot,
};
use oab_protocol::compat::{
    is_resendable_failure, AgentRegistration, ChannelAck, ChannelConversationListEntry,
    ChannelConversationSnapshot, ChannelDeliveryState, ChannelMessage, ChannelMessageKind,
    ClientSessionMetadata, RegistryEntry, RegistryEvent, SessionTransport,
    DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE,
};
use oab_store::{now_ms, BridgeStore};
use oab_sys::proc_tree::{find_connectors_dir, session_runtime_dir, ProcessSnapshot};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, RwLock};
use uuid::Uuid;

fn delivery_meta(session_id: Option<String>, mode: Option<oab_protocol::api::DshMode>) -> Option<HashMap<String, Value>> {
    let mut meta = HashMap::new();
    if let Some(sid) = session_id { meta.insert("targetSessionId".into(), Value::String(sid)); }
    if let Some(mode) = mode { meta.insert("dshMode".into(), json!(mode)); }
    (!meta.is_empty()).then_some(meta)
}

/// Harnesses whose sessions are bound to a native session id and must be
/// addressed exactly (never by project or directory).
pub fn is_exact_harness(client: &str) -> bool {
    matches!(client, "claude" | "codex" | "omp" | "grok" | "antigravity")
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentQuery {
    /// Optional WS-only registration view for fast native launch polling.
    pub transport: Option<String>,
    pub skill: Option<String>,
    pub project: Option<String>,
    pub entry_type: Option<String>,
    pub healthy: Option<bool>,
    pub identity: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurrogateTarget {
    pub mount_id: Uuid,
    pub harness: String,
    pub endpoint: DeliveryEndpoint,
    pub pid: u32,
    pub identity: String,
    /// The native session the surrogate was mounted for. Delivery is refused once
    /// the process no longer hosts it.
    pub session_id: String,
    pub sidecar_path: Option<PathBuf>,
}

/// A hub event and who may receive it over the WebSocket (RC-5/RC-6).
#[derive(Debug, Clone)]
pub struct HubEvent {
    /// Namespace of the event; connections scoped to another identity never see it.
    pub identity: String,
    /// `Some`: only these identified agents receive the body. `None`: every identified
    /// agent in the namespace does. Anonymous watchers only get a content-free notice.
    pub agents: Option<Vec<String>>,
    pub event: RegistryEvent,
}

#[derive(Debug, Clone, Default)]
pub struct DshConnState {
    pub pid: Option<u32>,
    pub host: Option<String>,
    pub identity: String,
    pub process_name: String,
    pub sessions: HashSet<String>,
    pub catalog: HashSet<String>,
}

/// A client resolved before a store write may disconnect during that write.
/// Only a genuine inbox can accept a message without a live native receiver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    NativeOnly,
    InboxAllowed,
}

/// A successful write is not proof of native delivery. Preserve the original
/// JSON by default and expose the immediate dispatch result only on request.
pub(crate) enum Submission {
    Direct { body: Value, state: ChannelDeliveryState },
    Broadcast { deliveries: Vec<Value>, failed: usize },
}

impl Submission {
    fn direct(message: &ChannelMessage, peer: Option<&str>, state: ChannelDeliveryState) -> Self {
        let mut body = json!({
            "ok": true, "targetAgentId": message.to_agent_id, "message": message
        });
        if let Some(peer) = peer {
            body["peerId"] = json!(peer);
        }
        Self::Direct { body, state }
    }

    pub(crate) fn into_json(self, include_receipt: bool) -> Value {
        match self {
            Self::Direct { mut body, state } => {
                if include_receipt {
                    body["deliveryState"] = json!(state);
                }
                body
            }
            Self::Broadcast { deliveries, failed } => {
                let mut body = json!({
                    "ok": true, "broadcast": true,
                    "sentCount": deliveries.len(), "deliveries": deliveries
                });
                if include_receipt {
                    body["failedCount"] = json!(failed);
                }
                body
            }
        }
    }
}

/// An exact native registration proven on a particular WebSocket.
pub(crate) struct ManagedWsBinding {
    pub connection: usize,
    pub identity: String,
    pub session: String,
}

pub struct AppState {
    pub(crate) drain: std::sync::OnceLock<Arc<crate::drain::Drain>>,
    pub(crate) managed_instance: std::sync::OnceLock<Uuid>,
    pub(crate) managed_control_failed: std::sync::atomic::AtomicBool,
    pub(crate) managed_db_id: std::sync::OnceLock<String>,
    pub store: Arc<BridgeStore>,
    pub connectors: Arc<ConnectorRegistry>,
    pub agents: RwLock<HashMap<String, RegistryEntry>>,
    pub ws_clients: RwLock<HashMap<usize, mpsc::Sender<String>>>,
    pub agent_ws: RwLock<HashMap<String, usize>>,
    pub(crate) managed_ws_bindings: RwLock<HashMap<String, ManagedWsBinding>>,
    pub dsh_conns: RwLock<HashMap<usize, DshConnState>>,
    pub dsh_session_ws: RwLock<HashMap<String, usize>>,
    pub surrogates: RwLock<HashMap<String, SurrogateTarget>>,
    pub event_tx: broadcast::Sender<HubEvent>,
    pub next_ws_id: AtomicUsize,
    pub shutdown_tx: mpsc::UnboundedSender<()>,
    pub started_at_ms: i64,
    #[cfg(test)]
    pub(crate) test_activity_clock: std::sync::atomic::AtomicI64,
    #[cfg(test)]
    pub(crate) test_inbox: std::sync::Mutex<HashMap<String, oab_sys::pipe_io::HostPingReply>>,
    pub backend_base_url: RwLock<String>,
    pub isolated_dirs: Option<PathBuf>,
    pub tailscale: Arc<TailscaleManager>,
}

impl AppState {
    pub fn new(store: Arc<BridgeStore>, shutdown_tx: mpsc::UnboundedSender<()>) -> Arc<Self> {
        Self::with_isolation_and_tailscale(
            store,
            shutdown_tx,
            None,
            TailscaleManager::new(TailscaleConfig::default()),
        )
    }

    pub fn new_with_tailscale(
        store: Arc<BridgeStore>,
        shutdown_tx: mpsc::UnboundedSender<()>,
        ts_cfg: TailscaleConfig,
    ) -> Arc<Self> {
        Self::with_isolation_and_tailscale(
            store,
            shutdown_tx,
            None,
            TailscaleManager::new(ts_cfg),
        )
    }

    pub fn new_isolated(
        store: Arc<BridgeStore>,
        shutdown_tx: mpsc::UnboundedSender<()>,
        root: PathBuf,
    ) -> Arc<Self> {
        Self::with_isolation_and_tailscale(
            store,
            shutdown_tx,
            Some(root),
            TailscaleManager::new(TailscaleConfig::disabled()),
        )
    }

    pub fn new_isolated_with_tailscale(
        store: Arc<BridgeStore>,
        shutdown_tx: mpsc::UnboundedSender<()>,
        root: PathBuf,
        tailscale: Arc<TailscaleManager>,
    ) -> Arc<Self> {
        Self::with_isolation_and_tailscale(store, shutdown_tx, Some(root), tailscale)
    }

    fn with_isolation_and_tailscale(
        store: Arc<BridgeStore>,
        shutdown_tx: mpsc::UnboundedSender<()>,
        isolated_dirs: Option<PathBuf>,
        tailscale: Arc<TailscaleManager>,
    ) -> Arc<Self> {
        let (event_tx, _) = broadcast::channel(512);
        Arc::new(Self {
            drain: std::sync::OnceLock::new(),
            managed_instance: std::sync::OnceLock::new(),
            managed_control_failed: std::sync::atomic::AtomicBool::new(false),
            managed_db_id: std::sync::OnceLock::new(),
            store,
            connectors: Arc::new(ConnectorRegistry::new()),
            agents: RwLock::new(HashMap::new()),
            ws_clients: RwLock::new(HashMap::new()),
            agent_ws: RwLock::new(HashMap::new()),
            managed_ws_bindings: RwLock::new(HashMap::new()),
            dsh_conns: RwLock::new(HashMap::new()),
            dsh_session_ws: RwLock::new(HashMap::new()),
            surrogates: RwLock::new(HashMap::new()),
            event_tx,
            next_ws_id: AtomicUsize::new(1),
            shutdown_tx,
            started_at_ms: now_ms(),
            #[cfg(test)]
            test_activity_clock: std::sync::atomic::AtomicI64::new(0),
            #[cfg(test)]
            test_inbox: std::sync::Mutex::new(HashMap::new()),
            backend_base_url: RwLock::new("http://127.0.0.1:4999".to_string()),
            isolated_dirs,
            tailscale,
        })
    }

    pub async fn set_backend_base_url(&self, base: String) {
        *self.backend_base_url.write().await = base;
    }

    pub async fn backend_url(&self) -> String {
        self.backend_base_url.read().await.clone()
    }

    pub fn runtime_dir_path(&self) -> PathBuf {
        match &self.isolated_dirs {
            Some(root) => root.join("run"),
            None => session_runtime_dir(),
        }
    }

    pub fn capture_snapshot(&self, live: Vec<RegistryEntry>, identity: &str) -> SystemSnapshot {
        match &self.isolated_dirs {
            // Isolated (test) hubs see only their own directories: no machine-wide
            // named pipes or processes, so discovery and heal never reach a real session.
            Some(root) => SystemSnapshot {
                proc_snap: ProcessSnapshot::default(),
                pipes: HashSet::new(),
                live_agents: live,
                identity: identity.to_string(),
                runtime_dir: root.join("run"),
                state_dir: root.join("state"),
                claude_config_dir: root.join("claude"),
                grok_home_dir: root.join("grok"),
            },
            None => SystemSnapshot::capture(live, identity),
        }
    }

/// Publish a hub event to the WS connections of `identity` (see [`HubEvent`]).
    pub fn publish(&self, identity: &str, agents: Option<Vec<String>>, event_type: &str, data: Value) {
        let event = HubEvent {
            identity: identity.to_string(),
            agents,
            event: RegistryEvent {
                event_type: event_type.to_string(),
                timestamp: chrono::Utc::now().to_rfc3339(),
                data,
            },
        };
        // `send` only fails when no WS connection is subscribed, which is not an error.
        let _ = self.event_tx.send(event);
    }

    /// A conversation as seen from `scope` (RC-5). `None` is the unscoped V1 compat read
    /// (V1 clients send no identity); a conversation of another identity is not found.
    pub fn conversation_in(
        &self,
        conv_id: &str,
        scope: Option<&str>,
        include_suppressed: bool,
    ) -> anyhow::Result<Option<ChannelConversationSnapshot>> {
        let snap = self.store.get_conversation_ex(conv_id, include_suppressed)?;
        Ok(snap.filter(|s| scope.is_none_or(|id| snapshot_identity(s) == id)))
    }

    /// Conversation list of `scope` (`None`: unscoped V1 compat read).
    pub fn conversations_in(
        &self,
        scope: Option<&str>,
        pending_only: bool,
        include_suppressed: bool,
    ) -> anyhow::Result<Vec<ChannelConversationListEntry>> {
        self.store.conversation_page(scope, None, pending_only, include_suppressed, u32::MAX, 0)
    }

    /// Archive (`archived=true`) or revive a conversation of `scope`. Returns whether the
    /// archive state changed; a conversation of another identity is never touched.
    pub fn set_conversation_archived(
        &self,
        conv_id: &str,
        scope: Option<&str>,
        archived: bool,
    ) -> anyhow::Result<bool> {
        let Some(snap) = self.conversation_in(conv_id, scope, true)? else {
            return Ok(false);
        };
        let changed = if archived {
            self.store.suppress_conversation(conv_id)?
        } else {
            self.store.revive_conversation(conv_id)?
        };
        if changed {
            let event = if archived {
                "channel.conversation.suppressed"
            } else {
                "channel.conversation.revived"
            };
            self.publish(snapshot_identity(&snap), None, event, json!({ "conversationId": conv_id }));
        }
        Ok(changed)
    }

    /// The namespace of a registered agent; agents that are not registered belong to none.
    pub async fn agent_identity(&self, agent_id: &str) -> Option<String> {
        self.agents
            .read()
            .await
            .get(agent_id)
            .map(|e| e.registration.identity.clone().unwrap_or_else(|| "global".into()))
    }

    /// Restore persisted name/remarks and record that this identity owns the session: a
    /// bound session registered here is the only kind another identity can never heal
    /// or message (RC-5, OPUS-12).
    pub async fn enrich_registration(&self, mut reg: AgentRegistration) -> anyhow::Result<AgentRegistration> {
        let bound = reg.session_status.as_deref() != Some("unbound");
        if let Some(session) = &mut reg.session {
            let identity = reg.identity.as_deref().unwrap_or("global");
            if let Some(persisted) =
                self.store
                    .get_client_session_metadata(&session.client, identity, &session.id)?
            {
                if session.name.is_none() {
                    session.name = persisted.name;
                }
                if session.remarks.is_none() {
                    session.remarks = persisted.remarks;
                }
            }
            if bound && !session.id.is_empty() {
                self.store.upsert_client_session_metadata(
                    &session.client,
                    identity,
                    &session.id,
                    session.name.as_deref(),
                    session.remarks.as_deref(),
                )?;
            }
        }
        Ok(reg)
    }

    pub async fn register_agent(&self, reg: AgentRegistration) -> anyhow::Result<RegistryEntry> {
        let reg = self.enrich_registration(reg).await?;
        let unmounted = self.unmount_surrogates_for(&reg).await;
        let mut removed: Vec<String> = unmounted
            .into_iter()
            .filter(|id| id != &reg.agent_id)
            .collect();
        let mut guard = self.agents.write().await;
        let lifecycle = self.initial_lifecycle(&reg)?;
        for (existing_id, existing) in guard.iter() {
            if existing_id == &reg.agent_id || removed.contains(existing_id) {
                continue;
            }
            let reg_is_client = reg.entry_type.as_deref() == Some("client");
            let ex_is_client = existing.registration.entry_type.as_deref() == Some("client");
            let same_client_label = existing.registration.client_info.as_ref().map(|c| &c.client_name)
                == reg.client_info.as_ref().map(|c| &c.client_name);
            let same_client = reg_is_client
                && ex_is_client
                && existing.registration.identity.as_deref().unwrap_or("global")
                    == reg.identity.as_deref().unwrap_or("global")
                && reg.session_status.as_deref() != Some("unbound")
                && existing.registration.session_status.as_deref() != Some("unbound")
                && match (&reg.session, &existing.registration.session) {
                    // Native identity is the durable activity key. A different
                    // MCP client label must not split it into two live routes.
                    (Some(rs), Some(es)) => rs.client == es.client && rs.id == es.id
                        && (same_client_label || (!rs.client.trim().is_empty() && !rs.id.trim().is_empty())),
                    (None, None) => same_client_label && existing.registration.project_path == reg.project_path,
                    _ => false,
                };
            let same_project_agent = reg.entry_type.as_deref().unwrap_or("agent") == "agent"
                && existing.registration.entry_type.as_deref().unwrap_or("agent") == "agent"
                && existing.registration.identity.as_deref().unwrap_or("global")
                    == reg.identity.as_deref().unwrap_or("global")
                && existing.registration.project_path == reg.project_path;
            if same_client || same_project_agent {
                removed.push(existing_id.clone());
            }
        }
        for id in &removed {
            guard.remove(id);
        }
        let mut entry = RegistryEntry {
            lifecycle,
            registration: reg.clone(),
            last_heartbeat: now_ms(),
            healthy: true,
            ws_connected: None,
        };
        guard.insert(reg.agent_id.clone(), entry.clone());
        // Registration alone is not proof of a working transport.
        entry.lifecycle = None;
        drop(guard);

        let identity = reg.identity.as_deref().unwrap_or("global");
        for id in removed {
            self.publish(identity, None, "agent.deregistered", json!({ "agentId": id }));
        }
        self.publish(identity, None, "agent.registered", json!(entry));
        Ok(entry)
    }

    pub async fn deregister_agent_ids(&self, ids: &[String]) -> usize {
        let mut removed = Vec::new();
        {
            let mut guard = self.agents.write().await;
            for id in ids {
                if let Some(e) = guard.remove(id) {
                    removed.push((id.clone(), e.registration.identity.unwrap_or_else(|| "global".into())));
                }
            }
        }
        {
            let mut surr = self.surrogates.write().await;
            for id in ids {
                surr.remove(id);
            }
        }
        {
            let mut aws = self.agent_ws.write().await;
            let mut bindings = self.managed_ws_bindings.write().await;
            for id in ids {
                aws.remove(id);
                bindings.remove(id);
            }
        }
        {
            let mut dsh_ws = self.dsh_session_ws.write().await;
            for id in ids {
                dsh_ws.remove(id);
            }
        }
        for (id, identity) in &removed {
            self.publish(identity, None, "agent.deregistered", json!({ "agentId": id }));
        }
        removed.len()
    }

    /// A real client registering a native session takes over from any Hub surrogate
    /// mounted for the same (harness, session id, identity). Returns the unmounted ids.
    async fn unmount_surrogates_for(&self, reg: &AgentRegistration) -> Vec<String> {
        if reg.url == SURROGATE_URL {
            return Vec::new();
        }
        let Some(session) = reg.session.as_ref().filter(|s| !s.id.is_empty()) else {
            return Vec::new();
        };
        let identity = reg.identity.as_deref().unwrap_or("global");
        let mut surr = self.surrogates.write().await;
        let ids: Vec<String> = surr
            .iter()
            .filter(|(_, t)| t.harness == session.client && t.session_id == session.id && t.identity == identity)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &ids {
            surr.remove(id);
        }
        ids
    }

    /// Mount a Hub surrogate and register it under `agent_id`.
    pub async fn mount_surrogate(
        &self,
        agent_id: &str,
        surr: SurrogateTarget,
        project_path: &str,
        name: Option<String>,
    ) -> anyhow::Result<RegistryEntry> {
        let reg = surrogate_registration(SurrogateRegistrationArgs {
            agent_id,
            harness: &surr.harness,
            session_id: &surr.session_id,
            project_path,
            pid: surr.pid,
            name,
            transport: endpoint_to_transport(&surr.endpoint),
            identity: &surr.identity,
        });
        self.surrogates.write().await.insert(agent_id.to_string(), surr);
        let entry = self.register_agent(reg).await;
        if entry.is_err() {
            self.surrogates.write().await.remove(agent_id);
        }
        entry
    }

    fn check_surrogate(&self, surr: &SurrogateTarget) -> Result<(), String> {
        self.connectors
            .by_id(&surr.harness)
            .expect("surrogate harness comes from a registered connector")
            .verify_surrogate_session(&surr.session_id, surr.pid, surr.sidecar_path.as_deref())
    }

    /// `None` when `agent_id` is not a Hub surrogate; otherwise whether its process
    /// still hosts the mounted native session. Surrogates send no heartbeats, so this
    /// replaces the heartbeat check for them.
    pub async fn surrogate_liveness(&self, agent_id: &str) -> Option<Result<(), String>> {
        let surr = self.surrogates.read().await.get(agent_id).cloned()?;
        Some(match self.checked_mount(agent_id, &surr).await {
            Presence::Verified => Ok(()),
            Presence::Gone => Err("the mounted native session is no longer open".into()),
            Presence::Unknown => Err("unable to verify this exact native session; reconnect its client".into()),
        })
    }

    pub async fn is_agent_ws_live(&self, agent_id: &str) -> bool {
        self.is_agent_ws_live_in(agent_id, None).await
    }

    pub async fn is_agent_ws_live_in(&self, agent_id: &str, identity: Option<&str>) -> bool {
        if self.agent_ws.read().await.contains_key(agent_id) {
            return true;
        }
        if let Some(result) = self.surrogate_liveness(agent_id).await {
            return result.is_ok();
        }
        let dsh_conns = self.dsh_conns.read().await;
        dsh_conns.values().any(|c| {
            identity.is_none_or(|id| c.identity == id) && c.sessions.contains(agent_id)
        })
    }

    pub async fn list_agents_enriched(&self, filter: &AgentQuery) -> Vec<RegistryEntry> {
        let entries: Vec<RegistryEntry> = self.observed_agents().await.values().cloned().collect();
        let ws_only = filter.transport.as_deref() == Some("ws");
        let managed = self.drain.get().is_some();
        let proofs = if ws_only || managed {
            HashMap::new()
        } else {
            self.mount_snapshot(entries.iter().map(|e| &e.registration)
                .filter(|r| r.url == SURROGATE_URL && filter.identity.as_deref()
                    .is_none_or(|ns| r.identity.as_deref().unwrap_or("global") == ns))
                .cloned().collect()).await
        };
        let mut out = Vec::with_capacity(entries.len());
        for mut entry in entries {
            let reg = &entry.registration;
            if let Some(ref skill) = filter.skill {
                let s_low = skill.to_lowercase();
                if !reg
                    .card
                    .skills
                    .iter()
                    .any(|sk| sk.id.to_lowercase() == s_low || sk.name.to_lowercase() == s_low)
                {
                    continue;
                }
            }
            if let Some(ref proj) = filter.project {
                let p_low = proj.to_lowercase();
                if !reg.project_name.to_lowercase().contains(&p_low)
                    && !reg.project_path.to_lowercase().contains(&p_low)
                {
                    continue;
                }
            }
            if let Some(ref et) = filter.entry_type {
                if reg.entry_type.as_deref().unwrap_or("agent") != et {
                    continue;
                }
            }
            if let Some(ref ident) = filter.identity {
                if reg.identity.as_deref().unwrap_or("global") != ident {
                    continue;
                }
            }
            if ws_only && (reg.url == SURROGATE_URL || reg.url == "dsh://ws"
                || reg.entry_type.as_deref() != Some("client")
                || !self.agent_ws.read().await.contains_key(&reg.agent_id)) {
                continue;
            }
            let managed_unsupported = managed && (reg.url == SURROGATE_URL || reg.url == "dsh://ws"
                || (reg.entry_type.as_deref() == Some("client")
                    && !reg.session.as_ref().is_some_and(|s| s.client == "omp")));
            let (ws_conn, live) = if managed_unsupported {
                (false, false)
            } else if reg.url == SURROGATE_URL {
                let presence = proofs.get(&reg.agent_id).copied().unwrap_or(Presence::Unknown);
                let dormant = asleep(&entry);
                if let Some(l) = entry.lifecycle.as_mut() {
                    l.wakeable = dormant && presence == Presence::Verified;
                }
                // An inconclusive mount can be shown as dormant and non-wakeable,
                // never as an active route. Confirmed departures are offline.
                let present = presence == Presence::Verified || (dormant && presence == Presence::Unknown);
                (present, present)
            } else {
                let reg_ident = reg.identity.as_deref().unwrap_or("global");
                let ws_conn = if reg.url == "dsh://ws" {
                    self.live_dsh_owner(&reg.agent_id, reg_ident).await.is_some()
                } else {
                    self.agent_ws.read().await.contains_key(&reg.agent_id)
                };
                let live = if reg.entry_type.as_deref() == Some("client") {
                    entry.healthy && ws_conn
                        && reg.session_status.as_deref() != Some("unbound")
                        && (reg.url == "dsh://ws" || now_ms().saturating_sub(entry.last_heartbeat) <= 60_000)
                } else {
                    entry.healthy
                };
                (ws_conn, live && !self.omp_switched(reg))
            };
            entry.ws_connected = Some(ws_conn);
            entry.healthy = live;
            if !live || !ws_conn {
                entry.lifecycle = None;
            }
            if let Some(wanted_healthy) = filter.healthy {
                if live != wanted_healthy || asleep(&entry) {
                    continue;
                }
            }
            out.push(entry);
        }
        out
    }

    pub async fn offline_target_error(&self, to_agent_id: Option<&str>, identity: &str) -> anyhow::Result<Option<String>> {
        let Some(target_id) = to_agent_id else { return Ok(None) };
        if let Some((peer, inner)) = parse_peer_target(target_id) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer == "local" || self_pid.as_deref() == Some(peer) {
                return Box::pin(self.offline_target_error(Some(inner), identity)).await;
            }
            return match self.tailscale.resolve_ready_peer(peer, false).await {
                Ok(_) => Ok(None),
                Err((_, msg)) => Ok(Some(msg)),
            };
        }
        if let Some(reason) = self.transport_error(target_id, identity).await? {
            return Ok(Some(reason));
        }
        Ok(self.sleep_error(target_id, identity).await)
    }

    async fn transport_error(&self, target_id: &str, identity: &str) -> anyhow::Result<Option<String>> {
        if self.drain.get().is_some() {
            let entry = self.agents.read().await.get(target_id).cloned();
            if self.store.known_dsh_session(target_id)?
                || entry.as_ref().is_some_and(|entry| {
                    let reg = &entry.registration;
                    reg.url == SURROGATE_URL || reg.url == "dsh://ws"
                        || (reg.entry_type.as_deref() == Some("client")
                            && !reg.session.as_ref().is_some_and(|s| s.client == "omp"))
                })
            {
                return Ok(Some("Managed preview delivers natively only to an OMP adapter with an exact terminal ACK; the message was not stored.".into()));
            }
        }
        if self.store.known_dsh_session(target_id)? {
            if self.live_dsh_owner(target_id, identity).await.is_some() {
                return Ok(None);
            }
            return Ok(Some(format!("DSH session {target_id} is offline in this namespace; the message was not stored.")));
        }
        let target = self.agents.read().await.get(target_id).cloned();
        let Some(target) = target else {
            return Ok(if target_id.starts_with("client-") {
                Some(format!(
                    "Client session {target_id} is offline (not registered); the message was not stored."
                ))
            } else {
                None
            });
        };
        if target.registration.identity.as_deref().unwrap_or("global") != identity {
            return Ok(Some(format!(
                "Client session {target_id} is offline (not registered); the message was not stored."
            )));
        }
        if target.registration.entry_type.as_deref() != Some("client") {
            return Ok(None);
        }
        if self.omp_switched(&target.registration) {
            return Ok(Some(format!("Client session {target_id} is no longer open on that OMP host.")));
        }
        if target.registration.url == SURROGATE_URL {
            let check = self.surrogate_liveness(target_id).await
                .unwrap_or_else(|| Err("mount no longer exists".into()));
            return Ok(check.err().map(|why| {
                format!("Client session {target_id} is offline ({why}); the message was not stored or replayed.")
            }));
        }
        if !target.healthy || now_ms() - target.last_heartbeat > 60_000 {
            return Ok(Some(format!(
                "Client session {target_id} is offline; the message was not stored or replayed."
            )));
        }
        // A client without a bound native session cannot receive, whatever its client name (RC-4, OPUS-07).
        if target.registration.session.as_ref().is_none_or(|s| s.id.is_empty())
            || target.registration.session_status.as_deref() == Some("unbound")
        {
            return Ok(Some(format!(
                "Client session {target_id} has no bound native session id; it is not addressable and the message was not stored."
            )));
        }
        if self.route_for(&target) == Route::NativeOnly && !self.is_agent_ws_live(target_id).await {
            return Ok(Some(format!(
                "Client session {target_id} is not connected to this registry yet (reconnecting); the message was not stored."
            )));
        }
        Ok(None)
    }

    // A catalog entry or a previous hello is not enough. Use the current
    // session-to-WS owner, not the first connection to mention a native id.
    async fn live_dsh_owner(&self, id: &str, identity: &str) -> Option<usize> {
        let dsh = self.dsh_conns.read().await;
        let owner = *self.dsh_session_ws.read().await.get(id)?;
        let conn = dsh.get(&owner)?;
        if conn.identity != identity || !conn.sessions.contains(id) {
            return None;
        }
        let agents = self.agents.read().await;
        let reg = &agents.get(id)?.registration;
        (reg.url == "dsh://ws" && reg.identity.as_deref().unwrap_or("global") == identity).then_some(owner)
    }

    pub async fn message_target_liveness(&self, msg: &ChannelMessage) -> (bool, Option<String>) {
        let Some(to_agent_id) = msg.to_agent_id.as_deref() else {
            return (false, Some("Broadcast message has no single target.".into()));
        };
        if let Some((peer, inner)) = parse_peer_target(to_agent_id) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer == "local" || self_pid.as_deref() == Some(peer) {
                let mut local_copy = msg.clone();
                local_copy.to_agent_id = Some(inner.to_string());
                return Box::pin(self.message_target_liveness(&local_copy)).await;
            }
            return match self.tailscale.resolve_ready_peer(peer, false).await {
                Ok(_) => (true, None),
                Err((_, why)) => (false, Some(why)),
            };
        }
        let msg_ident = message_identity(msg);
        if self.live_dsh_owner(to_agent_id, msg_ident).await.is_some() {
            let reason = self.sleep_error(to_agent_id, msg_ident).await;
            return (reason.is_none(), reason);
        }
        let target = self.agents.read().await.get(to_agent_id).cloned();
        let Some(target) = target else {
            return (false, Some(format!("Original target {to_agent_id} is offline.")));
        };
        if target.registration.identity.as_deref().unwrap_or("global") != msg_ident {
            return (false, Some(format!("Original target {to_agent_id} is offline.")));
        }
        if target.registration.entry_type.as_deref() != Some("client") {
            return (true, None);
        }
        if self.omp_switched(&target.registration) {
            return (false, Some(format!("Original target {to_agent_id} is no longer open on that OMP host.")));
        }
        if target.registration.url == SURROGATE_URL {
            if !matches!(self.surrogate_liveness(to_agent_id).await, Some(Ok(()))) {
                return (false, Some(format!("Original target {to_agent_id} is no longer verifiably open.")));
            }
        } else if !target.healthy || now_ms() - target.last_heartbeat > 60_000 {
            return (false, Some(format!("Original target {to_agent_id} is offline.")));
        }
        if target.registration.session_status.as_deref() == Some("unbound")
            || target.registration.session.as_ref().is_none_or(|s| s.id.is_empty())
        {
            return (
                false,
                Some(format!("Original target {to_agent_id} has no bound native session id.")),
            );
        }
        if let Some(orig_sid) = msg
            .meta
            .as_ref()
            .and_then(|m| m.get("targetSessionId"))
            .and_then(|v| v.as_str())
        {
            let current_sid = target.registration.session.as_ref().map(|s| s.id.as_str()).unwrap_or("");
            if orig_sid != current_sid {
                return (
                    false,
                    Some(format!(
                        "Original target session {orig_sid} is not live (now {current_sid}); a different session or same-directory peer is never substituted."
                    )),
                );
            }
        }
        if target.registration.url != SURROGATE_URL && !self.is_agent_ws_live(to_agent_id).await {
            return (
                false,
                Some(format!("Original target {to_agent_id} is not connected to this registry.")),
            );
        }
        let reason = self.sleep_error(to_agent_id, msg_ident).await;
        (reason.is_none(), reason)
    }

    pub async fn dispatch_message_to_targets(self: &Arc<Self>, msg: &ChannelMessage) -> anyhow::Result<()> {
        let route = self.registered_route(msg.to_agent_id.as_deref()).await;
        self.dispatch_with_receipt(msg, route).await.map(|_| ())
    }

    pub(crate) async fn dispatch_with_receipt(
        self: &Arc<Self>,
        msg: &ChannelMessage,
        route: Route,
    ) -> anyhow::Result<ChannelDeliveryState> {
        let result = self.dispatch_checked(msg, route).await?;
        self.record_routed_activity(msg, &result).await;
        Ok(result)
    }

    // Fan-out copies also have an exact recipient. Use the same preflight and
    // handoff, but never confuse those internal copies with direct activity.
    async fn dispatch_checked(
        self: &Arc<Self>,
        msg: &ChannelMessage,
        route: Route,
    ) -> anyhow::Result<ChannelDeliveryState> {
        if self.reject_sleeping_dispatch(msg).await? {
            return Ok(ChannelDeliveryState::Failed);
        }
        self.dispatch_ready(msg, route).await
    }

    // A clock boundary can fall between preflight and the persisted write.
    // Never hand off an already sleeping target or replay on wake.
    async fn reject_sleeping_dispatch(&self, msg: &ChannelMessage) -> anyhow::Result<bool> {
        let Some(to) = msg.to_agent_id.as_deref() else { return Ok(false) };
        let Some(reason) = self.sleep_error(to, message_identity(msg)).await else { return Ok(false) };
        self.record_and_broadcast_ack(ChannelAck {
            conversation_id: msg.conversation_id.clone(), message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::Failed, actor_id: to.into(), actor_type: "bridge".into(),
            timestamp: now_ms(), detail: Some(format!("{PRE_NATIVE_FAILURE} {reason}")),
            attempt_count: msg.attempt_count,
        })?;
        Ok(true)
    }

    async fn dispatch_ready(
        self: &Arc<Self>, msg: &ChannelMessage, route: Route,
    ) -> anyhow::Result<ChannelDeliveryState> {
        if let Some(to_id) = msg.to_agent_id.as_deref() {
            let surr = self.surrogates.read().await.get(to_id).cloned();
            if let Some(surr) = surr {
                if self.drain.get().is_some() {
                    return self.reject_managed_route(msg, to_id, "surrogate delivery is not supported by the managed Hub preview");
                }
                if !self.prepare_surrogate_delivery(&surr, msg, to_id).await? {
                    return Ok(ChannelDeliveryState::Failed);
                }
                let permit = match self.drain.get() {
                    Some(drain) => Some(drain.continuation().ok_or_else(|| anyhow::anyhow!("Hub is closing"))?),
                    None => None,
                };
                let state = Arc::clone(self);
                let msg_clone = msg.clone();
                let to_owned = to_id.to_string();
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(e) = state.finish_surrogate_delivery(&surr, &msg_clone, &to_owned).await {
                        tracing::error!(message_id = %msg_clone.message_id, "surrogate post-native ACK failed: {e:#}");
                    }
                });
                return Ok(ChannelDeliveryState::DeliveredToBridge);
            }

            let identity = message_identity(msg);
            let dsh_ws_id = self.live_dsh_owner(to_id, identity).await;
            if let Some(ws_id) = dsh_ws_id {
                if self.drain.get().is_some() {
                    return self.reject_managed_route(msg, to_id, "DSH delivery is not supported by the managed Hub preview");
                }
                let tx = self.ws_clients.read().await.get(&ws_id).cloned();
                let frame = json!({
                    "type": "deliver",
                    "sessionId": to_id,
                    "message": {
                        "messageId": msg.message_id,
                        "conversationId": msg.conversation_id,
                        "fromAgentId": msg.from_agent_id,
                        "fromAgentName": msg.from_agent_name,
                        "content": msg.content,
                        "kind": msg.kind,
                        "mode": msg.meta.as_ref().and_then(|m| m.get("dshMode")).and_then(Value::as_str).unwrap_or("followup"),
                        "attemptCount": msg.attempt_count.unwrap_or(1),
                        "identity": msg.identity.as_deref().unwrap_or("global"),
                        "createdAt": msg.created_at,
                        "meta": msg.meta,
                    }
                });
                let routed = tx.is_some_and(|tx| tx.try_send(frame.to_string()).is_ok());
                let state = if routed {
                    ChannelDeliveryState::DeliveredToBridge
                } else {
                    ChannelDeliveryState::Failed
                };
                self.record_and_broadcast_ack(ChannelAck {
                    conversation_id: msg.conversation_id.clone(), message_id: msg.message_id.clone(),
                    state: state.clone(),
                    actor_id: "hub".into(), actor_type: "bridge".into(), timestamp: now_ms(),
                    detail: Some(if routed { "routed to DSH WebSocket".into() } else { format!("{PRE_NATIVE_FAILURE} DSH connection unavailable or full") }),
                    attempt_count: msg.attempt_count,
                })?;
                return Ok(state);
            }
            return self.push_to_agent(msg, to_id, route).await;
        }
        anyhow::ensure!(self.drain.get().is_none(), "untargeted live delivery is not supported by the managed Hub preview");
        // Legacy V1 untargeted events have no per-session target. Exclude
        // a mixed WS as a whole rather than leak a broadcast into a sleeper.
        let identity = message_identity(msg);
        let ws = self.agent_ws.read().await;
        let agents = self.observed_agents().await;
        let blocked: HashSet<usize> = ws.iter()
            .filter(|(id, _)| agents.get(*id).is_some_and(asleep))
            .map(|(_, conn)| *conn).collect();
        let audience = (!blocked.is_empty()).then(|| ws.iter()
            .filter(|(_, conn)| !blocked.contains(conn))
            .map(|(id, _)| id.clone()).collect());
        self.publish(identity, audience, "channel.message", json!(msg));
        Ok(ChannelDeliveryState::Queued)
    }

    fn reject_managed_route(&self, msg: &ChannelMessage, to_id: &str, why: &str) -> anyhow::Result<ChannelDeliveryState> {
        self.record_and_broadcast_ack(ChannelAck {
            conversation_id: msg.conversation_id.clone(),
            message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::Failed,
            actor_id: to_id.to_owned(),
            actor_type: "bridge".into(),
            timestamp: now_ms(),
            detail: Some(format!("{PRE_NATIVE_FAILURE} {why}")),
            attempt_count: msg.attempt_count,
        })?;
        Ok(ChannelDeliveryState::Failed)
    }

    /// Recheck the exact mount immediately before its delivery receipt. A
    /// read-only liveness ping is not a user turn. A failed write sends none.
    async fn prepare_surrogate_delivery(&self, surr: &SurrogateTarget, msg: &ChannelMessage, to_id: &str) -> anyhow::Result<bool> {
        let target_sid = msg
            .meta
            .as_ref()
            .and_then(|m| m.get("targetSessionId"))
            .and_then(|v| v.as_str());
        let refusal = match target_sid {
            Some(sid) if sid != surr.session_id => Some(format!(
                "message targets session {sid}, but the surrogate is mounted on session {}; a different session is never substituted",
                surr.session_id
            )),
            _ if surr.identity != message_identity(msg) => Some("different session namespace".into()),
            _ if self.checked_mount(to_id, surr).await != Presence::Verified =>
                Some("the exact mounted native session cannot be confirmed open".into()),
            _ => self.sleep_error(to_id, message_identity(msg)).await,
        };
        if let Some(why) = refusal {
            self.record_and_broadcast_ack(ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Failed,
                actor_id: to_id.to_owned(),
                actor_type: "bridge".into(),
                timestamp: now_ms(),
                detail: Some(format!("{PRE_NATIVE_FAILURE} {why}")),
                attempt_count: msg.attempt_count,
            })?;
            return Ok(false);
        }
        self.record_and_broadcast_ack(ChannelAck {
            conversation_id: msg.conversation_id.clone(),
            message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::DeliveredToBridge,
            actor_id: to_id.to_owned(),
            actor_type: "bridge".into(),
            timestamp: now_ms(),
            detail: Some("Message received by Hub surrogate".into()),
            attempt_count: msg.attempt_count,
        })?;
        Ok(true)
    }

    async fn finish_surrogate_delivery(&self, surr: &SurrogateTarget, msg: &ChannelMessage, to_id: &str) -> anyhow::Result<()> {
        let prompt =
            build_injection_prompt(msg, "reply (open-agent-bridge MCP tool)", false);
        let outcome = self
            .connectors
            .deliver_turn(&surr.harness, &surr.endpoint, &msg.message_id, &prompt)
            .await;
        // A Claude inbox pipe write is fire-and-forget: Claude never confirms
        // display, so the message stays at delivered_to_bridge.
        if outcome.ok && matches!(surr.endpoint, DeliveryEndpoint::ClaudePipe { .. }) {
            return Ok(());
        }
        let ack = if outcome.ok {
            ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::DisplayedToClient,
                actor_id: to_id.to_owned(),
                actor_type: "client".into(),
                timestamp: now_ms(),
                detail: Some(outcome.detail),
                attempt_count: msg.attempt_count,
            }
        } else {
            let prefix = match outcome.kind {
                PipeOutcomeKind::Unknown => DELIVERY_UNKNOWN,
                _ => PRE_NATIVE_FAILURE,
            };
            ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Failed,
                actor_id: to_id.to_owned(),
                actor_type: "bridge".into(),
                timestamp: now_ms(),
                detail: Some(format!("{prefix} {}", outcome.detail)),
                attempt_count: msg.attempt_count,
            }
        };
        self.record_and_broadcast_ack(ack)
    }

    /// Exact-harness clients are reachable only through their live WS connection.
    pub(crate) fn route_for(&self, entry: &RegistryEntry) -> Route {
        if entry.registration.entry_type.as_deref() == Some("client")
            && entry
                .registration
                .session
                .as_ref()
                .is_some_and(|s| self.connectors.by_id(&s.client).is_some())
        {
            Route::NativeOnly
        } else {
            Route::InboxAllowed
        }
    }

    async fn registered_route(&self, id: Option<&str>) -> Route {
        let agents = self.agents.read().await;
        id.and_then(|id| agents.get(id))
            .map(|entry| self.route_for(entry))
            .unwrap_or(Route::InboxAllowed)
    }

    /// V1 sends and explicit replies can target a real inbox without a live agent.
    pub(crate) async fn checked_route(
        &self,
        id: Option<&str>,
        identity: &str,
    ) -> Result<Route, (StatusCode, String)> {
        let route = self.registered_route(id).await;
        if let Some(err) = self
            .offline_target_error(id, identity)
            .await
            .map_err(internal_error)?
        {
            return Err((StatusCode::CONFLICT, err));
        }
        Ok(route)
    }

    /// Deliver a targeted channel message on the target's own WS connection only (RC-6),
    /// never through the shared event bus that every connection reads.
    async fn push_to_agent(
        &self,
        msg: &ChannelMessage,
        to_id: &str,
        route: Route,
    ) -> anyhow::Result<ChannelDeliveryState> {
        let identity = msg.identity.as_deref().unwrap_or("global");
        // Anonymous watchers of the namespace learn that something changed, not what.
        self.publish(identity, Some(Vec::new()), "channel.message", Value::Null);
        let mut frame = json!(RegistryEvent {
            event_type: "channel.message".into(),
            timestamp: chrono::Utc::now().to_rfc3339(),
            data: json!(msg),
        });
        if let Some(drain) = self.drain.get() {
            if msg.from_agent_id == to_id && route == Route::NativeOnly {
                return self.reject_managed_route(msg, to_id, "managed native self-delivery is not supported");
            }
            if route == Route::NativeOnly {
                // Lock order matches WS confirmation and cleanup. The exact
                // registry and socket cannot change before try_send commits.
                let routes = self.agent_ws.read().await;
                let bindings = self.managed_ws_bindings.read().await;
                let agents = self.agents.read().await;
                let clients = self.ws_clients.read().await;
                if let Some(binding) = bindings.get(to_id).filter(|b| {
                    routes.get(to_id) == Some(&b.connection) && b.identity == identity
                        && agents.get(to_id).is_some_and(|e| e.healthy
                            && now_ms().saturating_sub(e.last_heartbeat) <= 60_000
                            && e.registration.url.is_empty()
                            && e.registration.identity.as_deref().unwrap_or("global") == identity
                            && e.registration.session_status.as_deref() == Some("bound")
                            && e.registration.session.as_ref().is_some_and(|s| s.client == "omp" && s.id == b.session))
                        && msg.meta.as_ref().and_then(|m| m.get("targetSessionId")).and_then(Value::as_str)
                            .is_none_or(|sid| sid == b.session)
                }) {
                    if let Some(tx) = clients.get(&binding.connection) {
                        let key = crate::drain::NativeReceipt::for_message(msg)
                            .ok_or_else(|| anyhow::anyhow!("managed live delivery requires an explicit attempt"))?;
                        let proof = match drain.reserve_native(&key) {
                            Ok(proof) => proof,
                            Err(crate::drain::NativeReservationError::AlreadyPending) =>
                                anyhow::bail!("managed Hub already holds this exact attempt; no duplicate handoff"),
                            Err(crate::drain::NativeReservationError::Unavailable) => {
                                drop(clients);
                                drop(agents);
                                drop(bindings);
                                drop(routes);
                                return self.reject_managed_route(msg, to_id, "managed Hub cannot reserve another native receipt");
                            }
                        };
                        frame["managedReceipt"] = json!({
                            "proof":proof.to_string(), "nativeSessionId":binding.session,
                            "instanceId":self.managed_instance.get().map(Uuid::to_string),
                        });
                        if tx.try_send(frame.to_string()).is_ok() {
                            return Ok(ChannelDeliveryState::Queued);
                        }
                        drain.reject_native(&key);
                    }
                }
            }
            // No managed live route falls back to an unrelated WS. Stored
            // non-session inboxes retain their independent V1 semantics.
        } else {
            let conn = self.agent_ws.read().await.get(to_id).copied();
            let tx = match conn {
                Some(id) => self.ws_clients.read().await.get(&id).cloned(),
                None => None,
            };
            if tx.is_some_and(|tx| tx.try_send(frame.to_string()).is_ok()) {
                return Ok(ChannelDeliveryState::Queued);
            }
        }
        if route == Route::NativeOnly || self.store.known_dsh_session(to_id)? {
            // The session disconnected between the liveness check and this push.
            self.record_and_broadcast_ack(ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Failed,
                actor_id: to_id.to_string(),
                actor_type: "bridge".into(),
                timestamp: now_ms(),
                detail: Some(format!(
                    "{PRE_NATIVE_FAILURE} session {to_id} disconnected or its queue was full before delivery"
                )),
                attempt_count: msg.attempt_count,
            })?;
            return Ok(ChannelDeliveryState::Failed);
        }
        // Any other target reads the stored message from its inbox (V1 contract).
        Ok(ChannelDeliveryState::Queued)
    }

    pub fn record_and_broadcast_ack(&self, ack: ChannelAck) -> anyhow::Result<()> {
        let (saved, created) = self.store.add_ack(ack)?;
        if created { self.publish_ack(&saved)?; }
        Ok(())
    }

    /// An ack is visible only to the two parties of its message.
    pub fn publish_ack(&self, ack: &ChannelAck) -> anyhow::Result<()> {
        if let Some(m) = self.store.get_message(&ack.message_id)? {
            let mut parties = vec![m.from_agent_id.clone()];
            parties.extend(m.to_agent_id.clone());
            self.publish(m.identity.as_deref().unwrap_or("global"), Some(parties), "channel.ack", json!(ack));
        }
        Ok(())
    }

    /// Local sessions as seen from `identity` (RC-5, OPUS-12). Sessions live here, or
    /// registered under this identity before, are returned as discovered. A session that
    /// only another identity ever registered is not returned. A session nobody registered
    /// is listed read-only (unbridged, not healable, so not addressable by `send`).
    pub async fn discover_sessions(&self, identity: &str) -> anyhow::Result<Vec<DiscoveredSession>> {
        let snap = self.discovery_snapshot(identity).await;
        self.sessions_from_snapshot(&snap).await
    }

    async fn discovery_snapshot(&self, identity: &str) -> SystemSnapshot {
        let live = self
            .list_agents_enriched(&AgentQuery {
                identity: Some(identity.to_string()),
                ..Default::default()
            })
            .await;
        self.capture_snapshot(live, identity)
    }

    async fn sessions_from_snapshot(
        &self,
        snap: &SystemSnapshot,
    ) -> anyhow::Result<Vec<DiscoveredSession>> {
        let identity = snap.identity.as_str();
        let mut out = Vec::new();
        let registered: HashMap<_, _> = snap.live_agents.iter()
            .map(|e| (e.registration.agent_id.as_str(), e)).collect();
        for mut s in self.connectors.discover_all(snap).await {
            if let Some(id) = s.agent_id.as_deref() {
                if let Some(entry) = registered.get(id) {
                    if entry.registration.session_status.as_deref() == Some("unbound") {
                        continue;
                    }
                    if entry.healthy && entry.ws_connected == Some(true)
                        && matches!(s.bridge_state, BridgeState::Online | BridgeState::SurrogateOnline) {
                        s.lifecycle = entry.lifecycle;
                        if asleep(entry) && entry.lifecycle.is_some_and(|l| !l.wakeable) {
                            s.heal_reason = Some("Cannot confirm this exact open session. Reconnect the client; a live process alone is insufficient.".into());
                        }
                    } else if matches!(s.bridge_state, BridgeState::Online | BridgeState::SurrogateOnline) {
                        s.healthy = false;
                        s.bridge_state = BridgeState::Unbridged;
                    }
                }
                out.push(s);
                continue;
            }
            let owners = match &s.native_session_id {
                Some(sid) => self.store.session_identities(sid)?,
                None => Vec::new(),
            };
            if owners.iter().any(|o| o == identity) {
                out.push(s);
                continue;
            }
            if !owners.is_empty() {
                continue;
            }
            s.bridge_state = BridgeState::Unbridged;
            s.healable = false;
            s.heal_reason = Some(format!(
                "never registered under identity `{identity}`; listed read-only, it cannot be healed or messaged from here"
            ));
            out.push(s);
        }
        Ok(out)
    }

    pub async fn http_mcp_endpoint(&self) -> String {
        format!("{}/mcp", self.backend_url().await.trim_end_matches('/'))
    }

    pub async fn server_status(&self, identity: &str) -> anyhow::Result<ServerStatusResponse> {
        Ok(self.status_snapshot(identity, false).await?.status)
    }

    pub(crate) async fn status_snapshot(
        &self,
        identity: &str,
        include_sessions: bool,
    ) -> anyhow::Result<StatusSnapshot> {
        let sessions = self.discover_sessions(identity).await?;
        let mut counts = StatusCounts::default();
        for s in &sessions {
            match s.lifecycle.map(|l| l.state) {
                Some(LifecycleState::Sleeping) => { counts.sleeping += 1; continue; }
                Some(LifecycleState::DeepSleep) => { counts.deep_sleep += 1; continue; }
                _ => {}
            }
            match s.bridge_state {
                BridgeState::Online => counts.online += 1,
                BridgeState::SurrogateOnline => counts.surrogates += 1,
                BridgeState::DroppedRecoverable => counts.recoverable += 1,
                BridgeState::NeedsAttach => counts.needs_attach += 1,
                BridgeState::Unbridged => counts.unbridged += 1,
            }
        }
        (counts.pending_replies, counts.suppressed_conversations) = self.store.inbox_counts(identity)?;
        counts.ws_connections = self.ws_clients.read().await.len();

        let mesh = self.tailscale.cached_snapshot().await;
        let (tailscale_listen_addr, ready_peers) = if mesh.enabled {
            let ready = mesh
                .peers
                .iter()
                .filter(|p| !p.is_self && p.bridge_state == PeerBridgeState::BridgeReady)
                .count();
            (mesh.listen_addr, Some(ready))
        } else {
            (None, None)
        };

        let status = ServerStatusResponse {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            uptime_ms: (now_ms() - self.started_at_ms).max(0),
            identity: identity.to_string(),
            counts,
            db_path: self.store.db_path().display().to_string(),
            runtime_dir: self.runtime_dir_path().display().to_string(),
            http_mcp_endpoint: self.http_mcp_endpoint().await,
            tailscale_listen_addr,
            ready_peers,
        };
        Ok(StatusSnapshot {
            status,
            sessions: include_sessions.then_some(sessions),
        })
    }

    /// Reuse the bounded registry projection, not a full process discovery.
    /// Counting a mounted PID here would advertise closed tabs as routable.
    pub async fn online_session_count_fast(&self) -> usize {
        self.list_agents_enriched(&AgentQuery {
            entry_type: Some("client".into()),
            healthy: Some(true),
            ..Default::default()
        }).await.into_iter().filter(|entry| {
            entry.ws_connected == Some(true)
                && entry.registration.session.as_ref().is_none_or(|s| !s.id.trim().is_empty())
        }).count()
    }

    pub async fn discover_sessions_federated(
        &self,
        identity: &str,
        include_peers: bool,
        peer_filter: Option<&str>,
    ) -> anyhow::Result<Vec<DiscoveredSession>> {
        let pf = peer_filter.map(str::trim).filter(|s| !s.is_empty());
        let self_pid = if include_peers || pf.is_some() {
            self.tailscale.self_peer_id().await
        } else {
            None
        };

        if let Some(filter_id) = pf {
            if filter_id == "local" || self_pid.as_deref() == Some(filter_id) {
                return self.discover_sessions(identity).await;
            }
        } else if !include_peers {
            return self.discover_sessions(identity).await;
        }

        let mut out = if pf.is_none() {
            self.discover_sessions(identity).await?
        } else {
            Vec::new()
        };

        if !self.tailscale.is_enabled() {
            return Ok(out);
        }

        let mesh = self.tailscale.status_or_refresh(false).await;
        let mut join_set = tokio::task::JoinSet::new();
        for peer in mesh.peers {
            if peer.is_self || peer.bridge_state != PeerBridgeState::BridgeReady {
                continue;
            }
            if let Some(filter_id) = pf {
                if peer.peer_id != filter_id {
                    continue;
                }
            }
            let Some(ip) = peer
                .tailscale_ips
                .iter()
                .find_map(|s| s.parse::<std::net::IpAddr>().ok())
            else {
                continue;
            };
            let ts = Arc::clone(&self.tailscale);
            let ident = identity.to_string();
            let pid = peer.peer_id.clone();
            let pdisp = peer.display_name.clone();
            join_set.spawn(async move {
                match ts.fetch_peer_sessions(ip, &ident).await {
                    Ok(remote_list) => remote_list
                        .into_iter()
                        .map(|mut s| {
                            if let Some(aid) = s.agent_id.take() {
                                s.agent_id = Some(qualify_peer_target(&pid, &aid));
                            }
                            if let Some(l) = s.lifecycle.as_mut() { l.wakeable = false; }
                            s.peer_id = Some(pid.clone());
                            s.peer_display_name = Some(pdisp.clone());
                            s.healable = false;
                            s.sidecar_path = None;
                            s.endpoint_hint = None;
                            s
                        })
                        .collect::<Vec<_>>(),
                    Err(e) => {
                        tracing::debug!("fetch_peer_sessions({pid}) degraded: {e}");
                        Vec::new()
                    }
                }
            });
        }

        while let Some(Ok(mut batch)) = join_set.join_next().await {
            out.append(&mut batch);
        }
        Ok(out)
    }

    pub async fn list_harnesses(&self, _identity: &str) -> Vec<HarnessDescriptor> {
        let base = self.backend_url().await;
        let mut list = self.connectors.descriptors(&base);
        // Enrich Antigravity / Claude installation detection dynamically when possible
        let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        for d in &mut list {
            match d.id.as_str() {
                "antigravity" => {
                    let plugin_dir = home.join(".gemini").join("config").join("plugins").join("oab");
                    if plugin_dir.exists() {
                        d.installed = true;
                        d.status_detail = format!("Plugin installed at {}", plugin_dir.display());
                    }
                }
                "claude" => {
                    let mcp_global = home.join(".claude.json");
                    if mcp_global.exists() {
                        d.installed = true;
                    }
                }
                "codex" => {
                    let cfg = home.join(".codex").join("config.toml");
                    if cfg.exists() {
                        if let Ok(raw) = std::fs::read_to_string(&cfg) {
                            if raw.contains("open-agent-bridge") {
                                d.installed = true;
                                d.status_detail = format!("Configured in {}", cfg.display());
                            }
                        }
                    }
                }
                "omp" => {
                    let ext = home.join(".omp").join("agent").join("extensions");
                    if ext.exists() {
                        d.installed = true;
                    }
                }
                _ => {}
            }
        }
        list
    }

    pub async fn setup_harness(
        &self,
        harness_id: &str,
        req: &ConnectorSetupRequest,
    ) -> Result<ConnectorSetupResponse, (StatusCode, String)> {
        if harness_id.eq_ignore_ascii_case("http-mcp") {
            let base = self.backend_url().await;
            return Ok(ConnectorSetupResponse {
                ok: true,
                harness: "http-mcp".into(),
                written_paths: vec![],
                detail: format!(
                    "Backend HTTP MCP is active at {}/mcp (no local connector files required).",
                    base.trim_end_matches('/')
                ),
            });
        }
        let Some(driver) = self.connectors.by_id(harness_id) else {
            return Err((
                StatusCode::NOT_FOUND,
                format!("Unknown harness: {harness_id}"),
            ));
        };
        if req.project_path.as_deref().is_none_or(|path| path.trim().is_empty()) {
            return Err((StatusCode::BAD_REQUEST, "projectPath is required for connector setup.".into()));
        }
        if self.drain.get().is_some() {
            return Err((StatusCode::CONFLICT,
                "Connector setup is separate from managed Hub upgrades; keep the existing installed adapter and connector resources.".into()));
        }
        let oab_bin = sibling_oab_bin()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let connectors_dir = find_connectors_dir();
        driver
            .setup(req, &oab_bin, connectors_dir.as_deref())
            .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
    }

    pub async fn update_session_metadata(
        &self,
        req: &MetadataUpdateRequest,
    ) -> Result<ClientSessionMetadata, (StatusCode, String)> {
        let identity = req.identity.as_deref().unwrap_or("global");
        let (client, session_id) = if let (Some(c), Some(sid)) = (&req.client, &req.session_id) {
            (c.clone(), sid.clone())
        } else if let Some(target) = req.target.as_deref() {
            let reg_match = self.agents.read().await.get(target).and_then(|e| {
                let reg = &e.registration;
                (reg.identity.as_deref().unwrap_or("global") == identity
                    && reg.session_status.as_deref() != Some("unbound"))
                .then_some(reg.session.as_ref())
                .flatten()
                .filter(|s| !s.id.is_empty())
                .map(|s| (s.client.clone(), s.id.clone()))
            });
            if let Some(pair) = reg_match {
                pair
            } else {
                let sessions = self
                    .discover_sessions(identity)
                    .await
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                let resolved = resolve_target(target, &sessions)
                    .map_err(|e| (StatusCode::CONFLICT, e.to_string()))?;
                let sid = resolved
                    .native_session_id
                    .clone()
                    .or_else(|| resolved.agent_id.clone())
                    .ok_or_else(|| {
                        (
                            StatusCode::CONFLICT,
                            format!("Session {} has no bound session ID yet", resolved.short_id),
                        )
                    })?;
                (resolved.harness.clone(), sid)
            }
        } else {
            return Err((
                StatusCode::BAD_REQUEST,
                "Provide `target` or both `client` and `sessionId`.".into(),
            ));
        };

        let meta = self
            .store
            .upsert_client_session_metadata(
                &client,
                identity,
                &session_id,
                req.name.as_deref(),
                req.remarks.as_deref(),
            )
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let mut updated_entries = Vec::new();
        {
            let mut guard = self.agents.write().await;
            for entry in guard.values_mut() {
                let reg = &mut entry.registration;
                if reg.identity.as_deref().unwrap_or("global") != identity {
                    continue;
                }
                if let Some(sess) = &mut reg.session {
                    if sess.client == client && sess.id == session_id {
                        if let Some(n) = &meta.name {
                            sess.name = Some(n.clone());
                            reg.name = n.clone();
                        }
                        if let Some(r) = &meta.remarks {
                            sess.remarks = Some(r.clone());
                        }
                        updated_entries.push(entry.clone());
                    }
                }
            }
        }
        for entry in updated_entries {
            let identity = entry.registration.identity.as_deref().unwrap_or("global");
            self.publish(identity, None, "agent.registered", json!(entry));
        }
        Ok(meta)
    }

    pub async fn remove_session(
        &self,
        target: &str,
        identity: &str,
    ) -> Result<Vec<String>, (StatusCode, String)> {
        let agent_owner = self
            .agents
            .read()
            .await
            .get(target)
            .map(|e| e.registration.identity.clone().unwrap_or_else(|| "global".into()));
        let surr_owner = self
            .surrogates
            .read()
            .await
            .get(target)
            .map(|s| s.identity.clone());
        if let Some(owner) = agent_owner.or(surr_owner) {
            if owner != identity {
                return Err((
                    StatusCode::CONFLICT,
                    format!("Session `{target}` belongs to another namespace and cannot be removed from `{identity}`."),
                ));
            }
            let ids = vec![target.to_string()];
            self.deregister_agent_ids(&ids).await;
            return Ok(ids);
        }

        let sessions = self
            .discover_sessions(identity)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let resolved =
            resolve_target(target, &sessions).map_err(|e| (StatusCode::CONFLICT, e.to_string()))?;
        let Some(agent_id) = resolved.agent_id.clone() else {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "Session {} ({}) is not registered in Hub (state={:?})",
                    resolved.short_id, resolved.harness, resolved.bridge_state
                ),
            ));
        };
        let ids = vec![agent_id.clone()];
        self.deregister_agent_ids(&ids).await;
        Ok(ids)
    }

    async fn broadcast_targets(
        &self,
        identity: &str,
        from_id: &str,
    ) -> anyhow::Result<Vec<(DiscoveredSession, Route)>> {
        // Use the exact same registry snapshot as discovery, including legacy agents.
        let snap = self.discovery_snapshot(identity).await;
        let routes: HashMap<&str, Route> = snap
            .live_agents
            .iter()
            .map(|entry| (entry.registration.agent_id.as_str(), self.route_for(entry)))
            .collect();
        Ok(self
            .sessions_from_snapshot(&snap)
            .await?
            .into_iter()
            .filter_map(|item| {
                let id = item.agent_id.as_deref()?;
                if id == from_id
                    || item.lifecycle.is_some_and(|l| l.state != LifecycleState::Active)
                    || !matches!(
                        item.bridge_state,
                        BridgeState::Online | BridgeState::SurrogateOnline
                    )
                {
                    return None;
                }
                let route = routes.get(id).copied().unwrap_or(Route::NativeOnly);
                Some((item, route))
            })
            .collect())
    }

    pub async fn send_v2(
        self: &Arc<Self>,
        req: SendRequest,
    ) -> Result<Value, (StatusCode, String)> {
        self.submit_send(req)
            .await
            .map(|result| result.into_json(false))
    }

    pub(crate) async fn submit_send(
        self: &Arc<Self>,
        req: SendRequest,
    ) -> Result<Submission, (StatusCode, String)> {
        let identity_owned = req.identity.as_deref().unwrap_or("global").to_string();
        let identity = identity_owned.as_str();
        if req.message.trim().is_empty() {
            return Err((StatusCode::BAD_REQUEST, "`message` must not be empty.".into()));
        }

        let expects_response = req.expects_response.unwrap_or(true);
        if req.broadcast.unwrap_or(false) {
            let from_id = req
                .from_agent_id
                .clone()
                .unwrap_or_else(|| "oab-panel".into());
            let targets = self
                .broadcast_targets(identity, &from_id)
                .await
                .map_err(internal_error)?;
            if targets.is_empty() {
                return Err((
                    StatusCode::CONFLICT,
                    format!("No live sessions available in identity `{identity}` for broadcast."),
                ));
            }
            let mut deliveries = Vec::new();
            let mut failed = 0;
            for (item, route) in targets {
                let Some(to_agent_id) = item.agent_id else {
                    continue;
                };
                let conv_id = req.conversation_id.clone().unwrap_or_else(|| {
                    deterministic_conv_id(&from_id, &to_agent_id)
                });
                let msg = ChannelMessage {
                    conversation_id: conv_id,
                    message_id: Uuid::new_v4().to_string(),
                    reply_to: None,
                    from_agent_id: from_id.clone(),
                    from_agent_name: req.from_agent_name.clone().or_else(|| Some("oab".into())),
                    to_agent_id: Some(to_agent_id.clone()),
                    task_id: None,
                    kind: ChannelMessageKind::Chat,
                    content: req.message.clone(),
                    meta: delivery_meta(item.native_session_id, req.mode),
                    created_at: now_ms(),
                    expires_at: expects_response.then(|| now_ms() + 300_000),
                    attempt_count: Some(1),
                    requires_ack: Some(true),
                    expects_response: Some(expects_response),
                    identity: Some(identity.to_string()),
                };
                let (saved, created) = self.store.create_message(msg).map_err(store_write_error)?;
                if created
                    && self.dispatch_checked(&saved, route).await.map_err(internal_error)?
                        == ChannelDeliveryState::Failed
                {
                    failed += 1;
                }
                deliveries.push(json!({ "targetAgentId": to_agent_id, "shortId": item.short_id, "message": saved }));
            }
            return Ok(Submission::Broadcast { deliveries, failed });
        }

        let remote_pair = req
            .target
            .as_deref()
            .and_then(parse_peer_target)
            .map(|(p, i)| (p.to_string(), i.to_string()));
        if let Some((peer_slug, inner_target)) = remote_pair {
            if req.session_id.is_some() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "Pass either `target` or `sessionId`, not both.".into(),
                ));
            }
            let self_pid = self.tailscale.self_peer_id().await;
            if peer_slug == "local" || self_pid.as_deref() == Some(peer_slug.as_str()) {
                let mut local_req = req;
                local_req.target = Some(inner_target);
                return Box::pin(self.submit_send(local_req)).await;
            }
            return self
                .send_to_remote_peer(&peer_slug, &inner_target, req, identity, expects_response)
                .await;
        }

        let (to_agent_id, target_native_sid, route) = self
            .resolve_send_target(
                req.target.as_deref(),
                req.session_id.as_deref(),
                req.auto_heal.unwrap_or(false),
                identity,
            )
            .await?;

        let from_agent_id = req.from_agent_id.unwrap_or_else(|| "oab-panel".into());
        let conv_id = req
            .conversation_id
            .unwrap_or_else(|| deterministic_conv_id(&from_agent_id, &to_agent_id));

        let msg = ChannelMessage {
            conversation_id: conv_id,
            message_id: Uuid::new_v4().to_string(),
            reply_to: None,
            from_agent_id,
            from_agent_name: req.from_agent_name.or_else(|| Some("oab".into())),
            to_agent_id: Some(to_agent_id.clone()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: req.message,
            meta: delivery_meta(target_native_sid, req.mode),
            created_at: now_ms(),
            expires_at: expects_response.then(|| now_ms() + 300_000),
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(expects_response),
            identity: Some(identity.to_string()),
        };

        let (saved, created) = self
            .store
            .create_message(msg)
            .map_err(store_write_error)?;
        let state = if created {
            self.dispatch_with_receipt(&saved, route)
                .await
                .map_err(internal_error)?
        } else {
            ChannelDeliveryState::Queued
        };
        Ok(Submission::direct(&saved, None, state))
    }

    /// Resolve a single send target by EXACT agentId or native session id among the
    /// sessions registered in `identity`. Nothing else is resolved. A target that is
    /// not live fails explicitly unless the caller opted into `auto_heal`, in which
    /// case the dropped session with that exact id is healed first.
    async fn resolve_send_target(
        self: &Arc<Self>,
        target: Option<&str>,
        session_id: Option<&str>,
        auto_heal: bool,
        identity: &str,
    ) -> Result<(String, Option<String>, Route), (StatusCode, String)> {
        let (query, session_only) = match (target, session_id) {
            (Some(_), Some(_)) => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "Pass either `target` or `sessionId`, not both.".into(),
                ))
            }
            (Some(t), None) => (t.trim(), false),
            (None, Some(sid)) => (sid.trim(), true),
            (None, None) => ("", false),
        };
        if query.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "An exact `target` (agentId or native session id) or `sessionId` is required unless `broadcast` is true.".into(),
            ));
        }

        let matches: Vec<RegistryEntry> = self
            .observed_agents()
            .await
            .values()
            .filter(|e| {
                let reg = &e.registration;
                reg.identity.as_deref().unwrap_or("global") == identity
                    && ((!session_only && reg.agent_id == query)
                        || reg.session.as_ref().is_some_and(|s| s.id == query))
            })
            .cloned()
            .collect();
        if matches.len() > 1 {
            let ids: Vec<&str> = matches.iter().map(|e| e.registration.agent_id.as_str()).collect();
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "`{query}` is bound to {} registered sessions ({}); refusing to guess. Pass the exact agentId.",
                    ids.len(),
                    ids.join(", ")
                ),
            ));
        }
        let offline = match matches.first() {
            Some(entry) => {
                let aid = entry.registration.agent_id.clone();
                match self.offline_target_error(Some(&aid), identity).await.map_err(internal_error)? {
                    None => {
                        let sid = entry
                            .registration
                            .session
                            .as_ref()
                            .map(|s| s.id.clone())
                            .filter(|s| !s.is_empty());
                        return Ok((aid, sid, self.route_for(entry)));
                    }
                    Some(err) if asleep(entry) || entry.registration.url == SURROGATE_URL => {
                        return Err((StatusCode::CONFLICT, err));
                    }
                    Some(err) => err,
                }
            }
            None => {
                format!(
                    "No live session in identity `{identity}` has agentId or native session id exactly `{query}`; the message was not stored. Prefixes, names, PIDs and projects are not resolved."
                )
            }
        };
        if !auto_heal {
            return Err((
                StatusCode::CONFLICT,
                format!("{offline} To recover a dropped session call heal_session(target=<exact id>) first."),
            ));
        }

        let sessions = self
            .discover_sessions(identity)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let resolved = resolve_target(query, &sessions)
            .map_err(|e| (StatusCode::CONFLICT, e.to_string()))?
            .clone();
        if !resolved.healable {
            return Err((StatusCode::CONFLICT, offline));
        }
        let (report, _) = self
            .heal_with_sessions(&sessions, Some(query), false, false, identity)
            .await;
        let healed = report.results.into_iter().next();
        let Some(aid) = healed.as_ref().and_then(|r| r.agent_id.clone()) else {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "{offline} Heal did not bring it online: {}",
                    healed.map(|r| r.detail).unwrap_or_default()
                ),
            ));
        };
        if let Some(err) = self.offline_target_error(Some(&aid), identity).await.map_err(internal_error)? {
            return Err((StatusCode::CONFLICT, err));
        }
        Ok((aid, resolved.native_session_id, Route::NativeOnly))
    }

    /// `project` (+ `clientType`) addressing, kept only for clients that are not
    /// session-bound. A project containing any exact-harness session is refused,
    /// and the match must be unique.
    pub async fn resolve_project_target(
        &self,
        project: &str,
        client_type: Option<&str>,
        identity: &str,
    ) -> Result<String, (StatusCode, String)> {
        let p = project.trim().to_lowercase();
        if p.is_empty() {
            return Err((StatusCode::BAD_REQUEST, "`project` must not be empty.".into()));
        }
        let matches: Vec<RegistryEntry> = self
            .agents
            .read()
            .await
            .values()
            .filter(|e| {
                let reg = &e.registration;
                reg.entry_type.as_deref() == Some("client")
                    && reg.identity.as_deref().unwrap_or("global") == identity
                    && (reg.project_path.to_lowercase().contains(&p)
                        || reg.project_name.to_lowercase().contains(&p))
            })
            .cloned()
            .collect();
        if matches.iter().any(|e| {
            e.registration
                .session
                .as_ref()
                .is_some_and(|s| is_exact_harness(&s.client))
        }) {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "Project `{project}` contains a Claude/Codex/OMP/Grok/Antigravity session, which must be addressed exactly. Pass clientId or sessionId from list_agents; same-directory resolution is disabled."
                ),
            ));
        }
        let typed: Vec<&RegistryEntry> = matches
            .iter()
            .filter(|e| {
                client_type.is_none_or(|ct| {
                    e.registration
                        .client_info
                        .as_ref()
                        .is_some_and(|c| c.client_name.to_lowercase().contains(&ct.to_lowercase()))
                })
            })
            .collect();
        match typed.as_slice() {
            [one] => Ok(one.registration.agent_id.clone()),
            [] => Err((
                StatusCode::CONFLICT,
                format!("No client session found for project `{project}` in identity `{identity}`."),
            )),
            many => Err((
                StatusCode::CONFLICT,
                format!(
                    "Project `{project}` matches {} sessions ({}); refusing to guess. Pass clientId.",
                    many.len(),
                    many.iter().map(|e| e.registration.agent_id.as_str()).collect::<Vec<_>>().join(", ")
                ),
            )),
        }
    }

    pub async fn reply_v2(self: &Arc<Self>, req: ReplyRequest) -> Result<Value, (StatusCode, String)> {
        self.submit_reply(req).await.map(|result| result.into_json(false))
    }

    pub(crate) async fn submit_reply(self: &Arc<Self>, req: ReplyRequest) -> Result<Submission, (StatusCode, String)> {
        let identity = req.identity.as_deref().unwrap_or("global");
        if req.message.trim().is_empty() {
            return Err((StatusCode::BAD_REQUEST, "`message` must not be empty.".into()));
        }
        let sender_id = req
            .from_agent_id
            .clone()
            .unwrap_or_else(|| "oab-panel".into());

        let mut to_agent_id = req.agent_id.clone();
        let mut conv_id = req.conversation_id.clone();
        let mut reply_to = req.reply_to.clone();

        // If conversationId is specified without replyTo / agentId, inspect that conversation
        if let Some(cid) = conv_id.as_deref() {
            let internal = |e: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
            let scoped = self.conversation_in(cid, Some(identity), true).map_err(internal)?;
            if scoped.is_none() && self.store.get_conversation_ex(cid, true).map_err(internal)?.is_some() {
                return Err((
                    StatusCode::NOT_FOUND,
                    format!("Conversation {cid} not found in identity `{identity}`."),
                ));
            }
            if reply_to.is_none() {
                let Some(snap) = scoped else {
                    return Err((
                        StatusCode::NOT_FOUND,
                        format!("Conversation {cid} not found in identity `{identity}`."),
                    ));
                };
                let pending_ids: HashSet<String> = self
                    .store
                    .pending_message_ids(cid)
                    .map_err(internal)?
                    .into_iter()
                    .collect();
                let eligible: Vec<&ChannelMessage> = snap
                    .messages
                    .iter()
                    .filter(|m| {
                        pending_ids.contains(&m.message_id)
                            && m.from_agent_id != sender_id
                            && (req.from_agent_id.is_none()
                                || m.to_agent_id.as_deref().is_none()
                                || m.to_agent_id.as_deref() == Some(sender_id.as_str()))
                    })
                    .collect();
                match eligible.as_slice() {
                    [m] => {
                        reply_to = Some(m.message_id.clone());
                        if to_agent_id.is_none() {
                            to_agent_id = Some(m.from_agent_id.clone());
                        }
                    }
                    [] => {
                        return Err((
                            StatusCode::CONFLICT,
                            format!("Conversation {cid} has no pending inbound question awaiting reply."),
                        ));
                    }
                    many => {
                        let ids: Vec<&str> = many.iter().map(|m| m.message_id.as_str()).collect();
                        return Err((
                            StatusCode::CONFLICT,
                            format!(
                                "Conversation {cid} has {} pending inbound questions ({}); pass explicit `replyTo`.",
                                many.len(),
                                ids.join(", ")
                            ),
                        ));
                    }
                }
            }
        }

        // Still missing conv_id or reply_to? Auto-fill from single unambiguous pending inbound question
        if conv_id.is_none() || reply_to.is_none() {
            let convs = self
                .store
                .conversation_page(Some(identity), None, true, false, u32::MAX, 0)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            let to_filter = req.to.as_deref().map(str::to_lowercase);
            let mut candidates: Vec<(String, ChannelMessage)> = Vec::new();
            for c in &convs {
                if let Some(cid) = conv_id.as_deref() {
                    if c.conversation_id != cid {
                        continue;
                    }
                }
                let Some(snap) = self
                    .conversation_in(&c.conversation_id, Some(identity), false)
                    .map_err(internal_error)?
                else {
                    continue;
                };
                let pending_ids: HashSet<&str> = c
                    .pending_message_ids
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(String::as_str)
                    .collect();
                for m in snap.messages {
                    if !pending_ids.contains(m.message_id.as_str()) {
                        continue;
                    }
                    if m.from_agent_id == sender_id {
                        continue;
                    }
                    if req.from_agent_id.is_some()
                        && m.to_agent_id.as_deref().is_some_and(|to| to != sender_id)
                    {
                        continue;
                    }
                    if let Some(ref f) = to_filter {
                        let matches_sender = m.from_agent_id.to_lowercase().contains(f)
                            || m.from_agent_name
                                .as_deref()
                                .is_some_and(|n| n.to_lowercase().contains(f));
                        if !matches_sender {
                            continue;
                        }
                    }
                    candidates.push((c.conversation_id.clone(), m));
                }
            }
            match candidates.len() {
                0 => {
                    return Err((
                        StatusCode::CONFLICT,
                        "No pending inbound message found to auto-reply to. Pass explicit agentId/conversationId/replyTo or use `send`.".into(),
                    ));
                }
                1 => {
                    let (cid, m) = candidates.into_iter().next().unwrap();
                    if to_agent_id.is_none() {
                        to_agent_id = Some(m.from_agent_id);
                    }
                    if conv_id.is_none() {
                        conv_id = Some(cid);
                    }
                    if reply_to.is_none() {
                        reply_to = Some(m.message_id);
                    }
                }
                n => {
                    let listing: Vec<String> = candidates
                        .iter()
                        .map(|(cid, m)| format!("- from={} conv={} msg={}", m.from_agent_id, cid, m.message_id))
                        .collect();
                    return Err((
                        StatusCode::CONFLICT,
                        format!(
                            "Multiple pending inbound questions ({n}); specify `conversationId` and `replyTo`:\n{}",
                            listing.join("\n")
                        ),
                    ));
                }
            }
        }

        let orig_id = reply_to
            .clone()
            .ok_or_else(|| (StatusCode::CONFLICT, "`replyTo` is required.".into()))?;
        let final_conv = match conv_id {
            Some(c) => c,
            None => self
                .store
                .get_message(&orig_id)
                .map_err(internal_error)?
                .map(|m| m.conversation_id)
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        format!("replyTo {orig_id} not found in identity `{identity}`."),
                    )
                })?,
        };
        let (orig_sender_id, original_attempt) =
            self.check_reply_binding(&orig_id, &final_conv, &sender_id, req.from_agent_id.is_some(), identity)?;
        if let Some(explicit_to) = to_agent_id.as_deref() {
            if explicit_to != orig_sender_id {
                return Err((
                    StatusCode::CONFLICT,
                    format!(
                        "Reply target `{explicit_to}` does not match original sender `{orig_sender_id}` of message {orig_id}."
                    ),
                ));
            }
        }
        let mut target_id = orig_sender_id;

        if let Some((peer_slug, remote_inner)) = parse_peer_target(&target_id) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer_slug != "local" && self_pid.as_deref() != Some(peer_slug) {
                return self
                    .reply_to_remote_peer(
                        peer_slug,
                        remote_inner,
                        &target_id,
                        &orig_id,
                        &final_conv,
                        original_attempt,
                        &sender_id,
                        req.from_agent_id.is_some(),
                        req.from_agent_name,
                        req.message,
                        identity,
                    )
                    .await;
            }
            target_id = remote_inner.to_string();
        }

        let route = self.checked_route(Some(&target_id), identity).await?;

        let msg = ChannelMessage {
            conversation_id: final_conv.clone(),
            message_id: Uuid::new_v4().to_string(),
            reply_to: Some(orig_id.clone()),
            from_agent_id: sender_id.clone(),
            from_agent_name: req.from_agent_name.or_else(|| Some("oab".into())),
            to_agent_id: Some(target_id.clone()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: req.message,
            meta: None,
            created_at: now_ms(),
            expires_at: None,
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(false),
            identity: Some(identity.to_string()),
        };
        let answered_ack = ChannelAck {
            conversation_id: final_conv,
            message_id: orig_id,
            state: ChannelDeliveryState::Answered,
            actor_id: sender_id,
            actor_type: "client".into(),
            timestamp: now_ms(),
            detail: Some("replied".into()),
            attempt_count: original_attempt,
        };
        let (saved, saved_ack, ack_created) = self
            .store
            .create_reply(msg, answered_ack)
            .map_err(store_write_error)?;
        let state = self
            .dispatch_with_receipt(&saved, route)
            .await
            .map_err(internal_error)?;
        if ack_created {
            self.publish_ack(&saved_ack).map_err(internal_error)?;
        }

        Ok(Submission::direct(&saved, None, state))
    }

    /// A reply answers a message that exists in this conversation and identity, was
    /// addressed to the replier (or to everyone), and expects a response (RC-4, OPUS-11).
    fn check_reply_binding(
        &self,
        orig_id: &str,
        conv_id: &str,
        sender_id: &str,
        enforce_recipient: bool,
        identity: &str,
    ) -> Result<(String, Option<u32>), (StatusCode, String)> {
        let orig = self
            .store
            .get_message(orig_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .filter(|m| m.conversation_id == conv_id && message_identity(m) == identity)
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    format!("replyTo {orig_id} is not a message of conversation {conv_id} in identity `{identity}`."),
                )
            })?;
        if enforce_recipient {
            if let Some(to) = orig.to_agent_id.as_deref() {
                if to != sender_id {
                    return Err((
                        StatusCode::FORBIDDEN,
                        format!("Message {orig_id} was addressed to {to}; only its recipient may answer it."),
                    ));
                }
            }
        }
        if orig.expects_response == Some(false) {
            return Err((
                StatusCode::CONFLICT,
                format!("Message {orig_id} expects no response; send a new message instead."),
            ));
        }
        Ok((orig.from_agent_id, orig.attempt_count))
    }

    /// Detach `agent_id` from WS connection `conn_id` when that connection still holds it:
    /// the connection closed or re-identified under another id. A client entry is removed
    /// (its successor registers anew); any other entry is marked unhealthy. A successor that
    /// already holds the id on another connection is left alone (RC-4).
    pub async fn release_agent_connection(&self, agent_id: &str, conn_id: usize) {
        let removed_client = {
            let mut map = self.agent_ws.write().await;
            if map.get(agent_id) != Some(&conn_id) {
                return;
            }
            map.remove(agent_id);
            if self.drain.get().is_some() {
                self.managed_ws_bindings.write().await.remove(agent_id);
                // A fresh HTTP registration can arrive before the prior
                // connection's cleanup. Route loss is already offline; never
                // delete a managed registration here on an old socket's behalf.
                return;
            }
            let mut agents = self.agents.write().await;
            if agents
                .get(agent_id)
                .is_some_and(|e| e.registration.entry_type.as_deref() == Some("client"))
            {
                agents.remove(agent_id)
            } else {
                if let Some(e) = agents.get_mut(agent_id) {
                    e.healthy = false;
                }
                None
            }
        };
        if let Some(e) = removed_client {
            let ident = e.registration.identity.unwrap_or_else(|| "global".into());
            self.publish(&ident, None, "agent.deregistered", json!({ "agentId": agent_id }));
        }
    }

    pub async fn heal_targets(
        self: &Arc<Self>,
        target: Option<&str>,
        all: bool,
        gc: bool,
        identity: &str,
    ) -> anyhow::Result<(HealReport, Option<GcReport>)> {
        let sessions = self.discover_sessions(identity).await?;
        Ok(self
            .heal_with_sessions(&sessions, target, all, gc, identity)
            .await)
    }

    pub async fn heal_with_sessions(
        self: &Arc<Self>,
        sessions: &[DiscoveredSession],
        target: Option<&str>,
        all: bool,
        gc: bool,
        identity: &str,
    ) -> (HealReport, Option<GcReport>) {
        let live_agents = self
            .list_agents_enriched(&AgentQuery {
                identity: Some(identity.to_string()),
                ..Default::default()
            })
            .await;
        let snap = self.capture_snapshot(live_agents, identity);

        let to_heal: Vec<DiscoveredSession> = if let Some(query) = target {
            match resolve_target(query, sessions) {
                Ok(s) => vec![s.clone()],
                Err(e) => {
                    let gc_rep = if gc {
                        Some(self.run_gc(identity).await)
                    } else {
                        None
                    };
                    return (
                        HealReport {
                            attempted: 1,
                            healed: 0,
                            results: vec![HealOutcome {
                                target: query.to_string(),
                                harness: "unknown".into(),
                                ok: false,
                                action: "resolve".into(),
                                detail: e.to_string(),
                                agent_id: None,
                            }],
                        },
                        gc_rep,
                    );
                }
            }
        } else if all {
            sessions
                .iter()
                .filter(|s| {
                    matches!(
                        s.bridge_state,
                        BridgeState::DroppedRecoverable | BridgeState::NeedsAttach
                    )
                })
                .cloned()
                .collect()
        } else {
            Vec::new()
        };

        let mut results = Vec::new();
        let mut healed_count = 0usize;
        for item in &to_heal {
            if item.agent_id.is_none() && !item.healable {
                results.push(HealOutcome {
                    target: item.short_id.clone(),
                    harness: item.harness.clone(),
                    ok: false,
                    action: "not_healable".into(),
                    detail: item.heal_reason.clone().unwrap_or_else(|| "session is not healable".into()),
                    agent_id: None,
                });
                continue;
            }
            let driver = self
                .connectors
                .by_id(&item.harness)
                .expect("a discovered session must have a registered connector driver");
            let plan = driver.heal(item, &snap).await;
            match plan {
                HealPlan::AlreadyOnline { agent_id } => {
                    results.push(HealOutcome {
                        target: item.short_id.clone(),
                        harness: item.harness.clone(),
                        ok: true,
                        action: "already_online".into(),
                        detail: "session is already online".into(),
                        agent_id: Some(agent_id),
                    });
                }
                HealPlan::RegisterSurrogate {
                    agent_id,
                    harness,
                    session_id,
                    project_path,
                    pid,
                    name,
                    endpoint,
                    detail,
                }
                | HealPlan::HostReboundAndSurrogate {
                    agent_id,
                    harness,
                    session_id,
                    project_path,
                    pid,
                    name,
                    endpoint,
                    detail,
                } => {
                    let candidate = SurrogateTarget {
                        mount_id: Uuid::new_v4(),
                        harness: harness.clone(), endpoint, pid,
                        identity: identity.to_string(), session_id,
                        sidecar_path: item.sidecar_path.as_ref().map(PathBuf::from),
                    };
                    // A repair plan is not a receipt. Recheck the original exact
                    // session before registering it, just as for active send/wake.
                    let mounted = if item.native_session_id.as_deref()
                        .is_some_and(|sid| sid != candidate.session_id)
                        || self.exact_presence(&candidate).await != Presence::Verified
                    {
                        Err(anyhow::anyhow!("Cannot confirm the exact open session; reconnect its MCP client"))
                    } else {
                        self.mount_surrogate(&agent_id, candidate, &project_path, name).await
                    };
                    match mounted {
                        Ok(_) => {
                            healed_count += 1;
                            results.push(HealOutcome {
                                target: item.short_id.clone(),
                                harness,
                                ok: true,
                                action: "surrogate_mounted".into(),
                                detail,
                                agent_id: Some(agent_id),
                            });
                        }
                        Err(e) => results.push(HealOutcome {
                            target: item.short_id.clone(),
                            harness,
                            ok: false,
                            action: "failed".into(),
                            detail: format!("surrogate registration failed: {e:#}"),
                            agent_id: None,
                        }),
                    }
                }
                HealPlan::NeedsManualOrHook { detail } => {
                    results.push(HealOutcome {
                        target: item.short_id.clone(),
                        harness: item.harness.clone(),
                        ok: true,
                        action: "armed_hook".into(),
                        detail,
                        agent_id: None,
                    });
                }
                HealPlan::Failed { detail } => {
                    results.push(HealOutcome {
                        target: item.short_id.clone(),
                        harness: item.harness.clone(),
                        ok: false,
                        action: "failed".into(),
                        detail,
                        agent_id: None,
                    });
                }
            }
        }

        let gc_rep = if gc {
            Some(self.run_gc(identity).await)
        } else {
            None
        };

        (
            HealReport {
                attempted: to_heal.len(),
                healed: healed_count,
                results,
            },
            gc_rep,
        )
    }

    pub async fn run_gc(&self, identity: &str) -> GcReport {
        let live_agents = self.list_agents_enriched(&AgentQuery::default()).await;
        let snap = self.capture_snapshot(live_agents, identity);
        let removed_files = self.connectors.gc_all(&snap);

        let mut removed_agents = 0usize;
        let mut details: Vec<String> = removed_files
            .iter()
            .map(|p| format!("removed stale sidecar {p}"))
            .collect();

        let candidates: Vec<_> = self
            .surrogates
            .read()
            .await
            .iter()
            .filter(|(_, mount)| mount.identity == identity)
            .map(|(aid, mount)| (aid.clone(), mount.clone()))
            .collect();
        let stale: Vec<_> = candidates
            .into_iter()
            .filter(|(_, mount)| self.check_surrogate(mount).is_err())
            .collect();
        let mut removed = Vec::new();
        if !stale.is_empty() {
            // Match lifecycle/native presence: mounts before registrations.
            let mut mounts = self.surrogates.write().await;
            let mut agents = self.agents.write().await;
            for (aid, mount) in stale {
                if mounts.get(&aid) != Some(&mount)
                    || agents.get(&aid).is_none_or(|entry| !mount.matches(&entry.registration))
                {
                    continue;
                }
                mounts.remove(&aid);
                agents.remove(&aid);
                removed.push((aid, mount.identity));
            }
        }
        for (aid, caller_identity) in removed {
            removed_agents += 1;
            details.push(format!("removed stale surrogate {aid}"));
            self.publish(&caller_identity, None, "agent.deregistered", json!({ "agentId": aid }));
        }

        GcReport {
            removed_sidecars: removed_files.len(),
            removed_agents,
            details,
        }
    }

    pub async fn resend(self: &Arc<Self>, conv: &str, id: &str, scope: Option<&str>) -> Result<ChannelMessage, (StatusCode, Value)> {
        let status = self.message_status_view(conv, id, scope).await
            .map_err(|(code, msg)| (code, json!({"error": msg})))?
            .ok_or_else(|| (StatusCode::NOT_FOUND, json!({"error": "Message not found"})))?;
        if !status.resendable {
            return Err((StatusCode::CONFLICT, json!({"error": status.resend_block_reason, "status": status})));
        }
        let internal = |e: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()}));
        // The attempt update can wait on SQLite. Retain the route we validated
        // before the write, not whatever remains in the registry afterwards.
        let target = status.to_agent_id.as_deref();
        let peer_target = target.and_then(parse_peer_target);
        let route = self
            .registered_route(peer_target.map(|(_, inner)| inner).or(target))
            .await;
        let mut msg = self
            .store
            .bump_message_attempt(id, status.attempt_count)
            .map_err(internal)?
            .ok_or_else(|| {
                (
                    StatusCode::CONFLICT,
                    json!({"error": "Message changed since classification"}),
                )
            })?;

        if let Some((peer_slug, inner_target)) = peer_target {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer_slug != "local" && self_pid.as_deref() != Some(peer_slug) {
                self.resend_to_remote_peer(peer_slug, inner_target, &msg)
                    .await
                    .map_err(|(code, m)| (code, json!({"error": m})))?;
                return Ok(msg);
            }
            msg.to_agent_id = Some(inner_target.to_string());
        }

        if self
            .dispatch_with_receipt(&msg, route)
            .await
            .map_err(internal)?
            == ChannelDeliveryState::Failed
        {
            return Err((
                StatusCode::CONFLICT,
                json!({
                    "error": "Resend attempt recorded but dispatch failed. Check message status before retrying.",
                    "messageId": id,
                    "attemptCount": msg.attempt_count,
                }),
            ));
        }
        Ok(msg)
    }

    async fn send_to_remote_peer(
        self: &Arc<Self>,
        remote_peer_id: &str,
        inner_target: &str,
        req: SendRequest,
        identity: &str,
        expects_response: bool,
    ) -> Result<Submission, (StatusCode, String)> {
        let self_pid = self.tailscale.self_peer_id().await.ok_or_else(|| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Tailscale mesh is not active on this server.".into(),
            )
        })?;

        let raw_from = req.from_agent_id.unwrap_or_else(|| "oab-panel".into());
        let local_from = match parse_peer_target(&raw_from) {
            Some((p, inner)) if p == "local" || p == self_pid => inner.to_string(),
            _ => raw_from,
        };
        if local_from.contains("::") {
            return Err((
                StatusCode::BAD_REQUEST,
                "`fromAgentId` must be a local identifier without foreign `::` peer prefix.".into(),
            ));
        }
        let qualified_from = qualify_peer_target(&self_pid, &local_from);
        let provisional_to = qualify_peer_target(remote_peer_id, inner_target);
        let conv_id = req
            .conversation_id
            .unwrap_or_else(|| deterministic_conv_id(&qualified_from, &provisional_to));
        let msg_id = Uuid::new_v4().to_string();
        let from_name = req.from_agent_name.or_else(|| Some("oab".into()));

        let deliver_req = PeerDeliverRequest {
            message_id: msg_id.clone(),
            conversation_id: conv_id.clone(),
            identity: identity.to_string(),
            origin_peer_id: self_pid,
            from_agent_id: qualified_from,
            from_agent_name: from_name.clone(),
            target: Some(inner_target.to_string()),
            session_id: None,
            content: req.message.clone(),
            mode: req.mode,
            expects_response,
            auto_heal: false,
            is_reply: false,
            reply_to: None,
            attempt_count: 1,
        };

        match self.tailscale.deliver_to_peer(remote_peer_id, &deliver_req).await {
            Ok(Err(peer_err)) => Err(peer_err),
            Err(net_err) if net_err.is_connect() => Err((
                StatusCode::BAD_GATEWAY,
                format!("Failed to connect to Tailscale peer `{remote_peer_id}`: {net_err}; the message was not stored."),
            )),
            Err(net_err) => {
                // Request was sent across TCP, response lost mid-flight: record DELIVERY_UNKNOWN
                let msg = ChannelMessage {
                    conversation_id: conv_id.clone(),
                    message_id: msg_id.clone(),
                    reply_to: None,
                    from_agent_id: local_from,
                    from_agent_name: from_name,
                    to_agent_id: Some(provisional_to.clone()),
                    task_id: None,
                    kind: ChannelMessageKind::Chat,
                    content: req.message,
                    meta: delivery_meta(None, req.mode),
                    created_at: now_ms(),
                    expires_at: expects_response.then(|| now_ms() + 300_000),
                    attempt_count: Some(1),
                    requires_ack: Some(true),
                    expects_response: Some(expects_response),
                    identity: Some(identity.to_string()),
                };
                let _ = self.store.create_message(msg).map_err(store_write_error)?;
                let _ = self.record_and_broadcast_ack(ChannelAck {
                    conversation_id: conv_id,
                    message_id: msg_id,
                    state: ChannelDeliveryState::Failed,
                    actor_id: provisional_to,
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: Some(format!("{DELIVERY_UNKNOWN} remote peer response lost: {net_err}")),
                    attempt_count: Some(1),
                });
                Err((
                    StatusCode::GATEWAY_TIMEOUT,
                    format!("Remote peer `{remote_peer_id}` timed out after transmit: {net_err}"),
                ))
            }
            Ok(Ok(peer_resp)) => {
                let final_to = peer_resp
                    .resolved_agent_id
                    .as_deref()
                    .map(|a| qualify_peer_target(remote_peer_id, a))
                    .unwrap_or(provisional_to);
                let msg = ChannelMessage {
                    conversation_id: conv_id.clone(),
                    message_id: msg_id.clone(),
                    reply_to: None,
                    from_agent_id: local_from,
                    from_agent_name: from_name,
                    to_agent_id: Some(final_to.clone()),
                    task_id: None,
                    kind: ChannelMessageKind::Chat,
                    content: req.message,
                    meta: delivery_meta(peer_resp.target_session_id, req.mode),
                    created_at: now_ms(),
                    expires_at: expects_response.then(|| now_ms() + 300_000),
                    attempt_count: Some(1),
                    requires_ack: Some(true),
                    expects_response: Some(expects_response),
                    identity: Some(identity.to_string()),
                };
                let (saved, _) = self.store.create_message(msg).map_err(store_write_error)?;
                self.record_and_broadcast_ack(ChannelAck {
                    conversation_id: conv_id,
                    message_id: msg_id,
                    state: peer_resp.delivery_state.clone(),
                    actor_id: final_to.clone(),
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: peer_resp.detail,
                    attempt_count: Some(1),
                })
                .map_err(internal_error)?;
                self.record_routed_activity(&saved, &peer_resp.delivery_state).await;
                Ok(Submission::direct(&saved, Some(remote_peer_id), peer_resp.delivery_state))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn reply_to_remote_peer(
        self: &Arc<Self>,
        remote_peer_id: &str,
        remote_inner: &str,
        qualified_target: &str,
        orig_id: &str,
        final_conv: &str,
        original_attempt: Option<u32>,
        sender_id: &str,
        explicit_sender: bool,
        from_agent_name: Option<String>,
        content: String,
        identity: &str,
    ) -> Result<Submission, (StatusCode, String)> {
        let self_pid = self.tailscale.self_peer_id().await.ok_or_else(|| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Tailscale mesh is not active on this server.".into(),
            )
        })?;

        let effective_local_sender = if explicit_sender {
            sender_id.to_string()
        } else {
            self.store
                .get_message(orig_id)
                .map_err(internal_error)?
                .and_then(|m| m.to_agent_id)
                .unwrap_or_else(|| sender_id.to_string())
        };
        let qualified_from = qualify_peer_target(&self_pid, &effective_local_sender);
        let reply_msg_id = Uuid::new_v4().to_string();
        let from_name = from_agent_name.or_else(|| Some("oab".into()));

        let deliver_req = PeerDeliverRequest {
            message_id: reply_msg_id.clone(),
            conversation_id: final_conv.to_string(),
            identity: identity.to_string(),
            origin_peer_id: self_pid,
            from_agent_id: qualified_from,
            from_agent_name: from_name.clone(),
            target: Some(remote_inner.to_string()),
            session_id: None,
            content: content.clone(),
            mode: None,
            expects_response: false,
            auto_heal: false,
            is_reply: true,
            reply_to: Some(orig_id.to_string()),
            attempt_count: 1,
        };

        // Deliver to origin peer BEFORE marking local pending question Answered.
        // Any `201 Created` (`Ok(Ok(r))`) means the origin peer already committed `create_reply`
        // (`Answered`), so we commit locally as well to prevent split-brain duplicate replies.
        let peer_resp = match self.tailscale.deliver_to_peer(remote_peer_id, &deliver_req).await {
            Ok(Ok(r)) => r,
            Ok(Err(peer_err)) => return Err(peer_err),
            Err(net_err) => {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    format!(
                        "Failed to reach origin peer `{remote_peer_id}` ({net_err}); local pending state preserved for retry."
                    ),
                ));
            }
        };

        let msg = ChannelMessage {
            conversation_id: final_conv.to_string(),
            message_id: reply_msg_id.clone(),
            reply_to: Some(orig_id.to_string()),
            from_agent_id: effective_local_sender.clone(),
            from_agent_name: from_name,
            to_agent_id: Some(qualified_target.to_string()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content,
            meta: None,
            created_at: now_ms(),
            expires_at: None,
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(false),
            identity: Some(identity.to_string()),
        };
        let answered_ack = ChannelAck {
            conversation_id: final_conv.to_string(),
            message_id: orig_id.to_string(),
            state: ChannelDeliveryState::Answered,
            actor_id: effective_local_sender,
            actor_type: "client".into(),
            timestamp: now_ms(),
            detail: Some("replied across Tailscale".into()),
            attempt_count: original_attempt,
        };
        let (saved, saved_ack, ack_created) = self
            .store
            .create_reply(msg, answered_ack)
            .map_err(store_write_error)?;
        if ack_created {
            self.publish_ack(&saved_ack).map_err(internal_error)?;
        }
        self.record_and_broadcast_ack(ChannelAck {
            conversation_id: final_conv.to_string(),
            message_id: reply_msg_id,
            state: peer_resp.delivery_state.clone(),
            actor_id: qualified_target.to_string(),
            actor_type: "peer".into(),
            timestamp: now_ms(),
            detail: peer_resp.detail,
            attempt_count: Some(1),
        })
        .map_err(internal_error)?;

        self.record_routed_activity(&saved, &peer_resp.delivery_state).await;
        Ok(Submission::direct(&saved, Some(remote_peer_id), peer_resp.delivery_state))
    }

    async fn resend_to_remote_peer(
        self: &Arc<Self>,
        remote_peer_id: &str,
        inner_target: &str,
        msg: &ChannelMessage,
    ) -> Result<(), (StatusCode, String)> {
        let self_pid = self.tailscale.self_peer_id().await.ok_or_else(|| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Tailscale mesh is not active on this server.".into(),
            )
        })?;
        let attempt = msg.attempt_count.unwrap_or(2);
        let qualified_to = qualify_peer_target(remote_peer_id, inner_target);
        let deliver_req = PeerDeliverRequest {
            message_id: msg.message_id.clone(),
            conversation_id: msg.conversation_id.clone(),
            identity: message_identity(msg).to_string(),
            origin_peer_id: self_pid.clone(),
            from_agent_id: qualify_peer_target(&self_pid, &msg.from_agent_id),
            from_agent_name: msg.from_agent_name.clone(),
            target: Some(inner_target.to_string()),
            session_id: None,
            content: msg.content.clone(),
            mode: None,
            expects_response: msg.expects_response.unwrap_or(true),
            auto_heal: false,
            is_reply: msg.reply_to.is_some(),
            reply_to: msg.reply_to.clone(),
            attempt_count: attempt,
        };

        let ack = match self.tailscale.deliver_to_peer(remote_peer_id, &deliver_req).await {
            Ok(Ok(resp)) => ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: resp.delivery_state,
                actor_id: qualified_to,
                actor_type: "peer".into(),
                timestamp: now_ms(),
                detail: resp.detail,
                attempt_count: Some(attempt),
            },
            Ok(Err((_, why))) => ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Failed,
                actor_id: qualified_to,
                actor_type: "peer".into(),
                timestamp: now_ms(),
                detail: Some(format!("{PRE_NATIVE_FAILURE} {why}")),
                attempt_count: Some(attempt),
            },
            Err(net_err) => {
                let prefix = if net_err.is_connect() {
                    PRE_NATIVE_FAILURE
                } else {
                    DELIVERY_UNKNOWN
                };
                ChannelAck {
                    conversation_id: msg.conversation_id.clone(),
                    message_id: msg.message_id.clone(),
                    state: ChannelDeliveryState::Failed,
                    actor_id: qualified_to,
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: Some(format!("{prefix} {net_err}")),
                    attempt_count: Some(attempt),
                }
            }
        };
        let outcome = ack.state.clone();
        self.record_and_broadcast_ack(ack).map_err(internal_error)?;
        self.record_routed_activity(msg, &outcome).await;
        Ok(())
    }

    pub async fn receive_peer_delivery(
        self: &Arc<Self>,
        authed: &AuthorizedPeer,
        req: PeerDeliverRequest,
    ) -> Result<PeerDeliverResponse, (StatusCode, String)> {
        if req.content.trim().is_empty()
            || req.message_id.trim().is_empty()
            || req.conversation_id.trim().is_empty()
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "`messageId`, `conversationId`, and non-empty `content` are required.".into(),
            ));
        }
        if req.origin_peer_id != authed.peer_id {
            return Err((
                StatusCode::FORBIDDEN,
                format!(
                    "originPeerId `{}` does not match authenticated Tailscale peer `{}`.",
                    req.origin_peer_id, authed.peer_id
                ),
            ));
        }
        let bare_sender = match parse_peer_target(&req.from_agent_id) {
            Some((p, inner)) if p == authed.peer_id => inner,
            Some((other, _)) => {
                return Err((
                    StatusCode::FORBIDDEN,
                    format!(
                        "fromAgentId peer prefix `{other}` does not match authenticated peer `{}`.",
                        authed.peer_id
                    ),
                ))
            }
            None => req.from_agent_id.trim(),
        };
        if bare_sender.is_empty() || bare_sender.contains("::") {
            return Err((
                StatusCode::BAD_REQUEST,
                "`fromAgentId` must be a valid single-hop sender identifier.".into(),
            ));
        }
        let qualified_from = qualify_peer_target(&authed.peer_id, bare_sender);

        // Single-hop enforcement: target on the receiving node MUST be a bare local identifier
        if req.target.as_deref().is_some_and(|t| t.contains("::")) {
            return Err((
                StatusCode::BAD_REQUEST,
                "Multi-hop peer relay targets are forbidden.".into(),
            ));
        }

        let identity = if req.identity.trim().is_empty() {
            "global"
        } else {
            req.identity.trim()
        };

        // Idempotency & resend handling if `message_id` already exists locally
        if let Some(existing) = self
            .store
            .get_message(&req.message_id)
            .map_err(internal_error)?
        {
            if existing.conversation_id != req.conversation_id
                || message_identity(&existing) != identity
            {
                return Err((
                    StatusCode::CONFLICT,
                    "messageId is already bound to a different conversation or identity.".into(),
                ));
            }
            check_peer_message_sender(&existing, &qualified_from)?;
            let cur_attempt = existing.attempt_count.unwrap_or(1);
            let latest = self.stored_ack_for_attempt(&existing).map_err(internal_error)?;
            let last_failed_resendable = latest.as_ref().is_some_and(|a| {
                a.state == ChannelDeliveryState::Failed && is_resendable_failure(a.detail.as_deref())
            });
            if !last_failed_resendable || req.attempt_count <= cur_attempt {
                return Ok(peer_replay_response(existing, latest));
            }

            let (live, reason) = self.message_target_liveness(&existing).await;
            if !live {
                return Err((
                    StatusCode::CONFLICT,
                    reason.unwrap_or_else(|| "Target session is offline.".into()),
                ));
            }
            let route = self.registered_route(existing.to_agent_id.as_deref()).await;
            // Advance attempt_count across any skipped intermediate network attempts
            let mut bumped = existing;
            let mut c = cur_attempt;
            while c < req.attempt_count {
                bumped = self
                    .store
                    .bump_message_attempt(&req.message_id, c)
                    .map_err(internal_error)?
                    .ok_or_else(|| {
                        (
                            StatusCode::CONFLICT,
                            "Concurrent attempt update on target message.".into(),
                        )
                    })?;
                c = bumped.attempt_count.unwrap_or(c + 1);
            }
            let mut ev_rx = self.event_tx.subscribe();
            let (st, det) = self
                .dispatch_peer_inbound_and_await_ack(&bumped, route, &mut ev_rx)
                .await?;
            return Ok(PeerDeliverResponse {
                accepted: st != ChannelDeliveryState::Failed,
                delivery_state: st,
                detail: det,
                resolved_agent_id: bumped.to_agent_id,
                target_session_id: None,
            });
        }

        let mut ev_rx = self.event_tx.subscribe();
        if !req.is_reply {
            let (resolved_to, target_sid, route) = self
                .resolve_send_target(
                    req.target.as_deref(),
                    req.session_id.as_deref(),
                    false,
                    identity,
                )
                .await?;
            let msg = ChannelMessage {
                conversation_id: req.conversation_id,
                message_id: req.message_id,
                reply_to: None,
                from_agent_id: qualified_from.clone(),
                from_agent_name: req
                    .from_agent_name
                    .or_else(|| Some(authed.display_name.clone())),
                to_agent_id: Some(resolved_to.clone()),
                task_id: None,
                kind: ChannelMessageKind::Chat,
                content: req.content,
                meta: delivery_meta(target_sid.clone(), req.mode),
                created_at: now_ms(),
                expires_at: req.expects_response.then(|| now_ms() + 300_000),
                attempt_count: Some(req.attempt_count.max(1)),
                requires_ack: Some(true),
                expects_response: Some(req.expects_response),
                identity: Some(identity.to_string()),
            };
            let (saved, created) = self.store.create_message(msg).map_err(store_write_error)?;
            // The preflight read can race a duplicate request during target resolution.
            // Only the insert winner owns the native dispatch for this attempt.
            if !created {
                check_peer_message_sender(&saved, &qualified_from)?;
                let latest = self.stored_ack_for_attempt(&saved).map_err(internal_error)?;
                return Ok(peer_replay_response(saved, latest));
            }
            let (st, det) = self
                .dispatch_peer_inbound_and_await_ack(&saved, route, &mut ev_rx)
                .await?;
            Ok(PeerDeliverResponse {
                accepted: st != ChannelDeliveryState::Failed,
                delivery_state: st,
                detail: det,
                resolved_agent_id: Some(resolved_to),
                target_session_id: target_sid,
            })
        } else {
            let orig_id = req.reply_to.clone().ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "`replyTo` is required when `isReply` is true.".into(),
                )
            })?;
            let orig = self
                .store
                .get_message(&orig_id)
                .map_err(internal_error)?
                .filter(|m| m.conversation_id == req.conversation_id && message_identity(m) == identity)
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        format!("Original message `{orig_id}` not found in conversation `{}`.", req.conversation_id),
                    )
                })?;
            let expected_prefix = format!("{}::", authed.peer_id);
            if !orig
                .to_agent_id
                .as_deref()
                .is_some_and(|to| to.starts_with(&expected_prefix))
            {
                return Err((
                    StatusCode::FORBIDDEN,
                    format!(
                        "Peer `{}` is not the recipient of message `{orig_id}`.",
                        authed.peer_id
                    ),
                ));
            }

            if orig.expects_response == Some(false) {
                return Err((
                    StatusCode::CONFLICT,
                    format!("Message `{orig_id}` expects no response."),
                ));
            }
            let self_pid = self.tailscale.self_peer_id().await;
            let orig_local_sender = match parse_peer_target(&orig.from_agent_id) {
                Some((p, inner)) if p == "local" || self_pid.as_deref() == Some(p) => {
                    inner.to_string()
                }
                _ => orig.from_agent_id.clone(),
            };
            if let Some(explicit_t) = req.target.as_deref().map(str::trim).filter(|s| !s.is_empty())
            {
                if explicit_t != orig_local_sender && explicit_t != orig.from_agent_id {
                    return Err((
                        StatusCode::CONFLICT,
                        format!(
                            "Reply target `{explicit_t}` does not match original sender `{orig_local_sender}`."
                        ),
                    ));
                }
            }
            let local_recipient = orig_local_sender;
            let route = self.checked_route(Some(&local_recipient), identity).await?;

            let reply_msg = ChannelMessage {
                conversation_id: req.conversation_id.clone(),
                message_id: req.message_id.clone(),
                reply_to: Some(orig_id.clone()),
                from_agent_id: qualified_from.clone(),
                from_agent_name: req
                    .from_agent_name
                    .or_else(|| Some(authed.display_name.clone())),
                to_agent_id: Some(local_recipient.clone()),
                task_id: None,
                kind: ChannelMessageKind::Chat,
                content: req.content,
                meta: None,
                created_at: now_ms(),
                expires_at: None,
                attempt_count: Some(req.attempt_count.max(1)),
                requires_ack: Some(true),
                expects_response: Some(false),
                identity: Some(identity.to_string()),
            };
            let answered_ack = ChannelAck {
                conversation_id: req.conversation_id,
                message_id: orig_id,
                state: ChannelDeliveryState::Answered,
                actor_id: qualified_from,
                actor_type: "peer".into(),
                timestamp: now_ms(),
                detail: Some("replied from remote Tailscale peer".into()),
                attempt_count: orig.attempt_count,
            };
            let (saved, saved_ack, ack_created) = self
                .store
                .create_reply(reply_msg, answered_ack)
                .map_err(store_write_error)?;
            if ack_created {
                self.publish_ack(&saved_ack).map_err(internal_error)?;
            }

            let is_registered_session = route == Route::NativeOnly
                || self.agents.read().await.contains_key(&local_recipient)
                || self.surrogates.read().await.contains_key(&local_recipient)
                || self
                    .dsh_conns
                    .read()
                    .await
                    .values()
                    .any(|c| c.identity == identity && c.sessions.contains(&local_recipient));

            let (st, det) = if is_registered_session {
                self.dispatch_peer_inbound_and_await_ack(&saved, route, &mut ev_rx)
                    .await?
            } else {
                // Non-session caller (`oab-panel`, `oab-http-mcp`, CLI): stored & published to WS watchers
                let ack = ChannelAck {
                    conversation_id: saved.conversation_id.clone(),
                    message_id: saved.message_id.clone(),
                    state: ChannelDeliveryState::DisplayedToClient,
                    actor_id: local_recipient.clone(),
                    actor_type: "inbox".into(),
                    timestamp: now_ms(),
                    detail: Some("Stored in local panel/CLI inbox".into()),
                    attempt_count: saved.attempt_count,
                };
                self.record_and_broadcast_ack(ack).map_err(internal_error)?;
                (
                    ChannelDeliveryState::DisplayedToClient,
                    Some("Stored in local panel/CLI inbox".into()),
                )
            };

            Ok(PeerDeliverResponse {
                accepted: st != ChannelDeliveryState::Failed,
                delivery_state: st,
                detail: det,
                resolved_agent_id: Some(local_recipient),
                target_session_id: None,
            })
        }
    }

    async fn dispatch_peer_inbound_and_await_ack(
        self: &Arc<Self>,
        msg: &ChannelMessage,
        route: Route,
        ev_rx: &mut broadcast::Receiver<HubEvent>,
    ) -> Result<(ChannelDeliveryState, Option<String>), (StatusCode, String)> {
        let Some(to_id) = msg.to_agent_id.as_deref() else {
            return Err((StatusCode::BAD_REQUEST, "Missing local target id".into()));
        };

        // 1. Inline surrogate delivery. A fire-and-forget pipe write stays at the bridge.
        let surr = self.surrogates.read().await.get(to_id).cloned();
        if let Some(surr) = surr {
            if self.reject_sleeping_dispatch(msg).await.map_err(internal_error)? {
                return Ok(self.latest_ack_for_attempt(msg));
            }
            if self
                .prepare_surrogate_delivery(&surr, msg, to_id)
                .await
                .map_err(internal_error)?
            {
                self.record_routed_activity(msg, &ChannelDeliveryState::DeliveredToBridge).await;
                self.finish_surrogate_delivery(&surr, msg, to_id)
                    .await
                    .map_err(internal_error)?;
            }
            return Ok(self.latest_ack_for_attempt(msg));
        }

        // 2. WS / DSH delivery + bounded wait (up to 3s) for terminal ACK from child adapter
        self.dispatch_with_receipt(msg, route)
            .await
            .map_err(internal_error)?;

        let target_attempt = msg.attempt_count.unwrap_or(1);
        let wait_res = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                match ev_rx.recv().await {
                    Ok(ev) if ev.event.event_type == "channel.ack" => {
                        if let Ok(ack) = serde_json::from_value::<ChannelAck>(ev.event.data.clone()) {
                            if ack.message_id == msg.message_id
                                && ack.attempt_count.unwrap_or(1) == target_attempt
                                && matches!(
                                    ack.state,
                                    ChannelDeliveryState::DisplayedToClient
                                        | ChannelDeliveryState::Failed
                                        | ChannelDeliveryState::Answered
                                )
                            {
                                return Some((ack.state, ack.detail));
                            }
                        }
                    }
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => break,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            None
        })
        .await;

        if let Ok(Some(found)) = wait_res {
            return Ok(found);
        }
        Ok(self.latest_ack_for_attempt(msg))
    }

    fn latest_ack_for_attempt(&self, msg: &ChannelMessage) -> (ChannelDeliveryState, Option<String>) {
        if let Ok(Some(last)) = self.stored_ack_for_attempt(msg) {
            return (last.state, last.detail);
        }
        (
            ChannelDeliveryState::DeliveredToBridge,
            Some("Dispatched to local session WS".into()),
        )
    }
}

fn check_peer_message_sender(msg: &ChannelMessage, sender: &str) -> Result<(), (StatusCode, String)> {
    if msg.from_agent_id != sender {
        return Err((
            StatusCode::FORBIDDEN,
            "messageId belongs to a different sender.".into(),
        ));
    }
    Ok(())
}

fn peer_replay_response(msg: ChannelMessage, latest: Option<ChannelAck>) -> PeerDeliverResponse {
    let (delivery_state, detail) = match latest {
        Some(ack) if ack.state == ChannelDeliveryState::Failed => (ack.state, ack.detail),
        Some(ack) => (ack.state, Some("idempotent replay".into())),
        None => (ChannelDeliveryState::Queued, Some("idempotent replay".into())),
    };
    let target_session_id = msg
        .meta
        .as_ref()
        .and_then(|meta| meta.get("targetSessionId"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    PeerDeliverResponse {
        accepted: delivery_state != ChannelDeliveryState::Failed,
        delivery_state,
        detail,
        resolved_agent_id: msg.to_agent_id,
        target_session_id,
    }
}

fn internal_error(e: anyhow::Error) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

fn store_write_error(e: anyhow::Error) -> (StatusCode, String) {
    if e.downcast_ref::<oab_store::ConversationIdentityConflict>()
        .is_some()
    {
        (StatusCode::CONFLICT, e.to_string())
    } else {
        (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
    }
}

fn message_identity(m: &ChannelMessage) -> &str {
    m.identity.as_deref().unwrap_or("global")
}

/// Namespace of a stored conversation: the identity of its latest message.
fn snapshot_identity(s: &ChannelConversationSnapshot) -> &str {
    message_identity(s.messages.last().expect("a stored conversation has at least one message"))
}

pub fn endpoint_to_transport(endpoint: &DeliveryEndpoint) -> SessionTransport {
    match endpoint {
        DeliveryEndpoint::ClaudePipe { pipe, .. } | DeliveryEndpoint::HostInboxPipe { pipe, .. } => {
            SessionTransport {
                kind: "socket".into(),
                endpoint: Some(pipe.clone()),
            }
        }
        DeliveryEndpoint::AntigravityLs { url, .. } => SessionTransport {
            kind: "http".into(),
            endpoint: Some(url.clone()),
        },
        DeliveryEndpoint::CodexWs { ws_url, .. } => SessionTransport {
            kind: "ws".into(),
            endpoint: Some(ws_url.clone()),
        },
        DeliveryEndpoint::GrokLeader { .. } => SessionTransport {
            kind: "acp".into(),
            endpoint: None,
        },
        DeliveryEndpoint::DshWs { .. } => SessionTransport {
            kind: "ws".into(),
            endpoint: None,
        },
    }
}

pub fn deterministic_conv_id(a: &str, b: &str) -> String {
    let mut pair = [a, b];
    pair.sort();
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("oab:{}:{}", pair[0], pair[1]).as_bytes(),
    )
    .to_string()
}

pub fn sibling_oab_bin() -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let candidate = exe.with_file_name(if cfg!(windows) { "oab.exe" } else { "oab" });
    if candidate.is_file() {
        Ok(candidate)
    } else {
        anyhow::bail!("sibling oab CLI executable not found at {}", candidate.display())
    }
}

#[cfg(test)]
#[tokio::test]
async fn concurrent_peer_duplicates_dispatch_once() {
    use std::future::{poll_fn, Future};
    use std::task::Poll;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("hub.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_owned());
    let registration = serde_json::from_value(json!({
        "agentId": "native", "name": "native", "entryType": "client",
        "session": {"id": "sid", "client": "codex"}, "sessionStatus": "bound"
    }))
    .unwrap();
    state.register_agent(registration).await.unwrap();
    state.agent_ws.write().await.insert("native".into(), 1);
    let (tx, mut frames) = mpsc::channel(4);
    state.ws_clients.write().await.insert(1, tx);

    let peer = AuthorizedPeer {
        peer_id: "fixture-peer".into(),
        display_name: "Fixture Peer".into(),
    };
    let request: PeerDeliverRequest = serde_json::from_value(json!({
        "conversationId": "thread", "messageId": "sample", "identity": "global",
        "originPeerId": "fixture-peer", "fromAgentId": "sender", "target": "native",
        "content": "hello", "expectsResponse": false, "autoHeal": false,
        "isReply": false, "attemptCount": 1
    }))
    .unwrap();

    let first = state.receive_peer_delivery(&peer, request.clone());
    let second = state.receive_peer_delivery(&peer, request);
    tokio::pin!(first, second);
    // Park both requests after their initial missing-row lookup, at exact-target resolution.
    let registry = state.agents.write().await;
    poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert!(state.store.get_message("sample").unwrap().is_none());
    drop(registry);

    let acknowledge = async {
        let raw = tokio::time::timeout(Duration::from_secs(3), frames.recv())
            .await
            .expect("target received a frame")
            .unwrap();
        let frame: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(frame["data"]["messageId"], "sample");
        state
            .record_and_broadcast_ack(ChannelAck {
                conversation_id: "thread".into(),
                message_id: "sample".into(),
                state: ChannelDeliveryState::DisplayedToClient,
                actor_id: "native".into(),
                actor_type: "client".into(),
                timestamp: now_ms(),
                detail: Some("fixture client acknowledged".into()),
                attempt_count: Some(1),
            })
            .unwrap();
    };
    let (first, second, ()) = tokio::join!(first, second, acknowledge);
    let replies = [first.unwrap(), second.unwrap()];
    assert!(replies.iter().all(|receipt| {
        receipt.accepted
            && receipt.resolved_agent_id.as_deref() == Some("native")
            && receipt.target_session_id.as_deref() == Some("sid")
    }));
    assert_eq!(
        replies.iter()
            .filter(|receipt| receipt.detail.as_deref() == Some("idempotent replay"))
            .count(),
        1
    );
    assert!(replies
        .iter()
        .any(|receipt| receipt.detail.as_deref() == Some("fixture client acknowledged")));
    assert!(matches!(frames.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
}

#[cfg(test)]
#[test]
fn peer_replay_preserves_receipt_evidence() {
    let msg: ChannelMessage = serde_json::from_value(json!({
        "conversationId": "thread", "messageId": "sample", "toAgentId": "native",
        "fromAgentId": "fixture-peer::sender", "createdAt": 1, "content": "hello"
    }))
    .unwrap();
    let pending = peer_replay_response(msg.clone(), None);
    assert!(pending.accepted);
    assert_eq!(pending.delivery_state, ChannelDeliveryState::Queued);

    let detail = format!("{DELIVERY_UNKNOWN} response unavailable");
    let failure = peer_replay_response(
        msg,
        Some(ChannelAck {
            conversation_id: "thread".into(),
            message_id: "sample".into(),
            state: ChannelDeliveryState::Failed,
            actor_id: "native".into(),
            actor_type: "client".into(),
            timestamp: 2,
            detail: Some(detail.clone()),
            attempt_count: Some(1),
        }),
    );
    assert!(!failure.accepted);
    assert_eq!(failure.delivery_state, ChannelDeliveryState::Failed);
    assert_eq!(failure.detail.as_deref(), Some(detail.as_str()));
}

#[cfg(test)]
#[tokio::test]
async fn resolved_route_survives_disconnect_without_changing_v1_inboxes() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("hub.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_owned());

    // A custom native ID and a generic agent ID avoid inferring the route by prefix.
    for (conn, id, entry_type) in [(1, "native", "client"), (2, "legacy", "agent")] {
        let registration = serde_json::from_value(json!({
            "agentId": id, "name": id, "entryType": entry_type,
            "session": {"id": format!("sid-{id}"), "client": "codex"},
            "sessionStatus": "bound"
        }))
        .unwrap();
        state.register_agent(registration).await.unwrap();
        state.agent_ws.write().await.insert(id.into(), conn);
    }
    let targets = state
        .broadcast_targets("global", "oab-panel")
        .await
        .unwrap();
    assert_eq!(targets.len(), 2);
    for (item, route) in targets {
        let id = item.agent_id.unwrap();
        let (_, _, direct) = state
            .resolve_send_target(Some(&id), None, false, "global")
            .await
            .unwrap();
        assert_eq!(direct, route);
        assert_eq!(state.registered_route(Some(&id)).await, route);
        let conn = state.agent_ws.read().await[&id];
        state.release_agent_connection(&id, conn).await;
        let message: ChannelMessage = serde_json::from_value(json!({
            "conversationId": "fixture", "messageId": id, "toAgentId": id,
            "fromAgentId": "oab-panel", "createdAt": now_ms(), "content": "hello", "attemptCount": 1
        }))
        .unwrap();
        let (saved, _) = state.store.create_message(message).unwrap();
        let result = state.dispatch_with_receipt(&saved, route).await.unwrap();
        let ack = state.stored_ack_for_attempt(&saved).unwrap();
        if id == "native" {
            assert_eq!(result, ChannelDeliveryState::Failed);
            assert_eq!(ack.unwrap().state, ChannelDeliveryState::Failed);
        } else {
            assert_eq!(result, ChannelDeliveryState::Queued);
            assert!(ack.is_none());
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn explicit_resend_keeps_the_id_and_reports_a_lost_native_route() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("hub.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_owned());
    for id in ["healthy", "lost"] {
        let message = serde_json::from_value(json!({
            "conversationId": "thread", "messageId": id, "toAgentId": "native",
            "fromAgentId": "oab-panel", "createdAt": now_ms(), "content": "hello",
            "attemptCount": 1, "identity": "global"
        }))
        .unwrap();
        let (saved, _) = state.store.create_message(message).unwrap();
        assert_eq!(
            state
                .dispatch_with_receipt(&saved, Route::NativeOnly)
                .await
                .unwrap(),
            ChannelDeliveryState::Failed
        );
    }

    let registration = serde_json::from_value(json!({
        "agentId": "native", "name": "native", "entryType": "client",
        "session": {"id": "sid", "client": "codex"}, "sessionStatus": "bound"
    }))
    .unwrap();
    state.register_agent(registration).await.unwrap();
    state.agent_ws.write().await.insert("native".into(), 1);
    let (tx, mut frames) = mpsc::channel(2);
    state.ws_clients.write().await.insert(1, tx);

    let sent = state
        .resend("thread", "healthy", Some("global"))
        .await
        .unwrap();
    assert_eq!(sent.message_id, "healthy");
    assert_eq!(sent.attempt_count, Some(2));
    let frame: Value = serde_json::from_str(&frames.try_recv().unwrap()).unwrap();
    assert_eq!(frame["data"]["messageId"], "healthy");
    assert_eq!(frame["data"]["attemptCount"], 2);

    // Pause dispatch until after the attempt has changed, then release the
    // client. No timer or scheduler race is needed to observe the failure.
    let mut clients = state.ws_clients.write().await;
    let retry = state.resend("thread", "lost", Some("global"));
    tokio::pin!(retry);
    assert!(futures_util::poll!(&mut retry).is_pending());
    assert_eq!(
        state
            .store
            .get_message("lost")
            .unwrap()
            .unwrap()
            .attempt_count,
        Some(2)
    );
    state.release_agent_connection("native", 1).await;
    clients.remove(&1);
    drop(clients);
    let (code, error) = retry.await.unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(error["attemptCount"], 2);
    assert_eq!(error["messageId"], "lost");
    let view = state
        .message_status_view("thread", "lost", Some("global"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.state, "failed");
    assert_eq!(view.acks.len(), 2);
    assert_eq!(view.acks[1].attempt_count, Some(2));
    assert!(frames.try_recv().is_err());
}
