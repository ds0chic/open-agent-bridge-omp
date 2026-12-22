mod db;
pub(crate) mod outbound;
pub(crate) mod registry;
mod lifecycle;
mod native_presence;
use native_presence::Presence;
mod message_status;
pub(crate) mod submissions;
use oab_store::ClientRequest;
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
    RefusalProof, DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE,
};
use oab_store::{now_ms, BridgeStore};
use oab_sys::proc_tree::{find_connectors_dir, session_runtime_dir, ProcessSnapshot};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use uuid::Uuid;

fn requires_dsh(msg: &ChannelMessage) -> bool {
    msg.meta.as_ref().and_then(|m| m.get("dshOnly")).and_then(Value::as_bool) == Some(true)
}

fn delivery_meta(session_id: Option<String>, mode: Option<oab_protocol::api::DshMode>) -> Option<HashMap<String, Value>> {
    let mut meta = HashMap::new();
    if let Some(sid) = session_id { meta.insert("targetSessionId".into(), Value::String(sid)); }
    if let Some(mode) = mode { meta.insert("dshMode".into(), json!(mode)); }
    (!meta.is_empty()).then_some(meta)
}

/// Harnesses whose sessions are bound to a native session id and must be
/// addressed exactly (never by project or directory).
pub fn is_exact_harness(client: &str) -> bool {
    oab_connectors::ConnectorRegistry::new()
        .by_id(client)
        .is_some_and(|c| c.requires_exact_addressing())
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
    pub(crate) token: String,
    pub pid: Option<u32>,
    pub host: Option<String>,
    pub identity: String,
    pub process_name: String,
    pub sessions: HashSet<String>,
    pub catalog: HashSet<String>,
}

// Persist exactly the route selected before the store write. A registration
// appearing or disappearing later cannot reclassify that attempt.
pub(crate) use oab_store::ReceiptRoute as Route;

/// What a message does to the turn limit of a multi-turn conversation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// `send`. Without `multiTurn` or `maxTurns` it starts a new task.
    Send,
    /// A reply that asks back, so the chain goes on.
    Question,
    /// A reply that ends the chain.
    Answer,
}

impl Turn {
    fn reply(expects_response: bool) -> Self {
        if expects_response { Turn::Question } else { Turn::Answer }
    }
}

/// A successful write is not proof of native delivery. Preserve the original
/// JSON by default and expose the immediate dispatch result only on request.
pub(crate) enum Submission {
    Direct { body: Value, state: ChannelDeliveryState },
    Broadcast { deliveries: Vec<Value>, failed: usize },
}

impl Submission {
    fn direct(message: &ChannelMessage, peer: Option<&str>, state: ChannelDeliveryState) -> Self {
        Self::direct_with_woke(message, peer, state, false)
    }

    fn direct_with_woke(
        message: &ChannelMessage,
        peer: Option<&str>,
        state: ChannelDeliveryState,
        woke: bool,
    ) -> Self {
        let mut body = json!({
            "ok": true, "targetAgentId": message.to_agent_id, "message": message
        });
        if let Some(peer) = peer {
            body["peerId"] = json!(peer);
        }
        if woke {
            body["woke"] = json!(true);
        }
        Self::Direct { body, state }
    }

    /// The compatibility wire enum encodes uncertainty as a failed ACK.
    /// Do not let a panel mistake a lost outcome for a retryable refusal.
    pub(crate) async fn response_json(self, state: &AppState, include_receipt: bool) -> Value {
        let mut body=self.into_json(include_receipt);
        if include_receipt
            && matches!(
                body["deliveryState"].as_str(),
                Some("failed" | "unknown")
            )
        {
            let receipt=match serde_json::from_value(body["message"].clone()) {
                Ok(msg)=>state.stored_ack_for_attempt(&msg).await.ok().flatten(),
                Err(_)=>None,
            };
            body["deliveryState"]=match receipt {
                Some(a) if !oab_protocol::compat::is_unknown_failure(&a)=>json!(a.state),
                _=>json!("unknown"),
            };
        }
        body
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

pub struct AppState {
    pub(crate) drain: std::sync::OnceLock<Arc<crate::drain::Drain>>,
    pub(crate) runtime: std::sync::OnceLock<oab_sys::hub::Runtime>,
    fallback_instance: String,
    pub store: Arc<BridgeStore>,
    db_queue: db::DatabaseQueue,
    pub connectors: Arc<ConnectorRegistry>,
    pub(crate) registry: registry::Registry,
    pub event_tx: broadcast::Sender<HubEvent>,
    pub next_ws_id: AtomicUsize,
    pub shutdown_tx: mpsc::UnboundedSender<()>,
    pub started_at_ms: i64,
    #[cfg(test)]
    pub(crate) test_activity_clock: std::sync::atomic::AtomicI64,
    #[cfg(test)]
    pub(crate) test_inbox: std::sync::Mutex<HashMap<String, oab_sys::pipe_io::HostPingReply>>,
    backend_base_url: std::sync::OnceLock<String>,
    pub isolated_dirs: Option<PathBuf>,
    pub tailscale: Arc<TailscaleManager>,
    conv_rate_limiter: std::sync::Mutex<HashMap<(String, String), std::collections::VecDeque<i64>>>,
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
            runtime: std::sync::OnceLock::new(),
            fallback_instance: Uuid::new_v4().to_string(),
            store,
            db_queue: db::DatabaseQueue::new(),
            connectors: Arc::new(ConnectorRegistry::new()),
            registry: registry::Registry::default(),
            event_tx,
            next_ws_id: AtomicUsize::new(1),
            shutdown_tx,
            started_at_ms: now_ms(),
            #[cfg(test)]
            test_activity_clock: std::sync::atomic::AtomicI64::new(0),
            #[cfg(test)]
            test_inbox: std::sync::Mutex::new(HashMap::new()),
            backend_base_url: std::sync::OnceLock::new(),
            isolated_dirs,
            tailscale,
            conv_rate_limiter: std::sync::Mutex::new(HashMap::new()),
        })
    }

    pub async fn set_backend_base_url(&self, base: String) {
        let _ = self.backend_base_url.set(base);
    }

    pub async fn backend_url(&self) -> String {
        self.backend_base_url.get().cloned().unwrap_or_else(|| "http://127.0.0.1:4999".into())
    }

    pub fn runtime_dir_path(&self) -> PathBuf {
        match &self.isolated_dirs {
            Some(root) => root.join("run"),
            None => session_runtime_dir(),
        }
    }

    pub(crate) fn registered_only(&self) -> bool {
        self.profile() != "default"
    }

    pub fn capture_snapshot(&self, live: Vec<RegistryEntry>, identity: &str) -> SystemSnapshot {
        debug_assert!(!self.registered_only(), "registered-only mode must not perform host discovery");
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
    pub async fn conversation_in(
        &self,
        conv_id: &str,
        scope: Option<&str>,
        include_suppressed: bool,
    ) -> anyhow::Result<Option<ChannelConversationSnapshot>> {
        let id = conv_id.to_owned();
        let snap = self.db(move |s| s.get_conversation_ex(&id, include_suppressed)).await?;
        Ok(snap.filter(|s| scope.is_none_or(|id| snapshot_identity(s) == id)))
    }

    /// Conversation list of `scope` (`None`: unscoped V1 compat read).
    pub async fn conversations_in(
        &self,
        scope: Option<&str>,
        pending_only: bool,
        include_suppressed: bool,
    ) -> anyhow::Result<Vec<ChannelConversationListEntry>> {
        self.page(scope, None, pending_only, include_suppressed, u32::MAX, 0).await
    }

    /// Archive (`archived=true`) or revive a conversation of `scope`. Returns whether the
    /// archive state changed; a conversation of another identity is never touched.
    pub async fn set_conversation_archived(
        &self,
        conv_id: &str,
        scope: Option<&str>,
        archived: bool,
    ) -> anyhow::Result<bool> {
        let Some(snap) = self.conversation_in(conv_id, scope, true).await? else {
            return Ok(false);
        };
        let id = conv_id.to_owned();
        let changed = self.db(move |s| if archived {
            s.suppress_conversation(&id)
        } else {
            s.revive_conversation(&id)
        }).await?;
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
        self.registry.read().await.agents
            .get(agent_id)
            .map(|e| e.registration.identity.clone().unwrap_or_else(|| "global".into()))
    }

    /// Prepare storage before entering the short registry critical section.
    /// A reconnect may supply defaults; only explicit metadata writes replace
    /// an existing name or remarks.
    pub(crate) async fn prepare_entry(&self, mut reg: AgentRegistration) -> anyhow::Result<RegistryEntry> {
        let now = self.activity_now();
        self.db(move |store| {
            if let Some(session) = &mut reg.session {
                let identity = reg.identity.as_deref().unwrap_or("global");
                if reg.session_status.as_deref() != Some("unbound") && !session.id.is_empty() {
                    let persisted = store.get_client_session_metadata(&session.client, identity, &session.id)?;
                    if let Some(old) = persisted {
                        if let Some(name) = old.name {
                            reg.name.clone_from(&name);
                            session.name = Some(name);
                        }
                        if old.remarks.is_some() { session.remarks = old.remarks; }
                    } else {
                        // Register ownership, not an override. Native titles
                        // may still change on session.update. Explicit user
                        // edits (and legacy stored metadata) take precedence.
                        store.upsert_client_session_metadata(&session.client, identity, &session.id,None,None)?;
                    }
                }
            }
            let lifecycle = Self::initial_lifecycle(store, &reg, now)?;
            Ok(RegistryEntry { registration: reg, lifecycle, last_heartbeat: now_ms(), healthy: true, ws_connected: None })
        }).await
    }

    pub async fn register_agent(&self, reg: AgentRegistration) -> anyhow::Result<RegistryEntry> {
        self.register_with_mount(reg, None).await
    }

    async fn register_with_mount(&self, reg: AgentRegistration, mount: Option<SurrogateTarget>)
        -> anyhow::Result<RegistryEntry>
    {
        anyhow::ensure!(oab_protocol::compat::valid_native_id(&reg.agent_id)
            && reg.identity.as_deref().is_none_or(oab_protocol::compat::valid_native_id)
            && reg.session.as_ref().is_none_or(|s|s.id.is_empty() || oab_protocol::compat::valid_native_id(&s.id)),
            "invalid agent, identity or native session id");
        let mut entry = self.prepare_entry(reg).await?;
        let reg = &entry.registration;
        let identity = reg.identity.as_deref().unwrap_or("global");
        let mut index = self.registry.write().await;
        let mut removed = Vec::new();
        for (id, old) in &index.agents {
            let previous = &old.registration;
            let same_identity = previous.identity.as_deref().unwrap_or("global") == identity;
            if id == &reg.agent_id {
                anyhow::ensure!(same_identity, "registration belongs to another identity");
                anyhow::ensure!(previous.url != "dsh://ws", "session already belongs to DSH");
                if let Some(binding) = index.bindings.get(id) {
                    anyhow::ensure!(!binding.direct_omp && mount.is_none()
                        && reg.session.as_ref().is_some_and(|s| s.id == binding.session)
                        && reg.session.as_ref().map(|s| &s.client) == previous.session.as_ref().map(|s| &s.client),
                        "active registration cannot be replaced via HTTP");
                    // A pre-claim reconnect may repeat registration, but it
                    // cannot alter the live owner's PID, state or routing.
                    let mut current=old.clone();
                    current.lifecycle=None;
                    return Ok(current);
                }
                if index.agent_ws.contains_key(id) {
                    anyhow::ensure!(mount.is_none() && previous.session.as_ref().map(|s| (&s.client, &s.id))
                        == reg.session.as_ref().map(|s| (&s.client, &s.id)), "live route binding changed");
                }
                continue;
            }
            if !same_identity { continue; }
            let same_client = reg.entry_type.as_deref() == Some("client")
                && previous.entry_type.as_deref() == Some("client")
                && reg.session_status.as_deref() != Some("unbound")
                && previous.session_status.as_deref() != Some("unbound")
                && match (&reg.session, &previous.session) {
                    (Some(a), Some(b)) => !a.id.is_empty() && a.id == b.id && a.client == b.client,
                    (None, None) => reg.client_info.as_ref().map(|c| &c.client_name)
                        == previous.client_info.as_ref().map(|c| &c.client_name)
                        && reg.project_path == previous.project_path,
                    _ => false,
                };
            let project = reg.entry_type.as_deref().unwrap_or("agent") == "agent"
                && previous.entry_type.as_deref().unwrap_or("agent") == "agent"
                && previous.project_path == reg.project_path;
            if same_client || project {
                anyhow::ensure!(!index.bindings.contains_key(id)
                    && !(mount.is_some() && index.agent_ws.contains_key(id)), "live session already owned");
                removed.push(id.clone());
            }
        }
        for id in &removed { index.remove(id); }
        if let Some(mount) = mount {
            index.surrogates.insert(reg.agent_id.clone(), mount);
        } else {
            index.surrogates.remove(&reg.agent_id);
        }
        index.agents.insert(reg.agent_id.clone(), entry.clone());
        drop(index);
        entry.lifecycle = None; // Registration alone is not proof of transport.
        for id in removed {
            self.publish(identity, None, "agent.deregistered", json!({ "agentId": id }));
        }
        self.publish(identity, None, "agent.registered", json!(entry));
        Ok(entry)
    }

    pub async fn deregister_agent_ids(&self, ids: &[String]) -> usize {
        let mut registry = self.registry.write().await;
        let removed = ids.iter().filter_map(|id| {
            let entry = registry.remove(id)?;
            Some((entry.registration.identity.unwrap_or_else(|| "global".into()), id.clone()))
        }).collect::<Vec<_>>();
        drop(registry);
        let count = removed.len();
        self.notify_offline(removed);
        count
    }

    /// A late repair must never replace a live direct registration.
    pub async fn mount_surrogate(
        &self, agent_id: &str, surr: SurrogateTarget, project_path: &str, name: Option<String>,
    ) -> anyhow::Result<RegistryEntry> {
        let supports_surrogate = self
            .connectors
            .by_id(&surr.harness)
            .is_some_and(|c| c.supports_surrogate());
        anyhow::ensure!(
            supports_surrogate,
            "{} sessions do not support Hub surrogates (reconnect directly)",
            surr.harness
        );
        let reg = surrogate_registration(SurrogateRegistrationArgs {
            agent_id, harness: &surr.harness, session_id: &surr.session_id, project_path,
            pid: surr.pid, name, transport: endpoint_to_transport(&surr.endpoint), identity: &surr.identity,
        });
        self.register_with_mount(reg, Some(surr)).await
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
        let surr = self.registry.read().await.surrogates.get(agent_id).cloned()?;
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
        {
            let reg = self.registry.read().await;
            if reg.agent_ws.contains_key(agent_id) && identity.is_none_or(|ns| reg.agents.get(agent_id)
                .is_some_and(|e| e.registration.identity.as_deref().unwrap_or("global") == ns)) {
                return true;
            }
            if let Some(owner) = reg.dsh_session_ws.get(agent_id) {
                if let Some(conn) = reg.dsh_conns.get(owner) {
                    return reg.dsh_owner(agent_id, identity.unwrap_or(&conn.identity)).is_some();
                }
            }
            if identity.is_some_and(|ns| reg.surrogates.get(agent_id).is_some_and(|m| m.identity != ns)) {
                return false;
            }
        }
        self.surrogate_liveness(agent_id).await.is_some_and(|result| result.is_ok())
    }

    pub async fn list_agents_enriched(&self, filter: &AgentQuery) -> Vec<RegistryEntry> {
        let entries: Vec<RegistryEntry> = self.observed_agents().await.values().cloned().collect();
        let ws_only = filter.transport.as_deref() == Some("ws");
        let proofs = if ws_only {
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
                || !self.registry.read().await.agent_ws.contains_key(&reg.agent_id)) {
                continue;
            }
            let (ws_conn, live) = if reg.url == SURROGATE_URL {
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
                    self.registry.read().await.agent_ws.contains_key(&reg.agent_id)
                };
                let live = if reg.entry_type.as_deref() == Some("client") {
                    entry.healthy && ws_conn
                        && reg.session_status.as_deref() != Some("unbound")
                        && (reg.url == "dsh://ws" || now_ms().saturating_sub(entry.last_heartbeat) <= 60_000)
                } else {
                    entry.healthy
                };
                (ws_conn, live)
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
        if self.known_dsh(target_id).await? {
            if self.live_dsh_owner(target_id, identity).await.is_some() {
                return Ok(None);
            }
            return Ok(Some(format!("DSH session {target_id} is offline in this namespace; the message was not stored.")));
        }
        let target = self.registry.read().await.agents.get(target_id).cloned();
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
        self.registry.read().await.dsh_owner(id, identity)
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
        if requires_dsh(msg) {
            return (false, Some("Original DSH session is no longer connected.".into()));
        }
        let target = self.registry.read().await.agents.get(to_agent_id).cloned();
        let Some(target) = target else {
            return (false, Some(format!("Original target {to_agent_id} is offline.")));
        };
        if target.registration.identity.as_deref().unwrap_or("global") != msg_ident {
            return (false, Some(format!("Original target {to_agent_id} is offline.")));
        }
        if target.registration.entry_type.as_deref() != Some("client") {
            return (true, None);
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
            refusal: msg.attempt_count.map(RefusalProof::NotQueued),
            conversation_id: msg.conversation_id.clone(), message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::Failed, actor_id: to.into(), actor_type: "bridge".into(),
            timestamp: now_ms(), detail: Some(format!("{PRE_NATIVE_FAILURE} {reason}")),
            attempt_count: msg.attempt_count,
        }).await?;
        Ok(true)
    }

    async fn dispatch_ready(
        self: &Arc<Self>, msg: &ChannelMessage, route: Route,
    ) -> anyhow::Result<ChannelDeliveryState> {
        if let Some(to_id) = msg.to_agent_id.as_deref() {
            let dsh_only = requires_dsh(msg);
            let surr = if dsh_only { None } else { self.registry.read().await.surrogates.get(to_id).cloned() };
            if let Some(surr) = surr {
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
                let encoded = frame.to_string();
                let write = {
                    let reg = self.registry.read().await;
                    reg.dsh_owner(to_id, identity)
                        .filter(|id| *id == ws_id)
                        .and_then(|id| reg.ws_clients.get(&id))
                        .and_then(|tx| self.queue_delivery(tx, encoded, msg, outbound::Path::Dsh))
                };
                if let Some(write) = write {
                    return write.await?;
                }
                return self.refuse_before_queue(msg, "hub", "DSH connection unavailable or full").await;
            }
            if dsh_only {
                return self.refuse_before_queue(msg, to_id, "DSH target no longer connected").await;
            }
            return self.push_to_agent(msg, to_id, route).await;
        }
        // Legacy V1 untargeted events have no per-session target. Exclude
        // a mixed WS as a whole rather than leak a broadcast into a sleeper.
        let identity = message_identity(msg);
        let agents = self.observed_agents().await;
        let reg = self.registry.read().await;
        let ws = &reg.agent_ws;
        let blocked: HashSet<usize> = ws.iter()
            .filter(|(id, _)| agents.get(*id).is_some_and(asleep))
            .map(|(_, conn)| *conn).collect();
        let audience = (!blocked.is_empty()).then(|| ws.iter()
            .filter(|(_, conn)| !blocked.contains(conn))
            .map(|(id, _)| id.clone()).collect());
        self.publish(identity, audience, "channel.message", json!(msg));
        Ok(ChannelDeliveryState::Queued)
    }

    async fn refuse_before_queue(&self, msg: &ChannelMessage, to_id: &str, why: &str) -> anyhow::Result<ChannelDeliveryState> {
        self.record_and_broadcast_ack(ChannelAck {
            refusal: msg.attempt_count.map(RefusalProof::NotQueued),
            conversation_id: msg.conversation_id.clone(),
            message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::Failed,
            actor_id: to_id.to_owned(),
            actor_type: "bridge".into(),
            timestamp: now_ms(),
            detail: Some(format!("{PRE_NATIVE_FAILURE} {why}")),
            attempt_count: msg.attempt_count,
        }).await?;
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
                refusal: msg.attempt_count.map(RefusalProof::NotQueued),
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Failed,
                actor_id: to_id.to_owned(),
                actor_type: "bridge".into(),
                timestamp: now_ms(),
                detail: Some(format!("{PRE_NATIVE_FAILURE} {why}")),
                attempt_count: msg.attempt_count,
            }).await?;
            return Ok(false);
        }
        self.record_and_broadcast_ack(ChannelAck {
            refusal: None,
            conversation_id: msg.conversation_id.clone(),
            message_id: msg.message_id.clone(),
            state: ChannelDeliveryState::DeliveredToBridge,
            actor_id: to_id.to_owned(),
            actor_type: "bridge".into(),
            timestamp: now_ms(),
            detail: Some("Message received by Hub surrogate".into()),
            attempt_count: msg.attempt_count,
        }).await?;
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
        let ack = if outcome.ok && outcome.kind == PipeOutcomeKind::Accepted {
            ChannelAck {
                refusal: None,
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Accepted,
                actor_id: to_id.to_owned(),
                actor_type: "client".into(),
                timestamp: now_ms(),
                detail: Some(outcome.detail),
                attempt_count: msg.attempt_count,
            }
        } else {
            let refused = !outcome.ok && outcome.kind == PipeOutcomeKind::PreNative;
            let prefix = if refused { PRE_NATIVE_FAILURE } else { DELIVERY_UNKNOWN };
            ChannelAck {
                refusal: if refused { msg.attempt_count.map(RefusalProof::DirectAdapter) } else { None },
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
        self.record_and_broadcast_ack(ack).await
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
        let reg = self.registry.read().await;
        id.and_then(|id| reg.agents.get(id))
            .map(|entry| self.route_for(entry))
            .unwrap_or(Route::InboxAllowed)
    }

    /// V1 sends and explicit replies can target a real inbox without a live agent.
    pub(crate) async fn checked_route(
        &self,
        id: Option<&str>,
        identity: &str,
    ) -> Result<Route, (StatusCode, String)> {
        self.checked_route_for_delivery(id, identity)
            .await
            .map(|(route, _)| route)
    }

    pub(crate) async fn checked_route_for_delivery(
        &self,
        id: Option<&str>,
        identity: &str,
    ) -> Result<(Route, bool), (StatusCode, String)> {
        let route = self.registered_route(id).await;
        let Some(target_id) = id else {
            return Ok((route, false));
        };
        if let Some((peer, inner)) = parse_peer_target(target_id) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer == "local" || self_pid.as_deref() == Some(peer) {
                return Box::pin(self.checked_route_for_delivery(Some(inner), identity)).await;
            }
            if let Err((_, msg)) = self.tailscale.resolve_ready_peer(peer, false).await {
                return Err((StatusCode::CONFLICT, msg));
            }
            return Ok((route, false));
        }
        if let Some(err) = self
            .transport_error(target_id, identity)
            .await
            .map_err(internal_error)?
        {
            return Err((StatusCode::CONFLICT, err));
        }
        let woke = self.auto_reactivate_for_delivery(target_id, identity).await?;
        Ok((route, woke))
    }

    /// Deliver a targeted channel message on the target's own WS connection only (RC-6),
    /// never through the shared event bus that every connection reads.
    async fn push_to_agent(
        self: &Arc<Self>,
        msg: &ChannelMessage,
        to_id: &str,
        route: Route,
    ) -> anyhow::Result<ChannelDeliveryState> {
        let identity = msg.identity.as_deref().unwrap_or("global");
        // Anonymous watchers of the namespace learn that something changed, not what.
        self.publish(identity, Some(Vec::new()), "channel.message", Value::Null);
        // Capture a single concrete generation. A reconnect between SQLite
        // commit and queue admission may not inherit the old handoff.
        let (conn, binding) = {
            let reg = self.registry.read().await;
            (reg.agent_ws.get(to_id).copied(), reg.binding(to_id).cloned())
        };
        let mut frame = json!(RegistryEvent {
            event_type: "channel.message".into(),
            timestamp: chrono::Utc::now().to_rfc3339(),
            data: json!(msg),
        });
        if let Some(b) = &binding {
            if b.identity != identity || b.session.is_empty()
                || msg.meta.as_ref().and_then(|m|m.get("targetSessionId")).and_then(Value::as_str)
                    .is_some_and(|target| target != b.session) {
                return self.refuse_before_queue(msg, to_id, "target session changed before dispatch").await;
            }
            let proof = oab_store::DeliveryBinding {
                session_id: b.session.clone(), session_epoch: b.epoch,
                delivery_token: Uuid::new_v4().to_string(),
            };
            let (stored, pin) = (msg.clone(), proof.clone());
            anyhow::ensure!(self.db(move |db| db.pin_delivery(&stored,&pin)).await?,
                "Attempt already bound or stale; check the original status");
            if b.direct_omp {
                let attempt = msg.attempt_count.unwrap_or(1);
                frame = json!({"type":"channel.message", "conversationId":msg.conversation_id,
                    "messageId":msg.message_id, "attempt":attempt,
                    "deliveryKey":format!("{}:{attempt}",msg.message_id),
                    "content":build_injection_prompt(msg, "reply (open-agent-bridge MCP tool)",false),
                    "expectsResponse":msg.expects_response.unwrap_or(true), "actorId":to_id });
            }
            frame["targetSessionId"] = json!(proof.session_id);
            frame["sessionEpoch"] = json!(proof.session_epoch);
            frame["deliveryToken"] = json!(proof.delivery_token);
        }
        let encoded = frame.to_string();
        let path = if binding.is_some() {
            outbound::Path::Bound
        } else if route == Route::NativeOnly {
            outbound::Path::LegacyNative
        } else {
            outbound::Path::LegacyInbox
        };
        let write = {
            let reg = self.registry.read().await;
            let exact = reg.agents.get(to_id).is_some_and(|entry| {
                let agent = &entry.registration;
                agent.identity.as_deref().unwrap_or("global") == identity
                    && agent.session_status.as_deref() != Some("unbound")
                    && entry.healthy && !asleep(entry)
                    && self.route_for(entry) == route
                    && msg.meta.as_ref().and_then(|m| m.get("targetSessionId"))
                        .and_then(Value::as_str)
                        .is_none_or(|sid| agent.session.as_ref().is_some_and(|s| s.id == sid))
            });
            conn.filter(|id| exact && reg.agent_ws.get(to_id) == Some(id)
                && reg.bindings.get(to_id) == binding.as_ref())
                .and_then(|id| reg.ws_clients.get(&id))
                .and_then(|tx| self.queue_delivery(tx, encoded, msg, path))
        };
        if let Some(write) = write {
            return write.await?;
        }
        if route == Route::NativeOnly || binding.is_some() || self.known_dsh(to_id).await? {
            return self.refuse_before_queue(msg, to_id, "session disconnected or queue was full before delivery").await;
        }
        Ok(ChannelDeliveryState::Queued)
    }

    pub async fn record_and_broadcast_ack(&self, ack: ChannelAck) -> anyhow::Result<()> {
        let (saved, created) = self.db(move |db| db.add_ack(ack)).await?;
        if created { self.publish_ack(&saved).await?; }
        Ok(())
    }

    pub async fn publish_ack(&self, ack: &ChannelAck) -> anyhow::Result<()> {
        if let Some(m) = self.message(&ack.message_id).await? {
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
        Ok(self.session_inventory(identity).await?.0)
    }

    // Keep registrations and sessions from a single observation for broadcast routing.
    async fn session_inventory(
        &self, identity: &str,
    ) -> anyhow::Result<(Vec<DiscoveredSession>, Vec<RegistryEntry>)> {
        let live = self
            .list_agents_enriched(&AgentQuery {
                identity: Some(identity.to_string()),
                ..Default::default()
            }).await;
        let (sessions, live) = if self.registered_only() {
            (self.connectors.registered_sessions(identity, &live), live)
        } else {
            let snap = self.capture_snapshot(live, identity);
            (self.connectors.discover_all(&snap).await, snap.live_agents)
        };
        let missing_sids: Vec<String> = sessions
            .iter()
            .filter(|s| s.agent_id.is_none())
            .filter_map(|s| s.native_session_id.clone())
            .collect();
        let owners_by_sid = if missing_sids.is_empty() {
            HashMap::new()
        } else {
            self.db(move |s| s.session_identities_batch(&missing_sids))
                .await?
        };
        let mut out = Vec::new();
        let registered: HashMap<_, _> = live.iter()
            .map(|e| (e.registration.agent_id.as_str(), e)).collect();
        for mut s in sessions {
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
            let owners = s
                .native_session_id
                .as_deref()
                .and_then(|sid| owners_by_sid.get(sid))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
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
        Ok((out, live))
    }

    pub async fn http_mcp_endpoint(&self) -> String {
        format!("{}/mcp", self.backend_url().await.trim_end_matches('/'))
    }

    /// The existing health label, shared by status views without changing admission.
    pub(crate) fn hub_health_status(&self) -> &'static str {
        self.drain.get().map_or("ok", |gate| gate.status())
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
        let db_identity = identity.to_owned();
        (counts.pending_replies, counts.suppressed_conversations) = self.db(move |s| s.inbox_counts(&db_identity)).await?;
        let recent_links = {
            let registry = self.registry.read().await;
            counts.ws_connections = registry.ws_clients.len();
            if include_sessions { registry.links.visible_links(identity, &sessions) } else { Vec::new() }
        };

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

        let mut capabilities = vec!["client_message_id".into(), "session_v4".into()];
        if !self.registered_only() { capabilities.extend(["heal".into(), "gc".into()]); }
        let status = ServerStatusResponse {
            recent_links,
            capabilities,
            hub_sha256: self.runtime.get().map(|r|r.sha256.clone()),
            status: self.hub_health_status().into(),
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
        if self.registered_only() {
            // Driver descriptors inspect installed plugins and per-user configuration.
            return vec![oab_connectors::http_mcp_descriptor(&base)];
        }
        self.connectors.descriptors(&base)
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
            let reg_match = self.registry.read().await.agents.get(target).and_then(|e| {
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

        let (c, ns, sid, name, remarks) = (client.clone(), identity.to_owned(), session_id.clone(), req.name.clone(), req.remarks.clone());
        let meta = self.db(move |s| s.upsert_client_session_metadata(
            &c, &ns, &sid, name.as_deref(), remarks.as_deref()
        )).await.map_err(internal_error)?;

        let mut updated_entries = Vec::new();
        {
            let mut reg = self.registry.write().await;
            for entry in reg.agents.values_mut() {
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
            .registry.read().await.agents
            .get(target)
            .map(|e| e.registration.identity.clone().unwrap_or_else(|| "global".into()));
        let surr_owner = self
            .registry.read().await.surrogates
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
        include_idle: bool,
    ) -> anyhow::Result<Vec<(DiscoveredSession, Route)>> {
        // Use the exact same registry snapshot as discovery, including legacy agents.
        let (sessions, live) = self.session_inventory(identity).await?;
        let routes: HashMap<&str, Route> = live
            .iter()
            .map(|entry| (entry.registration.agent_id.as_str(), self.route_for(entry)))
            .collect();
        Ok(sessions
            .into_iter()
            .filter_map(|item| {
                let id = item.agent_id.as_deref()?;
                if id == from_id
                    || (!include_idle && item.lifecycle.is_some_and(|l| l.state != LifecycleState::Active))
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

    fn default_max_turns() -> u32 {
        std::env::var("OAB_DEFAULT_MAX_TURNS")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(20)
            .clamp(1, 200)
    }

    fn conv_rate_limit_config() -> (usize, i64) {
        let limit = std::env::var("OAB_CONV_RATE_LIMIT")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(12)
            .max(1);
        let window_secs = std::env::var("OAB_CONV_RATE_WINDOW_SECS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(60)
            .max(1);
        (limit, window_secs)
    }

    fn check_conv_rate_limit(&self, identity: &str, conv_id: &str) -> Result<(), (StatusCode, String)> {
        let (limit, window_secs) = Self::conv_rate_limit_config();
        let now = now_ms();
        let cutoff = now - window_secs * 1000;
        let mut map = self.conv_rate_limiter.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, timestamps| {
            while timestamps.front().is_some_and(|&ts| ts < cutoff) {
                timestamps.pop_front();
            }
            !timestamps.is_empty()
        });
        let deque = map
            .entry((identity.to_string(), conv_id.to_string()))
            .or_default();
        if deque.len() >= limit {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                format!("Conversation `{conv_id}` exceeded rate limit ({limit} messages per {window_secs}s)."),
            ));
        }
        deque.push_back(now);
        Ok(())
    }

    /// Returns whether this message is one turn of a multi-turn exchange.
    ///
    /// The limit stops a chain of automatic questions. It must not lock the
    /// conversation, whose ID is the same for every task between two sessions:
    /// a new task starts the count again, and a last answer is always let through.
    async fn enforce_conversation_guardrails(
        &self,
        conv_id: &str,
        identity: &str,
        turn: Turn,
        req_multi_turn: Option<bool>,
        req_max_turns: Option<u32>,
    ) -> Result<bool, (StatusCode, String)> {
        let key = || (conv_id.to_string(), identity.to_string());
        let (cid, ident) = key();
        let ctrl = self
            .db(move |db| db.get_conversation_control(&cid, &ident))
            .await
            .map_err(internal_error)?;
        if ctrl.as_ref().is_some_and(|c| c.paused && !c.at_limit()) {
            return Err((
                StatusCode::CONFLICT,
                "Conversation is paused; resume it before sending.".into(),
            ));
        }
        if req_multi_turn != Some(true) && !ctrl.as_ref().is_some_and(|c| c.multi_turn) {
            return Ok(false);
        }
        let explicit = req_multi_turn == Some(true) || req_max_turns.is_some();
        if turn == Turn::Send && !explicit {
            self.check_conv_rate_limit(identity, conv_id)?;
            let (cid, ident) = key();
            self.db(move |db| db.restart_conversation_turns(&cid, &ident))
                .await
                .map_err(store_write_error)?;
            return Ok(false);
        }
        let effective_max = req_max_turns
            .or(ctrl.as_ref().map(|c| c.max_turns))
            .unwrap_or_else(Self::default_max_turns)
            .clamp(1, 200);
        if turn != Turn::Answer && ctrl.as_ref().is_some_and(|c| c.turn_count >= effective_max) {
            let (cid, ident) = key();
            if let Err(e) = self
                .db(move |db| db.pause_conversation_at_limit(&cid, &ident, effective_max))
                .await
            {
                tracing::warn!("failed to pause conversation {conv_id} at its turn limit: {e}");
            }
            return Err((
                StatusCode::CONFLICT,
                format!("Conversation reached maxTurns limit ({effective_max}); paused. Give the last answer with `reply` and no `expectsResponse`. A person can resume the conversation; do not work around the limit."),
            ));
        }
        if ctrl.is_none() || explicit {
            let (cid, ident) = key();
            self.db(move |db| db.upsert_conversation_control(&cid, &ident, true, effective_max))
                .await
                .map_err(store_write_error)?;
        }
        self.check_conv_rate_limit(identity, conv_id)?;
        Ok(true)
    }

    async fn record_conversation_turn(&self, conv_id: &str, identity: &str) {
        let cid = conv_id.to_string();
        let ident = identity.to_string();
        if let Err(e) = self
            .db(move |db| db.increment_conversation_turn(&cid, &ident))
            .await
        {
            tracing::warn!("failed to increment conversation turn for {conv_id}: {e}");
        }
    }

    async fn scoped_missing_target_candidates(&self, identity: &str) -> Vec<String> {
        let agents = self.observed_agents().await;
        let mut live_list: Vec<String> = Vec::new();
        for entry in agents.values() {
            let reg = &entry.registration;
            if reg.identity.as_deref().unwrap_or("global") != identity || !entry.healthy {
                continue;
            }
            if reg.entry_type.as_deref() == Some("client") {
                if reg.session.as_ref().is_none_or(|s| s.id.is_empty())
                    || reg.session_status.as_deref() == Some("unbound")
                {
                    continue;
                }
                if reg.url == "dsh://ws" {
                    if self.live_dsh_owner(&reg.agent_id, identity).await.is_none() {
                        continue;
                    }
                } else if reg.url == SURROGATE_URL {
                    if !matches!(self.surrogate_liveness(&reg.agent_id).await, Some(Ok(()))) {
                        continue;
                    }
                } else if now_ms() - entry.last_heartbeat > 60_000
                    || !self.is_agent_ws_live(&reg.agent_id).await
                {
                    continue;
                }
            }
            let sid_seed = reg
                .session
                .as_ref()
                .map(|s| s.id.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(&reg.agent_id);
            let short_id = oab_protocol::compat::short_id_of(sid_seed);
            let harness = reg
                .session
                .as_ref()
                .map(|s| s.client.as_str())
                .filter(|s| !s.is_empty())
                .or_else(|| reg.client_info.as_ref().map(|c| c.client_name.as_str()))
                .unwrap_or("unknown");
            live_list.push(format!(
                "- {} (#{}, name={}, harness={})",
                reg.agent_id, short_id, reg.name, harness
            ));
            if live_list.len() >= 10 {
                break;
            }
        }
        live_list
    }

    pub async fn send_v2(
        self: &Arc<Self>,
        req: SendRequest,
    ) -> Result<Value, (StatusCode, String)> {
        self.submit_send_once(req,None)
            .await
            .map(|result| result.into_json(false))
    }

    async fn submit_new_send(
        self: &Arc<Self>,
        req: SendRequest,
        request: Option<ClientRequest>,
        local_dsh_only: bool,
    ) -> Result<Submission, (StatusCode, String)> {
        if local_dsh_only && (req.broadcast == Some(true) || req.auto_heal == Some(true)
            || req.target.as_deref().and_then(parse_peer_target).is_some()) {
            return Err((StatusCode::BAD_REQUEST, "Explicit MCP mode requires one local DSH session without broadcast, peer routing or autoHeal.".into()));
        }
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
            let include_idle = req.include_idle.unwrap_or(false);
            let targets = self
                .broadcast_targets(identity, &from_id, include_idle)
                .await
                .map_err(internal_error)?;
            if targets.is_empty() {
                return Err((
                    StatusCode::CONFLICT,
                    format!("No live sessions available in identity `{identity}` for broadcast."),
                ));
            }
            if include_idle {
                for (item, _) in &targets {
                    if item.lifecycle.is_some_and(|l| l.state != LifecycleState::Active) {
                        if let Some(aid) = item.agent_id.as_deref() {
                            let _ = self.auto_reactivate_for_delivery(aid, identity).await?;
                        }
                    }
                }
            }
            let mut messages = Vec::with_capacity(targets.len());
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
                messages.push((msg,route));
            }
            let routes = messages.iter().map(|(_,route)|*route).collect::<Vec<_>>();
            let (saved, created) = self.db(move |s| {
                if let Some(request)=request {return s.create_broadcast_once(messages,&request);}
                let saved=messages.into_iter().map(|(m,r)|s.create_routed_message(m,Some(r)).map(|(m,_)|m))
                    .collect::<anyhow::Result<Vec<_>>>()?;
                Ok((saved,true))
            }).await.map_err(store_write_error)?;
            return self.broadcast_result(saved,created.then_some(routes)).await;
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
                return Box::pin(self.submit_new_send(local_req,request,local_dsh_only)).await;
            }
            return self
                .send_to_remote_peer(&peer_slug, &inner_target, req, identity, expects_response,request)
                .await;
        }

        let (to_agent_id, target_native_sid, route, woke) = self
            .resolve_send_target(
                req.target.as_deref(),
                req.session_id.as_deref(),
                req.auto_heal.unwrap_or(false),
                identity,
            )
            .await?;

        let mut meta = delivery_meta(target_native_sid, req.mode);
        if local_dsh_only {
            if self.live_dsh_owner(&to_agent_id, identity).await.is_none() {
                return Err((StatusCode::CONFLICT, "Explicit MCP mode requires a connected local DSH session.".into()));
            }
            // Persist the destination transport with the intent: a reconnect
            // or a later manual resend cannot turn a DSH-only call into an inbox turn.
            meta.get_or_insert_with(HashMap::new).insert("dshOnly".into(), Value::Bool(true));
        }
        let from_agent_id = req.from_agent_id.unwrap_or_else(|| "oab-panel".into());
        let conv_id = req
            .conversation_id
            .unwrap_or_else(|| deterministic_conv_id(&from_agent_id, &to_agent_id));
        let multi_turn = self
            .enforce_conversation_guardrails(&conv_id, identity, Turn::Send, req.multi_turn, req.max_turns)
            .await?;

        let msg = ChannelMessage {
            conversation_id: conv_id.clone(),
            message_id: Uuid::new_v4().to_string(),
            reply_to: None,
            from_agent_id,
            from_agent_name: req.from_agent_name.or_else(|| Some("oab".into())),
            to_agent_id: Some(to_agent_id.clone()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: req.message,
            meta,
            created_at: now_ms(),
            expires_at: expects_response.then(|| now_ms() + 300_000),
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(expects_response),
            identity: Some(identity.to_string()),
        };

        let (saved, created) = self.db(move |db|
            db.create_routed_message_once(msg,Some(route),request.as_ref())).await.map_err(store_write_error)?;
        if !created { return self.replayed(&saved).await; }
        if multi_turn {
            self.record_conversation_turn(&conv_id, identity).await;
        }
        let state = self.dispatch_with_receipt(&saved,route).await.map_err(internal_error)?;
        Ok(Submission::direct_with_woke(&saved, None, state, woke))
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
    ) -> Result<(String, Option<String>, Route, bool), (StatusCode, String)> {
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
                match self.transport_error(&aid, identity).await.map_err(internal_error)? {
                    None => {
                        let woke = self.auto_reactivate_for_delivery(&aid, identity).await?;
                        let sid = entry
                            .registration
                            .session
                            .as_ref()
                            .map(|s| s.id.clone())
                            .filter(|s| !s.is_empty());
                        return Ok((aid, sid, self.route_for(entry), woke));
                    }
                    Some(err) if entry.registration.url == SURROGATE_URL => {
                        return Err((StatusCode::CONFLICT, err));
                    }
                    Some(err) => err,
                }
            }
            None => {
                let mut msg = format!(
                    "No live session in identity `{identity}` has agentId or native session id exactly `{query}`; the message was not stored. Prefixes, names, PIDs and projects are not resolved."
                );
                let candidates = self.scoped_missing_target_candidates(identity).await;
                if !candidates.is_empty() {
                    msg.push_str(&format!(
                        "\nLive sessions in identity `{identity}`:\n{}",
                        candidates.join("\n")
                    ));
                }
                msg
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
        if let Some(err) = self.transport_error(&aid, identity).await.map_err(internal_error)? {
            return Err((StatusCode::CONFLICT, err));
        }
        let woke = self.auto_reactivate_for_delivery(&aid, identity).await?;
        Ok((aid, resolved.native_session_id, Route::NativeOnly, woke))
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
            .registry.read().await.agents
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
            e.registration.session.as_ref().is_some_and(|s| {
                self.connectors
                    .by_id(&s.client)
                    .is_some_and(|c| c.requires_exact_addressing())
            })
        }) {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "Project `{project}` contains an exact-addressed session, which must be addressed exactly. Pass clientId or sessionId from list_agents; same-directory resolution is disabled."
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
        self.submit_reply_once(req,None).await.map(|result| result.into_json(false))
    }

    async fn submit_new_reply(self: &Arc<Self>, req: ReplyRequest,request:Option<ClientRequest>) -> Result<Submission, (StatusCode, String)> {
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
            let scoped = self.conversation_in(cid, Some(identity), true).await.map_err(internal)?;
            if scoped.is_none() && self.conversation_in(cid, None, true).await.map_err(internal)?.is_some() {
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
                let pending_ids: HashSet<String> = { let id = cid.to_owned(); self.db(move |s| s.pending_message_ids(&id)).await }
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
            let ns = identity.to_string();
            let cid_filter = conv_id.clone();
            let pending = self
                .db(move |s| s.pending_inbound_messages(&ns, cid_filter.as_deref()))
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            let to_filter = req.to.as_deref().map(str::to_lowercase);
            let mut candidates: Vec<(String, ChannelMessage)> = Vec::new();
            for m in pending {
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
                candidates.push((m.conversation_id.clone(), m));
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
            None => self.message(&orig_id).await
                .map_err(internal_error)?
                .map(|m| m.conversation_id)
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        format!("replyTo {orig_id} not found in identity `{identity}`."),
                    )
                })?,
        };
        let original =
            self.check_reply_binding(&orig_id, &final_conv, &sender_id, req.from_agent_id.is_some(), identity).await?;
        let multi_turn = self
            .enforce_conversation_guardrails(
                &final_conv,
                identity,
                Turn::reply(req.expects_response == Some(true)),
                req.multi_turn,
                req.max_turns,
            )
            .await?;
        if req.expects_response == Some(true) && !multi_turn {
            return Err((
                StatusCode::BAD_REQUEST,
                "`expectsResponse=true` on reply requires `multiTurn=true` on the request or conversation.".into(),
            ));
        }
        let expects_response = req.expects_response == Some(true) && multi_turn;

        let orig_sender_id = &original.from_agent_id;
        let original_attempt = original.attempt_count;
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
        let mut target_id = orig_sender_id.clone();

        if let Some((peer_slug, remote_inner)) = parse_peer_target(&target_id) {
            let self_pid = self.tailscale.self_peer_id().await;
            if peer_slug != "local" && self_pid.as_deref() != Some(peer_slug) {
                return self
                    .reply_to_remote_peer(
                        peer_slug,
                        remote_inner,
                        &original,
                        req,
                        request,
                        expects_response,
                        multi_turn,
                    )
                    .await;
            }
            target_id = remote_inner.to_string();
        }

        let (route, woke) = self
            .checked_route_for_delivery(Some(&target_id), identity)
            .await?;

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
            expires_at: expects_response.then(|| now_ms() + 300_000),
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(expects_response),
            identity: Some(identity.to_string()),
        };
        let answered_ack = ChannelAck {
            refusal: None,
            conversation_id: final_conv.clone(),
            message_id: orig_id,
            state: ChannelDeliveryState::Answered,
            actor_id: sender_id,
            actor_type: "client".into(),
            timestamp: now_ms(),
            detail: Some("replied".into()),
            attempt_count: original_attempt,
        };
        let (saved, saved_ack, ack_created) = self.db(move |db|
            db.create_routed_reply_once(msg, answered_ack, Some(route),request.as_ref())).await
            .map_err(store_write_error)?;
        if !ack_created { return self.replayed(&saved).await; }
        if multi_turn {
            self.record_conversation_turn(&final_conv, identity).await;
        }
        let state = self
            .dispatch_with_receipt(&saved, route)
            .await
            .map_err(internal_error)?;
        self.publish_ack(&saved_ack).await.map_err(internal_error)?;
        Ok(Submission::direct_with_woke(&saved, None, state, woke))
    }

    /// A reply answers a message that exists in this conversation and identity, was
    /// addressed to the replier (or to everyone), and expects a response (RC-4, OPUS-11).
    async fn check_reply_binding(
        &self,
        orig_id: &str,
        conv_id: &str,
        sender_id: &str,
        enforce_recipient: bool,
        identity: &str,
    ) -> Result<ChannelMessage, (StatusCode, String)> {
        let orig = self.message(orig_id).await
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
        Ok(orig)
    }

    /// Detach `agent_id` from WS connection `conn_id` when that connection still holds it:
    /// the connection closed or re-identified under another id. A client entry is removed
    /// (its successor registers anew); any other entry is marked unhealthy. A successor that
    /// already holds the id on another connection is left alone (RC-4).
    pub async fn release_agent_connection(&self, agent_id: &str, conn_id: usize) {
        let removed = self.registry.write().await.release(agent_id, conn_id);
        if let Some(identity) = removed {
            self.notify_offline(vec![(identity, agent_id.to_owned())]);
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
        if self.registered_only() {
            let report = HealReport {
                attempted: 0,
                healed: 0,
                results: vec![HealOutcome {
                    target: target.unwrap_or("*").into(),
                    harness: "hub".into(),
                    ok: false,
                    action: "registered_only".into(),
                    detail: "Host discovery and healing are disabled; reconnect the client directly.".into(),
                    agent_id: None,
                }],
            };
            return (report, None);
        }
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
        if self.registered_only() {
            return GcReport {
                removed_sidecars: 0,
                removed_agents: 0,
                details: vec!["Host cleanup disabled for this isolated profile.".into()],
            };
        }
        let live_agents = self.list_agents_enriched(&AgentQuery::default()).await;
        let snap = self.capture_snapshot(live_agents, identity);
        let removed_files = self.connectors.gc_all(&snap);

        let mut removed_agents = 0usize;
        let mut details: Vec<String> = removed_files
            .iter()
            .map(|p| format!("removed stale sidecar {p}"))
            .collect();

        let candidates: Vec<_> = self
            .registry.read().await.surrogates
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
            let mut r = self.registry.write().await;
            for (aid, mount) in stale {
                if r.surrogates.get(&aid) != Some(&mount)
                    || r.agents.get(&aid).is_none_or(|entry| !mount.matches(&entry.registration))
                {
                    continue;
                }
                r.remove(&aid);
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
        let mut msg = {
            let (id, n)=(id.to_owned(),status.attempt_count);
            self.db(move |s| s.advance_routed_attempt(&id, n, n.saturating_add(1), Some(route))).await
        }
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

        let dispatch_state = self
            .dispatch_with_receipt(&msg, route)
            .await
            .map_err(internal)?;
        if matches!(
            dispatch_state,
            ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown
        ) {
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
        request:Option<ClientRequest>,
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
        let multi_turn = self
            .enforce_conversation_guardrails(&conv_id, identity, Turn::Send, req.multi_turn, req.max_turns)
            .await?;
        let msg_id = submissions::peer_message_id(&self_pid, request.as_ref());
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

        let msg = ChannelMessage {
            conversation_id: conv_id.clone(),
            message_id: msg_id.clone(),
            reply_to: None,
            from_agent_id: request
                .as_ref()
                .map(|r| r.actor_id.clone())
                .unwrap_or(local_from),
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
        let msg_clone = msg.clone();
        let req_clone = request.clone();
        let (saved, created) = self
            .db(move |db| db.create_routed_message_once(msg_clone, None, req_clone.as_ref()))
            .await
            .map_err(store_write_error)?;
        if !created {
            return self.replayed(&saved).await;
        }
        if multi_turn {
            self.record_conversation_turn(&conv_id, identity).await;
        }

        match self.tailscale.deliver_to_peer(remote_peer_id, &deliver_req).await {
            Ok(Ok(peer_resp)) => {
                let peer_resp = untrusted_peer_delivery(peer_resp);
                let final_to = peer_resp
                    .resolved_agent_id
                    .as_deref()
                    .map(|a| qualify_peer_target(remote_peer_id, a))
                    .unwrap_or(provisional_to);
                self.record_and_broadcast_ack(ChannelAck {
                    refusal: None,
                    conversation_id: conv_id,
                    message_id: msg_id,
                    state: peer_resp.delivery_state.clone(),
                    actor_id: final_to,
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: peer_resp.detail,
                    attempt_count: Some(1),
                })
                .await
                .map_err(internal_error)?;
                self.record_routed_activity(&saved, &peer_resp.delivery_state).await;
                Ok(Submission::direct(&saved, Some(remote_peer_id), peer_resp.delivery_state))
            }
            Ok(Err(peer_err)) => {
                let (state, refusal, detail, http_err) =
                    classify_peer_deliver_err(remote_peer_id, 1, Ok(peer_err));
                let _ = self
                    .record_and_broadcast_ack(ChannelAck {
                        refusal,
                        conversation_id: conv_id,
                        message_id: msg_id,
                        state,
                        actor_id: provisional_to,
                        actor_type: "peer".into(),
                        timestamp: now_ms(),
                        detail: Some(detail),
                        attempt_count: Some(1),
                    })
                    .await;
                Err(http_err)
            }
            Err(net_err) => {
                let (state, refusal, detail, http_err) =
                    classify_peer_deliver_err(remote_peer_id, 1, Err(net_err));
                let _ = self
                    .record_and_broadcast_ack(ChannelAck {
                        refusal,
                        conversation_id: conv_id,
                        message_id: msg_id,
                        state,
                        actor_id: provisional_to,
                        actor_type: "peer".into(),
                        timestamp: now_ms(),
                        detail: Some(detail),
                        attempt_count: Some(1),
                    })
                    .await;
                Err(http_err)
            }
        }
    }

    async fn reply_to_remote_peer(
        self: &Arc<Self>,
        remote_peer_id: &str,
        remote_inner: &str,
        original: &ChannelMessage,
        req: ReplyRequest,
        request: Option<ClientRequest>,
        expects_response: bool,
        multi_turn: bool,
    ) -> Result<Submission, (StatusCode, String)> {
        let self_pid = self.tailscale.self_peer_id().await.ok_or_else(|| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Tailscale mesh is not active on this server.".into(),
            )
        })?;

        // Use the same scoped question checked by check_reply_binding. The
        // panel owns its retry key, not the identity of the actual replier.
        let mut recipient = original.to_agent_id.clone();
        if req.from_agent_id.is_none() {
            // The legacy implicit reply must not bypass a live V4 or DSH
            // principal's credential requirement by omitting fromAgentId.
            let mut scope = original.identity.clone();
            self.bind_actor(None, &mut recipient, &mut scope).await
                .map_err(|code| (code, "The original recipient requires a bound reply.".into()))?;
        }
        let sender = recipient
            .filter(|id| oab_protocol::compat::valid_native_id(id)
                && !id.trim().is_empty() && !id.contains("::"))
            .ok_or_else(|| (StatusCode::CONFLICT, "Missing exact local reply actor.".into()))?;
        let msg = ChannelMessage {
            conversation_id: original.conversation_id.clone(),
            message_id: submissions::peer_message_id(&self_pid, request.as_ref()),
            reply_to: Some(original.message_id.clone()),
            from_agent_id: sender.clone(),
            from_agent_name: req.from_agent_name.or_else(|| Some("oab".into())),
            to_agent_id: Some(original.from_agent_id.clone()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: req.message,
            meta: None,
            created_at: now_ms(),
            expires_at: expects_response.then(|| now_ms() + 300_000),
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(expects_response),
            identity: Some(message_identity(original).to_owned()),
        };
        if let Some(key) = &request {
            key.check_peer_reply(original, &msg).map_err(store_write_error)?;
        }
        let deliver_req = PeerDeliverRequest {
            message_id: msg.message_id.clone(),
            conversation_id: msg.conversation_id.clone(),
            identity: message_identity(original).to_owned(),
            from_agent_id: qualify_peer_target(&self_pid, &sender),
            origin_peer_id: self_pid,
            from_agent_name: msg.from_agent_name.clone(),
            target: Some(remote_inner.to_string()),
            session_id: None,
            content: msg.content.clone(),
            mode: None,
            expects_response,
            auto_heal: false,
            is_reply: true,
            reply_to: msg.reply_to.clone(),
            attempt_count: 1,
        };

        let msg_clone = msg.clone();
        let orig_id = original.message_id.clone();
        let orig_attempt = original.attempt_count;
        let req_clone = request.clone();
        let (saved, created) = self
            .db(move |db| {
                db.create_pending_peer_reply_once(
                    msg_clone,
                    &orig_id,
                    orig_attempt,
                    req_clone.as_ref(),
                )
            })
            .await
            .map_err(store_write_error)?;
        if !created {
            return self.replayed(&saved).await;
        }
        if multi_turn {
            self.record_conversation_turn(&original.conversation_id, message_identity(original))
                .await;
        }

        // The peer committed the reply before its success response. A
        // peer-local native witness cannot prove insertion here, but it
        // must not turn that committed reply back into a pending question.
        let peer_resp = match self.tailscale.deliver_to_peer(remote_peer_id, &deliver_req).await {
            Ok(Ok(r)) => untrusted_peer_delivery(r),
            Ok(Err(peer_err)) => {
                let (state, refusal, detail, http_err) =
                    classify_peer_deliver_err(remote_peer_id, 1, Ok(peer_err));
                let _ = self
                    .record_and_broadcast_ack(ChannelAck {
                        refusal,
                        conversation_id: saved.conversation_id.clone(),
                        message_id: saved.message_id.clone(),
                        state,
                        actor_id: original.from_agent_id.clone(),
                        actor_type: "peer".into(),
                        timestamp: now_ms(),
                        detail: Some(detail),
                        attempt_count: Some(1),
                    })
                    .await;
                return Err(http_err);
            }
            Err(net_err) => {
                let (state, refusal, detail, http_err) =
                    classify_peer_deliver_err(remote_peer_id, 1, Err(net_err));
                let _ = self
                    .record_and_broadcast_ack(ChannelAck {
                        refusal,
                        conversation_id: saved.conversation_id.clone(),
                        message_id: saved.message_id.clone(),
                        state,
                        actor_id: original.from_agent_id.clone(),
                        actor_type: "peer".into(),
                        timestamp: now_ms(),
                        detail: Some(detail),
                        attempt_count: Some(1),
                    })
                    .await;
                return Err(http_err);
            }
        };
        let saved_id = saved.message_id.clone();
        let _ = self.db(move |db| db.confirm_peer_reply(&saved_id)).await;
        let answered_ack = ChannelAck {
            refusal: None,
            conversation_id: original.conversation_id.clone(),
            message_id: original.message_id.clone(),
            state: ChannelDeliveryState::Answered,
            actor_id: sender,
            actor_type: "client".into(),
            timestamp: now_ms(),
            detail: Some("replied across Tailscale".into()),
            attempt_count: original.attempt_count,
        };
        self.record_and_broadcast_ack(answered_ack)
            .await
            .map_err(internal_error)?;
        self.record_and_broadcast_ack(ChannelAck {
            refusal: None,
            conversation_id: saved.conversation_id.clone(),
            message_id: saved.message_id.clone(),
            state: peer_resp.delivery_state.clone(),
            actor_id: original.from_agent_id.clone(),
            actor_type: "peer".into(),
            timestamp: now_ms(),
            detail: peer_resp.detail,
            attempt_count: Some(1),
        })
        .await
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
            Ok(Ok(resp)) => {
                let resp = untrusted_peer_delivery(resp);
                ChannelAck {
                    refusal: None,
                    conversation_id: msg.conversation_id.clone(),
                    message_id: msg.message_id.clone(),
                    state: resp.delivery_state,
                    actor_id: qualified_to,
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: resp.detail,
                    attempt_count: Some(attempt),
                }
            }
            Ok(Err(peer_err)) => {
                let (state, refusal, detail, _) =
                    classify_peer_deliver_err(remote_peer_id, attempt, Ok(peer_err));
                ChannelAck {
                    refusal,
                    conversation_id: msg.conversation_id.clone(),
                    message_id: msg.message_id.clone(),
                    state,
                    actor_id: qualified_to,
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: Some(detail),
                    attempt_count: Some(attempt),
                }
            }
            Err(net_err) => {
                let (state, refusal, detail, _) =
                    classify_peer_deliver_err(remote_peer_id, attempt, Err(net_err));
                ChannelAck {
                    refusal,
                    conversation_id: msg.conversation_id.clone(),
                    message_id: msg.message_id.clone(),
                    state,
                    actor_id: qualified_to,
                    actor_type: "peer".into(),
                    timestamp: now_ms(),
                    detail: Some(detail),
                    attempt_count: Some(attempt),
                }
            }
        };
        let outcome = ack.state.clone();
        self.record_and_broadcast_ack(ack).await.map_err(internal_error)?;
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
        if let Some(existing) = self.message(&req.message_id).await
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
            if req.content != existing.content || req.is_reply != existing.reply_to.is_some()
                || req.reply_to != existing.reply_to || existing.expects_response.unwrap_or(true) != req.expects_response {
                return Err((StatusCode::CONFLICT,"messageId is already bound to another intent".into()));
            }
            let cur_attempt = existing.attempt_count.unwrap_or(1);
            let latest = self.stored_ack_for_attempt(&existing).await.map_err(internal_error)?;
            let last_failed_resendable = latest.as_ref().is_some_and(is_resendable_failure);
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
            // One CAS: skipped network attempts are not local handoffs.
            let bumped = {
                let id = req.message_id.clone();
                self.db(move |s| s.advance_routed_attempt(&id,cur_attempt,req.attempt_count,Some(route))).await
            }
                .map_err(internal_error)?
                .ok_or_else(|| (StatusCode::CONFLICT, "Message or delivery evidence changed.".into()))?;
            let mut ev_rx = self.event_tx.subscribe();
            let (st, det) = self
                .dispatch_peer_inbound_and_await_ack(&bumped, route, &mut ev_rx)
                .await?;
            return Ok(PeerDeliverResponse {
                accepted: !matches!(st, ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown),
                delivery_state: st,
                detail: det,
                resolved_agent_id: bumped.to_agent_id,
                target_session_id: None,
            });
        }

        let mut ev_rx = self.event_tx.subscribe();
        let peer_turn = if req.is_reply { Turn::reply(req.expects_response) } else { Turn::Send };
        let multi_turn = self
            .enforce_conversation_guardrails(&req.conversation_id, identity, peer_turn, None, None)
            .await?;
        if !req.is_reply {
            let (resolved_to, target_sid, route, _) = self
                .resolve_send_target(
                    req.target.as_deref(),
                    req.session_id.as_deref(),
                    false,
                    identity,
                )
                .await?;
            let msg = ChannelMessage {
                conversation_id: req.conversation_id.clone(),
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
            let (saved, created) = self.db(move |s|s.create_routed_message(msg,Some(route))).await
                .map_err(store_write_error)?;
            // The preflight read can race a duplicate request during target resolution.
            // Only the insert winner owns the native dispatch for this attempt.
            if !created {
                check_peer_message_sender(&saved, &qualified_from)?;
                let latest = self.stored_ack_for_attempt(&saved).await.map_err(internal_error)?;
                return Ok(peer_replay_response(saved, latest));
            }
            if multi_turn {
                self.record_conversation_turn(&req.conversation_id, identity).await;
            }
            let (st, det) = self
                .dispatch_peer_inbound_and_await_ack(&saved, route, &mut ev_rx)
                .await?;
            Ok(PeerDeliverResponse {
                accepted: !matches!(st, ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown),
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
            let orig = self.message(&orig_id).await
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
            let (route, _) = self
                .checked_route_for_delivery(Some(&local_recipient), identity)
                .await?;
            let reply_expects_response = req.expects_response && multi_turn;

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
                expires_at: reply_expects_response.then(|| now_ms() + 300_000),
                attempt_count: Some(req.attempt_count.max(1)),
                requires_ack: Some(true),
                expects_response: Some(reply_expects_response),
                identity: Some(identity.to_string()),
            };
            let answered_ack = ChannelAck {
                refusal: None,
                conversation_id: req.conversation_id.clone(),
                message_id: orig_id,
                state: ChannelDeliveryState::Answered,
                actor_id: qualified_from,
                actor_type: "peer".into(),
                timestamp: now_ms(),
                detail: Some("replied from remote Tailscale peer".into()),
                attempt_count: orig.attempt_count,
            };
            let (saved, saved_ack, ack_created) = self.db(move |db|db.create_routed_reply_once(reply_msg,answered_ack,Some(route),None)).await
                .map_err(store_write_error)?;
            if ack_created {
                self.publish_ack(&saved_ack).await.map_err(internal_error)?;
                if multi_turn {
                    self.record_conversation_turn(&req.conversation_id, identity).await;
                }
            }

            if !ack_created {
                let latest = self.stored_ack_for_attempt(&saved).await.map_err(internal_error)?;
                return Ok(peer_replay_response(saved, latest));
            }
            let is_registered_session = {
                let reg = self.registry.read().await;
                route == Route::NativeOnly || reg.agents.contains_key(&local_recipient)
                    || reg.surrogates.contains_key(&local_recipient)
                    || reg.dsh_owner(&local_recipient, identity).is_some()
            };

            let (st, det) = if is_registered_session {
                self.dispatch_peer_inbound_and_await_ack(&saved, route, &mut ev_rx)
                    .await?
            } else {
                // Inbox persistence is acceptance, never proof of display.
                // Non-session caller (`oab-panel`, `oab-http-mcp`, CLI): stored & published to WS watchers
                let ack = ChannelAck {
                    refusal: None,
                    conversation_id: saved.conversation_id.clone(),
                    message_id: saved.message_id.clone(),
                    state: ChannelDeliveryState::Accepted,
                    actor_id: local_recipient.clone(),
                    actor_type: "inbox".into(),
                    timestamp: now_ms(),
                    detail: Some("Stored in local panel/CLI inbox".into()),
                    attempt_count: saved.attempt_count,
                };
                self.record_and_broadcast_ack(ack).await.map_err(internal_error)?;
                (
                    ChannelDeliveryState::Accepted,
                    Some("Stored in local panel/CLI inbox".into()),
                )
            };

            Ok(PeerDeliverResponse {
                accepted: !matches!(st, ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown),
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
        let surr = self.registry.read().await.surrogates.get(to_id).cloned();
        if let Some(surr) = surr {
            if self.reject_sleeping_dispatch(msg).await.map_err(internal_error)? {
                return Ok(self.latest_ack_for_attempt(msg).await);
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
            return Ok(self.latest_ack_for_attempt(msg).await);
        }

        // 2. WS / DSH delivery + bounded wait (up to 3s) for terminal ACK from child adapter
        self.dispatch_with_receipt(msg, route)
            .await
            .map_err(internal_error)?;

        let target_attempt = msg.attempt_count.unwrap_or(1);
        let wait = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                match ev_rx.recv().await {
                    Ok(ev) if ev.event.event_type == "channel.ack" => {
                        if let Ok(ack) = serde_json::from_value::<ChannelAck>(ev.event.data.clone()) {
                            if ack.message_id == msg.message_id
                                && ack.attempt_count.unwrap_or(1) == target_attempt
                                && matches!(
                                    ack.state,
                                    ChannelDeliveryState::DisplayedToClient
                                        | ChannelDeliveryState::Accepted
                                        | ChannelDeliveryState::NativeInserted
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
        });

        // The write and its durable outcome above are counted even in drain.
        // Only the optional adapter wait can end early. Read the stored fact
        // under the original request permit, never synthesize a client ACK.
        let wait_res = tokio::select! {
            biased;
            _ = crate::drain::draining_signal(self.drain.get()) => {
                let ack = self.stored_ack_for_attempt(msg).await.map_err(internal_error)?;
                return Ok(ack.map_or((ChannelDeliveryState::Queued, None), |a| (a.state, a.detail)));
            }
            result = wait => result,
        };
        if let Ok(Some(found)) = wait_res {
            return Ok(found);
        }
        Ok(self.latest_ack_for_attempt(msg).await)
    }

    async fn latest_ack_for_attempt(&self, msg: &ChannelMessage) -> (ChannelDeliveryState, Option<String>) {
        if let Ok(Some(last)) = self.stored_ack_for_attempt(msg).await {
            return (last.state, last.detail);
        }
        // A legacy durable inbox remains queued if its WS notification
        // never reached the writer. Missing evidence is not a dispatch.
        (ChannelDeliveryState::Queued, None)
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

fn classify_peer_deliver_err(
    remote_peer_id: &str,
    attempt: u32,
    err: Result<(StatusCode, String), reqwest::Error>,
) -> (ChannelDeliveryState, Option<RefusalProof>, String, (StatusCode, String)) {
    match err {
        Ok((status, peer_err)) if status.is_client_error() => (
            ChannelDeliveryState::Failed,
            Some(RefusalProof::NotQueued(attempt)),
            format!("{PRE_NATIVE_FAILURE} remote peer rejected ({status}): {peer_err}"),
            (status, peer_err),
        ),
        Ok((status, peer_err)) => (
            ChannelDeliveryState::Unknown,
            None,
            format!("{DELIVERY_UNKNOWN} remote peer error ({status}): {peer_err}"),
            (status, peer_err),
        ),
        Err(net_err) if net_err.is_connect() => (
            ChannelDeliveryState::Failed,
            Some(RefusalProof::NotQueued(attempt)),
            format!("{PRE_NATIVE_FAILURE} failed to connect to peer `{remote_peer_id}`: {net_err}"),
            (
                StatusCode::BAD_GATEWAY,
                format!("Failed to connect to Tailscale peer `{remote_peer_id}`: {net_err}"),
            ),
        ),
        Err(net_err) => (
            ChannelDeliveryState::Unknown,
            None,
            format!("{DELIVERY_UNKNOWN} remote peer response lost: {net_err}"),
            (
                StatusCode::GATEWAY_TIMEOUT,
                format!("No valid delivery receipt from peer `{remote_peer_id}`: {net_err}; delivery outcome unknown. Check the original message before retrying."),
            ),
        ),
    }
}

// A remote reply cannot establish local OMP proof. Do not classify
// an unsupported positive receipt as a retryable failure after sending.
fn untrusted_peer_delivery(mut reply: PeerDeliverResponse) -> PeerDeliverResponse {
    if reply.delivery_state == ChannelDeliveryState::NativeInserted {
        reply.accepted = false;
        reply.delivery_state = ChannelDeliveryState::Unknown;
        reply.detail = Some(format!("{DELIVERY_UNKNOWN} native evidence is not a peer receipt"));
    }
    reply
}

fn peer_replay_response(msg: ChannelMessage, latest: Option<ChannelAck>) -> PeerDeliverResponse {
    let (delivery_state, detail) = match latest {
        Some(ack) if matches!(ack.state, ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown) => {
            (ack.state, ack.detail)
        }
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
        accepted: !matches!(delivery_state, ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown),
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
    if e.is::<oab_store::RequestConflict>() || e.downcast_ref::<oab_store::ConversationIdentityConflict>()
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
    state.registry.write().await.agent_ws.insert("native".into(), 1);
    let (tx, mut frames) = mpsc::channel(4);
    state.registry.write().await.ws_clients.insert(1, tx);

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
    let registry = state.registry.write().await;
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
        assert!(raw.write_with(|text| async move {
            let frame: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(frame["data"]["messageId"], "sample");
            true
        }).await);
        state
            .record_and_broadcast_ack(ChannelAck {
                refusal: None,
                conversation_id: "thread".into(),
                message_id: "sample".into(),
                state: ChannelDeliveryState::DisplayedToClient,
                actor_id: "native".into(),
                actor_type: "client".into(),
                timestamp: now_ms(),
                detail: Some("fixture client acknowledged".into()),
                attempt_count: Some(1),
            }).await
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
            refusal: None,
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
async fn wake_queued_disconnect_and_send_finish_without_replaying() {
    use crate::drain::{Drain, Kind};
    use oab_protocol::api::WakeRequest;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("lock-order.sqlite")).unwrap());
    let (shutdown, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, shutdown, dir.path().to_owned());
    let gate = Arc::new(Drain::starting());
    assert!(state.drain.set(gate.clone()).is_ok());
    gate.activate();
    let work = gate.enter(Kind::Work).unwrap();
    state.register_agent(serde_json::from_value(json!({
        "agentId":"native", "name":"fixture", "entryType":"client",
        "session":{"id":"sid", "client":"omp"}, "sessionStatus":"bound"
    })).unwrap()).await.unwrap();
    state.registry.write().await.agent_ws.insert("native".into(), 1);
    let (tx, mut frames) = mpsc::channel(1);
    state.registry.write().await.ws_clients.insert(1, tx);
    let msg = serde_json::from_value(json!({
        "conversationId":"fixture", "messageId":"once", "toAgentId":"native",
        "fromAgentId":"sender", "createdAt":now_ms(), "content":"test", "attemptCount":1
    })).unwrap();
    let route = Route::NativeOnly;
    let (saved, _) = state.store.create_routed_message(msg, Some(route)).unwrap();

    // Hold the only registry lock and queue wake, retirement and dispatch.
    let pause = state.registry.write().await;
    let wake = state.wake_session(WakeRequest { target: "native".into(), identity: None }, None);
    let disconnect = async {
        state.registry.write().await.ws_clients.remove(&1);
        state.release_agent_connection("native", 1).await;
    };
    let send = state.push_to_agent(&saved, "native", route);
    tokio::pin!(wake, disconnect, send);
    assert!(futures_util::poll!(&mut wake).is_pending());
    assert!(futures_util::poll!(&mut disconnect).is_pending());
    assert!(futures_util::poll!(&mut send).is_pending());
    drop(pause);
    let (woke, (), result) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(wake, disconnect, send)
    }).await.expect("wake, queued socket writer and dispatch must make progress");
    assert!(woke.is_ok() || woke.unwrap_err().0 == StatusCode::CONFLICT);
    assert_eq!(result.unwrap(), ChannelDeliveryState::Failed);
    assert!(frames.try_recv().is_err());
    assert!(!state.registry.read().await.agent_ws.contains_key("native"));
    let receipt = state.stored_ack_for_attempt(&saved).await.unwrap().unwrap();
    assert_eq!(receipt.refusal, Some(RefusalProof::NotQueued(1)));
    drop(work);
    assert!(gate.close_when_idle(Duration::from_secs(1)).await);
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
        state.registry.write().await.agent_ws.insert(id.into(), conn);
    }
    let targets = state
        .broadcast_targets("global", "oab-panel", false)
        .await
        .unwrap();
    assert_eq!(targets.len(), 2);
    for (item, route) in targets {
        let id = item.agent_id.unwrap();
        let (_, _, direct, _) = state
            .resolve_send_target(Some(&id), None, false, "global")
            .await
            .unwrap();
        assert_eq!(direct, route);
        assert_eq!(state.registered_route(Some(&id)).await, route);
        let conn = state.registry.read().await.agent_ws[&id];
        state.release_agent_connection(&id, conn).await;
        let message: ChannelMessage = serde_json::from_value(json!({
            "conversationId": "fixture", "messageId": id, "toAgentId": id,
            "fromAgentId": "oab-panel", "createdAt": now_ms(), "content": "hello", "attemptCount": 1
        }))
        .unwrap();
        let (saved, _) = state.store.create_message(message).unwrap();
        let result = state.dispatch_with_receipt(&saved, route).await.unwrap();
        let ack = state.stored_ack_for_attempt(&saved).await.unwrap();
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
async fn unknown_receipt_survives_a_later_refusal_and_blocks_replay() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("hub.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_owned());
    let msg = serde_json::from_value(json!({
        "conversationId":"fixture","messageId":"once","toAgentId":"target",
        "fromAgentId":"sender","createdAt":1,"content":"fixture","attemptCount":1,"identity":"global"
    })).unwrap();
    let (saved, _) = state.store.create_message(msg).unwrap();
    for (time, source, detail) in [
        (2, "client", "delivery_unknown: OMP callback failed"),
        (3, "bridge", "delivery_failed_pre_native: offline"),
    ] {
        state.store.add_ack(ChannelAck {
            conversation_id: "fixture".into(), message_id: "once".into(), actor_id: "target".into(),
            refusal: (source == "bridge").then_some(RefusalProof::NotQueued(1)),
            state: ChannelDeliveryState::Failed, actor_type: source.into(), timestamp: time,
            detail: Some(detail.into()), attempt_count: Some(1),
        }).unwrap();
    }
    let receipt = state.stored_ack_for_attempt(&saved).await.unwrap().unwrap();
    assert_eq!(receipt.detail.as_deref(), Some("delivery_unknown: OMP callback failed"));
    let response=state.replayed(&saved).await.unwrap().response_json(&state,true).await;
    assert_eq!(response["deliveryState"], "unknown");
    let (code, error) = state.resend("fixture", "once", Some("global")).await.unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(error["status"]["state"], "unknown");
    assert_eq!(state.store.get_message("once").unwrap().unwrap().attempt_count, Some(1));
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
    state.registry.write().await.agent_ws.insert("native".into(), 1);
    let (tx, mut frames) = mpsc::channel(2);
    state.registry.write().await.ws_clients.insert(1, tx);

    let writer = async {
        assert!(frames.recv().await.unwrap().write_with(|text| async move {
            let frame: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(frame["data"]["messageId"], "healthy");
            assert_eq!(frame["data"]["attemptCount"], 2);
            true
        }).await);
    };
    let (sent, ()) = tokio::join!(state.resend("thread", "healthy", Some("global")), writer);
    let sent = sent.unwrap();
    assert_eq!(sent.message_id, "healthy");
    assert_eq!(sent.attempt_count, Some(2));

    // The receiver closed after identification. The admission snapshot still
    // names this route, but its bounded queue can no longer accept the frame.
    frames.close();
    let (code, error) = state.resend("thread","lost",Some("global")).await.unwrap_err();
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
