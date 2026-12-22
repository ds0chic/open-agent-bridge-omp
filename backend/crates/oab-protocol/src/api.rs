use crate::compat::{ChannelAck, ChannelDeliveryState};
use serde::{Deserialize, Serialize};

/// Logical routing is independent from the health of the underlying transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleState {
    Active,
    Sleeping,
    DeepSleep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLifecycle {
    pub state: LifecycleState,
    pub last_activity_at: i64,
    pub wakeable: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WakeRequest {
    pub target: String,
    pub identity: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeResponse {
    pub ok: bool,
    pub changed: bool,
    pub agent_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProcessNode {
    pub pid: u32,
    pub ppid: u32,
    pub exe_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BridgeState {
    Online,
    SurrogateOnline,
    DroppedRecoverable,
    NeedsAttach,
    Unbridged,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredSession {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<crate::api::SessionLifecycle>,
    pub short_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub harness: String,
    pub harness_display: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remarks: Option<String>,
    pub identity: String,
    pub project_path: String,
    pub project_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_pid: Option<u32>,
    #[serde(default)]
    pub process_chain: Vec<ProcessNode>,
    pub bridge_state: BridgeState,
    pub healable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heal_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sidecar_path: Option<String>,
    pub ws_connected: bool,
    pub healthy: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_display_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealOutcome {
    pub target: String,
    pub harness: String,
    pub ok: bool,
    pub action: String,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealReport {
    pub attempted: usize,
    pub healed: usize,
    pub results: Vec<HealOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GcReport {
    pub removed_sidecars: usize,
    pub removed_agents: usize,
    pub details: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorMode {
    /// Local stdio child inherits host messaging socket + token + host PID.
    ChildEnvSocket,
    /// In-host extension/plugin opens a PID-scoped Named Pipe / UDS and spawns MCP.
    HostPluginPipe,
    /// IDE/CLI plugin uses hooks + agent `attach` handshake to capture dynamic LS CSRF.
    HookHandshakeRpc,
    /// Wrapper starts app-server WS daemon and binds exact threadId.
    DaemonWrapperWs,
    /// Host leader process routes ACP `session/prompt` via GROK_SESSION_ID.
    LeaderAcpStdio,
    /// Host plugin connects directly to Hub `/ws` with `hello`/`catalog`/`deliver`.
    DirectWsPlugin,
    /// Backend-only client (orchestrator/script) connecting directly to `POST /mcp` or REST.
    BackendHttpMcpOnly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessDescriptor {
    pub id: String,
    pub display_name: String,
    pub connector_mode: ConnectorMode,
    pub plain_mcp_supported: bool,
    pub plain_mcp_limitation: String,
    pub wake_mechanism: String,
    pub setup_command: String,
    pub installed: bool,
    pub status_detail: String,
    pub config_snippet: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct StatusCounts {
    #[serde(default)]
    pub sleeping: usize,
    #[serde(default)]
    pub deep_sleep: usize,
    pub online: usize,
    pub surrogates: usize,
    pub recoverable: usize,
    pub needs_attach: usize,
    pub unbridged: usize,
    pub pending_replies: usize,
    pub suppressed_conversations: usize,
    pub ws_connections: usize,
}

/// Diagnostic evidence only: socket ownership, never user/model activity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkChange {
    Connected, Rebound, Released, PeerClosed, HeartbeatTimedOut, HubDraining,
    ObserverLagged, Superseded, StaleClaim,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkEvent {
    pub at: i64,
    pub agent_id: String,
    pub session_id: String,
    pub harness: String,
    pub change: LinkChange,
}

impl LinkEvent {
    pub fn matches(&self, s: &DiscoveredSession) -> bool {
        s.peer_id.is_none() && s.agent_id.as_deref() == Some(self.agent_id.as_str())
            && s.native_session_id.as_deref() == Some(self.session_id.as_str()) && s.harness == self.harness
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerStatusResponse {
    /// Oldest first; restricted to exact sessions visible in this local status snapshot.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_links: Vec<LinkEvent>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_sha256: Option<String>,
    pub status: String,
    pub version: String,
    pub uptime_ms: i64,
    pub identity: String,
    pub counts: StatusCounts,
    pub db_path: String,
    pub runtime_dir: String,
    pub http_mcp_endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tailscale_listen_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_peers: Option<usize>,
}

/// Opt-in local discovery alongside the existing status fields. An empty list
/// is authoritative; omission means that an older hub needs a separate read.
#[derive(Debug, Serialize, Deserialize)]
pub struct StatusSnapshot {
    #[serde(flatten)]
    pub status: ServerStatusResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sessions: Option<Vec<DiscoveredSession>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DshMode {
    Followup,
    Steer,
    Inject,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SendRequest {
    pub target: Option<String>,
    pub session_id: Option<String>,
    pub broadcast: Option<bool>,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<DshMode>,
    pub from_agent_id: Option<String>,
    pub from_agent_name: Option<String>,
    pub conversation_id: Option<String>,
    pub identity: Option<String>,
    pub expects_response: Option<bool>,
    pub auto_heal: Option<bool>,
    #[serde(default)]
    pub multi_turn: Option<bool>,
    #[serde(default)]
    pub max_turns: Option<u32>,
    #[serde(default)]
    pub include_idle: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ReplyRequest {
    pub message: String,
    pub from_agent_id: Option<String>,
    pub from_agent_name: Option<String>,
    pub agent_id: Option<String>,
    pub conversation_id: Option<String>,
    pub reply_to: Option<String>,
    pub to: Option<String>,
    pub identity: Option<String>,
    #[serde(default)]
    pub expects_response: Option<bool>,
    #[serde(default)]
    pub multi_turn: Option<bool>,
    #[serde(default)]
    pub max_turns: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MetadataUpdateRequest {
    pub target: Option<String>,
    pub client: Option<String>,
    pub session_id: Option<String>,
    pub identity: Option<String>,
    pub name: Option<String>,
    pub remarks: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorSetupRequest {
    pub project_path: Option<String>,
    pub identity: Option<String>,
    pub desktop: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorSetupResponse {
    pub ok: bool,
    pub harness: String,
    pub written_paths: Vec<String>,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PeerBridgeState {
    BridgeReady,
    PeerUnauthorized,
    TailscaleOnlineNoOab,
    TailscaleOffline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerNode {
    pub peer_id: String,
    pub display_name: String,
    pub dns_name: String,
    pub os: String,
    #[serde(default)]
    pub tailscale_ips: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_addr: Option<String>,
    pub online: bool,
    pub same_user: bool,
    pub is_self: bool,
    pub probe_skipped: bool,
    pub bridge_state: PeerBridgeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oab_version: Option<String>,
    pub online_sessions: usize,
    pub last_checked_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TailscaleMeshStatus {
    pub enabled: bool,
    pub backend_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tailnet_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub self_peer_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default)]
    pub peers: Vec<PeerNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerHelloResponse {
    pub peer_id: String,
    pub display_name: String,
    pub os: String,
    pub version: String,
    pub online_sessions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerDeliverRequest {
    pub message_id: String,
    pub conversation_id: String,
    pub identity: String,
    pub origin_peer_id: String,
    pub from_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<DshMode>,
    pub expects_response: bool,
    /// Always false and never read. Peers up to 2.4.0 reject a request without it.
    #[serde(default)]
    pub auto_heal: bool,
    pub is_reply: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    pub attempt_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerDeliverResponse {
    pub accepted: bool,
    pub delivery_state: ChannelDeliveryState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerMessageStatusResponse {
    pub message_id: String,
    pub conversation_id: String,
    pub state: String,
    pub attempt_count: u32,
    pub target_live: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_reason: Option<String>,
    #[serde(default)]
    pub acks: Vec<ChannelAck>,
}

pub fn is_valid_peer_slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s != "localhost"
        && s != "local"
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub fn sanitize_stable_node_slug(stable_id: &str) -> Option<String> {
    let cleaned: String = stable_id
        .chars()
        .filter_map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                Some(c.to_ascii_lowercase())
            } else {
                None
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-');
    if trimmed.is_empty() {
        return None;
    }
    let candidate = format!("node-{trimmed}");
    let truncated: String = candidate.chars().take(63).collect();
    let final_slug = truncated.trim_end_matches('-').to_string();
    is_valid_peer_slug(&final_slug).then_some(final_slug)
}

/// Derive a canonical, DNS-safe `peer_id` from Tailscale's `DNSName` first label,
/// falling back to `node-<stable_id>` when MagicDNS is disabled or the label hits
/// reserved names (`"localhost"`, `"local"`).
pub fn canonical_peer_id(dns_name: &str, stable_id: &str) -> Option<String> {
    let first = dns_name
        .trim()
        .trim_end_matches('.')
        .split('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if is_valid_peer_slug(&first) {
        return Some(first);
    }
    sanitize_stable_node_slug(stable_id)
}

/// Parse `<peerId>::<innerTarget>`. Rejects empty parts, invalid peer slugs (except `"local"`),
/// and multi-hop nested `"::"` inside `inner`.
pub fn parse_peer_target(raw: &str) -> Option<(&str, &str)> {
    let trimmed = raw.trim();
    let (peer, inner) = trimmed.split_once("::")?;
    if inner.is_empty() || inner.contains("::") {
        return None;
    }
    if peer == "local" || is_valid_peer_slug(peer) {
        Some((peer, inner))
    } else {
        None
    }
}

/// Format `<peerId>::<inner>`, avoiding accidental duplicate `<peerId>::<peerId>::<inner>`.
pub fn qualify_peer_target(peer_id: &str, inner: &str) -> String {
    if let Some((existing, bare)) = parse_peer_target(inner) {
        if existing == peer_id {
            return format!("{peer_id}::{bare}");
        }
    }
    format!("{peer_id}::{inner}")
}
