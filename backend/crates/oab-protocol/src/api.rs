use serde::{Deserialize, Serialize};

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
    pub online: usize,
    pub surrogates: usize,
    pub recoverable: usize,
    pub needs_attach: usize,
    pub unbridged: usize,
    pub pending_replies: usize,
    pub suppressed_conversations: usize,
    pub ws_connections: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerStatusResponse {
    pub status: String,
    pub version: String,
    pub uptime_ms: i64,
    pub identity: String,
    pub counts: StatusCounts,
    pub db_path: String,
    pub runtime_dir: String,
    pub http_mcp_endpoint: String,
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
