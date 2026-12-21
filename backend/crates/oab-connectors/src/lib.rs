use oab_sys::proc_tree::ProcessOwner;
pub mod antigravity;
pub mod binding_events;
pub mod claude;
pub mod codex;
pub mod config_edit;
pub mod dsh;
pub mod grok;
mod install_probe;
pub mod omp;
pub mod opencode;
pub mod prompt;
pub mod selector;
#[cfg(test)]
mod tests;

use anyhow::Result;
use oab_protocol::api::{
    BridgeState, ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor, ProcessNode,
};
use oab_protocol::compat::{short_id_of, AgentRegistration, RegistryEntry, SessionTransport};
use oab_sys::proc_tree::{
    list_named_pipes, local_hostname, session_runtime_dir, state_dir, ProcessSnapshot,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;

pub use oab_sys::pipe_io::PipeOutcomeKind;

/// Loopback only. Keep the selected profile on the Hub pool, never on the
/// Antigravity LS pool. Neither client follows redirects carrying credentials.
pub fn local_http_client() -> Result<reqwest::Client> {
    shared_local_client(true)
}

fn shared_local_client(hub: bool) -> Result<reqwest::Client> {
    type Pool = std::sync::OnceLock<Result<reqwest::Client, reqwest::Error>>;
    static HUB: Pool = Pool::new();
    static LANGUAGE_SERVER: Pool = Pool::new();
    let mut headers = reqwest::header::HeaderMap::new();
    if hub {
        headers.insert("x-oab-profile", oab_sys::hub::profile_name().parse()?);
    }
    let pool = if hub { &HUB } else { &LANGUAGE_SERVER };
    pool.get_or_init(|| {
        reqwest::Client::builder()
            .default_headers(headers)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(15))
            .build()
    })
    .as_ref()
    .cloned()
    .map_err(|err| anyhow::anyhow!("creating local HTTP client: {err}"))
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DeliveryEndpoint {
    ClaudePipe {
        owner: ProcessOwner,
        pipe: String,
        token: Option<String>,
    },
    HostInboxPipe {
        owner: ProcessOwner,
        pipe: String,
        session_id: String,
    },
    AntigravityLs {
        owner: ProcessOwner,
        url: String,
        csrf: String,
        cascade_id: String,
    },
    CodexWs {
        owner: ProcessOwner,
        ws_url: String,
        thread_id: String,
    },
    GrokLeader {
        owner: ProcessOwner,
        session_id: String,
        command: Option<String>,
        args: Option<Vec<String>>,
    },
    DshWs {
        session_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundSession {
    pub harness: String,
    pub session_id: String,
    pub name: Option<String>,
    pub remarks: Option<String>,
    pub project_path: Option<String>,
    pub transport: SessionTransport,
    pub endpoint: DeliveryEndpoint,
    pub sidecar_path: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct HostContext {
    pub host_pid: u32,
    pub env: HashMap<String, String>,
    pub project_path: Option<String>,
    pub proc_snap: ProcessSnapshot,
}

impl HostContext {
    pub fn from_current_env(host_pid: u32, project_path: Option<String>) -> Self {
        Self {
            host_pid,
            env: std::env::vars().collect(),
            project_path,
            proc_snap: ProcessSnapshot::capture(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeliveryOutcome {
    pub ok: bool,
    pub kind: PipeOutcomeKind,
    pub detail: String,
}

impl DeliveryOutcome {
    fn owner_changed() -> Self {
        Self { ok: false, kind: PipeOutcomeKind::PreNative, detail: "endpoint process exited or was replaced".into() }
    }
}

#[derive(Debug, Clone)]
pub enum HealPlan {
    RegisterSurrogate {
        agent_id: String,
        harness: String,
        session_id: String,
        project_path: String,
        pid: u32,
        name: Option<String>,
        endpoint: DeliveryEndpoint,
        detail: String,
    },
    HostReboundAndSurrogate {
        agent_id: String,
        harness: String,
        session_id: String,
        project_path: String,
        pid: u32,
        name: Option<String>,
        endpoint: DeliveryEndpoint,
        detail: String,
    },
    NeedsManualOrHook {
        detail: String,
    },
    AlreadyOnline {
        agent_id: String,
    },
    Failed {
        detail: String,
    },
}

#[derive(Debug, Clone)]
pub struct SystemSnapshot {
    pub proc_snap: ProcessSnapshot,
    pub pipes: HashSet<String>,
    pub live_agents: Vec<RegistryEntry>,
    pub identity: String,
    pub runtime_dir: PathBuf,
    pub state_dir: PathBuf,
    pub claude_config_dir: PathBuf,
    pub grok_home_dir: PathBuf,
}

impl SystemSnapshot {
    pub fn capture(live_agents: Vec<RegistryEntry>, identity: &str) -> Self {
        let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        let claude_config_dir = std::env::var("CLAUDE_CONFIG_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".claude"));
        let grok_home_dir = std::env::var("GROK_HOME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".grok"));
        Self::capture_with_dirs(
            live_agents,
            identity,
            session_runtime_dir(),
            state_dir(),
            claude_config_dir,
            grok_home_dir,
        )
    }

    pub fn capture_with_dirs(
        live_agents: Vec<RegistryEntry>,
        identity: &str,
        runtime_dir: PathBuf,
        state_dir: PathBuf,
        claude_config_dir: PathBuf,
        grok_home_dir: PathBuf,
    ) -> Self {
        let pipes = list_named_pipes()
            .into_iter()
            .map(|p| p.to_lowercase())
            .collect();
        Self {
            proc_snap: ProcessSnapshot::capture(),
            pipes,
            live_agents,
            identity: identity.to_string(),
            runtime_dir,
            state_dir,
            claude_config_dir,
            grok_home_dir,
        }
    }

    pub fn has_pipe(&self, path: &str) -> bool {
        #[cfg(windows)]
        {
            let short = path
                .trim()
                .trim_start_matches(r"\\.\pipe\")
                .to_lowercase();
            self.pipes.contains(&short)
        }
        #[cfg(not(windows))]
        {
            Path::new(path).exists()
        }
    }

    pub fn find_live_session(&self, harness: &str, session_id: &str) -> Option<&RegistryEntry> {
        self.live_agents.iter().find(|e| {
            let id_match = e.registration.identity.as_deref().unwrap_or("global") == self.identity;
            let session_match = e
                .registration
                .session
                .as_ref()
                .is_some_and(|s| s.client == harness && s.id == session_id);
            id_match && session_match && e.healthy && e.ws_connected.unwrap_or(false)
        })
    }

    pub fn find_live_by_pid(&self, harness: &str, pid: u32) -> Option<&RegistryEntry> {
        self.live_agents.iter().find(|e| {
            let id_match = e.registration.identity.as_deref().unwrap_or("global") == self.identity;
            let client_match = e
                .registration
                .session
                .as_ref()
                .is_some_and(|s| s.client == harness)
                || e.registration
                    .client_info
                    .as_ref()
                    .is_some_and(|c| c.client_name.to_lowercase().contains(harness));
            id_match && client_match && e.registration.pid == Some(pid) && e.healthy && e.ws_connected.unwrap_or(false)
        })
    }

    pub fn chain_for(&self, pid: Option<u32>) -> Vec<ProcessNode> {
        pid.map(|p| self.proc_snap.ancestry(p, 6)).unwrap_or_default()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndpointPresence {
    Verified,
    Gone,
    Unknown,
}

pub trait HarnessConnector: Send + Sync {
    fn id(&self) -> &'static str;
    fn display_name(&self) -> &'static str;
    fn descriptor(&self) -> HarnessDescriptor;
    fn matches_mcp_client(&self, client_name: &str, env: &HashMap<String, String>) -> bool;
    /// Whether this harness can host multiple concurrent native sessions inside a single
    /// host process / shared MCP bridge (e.g., Antigravity multi-cascade LS, OpenCode 2.x).
    fn supports_multi_session(&self) -> bool {
        false
    }
    /// Whether sessions from this harness are addressed strictly by client/session id
    /// rather than coarse project/directory matching.
    fn requires_exact_addressing(&self) -> bool {
        true
    }
    /// Whether the Hub may mount a local surrogate in place of a direct WebSocket.
    fn supports_surrogate(&self) -> bool {
        true
    }
    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>>;
    /// Resolve all live sessions hosted by `ctx.host_pid` (primary / most-recently-active first).
    fn resolve_host_sessions<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Vec<BoundSession>> {
        Box::pin(async move { self.resolve_host_session(ctx).await.into_iter().collect() })
    }
    fn deliver_turn<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        message_id: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, DeliveryOutcome>;
    fn discover_local<'a>(&'a self, snap: &'a SystemSnapshot) -> BoxFuture<'a, Vec<DiscoveredSession>>;
    fn heal<'a>(
        &'a self,
        target: &'a DiscoveredSession,
        snap: &'a SystemSnapshot,
    ) -> BoxFuture<'a, HealPlan>;
    fn gc_stale(&self, snap: &SystemSnapshot) -> Vec<String>;
    /// Whether the process a Hub surrogate was mounted on still hosts the mounted
    /// native session. Harnesses whose delivery frame names the session (and whose
    /// receiver checks it) only need the process to be alive.
    fn verify_surrogate_session(
        &self,
        _session_id: &str,
        pid: u32,
        _sidecar: Option<&Path>,
    ) -> Result<(), String> {
        if oab_sys::proc_tree::is_pid_alive_os(pid) {
            Ok(())
        } else {
            Err(format!("process {pid} has exited"))
        }
    }
    /// Probe live native endpoint presence without holding registry locks.
    fn probe_endpoint<'a>(
        &'a self,
        _endpoint: &'a DeliveryEndpoint,
        _session_id: &'a str,
        _pid: u32,
        _sidecar: Option<&'a Path>,
    ) -> BoxFuture<'a, EndpointPresence> {
        Box::pin(async { EndpointPresence::Unknown })
    }
    fn setup(
        &self,
        req: &ConnectorSetupRequest,
        oab_bin: &Path,
        connectors_dir: Option<&Path>,
    ) -> Result<ConnectorSetupResponse>;
}

pub struct ConnectorRegistry {
    connectors: Vec<Box<dyn HarnessConnector>>,
}

impl Default for ConnectorRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnectorRegistry {
    pub fn new() -> Self {
        Self {
            connectors: vec![
                Box::new(claude::ClaudeConnector),
                Box::new(omp::OmpConnector),
                Box::new(opencode::OpenCodeConnector),
                Box::new(antigravity::AntigravityConnector),
                Box::new(codex::CodexConnector),
                Box::new(grok::GrokConnector),
                Box::new(dsh::DshConnector),
            ],
        }
    }

    pub fn connectors(&self) -> &[Box<dyn HarnessConnector>] {
        &self.connectors
    }

    pub fn by_id(&self, id: &str) -> Option<&dyn HarnessConnector> {
        self.connectors
            .iter()
            .find(|d| d.id().eq_ignore_ascii_case(id))
            .map(|d| d.as_ref())
    }

    pub fn match_mcp_client(
        &self,
        client_name: &str,
        env: &HashMap<String, String>,
    ) -> Option<&dyn HarnessConnector> {
        self.connectors
            .iter()
            .find(|d| d.matches_mcp_client(client_name, env))
            .map(|d| d.as_ref())
    }

    pub fn descriptors(&self, backend_url: &str) -> Vec<HarnessDescriptor> {
        let mut list = vec![http_mcp_descriptor(backend_url)];
        list.extend(self.connectors.iter().map(|c| c.descriptor()));
        list
    }

    pub async fn deliver_turn(
        &self,
        harness_id: &str,
        endpoint: &DeliveryEndpoint,
        message_id: &str,
        content: &str,
    ) -> DeliveryOutcome {
        if let Some(driver) = self.by_id(harness_id) {
            return driver.deliver_turn(endpoint, message_id, content).await;
        }
        DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: format!("unknown harness connector: {harness_id}"),
        }
    }

    pub async fn discover_all(&self, snap: &SystemSnapshot) -> Vec<DiscoveredSession> {
        let batches = futures_util::future::join_all(
            self.connectors.iter().map(|driver| driver.discover_local(snap)),
        )
        .await;
        self.complete_sessions(&snap.identity, &snap.live_agents, Some(snap), batches.into_iter().flatten().collect())
    }

    /// Project only explicit registrations, without capturing the host or invoking a driver.
    pub fn registered_sessions(&self, identity: &str, live: &[RegistryEntry]) -> Vec<DiscoveredSession> {
        self.complete_sessions(identity, live, None, Vec::new())
    }

    fn complete_sessions(
        &self, identity: &str, live: &[RegistryEntry], snap: Option<&SystemSnapshot>,
        mut results: Vec<DiscoveredSession>,
    ) -> Vec<DiscoveredSession> {
        let covered_agent_ids: HashSet<String> = results.iter().filter_map(|s| s.agent_id.clone()).collect();
        for entry in live {
            let reg = &entry.registration;
            if reg.identity.as_deref().unwrap_or("global") != identity {
                continue;
            }
            if covered_agent_ids.contains(&reg.agent_id) {
                continue;
            }
            let harness = reg
                .session
                .as_ref()
                .map(|s| s.client.clone())
                .or_else(|| {
                    reg.client_info
                        .as_ref()
                        .and_then(|c| self.match_mcp_client(&c.client_name, &HashMap::new()))
                        .map(|d| d.id().to_string())
                })
                .unwrap_or_else(|| {
                    if reg.entry_type.as_deref() == Some("agent") {
                        "agent".into()
                    } else {
                        "unknown".into()
                    }
                });
            let harness_display = self
                .by_id(&harness)
                .map(|d| d.display_name().to_string())
                .unwrap_or_else(|| harness.clone());
            let ws_connected = entry.ws_connected.unwrap_or(false);
            let is_surrogate = reg.url == "surrogate://hub";
            results.push(DiscoveredSession {
                lifecycle: None,
                short_id: short_id_of(&reg.agent_id),
                agent_id: Some(reg.agent_id.clone()),
                harness,
                harness_display,
                native_session_id: reg.session.as_ref().map(|s| s.id.clone()),
                name: reg
                    .session
                    .as_ref()
                    .and_then(|s| s.name.clone())
                    .or_else(|| Some(reg.name.clone())),
                remarks: reg.session.as_ref().and_then(|s| s.remarks.clone()),
                identity: reg.identity.clone().unwrap_or_else(|| "global".into()),
                project_path: reg.project_path.clone(),
                project_name: reg.project_name.clone(),
                pid: reg.pid,
                host_pid: reg.pid,
                process_chain: snap.map(|s| s.chain_for(reg.pid)).unwrap_or_default(),
                bridge_state: if is_surrogate {
                    BridgeState::SurrogateOnline
                } else if entry.healthy && ws_connected {
                    BridgeState::Online
                } else {
                    BridgeState::Unbridged
                },
                healable: false,
                heal_reason: None,
                endpoint_hint: reg
                    .session
                    .as_ref()
                    .and_then(|s| s.transport.as_ref())
                    .and_then(|t| t.endpoint.clone()),
                sidecar_path: None,
                ws_connected,
                healthy: entry.healthy,
                peer_id: None,
                peer_display_name: None,
            });
        }

        results.sort_by(|a, b| {
            state_rank(&a.bridge_state)
                .cmp(&state_rank(&b.bridge_state))
                .then_with(|| a.harness.cmp(&b.harness))
                .then_with(|| a.project_name.cmp(&b.project_name))
                .then_with(|| a.short_id.cmp(&b.short_id))
        });
        results
    }

    pub fn gc_all(&self, snap: &SystemSnapshot) -> Vec<String> {
        let mut removed = Vec::new();
        for d in &self.connectors {
            removed.extend(d.gc_stale(snap));
        }
        removed
    }
}

pub fn http_mcp_descriptor(backend_url: &str) -> HarnessDescriptor {
    let base = backend_url.trim_end_matches('/');
    HarnessDescriptor {
        id: "http-mcp".into(),
        display_name: "Direct Backend HTTP MCP (只接后端)".into(),
        connector_mode: ConnectorMode::BackendHttpMcpOnly,
        plain_mcp_supported: true,
        plain_mcp_limitation: "仅适合控制端/编排器/脚本主动查询、发送、自愈与管理；普通 HTTP MCP 无法主动唤醒沉睡的 Coding Agent。".into(),
        wake_mechanism: "无本地唤醒面；通过 POST /mcp 标准 Streamable HTTP 直接调用后端全部操作工具。".into(),
        setup_command: format!("直接将 MCP URL 指向 {base}/mcp"),
        installed: true,
        status_detail: format!("后端已就绪：{base}/mcp"),
        config_snippet: serde_json::to_string_pretty(&serde_json::json!({
            "mcpServers": {
                "open-agent-bridge": {
                    "type": "http",
                    "url": format!("{base}/mcp")
                }
            }
        }))
        .unwrap_or_default(),
    }
}

fn state_rank(s: &BridgeState) -> u8 {
    match s {
        BridgeState::Online => 0,
        BridgeState::SurrogateOnline => 1,
        BridgeState::DroppedRecoverable => 2,
        BridgeState::NeedsAttach => 3,
        BridgeState::Unbridged => 4,
    }
}

pub fn build_stable_client_agent_id(
    client_name: &str,
    project_path: &str,
    identity: &str,
    session_salt: &str,
) -> String {
    let safe_client: String = client_name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '-' })
        .collect();
    let mut hasher = Sha256::new();
    hasher.update(format!("{safe_client}\0{project_path}\0{identity}\0{session_salt}"));
    let digest = hex::encode(hasher.finalize());
    format!("client-{safe_client}-{}", &digest[..12])
}

pub const SURROGATE_URL: &str = "surrogate://hub";

pub struct SurrogateRegistrationArgs<'a> {
    pub agent_id: &'a str,
    pub harness: &'a str,
    pub session_id: &'a str,
    pub project_path: &'a str,
    pub pid: u32,
    pub name: Option<String>,
    pub transport: SessionTransport,
    pub identity: &'a str,
}

pub fn surrogate_registration(args: SurrogateRegistrationArgs<'_>) -> AgentRegistration {
    let SurrogateRegistrationArgs {
        agent_id,
        harness,
        session_id,
        project_path,
        pid,
        name,
        transport,
        identity,
    } = args;
    let project_name = Path::new(project_path)
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("workspace")
        .to_string();
    AgentRegistration {
        agent_id: agent_id.to_string(),
        name: name.clone().unwrap_or_else(|| project_name.clone()),
        url: SURROGATE_URL.to_string(),
        ws_url: String::new(), // A surrogate has no independent WS endpoint.
        port: 0,
        project_path: project_path.to_string(),
        project_name,
        project_type: "unknown".to_string(),
        card: Default::default(),
        registered_at: chrono::Utc::now().timestamp_millis(),
        entry_type: Some("client".to_string()),
        identity: Some(identity.to_string()),
        client_info: Some(oab_protocol::compat::ClientInfo {
            client_name: harness.to_string(),
            client_version: "2.0.0-surrogate".to_string(),
        }),
        session: Some(oab_protocol::compat::SessionInfo {
            client: harness.to_string(),
            id: session_id.to_string(),
            name,
            remarks: None,
            transport: Some(transport),
        }),
        session_status: None,
        pid: Some(pid),
        host: Some(local_hostname()),
    }
}
