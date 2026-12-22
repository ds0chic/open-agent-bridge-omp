//! Thin host adapter. Local filesystem events and tool calls invalidate one
//! owner-checked session snapshot. The WS read loop never awaits a native
//! injection, HTTP ACK, or filesystem scan.
use anyhow::{ensure, Context, Result};
use futures_util::{SinkExt, StreamExt};
use oab_connectors::{
    binding_events::BindingEvents, build_stable_client_agent_id, BoundSession, ConnectorRegistry,
    HostContext,
};
use oab_protocol::compat::{
    valid_native_id, AgentCapabilities, AgentCard, AgentRegistration, ClientInfo, SessionInfo,
    SessionTransport,
};
use oab_protocol::mcp::{mcp_tool_definitions, HEADER_AGENT_ID, HEADER_SESSION_TOKEN};
use oab_sys::proc_tree::{local_hostname, ProcessOwner, ProcessSnapshot};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch, Mutex};
use tokio_tungstenite::tungstenite::Message as WsMsg;
use uuid::Uuid;

mod delivery;
mod socket;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone)]
pub struct McpOptions {
    pub backend_url: String,
    pub project_path: String,
    pub identity: String,
    pub host_pid: Option<u32>,
    pub auto_start_backend: bool,
}

#[derive(Clone, Default, PartialEq, Eq)]
struct Bindings {
    primary: Option<String>,
    sessions: HashMap<String, BoundSession>,
    multi: bool,
}

impl Bindings {
    fn ids(&self) -> Vec<String> {
        if self.sessions.is_empty() {
            return self.primary.clone().into_iter().collect();
        }
        let mut ids = self.sessions.keys().cloned().collect::<Vec<_>>();
        ids.sort();
        if let Some(index) = ids.iter().position(|id| self.primary.as_ref() == Some(id)) {
            ids.swap(0, index);
        }
        ids
    }

    fn same_route(&self, other: &Self, actor: &str) -> bool {
        match (self.sessions.get(actor), other.sessions.get(actor)) {
            (Some(a), Some(b)) => {
                a.session_id == b.session_id && a.harness == b.harness && a.endpoint == b.endpoint
            }
            (None, None) => {
                self.primary.as_deref() == Some(actor) && other.primary.as_deref() == Some(actor)
            }
            _ => false,
        }
    }
}

struct Connection {
    epoch: u64,
    token: String,
    ids: HashSet<String>,
    bindings: Arc<Bindings>,
}

struct BridgeRuntime {
    opts: McpOptions,
    connectors: ConnectorRegistry,
    http: reqwest::Client,
    host: HostContext,
    owner: Option<ProcessOwner>,
    client_name: String,
    client_version: String,
    // Serialized refresh, never held by WS ingress or during native handoff.
    refresh: Mutex<()>,
    bindings: watch::Sender<Arc<Bindings>>,
    active: watch::Sender<Option<Arc<Connection>>>,
    superseded: AtomicBool,
    /// Why the Hub was not there at startup, until it answers.
    start_error: std::sync::Mutex<Option<String>>,
}

impl BridgeRuntime {
    fn new(opts: McpOptions, client_name: String, client_version: String) -> Result<Arc<Self>> {
        // Capture once. A launching app-server's ancestry is immutable; retain
        // that chain, not the whole process table. Explicit hosts need no scan.
        let (host_pid, proc_snap) = if let Some(pid) = opts.host_pid {
            (pid, ProcessSnapshot::default())
        } else {
            let snap = ProcessSnapshot::capture();
            let ppid = snap.parent_of(std::process::id());
            let pid = snap
                .find_non_shell_ancestor(ppid, 6)
                .map_or(ppid, |node| node.pid);
            (
                pid,
                ProcessSnapshot::from_nodes(snap.ancestry(pid, snap.by_pid.len())),
            )
        };
        let env = [
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "CLAUDE_CODE_MESSAGING_TOKEN",
            "AGENT_BRIDGE_CODEX_WS_URL",
            "AGENT_BRIDGE_CODEX_THREAD_ID",
            "GROK_SESSION_ID",
            "GROK_HOME",
        ]
        .into_iter()
        .filter_map(|key| std::env::var(key).ok().map(|v| (key.to_owned(), v)))
        .collect();
        let host = HostContext {
            host_pid,
            proc_snap,
            env,
            project_path: Some(opts.project_path.clone()),
        };
        Ok(Arc::new(Self {
            owner: ProcessOwner::capture(host_pid),
            connectors: ConnectorRegistry::new(),
            http: oab_connectors::local_http_client()?,
            opts,
            host,
            client_name,
            client_version,
            refresh: Mutex::new(()),
            bindings: watch::Sender::new(Arc::new(Bindings::default())),
            active: watch::Sender::new(None),
            superseded: AtomicBool::new(false),
            start_error: Default::default(),
        }))
    }

    fn driver(&self) -> Option<&dyn oab_connectors::HarnessConnector> {
        self.connectors
            .match_mcp_client(&self.client_name, &self.host.env)
            .filter(|driver| driver.id() != "omp")
    }

    async fn refresh_host_binding(&self) -> Arc<Bindings> {
        let _single = self.refresh.lock().await;
        let previous = self.bindings.borrow().clone();
        let Some(driver) = self.driver() else {
            return previous;
        };
        let mut next = Bindings {
            multi: driver.supports_multi_session(),
            ..Bindings::default()
        };
        if self
            .owner
            .as_ref()
            .is_some_and(|owner| owner.is_current(self.host.host_pid))
        {
            for mut bound in driver.resolve_host_sessions(&self.host).await {
                if !valid_native_id(&bound.session_id) {
                    continue;
                }
                let project = bound
                    .project_path
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&self.opts.project_path);
                let id = build_stable_client_agent_id(
                    &self.client_name,
                    project,
                    &self.opts.identity,
                    &bound.session_id,
                );
                if let Some(old) = previous.sessions.get(&id) {
                    if bound.name.is_none() {
                        bound.name.clone_from(&old.name);
                    }
                    if bound.remarks.is_none() {
                        bound.remarks.clone_from(&old.remarks);
                    }
                }
                next.primary.get_or_insert_with(|| id.clone());
                next.sessions.insert(id, bound);
            }
            // Tool-only identity until the first live sidecar is published.
            next.primary.get_or_insert_with(|| {
                build_stable_client_agent_id(
                    &self.client_name,
                    &self.opts.project_path,
                    &self.opts.identity,
                    &format!("pid-{}", self.host.host_pid),
                )
            });
        }
        if previous.as_ref() == &next {
            return previous;
        }
        let next = Arc::new(next);
        self.bindings.send_replace(next.clone());
        next
    }

    async fn watch_host(&self) {
        let events = self
            .driver()
            .and_then(|driver| BindingEvents::for_host(driver.id(), &self.host));
        loop {
            // Re-arm *before* scanning, including initial publication or
            // atomic replacement while the preceding resolution was running.
            let signal = events.as_ref().map(BindingEvents::arm);
            self.refresh_host_binding().await;
            let Some(signal) = signal else {
                return;
            };
            let result = match signal {
                Ok(wait) => wait.await,
                Err(err) => Err(err),
            };
            if let Err(err) = result {
                tracing::warn!(
                    "binding events unavailable ({err}); relying on tool and reconnect events"
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn set_start_error(&self, error: Option<String>) {
        *self.start_error.lock().unwrap_or_else(|e| e.into_inner()) = error;
    }

    /// The Hub is away. Say why it did not start, or only the log would know.
    fn hub_unavailable(&self, reason: &str) -> Value {
        match &*self.start_error.lock().unwrap_or_else(|e| e.into_inner()) {
            Some(cause) => mcp_caller_error(&format!("{reason} The Hub was not reachable at startup: {cause}")),
            None => mcp_caller_error(reason),
        }
    }

    async fn background(self: Arc<Self>) {
        if let Err(err) = crate::ensure_backend(
            &self.http,
            &self.opts.backend_url,
            self.opts.auto_start_backend,
            None,
        )
        .await
        {
            tracing::warn!("hub not ready at startup; waiting for reconnect: {err:#}");
            self.set_start_error(Some(start_error_text(&format!("{err:#}"))));
        }
        let (dispatcher, jobs, receipts) = delivery::Dispatcher::new();
        let dispatcher = Arc::new(dispatcher);
        // Separate tasks keep a slow native handoff or filesystem scan out of
        // the connection's poll path. No detached worker outlives this stream.
        let mut workers = tokio::task::JoinSet::new();
        let host = self.clone();
        workers.spawn(async move { host.watch_host().await });
        let delivery = self.clone();
        let worker = dispatcher.clone();
        workers.spawn(async move { worker.deliver(&delivery, jobs).await });
        let reporter = self.clone();
        workers.spawn(async move { delivery::ack_worker(&reporter, receipts).await });
        let socket = self.socket_loop(&dispatcher);
        tokio::pin!(socket);
        loop {
            tokio::select! {
                _ = &mut socket => break, // Superseded: do not reclaim or admit more work.
                Some(result) = workers.join_next() => {
                    if let Err(err) = result {
                        tracing::warn!("stdio worker stopped: {err}");
                        self.active.send_replace(None);
                        break;
                    }
                }
            }
        }
        workers.shutdown().await;
    }

    fn build_registration_for(
        &self,
        agent_id: String,
        bound: Option<&BoundSession>,
    ) -> AgentRegistration {
        let cname = self.client_name.clone();
        let cver = self.client_version.clone();
        let fallback_proj = self.opts.project_path.clone();
        let project_path = bound
            .and_then(|b| b.project_path.as_deref())
            .filter(|s| !s.is_empty())
            .unwrap_or(&fallback_proj)
            .to_string();
        let project_name = Path::new(&project_path)
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("workspace")
            .to_string();

        let (session, session_status, name) = match bound {
            Some(b) => (
                Some(SessionInfo {
                    client: b.harness.clone(),
                    id: b.session_id.clone(),
                    name: b.name.clone(),
                    remarks: b.remarks.clone(),
                    transport: Some(b.transport.clone()),
                }),
                Some("bound".to_string()),
                b.name.clone().unwrap_or_else(|| project_name.clone()),
            ),
            None => (
                Some(SessionInfo {
                    client: cname.clone(),
                    id: String::new(),
                    name: None,
                    remarks: None,
                    transport: Some(SessionTransport {
                        kind: "stdio".into(),
                        endpoint: None,
                    }),
                }),
                Some("unbound".to_string()),
                project_name.clone(),
            ),
        };

        let base = self.opts.backend_url.trim_end_matches('/');
        let ws_url = format!("{}/ws", base.replacen("http", "ws", 1));
        AgentRegistration {
            agent_id,
            name,
            url: String::new(),
            ws_url,
            port: 0,
            project_path,
            project_name,
            project_type: "unknown".into(),
            card: AgentCard {
                name: cname.clone(),
                description: format!("{cname} MCP session"),
                url: String::new(),
                version: env!("CARGO_PKG_VERSION").into(),
                capabilities: AgentCapabilities::default(),
                skills: vec![],
                default_input_modes: None,
                default_output_modes: None,
            },
            registered_at: chrono::Utc::now().timestamp_millis(),
            entry_type: Some("client".into()),
            identity: Some(self.opts.identity.clone()),
            client_info: Some(ClientInfo {
                client_name: cname,
                client_version: cver,
            }),
            session,
            session_status,
            pid: Some(self.host.host_pid),
            host: Some(local_hostname()),
        }
    }

    fn resolve_caller_identity(
        &self,
        bindings: &Bindings,
        tool_name: &str,
        args: &Value,
    ) -> Result<(Option<String>, Option<String>), &'static str> {
        let explicit = args.get("fromAgentId").or_else(|| {
            if tool_name == "channel_inbox" {
                args.get("agentId")
            } else {
                None
            }
        });
        let fallback_proj = self.opts.project_path.clone();
        let name_for = |bound: Option<&BoundSession>| -> Option<String> {
            bound.and_then(|b| b.name.clone()).or_else(|| {
                let p = bound
                    .and_then(|b| b.project_path.as_deref())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&fallback_proj);
                Some(
                    Path::new(p)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("oab")
                        .to_string(),
                )
            })
        };

        let sessions = &bindings.sessions;
        if let Some(value) = explicit {
            let hint = value
                .as_str()
                .filter(|s| !s.is_empty() && s.trim() == *s)
                .ok_or("fromAgentId must be one exact non-empty agentId or native sessionId.")?;
            if let Some(bound) = sessions.get(hint) {
                return Ok((Some(hint.to_string()), name_for(Some(bound))));
            }
            let mut by_native_id = sessions
                .iter()
                .filter(|(_, bound)| bound.session_id == hint);
            let Some((aid, bound)) = by_native_id.next() else {
                return Err("The named MCP caller is not currently bound to this bridge. No action was taken.");
            };
            if by_native_id.next().is_some() {
                return Err(
                    "The native caller ID is ambiguous. Pass the exact agentId as fromAgentId.",
                );
            }
            return Ok((Some(aid.clone()), name_for(Some(bound))));
        }

        if bindings.multi || sessions.len() > 1 {
            // The connector's primary follows the latest observation, not the tab making this call.
            if sessions.len() == 1 {
                let (aid, bound) = sessions.iter().next().expect("one binding");
                return Ok((Some(aid.clone()), name_for(Some(bound))));
            }
            let requires_caller = matches!(tool_name, "send" | "reply") || (tool_name == "channel_inbox" && sessions.len() > 1)
                || (tool_name == "manage_session"
                    && args.get("target").and_then(Value::as_str).is_none());
            return if !requires_caller {
                Ok((None, None))
            } else if sessions.is_empty() {
                Err("This shared MCP host has no bound caller. Open its session before calling this tool.")
            } else {
                Err("More than one session is open on this MCP host. Pass the exact fromAgentId of the calling session.")
            };
        }

        // Use a single binding snapshot when available; legacy standalone clients
        // without a native session retain their older anonymous/PID identity.
        if let Some((aid, bound)) = sessions.iter().next() {
            return Ok((Some(aid.clone()), name_for(Some(bound))));
        }
        Ok((bindings.primary.clone(), name_for(None)))
    }

    /// A bridge with a registered caller never falls back to an anonymous
    /// header-only request while waiting for the replacement Hub.
    async fn session_for(&self, original: &Bindings, actor: &str) -> Option<Arc<Connection>> {
        let mut active = self.active.subscribe();
        let wait = async {
            loop {
                // Observe the watch version first: a later terminal transition
                // either sets the flag now or wakes changed() below.
                let current = active.borrow_and_update().clone();
                if self.superseded.load(Ordering::Acquire)
                    || !self.bindings.borrow().same_route(original, actor)
                {
                    return None;
                }
                if let Some(current) = current {
                    if current.ids.contains(actor) && current.bindings.same_route(original, actor) {
                        return Some(current);
                    }
                }
                active.changed().await.ok()?;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .ok()
            .flatten()
    }

    async fn call_tool(&self, params: &Value) -> Value {
        let bindings = self.refresh_host_binding().await;
        self.forward_tool(params, bindings).await
    }

    async fn forward_tool(&self, params: &Value, bindings: Arc<Bindings>) -> Value {
        let name = params["name"].as_str().unwrap_or_default();
        let mut args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let (caller_id, caller_name) = match self.resolve_caller_identity(&bindings, name, &args) {
            Ok(caller) => caller,
            Err(reason) => return mcp_caller_error(reason),
        };
        if caller_id.is_none() && self.driver().is_some() && submission(name) {
            return mcp_caller_error("This operation requires a live, unambiguous caller.");
        }
        let Some(obj) = args.as_object_mut() else {
            return mcp_caller_error("Tool arguments must be an object.");
        };
        if obj
            .get("identity")
            .is_some_and(|id| id.as_str() != Some(self.opts.identity.as_str()))
        {
            return mcp_caller_error("Tool identity differs from the current bridge.");
        }
        obj.insert("identity".into(), json!(self.opts.identity));
        obj.remove("fromAgentId");
        let envelope = match request_envelope(name, args, params.get("_meta")) {
            Ok(envelope) => envelope,
            Err(reason) => return mcp_caller_error(reason),
        };
        // Only retry confirmed unadmitted submissions (e.g. 503 hub_draining or 401/403)
        // once when the idempotency key exists; never replay uncertain outcomes.
        let retryable =
            caller_id.is_some() && envelope["params"]["_meta"]["clientMessageId"].is_string();
        let mut uncertain = false;
        let mut attempts = 0;
        loop {
            let mut req = self
                .http
                .post(format!(
                    "{}/mcp",
                    self.opts.backend_url.trim_end_matches('/')
                ))
                .json(&envelope);
            if let Some(id) = caller_id.as_deref() {
                let Some(session) = self.session_for(&bindings, id).await else {
                    return if uncertain {
                        submission_unknown()
                    } else if self.superseded.load(Ordering::Acquire) {
                        mcp_caller_error("This bridge was superseded by a newer session owner. No action was taken.")
                    } else {
                        self.hub_unavailable(
                            "Hub connection unavailable or session changed. No action was taken.",
                        )
                    };
                };
                req = req
                    .header(HEADER_AGENT_ID, id)
                    .header(HEADER_SESSION_TOKEN, session.token.as_str());
            }
            if let Some(name) = caller_name.as_deref() {
                req = req.header(
                    oab_protocol::mcp::HEADER_AGENT_NAME_ENCODED,
                    oab_protocol::mcp::encode_header_utf8(name),
                );
                if oab_protocol::mcp::is_valid_ascii_header_value(name) {
                    req = req.header(oab_protocol::mcp::HEADER_AGENT_NAME, name);
                }
            }
            let mut delay = Duration::from_millis(250);
            let issue = match req.send().await {
                Ok(response) => {
                    self.set_start_error(None);
                    let status = response.status();
                    let val = response.json::<Value>().await.unwrap_or(Value::Null);
                    if status.is_success() {
                        if val["jsonrpc"] == "2.0"
                            && val["id"] == envelope["id"]
                            && (val["result"]["content"].is_array() || val["error"].is_object())
                        {
                            return decode_backend_tool_result(val);
                        }
                        uncertain = true;
                        "No valid Hub response."
                    } else if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                        && val["code"] == "hub_draining"
                    {
                        delay = Duration::from_secs(1);
                        "Hub maintenance: this request was not admitted."
                    } else if matches!(status.as_u16(), 401 | 403) {
                        "The Hub did not accept the current session."
                    } else if status.is_server_error() {
                        uncertain = true;
                        "Hub request failed."
                    } else if uncertain && submission(name) {
                        return submission_unknown();
                    } else {
                        return mcp_caller_error(&format!("Backend /mcp HTTP {status}: {val}"));
                    }
                }
                Err(_) => {
                    uncertain = true;
                    "Backend /mcp unavailable."
                }
            };
            if uncertain || !retryable || attempts != 0 {
                return if uncertain && submission(name) {
                    submission_unknown()
                } else {
                    self.hub_unavailable(issue)
                };
            }
            attempts += 1;
            tokio::time::sleep(delay).await;
        }
    }
}

fn submission(name: &str) -> bool {
    matches!(name, "send" | "reply" | "resend_message")
}

fn request_envelope(name: &str, args: Value, meta: Option<&Value>) -> Result<Value, &'static str> {
    let mut params = json!({"name": name, "arguments": args});
    if matches!(name, "send" | "reply") {
        let key = match meta.and_then(|m| m.get("clientMessageId")) {
            None => Uuid::new_v4().to_string(),
            Some(Value::String(key)) if valid_native_id(key) => key.clone(),
            Some(_) => return Err("_meta.clientMessageId must be 1–256 non-control characters."),
        };
        // Metadata is a transport extension, not a change to public tool schemas.
        params["_meta"] = json!({ "clientMessageId": key });
    }
    Ok(json!({"jsonrpc":"2.0","method":"tools/call","id":1,"params":params}))
}

fn submission_unknown() -> Value {
    json!({
        "content": [{"type":"text","text":"Hub response lost or unavailable. Submission outcome is unknown; check the original conversation or message status. Do not retry automatically."}],
        "isError": true
    })
}

pub async fn run_mcp_streams<R, W>(mut opts: McpOptions, reader: R, mut writer: W) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (out_tx, mut out_rx) = mpsc::channel::<String>(32);

    let writer_task = tokio::spawn(async move {
        while let Some(line) = out_rx.recv().await {
            if writer.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if writer.write_all(b"\n").await.is_err() {
                break;
            }
            let _ = writer.flush().await;
        }
    });

    let mut lines = BufReader::new(reader);
    let mut line = String::new();
    let permits = Arc::new(tokio::sync::Semaphore::new(16));
    let mut runtime = None;
    let mut service = tokio::task::JoinSet::new();
    let read_result = loop {
        match oab_sys::pipe_io::bounded_line(&mut lines, &mut line, oab_sys::pipe_io::MAX_LINE)
            .await
        {
            Ok(0) => break Ok(()),
            Err(e) => break Err(e),
            Ok(_) => {}
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(req) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let id = req.get("id").cloned();
        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        match method {
            "initialize" => {
                let cname = params
                    .get("clientInfo")
                    .and_then(|c| c.get("name"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown")
                    .to_string();
                let cver = params
                    .get("clientInfo")
                    .and_then(|c| c.get("version"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("0.0.0")
                    .to_string();
                if let Some(root_uri) = params
                    .get("roots")
                    .and_then(|r| r.get(0))
                    .and_then(|r| r.get("uri"))
                    .and_then(|u| u.as_str())
                {
                    if let Some(p) = decode_file_uri(root_uri) {
                        opts.project_path = p;
                    }
                }
                if runtime.is_none() {
                    crate::set_mcp_log_client(&cname);
                    let rt = BridgeRuntime::new(opts.clone(), cname, cver)?;
                    if rt
                        .connectors
                        .by_id("omp")
                        .is_some_and(|d| d.matches_mcp_client(&rt.client_name, &rt.host.env))
                    {
                        if let Some(id) = id {
                            let _ = out_tx.send(json!({"jsonrpc": "2.0", "id": id, "error": {
                                "code": -32600, "message": "OMP uses the direct V4 extension. Run oab setup omp to replace the legacy stdio entry."
                            }}).to_string()).await;
                        }
                        continue;
                    }
                    service.spawn(rt.clone().background());
                    runtime = Some(rt);
                }
                if let Some(id_val) = id {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "result": {
                            "protocolVersion": params.get("protocolVersion").and_then(|v| v.as_str()).unwrap_or("2025-06-18"),
                            "capabilities": { "tools": { "listChanged": false } },
                            "serverInfo": { "name": "open-agent-bridge", "version": env!("CARGO_PKG_VERSION") }
                        }
                    });
                    let _ = out_tx.send(resp.to_string()).await;
                }
            }
            "notifications/initialized" => {}
            "ping" => {
                if let Some(id_val) = id {
                    let _ = out_tx
                        .send(json!({ "jsonrpc": "2.0", "id": id_val, "result": {} }).to_string())
                        .await;
                }
            }
            "tools/list" => {
                if let Some(id_val) = id {
                    let _ = out_tx
                        .send(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id_val,
                                "result": { "tools": stdio_mcp_tool_definitions() }
                            })
                            .to_string(),
                        )
                        .await;
                }
            }
            "tools/call" => {
                // A notification has no return path; don't turn it into a submitted intent.
                let Some(id) = id.filter(|id| !id.is_null()) else {
                    continue;
                };
                let rt = runtime.clone();
                let tx = out_tx.clone();
                let permit = permits
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("semaphore stays open");
                tokio::spawn(async move {
                    let _permit = permit;
                    let result = if let Some(rt) = rt {
                        rt.call_tool(&params).await
                    } else {
                        mcp_caller_error("Initialize the MCP session before calling tools.")
                    };
                    let _ = tx
                        .send(json!({"jsonrpc":"2.0","id":id,"result":result}).to_string())
                        .await;
                });
            }
            _ => {
                if let Some(id_val) = id {
                    let _ = out_tx.send(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id_val,
                            "error": { "code": -32601, "message": format!("Method not found: {method}") }
                        })
                        .to_string(),
                    ).await;
                }
            }
        }
    };

    // In-flight tool tasks retain their writer tokens. Wait for those responses
    // before closing the socket. A stale DELETE here could evict a new owner.
    drop(out_tx);
    writer_task.await?;
    service.shutdown().await;
    Ok(read_result?)
}

fn decode_file_uri(uri: &str) -> Option<String> {
    let url = reqwest::Url::parse(uri).ok()?;
    if url.scheme() != "file" || url.query().is_some() || url.fragment().is_some() {
        return None;
    }
    url.to_file_path().ok()?.into_os_string().into_string().ok()
}

fn decode_backend_tool_result(envelope: Value) -> Value {
    if envelope.get("error").is_some_and(|error| !error.is_null()) {
        return mcp_caller_error("Backend /mcp returned a JSON-RPC error.");
    }
    match envelope.get("result") {
        Some(result @ Value::Object(_)) => result.clone(),
        _ => mcp_caller_error("Backend /mcp returned no valid tool result."),
    }
}

/// What an agent may read of a startup error: not the Hub's log lines, and not without end.
fn start_error_text(error: &str) -> String {
    let error = error.split(" (last 30 lines):").next().unwrap_or_default();
    error.chars().take(1_500).collect()
}

fn mcp_caller_error(reason: &str) -> Value {
    json!({ "isError": true, "content": [{ "type": "text", "text": reason }] })
}

fn stdio_mcp_tool_definitions() -> Vec<Value> {
    let mut definitions = mcp_tool_definitions();
    for tool in &mut definitions {
        if matches!(
            tool["name"].as_str(),
            Some("send" | "reply" | "channel_inbox" | "manage_session")
        ) {
            tool["inputSchema"]["properties"]["fromAgentId"] = json!({
                "type": "string",
                "description": "Exact agentId or native sessionId of the calling session, not the destination. Required when the stdio host has multiple bound sessions and the tool acts as the caller."
            });
        }
    }
    definitions
}

#[cfg(test)]
mod stdio_fix_tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn inbox_requires_exact_caller_only_for_multiple_bindings() {
        let listener = tests::mock().await;
        let rt = tests::runtime(&listener);
        let multi = tests::routes();
        for args in [json!({}), json!({"identity":"test-ns","conversationId":"thread"})] {
            let result = rt
                .forward_tool(&json!({"name":"channel_inbox","arguments":args}), multi.clone())
                .await;
            assert_eq!(result["isError"], true);
            assert!(result["content"][0]["text"].as_str().unwrap().contains("fromAgentId"));
        }
        let caller = |bindings: &Bindings, args| {
            rt.resolve_caller_identity(bindings, "channel_inbox", &args).unwrap().0
        };
        assert_eq!(caller(&multi, json!({"agentId":"sid-B:甲"})).as_deref(), Some("b"));
        assert_eq!(caller(&multi, json!({"fromAgentId":"a"})).as_deref(), Some("a"));
        let mut single = (*multi).clone();
        single.sessions.remove("b");
        assert_eq!(caller(&single, json!({})).as_deref(), Some("a"));
        assert!(caller(&Bindings::default(), json!({"identity":"test-ns"})).is_none());
        let schema = stdio_mcp_tool_definitions().into_iter().find(|t| t["name"] == "channel_inbox").unwrap();
        assert_eq!(schema["inputSchema"]["properties"]["fromAgentId"]["type"], "string");
        assert!(listener.accept().now_or_never().is_none());
    }

    #[tokio::test]
    async fn terminal_socket_wakes_pending_and_future_bound_calls_without_a_retry() {
        let listener = tests::mock().await;
        let rt = tests::runtime(&listener);
        let mut route = (*tests::routes()).clone();
        route.sessions.remove("b");
        rt.bindings.send_replace(Arc::new(route));
        let params = json!({"name":"manage_session","arguments":{}});
        let mut pending = Box::pin(rt.call_tool(&params));
        assert!(futures_util::poll!(&mut pending).is_pending());

        let (dispatcher, _jobs, _receipts) = delivery::Dispatcher::new();
        let peer = async {
            let request = tests::Request::take(&listener, "POST /agents/register").await;
            let body = request.body.clone();
            request.reply("201 Created", &body).await;
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let claim: Value = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
            assert_eq!(claim["type"], "identify_sessions");
            ws.send(WsMsg::Text(json!({"type":"superseded"}).to_string().into())).await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(rt.socket_loop(&dispatcher), peer);
        }).await.unwrap();
        for result in [pending.now_or_never(), rt.call_tool(&params).now_or_never()] {
            let result = result.expect("superseded calls must not wait for the connection timeout");
            assert_eq!(result["isError"], true);
            assert!(result["content"][0]["text"].as_str().unwrap().contains("superseded"));
        }
        assert!(listener.accept().now_or_never().is_none());
    }

    #[tokio::test]
    async fn binding_changes_update_ws_in_place_without_reconnecting() {
        let listener = tests::mock().await;
        let rt = tests::runtime(&listener);
        let mut route1 = (*tests::routes()).clone();
        route1.sessions.remove("b");
        rt.bindings.send_replace(Arc::new(route1));

        let (dispatcher, _jobs, _receipts) = delivery::Dispatcher::new();
        let peer = async {
            let req = tests::Request::take(&listener, "POST /agents/register").await;
            let body = req.body.clone();
            req.reply("201 Created", &body).await;

            // Only one TCP accept / WS handshake for the entire lifetime.
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let claim1: Value = serde_json::from_str(
                &ws.next().await.unwrap().unwrap().into_text().unwrap(),
            )
            .unwrap();
            assert_eq!(claim1["type"], "identify_sessions");
            let epoch1 = claim1["sessionEpoch"].as_u64().unwrap();
            ws.send(WsMsg::Text(
                json!({
                    "type": "identified_sessions",
                    "sessionEpoch": epoch1,
                    "instanceId": "hub-1",
                    "sessionToken": "tok-1",
                    "agentIds": ["a"],
                    "agentId": "a"
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // Wait for active connection to publish, then add session "b".
            let mut active = rt.active.subscribe();
            while active.borrow().is_none() {
                active.changed().await.unwrap();
            }
            rt.bindings.send_replace(tests::routes());

            // Both sessions register via HTTP, then identify_sessions arrives on the SAME WS.
            for _ in 0..2 {
                let req = tests::Request::take(&listener, "POST /agents/register").await;
                let body = req.body.clone();
                req.reply("201 Created", &body).await;
            }
            let claim2: Value = serde_json::from_str(
                &ws.next().await.unwrap().unwrap().into_text().unwrap(),
            )
            .unwrap();
            assert_eq!(claim2["type"], "identify_sessions");
            let epoch2 = claim2["sessionEpoch"].as_u64().unwrap();
            assert!(epoch2 > epoch1);
            let mut ids: Vec<String> = serde_json::from_value(claim2["agentIds"].clone()).unwrap();
            ids.sort();
            assert_eq!(ids, vec!["a", "b"]);
            ws.send(WsMsg::Text(
                json!({
                    "type": "identified_sessions",
                    "sessionEpoch": epoch2,
                    "instanceId": "hub-1",
                    "sessionToken": "tok-2",
                    "agentIds": ["a", "b"],
                    "agentId": "a"
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            while active.borrow().as_ref().is_none_or(|c| c.epoch != epoch2) {
                active.changed().await.unwrap();
            }
            ws.send(WsMsg::Text(json!({"type": "superseded"}).to_string().into()))
                .await
                .unwrap();
        };

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(rt.socket_loop(&dispatcher), peer);
        })
        .await
        .unwrap();
        assert!(listener.accept().now_or_never().is_none());
    }
}
