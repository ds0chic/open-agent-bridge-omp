use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use oab_connectors::prompt::build_injection_prompt;
use oab_connectors::{
    build_stable_client_agent_id, BoundSession, ConnectorRegistry, DeliveryEndpoint, HostContext, PipeOutcomeKind,
};
use oab_protocol::compat::{
    AgentCapabilities, AgentCard, AgentRegistration, ChannelDeliveryState, ChannelMessage,
    ClientInfo, SessionInfo, SessionTransport, DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE,
};
use oab_protocol::mcp::mcp_tool_definitions;
use oab_sys::proc_tree::{local_hostname, ProcessSnapshot};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{ AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, Notify, RwLock};
use tokio_tungstenite::tungstenite::Message as WsMsg;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct McpOptions {
    pub backend_url: String,
    pub project_path: String,
    pub identity: String,
    pub host_pid: Option<u32>,
    pub auto_start_backend: bool,
}

struct ManagedReceipt<'a> {
    proof: Uuid,
    session: &'a str,
}

pub struct BridgeRuntime {
    opts: McpOptions,
    connectors: Arc<ConnectorRegistry>,
    http: reqwest::Client,
    host_pid: u32,
    client_name: RwLock<String>,
    client_version: RwLock<String>,
    resolved_project_path: RwLock<String>,
    client_agent_id: RwLock<Option<String>>,
    native_session: RwLock<Option<BoundSession>>,
    /// All concurrently hosted sessions for multi-session harnesses (e.g. Antigravity
    /// multi-cascade LS, OpenCode 2.x), keyed by stable `agent_id`.
    sessions: RwLock<HashMap<String, BoundSession>>,
    multi_session: AtomicBool,
    registered: AtomicBool,
    /// Signalled after a rebind so the WS loop re-identifies under the new id(s) at once
    /// instead of at its next 15 s identify tick (RC-4, OPUS-08).
    rebound: Notify,
}

impl BridgeRuntime {
    pub fn new(opts: McpOptions) -> Arc<Self> {
        let host_pid = opts.host_pid.unwrap_or_else(|| {
            let snap = ProcessSnapshot::capture();
            let ppid = snap.parent_of(std::process::id());
            snap.find_non_shell_ancestor(ppid, 6)
                .map(|n| n.pid)
                .unwrap_or(ppid)
        });
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(15))
            .build()
            .expect("reqwest client");
        let project = opts.project_path.clone();
        Arc::new(Self {
            opts,
            connectors: Arc::new(ConnectorRegistry::new()),
            http,
            host_pid,
            client_name: RwLock::new("unknown".into()),
            client_version: RwLock::new("0.0.0".into()),
            resolved_project_path: RwLock::new(project),
            client_agent_id: RwLock::new(None),
            native_session: RwLock::new(None),
            sessions: RwLock::new(HashMap::new()),
            multi_session: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            rebound: Notify::new(),
        })
    }

    pub async fn refresh_host_binding(&self) -> bool {
        let cname = self.client_name.read().await.clone();
        let proj = self.resolved_project_path.read().await.clone();
        let env_map: HashMap<String, String> = std::env::vars().collect();
        let Some(driver) = self.connectors.match_mcp_client(&cname, &env_map) else {
            return false;
        };
        let is_multi = driver.supports_multi_session();
        self.multi_session.store(is_multi, Ordering::SeqCst);

        let ctx = HostContext::from_current_env(self.host_pid, Some(proj.clone()));
        let resolved = driver.resolve_host_sessions(&ctx).await;

        if !resolved.is_empty() {
            if let Some(bp) = resolved[0].project_path.as_deref().filter(|s| !s.is_empty()) {
                *self.resolved_project_path.write().await = bp.to_string();
            }
            let fallback_proj = self.resolved_project_path.read().await.clone();
            let existing = self.sessions.read().await.clone();

            let mut new_map: HashMap<String, BoundSession> = HashMap::with_capacity(resolved.len());
            let mut primary_id: Option<String> = None;
            let mut primary_bound: Option<BoundSession> = None;

            for mut bound in resolved {
                let effective_proj = bound
                    .project_path
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&fallback_proj)
                    .to_string();
                let stable = build_stable_client_agent_id(
                    &cname,
                    &effective_proj,
                    &self.opts.identity,
                    &bound.session_id,
                );
                // Preserve local session_info name/remarks edits across 2s polls
                if let Some(prev) = existing.get(&stable) {
                    if bound.name.is_none() {
                        bound.name = prev.name.clone();
                    }
                    if bound.remarks.is_none() {
                        bound.remarks = prev.remarks.clone();
                    }
                }
                if primary_id.is_none() {
                    primary_id = Some(stable.clone());
                    primary_bound = Some(bound.clone());
                }
                new_map.insert(stable, bound);
            }

            let old_primary = self.client_agent_id.read().await.clone();
            let mut changed = old_primary != primary_id || existing.len() != new_map.len();
            if !changed {
                for (aid, b) in &new_map {
                    match existing.get(aid) {
                        Some(old_b)
                            if old_b.session_id == b.session_id
                                && old_b.name == b.name
                                && old_b.project_path == b.project_path => {}
                        _ => {
                            changed = true;
                            break;
                        }
                    }
                }
            }

            *self.sessions.write().await = new_map;
            *self.native_session.write().await = primary_bound;
            *self.client_agent_id.write().await = primary_id;
            return changed;
        }

        let had_sessions = !self.sessions.read().await.is_empty()
            || self.native_session.read().await.is_some()
            || self.client_agent_id.read().await.is_none();
        if had_sessions {
            self.sessions.write().await.clear();
            *self.native_session.write().await = None;
            let fallback = build_stable_client_agent_id(
                &cname,
                &proj,
                &self.opts.identity,
                &format!("pid-{}", self.host_pid),
            );
            *self.client_agent_id.write().await = Some(fallback);
        }
        had_sessions
    }

    async fn build_registration_for(
        &self,
        agent_id: String,
        bound: Option<&BoundSession>,
    ) -> AgentRegistration {
        let cname = self.client_name.read().await.clone();
        let cver = self.client_version.read().await.clone();
        let fallback_proj = self.resolved_project_path.read().await.clone();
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
            pid: Some(self.host_pid),
            host: Some(local_hostname()),
        }
    }

    async fn build_registrations(&self) -> Vec<AgentRegistration> {
        let map = self.sessions.read().await.clone();
        if !map.is_empty() {
            let mut out = Vec::with_capacity(map.len());
            for (aid, bound) in map {
                out.push(self.build_registration_for(aid, Some(&bound)).await);
            }
            return out;
        }
        let Some(aid) = self.client_agent_id.read().await.clone() else {
            return Vec::new();
        };
        let bound = self.native_session.read().await.clone();
        vec![self.build_registration_for(aid, bound.as_ref()).await]
    }

    async fn active_agent_ids(&self) -> Vec<String> {
        let primary = self.client_agent_id.read().await.clone();
        let map = self.sessions.read().await;
        if map.is_empty() {
            return primary.into_iter().collect();
        }
        let mut ids: Vec<String> = Vec::with_capacity(map.len());
        if let Some(p) = primary.as_ref() {
            if map.contains_key(p) {
                ids.push(p.clone());
            }
        }
        for aid in map.keys() {
            if primary.as_deref() != Some(aid.as_str()) {
                ids.push(aid.clone());
            }
        }
        ids
    }

    async fn identify_frame(&self) -> Option<String> {
        let ids = self.active_agent_ids().await;
        if ids.is_empty() {
            return None;
        }
        if self.multi_session.load(Ordering::SeqCst) && !self.sessions.read().await.is_empty() {
            Some(json!({ "type": "identify_sessions", "agentIds": ids }).to_string())
        } else {
            Some(json!({ "type": "identify", "agentId": ids[0] }).to_string())
        }
    }

    async fn managed_identify(&self, instance: &str) -> Option<Value> {
        let sessions: Vec<Value> = self.build_registrations().await.into_iter().filter_map(|reg| {
            let session = reg.session?;
            (reg.session_status.as_deref() == Some("bound") && session.client == "omp" && !session.id.trim().is_empty())
                .then(|| json!({"agentId":reg.agent_id, "client":session.client, "nativeSessionId":session.id}))
        }).collect();
        (!sessions.is_empty() && sessions.len() <= 64).then(|| json!({
            "type": "identify_managed", "instanceId": instance,
            "identity": self.opts.identity, "sessions": sessions,
        }))
    }

    fn ws_generation(snapshot: &Value) -> Result<Option<String>> {
        anyhow::ensure!(snapshot["type"] == "snapshot", "Hub did not send its initial snapshot");
        snapshot.get("managedHubInstanceId").map(|v| {
            let id = v.as_str().and_then(|s| Uuid::parse_str(s).ok())
                .context("managed Hub snapshot is missing its instance")?;
            Ok(id.to_string())
        }).transpose()
    }

    async fn expected_managed_generation(&self) -> Result<Option<String>> {
        #[cfg(windows)]
        return crate::managed_hub::verify_existing_if_configured(&self.opts.backend_url, None).await;
        #[cfg(not(windows))]
        Ok(None)
    }

    async fn register_with_backend(&self) -> Result<()> {
        // Fixed stage codes for the isolated OMP diagnostic build. Never log
        // endpoint values, identities, session identifiers or response bodies.
        let trace_omp = self.client_name.read().await.as_str() == "omp-coding-agent";
        let trace = |stage| {
            if trace_omp {
                eprintln!("[oab-mcp] omp-register-stage={stage}");
            }
        };
        match self.expected_managed_generation().await {
            Ok(Some(_)) => trace("managed-verified"),
            Ok(None) => trace("managed-not-configured"),
            Err(error) => {
                trace("managed-precheck-failed");
                return Err(error);
            }
        }
        let regs = self.build_registrations().await;
        if regs.is_empty() {
            trace("no-registration-data");
            return Ok(());
        }
        let url = format!(
            "{}/agents/register",
            self.opts.backend_url.trim_end_matches('/')
        );
        for reg in regs {
            let response = match self.http.post(&url).json(&reg).send().await {
                Ok(response) => response,
                Err(error) => {
                    trace("post-transport-failed");
                    return Err(error.into());
                }
            };
            let status = response.status();
            trace(if status.is_success() {
                "post-2xx"
            } else if status.is_client_error() {
                "post-4xx"
            } else if status.is_server_error() {
                "post-5xx"
            } else {
                "post-other-status"
            });
            response.error_for_status()?;
        }
        Ok(())
    }

    /// Re-resolve the native session(s); when changed (or initial registration had not yet
    /// reached the hub), register every live id and notify the WS loop to re-identify (OPUS-08, OPUS-16).
    pub async fn rebind_if_changed(&self) -> Result<()> {
        if self.refresh_host_binding().await {
            self.registered.store(false, Ordering::SeqCst);
        }
        if !self.registered.load(Ordering::SeqCst) {
            self.register_with_backend().await?;
            self.registered.store(true, Ordering::SeqCst);
            self.rebound.notify_one();
        }
        Ok(())
    }

    /// `actor_id` is the id the message was addressed to: the hub accepts an ACK only
    /// from the message's target.
    async fn post_ack(
        &self,
        msg: &ChannelMessage,
        actor_id: &str,
        state: ChannelDeliveryState,
        detail: String,
        managed: Option<&ManagedReceipt<'_>>,
    ) -> Result<()> {
        let mut body = json!({
            "conversationId": msg.conversation_id,
            "messageId": msg.message_id,
            "state": state,
            "actorId": actor_id,
            "actorType": "client",
            "timestamp": chrono::Utc::now().timestamp_millis(),
            "detail": detail,
            "attemptCount": msg.attempt_count,
        });
        if let Some(managed) = managed {
            body["managedReceiptProof"] = json!(managed.proof.to_string());
        }
        let url = format!("{}/channel/ack", self.opts.backend_url.trim_end_matches('/'));
        self.http.post(url).json(&body).send().await?.error_for_status()?;
        Ok(())
    }

    async fn handle_incoming_message(&self, msg: ChannelMessage, relayed: bool, managed: Option<&ManagedReceipt<'_>>) {
        if let Err(e) = self.rebind_if_changed().await {
            eprintln!("[oab-mcp] registration failed: {e:#}");
        } else if let Err(e) = self.deliver_incoming(msg, relayed, managed).await {
            eprintln!("[oab-mcp] ACK failed: {e:#}");
        }
    }

    async fn deliver_incoming(&self, msg: ChannelMessage, relayed: bool, managed: Option<&ManagedReceipt<'_>>) -> Result<()> {
        let primary_id = self
            .client_agent_id
            .read()
            .await
            .clone()
            .expect("only an identified connection receives channel messages, and identifying needs an id");
        let actor = msg.to_agent_id.clone().unwrap_or_else(|| primary_id.clone());
        if msg.from_agent_id == actor {
            if managed.is_some() {
                return self.post_ack(&msg, &actor, ChannelDeliveryState::Failed,
                    format!("{PRE_NATIVE_FAILURE} self-delivery is not a managed native handoff"), managed).await;
            }
            return Ok(());
        }
        let owned_bound = {
            let map = self.sessions.read().await;
            map.get(&actor).cloned()
        };
        let bound = match owned_bound {
            Some(b) => Some(b),
            None if actor == primary_id => self.native_session.read().await.clone(),
            None => {
                // Mail for an id this connector no longer holds fails explicitly; it is
                // never injected into another session nor dropped in silence (RC-4, OPUS-07/08).
                return self
                    .post_ack(
                        &msg,
                        &actor,
                        ChannelDeliveryState::Failed,
                        format!(
                            "{PRE_NATIVE_FAILURE} {actor} was rebound to {primary_id}; the message was not injected."
                        ),
                        managed,
                    )
                    .await;
            }
        };
        let Some(bound) = bound else {
            return self
                .post_ack(
                    &msg,
                    &actor,
                    ChannelDeliveryState::Failed,
                    format!("{PRE_NATIVE_FAILURE} {actor} has no bound native session."),
                    managed,
                )
                .await;
        };
        if let Some(target_sid) = msg
            .meta
            .as_ref()
            .and_then(|m| m.get("targetSessionId"))
            .and_then(|v| v.as_str())
        {
            if target_sid != bound.session_id {
                return self.post_ack(
                    &msg,
                    &actor,
                    ChannelDeliveryState::Failed,
                    format!(
                        "{PRE_NATIVE_FAILURE} Target session {target_sid} != active session {}",
                        bound.session_id
                    ),
                    managed,
                )
                .await;
            }
        }

        let exact_omp = if let Some(receipt) = managed {
            match &bound.endpoint {
                DeliveryEndpoint::HostInboxPipe { owner, pipe, session_id }
                    if bound.harness == "omp" && bound.session_id == receipt.session && session_id == receipt.session =>
                {
                    Some((owner, pipe, session_id))
                }
                _ => return self.post_ack(&msg, &actor, ChannelDeliveryState::Failed,
                    format!("{PRE_NATIVE_FAILURE} exact managed OMP session is no longer bound"), managed).await,
            }
        } else { None };

        self.post_ack(
            &msg,
            &actor,
            ChannelDeliveryState::DeliveredToBridge,
            "Received by local MCP connector".into(),
            managed,
        )
        .await?;

        let prompt = build_injection_prompt(&msg, "reply (open-agent-bridge MCP tool)", relayed);
        let (ok, kind, detail) = match exact_omp {
            Some((owner, pipe, session)) => {
                let input = json!({"type":"user","id":msg.message_id,"sessionId":session,
                    "message":{"role":"user","content":prompt}});
                let ack = oab_sys::pipe_io::request_exact_omp_ack(pipe, owner, &input, &msg.message_id,
                    session, Duration::from_secs(5)).await;
                (ack.ok, ack.kind, ack.detail)
            }
            None => {
                let outcome = self.connectors.deliver_turn(&bound.harness, &bound.endpoint, &msg.message_id, &prompt).await;
                (outcome.ok, outcome.kind, outcome.detail)
            }
        };
        if ok {
            self.post_ack(&msg, &actor, ChannelDeliveryState::DisplayedToClient, detail, managed)
                .await
        } else {
            let prefix = match kind {
                PipeOutcomeKind::Unknown => DELIVERY_UNKNOWN,
                _ => PRE_NATIVE_FAILURE,
            };
            self.post_ack(
                &msg,
                &actor,
                ChannelDeliveryState::Failed,
                format!("{prefix} {detail}"),
                managed,
            )
            .await
        }
    }

    pub async fn activate_and_spawn_loops(self: Arc<Self>, cname: String, cver: String) {
        *self.client_name.write().await = cname;
        *self.client_version.write().await = cver;
        if let Err(e) = crate::ensure_backend(&self.http, &self.opts.backend_url, self.opts.auto_start_backend, None).await {
            eprintln!("[oab-mcp] backend unavailable at startup (will retry in background): {e:#}");
        }
        if let Err(e) = self.rebind_if_changed().await {
            eprintln!("[oab-mcp] initial register: {e:#}");
        }

        // Watcher: re-bind session when IDE/CLI creates or updates native session record
        let rt_watch = Arc::clone(&self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            let mut last_err: Option<String> = None;
            loop {
                ticker.tick().await;
                match rt_watch.rebind_if_changed().await {
                    Ok(()) => last_err = None,
                    Err(e) => {
                        let msg = format!("{e:#}");
                        if last_err.as_deref() != Some(msg.as_str()) {
                            eprintln!("[oab-mcp] rebind: {msg}");
                            last_err = Some(msg);
                        }
                    }
                }
            }
        });

        // Heartbeat every 20s for every active session hosted by this bridge
        let rt_hb = Arc::clone(&self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(20));
            loop {
                ticker.tick().await;
                let ids = rt_hb.active_agent_ids().await;
                let mut need_reregister = false;
                for aid in ids {
                    let url = format!(
                        "{}/agents/{}/heartbeat",
                        rt_hb.opts.backend_url.trim_end_matches('/'),
                        aid
                    );
                    if let Ok(r) = rt_hb.http.post(url).send().await {
                        if r.status() == reqwest::StatusCode::NOT_FOUND {
                            need_reregister = true;
                        }
                    }
                }
                if need_reregister {
                    if let Err(e) = rt_hb.register_with_backend().await {
                        eprintln!("[oab-mcp] register: {e:#}");
                    }
                }
            }
        });

        // WS event receiver for inbound channel.message
        let rt_ws = Arc::clone(&self);
        tokio::spawn(async move {
            let mut backoff_ms = 250u64;
            loop {
                let ws_url = format!(
                    "{}/ws",
                    rt_ws
                        .opts
                        .backend_url
                        .trim_end_matches('/')
                        .replacen("http", "ws", 1)
                );
                if let Ok(Ok((mut ws, _))) = tokio::time::timeout(
                    Duration::from_secs(5), tokio_tungstenite::connect_async(&ws_url)
                ).await {
                    // The first frame is the existing server snapshot. Only
                    // the managed server adds its generation; no extra HTTP lookup.
                    let snapshot = match tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
                        Ok(Some(Ok(WsMsg::Text(txt)))) => serde_json::from_str::<Value>(&txt).ok(),
                        _ => None,
                    };
                    let generation = match snapshot.as_ref().map(Self::ws_generation).transpose() {
                        Ok(Some(m)) => m,
                        Ok(None) | Err(_) => {
                            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                            backoff_ms = (backoff_ms * 2).min(5_000);
                            continue;
                        }
                    };
                    match rt_ws.expected_managed_generation().await {
                        Ok(expected) if expected == generation => {},
                        _ => {
                            rt_ws.registered.store(false, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                            backoff_ms = (backoff_ms * 2).min(5_000);
                            continue;
                        }
                    }
                    let _ = rt_ws.refresh_host_binding().await;
                    // WS transport is not a proof that the current Hub has the registration.
                    rt_ws.registered.store(false, Ordering::SeqCst);
                    if let Err(e) = rt_ws.register_with_backend().await {
                        eprintln!("[oab-mcp] register: {e:#}");
                        drop(ws);
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        backoff_ms = (backoff_ms * 2).min(5_000);
                        continue;
                    }
                    // This flag means HTTP registration only. Managed WS routing
                    // is confirmed separately by the generation + exact tuple.
                    rt_ws.registered.store(true, Ordering::SeqCst);
                    let mut managed_expected: Option<Value> = None;
                    let mut managed_confirmed = false;
                    let mut hb = tokio::time::interval(Duration::from_secs(15));
                    let mut verify = None;
                    if generation.is_none() {
                        backoff_ms = 250;
                    }
                    loop {
                        tokio::select! {
                            _ = async {
                                if let Some(deadline) = verify {
                                    tokio::time::sleep_until(deadline).await;
                                } else {
                                    std::future::pending::<()>().await;
                                }
                            } => break,
                            _ = async {
                                tokio::select! {
                                    _ = rt_ws.rebound.notified() => {},
                                    _ = hb.tick() => {},
                                }
                            }, if verify.is_none() => {
                                if let Some(id) = generation.as_deref() {
                                    if let Some(claim) = rt_ws.managed_identify(id).await {
                                        if ws.send(WsMsg::Text(claim.to_string().into())).await.is_err() {
                                            break;
                                        }
                                        managed_expected = Some(claim);
                                        verify = Some(tokio::time::Instant::now() + Duration::from_secs(2));
                                    } else if managed_expected.is_some() {
                                        // Retire a formerly bound route on a now unbound connection.
                                        break;
                                    }
                                } else if let Some(frame) = rt_ws.identify_frame().await {
                                    if ws.send(WsMsg::Text(frame.into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            frame = ws.next() => {
                                match frame {
                                    Some(Ok(WsMsg::Text(txt))) => {
                                        if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                                            let ev = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
                                            if ev == "error" {
                                                eprintln!("[oab-mcp] hub refused a frame: {}", v["error"]);
                                            }
                                            if ev == "managed_route_refused" && generation.is_some() {
                                                rt_ws.registered.store(false, Ordering::SeqCst);
                                                break;
                                            }
                                            if ev == "identified_managed" && generation.is_some() {
                                                if !managed_expected.as_ref().is_some_and(|claim| {
                                                    ["instanceId", "identity", "sessions"].iter().all(|k| v[*k] == claim[*k])
                                                }) {
                                                    break;
                                                }
                                                managed_confirmed = true;
                                                verify = None;
                                                backoff_ms = 250;
                                            }
                                            if ev == "channel.message" {
                                                if generation.is_some() && !managed_confirmed { break; }
                                                if let Ok(msg) = serde_json::from_value::<ChannelMessage>(v["data"].clone()) {
                                                    let managed = if let Some(id) = generation.as_deref() {
                                                        let envelope = &v["managedReceipt"];
                                                        let Some((proof, session)) = envelope["proof"].as_str()
                                                            .and_then(|p| Uuid::parse_str(p).ok())
                                                            .zip(envelope["nativeSessionId"].as_str()) else { break };
                                                        if envelope["instanceId"].as_str() != Some(id) { break; }
                                                        Some(ManagedReceipt { proof, session })
                                                    } else { None };
                                                    rt_ws.handle_incoming_message(msg, false, managed.as_ref()).await;
                                                }
                                            }
                                        }
                                    }
                                    Some(Ok(_)) => {}
                                    _ => break,
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(5_000);
            }
        });
    }

    async fn resolve_caller_identity(
        &self,
        tool_name: &str,
        args: &Value,
    ) -> Result<(Option<String>, Option<String>), &'static str> {
        let explicit = args.get("fromAgentId").or_else(|| {
            if matches!(tool_name, "session_info" | "channel_inbox") {
                args.get("agentId")
            } else {
                None
            }
        });
        let fallback_proj = self.resolved_project_path.read().await.clone();
        let name_for = |bound: Option<&BoundSession>| -> Option<String> {
            bound.and_then(|b| b.name.clone()).or_else(|| {
                let p = bound
                    .and_then(|b| b.project_path.as_deref())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&fallback_proj);
                Some(Path::new(p).file_name().and_then(|s| s.to_str()).unwrap_or("oab").to_string())
            })
        };

        let sessions = self.sessions.read().await;
        if let Some(value) = explicit {
            let hint = value.as_str().filter(|s| !s.is_empty() && s.trim() == *s)
                .ok_or("fromAgentId must be one exact non-empty agentId or native sessionId.")?;
            if let Some(bound) = sessions.get(hint) {
                return Ok((Some(hint.to_string()), name_for(Some(bound))));
            }
            let mut by_native_id = sessions.iter().filter(|(_, bound)| bound.session_id == hint);
            let Some((aid, bound)) = by_native_id.next() else {
                return Err("The named MCP caller is not currently bound to this bridge. No action was taken.");
            };
            if by_native_id.next().is_some() {
                return Err("The native caller ID is ambiguous. Pass the exact agentId as fromAgentId.");
            }
            return Ok((Some(aid.clone()), name_for(Some(bound))));
        }

        if self.multi_session.load(Ordering::SeqCst) || sessions.len() > 1 {
            // The connector's primary is only polling order, not the tab making this call.
            if sessions.len() == 1 {
                let (aid, bound) = sessions.iter().next().expect("one binding");
                return Ok((Some(aid.clone()), name_for(Some(bound))));
            }
            let requires_caller = matches!(tool_name,
                "send" | "ask" | "reply" | "message_client_session" | "wake_session" | "session_info"
            ) || (tool_name == "manage_session" && args.get("target").and_then(Value::as_str).is_none());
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
        drop(sessions);
        let caller_id = self.client_agent_id.read().await.clone();
        let bound = self.native_session.read().await.clone();
        Ok((caller_id, name_for(bound.as_ref())))
    }

    async fn delegate_to_backend_mcp(&self, name: &str, args: Value) -> Value {
        let caller = match self.resolve_caller_identity(name, &args).await {
            Ok(caller) => caller,
            Err(reason) => return mcp_caller_error(reason),
        };
        self.forward_to_backend_mcp(name, args, caller).await
    }

    async fn forward_to_backend_mcp(
        &self,
        name: &str,
        mut args: Value,
        (caller_id, caller_name): (Option<String>, Option<String>),
    ) -> Value {
        let url = format!("{}/mcp", self.opts.backend_url.trim_end_matches('/'));
        if name == "wake_session" && caller_id.is_none() {
            return mcp_caller_error("Wake from MCP stdio requires a bound caller.");
        }
        // Send the validated stable ID in the header, not an alternate payload identity.
        if let Some(obj) = args.as_object_mut() {
            obj.remove("fromAgentId");
        }
        let mut req = self.http.post(url).json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": args
            }
        }));
        if let Some(cid) = caller_id {
            let header = reqwest::header::HeaderValue::from_str(&cid)
                .ok()
                .filter(|value| value.to_str().is_ok() && !cid.is_empty());
            let Some(header) = header else {
                return mcp_caller_error("The bound MCP caller cannot be represented in a request header.");
            };
            req = req.header(oab_protocol::mcp::HEADER_AGENT_ID, header);
        }
        if let Some(cname) = caller_name {
            let encoded = oab_protocol::mcp::encode_header_utf8(&cname);
            req = req.header(oab_protocol::mcp::HEADER_AGENT_NAME_ENCODED, encoded);
            if oab_protocol::mcp::is_valid_ascii_header_value(&cname) {
                if let Ok(hv) = reqwest::header::HeaderValue::from_str(&cname) {
                    req = req.header(oab_protocol::mcp::HEADER_AGENT_NAME, hv);
                }
            }
        }
        let submission = matches!(name, "send" | "reply" | "resend_message");
        match req.send().await {
            Ok(res) => {
                let status = res.status();
                let val: Value = match res.json().await {
                    Ok(val) => val,
                    Err(_) if submission => return submission_unknown(),
                    Err(_) => Value::Null,
                };
                if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                    && val.get("code").and_then(Value::as_str) == Some("hub_draining")
                {
                    return json!({"content":[{"type":"text","text":"Hub maintenance: this request was not admitted."}],"isError":true});
                }
                if status.is_success() {
                    decode_backend_tool_result(val)
                } else {
                    json!({
                        "content": [{ "type": "text", "text": format!("Backend /mcp HTTP {status}: {val}") }],
                        "isError": true
                    })
                }
            }
            Err(_) if submission => submission_unknown(),
            Err(e) => json!({
                "content": [{ "type": "text", "text": format!("Backend /mcp unreachable ({}): {e}", self.opts.backend_url) }],
                "isError": true
            }),
        }
    }
}

fn submission_unknown() -> Value {
    json!({
        "content": [{"type":"text","text":"Hub response lost or unavailable. Submission outcome is unknown; inspect the original conversation or message status before considering a resend."}],
        "isError": true
    })
}

pub async fn run_mcp_stdio(opts: McpOptions) -> Result<()> {
    run_mcp_streams(opts, tokio::io::stdin(), tokio::io::stdout()).await
}

pub async fn run_mcp_streams<R, W>(opts: McpOptions, reader: R, mut writer: W) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let runtime = BridgeRuntime::new(opts);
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
    let mut initialized = false;
    let read_result = loop {
        match oab_sys::pipe_io::bounded_line(&mut lines, &mut line, oab_sys::pipe_io::MAX_LINE).await {
            Ok(0) => break Ok(()), Err(e) => break Err(e), Ok(_) => {}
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
                        *runtime.resolved_project_path.write().await = p;
                    }
                }
                if !initialized {
                    initialized = true;
                    // Publish client capabilities before any follow-up tool call, rather
                    // than depending on background registration having started.
                    *runtime.client_name.write().await = cname.clone();
                    *runtime.client_version.write().await = cver.clone();
                    let rt = Arc::clone(&runtime);
                    tokio::spawn(async move { rt.activate_and_spawn_loops(cname, cver).await; });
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
                    let _ = out_tx.send(json!({ "jsonrpc": "2.0", "id": id_val, "result": {} }).to_string()).await;
                }
            }
            "tools/list" => {
                if let Some(id_val) = id {
                    let _ = out_tx.send(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id_val,
                            "result": { "tools": stdio_mcp_tool_definitions() }
                        })
                        .to_string(),
                    ).await;
                }
            }
            "tools/call" => {
                let rt = Arc::clone(&runtime);
                let tx = out_tx.clone();
                let permit = permits.clone().acquire_owned().await.expect("semaphore stays open");
                tokio::spawn(async move {
                    let _permit = permit;
                    let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    let mut args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
                    // Do not convert a stdio wake notification into an HTTP request with a reply id.
                    if tool_name == "wake_session" && id.as_ref().is_none_or(Value::is_null) {
                        return;
                    }
                    if let Err(e) = rt.rebind_if_changed().await {
                        eprintln!("[oab-mcp] rebind: {e:#}");
                    }
                    if args.get("identity").is_none() {
                        if let Some(obj) = args.as_object_mut() {
                            obj.insert("identity".into(), json!(rt.opts.identity));
                        }
                    }
                    if tool_name == "session_info" || tool_name == "manage_session" {
                        // Ensure local stdio client updates its own registration immediately if metadata changed
                        let (res, target_aid) = match rt.resolve_caller_identity(tool_name, &args).await {
                            Ok(caller) => {
                                let target = caller.0.clone();
                                (rt.forward_to_backend_mcp(tool_name, args.clone(), caller).await, target)
                            }
                            Err(reason) => (mcp_caller_error(reason), None),
                        };
                        if tool_name == "session_info"
                            && res.get("isError").is_none()
                            && (args.get("name").is_some() || args.get("remarks").is_some())
                        {
                            let primary_aid = rt.client_agent_id.read().await.clone();
                            if let Some(ref tid) = target_aid {
                                if let Some(bound) = rt.sessions.write().await.get_mut(tid) {
                                    if let Some(n) = args.get("name").and_then(|v| v.as_str()) {
                                        bound.name = Some(n.to_string());
                                    }
                                    if let Some(r) = args.get("remarks").and_then(|v| v.as_str()) {
                                        bound.remarks = Some(r.to_string());
                                    }
                                }
                            }
                            if target_aid == primary_aid {
                                if let Some(bound) = rt.native_session.write().await.as_mut() {
                                    if let Some(n) = args.get("name").and_then(|v| v.as_str()) {
                                        bound.name = Some(n.to_string());
                                    }
                                    if let Some(r) = args.get("remarks").and_then(|v| v.as_str()) {
                                        bound.remarks = Some(r.to_string());
                                    }
                                }
                            }
                            if let Err(e) = rt.register_with_backend().await {
                                eprintln!("[oab-mcp] register: {e:#}");
                            }
                        }
                        if let Some(id_val) = id {
                            let _ = tx.send(
                                json!({ "jsonrpc": "2.0", "id": id_val, "result": res }).to_string(),
                            ).await;
                        }
                        return;
                    }
                    let result = rt.delegate_to_backend_mcp(tool_name, args).await;
                    if let Some(id_val) = id {
                        let _ = tx.send(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id_val,
                                "result": result
                            })
                            .to_string(),
                        ).await;
                    }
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

    for aid in runtime.active_agent_ids().await {
        let _ = runtime
            .http
            .delete(format!(
                "{}/agents/{}",
                runtime.opts.backend_url.trim_end_matches('/'),
                aid
            ))
            .send()
            .await;
    }
    drop(out_tx);
    writer_task.await?;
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


fn mcp_caller_error(reason: &str) -> Value {
    json!({ "isError": true, "content": [{ "type": "text", "text": reason }] })
}

fn stdio_mcp_tool_definitions() -> Vec<Value> {
    let mut definitions = mcp_tool_definitions();
    for tool in &mut definitions {
        if matches!(tool["name"].as_str(), Some(
            "send" | "ask" | "reply" | "message_client_session" | "wake_session" | "session_info" | "manage_session"
        )) {
            tool["inputSchema"]["properties"]["fromAgentId"] = json!({
                "type": "string",
                "description": "Exact agentId or native sessionId of the calling session, not the destination. Required when the stdio host has multiple bound sessions and the tool acts as the caller."
            });
        }
    }
    definitions
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_tool_envelope_must_carry_a_result() {
        assert_eq!(decode_backend_tool_result(json!({"error":{"code":-32603}}))["isError"], true);
        assert_eq!(decode_backend_tool_result(Value::Null)["isError"], true);
        assert_eq!(decode_backend_tool_result(json!({"result":null}))["isError"], true);
        let result = json!({"content": [], "isError": false});
        assert_eq!(decode_backend_tool_result(json!({"result":result.clone()})), result);
    }

    #[test]
    fn decode_file_uri_handles_windows_drive() {
        #[cfg(windows)]
        {
            assert_eq!(
                decode_file_uri("file:///C:/work/my%20proj").as_deref(),
                Some("C:\\work\\my proj")
            );
        }
        assert!(decode_file_uri("http://example.com").is_none());
    }

    /// A fake hub that records every POST body sent to `/channel/ack`.
    async fn ack_recorder() -> (String, Arc<std::sync::Mutex<Vec<Value>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let mut response = "HTTP/1.1 201 Created\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}".to_string();
                if req.starts_with("POST /channel/ack") {
                    let body = req.split("\r\n\r\n").nth(1).unwrap();
                    sink.lock().unwrap().push(serde_json::from_str::<Value>(body).unwrap());
                } else if req.starts_with("POST /mcp ") {
                    let (headers, body) = req.split_once("\r\n\r\n").unwrap();
                    let call: Value = serde_json::from_str(body).unwrap();
                    let reply = json!({
                        "jsonrpc": "2.0",
                        "id": call["id"].clone(),
                        "result": {"content": [], "isError": false},
                    }).to_string();
                    response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                        reply.len(),
                    );
                    sink.lock().unwrap().push(json!({
                        "mcp": call,
                        "callerHeader": headers.lines().find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case(oab_protocol::mcp::HEADER_AGENT_ID).then(|| value.trim())
                        }),
                    }));
                }
                sock.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (base, seen)
    }

    fn message_to(to: &str) -> ChannelMessage {
        serde_json::from_value(json!({
            "conversationId": "c-rc4", "messageId": format!("m-{to}"), "fromAgentId": "rc4-sender",
            "toAgentId": to, "content": "hi", "createdAt": 1
        }))
        .unwrap()
    }

    /// RC-4 (OPUS-07/08): mail the connector cannot inject is acknowledged as failed by the
    /// id it was addressed to, instead of being dropped without a trace.
    #[tokio::test]
    async fn undeliverable_mail_is_acked_failed_by_its_addressee() {
        let (base, seen) = ack_recorder().await;
        let rt = BridgeRuntime::new(McpOptions {
            backend_url: base,
            project_path: ".".into(),
            identity: "global".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        });
        *rt.client_agent_id.write().await = Some("client-claude-rc4new".into());

        rt.deliver_incoming(message_to("client-claude-rc4old"), false, None).await.unwrap();
        rt.deliver_incoming(message_to("client-claude-rc4new"), false, None).await.unwrap();

        let acks = seen.lock().unwrap().clone();
        assert_eq!(acks.len(), 2, "{acks:?}");
        assert_eq!(acks[0]["actorId"], "client-claude-rc4old");
        assert_eq!(acks[0]["state"], "failed");
        assert!(acks[0]["detail"].as_str().unwrap().starts_with(PRE_NATIVE_FAILURE));
        assert_eq!(acks[1]["actorId"], "client-claude-rc4new");
        assert_eq!(acks[1]["state"], "failed");
        assert!(acks[1]["detail"].as_str().unwrap().contains("no bound native session"));
    }

    #[tokio::test]
    async fn stdio_mcp_initialize_and_tools_list_work() {
        let reqs = concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"clientInfo\":{\"name\":\"claude-code\",\"version\":\"1.0\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n"
        );
        let (writer, mut reader) = tokio::io::duplex(8192);
        let opts = McpOptions {
            backend_url: "http://127.0.0.1:1".into(),
            project_path: ".".into(),
            identity: "global".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        };
        // Real MCP clients drain stdout concurrently. tools/list can exceed the
        // duplex buffer; awaiting the writer before reading would deadlock.
        let mut text = String::new();
        let (sent, read) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                run_mcp_streams(opts, reqs.as_bytes(), writer),
                tokio::io::AsyncReadExt::read_to_string(&mut reader, &mut text),
            )
        })
        .await
        .expect("stdio initialize and tools/list timed out");
        sent.unwrap();
        read.unwrap();
        let lines: Vec<Value> = text
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["result"]["serverInfo"]["name"], "open-agent-bridge");
        let tools = lines[1]["result"]["tools"].as_array().unwrap();
        assert_eq!(tools, &stdio_mcp_tool_definitions());
        let wake = tools.iter().find(|tool| tool["name"] == "wake_session").unwrap();
        assert_eq!(wake["inputSchema"]["properties"]["fromAgentId"]["type"], "string");
    }

    #[tokio::test]
    async fn r4_opus_08_and_r3_03_tool_call_rebinds_and_injects_identity_for_session_info() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let recorded = Arc::new(std::sync::Mutex::new(Vec::<(String, Value)>::new()));
        let rec_clone = Arc::clone(&recorded);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                let first_line = raw.lines().next().unwrap_or("").to_string();
                let body = raw
                    .split("\r\n\r\n")
                    .nth(1)
                    .and_then(|b| serde_json::from_str::<Value>(b).ok())
                    .unwrap_or(Value::Null);
                rec_clone.lock().unwrap().push((first_line.clone(), body.clone()));
                let resp_body = if first_line.starts_with("GET /health") {
                    r#"{"status":"ok","product":"open-agent-bridge","protocolMajor":2}"#.to_string()
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": { "content": [{ "type": "text", "text": "ok" }] }
                    })
                    .to_string()
                };
                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = sock.write_all(http_resp.as_bytes()).await;
            }
        });

        let reqs = concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"clientInfo\":{\"name\":\"claude-code\",\"version\":\"2.0\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"session_info\",\"arguments\":{}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"manage_session\",\"arguments\":{\"action\":\"inspect\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"method\":\"tools/call\",\"params\":{\"name\":\"wake_session\",\"arguments\":{\"target\":\"client-notification-target\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"tools/call\",\"params\":{\"name\":\"wake_session\",\"arguments\":{\"target\":\"client-null-id-target\"}}}\n"
        );
        let (writer, mut reader) = tokio::io::duplex(8192);
        let opts = McpOptions {
            backend_url: base.clone(),
            project_path: ".".into(),
            identity: "team-r4".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        };
        run_mcp_streams(opts, reqs.as_bytes(), writer).await.unwrap();
        let mut out = String::new();
        reader.read_to_string(&mut out).await.unwrap();

        let calls = recorded.lock().unwrap().clone();
        // OPUS-08: tools/call registered with backend immediately via rebind_if_changed
        assert!(
            calls.iter().any(|(line, _)| line.starts_with("POST /agents/register")),
            "expected immediate POST /agents/register on tools/call, got {calls:?}"
        );
        // R3-03: both session_info and manage_session received the non-default identity
        let mcp_calls: Vec<&Value> = calls
            .iter()
            .filter(|(line, _)| line.starts_with("POST /mcp"))
            .map(|(_, b)| b)
            .collect();
        assert_eq!(mcp_calls.len(), 2, "{calls:?}");
        for b in mcp_calls {
            assert_eq!(b["params"]["arguments"]["identity"], "team-r4", "{b}");
        }

        // OPUS-08 direct check: when session changes on a live runtime, rebind_if_changed
        // registers AND notifies `rebound` immediately instead of swallowing `changed == true`.
        recorded.lock().unwrap().clear();
        let rt2 = BridgeRuntime::new(McpOptions {
            backend_url: base,
            project_path: ".".into(),
            identity: "team-r4".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        });
        *rt2.client_name.write().await = "claude-code".into();
        let wait_rebound = rt2.rebound.notified();
        tokio::pin!(wait_rebound);
        wait_rebound.as_mut().enable();
        rt2.rebind_if_changed().await.unwrap();
        tokio::time::timeout(Duration::from_millis(200), wait_rebound)
            .await
            .expect("rebind_if_changed must notify WS loop immediately");
        assert!(
            recorded
                .lock()
                .unwrap()
                .iter()
                .any(|(line, _)| line.starts_with("POST /agents/register"))
        );
    }

    #[tokio::test]
    async fn r4_opus_16_stdio_spawns_recovery_loops_when_hub_starts_late() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // Reserve a loopback port and close it so initial ensure_backend fails
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        let base = format!("http://{addr}");

        let rt = BridgeRuntime::new(McpOptions {
            backend_url: base,
            project_path: ".".into(),
            identity: "late-ns".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        });
        // Activate while Hub is unreachable — must NOT abort background recovery loops
        Arc::clone(&rt)
            .activate_and_spawn_loops("claude-code".into(), "2.0".into())
            .await;

        let registered = Arc::new(tokio::sync::Notify::new());
        let reg_signal = Arc::clone(&registered);
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let raw = String::from_utf8_lossy(&buf[..n]);
                if raw.starts_with("POST /agents/register") {
                    reg_signal.notify_one();
                }
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                    .await;
            }
        });

        tokio::time::timeout(Duration::from_secs(4), registered.notified())
            .await
            .expect("late-starting hub never received background registration from stdio");
    }

    #[tokio::test]
    async fn multi_session_caller_identity_and_non_primary_delivery() {
        let (base, seen) = ack_recorder().await;
        let rt = BridgeRuntime::new(McpOptions {
            backend_url: base,
            project_path: "C:\\work\\proj".into(),
            identity: "global".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        });
        let owner = oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap();
        let make_bound = |cid: &str, name: &str| BoundSession {
            harness: "antigravity".into(),
            session_id: cid.into(),
            name: Some(name.into()),
            remarks: None,
            project_path: Some("C:\\work\\proj".into()),
            transport: SessionTransport {
                kind: "stdio".into(),
                endpoint: None,
            },
            endpoint: oab_connectors::DeliveryEndpoint::AntigravityLs {
                owner: owner.clone(),
                url: "http://127.0.0.1:1".into(),
                csrf: "csrf".into(),
                cascade_id: cid.into(),
            },
            sidecar_path: None,
        };
        let aid_a = "client-antigravity-a";
        let aid_b = "client-antigravity-b";
        rt.sessions.write().await.insert(aid_a.into(), make_bound("cas-a", "Conv A"));
        rt.sessions.write().await.insert(aid_b.into(), make_bound("cas-b", "Conv B"));
        *rt.client_agent_id.write().await = Some(aid_b.into());
        *rt.native_session.write().await = Some(make_bound("cas-b", "Conv B"));

        let (resolved, name) = rt
            .resolve_caller_identity("send", &json!({ "fromAgentId": "cas-a" })).await.unwrap();
        assert_eq!(resolved.as_deref(), Some(aid_a));
        assert_eq!(name.as_deref(), Some("Conv A"));
        assert_eq!(
            rt.resolve_caller_identity("reply", &json!({ "fromAgentId": aid_a })).await.unwrap().0.as_deref(),
            Some(aid_a)
        );

        rt.multi_session.store(true, Ordering::SeqCst);
        for tool in ["send", "ask", "reply", "wake_session"] {
            let ambiguous = rt.delegate_to_backend_mcp(tool, json!({
                "target": aid_b, "message": "no caller"
            })).await;
            assert_eq!(ambiguous["isError"], true, "{tool}: {ambiguous}");
        }
        assert_eq!(rt.resolve_caller_identity("find_sessions", &json!({})).await.unwrap(), (None, None));
        let aid_alias = "client-antigravity-a-other-scope";
        rt.sessions.write().await.insert(aid_alias.into(), make_bound("cas-a", "Alias"));
        assert!(rt.resolve_caller_identity("wake_session", &json!({"fromAgentId": "cas-a"})).await.is_err());
        assert_eq!(
            rt.resolve_caller_identity("wake_session", &json!({"fromAgentId": aid_a})).await.unwrap().0.as_deref(),
            Some(aid_a)
        );
        rt.sessions.write().await.remove(aid_alias);
        let response = rt.delegate_to_backend_mcp("wake_session", json!({
            "fromAgentId": "cas-a", "target": aid_b
        })).await;
        assert_ne!(response["isError"], true);
        {
            let requests = seen.lock().unwrap();
            let wake = requests.iter().find(|v| v["mcp"]["params"]["name"] == "wake_session").unwrap();
            assert_eq!(wake["callerHeader"], aid_a);
            assert_eq!(wake["mcp"]["params"]["arguments"], json!({"target": aid_b}));
        }

        rt.deliver_incoming(message_to(aid_a), false, None).await.unwrap();
        let acks = seen.lock().unwrap().clone();
        assert!(
            acks.iter()
                .any(|a| a["actorId"] == aid_a && a["state"] == "delivered_to_bridge"),
            "{acks:?}"
        );

        // With A gone, legacy no-hint calls use lone B, but stale explicit A never does.
        rt.sessions.write().await.remove(aid_a);
        assert_eq!(rt.resolve_caller_identity("send", &json!({})).await.unwrap().0.as_deref(), Some(aid_b));
        for tool in ["send", "ask", "reply", "wake_session"] {
            for stale in [json!(aid_a), json!("cas-a"), json!(""), json!(null)] {
                let response = rt.delegate_to_backend_mcp(tool, json!({
                    "fromAgentId": stale, "target": aid_b, "message": "must not be sent"
                })).await;
                assert_eq!(response["isError"], true, "{tool}: {response}");
            }
        }
        rt.sessions.write().await.clear();
        let no_caller = rt.delegate_to_backend_mcp("wake_session", json!({"target": aid_b})).await;
        assert_eq!(no_caller["isError"], true);
        // Only the explicit valid wake reached the fake Hub; rejected calls cannot refresh activity.
        assert_eq!(seen.lock().unwrap().iter().filter(|v| v.get("mcp").is_some()).count(), 1);

    }

    #[tokio::test]
    async fn delegate_to_backend_mcp_handles_non_ascii_caller_name() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let cap_bg = Arc::clone(&captured);

        tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else { return };
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            *cap_bg.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).to_string();
            let body = r#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });

        let rt = BridgeRuntime::new(McpOptions {
            backend_url: format!("http://{addr}"),
            project_path: "C:\\work\\中文项目".into(),
            identity: "global".into(),
            host_pid: Some(std::process::id()),
            auto_start_backend: false,
        });
        let owner = oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap();
        let aid = "client-antigravity-unicode";
        *rt.client_agent_id.write().await = Some(aid.into());
        *rt.native_session.write().await = Some(BoundSession {
            harness: "antigravity".into(),
            session_id: "cas-unicode".into(),
            name: Some("Fastsh 项目优化分析".into()),
            remarks: None,
            project_path: Some("C:\\work\\中文项目".into()),
            transport: SessionTransport {
                kind: "stdio".into(),
                endpoint: None,
            },
            endpoint: oab_connectors::DeliveryEndpoint::AntigravityLs {
                owner,
                url: "http://127.0.0.1:1".into(),
                csrf: "csrf".into(),
                cascade_id: "cas-unicode".into(),
            },
            sidecar_path: None,
        });

        let res = rt.delegate_to_backend_mcp("list_agents", json!({})).await;
        assert_ne!(res.get("isError").and_then(|v| v.as_bool()), Some(true), "{res}");
        let raw_req = captured.lock().unwrap().clone();
        let lower = raw_req.to_ascii_lowercase();
        assert!(lower.contains("x-oab-agent-name-encoded:"), "{raw_req}");
        assert!(!lower.contains("\nx-oab-agent-name:"), "{raw_req}");
        let enc_line = raw_req
            .lines()
            .find(|l| l.to_ascii_lowercase().starts_with("x-oab-agent-name-encoded:"))
            .expect("missing encoded header");
        let enc_val = enc_line.split_once(':').unwrap().1.trim();
        assert_eq!(
            oab_protocol::mcp::decode_header_utf8(enc_val).as_deref(),
            Some("Fastsh 项目优化分析")
        );
    }
}
