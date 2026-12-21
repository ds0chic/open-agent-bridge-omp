use oab_sys::proc_tree::ProcessOwner;
use crate::{
    build_stable_client_agent_id, BoxFuture, BoundSession, DeliveryEndpoint, DeliveryOutcome,
    EndpointPresence, HarnessConnector, HealPlan, HostContext, PipeOutcomeKind, SystemSnapshot,
};
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use oab_protocol::api::{
    BridgeState, ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor,
};
use oab_protocol::compat::{short_id_of, SessionTransport};
use oab_sys::proc_tree::state_dir;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

/// A Codex app-server connection must complete both halves of its handshake
/// before sending thread RPCs. Do not treat unrelated notifications as replies.
pub async fn initialize_codex_ws<S>(ws: &mut WebSocketStream<S>) -> Result<()>
where S: AsyncRead + AsyncWrite + Unpin {
    let init = json!({
        "id": 1,
        "method": "initialize",
        "params": { "clientInfo": { "name": "open-agent-bridge", "version": env!("CARGO_PKG_VERSION") } }
    });
    ws.send(Message::Text(init.to_string().into())).await?;
    while let Some(frame) = ws.next().await {
        let Message::Text(raw) = frame? else { continue };
        let Ok(message) = serde_json::from_str::<Value>(&raw) else { continue };
        if message["id"].as_u64() != Some(1) { continue; }
        if let Some(error) = message.get("error") { anyhow::bail!("Codex initialize failed: {error}"); }
        anyhow::ensure!(message.get("result").is_some_and(Value::is_object), "Codex initialize returned no result");
        ws.send(Message::Text(json!({"method":"initialized"}).to_string().into())).await?;
        return Ok(());
    }
    anyhow::bail!("Codex WS closed before initialize completed")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodexBindingRecord {
    #[serde(flatten)]
    owner: ProcessOwner,
    version: u32,
    client: String,
    session_id: String,
    name: Option<String>,
    remarks: Option<String>,
    project_path: Option<String>,
    endpoint: Option<String>,
    #[serde(default)]
    strict_host_binding: bool,
}

pub struct CodexConnector;

pub fn codex_binding_path(ws_url: &str, root_state_dir: &Path) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(ws_url.as_bytes());
    let hex = hex::encode(hasher.finalize());
    root_state_dir
        .join("sessions")
        .join(format!("codex-{}.json", &hex[..16]))
}

fn read_codex_binding(path: &Path) -> Option<CodexBindingRecord> {
    let raw = std::fs::read_to_string(path).ok()?;
    let rec: CodexBindingRecord = serde_json::from_str(&raw).ok()?;
    if !rec.owner.is_current(rec.owner.pid) || rec.version != 1 || rec.client != "codex" || rec.session_id.is_empty() {
        return None;
    }
    Some(rec)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoadedThreadStatus {
    Idle,
    Active,
}

fn loaded_thread_status(status: &Value) -> Result<LoadedThreadStatus, String> {
    match status["type"].as_str() {
        Some("idle") => Ok(LoadedThreadStatus::Idle),
        Some("active") => Ok(LoadedThreadStatus::Active),
        Some("notLoaded") => Err("thread is not loaded".into()),
        Some("systemError") => Err("thread reports a system error".into()),
        _ => Err("thread status is missing or unrecognized".into()),
    }
}

const CODEX_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);

async fn codex_probe_thread_with_deadline(
    ws_url: &str,
    thread_id: &str,
    total_timeout: Duration,
) -> Result<LoadedThreadStatus, String> {
    let probe = async {
        let (mut ws, _) = tokio_tungstenite::connect_async(ws_url)
            .await
            .map_err(|e| format!("codex WS connect error: {e}"))?;

        initialize_codex_ws(&mut ws).await.map_err(|e| e.to_string())?;
        let read_req = json!({
            "id": 2,
            "method": "thread/read",
            "params": { "threadId": thread_id }
        });
        ws.send(Message::Text(read_req.to_string().into()))
            .await
            .map_err(|e| e.to_string())?;

        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(txt) = msg else { continue };
            let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
            if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
                if let Some(err) = v.get("error") {
                    return Err(err.to_string());
                }
                if v["result"]["thread"]["id"].as_str() != Some(thread_id) {
                    return Err("Codex returned a different thread".into());
                }
                return loaded_thread_status(&v["result"]["thread"]["status"]);
            }
        }
        Err("codex WS closed before thread/read".into())
    };

    tokio::time::timeout(total_timeout, probe)
        .await
        .map_err(|_| "codex probe timeout".to_string())?
}

async fn codex_probe_thread(ws_url: &str, thread_id: &str) -> Result<LoadedThreadStatus, String> {
    codex_probe_thread_with_deadline(ws_url, thread_id, CODEX_PROBE_TIMEOUT).await
}

/// Only known, owner-bound loopback app-server endpoints are eligible. Read
/// one exact thread without turns; never resume it or enumerate other threads.
pub async fn mounted_thread_loaded(
    owner: &ProcessOwner,
    path: &Path,
    ws_url: &str,
    thread_id: &str,
) -> bool {
    let Some(port) = ws_url.strip_prefix("ws://127.0.0.1:").and_then(|p| p.parse::<u16>().ok()) else {
        return false;
    };
    let still_bound = || read_codex_binding(path).is_some_and(|rec| {
        rec.owner == *owner && rec.session_id == thread_id && rec.endpoint.as_deref() == Some(ws_url)
    });
    if port == 0 || !still_bound() { return false; }
    matches!(
        codex_probe_thread(ws_url, thread_id).await,
        Ok(LoadedThreadStatus::Idle | LoadedThreadStatus::Active)
    ) && still_bound()
}

async fn deliver_via_codex_ws(ws_url: &str, thread_id: &str, content: &str) -> DeliveryOutcome {
    let (mut ws, _) = match tokio::time::timeout(
        Duration::from_secs(5),
        tokio_tungstenite::connect_async(ws_url),
    )
    .await
    {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => {
            return DeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: format!("Codex app-server unreachable ({ws_url}): {e}"),
            };
        }
        Err(_) => {
            return DeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: format!("Codex app-server connect timeout ({ws_url})"),
            };
        }
    };

    match tokio::time::timeout(Duration::from_secs(5), initialize_codex_ws(&mut ws)).await {
        Ok(Ok(())) => {}
        result => return DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: match result {
                Ok(Err(e)) => format!("Codex initialize failed: {e}"),
                _ => "Codex initialize timeout".into(),
            },
        },
    }
    let read_id = 2u64;
    let read_req = json!({
        "id": read_id,
        "method": "thread/read",
        "params": { "threadId": thread_id }
    });
    if let Err(e) = ws.send(Message::Text(read_req.to_string().into())).await {
        return DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: format!("Codex thread/read write failed: {e}"),
        };
    }

    let mut turn_id: Option<u64> = None;
    let mut waiting_for_idle = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return DeliveryOutcome {
                ok: false,
                kind: if turn_id.is_some() {
                    PipeOutcomeKind::Unknown
                } else {
                    PipeOutcomeKind::PreNative
                },
                detail: format!("Codex thread {thread_id} timed out waiting for idle/turn response"),
            };
        }
        match tokio::time::timeout(remaining, ws.next()).await {
            Ok(Some(Ok(Message::Text(txt)))) => {
                let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
                if let Some(id) = v["id"].as_u64() {
                    if Some(id) == turn_id {
                        if let Some(err) = v.get("error") {
                            return DeliveryOutcome {
                                ok: false,
                                kind: PipeOutcomeKind::Unknown,
                                detail: format!("turn/start on {thread_id} reported an error: {err}"),
                            };
                        }
                        let turn = &v["result"]["turn"];
                        if !turn["id"].as_str().is_some_and(oab_protocol::compat::valid_native_id)
                            || !turn["error"].is_null()
                            || matches!(turn["status"].as_str(), Some("failed" | "interrupted"))
                            || turn.get("threadId").is_some_and(|id|id.as_str()!=Some(thread_id))
                        {
                            return DeliveryOutcome {
                                ok: false,
                                kind: PipeOutcomeKind::Unknown,
                                detail: format!("Codex turn/start on {thread_id} did not confirm acceptance"),
                            };
                        }
                        return DeliveryOutcome {
                            ok: true,
                            kind: PipeOutcomeKind::Accepted,
                            detail: format!("turn started on Codex thread {thread_id}"),
                        };
                    }
                }
                if turn_id.is_some() { continue; }
                let status = if v["id"].as_u64() == Some(read_id) && !waiting_for_idle {
                    if let Some(err) = v.get("error") {
                        return DeliveryOutcome {
                            ok: false,
                            kind: PipeOutcomeKind::PreNative,
                            detail: format!("Codex thread {thread_id} unavailable: {err}"),
                        };
                    }
                    if v["result"]["thread"]["id"].as_str() != Some(thread_id) {
                        return DeliveryOutcome::owner_changed();
                    }
                    &v["result"]["thread"]["status"]
                } else if waiting_for_idle && v.get("id").is_none()
                    && v["method"] == "thread/status/changed"
                    && v["params"]["threadId"].as_str() == Some(thread_id)
                {
                    &v["params"]["status"]
                } else { continue; };
                match loaded_thread_status(status) {
                    Ok(LoadedThreadStatus::Active) => {
                        waiting_for_idle = true;
                        continue;
                    }
                    Ok(LoadedThreadStatus::Idle) => {}
                    Err(detail) => return DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::PreNative,
                        detail: format!("Codex thread {thread_id} unavailable: {detail}"),
                    },
                }
                let tid = read_id + 1;
                turn_id = Some(tid);
                let req = json!({
                    "id": tid,
                    "method": "turn/start",
                    "params": {
                        "threadId": thread_id,
                        "input": [{ "type": "text", "text": content }]
                    }
                });
                if let Err(e) = ws.send(Message::Text(req.to_string().into())).await {
                    return DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::Unknown,
                        detail: format!("Codex turn/start send error: {e}"),
                    };
                }
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(e))) => {
                return DeliveryOutcome {
                    ok: false,
                    kind: if turn_id.is_some() {
                        PipeOutcomeKind::Unknown
                    } else {
                        PipeOutcomeKind::PreNative
                    },
                    detail: format!("Codex WS error: {e}"),
                };
            }
            Ok(None) | Err(_) => {
                return DeliveryOutcome {
                    ok: false,
                    kind: if turn_id.is_some() {
                        PipeOutcomeKind::Unknown
                    } else {
                        PipeOutcomeKind::PreNative
                    },
                    detail: "Codex WS closed before turn/start completed".into(),
                };
            }
        }
    }
}

impl HarnessConnector for CodexConnector {
    fn id(&self) -> &'static str {
        "codex"
    }

    fn display_name(&self) -> &'static str {
        "Codex"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let installed = dirs::home_dir().is_some_and(|home|
            crate::install_probe::toml_stdio(&home.join(".codex/config.toml")));
        HarnessDescriptor {
            id: "codex".into(),
            display_name: "Codex CLI (app-server)".into(),
            connector_mode: ConnectorMode::DaemonWrapperWs,
            plain_mcp_supported: false,
            plain_mcp_limitation: "裸跑 `codex` 无入站注入通道；必须通过 `codex app-server --listen ws://...` 托管线程并调用 `turn/start` 才能唤醒新轮次。".into(),
            wake_mechanism: "使用 `oab wrap codex` 启动 app-server WS + 绑定精确 threadId，并通过 WS `turn/start` 注入。".into(),
            setup_command: "oab setup codex --project <path> && oab wrap codex".into(),
            installed,
            status_detail: if installed {
                "已检测到 Codex 用户配置中的 OAB MCP 条目".into()
            } else {
                "未确认用户级 OAB 配置；不检查项目级 .codex/config.toml".into()
            },
            config_snippet: "oab wrap codex".into(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, _env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "codex" || lower == "codex-cli" || lower.contains("codex")
    }

    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move {
            let ws_url = ctx.env.get("AGENT_BRIDGE_CODEX_WS_URL")?;
            let path = codex_binding_path(ws_url, &state_dir());
            let rec = read_codex_binding(&path)?;
            if rec.strict_host_binding && ctx.host_pid != rec.owner.pid
                && !ctx.proc_snap.ancestry(ctx.host_pid, ctx.proc_snap.by_pid.len()).iter().any(|p| p.pid == rec.owner.pid)
            {
                return None;
            }
            let effective_ws = rec.endpoint?;
            if &effective_ws != ws_url || ctx.env.get("AGENT_BRIDGE_CODEX_THREAD_ID").is_some_and(|id| id != &rec.session_id) { return None; }
            Some(BoundSession {
                harness: "codex".into(),
                session_id: rec.session_id.clone(),
                name: rec.name,
                remarks: rec.remarks,
                project_path: rec.project_path,
                transport: SessionTransport {
                    kind: "ws".into(),
                    endpoint: Some(effective_ws.clone()),
                },
                endpoint: DeliveryEndpoint::CodexWs {
                    owner: rec.owner, ws_url: effective_ws,
                    thread_id: rec.session_id,
                },
                sidecar_path: Some(path),
            })
        })
    }

    fn deliver_turn<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        _message_id: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(async move {
            let DeliveryEndpoint::CodexWs { owner, ws_url, thread_id } = endpoint else {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: "invalid endpoint for CodexConnector".into(),
                };
            };
            if !owner.is_current(owner.pid) { return DeliveryOutcome::owner_changed(); }
            if ws_url.is_empty() {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: format!("Codex thread {thread_id} has no usable WS transport bound"),
                };
            }
            deliver_via_codex_ws(ws_url, thread_id, content).await
        })
    }

    fn discover_local<'a>(&'a self, snap: &'a SystemSnapshot) -> BoxFuture<'a, Vec<DiscoveredSession>> {
        Box::pin(async move {
            let mut out = Vec::new();
            let sessions_dir = snap.state_dir.join("sessions");
            let Ok(entries) = std::fs::read_dir(&sessions_dir) else {
                return out;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let fname = entry.file_name().to_string_lossy().to_string();
                if !fname.starts_with("codex-") || !fname.ends_with(".json") {
                    continue;
                }
                let Some(rec) = read_codex_binding(&path) else { continue };
                let Some(ws_url) = rec.endpoint.clone() else { continue };
                let live = snap.find_live_session("codex", &rec.session_id);
                let project_path = rec.project_path.clone().unwrap_or_default();
                let project_name = Path::new(&project_path)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("codex")
                    .to_string();

                if let Some(live_entry) = live {
                    let reg = &live_entry.registration;
                    out.push(DiscoveredSession {
                        lifecycle: None,
                        short_id: short_id_of(&reg.agent_id),
                        agent_id: Some(reg.agent_id.clone()),
                        harness: "codex".into(),
                        harness_display: "Codex".into(),
                        native_session_id: Some(rec.session_id),
                        name: reg.session.as_ref().and_then(|s| s.name.clone()).or(rec.name),
                        remarks: reg.session.as_ref().and_then(|s| s.remarks.clone()).or(rec.remarks),
                        identity: snap.identity.clone(),
                        project_path,
                        project_name,
                        pid: reg.pid,
                        host_pid: reg.pid,
                        process_chain: snap.chain_for(reg.pid),
                        bridge_state: if reg.url == "surrogate://hub" {
                            BridgeState::SurrogateOnline
                        } else {
                            BridgeState::Online
                        },
                        healable: false,
                        heal_reason: None,
                        endpoint_hint: Some(ws_url),
                        sidecar_path: Some(path.display().to_string()),
                        ws_connected: true,
                        healthy: true,
                        peer_id: None,
                        peer_display_name: None,
                    });
                } else if let Ok(status) = codex_probe_thread(&ws_url, &rec.session_id).await {
                    out.push(DiscoveredSession {
                        lifecycle: None,
                        short_id: short_id_of(&rec.session_id),
                        agent_id: None,
                        harness: "codex".into(),
                        harness_display: "Codex".into(),
                        native_session_id: Some(rec.session_id),
                        name: rec.name,
                        remarks: rec.remarks,
                        identity: snap.identity.clone(),
                        project_path,
                        project_name,
                        pid: Some(rec.owner.pid),
                        host_pid: Some(rec.owner.pid),
                        process_chain: snap.chain_for(Some(rec.owner.pid)),
                        bridge_state: BridgeState::DroppedRecoverable,
                        healable: true,
                        heal_reason: Some(match status {
                            LoadedThreadStatus::Idle => "Codex app-server thread is loaded and idle; can mount Hub surrogate",
                            LoadedThreadStatus::Active => "Codex app-server thread is loaded but busy; delivery must wait for confirmed idle",
                        }.into()),
                        endpoint_hint: Some(ws_url),
                        sidecar_path: Some(path.display().to_string()),
                        ws_connected: false,
                        healthy: false,
                        peer_id: None,
                        peer_display_name: None,
                    });
                }
            }
            out
        })
    }

    fn heal<'a>(
        &'a self,
        target: &'a DiscoveredSession,
        snap: &'a SystemSnapshot,
    ) -> BoxFuture<'a, HealPlan> {
        Box::pin(async move {
            if let Some(aid) = &target.agent_id {
                if target.ws_connected && target.healthy {
                    return HealPlan::AlreadyOnline { agent_id: aid.clone() };
                }
            }
            let Some(ws_url) = target.endpoint_hint.clone() else {
                return HealPlan::Failed { detail: "Codex session has no WS endpoint".into() };
            };
            let Some(thread_id) = target.native_session_id.clone() else {
                return HealPlan::Failed { detail: "missing Codex threadId".into() };
            };
            let Some(rec) = read_codex_binding(&codex_binding_path(&ws_url, &snap.state_dir)) else {
                return HealPlan::Failed { detail: "Codex binding expired".into() };
            };
            if rec.session_id != thread_id || rec.endpoint.as_ref() != Some(&ws_url) {
                return HealPlan::Failed { detail: "Codex binding changed".into() };
            }
            if let Err(e) = codex_probe_thread(&ws_url, &thread_id).await {
                return HealPlan::Failed { detail: format!("Codex thread unreachable: {e}") };
            }
            let agent_id = build_stable_client_agent_id(
                "codex",
                &target.project_path,
                &snap.identity,
                &thread_id,
            );
            HealPlan::RegisterSurrogate {
                agent_id,
                harness: "codex".into(),
                session_id: thread_id.clone(),
                project_path: target.project_path.clone(),
                pid: target.pid.unwrap_or(0),
                name: target.name.clone(),
                endpoint: DeliveryEndpoint::CodexWs { owner: rec.owner, ws_url, thread_id },
                detail: "Codex app-server thread verified; mounted Hub surrogate".into(),
            }
        })
    }

    fn gc_stale(&self, _snap: &SystemSnapshot) -> Vec<String> {
        Vec::new()
    }

    fn probe_endpoint<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        session_id: &'a str,
        pid: u32,
        sidecar: Option<&'a Path>,
    ) -> BoxFuture<'a, EndpointPresence> {
        Box::pin(async move {
            let DeliveryEndpoint::CodexWs {
                owner,
                ws_url,
                thread_id,
            } = endpoint
            else {
                return EndpointPresence::Unknown;
            };
            if thread_id != session_id || !owner.is_current(pid) {
                return EndpointPresence::Gone;
            }
            let Some(path) = sidecar else {
                return EndpointPresence::Unknown;
            };
            if mounted_thread_loaded(owner, path, ws_url, thread_id).await {
                EndpointPresence::Verified
            } else {
                EndpointPresence::Gone
            }
        })
    }

    fn setup(
        &self,
        req: &ConnectorSetupRequest,
        oab_bin: &Path,
        _connectors_dir: Option<&Path>,
    ) -> Result<ConnectorSetupResponse> {
        let project = req
            .project_path
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let identity = req.identity.as_deref();
        let cfg_path = project.join(".codex").join("config.toml");
        let bin = oab_bin.display().to_string();
        let args = crate::config_edit::mcp_start_args(identity, req.backend_url.as_deref());
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        crate::config_edit::edit_toml(&cfg_path, |doc| {
            crate::config_edit::set_toml_mcp_server(
                doc,
                "open-agent-bridge",
                &bin,
                &arg_refs,
            )
        })?;
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "codex".into(),
            written_paths: vec![cfg_path.display().to_string()],
            detail: format!("已写入 Codex 项目配置 {}（启动请使用 `oab wrap codex`）", cfg_path.display()),
        })
    }
}

#[cfg(test)]
mod ordered_rpc_tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn endpoint() -> (TcpListener, String) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        (listener, url)
    }

    async fn receive_json<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>) -> Value {
        let frame = ws.next().await.unwrap().unwrap();
        serde_json::from_str(frame.to_text().unwrap()).unwrap()
    }

    async fn send_json<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>, message: Value) {
        ws.send(Message::Text(message.to_string().into())).await.unwrap();
    }

    #[tokio::test]
    async fn probe_waits_for_its_initialize_reply_and_sends_initialized_before_thread_read() {
        let (listener, url) = endpoint().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let init = receive_json(&mut ws).await;
            assert_eq!(init["method"], "initialize");
            send_json(&mut ws, json!({"method":"unrelated","params":{}})).await;
            send_json(&mut ws, json!({"id":99,"result":{}})).await;
            assert!(tokio::time::timeout(Duration::from_millis(30), ws.next()).await.is_err(),
                "probe must not send thread/read or initialized before its initialize reply");
            send_json(&mut ws, json!({"id":init["id"],"result":{}})).await;
            assert_eq!(receive_json(&mut ws).await, json!({"method":"initialized"}));
            let read = receive_json(&mut ws).await;
            assert_eq!(read["method"], "thread/read");
            assert_eq!(read["params"], json!({"threadId":"exact-thread"}));
            send_json(&mut ws, json!({"id":read["id"],"result":{"thread":{"id":"exact-thread","status":{"type":"idle"}}}})).await;
        });
        assert_eq!(codex_probe_thread(&url, "exact-thread").await, Ok(LoadedThreadStatus::Idle));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn initialize_rejection_stops_delivery_before_any_thread_rpc() {
        let (listener, url) = endpoint().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let init = receive_json(&mut ws).await;
            assert_eq!(init["method"], "initialize");
            send_json(&mut ws, json!({"id":init["id"],"error":{"code":-32000,"message":"test initialize refused"}})).await;
            if let Ok(Some(Ok(frame))) = tokio::time::timeout(Duration::from_millis(300), ws.next()).await {
                assert!(frame.is_close(), "rejected initialize must not issue further RPCs");
            }
        });
        let result = deliver_via_codex_ws(&url, "exact-thread", "not sent").await;
        assert!(!result.ok);
        assert_eq!(result.kind, PipeOutcomeKind::PreNative);
        assert!(result.detail.contains("test initialize refused"), "{}", result.detail);
        server.await.unwrap();
    }

    async fn fixture_reads(ws: &mut WebSocketStream<tokio::net::TcpStream>, status: Value) {
        let init = receive_json(ws).await;
        assert_eq!(init["method"], "initialize");
        send_json(ws, json!({"id":init["id"],"result":{}})).await;
        assert_eq!(receive_json(ws).await, json!({"method":"initialized"}));
        let read = receive_json(ws).await;
        assert_eq!(read["method"], "thread/read");
        let mut thread = json!({"id":"exact-thread"});
        if !status.is_null() { thread["status"] = status; }
        send_json(ws, json!({"id":read["id"],"result":{"thread":thread}})).await;
    }

    async fn assert_no_thread_rpc(ws: &mut WebSocketStream<tokio::net::TcpStream>) {
        if let Ok(Some(Ok(frame))) = tokio::time::timeout(Duration::from_millis(350), ws.next()).await {
            assert!(frame.is_close(), "unexpected thread operation: {frame:?}");
        }
    }

    #[tokio::test]
    async fn unavailable_probe_and_delivery_never_resume_or_start_threads() {
        for status in [json!({"type":"notLoaded"}), json!({"type":"systemError"}),
            json!({"type":"unrecognized"}), json!(null)] {
            let (listener, url) = endpoint().await;
            let server = tokio::spawn(async move {
                for _ in 0..2 {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                    fixture_reads(&mut ws, status.clone()).await;
                    assert_no_thread_rpc(&mut ws).await;
                }
            });
            assert!(codex_probe_thread(&url, "exact-thread").await.is_err());
            let result = deliver_via_codex_ws(&url, "exact-thread", "not sent").await;
            assert!(!result.ok);
            assert_eq!(result.kind, PipeOutcomeKind::PreNative);
            assert!(result.detail.contains("unavailable"), "{}", result.detail);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn busy_is_discoverable_but_delivery_waits_for_exact_confirmed_idle() {
        let (listener, url) = endpoint().await;
        let server = tokio::spawn(async move {
            for should_deliver in [None, Some(false), Some(true)] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                fixture_reads(&mut ws, json!({"type":"active","activeFlags":[]})).await;
                let Some(should_deliver) = should_deliver else {
                    assert_no_thread_rpc(&mut ws).await;
                    continue;
                };
                for (method, thread_id) in [("thread/status/changed","other-thread"), ("not-a-status-event","exact-thread")] {
                    send_json(&mut ws, json!({"method":method,"params":{"threadId":thread_id,"status":{"type":"idle"}}})).await;
                }
                assert!(tokio::time::timeout(Duration::from_millis(40), ws.next()).await.is_err());
                let state = if should_deliver { "idle" } else { "notLoaded" };
                send_json(&mut ws, json!({"method":"thread/status/changed","params":{"threadId":"exact-thread","status":{"type":state}}})).await;
                if should_deliver {
                    let req = receive_json(&mut ws).await;
                    assert_eq!(req["method"], "turn/start");
                    assert_eq!(req["params"]["threadId"], "exact-thread");
                    send_json(&mut ws, json!({"id":req["id"],"result":{"turn":{"id":"fake-turn"}}})).await;
                } else {
                    assert_no_thread_rpc(&mut ws).await;
                }
            }
        });
        assert_eq!(codex_probe_thread(&url, "exact-thread").await, Ok(LoadedThreadStatus::Active));
        assert_eq!(deliver_via_codex_ws(&url, "exact-thread", "not sent").await.kind, PipeOutcomeKind::PreNative);
        assert_eq!(deliver_via_codex_ws(&url, "exact-thread", "synthetic").await.kind, PipeOutcomeKind::Accepted);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn unconfirmed_turn_start_is_not_accepted_or_safe_to_resend() {
        for reply in [json!({"error":{"code":-32000}}), json!({"result":{}}),
            json!({"result":{"turnId":"1"}}), // turn/steer shape, not a turn/start receipt
            json!({"result":{"turn":{"id":"t","status":"failed"}}}),
            json!({"result":{"turn":{"id":"t","threadId":"other"}}})] {
            let (listener, url) = endpoint().await;
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                fixture_reads(&mut ws, json!({"type":"idle"})).await;
                let request = receive_json(&mut ws).await;
                assert_eq!(request["method"], "turn/start");
                let mut response = reply;
                response["id"] = request["id"].clone();
                send_json(&mut ws, response).await;
                assert_no_thread_rpc(&mut ws).await;
            });
            let outcome = deliver_via_codex_ws(&url, "exact-thread", "synthetic").await;
            assert!(!outcome.ok);
            assert_eq!(outcome.kind, PipeOutcomeKind::Unknown);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn probe_budget_spans_slow_initialize_plus_thread_read() {
        let (listener, url) = endpoint().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let init = receive_json(&mut ws).await;
            tokio::time::sleep(Duration::from_millis(900)).await;
            send_json(&mut ws, json!({"id":init["id"],"result":{}})).await;
            assert_eq!(receive_json(&mut ws).await, json!({"method":"initialized"}));
            let read = receive_json(&mut ws).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            send_json(&mut ws, json!({"id":read["id"],"result":{"thread":{"id":"exact-thread","status":{"type":"idle"}}}})).await;
        });
        assert_eq!(codex_probe_thread(&url, "exact-thread").await, Ok(LoadedThreadStatus::Idle));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn probe_total_deadline_stops_multi_step_stall() {
        let (listener, url) = endpoint().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let init = receive_json(&mut ws).await;
            tokio::time::sleep(Duration::from_millis(90)).await;
            let _ = ws.send(Message::Text(json!({"id":init["id"],"result":{}}).to_string().into())).await;
            if let Ok(Some(Ok(_))) = tokio::time::timeout(Duration::from_millis(300), ws.next()).await {
                let _read = ws.next().await;
                tokio::time::sleep(Duration::from_millis(90)).await;
            }
        });
        let err = codex_probe_thread_with_deadline(&url, "exact-thread", Duration::from_millis(150))
            .await
            .unwrap_err();
        assert!(err.contains("timeout"), "{err}");
        server.await.unwrap();
    }
}
