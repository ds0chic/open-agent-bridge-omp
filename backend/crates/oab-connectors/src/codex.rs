use oab_sys::proc_tree::ProcessOwner;
use crate::{
    build_stable_client_agent_id, BoxFuture, BoundSession, DeliveryEndpoint, DeliveryOutcome,
    HarnessConnector, HealPlan, HostContext, PipeOutcomeKind, SystemSnapshot,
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
use tokio_tungstenite::tungstenite::Message;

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

async fn codex_probe_thread(ws_url: &str, thread_id: &str) -> Result<bool, String> {
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_millis(700),
        tokio_tungstenite::connect_async(ws_url),
    )
    .await
    .map_err(|_| "codex WS connect timeout".to_string())?
    .map_err(|e| format!("codex WS connect error: {e}"))?;

    let init = json!({
        "id": 1,
        "method": "initialize",
        "params": { "clientInfo": { "name": "open-agent-bridge", "version": "2.0.0" } }
    });
    ws.send(Message::Text(init.to_string().into()))
        .await
        .map_err(|e| e.to_string())?;
    let read_req = json!({
        "id": 2,
        "method": "thread/read",
        "params": { "threadId": thread_id }
    });
    ws.send(Message::Text(read_req.to_string().into()))
        .await
        .map_err(|e| e.to_string())?;

    let fut = async {
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(txt) = msg else { continue };
            let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
            if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
                if let Some(err) = v.get("error") {
                    return Err(err.to_string());
                }
                if v["result"]["thread"]["id"].as_str() != Some(thread_id) { return Err("Codex returned a different thread".into()); }
                let busy = v
                    .get("result")
                    .and_then(|r| r.get("thread"))
                    .and_then(|t| t.get("status"))
                    .and_then(|s| s.get("type"))
                    .and_then(|t| t.as_str())
                    == Some("active");
                return Ok(!busy);
            }
        }
        Err("codex WS closed before thread/read".into())
    };

    tokio::time::timeout(Duration::from_millis(800), fut)
        .await
        .map_err(|_| "codex thread/read timeout".to_string())?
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

    let mut next_id = 1u64;
    let init = json!({
        "id": next_id,
        "method": "initialize",
        "params": { "clientInfo": { "name": "open-agent-bridge", "version": "2.0.0" } }
    });
    next_id += 1;
    if let Err(e) = ws.send(Message::Text(init.to_string().into())).await {
        return DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: format!("Codex initialize write failed: {e}"),
        };
    }

    let read_id = next_id;
    next_id += 1;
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
                if let Some(id) = v.get("id").and_then(|x| x.as_u64()) {
                    if id == read_id {
                        if let Some(err) = v.get("error") {
                            return DeliveryOutcome {
                                ok: false,
                                kind: PipeOutcomeKind::PreNative,
                                detail: format!("Codex thread {thread_id} not loaded: {err}"),
                            };
                        }
                        if v["result"]["thread"]["id"].as_str() != Some(thread_id) { return DeliveryOutcome::owner_changed(); }
                        let status_type = v
                            .get("result")
                            .and_then(|r| r.get("thread"))
                            .and_then(|t| t.get("status"))
                            .and_then(|s| s.get("type"))
                            .and_then(|t| t.as_str())
                            .unwrap_or("idle");
                        if status_type != "active" && turn_id.is_none() {
                            let tid = next_id;
                            next_id += 1;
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
                    } else if Some(id) == turn_id {
                        if let Some(err) = v.get("error") {
                            return DeliveryOutcome {
                                ok: false,
                                kind: PipeOutcomeKind::PreNative,
                                detail: format!("turn/start on {thread_id} rejected: {err}"),
                            };
                        }
                        return DeliveryOutcome {
                            ok: true,
                            kind: PipeOutcomeKind::Accepted,
                            detail: format!("turn started on Codex thread {thread_id}"),
                        };
                    }
                } else if v.get("params").and_then(|p| p.get("threadId")).and_then(|t| t.as_str())
                    == Some(thread_id)
                {
                    let new_status = v
                        .get("params")
                        .and_then(|p| p.get("status"))
                        .and_then(|s| s.get("type"))
                        .and_then(|t| t.as_str());
                    if new_status == Some("idle") && turn_id.is_none() {
                        let tid = next_id;
                        next_id += 1;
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
        let codex_dir = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".codex");
        let installed = codex_dir.is_dir();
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
                format!("检测到 Codex 目录 {}", codex_dir.display())
            } else {
                "未检测到 ~/.codex 目录".into()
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
                } else if codex_probe_thread(&ws_url, &rec.session_id).await.is_ok() {
                    out.push(DiscoveredSession {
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
                        heal_reason: Some("Codex app-server thread is alive; can mount Hub surrogate".into()),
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
        let identity = req.identity.as_deref().unwrap_or("global");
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
