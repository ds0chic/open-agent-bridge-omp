use crate::{
    build_stable_client_agent_id, BoxFuture, BoundSession, DeliveryEndpoint, DeliveryOutcome,
    EndpointPresence, HarnessConnector, HealPlan, HostContext, PipeOutcomeKind, SystemSnapshot,
};
use anyhow::Result;
use oab_protocol::api::{
    BridgeState, ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor,
};
use oab_protocol::compat::{short_id_of, SessionTransport};
use oab_sys::pipe_io::send_ndjson_fire_and_forget;
use oab_sys::proc_tree::ProcessOwner;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClaudeNativeRecord {
    pid: u32,
    session_id: String,
    cwd: Option<String>,
    proc_start: String,
    pid_domain: String,
    name: Option<String>,
    name_source: Option<String>,
    messaging_socket_path: Option<String>,
}

pub struct ClaudeConnector;

pub(crate) fn claude_config_dir(env: &HashMap<String, String>) -> PathBuf {
    env.get("CLAUDE_CONFIG_DIR")
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".claude")
        })
}

fn read_claude_record(path: &Path) -> Option<ClaudeNativeRecord> {
    let raw = std::fs::read_to_string(path).ok()?;
    let rec: ClaudeNativeRecord = serde_json::from_str(&raw).ok()?;
    if rec.pid == 0 || rec.session_id.is_empty() || rec.proc_start.is_empty() || rec.pid_domain.is_empty() {
        return None;
    }
    Some(rec)
}

fn verify_claude_record(rec: &ClaudeNativeRecord, expected_pid: Option<u32>) -> bool {
    if let Some(pid) = expected_pid {
        if rec.pid != pid {
            return false;
        }
    }
    ProcessOwner::capture(rec.pid).is_some_and(|p| p.pid_domain == rec.pid_domain && p.proc_start == rec.proc_start)
}

impl HarnessConnector for ClaudeConnector {
    fn id(&self) -> &'static str {
        "claude"
    }

    fn display_name(&self) -> &'static str {
        "Claude Code"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let home = dirs::home_dir();
        let installed = home.as_deref().is_some_and(|h| crate::install_probe::claude(&h.join(".claude.json")));
        HarnessDescriptor {
            id: "claude".into(),
            display_name: "Claude Code (≥ 2.1.224)".into(),
            connector_mode: ConnectorMode::ChildEnvSocket,
            plain_mcp_supported: false,
            plain_mcp_limitation: "若只连远程 HTTP MCP，桥接器无法继承 CLAUDE_CODE_MESSAGING_SOCKET/TOKEN，也无法通过父 PID 校验 sessions/<pid>.json 唤醒新轮次。".into(),
            wake_mechanism: "本地 stdio 子进程 (`oab mcp start`) 继承收件箱命名管道，写入 NDJSON auth+user 帧触发新轮次。".into(),
            setup_command: "oab setup claude --project <path>".into(),
            installed,
            status_detail: if installed {
                "已检测到 Claude 用户配置中的 OAB MCP 条目".into()
            } else {
                "未确认用户级 OAB 配置；不检查项目级 .mcp.json".into()
            },
            config_snippet: serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "open-agent-bridge": {
                        "command": "oab",
                        "args": ["mcp", "start"]
                    }
                }
            }))
            .unwrap_or_default(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "claude-code"
            || lower == "claude"
            || env
                .get("CLAUDE_CODE_MESSAGING_SOCKET")
                .is_some_and(|s| !s.is_empty())
    }

    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move {
            let path = claude_config_dir(&ctx.env)
                .join("sessions")
                .join(format!("{}.json", ctx.host_pid));
            let rec = read_claude_record(&path)?;
            let owner = ProcessOwner::capture(ctx.host_pid)?;
            if !verify_claude_record(&rec, Some(ctx.host_pid)) {
                return None;
            }
            let socket = rec
                .messaging_socket_path
                .clone()
                .or_else(|| ctx.env.get("CLAUDE_CODE_MESSAGING_SOCKET").cloned())?;
            let token = ctx.env.get("CLAUDE_CODE_MESSAGING_TOKEN").cloned();
            let name = if rec.name_source.as_deref() == Some("user") {
                rec.name
            } else {
                None
            };
            Some(BoundSession {
                harness: self.id().to_string(),
                session_id: rec.session_id,
                name,
                remarks: None,
                project_path: rec.cwd,
                transport: SessionTransport {
                    kind: "socket".to_string(),
                    endpoint: Some(socket.clone()),
                },
                endpoint: DeliveryEndpoint::ClaudePipe { owner, pipe: socket, token },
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
            let DeliveryEndpoint::ClaudePipe { owner, pipe, token } = endpoint else {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: "invalid endpoint for ClaudeConnector".into(),
                };
            };
            let mut frames = Vec::new();
            if let Some(tok) = token {
                if !tok.is_empty() {
                    frames.push(json!({ "type": "auth", "token": tok }));
                }
            }
            frames.push(json!({
                "type": "user",
                "message": { "role": "user", "content": content }
            }));
            let res = send_ndjson_fire_and_forget(pipe, owner, &frames, Duration::from_secs(3)).await;
            DeliveryOutcome {
                ok: res.ok,
                kind: res.kind,
                detail: res.detail,
            }
        })
    }

    fn discover_local<'a>(&'a self, snap: &'a SystemSnapshot) -> BoxFuture<'a, Vec<DiscoveredSession>> {
        Box::pin(async move {
            let mut out = Vec::new();
            let sessions_dir = snap.claude_config_dir.join("sessions");
            let Ok(entries) = std::fs::read_dir(&sessions_dir) else {
                return out;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("json") {
                    continue;
                }
                let Some(rec) = read_claude_record(&path) else {
                    continue;
                };
                if !verify_claude_record(&rec, None) {
                    continue;
                }
                let live = snap.find_live_session("claude", &rec.session_id);
                let project_path = rec.cwd.clone().unwrap_or_default();
                let project_name = Path::new(&project_path)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("claude")
                    .to_string();
                let name = if rec.name_source.as_deref() == Some("user") {
                    rec.name.clone()
                } else {
                    None
                };

                if let Some(live_entry) = live {
                    let reg = &live_entry.registration;
                    out.push(DiscoveredSession {
                        lifecycle: None,
                        short_id: short_id_of(&reg.agent_id),
                        agent_id: Some(reg.agent_id.clone()),
                        harness: "claude".into(),
                        harness_display: "Claude Code".into(),
                        native_session_id: Some(rec.session_id),
                        name: reg.session.as_ref().and_then(|s| s.name.clone()).or(name),
                        remarks: reg.session.as_ref().and_then(|s| s.remarks.clone()),
                        identity: snap.identity.clone(),
                        project_path,
                        project_name,
                        pid: reg.pid.or(Some(rec.pid)),
                        host_pid: Some(rec.pid),
                        process_chain: snap.chain_for(Some(rec.pid)),
                        bridge_state: if reg.url == "surrogate://hub" {
                            BridgeState::SurrogateOnline
                        } else {
                            BridgeState::Online
                        },
                        healable: false,
                        heal_reason: None,
                        endpoint_hint: rec.messaging_socket_path,
                        sidecar_path: Some(path.display().to_string()),
                        ws_connected: true,
                        healthy: true,
                        peer_id: None,
                        peer_display_name: None,
                    });
                } else {
                    let has_pipe = rec
                        .messaging_socket_path
                        .as_deref()
                        .is_some_and(|p| snap.has_pipe(p));
                    out.push(DiscoveredSession {
                        lifecycle: None,
                        short_id: short_id_of(&rec.session_id),
                        agent_id: None,
                        harness: "claude".into(),
                        harness_display: "Claude Code".into(),
                        native_session_id: Some(rec.session_id),
                        name,
                        remarks: None,
                        identity: snap.identity.clone(),
                        project_path,
                        project_name,
                        pid: Some(rec.pid),
                        host_pid: Some(rec.pid),
                        process_chain: snap.chain_for(Some(rec.pid)),
                        bridge_state: if has_pipe {
                            BridgeState::DroppedRecoverable
                        } else {
                            BridgeState::Unbridged
                        },
                        healable: has_pipe,
                        heal_reason: Some(if has_pipe {
                            "Claude Code process and inbox pipe are live; can mount Hub surrogate".into()
                        } else {
                            "Claude Code process has no active messaging pipe".into()
                        }),
                        endpoint_hint: rec.messaging_socket_path,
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
            let Some(pipe) = target.endpoint_hint.clone() else {
                return HealPlan::Failed {
                    detail: "Claude session has no messagingSocketPath".into(),
                };
            };
            if !snap.has_pipe(&pipe) {
                return HealPlan::Failed {
                    detail: format!("Claude inbox pipe {pipe} is not active"),
                };
            }
            let Some(sid) = target.native_session_id.clone() else {
                return HealPlan::Failed {
                    detail: "missing Claude sessionId".into(),
                };
            };
            let pid = target.host_pid.or(target.pid).unwrap_or(0);
            let Some(owner) = ProcessOwner::capture(pid) else { return HealPlan::Failed { detail: "Claude process exited".into() }; };
            let agent_id = build_stable_client_agent_id(
                "claude-code",
                &target.project_path,
                &snap.identity,
                &sid,
            );
            HealPlan::RegisterSurrogate {
                agent_id,
                harness: "claude".into(),
                session_id: sid,
                project_path: target.project_path.clone(),
                pid,
                name: target.name.clone(),
                endpoint: DeliveryEndpoint::ClaudePipe { owner, pipe, token: None },
                detail: "mounted Hub surrogate to Claude Code inbox pipe".into(),
            }
        })
    }

    fn gc_stale(&self, _snap: &SystemSnapshot) -> Vec<String> {
        Vec::new()
    }

    /// The Claude inbox pipe belongs to the process, not the session, and its frames
    /// carry no session id: after `/clear` or `/new` the same pipe feeds a different
    /// session. Re-read `sessions/<pid>.json` before every surrogate delivery.
    fn verify_surrogate_session(
        &self,
        session_id: &str,
        pid: u32,
        sidecar: Option<&Path>,
    ) -> Result<(), String> {
        let path = sidecar.ok_or("Claude surrogate has no session sidecar to verify against")?;
        let rec = read_claude_record(path)
            .ok_or_else(|| format!("Claude session sidecar {} is gone", path.display()))?;
        if !verify_claude_record(&rec, Some(pid)) {
            return Err(format!(
                "Claude process {pid} behind {} has exited or was replaced",
                path.display()
            ));
        }
        if rec.session_id != session_id {
            return Err(format!(
                "Claude process {pid} now hosts session {}; mounted session {session_id} is gone",
                rec.session_id
            ));
        }
        Ok(())
    }

    // The Claude connector already verified owner + sidecar session id via check_surrogate.
    fn probe_endpoint<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        _session_id: &'a str,
        pid: u32,
        _sidecar: Option<&'a Path>,
    ) -> BoxFuture<'a, EndpointPresence> {
        let presence = match endpoint {
            DeliveryEndpoint::ClaudePipe { owner, .. } => {
                if owner.is_current(pid) {
                    EndpointPresence::Verified
                } else {
                    EndpointPresence::Gone
                }
            }
            _ => EndpointPresence::Unknown,
        };
        Box::pin(async move { presence })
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
        let mcp_path = project.join(".mcp.json");
        let args = crate::config_edit::mcp_start_args(identity, req.backend_url.as_deref());
        crate::config_edit::upsert_json_mcp_server(
            &mcp_path,
            "open-agent-bridge",
            json!({
                "command": oab_bin.display().to_string(),
                "args": args
            }),
        )?;
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "claude".into(),
            written_paths: vec![mcp_path.display().to_string()],
            detail: format!("已写入 {}", mcp_path.display()),
        })
    }
}
