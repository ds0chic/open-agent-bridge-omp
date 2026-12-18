use oab_sys::proc_tree::ProcessOwner;
use crate::{
    BoxFuture, BoundSession, DeliveryEndpoint, DeliveryOutcome, HarnessConnector, HealPlan,
    HostContext, PipeOutcomeKind, SystemSnapshot,
};
use anyhow::Result;
use oab_protocol::api::{
    ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor,
};
use oab_protocol::compat::SessionTransport;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::Command;

pub struct GrokConnector;

fn grok_home(env: &HashMap<String, String>) -> PathBuf {
    env.get("GROK_HOME")
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".grok")
        })
}

/// A generic leader setting alone does not install the bridge.
fn bridge_configured(cfg: &Path) -> anyhow::Result<bool> {
    if !cfg.exists() {
        return Ok(false);
    }
    let doc: toml_edit::DocumentMut = std::fs::read_to_string(cfg)?.parse()?;
    Ok(doc
        .get("cli")
        .and_then(|cli| cli.get("use_leader"))
        .and_then(|v| v.as_bool())
        == Some(true) && crate::install_probe::has_toml_stdio(&doc))
}

pub fn is_grok_leader(host_pid: u32, home: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(home) else {
        return false;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("leader") && name.ends_with(".lock") {
            if let Ok(raw) = std::fs::read_to_string(entry.path()) {
                if raw.trim() == host_pid.to_string() {
                    return true;
                }
            }
        }
    }
    false
}

fn queue_contains_text(params: &Value, text: &str) -> bool {
    if params.get("runningText").and_then(|v| v.as_str()) == Some(text) {
        return true;
    }
    params
        .get("entries")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|item| item.get("text").and_then(|t| t.as_str()) == Some(text))
        })
}

pub async fn deliver_via_grok_leader(
    command: &str,
    args: &[String],
    session_id: &str,
    text: &str,
    timeout: Duration,
) -> DeliveryOutcome {
    let mut cmd = Command::new(command);
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return DeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: format!("cannot start {command}: {e}"),
            };
        }
    };

    let Some(mut stdin) = child.stdin.take() else {
        let _ = child.kill().await;
        return DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: "Grok leader child had no stdin".into(),
        };
    };
    let Some(stdout) = child.stdout.take() else {
        let _ = child.kill().await;
        return DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: "Grok leader child had no stdout".into(),
        };
    };

    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": {},
            "clientInfo": { "name": "open-agent-bridge", "version": "2.0.0" }
        }
    });
    if let Err(e) = stdin.write_all(format!("{init}\n").as_bytes()).await {
        let _ = child.kill().await;
        return DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: format!("failed writing initialize to Grok leader: {e}"),
        };
    }
    let _ = stdin.flush().await;

    let mut lines = BufReader::new(stdout);
    let mut line = String::new();
    let mut prompt_started = false;
    let fut = async {
        while matches!(oab_sys::pipe_io::bounded_line(&mut lines, &mut line, oab_sys::pipe_io::MAX_LINE).await, Ok(1..)) {
            if !line.starts_with('{') {
                continue;
            }
            let Ok(msg) = serde_json::from_str::<Value>(&line) else { continue };
            let id = msg.get("id").and_then(|v| v.as_u64());
            if id == Some(1) && !prompt_started {
                if let Some(err) = msg.get("error") {
                    return DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::PreNative,
                        detail: format!("Grok leader refused initialize: {err}"),
                    };
                }
                if !msg.get("result").is_some_and(Value::is_object) {
                    return DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::PreNative,
                        detail: "Grok leader returned an invalid initialize response".into(),
                    };
                }
                prompt_started = true;
                let req = json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "session/prompt",
                    "params": {
                        "sessionId": session_id,
                        "prompt": [{ "type": "text", "text": text }]
                    }
                });
                if let Err(e) = stdin.write_all(format!("{req}\n").as_bytes()).await {
                    return DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::Unknown,
                        detail: format!("failed writing session/prompt: {e}"),
                    };
                }
                let _ = stdin.flush().await;
                continue;
            }
            if !prompt_started { continue; }
            if id == Some(2) {
                if let Some(err) = msg.get("error") {
                    return DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::Unknown,
                        detail: format!("Grok session {session_id} reported a prompt error: {err}"),
                    };
                }
                if !msg.get("result").is_some_and(Value::is_object) {
                    return DeliveryOutcome {
                        ok: false, kind: PipeOutcomeKind::Unknown,
                        detail: "Grok did not confirm acceptance of the prompt".into(),
                    };
                }
                return DeliveryOutcome {
                    ok: true,
                    kind: PipeOutcomeKind::Accepted,
                    detail: "queued in the live Grok session via its leader".into(),
                };
            }
            if msg.get("method").and_then(|v| v.as_str()) == Some("_x.ai/queue/changed") {
                if let Some(params) = msg.get("params") {
                    if params.get("sessionId").and_then(|v| v.as_str()) == Some(session_id)
                        && queue_contains_text(params, text)
                    {
                        return DeliveryOutcome {
                            ok: true,
                            kind: PipeOutcomeKind::Accepted,
                            detail: "queued in the live Grok session via its leader".into(),
                        };
                    }
                }
            }
        }
        DeliveryOutcome {
            ok: false,
            kind: if prompt_started { PipeOutcomeKind::Unknown } else { PipeOutcomeKind::PreNative },
            detail: "Grok ACP client exited before confirming the prompt".into(),
        }
    };

    let outcome = match tokio::time::timeout(timeout, fut).await {
        Ok(res) => res,
        Err(_) => DeliveryOutcome {
            ok: false,
            kind: if prompt_started { PipeOutcomeKind::Unknown } else { PipeOutcomeKind::PreNative },
            detail: format!("no answer from Grok leader within {} ms", timeout.as_millis()),
        },
    };
    let _ = child.kill().await;
    outcome
}

impl HarnessConnector for GrokConnector {
    fn id(&self) -> &'static str {
        "grok"
    }

    fn display_name(&self) -> &'static str {
        "Grok Build"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let home = grok_home(&HashMap::new());
        let cfg = home.join("config.toml");
        let configured = bridge_configured(&cfg);
        HarnessDescriptor {
            id: "grok".into(),
            display_name: "Grok Build".into(),
            connector_mode: ConnectorMode::LeaderAcpStdio,
            plain_mcp_supported: false,
            plain_mcp_limitation: "Grok 仅在开启 `[cli] use_leader = true` 时才能通过 `grok agent --leader stdio` 接收同会话入站队列，且必须从子进程继承 GROK_SESSION_ID。".into(),
            wake_mechanism: "读取 GROK_SESSION_ID 并通过 `grok agent --leader stdio` 发送 JSON-RPC `session/prompt`。".into(),
            setup_command: "oab setup grok".into(),
            installed: matches!(configured, Ok(true)),
            status_detail: match configured {
                Ok(true) => format!("已检测到 OAB MCP 配置和 leader 模式 ({})", cfg.display()),
                Ok(false) => format!("未确认用户级 OAB MCP 配置和 leader 模式 ({})", cfg.display()),
                Err(e) => format!("无法读取 {}: {e:#}", cfg.display()),
            },
            config_snippet: "[cli]\nuse_leader = true".into(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "grok"
            || lower.starts_with("grok-shell-")
            || env.get("GROK_SESSION_ID").is_some_and(|s| !s.is_empty())
    }

    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move {
            let sid = ctx
                .env
                .get("GROK_SESSION_ID")
                .filter(|s| !s.is_empty())
                .cloned()?;
            Some(BoundSession {
                harness: "grok".into(),
                session_id: sid.clone(),
                name: None,
                remarks: None,
                project_path: ctx.project_path.clone(),
                transport: SessionTransport {
                    kind: "stdio".into(),
                    endpoint: None,
                },
                endpoint: DeliveryEndpoint::GrokLeader {
                    owner: ProcessOwner::capture(ctx.host_pid)?,
                    session_id: sid,
                    command: None,
                    args: None,
                },
                sidecar_path: None,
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
            let DeliveryEndpoint::GrokLeader {
                owner, session_id,
                command,
                args,
            } = endpoint
            else {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: "invalid endpoint for GrokConnector".into(),
                };
            };
            if !owner.is_current(owner.pid) { return DeliveryOutcome::owner_changed(); }
            let host_pid = owner.pid;
            let env_map: HashMap<String, String> = std::env::vars().collect();
            if command.is_none() && !is_grok_leader(host_pid, &grok_home(&env_map)) {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: format!(
                        "Grok session {session_id} is not hosted by a Grok leader; set [cli] use_leader = true in ~/.grok/config.toml and restart grok"
                    ),
                };
            }
            let cmd_bin = command.as_deref().unwrap_or("grok");
            let cmd_args = args.clone().unwrap_or_else(|| {
                vec!["agent".into(), "--leader".into(), "stdio".into()]
            });
            deliver_via_grok_leader(cmd_bin, &cmd_args, session_id, content, Duration::from_secs(15)).await
        })
    }

    fn discover_local<'a>(&'a self, _snap: &'a SystemSnapshot) -> BoxFuture<'a, Vec<DiscoveredSession>> {
        Box::pin(async { Vec::new() })
    }

    fn heal<'a>(
        &'a self,
        target: &'a DiscoveredSession,
        _snap: &'a SystemSnapshot,
    ) -> BoxFuture<'a, HealPlan> {
        Box::pin(async move {
            if let Some(aid) = &target.agent_id {
                if target.ws_connected && target.healthy {
                    return HealPlan::AlreadyOnline { agent_id: aid.clone() };
                }
            }
            HealPlan::Failed {
                detail: "Grok sessions require `GROK_SESSION_ID` from a live Grok leader".into(),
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
        let identity = req.identity.as_deref();
        let base = req
            .project_path
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|p| PathBuf::from(p).join(".grok"))
            .unwrap_or_else(|| grok_home(&HashMap::new()));
        let cfg_path = base.join("config.toml");
        let bin = oab_bin.display().to_string();
        let args = crate::config_edit::mcp_start_args(identity, req.backend_url.as_deref());
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        crate::config_edit::edit_toml(&cfg_path, |doc| {
            crate::config_edit::set_toml_flag(doc, "cli", "use_leader")?;
            crate::config_edit::set_toml_mcp_server(
                doc,
                "open-agent-bridge",
                &bin,
                &arg_refs,
            )
        })?;
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "grok".into(),
            written_paths: vec![cfg_path.display().to_string()],
            detail: format!("已配置 Grok leader 模式: {}", cfg_path.display()),
        })
    }
}
