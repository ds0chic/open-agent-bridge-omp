use oab_sys::proc_tree::ProcessOwner;
use crate::{
    build_stable_client_agent_id, BoxFuture, BoundSession, DeliveryEndpoint, DeliveryOutcome,
    HarnessConnector, HealPlan, HostContext, PipeOutcomeKind, SystemSnapshot,
};
use anyhow::Result;
use oab_protocol::api::{
    BridgeState, ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor,
};
use oab_protocol::compat::{short_id_of, SessionTransport};
use oab_sys::pipe_io::{ping_host_inbox, request_ndjson_ack};
use oab_sys::proc_tree::session_runtime_dir;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OmpBindingRecord {
    #[serde(flatten)]
    owner: ProcessOwner,
    version: u32,
    client: String,
    session_id: String,
    name: Option<String>,
    remarks: Option<String>,
    project_path: Option<String>,
}

pub struct OmpConnector;

fn is_live_omp_host(snap: &SystemSnapshot, pid: u32) -> bool {
    let pipe = omp_inbox_pipe_for_pid(pid);
    if snap.has_pipe(&pipe) && snap.proc_snap.is_alive(pid) {
        return true;
    }
    if snap.proc_snap.by_pid.is_empty() {
        return snap.proc_snap.is_alive(pid);
    }
    snap.proc_snap.by_pid.get(&pid).is_some_and(|n| {
        let l = n.exe_name.to_lowercase();
        l == "omp.exe" || l == "omp"
    })
}

pub fn omp_inbox_pipe_for_pid(host_pid: u32) -> String {
    #[cfg(windows)]
    {
        format!(r"\\.\pipe\open-agent-bridge-inbox-{host_pid}")
    }
    #[cfg(not(windows))]
    {
        session_runtime_dir()
            .join(format!("inbox-{host_pid}.sock"))
            .display()
            .to_string()
    }
}

pub fn omp_sidecar_path(host_pid: u32, runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(format!("omp-session-{host_pid}.json"))
}

fn read_omp_binding(path: &Path, pid: u32) -> Option<OmpBindingRecord> {
    let raw = std::fs::read_to_string(path).ok()?;
    let rec: OmpBindingRecord = serde_json::from_str(&raw).ok()?;
    if !rec.owner.is_current(pid) || rec.version != 1 || rec.client != "omp" || rec.session_id.is_empty() {
        return None;
    }
    Some(rec)
}

/// An owner-checked current binding can disprove a stale registration. A
/// missing or unreadable sidecar alone is not proof of a matching route.
pub fn current_session_id(pid: u32, runtime_dir: &Path) -> Option<String> {
    read_omp_binding(&omp_sidecar_path(pid, runtime_dir), pid).map(|r| r.session_id)
}

impl HarnessConnector for OmpConnector {
    fn id(&self) -> &'static str {
        "omp"
    }

    fn display_name(&self) -> &'static str {
        "OMP (oh-my-pi)"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let ext = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".omp")
            .join("agent")
            .join("extensions")
            .join("open-agent-bridge.ts");
        let installed = ext.exists();
        HarnessDescriptor {
            id: "omp".into(),
            display_name: "OMP (oh-my-pi)".into(),
            connector_mode: ConnectorMode::HostPluginPipe,
            plain_mcp_supported: false,
            plain_mcp_limitation: "OMP 原生 MCP 管理器是懒加载且忽略 MCP 通知，普通 MCP 既不会被主动拉起也无法触发 followUp 新轮次。".into(),
            wake_mechanism: "宿主内扩展开启 Named Pipe (`user` / `ping` / `rebind`) 并在 session_start 主动拉起 `oab mcp start`。".into(),
            setup_command: "oab setup omp".into(),
            installed,
            status_detail: if installed {
                format!("已安装扩展 {}", ext.display())
            } else {
                format!("未找到扩展 {}", ext.display())
            },
            config_snippet: serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "open-agent-bridge": {
                        "command": "oab",
                        "args": ["mcp", "start", "--identity", "global"],
                        "enabled": false,
                        "disabled": true
                    }
                }
            }))
            .unwrap_or_default(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, _env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "omp" || lower.starts_with("omp-") || lower.contains("oh-my-pi")
    }

    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move {
            let sidecar = omp_sidecar_path(ctx.host_pid, &session_runtime_dir());
            let rec = read_omp_binding(&sidecar, ctx.host_pid)?;
            if !ctx.proc_snap.is_alive(ctx.host_pid) {
                return None;
            }
            let pipe = omp_inbox_pipe_for_pid(ctx.host_pid);
            Some(BoundSession {
                harness: "omp".into(),
                session_id: rec.session_id.clone(),
                name: rec.name,
                remarks: rec.remarks,
                project_path: rec.project_path,
                transport: SessionTransport {
                    kind: "socket".into(),
                    endpoint: Some(pipe.clone()),
                },
                endpoint: DeliveryEndpoint::HostInboxPipe {
                    owner: rec.owner,
                    pipe,
                    session_id: rec.session_id,
                },
                sidecar_path: Some(sidecar),
            })
        })
    }

    fn deliver_turn<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        message_id: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(async move {
            let DeliveryEndpoint::HostInboxPipe { owner, pipe, session_id } = endpoint else {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: "invalid endpoint for OmpConnector".into(),
                };
            };
            let frame = json!({
                "type": "user",
                "id": message_id,
                "sessionId": session_id,
                "message": { "role": "user", "content": content }
            });
            let res = request_ndjson_ack(pipe, owner, &frame, Some(message_id), Duration::from_secs(5)).await;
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
            let mut seen_pids: HashSet<u32> = HashSet::new();

            let mut candidate_pids = Vec::new();
            for pipe in &snap.pipes {
                if let Some(rest) = pipe.strip_prefix("open-agent-bridge-inbox-") {
                    if let Ok(pid) = rest.parse::<u32>() {
                        if snap.proc_snap.is_alive(pid) {
                            candidate_pids.push(pid);
                        }
                    }
                }
            }
            if let Ok(entries) = std::fs::read_dir(&snap.runtime_dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if let Some(pid_str) = name
                        .strip_prefix("omp-session-")
                        .and_then(|s| s.strip_suffix(".json"))
                    {
                        if let Ok(pid) = pid_str.parse::<u32>() {
                            if is_live_omp_host(snap, pid) {
                                candidate_pids.push(pid);
                            }
                        }
                    }
                }
            }
            candidate_pids.sort_unstable();
            candidate_pids.dedup();

            for pid in candidate_pids {
                seen_pids.insert(pid);
                let sidecar = omp_sidecar_path(pid, &snap.runtime_dir);
                let pipe = omp_inbox_pipe_for_pid(pid);
                let has_pipe = snap.has_pipe(&pipe);
                let rec = read_omp_binding(&sidecar, pid);

                let (mut session_id, mut project_path, mut name, remarks) = match rec {
                    Some(r) => (
                        Some(r.session_id),
                        r.project_path.unwrap_or_default(),
                        r.name,
                        r.remarks,
                    ),
                    None => (None, String::new(), None, None),
                };

                let Some(owner) = ProcessOwner::capture(pid) else { continue };
                if session_id.is_none() && has_pipe {
                    if let Some(pong) = ping_host_inbox(&pipe, &owner, Duration::from_millis(600)).await {
                        session_id = pong.session_id;
                        if let Some(pp) = pong.project_path {
                            project_path = pp;
                        }
                        if name.is_none() {
                            name = pong.name;
                        }
                    }
                }

                let live = session_id
                    .as_deref()
                    .and_then(|sid| snap.find_live_session("omp", sid))
                    .filter(|e| e.registration.pid.is_none_or(|p| p == pid));

                let project_name = Path::new(&project_path)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("omp")
                    .to_string();

                if let Some(live_entry) = live {
                    let reg = &live_entry.registration;
                    out.push(DiscoveredSession {
                        lifecycle: None,
                        short_id: short_id_of(&reg.agent_id),
                        agent_id: Some(reg.agent_id.clone()),
                        harness: "omp".into(),
                        harness_display: "OMP".into(),
                        native_session_id: session_id.or_else(|| reg.session.as_ref().map(|s| s.id.clone())),
                        name: reg.session.as_ref().and_then(|s| s.name.clone()).or(name),
                        remarks: reg.session.as_ref().and_then(|s| s.remarks.clone()).or(remarks),
                        identity: snap.identity.clone(),
                        project_path: if project_path.is_empty() {
                            reg.project_path.clone()
                        } else {
                            project_path
                        },
                        project_name: if project_name == "omp" && !reg.project_name.is_empty() {
                            reg.project_name.clone()
                        } else {
                            project_name
                        },
                        pid: reg.pid.or(Some(pid)),
                        host_pid: Some(pid),
                        process_chain: snap.chain_for(Some(pid)),
                        bridge_state: if reg.url == "surrogate://hub" {
                            BridgeState::SurrogateOnline
                        } else {
                            BridgeState::Online
                        },
                        healable: false,
                        heal_reason: None,
                        endpoint_hint: Some(pipe),
                        sidecar_path: Some(sidecar.display().to_string()),
                        ws_connected: true,
                        healthy: true,
                        peer_id: None,
                        peer_display_name: None,
                    });
                } else {
                    let healable = has_pipe;
                    let short = session_id
                        .as_deref()
                        .map(short_id_of)
                        .unwrap_or_else(|| format!("p{pid}"));
                    out.push(DiscoveredSession {
                        lifecycle: None,
                        short_id: short,
                        agent_id: None,
                        harness: "omp".into(),
                        harness_display: "OMP".into(),
                        native_session_id: session_id,
                        name,
                        remarks,
                        identity: snap.identity.clone(),
                        project_path,
                        project_name,
                        pid: Some(pid),
                        host_pid: Some(pid),
                        process_chain: snap.chain_for(Some(pid)),
                        bridge_state: if healable {
                            BridgeState::DroppedRecoverable
                        } else {
                            BridgeState::Unbridged
                        },
                        healable,
                        heal_reason: Some(if healable {
                            "OMP inbox pipe is live; can send rebind and/or mount Hub surrogate".into()
                        } else {
                            "OMP process lacks live inbox pipe".into()
                        }),
                        endpoint_hint: Some(pipe),
                        sidecar_path: Some(sidecar.display().to_string()),
                        ws_connected: false,
                        healthy: false,
                        peer_id: None,
                        peer_display_name: None,
                    });
                }
            }

            for proc in snap
                .proc_snap
                .matching_exe(|exe| exe.eq_ignore_ascii_case("omp.exe") || exe.eq_ignore_ascii_case("omp"))
            {
                if seen_pids.contains(&proc.pid) {
                    continue;
                }
                if snap
                    .proc_snap
                    .by_pid
                    .get(&proc.ppid)
                    .is_some_and(|p| p.exe_name.eq_ignore_ascii_case("omp.exe"))
                {
                    continue;
                }
                out.push(DiscoveredSession {
                    lifecycle: None,
                    short_id: format!("p{}", proc.pid),
                    agent_id: None,
                    harness: "omp".into(),
                    harness_display: "OMP".into(),
                    native_session_id: None,
                    name: None,
                    remarks: None,
                    identity: snap.identity.clone(),
                    project_path: String::new(),
                    project_name: format!("omp (pid {})", proc.pid),
                    pid: Some(proc.pid),
                    host_pid: Some(proc.pid),
                    process_chain: snap.chain_for(Some(proc.pid)),
                    bridge_state: BridgeState::Unbridged,
                    healable: false,
                    heal_reason: Some("OMP process running without bridge extension inbox pipe".into()),
                    endpoint_hint: None,
                    sidecar_path: None,
                    ws_connected: false,
                    healthy: false,
                    peer_id: None,
                    peer_display_name: None,
                });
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
            let pid = target.host_pid.or(target.pid).unwrap_or(0);
            if pid == 0 || !snap.proc_snap.is_alive(pid) {
                return HealPlan::Failed {
                    detail: format!("OMP process {pid} is no longer alive"),
                };
            }
            let pipe = target
                .endpoint_hint
                .clone()
                .unwrap_or_else(|| omp_inbox_pipe_for_pid(pid));
            if !snap.has_pipe(&pipe) {
                return HealPlan::Failed {
                    detail: format!("OMP inbox pipe {pipe} is not listening"),
                };
            }

            let Some(owner) = ProcessOwner::capture(pid) else { return HealPlan::Failed { detail: "OMP process exited".into() }; };
            let rebind_res = request_ndjson_ack(
                &pipe, &owner,
                &json!({ "type": "rebind" }),
                None,
                Duration::from_millis(1200),
            )
            .await;

            let mut session_id = target.native_session_id.clone();
            let mut project_path = target.project_path.clone();
            let mut name = target.name.clone();
            if rebind_res.ok {
                if let Ok(v) = serde_json::from_str::<Value>(&rebind_res.detail) {
                    if let Some(sid) = v.get("sessionId").and_then(|x| x.as_str()) {
                        session_id = Some(sid.to_string());
                    }
                    if let Some(pp) = v.get("projectPath").and_then(|x| x.as_str()) {
                        project_path = pp.to_string();
                    }
                    if let Some(n) = v.get("name").and_then(|x| x.as_str()) {
                        name = Some(n.to_string());
                    }
                }
            }

            let Some(sid) = session_id else {
                return HealPlan::Failed {
                    detail: format!(
                        "OMP process {pid} did not report its native session id (rebind unanswered, none discovered); no surrogate mounted"
                    ),
                };
            };
            let agent_id =
                build_stable_client_agent_id("omp-coding-agent", &project_path, &snap.identity, &sid);
            let endpoint = DeliveryEndpoint::HostInboxPipe {
                owner, pipe,
                session_id: sid.clone(),
            };
            if rebind_res.ok {
                HealPlan::HostReboundAndSurrogate {
                    agent_id,
                    harness: "omp".into(),
                    session_id: sid,
                    project_path,
                    pid,
                    name,
                    endpoint,
                    detail: "OMP extension acknowledged rebind; Hub surrogate also active".into(),
                }
            } else {
                HealPlan::RegisterSurrogate {
                    agent_id,
                    harness: "omp".into(),
                    session_id: sid,
                    project_path,
                    pid,
                    name,
                    endpoint,
                    detail: "V1 OMP extension did not answer rebind; mounted Hub surrogate directly to inbox pipe".into(),
                }
            }
        })
    }

    fn gc_stale(&self, snap: &SystemSnapshot) -> Vec<String> {
        let mut removed = Vec::new();
        let Ok(entries) = std::fs::read_dir(&snap.runtime_dir) else {
            return removed;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let fname = entry.file_name().to_string_lossy().to_string();
            let Some(pid_str) = fname
                .strip_prefix("omp-session-")
                .and_then(|s| s.strip_suffix(".json"))
            else {
                continue;
            };
            let Ok(pid) = pid_str.parse::<u32>() else {
                continue;
            };
            if !is_live_omp_host(snap, pid) && std::fs::remove_file(&path).is_ok() {
                removed.push(path.display().to_string());
            }
        }
        removed
    }

    fn setup(
        &self,
        req: &ConnectorSetupRequest,
        oab_bin: &Path,
        connectors_dir: Option<&Path>,
    ) -> Result<ConnectorSetupResponse> {
        let Some(cdir) = connectors_dir else {
            anyhow::bail!("connectors/ directory not found");
        };
        let src = cdir.join("omp").join("agent-bridge.ts");
        if !src.exists() {
            anyhow::bail!("missing {}", src.display());
        }
        let identity = req.identity.as_deref().unwrap_or("global");
        let (ext_dir, mcp_path) = match req.project_path.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(p) => {
                let root = PathBuf::from(p);
                (root.join(".omp").join("extensions"), root.join(".omp").join("mcp.json"))
            }
            None => {
                let home = dirs::home_dir().ok_or_else(|| anyhow::anyhow!("no home dir"))?;
                let base = home.join(".omp").join("agent");
                (base.join("extensions"), base.join("mcp.json"))
            }
        };
        let ext_src = std::fs::read_to_string(&src)?;
        let ext_dest = ext_dir.join("open-agent-bridge.ts");
        let prev_mcp = mcp_path.exists().then(|| std::fs::read(&mcp_path)).transpose()?;
        let args = crate::config_edit::mcp_start_args(identity, req.backend_url.as_deref());

        // Validate and update mcp.json BEFORE replacing the installed extension (R3-06).
        // The extension owns this companion. OMP 19.x reads enabled, not the legacy disabled key.
        let mut server = json!({
            "command": oab_bin.display().to_string(),
            "args": args,
            "enabled": false,
            "disabled": true
        });
        // Only setup's own absolute companion opts in. Older and manually
        // configured entries still use the extension's Windows fallback.
        if cfg!(windows) && oab_bin.is_absolute() {
            server["env"] = json!({"OAB_OMP_PARENT_OWNER": oab_bin.display().to_string()});
        }
        crate::config_edit::upsert_json_mcp_server(&mcp_path, "open-agent-bridge", server)?;
        if let Err(e) = crate::config_edit::write_atomic(&ext_dest, &ext_src) {
            let rb = match prev_mcp {
                Some(bytes) => std::fs::write(&mcp_path, bytes),
                None => std::fs::remove_file(&mcp_path),
            };
            return match rb {
                Ok(()) => Err(e),
                Err(rb_err) => Err(e.context(format!(
                    "also failed to roll back {}: {rb_err}",
                    mcp_path.display()
                ))),
            };
        }
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "omp".into(),
            written_paths: vec![ext_dest.display().to_string(), mcp_path.display().to_string()],
            detail: format!("已安装 OMP 扩展与配置到 {}", ext_dest.display()),
        })
    }
}
