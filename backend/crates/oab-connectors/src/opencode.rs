use oab_sys::proc_tree::ProcessOwner;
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
use oab_sys::pipe_io::{ping_host_inbox, request_ndjson_ack, HostInboxSessionInfo, HostPingReply};
#[cfg(not(windows))]
use oab_sys::proc_tree::session_runtime_dir;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub struct OpenCodeConnector;

#[cfg(windows)]
fn inbox_prefix() -> String {
    match oab_sys::hub::profile_name() {
        "default" => "open-agent-bridge-inbox-".to_owned(),
        profile => format!("open-agent-bridge-profile-{profile}-inbox-"),
    }
}

fn norm_dir_key(dir: &str) -> String {
    let slashed = dir.replace('\\', "/");
    let trimmed = slashed.trim_end_matches('/');
    if cfg!(windows) {
        trimmed.to_lowercase()
    } else {
        trimmed.to_string()
    }
}

fn sessions_from_pong(pong: &HostPingReply) -> Vec<HostInboxSessionInfo> {
    let mut out: Vec<HostInboxSessionInfo> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    if let Some(primary) = pong.session_id.as_deref().filter(|s| !s.is_empty()) {
        let primary_name = pong.name.clone().or_else(|| {
            pong.sessions
                .iter()
                .find(|s| s.session_id == primary)
                .and_then(|s| s.name.clone())
        });
        seen.insert(primary.to_string());
        out.push(HostInboxSessionInfo {
            session_id: primary.to_string(),
            name: primary_name,
        });
    }
    for s in &pong.sessions {
        if !s.session_id.is_empty() && seen.insert(s.session_id.clone()) {
            out.push(s.clone());
        }
    }
    out
}

fn same_project(expected: Option<&str>, observed: Option<&str>) -> bool {
    expected.filter(|s| !s.is_empty()).is_none_or(|expected|
        observed.is_some_and(|dir| norm_dir_key(dir) == norm_dir_key(expected)))
}

async fn resolve_host_pipe_and_pong(
    host_pid: u32,
    project_path: Option<&str>,
    owner: &ProcessOwner,
) -> Option<(String, HostPingReply)> {
    // 1. Exact directory-hashed pipe first (fast path)
    if let Some(dir) = project_path.filter(|d| !d.is_empty()) {
        let exact = opencode_inbox_pipe(host_pid, Some(dir));
        if pipe_exists(&exact) {
            if let Some(pong) = ping_host_inbox(&exact, owner, Duration::from_millis(500)).await {
                if same_project(project_path, pong.project_path.as_deref()) {
                    return Some((exact, pong));
                }
            }
        }
    }

    // 2. Scan all inbox pipes owned by `host_pid` (handles Windows drive-case / trailing-slash differences
    //    between OpenCode 2.x `ctx.location.directory` and MCP `roots[0]` / cwd).
    #[cfg(windows)]
    let prefix = format!("{}{host_pid}-", inbox_prefix());
    #[cfg(not(windows))]
    let prefix = String::new();
    let mut fallback_hit: Option<(String, HostPingReply)> = None;
    let mut candidate_count = 0usize;

    for candidate in list_host_inbox_pipes(host_pid, &prefix) {
        let Some(pong) = ping_host_inbox(&candidate, owner, Duration::from_millis(500)).await else {
            continue;
        };
        candidate_count += 1;
        if !same_project(project_path, pong.project_path.as_deref()) {
            continue; // A single pipe without proof of the requested directory is not a match.
        }
        if project_path.is_some_and(|dir| !dir.is_empty()) {
            return Some((candidate, pong));
        }
        if fallback_hit.is_none() {
            fallback_hit = Some((candidate, pong));
        }
    }
    if candidate_count == 1 {
        return fallback_hit;
    }

    // 3. Unscoped legacy pipe fallback
    let plain = opencode_inbox_pipe(host_pid, None);
    if pipe_exists(&plain) {
        if let Some(pong) = ping_host_inbox(&plain, owner, Duration::from_millis(500)).await {
            if same_project(project_path, pong.project_path.as_deref()) {
                return Some((plain, pong));
            }
        }
    }
    None
}

fn list_host_inbox_pipes(host_pid: u32, win_prefix: &str) -> Vec<String> {
    #[cfg(windows)]
    {
        let _ = host_pid;
        let low_prefix = win_prefix.to_lowercase();
        oab_sys::proc_tree::list_named_pipes()
            .into_iter()
            .filter(|p| p.to_lowercase().strip_prefix(&low_prefix).is_some_and(directory_hash))
            .map(|p| format!(r"\\.\pipe\{p}"))
            .collect()
    }
    #[cfg(not(windows))]
    {
        let _ = win_prefix;
        let sock_prefix = format!("inbox-{host_pid}-");
        let Ok(entries) = std::fs::read_dir(session_runtime_dir()) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                if name.strip_prefix(&sock_prefix).and_then(|n| n.strip_suffix(".sock")).is_some_and(directory_hash) {
                    Some(e.path().display().to_string())
                } else {
                    None
                }
            })
            .collect()
    }
}

pub fn opencode_inbox_pipe(host_pid: u32, directory: Option<&str>) -> String {
    let scope = directory
        .filter(|d| !d.is_empty())
        .map(|d| {
            let mut hasher = Sha256::new();
            hasher.update(d.as_bytes());
            format!("-{}", &hex::encode(hasher.finalize())[..12])
        })
        .unwrap_or_default();
    #[cfg(windows)]
    {
        format!(r"\\.\pipe\{}{host_pid}{scope}", inbox_prefix())
    }
    #[cfg(not(windows))]
    {
        session_runtime_dir()
            .join(format!("inbox-{host_pid}{scope}.sock"))
            .display()
            .to_string()
    }
}

fn discovery_endpoints(snap: &SystemSnapshot) -> Vec<(u32, String)> {
    #[cfg(windows)]
    {
        let prefix = inbox_prefix().to_lowercase();
        snap.pipes.iter().filter_map(|pipe| {
            let (pid, hash) = pipe.strip_prefix(&prefix)?.split_once('-')?;
            if !directory_hash(hash) { return None; }
            Some((pid.parse().ok()?, format!(r"\\.\pipe\{pipe}")))
        }).collect()
    }
    #[cfg(not(windows))]
    {
        let Ok(entries) = std::fs::read_dir(&snap.runtime_dir) else { return Vec::new() };
        entries.flatten().filter_map(|entry| {
            let name = entry.file_name();
            let (pid, hash) = name.to_str()?.strip_prefix("inbox-")?.strip_suffix(".sock")?.split_once('-')?;
            if !directory_hash(hash) { return None; }
            Some((pid.parse().ok()?, entry.path().to_str()?.to_owned()))
        }).collect()
    }
}

fn directory_hash(hash: &str) -> bool {
    hash.len() == 12 && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn host_inbox_presence(
    pong: Option<&HostPingReply>,
    owner: &ProcessOwner,
    pid: u32,
    endpoint_session_id: &str,
    target_session_id: &str,
) -> EndpointPresence {
    if endpoint_session_id != target_session_id || !owner.is_current(pid) {
        return EndpointPresence::Gone;
    }
    let Some(pong) = pong else {
        return EndpointPresence::Unknown;
    };
    if !owner.is_current(pid) {
        return EndpointPresence::Gone;
    }
    // The primary tab is not evidence that another tab is open.
    if pong.sessions.iter().any(|s| s.session_id == endpoint_session_id) {
        EndpointPresence::Verified
    } else {
        EndpointPresence::Gone
    }
}

impl HarnessConnector for OpenCodeConnector {
    fn id(&self) -> &'static str {
        "opencode"
    }

    fn display_name(&self) -> &'static str {
        "OpenCode"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let global_plugin = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".config")
            .join("opencode")
            .join("plugins")
            .join("open-agent-bridge.ts");
        let installed = global_plugin.is_file();
        HarnessDescriptor {
            id: "opencode".into(),
            display_name: "OpenCode (2.x / 1.x)".into(),
            connector_mode: ConnectorMode::HostPluginPipe,
            plain_mcp_supported: false,
            plain_mcp_limitation: "OpenCode 不通过普通 MCP 接收新任务；必须由进程内插件订阅 session 事件并通过 ctx.session.prompt（v2）/ promptAsync（v1）把消息喂入目标会话。".into(),
            wake_mechanism: "宿主插件按目录哈希监听 Named Pipe，自动注册本地 MCP，支持 OpenCode 2.x 多目录隔离、按真实交互登记会话与同目录多会话共存。".into(),
            setup_command: "oab setup opencode".into(),
            installed,
            status_detail: if installed {
                format!("已安装全局插件 {}", global_plugin.display())
            } else {
                "全局插件未安装（或采用项目级 .opencode/plugins/）".into()
            },
            config_snippet: "oab setup opencode --project <path>".into(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, _env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "opencode" || lower.contains("opencode")
    }

    fn supports_multi_session(&self) -> bool {
        true
    }

    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move { self.resolve_host_sessions(ctx).await.into_iter().next() })
    }

    fn resolve_host_sessions<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Vec<BoundSession>> {
        Box::pin(async move {
            let Some(owner) = ProcessOwner::capture(ctx.host_pid) else {
                return Vec::new();
            };
            let Some((pipe, pong)) =
                resolve_host_pipe_and_pong(ctx.host_pid, ctx.project_path.as_deref(), &owner).await
            else {
                return Vec::new();
            };
            let sessions = sessions_from_pong(&pong);
            let effective_project = pong
                .project_path
                .clone()
                .filter(|s| !s.is_empty())
                .or_else(|| ctx.project_path.clone());

            sessions
                .into_iter()
                .map(|s| BoundSession {
                    harness: "opencode".into(),
                    session_id: s.session_id.clone(),
                    name: s.name,
                    remarks: None,
                    project_path: effective_project.clone(),
                    transport: SessionTransport {
                        kind: "socket".into(),
                        endpoint: Some(pipe.clone()),
                    },
                    endpoint: DeliveryEndpoint::HostInboxPipe {
                        owner: owner.clone(),
                        pipe: pipe.clone(),
                        session_id: s.session_id,
                    },
                    sidecar_path: None,
                })
                .collect()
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
                    detail: "invalid endpoint for OpenCodeConnector".into(),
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
            for (pid, full_pipe) in discovery_endpoints(snap) {
                if !snap.proc_snap.is_alive(pid) { continue; }
                let Some(owner) = ProcessOwner::capture(pid) else { continue };
                let Some(pong) = ping_host_inbox(&full_pipe, &owner, Duration::from_millis(500)).await else { continue };
                let project_path = pong.project_path.clone().unwrap_or_default();
                let project_name = Path::new(&project_path)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("opencode")
                    .to_string();
                let pipe_sessions = sessions_from_pong(&pong);
                for sess in pipe_sessions {
                    let sid = sess.session_id;
                    // Match strictly by native session_id (not just PID), because OpenCode 2.x hosts
                    // multiple directories and multiple sessions inside a single server PID!
                    let live = snap.find_live_session("opencode", &sid);
                    if let Some(live_entry) = live {
                        let reg = &live_entry.registration;
                        out.push(DiscoveredSession {
                            lifecycle: None,
                            short_id: short_id_of(&reg.agent_id),
                            agent_id: Some(reg.agent_id.clone()),
                            harness: "opencode".into(),
                            harness_display: "OpenCode".into(),
                            native_session_id: Some(sid),
                            name: reg
                                .session
                                .as_ref()
                                .and_then(|s| s.name.clone())
                                .or(sess.name),
                            remarks: reg.session.as_ref().and_then(|s| s.remarks.clone()),
                            identity: snap.identity.clone(),
                            project_path: if project_path.is_empty() {
                                reg.project_path.clone()
                            } else {
                                project_path.clone()
                            },
                            project_name: if project_name == "opencode"
                                && !reg.project_name.is_empty()
                            {
                                reg.project_name.clone()
                            } else {
                                project_name.clone()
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
                            endpoint_hint: Some(full_pipe.clone()),
                            sidecar_path: None,
                            ws_connected: true,
                            healthy: true,
                            peer_id: None,
                            peer_display_name: None,
                        });
                    } else {
                        out.push(DiscoveredSession {
                            lifecycle: None,
                            short_id: short_id_of(&sid),
                            agent_id: None,
                            harness: "opencode".into(),
                            harness_display: "OpenCode".into(),
                            native_session_id: Some(sid),
                            name: sess.name,
                            remarks: None,
                            identity: snap.identity.clone(),
                            project_path: project_path.clone(),
                            project_name: project_name.clone(),
                            pid: Some(pid),
                            host_pid: Some(pid),
                            process_chain: snap.chain_for(Some(pid)),
                            bridge_state: BridgeState::DroppedRecoverable,
                            healable: true,
                            heal_reason: Some(
                                "OpenCode inbox pipe is live; can mount Hub surrogate".into(),
                            ),
                            endpoint_hint: Some(full_pipe.clone()),
                            sidecar_path: None,
                            ws_connected: false,
                            healthy: false,
                            peer_id: None,
                            peer_display_name: None,
                        });
                    }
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
                    detail: "OpenCode session has no inbox pipe".into(),
                };
            };
            if !snap.has_pipe(&pipe) {
                return HealPlan::Failed {
                    detail: format!("OpenCode inbox pipe {pipe} is not listening"),
                };
            }
            let pid = target.host_pid.or(target.pid).unwrap_or(0);
            let Some(owner) = ProcessOwner::capture(pid) else { return HealPlan::Failed { detail: "OpenCode process exited".into() }; };
            let Some(sid) = target.native_session_id.clone() else { return HealPlan::Failed { detail: "OpenCode has no active session".into() }; };
            let agent_id =
                build_stable_client_agent_id("opencode", &target.project_path, &snap.identity, &sid);
            HealPlan::RegisterSurrogate {
                agent_id,
                harness: "opencode".into(),
                session_id: sid.clone(),
                project_path: target.project_path.clone(),
                pid,
                name: target.name.clone(),
                endpoint: DeliveryEndpoint::HostInboxPipe {
                    owner, pipe,
                    session_id: sid,
                },
                detail: "mounted Hub surrogate to OpenCode inbox pipe".into(),
            }
        })
    }

    fn gc_stale(&self, snap: &SystemSnapshot) -> Vec<String> {
        let events_dir = snap.runtime_dir.join("events");
        let Ok(entries) = std::fs::read_dir(&events_dir) else {
            return Vec::new();
        };
        let mut cleaned = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(pid) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|name| name.strip_prefix("opencode-"))
                .and_then(|raw| raw.parse::<u32>().ok())
            else {
                continue;
            };
            if (pid == 0 || !snap.proc_snap.is_alive(pid))
                && std::fs::remove_dir_all(&path).is_ok()
            {
                cleaned.push(path.display().to_string());
            }
        }
        cleaned
    }

    fn probe_endpoint<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        session_id: &'a str,
        pid: u32,
        _sidecar: Option<&'a Path>,
    ) -> BoxFuture<'a, EndpointPresence> {
        Box::pin(async move {
            let DeliveryEndpoint::HostInboxPipe {
                owner,
                pipe,
                session_id: endpoint_sid,
            } = endpoint
            else {
                return EndpointPresence::Unknown;
            };
            if endpoint_sid != session_id || !owner.is_current(pid) {
                return EndpointPresence::Gone;
            }
            let pong = ping_host_inbox(pipe, owner, Duration::from_millis(500)).await;
            host_inbox_presence(pong.as_ref(), owner, pid, endpoint_sid, session_id)
        })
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
        let src = cdir.join("opencode").join("agent-bridge.ts");
        if !src.exists() {
            anyhow::bail!("missing {}", src.display());
        }
        let identity = req.identity.as_deref();
        let dest_dir = match req.project_path.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(p) => PathBuf::from(p).join(".opencode").join("plugins"),
            None => dirs::home_dir()
                .ok_or_else(|| anyhow::anyhow!("no home dir"))?
                .join(".config")
                .join("opencode")
                .join("plugins"),
        };
        let mut cmd_vec = vec![oab_bin.display().to_string()];
        cmd_vec.extend(crate::config_edit::mcp_start_args(
            identity,
            req.backend_url.as_deref(),
        ));
        let template = std::fs::read_to_string(&src)?;
        let rendered = render_mcp_command(&template, &cmd_vec)?;
        let dest = dest_dir.join("open-agent-bridge.ts");
        crate::config_edit::write_atomic(&dest, &rendered)?;
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "opencode".into(),
            written_paths: vec![dest.display().to_string()],
            detail: format!("已安装 OpenCode 插件到 {}", dest.display()),
        })
    }
}

const MCP_COMMAND_SLOT: &str = r#"command: ["oab", "mcp", "start"]"#;

fn render_mcp_command(template: &str, command: &[String]) -> Result<String> {
    let (prefix, suffix) = template.split_once(MCP_COMMAND_SLOT)
        .ok_or_else(|| anyhow::anyhow!("OpenCode plugin template is missing its MCP command slot"))?;
    anyhow::ensure!(!suffix.contains(MCP_COMMAND_SLOT), "OpenCode plugin template has multiple MCP command slots");
    Ok(format!("{prefix}command: {}{suffix}", serde_json::to_string(command)?))
}

fn pipe_exists(path: &str) -> bool {
    #[cfg(windows)]
    {
        let short = path.trim_start_matches(r"\\.\pipe\").to_lowercase();
        oab_sys::proc_tree::list_named_pipes()
            .into_iter()
            .any(|p| p.to_lowercase() == short)
    }
    #[cfg(not(windows))]
    {
        Path::new(path).exists()
    }
}

#[cfg(test)]
mod profile_tests {
    use super::*;

    #[test]
    fn opencode_setup_requires_one_mcp_command_slot_before_writing() {
        let tmp = tempfile::tempdir().unwrap();
        let connectors = tmp.path().join("connectors");
        let project = tmp.path().join("project");
        let src = connectors.join("opencode/agent-bridge.ts");
        let dest = project.join(".opencode/plugins/open-agent-bridge.ts");
        std::fs::create_dir_all(src.parent().unwrap()).unwrap();
        let req = ConnectorSetupRequest {
            project_path: Some(project.display().to_string()),
            identity: Some("work".into()),
            backend_url: Some("http://127.0.0.1:53129".into()),
            ..Default::default()
        };
        let bin = Path::new("oab test");
        let setup = || OpenCodeConnector.setup(&req, bin, Some(&connectors));
        let shipped = include_str!("../../../../connectors/opencode/agent-bridge.ts");
        std::fs::write(&src, shipped).unwrap();
        setup().unwrap();
        let installed = std::fs::read_to_string(&dest).unwrap();
        let line = installed.lines().find_map(|line| line.trim().strip_prefix("command: ")).unwrap();
        let args: Vec<String> = serde_json::from_str(line.trim_end_matches(',')).unwrap();
        let mut expected = vec![bin.display().to_string()];
        expected.extend(crate::config_edit::mcp_start_args(Some("work"), req.backend_url.as_deref()));
        assert_eq!(args, expected);
        assert!(args.iter().any(|arg| arg == "work"));
        assert!(args.iter().any(|arg| arg == "http://127.0.0.1:53129"));

        for bad in [String::from("// no MCP command"), format!("{shipped}\n{MCP_COMMAND_SLOT}")] {
            std::fs::write(&src, bad).unwrap();
            assert!(setup().unwrap_err().to_string().contains("MCP command slot"));
            assert_eq!(std::fs::read_to_string(&dest).unwrap(), installed);
        }
    }

    #[test]
    fn a_scoped_inbox_requires_a_matching_directory() {
        assert!(same_project(Some("/project/"),Some("/project")));
        assert!(!same_project(Some("/project/"),Some("/other")));
        assert!(!same_project(Some("/project/"),None));
        assert!(same_project(None,Some("/project")));
        assert_eq!(same_project(Some("C:\\A"),Some("c:/a")),cfg!(windows));
        assert!(directory_hash("a1B2c3D4E5f6"));
        assert!(!directory_hash("unrelated"));
    }

    #[test]
    fn gc_stale_removes_dead_opencode_event_dirs_only() {
        let tmp = tempfile::tempdir().unwrap();
        let runtime_dir = tmp.path().join("run");
        let snap = SystemSnapshot::capture_with_dirs(
            Vec::new(),
            "test",
            runtime_dir.clone(),
            tmp.path().join("state"),
            tmp.path().join("claude"),
            tmp.path().join("grok"),
        );
        let dead_pid = (900_000..u32::MAX)
            .find(|&pid| !snap.proc_snap.is_alive(pid))
            .unwrap();
        let dead_dir = runtime_dir.join("events").join(format!("opencode-{dead_pid}"));
        let live_dir = runtime_dir
            .join("events")
            .join(format!("opencode-{}", std::process::id()));
        let other_dir = runtime_dir.join("events").join("other-dir");
        for dir in [&dead_dir, &live_dir, &other_dir] {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(dir.join("notify"), b"1").unwrap();
        }

        let cleaned = OpenCodeConnector.gc_stale(&snap);
        assert_eq!(cleaned, vec![dead_dir.display().to_string()]);
        assert!(!dead_dir.exists());
        assert!(live_dir.exists());
        assert!(other_dir.exists());
    }
}
