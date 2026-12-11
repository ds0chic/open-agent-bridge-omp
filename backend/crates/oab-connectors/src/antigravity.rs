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
use oab_sys::proc_tree::session_runtime_dir;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};

const LS_SERVICE: &str = "exa.language_server_pb.LanguageServerService";
const MAX_AGY_SESSIONS_PER_LS: usize = 24;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgyConversation {
    #[serde(flatten)]
    pub owner: ProcessOwner,
    pub url: String,
    pub csrf: String,
    pub cascade_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub last_seen_at: i64,
}

/// Shared Antigravity Language Server credentials for one `language_server` process.
/// Stored once per `ls_pid` in `agy-ls-{ls_pid}.json` so concurrent conversations
/// share `(url, csrf)` without overwriting each other's `cascadeId`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgyLsCredentials {
    #[serde(flatten)]
    pub owner: ProcessOwner,
    pub url: String,
    pub csrf: String,
}

/// Per-conversation sidecar record stored in `agy-session-{ls_pid}-{safe_key}.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgySessionRecord {
    #[serde(flatten)]
    pub owner: ProcessOwner,
    pub cascade_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub last_seen_at: i64,
}

pub struct AntigravityConnector;

fn is_live_agy_ls(snap: &SystemSnapshot, pid: u32) -> bool {
    if snap.proc_snap.by_pid.is_empty() {
        return snap.proc_snap.is_alive(pid);
    }
    snap.proc_snap.by_pid.get(&pid).is_some_and(|n| {
        let l = n.exe_name.to_lowercase();
        l.contains("language_server") || l.contains("antigravity") || l == "agy" || l == "agy.exe"
    })
}

fn safe_session_file_key(cascade_id: &str) -> String {
    if !cascade_id.is_empty()
        && cascade_id.len() <= 80
        && cascade_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        cascade_id.to_string()
    } else {
        let mut hasher = Sha256::new();
        hasher.update(cascade_id.as_bytes());
        hex::encode(hasher.finalize())[..24].to_string()
    }
}

pub fn agy_conversation_path(agy_pid: u32, runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(format!("agy-{agy_pid}.json"))
}

pub fn agy_ls_credentials_path(agy_pid: u32, runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(format!("agy-ls-{agy_pid}.json"))
}

pub fn agy_session_record_path(agy_pid: u32, cascade_id: &str, runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(format!(
        "agy-session-{agy_pid}-{}.json",
        safe_session_file_key(cascade_id)
    ))
}

pub fn agy_prompted_lock_path(agy_pid: u32, runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(format!("agy-prompted-{agy_pid}.lock"))
}

pub fn agy_need_attach_flag_path(agy_pid: u32, runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(format!("agy-need-attach-{agy_pid}.flag"))
}

pub fn read_agy_ls_credentials(agy_pid: u32, runtime_dir: &Path) -> Option<AgyLsCredentials> {
    if let Ok(raw) = std::fs::read_to_string(agy_ls_credentials_path(agy_pid, runtime_dir)) {
        if let Ok(parsed) = serde_json::from_str::<AgyLsCredentials>(&raw) {
            if parsed.owner.is_current(agy_pid) && !parsed.url.is_empty() && !parsed.csrf.is_empty()
            {
                return Some(parsed);
            }
        }
    }
    // Backwards-compatible fallback: read LS credentials from legacy single-slot `agy-{pid}.json`
    let raw = std::fs::read_to_string(agy_conversation_path(agy_pid, runtime_dir)).ok()?;
    let parsed: AgyConversation = serde_json::from_str(&raw).ok()?;
    if !parsed.owner.is_current(agy_pid) || parsed.url.is_empty() || parsed.csrf.is_empty() {
        return None;
    }
    Some(AgyLsCredentials {
        owner: parsed.owner,
        url: parsed.url,
        csrf: parsed.csrf,
    })
}

pub fn write_agy_ls_credentials(
    agy_pid: u32,
    creds: &AgyLsCredentials,
    runtime_dir: &Path,
) -> std::io::Result<()> {
    let path = agy_ls_credentials_path(agy_pid, runtime_dir);
    oab_sys::private_file::replace(&path, &serde_json::to_vec(creds)?)?;
    let _ = std::fs::remove_file(agy_need_attach_flag_path(agy_pid, runtime_dir));
    Ok(())
}

pub fn read_agy_session_record(
    agy_pid: u32,
    cascade_id: &str,
    runtime_dir: &Path,
) -> Option<AgySessionRecord> {
    let raw = std::fs::read_to_string(agy_session_record_path(agy_pid, cascade_id, runtime_dir))
        .ok()?;
    let parsed: AgySessionRecord = serde_json::from_str(&raw).ok()?;
    if !parsed.owner.is_current(agy_pid) || parsed.cascade_id.is_empty() {
        return None;
    }
    Some(parsed)
}

pub fn upsert_agy_session(
    agy_pid: u32,
    rec: &AgySessionRecord,
    runtime_dir: &Path,
) -> std::io::Result<()> {
    let path = agy_session_record_path(agy_pid, &rec.cascade_id, runtime_dir);
    oab_sys::private_file::replace(&path, &serde_json::to_vec(rec)?)?;
    prune_excess_agy_sessions(agy_pid, &rec.cascade_id, runtime_dir);
    Ok(())
}

fn prune_excess_agy_sessions(agy_pid: u32, keep_cascade_id: &str, runtime_dir: &Path) {
    let prefix = format!("agy-session-{agy_pid}-");
    let Ok(entries) = std::fs::read_dir(runtime_dir) else {
        return;
    };
    let mut records: Vec<(i64, String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let fname = entry.file_name().to_string_lossy().to_string();
        if !fname.starts_with(&prefix) || !fname.ends_with(".json") {
            continue;
        }
        let path = entry.path();
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Ok(parsed) = serde_json::from_str::<AgySessionRecord>(&raw) {
                records.push((parsed.last_seen_at, parsed.cascade_id, path));
            }
        }
    }
    if records.len() <= MAX_AGY_SESSIONS_PER_LS {
        return;
    }
    records.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    for (_, cid, path) in records.into_iter().skip(MAX_AGY_SESSIONS_PER_LS) {
        if cid != keep_cascade_id {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Read all live Antigravity conversations attached to `agy_pid`, sorted most-recently-seen first.
pub fn read_all_agy_conversations(agy_pid: u32, runtime_dir: &Path) -> Vec<AgyConversation> {
    let Some(creds) = read_agy_ls_credentials(agy_pid, runtime_dir) else {
        return Vec::new();
    };
    let prefix = format!("agy-session-{agy_pid}-");
    let mut by_cid: HashMap<String, AgyConversation> = HashMap::new();

    if let Ok(entries) = std::fs::read_dir(runtime_dir) {
        for entry in entries.flatten() {
            let fname = entry.file_name().to_string_lossy().to_string();
            if !fname.starts_with(&prefix) || !fname.ends_with(".json") {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(entry.path()) else {
                continue;
            };
            let Ok(rec) = serde_json::from_str::<AgySessionRecord>(&raw) else {
                continue;
            };
            if !rec.owner.is_current(agy_pid) || rec.cascade_id.is_empty() {
                continue;
            }
            by_cid.insert(
                rec.cascade_id.clone(),
                AgyConversation {
                    owner: creds.owner.clone(),
                    url: creds.url.clone(),
                    csrf: creds.csrf.clone(),
                    cascade_id: rec.cascade_id,
                    project_path: rec.project_path,
                    title: rec.title,
                    last_seen_at: rec.last_seen_at,
                },
            );
        }
    }

    // Include legacy single-slot `agy-{pid}.json` when its cascade isn't already in split records.
    if let Ok(raw) = std::fs::read_to_string(agy_conversation_path(agy_pid, runtime_dir)) {
        if let Ok(legacy) = serde_json::from_str::<AgyConversation>(&raw) {
            if legacy.owner.is_current(agy_pid)
                && !legacy.cascade_id.is_empty()
                && !by_cid.contains_key(&legacy.cascade_id)
            {
                by_cid.insert(
                    legacy.cascade_id.clone(),
                    AgyConversation {
                        owner: creds.owner.clone(),
                        url: creds.url.clone(),
                        csrf: creds.csrf.clone(),
                        cascade_id: legacy.cascade_id,
                        project_path: legacy.project_path,
                        title: legacy.title,
                        last_seen_at: legacy.last_seen_at,
                    },
                );
            }
        }
    }

    let mut out: Vec<AgyConversation> = by_cid.into_values().collect();
    out.sort_by(|a, b| {
        b.last_seen_at
            .cmp(&a.last_seen_at)
            .then_with(|| a.cascade_id.cmp(&b.cascade_id))
    });
    out
}

pub fn read_agy_conversation(agy_pid: u32, runtime_dir: &Path) -> Option<AgyConversation> {
    read_all_agy_conversations(agy_pid, runtime_dir)
        .into_iter()
        .next()
}

pub fn write_agy_conversation(
    agy_pid: u32,
    conv: &AgyConversation,
    runtime_dir: &Path,
) -> std::io::Result<()> {
    let creds = AgyLsCredentials {
        owner: conv.owner.clone(),
        url: conv.url.clone(),
        csrf: conv.csrf.clone(),
    };
    write_agy_ls_credentials(agy_pid, &creds, runtime_dir)?;
    let rec = AgySessionRecord {
        owner: conv.owner.clone(),
        cascade_id: conv.cascade_id.clone(),
        project_path: conv.project_path.clone(),
        title: conv.title.clone(),
        last_seen_at: if conv.last_seen_at > 0 {
            conv.last_seen_at
        } else {
            chrono::Utc::now().timestamp_millis()
        },
    };
    upsert_agy_session(agy_pid, &rec, runtime_dir)?;
    // Keep legacy `agy-{pid}.json` updated as well for backwards compatibility with older callers/tests.
    let path = agy_conversation_path(agy_pid, runtime_dir);
    oab_sys::private_file::replace(&path, &serde_json::to_vec(conv)?)?;
    Ok(())
}

async fn ls_rpc_with_timeout(
    url: &str,
    csrf: &str,
    method: &str,
    body: Value,
    timeout: Duration,
) -> Result<Value, String> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| e.to_string())?;
    let endpoint = format!("{}/{LS_SERVICE}/{method}", url.trim_end_matches('/'));
    let mut req = client.post(endpoint).json(&body);
    if !csrf.is_empty() {
        req = req.header("x-codeium-csrf-token", csrf);
    }
    let res = req.send().await.map_err(|e| e.to_string())?;
    let status = res.status();
    let text = res.text().await.unwrap_or_default();
    if !status.is_success() {
        let preview: String = text.chars().take(200).collect();
        return Err(format!("{method} → HTTP {status}: {preview}"));
    }
    if text.trim().is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(&text).map_err(|e| format!("{method} invalid JSON: {e}"))
}

async fn ls_rpc(url: &str, csrf: &str, method: &str, body: Value) -> Result<Value, String> {
    ls_rpc_with_timeout(url, csrf, method, body, Duration::from_secs(10)).await
}

pub async fn probe_ls_alive(url: &str, csrf: &str) -> bool {
    ls_rpc_with_timeout(
        url,
        csrf,
        "GetWorkspaceInfos",
        json!({}),
        Duration::from_millis(650),
    )
    .await
    .is_ok()
}

pub async fn cascade_metadata(
    url: &str,
    csrf: &str,
    cascade_id: &str,
) -> (Option<String>, Option<String>) {
    let mut workspace: Option<String> = None;
    let mut title: Option<String> = None;
    if let Ok(resp) = ls_rpc(url, csrf, "GetAllCascadeTrajectories", json!({})).await {
        if let Some(summary_obj) = resp
            .get("trajectorySummaries")
            .and_then(|s| s.get(cascade_id))
        {
            title = summary_obj
                .get("summary")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if let Some(uri) = summary_obj
                .get("workspaces")
                .and_then(|w| w.get(0))
                .and_then(|w| w.get("workspaceFolderAbsoluteUri"))
                .and_then(|u| u.as_str())
            {
                workspace = decode_file_uri(uri);
            }
        }
    }
    if workspace.is_none() {
        if let Ok(info) = ls_rpc(url, csrf, "GetWorkspaceInfos", json!({})).await {
            if let Some(home) = info.get("homeDirPath").and_then(|h| h.as_str()) {
                workspace = Some(home.to_string());
            }
        }
    }
    (workspace, title)
}

pub async fn cascade_workspace_path(url: &str, csrf: &str, cascade_id: &str) -> Option<String> {
    cascade_metadata(url, csrf, cascade_id).await.0
}

fn decode_file_uri(uri: &str) -> Option<String> {
    let rest = uri.strip_prefix("file://")?;
    let mut decoded = rest.replace("%20", " ").replace("%3A", ":").replace("%3a", ":");
    #[cfg(windows)]
    {
        if decoded.starts_with('/') && decoded.as_bytes().get(2) == Some(&b':') {
            decoded = decoded[1..].to_string();
        }
        decoded = decoded.replace('/', "\\");
    }
    Some(decoded)
}

async fn last_user_turn_config(url: &str, csrf: &str, cascade_id: &str) -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    let Ok(resp) = ls_rpc(url, csrf, "GetCascadeTrajectory", json!({ "cascadeId": cascade_id })).await else {
        return out;
    };
    let Some(steps) = resp
        .get("trajectory")
        .and_then(|t| t.get("steps"))
        .and_then(|s| s.as_array())
    else {
        return out;
    };
    for step in steps.iter().rev() {
        let Some(input) = step.get("userInput") else { continue };
        if let Some(cfg) = input.get("userConfig") {
            out.insert("cascadeConfig".into(), cfg.clone());
            if let Some(agent_spec) = input.get("userAgentSpec") {
                out.insert("customAgentSpec".into(), agent_spec.clone());
            }
            break;
        }
    }
    out
}

pub async fn send_user_cascade_message(
    url: &str,
    csrf: &str,
    cascade_id: &str,
    text: &str,
) -> Result<(), String> {
    let mut body = serde_json::Map::new();
    body.insert("cascadeId".into(), Value::String(cascade_id.to_string()));
    body.insert("items".into(), json!([{ "text": text }]));
    for (k, v) in last_user_turn_config(url, csrf, cascade_id).await {
        body.insert(k, v);
    }
    body.insert("messageOrigin".into(), Value::String("AGENT_MESSAGE_ORIGIN_SDK_EXECUTABLE".into()));
    body.insert("deliveryStrategy".into(), Value::String("MESSAGE_DELIVERY_STRATEGY_WHEN_IDLE".into()));
    ls_rpc(url, csrf, "SendUserCascadeMessage", Value::Object(body))
        .await
        .map(|_| ())
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

impl HarnessConnector for AntigravityConnector {
    fn id(&self) -> &'static str {
        "antigravity"
    }

    fn display_name(&self) -> &'static str {
        "Antigravity (agy)"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let plugin_dir = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".gemini")
            .join("config")
            .join("plugins")
            .join("oab");
        let installed = plugin_dir.join("hooks.json").exists();
        HarnessDescriptor {
            id: "antigravity".into(),
            display_name: "Antigravity (agy ≥ 1.3 / Desktop 2.0)".into(),
            connector_mode: ConnectorMode::HookHandshakeRpc,
            plain_mcp_supported: false,
            plain_mcp_limitation: "Language Server 的 SendUserCascadeMessage 校验 x-codeium-csrf-token，且只有 Agent 执行终端命令才注入该 CSRF Token；普通 MCP 与 Hook 均拿不到。".into(),
            wake_mechanism: "插件注入 SessionStart + Stop Hook（支持 LS 重启后单次自动重连提示），由 Agent 执行 `oab antigravity attach` 写入共享凭据 `agy-ls-<lsPid>.json` 与多对话记录 `agy-session-<lsPid>-<cascadeId>.json`（同进程多对话共存互不顶号）。".into(),
            setup_command: "oab setup antigravity".into(),
            installed,
            status_detail: if installed {
                format!("已安装桌面插件 {}", plugin_dir.display())
            } else {
                format!("未检测到 {}", plugin_dir.display())
            },
            config_snippet: "oab antigravity install-plugin --desktop".into(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, _env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "antigravity"
            || lower == "antigravity-cli"
            || lower == "agy"
            || lower.contains("antigravity")
    }

    fn supports_multi_session(&self) -> bool {
        true
    }

    fn resolve_host_session<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move { self.resolve_host_sessions(ctx).await.into_iter().next() })
    }

    fn resolve_host_sessions<'a>(&'a self, ctx: &'a HostContext) -> BoxFuture<'a, Vec<BoundSession>> {
        Box::pin(async move {
            if !ctx.proc_snap.is_alive(ctx.host_pid) {
                return Vec::new();
            }
            let runtime_dir = session_runtime_dir();
            let convs = read_all_agy_conversations(ctx.host_pid, &runtime_dir);
            convs
                .into_iter()
                .map(|conv| {
                    let sidecar = agy_session_record_path(ctx.host_pid, &conv.cascade_id, &runtime_dir);
                    let sidecar_path = if sidecar.exists() {
                        Some(sidecar)
                    } else {
                        Some(agy_conversation_path(ctx.host_pid, &runtime_dir))
                    };
                    BoundSession {
                        harness: "antigravity".into(),
                        session_id: conv.cascade_id.clone(),
                        name: conv.title,
                        remarks: None,
                        project_path: conv.project_path,
                        transport: SessionTransport {
                            kind: "stdio".into(),
                            endpoint: None,
                        },
                        endpoint: DeliveryEndpoint::AntigravityLs {
                            owner: conv.owner,
                            url: conv.url,
                            csrf: conv.csrf,
                            cascade_id: conv.cascade_id,
                        },
                        sidecar_path,
                    }
                })
                .collect()
        })
    }

    fn deliver_turn<'a>(
        &'a self,
        endpoint: &'a DeliveryEndpoint,
        _message_id: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(async move {
            let DeliveryEndpoint::AntigravityLs {
                owner, url,
                csrf,
                cascade_id,
            } = endpoint
            else {
                return DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: "invalid endpoint for AntigravityConnector".into(),
                };
            };
            if !owner.is_current(owner.pid) { return DeliveryOutcome::owner_changed(); }
            match send_user_cascade_message(url, csrf, cascade_id, content).await {
                Ok(()) => DeliveryOutcome {
                    ok: true,
                    kind: PipeOutcomeKind::Accepted,
                    detail: "started a turn in the live Antigravity conversation".into(),
                },
                Err(e) => DeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: format!("Antigravity language server: {e}"),
                },
            }
        })
    }

    fn discover_local<'a>(&'a self, snap: &'a SystemSnapshot) -> BoxFuture<'a, Vec<DiscoveredSession>> {
        Box::pin(async move {
            let mut out = Vec::new();
            let mut covered_ls_pids: HashSet<u32> = HashSet::new();

            let mut candidate_ls_pids: HashSet<u32> = HashSet::new();
            if let Ok(entries) = std::fs::read_dir(&snap.runtime_dir) {
                for entry in entries.flatten() {
                    let fname = entry.file_name().to_string_lossy().to_string();
                    let pid_opt = fname
                        .strip_prefix("agy-ls-")
                        .and_then(|s| s.strip_suffix(".json"))
                        .or_else(|| {
                            fname
                                .strip_prefix("agy-")
                                .and_then(|s| s.strip_suffix(".json"))
                        });
                    if let Some(pid_str) = pid_opt {
                        if let Ok(ls_pid) = pid_str.parse::<u32>() {
                            if is_live_agy_ls(snap, ls_pid) {
                                candidate_ls_pids.insert(ls_pid);
                            }
                        }
                    }
                }
            }

            let mut sorted_pids: Vec<u32> = candidate_ls_pids.into_iter().collect();
            sorted_pids.sort_unstable();

            for ls_pid in sorted_pids {
                let convs = read_all_agy_conversations(ls_pid, &snap.runtime_dir);
                if convs.is_empty() {
                    continue;
                }
                covered_ls_pids.insert(ls_pid);
                let mut rpc_ok_cached: Option<bool> = None;

                for conv in convs {
                    let live = snap.find_live_session("antigravity", &conv.cascade_id);
                    let project_path = conv.project_path.clone().unwrap_or_default();
                    let project_name = Path::new(&project_path)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .filter(|s| !s.is_empty())
                        .unwrap_or("antigravity")
                        .to_string();
                    let session_file =
                        agy_session_record_path(ls_pid, &conv.cascade_id, &snap.runtime_dir);
                    let sidecar_display = if session_file.exists() {
                        session_file.display().to_string()
                    } else {
                        agy_conversation_path(ls_pid, &snap.runtime_dir)
                            .display()
                            .to_string()
                    };

                    if let Some(live_entry) = live {
                        let reg = &live_entry.registration;
                        out.push(DiscoveredSession {
                            short_id: short_id_of(&reg.agent_id),
                            agent_id: Some(reg.agent_id.clone()),
                            harness: "antigravity".into(),
                            harness_display: "Antigravity".into(),
                            native_session_id: Some(conv.cascade_id),
                            name: reg
                                .session
                                .as_ref()
                                .and_then(|s| s.name.clone())
                                .or(conv.title),
                            remarks: reg.session.as_ref().and_then(|s| s.remarks.clone()),
                            identity: snap.identity.clone(),
                            project_path: if project_path.is_empty() {
                                reg.project_path.clone()
                            } else {
                                project_path
                            },
                            project_name: if project_name == "antigravity"
                                && !reg.project_name.is_empty()
                            {
                                reg.project_name.clone()
                            } else {
                                project_name
                            },
                            pid: reg.pid.or(Some(ls_pid)),
                            host_pid: Some(ls_pid),
                            process_chain: snap.chain_for(Some(ls_pid)),
                            bridge_state: if reg.url == "surrogate://hub" {
                                BridgeState::SurrogateOnline
                            } else {
                                BridgeState::Online
                            },
                            healable: false,
                            heal_reason: None,
                            endpoint_hint: Some(conv.url),
                            sidecar_path: Some(sidecar_display),
                            ws_connected: true,
                            healthy: true,
                            peer_id: None,
                            peer_display_name: None,
                        });
                    } else {
                        let rpc_ok = match rpc_ok_cached {
                            Some(ok) => ok,
                            None => {
                                let ok = probe_ls_alive(&conv.url, &conv.csrf).await;
                                rpc_ok_cached = Some(ok);
                                ok
                            }
                        };
                        out.push(DiscoveredSession {
                            short_id: short_id_of(&conv.cascade_id),
                            agent_id: None,
                            harness: "antigravity".into(),
                            harness_display: "Antigravity".into(),
                            native_session_id: Some(conv.cascade_id),
                            name: conv.title,
                            remarks: None,
                            identity: snap.identity.clone(),
                            project_path,
                            project_name,
                            pid: Some(ls_pid),
                            host_pid: Some(ls_pid),
                            process_chain: snap.chain_for(Some(ls_pid)),
                            bridge_state: if rpc_ok {
                                BridgeState::DroppedRecoverable
                            } else {
                                BridgeState::NeedsAttach
                            },
                            healable: true,
                            heal_reason: Some(if rpc_ok {
                                "Antigravity LS RPC reachable; can mount Hub surrogate".into()
                            } else {
                                "Antigravity LS token unreachable; flag for auto-attach".into()
                            }),
                            endpoint_hint: Some(conv.url),
                            sidecar_path: Some(sidecar_display),
                            ws_connected: false,
                            healthy: false,
                            peer_id: None,
                            peer_display_name: None,
                        });
                    }
                }
            }

            for proc in snap.proc_snap.matching_exe(|exe| {
                let l = exe.to_lowercase();
                l == "language_server.exe" || l.starts_with("language_server_windows") || l == "agy"
            }) {
                if covered_ls_pids.contains(&proc.pid) {
                    continue;
                }
                let chain = snap.chain_for(Some(proc.pid));
                let under_agy = chain.iter().any(|n| {
                    let l = n.exe_name.to_lowercase();
                    l.contains("antigravity") || l == "agy" || l == "agy.exe"
                });
                if !under_agy {
                    continue;
                }
                out.push(DiscoveredSession {
                    short_id: format!("p{}", proc.pid),
                    agent_id: None,
                    harness: "antigravity".into(),
                    harness_display: "Antigravity".into(),
                    native_session_id: None,
                    name: None,
                    remarks: None,
                    identity: snap.identity.clone(),
                    project_path: String::new(),
                    project_name: format!("agy-ls (pid {})", proc.pid),
                    pid: Some(proc.pid),
                    host_pid: Some(proc.pid),
                    process_chain: chain,
                    bridge_state: BridgeState::NeedsAttach,
                    healable: true,
                    heal_reason: Some(
                        "LS process has no agy-ls-<pid>.json (new or restarted LS); needs `oab antigravity attach`".into(),
                    ),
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
            let ls_pid = target.host_pid.or(target.pid).unwrap_or(0);
            if ls_pid == 0 || !snap.proc_snap.is_alive(ls_pid) {
                return HealPlan::Failed {
                    detail: format!("Antigravity LS process {ls_pid} is not alive"),
                };
            }
            let convs = read_all_agy_conversations(ls_pid, &snap.runtime_dir);
            let picked = target
                .native_session_id
                .as_deref()
                .and_then(|want| convs.iter().find(|c| c.cascade_id == want))
                .or_else(|| convs.first())
                .cloned();
            if let Some(conv) = picked {
                if probe_ls_alive(&conv.url, &conv.csrf).await {
                    let project_path = conv
                        .project_path
                        .clone()
                        .unwrap_or_else(|| target.project_path.clone());
                    let agent_id = build_stable_client_agent_id(
                        "antigravity",
                        &project_path,
                        &snap.identity,
                        &conv.cascade_id,
                    );
                    return HealPlan::RegisterSurrogate {
                        agent_id,
                        harness: "antigravity".into(),
                        session_id: conv.cascade_id.clone(),
                        project_path,
                        pid: ls_pid,
                        name: target.name.clone().or(conv.title),
                        endpoint: DeliveryEndpoint::AntigravityLs {
                            owner: conv.owner,
                            url: conv.url,
                            csrf: conv.csrf,
                            cascade_id: conv.cascade_id,
                        },
                        detail: "Antigravity LS RPC verified; mounted Hub surrogate".into(),
                    };
                }
            }

            let flag = agy_need_attach_flag_path(ls_pid, &snap.runtime_dir);
            if let Some(p) = flag.parent() {
                let _ = std::fs::create_dir_all(p);
            }
            let _ = std::fs::write(&flag, "needs_attach");
            let _ = std::fs::remove_file(agy_prompted_lock_path(ls_pid, &snap.runtime_dir));
            HealPlan::NeedsManualOrHook {
                detail: format!(
                    "Antigravity LS (pid {ls_pid}) has no CSRF token yet; armed auto-reattach hook flag."
                ),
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
            let pid_opt = fname
                .strip_prefix("agy-ls-")
                .and_then(|s| s.strip_suffix(".json"))
                .or_else(|| {
                    fname
                        .strip_prefix("agy-session-")
                        .and_then(|s| s.strip_suffix(".json"))
                        .and_then(|s| s.split('-').next())
                })
                .or_else(|| fname.strip_prefix("agy-").and_then(|s| s.strip_suffix(".json")))
                .or_else(|| fname.strip_prefix("agy-prompted-").and_then(|s| s.strip_suffix(".lock")))
                .or_else(|| fname.strip_prefix("agy-need-attach-").and_then(|s| s.strip_suffix(".flag")));
            let Some(pid_str) = pid_opt else { continue };
            let Ok(pid) = pid_str.parse::<u32>() else { continue };
            if !is_live_agy_ls(snap, pid) && std::fs::remove_file(&path).is_ok() {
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
        let identity = req.identity.as_deref().unwrap_or("global");
        // Project-scoped setup (used by tests or workspace configs) never touches ~/.gemini/config!
        if let Some(proj) = req.project_path.as_deref().filter(|s| !s.trim().is_empty()) {
            let mcp_path = PathBuf::from(proj).join(".gemini").join("mcp_config.json");
            let args = crate::config_edit::mcp_start_args(identity, req.backend_url.as_deref());
            crate::config_edit::upsert_json_mcp_server(
                &mcp_path,
                "open-agent-bridge",
                json!({
                    "command": oab_bin.display().to_string(),
                    "args": args
                }),
            )?;
            return Ok(ConnectorSetupResponse {
                ok: true,
                harness: "antigravity".into(),
                written_paths: vec![mcp_path.display().to_string()],
                detail: format!("已写入项目级 Antigravity MCP 配置 {}", mcp_path.display()),
            });
        }

        let Some(cdir) = connectors_dir else {
            anyhow::bail!("connectors/ directory not found");
        };
        let plugin_src = cdir.join("antigravity");
        if !plugin_src.join("plugin.json").exists() {
            anyhow::bail!("missing {}", plugin_src.display());
        }

        if req.desktop != Some(true) {
            let mut cmd = std::process::Command::new("agy");
            cmd.args(["plugin", "install", &plugin_src.display().to_string()]);
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt;
                cmd.creation_flags(0x08000000);
            }
            let status = cmd.status()?;
            if !status.success() {
                anyhow::bail!("`agy plugin install` failed (pass desktop=true for Antigravity Desktop 2.0)");
            }
            return Ok(ConnectorSetupResponse {
                ok: true,
                harness: "antigravity".into(),
                written_paths: vec![],
                detail: "已通过 `agy plugin install` 安装插件".into(),
            });
        }

        let home = dirs::home_dir().ok_or_else(|| anyhow::anyhow!("no home dir"))?;
        install_desktop_with_url(
            &home.join(".gemini/config"),
            &plugin_src,
            oab_bin,
            identity,
            req.backend_url.as_deref(),
        )
    }
}

#[cfg(test)]
pub(crate) fn install_desktop(config_dir: &Path, source: &Path, bin: &Path, identity: &str) -> Result<ConnectorSetupResponse> {
    install_desktop_with_url(config_dir, source, bin, identity, None)
}

pub(crate) fn install_desktop_with_url(
    config_dir: &Path,
    source: &Path,
    bin: &Path,
    identity: &str,
    backend_url: Option<&str>,
) -> Result<ConnectorSetupResponse> {
    crate::config_edit::check_identity(identity)?;
    let config_path = config_dir.join("config.json");
    let mut config = crate::config_edit::read_json_object(&config_path)?;
    let plugins = config.entry("plugins").or_insert_with(|| json!({})).as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("{}: `plugins` is not an object", config_path.display()))?;
    let entry = plugins.entry("oab").or_insert_with(|| json!({})).as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("{}: `plugins.oab` is not an object", config_path.display()))?;
    entry.insert("enabled".into(), Value::Bool(true));

    let parent = config_dir.join("plugins");
    std::fs::create_dir_all(&parent)?;
    let staging = tempfile::Builder::new().prefix(".oab-install-").tempdir_in(&parent)?;
    let next = staging.path().join("new");
    let previous = staging.path().join("previous");
    let installed = parent.join("oab");
    copy_dir_recursive(source, &next)?;
    let args = crate::config_edit::mcp_start_args(identity, backend_url);
    let server = json!({"command": bin, "args": args});
    crate::config_edit::upsert_json_mcp_server(&next.join("mcp_config.json"), "open-agent-bridge", server)?;
    let url_arg = backend_url
        .map(str::trim)
        .filter(|u| !u.is_empty() && u.trim_end_matches('/') != oab_protocol::DEFAULT_BACKEND_URL)
        .map(|u| format!(" --backend-url \"{u}\""))
        .unwrap_or_default();
    let hook = |sub: &str| json!([{"type":"command", "timeout":10,
        "command": format!("\"{}\" antigravity {sub} --identity {identity}{url_arg}", bin.display())}]);
    let hooks = json!({"open-agent-bridge": {"SessionStart": hook("hook-session-start"), "Stop": hook("hook-stop")}});
    std::fs::write(next.join("hooks.json"), serde_json::to_string_pretty(&hooks)? + "\n")?;

    let upgrading = installed.try_exists()?;
    if upgrading { std::fs::rename(&installed, &previous)?; }
    let mut published = false;
    let result = (|| -> Result<()> {
        std::fs::rename(&next, &installed)?;
        published = true;
        crate::config_edit::write_json_object(&config_path, config)
    })();
    if let Err(error) = result {
        let restore = (|| -> std::io::Result<()> {
            if published { std::fs::rename(&installed, &next)?; }
            if upgrading { std::fs::rename(&previous, &installed)?; }
            Ok(())
        })();
        if let Err(rollback) = restore {
            anyhow::bail!("{error:#}; restoring the previous plugin failed: {rollback}; retained {}", staging.keep().display());
        }
        return Err(error);
    }
    Ok(ConnectorSetupResponse {
        ok: true,
        harness: "antigravity".into(),
        written_paths: vec![installed.display().to_string(), config_path.display().to_string()],
        detail: format!("已安装 Antigravity Desktop 插件到 {}", installed.display()),
    })
}
