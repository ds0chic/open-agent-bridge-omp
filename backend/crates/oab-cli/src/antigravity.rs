use anyhow::{Context, Result};
use oab_connectors::antigravity::{
    agy_need_attach_flag_path, agy_prompted_lock_path, read_agy_ls_credentials,
    read_agy_session_record, remove_agy_session, upsert_agy_session, write_agy_ls_credentials,
    AgyLsCredentials, AgySessionRecord,
};
use oab_connectors::ConnectorRegistry;
use oab_protocol::api::ConnectorSetupRequest;
use oab_protocol::compat::{ChannelConversationListEntry, RegistryEntry};
use oab_sys::proc_tree::{find_connectors_dir, session_runtime_dir, ProcessSnapshot};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HookPayload {
    conversation_id: Option<String>,
    workspace_paths: Option<Vec<String>>,
    #[serde(default)]
    parent_conversation_id: Option<String>,
    #[serde(default)]
    is_subagent: Option<bool>,
    #[serde(default)]
    source: Option<String>,
}

fn read_stdin_payload() -> HookPayload {
    let mut buf = String::new();
    if std::io::stdin().read_to_string(&mut buf).is_err() || buf.trim().is_empty() {
        return HookPayload::default();
    }
    serde_json::from_str(&buf).unwrap_or_default()
}

pub fn agy_pid_of_hook() -> Option<u32> {
    let snap = ProcessSnapshot::capture();
    let me = std::process::id();
    let ppid = snap.by_pid.get(&me).map(|n| n.ppid)?;
    snap.find_non_shell_ancestor(ppid, 8).map(|n| n.pid)
}

fn ls_target_from_env() -> Option<(String, String)> {
    let addr = std::env::var("ANTIGRAVITY_LS_ADDRESS").ok()?;
    if addr.trim().is_empty() {
        return None;
    }
    let url = if addr.starts_with("http") {
        addr
    } else {
        format!("http://{addr}")
    };
    let csrf = std::env::var("ANTIGRAVITY_CSRF_TOKEN").unwrap_or_default();
    Some((url, csrf))
}

fn effective_cascade<'a>(
    recorded: Option<&'a str>, payload: &'a HookPayload, env: Option<&'a str>,
) -> Option<&'a str> {
    [recorded, payload.conversation_id.as_deref(), env]
        .into_iter().flatten().find(|s| oab_protocol::compat::valid_native_id(s))
}

fn antigravity_brain_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("ANTIGRAVITY_BRAIN_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    if let Ok(app_data) = std::env::var("ANTIGRAVITY_APP_DATA_DIR") {
        let trimmed = app_data.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed).join("brain"));
        }
    }
    dirs::home_dir().map(|h| h.join(".gemini").join("antigravity").join("brain"))
}

fn is_explicit_top_level_conversation(payload: &HookPayload, cid: &str) -> bool {
    if payload.parent_conversation_id.is_some()
        || payload.is_subagent == Some(true)
        || payload.source.as_deref() == Some("SYSTEM_SDK")
    {
        return false;
    }
    let Some(brain_dir) = antigravity_brain_dir() else {
        return true;
    };
    let transcript = brain_dir
        .join(cid)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl");
    let Ok(file) = std::fs::File::open(transcript) else {
        return true;
    };
    let mut reader = BufReader::new(file.take(8192));
    let mut first_line = String::new();
    if reader.read_line(&mut first_line).unwrap_or(0) == 0 {
        return true;
    }
    let Ok(v) = serde_json::from_str::<Value>(&first_line) else {
        return true;
    };
    let source = v.get("source").and_then(Value::as_str);
    let kind = v.get("type").and_then(Value::as_str);
    if source == Some("SYSTEM_SDK") {
        return false;
    }
    if source == Some("USER_EXPLICIT") || kind == Some("USER_INPUT") {
        return true;
    }
    true
}

fn record_agy_conversation(
    payload: &HookPayload,
    project_override: Option<String>,
    title_override: Option<String>,
) -> (bool, Option<u32>, Option<String>) {
    let runtime_dir = session_runtime_dir();
    let agy_pid = agy_pid_of_hook();
    let env_target = ls_target_from_env();
    let existing_creds = agy_pid.and_then(|p| read_agy_ls_credentials(p, &runtime_dir));

    let (Some(pid), (url, csrf), env_supplied_creds) = (match (agy_pid, env_target) {
        (Some(p), Some((u, c))) if !c.is_empty() => (Some(p), (u, c), true),
        (Some(p), _) => match &existing_creds {
            Some(ex) => (Some(p), (ex.url.clone(), ex.csrf.clone()), false),
            None => return (false, Some(p), None),
        },
        (None, _) => return (false, None, None),
    }) else {
        return (false, agy_pid, None);
    };

    let Some(owner) = oab_sys::proc_tree::ProcessOwner::capture(pid) else {
        return (false, Some(pid), None);
    };
    if env_supplied_creds {
        let creds = AgyLsCredentials {
            owner: owner.clone(),
            url,
            csrf,
        };
        if let Err(e) = write_agy_ls_credentials(pid, &creds, &runtime_dir) {
            eprintln!("[antigravity] could not write LS credentials: {e}");
            return (false, Some(pid), None);
        }
    }

    let env = std::env::var("ANTIGRAVITY_CONVERSATION_ID").ok();
    let cascade_id = effective_cascade(None, payload, env.as_deref()).map(str::to_owned);
    let Some(cid) = cascade_id else {
        return (false, Some(pid), None);
    };

    if !is_explicit_top_level_conversation(payload, &cid) {
        let _ = remove_agy_session(pid, &cid, &runtime_dir);
        return (false, Some(pid), None);
    }

    let prev_rec = read_agy_session_record(pid, &cid, &runtime_dir);
    let project_path = project_override
        .or_else(|| payload.workspace_paths.as_ref().and_then(|w| w.first()).cloned())
        .or_else(|| prev_rec.as_ref().and_then(|r| r.project_path.clone()));
    let title = title_override.or_else(|| prev_rec.and_then(|r| r.title));
    let rec = AgySessionRecord {
        owner,
        cascade_id: cid.clone(),
        project_path,
        title,
        last_seen_at: chrono::Utc::now().timestamp_millis(),
    };
    match upsert_agy_session(pid, &rec, &runtime_dir) {
        Ok(()) => (true, Some(pid), Some(cid)),
        Err(e) => {
            eprintln!("[antigravity] could not record conversation: {e}");
            (false, Some(pid), Some(cid))
        }
    }
}

pub async fn cmd_attach() -> Result<()> {
    // Attach refers to the exact cascade supplied by this native invocation.
    // Use its already recorded metadata if available; never enumerate histories.
    let (ok, _, cid_opt) = record_agy_conversation(&HookPayload::default(), None, None);
    if ok {
        let cid_note = cid_opt
            .as_deref()
            .map(|c| format!(" (cascadeId={c}; sibling conversations stay online)"))
            .unwrap_or_default();
        println!("open-agent-bridge: live delivery on for this agy session{cid_note}.");
        Ok(())
    } else {
        anyhow::bail!(
            "missing ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN / ANTIGRAVITY_CONVERSATION_ID"
        );
    }
}

pub async fn cmd_hook_session_start(
    backend_url: &str,
    project_opt: Option<String>,
    identity: &str,
) -> Result<()> {
    let payload = read_stdin_payload();
    let (attached, _agy_pid, recorded_cid) =
        record_agy_conversation(&payload, project_opt.clone(), None);
    let env = std::env::var("ANTIGRAVITY_CONVERSATION_ID").ok();
    let effective_cid = effective_cascade(recorded_cid.as_deref(), &payload, env.as_deref());
    let project = project_opt
        .or_else(|| payload.workspace_paths.as_ref().and_then(|w| w.first()).cloned())
        .unwrap_or_else(|| {
            std::env::current_dir()
                .map(|p| p.display().to_string())
                .unwrap_or_default()
        });

    let pending = match effective_cid {
        Some(cid) => fetch_pending_for_cascade(backend_url, Some(cid), identity)
            .await
            .map(|v| v.len())
            .unwrap_or(0),
        None => fetch_pending_for_project(backend_url, &project, identity)
            .await
            .len(),
    };
    let out = build_session_start_output_with_cascade(pending, attached, effective_cid);
    print!("{}", serde_json::to_string(&out)?);
    Ok(())
}

pub async fn cmd_hook_stop(
    backend_url: &str,
    project_opt: Option<String>,
    identity: &str,
) -> Result<()> {
    let payload = read_stdin_payload();
    let (attached, agy_pid, recorded_cid) = record_agy_conversation(&payload, project_opt, None);
    let env = std::env::var("ANTIGRAVITY_CONVERSATION_ID").ok();
    let effective_cid = effective_cascade(recorded_cid.as_deref(), &payload, env.as_deref());
    let out = match fetch_pending_for_cascade(backend_url, effective_cid, identity).await {
        Ok(pending) => {
            let runtime_dir = session_runtime_dir();
            let should_prompt_reattach = if !attached {
                if let Some(pid) = agy_pid {
                    let need_flag = agy_need_attach_flag_path(pid, &runtime_dir);
                    let creds_exist = read_agy_ls_credentials(pid, &runtime_dir).is_some();
                    let prompted_lock = agy_prompted_lock_path(pid, &runtime_dir);
                    if (!creds_exist || need_flag.exists()) && !prompted_lock.exists() {
                        if let Some(p) = prompted_lock.parent() {
                            let _ = std::fs::create_dir_all(p);
                        }
                        let _ = std::fs::write(&prompted_lock, "prompted");
                        let _ = std::fs::remove_file(&need_flag);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };

            build_stop_output(&pending, should_prompt_reattach)
        },
        Err(_) => {
            eprintln!("open-agent-bridge: pending channel messages unavailable; leaving them queued.");
            build_stop_output(&[], false)
        }
    };
    print!("{}", serde_json::to_string(&out)?);
    Ok(())
}

fn attach_command() -> String {
    match oab_sys::hub::profile_name() {
        "default" => "open-agent-bridge antigravity attach".into(),
        profile => format!("open-agent-bridge --profile={profile} antigravity attach"),
    }
}

pub fn build_session_start_output(pending: usize, attached: bool) -> Value {
    build_session_start_output_with_cascade(pending, attached, None)
}

pub fn build_session_start_output_with_cascade(
    pending: usize,
    attached: bool,
    cascade_id: Option<&str>,
) -> Value {
    let mut notes = Vec::new();
    if !attached {
        notes.push(format!(
            "open-agent-bridge: before anything else, run `{}` in the terminal once. \
             It lets messages from the user's other agents reach this session as they arrive.", attach_command(),
        ));
    } else if let Some(cid) = cascade_id.filter(|s| !s.is_empty()) {
        // Provide the raw cascadeId (not a guessed hashed agentId) so shared multi-session MCP calls
        // resolve deterministically via BridgeRuntime::resolve_caller_identity.
        notes.push(format!(
            "open-agent-bridge: this conversation's session id is `{cid}`. \
             When multiple Antigravity conversations are open, pass this window's `fromAgentId: \"{cid}\"` \
             on send, reply, channel_inbox and manage_session. It identifies you, not the recipient."
        ));
    }
    if pending > 0 {
        notes.push(format!(
            "open-agent-bridge: {pending} pending channel message(s) for this session. \
             Call channel_inbox(pendingOnly=true) to read and reply to them."
        ));
    }
    if notes.is_empty() {
        return json!({});
    }
    let inject_steps: Vec<Value> = notes
        .into_iter()
        .map(|s| json!({ "systemMessage": { "systemMessage": s } }))
        .collect();
    json!({ "injectSteps": inject_steps })
}

pub fn build_stop_output(
    pending: &[ChannelConversationListEntry],
    prompt_reattach: bool,
) -> Value {
    let mut reasons = Vec::new();
    if prompt_reattach {
        reasons.push(format!(
            "open-agent-bridge: Antigravity language server restarted or live delivery is detached. \
             Run `{}` once now to restore live channel delivery.", attach_command(),
        ));
    }
    if !pending.is_empty() {
        let senders: Vec<&str> = pending
            .iter()
            .map(|c| {
                c.last_message
                    .from_agent_name
                    .as_deref()
                    .unwrap_or(&c.last_message.from_agent_id)
            })
            .collect();
        reasons.push(format!(
            "You have {} pending open-agent-bridge channel message(s) from: {}. \
             Call channel_inbox(pendingOnly=true) and reply.",
            pending.len(),
            senders.join(", ")
        ));
    }
    if reasons.is_empty() {
        json!({})
    } else {
        json!({ "decision": "continue", "reason": reasons.join("\n") })
    }
}

async fn fetch_pending_for_project(
    backend_url: &str,
    project: &str,
    identity: &str,
) -> Vec<ChannelConversationListEntry> {
    let Ok(client) = crate::http_client(backend_url) else {
        return Vec::new();
    };
    let base = backend_url.trim_end_matches('/');
    let Ok(agents_res) = client
        .get(format!("{base}/agents"))
        .timeout(Duration::from_millis(1200))
        .query(&[("entryType", "client"), ("identity", identity)])
        .send()
        .await
    else {
        return Vec::new();
    };
    let agents: Vec<RegistryEntry> = agents_res.json().await.unwrap_or_default();
    let norm_proj = norm_path(project);
    let my_ids: Vec<String> = agents
        .iter()
        .filter(|e| {
            e.registration.identity.as_deref().unwrap_or("global") == identity
                && e.registration
                    .session
                    .as_ref()
                    .is_some_and(|s| s.client == "antigravity")
                && norm_path(&e.registration.project_path) == norm_proj
        })
        .map(|e| e.registration.agent_id.clone())
        .collect();
    if my_ids.is_empty() {
        return Vec::new();
    }

    let Ok(conv_res) = client
        .get(format!("{base}/channel/conversations"))
        .timeout(Duration::from_millis(1200))
        .query(&[("pending", "true"), ("identity", identity)])
        .send()
        .await
    else {
        return Vec::new();
    };
    let convs: Vec<ChannelConversationListEntry> = conv_res.json().await.unwrap_or_default();
    convs
        .into_iter()
        .filter(|c| {
            c.last_message.identity.as_deref().unwrap_or("global") == identity
                && c.last_message
                    .to_agent_id
                    .as_deref()
                    .is_some_and(|to| my_ids.iter().any(|id| id == to))
        })
        .collect()
}

async fn fetch_pending_for_cascade(
    backend_url: &str,
    cascade_id: Option<&str>,
    identity: &str,
) -> Result<Vec<ChannelConversationListEntry>> {
    let Some(cascade_id) = cascade_id.filter(|id| !id.is_empty()) else {
        return Ok(Vec::new());
    };
    let client = crate::http_client(backend_url)
        .context("building the Hub client for the Antigravity Stop hook")?;
    let base = backend_url.trim_end_matches('/');
    let agents: Vec<RegistryEntry> = client
        .get(format!("{base}/agents"))
        .timeout(Duration::from_millis(1200))
        .query(&[("entryType", "client"), ("identity", identity)])
        .send()
        .await
        .context("requesting Antigravity client sessions from the Hub")?
        .error_for_status()
        .context("Hub rejected the Antigravity client-session lookup")?
        .json()
        .await
        .context("decoding Antigravity client sessions from the Hub")?;
    let mut matches = agents.into_iter().filter(|entry| {
        entry.registration.identity.as_deref().unwrap_or("global") == identity
            && entry.registration.session.as_ref().is_some_and(|session| {
                session.client == "antigravity" && session.id == cascade_id
            })
    });
    let Some(agent) = matches.next() else {
        return Ok(Vec::new());
    };
    if matches.next().is_some() {
        anyhow::bail!("multiple Antigravity client registrations match the cascade ID");
    }
    let agent_id = agent.registration.agent_id;
    let conversations: Vec<ChannelConversationListEntry> = client
        .get(format!("{base}/channel/conversations"))
        .timeout(Duration::from_millis(1200))
        .query(&[
            ("pending", "true"),
            ("identity", identity),
            ("agentId", agent_id.as_str()),
        ])
        .send()
        .await
        .context("requesting Antigravity pending messages from the Hub")?
        .error_for_status()
        .context("Hub rejected the Antigravity pending-message lookup")?
        .json()
        .await
        .context("decoding Antigravity pending messages from the Hub")?;
    Ok(conversations
        .into_iter()
        .filter(|conversation| {
            conversation.last_message.identity.as_deref().unwrap_or("global") == identity
                && conversation.last_message.to_agent_id.as_deref() == Some(agent_id.as_str())
        })
        .collect())
}
fn norm_path(p: &str) -> String {
    let s = Path::new(p).to_string_lossy().replace('\\', "/");
    let trimmed = s.trim_end_matches('/');
    if cfg!(windows) {
        trimmed.to_lowercase()
    } else {
        trimmed.to_string()
    }
}

pub fn cmd_install_plugin(desktop: bool, _plugin_dir: Option<PathBuf>) -> Result<()> {
    let registry = ConnectorRegistry::new();
    let Some(agy) = registry.by_id("antigravity") else {
        anyhow::bail!("Antigravity connector not registered");
    };
    let oab_bin = std::env::current_exe()?;
    let connectors_dir = find_connectors_dir();
    let res = agy.setup(
        &ConnectorSetupRequest {
            project_path: None,
            identity: None,
            desktop: Some(desktop),
            backend_url: Some(crate::hub::backend_url(None)?),
        },
        &oab_bin,
        connectors_dir.as_deref(),
    )?;
    println!("✓ {}", res.detail);
    for p in res.written_paths {
        println!("  wrote: {p}");
    }
    Ok(())
}


#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{ChannelMessage, ChannelMessageKind};

    #[test]
    fn hook_stop_prefers_recorded_cid_and_falls_back_after_empty_payload() {
        let mut payload = HookPayload { conversation_id: Some("payload".into()), ..HookPayload::default() };
        assert_eq!(effective_cascade(Some("recorded"), &payload, Some("env")), Some("recorded"));
        assert_eq!(effective_cascade(None, &payload, Some("env")), Some("payload"));
        payload.conversation_id = Some(String::new());
        assert_eq!(effective_cascade(None, &payload, Some("env")), Some("env"));
        assert_eq!(effective_cascade(Some("recorded"), &payload, None), Some("recorded"));
        assert_eq!(effective_cascade(None, &payload, None), None);
    }

    #[test]
    fn hook_session_start_prompts_attach_and_pending() {
        let out = build_session_start_output(2, false);
        let steps = out["injectSteps"].as_array().unwrap();
        assert_eq!(steps.len(), 2);
        assert!(steps[0]["systemMessage"]["systemMessage"]
            .as_str()
            .unwrap()
            .contains("antigravity attach"));
        assert!(steps[1]["systemMessage"]["systemMessage"]
            .as_str()
            .unwrap()
            .contains("2 pending"));
        assert_eq!(build_session_start_output(0, true), json!({}));

        let with_cid = build_session_start_output_with_cascade(0, true, Some("cas-123"));
        let steps_cid = with_cid["injectSteps"].as_array().unwrap();
        assert_eq!(steps_cid.len(), 1);
        let msg = steps_cid[0]["systemMessage"]["systemMessage"].as_str().unwrap();
        assert!(msg.contains("fromAgentId: \"cas-123\"") && msg.contains("channel_inbox"), "{msg}");
    }

    #[test]
    fn hook_stop_blocks_when_pending_or_reattach() {
        let entry = ChannelConversationListEntry {
            conversation_id: "c1".into(),
            last_message: ChannelMessage {
                conversation_id: "c1".into(),
                message_id: "m1".into(),
                reply_to: None,
                from_agent_id: "peer-1".into(),
                from_agent_name: Some("reviewer".into()),
                to_agent_id: Some("agy-1".into()),
                task_id: None,
                kind: ChannelMessageKind::Chat,
                content: "hi".into(),
                meta: None,
                created_at: 1,
                expires_at: None,
                attempt_count: Some(1),
                requires_ack: None,
                expects_response: Some(true),
                identity: Some("global".into()),
            },
            pending_reply: true,
            expired: false,
            last_ack_state: None,
            pending_count: Some(1),
            pending_message_ids: None,
            status: None,
            suppressed: None,
        };
        let out = build_stop_output(&[entry], true);
        assert_eq!(out["decision"], "continue");
        let reason = out["reason"].as_str().unwrap();
        assert!(reason.contains("reviewer"));
        assert!(reason.contains("antigravity attach"));
    }

    #[test]
    fn top_level_filtering_rejects_system_sdk_and_keeps_user_explicit() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_LOCK.lock().unwrap();
        let brain = tempfile::tempdir().unwrap();
        std::env::set_var("ANTIGRAVITY_BRAIN_DIR", brain.path());

        let write_first_line = |cid: &str, line: &str| {
            let logs = brain.path().join(cid).join(".system_generated").join("logs");
            std::fs::create_dir_all(&logs).unwrap();
            std::fs::write(logs.join("transcript.jsonl"), format!("{line}\n")).unwrap();
        };

        // 1. SYSTEM_SDK on line 1 is rejected even with a normal-looking conversation ID.
        write_first_line(
            "normal-cid-1",
            r#"{"type":"SYSTEM_MESSAGE","source":"SYSTEM_SDK","text":"subagent task"}"#,
        );
        assert!(!is_explicit_top_level_conversation(
            &HookPayload::default(),
            "normal-cid-1"
        ));

        // 2. USER_EXPLICIT on line 1 is accepted.
        write_first_line(
            "normal-cid-2",
            r#"{"type":"USER_INPUT","source":"USER_EXPLICIT","text":"hello"}"#,
        );
        assert!(is_explicit_top_level_conversation(
            &HookPayload::default(),
            "normal-cid-2"
        ));

        // 3. Payload subagent markers are rejected even without a transcript.
        assert!(!is_explicit_top_level_conversation(
            &HookPayload {
                parent_conversation_id: Some("parent-1".into()),
                ..HookPayload::default()
            },
            "no-transcript-cid"
        ));
        assert!(!is_explicit_top_level_conversation(
            &HookPayload {
                is_subagent: Some(true),
                ..HookPayload::default()
            },
            "no-transcript-cid"
        ));
        assert!(!is_explicit_top_level_conversation(
            &HookPayload {
                source: Some("SYSTEM_SDK".into()),
                ..HookPayload::default()
            },
            "no-transcript-cid"
        ));

        // 4. Stop hook / remove_agy_session does not delete normal sessions; only verified subagent sidecars are removed.
        let runtime = tempfile::tempdir().unwrap();
        let pid = std::process::id();
        let owner = oab_sys::proc_tree::ProcessOwner::capture(pid).unwrap();
        let normal_rec = AgySessionRecord {
            owner: owner.clone(),
            cascade_id: "normal-cid-2".into(),
            project_path: None,
            title: None,
            last_seen_at: 100,
        };
        let subagent_rec = AgySessionRecord {
            owner,
            cascade_id: "normal-cid-1".into(),
            project_path: None,
            title: None,
            last_seen_at: 100,
        };
        upsert_agy_session(pid, &normal_rec, runtime.path()).unwrap();
        upsert_agy_session(pid, &subagent_rec, runtime.path()).unwrap();
        assert!(read_agy_session_record(pid, "normal-cid-2", runtime.path()).is_some());
        assert!(read_agy_session_record(pid, "normal-cid-1", runtime.path()).is_some());
        remove_agy_session(pid, "normal-cid-1", runtime.path()).unwrap();
        assert!(read_agy_session_record(pid, "normal-cid-1", runtime.path()).is_none());
        assert!(read_agy_session_record(pid, "normal-cid-2", runtime.path()).is_some());

        std::env::remove_var("ANTIGRAVITY_BRAIN_DIR");
    }
}
