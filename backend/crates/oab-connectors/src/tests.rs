use crate::antigravity::AntigravityConnector;
use crate::claude::ClaudeConnector;
use crate::codex::CodexConnector;
use crate::grok::GrokConnector;
use crate::omp::OmpConnector;
use crate::opencode::OpenCodeConnector;
use crate::selector::{resolve_target, SelectionError};
use crate::{ConnectorRegistry, DeliveryEndpoint, HarnessConnector, PipeOutcomeKind, SystemSnapshot};
use futures_util::{SinkExt, StreamExt};
use oab_protocol::api::{BridgeState, ConnectorSetupRequest, DiscoveredSession, ProcessNode};
use oab_sys::proc_tree::ProcessSnapshot;
use serde_json::{json, Value};
use std::collections::HashSet;
use tokio::io::AsyncWriteExt;
#[cfg(windows)]
use tokio::io::{AsyncBufReadExt, BufReader};
#[cfg(windows)]
use uuid::Uuid;

#[cfg(windows)]
#[tokio::test]
async fn claude_opencode_pipe_delivery_works() {
    use tokio::net::windows::named_pipe::ServerOptions;

    let claude_pipe = format!(r"\\.\pipe\oab-conn-claude-{}", Uuid::new_v4());
    let server = ServerOptions::new().first_pipe_instance(true).create(&claude_pipe).unwrap();
    let srv_task = tokio::spawn(async move {
        server.connect().await.unwrap();
        let mut lines = BufReader::new(server).lines();
        let l1: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        let l2: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(l1["type"], "auth");
        assert_eq!(l2["message"]["content"], "hello claude");
    });
    let res = ClaudeConnector
        .deliver_turn(&DeliveryEndpoint::ClaudePipe { owner: oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap(), pipe: claude_pipe, token: Some("t1".into()) }, "m1", "hello claude")
        .await;
    assert!(res.ok);
    srv_task.await.unwrap();

    {
        let pipe_prefix = "oab-conn-oc-";
        let pipe = format!(r"\\.\pipe\{pipe_prefix}{}", Uuid::new_v4());
        let srv = ServerOptions::new().first_pipe_instance(true).create(&pipe).unwrap();
        let t = tokio::spawn(async move {
            srv.connect().await.unwrap();
            let (r, mut w) = tokio::io::split(srv);
            let mut lines = BufReader::new(r).lines();
            let req: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(req["type"], "user");
            assert_eq!(req["sessionId"], "s-1");
            let reply = json!({"type":"ack","id":"m2","sessionId":"s-1","ok":true});
            w.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            w.flush().await.unwrap();
        });
        let ep = DeliveryEndpoint::HostInboxPipe { owner: oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap(), pipe, session_id: "s-1".into() };
        let r = OpenCodeConnector.deliver_turn(&ep, "m2", "hi").await;
        assert!(r.ok);
        t.await.unwrap();
    }
}

#[tokio::test]
async fn antigravity_codex_and_grok_delivery_work() {
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        for i in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            assert!(req.contains("x-codeium-csrf-token: csrf-x"));
            let body = if i == 0 {
                json!({ "trajectory": { "steps": [{ "userInput": { "userConfig": { "model": "g" } } }] } }).to_string()
            } else {
                "{}".to_string()
            };
            let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });
    let res = AntigravityConnector
        .deliver_turn(&DeliveryEndpoint::AntigravityLs { owner: oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap(), url: format!("http://{addr}"), csrf: "csrf-x".into(), cascade_id: "c1".into() }, "m3", "hi agy")
        .await;
    assert!(res.ok);
    srv.await.unwrap();

    let ws_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_l.local_addr().unwrap();
    let ws_srv = tokio::spawn(async move {
        let (stream, _) = ws_l.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut phase = 0;
        while let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let method = v["method"].as_str().unwrap();
            assert_eq!(method, ["initialize", "initialized", "thread/read", "turn/start"][phase]);
            phase += 1;
            if method == "initialized" {
                assert_eq!(v, json!({"method":"initialized"}));
                continue;
            }
            let id = v["id"].as_u64().unwrap();
            let reply = match method {
                "initialize" => json!({ "id": id, "result": {} }),
                "thread/read" => json!({ "id": id, "result": { "thread": { "id": "t1", "status": { "type": "idle" } } } }),
                _ => json!({ "id": id, "result": {
                    "turn": { "id": "1", "status": "inProgress", "items": [], "error": null }
                } }),
            };
            ws.send(tokio_tungstenite::tungstenite::Message::Text(reply.to_string().into())).await.unwrap();
            if method == "turn/start" { break; }
        }
    });
    let res_cdx = CodexConnector
        .deliver_turn(&DeliveryEndpoint::CodexWs { owner: oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap(), ws_url: format!("ws://{ws_addr}"), thread_id: "t1".into() }, "m4", "hi codex")
        .await;
    assert!(res_cdx.ok && res_cdx.kind == PipeOutcomeKind::Accepted);
    ws_srv.await.unwrap();

    let script = "const rl = require('readline').createInterface({ input: process.stdin }); rl.on('line', l => { const m = JSON.parse(l); if (m.id) process.stdout.write(JSON.stringify({ jsonrpc:'2.0', id:m.id, result:{} })+'\\n'); });";
    let res_grk = GrokConnector
        .deliver_turn(&DeliveryEndpoint::GrokLeader { owner: oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap(), session_id: "g1".into(), command: Some("node".into()), args: Some(vec!["-e".into(), script.into()]) }, "m5", "hi grok")
        .await;
    assert!(res_grk.ok && res_grk.kind == PipeOutcomeKind::Accepted);
}

#[tokio::test]
async fn recycled_pid_sidecars_and_selector_and_project_setup_work() {
    let dir = tempfile::tempdir().unwrap();
    let run_dir = dir.path().join("run");
    std::fs::create_dir_all(&run_dir).unwrap();
    std::fs::write(run_dir.join("omp-session-14792.json"), r#"{"version":1,"client":"omp","sessionId":"old"}"#).unwrap();
    std::fs::write(run_dir.join("agy-2312.json"), r#"{"url":"http://127.0.0.1:1","csrf":"x","cascadeId":"old"}"#).unwrap();

    let snap = SystemSnapshot {
        proc_snap: ProcessSnapshot::from_nodes(vec![
            ProcessNode { pid: 14792, ppid: 1, exe_name: "TabTip.exe".into() },
            ProcessNode { pid: 2312, ppid: 1, exe_name: "chrome.exe".into() },
        ]),
        pipes: HashSet::new(),
        live_agents: Vec::new(),
        identity: "global".into(),
        runtime_dir: run_dir.clone(),
        state_dir: dir.path().join("state"),
        claude_config_dir: dir.path().join("claude"),
        grok_home_dir: dir.path().join("grok"),
    };
    let reg = ConnectorRegistry::new();
    assert!(reg.discover_all(&snap).await.is_empty());
    assert_eq!(reg.gc_all(&snap).len(), 1);
    assert!(run_dir.join("omp-session-14792.json").exists(), "V4 must not mutate old OMP state");

    // Project-scoped setup test (isolated to tempdir)
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    let req = ConnectorSetupRequest {
        project_path: Some(proj.display().to_string()),
        identity: Some("dev".into()),
        desktop: Some(false),
        backend_url: None,
    };
    let out = ClaudeConnector.setup(&req, std::path::Path::new("oab.exe"), None).unwrap();
    assert!(out.ok && proj.join(".mcp.json").exists());

    // Selector test
    let s1 = DiscoveredSession {
        lifecycle: None,
        short_id: "9018d2ad".into(),
        agent_id: Some("client-claude-9018d2ad".into()),
        harness: "claude".into(),
        harness_display: "Claude".into(),
        native_session_id: Some("s1".into()),
        name: Some("rev".into()),
        remarks: None,
        identity: "global".into(),
        project_path: "C:\\p1".into(),
        project_name: "p1".into(),
        pid: Some(100),
        host_pid: Some(100),
        process_chain: vec![ProcessNode { pid: 999, ppid: 1, exe_name: "ide.exe".into() }],
        bridge_state: BridgeState::Online,
        healable: false,
        heal_reason: None,
        endpoint_hint: None,
        sidecar_path: None,
        ws_connected: true,
        healthy: true,
        peer_id: None,
        peer_display_name: None,
    };
    let list = vec![s1];
    assert!(matches!(resolve_target("nope", &list), Err(SelectionError::NotFound { .. })));
}

/// RC-1 (OPUS-05): only the full agentId or the full native session id addresses a session.
#[test]
fn rc1_selector_resolves_only_exact_ids() {
    let s = DiscoveredSession {
        lifecycle: None,
        short_id: "9018d2ad".into(),
        agent_id: Some("client-claude-9018d2ad".into()),
        harness: "claude".into(),
        harness_display: "Claude".into(),
        native_session_id: Some("abcd1234-0000-4000-8000-000000000001".into()),
        name: Some("reviewer".into()),
        remarks: None,
        identity: "global".into(),
        project_path: "C:\\work\\open-agent-bridge".into(),
        project_name: "open-agent-bridge".into(),
        pid: Some(100),
        host_pid: Some(100),
        process_chain: vec![ProcessNode { pid: 999, ppid: 1, exe_name: "herdr.exe".into() }],
        bridge_state: BridgeState::DroppedRecoverable,
        healable: true,
        heal_reason: None,
        endpoint_hint: None,
        sidecar_path: None,
        ws_connected: false,
        healthy: false,
        peer_id: None,
        peer_display_name: None,
    };
    let list = vec![s];
    for exact in ["client-claude-9018d2ad", "abcd1234-0000-4000-8000-000000000001"] {
        assert_eq!(resolve_target(exact, &list).unwrap().short_id, "9018d2ad", "{exact}");
    }
    for guess in [
        "100", "999", "pid:100", "9018", "#9018d2ad", "d2ad", "abcd", "reviewer", "claude", "cc",
        "open-agent", "claude:open", "bridge", "work", "",
    ] {
        assert!(
            matches!(resolve_target(guess, &list), Err(SelectionError::NotFound { .. })),
            "guessed selector {guess:?} must not resolve"
        );
    }
}

/// A PID (even one with a legacy endpoint) never creates an OMP route.
#[tokio::test]
async fn omp_never_mounts_a_surrogate_from_a_process_or_legacy_endpoint() {
    let short = "unused-legacy-omp".to_string();
    let pid = std::process::id();
    let dir = tempfile::tempdir().unwrap();
    let snap = SystemSnapshot {
        proc_snap: ProcessSnapshot::from_nodes(vec![ProcessNode { pid, ppid: 1, exe_name: "omp.exe".into() }]),
        pipes: HashSet::from([short.to_lowercase()]),
        live_agents: Vec::new(),
        identity: "global".into(),
        runtime_dir: dir.path().join("run"),
        state_dir: dir.path().join("state"),
        claude_config_dir: dir.path().join("claude"),
        grok_home_dir: dir.path().join("grok"),
    };
    let target = DiscoveredSession {
        lifecycle: None,
        short_id: "omp00001".into(),
        agent_id: None,
        harness: "omp".into(),
        harness_display: "OMP".into(),
        native_session_id: None,
        name: None,
        remarks: None,
        identity: "global".into(),
        project_path: "C:\\regress\\proj".into(),
        project_name: "proj".into(),
        pid: Some(pid),
        host_pid: Some(pid),
        process_chain: Vec::new(),
        bridge_state: BridgeState::DroppedRecoverable,
        healable: true,
        heal_reason: None,
        endpoint_hint: Some("unused-legacy-omp".into()),
        sidecar_path: None,
        ws_connected: false,
        healthy: false,
        peer_id: None,
        peer_display_name: None,
    };
    let plan = OmpConnector.heal(&target, &snap).await;
    assert!(matches!(plan, crate::HealPlan::Failed { .. }));
    assert!(OmpConnector.discover_local(&snap).await.is_empty());
    let ep = DeliveryEndpoint::HostInboxPipe {
        owner: oab_sys::proc_tree::ProcessOwner::capture(pid).unwrap(),
        pipe: "unused-legacy-omp".into(),
        session_id: "old".into(),
    };
    let res = OmpConnector.deliver_turn(&ep, "m2", "hi").await;
    assert!(!res.ok && res.kind == PipeOutcomeKind::PreNative);
}

// ---------------------------------------------------------------- RC-8 (tempdir only)

fn project_req(proj: &std::path::Path, identity: &str) -> ConnectorSetupRequest {
    ConnectorSetupRequest {
        project_path: Some(proj.display().to_string()),
        identity: Some(identity.into()),
        desktop: Some(false),
        backend_url: None,
    }
}

#[test]
fn rc8_desktop_install_preserves_configuration_and_installed_hooks_on_error() {
    let root = tempfile::tempdir().unwrap();
    let cfg = root.path().join("gemini-config");
    let src = root.path().join("package");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::write(src.join("plugin.json"), "{}").unwrap();
    let config = cfg.join("config.json");
    std::fs::write(&config, r#"{"plugins":{"peer":{"enabled":true},"oab":{"label":"keep"}},"theme":"dark"}"#).unwrap();
    let target = cfg.join("plugins/oab");
    let bin = root.path().join("installed tools/oab.exe");
    for identity in ["desk-a", "desk-b"] {
        crate::antigravity::install_desktop(&cfg, &src, &bin, identity).unwrap();
        let load = |p| serde_json::from_slice::<Value>(&std::fs::read(p).unwrap()).unwrap();
        assert_eq!(load(config.clone()), json!({"plugins":{"peer":{"enabled":true},"oab":{"enabled":true,"label":"keep"}},"theme":"dark"}));
        assert_eq!(load(target.join("mcp_config.json"))["mcpServers"]["open-agent-bridge"]["args"], json!(["mcp","start","--identity",identity]));
        let hooks = load(target.join("hooks.json"));
        for (event, sub) in [("SessionStart", "hook-session-start"), ("Stop", "hook-stop")] {
            assert_eq!(hooks["open-agent-bridge"][event][0]["command"], format!("\"{}\" antigravity {sub} --identity {identity}", bin.display()));
        }
    }
    let hooks = target.join("hooks.json");
    let installed = std::fs::read(&hooks).unwrap();
    std::fs::write(&config, "invalid json").unwrap();
    assert!(crate::antigravity::install_desktop(&cfg, &src, &bin, "desk-c").is_err());
    assert_eq!(std::fs::read(hooks).unwrap(), installed);
    assert_eq!(std::fs::read_to_string(config).unwrap(), "invalid json");
}

/// RC-8 (AST-04): Antigravity project setup merges into `.gemini/mcp_config.json`,
/// keeping other servers and keys, and refuses to overwrite a file it cannot parse.
#[test]
fn rc8_antigravity_project_setup_keeps_other_servers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join(".gemini").join("mcp_config.json");
    std::fs::create_dir_all(cfg.parent().unwrap()).unwrap();
    std::fs::write(
        &cfg,
        r#"{"mcpServers":{"peer":{"command":"peer.exe","args":["x"]}},"theme":"dark"}"#,
    )
    .unwrap();
    let bin = std::path::Path::new("C:/oab/oab.exe");
    AntigravityConnector.setup(&project_req(dir.path(), "team-a"), bin, None).unwrap();
    AntigravityConnector.setup(&project_req(dir.path(), "team-b"), bin, None).unwrap();
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&cfg).unwrap()).unwrap();
    assert_eq!(v["mcpServers"]["peer"]["command"], "peer.exe", "peer server lost: {v}");
    assert_eq!(v["theme"], "dark", "other key lost: {v}");
    assert_eq!(v["mcpServers"]["open-agent-bridge"]["args"], json!(["mcp", "start", "--identity", "team-b"]));

    std::fs::write(&cfg, "{ not json").unwrap();
    assert!(AntigravityConnector.setup(&project_req(dir.path(), "team-a"), bin, None).is_err());
    assert_eq!(std::fs::read_to_string(&cfg).unwrap(), "{ not json");
}

/// RC-8: Claude and OMP project setup refuse to replace an unparsable config.
#[test]
fn rc8_json_setup_refuses_to_replace_unparsable_config() {
    let dir = tempfile::tempdir().unwrap();
    let bin = std::path::Path::new("C:/oab/oab.exe");
    let mcp = dir.path().join(".mcp.json");
    std::fs::write(&mcp, "{\"mcpServers\": [1, 2").unwrap();
    assert!(ClaudeConnector.setup(&project_req(dir.path(), "dev"), bin, None).is_err());
    assert_eq!(std::fs::read_to_string(&mcp).unwrap(), "{\"mcpServers\": [1, 2");

    let cdir = dir.path().join("connectors");
    std::fs::create_dir_all(cdir.join("omp")).unwrap();
    std::fs::write(cdir.join("omp").join("agent-bridge.ts"), "// ext").unwrap();
    let omp_cfg = dir.path().join(".omp").join("mcp.json");
    std::fs::create_dir_all(omp_cfg.parent().unwrap()).unwrap();
    std::fs::write(&omp_cfg, "[]").unwrap();
    assert!(OmpConnector.setup(&project_req(dir.path(), "dev"), bin, Some(&cdir)).is_err());
    assert_eq!(std::fs::read_to_string(&omp_cfg).unwrap(), "[]");
}

/// RC-8 (AST-09): re-running Codex setup updates the identity in place and keeps the rest.
#[test]
fn rc8_codex_setup_updates_identity_and_keeps_config() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join(".codex").join("config.toml");
    std::fs::create_dir_all(cfg.parent().unwrap()).unwrap();
    std::fs::write(&cfg, "model = \"gpt\"\n\n[mcp_servers.peer]\ncommand = \"peer\"\n").unwrap();
    let bin = std::path::Path::new("C:/oab/oab.exe");
    CodexConnector.setup(&project_req(dir.path(), "team-a"), bin, None).unwrap();
    CodexConnector.setup(&project_req(dir.path(), "team-b"), bin, None).unwrap();
    let text = std::fs::read_to_string(&cfg).unwrap();
    assert_eq!(text.matches("[mcp_servers.open-agent-bridge]").count(), 1, "{text}");
    assert!(text.contains("\"team-b\""), "identity not updated: {text}");
    assert!(!text.contains("\"team-a\""), "old identity left: {text}");
    assert!(text.contains("model = \"gpt\"") && text.contains("[mcp_servers.peer]"), "{text}");

    std::fs::write(&cfg, "model = [unclosed\n").unwrap();
    assert!(CodexConnector.setup(&project_req(dir.path(), "team-a"), bin, None).is_err());
    assert_eq!(std::fs::read_to_string(&cfg).unwrap(), "model = [unclosed\n");
}

/// RC-8 (AST-09, TASK clues 1/2): Grok setup turns the leader on inside the existing
/// `[cli]` table (no duplicate table, `use_leader = false` becomes true) and registers the
/// bridge MCP server.
#[test]
fn rc8_grok_setup_enables_leader_in_place_and_registers_mcp() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join(".grok").join("config.toml");
    std::fs::create_dir_all(cfg.parent().unwrap()).unwrap();
    std::fs::write(&cfg, "[cli]\ntheme = \"dark\"\nuse_leader = false\n\n[models]\ndefault = \"x\"\n").unwrap();
    let bin = std::path::Path::new("C:/oab/oab.exe");
    GrokConnector.setup(&project_req(dir.path(), "team-g"), bin, None).unwrap();
    let text = std::fs::read_to_string(&cfg).unwrap();
    assert_eq!(text.matches("[cli]").count(), 1, "{text}");
    assert!(text.contains("use_leader = true") && !text.contains("use_leader = false"), "{text}");
    assert!(text.contains("theme = \"dark\"") && text.contains("[models]"), "{text}");
    assert!(text.contains("[mcp_servers.open-agent-bridge]"), "MCP not registered: {text}");
    assert!(text.contains("\"team-g\""), "{text}");
}

/// RC-8 (AST-07): an identity that would need quoting in a hook command line is refused.
#[test]
fn rc8_identity_spliced_into_hooks_is_a_plain_token() {
    use crate::config_edit::check_identity;
    for ok in ["global", "audit-v2_20261206", "team.b:1"] {
        assert!(check_identity(ok).is_ok(), "{ok}");
    }
    for bad in ["", "a b", "x\" & calc", "x;rm", "t$(id)", "ü"] {
        assert!(check_identity(bad).is_err(), "{bad:?} accepted");
    }
}

#[test]
fn rc10_sidecar_requires_current_process_generation() {
    use crate::antigravity::{agy_conversation_path, read_agy_conversation, write_agy_conversation, AgyConversation};
    let dir = tempfile::tempdir().unwrap();
    let pid = std::process::id();
    let mut record = AgyConversation {
        owner: oab_sys::proc_tree::ProcessOwner::capture(pid).unwrap(),
        url: "http://127.0.0.1:1".into(),
        csrf: "fixture".into(),
        cascade_id: "fixture-session".into(),
        project_path: None,
        title: None,
        last_seen_at: 0,
    };
    write_agy_conversation(pid, &record, dir.path()).unwrap();
    assert_eq!(read_agy_conversation(pid, dir.path()).unwrap().cascade_id, "fixture-session");
    let file = agy_conversation_path(pid, dir.path());
    #[cfg(windows)] {
        let acl = std::process::Command::new("icacls.exe").arg(&file).output().unwrap();
        assert!(acl.status.success());
        let text = String::from_utf8_lossy(&acl.stdout);
        assert!(text.contains("(F)") && !text.contains("(I)"), "{text}");
    }
    #[cfg(unix)] {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    record.owner.proc_start.push('x');
    write_agy_conversation(pid, &record, dir.path()).unwrap();
    assert!(read_agy_conversation(pid, dir.path()).is_none());
}

#[test]
fn r4_ast_10_setup_persists_explicit_backend_url_and_identity() {
    let root = tempfile::tempdir().unwrap();
    let proj = root.path().join("proj");
    let cdir = root.path().join("connectors");
    std::fs::create_dir_all(cdir.join("omp")).unwrap();
    std::fs::create_dir_all(cdir.join("opencode")).unwrap();
    std::fs::write(cdir.join("omp/agent-bridge.ts"), "// omp ext\n").unwrap();
    std::fs::write(
        cdir.join("opencode/agent-bridge.ts"),
        "const MCP_ENTRY = {\n  type: \"local\",\n  command: [\"oab\", \"mcp\", \"start\"],\n};\n",
    )
    .unwrap();
    std::fs::create_dir_all(&proj).unwrap();

    let bin = std::path::Path::new("C:/oab/oab.exe");
    let custom_url = "http://127.0.0.1:4997";
    let req = ConnectorSetupRequest {
        project_path: Some(proj.display().to_string()),
        identity: Some("team-r4".into()),
        desktop: Some(false),
        backend_url: Some(custom_url.into()),
    };
    OmpConnector.setup(&req, bin, Some(&cdir)).unwrap();
    ClaudeConnector.setup(&req, bin, Some(&cdir)).unwrap();
    CodexConnector.setup(&req, bin, Some(&cdir)).unwrap();
    GrokConnector.setup(&req, bin, Some(&cdir)).unwrap();
    AntigravityConnector.setup(&req, bin, Some(&cdir)).unwrap();
    OpenCodeConnector.setup(&req, bin, Some(&cdir)).unwrap();

    let omp_mcp: Value = serde_json::from_str(&std::fs::read_to_string(proj.join(".omp/mcp.json")).unwrap()).unwrap();
    let entry = &omp_mcp["mcpServers"]["open-agent-bridge"];
    assert_eq!(entry["url"], format!("{custom_url}/mcp"));
    assert_eq!(entry["headers"]["X-OAB-Identity"], "team-r4");
    assert!(entry.get("command").is_none());
    let claude_mcp: Value = serde_json::from_str(&std::fs::read_to_string(proj.join(".mcp.json")).unwrap()).unwrap();
    assert_eq!(
        claude_mcp["mcpServers"]["open-agent-bridge"]["args"],
        json!(["mcp", "start", "--identity", "team-r4", "--backend-url", custom_url])
    );
    let codex_toml = std::fs::read_to_string(proj.join(".codex/config.toml")).unwrap();
    assert!(codex_toml.contains("\"--backend-url\"") && codex_toml.contains(custom_url), "{codex_toml}");
    let opencode_ts = std::fs::read_to_string(proj.join(".opencode/plugins/open-agent-bridge.ts")).unwrap();
    assert!(opencode_ts.contains("team-r4") && opencode_ts.contains(custom_url), "{opencode_ts}");
}

#[test]
fn omp_setup_disables_the_native_duplicate_and_preserves_other_config() {
    let root = tempfile::tempdir().unwrap();
    let cdir = root.path().join("connectors");
    let proj = root.path().join("project");
    let bin = root.path().join("oab.exe");
    let conf = proj.join(".omp/mcp.json");
    std::fs::create_dir_all(cdir.join("omp")).unwrap();
    std::fs::create_dir_all(proj.join(".omp")).unwrap();
    std::fs::write(cdir.join("omp/agent-bridge.ts"), "// OMP extension fixture\n").unwrap();
    let unrelated = json!({"command":"other-tool","enabled":true,"args":["keep"]});
    let old = json!({
        "enabledServers": ["other"],
        "disabledServers": ["unavailable"],
        "mcpServers": {
            "open-agent-bridge": {"command": bin, "args":["mcp","start","--identity","team-a"],"disabled":true},
            "other": unrelated
        }
    });
    std::fs::write(&conf, serde_json::to_vec(&old).unwrap()).unwrap();
    let req = project_req(&proj, "team-a");
    OmpConnector.setup(&req, &bin, Some(&cdir)).unwrap();
    let written = std::fs::read(&conf).unwrap();
    let got: Value = serde_json::from_slice(&written).unwrap();
    let entry = &got["mcpServers"]["open-agent-bridge"];
    assert_eq!(entry["enabled"], json!(false));
    assert_eq!(entry["disabled"], json!(true));
    assert_eq!(entry["type"], "http");
    assert_eq!(entry["url"], "http://127.0.0.1:4999/mcp");
    assert_eq!(entry["headers"]["X-OAB-Identity"], "team-a");
    assert_eq!(entry["headers"]["X-OAB-Profile"], "default");
    for field in ["command", "args", "env"] {
        assert!(entry.get(field).is_none(), "unexpected {field}: {entry}");
    }
    assert_eq!(got["enabledServers"], old["enabledServers"]);
    assert_eq!(got["disabledServers"], old["disabledServers"]);
    assert_eq!(got["mcpServers"]["other"], old["mcpServers"]["other"]);
    OmpConnector.setup(&req, &bin, Some(&cdir)).unwrap();
    assert_eq!(std::fs::read(&conf).unwrap(), written);
    let runtime_identity = ConnectorSetupRequest { identity: None, ..req };
    OmpConnector.setup(&runtime_identity, &bin, Some(&cdir)).unwrap();
    let updated: Value = serde_json::from_slice(&std::fs::read(&conf).unwrap()).unwrap();
    assert!(updated["mcpServers"]["open-agent-bridge"]["headers"].get("X-OAB-Identity").is_none());
}

#[test]
fn r4_r3_06_omp_setup_preserves_extension_bytes_when_mcp_json_is_corrupt() {
    let root = tempfile::tempdir().unwrap();
    let cdir = root.path().join("connectors");
    std::fs::create_dir_all(cdir.join("omp")).unwrap();
    std::fs::write(cdir.join("omp/agent-bridge.ts"), "// NEW EXTENSION V2\n").unwrap();
    let bin = std::path::Path::new("C:/oab/oab.exe");

    // Case 1: Existing installation with corrupt mcp.json keeps old extension & mcp.json bytes
    let existing = root.path().join("existing-proj");
    std::fs::create_dir_all(existing.join(".omp/extensions")).unwrap();
    let ext_file = existing.join(".omp/extensions/open-agent-bridge.ts");
    let mcp_file = existing.join(".omp/mcp.json");
    std::fs::write(&ext_file, "// OLD EXTENSION V1\n").unwrap();
    std::fs::write(&mcp_file, "{corrupt json").unwrap();
    let req = project_req(&existing, "team-a");
    assert!(OmpConnector.setup(&req, bin, Some(&cdir)).is_err());
    assert_eq!(std::fs::read_to_string(&ext_file).unwrap(), "// OLD EXTENSION V1\n");
    assert_eq!(std::fs::read_to_string(&mcp_file).unwrap(), "{corrupt json");

    // Case 2: First-time installation with corrupt mcp.json leaves no extension file
    let fresh = root.path().join("fresh-proj");
    std::fs::create_dir_all(fresh.join(".omp")).unwrap();
    std::fs::write(fresh.join(".omp/mcp.json"), "{corrupt json").unwrap();
    let req2 = project_req(&fresh, "team-a");
    assert!(OmpConnector.setup(&req2, bin, Some(&cdir)).is_err());
    assert!(!fresh.join(".omp/extensions/open-agent-bridge.ts").exists());
}

#[test]
fn antigravity_multi_cascade_coexistence_and_gc() {
    use crate::antigravity::{
        agy_ls_credentials_path, agy_session_record_path, read_all_agy_conversations,
        upsert_agy_session, write_agy_ls_credentials, AgyLsCredentials, AgySessionRecord,
    };
    let dir = tempfile::tempdir().unwrap();
    let live_pid = std::process::id();
    let live_owner = oab_sys::proc_tree::ProcessOwner::capture(live_pid).unwrap();

    write_agy_ls_credentials(
        live_pid,
        &AgyLsCredentials {
            owner: live_owner.clone(),
            url: "http://127.0.0.1:41234".into(),
            csrf: "csrf-shared".into(),
        },
        dir.path(),
    )
    .unwrap();

    upsert_agy_session(
        live_pid,
        &AgySessionRecord {
            owner: live_owner.clone(),
            cascade_id: "cascade-a".into(),
            project_path: Some("C:\\work\\proj-a".into()),
            title: Some("Task A".into()),
            last_seen_at: 100,
        },
        dir.path(),
    )
    .unwrap();
    upsert_agy_session(
        live_pid,
        &AgySessionRecord {
            owner: live_owner.clone(),
            cascade_id: "cascade-b".into(),
            project_path: Some("C:\\work\\proj-b".into()),
            title: Some("Task B".into()),
            last_seen_at: 200,
        },
        dir.path(),
    )
    .unwrap();

    let all = read_all_agy_conversations(live_pid, dir.path());
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!(all[0].cascade_id, "cascade-b");
    assert_eq!(all[0].title.as_deref(), Some("Task B"));
    assert_eq!(all[1].cascade_id, "cascade-a");
    assert_eq!(all[1].csrf, "csrf-shared");

    // Dead PID split sidecars must be cleaned by gc_stale while live ones stay untouched
    let dead_pid = 999_991u32;
    let dead_ls = agy_ls_credentials_path(dead_pid, dir.path());
    let dead_sess = agy_session_record_path(dead_pid, "cascade-dead", dir.path());
    std::fs::write(&dead_ls, "{}").unwrap();
    std::fs::write(&dead_sess, "{}").unwrap();

    let snap = SystemSnapshot {
        runtime_dir: dir.path().to_path_buf(),
        state_dir: dir.path().to_path_buf(),
        claude_config_dir: dir.path().to_path_buf(),
        grok_home_dir: dir.path().to_path_buf(),
        identity: "global".into(),
        proc_snap: oab_sys::proc_tree::ProcessSnapshot::default(),
        pipes: std::collections::HashSet::new(),
        live_agents: Vec::new(),
    };
    let removed = AntigravityConnector.gc_stale(&snap);
    assert!(removed.iter().any(|p| p.contains("agy-ls-999991.json")), "{removed:?}");
    assert!(removed.iter().any(|p| p.contains("agy-session-999991-")), "{removed:?}");
    assert!(agy_ls_credentials_path(live_pid, dir.path()).exists());
    assert!(agy_session_record_path(live_pid, "cascade-a", dir.path()).exists());
    assert!(agy_session_record_path(live_pid, "cascade-b", dir.path()).exists());
}

#[cfg(windows)]
#[tokio::test]
async fn opencode_v2_multi_session_ping_and_discover() {
    use oab_protocol::api::BridgeState;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::windows::named_pipe::ServerOptions;

    let pid = std::process::id();
    let short_pipe = format!("open-agent-bridge-inbox-{pid}-testocv2");
    let full_pipe = format!(r"\\.\pipe\{short_pipe}");
    let server = ServerOptions::new()
        .first_pipe_instance(true)
        .create(&full_pipe)
        .unwrap();

    tokio::spawn(async move {
        if server.connect().await.is_ok() {
            let (reader, mut writer) = tokio::io::split(server);
            let mut lines = BufReader::new(reader).lines();
            if let Ok(Some(_)) = lines.next_line().await {
                let pong = json!({
                    "type": "pong",
                    "sessionId": "ses-2",
                    "name": "Tab Two",
                    "projectPath": "C:\\proj\\demo",
                    "sessions": [
                        { "sessionId": "ses-2", "name": "Tab Two" },
                        { "sessionId": "ses-1", "name": "Tab One" }
                    ]
                });
                let _ = writer.write_all(format!("{pong}\n").as_bytes()).await;
                let _ = writer.flush().await;
            }
        }
    });

    let owner = oab_sys::proc_tree::ProcessOwner::capture(pid).unwrap();
    let reply = oab_sys::pipe_io::ping_host_inbox(
        &full_pipe,
        &owner,
        std::time::Duration::from_secs(2),
    )
    .await
    .expect("pong parsed");
    assert_eq!(reply.session_id.as_deref(), Some("ses-2"));
    assert_eq!(reply.sessions.len(), 2);

    // Prepare a second ping response for discover_local
    let full_pipe2 = crate::opencode::opencode_inbox_pipe(pid, Some(r"C:\proj\demo"));
    let short_pipe2 = full_pipe2.strip_prefix(r"\\.\pipe\").unwrap().to_owned();
    let server2 = ServerOptions::new()
        .first_pipe_instance(true)
        .create(&full_pipe2)
        .unwrap();
    tokio::spawn(async move {
        server2.connect().await.unwrap();
        let (reader, mut writer) = tokio::io::split(server2);
        let mut lines = BufReader::new(reader).lines();
        let _ = lines.next_line().await;
        let pong = json!({
            "type": "pong",
            "sessionId": "ses-2",
            "name": "Tab Two",
            "projectPath": "C:\\proj\\demo",
            "sessions": [
                { "sessionId": "ses-2", "name": "Tab Two" },
                { "sessionId": "ses-1", "name": "Tab One" }
            ]
        });
        let _ = writer.write_all(format!("{pong}\n").as_bytes()).await;
        let _ = writer.flush().await;
    });

    let mut pipes = std::collections::HashSet::new();
    pipes.insert(short_pipe2);
    let tmp = tempfile::tempdir().unwrap();
    let snap = SystemSnapshot {
        runtime_dir: tmp.path().to_path_buf(),
        state_dir: tmp.path().to_path_buf(),
        claude_config_dir: tmp.path().to_path_buf(),
        grok_home_dir: tmp.path().to_path_buf(),
        identity: "global".into(),
        proc_snap: oab_sys::proc_tree::ProcessSnapshot::capture(),
        pipes,
        live_agents: Vec::new(),
    };
    let found = OpenCodeConnector.discover_local(&snap).await;
    assert_eq!(found.len(), 2, "{found:?}");
    assert_eq!(found[0].native_session_id.as_deref(), Some("ses-2"));
    assert_eq!(found[1].native_session_id.as_deref(), Some("ses-1"));
    assert_eq!(found[0].bridge_state, BridgeState::DroppedRecoverable);
    assert_eq!(found[1].bridge_state, BridgeState::DroppedRecoverable);
}
