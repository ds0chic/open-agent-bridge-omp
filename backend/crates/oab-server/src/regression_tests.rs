//! Round-2 regression tests for the audit-v2-20261206 findings (FINAL_REPORT RC-1…RC-11).
//! Every test runs against an isolated in-process server with a temporary SQLite store and
//! never calls discovery, heal or gc on the host machine.

mod batch2;
mod lifecycle;
mod v4;

use crate::router;
use crate::state::AppState;
use futures_util::{SinkExt, StreamExt};
use oab_store::BridgeStore;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMsg;

const ID: &str = "rc-regress";

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn server() -> (String, Arc<AppState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("hub.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_path_buf());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    state.set_backend_base_url(base.clone()).await;
    let app = router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(l, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await.unwrap() });
    (base, state, dir)
}

async fn register(c: &reqwest::Client, base: &str, aid: &str, client: &str, sid: &str, identity: &str) {
    let r = c
        .post(format!("{base}/agents/register"))
        .json(&json!({
            "agentId": aid, "name": aid, "entryType": "client", "identity": identity,
            "projectPath": "C:/regress/proj", "projectName": "proj",
            "card": { "name": aid, "url": "" },
            "clientInfo": { "clientName": client, "clientVersion": "0" },
            "session": { "client": client, "id": sid },
            "sessionStatus": if sid.is_empty() { "unbound" } else { "bound" },
        }))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "register {aid}: {}", r.status());
}

async fn identify(base: &str, aid: &str) -> Ws {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{}/ws", base.replacen("http", "ws", 1)))
        .await
        .unwrap();
    ws.send(WsMsg::Text(json!({ "type": "identify", "agentId": aid }).to_string().into()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    ws
}

/// Collect every `channel.message` frame that arrives within `wait`.
async fn channel_frames(ws: &mut Ws, wait: Duration) -> Vec<Value> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while let Ok(Some(frame)) = tokio::time::timeout_at(deadline, ws.next()).await {
        match frame.unwrap() {
            WsMsg::Text(t) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["type"] == "channel.message" {
                    out.push(v);
                }
            }
            WsMsg::Close(_) => break,
            _ => {}
        }
    }
    out
}

async fn mcp(c: &reqwest::Client, base: &str, name: &str, args: Value) -> Value {
    let r = c
        .post(format!("{base}/mcp"))
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": { "name": name, "arguments": args } }))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    r.json::<Value>().await.unwrap()["result"].clone()
}

fn mcp_text(result: &Value) -> String {
    result["content"][0]["text"].as_str().unwrap_or_default().to_string()
}

fn stored_conversations(state: &AppState) -> usize {
    state.store.list_conversations(false).unwrap().len()
}

// ---------------------------------------------------------------- RC-1

/// RC-1 (OPUS-06, audit D1): `message_client_session(sessionId=…)` reaches exactly that session.
#[tokio::test]
async fn rc1_message_client_session_delivers_by_exact_session_id() {
    let (base, _state, _d) = server().await;
    let c = reqwest::Client::new();
    let sid = "6f0c7a52-0000-4000-8000-00000000c1a0";
    register(&c, &base, "client-claude-rc1exact", "claude", sid, ID).await;
    register(&c, &base, "client-claude-rc1other", "claude", "6f0c7a52-0000-4000-8000-00000000c1a1", ID).await;
    let mut ws = identify(&base, "client-claude-rc1exact").await;

    let res = mcp(&c, &base, "message_client_session", json!({ "sessionId": sid, "message": "rc1 exact", "identity": ID })).await;
    assert_ne!(res["isError"], true, "send by exact sessionId failed: {}", mcp_text(&res));

    let frames = channel_frames(&mut ws, Duration::from_millis(600)).await;
    assert_eq!(frames.len(), 1, "target frames: {frames:?}");
    let m = &frames[0]["data"];
    assert_eq!(m["toAgentId"], "client-claude-rc1exact");
    assert_eq!(m["meta"]["targetSessionId"], sid);

    let tools: Value = c
        .post(format!("{base}/mcp"))
        .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["name"] != "message_client_session"));
}

/// RC-1 (OPUS-05, audit D2): prefixes, short ids, names, harness aliases and project
/// substrings are rejected and nothing is stored.
#[tokio::test]
async fn rc1_guessed_targets_are_rejected_and_not_stored() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let sid = "abcd1234-0000-4000-8000-000000000001";
    register(&c, &base, "client-claude-9018d2ad", "claude", sid, ID).await;
    let mut ws = identify(&base, "client-claude-9018d2ad").await;

    for guess in ["9018", "#9018d2ad", "9018d2ad", "d2ad", "abcd", "abcd1234", "client-claude", "claude", "cc", "proj", "claude:proj", "regress"] {
        let r = c
            .post(format!("{base}/api/v1/send"))
            .json(&json!({ "target": guess, "message": "guess", "identity": ID }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 409, "guess {guess:?} was accepted");
        let res = mcp(&c, &base, "message_client_session", json!({ "clientId": guess, "message": "guess", "identity": ID })).await;
        assert_eq!(res["isError"], true, "MCP guess {guess:?} was accepted");
    }
    assert_eq!(stored_conversations(&state), 0);
    assert!(channel_frames(&mut ws, Duration::from_millis(300)).await.is_empty());

    for exact in ["client-claude-9018d2ad", sid] {
        let r = c
            .post(format!("{base}/api/v1/send"))
            .json(&json!({ "target": exact, "message": "exact", "identity": ID }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 201, "exact {exact}");
    }
    assert_eq!(channel_frames(&mut ws, Duration::from_millis(500)).await.len(), 2);
}

/// RC-1 (V1 contract): `project` addressing is refused when the project holds an
/// exact-harness session; the message is not stored.
#[tokio::test]
async fn rc1_project_addressing_refused_for_exact_harness() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-rc1proj", "claude", "6f0c7a52-0000-4000-8000-00000000c1b0", ID).await;
    let res = mcp(&c, &base, "message_client_session", json!({ "project": "proj", "message": "by project", "identity": ID })).await;
    assert_eq!(res["isError"], true);
    assert!(mcp_text(&res).contains("must be addressed exactly"), "{}", mcp_text(&res));
    assert_eq!(stored_conversations(&state), 0);
}

// ---------------------------------------------------------------- RC-3

#[cfg(windows)]
mod rc3 {
    use super::*;
    use crate::state::SurrogateTarget;
    use oab_connectors::DeliveryEndpoint;
    use oab_sys::proc_tree::{local_pid_domain, process_creation_token};
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use tokio::io::{AsyncBufReadExt, BufReader};

    /// A stand-in Claude inbox pipe that records every NDJSON frame written to it.
    pub fn fake_claude_pipe() -> (String, Arc<Mutex<Vec<Value>>>) {
        use tokio::net::windows::named_pipe::ServerOptions;
        let name = format!(r"\\.\pipe\oab-rc3-{}", uuid::Uuid::new_v4());
        let got = Arc::new(Mutex::new(Vec::new()));
        let (n, g) = (name.clone(), Arc::clone(&got));
        let mut first = Some(ServerOptions::new().first_pipe_instance(true).create(&n).unwrap());
        tokio::spawn(async move {
            loop {
                let srv = match first.take() {
                    Some(s) => s,
                    None => ServerOptions::new().create(&n).unwrap(),
                };
                srv.connect().await.unwrap();
                let g2 = Arc::clone(&g);
                tokio::spawn(async move {
                    let mut lines = BufReader::new(srv).lines();
                    while let Ok(Some(l)) = lines.next_line().await {
                        g2.lock().unwrap().push(serde_json::from_str(&l).unwrap());
                    }
                });
            }
        });
        (name, got)
    }

    /// `sessions/<pid>.json` as Claude Code writes it, for this test process.
    pub fn write_claude_sidecar(dir: &Path, sid: &str, pipe: &str) -> PathBuf {
        let pid = std::process::id();
        let path = dir.join(format!("{pid}.json"));
        std::fs::write(
            &path,
            json!({
                "pid": pid, "sessionId": sid, "cwd": "C:\\regress\\proj",
                "procStart": process_creation_token(pid).unwrap(), "pidDomain": local_pid_domain(),
                "messagingSocketPath": pipe,
            })
            .to_string(),
        )
        .unwrap();
        path
    }

    pub async fn mount_claude(state: &Arc<AppState>, aid: &str, sid: &str, pipe: &str, sidecar: &Path) {
        state
            .mount_surrogate(
                aid,
                SurrogateTarget {
                    mount_id: uuid::Uuid::new_v4(),
                    harness: "claude".into(),
                    endpoint: DeliveryEndpoint::ClaudePipe { owner: oab_sys::proc_tree::ProcessOwner::capture(std::process::id()).unwrap(), pipe: pipe.into(), token: None },
                    pid: std::process::id(),
                    identity: ID.into(),
                    session_id: sid.into(),
                    sidecar_path: Some(sidecar.to_path_buf()),
                },
                "C:\\regress\\proj",
                None,
            )
            .await
            .unwrap();
    }

    async fn post(c: &reqwest::Client, base: &str, to: &str, content: &str, meta: Value) -> (u16, Value) {
        let r = c
            .post(format!("{base}/channel/messages"))
            .json(&json!({ "fromAgentId": "rc3-sender", "toAgentId": to, "content": content, "identity": ID, "meta": meta }))
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.json().await.unwrap())
    }

    async fn acks(c: &reqwest::Client, base: &str, conv: &Value) -> Vec<Value> {
        let v: Value = c
            .get(format!("{base}/channel/conversations/{}?identity={ID}", conv.as_str().unwrap()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        v["acknowledgements"].as_array().unwrap().clone()
    }

    async fn agent_row(c: &reqwest::Client, base: &str, aid: &str) -> Option<Value> {
        let v: Value = c.get(format!("{base}/agents")).send().await.unwrap().json().await.unwrap();
        v.as_array().unwrap().iter().find(|e| e["agentId"] == aid).cloned()
    }

    /// RC-3 (OPUS-01, audit D6-S1): the surrogate never writes a message into a session
    /// other than the one it was mounted for, and a Claude pipe write is not reported as
    /// displayed.
    #[tokio::test(flavor = "multi_thread")]
    async fn rc3_surrogate_never_injects_into_another_session() {
        let (base, state, dir) = server().await;
        let c = reqwest::Client::new();
        let (pipe, got) = fake_claude_pipe();
        let aid = "client-claude-code-rc3own";
        let sidecar = write_claude_sidecar(dir.path(), "sess-OLD", &pipe);
        mount_claude(&state, aid, "sess-OLD", &pipe, &sidecar).await;

        let (code, m) = post(&c, &base, aid, "to-other-session", json!({ "targetSessionId": "sess-SOMEONE-ELSE" })).await;
        assert_eq!(code, 201);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(got.lock().unwrap().is_empty(), "pipe got {:?}", got.lock().unwrap());
        let a = acks(&c, &base, &m["conversationId"]).await;
        assert!(
            a.iter().any(|x| x["state"] == "failed" && x["detail"].as_str().unwrap().contains("never substituted")),
            "{a:?}"
        );

        let (code, m) = post(&c, &base, aid, "to-mounted-session", json!({ "targetSessionId": "sess-OLD" })).await;
        assert_eq!(code, 201);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(got.lock().unwrap().len(), 1);
        let a = acks(&c, &base, &m["conversationId"]).await;
        assert!(a.iter().all(|x| x["state"] != "displayed_to_client"), "{a:?}");
        assert!(a.iter().any(|x| x["state"] == "delivered_to_bridge"), "{a:?}");

        // `/clear` in the same process: same pid and pipe, new native session.
        write_claude_sidecar(dir.path(), "sess-NEW", &pipe);
        let (code, body) = post(&c, &base, aid, "after-clear", json!({})).await;
        assert_eq!(code, 409, "{body}");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(got.lock().unwrap().len(), 1);
        assert_eq!(agent_row(&c, &base, aid).await.unwrap()["healthy"], false);
    }

    /// RC-3 (OPUS-02, audit D6-S2): a surrogate's liveness comes from its process and
    /// session, not from heartbeats it never sends; the listing agrees with send.
    #[tokio::test(flavor = "multi_thread")]
    async fn rc3_surrogate_liveness_does_not_expire_with_heartbeat() {
        let (base, state, dir) = server().await;
        let c = reqwest::Client::new();
        let (pipe, got) = fake_claude_pipe();
        let aid = "client-claude-code-rc3hb";
        let sidecar = write_claude_sidecar(dir.path(), "sess-HB", &pipe);
        mount_claude(&state, aid, "sess-HB", &pipe, &sidecar).await;
        state.registry.write().await.agents.get_mut(aid).unwrap().last_heartbeat = oab_store::now_ms() - 61_000;

        let row = agent_row(&c, &base, aid).await.unwrap();
        assert_eq!(row["healthy"], true);
        let (code, body) = post(&c, &base, aid, "after-61s", json!({})).await;
        assert_eq!(code, 201, "{body}");
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(got.lock().unwrap().len(), 1);
    }

    /// RC-3 (OPUS-03, audit D6-S3): the real client registering the same native session
    /// unmounts the surrogate, whether it reuses the surrogate's agentId or not.
    #[tokio::test(flavor = "multi_thread")]
    async fn rc3_real_client_registration_unmounts_surrogate() {
        let (base, state, dir) = server().await;
        let c = reqwest::Client::new();
        let (pipe, got) = fake_claude_pipe();
        let sid = "6f0c7a52-0000-4000-8000-00000000c3a0";
        let sidecar = write_claude_sidecar(dir.path(), sid, &pipe);

        // Different agentId (stdio registers clientInfo `claude-code`).
        mount_claude(&state, "client-claude-rc3surr", sid, &pipe, &sidecar).await;
        let r = c
            .post(format!("{base}/agents/register"))
            .json(&json!({
                "agentId": "client-claude-code-rc3real", "name": "real", "entryType": "client", "identity": ID,
                "projectPath": "C:/regress/proj", "projectName": "proj", "card": { "name": "real", "url": "" },
                "clientInfo": { "clientName": "claude-code", "clientVersion": "0" },
                "session": { "client": "claude", "id": sid }, "sessionStatus": "bound",
            }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let mut ws = identify(&base, "client-claude-code-rc3real").await;
        assert!(state.registry.read().await.surrogates.is_empty());
        assert!(agent_row(&c, &base, "client-claude-rc3surr").await.is_none());

        let r = c
            .post(format!("{base}/api/v1/send"))
            .json(&json!({ "sessionId": sid, "message": "after takeover", "identity": ID }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 201);
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["targetAgentId"], "client-claude-code-rc3real");
        assert_eq!(channel_frames(&mut ws, Duration::from_millis(600)).await.len(), 1);
        assert!(got.lock().unwrap().is_empty());

        // Same agentId.
        let sid2 = "6f0c7a52-0000-4000-8000-00000000c3a1";
        let sidecar2 = write_claude_sidecar(dir.path(), sid2, &pipe);
        mount_claude(&state, "client-claude-code-rc3same", sid2, &pipe, &sidecar2).await;
        register(&c, &base, "client-claude-code-rc3same", "claude", sid2, ID).await;
        assert!(state.registry.read().await.surrogates.is_empty());
    }
}

// ---------------------------------------------------------------- RC-11 (test isolation)

/// RC-11: an isolated (test) hub must not see machine-wide named pipes. Otherwise its
/// discovery and `heal_session(all)` connect to real OMP/OpenCode inbox pipes.
#[cfg(windows)]
#[tokio::test]
async fn rc11_isolated_hub_snapshot_sees_no_machine_pipes() {
    use tokio::net::windows::named_pipe::ServerOptions;
    let (_base, state, _d) = server().await;
    let short = format!("oab-rc11-isolation-{}", uuid::Uuid::new_v4());
    let _srv = ServerOptions::new().first_pipe_instance(true).create(format!(r"\\.\pipe\{short}")).unwrap();
    let snap = state.capture_snapshot(Vec::new(), ID);
    assert!(!snap.has_pipe(&short), "isolated snapshot sees machine pipe {short}");
    assert!(snap.pipes.is_empty(), "isolated snapshot lists {} machine pipes", snap.pipes.len());
}

// ---------------------------------------------------------------- RC-2

/// RC-2 (OPUS-04): sends never heal implicitly. A registered exact target that is not
/// connected, and an id nobody holds, fail explicitly with nothing stored, on every
/// entry point (REST `send`, MCP `send`, MCP `message_client_session`).
#[tokio::test]
async fn rc2_offline_target_fails_explicitly_without_heal() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let sid = "6f0c7a52-0000-4000-8000-00000000c2a0";
    // Registered and bound, but never identified on the WS: not live.
    register(&c, &base, "client-claude-rc2offline", "claude", sid, ID).await;

    for target in ["client-claude-rc2offline", sid, "client-claude-rc2nobody"] {
        let r = c
            .post(format!("{base}/api/v1/send"))
            .json(&json!({ "target": target, "message": "rc2", "identity": ID }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 409, "REST send to {target}");
        let body: Value = r.json().await.unwrap();
        assert!(body["error"].as_str().unwrap().contains("heal_session"), "{body}");

        let res = mcp(&c, &base, "send", json!({ "target": target, "message": "rc2", "identity": ID })).await;
        assert_eq!(res["isError"], true, "MCP send to {target}");
        let res = mcp(&c, &base, "message_client_session", json!({ "clientId": target, "message": "rc2", "identity": ID })).await;
        assert_eq!(res["isError"], true, "message_client_session to {target}");
        assert!(mcp_text(&res).contains("heal_session"), "{}", mcp_text(&res));
    }
    let res = mcp(&c, &base, "message_client_session", json!({ "sessionId": sid, "message": "rc2", "identity": ID })).await;
    assert_eq!(res["isError"], true);
    assert_eq!(stored_conversations(&state), 0);
    assert!(state.registry.read().await.surrogates.is_empty());
}

/// RC-2: `autoHeal=true` is honoured only as an explicit opt-in; in an isolated hub with
/// nothing to heal it fails explicitly and stores nothing.
#[tokio::test]
async fn rc2_explicit_auto_heal_fails_cleanly_when_nothing_is_healable() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let r = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({ "target": "client-claude-rc2ghost", "message": "rc2", "identity": ID, "autoHeal": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 409);
    assert_eq!(stored_conversations(&state), 0);
}

// ---------------------------------------------------------------- RC-5 / RC-6 helpers

/// Every text frame that arrives within `wait`.
async fn text_frames(ws: &mut Ws, wait: Duration) -> Vec<String> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while let Ok(Some(frame)) = tokio::time::timeout_at(deadline, ws.next()).await {
        match frame.unwrap() {
            WsMsg::Text(t) => out.push(t.to_string()),
            WsMsg::Close(_) => break,
            _ => {}
        }
    }
    out
}

/// A WS connection that never identifies (the panel's watcher), scoped by `?identity=`.
async fn watcher(base: &str, identity: &str) -> Ws {
    let (ws, _) = tokio_tungstenite::connect_async(format!(
        "{}/api/v1/ws?identity={identity}",
        base.replacen("http", "ws", 1)
    ))
    .await
    .unwrap();
    ws
}

/// Store one message in `identity` addressed to a non-client agent id (accepted offline).
async fn post_in(c: &reqwest::Client, base: &str, identity: &str, from: &str, to: &str, content: &str) -> Value {
    let r = c
        .post(format!("{base}/channel/messages"))
        .json(&json!({ "fromAgentId": from, "toAgentId": to, "content": content, "identity": identity }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 201);
    r.json().await.unwrap()
}

// ---------------------------------------------------------------- RC-5

/// RC-5 (AST-02): conversations, message status and archive state are partitioned by
/// identity on every V2 read and write path. A V1 compat call that sends no identity keeps
/// the V1 (unscoped) behaviour; one that sends an identity is scoped.
#[tokio::test]
async fn rc5_conversations_are_scoped_by_identity() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let x = post_in(&c, &base, "rc5-x", "agent-x1", "agent-x2", "rc5 x body").await;
    let y = post_in(&c, &base, "rc5-y", "agent-y1", "agent-y2", "rc5 y body").await;
    let (ycid, ymid) = (y["conversationId"].as_str().unwrap(), y["messageId"].as_str().unwrap());
    let xcid = x["conversationId"].as_str().unwrap();

    let list: Value = c.get(format!("{base}/api/v1/conversations?identity=rc5-x")).send().await.unwrap().json().await.unwrap();
    let ids: Vec<&str> = list.as_array().unwrap().iter().map(|e| e["conversationId"].as_str().unwrap()).collect();
    assert_eq!(ids, vec![xcid], "REST list for rc5-x");

    let status = |path: String| {
        let c = c.clone();
        async move { c.get(path).send().await.unwrap().status().as_u16() }
    };
    assert_eq!(status(format!("{base}/api/v1/conversations/{ycid}?identity=rc5-x")).await, 404);
    assert_eq!(status(format!("{base}/api/v1/conversations/{ycid}?identity=rc5-y")).await, 200);
    assert_eq!(status(format!("{base}/channel/conversations/{ycid}?identity=rc5-x")).await, 404);
    assert_eq!(status(format!("{base}/channel/messages/{ymid}?identity=rc5-x")).await, 404);
    assert_eq!(status(format!("{base}/channel/messages/{ycid}/{ymid}/status?identity=rc5-x")).await, 404);
    // Legacy unauthenticated compat calls without ?identity are restricted to "global".
    let g = post_in(&c, &base, "global", "agent-g1", "agent-g2", "rc5 global body").await;
    let gcid = g["conversationId"].as_str().unwrap();
    assert_eq!(status(format!("{base}/channel/conversations/{ycid}")).await, 404);
    assert_eq!(status(format!("{base}/channel/conversations/{gcid}")).await, 200);

    let list: Value = c.get(format!("{base}/channel/conversations?identity=rc5-x")).send().await.unwrap().json().await.unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1, "compat list scoped when identity is given");

    for path in [
        format!("{base}/api/v1/conversations/{ycid}/suppress?identity=rc5-x"),
        format!("{base}/channel/conversations/{ycid}/suppress?identity=rc5-x"),
    ] {
        assert_eq!(c.post(path.clone()).send().await.unwrap().status().as_u16(), 404, "{path}");
    }
    let res = mcp(&c, &base, "channel_clear", json!({ "conversationId": ycid, "identity": "rc5-x" })).await;
    assert_eq!(res["isError"], true, "channel_clear across identities");
    assert_eq!(state.store.count_suppressed_conversations().unwrap(), 0, "cross-identity archive changed rows");

    let res = mcp(&c, &base, "channel_inbox", json!({ "conversationId": ycid, "identity": "rc5-x" })).await;
    assert_eq!(res["isError"], true, "channel_inbox read across identities: {}", mcp_text(&res));
    assert!(!mcp_text(&res).contains("rc5 y body"));
    let res = mcp(&c, &base, "message_status", json!({ "messageId": ymid, "identity": "rc5-x" })).await;
    assert_eq!(res["isError"], true, "message_status across identities");
    let res = mcp(&c, &base, "resend_message", json!({ "messageId": ymid, "identity": "rc5-x" })).await;
    assert_eq!(res["isError"], true, "resend across identities");

    let r = c
        .post(format!("{base}/api/v1/reply"))
        .json(&json!({ "conversationId": ycid, "identity": "rc5-x", "fromAgentId": "agent-x1", "message": "rc5 cross reply" }))
        .send()
        .await
        .unwrap();
    assert!(!r.status().is_success(), "reply into another identity's conversation: {}", r.status());
    let y_snap = state.store.get_conversation_ex(ycid, true).unwrap().unwrap();
    assert_eq!(y_snap.messages.len(), 1, "cross-identity reply was stored");
}

/// RC-5 (OPUS-12): a session that only identity B ever registered is not discovered,
/// healable or sendable from identity A; a session nobody registered is read-only.
#[cfg(windows)]
#[tokio::test(flavor = "multi_thread")]
async fn rc5_foreign_sessions_are_invisible_and_unhealable() {
    let (base, state, dir) = server().await;
    let c = reqwest::Client::new();
    let sessions_dir = dir.path().join("claude").join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let sid_b = "6f0c7a52-0000-4000-8000-00000000c5b0";
    rc3::write_claude_sidecar(&sessions_dir, sid_b, r"\\.\pipe\oab-rc5-none");
    // B registered this session once (then went offline: no WS).
    register(&c, &base, "client-claude-rc5b", "claude", sid_b, "rc5-b").await;
    state.deregister_agent_ids(&["client-claude-rc5b".to_string()]).await;

    let found = |identity: &'static str| {
        let (c, base) = (c.clone(), base.clone());
        async move {
            let v: Value = c
                .get(format!("{base}/api/v1/sessions?identity={identity}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            v["sessions"].as_array().cloned().unwrap_or_else(|| v.as_array().cloned().unwrap_or_default())
        }
    };
    let a = found("rc5-a").await;
    assert!(
        !a.iter().any(|s| s["nativeSessionId"] == sid_b),
        "identity rc5-a discovered rc5-b's session: {a:?}"
    );
    let b = found("rc5-b").await;
    assert!(b.iter().any(|s| s["nativeSessionId"] == sid_b), "owner lost its session: {b:?}");

    for (target, identity) in [(sid_b, "rc5-a")] {
        let res = mcp(&c, &base, "heal_session", json!({ "target": target, "identity": identity })).await;
        assert!(res["isError"] == true || !mcp_text(&res).contains("surrogate_mounted"), "{}", mcp_text(&res));
        let r = c
            .post(format!("{base}/api/v1/send"))
            .json(&json!({ "target": target, "message": "rc5", "identity": identity, "autoHeal": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 409);
    }
    assert!(state.registry.read().await.surrogates.is_empty());
    assert_eq!(stored_conversations(&state), 0);
}

// ---------------------------------------------------------------- RC-6

/// RC-6 (Opus cross-axis note on AST-01): a channel message body reaches only the target
/// session's WS. Other identified sessions get nothing; an anonymous watcher in the same
/// identity gets a content-free refresh notice; a watcher in another identity gets nothing.
#[tokio::test]
async fn rc6_channel_message_reaches_only_its_target() {
    let (base, _state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-rc6b", "claude", "6f0c7a52-0000-4000-8000-00000000c6b0", ID).await;
    register(&c, &base, "client-claude-rc6c", "claude", "6f0c7a52-0000-4000-8000-00000000c6c0", ID).await;
    let mut b = identify(&base, "client-claude-rc6b").await;
    let mut cc = identify(&base, "client-claude-rc6c").await;
    let mut w_same = watcher(&base, ID).await;
    let mut w_other = watcher(&base, "rc6-elsewhere").await;
    // Drain connect-time frames.
    for ws in [&mut b, &mut cc, &mut w_same, &mut w_other] {
        text_frames(ws, Duration::from_millis(200)).await;
    }

    let r = c
        .post(format!("{base}/channel/messages"))
        .json(&json!({ "fromAgentId": "rc6-sender", "toAgentId": "client-claude-rc6b", "content": "rc6-secret-body", "identity": ID }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 201);

    let wait = Duration::from_millis(600);
    let got_b = channel_frames(&mut b, wait).await;
    assert_eq!(got_b.len(), 1, "target frames: {got_b:?}");
    let got_c = text_frames(&mut cc, wait).await;
    assert!(!got_c.iter().any(|f| f.contains("rc6-secret-body")), "other session saw the body: {got_c:?}");
    let got_w = text_frames(&mut w_same, wait).await;
    assert!(!got_w.iter().any(|f| f.contains("rc6-secret-body")), "anonymous watcher saw the body: {got_w:?}");
    assert!(!got_w.is_empty(), "same-identity watcher got no refresh notice");
    let got_o = text_frames(&mut w_other, wait).await;
    assert!(got_o.is_empty(), "other-identity watcher got frames: {got_o:?}");
}

/// R5O-02: the legacy WS `agent.message` frame is rejected instead of bypassing storage,
/// sender identity, namespace isolation and delivery receipts.
#[tokio::test]
async fn r5o02_ws_agent_message_is_explicitly_rejected_and_unstored() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-r5o02", "claude", "6f0c7a52-0000-4000-8000-00000000a502", ID).await;
    let mut source = watcher(&base, ID).await;
    let mut target = identify(&base, "client-claude-r5o02").await;
    text_frames(&mut source, Duration::from_millis(150)).await;
    text_frames(&mut target, Duration::from_millis(150)).await;

    source
        .send(WsMsg::Text(
            json!({
                "type": "agent.message",
                "data": {
                    "messageId": "r5o02-untracked",
                    "conversationId": "r5o02-untracked-conversation",
                    "fromAgentId": "spoofed-sender",
                    "toAgentId": "client-claude-r5o02",
                    "identity": "foreign-identity",
                    "content": "r5o02-private-body"
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let source_frames = text_frames(&mut source, Duration::from_millis(500)).await;
    assert!(
        source_frames.iter().any(|frame| frame.contains("\"type\":\"error\"")),
        "unsupported relay was not rejected: {source_frames:?}"
    );
    let target_frames = text_frames(&mut target, Duration::from_millis(500)).await;
    assert!(
        !target_frames.iter().any(|frame| frame.contains("r5o02-private-body")),
        "untracked message reached the target: {target_frames:?}"
    );
    assert!(state.store.get_conversation("r5o02-untracked-conversation").unwrap().is_none());
}


/// R5O-01: compat and V2 send reject an exact agentId owned by another identity before storage.
#[tokio::test]
async fn r5o01_compat_and_v2_send_reject_cross_identity_targets() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let target = "client-claude-r5o01-foreign";
    register(
        &c,
        &base,
        target,
        "claude",
        "6f0c7a52-0000-4000-8000-00000000a501",
        "r5o-target-identity",
    )
    .await;
    let mut target_ws = identify(&base, target).await;
    text_frames(&mut target_ws, Duration::from_millis(150)).await;

    let compat = c
        .post(format!("{base}/channel/messages"))
        .json(&json!({
            "fromAgentId": "r5o-sender",
            "toAgentId": target,
            "content": "r5o-cross-identity",
            "identity": "r5o-sender-identity"
        }))
        .send()
        .await
        .unwrap();
    let compat_status = compat.status().as_u16();
    let compat_body = compat.text().await.unwrap();

    let v2 = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "target": target,
            "message": "r5o-v2-cross-identity",
            "identity": "r5o-sender-identity",
            "autoHeal": false
        }))
        .send()
        .await
        .unwrap();
    let v2_status = v2.status().as_u16();
    let v2_body = v2.text().await.unwrap();
    assert_eq!(
        [compat_status, v2_status],
        [409, 409],
        "compat response {compat_body}; V2 response {v2_body}"
    );
    assert_eq!(stored_conversations(&state), 0);
    let frames = text_frames(&mut target_ws, Duration::from_millis(300)).await;
    assert!(!frames.iter().any(|frame| frame.contains("r5o-cross-identity")));
}

/// R5O-01: a delivery-status query treats a live target from another identity as unavailable.
#[tokio::test]
async fn r5o01_message_target_liveness_is_identity_scoped() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let target = "client-claude-r5o01-live";
    register(
        &c,
        &base,
        target,
        "claude",
        "6f0c7a52-0000-4000-8000-00000000a503",
        "r5o-target-identity",
    )
    .await;
    let mut target_ws = identify(&base, target).await;
    text_frames(&mut target_ws, Duration::from_millis(150)).await;

    let mut msg = stored_message("r5o-liveness", "r5o-liveness-message", target, None);
    msg.identity = Some("r5o-sender-identity".into());
    let (live, _reason) = state.message_target_liveness(&msg).await;
    assert!(!live, "foreign-identity target was marked resendable");
}

/// R5O-01: V2 cannot append to a conversation owned by another identity.
#[tokio::test]
async fn r5o01_v2_send_rejects_foreign_conversation_owner() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let target = "client-claude-r5o01-conversation";
    register(
        &c,
        &base,
        target,
        "claude",
        "6f0c7a52-0000-4000-8000-00000000a504",
        ID,
    )
    .await;
    let mut target_ws = identify(&base, target).await;
    text_frames(&mut target_ws, Duration::from_millis(150)).await;
    let mut original = stored_message("r5o-shared-conversation", "r5o-owner-message", target, None);
    original.identity = Some("r5o-owner-identity".into());
    original.content = "r5o-stored-secret".into();
    state.store.create_message(original).unwrap();

    let response = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "target": target,
            "conversationId": "r5o-shared-conversation",
            "message": "r5o-replacement",
            "identity": ID,
            "autoHeal": false
        }))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    assert_eq!(status, 409, "foreign conversation was writable: {body}");
    assert!(!body.contains("r5o-stored-secret"));
    assert_eq!(stored_conversations(&state), 1);
}

/// R5O-01: reusing a stored messageId across identities or conversations is a conflict,
/// and the compat response never returns the previously stored content.
#[tokio::test]
async fn r5o01_compat_message_id_reuse_is_a_content_free_conflict() {
    let (base, state, _d) = server().await;
    let mut original = stored_message("r5o-owner-conversation", "r5o-shared-message-id", "unused", None);
    original.identity = Some("r5o-owner-identity".into());
    original.content = "r5o-stored-secret".into();
    state.store.create_message(original).unwrap();

    let response = reqwest::Client::new()
        .post(format!("{base}/channel/messages"))
        .json(&json!({
            "messageId": "r5o-shared-message-id",
            "conversationId": "r5o-foreign-conversation",
            "fromAgentId": "r5o-foreign-sender",
            "content": "r5o-replacement-secret",
            "identity": "r5o-foreign-identity"
        }))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    assert_eq!(status, 409, "messageId reuse was accepted: {body}");
    assert!(!body.contains("r5o-stored-secret"));
    assert_eq!(stored_conversations(&state), 1);
    let stored = state.store.get_conversation("r5o-owner-conversation").unwrap().unwrap();
    assert_eq!(stored.messages[0].content, "r5o-stored-secret");
    assert!(state.store.get_conversation("r5o-foreign-conversation").unwrap().is_none());
}

/// RC-5/RC-6 (AST-02): the connect-time snapshot and registry events are partitioned by
/// identity.
#[tokio::test]
async fn rc6_snapshot_and_registry_events_are_scoped_by_identity() {
    let (base, _state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-rc6snap", "claude", "6f0c7a52-0000-4000-8000-00000000c6e0", ID).await;
    let mut other = watcher(&base, "rc6-elsewhere").await;
    let first = text_frames(&mut other, Duration::from_millis(300)).await;
    assert!(!first.iter().any(|f| f.contains("client-claude-rc6snap")), "foreign snapshot: {first:?}");
    register(&c, &base, "client-claude-rc6late", "claude", "6f0c7a52-0000-4000-8000-00000000c6e1", ID).await;
    let later = text_frames(&mut other, Duration::from_millis(400)).await;
    assert!(!later.iter().any(|f| f.contains("client-claude-rc6late")), "foreign registry event: {later:?}");

    let mut same = watcher(&base, ID).await;
    let snap = text_frames(&mut same, Duration::from_millis(300)).await;
    assert!(snap.iter().any(|f| f.contains("client-claude-rc6snap")), "own snapshot missing: {snap:?}");
}

/// RC-6 (AST-01): requests with a non-local Host (DNS rebinding) or a non-loopback browser
/// Origin are refused before any side effect, on REST, compat, MCP and the WS handshake.
/// Non-browser clients (no Origin) and loopback origins keep working.
#[tokio::test]
async fn rc6_foreign_host_and_origin_are_refused() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let port = base.rsplit(':').next().unwrap().to_string();
    let msg = json!({ "fromAgentId": "rc6-o", "toAgentId": "agent-rc6o", "content": "rc6 origin", "identity": ID });

    let r = c.get(format!("{base}/health")).header("host", format!("rebind.example:{port}")).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 403, "foreign Host");
    for origin in ["http://evil.example", "null", "http://192.168.1.20:8080"] {
        let r = c.post(format!("{base}/channel/messages")).header("origin", origin).json(&msg).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 403, "Origin {origin}");
        let r = c
            .post(format!("{base}/mcp"))
            .header("origin", origin)
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 403, "MCP Origin {origin}");
    }
    assert_eq!(stored_conversations(&state), 0);

    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = format!("{}/ws", base.replacen("http", "ws", 1)).into_client_request().unwrap();
    req.headers_mut().insert("origin", "http://evil.example".parse().unwrap());
    assert!(tokio_tungstenite::connect_async(req).await.is_err(), "WS handshake with foreign Origin");

    for origin in [format!("http://127.0.0.1:{port}"), "http://localhost:5173".to_string(), "http://[::1]".to_string()] {
        let r = c.get(format!("{base}/health")).header("origin", origin.as_str()).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 200, "loopback Origin {origin}");
    }
    let r = c.get(format!("{base}/health")).header("host", format!("localhost:{port}")).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 200);
    let r = c.post(format!("{base}/channel/messages")).json(&msg).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 201, "no Origin (non-browser client)");
}

// ---------------------------------------------------------------- RC-4

async fn agent_ids(c: &reqwest::Client, base: &str) -> Vec<String> {
    let list: Vec<Value> = c.get(format!("{base}/agents")).send().await.unwrap().json().await.unwrap();
    list.iter().map(|a| a["agentId"].as_str().unwrap().to_string()).collect()
}

async fn post_status(c: &reqwest::Client, url: String, body: Value) -> (u16, Value) {
    let r = c.post(url).json(&body).send().await.unwrap();
    let code = r.status().as_u16();
    (code, r.json().await.unwrap_or(Value::Null))
}

/// RC-4 (OPUS-07, audit D3): a client with no bound native session is refused whatever
/// its client name; before, only names that matched a connector id were checked.
#[tokio::test]
async fn rc4_unbound_target_is_refused_whatever_its_client_name() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-code-rc4u", "claude-code", "", ID).await;
    let mut ws = identify(&base, "client-claude-code-rc4u").await;
    let (code, body) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "rc4-sender", "toAgentId": "client-claude-code-rc4u", "content": "rc4-unbound", "identity": ID }),
    )
    .await;
    assert_eq!(code, 409, "unbound target accepted: {body}");
    assert!(body["error"].as_str().unwrap().contains("no bound native session"), "{body}");
    assert_eq!(stored_conversations(&state), 0);
    assert!(channel_frames(&mut ws, Duration::from_millis(400)).await.is_empty());
}

/// RC-4 (OPUS-08, audit D8): when a connection re-identifies under its new id after a
/// rebind, the old id is retired at once instead of lingering and silently eating mail.
#[tokio::test]
async fn rc4_rebind_identify_retires_the_old_id() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-rc4old", "claude", "6f0c7a52-0000-4000-8000-0000000004a0", ID).await;
    let mut ws = identify(&base, "client-claude-rc4old").await;
    register(&c, &base, "client-claude-rc4new", "claude", "6f0c7a52-0000-4000-8000-0000000004b0", ID).await;
    ws.send(WsMsg::Text(json!({ "type": "identify", "agentId": "client-claude-rc4new" }).to_string().into()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    text_frames(&mut ws, Duration::from_millis(200)).await;

    let ids = agent_ids(&c, &base).await;
    assert!(!ids.contains(&"client-claude-rc4old".to_string()), "old id still registered: {ids:?}");
    let (code, body) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "rc4-sender", "toAgentId": "client-claude-rc4old", "content": "to-old", "identity": ID }),
    )
    .await;
    assert_eq!(code, 409, "message to the retired id accepted: {body}");
    let (code, body) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "rc4-sender", "toAgentId": "client-claude-rc4new", "content": "to-new", "identity": ID }),
    )
    .await;
    assert_eq!(code, 201, "{body}");
    let got = channel_frames(&mut ws, Duration::from_millis(500)).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["data"]["content"], "to-new");
    assert_eq!(stored_conversations(&state), 1);
}

/// RC-4 (AST-03): a second connection cannot take over an id that a live connection holds.
#[tokio::test]
async fn rc4_identify_cannot_take_over_a_live_connection() {
    let (base, _state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-rc4held", "claude", "6f0c7a52-0000-4000-8000-0000000004c0", ID).await;
    let mut owner = identify(&base, "client-claude-rc4held").await;
    let mut thief = identify(&base, "client-claude-rc4held").await;
    let thief_frames = text_frames(&mut thief, Duration::from_millis(300)).await;
    assert!(
        thief_frames.iter().any(|f| f.contains("\"type\":\"error\"") && f.contains("already identified")),
        "takeover not refused: {thief_frames:?}"
    );
    text_frames(&mut owner, Duration::from_millis(100)).await;
    let (code, _) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "rc4-sender", "toAgentId": "client-claude-rc4held", "content": "for-owner", "identity": ID }),
    )
    .await;
    assert_eq!(code, 201);
    assert_eq!(channel_frames(&mut owner, Duration::from_millis(500)).await.len(), 1);
    assert!(channel_frames(&mut thief, Duration::from_millis(300)).await.is_empty());
}

/// RC-4 (AST-03, audit D5): only the message's target may acknowledge it; a forged
/// `failed` ACK can no longer make a delivered message resendable.
#[tokio::test]
async fn rc4_forged_ack_is_refused() {
    let (base, _state, _d) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-rc4ack", "claude", "6f0c7a52-0000-4000-8000-0000000004d0", ID).await;
    let mut ws = identify(&base, "client-claude-rc4ack").await;
    let (code, msg) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "rc4-sender", "toAgentId": "client-claude-rc4ack", "content": "once", "identity": ID }),
    )
    .await;
    assert_eq!(code, 201);
    assert_eq!(channel_frames(&mut ws, Duration::from_millis(400)).await.len(), 1);
    let conv = msg["conversationId"].as_str().unwrap().to_string();
    let mid = msg["messageId"].as_str().unwrap().to_string();
    let forged = |actor: Value| {
        json!({ "conversationId": conv, "messageId": mid, "state": "failed", "actorId": actor,
                "detail": "delivery_failed_pre_native: forged", "attemptCount": 1 })
    };
    for actor in [json!("rc4-forger"), Value::Null] {
        let (code, body) = post_status(&c, format!("{base}/channel/ack"), forged(actor.clone())).await;
        assert_eq!(code, if actor.is_null(){400}else{409}, "forged ack by {actor} accepted: {body}");
    }
    let status: Value = c
        .get(format!("{base}/channel/messages/{conv}/{mid}/status?identity={ID}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["resendable"], false, "{status}");
    let r = c.post(format!("{base}/channel/messages/{conv}/{mid}/resend?identity={ID}")).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 409);
    assert!(channel_frames(&mut ws, Duration::from_millis(400)).await.is_empty());

    // The target itself still acknowledges.
    let ok = json!({ "conversationId": conv, "messageId": mid, "state": "displayed_to_client",
                     "actorId": "client-claude-rc4ack", "actorType": "client" });
    let (code, body) = post_status(&c, format!("{base}/channel/ack"), ok.clone()).await;
    assert_eq!(code, 200, "{body}");
    assert_eq!(post_status(&c,format!("{base}/channel/ack"),ok).await,(code,body));
}

/// RC-4 (AST-03): a DSH connection may acknowledge only messages for sessions it owns.
#[tokio::test]
async fn rc4_dsh_ack_requires_session_ownership() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let ws_url = format!("{}/ws", base.replacen("http", "ws", 1));
    let (mut owner, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    owner
        .send(WsMsg::Text(json!({ "type": "hello", "identity": ID, "sessions": ["dsh-rc4-own"] }).to_string().into()))
        .await
        .unwrap();
    let (mut other, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    other
        .send(WsMsg::Text(json!({ "type": "hello", "identity": ID, "sessions": ["dsh-rc4-other"] }).to_string().into()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let msg = post_in(&c, &base, ID, "rc4-sender", "dsh-rc4-own", "for-own").await;
    let mid = msg["messageId"].as_str().unwrap();
    text_frames(&mut other, Duration::from_millis(200)).await;
    other
        .send(WsMsg::Text(
            json!({ "type": "ack", "messageId": mid, "state": "failed", "actorId": "dsh-rc4-other" }).to_string().into(),
        ))
        .await
        .unwrap();
    let frames = text_frames(&mut other, Duration::from_millis(400)).await;
    assert!(frames.iter().any(|f| f.contains("\"type\":\"error\"")), "foreign ack not refused: {frames:?}");
    let conv = msg["conversationId"].as_str().unwrap();
    let snap = state.store.get_conversation_ex(conv, true).unwrap().unwrap();
    assert!(
        !snap.acknowledgements.iter().any(|a| a.actor_id == "dsh-rc4-other"),
        "foreign ack recorded: {:?}",
        snap.acknowledgements
    );
    drop(owner);
}

/// RC-4 (OPUS-11, audit D9): only the recipient of `replyTo` may answer it, `replyTo` must
/// exist in the conversation, and a message that expects no response cannot be answered.
#[tokio::test]
async fn rc4_reply_is_bound_to_the_recipient() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let reply = |from: &str, conv: &str, reply_to: &str| {
        json!({ "message": "re", "fromAgentId": from, "agentId": "rc4-asker", "conversationId": conv,
                "replyTo": reply_to, "identity": ID })
    };
    let q = c
        .post(format!("{base}/channel/messages"))
        .json(&json!({ "fromAgentId": "rc4-asker", "toAgentId": "rc4-answerer", "content": "q?",
                       "identity": ID, "expectsResponse": true }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let conv = q["conversationId"].as_str().unwrap();
    let qid = q["messageId"].as_str().unwrap();

    let (code, body) = post_status(&c, format!("{base}/api/v1/reply"), reply("rc4-stranger", conv, qid)).await;
    assert_eq!(code, 403, "stranger reply accepted: {body}");
    let (code, body) = post_status(&c, format!("{base}/api/v1/reply"), reply("rc4-answerer", conv, "no-such-message-id")).await;
    assert_eq!(code, 404, "reply to a missing message accepted: {body}");
    let snap = state.store.get_conversation_ex(conv, true).unwrap().unwrap();
    assert!(!snap.acknowledgements.iter().any(|a| a.state == oab_protocol::compat::ChannelDeliveryState::Answered));
    assert_eq!(snap.messages.len(), 1);

    let note = c
        .post(format!("{base}/channel/messages"))
        .json(&json!({ "fromAgentId": "rc4-asker", "toAgentId": "rc4-answerer", "content": "fyi",
                       "identity": ID, "expectsResponse": false }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let (code, body) = post_status(
        &c,
        format!("{base}/api/v1/reply"),
        reply("rc4-answerer", note["conversationId"].as_str().unwrap(), note["messageId"].as_str().unwrap()),
    )
    .await;
    assert_eq!(code, 409, "reply to a no-response message accepted: {body}");

    let (code, body) = post_status(&c, format!("{base}/api/v1/reply"), reply("rc4-answerer", conv, qid)).await;
    assert!(code == 200 || code == 201, "recipient reply refused: {code} {body}");
}

// ---------------------------------------------------------------- RC-7

fn stored_message(
    conv: &str,
    mid: &str,
    to: &str,
    expires_at: Option<i64>,
) -> oab_protocol::compat::ChannelMessage {
    oab_protocol::compat::ChannelMessage {
        conversation_id: conv.into(),
        message_id: mid.into(),
        reply_to: None,
        from_agent_id: "rc7-sender".into(),
        from_agent_name: None,
        to_agent_id: Some(to.into()),
        task_id: None,
        kind: oab_protocol::compat::ChannelMessageKind::Chat,
        content: format!("rc7 {mid}"),
        meta: None,
        created_at: oab_store::now_ms(),
        expires_at,
        attempt_count: Some(1),
        requires_ack: Some(true),
        expects_response: Some(true),
        identity: Some(ID.into()),
    }
}

async fn dsh_hello(base: &str, sid: &str) -> Ws {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{}/ws", base.replacen("http", "ws", 1)))
        .await
        .unwrap();
    ws.send(WsMsg::Text(json!({ "type": "hello", "identity": ID, "sessions": [sid] }).to_string().into()))
        .await
        .unwrap();
    ws
}

/// Check the public streamable-HTTP MCP tool against a local, in-process
/// DSH fixture. A supplied mode must reach the wire, not just tools/list.
#[tokio::test]
async fn mcp_send_dsh_modes_reach_the_local_recipient() {
    let (base, _state, _dir) = server().await;
    let c = reqwest::Client::new();
    let sid = "dsh-mode-test";
    let mut ws = dsh_hello(&base, sid).await;
    async fn next(ws: &mut Ws, kind: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(frame) = ws.next().await {
                if let WsMsg::Text(text) = frame.unwrap() {
                    let value: Value = serde_json::from_str(&text).unwrap();
                    if value["type"] == kind { return value; }
                }
            }
            panic!("fixture socket closed before {kind}")
        }).await.expect("timed out waiting for local fixture")
    }
    next(&mut ws, "welcome").await;
    for mode in [None, Some("followup"), Some("steer"), Some("inject")] {
        let mut args = json!({"sessionId":sid,"identity":ID,"message":"mode fixture","expectsResponse":false});
        if let Some(mode) = mode { args["mode"] = json!(mode); }
        let result = mcp(&c, &base, "send", args).await;
        assert_ne!(result["isError"], true, "{result}");
        let frame = next(&mut ws, "deliver").await;
        assert_eq!(frame["sessionId"], sid);
        assert_eq!(frame["message"]["mode"], mode.unwrap_or("followup"));
        assert_eq!(frame["message"]["meta"].get("dshOnly").and_then(Value::as_bool), mode.map(|_| true));
    }

    // A keyed retry (e.g. a lost response) is a lookup, even after the
    // recipient unregisters. Do not require it to be live a second time.
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(oab_protocol::mcp::HEADER_CLIENT_MESSAGE_ID, "mcp-dsh-mode-retry".parse().unwrap());
    let keyed = reqwest::Client::builder().default_headers(headers).build().unwrap();
    let args = json!({"sessionId":sid,"identity":ID,"message":"retry fixture","mode":"steer","expectsResponse":false});
    let sent = mcp(&keyed, &base, "send", args.clone()).await;
    assert_ne!(sent["isError"], true, "{sent}");
    let first = next(&mut ws, "deliver").await;
    ws.send(WsMsg::Text(json!({"type":"hello","identity":ID,"sessions":[]}).to_string().into())).await.unwrap();
    next(&mut ws, "welcome").await;
    let replay = mcp(&keyed, &base, "send", args).await;
    assert_ne!(replay["isError"], true, "{replay}");
    let text = mcp_text(&replay);
    let body: Value = serde_json::from_str(text.split_once("\n\n").unwrap().1).unwrap();
    assert!(first["message"]["messageId"].is_string());
    assert_eq!(body["message"]["messageId"], first["message"]["messageId"]);
}

#[tokio::test]
async fn mcp_send_refuses_unsupported_mode_without_writing_messages() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let other = "local-standard-fixture";
    register(&c, &base, other, "legacy", "plain-sid", ID).await;
    let _live_other = identify(&base, other).await;
    for (args, reason) in [
        (json!({"mode":"later","target":other}), "Invalid DSH mode"),
        (json!({"mode":null,"target":other}), "Invalid DSH mode"),
        (json!({"mode":"steer","broadcast":true}), "Explicit MCP mode"),
        (json!({"mode":"followup","target":"peer::target"}), "Explicit MCP mode"),
        (json!({"mode":"inject","target":"missing","autoHeal":true}), "Explicit MCP mode"),
        (json!({"mode":"followup","target":other}), "connected local DSH"),
    ] {
        let mut args = args;
        args["identity"] = json!(ID);
        args["message"] = json!("mode fixture");
        let result = mcp(&c, &base, "send", args).await;
        assert_eq!(result["isError"], true, "{result}");
        assert!(mcp_text(&result).contains(reason), "{result}");
    }
    assert_eq!(stored_conversations(&state), 0);
}

/// RC-7 (OPUS-13): a DSH connection's first hello does not replay messages stored for
/// its sessions while it was away.
#[tokio::test]
async fn rc7_dsh_hello_does_not_replay_stored_messages() {
    let (base, state, _d) = server().await;
    state
        .store
        .create_message(stored_message("rc7-conv-late", "rc7-late-1", "dsh-rc7-late", None))
        .unwrap();
    let mut ws = dsh_hello(&base, "dsh-rc7-late").await;
    let frames = text_frames(&mut ws, Duration::from_millis(600)).await;
    assert!(frames.iter().any(|f| f.contains("\"type\":\"welcome\"")), "no welcome: {frames:?}");
    assert!(
        !frames.iter().any(|f| f.contains("\"type\":\"deliver\"")),
        "stored message replayed on hello: {frames:?}"
    );
}

/// RC-7 (OPUS-13): a send to a DSH session whose connection is gone fails explicitly and
/// stores nothing.
#[tokio::test]
async fn rc7_offline_dsh_session_is_refused_and_not_stored() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let ws = dsh_hello(&base, "dsh-rc7-gone").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(ws);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = stored_conversations(&state);
    let (code, body) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "rc7-sender", "toAgentId": "dsh-rc7-gone", "content": "late", "identity": ID }),
    )
    .await;
    assert_eq!(code, 409, "send to an offline DSH session accepted: {body}");
    assert_eq!(stored_conversations(&state), before);
}

/// RC-7: expiry closes a pending question without creating a public failed receipt.
/// A message the client already displayed is not expired.
#[tokio::test]
async fn rc7_expiry_is_private_and_never_a_failed_receipt() {
    use oab_protocol::compat::{ChannelAck, ChannelDeliveryState};
    let (_base, state, _d) = server().await;
    let past = Some(oab_store::now_ms() - 1_000);
    state.store.create_message(stored_message("rc7-conv-exp", "rc7-exp-1", "rc7-peer", past)).unwrap();
    state.store.create_message(stored_message("rc7-conv-shown", "rc7-shown-1", "rc7-peer", past)).unwrap();
    state
        .store
        .add_ack(ChannelAck {
            refusal: None,
            conversation_id: "rc7-conv-shown".into(),
            message_id: "rc7-shown-1".into(),
            state: ChannelDeliveryState::DisplayedToClient,
            actor_id: "rc7-peer".into(),
            actor_type: "client".into(),
            timestamp: oab_store::now_ms(),
            detail: None,
            attempt_count: Some(1),
        })
        .unwrap();

    crate::sweep_expired_once(&state).await.unwrap();
    crate::sweep_expired_once(&state).await.unwrap();

    let snap = state.store.get_conversation_ex("rc7-conv-exp", true).unwrap().unwrap();
    let failed: Vec<_> = snap
        .acknowledgements
        .iter()
        .filter(|a| a.state == ChannelDeliveryState::Failed)
        .collect();
    assert!(failed.is_empty(),"expiry must not look like native failure: {failed:?}");
    let status=state.store.message_receipts("rc7-conv-exp","rc7-exp-1",Some(ID)).unwrap().unwrap().status(false,None);
    assert_eq!(status.state,"queued");
    assert!(!status.resendable);
    let pending: Vec<String> = state
        .store
        .list_conversations(true)
        .unwrap()
        .into_iter()
        .map(|c| c.conversation_id)
        .collect();
    assert!(!pending.contains(&"rc7-conv-exp".to_string()), "expired message still pending: {pending:?}");

    let shown = state.store.get_conversation_ex("rc7-conv-shown", true).unwrap().unwrap();
    assert!(
        !shown.acknowledgements.iter().any(|a| a.state == ChannelDeliveryState::Failed),
        "displayed message expired: {:?}",
        shown.acknowledgements
    );
}

/// RC-7 (OPUS-10): a V2 send that expects a response expires after V1's default 300 s; a
/// notification never expires.
#[tokio::test]
async fn rc7_v2_send_sets_default_expiry() {
    let (base, _state, _d) = server().await;
    let c = reqwest::Client::new();
    let sid = "6f0c7a52-0000-4000-8000-0000000007e0";
    register(&c, &base, "client-claude-rc7exp", "claude", sid, ID).await;
    let _ws = identify(&base, "client-claude-rc7exp").await;
    let send = |expects: bool| {
        json!({ "sessionId": sid, "message": "rc7", "identity": ID, "expectsResponse": expects, "autoHeal": false })
    };
    let before = oab_store::now_ms();
    let (code, body) = post_status(&c, format!("{base}/api/v1/send"), send(true)).await;
    assert_eq!(code, 201, "{body}");
    let exp = body["message"]["expiresAt"].as_i64().expect("expiresAt set for a question");
    assert!((before + 300_000..=oab_store::now_ms() + 300_000).contains(&exp), "expiresAt {exp}");
    let (code, body) = post_status(&c, format!("{base}/api/v1/send"), send(false)).await;
    assert_eq!(code, 201, "{body}");
    assert!(body["message"]["expiresAt"].is_null(), "{body}");
}

/// RC-7 (OPUS-17): a connection that falls behind the hub event bus is closed so its
/// client reconnects, instead of silently skipping the lost events.
#[tokio::test]
async fn rc7_lagging_connection_is_closed() {
    let (base, state, _d) = server().await;
    let mut ws = watcher(&base, ID).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // The test runtime is single-threaded: the writer task cannot drain while this loops.
    for i in 0..700 {
        state.publish(ID, None, "agent.updated", json!({ "n": i }));
    }
    let mut closed = false;
    let mut lag_notice = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while let Ok(next) = tokio::time::timeout_at(deadline, ws.next()).await {
        match next {
            Some(Ok(WsMsg::Text(t))) => lag_notice |= t.contains("\"type\":\"error\"") && t.contains("lag"),
            Some(Ok(WsMsg::Close(_))) | None | Some(Err(_)) => {
                closed = true;
                break;
            }
            Some(Ok(_)) => {}
        }
    }
    assert!(closed, "lagging connection kept open");
    assert!(lag_notice, "no lag notice before close");
}

#[tokio::test]
async fn rc10_batch_limit_precedes_tool_execution() {
    let (base, _, _root) = server().await;
    let client = reqwest::Client::new();
    let rpc = json!({"jsonrpc":"2.0","id":9,"method":"ping"});
    let accepted = client.post(format!("{base}/mcp")).json(&vec![&rpc; 64]).send().await.unwrap();
    assert_eq!(accepted.status(), 200);
    assert_eq!(accepted.json::<Vec<Value>>().await.unwrap().len(), 64);
    let refused = client.post(format!("{base}/mcp")).json(&vec![&rpc; 65]).send().await.unwrap();
    assert_eq!(refused.status(), 413);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r4_ast_02_concurrent_first_write_cross_entry_and_remove_session_isolation() {
    let (base, _state, _root) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-nsa", "claude", "sid-nsa-1", "ns-a").await;
    register(&c, &base, "client-claude-nsb", "claude", "sid-nsb-1", "ns-b").await;
    let mut ws_a = identify(&base, "client-claude-nsa").await;
    let mut ws_b = identify(&base, "client-claude-nsb").await;

    // 1. Concurrent first write to a shared brand-new conversationId from two namespaces
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let shared_conv = "conv-r4-shared-race";
    let spawn_send = |ident: &'static str, sid: &'static str, body: &'static str| {
        let client = c.clone();
        let url = format!("{base}/api/v1/send");
        let bar = Arc::clone(&barrier);
        tokio::spawn(async move {
            bar.wait().await;
            post_status(
                &client,
                url,
                json!({
                    "sessionId": sid,
                    "conversationId": shared_conv,
                    "message": body,
                    "identity": ident,
                    "autoHeal": false
                }),
            )
            .await
        })
    };
    let (res_a, res_b) = tokio::join!(
        spawn_send("ns-a", "sid-nsa-1", "msg-from-a"),
        spawn_send("ns-b", "sid-nsb-1", "msg-from-b")
    );
    let (code_a, _) = res_a.unwrap();
    let (code_b, _) = res_b.unwrap();
    assert!(
        (code_a == 201 && code_b == 409) || (code_a == 409 && code_b == 201),
        "expected one 201 and one 409, got ({code_a}, {code_b})"
    );
    let (win_ident, win_sid, win_text) = if code_a == 201 {
        ("ns-a", "sid-nsa-1", "msg-from-a")
    } else {
        ("ns-b", "sid-nsb-1", "msg-from-b")
    };
    let frames_a = channel_frames(&mut ws_a, Duration::from_millis(250)).await;
    let frames_b = channel_frames(&mut ws_b, Duration::from_millis(250)).await;
    assert_eq!(frames_a.len() + frames_b.len(), 1, "exactly one target may receive");
    let detail: Value = c
        .get(format!("{base}/api/v1/conversations/{shared_conv}?identity={win_ident}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["messages"].as_array().unwrap().len(), 1);
    assert_eq!(detail["messages"][0]["content"], win_text);

    // Winner can append a second message to the same thread
    let (code2, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": win_sid,
            "conversationId": shared_conv,
            "message": "second-msg",
            "identity": win_ident,
            "autoHeal": false
        }),
    )
    .await;
    assert_eq!(code2, 201);
    let _ = channel_frames(&mut ws_a, Duration::from_millis(150)).await;
    let _ = channel_frames(&mut ws_b, Duration::from_millis(150)).await;

    // 2. Cross-entry V2 <-> compat 409, and same-identity compat retry 200 single dispatch
    let (c1, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": "sid-nsa-1",
            "conversationId": "conv-v2-then-compat",
            "message": "v2-first",
            "identity": "ns-a",
            "autoHeal": false
        }),
    )
    .await;
    assert_eq!(c1, 201);
    let _ = channel_frames(&mut ws_a, Duration::from_millis(150)).await;
    let (c_intrude, _) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({
            "conversationId": "conv-v2-then-compat",
            "messageId": "compat-intrude-1",
            "fromAgentId": "sender-b",
            "toAgentId": "client-claude-nsb",
            "content": "intrude",
            "identity": "ns-b"
        }),
    )
    .await;
    assert_eq!(c_intrude, 409);
    assert!(channel_frames(&mut ws_b, Duration::from_millis(150)).await.is_empty());

    let compat_body = json!({
        "conversationId": "conv-compat-then-v2",
        "messageId": "compat-msg-1",
        "fromAgentId": "sender-a",
        "toAgentId": "client-claude-nsa",
        "content": "compat-first",
        "identity": "ns-a"
    });
    let (cc1, _) = post_status(&c, format!("{base}/channel/messages"), compat_body.clone()).await;
    assert_eq!(cc1, 201);
    assert_eq!(channel_frames(&mut ws_a, Duration::from_millis(200)).await.len(), 1);
    // Legitimate compat retry with same messageId & identity -> 200, no duplicate dispatch
    let (cc_retry, _) = post_status(&c, format!("{base}/channel/messages"), compat_body).await;
    assert_eq!(cc_retry, 200);
    assert!(channel_frames(&mut ws_a, Duration::from_millis(150)).await.is_empty());
    // V2 intrusion from ns-b into conv-compat-then-v2 -> 409
    let (v2_intrude, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": "sid-nsb-1",
            "conversationId": "conv-compat-then-v2",
            "message": "v2-intrude",
            "identity": "ns-b",
            "autoHeal": false
        }),
    )
    .await;
    assert_eq!(v2_intrude, 409);

    // 3. Cross-identity exact remove_session is rejected (409) and keeps ns-a route live
    let del = c
        .delete(format!("{base}/api/v1/sessions/client-claude-nsa?identity=ns-b"))
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 409);
    let (still_live, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": "sid-nsa-1",
            "message": "still-routable",
            "identity": "ns-a",
            "autoHeal": false
        }),
    )
    .await;
    assert_eq!(still_live, 201);
    assert_eq!(channel_frames(&mut ws_a, Duration::from_millis(200)).await.len(), 1);
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread")]
async fn r4_opus_14_surrogate_pre_native_ack_failure_and_post_native_unknown_state() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::windows::named_pipe::ServerOptions;

    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let short = format!("oab-r4-opencode-{}", uuid::Uuid::new_v4());
    let pipe = format!(r"\\.\pipe\{short}");
    let native_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls_sink = Arc::clone(&native_calls);
    let pipe_clone = pipe.clone();
    tokio::spawn(async move {
        loop {
            let srv = ServerOptions::new().create(&pipe_clone).unwrap();
            if srv.connect().await.is_err() {
                break;
            }
            let (r, mut w) = tokio::io::split(srv);
            let mut lines = BufReader::new(r).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let v: Value = serde_json::from_str(&line).unwrap_or_default();
                if v["type"] == "user" {
                    calls_sink.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let reply = json!({"type":"ack","id":v["id"],"sessionId":v["sessionId"],"ok":true});
                    let _ = w
                        .write_all(format!("{reply}\n").as_bytes())
                        .await;
                    let _ = w.flush().await;
                }
            }
        }
    });

    let pid = std::process::id();
    let owner = oab_sys::proc_tree::ProcessOwner::capture(pid).unwrap();
    let aid = "surrogate-opencode-r4";
    let sid = "opencode-sess-r4";
    // The isolated Hub uses an injected read-only host snapshot. The actual
    // user-turn path below still exercises the disposable Windows named pipe.
    state.test_inbox.lock().unwrap().insert(pipe.clone(),
        serde_json::from_value(json!({"sessionId":sid,"sessions":[{"sessionId":sid}]})).unwrap());
    let endpoint = oab_connectors::DeliveryEndpoint::HostInboxPipe {
        owner,
        pipe: pipe.clone(),
        session_id: sid.into(),
    };
    state
        .mount_surrogate(
            aid,
            crate::state::SurrogateTarget {
                mount_id: uuid::Uuid::new_v4(),
                harness: "opencode".into(),
                endpoint,
                pid,
                identity: ID.into(),
                session_id: sid.into(),
                sidecar_path: None,
            },
            "C:\\proj",
            Some("opencode-r4".into()),
        )
        .await
        .unwrap();

    // Case 1: Pre-native `delivered_to_bridge` ACK write fails -> send returns 500, 0 native calls
    state
        .store
        .exec_raw_batch(
            "CREATE TRIGGER fail_pre_ack BEFORE INSERT ON channel_acks
             WHEN json_extract(NEW.payload_json, '$.state') = 'delivered_to_bridge'
             BEGIN SELECT RAISE(ABORT, 'simulated pre-native ack failure'); END;",
        )
        .unwrap();

    let (code1, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({ "sessionId": sid, "message": "must-fail-pre-native", "identity": ID, "autoHeal": false }),
    )
    .await;
    assert_eq!(code1, 500);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(native_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Case 2: Pre-native ACK succeeds, post-native `accepted` ACK fails -> 1 native call, only dispatch is known; status remains non-resendable
    state
        .store
        .exec_raw_batch(
            "DROP TRIGGER fail_pre_ack;
             CREATE TRIGGER fail_post_ack BEFORE INSERT ON channel_acks
             WHEN json_extract(NEW.payload_json, '$.state') = 'accepted'
             BEGIN SELECT RAISE(ABORT, 'simulated post-native ack failure'); END;",
        )
        .unwrap();

    let (code2, body2) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({ "sessionId": sid, "message": "post-native-ack-err", "identity": ID, "autoHeal": false }),
    )
    .await;
    assert_eq!(code2, 201, "{body2}");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(native_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    let conv_id = body2["message"]["conversationId"].as_str().unwrap();
    let msg_id = body2["message"]["messageId"].as_str().unwrap();
    let st: Value = c
        .get(format!("{base}/channel/messages/{conv_id}/{msg_id}/status?identity={ID}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["state"], "dispatched", "{st}");
    assert_eq!(st["resendable"], false, "{st}");
}

#[tokio::test]
async fn r4_opus_04_and_r3_04_dsh_catalog_not_woken_and_removed_sessions_drop_routes() {
    let (base, state, _root) = server().await;
    let c = reqwest::Client::new();
    let ws_url = format!("{}/ws", base.replacen("http", "ws", 1));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

    // Connect DSH host with 2 live sessions and 1 catalog-only historical session
    ws.send(WsMsg::Text(
        json!({
            "type": "hello",
            "role": "dsh",
            "identity": ID,
            "pid": 4242,
            "sessions": ["dsh-s1", "dsh-s2"],
            "catalog": ["dsh-s1", "dsh-s2", "dsh-cat-only"]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let _ = text_frames(&mut ws, Duration::from_millis(150)).await;

    // OPUS-04: normal send to catalog-only session returns 409, stores 0 messages, sends 0 deliver frames
    let (cat_code, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({ "target": "dsh-cat-only", "message": "do-not-wake", "identity": ID, "autoHeal": false }),
    )
    .await;
    assert_eq!(cat_code, 409);
    assert_eq!(stored_conversations(&state), 0);
    assert!(text_frames(&mut ws, Duration::from_millis(100)).await.is_empty());

    // R3-04 part 1: shrink live sessions from [dsh-s1, dsh-s2] -> [dsh-s1]
    ws.send(WsMsg::Text(
        json!({
            "type": "hello",
            "role": "dsh",
            "identity": ID,
            "pid": 4242,
            "sessions": ["dsh-s1"],
            "catalog": ["dsh-s1", "dsh-s2", "dsh-cat-only"]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let _ = text_frames(&mut ws, Duration::from_millis(150)).await;
    let listed = agent_ids(&c, &base).await;
    assert!(listed.contains(&"dsh-s1".to_string()) && !listed.contains(&"dsh-s2".to_string()), "{listed:?}");
    let (s2_code, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({ "target": "dsh-s2", "message": "closed-session", "identity": ID, "autoHeal": false }),
    )
    .await;
    assert_eq!(s2_code, 409);

    // R3-04 part 2: record a pre-native failed message to dsh-s1 (attemptCount=1), then remove dsh-s1 from sessions & catalog
    let m = stored_message("conv-dsh-r304", "msg-dsh-r304", "dsh-s1", None);
    state.store.create_message(m).unwrap();
    state
        .record_and_broadcast_ack(oab_protocol::compat::ChannelAck {
            refusal: Some(oab_protocol::compat::RefusalProof::NotQueued(1)),
            conversation_id: "conv-dsh-r304".into(),
            message_id: "msg-dsh-r304".into(),
            state: oab_protocol::compat::ChannelDeliveryState::Failed,
            actor_id: "dsh-s1".into(),
            actor_type: "bridge".into(),
            timestamp: oab_store::now_ms(),
            detail: Some(format!(
                "{} target offline",
                oab_protocol::compat::PRE_NATIVE_FAILURE
            )),
            attempt_count: Some(1),
        }).await
        .unwrap();

    ws.send(WsMsg::Text(
        json!({
            "type": "hello",
            "role": "dsh",
            "identity": ID,
            "pid": 4242,
            "sessions": [],
            "catalog": []
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let _ = text_frames(&mut ws, Duration::from_millis(150)).await;
    assert!(!agent_ids(&c, &base).await.contains(&"dsh-s1".to_string()));

    let st: Value = c
        .get(format!("{base}/channel/messages/conv-dsh-r304/msg-dsh-r304/status?identity={ID}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["resendable"], false, "{st}");
    let (resend_code, _) = post_status(
        &c,
        format!("{base}/channel/messages/conv-dsh-r304/msg-dsh-r304/resend?identity={ID}"),
        json!({}),
    )
    .await;
    assert_eq!(resend_code, 409);
    assert_eq!(
        state.store.get_message("msg-dsh-r304").unwrap().unwrap().attempt_count,
        Some(1)
    );
}

#[tokio::test]
async fn r4_r3_01_opus_11_and_r3_03_auto_reply_destination_binding_and_session_info() {
    let (base, _state, _root) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, "client-claude-asker", "claude", "sid-asker", ID).await;
    register(&c, &base, "client-claude-replier", "claude", "sid-replier", ID).await;
    register(&c, &base, "client-claude-bystander", "claude", "sid-bystander", ID).await;
    let mut ws_asker = identify(&base, "client-claude-asker").await;
    let mut ws_replier = identify(&base, "client-claude-replier").await;
    let mut ws_bystander = identify(&base, "client-claude-bystander").await;

    // 1. R3-01: Question followed by expectsResponse=false notification in same thread
    let (q_code, q_body) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": "sid-replier",
            "fromAgentId": "client-claude-asker",
            "message": "pending-question",
            "expectsResponse": true,
            "identity": ID,
            "autoHeal": false
        }),
    )
    .await;
    assert_eq!(q_code, 201);
    let conv_id = q_body["message"]["conversationId"].as_str().unwrap().to_string();
    let q_id = q_body["message"]["messageId"].as_str().unwrap().to_string();

    let (fyi_code, _) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": "sid-replier",
            "fromAgentId": "client-claude-asker",
            "conversationId": conv_id,
            "message": "later-fyi-notice",
            "expectsResponse": false,
            "identity": ID,
            "autoHeal": false
        }),
    )
    .await;
    assert_eq!(fyi_code, 201);
    let _ = channel_frames(&mut ws_replier, Duration::from_millis(150)).await;

    // Auto-reply by conversationId (no replyTo) picks `q_id` instead of failing 409 on the FYI notice
    let (rep_code, rep_body) = post_status(
        &c,
        format!("{base}/api/v1/reply"),
        json!({
            "conversationId": conv_id,
            "fromAgentId": "client-claude-replier",
            "message": "answer-to-q1",
            "identity": ID
        }),
    )
    .await;
    assert_eq!(rep_code, 201, "{rep_body}");
    assert_eq!(rep_body["message"]["replyTo"], q_id);
    assert_eq!(channel_frames(&mut ws_asker, Duration::from_millis(200)).await.len(), 1);

    // 2. OPUS-11: Explicit mismatched `agentId` on reply is rejected (409), bystander gets nothing, question stays pending
    let (_, q2_body) = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({
            "sessionId": "sid-replier",
            "fromAgentId": "client-claude-asker",
            "message": "question-2",
            "expectsResponse": true,
            "identity": ID,
            "autoHeal": false
        }),
    )
    .await;
    let q2_id = q2_body["message"]["messageId"].as_str().unwrap().to_string();
    let _ = channel_frames(&mut ws_replier, Duration::from_millis(150)).await;

    let (bad_rep, _) = post_status(
        &c,
        format!("{base}/api/v1/reply"),
        json!({
            "conversationId": conv_id,
            "replyTo": q2_id,
            "agentId": "client-claude-bystander",
            "fromAgentId": "client-claude-replier",
            "message": "misdirected-answer",
            "identity": ID
        }),
    )
    .await;
    assert_eq!(bad_rep, 409);
    assert!(channel_frames(&mut ws_bystander, Duration::from_millis(150)).await.is_empty());
    let q2_st: Value = c
        .get(format!("{base}/channel/messages/{conv_id}/{q2_id}/status?identity={ID}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(q2_st["lastAckState"], "answered", "{q2_st}");

    // 3. R3-03: Non-default namespace `session_info` returns native `sessionId` and updates only that namespace
    let rpc = c
        .post(format!("{base}/mcp"))
        .header("x-oab-agent-id", "client-claude-asker")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "session_info",
                "arguments": { "identity": ID, "name": "asker-renamed" }
            }
        }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let text = mcp_text(&rpc["result"]);
    assert!(text.contains("\"sessionId\": \"sid-asker\""), "{text}");
    assert!(text.contains(&format!("\"identity\": \"{ID}\"")), "{text}");
    assert!(text.contains("\"name\": \"asker-renamed\""), "{text}");
}

/// Multi-session WS (`identify_sessions`) allows sibling sessions in the same desktop host
/// (Antigravity multi-cascade / OpenCode 2.x) to coexist without retiring each other, while
/// still enforcing AST-03 ownership isolation against other connections.
#[tokio::test]
async fn multi_session_identify_sessions_coexistence_and_ast03_isolation() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let aid_a = "client-antigravity-multi-a";
    let aid_b = "client-antigravity-multi-b";
    register(&c, &base, aid_a, "antigravity", "cas-multi-a", ID).await;
    register(&c, &base, aid_b, "antigravity", "cas-multi-b", ID).await;

    let ws_url = format!("{}/ws", base.replacen("http", "ws", 1));
    let (mut ws1, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let _ = text_frames(&mut ws1, Duration::from_millis(80)).await;

    // Claim A, then claim [A, B] -> both must stay live on ws1!
    ws1.send(WsMsg::Text(
        json!({ "type": "identify_sessions", "agentIds": [aid_a] }).to_string().into(),
    ))
    .await
    .unwrap();
    let _ = text_frames(&mut ws1, Duration::from_millis(80)).await;

    ws1.send(WsMsg::Text(
        json!({ "type": "identify_sessions", "agentIds": [aid_a, aid_b] }).to_string().into(),
    ))
    .await
    .unwrap();
    let acks = text_frames(&mut ws1, Duration::from_millis(120)).await;
    assert!(
        acks.iter().any(|raw| {
            serde_json::from_str::<Value>(raw).is_ok_and(|f| {
                f["type"] == "identified_sessions"
                    && f["agentIds"].as_array().is_some_and(|arr| arr.len() == 2)
            })
        }),
        "{acks:?}"
    );
    assert!(state.is_agent_ws_live(aid_a).await);
    assert!(state.is_agent_ws_live(aid_b).await);

    // Send messages to BOTH A and B concurrently -> neither retired the other
    let (code_a, body_a) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "sender-1", "toAgentId": aid_a, "content": "msg-for-a", "identity": ID }),
    )
    .await;
    assert_eq!(code_a, 201, "{body_a}");
    let (code_b, body_b) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({ "fromAgentId": "sender-1", "toAgentId": aid_b, "content": "msg-for-b", "identity": ID }),
    )
    .await;
    assert_eq!(code_b, 201, "{body_b}");

    let delivered = channel_frames(&mut ws1, Duration::from_millis(400)).await;
    assert_eq!(delivered.len(), 2, "{delivered:?}");
    assert!(delivered.iter().any(|m| m["data"]["toAgentId"] == aid_a && m["data"]["content"] == "msg-for-a"));
    assert!(delivered.iter().any(|m| m["data"]["toAgentId"] == aid_b && m["data"]["content"] == "msg-for-b"));

    // AST-03: second connection cannot steal aid_a via identify_sessions
    let (mut ws2, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let _ = text_frames(&mut ws2, Duration::from_millis(80)).await;
    ws2.send(WsMsg::Text(
        json!({ "type": "identify_sessions", "agentIds": [aid_a] }).to_string().into(),
    ))
    .await
    .unwrap();
    let ws2_frames = text_frames(&mut ws2, Duration::from_millis(150)).await;
    assert!(
        ws2_frames
            .iter()
            .any(|raw| serde_json::from_str::<Value>(raw).is_ok_and(|f| f["type"] == "error")),
        "{ws2_frames:?}"
    );
    assert!(state.is_agent_ws_live(aid_a).await);

    // Updating ws1 set to [aid_a] retires aid_b while keeping aid_a live
    ws1.send(WsMsg::Text(
        json!({ "type": "identify_sessions", "agentIds": [aid_a] }).to_string().into(),
    ))
    .await
    .unwrap();
    let _ = text_frames(&mut ws1, Duration::from_millis(120)).await;
    assert!(state.is_agent_ws_live(aid_a).await);
    assert!(!state.is_agent_ws_live(aid_b).await);
}

#[tokio::test]
async fn mcp_post_decodes_encoded_utf8_caller_name() {
    let (base, state, _d) = server().await;
    let c = reqwest::Client::new();
    let sender = "client-antigravity-cn-sender";
    let receiver = "client-claude-cn-receiver";
    register(&c, &base, sender, "antigravity", "cas-cn-1", ID).await;
    register(&c, &base, receiver, "claude-code", "sid-cn-2", ID).await;

    let mut ws_rx = identify(&base, receiver).await;
    let encoded_name = oab_protocol::mcp::encode_header_utf8("Fastsh 项目优化分析");
    let rpc = c
        .post(format!("{base}/mcp"))
        .header(oab_protocol::mcp::HEADER_AGENT_ID, sender)
        .header(oab_protocol::mcp::HEADER_AGENT_NAME_ENCODED, &encoded_name)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "send",
                "arguments": {
                    "identity": ID,
                    "target": receiver,
                    "message": "hello unicode caller"
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rpc.status(), 200);
    let body: Value = rpc.json().await.unwrap();
    assert_ne!(body["result"]["isError"].as_bool(), Some(true), "{body}");

    let frames = channel_frames(&mut ws_rx, Duration::from_millis(300)).await;
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0]["data"]["fromAgentName"], "Fastsh 项目优化分析");
    let conv_id = frames[0]["data"]["conversationId"].as_str().unwrap();
    let conv = state.store.get_conversation(conv_id).unwrap().unwrap();
    assert_eq!(conv.messages[0].from_agent_name.as_deref(), Some("Fastsh 项目优化分析"));
}

#[tokio::test]
async fn stress_500_sequential_and_500_concurrent_db_writes_via_queue() {
    let (_base, state, _d) = server().await;

    let seq_start = std::time::Instant::now();
    for i in 0..500_usize {
        let sid = format!("stress-seq-{i}");
        let ts = (i + 1) as i64;
        state
            .db(move |s| s.session_activity(ID, "claude", &sid, ts))
            .await
            .unwrap();
    }
    let seq_elapsed = seq_start.elapsed();

    let conc_start = std::time::Instant::now();
    let futs = (0..500_usize).map(|i| {
        let state = Arc::clone(&state);
        async move {
            let sid = format!("stress-conc-{i}");
            let ts = (i + 1) as i64;
            state
                .db(move |s| s.session_activity(ID, "codex", &sid, ts))
                .await
        }
    });
    for res in futures_util::future::join_all(futs).await {
        res.unwrap();
    }
    let conc_elapsed = conc_start.elapsed();

    // Realistic fire-and-forget burst through `DatabaseQueue::enqueue` (queue capacity 128)
    for i in 0..64_usize {
        let sid = format!("stress-enq-{i}");
        let ts = (i + 1) as i64;
        state
            .enqueue(move |s| {
                s.session_activity(ID, "opencode", &sid, ts)?;
                Ok(())
            })
            .unwrap();
    }
    let count: i64 = state
        .db(|s| {
            let mut total = 0_i64;
            for (client, prefix, n) in [
                ("claude", "stress-seq-", 500_usize),
                ("codex", "stress-conc-", 500_usize),
                ("opencode", "stress-enq-", 64_usize),
            ] {
                for i in 0..n {
                    if s.session_clock(ID, client, &format!("{prefix}{i}"), 0)?.0 > 0 {
                        total += 1;
                    }
                }
            }
            Ok(total)
        })
        .await
        .unwrap();
    assert_eq!(count, 1064);
    eprintln!(
        "[stress-db] 500 sequential={:?}, 500 concurrent={:?}, 64 queued verified",
        seq_elapsed, conc_elapsed
    );
}
