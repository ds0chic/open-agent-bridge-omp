use crate::router;
use crate::state::AppState;
use futures_util::{SinkExt, StreamExt};
use oab_protocol::compat::{
    AgentCapabilities, AgentCard, AgentRegistration, ChannelMessage, ChannelMessageKind,
    ClientInfo, SessionInfo, SessionTransport,
};
use oab_store::{now_ms, BridgeStore};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as ClientWsMsg;

async fn spawn_test_server() -> (String, Arc<AppState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("hub.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_path_buf());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    state.set_backend_base_url(base.clone()).await;
    let app = router(Arc::clone(&state));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (base, state, dir)
}

async fn mcp_call(client: &reqwest::Client, base: &str, name: &str, args: Value) -> Value {
    let res = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": args
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success());
    let body: Value = res.json().await.unwrap();
    body["result"].clone()
}

#[tokio::test]
async fn herdr_api_and_dsh_ws_share_same_hub() {
    let (base, state, _dir) = spawn_test_server().await;
    let client = reqwest::Client::new();

    let reg = AgentRegistration {
        agent_id: "client-claude-code-11223344".into(),
        name: "proj".into(),
        url: String::new(),
        ws_url: format!("{base}/ws"),
        port: 0,
        project_path: "C:\\work\\proj".into(),
        project_name: "proj".into(),
        project_type: "rust".into(),
        card: AgentCard {
            name: "proj".into(),
            description: String::new(),
            url: String::new(),
            version: "2.0.0".into(),
            capabilities: AgentCapabilities::default(),
            skills: vec![],
            default_input_modes: None,
            default_output_modes: None,
        },
        registered_at: now_ms(),
        entry_type: Some("client".into()),
        identity: Some("global".into()),
        client_info: Some(ClientInfo {
            client_name: "claude-code".into(),
            client_version: "2.1.231".into(),
        }),
        session: Some(SessionInfo {
            client: "claude".into(),
            id: "sess-123".into(),
            name: None,
            remarks: None,
            transport: Some(SessionTransport {
                kind: "socket".into(),
                endpoint: Some("pipe:test".into()),
            }),
        }),
        session_status: Some("bound".into()),
        pid: Some(4242),
        host: Some("test-host".into()),
    };
    let r = client
        .post(format!("{base}/agents/register"))
        .json(&reg)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);

    let ws_url = base.replacen("http", "ws", 1) + "/ws";
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    ws.send(ClientWsMsg::Text(
        json!({ "type": "identify", "agentId": "client-claude-code-11223344" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let agents: Vec<Value> = client
        .get(format!("{base}/agents?entryType=client"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["wsConnected"], true);

    // Connect a simulated DSH daemon and deliver a message to it
    let (mut dsh_ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    dsh_ws
        .send(ClientWsMsg::Text(
            json!({
                "type": "hello",
                "pid": 9999,
                "host": "test-host",
                "identity": "global",
                "processName": "dsh-daemon",
                "sessions": ["dsh-sess-1"],
                "catalog": ["dsh-sess-1"],
                "projects": { "dsh-sess-1": "C:\\work\\dsh-proj" },
                "names": { "dsh-sess-1": "dsh-main" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let mut welcomed = false;
    for _ in 0..5 {
        if let Some(Ok(ClientWsMsg::Text(txt))) = dsh_ws.next().await {
            if txt.contains("\"type\":\"welcome\"") {
                welcomed = true;
                break;
            }
        }
    }
    assert!(welcomed);

    let send_res = client
        .post(format!("{base}/channel/messages"))
        .json(&json!({
            "fromAgentId": "herdr",
            "fromAgentName": "Herdr",
            "toAgentId": "dsh-sess-1",
            "content": "ping from herdr",
            "expectsResponse": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(send_res.status(), 201);
    let created_msg: ChannelMessage = send_res.json().await.unwrap();
    assert_eq!(created_msg.kind, ChannelMessageKind::Chat);

    let mut delivered = false;
    for _ in 0..5 {
        if let Some(Ok(ClientWsMsg::Text(txt))) = dsh_ws.next().await {
            if txt.contains("\"type\":\"deliver\"") && txt.contains("ping from herdr") {
                delivered = true;
                break;
            }
        }
    }
    assert!(delivered);
    assert!(state.registry.read().await.agents.contains_key("dsh-sess-1"));
}

#[tokio::test]
async fn http_mcp_and_rest_api_full_ui_parity_workflow() {
    let (base, state, _dir) = spawn_test_server().await;
    let client = reqwest::Client::new();

    // 1. Initialize & list MCP tools
    let init = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18" }
        }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(init["result"]["serverInfo"]["name"], "open-agent-bridge");

    let tools_list = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {}
        }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let tools = tools_list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools, &oab_protocol::mcp::mcp_tool_definitions());
    assert_eq!(tools.len(), 10);

    // 2. Register two live peer sessions via WS identify
    let ws_url = base.replacen("http", "ws", 1) + "/ws";
    let (mut ws_a, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let (mut ws_b, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

    for (aid, name, sid, proj) in [
        ("client-claude-code-aaaa1111", "alpha", "s-alpha", "C:\\work\\alpha"),
        ("client-codex-bbbb2222", "beta", "s-beta", "C:\\work\\beta"),
    ] {
        let client_name = if aid.contains("claude") { "claude" } else { "codex" };
        let reg = AgentRegistration {
            agent_id: aid.into(),
            name: name.into(),
            url: String::new(),
            ws_url: ws_url.clone(),
            port: 0,
            project_path: proj.into(),
            project_name: name.into(),
            project_type: "rust".into(),
            card: AgentCard::default(),
            registered_at: now_ms(),
            entry_type: Some("client".into()),
            identity: Some("global".into()),
            client_info: Some(ClientInfo {
                client_name: client_name.into(),
                client_version: "2.0.0".into(),
            }),
            session: Some(SessionInfo {
                client: client_name.into(),
                id: sid.into(),
                name: Some(name.into()),
                remarks: None,
                transport: Some(SessionTransport {
                    kind: "ws".into(),
                    endpoint: None,
                }),
            }),
            session_status: Some("bound".into()),
            pid: Some(1111),
            host: Some("test-host".into()),
        };
        let r = client
            .post(format!("{base}/agents/register"))
            .json(&reg)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 201);
    }

    ws_a.send(ClientWsMsg::Text(
        json!({ "type": "identify", "agentId": "client-claude-code-aaaa1111" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws_b.send(ClientWsMsg::Text(
        json!({ "type": "identify", "agentId": "client-codex-bbbb2222" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // 3. Test hub_status & manage_connectors(list + setup) via HTTP MCP
    let status_res = mcp_call(&client, &base, "hub_status", json!({})).await;
    assert_eq!(status_res["isError"], Value::Null);
    assert!(status_res["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("online=2"));

    let list_conn = mcp_call(&client, &base, "manage_connectors", json!({ "action": "list" })).await;
    let conn_text = list_conn["content"][0]["text"].as_str().unwrap();
    assert!(conn_text.contains("http-mcp"));
    assert!(conn_text.contains("antigravity"));

    // Setup needs the oab CLI beside the server binary; it is covered against a
    // real server in tests/setup_http.rs.

    // 4. Test manage_session update + inspect via HTTP MCP
    let upd = mcp_call(
        &client,
        &base,
        "manage_session",
        json!({
            "action": "update",
            "target": "client-claude-code-aaaa1111",
            "name": "alpha-renamed",
            "remarks": "architect role"
        }),
    )
    .await;
    assert_eq!(upd["isError"], Value::Null);
    let sess_list: Vec<Value> = client
        .get(format!("{base}/api/v1/sessions"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sess_list
        .iter()
        .any(|s| s["name"] == "alpha-renamed" && s["remarks"] == "architect role"));

    // Only an opt-in status response includes the local discovery used in its counts.
    for (query, count) in [("", None), ("?includeSessions=true", Some(2)),
        ("?includeSessions=true&identity=elsewhere", Some(0))] {
        let status: Value = client.get(format!("{base}/api/v1/status{query}"))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(status.get("sessions").and_then(Value::as_array).map(Vec::len), count);
        assert_eq!(status["counts"]["online"], count.unwrap_or(2));
        if count == Some(2) {
            assert_eq!(status["sessions"], json!(sess_list));
        } else if count.is_none() {
            assert!(status.get("sessions").is_none());
        }
    }

    // 5. Test broadcast send via HTTP MCP -> delivers to both sessions
    let bc = mcp_call(
        &client,
        &base,
        "send",
        json!({
            "broadcast": true,
            "message": "all hands standup"
        }),
    )
    .await;
    assert_eq!(bc["isError"], Value::Null);
    assert!(bc["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("\"sentCount\": 2"));

    // Default REST/MCP payloads stay unchanged. The panel can ask for the dispatch
    // result without waiting for the native client to confirm a turn.
    for (query, expected) in [("", None), ("?includeReceipt=true", Some(json!("queued")))] {
        let response = client.post(format!("{base}/api/v1/send{query}")).json(&json!({
            "target": "client-codex-bbbb2222", "message":"contract", "expectsResponse":false
        })).send().await.unwrap();
        assert_eq!(response.status(), 201);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["ok"], true);
        assert_eq!(body["targetAgentId"], "client-codex-bbbb2222");
        assert_eq!(body["message"]["content"], "contract");
        assert_eq!(body.get("deliveryState"), expected.as_ref());
    }

    // 6. Create single inbound thread to panel and test auto-reply (`reply` with only `message`)
    let inbound = client
        .post(format!("{base}/channel/messages"))
        .json(&json!({
            "conversationId": "conv-inbound-1",
            "fromAgentId": "client-claude-code-aaaa1111",
            "fromAgentName": "alpha-renamed",
            "toAgentId": "oab-http-mcp",
            "content": "need review please",
            "expectsResponse": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(inbound.status(), 201);

    let rep = mcp_call(
        &client,
        &base,
        "reply",
        json!({ "message": "approved!", "to": "alpha" }),
    )
    .await;
    assert_eq!(rep["isError"], Value::Null);
    assert!(rep["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("client-claude-code-aaaa1111"));

    // 7. Archive and revive conversation via HTTP MCP (`channel_clear` + `channel_inbox`)
    let clear = mcp_call(
        &client,
        &base,
        "channel_clear",
        json!({ "conversationId": "conv-inbound-1" }),
    )
    .await;
    assert_eq!(clear["isError"], Value::Null);

    let archived_inbox = mcp_call(
        &client,
        &base,
        "channel_inbox",
        json!({ "includeSuppressed": true }),
    )
    .await;
    assert!(archived_inbox["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("conv-inbound-1"));

    let revive = mcp_call(
        &client,
        &base,
        "channel_clear",
        json!({ "conversationId": "conv-inbound-1", "revive": true }),
    )
    .await;
    assert_eq!(revive["isError"], Value::Null);

    // 8. Test heal_session with gc=true and manage_session remove
    let heal_res = mcp_call(&client, &base, "heal_session", json!({ "all": true, "gc": true })).await;
    assert_eq!(heal_res["isError"], Value::Null);

    let rem = mcp_call(
        &client,
        &base,
        "manage_session",
        json!({ "action": "remove", "target": "client-codex-bbbb2222" }),
    )
    .await;
    assert_eq!(rem["isError"], Value::Null);
    assert!(!state.registry.read().await.agents.contains_key("client-codex-bbbb2222"));
}

#[tokio::test]
async fn dsh_read_only_marks_the_displayed_ids_not_later_or_undisplayed_mail() {
    let (base, state, _dir) = spawn_test_server().await;
    let client = reqwest::Client::new();
    let path = format!("{base}/api/v1/sessions/me/inbox");
    let get = || client.get(format!("{path}?identity=qa&pending=false"));
    let post = |suffix: &str, body: Value| client.post(format!("{path}{suffix}?identity=qa")).json(&body);
    let insert = |id: i64, identity: &str, recipient: &str, thread: &str| {
        let msg = json!({"conversationId": thread, "messageId": id.to_string(), "fromAgentId": "sender",
            "toAgentId": recipient, "content": "question", "createdAt": id, "identity": identity,
            "expectsResponse": true, "requiresAck": true});
        state.store.create_message(serde_json::from_value(msg).unwrap()).unwrap();
    };
    for n in 1..=501 { insert(n, "qa", "me", "thread"); }
    let displayed: Vec<ChannelMessage> = get().send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let ids: Vec<_> = displayed.iter().map(|m| m.message_id.as_str()).collect();
    assert_eq!(ids.len(), 500);
    assert!(!ids.contains(&"1"));
    insert(502, "qa", "me", "thread"); // arrives after GET but before POST
    insert(503, "qa", "someone-else", "thread");
    insert(504, "other-identity", "me", "other-thread");
    insert(505, "qa", "me", "another-thread");
    let before = state.store.message_receipts("thread", "2", Some("qa")).unwrap().unwrap();
    for bad in [json!({}), json!({"messageIds": null}), json!({"messageIds": vec!["2"; 501]})] {
        assert!(post("/read", bad).send().await.unwrap().status().is_client_error());
    }
    for (body, count) in [
        (json!({"messageIds": []}), 0),
        (json!({"messageIds": ["503","504","505"], "conversationId": "thread"}), 0),
        (json!({"messageIds": ids, "conversationId": "thread"}), 500),
        (json!({"messageIds": ids}), 0),
    ] {
        let result: Value = post("/read",body).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(result["marked"], count);
    }
    let remaining: Vec<ChannelMessage> = get().send().await.unwrap().json().await.unwrap();
    assert_eq!(remaining.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(), ["505","502","1"]);
    let after = state.store.message_receipts("thread", "2", Some("qa")).unwrap().unwrap();
    assert_eq!(json!(before.message), json!(after.message));
    assert_eq!(json!(before.acknowledgements), json!(after.acknowledgements));
    assert_eq!(after.message.expects_response, Some(true));
    let result: Value = post("",json!({})).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(result["marked"], 3);
}
