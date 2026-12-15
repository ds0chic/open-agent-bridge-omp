//! Real Hub REST/MCP + loopback WebSocket routes with disposable SQLite clocks.
//! Session IDs and transports are synthetic. No native process or account is touched.
use super::*;
use oab_store::now_ms;

const AGE: i64 = 181 * 60 * 1000;
const WEEK: i64 = 7 * 24 * 60 * 60 * 1000;
const AID: &str = "client-omp-life";
const SID: &str = "native-session-123456789";

async fn client_ws(base: &str, ids: &[&str]) -> Ws {
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{}/ws", base.replacen("http", "ws", 1)))
            .await
            .unwrap();
    let frame = json!({"type":"identify_sessions","agentIds":ids});
    ws.send(WsMsg::Text(frame.to_string().into()))
        .await
        .unwrap();
    assert_eq!(
        next(&mut ws, "identified_sessions").await["agentIds"],
        json!(ids)
    );
    ws
}

async fn next(ws: &mut Ws, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Ok(WsMsg::Text(t))) = ws.next().await {
            let value: Value = serde_json::from_str(&t).unwrap();
            assert_ne!(value["type"], "error", "{value}");
            if value["type"] == kind {
                return value;
            }
        }
        panic!("socket closed while waiting for {kind}")
    })
    .await
    .expect("websocket signal, not fixed sleep")
}

async fn filtered(c: &reqwest::Client, base: &str, state: &str) -> Vec<Value> {
    c.get(format!(
        "{base}/api/v1/sessions?identity={ID}&state={state}"
    ))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap()
}

async fn wake(c: &reqwest::Client, base: &str, target: &str) -> Value {
    c.post(format!("{base}/api/v1/sessions/wake"))
        .json(&json!({"target":target,"identity":ID}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn idle_policy_real_registry_to_mcp_wake_to_direct_delivery() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let last = now_ms() - AGE;
    state.store.session_activity(ID, "omp", SID, last).unwrap();
    register(&c, &base, AID, "omp", SID, ID).await;
    assert!(
        filtered(&c, &base, "sleeping").await.is_empty(),
        "registration without a WS is offline"
    );
    assert!(wake(&c, &base, AID).await["error"].is_string());
    let mut ws = client_ws(&base, &[AID]).await;
    register(&c, &base, AID, "omp", SID, ID).await;
    c.post(format!("{base}/agents/{AID}/heartbeat"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let rows = filtered(&c, &base, "sleeping").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let l = &rows[0]["lifecycle"];
    assert_eq!(
        l,
        &json!({"state":"sleeping","wakeable":true,"lastActivityAt":last})
    );
    assert_eq!(rows[0]["bridgeState"], "online");
    assert_eq!(state.online_session_count_fast().await, 0);
    let status = state.server_status(ID).await.unwrap();
    assert_eq!(
        (
            status.counts.online,
            status.counts.sleeping,
            status.counts.deep_sleep
        ),
        (0, 1, 0)
    );
    let result = mcp(
        &c,
        &base,
        "find_sessions",
        json!({"identity":ID,"state":"sleeping","view":"pick","query":SID}),
    )
    .await;
    let pick: Vec<Value> = serde_json::from_str(&mcp_text(&result)).unwrap();
    assert_eq!(pick.len(), 1);
    assert_eq!(pick[0]["agentId"], AID);
    assert!(pick[0].get("processChain").is_none());
    for target in [AID, SID] {
        let body =
            json!({"target":target,"identity":ID,"message":"must never replay","autoHeal":true});
        let denied = mcp(&c, &base, "send", body).await;
        assert_eq!(denied["isError"], true, "{denied}");
        assert!(mcp_text(&denied).contains("wake_session"));
    }
    let denied = c.post(format!("{base}/channel/messages"))
        .json(&json!({"identity":ID,"fromAgentId":"tester","toAgentId":AID,"content":"blocked compat"}))
        .send().await.unwrap();
    assert_eq!(denied.status().as_u16(), 409);
    let broadcast = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({"identity":ID,"message":"ignore sleepers","broadcast":true}))
        .send()
        .await
        .unwrap();
    assert!(broadcast.status().is_success() || broadcast.status().as_u16() == 409);
    assert_eq!(stored_conversations(&state), 0);
    for target in [
        "client-omp",
        "local::client-omp-life",
        "peer::client-omp-life",
        SID,
        "*",
    ] {
        assert!(
            wake(&c, &base, target).await["error"].is_string(),
            "{target}"
        );
    }
    let denied = mcp(
        &c,
        &base,
        "wake_session",
        json!({"identity":"other","target":AID}),
    )
    .await;
    assert_eq!(denied["isError"], true);
    for args in [
        json!({"target":AID,"identity":ID,"all":true}),
        json!({"target":AID,"identity":ID,"command":"no"}),
    ] {
        assert_eq!(mcp(&c, &base, "wake_session", args).await["isError"], true);
    }
    let routed = c
        .post(format!("{base}/api/v1/sessions/wake"))
        .header("forwarded", "for=192.0.2.1")
        .json(&json!({"target":AID,"identity":ID}))
        .send()
        .await
        .unwrap();
    assert_eq!(routed.status().as_u16(), 403);
    let actor = "client-codex-caller";
    register(&c, &base, actor, "codex", "fresh-dispatcher", ID).await;
    let _other_ws = client_ws(&base, &[actor]).await;
    let call = |id: &str| {
        c.post(format!("{base}/mcp"))
        .header("x-oab-agent-id",id)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wake_session","arguments":{"target":AID,"identity":ID}}}))
    };
    let denied: Value = call("unregistered")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(denied["result"]["isError"], true, "{denied}");
    let result: Value = call(actor).send().await.unwrap().json().await.unwrap();
    assert!(
        mcp_text(&result["result"]).contains("Routing reactivated"),
        "{result}"
    );
    let repeated = wake(&c, &base, AID).await;
    assert_eq!(repeated, json!({"ok":true,"changed":false,"agentId":AID}));
    assert!(filtered(&c, &base, "sleeping").await.is_empty());
    assert_eq!(filtered(&c, &base, "active").await.len(), 2);
    assert_eq!(stored_conversations(&state), 0);
    let send = mcp(
        &c,
        &base,
        "send",
        json!({"identity":ID,"target":AID,"message":"only this request"}),
    )
    .await;
    assert_ne!(send["isError"], true, "{send}");
    let frame = next(&mut ws, "channel.message").await;
    assert_eq!(frame["data"]["content"], "only this request");
    assert_eq!(frame["data"]["meta"]["targetSessionId"], SID);
    assert_eq!(stored_conversations(&state), 1);
    assert!(state.store.session_activity(ID, "omp", SID, 0).unwrap() > last);
}

#[tokio::test]
async fn all_registered_adapters_share_one_exact_id_route_without_bulk_wake() {
    let (base, state, _tmp) = server().await;
    let c = reqwest::Client::new();
    let cases = [
        ("client-claude-1", "claude"),
        ("client-omp-1", "omp"),
        ("client-codex-1", "codex"),
        ("client-opencode-1", "opencode"),
        ("client-grok-1", "grok"),
        ("client-antigravity-1", "antigravity"),
        ("client-custom-1", "future-adapter"),
    ];
    let ids: Vec<&str> = cases.iter().map(|(id, _)| *id).collect();
    for (id, client) in cases {
        let native = format!("{id}-native");
        state
            .store
            .session_activity(ID, client, &native, now_ms() - WEEK)
            .unwrap();
        register(&c, &base, id, client, &native, ID).await;
    }
    let mut ws = client_ws(&base, &ids).await;
    let deep = filtered(&c, &base, "deep_sleep").await;
    assert_eq!(deep.len(), ids.len(), "{deep:?}");
    assert!(filtered(&c, &base, "active").await.is_empty());
    for (i, id) in ids.iter().enumerate() {
        let (a, b) = tokio::join!(wake(&c, &base, id), wake(&c, &base, id));
        assert_eq!(a["agentId"], *id);
        assert_eq!(b["agentId"], *id);
        assert_ne!(a["changed"], b["changed"]);
        assert_eq!(filtered(&c, &base, "active").await.len(), i + 1);
        assert_eq!(
            filtered(&c, &base, "deep_sleep").await.len(),
            ids.len() - i - 1
        );
        let res = mcp(
            &c,
            &base,
            "send",
            json!({"target":id,"identity":ID,"message":"fresh after logical wake"}),
        )
        .await;
        assert_ne!(res["isError"], true, "{res}");
        assert_eq!(
            next(&mut ws, "channel.message").await["data"]["toAgentId"],
            *id
        );
    }
    ws.send(WsMsg::Text(
        json!({"type":"identify_sessions","agentIds":[]})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    next(&mut ws, "identified_sessions").await;
    for id in ids {
        assert!(wake(&c, &base, id).await["error"].is_string());
    }
    assert!(filtered(&c, &base, "active").await.is_empty());
    assert!(filtered(&c, &base, "deep_sleep").await.is_empty());
}

#[tokio::test]
async fn dsh_real_open_session_can_sleep_but_catalog_ownership_cannot_wake_it() {
    let (base, state, _tmp) = server().await;
    let c = reqwest::Client::new();
    let id = "dsh-test-open";
    state
        .store
        .session_activity(ID, "dsh", id, now_ms() - AGE)
        .unwrap();
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{}/ws", base.replacen("http", "ws", 1)))
            .await
            .unwrap();
    let hello = json!({"type":"hello","identity":ID,"sessions":[id],"catalog":["historical"]});
    ws.send(WsMsg::Text(hello.to_string().into()))
        .await
        .unwrap();
    next(&mut ws, "welcome").await;
    assert_eq!(filtered(&c, &base, "sleeping").await.len(), 1);
    assert!(wake(&c, &base, "historical").await["error"].is_string());
    assert_eq!(state.online_session_count_fast().await, 0);
    assert_eq!(
        mcp(
            &c,
            &base,
            "send",
            json!({"identity":ID,"target":id,"message":"blocked"})
        )
        .await["isError"],
        true
    );
    assert_eq!(wake(&c, &base, id).await["changed"], true);
    assert_eq!(state.online_session_count_fast().await, 1);
    let send = mcp(
        &c,
        &base,
        "send",
        json!({"identity":ID,"target":id,"message":"explicitly awake"}),
    )
    .await;
    assert_ne!(send["isError"], true, "{send}");
    assert_eq!(
        next(&mut ws, "deliver").await["message"]["content"],
        "explicitly awake"
    );
    ws.send(WsMsg::Text(
        json!({"type":"catalog","sessions":[],"catalog":[id]})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    next(&mut ws, "welcome").await;
    assert!(wake(&c, &base, id).await["error"].is_string());
    assert!(filtered(&c, &base, "active").await.is_empty());
}

#[tokio::test]
async fn timer_notifies_once_and_offline_stale_unbound_are_not_sleepers() {
    let (base, state, _tmp) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, AID, "omp", SID, ID).await;
    register(&c, &base, "client-unbound", "opencode", "", ID).await;
    let _ws = client_ws(&base, &[AID, "client-unbound"]).await;
    assert!(wake(&c, &base, "client-unbound").await["error"].is_string());
    assert_eq!(filtered(&c, &base, "active").await.len(), 1);
    let mut ev = state.event_tx.subscribe();
    {
        let mut entries = state.agents.write().await;
        entries
            .get_mut(AID)
            .unwrap()
            .lifecycle
            .as_mut()
            .unwrap()
            .last_activity_at = now_ms() - AGE;
    }
    assert_eq!(filtered(&c, &base, "sleeping").await.len(), 1);
    crate::sweep_expired_once(&state).await.unwrap();
    assert_eq!(ev.try_recv().unwrap().event.event_type, "session.lifecycle");
    crate::sweep_expired_once(&state).await.unwrap();
    assert!(ev.try_recv().is_err());
    state
        .agents
        .write()
        .await
        .get_mut(AID)
        .unwrap()
        .last_heartbeat = now_ms() - 61000;
    assert!(filtered(&c, &base, "sleeping").await.is_empty());
    assert!(wake(&c, &base, AID).await["error"].is_string());
    c.post(format!("{base}/agents/{AID}/heartbeat"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(filtered(&c, &base, "sleeping").await.len(), 1);
    let bad = c
        .get(format!("{base}/api/v1/sessions?state=bogus"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status().as_u16(), 400);
    assert_eq!(
        mcp(&c, &base, "find_sessions", json!({"state":"bogus"})).await["isError"],
        true
    );
}

#[tokio::test]
async fn persisted_clock_does_not_create_offline_catalog_and_never_promotes_on_reconnect() {
    let (base, state, _tmp) = server().await;
    let c = reqwest::Client::new();
    let last = now_ms() - WEEK;
    state.store.session_activity(ID, "omp", SID, last).unwrap();
    assert!(state.discover_sessions(ID).await.unwrap().is_empty());
    let reopened = BridgeStore::open(state.store.db_path()).unwrap();
    assert_eq!(
        reopened.session_activity(ID, "omp", SID, now_ms()).unwrap(),
        last
    );
    assert!(
        reopened
            .session_activity("other", "omp", SID, now_ms())
            .unwrap()
            > last
    );
    assert!(
        reopened
            .session_activity(ID, "codex", SID, now_ms())
            .unwrap()
            > last
    );
    register(&c, &base, AID, "omp", SID, ID).await;
    let mut ws = client_ws(&base, &[AID]).await;
    assert_eq!(filtered(&c, &base, "deep_sleep").await.len(), 1);
    let owner = state.agent_ws.read().await[AID];
    ws.send(WsMsg::Text(
        json!({"type":"identify_sessions","agentIds":[]})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    next(&mut ws, "identified_sessions").await;
    assert!(wake(&c, &base, AID).await["error"].is_string());
    register(&c, &base, AID, "omp", SID, ID).await;
    let _successor = client_ws(&base, &[AID]).await;
    state.release_agent_connection(AID, owner).await;
    assert_eq!(filtered(&c, &base, "deep_sleep").await.len(), 1);
    assert_eq!(wake(&c, &base, AID).await["changed"], true);
    let activated = reopened.session_activity(ID, "omp", SID, 0).unwrap();
    assert!(activated > last);
    assert_eq!(wake(&c, &base, AID).await["changed"], false);
    assert_eq!(
        reopened.session_activity(ID, "omp", SID, 0).unwrap(),
        activated
    );
}

#[tokio::test]
async fn unregistered_dsh_connection_cannot_override_sleep_by_old_hello() {
    let (base, state, _tmp) = server().await;
    let c = reqwest::Client::new();
    let aid = "dsh-retired";
    state
        .store
        .session_activity(ID, "dsh", aid, now_ms() - AGE)
        .unwrap();
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{}/ws", base.replacen("http", "ws", 1)))
            .await
            .unwrap();
    ws.send(WsMsg::Text(
        json!({"type":"hello","identity":ID,"sessions":[aid]})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    next(&mut ws, "welcome").await;
    assert_eq!(state.deregister_agent_ids(&[aid.into()]).await, 1);
    assert!(wake(&c, &base, aid).await["error"].is_string());
    assert_eq!(
        mcp(
            &c,
            &base,
            "send",
            json!({"identity":ID,"target":aid,"message":"no fallback"})
        )
        .await["isError"],
        true
    );
    assert_eq!(stored_conversations(&state), 0);
}

#[tokio::test]
async fn sleeping_replies_retries_and_legacy_broadcast_do_not_auto_wake() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    register(&c, &base, AID, "omp", SID, ID).await;
    let mut events = state.event_tx.subscribe();
    let mut sleeping = client_ws(&base, &[AID]).await;
    assert_eq!(
        events.try_recv().unwrap().event.event_type,
        "session.lifecycle"
    );
    // Real traffic refreshes the idle clock while active.
    let prior = now_ms() - 60000;
    state
        .agents
        .write()
        .await
        .get_mut(AID)
        .unwrap()
        .lifecycle
        .as_mut()
        .unwrap()
        .last_activity_at = prior;
    let (status, msg) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({
            "fromAgentId":"operator","identity":ID, "toAgentId":AID,"content":"before sleep"
        }),
    )
    .await;
    assert_eq!(status, 201);
    next(&mut sleeping, "channel.message").await;
    assert!(
        state.agents.read().await[AID]
            .lifecycle
            .unwrap()
            .last_activity_at
            > prior
    );
    let retry_id = msg["messageId"].as_str().unwrap();
    let conv = msg["conversationId"].as_str().unwrap();
    state.record_and_broadcast_ack(serde_json::from_value(json!({
        "conversationId":conv, "messageId":retry_id, "actorId":AID, "actorType":"bridge",
        "state":"failed","attemptCount":1,"timestamp":now_ms(), "detail":"delivery_failed_pre_native: synthetic"
    })).unwrap()).unwrap();
    let (_, original) = post_status(&c, format!("{base}/channel/messages"), json!({
        "fromAgentId":AID, "identity":ID, "toAgentId":"operator","content":"question","expectsResponse":true
    })).await;
    state
        .agents
        .write()
        .await
        .get_mut(AID)
        .unwrap()
        .lifecycle
        .as_mut()
        .unwrap()
        .last_activity_at = now_ms() - AGE;
    let (status, reason) = post_status(&c,format!("{base}/api/v1/reply"),json!({
        "fromAgentId":"operator", "identity":ID, "agentId":AID,
        "replyTo":original["messageId"], "conversationId":original["conversationId"],"message":"blocked"
    })).await;
    assert_eq!(status, 409, "{reason}");
    assert!(reason.to_string().contains("wake_session"), "{reason}");
    let result = state.resend(conv, retry_id, Some(ID)).await;
    assert!(result.is_err());
    assert_eq!(
        state
            .store
            .get_message(retry_id)
            .unwrap()
            .unwrap()
            .attempt_count,
        Some(1)
    );
    let actor = "client-codex-other";
    register(&c, &base, actor, "codex", "second-sid", ID).await;
    let mut ready = client_ws(&base, &[actor]).await;
    let (status, _) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({
            "fromAgentId":"operator","identity":ID, "content":"active only"
        }),
    )
    .await;
    assert_eq!(status, 201);
    assert_eq!(
        next(&mut ready, "channel.message").await["data"]["content"],
        "active only"
    );
    // A real WS barrier instead of relying on a fixed delay.
    assert_eq!(wake(&c, &base, AID).await["changed"], true);
    let (_, _) = post_status(
        &c,
        format!("{base}/channel/messages"),
        json!({
            "fromAgentId":"operator", "identity":ID, "toAgentId":AID,"content":"after explicit wake"
        }),
    )
    .await;
    assert_eq!(
        next(&mut sleeping, "channel.message").await["data"]["content"],
        "after explicit wake"
    );
}

#[tokio::test]
async fn rollback_after_first_observation_and_database_reopen_cannot_clear_either_tier() {
    use std::sync::atomic::Ordering;
    let (base, state, dir) = server().await;
    let c = reqwest::Client::new();
    let first = 1_800_000_000_000;
    state.test_activity_clock.store(first, Ordering::Relaxed);
    register(&c, &base, AID, "omp", SID, ID).await;
    let _ws = client_ws(&base, &[AID]).await;
    state
        .test_activity_clock
        .store(first + 180 * 60 * 1000, Ordering::Relaxed);
    let denied = mcp(
        &c,
        &base,
        "send",
        json!({"identity":ID,"target":AID,"message":"blocked"}),
    )
    .await;
    assert_eq!(denied["isError"], true);
    state
        .test_activity_clock
        .store(first - 1000, Ordering::Relaxed);
    assert_eq!(filtered(&c, &base, "sleeping").await.len(), 1);
    register(&c, &base, AID, "omp", SID, ID).await;
    assert_eq!(filtered(&c, &base, "sleeping").await.len(), 1);
    state
        .test_activity_clock
        .store(first + WEEK, Ordering::Relaxed);
    assert_eq!(filtered(&c, &base, "deep_sleep").await.len(), 1);
    state
        .test_activity_clock
        .store(first - 1000, Ordering::Relaxed);
    assert_eq!(filtered(&c, &base, "deep_sleep").await.len(), 1);
    assert_eq!(stored_conversations(&state), 0);
    let reg = state.agents.read().await[AID].registration.clone();
    let reopened = Arc::new(BridgeStore::open(state.store.db_path()).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let restored = AppState::new_isolated(reopened, tx, dir.path().to_path_buf());
    restored
        .test_activity_clock
        .store(first - 1000, Ordering::Relaxed);
    restored.register_agent(reg).await.unwrap();
    assert_eq!(
        restored.agents.read().await[AID].lifecycle.unwrap().state,
        oab_protocol::api::LifecycleState::DeepSleep
    );
    assert_eq!(wake(&c, &base, AID).await["changed"], true);
    assert_eq!(
        restored.store.session_clock(ID, "omp", SID, 0).unwrap(),
        (first - 1000, 0)
    );
    assert_eq!(filtered(&c, &base, "active").await.len(), 1);
}

#[tokio::test]
async fn broadcast_fanout_does_not_extend_any_clock_but_direct_send_does() {
    use std::sync::atomic::Ordering;
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let ids = [AID, "client-omp-two", "client-omp-three"];
    let sids = [SID, "native-2", "native-3"];
    state.test_activity_clock.store(1000, Ordering::Relaxed);
    for (aid, sid) in ids.iter().zip(sids) {
        register(&c, &base, aid, "omp", sid, ID).await;
    }
    let _ws = client_ws(&base, &ids).await;
    let clocks = || sids.map(|sid| state.store.session_activity(ID, "omp", sid, 0).unwrap());
    assert_eq!(clocks(), [1000; 3]);
    state.test_activity_clock.store(2000, Ordering::Relaxed);
    let response: Value = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({"identity":ID,"message":"ambient","fromAgentId":AID,"broadcast":true}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        response["deliveries"].as_array().unwrap().len(),
        2,
        "{response}"
    );
    assert_eq!(clocks(), [1000; 3]);
    c.post(format!("{base}/api/v1/send"))
        .json(&json!({"identity":ID,"message":"direct","fromAgentId":AID,"target":ids[1]}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(clocks(), [2000, 2000, 1000]);
}

async fn mount_sleeping(state: &AppState, aid: &str, client: &str, sid: &str) {
    use crate::state::SurrogateTarget;
    use oab_connectors::DeliveryEndpoint;
    use oab_sys::proc_tree::ProcessOwner;
    let pid = std::process::id();
    let owner = ProcessOwner::capture(pid).unwrap();
    let endpoint = if client == "codex" {
        DeliveryEndpoint::CodexWs {
            owner,
            ws_url: "ws://127.0.0.1:1".into(),
            thread_id: sid.into(),
        }
    } else {
        DeliveryEndpoint::HostInboxPipe {
            owner,
            pipe: "test-inbox".into(),
            session_id: sid.into(),
        }
    };
    state
        .store
        .session_activity(ID, client, sid, now_ms() - AGE)
        .unwrap();
    state
        .mount_surrogate(
            aid,
            SurrogateTarget {
                mount_id: uuid::Uuid::new_v4(),
                harness: client.into(),
                endpoint,
                pid,
                identity: ID.into(),
                session_id: sid.into(),
                sidecar_path: None,
            },
            "test",
            None,
        )
        .await
        .unwrap();
}

fn set_inbox(state: &AppState, primary: &str, open: &[&str]) {
    let sessions: Vec<_> = open.iter().map(|sid| json!({"sessionId":sid})).collect();
    let reply = serde_json::from_value(json!({"sessionId":primary,"sessions":sessions})).unwrap();
    state
        .test_inbox
        .lock()
        .unwrap()
        .insert("test-inbox".into(), reply);
}

#[tokio::test]
async fn sleeping_mount_requires_exact_session_not_just_a_shared_process() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let a = "client-opencode-a";
    let b = "client-opencode-b";
    mount_sleeping(&state, a, "opencode", "tab-A").await;
    mount_sleeping(&state, b, "opencode", "tab-B").await;
    set_inbox(&state, "tab-A", &["tab-A", "tab-B"]);
    let rows = filtered(&c, &base, "sleeping").await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|r| r["lifecycle"]["wakeable"] == true));
    // A stale primary ID is not proof. The authenticated open-tab set is.
    set_inbox(&state, "tab-A", &["tab-B"]);
    let rows = filtered(&c, &base, "sleeping").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["agentId"], b);
    assert!(wake(&c, &base, a).await["error"].is_string());
    assert_eq!(wake(&c, &base, b).await["changed"], true);
    assert_eq!(
        state
            .store
            .session_clock(ID, "opencode", "tab-A", 0)
            .unwrap()
            .1,
        180 * 60 * 1000
    );
    assert_eq!(stored_conversations(&state), 0);
}

#[tokio::test]
async fn wake_rechecks_omp_and_unknown_mount_is_not_a_wakeable_route() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    mount_sleeping(&state, AID, "omp", SID).await;
    let rows = filtered(&c, &base, "sleeping").await;
    assert_eq!(rows[0]["lifecycle"]["wakeable"], false, "{rows:?}");
    assert!(wake(&c, &base, AID).await["error"].is_string());
    set_inbox(&state, SID, &[]);
    assert_eq!(
        filtered(&c, &base, "sleeping").await[0]["lifecycle"]["wakeable"],
        true
    );
    set_inbox(&state, "different", &[]);
    assert!(wake(&c, &base, AID).await["error"].is_string());
    assert!(filtered(&c, &base, "sleeping").await.is_empty());
    set_inbox(&state, SID, &[]);
    assert_eq!(wake(&c, &base, AID).await["changed"], true);
    let other = "client-codex-mount";
    mount_sleeping(&state, other, "codex", "thread").await;
    let rows = filtered(&c, &base, "sleeping").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["lifecycle"]["wakeable"], false);
    assert!(wake(&c, &base, other).await["error"].is_string());
    let healthy = state
        .list_agents_enriched(&crate::state::AgentQuery {
            healthy: Some(true),
            identity: Some(ID.into()),
            ..Default::default()
        })
        .await;
    assert!(healthy
        .iter()
        .all(|entry| entry.registration.agent_id != other));
    assert_eq!(stored_conversations(&state), 0);
}

#[tokio::test]
async fn omp_session_switch_never_reuses_a_live_ws_agent_id_for_another_session() {
    use oab_connectors::{
        omp::{omp_sidecar_path, OmpConnector},
        HarnessConnector,
    };
    use oab_sys::proc_tree::ProcessOwner;
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let pid = std::process::id();
    let path = omp_sidecar_path(pid, &state.runtime_dir_path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let write_binding = |sid: &str| {
        let mut data = serde_json::to_value(ProcessOwner::capture(pid).unwrap()).unwrap();
        data["version"] = json!(1);
        data["client"] = json!("omp");
        data["sessionId"] = json!(sid);
        std::fs::write(&path, data.to_string()).unwrap();
    };
    write_binding(SID);
    state
        .store
        .session_activity(ID, "omp", SID, now_ms() - AGE)
        .unwrap();
    register(&c, &base, AID, "omp", SID, ID).await;
    let mut reg = state
        .agents
        .read()
        .await
        .get(AID)
        .unwrap()
        .registration
        .clone();
    reg.pid = Some(pid);
    state.register_agent(reg).await.unwrap();
    let _ws = client_ws(&base, &[AID]).await;
    let live = state.list_agents_enriched(&Default::default()).await;
    assert!(live[0].lifecycle.unwrap().wakeable);
    let snap = state.capture_snapshot(live, ID);
    write_binding("new-native-session");
    // The discovery snapshot predates the switch. PID alone still cannot bind.
    let current = OmpConnector.discover_local(&snap).await;
    let row = current
        .iter()
        .find(|s| s.native_session_id.as_deref() == Some("new-native-session"))
        .unwrap();
    assert!(row.agent_id.is_none(), "{row:?}");
    assert!(filtered(&c, &base, "sleeping").await.is_empty());
    assert!(wake(&c, &base, AID).await["error"].is_string());
    assert!(state
        .offline_target_error(Some(AID), ID)
        .await
        .unwrap()
        .is_some());
    assert_eq!(stored_conversations(&state), 0);
}

#[tokio::test]
async fn a_new_client_label_cannot_duplicate_one_native_activity_key() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let successor = "client-omp-renewed";
    let sibling = "client-codex-same-sid";
    state
        .store
        .session_activity(ID, "omp", SID, now_ms() - AGE)
        .unwrap();
    register(&c, &base, AID, "omp", SID, ID).await;
    register(&c, &base, sibling, "codex", SID, ID).await;
    let _old = client_ws(&base, &[AID, sibling]).await;
    let mut renewed = state.agents.read().await[AID].registration.clone();
    renewed.agent_id = successor.into();
    renewed.client_info.as_mut().unwrap().client_name = "omp-coding-agent".into();
    state.register_agent(renewed).await.unwrap();
    let _new = client_ws(&base, &[successor]).await;
    assert!(!state.agents.read().await.contains_key(AID));
    assert!(wake(&c, &base, AID).await["error"].is_string());
    let sleepers = filtered(&c, &base, "sleeping").await;
    assert_eq!(sleepers.len(), 1);
    assert_eq!(sleepers[0]["agentId"], successor);
    assert_eq!(filtered(&c, &base, "active").await[0]["agentId"], sibling);
    assert_eq!(wake(&c, &base, successor).await["changed"], true);
    assert_eq!(filtered(&c, &base, "active").await.len(), 2);
}

#[tokio::test]
async fn active_mount_disappears_on_tab_close_and_rejects_send_before_storage() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let a = "client-opencode-closed";
    let b = "client-opencode-open";
    mount_sleeping(&state, a, "opencode", "A").await;
    mount_sleeping(&state, b, "opencode", "B").await;
    set_inbox(&state, "A", &["A", "B"]);
    assert_eq!(wake(&c, &base, a).await["changed"], true);
    assert_eq!(wake(&c, &base, b).await["changed"], true);
    assert_eq!(state.online_session_count_fast().await, 2);
    set_inbox(&state, "B", &["B"]);
    let active = filtered(&c, &base, "active").await;
    assert_eq!(active.len(), 1, "{active:?}");
    assert_eq!(active[0]["agentId"], b);
    assert_eq!(state.online_session_count_fast().await, 1);
    assert!(!state.is_agent_ws_live(a).await);
    assert!(wake(&c, &base, a).await["error"].is_string());
    for target in [a, "A"] {
        let (status, _) = post_status(
            &c,
            format!("{base}/api/v1/send"),
            json!({"identity":ID,"target":target,"autoHeal":true,"message":"do not send"}),
        )
        .await;
        assert_eq!(status, 409);
    }
    state.test_inbox.lock().unwrap().clear();
    assert_eq!(state.online_session_count_fast().await, 0);
    assert!(state
        .offline_target_error(Some(b), ID)
        .await
        .unwrap()
        .is_some());
    assert_eq!(stored_conversations(&state), 0);
    register(&c, &base, AID, "omp", SID, ID).await;
    let _ws = client_ws(&base, &[AID]).await;
    let rows: Vec<Value> = c
        .get(format!("{base}/agents?identity={ID}&transport=ws"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["agentId"], AID);
    assert_eq!(rows[0]["healthy"], true);
}

#[tokio::test]
async fn legacy_repair_codex_rechecks_the_loaded_thread_and_stops_on_unload() {
    use oab_connectors::codex::codex_binding_path;
    use oab_sys::proc_tree::ProcessOwner;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let (base, state, dir) = server().await;
    let c = reqwest::Client::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let path = codex_binding_path(&endpoint, &dir.path().join("state"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut record =
        serde_json::to_value(ProcessOwner::capture(std::process::id()).unwrap()).unwrap();
    record["version"] = json!(1);
    record["client"] = json!("codex");
    record["sessionId"] = json!(SID);
    record["endpoint"] = json!(endpoint);
    std::fs::write(&path, record.to_string()).unwrap();
    state
        .store
        .upsert_client_session_metadata("codex", ID, SID, None, None)
        .unwrap();
    state
        .store
        .session_activity(ID, "codex", SID, now_ms() - AGE)
        .unwrap();
    let loaded = Arc::new(AtomicBool::new(true));
    let forbidden = Arc::new(AtomicUsize::new(0));
    let status = Arc::clone(&loaded);
    let unwanted = Arc::clone(&forbidden);
    let fixture = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let mut initialized = false;
            while let Some(Ok(WsMsg::Text(raw))) = socket.next().await {
                let request: Value = serde_json::from_str(&raw).unwrap();
                let result = match request["method"].as_str() {
                    Some("initialize") => json!({"userAgent":"synthetic"}),
                    Some("initialized") if request.get("id").is_none() => {
                        initialized = true;
                        continue;
                    }
                    Some("thread/read") if initialized && request["params"]["threadId"] == SID => {
                        let label = if status.load(Ordering::SeqCst) {
                            "idle"
                        } else {
                            "notLoaded"
                        };
                        json!({"thread":{"id":SID,"status":{"type":label}}})
                    }
                    _ => {
                        unwanted.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                };
                let response = json!({"id":request["id"],"result":result});
                socket
                    .send(WsMsg::Text(response.to_string().into()))
                    .await
                    .unwrap();
            }
        }
    });
    let before = state.discover_sessions(ID).await.unwrap();
    assert!(before
        .iter()
        .any(|s| s.healable && s.native_session_id.as_deref() == Some(SID)));
    let (repaired, _) = state
        .heal_with_sessions(&before, Some(SID), false, false, ID)
        .await;
    assert_eq!(repaired.healed, 1, "{repaired:?}");
    let aid = repaired.results[0].agent_id.as_deref().unwrap();
    assert_eq!(filtered(&c, &base, "sleeping").await[0]["agentId"], aid);
    assert_eq!(wake(&c, &base, aid).await["changed"], true);
    assert_eq!(filtered(&c, &base, "active").await[0]["agentId"], aid);
    loaded.store(false, Ordering::SeqCst);
    assert!(filtered(&c, &base, "active").await.is_empty());
    assert!(state
        .offline_target_error(Some(aid), ID)
        .await
        .unwrap()
        .is_some());
    assert!(wake(&c, &base, aid).await["error"].is_string());
    state.deregister_agent_ids(&[aid.to_owned()]).await;
    let (denied, _) = state
        .heal_with_sessions(&before, Some(SID), false, false, ID)
        .await;
    assert_eq!(denied.healed, 0);
    assert!(!denied.results[0].ok);
    assert!(state.surrogates.read().await.is_empty());
    assert_eq!(forbidden.load(Ordering::SeqCst), 0);
    assert_eq!(stored_conversations(&state), 0);
    fixture.abort();
}

#[tokio::test]
async fn legacy_repair_antigravity_requires_mcp_not_a_shared_host_pid() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let aid = "client-antigravity-verified";
    register(&c, &base, aid, "antigravity", SID, ID).await;
    let _ws = client_ws(&base, &[aid]).await;
    let mut sessions = state.discover_sessions(ID).await.unwrap();
    let (online, _) = state
        .heal_with_sessions(&sessions, Some(SID), false, false, ID)
        .await;
    assert_eq!(online.results[0].action, "already_online");
    assert_eq!(online.healed, 0);
    state.deregister_agent_ids(&[aid.into()]).await;
    // Simulate a stale recoverable record handed to the current Hub. An
    // actual live PID is still not proof of an open cascade.
    let row = sessions
        .iter_mut()
        .find(|s| s.agent_id.as_deref() == Some(aid))
        .unwrap();
    row.agent_id = None;
    row.healthy = false;
    row.ws_connected = false;
    row.healable = true;
    row.host_pid = Some(std::process::id());
    row.bridge_state = oab_protocol::api::BridgeState::DroppedRecoverable;
    let (denied, _) = state
        .heal_with_sessions(&sessions, Some(SID), false, false, ID)
        .await;
    assert_eq!(denied.healed, 0);
    assert!(!denied.results[0].ok);
    assert!(denied.results[0]
        .detail
        .contains("Reconnect Antigravity MCP"));
    assert!(state.surrogates.read().await.is_empty());
    assert!(state.agents.read().await.is_empty());
    assert_eq!(stored_conversations(&state), 0);
}
