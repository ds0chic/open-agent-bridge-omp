use super::*;
use crate::routes_peer::{handle_peer_sessions, PeerIdentityQuery};
use crate::tailscale::AuthorizedPeer;
use axum::extract::{Query, State};
use oab_protocol::api::PeerDeliverRequest;
use oab_protocol::compat::{
    ChannelAck, ChannelDeliveryState, ChannelMessage, ChannelMessageKind, ConversationControlView,
    RefusalProof, PRE_NATIVE_FAILURE,
};
use oab_store::now_ms;

const SLEEP_AGE: i64 = 181 * 60 * 1000;

async fn next(ws: &mut Ws, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws.next().await.unwrap().unwrap() {
                WsMsg::Text(text) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["type"] == kind {
                        return frame;
                    }
                }
                WsMsg::Ping(_) | WsMsg::Pong(_) => {}
                other => panic!("unexpected ws frame: {other:?}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for ws frame {kind}"))
}

async fn register_client(
    c: &reqwest::Client,
    base: &str,
    aid: &str,
    client: &str,
    sid: &str,
    identity: &str,
) -> Value {
    c.post(format!("{base}/agents/register"))
        .json(&json!({
            "agentId": aid,
            "name": aid,
            "entryType": "client",
            "identity": identity,
            "projectPath": "C:/tmp/proj",
            "projectName": "proj",
            "card": { "name": aid, "url": "" },
            "clientInfo": { "clientName": client, "clientVersion": "0", "pid": 4242 },
            "session": { "id": sid, "client": client },
            "sessionStatus": "bound"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn connect_stdio_ws(base: &str, agent_ids: &[&str], identity: &str) -> Ws {
    let url = format!("{}/ws?identity={identity}", base.replacen("http", "ws", 1));
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let _snap = next(&mut ws, "snapshot").await;
    ws.send(WsMsg::Text(
        json!({ "type": "identify_sessions", "agentIds": agent_ids })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ack = next(&mut ws, "identified_sessions").await;
    ws
}

#[tokio::test]
async fn smart_dormancy_auto_reactivates_point_to_point_send_and_respects_broadcast_include_idle() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let aid = "client-claude-b2-sleep";
    let sid = "sid-b2-sleep";
    state
        .store
        .session_activity(ID, "claude", sid, now_ms() - SLEEP_AGE)
        .unwrap();
    register_client(&c, &base, aid, "claude", sid, ID).await;
    let mut ws = connect_stdio_ws(&base, &[aid], ID).await;

    // Default broadcast skips sleeping sessions.
    let bc_skip = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({ "identity": ID, "message": "skip sleepers", "broadcast": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(bc_skip.status().as_u16(), 409);

    // Point-to-point send to a still-connected sleeping session auto-reactivates it and returns woke=true.
    let resp = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({ "identity": ID, "target": aid, "message": "wake and deliver" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 201);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["woke"], true, "{body}");
    assert_eq!(body["targetAgentId"], aid);
    let frame = next(&mut ws, "channel.message").await;
    assert_eq!(frame["data"]["content"], "wake and deliver");

    // Put it back to sleep, then broadcast with includeIdle=true delivers to it.
    state.store.mark_dormant(ID, "claude", sid, SLEEP_AGE).unwrap();
    if let Some(entry) = state.registry.write().await.agents.get_mut(aid) {
        entry.lifecycle = Some(oab_protocol::api::SessionLifecycle {
            state: oab_protocol::api::LifecycleState::Sleeping,
            last_activity_at: now_ms() - SLEEP_AGE,
            wakeable: true,
        });
    }
    let bc_inc = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "identity": ID,
            "message": "include sleepers",
            "broadcast": true,
            "includeIdle": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bc_inc.status().as_u16(), 201);
    let frame2 = next(&mut ws, "channel.message").await;
    assert_eq!(frame2["data"]["content"], "include sleepers");
}

#[tokio::test]
async fn touch_trusted_activity_and_record_routed_activity_skip_unknown() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let aid = "client-codex-b2-act";
    let sid = "sid-b2-act";
    let old = now_ms() - SLEEP_AGE;
    state.store.session_activity(ID, "codex", sid, old).unwrap();
    let _reg = register_client(&c, &base, aid, "codex", sid, ID).await;
    let mut ws = connect_stdio_ws(&base, &[aid], ID).await;
    let token = "tok-b2-act".to_string();
    state.registry.write().await.bindings.insert(
        aid.into(),
        crate::state::registry::SessionBinding {
            connection: 1,
            identity: ID.into(),
            session: sid.into(),
            epoch: 1,
            token: token.clone(),
            direct_omp: false,
        },
    );

    // Unknown delivery state must not bump activity.
    let msg = ChannelMessage {
        conversation_id: "conv-unk".into(),
        message_id: "msg-unk".into(),
        reply_to: None,
        from_agent_id: "operator".into(),
        from_agent_name: None,
        to_agent_id: Some(aid.into()),
        task_id: None,
        kind: ChannelMessageKind::Chat,
        content: "hi".into(),
        meta: None,
        created_at: now_ms(),
        expires_at: None,
        attempt_count: Some(1),
        requires_ack: Some(true),
        expects_response: Some(false),
        identity: Some(ID.into()),
    };
    state
        .record_routed_activity(&msg, &ChannelDeliveryState::Unknown)
        .await;
    assert_eq!(
        state.registry.read().await.agents[aid]
            .lifecycle
            .unwrap()
            .state,
        oab_protocol::api::LifecycleState::Sleeping
    );

    // Authenticated MCP call triggers touch_trusted_activity and wakes the session.
    let mcp_resp = c
        .post(format!("{base}/mcp"))
        .header("x-oab-agent-id", aid)
        .header("x-oab-session-token", &token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "hub_status", "arguments": { "identity": ID } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_resp.status().as_u16(), 200);
    assert_eq!(
        state.registry.read().await.agents[aid]
            .lifecycle
            .unwrap()
            .state,
        oab_protocol::api::LifecycleState::Active
    );

    // Lightweight session.activity frame on WS updates last_activity_at.
    let before = state.registry.read().await.agents[aid]
        .lifecycle
        .unwrap()
        .last_activity_at;
    tokio::time::sleep(Duration::from_millis(15)).await;
    ws.send(WsMsg::Text(
        json!({ "type": "session.activity", "agentId": aid })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let after = state.registry.read().await.agents[aid]
        .lifecycle
        .unwrap()
        .last_activity_at;
    assert!(after >= before);
}

#[tokio::test]
async fn ws_hub_hello_with_protocol_version_without_omp_routes_to_dsh() {
    let (base, _state, _dir) = server().await;
    let url = format!("{}/ws", base.replacen("http", "ws", 1));
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let _snap = next(&mut ws, "snapshot").await;

    // DSH hello that includes protocolVersion but NOT client="omp" must route to DSH ("welcome").
    ws.send(WsMsg::Text(
        json!({
            "type": "hello",
            "protocolVersion": 1,
            "identity": ID,
            "sessions": ["dsh-b2-1"]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let welcome = next(&mut ws, "welcome").await;
    assert_eq!(welcome["type"], "welcome");
}

#[tokio::test]
async fn peer_sessions_include_sleeping_and_peer_delivery_auto_reactivates() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let aid = "client-claude-peer-sleep";
    let sid = "sid-peer-sleep";
    state
        .store
        .session_activity(ID, "claude", sid, now_ms() - SLEEP_AGE)
        .unwrap();
    register_client(&c, &base, aid, "claude", sid, ID).await;
    let mut ws = connect_stdio_ws(&base, &[aid], ID).await;

    // Peer sessions handler must include sleeping sessions with healable=false.
    let resp = handle_peer_sessions(
        State(Arc::clone(&state)),
        Query(PeerIdentityQuery {
            identity: Some(ID.into()),
        }),
    )
    .await;
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let peer_sessions: Value = serde_json::from_slice(&bytes).unwrap();
    let list = peer_sessions.as_array().unwrap();
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(list[0]["agentId"], aid);
    assert_eq!(list[0]["healable"], false);
    assert_eq!(list[0]["lifecycle"]["state"], "sleeping");

    // Point-to-point peer delivery auto-reactivates the sleeping local session.
    let authed = AuthorizedPeer {
        peer_id: "node-remote".into(),
        display_name: "Remote Node".into(),
    };
    let deliver_fut = state.receive_peer_delivery(
        &authed,
        PeerDeliverRequest {
            message_id: "peer-msg-wake-1".into(),
            conversation_id: "peer-conv-wake-1".into(),
            identity: ID.into(),
            origin_peer_id: "node-remote".into(),
            from_agent_id: "node-remote::agent-r".into(),
            from_agent_name: Some("remote".into()),
            target: Some(aid.into()),
            content: "hello sleeper from peer".into(),
            mode: None,
            expects_response: false,
            auto_heal: false,
            is_reply: false,
            reply_to: None,
            attempt_count: 1,
        },
    );
    let ack_fut = async {
        let frame = next(&mut ws, "channel.message").await;
        let mid = frame["data"]["messageId"].as_str().unwrap().to_string();
        let cid = frame["data"]["conversationId"].as_str().unwrap().to_string();
        ws.send(WsMsg::Text(
            json!({
                "type": "channel.ack",
                "conversationId": cid,
                "messageId": mid,
                "actorId": aid,
                "actorType": "client",
                "state": "native_inserted",
                "attemptCount": 1
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    };
    let (res, ()) = tokio::join!(deliver_fut, ack_fut);
    let resp = res.unwrap();
    assert!(resp.accepted);
    assert_eq!(
        state.registry.read().await.agents[aid]
            .lifecycle
            .unwrap()
            .state,
        oab_protocol::api::LifecycleState::Active
    );
}

#[tokio::test]
async fn multi_turn_guardrails_pause_resume_and_rate_limit() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let a = "client-claude-mt-a";
    let b = "client-codex-mt-b";
    register_client(&c, &base, a, "claude", "sid-mt-a", ID).await;
    register_client(&c, &base, b, "codex", "sid-mt-b", ID).await;
    let _ws = connect_stdio_ws(&base, &[a, b], ID).await;

    // 1. Single-turn send: reply with expectsResponse=true must be rejected (400).
    let conv_single = "conv-single-1";
    let s1 = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "identity": ID,
            "target": b,
            "fromAgentId": a,
            "conversationId": conv_single,
            "message": "q1"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(s1.status().as_u16(), 201);
    let s1_body: Value = s1.json().await.unwrap();
    let q1_id = s1_body["message"]["messageId"].as_str().unwrap();

    let bad_reply = c
        .post(format!("{base}/api/v1/reply"))
        .json(&json!({
            "identity": ID,
            "fromAgentId": b,
            "conversationId": conv_single,
            "replyTo": q1_id,
            "expectsResponse": true,
            "message": "should fail without multiTurn"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_reply.status().as_u16(), 400);

    // 2. Multi-turn send with maxTurns=2: reply with expectsResponse=true succeeds, 3rd turn pauses.
    let conv_mt = "conv-mt-1";
    let s2 = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "identity": ID,
            "target": b,
            "fromAgentId": a,
            "conversationId": conv_mt,
            "multiTurn": true,
            "maxTurns": 2,
            "message": "mt turn 1"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(s2.status().as_u16(), 201);
    let s2_body: Value = s2.json().await.unwrap();
    let mt1_id = s2_body["message"]["messageId"].as_str().unwrap();

    let r2 = c
        .post(format!("{base}/api/v1/reply"))
        .json(&json!({
            "identity": ID,
            "fromAgentId": b,
            "conversationId": conv_mt,
            "replyTo": mt1_id,
            "expectsResponse": true,
            "message": "mt turn 2"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status().as_u16(), 201);
    let r2_body: Value = r2.json().await.unwrap();
    assert_eq!(r2_body["message"]["expectsResponse"], true);
    let mt2_id = r2_body["message"]["messageId"].as_str().unwrap();

    // A 3rd question exceeds maxTurns=2 -> 409 Conflict and conversation marked paused.
    let r3 = c
        .post(format!("{base}/api/v1/reply"))
        .json(&json!({
            "identity": ID,
            "fromAgentId": a,
            "conversationId": conv_mt,
            "replyTo": mt2_id,
            "expectsResponse": true,
            "message": "mt turn 3 blocked"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status().as_u16(), 409);
    assert!(state
        .store
        .get_conversation_control(conv_mt, ID)
        .unwrap()
        .unwrap()
        .paused);

    // Pause/resume endpoints are scoped to identity (404 on other identity).
    let wrong_ns = c
        .post(format!("{base}/api/v1/conversations/{conv_single}/pause?identity=other"))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_ns.status().as_u16(), 404);

    let pause_ok = c
        .post(format!("{base}/api/v1/conversations/{conv_single}/pause?identity={ID}"))
        .send()
        .await
        .unwrap();
    assert_eq!(pause_ok.status().as_u16(), 200);

    let paused_send = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "identity": ID,
            "target": b,
            "fromAgentId": a,
            "conversationId": conv_single,
            "message": "blocked while paused"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(paused_send.status().as_u16(), 409);

    let resume_ok = c
        .post(format!("{base}/api/v1/conversations/{conv_single}/resume?identity={ID}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resume_ok.status().as_u16(), 200);

    let resumed_send = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "identity": ID,
            "target": b,
            "fromAgentId": a,
            "conversationId": conv_single,
            "message": "allowed after resume"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resumed_send.status().as_u16(), 201);

    // Sliding-window rate limit (default 12 messages per 60s).
    let conv_rl = "conv-rl-1";
    for i in 0..12 {
        let resp = c
            .post(format!("{base}/api/v1/send"))
            .json(&json!({
                "identity": ID,
                "target": b,
                "fromAgentId": a,
                "conversationId": conv_rl,
                "multiTurn": true,
                "maxTurns": 50,
                "message": format!("rl {i}")
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 201, "turn {i}");
    }
    let rl_hit = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({
            "identity": ID,
            "target": b,
            "fromAgentId": a,
            "conversationId": conv_rl,
            "multiTurn": true,
            "message": "rl 12"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rl_hit.status().as_u16(), 429);
}

/// B-2: the default conversation ID is the same for every task between two
/// sessions, so a turn limit must end one exchange and never lock the pair.
#[tokio::test]
async fn turn_limit_ends_one_exchange_and_never_locks_the_default_conversation() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let (a, b) = ("client-claude-b2-a", "client-codex-b2-b");
    register_client(&c, &base, a, "claude", "sid-b2-a", ID).await;
    register_client(&c, &base, b, "codex", "sid-b2-b", ID).await;
    let _ws = connect_stdio_ws(&base, &[a, b], ID).await;
    let post = async |path: &str, from: &str, extra: Value| -> (u16, Value) {
        let mut body = json!({"identity": ID, "fromAgentId": from, "message": "m"});
        body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        let res = c.post(format!("{base}/api/v1/{path}")).json(&body).send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    };
    let id = |body: &Value| body["message"]["messageId"].as_str().unwrap().to_owned();
    let control = |conv: &str| state.store.get_conversation_control(conv, ID).unwrap().unwrap();

    // No conversationId anywhere: this is the pair's permanent thread.
    let (code, q1) = post("send", a, json!({"target": b, "multiTurn": true, "maxTurns": 2})).await;
    assert_eq!(code, 201);
    let conv = q1["message"]["conversationId"].as_str().unwrap().to_owned();
    let (code, q2) = post("reply", b, json!({"replyTo": id(&q1), "conversationId": conv, "expectsResponse": true})).await;
    assert_eq!(code, 201);
    let (code, refused) = post("reply", a, json!({"replyTo": id(&q2), "conversationId": conv, "expectsResponse": true})).await;
    assert_eq!(code, 409);
    assert!(refused.to_string().contains("maxTurns limit (2)"), "{refused}");
    assert!(control(&conv).paused);
    // More automatic questions stay blocked, but the open one can be answered.
    assert_eq!(post("send", a, json!({"target": b, "multiTurn": true})).await.0, 409);
    assert_eq!(post("send", a, json!({"target": b, "multiTurn": true, "maxTurns": 200})).await.0, 409);
    let last = json!({"replyTo": id(&q2), "conversationId": conv, "multiTurn": true, "maxTurns": 200});
    assert_eq!(post("reply", a, last).await.0, 201);
    assert!(control(&conv).paused, "neither a higher limit nor the last answer lifts it");

    // Ordinary messages afterwards are neither blocked, counted nor rate limited,
    // and the other side cannot go on asking back.
    for _ in 0..13 {
        let (code, q) = post("send", a, json!({"target": b})).await;
        assert_eq!(code, 201, "{q}");
        assert_eq!(q["message"]["conversationId"], conv.as_str());
        let ask_back = json!({"replyTo": id(&q), "conversationId": conv, "expectsResponse": true});
        assert_eq!(post("reply", b, ask_back).await.0, 400);
        assert_eq!(post("reply", b, json!({"replyTo": id(&q), "conversationId": conv})).await.0, 201);
    }
    let after = control(&conv);
    assert!(!after.paused && !after.multi_turn);
    assert_eq!(after.turn_count, 0);

    // Resume after a limit pause gives the exchange its turns back.
    let other = "conv-b2-resume";
    let start = json!({"target": b, "conversationId": other, "multiTurn": true, "maxTurns": 1});
    assert_eq!(post("send", a, start.clone()).await.0, 201);
    assert_eq!(post("send", a, start.clone()).await.0, 409);
    let resumed = c.post(format!("{base}/api/v1/conversations/{other}/resume?identity={ID}")).send().await.unwrap();
    assert_eq!(resumed.status().as_u16(), 200);
    assert_eq!(post("send", a, start).await.0, 201);

    assert_eq!(control(other).pause_reason, None);
}

fn control(state: &AppState, conv: &str) -> ConversationControlView {
    state.store.get_conversation_control(conv, ID).unwrap().unwrap()
}

/// What a peer Hub sends for its own `node-remote::r`.
fn from_peer(conv: &str, id: &str, target: &str, attempt: u32) -> PeerDeliverRequest {
    PeerDeliverRequest {
        message_id: id.into(),
        conversation_id: conv.into(),
        identity: ID.into(),
        origin_peer_id: "node-remote".into(),
        from_agent_id: "node-remote::r".into(),
        from_agent_name: None,
        target: Some(target.into()),
        content: "from a peer".into(),
        mode: None,
        expects_response: false,
        auto_heal: false,
        is_reply: false,
        reply_to: None,
        attempt_count: attempt,
    }
}

/// The delivery of the message's first attempt was refused, so it may be resent.
fn refuse_delivery(state: &AppState, message: &ChannelMessage) {
    state.store.add_ack(ChannelAck {
        conversation_id: message.conversation_id.clone(),
        message_id: message.message_id.clone(),
        state: ChannelDeliveryState::Failed,
        actor_id: message.to_agent_id.clone().unwrap(),
        actor_type: "bridge".into(),
        timestamp: now_ms(),
        detail: Some(format!("{PRE_NATIVE_FAILURE} test")),
        attempt_count: Some(1),
        refusal: Some(RefusalProof::NotQueued(1)),
    }).unwrap();
}

/// No route stores or redelivers a message while a person paused its conversation,
/// also where the turn limit had paused it before.
#[tokio::test]
async fn a_persons_pause_stops_every_route_until_a_person_resumes() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let (a, b, other) = ("client-claude-p-a", "client-codex-p-b", "client-codex-p-c");
    for (aid, sid) in [(a, "sid-p-a"), (b, "sid-p-b"), (other, "sid-p-c")] {
        register_client(&c, &base, aid, "claude", sid, ID).await;
    }
    let _ws = connect_stdio_ws(&base, &[a, b, other], ID).await;
    let post = async |path: &str, body: Value| {
        let mut full = json!({"identity": ID, "fromAgentId": a, "message": "m", "content": "m"});
        full.as_object_mut().unwrap().extend(body.as_object().unwrap().clone());
        post_status(&c, format!("{base}/{path}"), full).await
    };
    let act = async |conv: &str, action: &str| {
        post_status(&c, format!("{base}/api/v1/conversations/{conv}/{action}?identity={ID}"), json!({})).await
    };
    let messages = |conv: &str| state.store.get_conversation(conv).unwrap().unwrap().messages.len();
    let peer = AuthorizedPeer { peer_id: "node-remote".into(), display_name: "Remote".into() };

    // The pair's default conversation reaches its turn limit; then a person pauses it.
    let start = json!({"target": b, "multiTurn": true, "maxTurns": 1});
    let (code, question) = post("api/v1/send", start.clone()).await;
    assert_eq!(code, 201);
    let question: ChannelMessage = serde_json::from_value(question["message"].clone()).unwrap();
    let conv = question.conversation_id.clone();
    refuse_delivery(&state, &question);
    let v1 = json!({"toAgentId": b, "conversationId": conv, "messageId": "v1-before"});
    assert_eq!(post("channel/messages", v1.clone()).await.0, 201);
    let inbound = from_peer(&conv, "peer-before", b, 1);
    state.store.create_message(ChannelMessage {
        message_id: inbound.message_id.clone(),
        from_agent_id: inbound.from_agent_id.clone(),
        content: inbound.content.clone(),
        expects_response: Some(false),
        meta: None,
        ..question.clone()
    }).unwrap();
    refuse_delivery(&state, &state.store.get_message("peer-before").unwrap().unwrap());
    assert_eq!(post("api/v1/send", start).await.0, 409);
    assert_eq!(control(&state, &conv).pause_reason.as_deref(), Some("limit"));
    assert_eq!(act(&conv, "pause").await, (200, json!({"paused": true})));
    assert_eq!(control(&state, &conv).pause_reason.as_deref(), Some("person"));
    let before = messages(&conv);

    let reply = json!({"fromAgentId": b, "conversationId": conv, "replyTo": question.message_id});
    let resend = format!("channel/messages/{conv}/{}/resend?identity={ID}", question.message_id);
    for (path, body) in [
        ("api/v1/send", json!({"target": b})),
        ("api/v1/send", json!({"target": b, "multiTurn": true, "maxTurns": 200})),
        ("api/v1/reply", reply.clone()),
        ("api/v1/send", json!({"broadcast": true, "conversationId": conv})),
        ("channel/messages", json!({"toAgentId": b})),
        (resend.as_str(), json!({})),
    ] {
        let (code, refused) = post(path, body.clone()).await;
        let error = refused["error"].as_str().unwrap_or_default();
        assert_eq!(code, 409, "{path} {body}: {refused}");
        assert!(error.contains(&format!("oab conversations resume {conv} --identity {ID}")), "{path}: {error}");
    }
    // A peer's retry of a refused attempt is a delivery as well.
    let retry = PeerDeliverRequest { attempt_count: 2, ..inbound.clone() };
    for request in [from_peer(&conv, "peer-new", b, 1), retry.clone()] {
        let (code, error) = state.receive_peer_delivery(&peer, request).await.unwrap_err();
        assert!(code.as_u16() == 409 && error.contains("is paused"), "{error}");
    }
    // An exact repeat reports the stored message. It is no new delivery.
    assert_eq!(post("channel/messages", v1).await.0, 200);
    assert!(state.receive_peer_delivery(&peer, inbound).await.is_ok());
    assert_eq!(messages(&conv), before);
    assert_eq!(control(&state, &conv).pause_reason.as_deref(), Some("person"), "nothing lifted it");
    assert_eq!(state.store.get_message(&question.message_id).unwrap().unwrap().attempt_count, Some(1));

    // Where every recipient has its own conversation, only the paused one is left out.
    let (code, sent) = post("api/v1/send", json!({"broadcast": true})).await;
    assert_eq!((code, &sent["sentCount"]), (201, &json!(1)), "{sent}");
    assert_eq!(sent["deliveries"][0]["targetAgentId"], other);
    assert_eq!(sent["skipped"].as_array().unwrap().len(), 1);
    assert_eq!((&sent["skipped"][0]["targetAgentId"], &sent["skipped"][0]["conversationId"]), (&json!(b), &json!(conv)));
    let text = mcp_text(&mcp(&c, &base, "send", json!({"identity": ID, "fromAgentId": a, "broadcast": true, "message": "m"})).await);
    assert!(text.contains("1 broadcast copies recorded") && text.contains(&format!("Skipped {b}: ")), "{text}");
    // A repeat with the same key says that it is one, not that nobody was left out.
    let once = json!({"broadcast": true, "clientMessageId": "once"});
    let (_, first) = post("api/v1/send", once.clone()).await;
    assert_eq!((first["skipped"].as_array().unwrap().len(), &first["replayed"]), (1, &Value::Null), "{first}");
    let (_, again) = post("api/v1/send", once).await;
    assert_eq!((&again["deliveries"], &again["skipped"], &again["replayed"]), (&first["deliveries"], &Value::Null, &json!(true)), "{again}");
    let theirs = sent["deliveries"][0]["message"]["conversationId"].as_str().unwrap();
    assert_eq!(act(theirs, "pause").await.0, 200);
    let (code, none) = post("api/v1/send", json!({"broadcast": true})).await;
    assert_eq!(code, 409, "{none}");

    assert_eq!(act(&conv, "resume").await, (200, json!({"resumed": true, "paused": false})));
    assert!(state.receive_peer_delivery(&peer, retry).await.unwrap().accepted);
    assert_eq!(post(&resend, json!({})).await.0, 200);
    assert_eq!(post("api/v1/reply", reply).await.0, 201);
    assert_eq!(post("api/v1/send", json!({"target": b})).await.0, 201);
}

/// A resend repeats a message that was already admitted, so the limit does not
/// stop it. A broadcast copy is a new task, like a plain send.
#[tokio::test]
async fn a_limit_pause_allows_a_resend_and_ends_with_a_broadcast() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let (a, b) = ("client-claude-l-a", "client-codex-l-b");
    register_client(&c, &base, a, "claude", "sid-l-a", ID).await;
    register_client(&c, &base, b, "codex", "sid-l-b", ID).await;
    let mut ws = connect_stdio_ws(&base, &[a, b], ID).await;
    let send = async |extra: Value| {
        let mut body = json!({"identity": ID, "fromAgentId": a, "message": "m"});
        body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        post_status(&c, format!("{base}/api/v1/send"), body).await
    };
    let start = json!({"target": b, "multiTurn": true, "maxTurns": 1});
    let (_, question) = send(start.clone()).await;
    let question: ChannelMessage = serde_json::from_value(question["message"].clone()).unwrap();
    let conv = question.conversation_id.clone();
    refuse_delivery(&state, &question);
    let mut events = state.event_tx.subscribe();
    let (code, refused) = send(start).await;
    assert_eq!(code, 409);
    assert!(refused["error"].as_str().unwrap().contains("oab conversations resume"), "{refused}");
    let mut seen = Vec::new();
    let mut drain = |seen: &mut Vec<String>| {
        while let Ok(event) = events.try_recv() { seen.push(event.event.event_type); }
    };
    drain(&mut seen);
    assert_eq!(seen, ["channel.conversation.paused"]);

    // Both API generations say what is paused and why, in the list and in the detail.
    let limited = json!({"paused": true, "pauseReason": "limit", "multiTurn": true, "maxTurns": 1, "turnCount": 1});
    for prefix in ["api/v1", "channel"] {
        let get = async |path: String| -> Value { c.get(path).send().await.unwrap().json().await.unwrap() };
        let list = get(format!("{base}/{prefix}/conversations?identity={ID}")).await;
        assert_eq!(list[0]["control"], limited, "{prefix}");
        assert_eq!(get(format!("{base}/{prefix}/conversations/{conv}?identity={ID}")).await["control"], limited, "{prefix}");
    }

    let resend = format!("{base}/channel/messages/{conv}/{}/resend?identity={ID}", question.message_id);
    let (code, resent) = post_status(&c, resend, json!({})).await;
    assert_eq!(code, 200, "{resent}");
    assert_eq!(next(&mut ws, "channel.message").await["data"]["messageId"], question.message_id.as_str());
    let after = control(&state, &conv);
    assert!(after.paused && after.turn_count == 1, "a resend is no turn");

    assert_eq!(send(json!({"broadcast": true})).await.0, 201);
    assert_eq!(control(&state, &conv), ConversationControlView { max_turns: 1, ..Default::default() });

    seen.clear();
    drain(&mut seen);
    seen.retain(|e| e.starts_with("channel.conversation."));
    assert_eq!(std::mem::take(&mut seen), ["channel.conversation.resumed"], "the broadcast lifted the pause");
    assert_eq!(send(json!({"target": b})).await.0, 201);
    drain(&mut seen);
    seen.retain(|e| e.starts_with("channel.conversation."));
    assert!(seen.is_empty(), "nothing left to lift: {seen:?}");
    for (action, code, event) in [("pause", 200, "paused"), ("resume", 200, "resumed")] {
        let url = format!("{base}/api/v1/conversations/{conv}/{action}?identity={ID}");
        assert_eq!(post_status(&c, url, json!({})).await.0, code);
        drain(&mut seen);
        assert_eq!(std::mem::take(&mut seen), [format!("channel.conversation.{event}")]);
    }
    // An old database can hold one ID in two identities. The second one gets a clear refusal.
    state.store.exec_raw_batch(&format!(
        "INSERT INTO channel_messages SELECT 'twin', conversation_id, created_at, json_set(payload_json,'$.identity','twin') FROM channel_messages WHERE conversation_id='{conv}' LIMIT 1"
    )).unwrap();
    let (code, refused) = post_status(&c, format!("{base}/api/v1/conversations/{conv}/pause?identity=twin"), json!({})).await;
    assert_eq!(code, 409, "{refused}");
    assert!(refused["error"].as_str().unwrap().contains(&format!("belongs to identity `{ID}`")), "{refused}");
    // Without a control row the Hub still answers, or a client would take it for an old Hub.
    let (_, plain) = send(json!({"target": b, "conversationId": "conv-l-plain"})).await;
    assert_eq!(plain["message"]["conversationId"], "conv-l-plain");
    let detail = state.store.get_conversation("conv-l-plain").unwrap().unwrap();
    assert_eq!(detail.control, Some(Default::default()));
}

/// People and agents act at the same moment: once a pause is confirmed, no
/// message lands before the resume, and the pause is still a person's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_send_slips_past_or_lifts_a_pause_that_lands_in_between() {
    let (base, state, _dir) = server().await;
    let c = reqwest::Client::new();
    let (a, b) = ("client-claude-r-a", "client-codex-r-b");
    register_client(&c, &base, a, "claude", "sid-r-a", ID).await;
    register_client(&c, &base, b, "codex", "sid-r-b", ID).await;
    let _ws = connect_stdio_ws(&base, &[a, b], ID).await;
    for round in 0..12 {
        let conv = format!("conv-race-{round}");
        // Every second conversation starts out paused by the limit.
        let start = json!({"identity": ID, "fromAgentId": a, "target": b, "conversationId": conv, "message": "m", "multiTurn": true, "maxTurns": 1});
        assert_eq!(post_status(&c, format!("{base}/api/v1/send"), start.clone()).await.0, 201);
        if round % 2 == 0 {
            assert_eq!(post_status(&c, format!("{base}/api/v1/send"), start).await.0, 409);
        }
        let mut sends = tokio::task::JoinSet::new();
        for i in 0..8 {
            let (c, base, conv) = (c.clone(), base.clone(), conv.clone());
            sends.spawn(async move {
                let mut body = json!({"identity": ID, "fromAgentId": a, "conversationId": conv, "message": "m"});
                if i % 3 == 0 { body["broadcast"] = json!(true); } else { body["target"] = json!(b); }
                let code = post_status(&c, format!("{base}/api/v1/send"), body).await.0;
                assert!(code == 201 || code == 409, "{code}");
            });
        }
        assert!(state.set_conversation_paused(&conv, ID, true).await.unwrap());
        let stored = state.store.get_conversation(&conv).unwrap().unwrap().messages.len();
        while let Some(done) = sends.join_next().await { done.unwrap(); }
        assert_eq!(state.store.get_conversation(&conv).unwrap().unwrap().messages.len(), stored);
        let after = control(&state, &conv);
        assert!(after.paused && after.pause_reason.as_deref() == Some("person"), "{after:?}");
    }
}

#[tokio::test]
async fn mcp_calls_match_the_published_tools_and_missing_candidates_are_scoped() {
    let (base, _state, _dir) = server().await;
    let c = reqwest::Client::new();

    // 1. tools/list has exactly 10 tools and channel_inbox/manage_session include fromAgentId.
    let list: Value = c
        .post(format!("{base}/mcp"))
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 10);
    for name in ["channel_inbox", "manage_session"] {
        let tool = tools.iter().find(|t| t["name"] == name).unwrap();
        assert_eq!(
            tool["inputSchema"]["properties"]["fromAgentId"]["type"],
            "string"
        );
    }

    // 2. What is not listed cannot be called either.
    for retired in [
        "session_info",
        "list_agents",
        "message_client_session",
        "wake_session",
        "channel_clear",
        "manage_connectors",
        "agent_bridge_guide",
    ] {
        let result = mcp(&c, &base, retired, json!({})).await;
        assert_eq!(result["isError"], true, "{retired}");
        assert!(mcp_text(&result).contains("Unknown tool"), "{retired}");
    }

    // 3. Missing target candidate list only includes live sessions in caller's exact identity.
    register_client(&c, &base, "client-claude-ns1", "claude", "sid-ns1-12345678", "ns1").await;
    register_client(&c, &base, "client-codex-ns2", "codex", "sid-ns2-87654321", "ns2").await;
    let _ws1 = connect_stdio_ws(&base, &["client-claude-ns1"], "ns1").await;
    let _ws2 = connect_stdio_ws(&base, &["client-codex-ns2"], "ns2").await;

    let missing = mcp(
        &c,
        &base,
        "send",
        json!({ "identity": "ns1", "target": "nonexistent", "message": "hi" }),
    )
    .await;
    assert_eq!(missing["isError"], true);
    let err_txt = mcp_text(&missing);
    assert!(err_txt.contains("client-claude-ns1"), "{err_txt}");
    assert!(!err_txt.contains("client-codex-ns2"), "{err_txt}");
}
