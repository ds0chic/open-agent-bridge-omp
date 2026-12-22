//! V4 registration, authenticated tool submission and receipt integration tests.
use super::*;

pub(super) fn hello(sid: &str, epoch: u64) -> Value {
    json!({"type":"hello","protocolVersion":4,"identity":ID,"client":"omp",
        "profile":"default","sessionId":sid,"cwd":"C:/test","name":"fixture","sessionEpoch":epoch,
        "capabilities":["native_inserted","channel.ack"]})
}

async fn connect(base: &str) -> Ws {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!(
        "{}/ws?identity={ID}",
        base.replacen("http", "ws", 1)
    ))
    .await
    .unwrap();
    let initial = ws.next().await.unwrap().unwrap().into_text().unwrap();
    let snapshot = serde_json::from_str::<Value>(&initial).unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    assert!(!initial.contains("sessionToken"));
    ws
}

async fn wait(ws: &mut Ws, kind: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Ok(WsMsg::Text(raw))) = ws.next().await {
            let frame: Value = serde_json::from_str(&raw).unwrap();
            if frame["type"] == kind {
                return frame;
            }
            assert_ne!(frame["type"], "error", "{frame:?}");
        }
        panic!("closed before {kind}");
    })
    .await
    .expect("timed out on WS")
}

pub(super) async fn omp(base: &str, sid: &str, epoch: u64) -> (Ws, Value) {
    let mut ws = connect(base).await;
    ws.send(WsMsg::Text(hello(sid, epoch).to_string().into()))
        .await
        .unwrap();
    let answer = wait(&mut ws, "hello_ok").await;
    assert_eq!(answer["sessionId"], sid);
    assert_eq!(answer["sessionEpoch"], epoch);
    assert_eq!(answer["identity"], ID);
    assert_eq!(answer["pingIntervalMs"], 15000);
    (ws, answer)
}

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap()
}

fn credentials(req: reqwest::RequestBuilder, who: &Value) -> reqwest::RequestBuilder {
    req.header("X-OAB-Session-Token", who["sessionToken"].as_str().unwrap())
        .header("X-OAB-Agent-Id", who["agentId"].as_str().unwrap())
        .header("X-OAB-Profile", "default")
}

async fn call(
    c: &reqwest::Client,
    base: &str,
    who: &Value,
    tool: &str,
    arguments: Value,
    key: &str,
) -> Value {
    let mut params = json!({"name":tool,"arguments":arguments});
    let mut req = credentials(c.post(format!("{base}/mcp")), who);
    if tool == "send" {
        req = req.header("X-OAB-Client-Message-Id", key);
    } else {
        params["_meta"] = json!({"clientMessageId":key});
    }
    let body = json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":params});
    let rpc = req
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_ne!(rpc["result"]["isError"], true, "{rpc}");
    let text = mcp_text(&rpc["result"]);
    serde_json::from_str(text.split_once("\n\n").unwrap().1).unwrap()
}

fn receipt(who: &Value, frame: &Value, state: &str) -> Value {
    json!({"actorId":who["agentId"],"actorType":"client","state":state,
        "messageId":frame["messageId"],"attempt":frame["attempt"],"conversationId":frame["conversationId"],
        "nativeSessionId":frame["targetSessionId"],"sessionEpoch":frame["sessionEpoch"],
        "deliveryToken":frame["deliveryToken"]})
}

async fn post_receipt(c: &reqwest::Client, base: &str, who: &Value, ack: &Value) -> (u16, Value) {
    let resp = credentials(c.post(format!("{base}/channel/ack")), who)
        .json(ack)
        .send()
        .await
        .unwrap();
    let code = resp.status().as_u16();
    (code, resp.json::<Value>().await.unwrap_or_default())
}

#[tokio::test]
async fn exact_intent_receipt_and_branch_witness_are_idempotent_through_successor() {
    let (base, state, _dir) = server().await;
    let c = http();
    let (_source, a) = omp(&base, "a/session:甲", 10).await;
    let (mut target, b) = omp(&base, "b/session:乙", 11).await;
    let args = json!({"target":b["agentId"],"message":"hello 世界","expectsResponse":true});
    let sent = call(&c, &base, &a, "send", args.clone(), "intent-1").await;
    let frame = wait(&mut target, "channel.message").await;
    assert_eq!(sent["message"]["messageId"], frame["messageId"]);
    assert_eq!(sent["message"]["identity"], ID);
    assert_eq!(sent["message"]["fromAgentId"], a["agentId"]);
    assert_eq!(frame["targetSessionId"], b["sessionId"]);
    assert_eq!(frame["sessionEpoch"], 11);
    assert!(frame["content"].as_str().unwrap().contains("hello 世界"));
    assert!(!sent.to_string().contains("deliveryToken"));
    assert_eq!(
        frame["deliveryKey"],
        format!("{}:1", frame["messageId"].as_str().unwrap())
    );
    let ack = receipt(&b, &frame, "accepted");
    let results =
        futures_util::future::join_all((0..12).map(|_| post_receipt(&c, &base, &b, &ack))).await;
    for result in &results {
        assert_eq!(result.0, 200, "{result:?}");
        assert_eq!(result, &results[0]);
        assert_eq!(result.1["state"], "accepted");
    }
    let mut wrong = ack.clone();
    wrong["detail"] = json!("not the same receipt");
    assert_eq!(post_receipt(&c, &base, &b, &wrong).await.0, 409);
    assert_eq!(post_receipt(&c, &base, &a, &ack).await.0, 409);
    let replacement_id = b["agentId"].as_str().unwrap();
    let (_new_ws, new) = omp(&base, "b/session:乙", 90).await;
    assert_eq!(new["agentId"], replacement_id);
    assert_ne!(new["sessionToken"], b["sessionToken"]);
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = target.next().await {
            if let WsMsg::Close(Some(closing)) = msg {
                assert_eq!(u16::from(closing.code), 4001);
                return;
            }
        }
        panic!("old socket did not receive supersession close");
    })
    .await
    .unwrap();
    assert_eq!(post_receipt(&c, &base, &b, &ack).await.0, 401);
    assert_eq!(post_receipt(&c, &base, &new, &ack).await, results[0]);
    let mut inserted = receipt(&new, &frame, "native_inserted");
    inserted["nativeEntryId"] = json!("entry-123:中");
    let mut stale = inserted.clone();
    stale["sessionEpoch"] = new["sessionEpoch"].clone();
    assert_eq!(post_receipt(&c, &base, &new, &stale).await.0, 409);
    let canonical = post_receipt(&c, &base, &new, &inserted).await;
    assert_eq!(canonical.0, 200, "{canonical:?}");
    assert_eq!(post_receipt(&c, &base, &new, &inserted).await, canonical);
    let mut bad = inserted.clone();
    bad["nativeEntryId"] = json!("other");
    assert_eq!(post_receipt(&c, &base, &new, &bad).await.0, 409);
    bad["nativeEntryId"] = json!("newline\n");
    assert_eq!(post_receipt(&c, &base, &new, &bad).await.0, 400);
    for state in ["displayed_to_client", "answered"] {
        let ack = receipt(&new, &frame, state);
        assert_eq!(post_receipt(&c, &base, &new, &ack).await.0, 200);
    }
    assert_eq!(post_receipt(&c, &base, &new, &ack).await, results[0]);
    let snap = state
        .conversation_in(frame["conversationId"].as_str().unwrap(), Some(ID), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.messages.len(), 1);
    assert_eq!(snap.acknowledgements.len(), 5);
    assert!(!json!(snap).to_string().contains("entry-123"));
    assert_eq!(call(&c, &base, &a, "send", args, "intent-1").await, sent);
}

#[tokio::test]
async fn lost_reply_and_repeated_send_by_session_id_do_not_redispatch() {
    let (base, state, _dir) = server().await;
    let c = http();
    let (mut aw, a) = omp(&base, "sender", 17).await;
    let (mut bw, b) = omp(&base, "receiver", 18).await;
    let args = json!({"sessionId":"receiver","message":"question"});
    let reqs = futures_util::future::join_all((0..6).map(|_| {
        call(
            &c,
            &base,
            &a,
            "send",
            args.clone(),
            "q-key",
        )
    }))
    .await;
    for response in &reqs {
        assert_eq!(response, &reqs[0]);
    }
    let q = wait(&mut bw, "channel.message").await;
    assert_eq!(q["messageId"], reqs[0]["message"]["messageId"]);
    let reply = json!({"message":"reply","conversationId":q["conversationId"]});
    let replies = futures_util::future::join_all(
        (0..5).map(|_| call(&c, &base, &b, "reply", reply.clone(), "r-key")),
    )
    .await;
    for response in &replies {
        assert_eq!(response, &replies[0]);
    }
    let r = wait(&mut aw, "channel.message").await;
    assert_eq!(r["messageId"], replies[0]["message"]["messageId"]);
    assert_eq!(replies[0]["message"]["replyTo"], q["messageId"]);
    assert_eq!(
        call(&c, &base, &b, "reply", reply, "r-key").await,
        replies[0]
    );
    let snap = state
        .conversation_in(q["conversationId"].as_str().unwrap(), Some(ID), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.messages.len(), 2);
    assert_eq!(
        snap.acknowledgements
            .iter()
            .filter(|a| a.state == oab_protocol::compat::ChannelDeliveryState::Answered)
            .count(),
        1
    );
    for ws in [&mut aw, &mut bw] {
        assert!(channel_frames(ws, Duration::from_millis(90))
            .await
            .is_empty());
    }
}

#[tokio::test]
async fn rest_keys_reject_conflicts_and_authenticated_sessions_cannot_change_identity() {
    let (base, state, _dir) = server().await;
    let c = http();
    let (mut ws, agent) = omp(&base, "case", 22).await;
    let payload = json!({"identity":ID,"target":agent["agentId"],"message":"test","clientMessageId":"constant"});
    let url = format!("{base}/api/v1/send");
    let (code, first) = post_status(&c, url.clone(), payload.clone()).await;
    assert_eq!(code, 201, "{first}");
    assert_eq!(post_status(&c, url.clone(), payload.clone()).await.1, first);
    let mut conflict = payload.clone();
    conflict["message"] = json!("different");
    assert_eq!(post_status(&c, url.clone(), conflict).await.0, 409);
    assert_eq!(
        credentials(c.post(&url), &agent)
            .json(&json!({"identity":"another","target":"case","message":"x"}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let mutate = credentials(c.post(format!("{base}/mcp")), &agent)
        .json(
            &json!({"id":2,"jsonrpc":"2.0","method":"tools/call","params":{"name":"send",
        "arguments":{"identity":"wrong","target":"case","message":"x"}}}),
        )
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(mutate["result"]["isError"], true);
    let bearer = credentials(c.post(&url), &agent)
        .header("Origin", "http://localhost:8000")
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(bearer.status(), 401);
    let mut anonymous = payload;
    anonymous["fromAgentId"] = agent["agentId"].clone();
    assert_eq!(post_status(&c, url, anonymous).await.0, 401);
    assert_eq!(stored_conversations(&state), 1);
    assert_eq!(
        channel_frames(&mut ws, Duration::from_millis(100))
            .await
            .len(),
        1
    );
}

#[tokio::test]
async fn metadata_survives_updates_and_legacy_cleanup_cannot_unbind_current_socket() {
    let (base, state, _dir) = server().await;
    let c = http();
    let (mut ws, agent) = omp(&base, "session-a", 4).await;
    let aid = agent["agentId"].as_str().unwrap();
    let mut rename = hello("session-a", 5);
    rename["type"] = json!("session.update");
    rename["name"] = json!("native rename");
    ws.send(WsMsg::Text(rename.to_string().into()))
        .await
        .unwrap();
    assert_eq!(wait(&mut ws, "hello_ok").await["agentId"], aid);
    assert_eq!(
        state.registry.read().await.agents[aid].registration.name,
        "native rename"
    );
    let result = post_status(
        &c,
        format!("{base}/api/v1/sessions/metadata"),
        json!({
            "identity":ID,"target":aid,"name":"operator choice","remarks":"preserve"
        }),
    )
    .await;
    assert_eq!(result.0, 200, "{result:?}");
    let mut update = hello("session-a", 6);
    update["type"] = json!("session.update");
    update["cwd"] = json!("C:/changed");
    ws.send(WsMsg::Text(update.to_string().into()))
        .await
        .unwrap();
    assert_eq!(wait(&mut ws, "hello_ok").await["agentId"], aid);
    let response = c
        .post(format!("{base}/agents/{aid}/heartbeat"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    let response = c
        .delete(format!("{base}/agents/{aid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    let reg = state.registry.read().await;
    let live = &reg.agents[aid].registration;
    assert_eq!(live.name, "operator choice");
    assert_eq!(live.project_path, "C:/changed");
    assert_eq!(
        live.session.as_ref().unwrap().remarks.as_deref(),
        Some("preserve")
    );
    assert_eq!(reg.binding(aid).unwrap().epoch, 6);
}

#[tokio::test]
async fn health_and_admission_are_independent_of_database_queue() {
    use crate::drain::Drain;
    let (base, state, _dir) = server().await;
    let gate = Arc::new(Drain::starting());
    assert!(state.drain.set(gate.clone()).is_ok());
    let c = http();
    let health = format!("{base}/health");
    let starting = c.get(&health).send().await.unwrap();
    assert_eq!(starting.status(), 503);
    assert_eq!(starting.headers()["retry-after"], "1");
    gate.activate();
    for path in ["/api/v1/shutdown", "/v2/shutdown"] {
        assert_eq!(
            c.post(format!("{base}{path}"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
    }
    let (entered, rx) = tokio::sync::oneshot::channel();
    let (finish, delay) = std::sync::mpsc::channel();
    let busy = state
        .enqueue(move |_| {
            entered.send(()).unwrap();
            delay.recv_timeout(Duration::from_secs(2)).unwrap();
            Ok(())
        })
        .unwrap();
    rx.await.unwrap();
    let lock = state.registry.write().await;
    for _ in 0..4 {
        let response = tokio::time::timeout(Duration::from_millis(150), c.get(&health).send())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), 200);
    }
    drop(lock);
    let seal = gate.seal(Duration::from_secs(1));
    tokio::pin!(seal);
    assert!(futures_util::poll!(&mut seal).is_pending());
    let resp = c
        .post(format!("{base}/api/v1/send"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 503);
    assert_eq!(resp.headers()["retry-after"], "1");
    assert_eq!(resp.json::<Value>().await.unwrap()["code"], "hub_draining");
    finish.send(()).unwrap();
    busy.wait().await.unwrap();
    drop(seal.await.unwrap());
    assert_eq!(c.get(&health).send().await.unwrap().status(), 200);
}

#[tokio::test]
async fn dsh_requires_current_session_not_history_even_for_same_identity() {
    let (base, state, _dir) = server().await;
    let c = http();
    let mut owner = connect(&base).await;
    let mut other = connect(&base).await;
    let sid = "dsh:已打开";
    let start = json!({"type":"hello","identity":ID,"sessions":[sid],"catalog":[sid,"history"]});
    owner
        .send(WsMsg::Text(start.to_string().into()))
        .await
        .unwrap();
    let welcome = wait(&mut owner, "welcome").await;
    other
        .send(WsMsg::Text(
            json!({"type":"hello","identity":ID,"sessions":["other"],"catalog":[sid]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let foreign = wait(&mut other, "welcome").await;
    other
        .send(WsMsg::Text(start.to_string().into()))
        .await
        .unwrap();
    assert!(wait(&mut other, "error").await["error"]
        .as_str()
        .unwrap()
        .contains("owned"));
    let message = post_in(&c, &base, ID, "test", sid, "to exact DSH").await;
    let frame = wait(&mut owner, "deliver").await;
    assert_eq!(frame["message"]["messageId"], message["messageId"]);
    let request = json!({"actorId":sid,"identity":ID,"attemptCount":1,"state":"accepted",
        "conversationId":message["conversationId"],"messageId":message["messageId"],"actorType":"client"});
    let signed = |lease: &Value| {
        c.post(format!("{base}/channel/ack"))
            .header(
                "X-OAB-Agent-Id-Encoded",
                oab_protocol::mcp::encode_header_utf8(sid),
            )
            .header(
                "X-OAB-Session-Token",
                lease["sessionToken"].as_str().unwrap(),
            )
            .json(&request)
    };
    assert_eq!(signed(&foreign).send().await.unwrap().status(), 401);
    assert_eq!(
        signed(&welcome)
            .header("X-OAB-Agent-Id", "other")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let saved = signed(&welcome)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(saved["state"], "accepted");
    assert_eq!(
        signed(&welcome)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap(),
        saved
    );
    owner
        .send(WsMsg::Text(
            json!({"type":"catalog","sessions":[],"catalog":[sid]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    wait(&mut owner, "welcome").await;
    assert_eq!(signed(&welcome).send().await.unwrap().status(), 401);
    assert_eq!(
        post_status(&c, format!("{base}/channel/ack"), request)
            .await
            .0,
        409
    );
    let reg = state.registry.read().await;
    assert!(reg.dsh_owner(sid, ID).is_none());
    assert!(!reg.agents.contains_key(sid));
}

#[tokio::test]
async fn modern_multi_session_claim_is_atomic_and_supersedes_only_with_higher_epoch() {
    let (base, state, _dir) = server().await;
    let c = http();
    for (aid, ns) in [("alpha", ID), ("beta", ID), ("gamma", "other")] {
        register(&c, &base, aid, "codex", &format!("native-{aid}"), ns).await;
    }
    let claim = |list: Value, epoch: u64| {
        WsMsg::Text(
            json!({"type":"identify_sessions","identity":ID,
        "protocolVersion":4,"profile":"default","agentIds":list,"sessionEpoch":epoch})
            .to_string()
            .into(),
        )
    };
    let mut old = connect(&base).await;
    old.send(claim(json!(["alpha", "gamma"]), 4)).await.unwrap();
    wait(&mut old, "error").await;
    assert!(state.registry.read().await.agent_ws.is_empty());
    old.send(claim(json!(["alpha", "beta"]), 5)).await.unwrap();
    let registered = wait(&mut old, "identified_sessions").await;
    let mut stale = connect(&base).await;
    stale
        .send(claim(json!(["alpha", "beta"]), 4))
        .await
        .unwrap();
    let close = tokio::time::timeout(Duration::from_secs(2), stale.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close,WsMsg::Close(Some(f)) if u16::from(f.code)==4001));
    let mut current = connect(&base).await;
    current
        .send(claim(json!(["alpha", "beta"]), 6))
        .await
        .unwrap();
    let refreshed = wait(&mut current, "identified_sessions").await;
    assert_ne!(refreshed["sessionToken"], registered["sessionToken"]);
    let request =
        json!({"identity":ID,"target":"beta","message":"only beta","clientMessageId":"key"});
    let sent = post_status(&c, format!("{base}/api/v1/send"), request).await;
    assert_eq!(sent.0, 201, "{sent:?}");
    let delivery = wait(&mut current, "channel.message").await;
    assert_eq!(delivery["targetSessionId"], "native-beta");
    assert_eq!(delivery["sessionEpoch"], 6);
    assert_eq!(delivery["data"]["toAgentId"], "beta");
    let mut ack = json!({"messageId":delivery["data"]["messageId"],"conversationId":delivery["data"]["conversationId"],
        "attemptCount":1,"actorId":"beta","actorType":"client","nativeSessionId":"native-beta",
        "state":"accepted","sessionEpoch":6,"deliveryToken":delivery["deliveryToken"]});
    let auth = |aid: &str| json!({"sessionToken":refreshed["sessionToken"],"agentId":aid});
    let read = c.post(format!("{base}/api/v1/sessions/beta/inbox/read?identity={ID}"))
        .json(&json!({"messageIds":[delivery["data"]["messageId"]]}));
    let read = credentials(read, &auth("beta")).send().await.unwrap().error_for_status().unwrap();
    assert_eq!(read.json::<Value>().await.unwrap()["marked"], 1);
    assert_eq!(post_receipt(&c, &base, &auth("alpha"), &ack).await.0, 409);
    assert_eq!(post_receipt(&c, &base, &auth("beta"), &ack).await.0, 200);
    ack["state"] = json!("native_inserted");
    ack["nativeEntryId"] = json!("not-an-omp-proof");
    assert_eq!(post_receipt(&c, &base, &auth("beta"), &ack).await.0, 409);
    current.send(claim(json!(["beta"]), 7)).await.unwrap();
    wait(&mut current, "identified_sessions").await;
    let reg = state.registry.read().await;
    assert!(reg.binding("alpha").is_none());
    assert_eq!(reg.binding("beta").unwrap().epoch, 7);
}

#[tokio::test]
async fn keyed_broadcast_retries_the_result_not_a_changed_audience() {
    let (base, state, _dir) = server().await;
    let c = http();
    let (mut one, _) = omp(&base, "one", 2).await;
    let (mut two, _) = omp(&base, "two", 2).await;
    let req = json!({"identity":ID,"broadcast":true,"message":"original audience","clientMessageId":"fan"});
    let path = format!("{base}/api/v1/send");
    let (code, mut body) = post_status(&c, path.clone(), req.clone()).await;
    assert_eq!(code, 201, "{body}");
    assert_eq!(body["sentCount"], 2);
    wait(&mut one, "channel.message").await;
    wait(&mut two, "channel.message").await;
    let (mut late, _) = omp(&base, "late", 2).await;
    body["replayed"] = json!(true);
    assert_eq!(post_status(&c, path, req).await, (code, body));
    for ws in [&mut one, &mut two, &mut late] {
        assert!(channel_frames(ws, Duration::from_millis(75))
            .await
            .is_empty());
    }
    assert_eq!(stored_conversations(&state), 2);
}

#[tokio::test]
async fn missing_pong_retires_only_that_socket_and_notifies_observers() {
    // Exercise the actual production periods. The dormant client is not
    // polled, so the websocket library cannot auto-reply to a ping.
    let (base, state, _dir) = server().await;
    let (_idle, agent) = omp(&base, "half-open", 33).await;
    let aid = agent["agentId"].as_str().unwrap();
    let mut events = state.event_tx.subscribe();
    let before = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Ok(e) = events.recv().await {
            if e.event.event_type == "agent.offline" && e.event.data["agentId"] == aid {
                return;
            }
        }
        panic!("no offline event");
    })
    .await
    .unwrap();
    assert!(before.elapsed() >= Duration::from_secs(24));
    let index = state.registry.read().await;
    assert!(
        index.binding(aid).is_none()
            && !index.agents.contains_key(aid)
            && index.ws_clients.is_empty()
    );
    drop(index);
    let (_new, _) = omp(&base, "half-open", 34).await;
    let doc: Value = http().get(format!("{base}/api/v1/status?identity={ID}&includeSessions=true")).send().await.unwrap().json().await.unwrap();
    assert!(doc["recentLinks"].as_array().unwrap().iter().any(|event| event["agentId"] == aid && event["change"] == "heartbeat_timed_out"));
}

fn omp_project(sid: &str, epoch: u64, seed: &str, cwd: &str) -> Value {
    let mut claim = hello(sid, epoch);
    claim["projectKey"] = json!(seed);
    claim["cwd"] = json!(cwd);
    claim
}

async fn claim_omp(ws: &mut Ws, frame: &Value, expected: &str) -> Value {
    ws.send(WsMsg::Text(frame.to_string().into()))
        .await
        .unwrap();
    wait(ws, expected).await
}

#[tokio::test]
async fn omp_same_sid_different_projects_never_steal_ownership() {
    let (base, state, _dir) = server().await;
    let c = http();
    let mut aw = connect(&base).await;
    let mut bw = connect(&base).await;
    let a = claim_omp(&mut aw, &omp_project("shared", 10, "/a", "/a"), "hello_ok").await;
    let b = claim_omp(&mut bw, &omp_project("shared", 20, "/b", "/b"), "hello_ok").await;
    assert_ne!(a["agentId"], b["agentId"]);
    let ambiguous = post_status(
        &c,
        format!("{base}/api/v1/send"),
        json!({"identity":ID,"sessionId":"shared","message":"do not guess"}),
    )
    .await;
    assert_eq!(ambiguous.0, 409);
    assert_eq!(stored_conversations(&state), 0);

    // Even a higher epoch cannot reassign a bound SID to a sibling project
    // or use that sibling's seed to assert our actor on a different socket.
    let mut changed = omp_project("shared", 30, "/b", "/b");
    changed["type"] = json!("session.update");
    claim_omp(&mut aw, &changed, "error").await;
    let mut claimant = connect(&base).await;
    let mut mismatch = omp_project("shared", 31, "/b", "/a");
    mismatch["agentId"] = a["agentId"].clone();
    claim_omp(&mut claimant, &mismatch, "error").await;

    let mut update = omp_project("shared", 11, "/a", "/b");
    update["type"] = json!("session.update");
    update["agentId"] = a["agentId"].clone();
    let refreshed = claim_omp(&mut aw, &update, "hello_ok").await;
    assert_eq!(refreshed["agentId"], a["agentId"]);
    let mut successor = connect(&base).await;
    update["type"] = json!("hello");
    update["sessionEpoch"] = json!(12);
    let current = claim_omp(&mut successor, &update, "hello_ok").await;
    assert_eq!(current["agentId"], a["agentId"]);
    let index = state.registry.read().await;
    let aid = a["agentId"].as_str().unwrap();
    let bid = b["agentId"].as_str().unwrap();
    assert_eq!(index.agents[aid].registration.project_path, "/b");
    assert_eq!(index.binding(aid).unwrap().token, current["sessionToken"]);
    assert_eq!(index.binding(bid).unwrap().token, b["sessionToken"]);
    drop(index);

    // Same native SID and same client key, distinct authenticated senders.
    for (sender, target, receiver) in [(&current, &b, &mut bw), (&b, &current, &mut successor)] {
        let args = json!({"target":target["agentId"],"message":"exact"});
        let sent = call(&c, &base, sender, "send", args, "same-intent-key").await;
        let frame = wait(receiver, "channel.message").await;
        assert_eq!(frame["messageId"], sent["message"]["messageId"]);
        assert_eq!(frame["sessionEpoch"], target["sessionEpoch"]);
    }
}

#[tokio::test]
async fn omp_project_seed_preserves_original_ack_and_one_intent_on_fresh_hub() {
    let (base, state, dir) = server().await;
    let c = http();
    let mut aw = connect(&base).await;
    let a = claim_omp(&mut aw, &omp_project("moving", 10, "/a", "/a"), "hello_ok").await;
    let (mut bw, b) = omp(&base, "peer", 20).await;
    let args = json!({"target":b["agentId"],"message":"lost response"});
    let sent = call(&c, &base, &a, "send", args.clone(), "same-intent").await;
    let outbound = wait(&mut bw, "channel.message").await;
    assert_eq!(outbound["messageId"], sent["message"]["messageId"]);
    let question = json!({"target":a["agentId"],"message":"busy follow-up"});
    call(&c, &base, &b, "send", question, "incoming").await;
    let frame = wait(&mut aw, "channel.message").await;
    let accepted = receipt(&a, &frame, "accepted");
    let saved = post_receipt(&c, &base, &a, &accepted).await;
    assert_eq!(saved.0, 200);

    let mut update = omp_project("moving", 11, "/a", "/b");
    update["type"] = json!("session.update");
    update["agentId"] = a["agentId"].clone();
    let refreshed = claim_omp(&mut aw, &update, "hello_ok").await;
    assert_eq!(refreshed["agentId"], a["agentId"]);

    // A distinct SQLite image and an empty registry: neither the old live
    // connection nor an in-memory SID lookup can supply the original scope.
    let backup = state.db(|store| store.backup()).await.unwrap();
    let store = Arc::new(BridgeStore::open(&backup).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let next = AppState::new_isolated(store, tx, dir.path().to_owned());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    next.set_backend_base_url(url.clone()).await;
    let app = router(Arc::clone(&next));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut new_aw = connect(&url).await;
    update["type"] = json!("hello");
    update["sessionEpoch"] = json!(12);
    let new_a = claim_omp(&mut new_aw, &update, "hello_ok").await;
    assert_eq!(new_a["agentId"], a["agentId"]);
    assert_ne!(new_a["instanceId"], a["instanceId"]);
    assert_ne!(new_a["sessionToken"], refreshed["sessionToken"]);
    let (mut new_bw, _) = omp(&url, "peer", 21).await;
    assert_eq!(post_receipt(&c, &url, &new_a, &accepted).await, saved);
    let mut inserted = receipt(&new_a, &frame, "native_inserted");
    inserted["nativeEntryId"] = json!("original-entry");
    assert_eq!(inserted["sessionEpoch"], 10);
    assert_eq!(post_receipt(&c, &url, &new_a, &inserted).await.0, 200);
    let replay = call(&c, &url, &new_a, "send", args, "same-intent").await;
    assert_eq!(replay["message"], sent["message"]);
    assert!(channel_frames(&mut new_bw, Duration::from_millis(100))
        .await
        .is_empty());
    let snap = next
        .conversation_in(outbound["conversationId"].as_str().unwrap(), Some(ID), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        snap.messages
            .iter()
            .filter(|m| m.content == "lost response")
            .count(),
        1
    );
}

/// Use the real claim, replacement, close, and HTTP status paths. A ping barrier
/// synchronizes earlier frames without using timing sleeps to infer ownership.
#[tokio::test]
async fn recent_links_only_record_route_transitions_for_exact_visible_sessions() {
    let (base, state, _tmp) = server().await;
    let c = http();
    let snapshot = |ns: &str, include: bool| c.get(format!(
        "{base}/api/v1/status?identity={ns}&includeSessions={include}")).send();
    let sid = "presence-example";
    let (mut first, owner) = omp(&base, sid, 1).await;
    let aid = owner["agentId"].as_str().unwrap();
    for _ in 0..12 {
        first.send(WsMsg::Text(json!({"type":"ping"}).to_string().into())).await.unwrap();
        wait(&mut first,"pong").await;
    }
    let mut updated = hello(sid, 2);
    updated["type"] = json!("session.update");
    claim_omp(&mut first, &updated, "hello_ok").await;
    let doc: Value = snapshot(ID,true).await.unwrap().json().await.unwrap();
    let links = doc["recentLinks"].as_array().unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["change"], "connected");
    assert_eq!(links[0]["agentId"], aid);
    for (ns, include) in [("other",true),(ID,false)] {
        let doc: Value = snapshot(ns,include).await.unwrap().json().await.unwrap();
        assert!(doc.get("recentLinks").is_none());
    }
    let (mut second, _) = omp(&base, sid, 3).await;
    let doc: Value = snapshot(ID,true).await.unwrap().json().await.unwrap();
    let changes = |v: &Value| v["recentLinks"].as_array().unwrap().iter()
        .map(|e| e["change"].as_str().unwrap().to_owned()).collect::<Vec<_>>();
    assert_eq!(changes(&doc), ["connected", "superseded", "rebound"]);
    let mut events = state.event_tx.subscribe();
    second.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop { let ev = events.recv().await.unwrap(); if ev.event.event_type=="agent.offline" && ev.event.data["agentId"]==aid {break;} }
    }).await.unwrap();
    let doc: Value = snapshot(ID,true).await.unwrap().json().await.unwrap();
    assert!(doc.get("recentLinks").is_none(), "no inventory means no history");
    let (_third, _) = omp(&base,sid,4).await;
    let doc: Value = snapshot(ID,true).await.unwrap().json().await.unwrap();
    assert_eq!(changes(&doc), ["connected","superseded","rebound","peer_closed","connected"]);
}
