//! Two in-process, loopback-only peers. Lose the response *after* origin
//! SQLite commit and a real V4 WS acknowledgement from the synthetic receiver.
use super::*;
use axum::{
    body::{self, Body},
    extract::Request,
    middleware::{self, Next},
};
use oab_protocol::compat::ChannelDeliveryState;
use std::time::Duration;
use tokio::time::timeout;

fn node(ip: IpAddr, name: &str) -> (IpAddr, RawPeerStatus) {
    (
        ip,
        RawPeerStatus {
            id: format!("fixture-{name}"),
            user_id: 1001,
            host_name: name.into(),
            dns_name: format!("{name}.example-net.ts.net."),
            os: "linux".into(),
            tailscale_ips: Some(vec![ip.to_string()]),
            tags: None,
            online: true,
        },
    )
}

type Wire =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn read(ws: &mut Wire, kind: &str) -> Value {
    timeout(Duration::from_secs(3), async {
        while let Some(Ok(WsMsg::Text(text))) = ws.next().await {
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_ne!(v["type"], "error", "{v}");
            if v["type"] == kind {
                return v;
            }
        }
        panic!("missing {kind}");
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn bare_keyed_mesh_reply_recovers_after_lost_native_receipt_without_reinjection() {
    let a: IpAddr = "100.64.0.11".parse().unwrap();
    let b: IpAddr = "100.64.0.22".parse().unwrap();
    let tailnet = Arc::new(SharedTailnet {
        nodes: RwLock::new([node(a, "origin"), node(b, "recipient")].into()),
    });
    let endpoints = Arc::new(RwLock::new(HashMap::new()));
    let origin = spawn_mesh_node(a, tailnet.clone(), endpoints.clone()).await;
    let recipient = spawn_mesh_node(b, tailnet, endpoints.clone()).await;

    // Collect actual peer responses before the returning HTTP body is lost.
    let (observed, mut responses) = mpsc::unbounded_channel();
    let broken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    endpoints
        .write()
        .await
        .insert(a, broken.local_addr().unwrap());
    let app = routes_peer::peer_router(origin.state.clone())
        .layer(middleware::from_fn(move |req: Request, next: Next| {
            let observed = observed.clone();
            async move {
                let is_reply = req.uri().path() == "/api/v1/peer/deliver";
                let response = next.run(req).await;
                if !is_reply {
                    return response;
                }
                let (mut parts, body) = response.into_parts();
                let bytes = body::to_bytes(body, 16384).await.unwrap();
                let result = serde_json::from_slice::<Value>(&bytes).unwrap();
                let replay = result["detail"] == "idempotent replay";
                observed.send((parts.status.as_u16(), result)).unwrap();
                let body = if parts.status == 201 && !replay {
                    parts.headers.remove("content-length");
                    Body::empty()
                } else {
                    Body::from(bytes)
                };
                axum::response::Response::from_parts(parts, body)
            }
        }))
        .into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(broken, app).await.unwrap() });

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(7))
        .build()
        .unwrap();
    let ws_url = origin.local_base.replacen("http", "ws", 1) + "/ws";
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url).await.unwrap();
    read(&mut ws, "snapshot").await;
    let hello = json!({"type":"hello","client":"omp","identity":"global","protocolVersion":4,
        "projectKey":"/fixture","cwd":"/fixture","sessionId":"source","sessionEpoch":7});
    ws.send(WsMsg::Text(hello.to_string().into()))
        .await
        .unwrap();
    let actor = read(&mut ws, "hello_ok").await;
    let auth = |req: reqwest::RequestBuilder| {
        req.header("X-OAB-Agent-Id", actor["agentId"].as_str().unwrap())
            .header(
                "X-OAB-Session-Token",
                actor["sessionToken"].as_str().unwrap(),
            )
    };
    let mut inbox = attach_mock_ws_agent(
        &recipient.local_base,
        "destination",
        "target",
        "claude",
        "sid",
    )
    .await;
    let (first, second) = tokio::join!(
        origin.state.tailscale.refresh_now(true),
        recipient.state.tailscale.refresh_now(true)
    );
    assert_eq!(first.self_peer_id.as_deref(), Some("origin"));
    assert_eq!(second.self_peer_id.as_deref(), Some("recipient"));
    let question = auth(client.post(format!("{}/api/v1/send", origin.local_base)))
        .json(
            &json!({"target":"recipient::destination","message":"question","expectsResponse":true}),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let cid = question["message"]["conversationId"].as_str().unwrap();
    let mid = question["message"]["messageId"].as_str().unwrap();
    assert_eq!(
        timeout(Duration::from_secs(1), inbox.recv())
            .await
            .unwrap()
            .unwrap()["messageId"],
        mid
    );

    let reply = |body: &Value| {
        client
            .post(format!(
                "{}/api/v1/reply?includeReceipt=true",
                recipient.local_base
            ))
            .json(body)
            .send()
    };
    let key = json!({"clientMessageId":"same-key","message":"answer"});
    let mut wrong = key.clone();
    wrong["fromAgentId"] = json!("other-recipient");
    wrong["conversationId"] = json!(cid);
    wrong["replyTo"] = json!(mid);
    assert_eq!(reply(&wrong).await.unwrap().status(), 403);
    assert!(responses.is_empty());

    let lost = tokio::spawn(reply(&key));
    let frame = read(&mut ws, "channel.message").await;
    let rid = frame["messageId"].as_str().unwrap();
    let ack = json!({"conversationId":cid,"messageId":rid,"actorId":actor["agentId"],
        "actorType":"client","state":"native_inserted","nativeSessionId":"source","nativeEntryId":"proof",
        "sessionEpoch":frame["sessionEpoch"],"deliveryToken":frame["deliveryToken"],"attempt":frame["attempt"]});
    let ack_response = auth(client.post(format!("{}/channel/ack", origin.local_base)))
        .json(&ack)
        .send()
        .await
        .unwrap();
    assert_eq!(ack_response.status(), 200);
    let lost = lost.await.unwrap().unwrap();
    assert_eq!(lost.status(), 502);
    assert!(lost.json::<Value>().await.unwrap()["error"]
        .as_str().unwrap().contains("outcome unknown"));
    let (status, first) = responses.try_recv().unwrap();
    assert_eq!(status, 201);
    assert_eq!(first["deliveryState"], "native_inserted");
    assert_eq!(
        recipient.state.store.pending_message_ids(cid).unwrap(),
        [mid]
    );
    assert!(origin
        .state
        .store
        .pending_message_ids(cid)
        .unwrap()
        .is_empty());

    // Before the local key exists, the peer still rejects changed content.
    let mut changed = key.clone();
    changed["message"] = json!("other answer");
    assert_eq!(reply(&changed).await.unwrap().status(), 409);
    assert_eq!(responses.try_recv().unwrap().0, 409);

    let recovered = reply(&key).await.unwrap();
    assert_eq!(recovered.status(), 201);
    let recovered = recovered.json::<Value>().await.unwrap();
    assert_eq!(recovered["message"]["messageId"], rid);
    assert_eq!(recovered["message"]["fromAgentId"], "destination");
    assert_eq!(recovered["deliveryState"], "unknown");
    let (status, replay) = responses.try_recv().unwrap();
    assert_eq!(status, 201);
    assert_eq!(replay["detail"], "idempotent replay");
    assert_eq!(replay["deliveryState"], "native_inserted");

    // There is no pending item left to resolve. Subsequent equal retries
    // terminate locally. Changed arguments must never reach the peer.
    assert_eq!(
        reply(&key).await.unwrap().json::<Value>().await.unwrap(),
        recovered
    );
    for (field, value) in [("message", "other"), ("agentId", "origin::other")] {
        let mut conflict = key.clone();
        conflict[field] = json!(value);
        assert_eq!(reply(&conflict).await.unwrap().status(), 409);
    }
    assert!(responses.is_empty());
    for (node, sender) in [
        (&origin, "recipient::destination"),
        (&recipient, "destination"),
    ] {
        let store = &node.state.store;
        assert!(store.pending_message_ids(cid).unwrap().is_empty());
        let snap = store.get_conversation(cid).unwrap().unwrap();
        assert_eq!(snap.messages.len(), 2);
        let recorded = snap.messages.iter().find(|m| m.message_id == rid).unwrap();
        assert_eq!(recorded.from_agent_id, sender);
        assert_eq!(recorded.reply_to.as_deref(), Some(mid));
        let answers = snap
            .acknowledgements
            .iter()
            .filter(|ack| ack.state == ChannelDeliveryState::Answered)
            .collect::<Vec<_>>();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].actor_id, sender);
        assert_eq!(answers[0].message_id, mid);
    }
    let local = recipient
        .state
        .store
        .message_receipts(cid, rid, Some("global"))
        .unwrap()
        .unwrap();
    assert_eq!(local.status(true, None).state, "unknown");
    assert!(!local.status(true, None).resendable);
    let remote = origin
        .state
        .store
        .message_receipts(cid, rid, Some("global"))
        .unwrap()
        .unwrap();
    assert_eq!(remote.status(true, None).state, "native_inserted");
    assert!(
        timeout(Duration::from_millis(150), read(&mut ws, "channel.message"))
            .await
            .is_err()
    );

    // A legacy implicit sender is not a credential for a modern socket.
    let incoming = serde_json::from_value(json!({
        "messageId":"other-question","conversationId":"modern","identity":"global",
        "fromAgentId":"recipient::destination","toAgentId":actor["agentId"],
        "content":"bound question","createdAt":1,"attemptCount":1,"expectsResponse":true
    }))
    .unwrap();
    origin.state.store.create_message(incoming).unwrap();
    let denied = client
        .post(format!("{}/api/v1/reply", origin.local_base))
        .json(&json!({"message":"answer","conversationId":"modern",
                     "replyTo":"other-question","clientMessageId":"anonymous"}))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);
    assert_eq!(
        origin.state.store.pending_message_ids("modern").unwrap(),
        ["other-question"]
    );
}
