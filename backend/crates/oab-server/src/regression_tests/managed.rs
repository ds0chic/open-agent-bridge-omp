//! Isolated managed transport contract with a synthetic native adapter and
//! panel-style watcher. Does not resolve, launch, or drive an actual harness.
use super::{post_in, register, server, Ws, WsMsg, ID};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

async fn receive(ws: &mut Ws, frame_type: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let WsMsg::Text(txt) = ws.next().await.expect("open socket").expect("WS frame") {
                let frame: Value = serde_json::from_str(&txt).expect("JSON frame");
                if frame["type"] == frame_type {
                    return frame;
                }
            }
        }
    }).await.expect("expected WS frames")
}

async fn ws(base: &str, suffix: &str) -> Ws {
    let (connection, _) = tokio_tungstenite::connect_async(
        format!("{}/ws{suffix}", base.replacen("http", "ws", 1)),
    ).await.unwrap();
    connection
}

#[tokio::test]
async fn managed_rebind_does_not_drain_before_durable_native_receipt() {
    const AID: &str = "client-omp-managed-fixture";
    const SID: &str = "ed2917de-5d85-4a6e-b6ff-47988fd409be";
    let (base, state, _tmp) = server().await;
    let gate = Arc::new(crate::drain::Drain::starting());
    let instance = Uuid::new_v4();
    state.managed_instance.set(instance).unwrap();
    assert!(state.drain.set(gate.clone()).is_ok());
    gate.activate();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    register(&client, &base, AID, "omp", SID, ID).await;

    let mut old = ws(&base, "").await;
    assert_eq!(receive(&mut old, "snapshot").await["managedHubInstanceId"], json!(instance.to_string()));
    let claim = json!({"type":"identify_managed","identity":ID,"instanceId":instance.to_string(),
        "sessions":[{"agentId":AID,"client":"omp","nativeSessionId":SID}]});
    old.send(WsMsg::Text(claim.to_string().into())).await.unwrap();
    assert_eq!(receive(&mut old, "identified_managed").await["sessions"], claim["sessions"]);

    // Normal reconnect race: the new HTTP registration arrives before the
    // prior WS closes. Closing it must not delete the fresh registration.
    register(&client, &base, AID, "omp", SID, ID).await;
    old.close(None).await.unwrap();
    drop(old);
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.is_agent_ws_live(AID).await {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    let mut native = ws(&base, "").await;
    receive(&mut native, "snapshot").await;
    native.send(WsMsg::Text(claim.to_string().into())).await.unwrap();
    assert_eq!(receive(&mut native, "identified_managed").await["sessions"], claim["sessions"]);
    let mut panel = ws(&base, &format!("?identity={ID}")).await;
    receive(&mut panel, "snapshot").await;

    let saved = post_in(&client, &base, ID, "managed-fixture-sender", AID, "hello").await;
    let delivered = receive(&mut native, "channel.message").await;
    assert_eq!(delivered["data"]["messageId"], saved["messageId"]);
    assert_eq!(delivered["managedReceipt"]["nativeSessionId"], SID);
    let proof = delivered["managedReceipt"]["proof"].as_str().expect("direct route proof");
    let panel_change = receive(&mut panel, "hub.changed").await;
    assert!(panel_change["data"]["event"].is_string());
    assert!(panel_change["data"].get("content").is_none());

    let put_ack = |state: &str| client.post(format!("{base}/channel/ack")).json(&json!({
        "messageId":saved["messageId"],"conversationId":saved["conversationId"],
        "attemptCount":saved["attemptCount"],"actorId":AID,"actorType":"client","state":state,
        "managedReceiptProof":proof,
    }));
    assert!(put_ack("delivered_to_bridge").send().await.unwrap().status().is_success());
    assert!(!gate.close_when_idle(Duration::from_millis(10)).await);
    assert_eq!(gate.status(), "ok");
    assert!(put_ack("displayed_to_client").send().await.unwrap().status().is_success());
    assert!(gate.close_when_idle(Duration::from_secs(2)).await);
    let snap = state.store.get_conversation_ex(saved["conversationId"].as_str().unwrap(), true).unwrap().unwrap();
    assert_eq!(snap.messages.len(), 1);
    assert_eq!(snap.acknowledgements.len(), 2);
}
