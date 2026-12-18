use futures_util::{SinkExt, StreamExt};
use oab_protocol::api::{PeerBridgeState, TailscaleMeshStatus};
use oab_protocol::compat::{AgentRegistration, ClientInfo, SessionInfo};
use oab_server::routes_peer;
use oab_server::state::AppState;
use oab_server::tailscale::{
    BoxFuture, RawPeerStatus, RawTailnet, RawTailscaleStatus, RawWhoIsNode, RawWhoIsResponse,
    RawWhoIsUserProfile, TailscaleConfig, TailscaleManager, TailscaleProvider, MOCK_REMOTE_IP_HEADER,
    PEER_AUTH_HEADER, PEER_VERSION_HEADER, PEER_VERSION_VALUE,
};
use oab_store::BridgeStore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, RwLock};
use tokio_tungstenite::tungstenite::Message as WsMsg;

struct SharedTailnet {
    nodes: RwLock<HashMap<IpAddr, RawPeerStatus>>,
}

struct NodeMockProvider {
    self_ip: IpAddr,
    tailnet: Arc<SharedTailnet>,
}

impl TailscaleProvider for NodeMockProvider {
    fn status(&self) -> BoxFuture<'_, anyhow::Result<RawTailscaleStatus>> {
        Box::pin(async move {
            let map = self.tailnet.nodes.read().await;
            let self_node = map.get(&self.self_ip).cloned();
            let mut peers = HashMap::new();
            for (ip, p) in map.iter() {
                if *ip != self.self_ip {
                    peers.insert(p.id.clone(), p.clone());
                }
            }
            Ok(RawTailscaleStatus {
                backend_state: "Running".into(),
                magic_dns_suffix: Some("example-net.ts.net".into()),
                current_tailnet: Some(RawTailnet {
                    name: "test@example.com".into(),
                }),
                self_node,
                peer: if peers.is_empty() { None } else { Some(peers) },
                user: None,
            })
        })
    }

    fn whois(&self, ip: IpAddr) -> BoxFuture<'_, anyhow::Result<RawWhoIsResponse>> {
        Box::pin(async move {
            let map = self.tailnet.nodes.read().await;
            let Some(p) = map.get(&ip) else {
                anyhow::bail!("unknown tailscale ip {ip}");
            };
            let is_tagged = p.tags.as_ref().is_some_and(|t| !t.is_empty());
            Ok(RawWhoIsResponse {
                node: RawWhoIsNode {
                    id: 1001,
                    stable_id: p.id.clone(),
                    name: p.dns_name.clone(),
                    hostinfo: None,
                    user: p.user_id,
                    tags: p.tags.clone(),
                },
                user_profile: Some(RawWhoIsUserProfile {
                    id: p.user_id,
                    login_name: if is_tagged {
                        "tagged-devices".into()
                    } else {
                        "owner@example.com".into()
                    },
                    display_name: "Owner".into(),
                }),
            })
        })
    }
}

struct RunningMeshNode {
    _dir: TempDir,
    local_base: String,
    peer_addr: SocketAddr,
    state: Arc<AppState>,
}

async fn spawn_mesh_node(
    self_ip: IpAddr,
    tailnet: Arc<SharedTailnet>,
    endpoints: Arc<RwLock<HashMap<IpAddr, SocketAddr>>>,
) -> RunningMeshNode {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("node.sqlite")).unwrap());
    let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
    let provider = Arc::new(NodeMockProvider {
        self_ip,
        tailnet,
    });
    let ts_mgr = TailscaleManager::new_mock(
        TailscaleConfig::default(),
        provider,
        Arc::clone(&endpoints),
        self_ip,
    );
    let state = AppState::new_isolated_with_tailscale(
        store,
        shutdown_tx,
        dir.path().join("iso"),
        ts_mgr,
    );

    let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = local_listener.local_addr().unwrap();
    state
        .set_backend_base_url(format!("http://{local_addr}"))
        .await;
    let local_app = oab_server::router(Arc::clone(&state));
    tokio::spawn(async move {
        let _ = axum::serve(local_listener, local_app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.recv().await;
            })
            .await;
    });

    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer_listener.local_addr().unwrap();
    endpoints.write().await.insert(self_ip, peer_addr);
    let peer_app = routes_peer::peer_router(Arc::clone(&state))
        .into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move {
        let _ = axum::serve(peer_listener, peer_app).await;
    });

    RunningMeshNode {
        _dir: dir,
        local_base: format!("http://{local_addr}"),
        peer_addr,
        state,
    }
}

async fn attach_mock_ws_agent(
    local_base: &str,
    agent_id: &str,
    name: &str,
    harness: &str,
    native_sid: &str,
) -> tokio::sync::mpsc::UnboundedReceiver<Value> {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let ws_url = local_base.replacen("http", "ws", 1) + "/ws";
    let reg = AgentRegistration {
        agent_id: agent_id.into(),
        name: name.into(),
        url: String::new(),
        ws_url: ws_url.clone(),
        port: 0,
        project_path: "/work/demo".into(),
        project_name: "demo".into(),
        project_type: "rust".into(),
        card: Default::default(),
        registered_at: 0,
        entry_type: Some("client".into()),
        identity: Some("global".into()),
        client_info: Some(ClientInfo {
            client_name: harness.into(),
            client_version: "2.0.0".into(),
        }),
        session: Some(SessionInfo {
            client: harness.into(),
            id: native_sid.into(),
            name: Some(name.into()),
            remarks: None,
            transport: None,
        }),
        session_status: Some("active".into()),
        pid: Some(4242),
        host: None,
    };
    client
        .post(format!("{local_base}/agents/register"))
        .json(&reg)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let (ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let (mut sink, mut stream) = ws.split();
    sink.send(WsMsg::Text(
        json!({ "type": "identify", "agentId": agent_id })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let (inbox_tx, inbox_rx) = mpsc::unbounded_channel::<Value>();
    let base_owned = local_base.to_string();
    let aid_owned = agent_id.to_string();
    tokio::spawn(async move {
        let ack_client = reqwest::Client::builder().no_proxy().build().unwrap();
        while let Some(Ok(WsMsg::Text(txt))) = stream.next().await {
            let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                continue;
            };
            if v.get("type").and_then(|e| e.as_str()) == Some("channel.message") {
                if let Some(msg) = v.get("data") {
                    let mid = msg["messageId"].as_str().unwrap_or("").to_string();
                    let cid = msg["conversationId"].as_str().unwrap_or("").to_string();
                    let attempt = msg["attemptCount"].as_u64().unwrap_or(1);
                    let _ = ack_client
                        .post(format!("{base_owned}/channel/ack"))
                        .json(&json!({
                            "conversationId": cid,
                            "messageId": mid,
                            "state": "displayed_to_client",
                            "actorId": aid_owned,
                            "actorType": "client",
                            "attemptCount": attempt,
                            "detail": "displayed in test client"
                        }))
                        .send()
                        .await;
                    let _ = inbox_tx.send(msg.clone());
                }
            }
        }
        drop(sink);
    });

    // Wait briefly for `identified`
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    inbox_rx
}

#[tokio::test]
async fn non_oab_http_detail_reports_the_responding_endpoint() {
    let self_ip: IpAddr = "100.64.0.10".parse().unwrap();
    let peer_ip: IpAddr = "100.64.0.11".parse().unwrap();
    let mock_node = |name: &str, ip: IpAddr| RawPeerStatus {
        id: name.into(),
        dns_name: format!("{name}.example-net.ts.net."),
        user_id: 1,
        tailscale_ips: Some(vec![ip.to_string()]),
        online: true,
        ..Default::default()
    };
    let provider = Arc::new(NodeMockProvider {
        self_ip,
        tailnet: Arc::new(SharedTailnet {
            nodes: RwLock::new(HashMap::from([
                (self_ip, mock_node("local", self_ip)),
                (peer_ip, mock_node("remote", peer_ip)),
            ])),
        }),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = axum::Router::new().fallback(|| async { axum::http::StatusCode::FORBIDDEN });
        axum::serve(listener, app).await.unwrap();
    });
    let manager = TailscaleManager::new_mock(
        TailscaleConfig::default(),
        provider,
        Arc::new(RwLock::new(HashMap::from([(peer_ip, addr)]))),
        self_ip,
    );
    let status = manager.refresh_now(true).await;
    server.abort();
    let peer = status.peers.iter().find(|p| !p.is_self).unwrap();
    assert_eq!(peer.bridge_state, PeerBridgeState::TailscaleOnlineNoOab);
    assert_eq!(peer.detail, Some(format!("http://{addr} returned non-OAB HTTP 403")));
}

#[tokio::test]
async fn tailscale_mesh_discovery_security_and_bidirectional_messaging() {
    let ip_win: IpAddr = "100.64.0.11".parse().unwrap();
    let ip_mac: IpAddr = "100.64.0.22".parse().unwrap();
    let ip_iphone: IpAddr = "100.64.0.33".parse().unwrap();
    let ip_stranger: IpAddr = "100.77.10.9".parse().unwrap();
    let ip_tagged: IpAddr = "100.88.20.5".parse().unwrap();

    let owner_uid: i64 = 1000000000000001;
    let stranger_uid: i64 = 9999999911111111;
    let tagged_synth_uid: i64 = 7777777700000000;

    let mut initial_nodes = HashMap::new();
    initial_nodes.insert(
        ip_win,
        RawPeerStatus {
            id: "n-win".into(),
            user_id: owner_uid,
            host_name: "DEV-WORKSTATION".into(),
            dns_name: "dev-workstation.example-net.ts.net.".into(),
            os: "windows".into(),
            tailscale_ips: Some(vec![ip_win.to_string()]),
            tags: None,
            online: true,
        },
    );
    initial_nodes.insert(
        ip_mac,
        RawPeerStatus {
            id: "n-mac".into(),
            user_id: owner_uid,
            host_name: "Alice的MacBook Pro".into(),
            dns_name: "alicemacbook-pro.example-net.ts.net.".into(),
            os: "macOS".into(),
            tailscale_ips: Some(vec![ip_mac.to_string()]),
            tags: None,
            online: true,
        },
    );
    initial_nodes.insert(
        ip_iphone,
        RawPeerStatus {
            id: "n-ios".into(),
            user_id: owner_uid,
            host_name: "localhost".into(), // Real-world iPhone HostName="localhost" trap!
            dns_name: "iphone-demo.example-net.ts.net.".into(),
            os: "iOS".into(),
            tailscale_ips: Some(vec![ip_iphone.to_string()]),
            tags: None,
            online: true,
        },
    );
    initial_nodes.insert(
        ip_stranger,
        RawPeerStatus {
            id: "n-stranger".into(),
            user_id: stranger_uid,
            host_name: "colleague-pc".into(),
            dns_name: "colleague-pc.example-net.ts.net.".into(),
            os: "linux".into(),
            tailscale_ips: Some(vec![ip_stranger.to_string()]),
            tags: None,
            online: true,
        },
    );
    initial_nodes.insert(
        ip_tagged,
        RawPeerStatus {
            id: "n-tagged".into(),
            user_id: tagged_synth_uid,
            host_name: "ci-runner".into(),
            dns_name: "ci-runner.example-net.ts.net.".into(),
            os: "linux".into(),
            tailscale_ips: Some(vec![ip_tagged.to_string()]),
            tags: Some(vec!["tag:ci".into()]),
            online: true,
        },
    );

    let tailnet = Arc::new(SharedTailnet {
        nodes: RwLock::new(initial_nodes),
    });
    let endpoints = Arc::new(RwLock::new(HashMap::new()));

    let node_win = spawn_mesh_node(ip_win, Arc::clone(&tailnet), Arc::clone(&endpoints)).await;
    let node_mac = spawn_mesh_node(ip_mac, Arc::clone(&tailnet), Arc::clone(&endpoints)).await;

    let mut win_inbox = attach_mock_ws_agent(
        &node_win.local_base,
        "client-antigravity-win11111",
        "win-agy",
        "antigravity",
        "sid-win-1",
    )
    .await;
    let mut mac_inbox = attach_mock_ws_agent(
        &node_mac.local_base,
        "client-claude-mac22222",
        "mac-claude",
        "claude",
        "sid-mac-2",
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Verify Peer Discovery & Canonical Peer IDs (`iphone-demo`, `alicemacbook-pro`, unauthorized filtering)
    let mesh: TailscaleMeshStatus = client
        .get(format!("{}/api/v1/peers?refresh=true", node_win.local_base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(mesh.enabled);
    assert_eq!(mesh.self_peer_id.as_deref(), Some("dev-workstation"));

    let mac_peer = mesh
        .peers
        .iter()
        .find(|p| p.peer_id == "alicemacbook-pro")
        .expect("mac peer");
    assert_eq!(mac_peer.bridge_state, PeerBridgeState::BridgeReady);
    assert_eq!(mac_peer.online_sessions, 1);

    let ios_peer = mesh
        .peers
        .iter()
        .find(|p| p.peer_id == "iphone-demo")
        .expect("iphone peer disambiguated from localhost");
    assert!(ios_peer.probe_skipped);
    assert_eq!(ios_peer.bridge_state, PeerBridgeState::TailscaleOnlineNoOab);

    let stranger_peer = mesh
        .peers
        .iter()
        .find(|p| p.peer_id == "colleague-pc")
        .unwrap();
    assert_eq!(stranger_peer.bridge_state, PeerBridgeState::PeerUnauthorized);

    let tagged_peer = mesh.peers.iter().find(|p| p.peer_id == "ci-runner").unwrap();
    assert_eq!(tagged_peer.bridge_state, PeerBridgeState::PeerUnauthorized);

    // 2. Verify Zero-Trust Peer Listener Security Matrix
    let peer_base = format!("http://{}", node_mac.peer_addr);
    // 2a. Non-Tailscale LAN IP -> 403
    let lan_res = client
        .get(format!("{peer_base}/api/v1/peer/hello"))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, "192.168.1.50")
        .send()
        .await
        .unwrap();
    assert_eq!(lan_res.status(), 403);
    assert_eq!(
        lan_res.headers().get(PEER_AUTH_HEADER).unwrap(),
        "denied"
    );

    // 2b. DNS Rebinding domain Host header -> 403
    let rebind_res = client
        .get(format!("{peer_base}/api/v1/peer/hello"))
        .header("Host", "evil.attacker.com:4999")
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, ip_win.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(rebind_res.status(), 403);

    // 2c. Browser Origin or Sec-Fetch-Site header -> 403
    let browser_res = client
        .get(format!("{peer_base}/api/v1/peer/sessions"))
        .header("Sec-Fetch-Site", "cross-site")
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, ip_win.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(browser_res.status(), 403);

    // 2d. Different UserID / Unauthorized Tagged Node -> 403
    for bad_ip in [ip_stranger, ip_tagged] {
        let unauth_res = client
            .get(format!("{peer_base}/api/v1/peer/hello"))
            .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
            .header(MOCK_REMOTE_IP_HEADER, bad_ip.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_res.status(), 403);
    }

    // 2e. Admin endpoints (/setup, /shutdown) physically absent on Peer Router -> 404
    let setup_res = client
        .post(format!("{peer_base}/api/v1/harnesses/claude/setup"))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, ip_win.to_string())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(setup_res.status(), 404);

    let shutdown_res = client
        .post(format!("{peer_base}/api/v1/shutdown"))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, ip_win.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(shutdown_res.status(), 404);

    // 3. Federated Session Discovery (`includePeers=true`)
    let fed_sessions: Vec<Value> = client
        .get(format!(
            "{}/api/v1/sessions?includePeers=true",
            node_win.local_base
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(fed_sessions
        .iter()
        .any(|s| s["agentId"] == "alicemacbook-pro::client-claude-mac22222"
            && s["peerId"] == "alicemacbook-pro"
            && s["healable"] == false));

    // Count local clock writes, not just timestamps: sender and recipient
    // refresh exactly once even if send and reply share a millisecond.
    for node in [&node_win, &node_mac] {
        node.state.store.exec_raw_batch("
            CREATE TEMP TRIGGER count_activity AFTER UPDATE OF last_activity_at ON oab_activity
            WHEN NEW.identity='global' BEGIN
                INSERT INTO oab_activity(identity, client, session_id, last_activity_at)
                VALUES('clock-count', NEW.client, NEW.session_id, 1)
                ON CONFLICT(identity, client, session_id)
                DO UPDATE SET last_activity_at=last_activity_at+1;
            END;").unwrap();
    }
    let counts = || (
        node_win.state.store.session_activity("clock-count", "antigravity", "sid-win-1", 0).unwrap(),
        node_mac.state.store.session_activity("clock-count", "claude", "sid-mac-2", 0).unwrap(),
    );

    // 4. Offline remote session fails explicitly with ZERO local SQLite residue
    let bad_send = client
        .post(format!("{}/api/v1/send", node_win.local_base))
        .json(&json!({
            "target": "alicemacbook-pro::nonexistent-agent",
            "fromAgentId": "client-antigravity-win11111",
            "message": "should fail fast"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_send.status(), 409);
    assert!(
        node_win
            .state
            .store
            .list_conversations(false)
            .unwrap()
            .iter()
            .all(|c| node_win.state.store.pending_message_ids(&c.conversation_id).unwrap().is_empty()),
        "failed cross-peer send to offline session must not leave orphan pending rows"
    );

    assert_eq!(counts(), (0, 0));
    // 5. Bidirectional Agent A (Win) -> Agent B (Mac) -> `reply(message=...)` -> Agent A (Win)
    let send_res: Value = client
        .post(format!("{}/api/v1/send", node_win.local_base))
        .json(&json!({
            "target": "alicemacbook-pro::client-claude-mac22222",
            "fromAgentId": "client-antigravity-win11111",
            "fromAgentName": "win-agy",
            "message": "Run cargo test on macOS"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let conv_id = send_res["message"]["conversationId"]
        .as_str()
        .unwrap()
        .to_string();
    let msg_id = send_res["message"]["messageId"]
        .as_str()
        .unwrap()
        .to_string();

    let delivered_on_mac = tokio::time::timeout(std::time::Duration::from_secs(2), mac_inbox.recv())
        .await
        .unwrap()
        .expect("mac agent received message");
    assert_eq!(delivered_on_mac["content"], "Run cargo test on macOS");
    assert_eq!(
        delivered_on_mac["fromAgentId"],
        "dev-workstation::client-antigravity-win11111"
    );

    assert_eq!(counts(), (1, 1));
    // Mac agent calls bare `reply(message=...)` with NO target/conversationId/fromAgentId!
    let reply_res: Value = client
        .post(format!("{}/api/v1/reply", node_mac.local_base))
        .json(&json!({
            "message": "All 40 macOS tests passed!"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        reply_res["targetAgentId"],
        "dev-workstation::client-antigravity-win11111"
    );

    let reply_on_win = tokio::time::timeout(std::time::Duration::from_secs(2), win_inbox.recv())
        .await
        .unwrap()
        .expect("windows agent woken with reply");
    assert_eq!(reply_on_win["content"], "All 40 macOS tests passed!");
    assert_eq!(
        reply_on_win["fromAgentId"],
        "alicemacbook-pro::client-claude-mac22222"
    );

    // Original message on Windows is now marked `answered`
    let st_win: Value = client
        .get(format!(
            "{}/channel/messages/{conv_id}/{msg_id}/status",
            node_win.local_base
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st_win["state"], "answered");
    assert_eq!(st_win["lastAckState"], "answered");

    assert_eq!(counts(), (2, 2));
    // 6. Panel-originated cross-device message (`fromAgentId = "oab-panel"`) ALSO receives remote reply cleanly!
    let panel_send: Value = client
        .post(format!("{}/api/v1/send", node_win.local_base))
        .json(&json!({
            "target": "alicemacbook-pro::client-claude-mac22222",
            "message": "Hello from Windows OAB Panel"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let panel_conv = panel_send["message"]["conversationId"].as_str().unwrap();
    let panel_mid = panel_send["message"]["messageId"].as_str().unwrap();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), mac_inbox.recv())
        .await
        .unwrap()
        .unwrap();

    client
        .post(format!("{}/api/v1/reply", node_mac.local_base))
        .json(&json!({
            "conversationId": panel_conv,
            "message": "Hi Windows Panel!"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let panel_st: Value = client
        .get(format!(
            "{}/channel/messages/{panel_conv}/{panel_mid}/status",
            node_win.local_base
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(panel_st["state"], "answered");
    assert_eq!(panel_st["lastAckState"], "answered");

    // 7. Self-IP masquerade on peer_router is blocked (403), idempotent replay is deduplicated,
    //    cross-sender messageId hijack is rejected (403), and reply target redirection is rejected (409).
    let self_spoof = client
        .get(format!("http://{}/api/v1/peer/hello", node_mac.peer_addr))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, "100.64.0.22")
        .send()
        .await
        .unwrap();
    assert_eq!(self_spoof.status(), 403);

    let replay_resp: Value = client
        .post(format!("http://{}/api/v1/peer/deliver", node_mac.peer_addr))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, "100.64.0.11")
        .json(&json!({
            "messageId": msg_id,
            "conversationId": conv_id,
            "identity": "global",
            "originPeerId": "dev-workstation",
            "fromAgentId": "dev-workstation::client-antigravity-win11111",
            "target": "client-claude-mac22222",
            "content": "Run cargo test on macOS",
            "expectsResponse": true,
            "autoHeal": false,
            "isReply": false,
            "attemptCount": 1
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay_resp["detail"], "idempotent replay");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(80), mac_inbox.recv())
            .await
            .is_err(),
        "idempotent replay must not re-wake target agent"
    );

    let sender_hijack = client
        .post(format!("http://{}/api/v1/peer/deliver", node_mac.peer_addr))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, "100.64.0.11")
        .json(&json!({
            "messageId": msg_id,
            "conversationId": conv_id,
            "identity": "global",
            "originPeerId": "dev-workstation",
            "fromAgentId": "dev-workstation::client-other-attacker",
            "target": "client-claude-mac22222",
            "content": "hijack attempt",
            "expectsResponse": true,
            "autoHeal": false,
            "isReply": false,
            "attemptCount": 2
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sender_hijack.status(), 403);

    // 8. Origin-offline reply preservation + `DELIVERY_UNKNOWN` status backfill under clock skew
    let q2_send: Value = client
        .post(format!("{}/api/v1/send", node_win.local_base))
        .json(&json!({
            "target": "alicemacbook-pro::client-claude-mac22222",
            "fromAgentId": "client-antigravity-win11111",
            "message": "Second question before reboot"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let q2_conv = q2_send["message"]["conversationId"].as_str().unwrap().to_string();
    let q2_mid = q2_send["message"]["messageId"].as_str().unwrap().to_string();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), mac_inbox.recv())
        .await
        .unwrap()
        .unwrap();

    // Reply target redirection on peer_router must be rejected with 409
    let redirect_reply = client
        .post(format!("http://{}/api/v1/peer/deliver", node_win.peer_addr))
        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
        .header(MOCK_REMOTE_IP_HEADER, "100.64.0.22")
        .json(&json!({
            "messageId": "msg-redirect-attempt",
            "conversationId": q2_conv,
            "identity": "global",
            "originPeerId": "alicemacbook-pro",
            "fromAgentId": "alicemacbook-pro::client-claude-mac22222",
            "target": "oab-panel",
            "content": "redirected reply",
            "expectsResponse": false,
            "autoHeal": false,
            "isReply": true,
            "replyTo": q2_mid,
            "attemptCount": 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(redirect_reply.status(), 409);

    // Simulate origin Windows agent disconnecting before Mac replies -> 409 & pending preserved!
    client
        .delete(format!(
            "{}/agents/client-antigravity-win11111",
            node_win.local_base
        ))
        .send()
        .await
        .unwrap();
    let offline_reply = client
        .post(format!("{}/api/v1/reply", node_mac.local_base))
        .json(&json!({
            "conversationId": q2_conv,
            "message": "Reply while win agent offline"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(offline_reply.status(), 409);

    // Re-attach Windows agent -> Mac's retry `reply` now succeeds!
    let mut win_inbox_reborn = attach_mock_ws_agent(
        &node_win.local_base,
        "client-antigravity-win11111",
        "win-agy",
        "antigravity",
        "sid-win-1",
    )
    .await;
    let retry_reply = client
        .post(format!("{}/api/v1/reply", node_mac.local_base))
        .json(&json!({
            "conversationId": q2_conv,
            "message": "Reply after win agent reconnected!"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(retry_reply.status(), 201);
    let reborn_msg = tokio::time::timeout(std::time::Duration::from_secs(2), win_inbox_reborn.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reborn_msg["content"], "Reply after win agent reconnected!");
}

#[path = "tailscale_mesh/keyed_reply.rs"]
mod keyed_reply;
