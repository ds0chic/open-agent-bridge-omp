use crate::state::{AgentQuery, AppState, HubEvent};
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use oab_protocol::compat::{
    AgentRegistration, ChannelAck, ChannelDeliveryState, ClientInfo, SessionInfo, SessionTransport,
};
use oab_store::{now_ms, DshSessionRecord};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/ws", get(handle_ws))
        .route("/api/v1/ws", get(handle_ws))
}

#[derive(Debug, Deserialize)]
struct WsQuery {
    /// Namespace of an anonymous watcher (the panel); identified agents use their
    /// registration's identity instead.
    identity: Option<String>,
}

/// Which hub events a connection may see (RC-5/RC-6).
#[derive(Debug, Clone)]
struct ConnScope {
    identity: String,
    agent_id: Option<String>,
}

/// The frame a connection receives for `ev`, if any: identified agents get the body of
/// events addressed to them; anonymous watchers get a content-free change notice.
fn frame_for(scope: &ConnScope, ev: &HubEvent) -> Option<String> {
    if ev.identity != scope.identity {
        return None;
    }
    match (&scope.agent_id, &ev.agents) {
        (Some(me), Some(parties)) if !parties.contains(me) => None,
        (Some(_), _) => Some(json!(ev.event).to_string()),
        (None, _) => Some(
            json!({
                "type": "hub.changed",
                "timestamp": ev.event.timestamp,
                "data": { "identity": ev.identity, "event": ev.event.event_type },
            })
            .to_string(),
        ),
    }
}

async fn handle_ws(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    Query(q): Query<WsQuery>,
) -> impl IntoResponse {
    let identity = q.identity.unwrap_or_else(|| "global".into());
    ws.max_message_size(1 << 20).max_frame_size(1 << 20).on_upgrade(move |socket| ws_connection(socket, state, identity))
}

async fn ws_connection(socket: WebSocket, state: Arc<AppState>, identity: String) {
    let conn_id = state.next_ws_id.fetch_add(1, Ordering::Relaxed);
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<String>(64);
    let (scope_tx, scope_rx) = watch::channel(ConnScope {
        identity: identity.clone(),
        agent_id: None,
    });

    state.ws_clients.write().await.insert(conn_id, tx.clone());
    let mut event_rx = state.event_tx.subscribe();

    let snapshot_agents = state
        .list_agents_enriched(&AgentQuery {
            identity: Some(identity),
            ..Default::default()
        })
        .await;
    let _ = tx.try_send(json!({ "type": "snapshot", "agents": snapshot_agents }).to_string());

    let mut writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(direct_msg) = rx.recv() => {
                    if ws_sender.send(WsMessage::Text(direct_msg.into())).await.is_err() {
                        break;
                    }
                }
                event = event_rx.recv() => {
                    let ev = match event {
                        Ok(ev) => ev,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            let frame = json!({ "type": "error", "error": format!("lagged by {n} events; reconnect to refresh") });
                            let _ = ws_sender.send(WsMessage::Text(frame.to_string().into())).await;
                            let _ = ws_sender.send(WsMessage::Close(None)).await;
                            break;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    };
                    let frame = frame_for(&scope_rx.borrow(), &ev);
                    if let Some(raw) = frame {
                        if ws_sender.send(WsMessage::Text(raw.into())).await.is_err() {
                            break;
                        }
                    }
                }
                else => break,
            }
        }
    });

    let mut identified_agent_id: Option<String> = None;

    'frames: loop {
        let msg = tokio::select! {
            _ = &mut writer_task => break,
            frame = ws_receiver.next() => match frame { Some(Ok(msg)) => msg, _ => break },
        };
        let WsMessage::Text(text) = msg else { continue };
        let Ok(frame) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let frame_type = frame.get("type").and_then(|v| v.as_str()).unwrap_or("");

        match frame_type {
            "identify" => {
                let Some(aid) = frame.get("agentId").and_then(|v| v.as_str()) else {
                    continue;
                };
                // An id held by another live connection is not handed over (RC-4, AST-03);
                // the holder's close frees it for a reconnecting successor.
                let taken = {
                    let mut map = state.agent_ws.write().await;
                    let held_elsewhere = match map.get(aid).copied() {
                        Some(holder) if holder != conn_id => {
                            state.ws_clients.read().await.contains_key(&holder)
                        }
                        _ => false,
                    };
                    if !held_elsewhere {
                        map.insert(aid.to_string(), conn_id);
                    }
                    held_elsewhere
                };
                if taken {
                    let _ = tx.send(
                        json!({
                            "type": "error",
                            "agentId": aid,
                            "error": format!("agent {aid} is already identified on another live connection"),
                        })
                        .to_string(),
                    ).await;
                    continue;
                }
                // Re-identifying under a new id retires the old one at once (RC-4, OPUS-08).
                if let Some(prev) = identified_agent_id.replace(aid.to_string()) {
                    if prev != aid {
                        state.release_agent_connection(&prev, conn_id).await;
                    }
                }
                let registered = state.agent_identity(aid).await;
                scope_tx.send_modify(|scope| {
                    if let Some(ident) = registered {
                        scope.identity = ident;
                    }
                    scope.agent_id = Some(aid.to_string());
                });
                let _ = tx.send(json!({ "type": "identified", "agentId": aid }).to_string()).await;
            }
            "agent.message" => {
                if let Some(to_id) = frame
                    .get("data")
                    .and_then(|d| d.get("toAgentId"))
                    .and_then(|v| v.as_str())
                {
                    // Relayed to the target's connection only (RC-6).
                    let target_conn = state.agent_ws.read().await.get(to_id).copied();
                    if let Some(target_conn) = target_conn {
                        let target_tx = state.ws_clients.read().await.get(&target_conn).cloned();
                        if let Some(target_tx) = target_tx {
                            if target_tx.try_send(text.to_string()).is_err() {
                                let _ = tx.send(json!({ "type": "error", "error": "target queue unavailable" }).to_string()).await;
                            }
                        }
                    }
                }
            }
            "hello" | "catalog" => {
                let mut dsh_state = state.dsh_conns.write().await;
                let conn = dsh_state
                    .entry(conn_id)
                    .or_insert_with(|| crate::state::DshConnState {
                        identity: "global".into(),
                        ..Default::default()
                    });
                if let Some(pid) = frame.get("pid").and_then(|v| v.as_u64()) {
                    conn.pid = Some(pid as u32);
                }
                if let Some(host) = frame.get("host").and_then(|v| v.as_str()) {
                    conn.host = Some(host.to_string());
                }
                if let Some(ident) = frame.get("identity").and_then(|v| v.as_str()) {
                    conn.identity = ident.to_string();
                }
                if let Some(pname) = frame.get("processName").and_then(|v| v.as_str()) {
                    conn.process_name = pname.to_string();
                }
                let catalog_vec: Vec<String> = frame
                    .get("catalog")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                if frame.get("catalog").is_some() {
                    conn.catalog = catalog_vec.iter().cloned().collect();
                }
                let sessions_vec: Vec<String> = frame
                    .get("sessions")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let mut removed_sessions = Vec::new();
                if frame.get("sessions").is_some() {
                    let next_set: std::collections::HashSet<String> = sessions_vec.iter().cloned().collect();
                    removed_sessions = conn.sessions.difference(&next_set).cloned().collect();
                    conn.sessions = next_set;
                }
                let conn_snapshot = conn.clone();
                drop(dsh_state);

                if !removed_sessions.is_empty() {
                    let mut dsh_sess = state.dsh_session_ws.write().await;
                    let mut agents = state.agents.write().await;
                    for sid in &removed_sessions {
                        if dsh_sess.get(sid) == Some(&conn_id) {
                            dsh_sess.remove(sid);
                            if agents.remove(sid).is_some() {
                                state.publish(
                                    &conn_snapshot.identity,
                                    None,
                                    "agent.deregistered",
                                    json!({ "agentId": sid }),
                                );
                            }
                        }
                    }
                }

                let base = state.backend_url().await;
                let ws_ep = format!("{}/ws", base.replacen("http", "ws", 1).trim_end_matches('/'));

                for sid in &conn_snapshot.sessions {
                    let name = frame
                        .get("names")
                        .and_then(|m| m.get(sid))
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    let project = frame
                        .get("projects")
                        .and_then(|m| m.get(sid))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    if let Err(e) = state.store.upsert_dsh_session(&DshSessionRecord {
                        agent_id: sid.clone(),
                        kind: "dsh".into(),
                        name: name.clone().unwrap_or_else(|| sid.clone()),
                        project: project.clone(),
                        identity: conn_snapshot.identity.clone(),
                        pid: conn_snapshot.pid,
                        host: conn_snapshot.host.clone(),
                        status: "online".into(),
                        catalog: catalog_vec.clone(),
                        updated_at: now_ms(),
                    }) {
                        let _ = tx.send(json!({ "type": "error", "error": e.to_string() }).to_string()).await;
                        break 'frames;
                    }
                    let reg = AgentRegistration {
                        agent_id: sid.clone(),
                        name: name.clone().unwrap_or_else(|| sid.clone()),
                        url: "dsh://ws".into(),
                        ws_url: ws_ep.clone(),
                        port: 0,
                        project_path: project.clone(),
                        project_name: Path::new(&project)
                            .file_name()
                            .and_then(|s| s.to_str())
                            .filter(|s| !s.is_empty())
                            .unwrap_or("dsh")
                            .to_string(),
                        project_type: "dsh".into(),
                        card: Default::default(),
                        registered_at: now_ms(),
                        entry_type: Some("client".into()),
                        identity: Some(conn_snapshot.identity.clone()),
                        client_info: Some(ClientInfo {
                            client_name: "dsh".into(),
                            client_version: "2.0.0".into(),
                        }),
                        session: Some(SessionInfo {
                            client: "dsh".into(),
                            id: sid.clone(),
                            name,
                            remarks: None,
                            transport: Some(SessionTransport {
                                kind: "ws".into(),
                                endpoint: Some(ws_ep.clone()),
                            }),
                        }),
                        session_status: None,
                        pid: conn_snapshot.pid,
                        host: conn_snapshot.host.clone(),
                    };
                    if let Err(e) = state.register_agent(reg).await {
                        let _ = tx.send(
                            json!({ "type": "error", "sessionId": sid, "error": format!("registration failed: {e:#}") })
                                .to_string(),
                        ).await;
                        break 'frames;
                    }
                    state.dsh_session_ws.write().await.insert(sid.clone(), conn_id);
                }

                let _ = tx.send(
                    json!({
                        "type": "welcome",
                        "identity": conn_snapshot.identity,
                        "sessions": conn_snapshot.sessions.iter().cloned().collect::<Vec<_>>()
                    })
                    .to_string(),
                ).await;

            }
            "ack" => {
                let Some(message_id) = frame.get("messageId").and_then(|v| v.as_str()) else {
                    continue;
                };
                let Some(raw_state) = frame.get("state").and_then(|v| v.as_str()) else {
                    continue;
                };
                let mapped_state = match raw_state {
                    "queued" => ChannelDeliveryState::Queued,
                    "routed" | "claimed" => ChannelDeliveryState::DeliveredToBridge,
                    "accepted" | "displayed_to_client" => ChannelDeliveryState::DisplayedToClient,
                    "settled" | "read" | "answered" => ChannelDeliveryState::Answered,
                    "failed" | "discarded" => ChannelDeliveryState::Failed,
                    _ => continue,
                };
                let refuse = |why: String| {
                    let _ = tx.try_send(
                        json!({ "type": "error", "messageId": message_id, "error": why }).to_string(),
                    );
                };
                let msg = match state.store.get_message(message_id) {
                    Ok(Some(msg)) => msg,
                    Ok(None) => {
                        refuse(format!("ack rejected: message {message_id} not found"));
                        continue;
                    }
                    Err(e) => {
                        refuse(format!("ack rejected: {e:#}"));
                        continue;
                    }
                };
                // Same rule as the DSH registry: the acking connection must own the session
                // it acts as, and that session must be the message's target (RC-4, AST-03).
                let actor_id = frame.get("actorId").and_then(|v| v.as_str()).unwrap_or("");
                let owns = state
                    .dsh_conns
                    .read()
                    .await
                    .get(&conn_id)
                    .is_some_and(|c| c.sessions.contains(actor_id) || c.catalog.contains(actor_id));
                let wrong_target = msg.to_agent_id.as_deref().is_some_and(|to| to != actor_id);
                if !owns || wrong_target {
                    refuse(format!(
                        "ack rejected: this connection does not own {message_id} as `{actor_id}`"
                    ));
                    continue;
                }
                let ack = ChannelAck {
                    conversation_id: msg.conversation_id,
                    message_id: message_id.to_string(),
                    state: mapped_state,
                    actor_id: actor_id.to_string(),
                    actor_type: frame
                        .get("actorType")
                        .and_then(|v| v.as_str())
                        .unwrap_or("client")
                        .to_string(),
                    timestamp: now_ms(),
                    detail: frame.get("detail").and_then(|v| v.as_str()).map(str::to_string),
                    attempt_count: msg.attempt_count,
                };
                if let Err(e) = state.record_and_broadcast_ack(ack) {
                    refuse(format!("ACK write failed: {e:#}"));
                }
            }
            "ping" => {
                let _ = tx.send(json!({ "type": "pong" }).to_string()).await;
            }
            _ => {}
        }
    }

    state.ws_clients.write().await.remove(&conn_id);
    if let Some(aid) = identified_agent_id {
        state.release_agent_connection(&aid, conn_id).await;
    }
    if let Some(dsh_conn) = state.dsh_conns.write().await.remove(&conn_id) {
        let mut dsh_sess = state.dsh_session_ws.write().await;
        let mut agents = state.agents.write().await;
        for sid in dsh_conn.sessions {
            if dsh_sess.get(&sid) == Some(&conn_id) {
                dsh_sess.remove(&sid);
                if agents.remove(&sid).is_some() {
                    state.publish(&dsh_conn.identity, None, "agent.deregistered", json!({ "agentId": sid }));
                }
            }
        }
    }
    writer_task.abort();
}
