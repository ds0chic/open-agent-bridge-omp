use crate::drain::{closing_signal, Kind};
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
use std::collections::HashSet;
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
    agent_ids: HashSet<String>,
}

/// The frame a connection receives for `ev`, if any: identified agents get the body of
/// events addressed to them; anonymous watchers get a content-free change notice.
fn frame_for(scope: &ConnScope, ev: &HubEvent) -> Option<String> {
    if ev.identity != scope.identity {
        return None;
    }
    if scope.agent_ids.is_empty() {
        return Some(
            json!({
                "type": "hub.changed",
                "timestamp": ev.event.timestamp,
                "data": { "identity": ev.identity, "event": ev.event.event_type },
            })
            .to_string(),
        );
    }
    match &ev.agents {
        Some(parties) if !parties.iter().any(|p| scope.agent_ids.contains(p)) => None,
        _ => Some(json!(ev.event).to_string()),
    }
}

fn native_binding(registration: &AgentRegistration) -> Option<(&str, &str, &str)> {
    let session = registration.session.as_ref()?;
    if session.client != "omp"
        || registration.entry_type.as_deref() != Some("client")
        || registration.session_status.as_deref() != Some("bound")
        || !registration.url.is_empty() || registration.client_info.is_none()
        || session.id.trim().is_empty() || session.client.trim().is_empty()
    {
        return None;
    }
    Some((registration.identity.as_deref().unwrap_or("global"), session.client.as_str(), session.id.as_str()))
}

async fn handle_ws(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    Query(q): Query<WsQuery>,
) -> impl IntoResponse {
    let identity = q.identity.unwrap_or_else(|| "global".into());
    ws.max_message_size(1 << 20).max_frame_size(1 << 20).on_upgrade(move |socket| ws_connection(socket, state, identity))
}

async fn ws_connection(mut socket: WebSocket, state: Arc<AppState>, identity: String) {
    let (_socket_permit, snapshot_permit) = if let Some(drain) = state.drain.get() {
        let Some(socket_permit) = drain.enter(Kind::Socket) else {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(250), socket.send(WsMessage::Close(None))).await;
            return;
        };
        let Some(snapshot_permit) = drain.enter(Kind::Work) else {
            return;
        };
        (Some(socket_permit), Some(snapshot_permit))
    } else {
        (None, None)
    };
    let conn_id = state.next_ws_id.fetch_add(1, Ordering::Relaxed);
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<String>(64);
    let (scope_tx, scope_rx) = watch::channel(ConnScope {
        identity: identity.clone(),
        agent_ids: HashSet::new(),
    });

    state.ws_clients.write().await.insert(conn_id, tx.clone());
    let mut event_rx = state.event_tx.subscribe();

    let snapshot_agents = state
        .list_agents_enriched(&AgentQuery {
            identity: Some(identity),
            ..Default::default()
        })
        .await;
    let mut snapshot = json!({ "type": "snapshot", "agents": snapshot_agents });
    if let Some(instance) = state.managed_instance.get() {
        snapshot["managedHubInstanceId"] = json!(instance.to_string());
    }
    drop(snapshot_permit);

    let writer_drain = state.drain.get().cloned();
    let mut writer_task = tokio::spawn(async move {
        let write = async {
            // The subscriber may have buffered broadcast events while we
            // built the snapshot, but the initial snapshot must come first.
            if ws_sender.send(WsMessage::Text(snapshot.to_string().into())).await.is_err() {
                return;
            }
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
        };
        let closing = tokio::select! {
            _ = write => false,
            _ = closing_signal(writer_drain.as_ref()) => true,
        };
        if closing {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(250), ws_sender.send(WsMessage::Close(None))).await;
        }
    });

    let mut identified_agent_ids: HashSet<String> = HashSet::new();
    let mut writer_finished = false;

    'frames: loop {
        let msg = tokio::select! {
            _ = &mut writer_task => { writer_finished = true; break },
            _ = closing_signal(state.drain.get()) => break,
            frame = ws_receiver.next() => match frame { Some(Ok(msg)) => msg, _ => break },
        };
        let WsMessage::Text(text) = msg else { continue };
        let Ok(frame) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let frame_type = frame.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let _permit = if let Some(drain) = state.drain.get() {
            let kind = if frame_type == "ack" { Kind::Receipt } else { Kind::Work };
            let Some(permit) = drain.enter(kind) else { continue };
            Some(permit)
        } else {
            None
        };

        match frame_type {
            "identify_managed" => {
                let Some(instance) = state.managed_instance.get() else { continue };
                let generation = instance.to_string();
                let reject = || {
                    let _ = tx.try_send(json!({"type":"managed_route_refused","instanceId":generation}).to_string());
                };
                let Some(identity) = frame.get("identity").and_then(|v| v.as_str()) else { reject(); continue; };
                let Some(raw) = frame.get("sessions").and_then(|v| v.as_array()) else { reject(); continue; };
                if raw.is_empty() || raw.len() > 64
                    || frame.get("instanceId").and_then(|v| v.as_str()) != Some(generation.as_str()) {
                    reject();
                    continue;
                }
                let mut requested = HashSet::new();
                let mut map = state.agent_ws.write().await;
                let mut bindings = state.managed_ws_bindings.write().await;
                let registry = state.agents.read().await;
                let live_clients = state.ws_clients.read().await;
                let exact = raw.iter().all(|claim| {
                    let Some(aid) = claim.get("agentId").and_then(|v| v.as_str()) else { return false };
                    let Some(harness) = claim.get("client").and_then(|v| v.as_str()) else { return false };
                    let Some(sid) = claim.get("nativeSessionId").and_then(|v| v.as_str()) else { return false };
                    requested.insert(aid.to_owned())
                        && registry.get(aid).is_some_and(|e| e.healthy
                            && now_ms().saturating_sub(e.last_heartbeat) <= 60_000
                            && matches!(state.route_for(e), crate::state::Route::NativeOnly)
                            && native_binding(&e.registration) == Some((identity, harness, sid)))
                        && map.get(aid).is_none_or(|owner| *owner == conn_id || !live_clients.contains_key(owner))
                });
                if !exact {
                    reject();
                    continue;
                }
                // Queue acceptance before any new route can be selected.
                // No await or network write holds the registry locks.
                if tx.try_send(json!({"type":"identified_managed","instanceId":generation,
                    "identity":identity,"sessions":raw}).to_string()).is_err() {
                    break 'frames;
                }
                for retired in identified_agent_ids.difference(&requested) {
                    if map.get(retired) == Some(&conn_id) {
                        map.remove(retired);
                        bindings.remove(retired);
                    }
                }
                for claim in raw {
                    let aid = claim["agentId"].as_str().expect("validated agent id");
                    let session = claim["nativeSessionId"].as_str().expect("validated native session");
                    map.insert(aid.to_owned(), conn_id);
                    bindings.insert(aid.to_owned(), crate::state::ManagedWsBinding {
                        connection: conn_id, identity: identity.to_owned(), session: session.to_owned(),
                    });
                }
                scope_tx.send_modify(|scope| {
                    scope.identity = identity.to_owned();
                    scope.agent_ids = requested.clone();
                });
                let changed = requested != identified_agent_ids;
                identified_agent_ids = requested;
                drop(live_clients);
                drop(registry);
                drop(bindings);
                drop(map);
                if changed { state.publish(identity, Some(vec![]), "session.lifecycle", Value::Null); }
            }
            "identify" => {
                if state.drain.get().is_some() {
                    let _ = tx.try_send(json!({"type":"managed_route_refused"}).to_string());
                    continue;
                }
                let Some(aid) = frame.get("agentId").and_then(|v| v.as_str()) else {
                    continue;
                };
                // An id held by another live connection is not handed over (RC-4, AST-03);
                // the holder's close frees it for a reconnecting successor.
                let taken = {
                    let mut map = state.agent_ws.write().await;
                    let held_elsewhere = match map.get(aid).copied() {
                        Some(holder) if holder != conn_id => state.ws_clients.read().await.contains_key(&holder),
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
                // Re-identifying under a new single id retires previous ids at once (RC-4, OPUS-08).
                let to_release: Vec<String> = identified_agent_ids
                    .iter()
                    .filter(|prev| prev.as_str() != aid)
                    .cloned()
                    .collect();
                for prev in to_release {
                    identified_agent_ids.remove(&prev);
                    state.release_agent_connection(&prev, conn_id).await;
                }
                let new_route = identified_agent_ids.insert(aid.to_string());
                let registered = state.agent_identity(aid).await;
                if let Some(identity) = registered.as_deref().filter(|_| new_route) {
                    // Registration may have been observed before its live WS.
                    state.publish(identity, Some(vec![]), "session.lifecycle", Value::Null);
                }
                let scope_ids = identified_agent_ids.clone();
                scope_tx.send_modify(|scope| {
                    if let Some(ident) = registered {
                        scope.identity = ident;
                    }
                    scope.agent_ids = scope_ids;
                });
                let _ = tx.send(json!({ "type": "identified", "agentId": aid }).to_string()).await;
            }
            "identify_sessions" => {
                if state.drain.get().is_some() {
                    let _ = tx.try_send(json!({"type":"managed_route_refused"}).to_string());
                    continue;
                }
                // Multi-session host frame (e.g. Antigravity multi-cascade LS, OpenCode 2.x):
                // claims the desired set of agentIds on this connection without retiring active
                // sibling ids, while still enforcing AST-03 ownership isolation against other connections.
                const MAX_MULTI_IDS: usize = 64;
                let Some(raw_ids) = frame.get("agentIds").and_then(|v| v.as_array()) else {
                    continue;
                };
                let mut desired: Vec<String> = Vec::new();
                for v in raw_ids {
                    let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                        continue;
                    };
                    if !desired.iter().any(|x| x == s) {
                        desired.push(s.to_string());
                    }
                    if desired.len() >= MAX_MULTI_IDS {
                        break;
                    }
                }
                let mut accepted: Vec<String> = Vec::new();
                let mut rejected: Vec<String> = Vec::new();
                {
                    let mut map = state.agent_ws.write().await;
                    let live_clients = state.ws_clients.read().await;
                    for aid in &desired {
                        let held_elsewhere = match map.get(aid.as_str()).copied() {
                            Some(holder) if holder != conn_id => live_clients.contains_key(&holder),
                            _ => false,
                        };
                        if held_elsewhere {
                            rejected.push(aid.clone());
                        } else {
                            map.insert(aid.clone(), conn_id);
                            accepted.push(aid.clone());
                        }
                    }
                }
                for aid in rejected {
                    let _ = tx
                        .send(
                            json!({
                                "type": "error",
                                "agentId": aid,
                                "error": format!("agent {aid} is already identified on another live connection"),
                            })
                            .to_string(),
                        )
                        .await;
                }
                let accepted_set: HashSet<String> = accepted.iter().cloned().collect();
                let to_release: Vec<String> = identified_agent_ids
                    .iter()
                    .filter(|prev| !accepted_set.contains(*prev))
                    .cloned()
                    .collect();
                for prev in to_release {
                    identified_agent_ids.remove(&prev);
                    state.release_agent_connection(&prev, conn_id).await;
                }
                let new_route = !accepted_set.is_subset(&identified_agent_ids);
                identified_agent_ids.extend(accepted.iter().cloned());
                let mut registered_ident = None;
                for aid in &accepted {
                    if let Some(ident) = state.agent_identity(aid).await {
                        registered_ident = Some(ident);
                        break;
                    }
                }
                if let Some(identity) = registered_ident.as_deref().filter(|_| new_route) {
                    state.publish(identity, Some(vec![]), "session.lifecycle", Value::Null);
                }
                let scope_ids = identified_agent_ids.clone();
                scope_tx.send_modify(|scope| {
                    if let Some(ident) = registered_ident {
                        scope.identity = ident;
                    }
                    scope.agent_ids = scope_ids;
                });
                let _ = tx
                    .send(
                        json!({ "type": "identified_sessions", "agentIds": accepted })
                            .to_string(),
                    )
                    .await;
            }
            "agent.message" => {
                let _ = tx
                    .send(
                        json!({
                            "type": "error",
                            "error": "Unsupported WebSocket frame `agent.message`; use `channel.message`."
                        })
                        .to_string(),
                    )
                    .await;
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
    for aid in identified_agent_ids {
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
    if !writer_finished {
        if state.drain.get().is_some_and(|drain| drain.closing())
            && tokio::time::timeout(std::time::Duration::from_millis(350), &mut writer_task).await.is_ok()
        {
            return;
        }
        writer_task.abort();
        let _ = writer_task.await;
    }
}
