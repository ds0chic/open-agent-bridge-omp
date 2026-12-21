//! Connections carry a single mode, a single identity and an explicit set of
//! live sessions. Never derive ownership from a DSH catalog or a display label.
mod dsh;
mod session;
use crate::drain::{closing_signal, Kind};
use crate::state::{AppState, HubEvent};
use axum::extract::ws::{CloseFrame, Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use futures_util::StreamExt;
use oab_protocol::{api::LinkChange, compat::valid_native_id};
use oab_store::now_ms;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    path::Path,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::{
    sync::{broadcast, mpsc, watch},
    time::{timeout, Instant},
};
use uuid::Uuid;

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/ws", get(handle_ws))
        .route("/api/v1/ws", get(handle_ws))
}

#[derive(Debug, Deserialize)]
struct WsQuery {
    profile: Option<String>,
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

async fn handle_ws(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    Query(q): Query<WsQuery>,
) -> Response {
    if q.profile
        .as_deref()
        .is_some_and(|v| !v.eq_ignore_ascii_case(state.profile()))
    {
        return axum::http::StatusCode::CONFLICT.into_response();
    }
    let identity = q.identity.unwrap_or_else(|| "global".into());
    ws.max_message_size(1 << 20)
        .max_frame_size(1 << 20)
        .on_upgrade(move |socket| ws_connection(socket, state, identity))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Observer,
    Omp,
    Stdio,
    Dsh,
}

struct Connection {
    id: usize,
    tx: mpsc::Sender<crate::state::outbound::Outbound>,
    scope: ConnScope,
    mode: Mode,
    epoch: u64,
}
impl Connection {
    fn enqueue(&self, frame: Value) -> anyhow::Result<()> {
        self.tx
            .try_send(frame.to_string().into())
            .map_err(|_| anyhow::anyhow!("connection queue unavailable"))
    }
    async fn handle(&mut self, state: &AppState, mut frame: Value) -> anyhow::Result<()> {
        let kind = frame["type"].as_str().unwrap_or("");
        match kind {
            "hello" if frame["client"] == "omp" => {
                anyhow::ensure!(self.mode == Mode::Observer, "hello already received");
                self.omp(state, &frame).await
            }
            "session.update" if self.mode == Mode::Omp => {
                self.omp(state, &frame).await?;
                let ids: Vec<String> = self.scope.agent_ids.iter().cloned().collect();
                for aid in ids {
                    state.touch_trusted_activity(&aid, &self.scope.identity).await;
                }
                Ok(())
            }
            "identify" | "identify_sessions"
                if matches!(self.mode, Mode::Observer | Mode::Stdio) =>
            {
                let was_stdio = self.mode == Mode::Stdio;
                self.identify(state, &frame).await?;
                if was_stdio && kind == "identify_sessions" {
                    let ids: Vec<String> = self.scope.agent_ids.iter().cloned().collect();
                    for aid in ids {
                        state.touch_trusted_activity(&aid, &self.scope.identity).await;
                    }
                }
                Ok(())
            }
            "hello" | "catalog" if matches!(self.mode, Mode::Observer | Mode::Dsh) => {
                self.dsh(state, &frame).await
            }
            "session.activity" if matches!(self.mode, Mode::Omp | Mode::Stdio | Mode::Dsh) => {
                if let Some(aid) = frame.get("agentId").and_then(Value::as_str) {
                    anyhow::ensure!(
                        self.scope.agent_ids.contains(aid),
                        "agentId is not bound to this connection"
                    );
                    state.touch_trusted_activity(aid, &self.scope.identity).await;
                } else {
                    let ids: Vec<String> = self.scope.agent_ids.iter().cloned().collect();
                    for aid in ids {
                        state.touch_trusted_activity(&aid, &self.scope.identity).await;
                    }
                }
                Ok(())
            }
            "channel.ack" if matches!(self.mode, Mode::Omp | Mode::Stdio) => {
                let actor = field(&frame, "actorId")?.to_owned();
                let binding = state
                    .registry
                    .read()
                    .await
                    .binding(&actor)
                    .filter(|b| b.connection == self.id)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("not the bound actor"))?;
                if let Some(frame) = frame.as_object_mut() {
                    frame.remove("type");
                }
                let ack = serde_json::from_value(frame)?;
                let saved =
                    crate::routes_compat::acknowledge(state, ack, Some((actor.clone(), binding)), None)
                        .await
                        .map_err(|(_, why)| anyhow::anyhow!(why))?;
                state.touch_trusted_activity(&actor, &self.scope.identity).await;
                self.enqueue(json!({"type":"channel.ack_ok","data":saved}))
            }
            "ack" if self.mode == Mode::Dsh => {
                frame["state"] = json!(match field(&frame, "state")? {
                    "routed" | "claimed" => "delivered_to_bridge",
                    "settled" | "read" => "answered",
                    "discarded" => "failed",
                    "native_inserted" => anyhow::bail!("DSH cannot attest OMP insertion"),
                    other => other,
                });
                if let Some(frame) = frame.as_object_mut() {
                    frame.remove("type");
                }
                let ack_actor = frame["actorId"].as_str().map(str::to_owned);
                let ack = serde_json::from_value(frame)?;
                crate::routes_compat::acknowledge(state, ack, None, Some(self.id))
                    .await
                    .map_err(|(_, why)| anyhow::anyhow!(why))?;
                if let Some(actor) = ack_actor.as_deref() {
                    if self.scope.agent_ids.contains(actor) {
                        state.touch_trusted_activity(actor, &self.scope.identity).await;
                    }
                }
                Ok(())
            }
            "ping" => self.enqueue(json!({"type":"pong"})),
            "pong" => Ok(()),
            _ => anyhow::bail!("unsupported frame for this session"),
        }
    }
}

fn field<'a>(frame: &'a Value, key: &str) -> anyhow::Result<&'a str> {
    frame[key]
        .as_str()
        .filter(|v| valid_native_id(v))
        .ok_or_else(|| anyhow::anyhow!("invalid {key}"))
}

fn ids(value: &Value) -> anyhow::Result<Vec<String>> {
    let array = value
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("expected a session list"))?;
    anyhow::ensure!(array.len() <= 64, "session list exceeds 64 entries");
    let mut unique = HashSet::new();
    let mut result = Vec::new();
    for id in array {
        let id = id
            .as_str()
            .filter(|v| valid_native_id(v))
            .ok_or_else(|| anyhow::anyhow!("invalid session id"))?;
        anyhow::ensure!(unique.insert(id), "duplicate session id");
        result.push(id.to_owned());
    }
    Ok(result)
}

async fn write(socket: &mut WebSocket, frame: WsMessage) -> bool {
    matches!(
        timeout(Duration::from_secs(2), socket.send(frame)).await,
        Ok(Ok(()))
    )
}

async fn ws_connection(mut socket: WebSocket, state: Arc<AppState>, identity: String) {
    let _socket = match state.drain.get() {
        Some(gate) => match gate.enter(Kind::Socket) {
            Some(p) => Some(p),
            None => return,
        },
        None => None,
    };
    let id = state.next_ws_id.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::channel(64);
    let (stop, mut cancel) = watch::channel(false);
    let mut events = state.event_tx.subscribe();
    let mut conn = Connection {
        id,
        tx,
        mode: Mode::Observer,
        epoch: 0,
        scope: ConnScope {
            identity: identity.clone(),
            agent_ids: HashSet::new(),
        },
    };
    // No process discovery, mount probes, or SQLite on socket startup.
    let agents = {
        let mut reg = state.registry.write().await;
        reg.ws_clients.insert(id, conn.tx.clone());
        reg.cancel.insert(id, stop);
        reg.agents
            .values()
            .filter(|e| e.registration.identity.as_deref().unwrap_or("global") == identity)
            .map(|e| {
                let mut e = e.clone();
                let aid = &e.registration.agent_id;
                let live =
                    reg.agent_ws.contains_key(aid) || reg.dsh_owner(aid, &identity).is_some();
                e.ws_connected = Some(live);
                if !live {
                    e.lifecycle = None;
                    if e.registration.entry_type.as_deref() == Some("client") {
                        e.healthy = false;
                    }
                }
                e
            })
            .collect::<Vec<_>>()
    };
    let snapshot = json!({"type":"snapshot","agents":agents,"instanceId":state.instance(),"profile":state.profile(),"protocolVersion":4});
    let mut replaced = false;
    let mut end = LinkChange::Unknown;
    if write(&mut socket, WsMessage::Text(snapshot.to_string().into())).await {
        let mut next_ping = Instant::now() + Duration::from_secs(15);
        let mut expected: Option<Uuid> = None;
        let mut pong_deadline = next_ping;
        loop {
            if *cancel.borrow() {
                replaced = true;
                break;
            }
            tokio::select! {
                _ = cancel.changed() => { replaced = *cancel.borrow(); break; },
                _ = closing_signal(state.drain.get()) => { end = LinkChange::HubDraining; break; },
                _ = tokio::time::sleep_until(pong_deadline), if expected.is_some()=>{ end = LinkChange::HeartbeatTimedOut; break; },
                _ = tokio::time::sleep_until(next_ping), if expected.is_none()=> {
                    let nonce=Uuid::new_v4();
                    if !write(&mut socket,WsMessage::Ping(nonce.as_bytes().to_vec().into())).await { break; }
                    expected=Some(nonce);
                    pong_deadline=Instant::now()+Duration::from_secs(10);
                    next_ping=Instant::now()+Duration::from_secs(15);
                },
                Some(frame)=rx.recv()=> {
                    if !frame.write_with(|text| write(&mut socket,WsMessage::Text(text.into()))).await { break; }
                },
                incoming=socket.next()=> {
                    match incoming {
                        Some(Ok(WsMessage::Text(text)))=>{
                            let Ok(frame)=serde_json::from_str::<Value>(&text) else { continue; };
                            let _work = match state.drain.get() {
                                Some(gate)=>match gate.enter(Kind::Work) {
                                    Some(p)=>Some(p),None=>{
                                        let _=conn.enqueue(json!({"type":"error","code":"hub_draining","retryAfter":1}));
                                        continue;
                                    }
                                },
                                None=>None,
                            };
                            if let Err(error)=conn.handle(&state,frame).await {
                                if *cancel.borrow() { replaced=true; break; }
                                if conn.enqueue(json!({"type":"error","error":error.to_string()})).is_err(){break;}
                            }
                        }
                        Some(Ok(WsMessage::Pong(bytes)))=> {
                            if expected.is_some_and(|n|n.as_bytes().as_slice()==bytes.as_ref()) {
                                expected=None;
                                let mut reg=state.registry.write().await;
                                for aid in &conn.scope.agent_ids {
                                    if reg.agent_ws.get(aid)==Some(&id) {
                                        if let Some(entry)=reg.agents.get_mut(aid) {
                                            entry.last_heartbeat=now_ms();
                                            entry.healthy=true;
                                        }
                                    }
                                }
                            }
                        }
                        Some(Ok(WsMessage::Ping(_)))=>{},
                        Some(Ok(WsMessage::Close(_)))=>{end = LinkChange::PeerClosed; break;},
                        _=>break,
                    }
                }
                event=events.recv()=> {
                    let event=match event {
                        Ok(ev)=>ev,
                        Err(broadcast::error::RecvError::Lagged(_))=>{
                            end = LinkChange::ObserverLagged;
                            let _=write(&mut socket,WsMessage::Text(json!({"type":"error","error":"event lag; reconnect to refresh"}).to_string().into())).await;
                            break;
                        }
                        Err(_)=>break,
                    };
                    if !conn.scope.agent_ids.is_empty() {
                        let reg=state.registry.read().await;
                        conn.scope.agent_ids.retain(|aid|reg.agent_ws.get(aid)==Some(&id)
                            || reg.dsh_session_ws.get(aid)==Some(&id));
                    }
                    if let Some(raw)=frame_for(&conn.scope,&event) {
                        if !write(&mut socket,WsMessage::Text(raw.into())).await {break;}
                    }
                }
            }
        }
    }
    // Complete unsent deliveries before any potentially slow close handshake.
    drop(rx);
    let retired = state.registry.write().await.retire(id, end);
    state.notify_offline(retired);
    let close = replaced.then(|| CloseFrame {
        code: 4001,
        reason: "session replaced".into(),
    });
    let _ = timeout(
        Duration::from_millis(250),
        socket.send(WsMessage::Close(close)),
    )
    .await;
}
