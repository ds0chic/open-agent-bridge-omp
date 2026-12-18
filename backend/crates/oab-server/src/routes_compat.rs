use crate::state::{deterministic_conv_id, AgentQuery, AppState};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use oab_protocol::api::MetadataUpdateRequest;
use oab_protocol::compat::{
    valid_native_id, AgentRegistration, ChannelAck, ChannelDeliveryState, ChannelMessage,
    ChannelMessageKind, RefusalProof, PRE_NATIVE_FAILURE, DELIVERY_UNKNOWN,
};
use oab_store::{now_ms, NativeInsertionProof, ReceiptAccess, DeliveryBinding};
use crate::state::registry::SessionBinding;
use axum::http::HeaderMap;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/health", get(handle_health))
        .route("/agents", get(handle_list_agents))
        .route("/agents/register", post(handle_register_agent))
        .route("/agents/{id}/heartbeat", post(handle_heartbeat))
        .route("/agents/{id}/deregister", post(handle_deregister))
        .route("/agents/deregister", post(handle_deregister_body))
        .route(
            "/agents/{id}",
            get(handle_get_agent).delete(handle_delete_agent),
        )
        .route("/client-session-metadata", post(handle_update_client_meta))
        .route("/channel/messages", post(handle_create_message))
        .route("/channel/ack", post(handle_ack_message))
        .route("/channel/conversations", get(handle_list_conversations))
        .route("/channel/conversations/{id}", get(handle_get_conversation))
        .route(
            "/channel/conversations/{id}/suppress",
            post(handle_suppress_conv),
        )
        .route(
            "/channel/conversations/{id}/revive",
            post(handle_revive_conv),
        )
        .route("/channel/messages/{message_id}", get(handle_get_message))
        .route(
            "/channel/messages/{conv_id}/{msg_id}/status",
            get(handle_message_status),
        )
        .route(
            "/channel/messages/{conv_id}/{msg_id}/resend",
            post(handle_resend_message),
        )
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConvQuery {
    limit: Option<u32>,
    offset: Option<u32>,
    pending: Option<String>,
    include_suppressed: Option<String>,
    agent_id: Option<String>,
    identity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeregisterBody {
    agent_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateMsgReq {
    conversation_id: Option<String>,
    message_id: Option<String>,
    reply_to: Option<String>,
    from_agent_id: String,
    from_agent_name: Option<String>,
    to_agent_id: Option<String>,
    task_id: Option<String>,
    kind: Option<ChannelMessageKind>,
    content: String,
    meta: Option<HashMap<String, Value>>,
    expires_at: Option<i64>,
    requires_ack: Option<bool>,
    expects_response: Option<bool>,
    identity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase",deny_unknown_fields)]
pub(crate) struct AckReq {
    conversation_id: Option<String>,
    message_id: String,
    state: String,
    actor_id: String,
    actor_type: Option<String>,
    timestamp: Option<i64>,
    detail: Option<String>,
    #[serde(alias = "attempt")]
    attempt_count: Option<u32>,
    native_session_id: Option<String>,
    #[serde(alias = "entryId")]
    native_entry_id: Option<String>,
    session_epoch: Option<u64>,
    delivery_token: Option<String>,
    phase: Option<String>,
    identity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetaReq {
    client: Option<String>,
    identity: Option<String>,
    session_id: Option<String>,
    target: Option<String>,
    name: Option<String>,
    remarks: Option<String>,
}

async fn handle_health(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let base = state.backend_url().await;
    let (total_agents, ws_connections, surrogates) = state.registry.counts();
    let uptime_ms = (now_ms() - state.started_at_ms).max(0);
    let status = state.hub_health_status();
    let mut body = json!({
        "status": status,
        "product": "open-agent-bridge",
        "protocolMajor": 2,
        "version": env!("CARGO_PKG_VERSION"),
        "uptimeMs": uptime_ms,
        "agents": total_agents,
        "wsConnections": ws_connections,
        "surrogates": surrogates,
        "httpMcpEndpoint": format!("{}/mcp", base.trim_end_matches('/')),
    });
    if let Some(runtime) = state.runtime.get() {
        body["hub"] = runtime.health();
    }
    if status != "ok" {
        body["code"] = json!("hub_draining");
        return (StatusCode::SERVICE_UNAVAILABLE, [("retry-after", "1")], Json(body)).into_response();
    }
    Json(body).into_response()
}

async fn handle_list_agents(
    State(state): State<Arc<AppState>>,
    Query(q): Query<AgentQuery>,
) -> impl IntoResponse {
    Json(state.list_agents_enriched(&q).await)
}

async fn handle_register_agent(
    State(state): State<Arc<AppState>>,
    Json(reg): Json<AgentRegistration>,
) -> Response {
    if reg.session.as_ref().is_some_and(|s|s.client=="omp") || reg.url=="dsh://ws" {
        return (StatusCode::CONFLICT,Json(json!({"error":"direct session must register on its WebSocket"}))).into_response();
    }
    match state.register_agent(reg).await {
        Ok(entry) => (StatusCode::CREATED, Json(entry)).into_response(),
        Err(e) => internal(e),
    }
}

async fn handle_heartbeat(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Response {
    let mut guard = state.registry.write().await;
    if guard.bindings.contains_key(&id) || guard.dsh_session_ws.contains_key(&id) {
        return (StatusCode::CONFLICT,Json(json!({"error":"use the current session WebSocket"}))).into_response();
    }
    if let Some(entry) = guard.agents.get_mut(&id) {
        let now = now_ms();
        let revived = !entry.healthy || now.saturating_sub(entry.last_heartbeat) > 60_000;
        entry.last_heartbeat = now;
        entry.healthy = true;
        if revived {
            let identity = entry.registration.identity.as_deref().unwrap_or("global");
            state.publish(identity, Some(vec![]), "session.lifecycle", serde_json::Value::Null);
        }
        // A heartbeat is not a routing check. Consult discovery for availability.
        let mut response = entry.clone();
        response.lifecycle = None;
        return Json(response).into_response();
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "Agent not found" })),
    )
        .into_response()
}

// V4 owners release through the current socket, not a stateless legacy
// heartbeat or delayed process-exit callback from a previous generation.
async fn remove_legacy(state:&AppState,id:String)->Response {
    let removed={
        let mut reg=state.registry.write().await;
        if reg.bindings.contains_key(&id) || reg.dsh_session_ws.contains_key(&id) {
            return (StatusCode::CONFLICT,Json(json!({"error":"active V4 session"}))).into_response();
        }
        reg.remove(&id)
    };
    if let Some(e)=removed {state.notify_offline(vec![(e.registration.identity.unwrap_or_else(||"global".into()),id)]);}
    Json(json!({"deregistered":true})).into_response()
}

async fn handle_deregister(State(state): State<Arc<AppState>>,Path(id):Path<String>)->Response {
    remove_legacy(&state,id).await
}

async fn handle_deregister_body(State(state): State<Arc<AppState>>,Json(body):Json<DeregisterBody>)->Response {
    remove_legacy(&state,body.agent_id).await
}

async fn handle_delete_agent(State(state): State<Arc<AppState>>,Path(id):Path<String>)->Response {
    remove_legacy(&state,id).await
}

async fn handle_get_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let query = AgentQuery {
        identity: Some(scope),
        ..AgentQuery::default()
    };
    let list = state.list_agents_enriched(&query).await;
    if let Some(entry) = list.into_iter().find(|e| e.registration.agent_id == id) {
        Json(entry).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Agent not found" })),
        )
            .into_response()
    }
}

async fn handle_update_client_meta(
    State(state): State<Arc<AppState>>,
    Json(req): Json<MetaReq>,
) -> Response {
    match state
        .update_session_metadata(&MetadataUpdateRequest {
            target: req.target,
            client: req.client,
            session_id: req.session_id,
            identity: req.identity,
            name: req.name,
            remarks: req.remarks,
        })
        .await
    {
        Ok(meta) => Json(meta).into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_create_message(
    State(state): State<Arc<AppState>>,
    headers:HeaderMap,
    Json(mut req): Json<CreateMsgReq>,
) -> Response {
    let auth=match state.authenticate(&headers).await { Ok(auth)=>auth,Err(code)=>return code.into_response() };
    if let Err(code)=state.bind_actor(auth.as_ref(),&mut Some(req.from_agent_id.clone()),&mut req.identity).await {
        return (code,Json(json!({"error":"actor or identity mismatch"}))).into_response();
    }
    if req
        .to_agent_id
        .as_deref()
        .and_then(oab_protocol::api::parse_peer_target)
        .is_some()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "Cross-device `<peerId>::<target>` addresses require `POST /api/v1/send` or MCP `send`."
            })),
        )
            .into_response();
    }
    let route = match state.checked_route(
        req.to_agent_id.as_deref(),
        req.identity.as_deref().unwrap_or("global"),
    ).await {
        Ok(route) => route,
        Err((code, err)) => return (code, Json(json!({ "error": err }))).into_response(),
    };
    let msg_id = req
        .message_id
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let conv_id = req.conversation_id.unwrap_or_else(|| {
        if let Some(to) = &req.to_agent_id {
            deterministic_conv_id(&req.from_agent_id, to)
        } else {
            Uuid::new_v4().to_string()
        }
    });
    let msg = ChannelMessage {
        conversation_id: conv_id,
        message_id: msg_id,
        reply_to: req.reply_to,
        from_agent_id: req.from_agent_id,
        from_agent_name: req.from_agent_name,
        to_agent_id: req.to_agent_id,
        task_id: req.task_id,
        kind: req.kind.unwrap_or_default(),
        content: req.content,
        meta: req.meta,
        created_at: now_ms(),
        expires_at: req.expires_at,
        attempt_count: Some(1),
        requires_ack: Some(req.requires_ack.unwrap_or(true)),
        expects_response: req.expects_response,
        identity: Some(req.identity.unwrap_or_else(|| "global".into())),
    };

    let (saved, created) = match state.db(move |db| db.create_routed_message(msg, Some(route))).await {
        Ok(result) => result,
        Err(e) => {
            if e.is::<oab_store::RequestConflict>() {
                return (StatusCode::CONFLICT,Json(json!({"error":e.to_string()}))).into_response();
            }
            if let Some(conflict) = e.downcast_ref::<oab_store::ConversationIdentityConflict>() {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "error": conflict.to_string() })),
                )
                    .into_response();
            }
            return internal(e);
        }
    };
    if created {
        if let Err(e) = state.dispatch_with_receipt(&saved, route).await { return internal(e); }
    }
    let code = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    (code, Json(saved)).into_response()
}

async fn handle_ack_message(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Result<Json<AckReq>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(Json(req)) = body else {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":"invalid ACK fields"}))).into_response();
    };
    let mut auth=match state.authenticate(&headers).await {
        Ok(auth)=>auth,
        Err(code)=>return (code,Json(json!({"error":"invalid session credentials"}))).into_response(),
    };
    let dsh_owner=match &auth {
        Some((aid,b)) if b.epoch==0 => {
            if aid!=&req.actor_id {return StatusCode::CONFLICT.into_response();}
            Some(b.connection)
        }
        _=>None,
    };
    if dsh_owner.is_some(){auth=None;}
    match acknowledge(&state, req, auth, dsh_owner).await {
        Ok(saved) => Json(saved).into_response(),
        Err((code,error)) => (code,Json(json!({"error":error}))).into_response(),
    }
}

pub(crate) async fn acknowledge(
    state: &AppState, req: AckReq, auth: Option<(String, SessionBinding)>, dsh: Option<usize>,
) -> Result<ChannelAck,(StatusCode,String)> {
    let invalid = || (StatusCode::BAD_REQUEST, "invalid ACK fields".to_owned());
    let conflict = || (StatusCode::CONFLICT, "receipt conflicts with the original message, actor, attempt or evidence".to_owned());
    let internal = |error: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR,error.to_string());
    if !valid_native_id(&req.actor_id) || !valid_native_id(&req.message_id)
        || req.conversation_id.as_deref().is_some_and(|s| !valid_native_id(s))
        || req.native_entry_id.as_deref().is_some_and(|s| !valid_native_id(s))
        || req.native_session_id.as_deref().is_some_and(|s| !valid_native_id(s))
        || req.delivery_token.as_deref().is_some_and(|s| !valid_native_id(s))
        || req.attempt_count == Some(0) || req.session_epoch == Some(0)
        || req.phase.as_deref().is_some_and(|phase| phase != "pre_native" || req.state != "failed")
    { return Err(invalid()); }
    let unknown = req.state == "unknown";
    let phase = if unknown { ChannelDeliveryState::Unknown } else {
        serde_json::from_value::<ChannelDeliveryState>(Value::String(req.state)).map_err(|_|invalid())?
    };
    if (phase == ChannelDeliveryState::NativeInserted) != req.native_entry_id.is_some() { return Err(invalid()); }
    let actor_type = req.actor_type.unwrap_or_else(||"client".into());
    if !valid_native_id(&actor_type) || matches!(actor_type.as_str(),"registry"|"bridge"|"peer") { return Err(invalid()); }
    let msg = state.message(&req.message_id).await.map_err(internal)?.ok_or_else(conflict)?;
    let identity = msg.identity.as_deref().unwrap_or("global");
    if req.identity.as_deref().is_some_and(|id| id != identity)
        || req.conversation_id.as_ref().is_some_and(|cid| cid != &msg.conversation_id)
        || req.attempt_count.unwrap_or(1) != msg.attempt_count.unwrap_or(1)
        || msg.to_agent_id.as_ref().is_some_and(|id| id != &req.actor_id) { return Err(conflict()); }

    if auth.is_none() && dsh.is_none() && state.known_dsh(&req.actor_id).await.map_err(internal)? {
        return Err(conflict());
    }
    let mut refusal = None;
    let mut detail = req.detail;
    if unknown {
        let reason = detail.unwrap_or_else(|| "adapter outcome unavailable".into());
        detail = Some(if reason.starts_with(DELIVERY_UNKNOWN) { reason } else { format!("{DELIVERY_UNKNOWN} {reason}") });
    }
    let mut witness = None;
    let pin = if let Some((actor, principal)) = auth.as_ref() {
        if actor != &req.actor_id || principal.identity != identity || actor_type != "client"
            || req.conversation_id.is_none() || req.attempt_count.is_none()
            || req.native_session_id.as_deref() != Some(principal.session.as_str())
            || msg.to_agent_id.as_deref() != Some(actor)
        { return Err(conflict()); }
        if let Some(entry) = req.native_entry_id {
            if !principal.direct_omp { return Err(conflict()); }
            witness = Some(NativeInsertionProof{native_session_id:principal.session.clone(),native_entry_id:entry});
        }
        if req.phase.is_some() {
            let attempt = req.attempt_count.ok_or_else(invalid)?;
            let reason = detail.filter(|s|!s.trim().is_empty()).unwrap_or_else(||"adapter rejected before handoff".into());
            detail = Some(if reason.starts_with(PRE_NATIVE_FAILURE) { reason } else { format!("{PRE_NATIVE_FAILURE} {reason}") });
            refusal = Some(if principal.direct_omp { RefusalProof::LocalOmp(attempt) } else { RefusalProof::DirectAdapter(attempt) });
        }
        Some(DeliveryBinding{
            session_id: principal.session.clone(),
            session_epoch: req.session_epoch.ok_or_else(invalid)?,
            delivery_token: req.delivery_token.ok_or_else(invalid)?,
        })
    } else {
        if req.phase.is_some() || req.delivery_token.is_some() || req.native_session_id.is_some()
            || req.session_epoch.is_some() || req.native_entry_id.is_some()
        { return Err(conflict()); }
        None
    };
    let ack = ChannelAck {
        conversation_id:msg.conversation_id.clone(),message_id:req.message_id,
        actor_id:req.actor_id,actor_type,timestamp:req.timestamp.unwrap_or_else(now_ms),
        attempt_count:req.attempt_count.or(msg.attempt_count),state:phase,refusal,detail,
    };
    // Validate and reserve a queue slot while the owner is current. The DB
    // transaction checks the immutable pin again, even across Hub restarts.
    let job = {
        let index = state.registry.read().await;
        let actor = &ack.actor_id;
        if let Some((id, principal)) = &auth {
            if index.binding(id) != Some(principal) { return Err(conflict()); }
        } else if let Some(conn) = dsh {
            if index.dsh_owner(actor,identity) != Some(conn) { return Err(conflict()); }
        } else if index.bindings.contains_key(actor) || index.dsh_session_ws.contains_key(actor)
            || index.agents.get(actor).is_some_and(|e|e.registration.identity.as_deref().unwrap_or("global") != identity)
            || (msg.to_agent_id.is_none() && !index.agents.contains_key(actor)) {
            return Err(conflict());
        }
        state.enqueue(move |store| {
            if let Some(pin) = pin {
                store.record_bound_ack(&msg,&ack,witness.as_ref(),&pin)
            } else {
                store.record_routed_ack(&msg,&ack,|_|ReceiptAccess::Accept, |_| {})
            }
        }).map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?
    };
    let (saved,created) = job.wait().await.map_err(internal)?.ok_or_else(conflict)?;
    if created { state.publish_ack(&saved).await.map_err(internal)?; }
    Ok(saved)
}

fn internal(e: anyhow::Error) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": e.to_string() })),
    )
        .into_response()
}

fn not_found(what: &str) -> Response {
    (StatusCode::NOT_FOUND, Json(json!({ "error": what }))).into_response()
}

#[derive(Debug, Deserialize)]
struct ScopeQuery {
    identity: Option<String>,
}

async fn resolve_compat_scope(
    state: &AppState,
    headers: &HeaderMap,
    query_identity: Option<String>,
) -> Result<String, Response> {
    let auth = state.authenticate(headers).await.map_err(|code| {
        (
            code,
            Json(json!({ "error": "invalid session credentials" })),
        )
            .into_response()
    })?;
    if let Some((_agent, principal)) = auth {
        if let Some(q_id) = query_identity.as_deref() {
            if q_id != principal.identity {
                return Err((
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "identity mismatch" })),
                )
                    .into_response());
            }
        }
        Ok(principal.identity)
    } else {
        Ok(query_identity.unwrap_or_else(|| "global".to_owned()))
    }
}

async fn handle_get_conversation(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let include_suppressed = q.include_suppressed.as_deref() == Some("true");
    match state
        .conversation_in(&id, Some(&scope), include_suppressed)
        .await
    {
        Ok(Some(snap)) => Json(snap).into_response(),
        Ok(None) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_get_message(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(message_id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let msg = match state.message(&message_id).await {
        Ok(Some(m)) => m,
        Ok(None) => return not_found("Message not found"),
        Err(e) => return internal(e),
    };
    match state
        .conversation_in(&msg.conversation_id, Some(&scope), false)
        .await
    {
        Ok(Some(snap)) => Json(snap).into_response(),
        Ok(None) => not_found("Message not found"),
        Err(e) => internal(e),
    }
}

async fn handle_message_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((conv_id, msg_id)): Path<(String, String)>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match state
        .message_status_view(&conv_id, &msg_id, Some(&scope))
        .await
    {
        Ok(Some(view)) => Json(view).into_response(),
        Ok(None) => not_found("Message not found"),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_resend_message(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((conv_id, msg_id)): Path<(String, String)>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match state.resend(&conv_id, &msg_id, Some(&scope)).await {
        Ok(msg) => Json(json!({ "ok": true, "message": msg })).into_response(),
        Err((code, detail)) => (code, Json(detail)).into_response(),
    }
}

async fn handle_list_conversations(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ConvQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let pending_only = q.pending.as_deref() == Some("true");
    let include_suppressed = q.include_suppressed.as_deref() == Some("true");
    match state
        .page(
            Some(&scope),
            q.agent_id.as_deref(),
            pending_only,
            include_suppressed,
            q.limit.unwrap_or(50).min(200),
            q.offset.unwrap_or(0),
        )
        .await
    {
        Ok(list) => Json(list).into_response(),
        Err(e) => internal(e),
    }
}

async fn handle_suppress_conv(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match state
        .set_conversation_archived(&id, Some(&scope), true)
        .await
    {
        Ok(true) => Json(json!({ "suppressed": true })).into_response(),
        Ok(false) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_revive_conv(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let scope = match resolve_compat_scope(&state, &headers, q.identity).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match state
        .set_conversation_archived(&id, Some(&scope), false)
        .await
    {
        Ok(true) => Json(json!({ "revived": true })).into_response(),
        Ok(false) => not_found("Conversation not suppressed"),
        Err(e) => internal(e),
    }
}

#[cfg(test)]
#[tokio::test]
async fn health_and_status_share_the_existing_readiness_labels() {
    use crate::drain::Drain;
    use oab_store::BridgeStore;
    use std::time::Duration;

    async fn check(state: &Arc<AppState>, expected: &str) {
        let response = handle_health(State(Arc::clone(state))).await.into_response();
        assert_eq!(response.status(), if expected == "ok" { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE });
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        let health: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(health["status"], expected);
        assert_eq!(state.hub_health_status(),expected);
        if expected == "ok" {
            assert_eq!(state.server_status("global").await.unwrap().status,expected);
        } else { assert_eq!(health["code"], "hub_draining"); }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("status.sqlite")).unwrap());
    let (shutdown, _rx) = tokio::sync::mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, shutdown, dir.path().to_owned());
    check(&state, "ok").await; // Ordinary Hub with an empty registry.

    let drain = Arc::new(Drain::starting());
    assert!(state.drain.set(drain.clone()).is_ok());
    check(&state, "starting").await;
    drain.activate();
    check(&state, "ok").await;
    assert!(drain.close_when_idle(Duration::from_secs(1)).await);
    check(&state, "draining").await;
}

#[cfg(test)]
#[tokio::test]
async fn compat_routes_enforce_identity_isolation_and_legacy_global() {
    use oab_protocol::compat::{AgentRegistration, ChannelMessage, ChannelMessageKind};
    use oab_protocol::mcp::{HEADER_AGENT_ID, HEADER_SESSION_TOKEN};
    use oab_store::BridgeStore;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("compat-iso.sqlite")).unwrap());
    let (shutdown, _rx) = tokio::sync::mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, shutdown, dir.path().to_owned());

    // Register one agent in "global" and one in "team-a".
    for (agent_id, ident) in [("agent-global", None), ("agent-a", Some("team-a"))] {
        let reg: AgentRegistration = serde_json::from_value(json!({
            "agentId": agent_id,
            "name": agent_id,
            "url": "http://127.0.0.1:1",
            "projectName": "p",
            "projectPath": "/tmp",
            "identity": ident,
            "registeredAt": now_ms(),
        }))
        .unwrap();
        state.register_agent(reg).await.unwrap();
    }

    // Seed one conversation+message in "global" and one in "team-a".
    for (cid, mid, from, ident) in [
        ("conv-global", "msg-global", "agent-global", "global"),
        ("conv-a", "msg-a", "agent-a", "team-a"),
    ] {
        let msg = ChannelMessage {
            conversation_id: cid.into(),
            message_id: mid.into(),
            reply_to: None,
            from_agent_id: from.into(),
            from_agent_name: None,
            to_agent_id: None,
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: format!("hello {ident}"),
            meta: None,
            created_at: now_ms(),
            expires_at: None,
            attempt_count: Some(1),
            requires_ack: Some(false),
            expects_response: None,
            identity: Some(ident.into()),
        };
        state
            .db(move |db| db.create_routed_message(msg, None))
            .await
            .unwrap();
    }

    // Bind an authenticated V4 session in "team-b".
    let reg_b: AgentRegistration = serde_json::from_value(json!({
        "agentId": "agent-b",
        "name": "agent-b",
        "url": "http://127.0.0.1:1",
        "projectName": "p",
        "projectPath": "/tmp",
        "identity": "team-b",
        "session": { "client": "claude", "id": "sess-b" },
        "sessionStatus": "bound",
        "registeredAt": now_ms(),
    }))
    .unwrap();
    state.register_agent(reg_b).await.unwrap();
    let (ws_tx_b, _ws_rx_b) = tokio::sync::mpsc::channel(8);
    {
        let mut idx = state.registry.write().await;
        idx.ws_clients.insert(1, ws_tx_b);
        idx.agent_ws.insert("agent-b".into(), 1);
        idx.bindings.insert(
            "agent-b".into(),
            SessionBinding {
                connection: 1,
                identity: "team-b".into(),
                session: "sess-b".into(),
                epoch: 1,
                token: "tok-b".into(),
                direct_omp: false,
            },
        );
    }

    // 1. Legacy unauthenticated client without ?identity only sees "global", not "team-a".
    let r = handle_get_agent(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path("agent-global".into()),
        Query(ScopeQuery { identity: None }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    let r = handle_get_agent(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path("agent-a".into()),
        Query(ScopeQuery { identity: None }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    let r = handle_get_conversation(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path("conv-global".into()),
        Query(ConvQuery {
            limit: None,
            offset: None,
            pending: None,
            include_suppressed: None,
            agent_id: None,
            identity: None,
        }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    let r = handle_get_conversation(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path("conv-a".into()),
        Query(ConvQuery {
            limit: None,
            offset: None,
            pending: None,
            include_suppressed: None,
            agent_id: None,
            identity: None,
        }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    let r = handle_get_message(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path("msg-a".into()),
        Query(ScopeQuery { identity: None }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    let r = handle_message_status(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path(("conv-a".into(), "msg-a".into())),
        Query(ScopeQuery { identity: None }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    let r = handle_suppress_conv(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Path("conv-a".into()),
        Query(ScopeQuery { identity: None }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    let r = handle_list_conversations(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Query(ConvQuery {
            limit: None,
            offset: None,
            pending: None,
            include_suppressed: None,
            agent_id: None,
            identity: None,
        }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(r.into_body(), 16384).await.unwrap();
    let list: Value = serde_json::from_slice(&bytes).unwrap();
    let arr = list.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["conversationId"], "conv-global");

    // 2. Authenticated "team-b" client: bad token -> 401; mismatched ?identity=team-a -> 403;
    //    omitted ?identity -> locked to "team-b" (cannot see "global" or "team-a").
    let mut bad_headers = HeaderMap::new();
    bad_headers.insert(HEADER_AGENT_ID, "agent-b".parse().unwrap());
    bad_headers.insert(HEADER_SESSION_TOKEN, "wrong".parse().unwrap());
    let r = handle_get_conversation(
        State(Arc::clone(&state)),
        bad_headers,
        Path("conv-global".into()),
        Query(ConvQuery {
            limit: None,
            offset: None,
            pending: None,
            include_suppressed: None,
            agent_id: None,
            identity: None,
        }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    let mut auth_headers = HeaderMap::new();
    auth_headers.insert(HEADER_AGENT_ID, "agent-b".parse().unwrap());
    auth_headers.insert(HEADER_SESSION_TOKEN, "tok-b".parse().unwrap());
    let r = handle_get_conversation(
        State(Arc::clone(&state)),
        auth_headers.clone(),
        Path("conv-a".into()),
        Query(ConvQuery {
            limit: None,
            offset: None,
            pending: None,
            include_suppressed: None,
            agent_id: None,
            identity: Some("team-a".into()),
        }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    let r = handle_get_conversation(
        State(Arc::clone(&state)),
        auth_headers,
        Path("conv-global".into()),
        Query(ConvQuery {
            limit: None,
            offset: None,
            pending: None,
            include_suppressed: None,
            agent_id: None,
            identity: None,
        }),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
}
