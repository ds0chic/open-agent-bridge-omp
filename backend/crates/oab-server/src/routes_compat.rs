use crate::state::{deterministic_conv_id, AgentQuery, AppState};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use oab_protocol::api::MetadataUpdateRequest;
use oab_protocol::compat::{
    AgentRegistration, ChannelAck, ChannelDeliveryState, ChannelMessage, ChannelMessageKind,
};
use oab_store::now_ms;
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
#[serde(rename_all = "camelCase")]
struct AckReq {
    conversation_id: Option<String>,
    message_id: String,
    state: ChannelDeliveryState,
    actor_id: Option<String>,
    actor_type: Option<String>,
    timestamp: Option<i64>,
    detail: Option<String>,
    attempt_count: Option<u32>,
    managed_receipt_proof: Option<String>,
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
    let total_agents = state.agents.read().await.len();
    let ws_connections = state.ws_clients.read().await.len();
    let surrogates = state.surrogates.read().await.len();
    let uptime_ms = (now_ms() - state.started_at_ms).max(0);
    let mut body = json!({
        "status": if state.managed_control_failed.load(std::sync::atomic::Ordering::Acquire) {
            "control_unavailable"
        } else { state.drain.get().map_or("ok", |d| d.status()) },
        "product": "open-agent-bridge",
        "protocolMajor": 2,
        "version": env!("CARGO_PKG_VERSION"),
        "uptimeMs": uptime_ms,
        "agents": total_agents,
        "wsConnections": ws_connections,
        "surrogates": surrogates,
        "httpMcpEndpoint": format!("{}/mcp", base.trim_end_matches('/')),
    });
    if let Some(instance) = state.managed_instance.get() {
        body["managedHub"] = json!({ "protocol": oab_protocol::compat::MANAGED_HUB_FORMAT, "instanceId": instance.to_string(), "databaseId": state.managed_db_id.get() });
    }
    Json(body)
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
    match state.register_agent(reg).await {
        Ok(entry) => (StatusCode::CREATED, Json(entry)).into_response(),
        Err(e) => internal(e),
    }
}

async fn handle_heartbeat(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Response {
    let mut guard = state.agents.write().await;
    if let Some(entry) = guard.get_mut(&id) {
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

async fn handle_deregister(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    state.deregister_agent_ids(&[id]).await;
    Json(json!({ "deregistered": true }))
}

async fn handle_deregister_body(
    State(state): State<Arc<AppState>>,
    Json(body): Json<DeregisterBody>,
) -> impl IntoResponse {
    state.deregister_agent_ids(&[body.agent_id]).await;
    Json(json!({ "deregistered": true }))
}

async fn handle_delete_agent(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    state.deregister_agent_ids(&[id]).await;
    Json(json!({ "deregistered": true }))
}

async fn handle_get_agent(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    let list = state.list_agents_enriched(&AgentQuery::default()).await;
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
    Json(req): Json<CreateMsgReq>,
) -> Response {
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
    if state.drain.get().is_some() && req.to_agent_id.as_deref().is_none_or(|to| to == req.from_agent_id) {
        return (StatusCode::CONFLICT, Json(json!({
            "error": "Managed preview requires a named recipient other than the sender; live broadcast and self-delivery are not supported."
        }))).into_response();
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

    let (saved, created) = match state.store.create_message(msg) {
        Ok(result) => result,
        Err(e) => {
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
    Json(req): Json<AckReq>,
) -> Response {
    let msg = match state.store.get_message(&req.message_id) {
        Ok(Some(m)) if req.conversation_id.as_ref().is_none_or(|c| *c == m.conversation_id) => m,
        Ok(_) => return not_found("Message"),
        Err(e) => return internal(e),
    };
    // Only the message's target acknowledges it; an untargeted message is acknowledged by
    // agents registered in its namespace (RC-4, AST-03 / audit D5).
    let actor_id = req.actor_id.unwrap_or_default();
    let may_ack = match msg.to_agent_id.as_deref() {
        Some(to) => to == actor_id,
        None => {
            state.agent_identity(&actor_id).await.as_deref()
                == Some(msg.identity.as_deref().unwrap_or("global"))
        }
    };
    if !may_ack {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": format!(
                    "`{actor_id}` may not acknowledge message {}: only its target may.",
                    msg.message_id
                )
            })),
        )
            .into_response();
    }
    let actor_type = req.actor_type.unwrap_or_else(|| "client".into());
    let managed_proof = if let Some(drain) = state.drain.get().filter(|_| actor_type == "client") {
        let proof = req.managed_receipt_proof.as_deref().and_then(|v| Uuid::parse_str(v).ok());
        if req.attempt_count != msg.attempt_count || !proof.is_some_and(|p| drain.owns_native(&msg, p)) {
            return (StatusCode::CONFLICT, Json(json!({"error":"Managed native receipt is absent, expired, or does not match this handoff"}))).into_response();
        }
        proof
    } else { None };
    let ack = ChannelAck {
        conversation_id: msg.conversation_id.clone(),
        message_id: req.message_id,
        state: req.state,
        actor_id,
        actor_type,
        timestamp: req.timestamp.unwrap_or_else(now_ms),
        detail: req.detail,
        attempt_count: req.attempt_count,
    };
    let (saved, created) = match state.store.add_ack(ack) {
        Ok(r) => r,
        Err(e) => return internal(e),
    };
    if let (Some(drain), Some(proof)) = (state.drain.get(), managed_proof) {
        drain.persisted_native(&msg, &saved, proof);
    }
    if created {
        if let Err(e) = state.publish_ack(&saved) {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    }
    let code = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    (code, Json(saved)).into_response()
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
    /// V1 clients send no identity and keep the unscoped V1 behaviour; a caller that
    /// sends one only sees and changes that identity's conversations (RC-5).
    identity: Option<String>,
}

async fn handle_get_conversation(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let include_suppressed = q.include_suppressed.as_deref() == Some("true");
    match state.conversation_in(&id, q.identity.as_deref(), include_suppressed) {
        Ok(Some(snap)) => Json(snap).into_response(),
        Ok(None) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_get_message(
    State(state): State<Arc<AppState>>,
    Path(message_id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    let msg = match state.store.get_message(&message_id) {
        Ok(Some(m)) => m,
        Ok(None) => return not_found("Message not found"),
        Err(e) => return internal(e),
    };
    match state.conversation_in(&msg.conversation_id, q.identity.as_deref(), false) {
        Ok(Some(snap)) => Json(snap).into_response(),
        Ok(None) => not_found("Message not found"),
        Err(e) => internal(e),
    }
}

async fn handle_message_status(
    State(state): State<Arc<AppState>>,
    Path((conv_id, msg_id)): Path<(String, String)>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    match state.message_status_view(&conv_id, &msg_id, q.identity.as_deref()).await {
        Ok(Some(view)) => Json(view).into_response(),
        Ok(None) => not_found("Message not found"),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_resend_message(
    State(state): State<Arc<AppState>>,
    Path((conv_id, msg_id)): Path<(String, String)>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    match state.resend(&conv_id, &msg_id, q.identity.as_deref()).await {
        Ok(msg) => Json(json!({ "ok": true, "message": msg })).into_response(),
        Err((code, detail)) => (code, Json(detail)).into_response(),
    }
}

async fn handle_list_conversations(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let pending_only = q.pending.as_deref() == Some("true");
    let include_suppressed = q.include_suppressed.as_deref() == Some("true");
    // An `agentId` filter has always implied the caller's identity (default `global`).
    let scope = q
        .identity
        .as_deref()
        .or(q.agent_id.as_ref().map(|_| "global"));
    match state.store.conversation_page(scope, q.agent_id.as_deref(), pending_only, include_suppressed,
        q.limit.unwrap_or(50).min(200), q.offset.unwrap_or(0)) {
        Ok(list) => Json(list).into_response(),
        Err(e) => internal(e),
    }
}

async fn handle_suppress_conv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    match state.set_conversation_archived(&id, q.identity.as_deref(), true) {
        Ok(true) => Json(json!({ "suppressed": true })).into_response(),
        Ok(false) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_revive_conv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ScopeQuery>,
) -> Response {
    match state.set_conversation_archived(&id, q.identity.as_deref(), false) {
        Ok(true) => Json(json!({ "revived": true })).into_response(),
        Ok(false) => not_found("Conversation not suppressed"),
        Err(e) => internal(e),
    }
}
