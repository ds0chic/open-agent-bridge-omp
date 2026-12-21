use crate::state::submissions::client_key;
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use oab_protocol::api::{ConnectorSetupRequest, MetadataUpdateRequest, ReplyRequest, SendRequest};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/v1/status", get(handle_status))
        .route("/api/v1/peers", get(handle_list_peers))
        .route("/api/v1/harnesses", get(handle_list_harnesses))
        .route("/api/v1/harnesses/{id}/setup", post(handle_setup_harness))
        .route("/api/v1/sessions", get(handle_list_sessions))
        .route("/api/v1/sessions/wake", post(handle_wake_session))
        .route(
            "/api/v1/sessions/{agent}/inbox",
            get(handle_dsh_inbox).post(handle_dsh_read),
        )
        .route("/api/v1/sessions/{agent}/inbox/read", post(handle_dsh_read_ids))
        .route("/api/v1/sessions/metadata", post(handle_update_metadata))
        .route("/api/v1/sessions/{target}", delete(handle_remove_session))
        .route("/api/v1/send", post(handle_send))
        .route("/api/v1/reply", post(handle_reply))
        .route("/api/v1/heal", post(handle_heal))
        .route("/api/v1/gc", post(handle_gc))
        .route("/api/v1/conversations", get(handle_list_conversations))
        .route("/api/v1/conversations/{id}", get(handle_get_conversation))
        .route(
            "/api/v1/conversations/{id}/suppress",
            post(handle_suppress_conv),
        )
        .route(
            "/api/v1/conversations/{id}/revive",
            post(handle_revive_conv),
        )
        .route(
            "/api/v1/conversations/{id}/pause",
            post(handle_pause_conv),
        )
        .route(
            "/api/v1/conversations/{id}/resume",
            post(handle_resume_conv),
        )
        // V2 legacy aliases for smooth cutover
        .route("/v2/discover", get(handle_list_sessions))
        .route("/v2/send", post(handle_send))
        .route("/v2/heal", post(handle_heal))
        .route("/v2/gc", post(handle_gc))
}

#[derive(Deserialize)]
struct DshInboxQuery {
    identity: String,
    pending: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DshReadRequest {
    conversation_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DshReadIds {
    message_ids: Vec<String>,
    conversation_id: Option<String>,
}

async fn handle_dsh_inbox(
    State(state): State<Arc<AppState>>,
    Path(agent): Path<String>,
    Query(q): Query<DshInboxQuery>,
) -> Response {
    match state
        .db(move |db| db.dsh_unread(&q.identity, &agent, q.pending.unwrap_or(true)))
        .await
    {
        Ok(messages) => Json(messages).into_response(),
        Err(error) => internal(error),
    }
}

async fn handle_dsh_read(
    State(state): State<Arc<AppState>>,
    Path(agent): Path<String>,
    Query(q): Query<DshInboxQuery>,
    Json(req): Json<DshReadRequest>,
) -> Response {
    mark_inbox_read(state, q.identity, agent, req.conversation_id, None).await
}

// A distinct endpoint prevents older Hubs from ignoring messageIds and clearing the whole inbox.
async fn handle_dsh_read_ids(
    State(state): State<Arc<AppState>>,
    Path(agent): Path<String>,
    Query(q): Query<DshInboxQuery>,
    headers: HeaderMap,
    Json(req): Json<DshReadIds>,
) -> Response {
    let auth = match state.authenticate(&headers).await {
        Ok(auth) => auth,
        Err(status) => return status.into_response(),
    };
    if let Err(status) = state.bind_actor(auth.as_ref(), &mut Some(agent.clone()), &mut Some(q.identity.clone())).await {
        return status.into_response();
    }
    if req.message_ids.len() > oab_store::DSH_INBOX_LIMIT {
        return (StatusCode::BAD_REQUEST, "messageIds exceeds inbox display limit").into_response();
    }
    mark_inbox_read(state, q.identity, agent, req.conversation_id, Some(req.message_ids)).await
}

async fn mark_inbox_read(
    state: Arc<AppState>, identity: String, agent: String,
    conversation: Option<String>, ids: Option<Vec<String>>,
) -> Response {
    match state
        .db(move |db| db.mark_dsh_inbox_read(&identity, &agent, conversation.as_deref(), ids.as_deref()))
        .await
    {
        Ok(marked) => Json(json!({ "marked": marked })).into_response(),
        Err(error) => internal(error),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentityQuery {
    state: Option<oab_protocol::api::LifecycleState>,
    identity: Option<String>,
    query: Option<String>,
    harness: Option<String>,
    include_dropped: Option<bool>,
    include_peers: Option<bool>,
    peer: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeersQuery {
    refresh: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HealReq {
    target: Option<String>,
    all: Option<bool>,
    gc: Option<bool>,
    identity: Option<String>,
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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusQuery {
    identity: Option<String>,
    #[serde(default)]
    include_sessions: bool,
}

async fn handle_status(
    State(state): State<Arc<AppState>>,
    Query(q): Query<StatusQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    match state.status_snapshot(identity, q.include_sessions).await {
        Ok(status) => Json(status).into_response(),
        Err(e) => internal(e),
    }
}

async fn handle_list_peers(
    State(state): State<Arc<AppState>>,
    Query(q): Query<PeersQuery>,
) -> impl IntoResponse {
    let force = q.refresh.unwrap_or(false);
    Json(state.tailscale.status_or_refresh(force).await)
}

async fn handle_list_harnesses(
    State(state): State<Arc<AppState>>,
    Query(q): Query<IdentityQuery>,
) -> impl IntoResponse {
    let identity = q.identity.as_deref().unwrap_or("global");
    Json(state.list_harnesses(identity).await)
}

async fn handle_setup_harness(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ConnectorSetupRequest>,
) -> Response {
    match state.setup_harness(&id, &req).await {
        Ok(res) => Json(res).into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_wake_session(
    State(state): State<Arc<AppState>>,
    addr: crate::CallerAddress,
    headers: axum::http::HeaderMap,
    Json(req): Json<oab_protocol::api::WakeRequest>,
) -> Response {
    if !crate::local_wake_allowed(addr, &headers) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"Wake requires a direct local connection."})),
        )
            .into_response();
    }
    match state.wake_session(req, None).await {
        Ok(answer) => Json(answer).into_response(),
        Err((status, reason)) => (status, Json(json!({"error":reason}))).into_response(),
    }
}

async fn handle_list_sessions(
    State(state): State<Arc<AppState>>,
    Query(q): Query<IdentityQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    let mut sessions = match state
        .discover_sessions_federated(
            identity,
            q.include_peers.unwrap_or(false),
            q.peer.as_deref(),
        )
        .await
    {
        Ok(s) => s,
        Err(e) => return internal(e),
    };
    if let Some(wanted) = q.state {
        sessions.retain(|s| s.lifecycle.is_some_and(|l| l.state == wanted));
    }
    if !q.include_dropped.unwrap_or(true) {
        sessions.retain(|s| s.ws_connected || s.agent_id.is_some());
    }
    if let Some(h) = q.harness.as_deref().filter(|s| !s.trim().is_empty()) {
        let h_low = h.to_lowercase();
        sessions.retain(|s| s.harness.to_lowercase() == h_low);
    }
    if let Some(term) = q.query.as_deref().filter(|s| !s.trim().is_empty()) {
        let low = term.trim().trim_start_matches('#').to_lowercase();
        sessions.retain(|s| {
            s.short_id.to_lowercase().contains(&low)
                || s.project_name.to_lowercase().contains(&low)
                || s.project_path.to_lowercase().contains(&low)
                || s.name
                    .as_deref()
                    .is_some_and(|n| n.to_lowercase().contains(&low))
                || s.remarks
                    .as_deref()
                    .is_some_and(|r| r.to_lowercase().contains(&low))
                || s.pid.is_some_and(|p| p.to_string() == low)
                || s.native_session_id
                    .as_deref()
                    .is_some_and(|id| id.to_lowercase().contains(&low))
                || s.agent_id
                    .as_deref()
                    .is_some_and(|a| a.to_lowercase().contains(&low))
                || s.peer_id
                    .as_deref()
                    .is_some_and(|p| p.to_lowercase().contains(&low))
                || s.peer_display_name
                    .as_deref()
                    .is_some_and(|d| d.to_lowercase().contains(&low))
        });
    }
    Json(sessions).into_response()
}

async fn handle_update_metadata(
    State(state): State<Arc<AppState>>,
    Json(req): Json<MetadataUpdateRequest>,
) -> Response {
    match state.update_session_metadata(&req).await {
        Ok(meta) => Json(meta).into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_remove_session(
    State(state): State<Arc<AppState>>,
    Path(target): Path<String>,
    Query(q): Query<IdentityQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    match state.remove_session(&target, identity).await {
        Ok(ids) => Json(json!({ "ok": true, "removedAgentIds": ids })).into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubmissionQuery {
    #[serde(default)]
    include_receipt: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<T> {
    #[serde(default)]
    client_message_id: Option<serde_json::Value>,
    #[serde(flatten)]
    args: T,
}

async fn authorize_submission(
    state: &AppState,
    headers: &HeaderMap,
    supplied: Option<&serde_json::Value>,
    actor: &mut Option<String>,
    identity: &mut Option<String>,
) -> Result<Option<String>, StatusCode> {
    let auth = state.authenticate(headers).await?;
    state.bind_actor(auth.as_ref(), actor, identity).await?;
    client_key(headers, supplied)
}

async fn handle_send(
    State(state): State<Arc<AppState>>,
    Query(query): Query<SubmissionQuery>,
    headers: HeaderMap,
    Json(body): Json<Envelope<SendRequest>>,
) -> Response {
    let mut req = body.args;
    let key =
        match authorize_submission(
            &state,
            &headers,
            body.client_message_id.as_ref(),
            &mut req.from_agent_id,
            &mut req.identity,
        )
        .await
        {
            Ok(k) => k,
            Err(code) => return (
                code,
                Json(json!({"error":"invalid request identity, session token or clientMessageId"})),
            )
                .into_response(),
        };
    let request = key.map(|client_message_id| oab_store::ClientRequest {
        identity: req.identity.clone().unwrap_or_else(|| "global".into()),
        actor_id: req
            .from_agent_id
            .clone()
            .unwrap_or_else(|| "oab-panel".into()),
        client_message_id,
        intent: json!({"operation":"send","request":req}),
    });
    match state.submit_send_once(req, request).await {
        Ok(outcome) => (
            StatusCode::CREATED,
            Json(outcome.response_json(&state, query.include_receipt).await),
        )
            .into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_reply(
    State(state): State<Arc<AppState>>,
    Query(query): Query<SubmissionQuery>,
    headers: HeaderMap,
    Json(body): Json<Envelope<ReplyRequest>>,
) -> Response {
    let mut req = body.args;
    let key =
        match authorize_submission(
            &state,
            &headers,
            body.client_message_id.as_ref(),
            &mut req.from_agent_id,
            &mut req.identity,
        )
        .await
        {
            Ok(k) => k,
            Err(code) => return (
                code,
                Json(json!({"error":"invalid request identity, session token or clientMessageId"})),
            )
                .into_response(),
        };
    let request = key.map(|client_message_id| oab_store::ClientRequest {
        identity: req.identity.clone().unwrap_or_else(|| "global".into()),
        actor_id: req
            .from_agent_id
            .clone()
            .unwrap_or_else(|| "oab-panel".into()),
        client_message_id,
        intent: json!({"operation":"reply","request":req}),
    });
    match state.submit_reply_once(req, request).await {
        Ok(outcome) => (
            StatusCode::CREATED,
            Json(outcome.response_json(&state, query.include_receipt).await),
        )
            .into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_heal(State(state): State<Arc<AppState>>, Json(req): Json<HealReq>) -> Response {
    let identity = req.identity.as_deref().unwrap_or("global");
    if state.registered_only() {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error":"heal is unavailable on this profile"})),
        )
            .into_response();
    }
    let all = req.all.unwrap_or(req.target.is_none());
    let gc = req.gc.unwrap_or(false);
    let (report, gc_report) = match state
        .heal_targets(req.target.as_deref(), all, gc, identity)
        .await
    {
        Ok(r) => r,
        Err(e) => return internal(e),
    };
    if let Some(gc_rep) = gc_report {
        Json(json!({
            "attempted": report.attempted,
            "healed": report.healed,
            "results": report.results,
            "gcReport": gc_rep,
        }))
        .into_response()
    } else {
        Json(json!(report)).into_response()
    }
}

async fn handle_gc(
    State(state): State<Arc<AppState>>,
    Query(q): Query<IdentityQuery>,
) -> impl IntoResponse {
    let identity = q.identity.as_deref().unwrap_or("global");
    if state.registered_only() {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error":"gc is unavailable on this profile"})),
        )
            .into_response();
    }
    Json(state.run_gc(identity).await).into_response()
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

/// V2 reads are always scoped to one identity (default `global`, RC-5).
async fn handle_list_conversations(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let pending_only = q.pending.as_deref() == Some("true");
    let include_suppressed = q.include_suppressed.as_deref() == Some("true");
    let identity = q.identity.as_deref().unwrap_or("global");
    match state
        .page(
            Some(identity),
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

async fn handle_get_conversation(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let include_suppressed = q.include_suppressed.as_deref() == Some("true");
    let identity = q.identity.as_deref().unwrap_or("global");
    match state
        .conversation_in(&id, Some(identity), include_suppressed)
        .await
    {
        Ok(Some(snap)) => Json(snap).into_response(),
        Ok(None) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_suppress_conv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    match state
        .set_conversation_archived(&id, Some(identity), true)
        .await
    {
        Ok(true) => Json(json!({ "suppressed": true })).into_response(),
        Ok(false) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_revive_conv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    match state
        .set_conversation_archived(&id, Some(identity), false)
        .await
    {
        Ok(true) => Json(json!({ "revived": true })).into_response(),
        Ok(false) => not_found("Conversation not suppressed"),
        Err(e) => internal(e),
    }
}

async fn handle_pause_conv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global").to_string();
    match state
        .db(move |db| db.set_conversation_paused(&id, &identity, true))
        .await
    {
        Ok(true) => Json(json!({ "paused": true })).into_response(),
        Ok(false) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}

async fn handle_resume_conv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<ConvQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global").to_string();
    match state
        .db(move |db| db.set_conversation_paused(&id, &identity, false))
        .await
    {
        Ok(true) => Json(json!({ "resumed": true, "paused": false })).into_response(),
        Ok(false) => not_found("Conversation not found"),
        Err(e) => internal(e),
    }
}
