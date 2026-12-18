use crate::state::AppState;
use crate::tailscale::{
    is_tailscale_ip, AuthorizedPeer, MOCK_REMOTE_IP_HEADER, PEER_AUTH_HEADER, PEER_VERSION_HEADER,
    PEER_VERSION_VALUE,
};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension, Path, Query, Request, State};
use axum::http::header::{HOST, ORIGIN, REFERER};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use oab_protocol::api::{BridgeState, PeerDeliverRequest, PeerHelloResponse};
use serde::Deserialize;
use serde_json::json;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

pub fn peer_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/peer/hello", get(handle_peer_hello))
        .route("/api/v1/peer/sessions", get(handle_peer_sessions))
        .route("/api/v1/peer/deliver", post(handle_peer_deliver))
        .route(
            "/api/v1/peer/messages/{cid}/{mid}/status",
            get(handle_peer_message_status),
        )
        .layer(middleware::from_fn_with_state(state.clone(), crate::admission))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            tailscale_peers_only,
        ))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(state)
}

fn host_is_literal_ip(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => host.rsplit_once(':').map_or(host, |(name, _port)| name),
    };
    name.parse::<IpAddr>().is_ok()
}

fn denied_response(reason: &str) -> Response {
    let mut resp = (
        StatusCode::FORBIDDEN,
        Json(json!({ "error": format!("Refused by Tailscale peer policy: {reason}") })),
    )
        .into_response();
    resp.headers_mut()
        .insert(PEER_AUTH_HEADER, HeaderValue::from_static("denied"));
    resp
}

async fn tailscale_peers_only(
    State(state): State<Arc<AppState>>,
    ConnectInfo(connect_addr): ConnectInfo<SocketAddr>,
    mut req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();

    // 1. Block browser cross-site / same-origin DNS-rebinding requests
    if headers.contains_key(ORIGIN)
        || headers.contains_key(REFERER)
        || headers.contains_key("sec-fetch-site")
        || headers.contains_key("sec-fetch-mode")
    {
        return denied_response("browser requests are forbidden on the peer listener");
    }

    let version_ok = headers
        .get(PEER_VERSION_HEADER)
        .and_then(|v| v.to_str().ok())
        == Some(PEER_VERSION_VALUE);
    if !version_ok {
        return denied_response("missing or unsupported x-oab-peer-version header");
    }

    let host_ok = headers
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(host_is_literal_ip);
    if !host_ok {
        return denied_response("Host header must be a literal IP address");
    }

    // 2. Determine source IP (mock header accepted ONLY in mock test mode over loopback)
    let effective_ip = if state.tailscale.is_mock() && connect_addr.ip().is_loopback() {
        headers
            .get(MOCK_REMOTE_IP_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<IpAddr>().ok())
            .unwrap_or_else(|| connect_addr.ip())
    } else {
        connect_addr.ip()
    };

    if !is_tailscale_ip(effective_ip) {
        return denied_response("caller IP is outside Tailscale CGNAT/ULA space");
    }

    // 3. Verify Tailscale UserID / ACL tag authorization
    match state.tailscale.authorize_peer_ip(effective_ip).await {
        Ok(authed) => {
            req.extensions_mut().insert(authed);
            next.run(req).await
        }
        Err(why) => denied_response(&why),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerIdentityQuery {
    identity: Option<String>,
}

async fn handle_peer_hello(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let peer_id = state
        .tailscale
        .self_peer_id()
        .await
        .unwrap_or_else(|| "local".into());
    let display_name = state.tailscale.self_display_name().await;
    let online_sessions = state.online_session_count_fast().await;
    Json(PeerHelloResponse {
        peer_id,
        display_name,
        os: std::env::consts::OS.into(),
        version: oab_protocol::version().into(),
        online_sessions,
    })
}

async fn handle_peer_sessions(
    State(state): State<Arc<AppState>>,
    Query(q): Query<PeerIdentityQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    match state.discover_sessions(identity).await {
        Ok(list) => {
            let sanitized: Vec<_> = list
                .into_iter()
                .filter(|s| {
                    matches!(
                        s.bridge_state,
                        BridgeState::Online | BridgeState::SurrogateOnline
                    ) && s.agent_id.is_some()
                        && !s.lifecycle.is_some_and(|l| l.state != oab_protocol::api::LifecycleState::Active)
                })
                .map(|mut s| {
                    s.healable = false;
                    s.heal_reason = None;
                    s.sidecar_path = None;
                    s.endpoint_hint = None;
                    s
                })
                .collect();
            Json(sanitized).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn handle_peer_deliver(
    State(state): State<Arc<AppState>>,
    Extension(authed): Extension<AuthorizedPeer>,
    Json(req): Json<PeerDeliverRequest>,
) -> Response {
    if req.origin_peer_id != authed.peer_id {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "origin_peer_id does not match authenticated Tailscale peer" })),
        )
            .into_response();
    }
    match state.receive_peer_delivery(&authed, req).await {
        Ok(resp) => (StatusCode::CREATED, Json(resp)).into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}

async fn handle_peer_message_status(
    State(state): State<Arc<AppState>>,
    Extension(authed): Extension<AuthorizedPeer>,
    Path((cid, mid)): Path<(String, String)>,
    Query(q): Query<PeerIdentityQuery>,
) -> Response {
    let identity = q.identity.as_deref().unwrap_or("global");
    match state
        .peer_scoped_message_status(&authed.peer_id, &cid, &mid, identity)
        .await
    {
        Ok(Some(resp)) => Json(resp).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Message not found for this peer" })),
        )
            .into_response(),
        Err((code, msg)) => (code, Json(json!({ "error": msg }))).into_response(),
    }
}
