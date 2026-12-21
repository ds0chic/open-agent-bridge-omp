mod drain;
pub mod admin;
pub mod routes_api;
pub mod routes_compat;
pub mod routes_mcp;
pub mod routes_peer;
pub mod state;
pub mod tailscale;
pub mod ws_hub;

use anyhow::Result;
use drain::Kind;
use axum::extract::{Request, State};
use axum::http::header::{HOST, ORIGIN};
use axum::http::{Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use oab_store::now_ms;
use state::AppState;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::sync::mpsc;

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .merge(routes_compat::router())
        .merge(routes_api::router())
        .merge(routes_mcp::router())
        .merge(ws_hub::router())
        .layer(middleware::from_fn_with_state(state.clone(), admission))
        .merge(admin::router())
        .layer(middleware::from_fn(local_callers_only))
        .with_state(state)
}

async fn admission(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let mut profiles = req.headers().get_all("x-oab-profile").iter();
    if profiles.next().is_some_and(|v| !v.to_str().is_ok_and(|s| s.eq_ignore_ascii_case(state.profile())))
        || profiles.next().is_some() {
        return (StatusCode::CONFLICT, Json(serde_json::json!({"error":"wrong Hub profile"}))).into_response();
    }
    let Some(drain) = state.drain.get() else { return next.run(req).await };
    if req.method() == Method::GET && req.uri().path() == "/health" {
        return next.run(req).await;
    }
    let kind = if req.method() == Method::POST && req.uri().path() == "/channel/ack" {
        Kind::Receipt
    } else {
        Kind::Work
    };
    let Some(_permit) = drain.enter(kind) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("retry-after", "1")],
            Json(serde_json::json!({"error": "Hub maintenance", "code": "hub_draining"})),
        ).into_response();
    };
    next.run(req).await
}

/// `Host` names a literal IP address or `localhost`. A DNS-rebinding page reaches the
/// hub under its own domain name, which is refused.
fn host_is_local(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => host.rsplit_once(':').map_or(host, |(name, _port)| name),
    };
    name.eq_ignore_ascii_case("localhost") || name.parse::<IpAddr>().is_ok()
}

/// A browser `Origin` is accepted only from a loopback page (`localhost`, 127/8, ::1).
fn origin_is_loopback(origin: &str) -> bool {
    let Ok(uri) = origin.parse::<Uri>() else {
        return false;
    };
    match uri.host() {
        Some(h) if h.eq_ignore_ascii_case("localhost") => true,
        Some(h) => h
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    }
}

/// RC-6 (AST-01): refuse what a web page could forge against the local hub before any
/// handler runs — a non-local `Host` (DNS rebinding) or a non-loopback `Origin`, on REST,
/// compat, MCP and the WS handshake alike. Native clients send no `Origin`.
async fn local_callers_only(req: Request, next: Next) -> Response {
    let headers = req.headers();
    let host_ok = headers
        .get(HOST)
        .and_then(|h| h.to_str().ok())
        .is_some_and(host_is_local);
    let origin_ok = headers
        .get(ORIGIN)
        .is_none_or(|o| o.to_str().is_ok_and(origin_is_loopback));
    if host_ok && origin_ok {
        return next.run(req).await;
    }
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "error": "Refused: the hub accepts only local callers (Host must be an IP address or localhost; a browser Origin must be loopback)."
        })),
    )
        .into_response()
}

/// Wake is intentionally stricter than read-only discovery: require observed
/// loopback transport, not a Host, identity, agentId or forwarded address claim.
type CallerAddress = Option<axum::Extension<axum::extract::ConnectInfo<SocketAddr>>>;

fn local_wake_allowed(addr: CallerAddress, headers: &axum::http::HeaderMap) -> bool {
    addr.is_some_and(|axum::Extension(axum::extract::ConnectInfo(peer))| peer.ip().is_loopback())
        && !headers.contains_key(ORIGIN)
        && !headers.contains_key("forwarded")
        && !headers.contains_key("x-forwarded-for")
}

pub async fn sweep_expired_once(state: &AppState) -> Result<()> {
    state.lifecycle_invalidations().await;
    // Expiry is a projection change, never a client failure or a receipt.
    let identities = state.db(|store| {
        let now = now_ms();
        let mut ids = std::collections::HashSet::new();
        for ack in store.expire_due(now)? {
            if let Some(message) = store.get_message(&ack.message_id)? {
                ids.insert(message.identity.unwrap_or_else(|| "global".into()));
            }
        }
        store.prune_expired_client_requests(
            now.saturating_sub(oab_store::CLIENT_REQUEST_RETENTION_MS),
        )?;
        Ok(ids)
    }).await?;
    for identity in identities {
        state.publish(&identity, Some(vec![]), "channel.expired", serde_json::Value::Null);
    }
    Ok(())
}

pub fn spawn_expiry_sweep(state: Arc<AppState>) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(30));
        loop {
            ticker.tick().await;
            let _permit = match state.drain.get() {
                Some(drain) => match drain.enter(Kind::Work) {
                    Some(permit) => Some(permit),
                    None => continue,
                },
                None => None,
            };
            if let Err(e) = sweep_expired_once(&state).await {
                tracing::error!("expiry sweep failed: {e:#}");
            }
        }
    });
}

pub async fn serve(state: Arc<AppState>, shutdown_rx: mpsc::UnboundedReceiver<()>, addr: SocketAddr) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    serve_listener(state, shutdown_rx, listener).await
}

pub async fn serve_listener(
    state: Arc<AppState>,
    mut shutdown_rx: mpsc::UnboundedReceiver<()>,
    listener: tokio::net::TcpListener,
) -> Result<()> {
    let bound = listener.local_addr()?;
    state.set_backend_base_url(format!("http://127.0.0.1:{}", bound.port())).await;
    tracing::info!("oab-server listening on http://{bound} (HTTP MCP: http://{bound}/mcp)");
    spawn_expiry_sweep(Arc::clone(&state));
    // Provisional candidates start their peer loop only on activation.
    if state.drain.get().is_none() {
        state.tailscale.spawn_background_loop(Arc::clone(&state));
    }
    let shutdown_state = Arc::clone(&state);
    let app = router(state);
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = shutdown_rx.recv() => {},
                _ = tokio::signal::ctrl_c() => admin::interrupt(&shutdown_state).await,
            }
            shutdown_state.tailscale.shutdown().await;
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod regression_tests;
