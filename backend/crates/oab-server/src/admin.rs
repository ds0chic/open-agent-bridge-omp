//! Loopback-only, one-shot control. A dropped HTTP client cannot cancel a
//! partially completed drain and leave admission stuck. Never return the token.
use crate::{drain::Drain, state::AppState, CallerAddress};
use anyhow::{ensure, Result};
use axum::{
    extract::State,
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use oab_sys::hub::Runtime;
use serde_json::json;
use std::{sync::Arc, time::Duration};

const DRAIN_BUDGET: Duration = Duration::from_secs(5);

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/admin/drain", post(control))
        .route("/admin/shutdown", post(control))
}

pub fn prepare(state: &AppState, runtime: Runtime) -> Result<()> {
    ensure!(
        state.runtime.set(runtime).is_ok(),
        "runtime already initialized"
    );
    ensure!(
        state.drain.set(Arc::new(Drain::starting())).is_ok(),
        "admission already initialized"
    );
    Ok(())
}

/// False denotes a local cancellation before publication.
pub fn activate(state: &Arc<AppState>) -> Result<bool> {
    let runtime = state.runtime.get().expect("runtime prepared");
    let gate = state.drain.get().expect("admission prepared");
    if !gate.activate_with(|| runtime.publish())? {
        ensure!(gate.closing(), "Hub already activated");
        return Ok(false);
    }
    // A provisional listener must not launch helper processes or bind a
    // second transport before the coordinating process approves this child.
    state.tailscale.spawn_background_loop(Arc::clone(state));
    Ok(true)
}

pub async fn closing_signal(state: &AppState) {
    crate::drain::closing_signal(state.drain.get()).await
}

fn accepts(headers: &HeaderMap, token: &str) -> bool {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        == Some(token)
        && !token.is_empty()
        && values.next().is_none()
}

async fn control(
    State(state): State<Arc<AppState>>,
    peer: CallerAddress,
    headers: HeaderMap,
) -> Response {
    if !crate::local_wake_allowed(peer, &headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(runtime) = state.runtime.get() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut profiles = headers.get_all("x-oab-profile").iter();
    if profiles.next().is_some_and(|v| {
        !v.to_str()
            .is_ok_and(|p| p.eq_ignore_ascii_case(&runtime.profile))
    }) || profiles.next().is_some()
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !accepts(&headers, &runtime.admin_token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // Admin routes are outside the work-counter middleware; no self-deadlock.
    let task = tokio::spawn(async move { drain_and_stop(&state).await });
    match task.await {
        Ok(Ok(body))=>Json(body).into_response(),
        Ok(Err(AdminError::Busy))=>(
            StatusCode::SERVICE_UNAVAILABLE,[("retry-after","1")],
            Json(json!({"code":"hub_draining","error":"drain busy or timed out; no new switch authorized"}))
        ).into_response(),
        Ok(Err(AdminError::Backup(error)))=>{
            tracing::error!("Hub backup failed: {error:#}");
            (StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"code":"backup_failed","error":"could not back up Hub; check hub.log"}))).into_response()
        }
        _=>StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[derive(Debug)]
enum AdminError {
    Busy,
    Backup(anyhow::Error),
}

async fn drain_and_stop(state: &AppState) -> Result<serde_json::Value, AdminError> {
    let gate = state.drain.get().ok_or(AdminError::Busy)?;
    let seal = gate.seal(DRAIN_BUDGET).await.ok_or(AdminError::Busy)?;
    let store = Arc::clone(&state.store);
    // No writes can enter now, including queued DB continuations. The disk
    // snapshot is taken via SQLite's online backup API, never a raw WAL copy.
    let backup = tokio::task::spawn_blocking(move || store.backup())
        .await
        .map_err(|e| AdminError::Backup(e.into()))?
        .map_err(AdminError::Backup)?;
    let r = state.runtime.get().expect("runtime prepared");
    let result = json!({"drained":true,"hub":r.health(),"backup":backup});
    seal.commit();
    // Axum graceful shutdown drains this very response. The caller must
    // verify it and then wait for process exit and lease release separately.
    let _ = state.shutdown_tx.send(());
    Ok(result)
}

pub async fn interrupt(state: &AppState) {
    // In-process test servers have no runtime or durable ownership.
    let Some(gate) = state.drain.get() else {
        return;
    };
    // No work can be admitted before activation. Serialize against runtime
    // publication: either cancel this provisional child, or drain a ready Hub.
    if gate.cancel_starting() {
        return;
    }
    while !gate.closing() {
        if let Some(seal) = gate.seal(DRAIN_BUDGET).await {
            // Ctrl+C is a local, non-upgrade request: drain handlers, but do
            // not require free space for an additional online backup.
            seal.commit();
            return;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn token_is_exact_and_unambiguous() {
        let mut headers = HeaderMap::new();
        assert!(!accepts(&headers, "secret"));
        headers.insert(AUTHORIZATION, "Bearer wrong".parse().unwrap());
        assert!(!accepts(&headers, "secret"));
        headers.insert(AUTHORIZATION, "Bearer secret".parse().unwrap());
        assert!(accepts(&headers, "secret"));
        headers.append(AUTHORIZATION, "Bearer secret".parse().unwrap());
        assert!(!accepts(&headers, "secret"));
    }

    use crate::{
        drain::Kind,
        state::{outbound::Outbound, registry::SessionBinding, Route},
    };
    use oab_protocol::compat::{ChannelDeliveryState as Delivery, ChannelMessage, RefusalProof};
    use oab_store::{schema_version, BridgeStore, SCHEMA_VERSION};
    use oab_sys::hub_owner::beside_db;
    use tokio::sync::{mpsc, oneshot};

    fn starting_fixture() -> (
        tempfile::TempDir,
        Arc<AppState>,
        mpsc::UnboundedReceiver<()>,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("fixture.sqlite");
        let store = Arc::new(BridgeStore::open(&db).unwrap());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let state = AppState::new_isolated(store, tx, temp.path().to_owned());
        let instance = Runtime {
            profile: "fixture".into(),
            port: 5301,
            protocol: 4,
            schema: SCHEMA_VERSION,
            pid: 123,
            proc_start: "1".into(),
            pid_domain: "synthetic".into(),
            instance_id: "instance".into(),
            started_at: 1,
            admin_token: "test-token".into(),
            sha256: "a".repeat(64),
            binary: temp.path().join("server"),
            version: "fixture".into(),
            database: db,
            database_id: "b".repeat(64),
            settings: Default::default(),
        };
        prepare(&state, instance).unwrap();
        (temp, state, rx)
    }

    fn fixture() -> (
        tempfile::TempDir,
        Arc<AppState>,
        mpsc::UnboundedReceiver<()>,
    ) {
        let (temp, state, rx) = starting_fixture();
        assert!(state.drain.get().unwrap().activate());
        (temp, state, rx)
    }

    #[tokio::test]
    async fn interrupt_before_activation_exits_without_publication() {
        let (_temp, state, _rx) = starting_fixture();
        let gate = state.drain.get().unwrap();
        tokio::time::timeout(Duration::from_millis(500), interrupt(&state))
            .await
            .unwrap();
        assert!(gate.closing());
        closing_signal(&state).await;
        assert!(!gate
            .activate_with::<()>(|| panic!("cancelled Hub published"))
            .unwrap());
        assert!(gate.enter(Kind::Work).is_none());
    }

    #[tokio::test]
    async fn interrupt_after_activation_waits_for_admitted_work() {
        let (_temp, state, _rx) = fixture();
        let gate = state.drain.get().unwrap();
        let work = gate.enter(Kind::Work).unwrap();
        let stop = interrupt(&state);
        tokio::pin!(stop);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut stop)
            .await
            .is_err());
        assert_eq!(gate.status(), "draining");
        assert!(!gate.closing());
        drop(work);
        tokio::time::timeout(Duration::from_millis(500), stop)
            .await
            .unwrap();
        assert!(gate.closing());
    }

    #[tokio::test]
    async fn no_shutdown_on_bad_auth_or_failed_backup_then_exact_drain() {
        use axum::{extract::ConnectInfo, Extension};
        let (_temp, state, mut rx) = fixture();
        let db = state.runtime.get().unwrap().database.clone();
        let expected = state.runtime.get().unwrap().health();
        let gate = state.drain.get().unwrap();
        let peer = || Some(Extension(ConnectInfo("127.0.0.1:5300".parse().unwrap())));
        let mut headers = HeaderMap::new();
        assert_eq!(
            control(State(state.clone()), peer(), headers.clone())
                .await
                .status(),
            401
        );
        headers.insert(AUTHORIZATION, "Bearer test-token".parse().unwrap());
        assert_eq!(
            control(State(state.clone()), None, headers.clone())
                .await
                .status(),
            403
        );
        let mut other = headers.clone();
        other.insert("x-oab-profile", "other".parse().unwrap());
        assert_eq!(
            control(State(state.clone()), peer(), other).await.status(),
            403
        );
        let mut origin = headers.clone();
        origin.insert("origin", "https://example.invalid".parse().unwrap());
        assert_eq!(
            control(State(state.clone()), peer(), origin).await.status(),
            403
        );
        assert_eq!(gate.status(), "ok");
        assert!(rx.try_recv().is_err());

        let backup = beside_db(&db, &format!(".v{}.bak", oab_store::SCHEMA_VERSION)).unwrap();
        let marker = beside_db(&backup, "-wal").unwrap();
        std::fs::write(&marker, b"synthetic busy backup").unwrap();
        assert_eq!(
            control(State(state.clone()), peer(), headers.clone())
                .await
                .status(),
            500
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(gate.status(), "ok");
        std::fs::remove_file(marker).unwrap();
        // A canceled HTTP request may still have a queued SQLite operation.
        // It must finish before the backup or the shutdown announcement.
        let (started, observed) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let pending = state
            .enqueue(move |_| {
                let _ = started.send(());
                wait.recv_timeout(Duration::from_secs(3))?;
                Ok(())
            })
            .unwrap();
        drop(pending);
        observed.await.unwrap();
        let task = tokio::spawn(control(State(state.clone()), peer(), headers));
        tokio::time::timeout(Duration::from_secs(1), async {
            while gate.status() == "ok" {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!task.is_finished());
        assert!(rx.try_recv().is_err());
        release.send(()).unwrap();
        let response = task.await.unwrap();
        assert_eq!(response.status(), 200);
        let raw = axum::body::to_bytes(response.into_body(), 16 * 1024)
            .await
            .unwrap();
        let receipt: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(receipt["hub"], expected);
        assert_eq!(receipt["drained"], true);
        assert!(!receipt.to_string().contains("test-token"));
        assert!(gate.closing());
        assert_eq!(schema_version(&backup).unwrap(), SCHEMA_VERSION);
        assert!(rx.try_recv().is_ok());
    }

    async fn bound_socket(state: &Arc<AppState>) -> mpsc::Receiver<Outbound> {
        state
            .register_agent(
                serde_json::from_value(json!({
                    "agentId":"target", "name":"test", "entryType":"client",
                    "session":{"id":"session", "client":"omp"}, "sessionStatus":"bound"
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let (tx, rx) = mpsc::channel(1);
        let mut registry = state.registry.write().await;
        registry.agent_ws.insert("target".into(), 1);
        registry.ws_clients.insert(1, tx);
        registry.bindings.insert(
            "target".into(),
            SessionBinding {
                connection: 1,
                identity: "global".into(),
                session: "session".into(),
                epoch: 2,
                token: "fixture".into(),
                direct_omp: true,
            },
        );
        rx
    }

    fn submit(state: &Arc<AppState>, id: &str) -> tokio::task::JoinHandle<Delivery> {
        let state = state.clone();
        let work = state.drain.get().unwrap().enter(Kind::Work).unwrap();
        let msg: ChannelMessage = serde_json::from_value(json!({
            "conversationId":"thread", "messageId":id, "toAgentId":"target",
            "fromAgentId":"sender", "createdAt":oab_store::now_ms(), "content":"test", "attemptCount":1
        })).unwrap();
        let (saved, created) = state
            .store
            .create_routed_message(msg, Some(Route::NativeOnly))
            .unwrap();
        assert!(created);
        tokio::spawn(async move {
            let _work = work;
            state
                .dispatch_with_receipt(&saved, Route::NativeOnly)
                .await
                .unwrap()
        })
    }

    fn status(store: &BridgeStore, id: &str) -> oab_store::MessageReceipts {
        store
            .message_receipts("thread", id, Some("global"))
            .unwrap()
            .unwrap()
    }

    // Mirror the peer HTTP middleware's Work permit. No listener or client.
    async fn inbound_peer(state: Arc<AppState>) -> oab_protocol::api::PeerDeliverResponse {
        let _work = state.drain.get().unwrap().enter(Kind::Work).unwrap();
        let peer = crate::tailscale::AuthorizedPeer {
            peer_id: "remote".into(),
            display_name: "fixture".into(),
        };
        let req = serde_json::from_value(json!({
            "conversationId":"thread", "messageId":"inbound", "identity":"global",
            "originPeerId":"remote", "fromAgentId":"sender", "target":"target",
            "content":"test", "expectsResponse":false, "autoHeal":false,
            "isReply":false, "attemptCount":1
        }))
        .unwrap();
        state.receive_peer_delivery(&peer, req).await.unwrap()
    }

    async fn parked_peer(
        state: &Arc<AppState>,
        frames: &mut mpsc::Receiver<Outbound>,
    ) -> tokio::task::JoinHandle<oab_protocol::api::PeerDeliverResponse> {
        let request = tokio::spawn(inbound_peer(state.clone()));
        tokio::time::timeout(Duration::from_secs(2), async {
            let frame = frames.recv().await.unwrap();
            // The only subscriber consumes the channel.message notice in
            // the ACK loop, strictly after dispatch and its durable writes.
            assert!(!state.event_tx.is_empty());
            assert!(frame.write_with(|_| async { true }).await);
            while !state.event_tx.is_empty() {
                tokio::task::yield_now().await;
            }
            assert!(!request.is_finished());
        })
        .await
        .unwrap();
        request
    }

    #[tokio::test]
    async fn peer_wait_keeps_the_scoped_witness_while_ready() {
        let (_temp, state, _shutdown) = fixture();
        let mut frames = bound_socket(&state).await;
        let request = parked_peer(&state, &mut frames).await;
        let _receipt = state.drain.get().unwrap().enter(Kind::Receipt).unwrap();
        let msg = status(&state.store, "inbound").message;
        let pin = state.store.delivery_binding(&msg).unwrap().unwrap();
        let binding = state
            .registry
            .read()
            .await
            .binding("target")
            .unwrap()
            .clone();
        let ack = serde_json::from_value(json!({
            "conversationId":"thread", "messageId":"inbound", "actorId":"target",
            "state":"native_inserted", "attemptCount":1, "nativeEntryId":"entry",
            "nativeSessionId":pin.session_id, "sessionEpoch":pin.session_epoch,
            "deliveryToken":pin.delivery_token, "detail":"branch witness"
        }))
        .unwrap();
        crate::routes_compat::acknowledge(&state, ack, Some(("target".into(), binding)), None)
            .await
            .unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(1), request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.delivery_state, Delivery::NativeInserted);
        assert_eq!(reply.detail.as_deref(), Some("branch witness"));
        assert_eq!(status(&state.store, "inbound").acknowledgements.len(), 2);
    }

    #[tokio::test]
    async fn peer_wait_wakes_on_drain_without_receipt_or_reinjection() {
        for bound in [true, false] {
            let (_temp, state, _shutdown) = fixture();
            let mut frames = bound_socket(&state).await;
            if !bound {
                state.registry.write().await.bindings.remove("target");
            }
            let request = parked_peer(&state, &mut frames).await;
            let gate = state.drain.get().unwrap();
            let seal = gate
                .seal(Duration::from_secs(1))
                .await
                .expect("external ACK blocked drain");
            assert!(gate.enter(Kind::Receipt).is_none());
            let reply = request.await.unwrap();
            let expected = if bound {
                Delivery::DeliveredToBridge
            } else {
                Delivery::Queued
            };
            assert_eq!(reply.delivery_state, expected);
            drop(seal); // an aborted upgrade resumes admission
            let replay = inbound_peer(state.clone()).await;
            assert_eq!(replay.delivery_state, expected);
            assert_eq!(replay.detail.as_deref(), Some("idempotent replay"));
            let saved = status(&state.store, "inbound");
            assert_eq!(saved.message.attempt_count, Some(1));
            assert_eq!(saved.acknowledgements.len(), usize::from(bound));
            assert!(!saved.status(true, None).resendable);
            assert!(frames.is_empty());
        }
    }

    #[tokio::test]
    async fn peer_wait_drain_during_write_seals_only_after_durable_outcome() {
        for (written, expected) in [
            (Some(true), "dispatched"),
            (Some(false), "unknown"),
            (None, "failed"),
        ] {
            let (_temp, state, mut shutdown) = fixture();
            let mut frames = bound_socket(&state).await;
            let backup = beside_db(state.store.db_path(), &format!(".v{}.bak", oab_store::SCHEMA_VERSION)).unwrap();
            let request = tokio::spawn(inbound_peer(state.clone()));
            let frame = tokio::time::timeout(Duration::from_secs(2), frames.recv())
                .await
                .unwrap()
                .unwrap();
            let drain = drain_and_stop(&state);
            tokio::pin!(drain);
            assert!(futures_util::poll!(&mut drain).is_pending());
            assert_eq!(state.hub_health_status(), "draining");
            // Once sealed at zero work, even continuations are impossible.
            assert!(state.drain.get().unwrap().continuation().is_some());
            assert!(!request.is_finished());
            assert!(shutdown.try_recv().is_err());
            assert!(!backup.exists());
            assert!(status(&state.store, "inbound").acknowledgements.is_empty());
            if let Some(ok) = written {
                assert_eq!(frame.write_with(|_| async { ok }).await, ok);
            } else {
                drop(frame); // never armed: a proven pre-native refusal
            }
            let reply = tokio::time::timeout(Duration::from_secs(1), request)
                .await
                .expect("wait started during drain")
                .unwrap();
            assert_eq!(drain.await.unwrap()["drained"], true);
            assert!(shutdown.try_recv().is_ok());
            let image = BridgeStore::open(backup).unwrap();
            let saved = status(&image, "inbound");
            assert_eq!(saved.acknowledgements.len(), 1);
            assert_eq!(saved.acknowledgements[0].state, reply.delivery_state);
            assert_eq!(saved.acknowledgements[0].detail, reply.detail);
            let view = saved.status(true, None);
            assert_eq!(view.state, expected);
            assert_eq!(view.resendable, written.is_none());
            assert!(frames.is_empty());
        }
    }

    #[tokio::test]
    async fn queued_ws_survives_submitter_cancel_and_blocks_backup_until_writer_finishes() {
        let (_temp, state, mut shutdown) = fixture();
        let mut frames = bound_socket(&state).await;
        let gate = state.drain.get().unwrap();
        let db = &state.runtime.get().unwrap().database;
        let backup = beside_db(db, &format!(".v{}.bak", oab_store::SCHEMA_VERSION)).unwrap();
        let request = submit(&state, "queued");
        tokio::time::timeout(Duration::from_secs(2), async {
            while frames.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // A full queue stays bounded and cannot convert a dropped HTTP
        // request into permission to seal the backup.
        assert_eq!(submit(&state, "full").await.unwrap(), Delivery::Failed);
        assert!(status(&state.store, "full").status(true, None).resendable);
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        let started = tokio::time::Instant::now();
        assert!(matches!(
            drain_and_stop(&state).await,
            Err(AdminError::Busy)
        ));
        assert!(started.elapsed() >= DRAIN_BUDGET);
        assert_eq!(gate.status(), "ok");
        assert!(gate.enter(Kind::Work).is_some());
        assert!(shutdown.try_recv().is_err());
        assert!(!backup.exists());
        assert!(status(&state.store, "queued").acknowledgements.is_empty());

        let frame = frames.recv().await.unwrap();
        let (release, blocked) = oneshot::channel();
        let (armed, ready) = oneshot::channel();
        let writer = tokio::spawn(frame.write_with(|text| async move {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&text).unwrap()["messageId"],
                "queued"
            );
            armed.send(()).unwrap();
            blocked.await.unwrap();
            true
        }));
        ready.await.unwrap();
        let other = state.clone();
        let retry = tokio::spawn(async move { drain_and_stop(&other).await });
        while gate.status() == "ok" {
            tokio::task::yield_now().await;
        }
        assert!(!retry.is_finished());
        assert!(status(&state.store, "queued").acknowledgements.is_empty());
        assert!(!backup.exists());
        release.send(()).unwrap();
        assert!(writer.await.unwrap());
        // No adapter followUp or client ACK is provided.
        assert_eq!(retry.await.unwrap().unwrap()["drained"], true);
        assert!(gate.closing());
        assert!(shutdown.try_recv().is_ok());
        let image = BridgeStore::open(backup).unwrap();
        let saved = status(&image, "queued");
        assert_eq!(saved.acknowledgements.len(), 1);
        assert_eq!(saved.status(true, None).state, "dispatched");
    }

    #[tokio::test]
    async fn ws_unknown_writes_are_never_retried_and_dropped_unsent_frames_are_not_dispatched() {
        let (_temp, state, _shutdown) = fixture();
        let mut frames = bound_socket(&state).await;
        for id in ["write-error", "canceled", "unsent"] {
            let request = submit(&state, id);
            let frame = tokio::time::timeout(Duration::from_secs(2), frames.recv())
                .await
                .unwrap()
                .unwrap();
            match id {
                "write-error" => assert!(!frame.write_with(|_| async { false }).await),
                "canceled" => {
                    let mut write = Box::pin(frame.write_with(|_| std::future::pending()));
                    assert!(futures_util::poll!(write.as_mut()).is_pending());
                    drop(write);
                }
                _ => drop(frame),
            }
            let expected_delivery = if id == "unsent" {
                Delivery::Failed
            } else {
                Delivery::Unknown
            };
            assert_eq!(request.await.unwrap(), expected_delivery);
            let saved = status(&state.store, id);
            assert_eq!(saved.acknowledgements.len(), 1);
            assert_eq!(saved.acknowledgements[0].state, expected_delivery);
            let view = saved.status(true, None);
            if id == "unsent" {
                assert_eq!(view.state, "failed");
                assert_eq!(
                    saved.acknowledgements[0].refusal,
                    Some(RefusalProof::NotQueued(1))
                );
                assert!(view.resendable);
            } else {
                assert_eq!(view.state, "unknown");
                assert!(!view.resendable);
                assert!(saved.acknowledgements[0].refusal.is_none());
                assert_eq!(
                    state
                        .resend("thread", id, Some("global"))
                        .await
                        .unwrap_err()
                        .0,
                    StatusCode::CONFLICT
                );
            }
            assert!(frames.is_empty());
        }
    }
}
