use crate::api_client::{maintenance_retry, ApiClient, WsNotice};
use crate::state::{PanelState, PeerRefresh, RefreshRequest, RefreshScope, UiAction, UiUpdate};
use anyhow::Result;
use oab_protocol::api::PeerBridgeState;
use tokio::sync::mpsc;

/// Merge one UI tick's invalidations identically in both rendering front ends.
/// Returning a timer never authorizes a write or an early Retry-After read.
#[derive(Default)]
pub struct RefreshBatch(Option<RefreshScope>);

impl RefreshBatch {
    pub fn full_if(&mut self, needed: bool) {
        if needed { self.0 = Some(RefreshScope::Full); }
    }

    pub fn observe(&mut self, state: &mut PanelState, notice: WsNotice) -> bool {
        match notice {
            WsNotice::Connected { generation, connected } if generation == state.backend_generation => {
                state.observe_ws(connected);
            }
            WsNotice::Maintenance { generation, retry_after } if generation == state.backend_generation => {
                state.apply_update(UiUpdate::maintenance(&state.backend_url, retry_after));
            }
            WsNotice::RefreshNeeded { generation, scope } if generation == state.backend_generation => {
                self.0 = Some(self.0.map_or(scope, |old| old.max(scope)));
            }
            _ => return false, // Includes stale A → B → A generations.
        }
        true
    }

    pub fn finish(self, state: &mut PanelState) -> (Option<UiAction>, Option<std::time::Duration>) {
        if state.in_maintenance() {
            return match state.maintenance_delay(self.0.is_some()) {
                Some(delay) if delay.is_zero() => (Some(state.refresh_action()), None),
                delay => (None, delay),
            };
        }
        (self.0.map(|scope| state.refresh_scoped(scope)), None)
    }
}

pub async fn run_self_check(backend_url: &str, identity: &str) -> Result<()> {
    let client = ApiClient::new(backend_url);
    client.verify_profile().await?;
    let (status, sessions) = client.fetch_local_status(identity).await?;
    let harnesses = client.fetch_harnesses(identity).await?;
    let conversations = client.fetch_conversations(false, true, identity, 0).await?;
    let peers = client.fetch_peers(false).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "ok": true,
            "backendUrl": client.base_url(),
            "httpMcpEndpoint": status.http_mcp_endpoint,
            "harnessesCount": harnesses.len(),
            "sessionsCount": sessions.len(),
            "conversationsCount": conversations.len(),
            "counts": status.counts,
            "capabilities": status.capabilities,
            "hubSha256": status.hub_sha256,
            "profile": oab_sys::hub::profile_name(),
            "tailscaleEnabled": peers.as_ref().map(|p| p.enabled),
            "readyPeers": status.ready_peers,
        }))?
    );
    Ok(())
}

/// Collapse queued refreshes to the newest selection, never across a command or hub switch.
pub async fn next_action(
    rx: &mut mpsc::UnboundedReceiver<UiAction>,
    deferred: &mut Option<UiAction>,
) -> Option<UiAction> {
    let mut action = match deferred.take() {
        Some(action) => action,
        None => rx.recv().await?,
    };
    if matches!(action, UiAction::RefreshAll(_)) {
        while let Ok(next) = rx.try_recv() {
            if !matches!(next, UiAction::RefreshAll(_)) {
                *deferred = Some(next);
                break;
            }
            let mut next = next;
            if let (UiAction::RefreshAll(old), UiAction::RefreshAll(new)) = (&action, &mut next) {
                new.merge_previous(old);
            }
            action = next;
        }
    }
    Some(action)
}

pub async fn fetch_snapshot(client: &ApiClient, request: RefreshRequest) -> UiUpdate {
    if let Err(error) = client.verify_profile().await {
        if let Some(wait) = maintenance_retry(&error) {
            return UiUpdate::maintenance(client.base_url(), wait);
        }
        return UiUpdate::ConnectionError {
            backend: client.base_url().to_owned(),
            error: format!("Hub 配置核对失败：{error}"),
        };
    }
    let id = &request.identity;
    let conversations_dirty = request.scope >= RefreshScope::Conversations;
    let agent = async {
        if !conversations_dirty { return None; }
        match &request.bound_agent_id {
            Some(aid) => Some(client.fetch_conversations_for_agent(id, aid).await),
            None => None,
        }
    };
    let detail = async {
        if !conversations_dirty { return Ok(None); }
        match &request.selected_conv_id {
            Some(cid) => client.fetch_conversation_detail(cid, true, id).await,
            None => Ok(None),
        }
    };
    let backend = client.base_url().to_owned();
    // A bound agent's thread list is supplementary. A failed list must not
    // discard a fresh page, status, or the conversation the user is reading.
    let local = async {
        tokio::try_join!(
            client.fetch_local_status(id),
            async {
                if request.scope == RefreshScope::Full { client.fetch_harnesses(id).await }
                else { Ok(Vec::new()) }
            },
            async {
                if conversations_dirty {
                    client.fetch_conversations(request.pending_only, request.include_suppressed, id, request.offset).await
                } else { Ok(Vec::new()) }
            },
            detail,
        )
    };
    let (snapshot, agent_conversations) = tokio::join!(local, agent);
    if let Some(wait) = snapshot
        .as_ref()
        .err()
        .and_then(maintenance_retry)
        .or_else(|| {
            agent_conversations
                .as_ref()
                .and_then(|r| r.as_ref().err())
                .and_then(maintenance_retry)
        })
    {
        return UiUpdate::maintenance(&backend, wait);
    }
    let agent_conversations =
        agent_conversations.map(|r| r.map_err(|e| format!("读取该会话的对话列表失败：{e}")));
    match snapshot {
        Ok(((status, sessions), harnesses, conversations, detail)) => UiUpdate::Snapshot {
            backend,
            request,
            status: Box::new(status),
            harnesses,
            sessions,
            conversations,
            agent_conversations,
            detail,
        },
        Err(e) => UiUpdate::ConnectionError {
            backend,
            error: format!("刷新失败: {e}"),
        },
    }
}

pub async fn fetch_peers(client: &ApiClient, identity: &str, force: bool) -> UiUpdate {
    let result = match client.fetch_peers(force).await {
        Err(e) => {
            if let Some(wait) = maintenance_retry(&e) {
                return UiUpdate::maintenance(client.base_url(), wait);
            }
            PeerRefresh::Failed(format!("设备探测失败: {e}"))
        }
        Ok(None) => PeerRefresh::Unsupported,
        Ok(Some(mesh)) if mesh.enabled && mesh.backend_state == "Unavailable" => {
            PeerRefresh::Failed(format!(
                "设备探测不可用：{}",
                mesh.detail.as_deref().unwrap_or("Unavailable")
            ))
        }
        Ok(Some(mesh)) => {
            let ready = mesh.enabled
                && mesh
                    .peers
                    .iter()
                    .any(|p| !p.is_self && p.bridge_state == PeerBridgeState::BridgeReady);
            let sessions = if ready {
                client.fetch_remote_sessions(identity).await
            } else {
                Ok(Vec::new())
            };
            match sessions {
                Ok(sessions) => PeerRefresh::Ready { mesh, sessions },
                Err(e) => {
                    if let Some(wait) = maintenance_retry(&e) {
                        return UiUpdate::maintenance(client.base_url(), wait);
                    }
                    PeerRefresh::Failed(format!("远端会话刷新失败: {e}"))
                }
            }
        }
    };
    UiUpdate::PeersLoaded {
        backend: client.base_url().to_owned(),
        result,
        user_triggered: force,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn refresh_bursts_collapse_without_reordering_commands() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut deferred = None;
        for offset in 0..100 {
            tx.send(UiAction::RefreshAll(RefreshRequest {
                offset,
                ..RefreshRequest::initial("a")
            }))
            .unwrap();
        }
        tx.send(UiAction::SwitchBackend("second".into())).unwrap();
        tx.send(UiAction::RefreshAll(RefreshRequest::initial("b")))
            .unwrap();
        drop(tx);
        assert!(matches!(
            next_action(&mut rx, &mut deferred).await,
            Some(UiAction::RefreshAll(RefreshRequest { offset: 99, .. }))
        ));
        assert!(matches!(next_action(&mut rx, &mut deferred).await,
            Some(UiAction::SwitchBackend(url)) if url == "second"));
        assert!(matches!(next_action(&mut rx, &mut deferred).await,
            Some(UiAction::RefreshAll(r)) if r.identity == "b"));
        assert!(next_action(&mut rx, &mut deferred).await.is_none());
    }
}
