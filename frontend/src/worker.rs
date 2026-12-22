//! One bounded read lane, one ordered write lane, and a single latest-wins
//! snapshot slot. A slow read never blocks submit. A hub switch invalidates
//! queued work and UI results, even across A → B → A.
use crate::{
    api_client::{maintenance_retry, ApiClient},
    delivery,
    refresh::{fetch_peers, fetch_snapshot, next_action},
    state::{ReceiptError, RefreshRequest, UiAction, UiUpdate},
};
use anyhow::{ensure, Context, Result};
use crate::WakeSlot;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};

pub type WorkerEvent = (u64, UiUpdate);

#[derive(Clone)]
struct Scope {
    client: ApiClient,
    generation: u64,
    // A short commit lock orders result publication only, never network I/O.
    revision: Arc<Mutex<u64>>,
}

// Single outstanding read plus one coalesced successor. Taking the value removes its
// domains from the slot; changes that arrive during the GETs start a new batch.
#[derive(Default)]
struct PendingSnapshot {
    slot: Mutex<Option<(Scope, RefreshRequest)>>,
    ready: tokio::sync::Notify,
}
impl PendingSnapshot {
    fn put(&self, scope: &Scope, mut request: RefreshRequest) {
        let mut slot = self.slot.lock().expect("pending snapshot");
        if let Some((previous, old)) = slot.as_ref() {
            if previous.generation == scope.generation {
                request.merge_previous(old);
            }
        }
        *slot = Some((scope.clone(), request));
        self.ready.notify_one();
    }
    fn take(&self) -> Option<(Scope, RefreshRequest)> {
        self.slot.lock().expect("pending snapshot").take()
    }
}

struct Work {
    scope: Scope,
    action: UiAction,
}

#[derive(Clone)]
struct Events {
    tx: mpsc::UnboundedSender<WorkerEvent>,
    ctx: WakeSlot,
    active: Arc<AtomicU64>,
}

impl Events {
    fn current(&self, scope: &Scope) -> bool {
        self.active.load(Ordering::Acquire) == scope.generation
    }

    fn emit(&self, scope: &Scope, update: UiUpdate) {
        if self.current(scope) && self.tx.send((scope.generation, update)).is_ok() {
            if let Some(ctx) = self.ctx.get() {
                ctx();
            }
        }
    }

    fn enqueue(&self, tx: &mpsc::Sender<Work>, scope: &Scope, action: UiAction) {
        if let Err(error) = tx.try_send(Work {
            scope: scope.clone(),
            action,
        }) {
            let backend = scope.client.base_url().to_owned();
            let reason = "面板繁忙，未发出此操作。请稍后重试。".to_owned();
            let update = not_started(backend, error.into_inner().action, reason, None);
            self.emit(scope, update);
        }
    }
}

fn not_started(
    backend: String,
    action: UiAction,
    reason: String,
    wait: Option<Duration>,
) -> UiUpdate {
    if let UiAction::InspectMessageStatus { selection, conv_id, .. } = action {
        return UiUpdate::MessageStatus {
            backend,
            selection,
            conv_id,
            outcome: Err(ReceiptError { message: reason, retry_after: wait }),
        };
    }
    if let UiAction::SetConversationPaused { conv_id, paused } = action {
        return UiUpdate::ConversationPauseFinished {
            backend,
            conv_id,
            paused,
            outcome: Err(ReceiptError { message: reason, retry_after: wait }),
        };
    }
    if let Some(retry_after) = wait {
        return UiUpdate::Maintenance {
            backend,
            retry_after,
            finished_send: matches!(action, UiAction::Submit { .. }),
            finished_wake: match action {
                UiAction::WakeSession { target, .. } => Some(target),
                _ => None,
            },
        };
    }
    match action {
        UiAction::Submit { .. } => UiUpdate::SendFailed {
            backend,
            error: reason,
        },
        UiAction::WakeSession { target, .. } => UiUpdate::WakeResult {
            backend,
            target,
            outcome: Err(reason),
        },
        _ => UiUpdate::Error(reason),
    }
}

fn request_error(client: &ApiClient, error: anyhow::Error) -> UiUpdate {
    if let Some(wait) = maintenance_retry(&error) {
        UiUpdate::maintenance(client.base_url(), wait)
    } else {
        UiUpdate::Error(format!("{error:#}"))
    }
}

fn receipt_error(error: anyhow::Error) -> ReceiptError {
    ReceiptError { message: format!("{error:#}"), retry_after: maintenance_retry(&error) }
}

async fn read(client: &ApiClient, identity: &str, action: UiAction) -> Result<UiUpdate> {
    if let UiAction::InspectMessageStatus { selection, conv_id, msg_id } = action {
        let outcome = async {
            client.verify_profile().await?;
            let view = client.fetch_message_status(&conv_id, &msg_id, identity).await?;
            ensure!(view.message_id == msg_id && view.conversation_id == conv_id, "回执编号不匹配");
            Ok::<_, anyhow::Error>(view)
        }.await.context("状态查询失败").map_err(receipt_error);
        return Ok(UiUpdate::MessageStatus {
            selection, conv_id, backend: client.base_url().to_owned(), outcome,
        });
    }
    if !matches!(action, UiAction::RefreshAll(_)) {
        client.verify_profile().await?;
    }
    let backend = client.base_url().to_owned();
    Ok(match action {
        UiAction::RefreshAll(request) => fetch_snapshot(client, request).await,
        UiAction::BindAgentConversations { identity, agent_id } => {
            let list = client
                .fetch_conversations_for_agent(&identity, &agent_id)
                .await
                .context("读取会话的对话列表失败")?;
            UiUpdate::AgentConversationsLoaded {
                backend,
                agent_id,
                list,
            }
        }
        UiAction::SelectConversation {
            conv_id,
            include_suppressed,
        } => {
            let detail = client
                .fetch_conversation_detail(&conv_id, include_suppressed, identity)
                .await
                .context("读取对话失败")?
                .context("对话不存在或不在当前命名空间")?;
            ensure!(detail.conversation_id == conv_id, "对话编号不匹配");
            UiUpdate::ConversationDetail { backend, detail }
        }
        _ => unreachable!("incorrect read routing"),
    })
}

async fn write(client: &ApiClient, identity: &str, action: UiAction) -> Result<UiUpdate> {
    let backend = client.base_url().to_owned();
    if let Err(error) = client.verify_profile().await {
        return Ok(not_started(
            backend,
            action,
            format!("Hub 配置核对失败，未发送：{error}"),
            maintenance_retry(&error),
        ));
    }
    let info = |message| UiUpdate::Info {
        message,
        trigger_refresh: true,
    };
    Ok(match action {
        UiAction::HealAll { identity } => UiUpdate::HealCompleted {
            report: client
                .heal_sessions(None, true, false, &identity)
                .await
                .context("自愈失败")?,
            backend,
        },
        UiAction::HealOne { target, identity } => UiUpdate::HealCompleted {
            report: client
                .heal_sessions(Some(&target), false, false, &identity)
                .await
                .context("恢复桥接失败")?,
            backend,
        },
        UiAction::WakeSession {
            target,
            identity,
            backend: expected,
        } => {
            ensure!(backend == expected, "Hub 已切换，未执行唤醒");
            let outcome = client.wake_session(&target, &identity).await;
            if let Some(retry_after) = outcome.as_ref().err().and_then(maintenance_retry) {
                return Ok(UiUpdate::Maintenance {
                    backend,
                    retry_after,
                    finished_send: false,
                    finished_wake: Some(target),
                });
            }
            UiUpdate::WakeResult {
                backend,
                target,
                outcome: outcome.map_err(|e| e.to_string()),
            }
        }
        UiAction::RunGc { identity } => {
            let gc = client.run_gc(&identity).await.context("GC 失败")?;
            info(format!(
                "GC 清理完成: 移除 {} 个陈旧侧车，{} 个失效替身",
                gc.removed_sidecars, gc.removed_agents
            ))
        }
        UiAction::UpdateMetadata(req) => {
            client
                .update_session_metadata(&req)
                .await
                .context("保存名称/备注失败")?;
            info("会话名称与备注已保存".into())
        }
        UiAction::RemoveSession { target, identity } => {
            let result = client
                .remove_session(&target, &identity)
                .await
                .context("移除失败")?;
            ensure!(result["ok"] == true, "Hub 未确认移除会话");
            info(format!("已从 Hub 注销会话 {target}"))
        }
        UiAction::Submit {
            request,
            revive_conv_id,
            draft_key,
        } => delivery::submit(client, identity, request, revive_conv_id, draft_key).await,
        UiAction::SuppressConversation(cid) => {
            client
                .suppress_conversation(&cid, identity)
                .await
                .context("归档失败")?;
            UiUpdate::ConversationArchiveChanged {
                backend,
                conv_id: Some(cid),
                archived: true,
            }
        }
        UiAction::ReviveConversation(cid) => {
            client
                .revive_conversation(&cid, identity)
                .await
                .context("恢复归档失败")?;
            UiUpdate::ConversationArchiveChanged {
                backend,
                conv_id: Some(cid),
                archived: false,
            }
        }
        UiAction::SetConversationPaused { conv_id, paused } => {
            let outcome = client
                .set_conversation_paused(&conv_id, identity, paused)
                .await
                .map_err(receipt_error);
            UiUpdate::ConversationPauseFinished { backend, conv_id, paused, outcome }
        }
        UiAction::ClearAllConversations { identity } => {
            client
                .clear_all_conversations(&identity)
                .await
                .context("批量归档失败")?;
            UiUpdate::ConversationArchiveChanged {
                backend,
                conv_id: None,
                archived: true,
            }
        }
        UiAction::ResendMessage { conv_id, msg_id } => {
            let outcome = async {
                let result = client.resend_message(&conv_id, &msg_id, identity).await?;
                ensure!(
                    result["ok"] == true
                        && result["message"]["conversationId"] == conv_id
                        && result["message"]["messageId"] == msg_id
                        && !matches!(result["deliveryState"].as_str(), Some("unknown" | "failed")),
                    "重发结果异常，请核对回执"
                );
                Ok::<_, anyhow::Error>(())
            }.await.context("重发未获确认").map_err(receipt_error);
            UiUpdate::MessageResendFinished { backend, conv_id, msg_id, outcome }
        }
        UiAction::SetupHarness { harness_id, req } => {
            let res = client
                .setup_harness(&harness_id, &req)
                .await
                .context("安装接入配置失败")?;
            ensure!(
                res.ok && res.harness == harness_id,
                "Hub 未确认安装配置：{}",
                res.detail
            );
            info(res.detail)
        }
        _ => unreachable!("incorrect write routing"),
    })
}

fn start_peers(
    scope: &Scope,
    identity: &str,
    force: bool,
    events: &Events,
) -> tokio::task::JoinHandle<()> {
    let scope = scope.clone();
    let id = identity.to_owned();
    let events = events.clone();
    tokio::spawn(async move {
        let update = fetch_peers(&scope.client, &id, force).await;
        events.emit(&scope, update);
    })
}

pub fn spawn_worker(
    rt: &tokio::runtime::Runtime,
    initial_url: String,
    identity: String,
    mut action_rx: mpsc::UnboundedReceiver<UiAction>,
    update_tx: mpsc::UnboundedSender<WorkerEvent>,
    ws_url_tx: watch::Sender<(u64, String)>,
    shared_ctx: WakeSlot,
) {
    rt.spawn(async move {
        let mut scope = Scope {
            client: ApiClient::new(initial_url),
            generation: 0,
            revision: Default::default(),
        };
        let events = Events {
            tx: update_tx,
            ctx: shared_ctx,
            active: Default::default(),
        };
        let (read_tx, mut read_rx) = mpsc::channel::<Work>(16);
        let (write_tx, mut write_rx) = mpsc::channel::<Work>(16);
        let initial = || RefreshRequest::initial(&identity);
        let snapshot_slot = Arc::new(PendingSnapshot::default());
        snapshot_slot.put(&scope, initial());
        let latest = Arc::clone(&snapshot_slot);
        let (generation_tx, mut generation_rx) = watch::channel(0);
        let reader = events.clone();
        let read_identity = identity.clone();
        tokio::spawn(async move {
            loop {
                let Work { scope, action } = tokio::select! {
                    cmd = read_rx.recv() => match cmd { Some(work) => work, None => return },
                    _ = latest.ready.notified() => {
                        let Some((scope, request)) = latest.take() else { continue; };
                        Work { scope, action: UiAction::RefreshAll(request) }
                    }
                };
                if *generation_rx.borrow_and_update() != scope.generation || !reader.current(&scope)
                {
                    continue;
                }
                let revision = *scope.revision.lock().expect("snapshot revision");
                let inspection = matches!(action, UiAction::InspectMessageStatus { .. });
                let result = tokio::select! {
                    changed = generation_rx.changed() => {
                        if changed.is_err() { return; }
                        continue;
                    }
                    result = read(&scope.client, &read_identity, action) => result,
                };
                // A completed write already requests a new snapshot. Do not
                // restore pre-write data when the older, slower read returns.
                let current = scope.revision.lock().expect("snapshot revision");
                // A snapshot never includes the explicitly inspected receipt.
                // Deliver that point-in-time read; the UI checks its selection.
                if revision == *current || inspection {
                    reader.emit(
                        &scope,
                        result.unwrap_or_else(|e| request_error(&scope.client, e)),
                    );
                }
            }
        });
        let writer = events.clone();
        let write_identity = identity.clone();
        tokio::spawn(async move {
            while let Some(Work { scope, action }) = write_rx.recv().await {
                if !writer.current(&scope) {
                    continue;
                }
                let update = write(&scope.client, &write_identity, action)
                    .await
                    .unwrap_or_else(|e| request_error(&scope.client, e));
                let mut revision = scope.revision.lock().expect("snapshot revision");
                if !matches!(update, UiUpdate::Error(_)) {
                    *revision += 1;
                }
                writer.emit(&scope, update);
            }
        });

        let mut peer_task = start_peers(&scope, &identity, false, &events);
        let mut deferred = None;
        let mut peer_tick = tokio::time::interval(Duration::from_secs(20));
        peer_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        peer_tick.tick().await;
        loop {
            let action = tokio::select! {
                _ = peer_tick.tick() => {
                    if peer_task.is_finished() {
                        peer_task = start_peers(&scope, &identity, false, &events);
                    }
                    continue;
                }
                action = next_action(&mut action_rx, &mut deferred) => match action {
                    Some(action) => action, None => break,
                }
            };
            match action {
                UiAction::SwitchBackend(url) => {
                    peer_task.abort();
                    scope.generation += 1;
                    scope.revision = Default::default();
                    events.active.store(scope.generation, Ordering::Release);
                    generation_tx.send_replace(scope.generation);
                    scope.client = scope.client.with_base_url(&url);
                    let _ = ws_url_tx.send((scope.generation, url));
                    snapshot_slot.put(&scope, initial());
                    peer_task = start_peers(&scope, &identity, false, &events);
                }
                UiAction::RefreshAll(request) => {
                    snapshot_slot.put(&scope, request);
                }
                UiAction::RefreshPeers { identity, force } => {
                    if force || peer_task.is_finished() {
                        peer_task.abort();
                        peer_task = start_peers(&scope, &identity, force, &events);
                    }
                }
                UiAction::BindAgentConversations { .. }
                | UiAction::SelectConversation { .. }
                | UiAction::InspectMessageStatus { .. } => events.enqueue(&read_tx, &scope, action),
                _ => events.enqueue(&write_tx, &scope, action),
            }
        }
        peer_task.abort();
    });
}

#[cfg(test)]
mod refresh_slot_tests {
    use super::*;
    use crate::state::RefreshScope;
    #[test]
    fn dirty_during_read_survives_and_switch_supersedes_old_generation() {
        let slot = PendingSnapshot::default();
        let mut scope = Scope { client: ApiClient::new("http://127.0.0.1:1"), generation: 0, revision: Default::default() };
        let req = |kind, page| RefreshRequest { scope: kind, offset: page, ..RefreshRequest::initial("team") };
        slot.put(&scope, req(RefreshScope::Full,0));
        assert_eq!(slot.take().unwrap().1.scope, RefreshScope::Full); // in flight
        slot.put(&scope, req(RefreshScope::Conversations,10));
        slot.put(&scope, req(RefreshScope::Presence,20));
        let next = slot.take().unwrap().1;
        assert_eq!((next.scope,next.offset), (RefreshScope::Conversations,20));
        slot.put(&scope, req(RefreshScope::Full,20));
        slot.put(&scope, req(RefreshScope::Presence,30));
        assert_eq!(slot.take().unwrap().1.scope, RefreshScope::Full);
        slot.put(&scope, req(RefreshScope::Presence,30));
        scope.generation += 1;
        slot.put(&scope, RefreshRequest::initial("other"));
        let (s,r) = slot.take().unwrap();
        assert_eq!((s.generation,r.identity.as_str(),r.scope,r.offset), (1,"other",RefreshScope::Full,0));
        assert!(slot.take().is_none());
    }
}
