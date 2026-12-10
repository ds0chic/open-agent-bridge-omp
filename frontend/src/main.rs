#![cfg_attr(windows, windows_subsystem = "windows")]

mod api_client;
mod state;
mod ui;

use anyhow::Result;
use api_client::{spawn_ws_watcher, ApiClient, WsNotice};
use eframe::egui;
use egui_commonmark::CommonMarkCache;
use egui_ltreeview::TreeViewState;
use egui_notify::Toasts;
use oab_protocol::api::PeerBridgeState;
use state::{ActiveModal, BroadcastBatchSummary, PanelState, PrimaryView, UiAction, UiUpdate};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use ui::workspace::ImeGuardState;

struct CliArgs {
    backend_url: String,
    identity: String,
    self_check: bool,
    dark_mode: bool,
    initial_view: PrimaryView,
    screenshot_out: Option<String>,
}

fn parse_args() -> CliArgs {
    let mut backend_url = oab_protocol::default_backend_url();
    let mut identity = "global".to_string();
    let mut self_check = false;
    let mut dark_mode = true;
    let mut initial_view = PrimaryView::Workspace;
    let mut screenshot_out = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--backend-url" | "--registry-url" => {
                if let Some(val) = args.next() {
                    backend_url = val;
                }
            }
            "--identity" => {
                if let Some(val) = args.next() {
                    identity = val;
                }
            }
            "--self-check" => {
                self_check = true;
            }
            "--theme" => {
                if let Some(val) = args.next() {
                    dark_mode = !val.eq_ignore_ascii_case("light");
                }
            }
            "--view" => {
                if let Some(val) = args.next() {
                    initial_view = match val.to_ascii_lowercase().as_str() {
                        "matrix" | "sessions" => PrimaryView::Matrix,
                        "connectors" | "setup" => PrimaryView::Connectors,
                        _ => PrimaryView::Workspace,
                    };
                }
            }
            "--screenshot-out" => {
                if let Some(val) = args.next() {
                    screenshot_out = Some(val);
                }
            }
            _ => {}
        }
    }
    CliArgs {
        backend_url,
        identity,
        self_check,
        dark_mode,
        initial_view,
        screenshot_out,
    }
}

fn write_color_image_bmp(path: &str, img: &egui::ColorImage) -> std::io::Result<()> {
    let w = img.size[0] as u32;
    let h = img.size[1] as u32;
    let row_bytes = w * 4;
    let pixel_bytes = row_bytes * h;
    let file_size = 54u32 + pixel_bytes;
    let mut out = Vec::with_capacity(file_size as usize);
    out.extend_from_slice(b"BM");
    out.extend_from_slice(&file_size.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&54u32.to_le_bytes());
    out.extend_from_slice(&40u32.to_le_bytes());
    out.extend_from_slice(&(w as i32).to_le_bytes());
    out.extend_from_slice(&(-(h as i32)).to_le_bytes()); // top-down DIB
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&32u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&pixel_bytes.to_le_bytes());
    out.extend_from_slice(&2835i32.to_le_bytes());
    out.extend_from_slice(&2835i32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    for px in &img.pixels {
        out.push(px.b());
        out.push(px.g());
        out.push(px.r());
        out.push(px.a());
    }
    std::fs::write(path, out)
}

async fn run_self_check(backend_url: &str, identity: &str) -> Result<()> {
    let client = ApiClient::new(backend_url);
    let status = client.fetch_status(identity).await?;
    let harnesses = client.fetch_harnesses(identity).await?;
    let sessions = client.fetch_sessions(identity).await?;
    let conversations = client.fetch_conversations(false, true, identity, 0).await?;
    let peers = client.fetch_peers(false).await.unwrap_or(None);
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
            "tailscaleEnabled": peers.as_ref().map(|p| p.enabled),
            "readyPeers": status.ready_peers,
        }))?
    );
    Ok(())
}

async fn fetch_snapshot(
    client: &ApiClient,
    identity: &str,
    pending_only: bool,
    include_suppressed: bool,
    selected_conv_id: Option<&str>,
    bound_agent_id: Option<&str>,
    offset: u32,
) -> Result<UiUpdate> {
    let (status, harnesses, sessions, conversations) = tokio::try_join!(
        client.fetch_status(identity),
        client.fetch_harnesses(identity),
        client.fetch_sessions(identity),
        client.fetch_conversations(pending_only, include_suppressed, identity, offset)
    )?;
    let agent_conversations = match bound_agent_id {
        Some(aid) => client
            .fetch_conversations_for_agent(identity, aid)
            .await
            .ok(),
        None => None,
    };
    let detail = match selected_conv_id {
        Some(cid) => {
            client
                .fetch_conversation_detail(cid, true, identity)
                .await?
        }
        None => None,
    };
    Ok(UiUpdate::Snapshot {
        backend: client.base_url().to_string(),
        status,
        harnesses,
        sessions,
        conversations,
        agent_conversations,
        detail,
    })
}

async fn fetch_peers_and_remote_sessions(
    client: &ApiClient,
    identity: &str,
    force: bool,
    user_triggered: bool,
) -> UiUpdate {
    let mesh_status = client.fetch_peers(force).await.ok().flatten();
    let has_ready_peer = mesh_status.as_ref().is_some_and(|m| {
        m.peers
            .iter()
            .any(|p| !p.is_self && p.bridge_state == PeerBridgeState::BridgeReady)
    });
    let remote_sessions = if has_ready_peer {
        client
            .fetch_remote_sessions(identity)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    UiUpdate::PeersLoaded {
        backend: client.base_url().to_string(),
        mesh_status,
        remote_sessions,
        user_triggered,
    }
}

fn emit_update(
    update_tx: &mpsc::UnboundedSender<UiUpdate>,
    shared_ctx: &Arc<OnceLock<egui::Context>>,
    upd: UiUpdate,
) {
    let _ = update_tx.send(upd);
    if let Some(ctx) = shared_ctx.get() {
        ctx.request_repaint();
    }
}

fn spawn_worker(
    rt: &tokio::runtime::Runtime,
    initial_url: String,
    identity: String,
    mut action_rx: mpsc::UnboundedReceiver<UiAction>,
    update_tx: mpsc::UnboundedSender<UiUpdate>,
    ws_url_tx: watch::Sender<String>,
    shared_ctx: Arc<OnceLock<egui::Context>>,
) {
    rt.spawn(async move {
        let mut client = ApiClient::new(initial_url);

        // Initial local snapshot + non-blocking decoupled Tailscale peer discovery
        let first = match fetch_snapshot(&client, &identity, false, false, None, None, 0).await {
            Ok(snap) => snap,
            Err(e) => UiUpdate::ConnectionError {
                backend: client.base_url().to_string(),
                error: format!("连接后端失败: {e}"),
            },
        };
        emit_update(&update_tx, &shared_ctx, first);
        {
            let c = client.clone();
            let id_clone = identity.clone();
            let tx = update_tx.clone();
            let ctx_ref = Arc::clone(&shared_ctx);
            tokio::spawn(async move {
                let upd = fetch_peers_and_remote_sessions(&c, &id_clone, false, false).await;
                emit_update(&tx, &ctx_ref, upd);
            });
        }

        let mut peer_tick = tokio::time::interval(Duration::from_secs(20));
        peer_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        peer_tick.tick().await;

        loop {
            tokio::select! {
                _ = peer_tick.tick() => {
                    // Background peer sync runs completely decoupled from local WS snapshots
                    let c = client.clone();
                    let id_clone = identity.clone();
                    let tx = update_tx.clone();
                    let ctx_ref = Arc::clone(&shared_ctx);
                    tokio::spawn(async move {
                        let upd = fetch_peers_and_remote_sessions(&c, &id_clone, false, false).await;
                        emit_update(&tx, &ctx_ref, upd);
                    });
                }
                maybe_action = action_rx.recv() => {
                    let Some(action) = maybe_action else { break };
                    match action {
                        UiAction::SwitchBackend(url) => {
                            client = client.with_base_url(url.clone());
                            let _ = ws_url_tx.send(url);
                            match fetch_snapshot(&client, &identity, false, false, None, None, 0).await {
                                Ok(snap) => {
                                    emit_update(&update_tx, &shared_ctx, snap);
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::Info {
                                            message: format!("已连接后端 {}", client.base_url()),
                                            trigger_refresh: false,
                                        },
                                    );
                                    let c = client.clone();
                                    let id_clone = identity.clone();
                                    let tx = update_tx.clone();
                                    let ctx_ref = Arc::clone(&shared_ctx);
                                    tokio::spawn(async move {
                                        let peers_upd =
                                            fetch_peers_and_remote_sessions(&c, &id_clone, false, false)
                                                .await;
                                        emit_update(&tx, &ctx_ref, peers_upd);
                                    });
                                }
                                Err(e) => {
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::ConnectionError {
                                            backend: client.base_url().to_string(),
                                            error: format!("{e}"),
                                        },
                                    );
                                }
                            }
                        }
                        UiAction::RefreshAll {
                            offset,
                            identity: id,
                            pending_only,
                            include_suppressed,
                            selected_conv_id,
                            bound_agent_id,
                        } => {
                            match fetch_snapshot(
                                &client,
                                &id,
                                pending_only,
                                include_suppressed,
                                selected_conv_id.as_deref(),
                                bound_agent_id.as_deref(),
                                offset,
                            )
                            .await
                            {
                                Ok(snap) => emit_update(&update_tx, &shared_ctx, snap),
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::ConnectionError {
                                        backend: client.base_url().to_string(),
                                        error: format!("刷新失败: {e}"),
                                    },
                                ),
                            }
                        }
                        UiAction::RefreshPeers { identity: id, force } => {
                            let c = client.clone();
                            let tx = update_tx.clone();
                            let ctx_ref = Arc::clone(&shared_ctx);
                            tokio::spawn(async move {
                                let upd = fetch_peers_and_remote_sessions(&c, &id, force, force).await;
                                emit_update(&tx, &ctx_ref, upd);
                            });
                        }
                        UiAction::BindAgentConversations {
                            identity: id,
                            agent_id,
                        } => {
                            if let Ok(list) = client.fetch_conversations_for_agent(&id, &agent_id).await {
                                emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::AgentConversationsLoaded {
                                        backend: client.base_url().to_string(),
                                        agent_id,
                                        list,
                                    },
                                );
                            }
                        }
                        UiAction::HealAll { identity: id } => {
                            match client.heal_sessions(None, true, false, &id).await {
                                Ok(report) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::HealCompleted {
                                        backend: client.base_url().to_string(),
                                        report,
                                    },
                                ),
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("自愈失败: {e}")),
                                ),
                            }
                        }
                        UiAction::HealOne {
                            target,
                            identity: id,
                        } => match client.heal_sessions(Some(&target), false, false, &id).await {
                            Ok(report) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::HealCompleted {
                                    backend: client.base_url().to_string(),
                                    report,
                                },
                            ),
                            Err(e) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Error(format!("恢复桥接失败: {e}")),
                            ),
                        },
                        UiAction::RunGc { identity: id } => match client.run_gc(&id).await {
                            Ok(gc) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Info {
                                    message: format!(
                                        "GC 清理完成: 移除 {} 个陈旧侧车，{} 个失效替身",
                                        gc.removed_sidecars, gc.removed_agents
                                    ),
                                    trigger_refresh: true,
                                },
                            ),
                            Err(e) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Error(format!("GC 失败: {e}")),
                            ),
                        },
                        UiAction::UpdateMetadata(req) => match client.update_session_metadata(&req).await {
                            Ok(_) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Info {
                                    message: "会话名称与备注已保存".into(),
                                    trigger_refresh: true,
                                },
                            ),
                            Err(e) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Error(format!("保存名称/备注失败: {e}")),
                            ),
                        },
                        UiAction::RemoveSession {
                            target,
                            identity: id,
                        } => match client.remove_session(&target, &id).await {
                            Ok(_) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Info {
                                    message: format!("已从 Hub 注销会话 {target}"),
                                    trigger_refresh: true,
                                },
                            ),
                            Err(e) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Error(format!("移除失败: {e}")),
                            ),
                        },
                        UiAction::SendInWorkspace {
                            req,
                            revive_conv_id,
                            draft_key,
                        } => {
                            let req_id = req.identity.as_deref().unwrap_or(&identity);
                            if let Some(cid) = revive_conv_id {
                                let _ = client.revive_conversation(&cid, req_id).await;
                            }
                            let msg_preview: String = req.message.chars().take(120).collect();
                            match client.send_message(&req).await {
                                Ok(v) => {
                                    let is_bc = v.get("broadcast").and_then(|b| b.as_bool()) == Some(true);
                                    if is_bc {
                                        let sent = v.get("sentCount").and_then(|c| c.as_u64()).unwrap_or(0);
                                        let summary = BroadcastBatchSummary {
                                            timestamp_str: chrono::Local::now()
                                                .format("%H:%M:%S")
                                                .to_string(),
                                            message_preview: msg_preview,
                                            sent_count: sent,
                                        };
                                        emit_update(
                                            &update_tx,
                                            &shared_ctx,
                                            UiUpdate::SendSucceeded {
                                                backend: client.base_url().to_string(),
                                                conversation_id: None,
                                                broadcast_summary: Some(summary),
                                                draft_key,
                                                message: format!("已广播至 {sent} 个本机在线会话"),
                                            },
                                        );
                                    } else {
                                        let conv_id = v
                                            .pointer("/message/conversationId")
                                            .and_then(|s| s.as_str())
                                            .map(str::to_string)
                                            .or(req.conversation_id);
                                        emit_update(
                                            &update_tx,
                                            &shared_ctx,
                                            UiUpdate::SendSucceeded {
                                                backend: client.base_url().to_string(),
                                                conversation_id: conv_id,
                                                broadcast_summary: None,
                                                draft_key,
                                                message: "消息已发送".into(),
                                            },
                                        );
                                    }
                                }
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::SendFailed {
                                        backend: client.base_url().to_string(),
                                        error: format!("发送失败: {e}"),
                                    },
                                ),
                            }
                        }
                        UiAction::ReplyInWorkspace {
                            req,
                            revive_conv_id,
                            draft_key,
                        } => {
                            let req_id = req.identity.as_deref().unwrap_or(&identity);
                            if let Some(cid) = revive_conv_id {
                                let _ = client.revive_conversation(&cid, req_id).await;
                            }
                            match client.reply_message(&req).await {
                                Ok(v) => {
                                    let conv_id = v
                                        .pointer("/message/conversationId")
                                        .and_then(|s| s.as_str())
                                        .map(str::to_string)
                                        .or(req.conversation_id);
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::SendSucceeded {
                                            backend: client.base_url().to_string(),
                                            conversation_id: conv_id,
                                            broadcast_summary: None,
                                            draft_key,
                                            message: "已回复提问并核销回执".into(),
                                        },
                                    );
                                }
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::SendFailed {
                                        backend: client.base_url().to_string(),
                                        error: format!("回复失败: {e}"),
                                    },
                                ),
                            }
                        }
                        UiAction::SelectConversation {
                            conv_id,
                            include_suppressed,
                        } => match client
                            .fetch_conversation_detail(&conv_id, include_suppressed, &identity)
                            .await
                        {
                            Ok(Some(detail)) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::ConversationDetail {
                                    backend: client.base_url().to_string(),
                                    detail,
                                },
                            ),
                            Ok(None) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Error(format!("对话 {conv_id} 不存在或已不在当前命名空间")),
                            ),
                            Err(e) => emit_update(
                                &update_tx,
                                &shared_ctx,
                                UiUpdate::Error(format!("读取对话失败: {e}")),
                            ),
                        },
                        UiAction::SuppressConversation(cid) => {
                            match client.suppress_conversation(&cid, &identity).await {
                                Ok(_) => {
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::ConversationArchiveChanged {
                                            backend: client.base_url().to_string(),
                                            conv_id: Some(cid),
                                            archived: true,
                                        },
                                    );
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::Info {
                                            message: "已归档此对话历史".into(),
                                            trigger_refresh: true,
                                        },
                                    );
                                }
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("归档失败: {e}")),
                                ),
                            }
                        }
                        UiAction::ReviveConversation(cid) => {
                            match client.revive_conversation(&cid, &identity).await {
                                Ok(_) => {
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::ConversationArchiveChanged {
                                            backend: client.base_url().to_string(),
                                            conv_id: Some(cid),
                                            archived: false,
                                        },
                                    );
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::Info {
                                            message: "已恢复归档对话".into(),
                                            trigger_refresh: true,
                                        },
                                    );
                                }
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("恢复归档失败: {e}")),
                                ),
                            }
                        }
                        UiAction::ClearAllConversations { identity: id } => {
                            match client.clear_all_conversations(&id).await {
                                Ok(n) => {
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::ConversationArchiveChanged {
                                            backend: client.base_url().to_string(),
                                            conv_id: None,
                                            archived: true,
                                        },
                                    );
                                    emit_update(
                                        &update_tx,
                                        &shared_ctx,
                                        UiUpdate::Info {
                                            message: format!("已归档 {n} 条活跃对话历史"),
                                            trigger_refresh: true,
                                        },
                                    );
                                }
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("批量归档失败: {e}")),
                                ),
                            }
                        }
                        UiAction::InspectMessageStatus { conv_id, msg_id } => {
                            match client.fetch_message_status(&conv_id, &msg_id, &identity).await {
                                Ok(view) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::MessageStatus {
                                        backend: client.base_url().to_string(),
                                        conv_id,
                                        view,
                                    },
                                ),
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("状态查询失败: {e}")),
                                ),
                            }
                        }
                        UiAction::ResendMessage { conv_id, msg_id } => {
                            match client.resend_message(&conv_id, &msg_id, &identity).await {
                                Ok(_) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Info {
                                        message: format!("已触发安全重发 ({msg_id})"),
                                        trigger_refresh: true,
                                    },
                                ),
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("重发被阻止: {e}")),
                                ),
                            }
                        }
                        UiAction::SetupHarness { harness_id, req } => {
                            match client.setup_harness(&harness_id, &req).await {
                                Ok(res) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Info {
                                        message: res.detail,
                                        trigger_refresh: true,
                                    },
                                ),
                                Err(e) => emit_update(
                                    &update_tx,
                                    &shared_ctx,
                                    UiUpdate::Error(format!("安装接入配置失败: {e}")),
                                ),
                            }
                        }
                    }
                }
            }
        }
    });
}

fn load_first_available_font(paths: &[&str]) -> Option<Vec<u8>> {
    paths.iter().find_map(|p| std::fs::read(p).ok())
}

fn configure_cjk_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();

    // Register bundled Lucide linear vector icon font in its OWN isolated FontFamily("lucide")
    // so Windows seguisym.ttf / msyh.ttc / emoji-icon-font PUA glyphs can NEVER hijack Lucide icons!
    fonts.font_data.insert(
        "lucide".into(),
        Arc::new(
            egui::FontData::from_static(lucide_icons::LUCIDE_FONT_BYTES).tweak(egui::FontTweak {
                scale: 1.0,
                y_offset_factor: 0.02,
                ..Default::default()
            }),
        ),
    );
    fonts.families.insert(
        egui::FontFamily::Name("lucide".into()),
        vec!["lucide".into()],
    );

    let cjk_candidates = [
        // Windows
        "C:\\Windows\\Fonts\\msyh.ttc",
        "C:\\Windows\\Fonts\\msyhbd.ttc",
        "C:\\Windows\\Fonts\\simhei.ttf",
        "C:\\Windows\\Fonts\\simsun.ttc",
        // macOS
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/System/Library/Fonts/STHeiti Light.ttc",
        // Linux
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    ];
    if let Some(bytes) = load_first_available_font(&cjk_candidates) {
        fonts
            .font_data
            .insert("cjk".into(), Arc::new(egui::FontData::from_owned(bytes)));
        if let Some(fam) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
            fam.insert(0, "cjk".into());
        }
        if let Some(fam) = fonts.families.get_mut(&egui::FontFamily::Monospace) {
            // Keep Hack first for ASCII code alignment, then CJK right after Hack
            let pos = if fam.is_empty() { 0 } else { 1 };
            fam.insert(pos, "cjk".into());
        }
    }

    // System symbol font (covers arrows, geometric & technical symbols)
    let symbol_candidates = [
        "C:\\Windows\\Fonts\\seguisym.ttf",
        "/System/Library/Fonts/Apple Symbols.ttf",
        "/usr/share/fonts/truetype/noto/NotoSansSymbols2-Regular.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ];
    if let Some(bytes) = load_first_available_font(&symbol_candidates) {
        fonts.font_data.insert(
            "sys_symbol".into(),
            Arc::new(egui::FontData::from_owned(bytes)),
        );
        for fam_key in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
            if let Some(fam) = fonts.families.get_mut(&fam_key) {
                let insert_at = fam
                    .iter()
                    .position(|n| n == "egui-icons")
                    .unwrap_or(fam.len());
                fam.insert(insert_at, "sys_symbol".into());
            }
        }
    }

    // System monochrome outline emoji font (covers Unicode 10..15 emojis inside session titles/chat like `🥧`)
    let emoji_candidates = [
        "C:\\Windows\\Fonts\\seguiemj.ttf",
        "/usr/share/fonts/truetype/noto/NotoEmoji-Regular.ttf",
    ];
    if let Some(bytes) = load_first_available_font(&emoji_candidates) {
        fonts.font_data.insert(
            "sys_emoji".into(),
            Arc::new(
                egui::FontData::from_owned(bytes).tweak(egui::FontTweak {
                    scale: 0.92,
                    ..Default::default()
                }),
            ),
        );
        for fam_key in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
            if let Some(fam) = fonts.families.get_mut(&fam_key) {
                fam.push("sys_emoji".into());
            }
        }
    }

    ctx.set_fonts(fonts);
}

struct OabPanelApp {
    state: PanelState,
    tree_state: TreeViewState<u64>,
    md_cache: CommonMarkCache,
    toasts: Toasts,
    ime_state: ImeGuardState,
    applied_dark_mode: Option<bool>,
    screenshot_out: Option<String>,
    screenshot_frames: u32,
    action_tx: mpsc::UnboundedSender<UiAction>,
    update_rx: mpsc::UnboundedReceiver<UiUpdate>,
    ws_rx: mpsc::UnboundedReceiver<WsNotice>,
}

impl OabPanelApp {
    #[allow(clippy::too_many_arguments)]
    fn new(
        cc: &eframe::CreationContext<'_>,
        backend_url: String,
        identity: String,
        initial_dark_mode: bool,
        initial_view: PrimaryView,
        screenshot_out: Option<String>,
        action_tx: mpsc::UnboundedSender<UiAction>,
        update_rx: mpsc::UnboundedReceiver<UiUpdate>,
        ws_rx: mpsc::UnboundedReceiver<WsNotice>,
    ) -> Self {
        configure_cjk_fonts(&cc.egui_ctx);
        let mut state = PanelState::new(backend_url);
        state.identity = identity;
        state.dark_mode = initial_dark_mode;
        state.primary_view = initial_view;
        ui::theme::apply_theme(&cc.egui_ctx, state.dark_mode);
        let applied_dark_mode = Some(state.dark_mode);
        Self {
            state,
            tree_state: TreeViewState::default(),
            md_cache: CommonMarkCache::default(),
            toasts: Toasts::default(),
            ime_state: ImeGuardState::default(),
            applied_dark_mode,
            screenshot_out,
            screenshot_frames: 0,
            action_tx,
            update_rx,
            ws_rx,
        }
    }

    fn handle_global_shortcuts(&mut self, ctx: &egui::Context) {
        // Ctrl+F -> Focus search input (when no modal is open)
        if self.state.active_modal == ActiveModal::None
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::F))
        {
            if self.state.primary_view == PrimaryView::Connectors {
                self.state.primary_view = PrimaryView::Workspace;
            }
            self.state.focus_search_requested = true;
        }

        // Ctrl+R -> Refresh local & remote peers
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::R)) {
            let _ = self.action_tx.send(UiAction::RefreshAll {
                offset: self.state.conversation_offset,
                identity: self.state.identity.clone(),
                pending_only: self.state.pending_only,
                include_suppressed: self.state.include_suppressed,
                selected_conv_id: self.state.selected_conv_id.clone(),
                bound_agent_id: self.state.bound_agent_for_conversations.clone(),
            });
            let _ = self.action_tx.send(UiAction::RefreshPeers {
                identity: self.state.identity.clone(),
                force: true,
            });
        }

        // 5-level single-consume Esc priority stack:
        // 1. IME composition cancel (never steal Esc during IME!)
        // 2. Open Popup / ComboBox
        // 3. ActiveModal cancel
        // 4. Cancel selected reply-to chip (restoring composer focus!)
        // 5. Collapse right Inspector drawer (restoring composer focus!)
        let popup_open = egui::Popup::is_any_open(ctx);
        let has_dismissible = popup_open
            || self.state.active_modal != ActiveModal::None
            || self.state.selected_reply_to.is_some()
            || self.state.inspector_open;
        if !self.ime_state.composing
            && !self.ime_state.had_ime_event_this_frame
            && has_dismissible
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
        {
            let composer_id = egui::Id::unique("workspace_composer");
            let restore_composer = ctx.memory(|m| m.had_focus_last_frame(composer_id));
            if popup_open {
                egui::Popup::close_all(ctx);
            } else if self.state.active_modal != ActiveModal::None {
                self.state.cancel_modal();
            } else if self.state.selected_reply_to.is_some() {
                self.state.selected_reply_to = None;
                if restore_composer {
                    ctx.memory_mut(|m| m.request_focus(composer_id));
                }
            } else if self.state.inspector_open {
                self.state.inspector_open = false;
                if restore_composer {
                    ctx.memory_mut(|m| m.request_focus(composer_id));
                }
            }
        }
    }
}

impl eframe::App for OabPanelApp {
    fn logic(&mut self, _ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let mut need_refresh = false;
        while let Ok(notice) = self.ws_rx.try_recv() {
            match notice {
                WsNotice::Connected { backend, connected } => {
                    if backend == self.state.backend_url {
                        let was_connected = self.state.ws_connected;
                        self.state.ws_connected = connected;
                        if connected || was_connected {
                            need_refresh = true;
                        }
                    }
                }
                WsNotice::RefreshNeeded { backend } => {
                    if backend == self.state.backend_url {
                        need_refresh = true;
                    }
                }
            }
        }

        while let Ok(upd) = self.update_rx.try_recv() {
            need_refresh |= self.state.apply_update(upd);
        }

        for act in self.state.pending_actions.drain(..) {
            let _ = self.action_tx.send(act);
        }

        for toast in self.state.toast_queue.drain(..) {
            if toast.is_err {
                self.toasts
                    .error(toast.message)
                    .duration(Some(Duration::from_secs(5)));
            } else {
                self.toasts
                    .success(toast.message)
                    .duration(Some(Duration::from_millis(3200)));
            }
        }

        if need_refresh {
            let _ = self.action_tx.send(UiAction::RefreshAll {
                offset: self.state.conversation_offset,
                identity: self.state.identity.clone(),
                pending_only: self.state.pending_only,
                include_suppressed: self.state.include_suppressed,
                selected_conv_id: self.state.selected_conv_id.clone(),
                bound_agent_id: self.state.bound_agent_for_conversations.clone(),
            });
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        self.ime_state.begin_frame(&ctx);

        if self.applied_dark_mode != Some(self.state.dark_mode) {
            ui::theme::apply_theme(&ctx, self.state.dark_mode);
            self.applied_dark_mode = Some(self.state.dark_mode);
        }

        self.handle_global_shortcuts(&ctx);

        ui::render_app(
            ui,
            &mut self.state,
            &mut self.tree_state,
            &mut self.md_cache,
            &self.ime_state,
            &self.action_tx,
        );

        self.toasts.show(&ctx);

        if self.screenshot_out.is_some() {
            self.screenshot_frames += 1;
            let data_ready = self.state.status.is_some() && self.state.mesh_status.is_some();
            if (data_ready && self.screenshot_frames >= 8) || self.screenshot_frames >= 60 {
                if let Some(out_path) = self.screenshot_out.take() {
                    let close_ctx = ctx.clone();
                    ctx.request_screenshot(move |img| {
                        let _ = write_color_image_bmp(&out_path, &img);
                        close_ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                        close_ctx.request_repaint();
                    });
                }
            } else {
                ctx.request_repaint_after(Duration::from_millis(80));
            }
        }
    }
}

fn main() -> Result<()> {
    let args = parse_args();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    if args.self_check {
        return rt.block_on(run_self_check(&args.backend_url, &args.identity));
    }

    let (action_tx, action_rx) = mpsc::unbounded_channel();
    let (update_tx, update_rx) = mpsc::unbounded_channel();
    let (ws_url_tx, ws_url_rx) = watch::channel(args.backend_url.clone());
    let (ws_notice_tx, ws_notice_rx) = mpsc::unbounded_channel();
    let shared_ctx: Arc<OnceLock<egui::Context>> = Arc::new(OnceLock::new());

    spawn_worker(
        &rt,
        args.backend_url.clone(),
        args.identity.clone(),
        action_rx,
        update_tx,
        ws_url_tx,
        Arc::clone(&shared_ctx),
    );

    let native_opts = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_decorations(false)
            .with_inner_size([1200.0, 760.0])
            .with_min_inner_size([960.0, 620.0])
            .with_title("Open Agent Bridge V2"),
        ..Default::default()
    };
    let backend_url = args.backend_url;
    let identity = args.identity;
    let initial_dark_mode = args.dark_mode;
    let initial_view = args.initial_view;
    let screenshot_out = args.screenshot_out;
    let rt_handle = rt.handle().clone();

    eframe::run_native(
        "Open Agent Bridge V2",
        native_opts,
        Box::new(move |cc| {
            let _ = shared_ctx.set(cc.egui_ctx.clone());
            let ws_ctx = cc.egui_ctx.clone();
            let ws_identity = identity.clone();
            rt_handle.spawn(async move {
                spawn_ws_watcher(ws_url_rx, ws_identity, ws_notice_tx, Some(ws_ctx));
            });

            Ok(Box::new(OabPanelApp::new(
                cc,
                backend_url,
                identity,
                initial_dark_mode,
                initial_view,
                screenshot_out,
                action_tx,
                update_rx,
                ws_notice_rx,
            )))
        }),
    )
    .map_err(|e| anyhow::anyhow!("eframe error: {e}"))
}

#[cfg(test)]
mod font_tests {
    use super::*;

    #[test]
    fn all_ui_icons_symbols_cjk_and_emojis_have_real_glyphs() {
        let ctx = egui::Context::default();
        configure_cjk_fonts(&ctx);
        let mut out = ctx.run_ui(egui::RawInput::default(), |_ui| {});
        out.textures_delta.clear();

        let required_chars = "●◆↻▲○✓✕↔→🥧中文测试";
        let lucide_icons_used = [
            lucide_icons::Icon::MessageSquare,
            lucide_icons::Icon::LayoutGrid,
            lucide_icons::Icon::Plug,
            lucide_icons::Icon::Globe,
            lucide_icons::Icon::Monitor,
            lucide_icons::Icon::Folder,
            lucide_icons::Icon::Search,
            lucide_icons::Icon::SendHorizontal,
            lucide_icons::Icon::RefreshCw,
            lucide_icons::Icon::Zap,
            lucide_icons::Icon::BrushCleaning,
            lucide_icons::Icon::Moon,
            lucide_icons::Icon::Sun,
            lucide_icons::Icon::PanelRightOpen,
            lucide_icons::Icon::PanelRightClose,
            lucide_icons::Icon::Pencil,
            lucide_icons::Icon::Copy,
            lucide_icons::Icon::Archive,
            lucide_icons::Icon::ArchiveRestore,
            lucide_icons::Icon::Trash2,
            lucide_icons::Icon::Megaphone,
            lucide_icons::Icon::Plus,
            lucide_icons::Icon::Reply,
            lucide_icons::Icon::RotateCcw,
            lucide_icons::Icon::Activity,
            lucide_icons::Icon::ChevronDown,
            lucide_icons::Icon::Minus,
            lucide_icons::Icon::Square,
            lucide_icons::Icon::X,
            lucide_icons::Icon::Cpu,
        ];
        let mut missing_prop = Vec::new();
        let mut missing_mono = Vec::new();
        let mut missing_lucide = Vec::new();

        ctx.fonts_mut(|f| {
            let prop_id = egui::FontId::proportional(14.0);
            let mono_id = egui::FontId::monospace(14.0);
            let lucide_id = ui::theme::lucide_font(14.0);
            for ch in required_chars.chars() {
                if !f.has_glyph(&prop_id, ch) {
                    missing_prop.push(format!("{ch} (U+{:04X})", ch as u32));
                }
                if !f.has_glyph(&mono_id, ch) {
                    missing_mono.push(format!("{ch} (U+{:04X})", ch as u32));
                }
            }
            for icon in lucide_icons_used {
                let ch = char::from(icon);
                if !f.has_glyph(&lucide_id, ch) {
                    missing_lucide.push(format!("{icon:?} (U+{:04X})", ch as u32));
                }
            }
        });

        assert!(
            missing_prop.is_empty(),
            "Proportional font family is missing glyphs: {missing_prop:?}"
        );
        assert!(
            missing_mono.is_empty(),
            "Monospace font family is missing glyphs: {missing_mono:?}"
        );
        assert!(
            missing_lucide.is_empty(),
            "Isolated lucide font family is missing icons: {missing_lucide:?}"
        );
    }
}
