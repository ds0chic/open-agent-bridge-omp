mod api_client;
mod state;
mod ui;

use anyhow::Result;
use api_client::{spawn_ws_watcher, summarize_heal_json, ApiClient, WsNotice};
use eframe::egui;
use state::{PanelState, UiAction, UiUpdate};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

struct CliArgs {
    backend_url: String,
    identity: String,
    self_check: bool,
}

fn parse_args() -> CliArgs {
    let mut backend_url = oab_protocol::default_backend_url();
    let mut identity = "global".to_string();
    let mut self_check = false;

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
            _ => {}
        }
    }
    CliArgs {
        backend_url,
        identity,
        self_check,
    }
}

async fn run_self_check(backend_url: &str, identity: &str) -> Result<()> {
    let client = ApiClient::new(backend_url);
    let status = client.fetch_status(identity).await?;
    let harnesses = client.fetch_harnesses(identity).await?;
    let sessions = client.fetch_sessions(identity).await?;
    let conversations = client.fetch_conversations(false, true, identity, 0).await?;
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
    offset: u32,
) -> Result<UiUpdate> {
    let (status, harnesses, sessions, conversations) = tokio::try_join!(
        client.fetch_status(identity),
        client.fetch_harnesses(identity),
        client.fetch_sessions(identity),
        client.fetch_conversations(pending_only, include_suppressed, identity, offset)
    )?;
    let detail = match selected_conv_id {
        Some(cid) => {
            client
                .fetch_conversation_detail(cid, include_suppressed, identity)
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
        detail,
    })
}

fn spawn_worker(
    rt: &tokio::runtime::Runtime,
    initial_url: String,
    identity: String,
    mut action_rx: mpsc::UnboundedReceiver<UiAction>,
    update_tx: mpsc::UnboundedSender<UiUpdate>,
    ws_url_tx: watch::Sender<String>,
) {
    rt.spawn(async move {
        let mut client = ApiClient::new(initial_url);
        let first = match fetch_snapshot(&client, &identity, false, false, None, 0).await {
            Ok(snap) => snap,
            Err(e) => UiUpdate::Error(format!("连接后端失败: {e}")),
        };
        let _ = update_tx.send(first);

        while let Some(action) = action_rx.recv().await {
            match action {
                UiAction::SwitchBackend(url) => {
                    client = client.with_base_url(url.clone());
                    let _ = ws_url_tx.send(url);
                    match fetch_snapshot(&client, &identity, false, false, None, 0).await {
                        Ok(snap) => {
                            let _ = update_tx.send(snap);
                            let _ = update_tx.send(UiUpdate::Info {
                                message: format!("已切换后端至 {}", client.base_url()),
                                trigger_refresh: false,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("连接后端失败: {e}")));
                        }
                    }
                }
                UiAction::RefreshAll {
                    offset, identity,
                    pending_only,
                    include_suppressed,
                    selected_conv_id,
                } => {
                    match fetch_snapshot(
                        &client,
                        &identity,
                        pending_only,
                        include_suppressed,
                        selected_conv_id.as_deref(),
                        offset,
                    )
                    .await
                    {
                        Ok(snap) => {
                            let _ = update_tx.send(snap);
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("刷新失败: {e}")));
                        }
                    }
                }
                UiAction::HealAll { identity } => {
                    match client.heal_sessions(None, true, false, &identity).await {
                        Ok(v) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: summarize_heal_json(&v),
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("自愈失败: {e}")));
                        }
                    }
                }
                UiAction::HealOne { target, identity } => {
                    match client.heal_sessions(Some(&target), false, false, &identity).await {
                        Ok(v) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: summarize_heal_json(&v),
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("恢复失败: {e}")));
                        }
                    }
                }
                UiAction::RunGc { identity } => match client.run_gc(&identity).await {
                    Ok(gc) => {
                        let _ = update_tx.send(UiUpdate::Info {
                            message: format!(
                                "GC 清理完成: 移除 {} 个陈旧侧车，{} 个死亡替身",
                                gc.removed_sidecars, gc.removed_agents
                            ),
                            trigger_refresh: true,
                        });
                    }
                    Err(e) => {
                        let _ = update_tx.send(UiUpdate::Error(format!("GC 失败: {e}")));
                    }
                },
                UiAction::UpdateMetadata(req) => match client.update_session_metadata(&req).await {
                    Ok(_) => {
                        let _ = update_tx.send(UiUpdate::Info {
                            message: "会话名称/备注已更新".into(),
                            trigger_refresh: true,
                        });
                    }
                    Err(e) => {
                        let _ = update_tx.send(UiUpdate::Error(format!("更新备注失败: {e}")));
                    }
                },
                UiAction::RemoveSession { target, identity } => {
                    match client.remove_session(&target, &identity).await {
                        Ok(_) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: format!("已移除会话 {target}"),
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("移除失败: {e}")));
                        }
                    }
                }
                UiAction::Send(req) => match client.send_message(&req).await {
                    Ok(v) => {
                        let note = if v.get("broadcast").and_then(|b| b.as_bool()) == Some(true) {
                            format!(
                                "已广播至 {} 个在线会话",
                                v.get("sentCount").and_then(|c| c.as_u64()).unwrap_or(0)
                            )
                        } else {
                            format!(
                                "已发送至 {}",
                                v.get("targetAgentId")
                                    .and_then(|s| s.as_str())
                                    .unwrap_or("target")
                            )
                        };
                        let _ = update_tx.send(UiUpdate::Info {
                            message: note,
                            trigger_refresh: true,
                        });
                    }
                    Err(e) => {
                        let _ = update_tx.send(UiUpdate::Error(format!("发送失败: {e}")));
                    }
                },
                UiAction::Reply(req) => match client.reply_message(&req).await {
                    Ok(_) => {
                        let _ = update_tx.send(UiUpdate::Info {
                            message: "已回复并更新回执状态".into(),
                            trigger_refresh: true,
                        });
                    }
                    Err(e) => {
                        let _ = update_tx.send(UiUpdate::Error(format!("回复失败: {e}")));
                    }
                },
                UiAction::SelectConversation {
                    conv_id,
                    include_suppressed,
                } => match client
                    .fetch_conversation_detail(&conv_id, include_suppressed, &identity)
                    .await
                {
                    Ok(Some(detail)) => {
                        let _ = update_tx.send(UiUpdate::ConversationDetail {
                            backend: client.base_url().to_string(),
                            detail,
                        });
                    }
                    Ok(None) => {
                        let _ = update_tx.send(UiUpdate::Error(format!(
                            "对话 {conv_id} 不在身份 {identity} 下"
                        )));
                    }
                    Err(e) => {
                        let _ = update_tx.send(UiUpdate::Error(format!("读取对话失败: {e}")));
                    }
                },
                UiAction::SuppressConversation(cid) => {
                    match client.suppress_conversation(&cid, &identity).await {
                        Ok(_) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: format!("已归档会话 {cid}"),
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("归档失败: {e}")));
                        }
                    }
                }
                UiAction::ReviveConversation(cid) => match client.revive_conversation(&cid, &identity).await {
                    Ok(_) => {
                        let _ = update_tx.send(UiUpdate::Info {
                            message: format!("已恢复归档会话 {cid}"),
                            trigger_refresh: true,
                        });
                    }
                    Err(e) => {
                        let _ = update_tx.send(UiUpdate::Error(format!("恢复归档失败: {e}")));
                    }
                },
                UiAction::ClearAllConversations { identity } => {
                    match client.clear_all_conversations(&identity).await {
                        Ok(n) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: format!("已归档 {n} 条活跃会话"),
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("清空失败: {e}")));
                        }
                    }
                }
                UiAction::InspectMessageStatus { conv_id, msg_id } => {
                    match client.fetch_message_status(&conv_id, &msg_id, &identity).await {
                        Ok(view) => {
                            let _ = update_tx.send(UiUpdate::MessageStatus {
                                backend: client.base_url().to_string(),
                                conv_id,
                                view,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("状态查询失败: {e}")));
                        }
                    }
                }
                UiAction::ResendMessage { conv_id, msg_id } => {
                    match client.resend_message(&conv_id, &msg_id, &identity).await {
                        Ok(_) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: format!("已重发消息 {msg_id}"),
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("重发被阻止: {e}")));
                        }
                    }
                }
                UiAction::SetupHarness { harness_id, req } => {
                    match client.setup_harness(&harness_id, &req).await {
                        Ok(res) => {
                            let _ = update_tx.send(UiUpdate::Info {
                                message: res.detail,
                                trigger_refresh: true,
                            });
                        }
                        Err(e) => {
                            let _ = update_tx.send(UiUpdate::Error(format!("安装配置失败: {e}")));
                        }
                    }
                }
            }
        }
    });
}

fn configure_cjk_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    let candidates = [
        "C:\\Windows\\Fonts\\msyh.ttc",
        "C:\\Windows\\Fonts\\msyhbd.ttc",
        "C:\\Windows\\Fonts\\simhei.ttf",
        "C:\\Windows\\Fonts\\simsun.ttc",
    ];
    for path in candidates {
        if let Ok(bytes) = std::fs::read(path) {
            fonts
                .font_data
                .insert("cjk".into(), Arc::new(egui::FontData::from_owned(bytes)));
            if let Some(fam) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
                fam.insert(0, "cjk".into());
            }
            if let Some(fam) = fonts.families.get_mut(&egui::FontFamily::Monospace) {
                fam.push("cjk".into());
            }
            ctx.set_fonts(fonts);
            return;
        }
    }
}

struct OabPanelApp {
    state: PanelState,
    action_tx: mpsc::UnboundedSender<UiAction>,
    update_rx: mpsc::UnboundedReceiver<UiUpdate>,
    ws_rx: mpsc::UnboundedReceiver<WsNotice>,
}

impl OabPanelApp {
    fn new(
        cc: &eframe::CreationContext<'_>,
        backend_url: String,
        identity: String,
        action_tx: mpsc::UnboundedSender<UiAction>,
        update_rx: mpsc::UnboundedReceiver<UiUpdate>,
        ws_rx: mpsc::UnboundedReceiver<WsNotice>,
    ) -> Self {
        configure_cjk_fonts(&cc.egui_ctx);
        let mut state = PanelState::new(backend_url);
        state.identity = identity;
        Self {
            state,
            action_tx,
            update_rx,
            ws_rx,
        }
    }
}

impl eframe::App for OabPanelApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let mut need_refresh = false;
        while let Ok(notice) = self.ws_rx.try_recv() {
            match notice {
                WsNotice::Connected(v) => {
                    self.state.ws_connected = v;
                    if v {
                        need_refresh = true;
                    }
                }
                WsNotice::RefreshNeeded => {
                    need_refresh = true;
                }
            }
        }

        while let Ok(upd) = self.update_rx.try_recv() {
            need_refresh |= self.state.apply_update(upd);
        }

        if need_refresh {
            let _ = self.action_tx.send(UiAction::RefreshAll {
                offset: self.state.conversation_offset,
                identity: self.state.identity.clone(),
                pending_only: self.state.pending_only,
                include_suppressed: self.state.include_suppressed,
                selected_conv_id: self.state.selected_conv_id.clone(),
            });
        }

        ui::render_app(ctx, &mut self.state, &self.action_tx);
        ctx.request_repaint_after(std::time::Duration::from_millis(250));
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

    spawn_worker(
        &rt,
        args.backend_url.clone(),
        args.identity.clone(),
        action_rx,
        update_tx,
        ws_url_tx,
    );
    let ws_identity = args.identity.clone();
    rt.spawn(async move {
        spawn_ws_watcher(ws_url_rx, ws_identity, ws_notice_tx);
    });

    let native_opts = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1080.0, 720.0])
            .with_min_inner_size([820.0, 520.0])
            .with_title("Open Agent Bridge V2 Panel"),
        ..Default::default()
    };
    let backend_url = args.backend_url;
    let identity = args.identity;
    eframe::run_native(
        "Open Agent Bridge V2",
        native_opts,
        Box::new(move |cc| {
            Ok(Box::new(OabPanelApp::new(
                cc,
                backend_url,
                identity,
                action_tx,
                update_rx,
                ws_notice_rx,
            )))
        }),
    )
    .map_err(|e| anyhow::anyhow!("eframe error: {e}"))
}
