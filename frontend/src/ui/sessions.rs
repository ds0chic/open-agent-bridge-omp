use crate::state::{parity_tooltip, PanelState, UiAction};
use eframe::egui;
use oab_protocol::api::{BridgeState, MetadataUpdateRequest, SendRequest};
use tokio::sync::mpsc::UnboundedSender;

fn state_badge(state: &BridgeState) -> (&'static str, egui::Color32) {
    match state {
        BridgeState::Online => ("● 在线 (WS)", egui::Color32::from_rgb(46, 184, 92)),
        BridgeState::SurrogateOnline => ("◆ Hub 替身在线", egui::Color32::from_rgb(65, 165, 245)),
        BridgeState::DroppedRecoverable => ("↻ 掉线可恢复", egui::Color32::from_rgb(245, 175, 50)),
        BridgeState::NeedsAttach => ("⚠ 需 Attach", egui::Color32::from_rgb(240, 120, 60)),
        BridgeState::Unbridged => ("○ 未桥接", egui::Color32::from_rgb(150, 150, 155)),
    }
}

pub fn render(ui: &mut egui::Ui, state: &mut PanelState, action_tx: &UnboundedSender<UiAction>) {
    // Filter bar
    ui.horizontal_wrapped(|ui| {
        ui.label("检索:");
        ui.add(
            egui::TextEdit::singleline(&mut state.search_query)
                .desired_width(210.0)
                .hint_text("#shortId / PID / 项目名 / 备注"),
        );

        ui.label("Harness:");
        egui::ComboBox::from_id_salt("harness_filter_combo")
            .selected_text(&state.harness_filter)
            .show_ui(ui, |ui| {
                for h in [
                    "all",
                    "claude",
                    "omp",
                    "opencode",
                    "antigravity",
                    "codex",
                    "grok",
                    "dsh",
                ] {
                    ui.selectable_value(&mut state.harness_filter, h.to_string(), h);
                }
            });

        ui.checkbox(&mut state.include_dropped, "显示掉线/未桥接进程")
            .on_hover_text(parity_tooltip(
                "GET /api/v1/sessions?includeDropped=true",
                "find_sessions(includeDropped=true)",
            ));
    });

    ui.separator();

    // Quick Send & Broadcast bar
    ui.group(|ui| {
        ui.horizontal_wrapped(|ui| {
            ui.label("快速发送 → 目标:");
            ui.add_enabled(
                !state.broadcast_mode,
                egui::TextEdit::singleline(&mut state.send_target)
                    .desired_width(150.0)
                    .hint_text("#shortId / PID / 名称"),
            );
            ui.checkbox(&mut state.broadcast_mode, "广播模式")
                .on_hover_text(parity_tooltip(
                    "POST /api/v1/send {broadcast:true}",
                    "send(broadcast=true, message=...)",
                ));
            ui.add(
                egui::TextEdit::singleline(&mut state.send_message)
                    .desired_width(320.0)
                    .hint_text("输入发送给 Agent 的消息..."),
            );

            let send_label = if state.broadcast_mode {
                "📢 广播给全部在线会话"
            } else {
                "✉ 发送"
            };
            let send_tip = if state.broadcast_mode {
                parity_tooltip(
                    "POST /api/v1/send {broadcast:true}",
                    "send(broadcast=true, message=...)",
                )
            } else {
                parity_tooltip("POST /api/v1/send", "send(target=..., message=...)")
            };
            if ui.button(send_label).on_hover_text(send_tip).clicked()
                && !state.send_message.trim().is_empty()
            {
                let req = SendRequest {
                    target: if state.broadcast_mode {
                        None
                    } else {
                        Some(state.send_target.trim().to_string())
                    },
                    broadcast: Some(state.broadcast_mode),
                    message: state.send_message.clone(),
                    identity: Some(state.identity.clone()),
                    expects_response: Some(true),
                    auto_heal: Some(false),
                    ..Default::default()
                };
                let _ = action_tx.send(UiAction::Send(req));
                state.send_message.clear();
            }
        });
    });

    ui.add_space(4.0);

    // Clone filtered session list to avoid borrow conflicts while mutating editor state
    let visible: Vec<_> = state.filtered_sessions().into_iter().cloned().collect();
    if visible.is_empty() {
        ui.centered_and_justified(|ui| {
            ui.label("当前没有匹配的会话（请检查过滤器或前往「Harness 接入中心」安装插件）。");
        });
        return;
    }

    egui::ScrollArea::vertical().show(ui, |ui| {
        for s in visible {
            // Sessions are addressed only by their full agentId or native session id.
            let exact_id = s.agent_id.clone().or_else(|| s.native_session_id.clone());
            let selector = exact_id.clone().unwrap_or_else(|| "(无精确 ID)".to_string());
            let edit_key = format!("#{}", s.short_id);
            ui.group(|ui| {
                ui.horizontal_wrapped(|ui| {
                    let (badge_txt, badge_col) = state_badge(&s.bridge_state);
                    ui.colored_label(badge_col, badge_txt);
                    ui.monospace(&selector);
                    ui.strong(&s.harness_display);
                    ui.label(format!("项目: {}", s.project_name));
                    if let Some(pid) = s.pid {
                        ui.monospace(format!("PID:{pid}"));
                    }
                    if let Some(name) = &s.name {
                        ui.label(format!("名称:{name}"));
                    }
                    if let Some(rem) = &s.remarks {
                        ui.colored_label(egui::Color32::LIGHT_BLUE, format!("备注:{rem}"));
                    }
                });

                ui.horizontal_wrapped(|ui| {
                    ui.small(format!("路径: {}", s.project_path));
                    if let Some(sid) = &s.native_session_id {
                        ui.small(format!("| nativeId: {sid}"));
                    }
                    if !s.process_chain.is_empty() {
                        let chain: Vec<String> = s
                            .process_chain
                            .iter()
                            .map(|p| format!("{}:{}", p.pid, p.exe_name))
                            .collect();
                        ui.small(format!("| 进程链: {}", chain.join(" -> ")));
                    }
                });

                if let Some(reason) = &s.heal_reason {
                    ui.small(format!("诊断: {reason}"));
                }

                ui.horizontal_wrapped(|ui| {
                    if s.healable
                        && exact_id.is_some()
                        && ui
                            .button("⚡ 恢复桥")
                            .on_hover_text(parity_tooltip(
                                "POST /api/v1/heal {target}",
                                &format!("heal_session(target=\"{selector}\")"),
                            ))
                            .clicked()
                    {
                        let _ = action_tx.send(UiAction::HealOne {
                            target: selector.clone(),
                            identity: state.identity.clone(),
                        });
                    }

                    if exact_id.is_some()
                        && ui
                        .button("✉ 设为发送目标")
                        .on_hover_text(parity_tooltip(
                            "POST /api/v1/send",
                            &format!("send(target=\"{selector}\", message=...)"),
                        ))
                        .clicked()
                    {
                        state.broadcast_mode = false;
                        state.send_target = selector.clone();
                    }

                    if exact_id.is_some()
                        && ui
                        .button("✎ 改备注")
                        .on_hover_text(parity_tooltip(
                            "POST /api/v1/sessions/metadata",
                            &format!("manage_session(action=\"update\", target=\"{selector}\", name=..., remarks=...)"),
                        ))
                        .clicked()
                    {
                        if state.editing_target.as_deref() == Some(edit_key.as_str()) {
                            state.editing_target = None;
                        } else {
                            state.editing_target = Some(edit_key.clone());
                            state.edit_name = s.name.clone().unwrap_or_default();
                            state.edit_remarks = s.remarks.clone().unwrap_or_default();
                        }
                    }

                    if s.agent_id.is_some()
                        && ui
                            .button("✖ 移除")
                            .on_hover_text(parity_tooltip(
                                &format!("DELETE /api/v1/sessions/{selector}"),
                                &format!("manage_session(action=\"remove\", target=\"{selector}\")"),
                            ))
                            .clicked()
                    {
                        let _ = action_tx.send(UiAction::RemoveSession {
                            target: selector.clone(),
                            identity: state.identity.clone(),
                        });
                    }
                });

                if state.editing_target.as_deref() == Some(edit_key.as_str()) {
                    ui.separator();
                    ui.horizontal_wrapped(|ui| {
                        ui.label("名称:");
                        ui.add(egui::TextEdit::singleline(&mut state.edit_name).desired_width(140.0));
                        ui.label("备注:");
                        ui.add(egui::TextEdit::singleline(&mut state.edit_remarks).desired_width(220.0));
                        if ui
                            .button("💾 保存")
                            .on_hover_text(parity_tooltip(
                                "POST /api/v1/sessions/metadata",
                                &format!("manage_session(action=\"update\", target=\"{selector}\")"),
                            ))
                            .clicked()
                        {
                            let req = MetadataUpdateRequest {
                                target: Some(selector.clone()),
                                client: None,
                                session_id: None,
                                identity: Some(state.identity.clone()),
                                name: Some(state.edit_name.clone()),
                                remarks: Some(state.edit_remarks.clone()),
                            };
                            let _ = action_tx.send(UiAction::UpdateMetadata(req));
                            state.editing_target = None;
                        }
                        if ui.button("取消").clicked() {
                            state.editing_target = None;
                        }
                    });
                }
            });
            ui.add_space(4.0);
        }
    });
}
