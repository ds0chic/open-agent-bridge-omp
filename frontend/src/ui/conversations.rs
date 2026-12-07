use crate::state::{parity_tooltip, PanelState, UiAction};
use eframe::egui;
use oab_protocol::api::ReplyRequest;
use oab_protocol::compat::ChannelDeliveryState;
use tokio::sync::mpsc::UnboundedSender;

fn ack_label(st: &ChannelDeliveryState) -> (&'static str, egui::Color32) {
    match st {
        ChannelDeliveryState::Queued => ("排队", egui::Color32::GRAY),
        ChannelDeliveryState::DeliveredToBridge => ("到桥", egui::Color32::LIGHT_BLUE),
        ChannelDeliveryState::DisplayedToClient => ("已送达", egui::Color32::from_rgb(80, 195, 120)),
        ChannelDeliveryState::Answered => ("已回复", egui::Color32::from_rgb(46, 184, 92)),
        ChannelDeliveryState::Failed => ("失败", egui::Color32::from_rgb(235, 85, 85)),
    }
}

pub fn render(ui: &mut egui::Ui, state: &mut PanelState, action_tx: &UnboundedSender<UiAction>) {
    ui.horizontal_wrapped(|ui| {
        let pending = ui.checkbox(&mut state.pending_only, "仅看未回复").changed();
        let archived = ui.checkbox(&mut state.include_suppressed, "显示已归档").changed();
        let step = crate::state::PAGE_SIZE;
        let prev = ui.add_enabled(state.conversation_offset > 0, egui::Button::new("上一页")).clicked();
        ui.label(format!("第 {} 页", state.conversation_offset / step + 1));
        let next = ui.add_enabled(state.conversations.len() == step as usize, egui::Button::new("下一页")).clicked();
        if pending || archived || prev || next {
            state.conversation_offset = if next { state.conversation_offset.saturating_add(step) }
                else if prev { state.conversation_offset.saturating_sub(step) } else { 0 };
            state.selected_conv_id = None;
            state.selected_conv_detail = None;
            state.inspected_msg_status = None;
            let _ = action_tx.send(UiAction::RefreshAll { offset: state.conversation_offset,
                identity: state.identity.clone(), pending_only: state.pending_only,
                include_suppressed: state.include_suppressed, selected_conv_id: None });
        }

        if ui
            .button("🗑 清空(归档)全部会话")
            .on_hover_text(parity_tooltip(
                "POST /api/v1/conversations/{id}/suppress (all active)",
                "channel_clear(all=true)",
            ))
            .clicked()
        {
            let _ = action_tx.send(UiAction::ClearAllConversations {
                identity: state.identity.clone(),
            });
        }
    });

    ui.separator();

    let conv_list = state.conversations.clone();
    let inc_sup = state.include_suppressed;

    ui.columns(2, |cols| {
        // Left column: conversation list
        cols[0].heading(format!("会话线程 ({})", conv_list.len()));
        cols[0].add_space(4.0);
        egui::ScrollArea::vertical()
            .id_salt("conv_list_scroll")
            .show(&mut cols[0], |ui| {
                if conv_list.is_empty() {
                    ui.label("暂无会话记录。");
                    return;
                }
                for entry in &conv_list {
                    let selected = state.selected_conv_id.as_deref() == Some(entry.conversation_id.as_str());
                    let is_archived = entry.suppressed.unwrap_or(false);
                    ui.group(|ui| {
                        ui.horizontal_wrapped(|ui| {
                            if entry.pending_reply {
                                ui.colored_label(egui::Color32::from_rgb(245, 175, 50), "● 待回");
                            }
                            if is_archived {
                                ui.colored_label(egui::Color32::GRAY, "[已归档]");
                            }
                            let from = entry
                                .last_message
                                .from_agent_name
                                .as_deref()
                                .unwrap_or(&entry.last_message.from_agent_id);
                            let to = entry.last_message.to_agent_id.as_deref().unwrap_or("*");
                            if ui.selectable_label(selected, format!("{from} → {to}")).clicked() {
                                state.select_conversation(entry.conversation_id.clone());
                                let _ = action_tx.send(UiAction::SelectConversation {
                                    conv_id: entry.conversation_id.clone(),
                                    include_suppressed: inc_sup,
                                });
                            }
                        });

                        let preview: String = entry.last_message.content.chars().take(72).collect();
                        ui.small(preview);

                        ui.horizontal_wrapped(|ui| {
                            if let Some(ack) = &entry.last_ack_state {
                                let (lbl, col) = ack_label(ack);
                                ui.colored_label(col, format!("ACK:{lbl}"));
                            }
                            if is_archived {
                                if ui
                                    .button("♻ 恢复归档")
                                    .on_hover_text(parity_tooltip(
                                        &format!("POST /api/v1/conversations/{}/revive", entry.conversation_id),
                                        &format!("channel_clear(conversationId=\"{}\", revive=true)", entry.conversation_id),
                                    ))
                                    .clicked()
                                {
                                    let _ = action_tx.send(UiAction::ReviveConversation(
                                        entry.conversation_id.clone(),
                                    ));
                                }
                            } else if ui
                                .button("归档")
                                .on_hover_text(parity_tooltip(
                                    &format!("POST /api/v1/conversations/{}/suppress", entry.conversation_id),
                                    &format!("channel_clear(conversationId=\"{}\")", entry.conversation_id),
                                ))
                                .clicked()
                            {
                                let _ = action_tx.send(UiAction::SuppressConversation(
                                    entry.conversation_id.clone(),
                                ));
                            }
                        });
                    });
                    ui.add_space(3.0);
                }
            });

        // Right column: message detail & inline reply
        cols[1].heading("消息时间线与 ACK 回执");
        cols[1].add_space(4.0);
        if let Some(detail) = state
            .selected_conv_detail
            .clone()
            .filter(|d| state.selected_conv_id.as_deref() == Some(d.conversation_id.as_str()))
        {
            cols[1].horizontal_wrapped(|ui| {
                ui.monospace(format!("conversationId: {}", detail.conversation_id));
            });

            if let Some(st) = &state.inspected_msg_status {
                cols[1].group(|ui| {
                    ui.strong(format!("🔍 状态检查: {} ({})", st.state, st.message_id));
                    ui.small(format!(
                        "attempts={} | resendable={} | targetLive={:?}",
                        st.attempt_count, st.resendable, st.target_live
                    ));
                    if let Some(reason) = &st.resend_block_reason {
                        ui.small(format!("说明: {reason}"));
                    }
                });
            }

            egui::ScrollArea::vertical()
                .id_salt("conv_detail_scroll")
                .max_height(320.0)
                .show(&mut cols[1], |ui| {
                    for m in &detail.messages {
                        ui.group(|ui| {
                            let from = m.from_agent_name.as_deref().unwrap_or(&m.from_agent_id);
                            let to = m.to_agent_id.as_deref().unwrap_or("broadcast");
                            ui.horizontal_wrapped(|ui| {
                                ui.strong(format!("{from} → {to}"));
                                ui.small(format!("attempt={}", m.attempt_count.unwrap_or(1)));
                            });
                            ui.label(&m.content);

                            let msg_acks: Vec<_> = detail
                                .acknowledgements
                                .iter()
                                .filter(|a| a.message_id == m.message_id)
                                .collect();
                            if !msg_acks.is_empty() {
                                ui.horizontal_wrapped(|ui| {
                                    for a in msg_acks {
                                        let (lbl, col) = ack_label(&a.state);
                                        ui.colored_label(
                                            col,
                                            format!("[{lbl}: {}]", a.detail.as_deref().unwrap_or("")),
                                        );
                                    }
                                });
                            }

                            ui.horizontal_wrapped(|ui| {
                                if ui
                                    .button("🔍 状态")
                                    .on_hover_text(parity_tooltip(
                                        &format!("GET /channel/messages/{}/{}/status", detail.conversation_id, m.message_id),
                                        &format!("message_status(messageId=\"{}\")", m.message_id),
                                    ))
                                    .clicked()
                                {
                                    let _ = action_tx.send(UiAction::InspectMessageStatus {
                                        conv_id: detail.conversation_id.clone(),
                                        msg_id: m.message_id.clone(),
                                    });
                                }
                                if ui
                                    .button("↻ 重发")
                                    .on_hover_text(parity_tooltip(
                                        &format!("POST /channel/messages/{}/{}/resend", detail.conversation_id, m.message_id),
                                        &format!("resend_message(messageId=\"{}\")", m.message_id),
                                    ))
                                    .clicked()
                                {
                                    let _ = action_tx.send(UiAction::ResendMessage {
                                        conv_id: detail.conversation_id.clone(),
                                        msg_id: m.message_id.clone(),
                                    });
                                }
                                if m.expects_response != Some(false)
                                    && ui
                                        .button("↩ 回复此条")
                                        .on_hover_text(format!("replyTo=\"{}\"", m.message_id))
                                        .clicked()
                                {
                                    state.selected_reply_to = Some(m.message_id.clone());
                                }
                            });
                        });
                        ui.add_space(3.0);
                    }
                });

            cols[1].separator();
            if let Some(target_mid) = state.selected_reply_to.clone() {
                cols[1].horizontal_wrapped(|ui| {
                    ui.small(format!("已指定 replyTo: {target_mid}"));
                    if ui.small_button("✕ 取消指定").clicked() {
                        state.selected_reply_to = None;
                    }
                });
            }
            cols[1].horizontal_wrapped(|ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut state.reply_draft)
                        .desired_width(280.0)
                        .hint_text("输入回复内容..."),
                );
                let btn_label = if state.selected_reply_to.is_some() {
                    "↩ 发送指定回复"
                } else {
                    "↩ 回复此线程"
                };
                if ui
                    .button(btn_label)
                    .on_hover_text(parity_tooltip(
                        "POST /api/v1/reply",
                        &format!("reply(conversationId=\"{}\", message=...)", detail.conversation_id),
                    ))
                    .clicked()
                    && !state.reply_draft.trim().is_empty()
                {
                    let req = ReplyRequest {
                        message: state.reply_draft.clone(),
                        conversation_id: Some(detail.conversation_id.clone()),
                        reply_to: state.selected_reply_to.take(),
                        identity: Some(state.identity.clone()),
                        ..Default::default()
                    };
                    let _ = action_tx.send(UiAction::Reply(req));
                    state.reply_draft.clear();
                }
            });
        } else {
            cols[1].label("点击左侧会话查看详情与实时回执，并可直接在面板内回复或重发。");
        }
    });
}
