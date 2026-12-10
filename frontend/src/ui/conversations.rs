use crate::state::{
    build_ack_stepper_model, parity_tooltip, PanelState, UiAction, DEFAULT_VISIBLE_MESSAGES,
};
use crate::ui::theme;
use eframe::egui;
use egui_commonmark::{CommonMarkCache, CommonMarkViewer};
use lucide_icons::Icon;
use oab_protocol::compat::ChannelConversationSnapshot;
use tokio::sync::mpsc::UnboundedSender;

fn format_wall_time(ts_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ts_ms)
        .map(|dt| dt.with_timezone(&chrono::Local).format("%H:%M:%S").to_string())
        .unwrap_or_default()
}

pub fn render_timeline(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    detail: Option<&ChannelConversationSnapshot>,
    empty_title: &str,
    empty_hint: &str,
    md_cache: &mut CommonMarkCache,
    action_tx: &UnboundedSender<UiAction>,
) {
    let p = theme::palette(state.dark_mode);

    let Some(detail) = detail.filter(|d| !d.messages.is_empty()) else {
        // Centered refined Linear-style empty state with fixed 46x46 squircle icon badge
        let avail_h = ui.available_height();
        ui.add_space((avail_h * 0.24).clamp(32.0, 140.0));
        ui.vertical_centered(|ui| {
            ui.set_max_width(480.0);
            let (icon_rect, _) =
                ui.allocate_exact_size(egui::vec2(46.0, 46.0), egui::Sense::hover());
            ui.painter().rect(
                icon_rect,
                egui::CornerRadius::same(12),
                p.sidebar,
                egui::Stroke::new(1.0, p.hairline),
                egui::StrokeKind::Inside,
            );
            ui.painter().text(
                icon_rect.center(),
                egui::Align2::CENTER_CENTER,
                char::from(Icon::MessageSquare).to_string(),
                theme::lucide_font(21.0),
                p.ink_muted,
            );
            ui.add_space(14.0);
            ui.label(
                egui::RichText::new(empty_title)
                    .size(15.0)
                    .strong()
                    .color(p.ink),
            );
            ui.add_space(6.0);
            ui.label(egui::RichText::new(empty_hint).size(13.0).color(p.ink_dim));
        });
        return;
    };

    let total = detail.messages.len();
    let start_idx = total.saturating_sub(state.visible_msg_limit.max(DEFAULT_VISIBLE_MESSAGES));

    egui::ScrollArea::vertical()
        .id_salt(("workspace_timeline_scroll", &detail.conversation_id))
        .auto_shrink([false, false])
        .stick_to_bottom(true)
        .show(ui, |ui| {
            ui.add_space(8.0);
            if start_idx > 0 {
                ui.vertical_centered(|ui| {
                    if ui
                        .add(theme::subtle_button(
                            theme::ic_job(
                                Icon::ArrowUp,
                                &format!("加载更早消息 (已隐藏前 {start_idx} 条)"),
                                12.5,
                                p.ink_muted,
                            ),
                            &p,
                        ))
                        .clicked()
                    {
                        state.visible_msg_limit =
                            state.visible_msg_limit.saturating_add(DEFAULT_VISIBLE_MESSAGES);
                    }
                });
                ui.add_space(10.0);
            }

            for m in &detail.messages[start_idx..] {
                let is_from_panel = m.from_agent_id == "oab-panel";
                let resolved_from = state.friendly_agent_label(&m.from_agent_id);
                let from_label = if is_from_panel || resolved_from != m.from_agent_id {
                    resolved_from
                } else {
                    m.from_agent_name
                        .as_deref()
                        .filter(|s| !s.trim().is_empty() && *s != "oab")
                        .map(str::to_string)
                        .unwrap_or_else(|| m.from_agent_id.clone())
                };
                let to_label = m
                    .to_agent_id
                    .as_deref()
                    .map(|id| state.friendly_agent_label(id))
                    .unwrap_or_else(|| "全员广播".into());

                let (bg_fill, border_stroke) = if is_from_panel {
                    (
                        p.accent_soft,
                        egui::Stroke::new(
                            1.0,
                            egui::Color32::from_rgba_unmultiplied(
                                p.accent.r(),
                                p.accent.g(),
                                p.accent.b(),
                                70,
                            ),
                        ),
                    )
                } else {
                    (p.sidebar, egui::Stroke::new(1.0, p.hairline))
                };

                egui::Frame::new()
                    .fill(bg_fill)
                    .stroke(border_stroke)
                    .corner_radius(egui::CornerRadius::same(10))
                    .inner_margin(egui::Margin::symmetric(14, 11))
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        // Header row
                        ui.horizontal_wrapped(|ui| {
                            ui.label(
                                egui::RichText::new(&from_label)
                                    .strong()
                                    .color(if is_from_panel { p.accent } else { p.ink }),
                            );
                            ui.label(
                                egui::RichText::new(format!("→  {to_label}"))
                                    .small()
                                    .color(p.ink_dim),
                            );
                            if let Some(rep_id) = &m.reply_to {
                                let short_rep: String = rep_id.chars().take(10).collect();
                                ui.label(theme::ic_job(
                                    Icon::Reply,
                                    &format!("回复 {short_rep}"),
                                    11.5,
                                    p.ink_dim,
                                ));
                            }
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    ui.label(
                                        egui::RichText::new(format_wall_time(m.created_at))
                                            .small()
                                            .color(p.ink_dim),
                                    );
                                },
                            );
                        });

                        ui.add_space(6.0);
                        ui.push_id(&m.message_id, |ui| {
                            CommonMarkViewer::new().show(ui, md_cache, &m.content);
                        });

                        ui.add_space(6.0);
                        let stepper = build_ack_stepper_model(
                            &detail.acknowledgements,
                            &m.message_id,
                            m.attempt_count,
                            m.expects_response,
                        );
                        let is_answered = detail.acknowledgements.iter().any(|a| {
                            a.message_id == m.message_id
                                && a.state
                                    == oab_protocol::compat::ChannelDeliveryState::Answered
                        });

                        ui.horizontal_wrapped(|ui| {
                            theme::ack_stepper(ui, &stepper, state.dark_mode);

                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if !is_from_panel
                                        && m.expects_response != Some(false)
                                        && !is_answered
                                        && ui
                                            .add(theme::ghost_pill(
                                                theme::ic_job(Icon::Reply, "回复提问", 11.5, p.accent),
                                                false,
                                                &p,
                                            ))
                                            .on_hover_text(parity_tooltip(
                                                "POST /api/v1/reply",
                                                &format!(
                                                    "reply(conversationId=\"{}\", replyTo=\"{}\", message=...)",
                                                    detail.conversation_id, m.message_id
                                                ),
                                            ))
                                            .clicked()
                                    {
                                        state.selected_reply_to = Some(m.message_id.clone());
                                    }

                                    if stepper.is_resendable
                                        && ui
                                            .add(theme::ghost_pill(
                                                theme::ic_job(Icon::RotateCcw, "重发", 11.5, p.warning),
                                                false,
                                                &p,
                                            ))
                                            .on_hover_text(parity_tooltip(
                                                &format!(
                                                    "POST /channel/messages/{}/{}/resend",
                                                    detail.conversation_id, m.message_id
                                                ),
                                                &format!(
                                                    "resend_message(messageId=\"{}\")",
                                                    m.message_id
                                                ),
                                            ))
                                            .clicked()
                                    {
                                        let _ = action_tx.send(UiAction::ResendMessage {
                                            conv_id: detail.conversation_id.clone(),
                                            msg_id: m.message_id.clone(),
                                        });
                                    }

                                    if ui
                                        .add(theme::ghost_pill(
                                            theme::ic_job(Icon::Activity, "状态", 11.5, p.ink_dim),
                                            false,
                                            &p,
                                        ))
                                        .on_hover_text(parity_tooltip(
                                            &format!(
                                                "GET /channel/messages/{}/{}/status",
                                                detail.conversation_id, m.message_id
                                            ),
                                            &format!(
                                                "message_status(messageId=\"{}\")",
                                                m.message_id
                                            ),
                                        ))
                                        .clicked()
                                    {
                                        state.inspector_open = true;
                                        let _ = action_tx.send(UiAction::InspectMessageStatus {
                                            conv_id: detail.conversation_id.clone(),
                                            msg_id: m.message_id.clone(),
                                        });
                                    }

                                    if ui
                                        .add(theme::ghost_pill(
                                            theme::ic_rich(Icon::Copy, 12.0, p.ink_dim),
                                            false,
                                            &p,
                                        ))
                                        .on_hover_text("复制此条消息全文")
                                        .clicked()
                                    {
                                        ui.ctx().copy_text(m.content.clone());
                                        state.push_toast(false, "已复制消息内容");
                                    }
                                },
                            );
                        });
                    });
                ui.add_space(10.0);
            }
        });
}
