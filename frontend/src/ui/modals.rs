use crate::state::{parity_tooltip, ActiveModal, PanelState, UiAction};
use crate::ui::theme;
use crate::ui::workspace::ImeGuardState;
use eframe::egui;
use lucide_icons::Icon;
use tokio::sync::mpsc::UnboundedSender;

pub fn render_active_modal(
    ctx: &egui::Context,
    state: &mut PanelState,
    ime_state: &ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    if state.active_modal == ActiveModal::None {
        return;
    }

    let p = theme::palette(state.dark_mode);
    let can_gc = state.supports("gc");
    let mut do_confirm = false;
    let mut do_cancel = false;

    let modal_frame = egui::Frame::new()
        .fill(p.elevated)
        .stroke(egui::Stroke::new(1.0, p.hairline_strong))
        .corner_radius(egui::CornerRadius::same(12))
        .inner_margin(egui::Margin::same(18));

    let modal_resp = egui::Modal::new(egui::Id::unique("oab_active_modal"))
        .frame(modal_frame)
        .show(ctx, |ui| {
            ui.set_min_width(380.0);
            ui.set_max_width(460.0);

            match &mut state.active_modal {
                ActiveModal::None => {}
                ActiveModal::EditMetadata {
                    target,
                    short_id,
                    name,
                    remarks,
                } => {
                    ui.label(theme::ic_job(
                        Icon::Pencil,
                        &format!("编辑会话名称与备注 (#{short_id})"),
                        16.0,
                        p.ink,
                    ));
                    ui.add_space(4.0);
                    ui.label(
                        egui::RichText::new(format!("目标标识: {target}"))
                            .small()
                            .monospace()
                            .color(p.ink_dim),
                    );
                    ui.add_space(10.0);

                    ui.label(egui::RichText::new("显示名称").small().color(p.ink_muted));
                    let r_name = ui.add(
                        egui::TextEdit::singleline(name)
                            .desired_width(f32::INFINITY)
                            .hint_text("例如: 后端主脑 / 审计员"),
                    );
                    ui.add_space(8.0);
                    ui.label(egui::RichText::new("职责备注").small().color(p.ink_muted));
                    let r_rem = ui.add(
                        egui::TextEdit::singleline(remarks)
                            .desired_width(f32::INFINITY)
                            .hint_text("例如: 负责 oab-server 模块开发"),
                    );
                    if !ime_state.composing
                        && !ime_state.had_ime_event_this_frame
                        && (r_name.lost_focus() || r_rem.lost_focus())
                        && ui.input(|i| i.key_pressed(egui::Key::Enter))
                    {
                        do_confirm = true;
                    }

                    ui.add_space(16.0);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let save_tip = parity_tooltip(
                            "POST /api/v1/sessions/metadata",
                            &format!("manage_session(action=\"update\", target=\"{target}\")"),
                        );
                        if ui
                            .add(theme::ic_primary_button(Icon::Check, "保存修改", &p))
                            .on_hover_text(save_tip)
                            .clicked()
                        {
                            do_confirm = true;
                        }
                        if ui.add(theme::subtle_button("取消", &p)).clicked() {
                            do_cancel = true;
                        }
                    });
                }
                ActiveModal::ConfirmClearAllConversations => {
                    ui.label(theme::ic_job(
                        Icon::Trash2,
                        "归档全部活跃对话历史？",
                        16.0,
                        p.ink,
                    ));
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(
                            "此操作会将当前命名空间下的所有活跃「对话记录」标记为已归档，不会停止或断开任何正在运行的 Agent 进程。",
                        )
                        .color(p.ink_muted),
                    );
                    ui.add_space(4.0);
                    ui.label(
                        egui::RichText::new("归档后仍可在左栏勾选「显示已归档」随时查看并一键恢复。")
                            .small()
                            .color(p.ink_dim),
                    );
                    ui.add_space(16.0);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new("确认归档全部")
                                        .strong()
                                        .color(egui::Color32::WHITE),
                                )
                                .fill(p.danger)
                                .stroke(egui::Stroke::NONE)
                                .corner_radius(egui::CornerRadius::same(7)),
                            )
                            .on_hover_text(parity_tooltip(
                                "POST /api/v1/conversations/{id}/suppress (all active)",
                                "channel_clear(all=true)",
                            ))
                            .clicked()
                        {
                            do_confirm = true;
                        }
                        if ui.add(theme::subtle_button("取消", &p)).clicked() {
                            do_cancel = true;
                        }
                    });
                }
                ActiveModal::ConfirmRemoveSession {
                    target,
                    display_label,
                } => {
                    ui.label(theme::ic_job(
                        Icon::X,
                        "从 Hub 注销此会话记录？",
                        16.0,
                        p.ink,
                    ));
                    ui.add_space(6.0);
                    ui.strong(display_label.as_str());
                    ui.label(
                        egui::RichText::new(target.as_str())
                            .small()
                            .monospace()
                            .color(p.ink_dim),
                    );
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(
                            "将从本机 Hub 注册表移除该条目（不会强杀您的编辑器或 CLI 进程）。",
                        )
                        .color(p.ink_muted),
                    );
                    ui.add_space(16.0);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new("确认移除")
                                        .strong()
                                        .color(egui::Color32::WHITE),
                                )
                                .fill(p.danger)
                                .stroke(egui::Stroke::NONE)
                                .corner_radius(egui::CornerRadius::same(7)),
                            )
                            .on_hover_text(parity_tooltip(
                                &format!("DELETE /api/v1/sessions/{target}"),
                                &format!("manage_session(action=\"remove\", target=\"{target}\")"),
                            ))
                            .clicked()
                        {
                            do_confirm = true;
                        }
                        if ui.add(theme::subtle_button("取消", &p)).clicked() {
                            do_cancel = true;
                        }
                    });
                }
                ActiveModal::ConfirmRunGc => {
                    ui.label(theme::ic_job(
                        Icon::BrushCleaning,
                        "清理陈旧残留 (GC)？",
                        16.0,
                        p.ink,
                    ));
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(
                            "将扫描并回收已退出进程遗留的过期侧车文件（sidecar）与失效替身（surrogate），在线会话不受影响。",
                        )
                        .color(p.ink_muted),
                    );
                    ui.add_space(16.0);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add_enabled(can_gc, theme::ic_primary_button(
                                Icon::BrushCleaning,
                                "执行清理",
                                &p,
                            ))
                            .on_hover_text(parity_tooltip(
                                "POST /api/v1/gc",
                                "heal_session(gc=true)",
                            ))
                            .clicked()
                        {
                            do_confirm = true;
                        }
                        if ui.add(theme::subtle_button("取消", &p)).clicked() {
                            do_cancel = true;
                        }
                    });
                }
            }
        });

    if modal_resp.backdrop_response.clicked() {
        do_cancel = true;
    }

    if do_cancel {
        state.cancel_modal();
    } else if do_confirm {
        if let Some(act) = state.confirm_modal() {
            let _ = action_tx.send(act);
        }
    }
}
