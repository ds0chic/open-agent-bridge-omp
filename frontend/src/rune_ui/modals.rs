use crate::state::ActiveModal;
use crate::ui::app_state::OabRuneState;
use crate::ui::theme;
use rune::{El, Key, col, el, row, text};
use rune_kit::TextInput;
use rune_theme_opencode::icons;

pub fn view(s: &OabRuneState) -> Option<El> {
    if s.panel.active_modal == ActiveModal::None {
        return None;
    }

    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let can_gc = s.panel.supports("gc");

    let card_body = match &s.panel.active_modal {
        ActiveModal::None => return None,
        ActiveModal::EditMetadata {
            target, short_id, ..
        } => {
            let name_input = el().key("modal_edit_name").w_full().child(
                TextInput::new(&s.modal_name_edit)
                    .width(None)
                    .placeholder("例如: 后端主脑 / 审计员")
                    .on_edit(|st: &mut OabRuneState| &mut st.modal_name_edit)
                    .on_key_preview(|st: &mut OabRuneState, ev, _| {
                        if !st.modal_name_edit.is_composing() && ev.key == Key::Enter {
                            st.sync_edits_to_panel();
                            if let Some(act) = st.panel.confirm_modal() {
                                st.send_action(act);
                            }
                            return true;
                        }
                        false
                    })
                    .build(kit),
            );

            let remarks_input = el().key("modal_edit_remarks").w_full().child(
                TextInput::new(&s.modal_remarks_edit)
                    .width(None)
                    .placeholder("例如: 负责 oab-server 模块开发")
                    .on_edit(|st: &mut OabRuneState| &mut st.modal_remarks_edit)
                    .on_key_preview(|st: &mut OabRuneState, ev, _| {
                        if !st.modal_remarks_edit.is_composing() && ev.key == Key::Enter {
                            st.sync_edits_to_panel();
                            if let Some(act) = st.panel.confirm_modal() {
                                st.send_action(act);
                            }
                            return true;
                        }
                        false
                    })
                    .build(kit),
            );

            col()
                .gap(10.0)
                .child(
                    row()
                        .center_y()
                        .gap(6.0)
                        .child(theme::ic(&icons::EDIT, 16.0, p.ink))
                        .child(
                            text(format!("编辑会话名称与备注 (#{short_id})"))
                                .font(theme::ts_strong(15.0))
                                .color(p.ink),
                        ),
                )
                .child(
                    text(format!("目标标识: {target}"))
                        .font(theme::ts_mono(11.5))
                        .color(p.ink_dim)
                        .wrap(),
                )
                .child(
                    col()
                        .gap(4.0)
                        .child(text("显示名称").font(theme::ts_body(12.0)).color(p.ink_muted))
                        .child(name_input),
                )
                .child(
                    col()
                        .gap(4.0)
                        .child(text("职责备注").font(theme::ts_body(12.0)).color(p.ink_muted))
                        .child(remarks_input),
                )
                .child(
                    row()
                        .w_full()
                        .gap(8.0)
                        .child(el().grow(1.0))
                        .child(
                            theme::subtle_button("modal_cancel", None, "取消", true, &p)
                                .on_press(|st: &mut OabRuneState| st.panel.cancel_modal()),
                        )
                        .child(
                            theme::primary_button(
                                "modal_confirm_edit",
                                Some(&icons::CHECK),
                                "保存修改",
                                !s.panel.in_maintenance(),
                                p.accent,
                            )
                            .on_press(|st: &mut OabRuneState| {
                                st.sync_edits_to_panel();
                                if let Some(act) = st.panel.confirm_modal() {
                                    st.send_action(act);
                                }
                            }),
                        ),
                )
        }
        ActiveModal::ConfirmClearAllConversations => col()
            .gap(10.0)
            .child(
                row()
                    .center_y()
                    .gap(6.0)
                    .child(theme::ic(&icons::TRASH, 16.0, p.ink))
                    .child(
                        text("归档全部活跃对话历史？")
                            .font(theme::ts_strong(15.0))
                            .color(p.ink),
                    ),
            )
            .child(
                text("此操作会将当前命名空间下的所有活跃「对话记录」标记为已归档，不会停止或断开任何正在运行的 Agent 进程。")
                    .font(theme::ts_body(13.0))
                    .color(p.ink_muted)
                    .wrap(),
            )
            .child(
                text("归档后仍可在左栏勾选「含归档」随时查看并一键恢复。")
                    .font(theme::ts_body(12.0))
                    .color(p.ink_dim)
                    .wrap(),
            )
            .child(
                row()
                    .w_full()
                    .gap(8.0)
                    .child(el().grow(1.0))
                    .child(
                        theme::subtle_button("modal_cancel", None, "取消", true, &p)
                            .on_press(|st: &mut OabRuneState| st.panel.cancel_modal()),
                    )
                    .child(
                        theme::primary_button(
                            "modal_confirm_clear_all",
                            None,
                            "确认归档全部",
                            !s.panel.in_maintenance(),
                            p.danger,
                        )
                        .on_press(|st: &mut OabRuneState| {
                            if let Some(act) = st.panel.confirm_modal() {
                                st.send_action(act);
                            }
                        }),
                    ),
            ),
        ActiveModal::ConfirmRemoveSession {
            target,
            display_label,
        } => col()
            .gap(10.0)
            .child(
                row()
                    .center_y()
                    .gap(6.0)
                    .child(theme::ic(&icons::CLOSE, 16.0, p.ink))
                    .child(
                        text("从 Hub 注销此会话记录？")
                            .font(theme::ts_strong(15.0))
                            .color(p.ink),
                    ),
            )
            .child(
                text(display_label)
                    .font(theme::ts_strong(13.5))
                    .color(p.ink),
            )
            .child(
                text(target)
                    .font(theme::ts_mono(11.5))
                    .color(p.ink_dim)
                    .wrap(),
            )
            .child(
                text("将从本机 Hub 注册表移除该条目（不会强杀您的编辑器或 CLI 进程）。")
                    .font(theme::ts_body(13.0))
                    .color(p.ink_muted)
                    .wrap(),
            )
            .child(
                row()
                    .w_full()
                    .gap(8.0)
                    .child(el().grow(1.0))
                    .child(
                        theme::subtle_button("modal_cancel", None, "取消", true, &p)
                            .on_press(|st: &mut OabRuneState| st.panel.cancel_modal()),
                    )
                    .child(
                        theme::primary_button(
                            "modal_confirm_remove",
                            None,
                            "确认移除",
                            !s.panel.in_maintenance(),
                            p.danger,
                        )
                        .on_press(|st: &mut OabRuneState| {
                            if let Some(act) = st.panel.confirm_modal() {
                                st.send_action(act);
                            }
                        }),
                    ),
            ),
        ActiveModal::ConfirmRunGc => col()
            .gap(10.0)
            .child(
                row()
                    .center_y()
                    .gap(6.0)
                    .child(theme::ic(&icons::TRASH, 16.0, p.ink))
                    .child(
                        text("清理陈旧残留 (GC)？")
                            .font(theme::ts_strong(15.0))
                            .color(p.ink),
                    ),
            )
            .child(
                text("将扫描并回收已退出进程遗留的过期侧车文件（sidecar）与失效替身（surrogate），在线会话不受影响。")
                    .font(theme::ts_body(13.0))
                    .color(p.ink_muted)
                    .wrap(),
            )
            .child(
                row()
                    .w_full()
                    .gap(8.0)
                    .child(el().grow(1.0))
                    .child(
                        theme::subtle_button("modal_cancel", None, "取消", true, &p)
                            .on_press(|st: &mut OabRuneState| st.panel.cancel_modal()),
                    )
                    .child(
                        theme::primary_button(
                            "modal_confirm_gc",
                            Some(&icons::CHECK),
                            "执行清理",
                            can_gc,
                            p.accent,
                        )
                        .on_press(|st: &mut OabRuneState| {
                            if let Some(act) = st.panel.confirm_modal() {
                                st.send_action(act);
                            }
                        }),
                    ),
            ),
    };

    let mut card = col()
        .key("oab_active_modal_card")
        .modal(true, |st: &mut OabRuneState| st.panel.cancel_modal())
        .min_w(380.0)
        .max_w(460.0)
        .w(430.0)
        .padding(18.0)
        .radius(12.0)
        .fill(p.elevated)
        .border(1.0, p.hairline_strong)
        .transition(theme::modal_transition())
        .on_press(|_: &mut OabRuneState| {})
        .child(card_body);
    card = theme::elevate(card, kit, &kit.elevation.overlay);

    Some(
        el().key("oab_modal_backdrop")
            .absolute(0.0, 0.0)
            .w_full()
            .h_full()
            .center()
            .fill(p.scrim)
            .transition(theme::modal_scrim_transition())
            .on_press(|st: &mut OabRuneState| st.panel.cancel_modal())
            .child(card),
    )
}
