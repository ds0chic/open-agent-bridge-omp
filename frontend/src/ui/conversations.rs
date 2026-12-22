use crate::state::{DEFAULT_VISIBLE_MESSAGES, UiAction};
use crate::timeline::{Timeline, panel_reply_target};
use crate::ui::app_state::OabRuneState;
use crate::ui::theme;
use rune::tok::motion;
use rune::{El, ScrollSpec, Tx, col, el, row, text};
use rune_kit::{Markdown, Spinner};
use rune_theme_opencode::icons;

fn format_wall_time(ts_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ts_ms)
        .map(|dt| dt.with_timezone(&chrono::Local).format("%H:%M:%S").to_string())
        .unwrap_or_default()
}

pub fn view_timeline(
    s: &OabRuneState,
    detail: Option<&Timeline>,
    empty_title: &str,
    empty_hint: &str,
) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();

    let Some(detail) = detail.filter(|d| !d.messages.is_empty()) else {
        return col()
            .key("timeline_empty_state")
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .center()
            .px(24.0)
            .mount_whole()
            .child(
                col()
                    .max_w(460.0)
                    .items_center()
                    .gap(10.0)
                    .child(
                        el().size(44.0, 44.0)
                            .radius(12.0)
                            .center()
                            .fill(p.layer_01)
                            .border(1.0, p.hairline)
                            .child(if empty_title.contains("加载") {
                                Spinner::new().size(20.0).color(p.ink_muted).build(kit)
                            } else {
                                theme::ic(&icons::COMMENT, 20.0, p.ink_muted)
                            }),
                    )
                    .child(
                        text(empty_title)
                            .font(theme::ts_strong(15.0))
                            .color(p.ink),
                    )
                    .child(
                        text(empty_hint)
                            .font(theme::ts_body(13.0))
                            .color(p.ink_dim)
                            .wrap(),
                    ),
            );
    };

    let total = detail.messages.len();
    let start_idx = total.saturating_sub(
        s.panel
            .visible_msg_limit
            .max(DEFAULT_VISIBLE_MESSAGES),
    );

    let mut list = col()
        .w_full()
        .max_w(780.0)
        .px(24.0)
        .py(18.0)
        .gap(18.0);

    if start_idx > 0 {
        list = list.child(
            row().w_full().center().child(
                theme::subtle_button(
                    "timeline_load_more",
                    Some(&icons::ARROW_UP),
                    &format!("加载更早消息 (已隐藏前 {start_idx} 条)"),
                    true,
                    &p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.panel.visible_msg_limit = st
                        .panel
                        .visible_msg_limit
                        .saturating_add(DEFAULT_VISIBLE_MESSAGES);
                }),
            ),
        );
    }

    let now_ms = chrono::Utc::now().timestamp_millis();
    let blocked = s.panel.conversation_blocks_send(Some(&detail.conversation_id));
    let inspected_id = s
        .panel
        .inspected_msg_status
        .as_ref()
        .map(|st| st.message_id.as_str());

    for (m, stepper) in &detail.messages[start_idx..] {
        let is_from_panel = m.from_agent_id == "oab-panel";
        let resolved_from = s.panel.friendly_agent_label(&m.from_agent_id);
        let from_label = if is_from_panel || resolved_from != m.from_agent_id {
            resolved_from
        } else {
            m.from_agent_name
                .as_deref()
                .filter(|name| !name.trim().is_empty() && *name != "oab")
                .map(str::to_string)
                .unwrap_or_else(|| m.from_agent_id.clone())
        };
        let is_inspected = inspected_id == Some(m.message_id.as_str());

        let md = Markdown::new(&m.content)
            .key(format!("md_{}", m.message_id))
            .build(kit);

        let copy_content = m.content.clone();
        let copy_btn = theme::ghost_pill_label(
            format!("msg_copy_{}", m.message_id),
            Some(&icons::COPY),
            "",
            12.0,
            false,
            p.ink_dim,
            p.ink_dim,
            &p,
        )
        .on_press(move |st: &mut OabRuneState, tx: &mut Tx| {
            tx.copy(copy_content.clone());
            st.push_toast(false, "已复制消息内容");
        });

        let conv_id_st = detail.conversation_id.clone();
        let msg_id_st = m.message_id.clone();
        let status_btn = theme::ghost_pill_label(
            format!("msg_status_{}", m.message_id),
            Some(&icons::STATUS),
            "状态",
            11.5,
            is_inspected,
            if is_inspected { p.accent } else { p.ink_dim },
            if is_inspected { p.ink } else { p.ink_dim },
            &p,
        )
        .on_press(move |st: &mut OabRuneState| {
            let act = st
                .panel
                .inspect_message(conv_id_st.clone(), msg_id_st.clone());
            st.send_action(act);
            st.panel.inspector_open = true;
        });

        let resend_btn = if stepper.is_resendable
            && !s.panel.in_maintenance()
            && !blocked
            && m.expires_at.is_none_or(|until| until >= now_ms)
            && !m
                .to_agent_id
                .as_deref()
                .is_some_and(|id| s.panel.target_is_dormant(id))
        {
            let conv_id_re = detail.conversation_id.clone();
            let msg_id_re = m.message_id.clone();
            Some(
                theme::ghost_pill_label(
                    format!("msg_resend_{}", m.message_id),
                    Some(&icons::RESET),
                    "重发",
                    11.5,
                    false,
                    p.warning,
                    p.warning,
                    &p,
                )
                .on_press(move |st: &mut OabRuneState| {
                    st.send_action(UiAction::ResendMessage {
                        conv_id: conv_id_re.clone(),
                        msg_id: msg_id_re.clone(),
                    });
                }),
            )
        } else {
            None
        };

        if is_from_panel {
            // Outbound user/panel prompt: OpenCode right-aligned subtle elevated bubble
            let to_label = m
                .to_agent_id
                .as_deref()
                .map(|id| s.panel.friendly_agent_label(id))
                .unwrap_or_else(|| "全员广播".into());

            let mut bubble = col()
                .key(format!("msg_card_{}", m.message_id))
                .max_w(620.0)
                .px(14.0)
                .py(10.0)
                .gap(6.0)
                .radius(12.0)
                .fill(p.layer_02)
                .border(
                    1.0,
                    if is_inspected {
                        theme::with_alpha(p.accent, 0.55)
                    } else {
                        p.hairline
                    },
                );

            if let Some(rep_id) = &m.reply_to {
                let short_rep: String = rep_id.chars().take(10).collect();
                bubble = bubble.child(
                    row()
                        .center_y()
                        .gap(4.0)
                        .child(theme::ic(&icons::ENTER, 11.0, p.ink_dim))
                        .child(
                            text(format!("回复 #{short_rep} → {to_label}"))
                                .font(theme::ts_body(11.5))
                                .color(p.ink_dim),
                        ),
                );
            }
            bubble = bubble.child(md);

            let mut meta_row = row()
                .center_y()
                .gap(6.0)
                .flex_wrap()
                .child(
                    text(format!("{} · {}", to_label, format_wall_time(m.created_at)))
                        .font(theme::ts_body(11.0))
                        .color(p.ink_dim),
                )
                .child(theme::ack_stepper(stepper, s.panel.dark_mode))
                .child(copy_btn)
                .child(status_btn);
            if let Some(rb) = resend_btn {
                meta_row = meta_row.child(rb);
            }

            list = list.child(
                col()
                    .key(format!("msg_wrap_{}", m.message_id))
                    .w_full()
                    .items_end()
                    .gap(5.0)
                    .transition(theme::card_enter_transition())
                    .motion(motion::SETTLE)
                    .child(bubble)
                    .child(meta_row),
            );
        } else {
            // Inbound Agent message: OpenCode editorial flow directly on bg_base
            let sender_harness = s
                .panel
                .sessions
                .iter()
                .find(|sess| sess.agent_id.as_deref() == Some(m.from_agent_id.as_str()))
                .map(|sess| (sess.harness.as_str(), sess.project_name.as_str()))
                .unwrap_or(("agent", from_label.as_str()));

            let mut header = row()
                .w_full()
                .center_y()
                .gap(7.0)
                .flex_wrap()
                .child(theme::monogram_badge(
                    sender_harness.0,
                    sender_harness.1,
                    s.panel.dark_mode,
                    18.0,
                ))
                .child(text(&from_label).font(theme::ts_strong(13.0)).color(p.ink));

            if let Some(to_id) = &m.to_agent_id {
                if to_id != "oab-panel" {
                    let to_label = s.panel.friendly_agent_label(to_id);
                    header = header.child(
                        text(format!("→ {to_label}"))
                            .font(theme::ts_body(11.5))
                            .color(p.ink_dim),
                    );
                }
            }

            if let Some(rep_id) = &m.reply_to {
                let short_rep: String = rep_id.chars().take(10).collect();
                header = header.child(
                    row()
                        .center_y()
                        .gap(3.0)
                        .child(theme::ic(&icons::ENTER, 11.0, p.ink_dim))
                        .child(
                            text(format!("回复 #{short_rep}"))
                                .font(theme::ts_body(11.5))
                                .color(p.ink_dim),
                        ),
                );
            }
            header = header.child(el().grow(1.0)).child(
                text(format_wall_time(m.created_at))
                    .font(theme::ts_body(11.5))
                    .color(p.ink_dim),
            );

            let mut footer = row().w_full().center_y().gap(6.0).flex_wrap();
            if m.to_agent_id.as_deref() != Some("oab-panel") || stepper.is_resendable {
                footer = footer.child(theme::ack_stepper(stepper, s.panel.dark_mode));
            }
            footer = footer.child(copy_btn).child(status_btn);
            if let Some(rb) = resend_btn {
                footer = footer.child(rb);
            }

            if !blocked && panel_reply_target(m, stepper)
                .is_some_and(|target| !s.panel.target_is_dormant(target))
            {
                let msg_id_rep = m.message_id.clone();
                footer = footer.child(
                    theme::ghost_pill_label(
                        format!("msg_reply_{}", m.message_id),
                        Some(&icons::ENTER),
                        "回复提问",
                        11.5,
                        false,
                        p.accent,
                        p.accent,
                        &p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        st.panel.selected_reply_to = Some(msg_id_rep.clone());
                    }),
                );
            }

            let mut entry = col()
                .key(format!("msg_card_{}", m.message_id))
                .w_full()
                .gap(8.0)
                .transition(theme::card_enter_transition())
                .motion(motion::SETTLE)
                .child(header)
                .child(md)
                .child(footer);

            if is_inspected {
                entry = entry
                    .px(12.0)
                    .py(10.0)
                    .radius(10.0)
                    .fill(p.layer_01)
                    .border(1.0, theme::with_alpha(p.accent, 0.45));
            }

            list = list.child(entry);
        }
    }

    col()
        .key(format!("timeline_scroll_{}", detail.conversation_id))
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .items_center()
        .mount_whole()
        .scroll(ScrollSpec::stick_bottom())
        .child(list)
}
