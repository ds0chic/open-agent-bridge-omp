use crate::state::{
    PrimaryView, UiAction, WorkspaceTarget, dormant_state, pause_notice, session_exact_id,
    session_friendly_title, session_is_sendable, session_wake_target,
};
use crate::ui::app_state::{OabRuneState, Overlay};
use crate::ui::{composer, conversations, theme};
use rune::tok::motion;
use rune::{El, ScrollSpec, col, el, row, text};
use rune_kit::Spinner;
use rune_theme_opencode::icons;

pub fn view(s: &OabRuneState) -> El {
    let target_view = match &s.panel.workspace_target {
        None => view_home(s),
        Some(WorkspaceTarget::Broadcast) => view_broadcast(s),
        Some(WorkspaceTarget::Conversation { conversation_id }) => {
            view_observer(s, conversation_id)
        }
        Some(WorkspaceTarget::Session {
            exact_id,
            short_id,
            peer_id,
        }) => view_session_1to1(s, exact_id.clone(), short_id.clone(), peer_id.clone()),
    };
    col()
        .key("oab_chat_stage")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .clip_soft(0.0)
        .mount_whole()
        .child(target_view)
}

fn timeline_stage(pane_key: impl Into<String>, timeline: El, p: &theme::Palette) -> El {
    col()
        .key("oab_timeline_stage")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .clip_soft(0.0)
        .child(
            col()
                .key(pane_key.into())
                .w_full()
                .grow(1.0)
                .min_h(0.0)
                .fill(p.bg_base)
                .transition(theme::content_swap_transition())
                .child(timeline),
        )
}

fn inspector_toggle_button(s: &OabRuneState, p: &theme::Palette) -> El {
    theme::ghost_pill_label(
        "workspace_inspector_toggle",
        Some(if s.panel.inspector_open {
            &icons::LAYOUT_RIGHT_FULL
        } else {
            &icons::LAYOUT_RIGHT_PARTIAL
        }),
        "",
        14.0,
        s.panel.inspector_open,
        if s.panel.inspector_open { p.ink } else { p.ink_muted },
        if s.panel.inspector_open { p.ink } else { p.ink_muted },
        p,
    )
    .help("会话详情与回执 (Ctrl/Cmd+I)")
    .on_press(|st: &mut OabRuneState| {
        st.panel.inspector_open = !st.panel.inspector_open;
    })
}

fn archive_toggle_button(s: &OabRuneState, conv_id: &str, p: &theme::Palette) -> El {
    let is_archived = s.panel.selected_conversation_is_archived() == Some(true);
    let cid = conv_id.to_string();
    theme::ghost_pill_label(
        "workspace_archive_toggle",
        Some(if is_archived { &icons::RESET } else { &icons::ARCHIVE }),
        if is_archived { "恢复对话" } else { "归档" },
        11.5,
        false,
        p.ink_muted,
        p.ink_muted,
        p,
    )
    .on_press(move |st: &mut OabRuneState| {
        if is_archived {
            st.send_action(UiAction::ReviveConversation(cid.clone()));
        } else {
            st.send_action(UiAction::SuppressConversation(cid.clone()));
        }
    })
}

/// Pause and resume, next to archive and restore. Absent while the pause state is
/// unknown: a new conversation is not on the Hub yet, and an older Hub reports none.
fn pause_toggle_button(s: &OabRuneState, conv_id: &str, p: &theme::Palette) -> Option<El> {
    if !s.panel.knows_pause_state(conv_id) {
        return None;
    }
    if s.panel.is_pausing(conv_id) {
        return Some(
            row()
                .key("workspace_pause_toggle")
                .center_y()
                .gap(5.0)
                .px(8.0)
                .py(4.0)
                .child(Spinner::new().size(11.5).color(p.accent).build(s.kit()))
                .child(text("处理中...").font(theme::ts_body(11.5)).color(p.ink_muted)),
        );
    }
    let paused = s.panel.pause_of(conv_id).is_some();
    let color = if paused { p.warning } else { p.ink_muted };
    let cid = conv_id.to_string();
    Some(
        theme::ghost_pill_label(
            "workspace_pause_toggle",
            Some(if paused { &icons::OUTLINE_VIDEO } else { &theme::PAUSE }),
            if paused { "取消暂停" } else { "暂停" },
            11.5,
            false,
            color,
            color,
            p,
        )
        .help(if paused {
            "恢复此对话的消息收发，自动往返轮数重新计数"
        } else {
            "暂停此对话的消息收发，直到取消暂停"
        })
        .on_press(move |st: &mut OabRuneState| {
            if let Some(act) = st.panel.begin_pause_change(&cid, !paused) {
                st.send_action(act);
            }
        }),
    )
}

fn pause_banner(s: &OabRuneState, conv_id: Option<&str>, p: &theme::Palette) -> Option<El> {
    let control = s.panel.pause_of(conv_id?)?;
    Some(
        col().key("workspace_pause_banner").w_full().items_center().px(24.0).pt(10.0).child(
            row()
                .w_full()
                .max_w(780.0)
                .center_y()
                .gap(8.0)
                .px(10.0)
                .py(6.0)
                .radius(8.0)
                .fill(p.warning_bg)
                .border(1.0, theme::with_alpha(p.warning, 0.25))
                .transition(theme::fold_transition())
                .child(theme::ic(&theme::PAUSE, 13.0, p.warning))
                .child(
                    text(pause_notice(control))
                        .grow(1.0)
                        .font(theme::ts_body(12.0))
                        .color(p.warning)
                        .wrap(),
                ),
        ),
    )
}

const PAUSED_PLACEHOLDER: &str = "对话已暂停，请先点击上方「取消暂停」...";

fn view_home(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let all = s.panel.all_sessions();
    let online_n = all.iter().filter(|sess| session_is_sendable(sess)).count();
    let recoverable_n = all
        .iter()
        .filter(|sess| sess.healable && dormant_state(sess).is_none())
        .count();
    let pending_n = s
        .panel
        .status
        .as_ref()
        .map(|st| st.counts.pending_replies)
        .unwrap_or(0);

    let hdr = row()
        .key("workspace_hdr")
        .w_full()
        .h(46.0)
        .px(16.0)
        .center_y()
        .gap(8.0)
        .instant_changes()
        .child(text("工作台总览").font(theme::ts_medium(13.0)).color(p.ink_muted))
        .child(el().grow(1.0))
        .child(
            theme::ghost_pill_label(
                "home_quick_switch",
                Some(&icons::MAGNIFYING_GLASS),
                "快速跳转 ⌘K",
                12.0,
                false,
                p.ink_muted,
                p.ink_muted,
                &p,
            )
            .on_press(|st: &mut OabRuneState| st.open_quick_switcher()),
        );

    let summary_text = format!(
        "当前共发现 {} 个 Agent 会话 · 在线 {} · 可恢复 {} · 待回复 {}",
        all.len(),
        online_n,
        recoverable_n,
        pending_n
    );

    let mut quick_actions = row()
        .w_full()
        .gap(8.0)
        .flex_wrap()
        .child(
            theme::primary_button(
                "home_goto_palette",
                Some(&icons::MAGNIFYING_GLASS),
                "快速切换会话 (⌘K)",
                true,
                p.accent,
            )
            .on_press(|st: &mut OabRuneState| st.open_quick_switcher()),
        )
        .child(
            theme::subtle_button(
                "home_goto_matrix",
                Some(&icons::STATUS),
                "进程矩阵",
                true,
                &p,
            )
            .on_press(|st: &mut OabRuneState| st.switch_primary_view(PrimaryView::Matrix)),
        )
        .child(
            theme::subtle_button(
                "home_goto_broadcast",
                Some(&icons::SHARE),
                "群发广播",
                true,
                &p,
            )
            .on_press(|st: &mut OabRuneState| st.select_broadcast()),
        )
        .child(
            theme::subtle_button(
                "home_goto_connectors",
                Some(&icons::MCP),
                "接入中心",
                true,
                &p,
            )
            .on_press(|st: &mut OabRuneState| st.switch_primary_view(PrimaryView::Connectors)),
        );

    if recoverable_n > 0 && s.panel.supports("heal") {
        quick_actions = quick_actions.child(
            theme::subtle_button(
                "home_heal_all",
                Some(&icons::RESET),
                &format!("一键恢复 ({recoverable_n})"),
                true,
                &p,
            )
            .on_press(|st: &mut OabRuneState| {
                st.send_action(UiAction::HealAll {
                    identity: st.panel.identity.clone(),
                });
            }),
        );
    }

    let mut cards_col = col().w_full().gap(6.0);
    let mut ranked: Vec<_> = all.into_iter().collect();
    ranked.sort_by_key(|sess| {
        if session_is_sendable(sess) {
            0
        } else if sess.healable {
            1
        } else {
            2
        }
    });
    let top_sessions: Vec<_> = ranked.into_iter().take(6).collect();
    if top_sessions.is_empty() {
        cards_col = cards_col.child(
            col()
                .w_full()
                .padding(16.0)
                .radius(10.0)
                .fill(p.layer_01)
                .border(1.0, p.hairline)
                .gap(6.0)
                .child(
                    text("当前未发现活跃 Agent 会话")
                        .font(theme::ts_medium(13.5))
                        .color(p.ink),
                )
                .child(
                    text("可前往「接入中心」安装 CLI/IDE 桥接扩展，或点击右上角刷新。")
                        .font(theme::ts_body(12.5))
                        .color(p.ink_muted),
                ),
        );
    } else {
        for sess in &top_sessions {
            let eid = session_exact_id(sess);
            let sid = sess.short_id.clone();
            let pid = sess.peer_id.clone();
            let title = session_friendly_title(sess);
            cards_col = cards_col.child(
                row()
                    .key(format!("home_card_{}", sess.short_id))
                    .w_full()
                    .center_y()
                    .gap(10.0)
                    .px(12.0)
                    .py(10.0)
                    .radius(10.0)
                    .fill(p.layer_01)
                    .border(1.0, p.hairline)
                    .hover(p.layer_02)
                    .press_scale(0.985)
                    .motion(motion::SNAP)
                    .focusable(true)
                    .on_press(move |st: &mut OabRuneState| {
                        st.select_session(eid.clone(), sid.clone(), pid.clone());
                    })
                    .child(theme::monogram_badge(
                        &sess.harness,
                        &sess.project_name,
                        s.panel.dark_mode,
                        22.0,
                    ))
                    .child(
                        col()
                            .grow(1.0)
                            .min_w(0.0)
                            .gap(2.0)
                            .child(
                                text(&title)
                                    .truncate()
                                    .help_when_truncated(title.clone())
                                    .font(theme::ts_medium(13.0))
                                    .color(p.ink),
                            )
                            .child({
                                let sub = format!(
                                    "{} · {} · #{}",
                                    sess.project_name, sess.harness_display, sess.short_id
                                );
                                text(&sub)
                                    .truncate()
                                    .help_when_truncated(sub.clone())
                                    .font(theme::ts_body(11.5))
                                    .color(p.ink_dim)
                            }),
                    )
                    .child(theme::device_tag(
                        sess.peer_id.as_deref(),
                        sess.peer_display_name.as_deref(),
                        s.panel.dark_mode,
                    ))
                    .child(theme::status_pill(sess, s.panel.dark_mode)),
            );
        }
    }

    let body = col()
        .w_full()
        .max_w(720.0)
        .px(24.0)
        .py(32.0)
        .gap(20.0)
        .child(
            col()
                .w_full()
                .gap(6.0)
                .child(
                    row()
                        .center_y()
                        .gap(10.0)
                        .child(el().size(10.0, 10.0).radius(5.0).fill(p.brand).a11y_hidden())
                        .child(
                            text("Open Agent Bridge")
                                .font(theme::ts_strong(22.0))
                                .color(p.ink),
                        ),
                )
                .child(
                    text(summary_text)
                        .font(theme::ts_body(13.5))
                        .color(p.ink_muted)
                        .wrap(),
                ),
        )
        .child(quick_actions)
        .child(
            col()
                .w_full()
                .gap(8.0)
                .child(
                    text("活跃与可恢复会话")
                        .font(theme::ts_medium(12.5))
                        .color(p.ink_muted),
                )
                .child(cards_col),
        );

    col()
        .key("workspace_empty")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(p.bg_base)
        .transition(theme::content_swap_transition())
        .child(hdr)
        .child(theme::hairline_h(&p))
        .child(
            col()
                .w_full()
                .grow(1.0)
                .min_h(0.0)
                .items_center()
                .mount_whole()
                .scroll(ScrollSpec::default())
                .child(body),
        )
}

fn view_broadcast(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let live_count = s
        .panel
        .sessions
        .iter()
        .filter(|sess| {
            session_is_sendable(sess)
                && sess
                    .agent_id
                    .as_deref()
                    .is_some_and(|aid| aid != "oab-panel")
        })
        .count();
    let can_send = live_count > 0 && !s.panel.sending_in_flight && !s.panel.in_maintenance();

    let hdr = row()
        .key("workspace_hdr")
        .w_full()
        .h(46.0)
        .px(16.0)
        .center_y()
        .gap(8.0)
        .instant_changes()
        .child(theme::ic(&icons::SHARE, 15.0, p.ink))
        .child(text("群发广播").font(theme::ts_strong(14.0)).color(p.ink))
        .child(
            row()
                .px(7.0)
                .py(2.0)
                .radius(6.0)
                .fill(p.success_bg)
                .child(
                    text(format!("{live_count} 个在线本机 Agent"))
                        .font(theme::ts_medium(11.5))
                        .color(p.success),
                ),
        )
        .child(el().grow(1.0));

    let mut history_list = col()
        .w_full()
        .max_w(780.0)
        .px(24.0)
        .py(18.0)
        .gap(10.0)
        .child(
            row()
                .w_full()
                .center_y()
                .gap(8.0)
                .px(12.0)
                .py(8.0)
                .radius(8.0)
                .fill(p.layer_01)
                .border(1.0, p.hairline)
                .child(theme::ic(&icons::INFO, 13.5, p.info))
                .child(
                    text("每次广播会为每个在线本机 Agent 创建独立的 1:1 对话流，回复将直接回到对应会话。")
                        .grow(1.0)
                        .font(theme::ts_body(12.0))
                        .color(p.ink_muted)
                        .wrap(),
                ),
        );

    if s.panel.broadcast_history.is_empty() {
        history_list = history_list.child(
            el().w_full().py(32.0).center().child(
                text("尚未发起群发，在下方输入指令即可同步下发至所有在线 Agent。")
                    .font(theme::ts_body(13.0))
                    .color(p.ink_dim),
            ),
        );
    } else {
        for item in &s.panel.broadcast_history {
            history_list = history_list.child(
                col()
                    .w_full()
                    .px(14.0)
                    .py(10.0)
                    .gap(5.0)
                    .radius(10.0)
                    .fill(p.layer_01)
                    .border(1.0, p.hairline)
                    .child(
                        row()
                            .w_full()
                            .center_y()
                            .gap(8.0)
                            .child(
                                text(&item.timestamp_str)
                                    .font(theme::ts_mono(11.5))
                                    .color(p.ink_dim),
                            )
                            .child(el().grow(1.0))
                            .child(
                                text(format!("成功 {}", item.sent_count))
                                    .font(theme::ts_medium(11.5))
                                    .color(p.success),
                            )
                            .child(
                                text(format!("失败 {}", item.failed_count))
                                    .font(theme::ts_medium(11.5))
                                    .color(if item.failed_count > 0 {
                                        p.danger
                                    } else {
                                        p.ink_dim
                                    }),
                            ),
                    )
                    .child(
                        text(&item.message_preview)
                            .font(theme::ts_body(13.0))
                            .color(p.ink)
                            .wrap(),
                    ),
            );
        }
    }

    let comp = composer::view_composer_card(
        s,
        composer::ComposerConfig {
            placeholder: "输入要群发给所有在线本机 Agent 的广播消息...",
            can_send,
            is_reply_mode: false,
            show_auto_heal: false,
            callout: None,
            left_note: Some(format!("目标: {live_count} 个在线 Agent")),
        },
        composer::submit_broadcast,
    );

    let bcast_scroll = col()
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .items_center()
        .mount_whole()
        .scroll(ScrollSpec::stick_bottom())
        .child(history_list);

    col()
        .key("workspace_active_pane")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(p.bg_base)
        .transition(theme::content_swap_transition())
        .child(hdr)
        .child(theme::hairline_h(&p))
        .child(timeline_stage("tl_pane_broadcast", bcast_scroll, &p))
        .child(comp)
}

fn view_observer(s: &OabRuneState, conv_id: &str) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let detail_opt = s
        .panel
        .selected_conv_detail
        .as_ref()
        .filter(|d| d.conversation_id == conv_id);
    let (participants, includes_panel) = composer::timeline_participants(detail_opt.map(|v| &**v));

    let short_cid: String = conv_id.chars().take(12).collect();
    let mut hdr = row()
        .key("workspace_hdr")
        .w_full()
        .h(46.0)
        .px(16.0)
        .center_y()
        .gap(8.0)
        .instant_changes()
        .child(theme::ic(&icons::COMMENT, 15.0, p.ink))
        .child(
            text(format!("对话观察 · #{short_cid}"))
                .font(theme::ts_strong(13.5))
                .color(p.ink),
        );
    for pt in participants.iter().take(3) {
        hdr = hdr.child(
            row()
                .px(7.0)
                .py(2.0)
                .radius(5.0)
                .fill(p.layer_02)
                .child(
                    text(s.panel.friendly_agent_label(pt))
                        .font(theme::ts_body(11.5))
                        .color(p.ink_muted),
                ),
        );
    }
    hdr = hdr
        .child(el().grow(1.0))
        .children(pause_toggle_button(s, conv_id, &p))
        .child(archive_toggle_button(s, conv_id, &p))
        .child(inspector_toggle_button(s, &p));

    let timeline = conversations::view_timeline(
        s,
        detail_opt.map(|v| &**v),
        "正在加载对话详情",
        "正在从 Hub 拉取此对话的完整消息记录与送达回执...",
    );

    let reply_target = s
        .panel
        .selected_reply_to
        .as_deref()
        .and_then(|id| detail_opt?.panel_reply_target(id))
        .map(str::to_owned);
    let single_1to1_partner = if participants.len() == 1 && includes_panel {
        Some(participants[0].clone())
    } else {
        None
    };
    let can_compose = reply_target.is_some() || single_1to1_partner.is_some();

    let mut root = col()
        .key("workspace_active_pane")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(p.bg_base)
        .transition(theme::content_swap_transition())
        .child(hdr)
        .child(theme::hairline_h(&p))
        .children(pause_banner(s, Some(conv_id), &p))
        .child(timeline_stage(format!("tl_pane_conv_{conv_id}"), timeline, &p));

    if can_compose {
        let target_label = reply_target
            .as_deref()
            .or(single_1to1_partner.as_deref())
            .map(|id| s.panel.friendly_agent_label(id))
            .unwrap_or_default();
        let target_dormant = reply_target
            .as_deref()
            .or(single_1to1_partner.as_deref())
            .is_some_and(|id| s.panel.target_is_dormant(id));
        let blocked = s.panel.conversation_blocks_send(Some(conv_id));
        let can_send = !target_dormant && !blocked && !s.panel.sending_in_flight && !s.panel.in_maintenance();
        let cid_owned = conv_id.to_owned();
        let is_reply = s.panel.selected_reply_to.is_some();

        let comp = composer::view_composer_card(
            s,
            composer::ComposerConfig {
                placeholder: if blocked {
                    PAUSED_PLACEHOLDER
                } else if is_reply {
                    "输入回复内容..."
                } else {
                    "向该对话继续发送消息..."
                },
                can_send,
                is_reply_mode: is_reply,
                show_auto_heal: false,
                callout: None,
                left_note: Some(format!(
                    "发送至 {target_label}{}",
                    if target_dormant {
                        " (已休眠)"
                    } else if blocked {
                        " (对话已暂停)"
                    } else {
                        ""
                    }
                )),
            },
            move |st| composer::submit_observer(st, &cid_owned),
        );
        root = root.child(comp);
    } else {
        root = root.child(
            row()
                .w_full()
                .center()
                .py(10.0)
                .px(24.0)
                .child(
                    text(if s.panel.conversation_blocks_send(Some(conv_id)) {
                        "只读观察模式：对话已暂停，取消暂停后才能回复向您发起的提问。"
                    } else {
                        "只读观察模式：点击向您发起的提问消息上的「回复提问」，即可直接回复。"
                    })
                        .font(theme::ts_body(12.0))
                        .color(p.ink_dim),
                ),
        );
    }

    root
}

fn view_session_1to1(
    s: &OabRuneState,
    exact_id: Option<String>,
    short_id: String,
    peer_id: Option<String>,
) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let resolved_opt = s.panel.resolve_selected_session();
    let title = resolved_opt
        .as_ref()
        .map(session_friendly_title)
        .unwrap_or_else(|| format!("会话 #{short_id}"));
    let project_name = resolved_opt
        .as_ref()
        .map(|sess| sess.project_name.clone())
        .unwrap_or_else(|| "session".to_string());
    let harness_id = resolved_opt
        .as_ref()
        .map(|sess| sess.harness.clone())
        .unwrap_or_else(|| "agent".to_string());
    let is_remote = peer_id.is_some();
    let is_live = resolved_opt.as_ref().is_some_and(session_is_sendable);
    let dormant = resolved_opt.as_ref().and_then(dormant_state).is_some();
    let can_heal = s.panel.supports("heal");
    let healable_local = !is_remote
        && !dormant
        && resolved_opt.as_ref().is_some_and(|sess| sess.healable);

    // OpenCode Breadcrumb Header (46px)
    let mut hdr = row()
        .key("workspace_hdr")
        .w_full()
        .h(46.0)
        .px(16.0)
        .center_y()
        .gap(8.0)
        .instant_changes()
        .child(theme::monogram_badge(
            &harness_id,
            &project_name,
            s.panel.dark_mode,
            20.0,
        ))
        .child(
            text(&project_name)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(project_name.clone())
                .font(theme::ts_body(13.0))
                .color(p.ink_muted),
        )
        .child(text("/").font(theme::ts_body(13.0)).color(p.ink_dim))
        .child(
            text(&title)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(title.clone())
                .font(theme::ts_strong(13.5))
                .color(p.ink),
        );

    if let Some(sess) = &resolved_opt {
        hdr = hdr.child(theme::status_pill(sess, s.panel.dark_mode));
        if sess.peer_id.is_some() {
            hdr = hdr.child(theme::device_tag(
                sess.peer_id.as_deref(),
                sess.peer_display_name.as_deref(),
                s.panel.dark_mode,
            ));
        }
    }
    hdr = hdr.child(el().grow(1.0));

    // Thread switcher & New thread
    if let Some(eid) = &exact_id {
        let threads = s.panel.threads_for_agent(eid);
        let thread_label = format_thread_combo_label(s.panel.selected_conv_id.as_deref(), &threads);
        hdr = hdr
            .child(
                theme::ghost_pill_label(
                    "sess_thread_switcher_btn",
                    Some(&icons::CHEVRON_GRABBER_VERTICAL),
                    &thread_label,
                    11.5,
                    s.open_overlay == Some(Overlay::ThreadSwitcher),
                    p.ink_muted,
                    p.ink_muted,
                    &p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.toggle_overlay(Overlay::ThreadSwitcher);
                }),
            )
            .child(
                theme::ghost_pill_label(
                    "sess_new_thread_btn",
                    Some(&icons::NEW_SESSION),
                    "",
                    14.0,
                    false,
                    p.ink_muted,
                    p.ink_muted,
                    &p,
                )
                .help("开启全新 1:1 对话")
                .on_press(|st: &mut OabRuneState| {
                    st.sync_edits_to_panel();
                    st.panel.start_new_1to1_conversation();
                    st.sync_composer_draft();
                }),
            );
    }

    if let Some(cid) = &s.panel.selected_conv_id {
        hdr = hdr
            .children(pause_toggle_button(s, cid, &p))
            .child(archive_toggle_button(s, cid, &p));
    }

    if !is_remote {
        if let Some(sess) = &resolved_opt {
            if let Some(target) = session_wake_target(sess, &s.panel.backend_url) {
                let waking = s.panel.is_waking(target);
                let target_owned = target.to_string();
                let btn_el = if waking {
                    row()
                        .key("sess_hdr_wake_btn")
                        .center_y()
                        .gap(6.0)
                        .px(10.0)
                        .py(5.0)
                        .radius(7.0)
                        .fill(p.layer_01)
                        .border(1.0, p.hairline_strong)
                        .child(Spinner::new().size(13.0).color(p.accent).build(s.kit()))
                        .child(text("唤醒中...").font(theme::ts_body(12.0)).color(p.ink_muted))
                } else {
                    theme::subtle_button(
                        "sess_hdr_wake_btn",
                        Some(&icons::MCP),
                        "唤醒",
                        true,
                        &p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        if let Some(act) = st.panel.begin_wake(&target_owned) {
                            st.send_action(act);
                        }
                    })
                };
                hdr = hdr.child(btn_el);
            } else if healable_local && can_heal {
                if let Some(eid_heal) = &exact_id {
                    let eid_h = eid_heal.clone();
                    hdr = hdr.child(
                        theme::subtle_button(
                            "sess_hdr_heal_btn",
                            Some(&icons::RESET),
                            "恢复连接",
                            true,
                            &p,
                        )
                        .on_press(move |st: &mut OabRuneState| {
                            st.send_action(UiAction::HealOne {
                                target: eid_h.clone(),
                                identity: st.panel.identity.clone(),
                            });
                        }),
                    );
                }
            }
        }
    }

    hdr = hdr.child(inspector_toggle_button(s, &p));

    let detail = s.panel.selected_conv_detail.as_deref().filter(|d| {
        s.panel
            .selected_conv_id
            .as_deref()
            .is_none_or(|cid| d.conversation_id == cid)
    });

    let timeline = conversations::view_timeline(
        s,
        detail,
        &format!("与「{title}」开始新对话"),
        "消息将持久化保存至本机 Hub，并实时追踪送达与阅读回执。",
    );

    let reply_status = s
        .panel
        .selected_reply_to
        .as_deref()
        .map(|id| s.panel.selected_conv_detail.as_ref()?.panel_reply_target(id));
    let reply_is_dormant = reply_status
        .flatten()
        .is_some_and(|id| s.panel.target_is_dormant(id));
    let reply_is_unavailable = reply_status == Some(None);

    let blocked = s.panel.conversation_blocks_send(s.panel.selected_conv_id.as_deref());
    let can_send = !s.panel.sending_in_flight
        && !s.panel.in_maintenance()
        && !blocked
        && !reply_is_dormant
        && !reply_is_unavailable
        && exact_id.is_some()
        && (is_live || (can_heal && healable_local && s.panel.auto_heal_on_send));

    let is_reply_mode = s.panel.selected_reply_to.is_some();
    let placeholder = if blocked {
        PAUSED_PLACEHOLDER
    } else if reply_is_dormant {
        "提问来源 Agent 当前处于休眠状态，请先唤醒..."
    } else if reply_is_unavailable {
        "原提问消息状态已失效，请取消回复后继续..."
    } else if is_reply_mode {
        "输入针对该提问的回复..."
    } else if is_live {
        "向该 Agent 发送指令或提问..."
    } else if dormant {
        "目标当前处于休眠/深睡状态，请先点击上方唤醒..."
    } else if healable_local && can_heal && s.panel.auto_heal_on_send {
        "通道已断开，发送时将尝试自动原位恢复..."
    } else {
        "当前会话不可发送（未桥接或离线）"
    };

    let callout = composer::dormant_or_heal_callout(s, exact_id.as_deref(), is_remote, &p);
    let comp = composer::view_composer_card(
        s,
        composer::ComposerConfig {
            placeholder,
            can_send,
            is_reply_mode,
            show_auto_heal: !is_remote && can_heal,
            callout,
            left_note: None,
        },
        composer::submit_session_1to1,
    );

    let tl_key = format!(
        "tl_pane_sess_{short_id}_{}",
        s.panel.selected_conv_id.as_deref().unwrap_or("new")
    );
    col()
        .key("workspace_active_pane")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(p.bg_base)
        .transition(theme::content_swap_transition())
        .child(hdr)
        .child(theme::hairline_h(&p))
        .children(pause_banner(s, s.panel.selected_conv_id.as_deref(), &p))
        .child(timeline_stage(tl_key, timeline, &p))
        .child(comp)
}

fn format_thread_combo_label(
    selected_conv_id: Option<&str>,
    threads: &[oab_protocol::compat::ChannelConversationListEntry],
) -> String {
    match selected_conv_id {
        Some(cid) => {
            let short: String = cid.chars().take(8).collect();
            let archived = threads
                .iter()
                .find(|t| t.conversation_id == cid)
                .is_some_and(|t| t.suppressed.unwrap_or(false));
            if archived {
                format!("对话 #{short} (归档)")
            } else {
                format!("对话 #{short}")
            }
        }
        None => "新对话".to_string(),
    }
}
