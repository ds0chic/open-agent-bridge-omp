use crate::state::{
    PAGE_SIZE, PrimaryView, SessionQuickFilter, WorkspaceTarget, dormant_state,
    filter_workspace_tree_sessions, group_sessions_by_device, is_live_bridge_state,
    pause_mark, session_exact_id, session_friendly_title, session_is_sendable, session_wake_target,
};
use crate::ui::app_state::{OabRuneState, Overlay};
use crate::ui::theme;
use oab_protocol::api::{DiscoveredSession, PeerBridgeState};
use rune::tok::motion;
use rune::{Color, El, ScrollSpec, col, el, row, text};
use rune_kit::{Kit, Loader, Spinner, TextInput};
use rune_theme_opencode::icons;
use std::f32::consts::FRAC_PI_2;

pub fn view(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();

    let total_sessions = s.panel.all_sessions().len();
    let installed_harnesses = s.panel.harnesses.iter().filter(|h| h.installed).count();
    let total_harnesses = s.panel.harnesses.len();
    let sendable_count = s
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

    // 1. Primary Navigation Items (header controls now live in oab_titlebar)
    let nav_matrix = nav_item(
        "nav_matrix",
        &icons::STATUS,
        "进程矩阵",
        total_sessions.to_string(),
        s.panel.primary_view == PrimaryView::Matrix,
        &p,
        kit,
    )
    .on_press(|st: &mut OabRuneState| {
        st.switch_primary_view(PrimaryView::Matrix);
        st.close_overlay();
    });

    let nav_connectors = nav_item(
        "nav_connectors",
        &icons::MCP,
        "接入中心",
        format!("{installed_harnesses}/{total_harnesses}"),
        s.panel.primary_view == PrimaryView::Connectors,
        &p,
        kit,
    )
    .on_press(|st: &mut OabRuneState| {
        st.switch_primary_view(PrimaryView::Connectors);
        st.close_overlay();
    });

    let is_broadcast = s.panel.primary_view == PrimaryView::Workspace
        && matches!(s.panel.workspace_target, Some(WorkspaceTarget::Broadcast));
    let nav_broadcast = nav_item(
        "nav_broadcast",
        &icons::SHARE,
        "群发广播",
        format!("{sendable_count}"),
        is_broadcast,
        &p,
        kit,
    )
    .on_press(|st: &mut OabRuneState| {
        st.select_broadcast();
        st.close_overlay();
    });

    let nav_group = col()
        .w_full()
        .px(8.0)
        .pt(4.0)
        .gap(2.0)
        .child(nav_matrix)
        .child(nav_connectors)
        .child(nav_broadcast);

    // 3. Inline Search + Filter Chips
    let search_input = el().key("oab_search_input").grow(1.0).min_w(0.0).child(
        TextInput::new(&s.search_edit)
            .width(None)
            .placeholder("筛选会话、项目或设备...")
            .on_edit(|st: &mut OabRuneState| &mut st.search_edit)
            .build(kit),
    );
    let mut search_row = row()
        .key("sidebar_search_row")
        .w_full()
        .center_y()
        .gap(4.0)
        .instant_changes()
        .child(search_input);
    if !s.search_edit.text.is_empty() {
        search_row = search_row.child(
            theme::ghost_pill_label(
                "sidebar_clear_search",
                Some(&icons::CLOSE),
                "",
                12.0,
                false,
                p.ink_dim,
                p.ink_dim,
                &p,
            )
            .on_press(|st: &mut OabRuneState| st.clear_search()),
        );
    }

    let mut chips = row().w_full().gap(3.0).flex_wrap();
    for filter in [
        SessionQuickFilter::All,
        SessionQuickFilter::LiveOnly,
        SessionQuickFilter::Sleeping,
        SessionQuickFilter::DeepSleep,
        SessionQuickFilter::PendingReply,
        SessionQuickFilter::Recoverable,
    ] {
        let active = s.panel.tree_filter_chip == filter;
        let chip = row()
            .key(format!("tree_chip_{}", filter.label()))
            .center_y()
            .px(7.0)
            .py(3.5)
            .radius(6.0)
            .hover(if active { Color::TRANSPARENT } else { p.hover_fill })
            .press_scale(0.96)
            .motion(motion::SNAP)
            .focusable(true)
            .label(filter.label())
            .on_press(move |st: &mut OabRuneState| {
                st.panel.tree_filter_chip = filter;
            })
            .child(theme::matched_pill_slot(
                "tree_chip_pill",
                active,
                6.0,
                p.layer_02,
            ))
            .child(
                text(filter.label())
                    .font(if active {
                        theme::ts_strong(11.0)
                    } else {
                        theme::ts_body(11.0)
                    })
                    .color(if active { p.ink } else { p.ink_dim })
                    .motion(motion::SNAP)
                    .a11y_hidden(),
            );
        chips = chips.child(chip);
    }

    let filter_box = col()
        .w_full()
        .px(10.0)
        .pt(8.0)
        .pb(6.0)
        .gap(6.0)
        .child(search_row)
        .child(chips);

    // 4. Scrollable Session & History Tree
    let all_list = s.panel.all_sessions();
    let pending_agents = s.panel.pending_agent_ids();
    let filtered_refs = filter_workspace_tree_sessions(
        &all_list,
        &s.panel.search_query,
        s.panel.tree_filter_chip,
        &pending_agents,
    );
    let filtered_owned: Vec<DiscoveredSession> = filtered_refs.into_iter().cloned().collect();
    let devices = group_sessions_by_device(&s.panel.local_hostname, &filtered_owned);

    let mut tree = col().w_full().px(8.0).py(4.0).gap(4.0).motion(theme::ROW_GLIDE);
    if devices.is_empty() {
        tree = tree.child(
            el().w_full()
                .px(8.0)
                .py(12.0)
                .child(
                    text("当前筛选下无匹配会话")
                        .font(theme::ts_body(12.0))
                        .color(p.ink_dim),
                ),
        );
    } else {
        for dev in devices {
            let dev_key = dev
                .peer_id
                .clone()
                .unwrap_or_else(|| "local".to_string());
            let dev_collapsed = s.collapsed_devices.contains(&dev_key);
            let live_n: usize = dev
                .projects
                .iter()
                .flat_map(|pr| pr.sessions.iter())
                .filter(|sess| is_live_bridge_state(&sess.bridge_state))
                .count();
            let total_n: usize = dev.projects.iter().map(|pr| pr.sessions.len()).sum();

            let dev_title = if dev.is_local {
                format!("{} (本机)", s.panel.local_display_hostname())
            } else {
                dev.display_name.clone()
            };
            let dev_key_toggle = dev_key.clone();
            let dev_hdr = row()
                .key(format!("dev_hdr_{dev_key}"))
                .w_full()
                .center_y()
                .gap(5.0)
                .px(6.0)
                .py(4.0)
                .radius(6.0)
                .hover(p.hover_fill)
                .motion(motion::SNAPPY)
                .focusable(true)
                .on_press(move |st: &mut OabRuneState| {
                    st.toggle_device_collapse(dev_key_toggle.clone());
                })
                .child(
                    theme::ic(&icons::CHEVRON_RIGHT, 11.0, p.ink_dim)
                        .rotate(if dev_collapsed { 0.0 } else { FRAC_PI_2 })
                        .motion(motion::SNAP),
                )
                .child(
                    text(&dev_title)
                        .grow(1.0)
                        .min_w(0.0)
                        .truncate()
                        .help_when_truncated(dev_title.clone())
                        .font(theme::ts_medium(11.5))
                        .color(p.ink_muted),
                )
                .child(theme::rolling_count(
                    format!("dev_cnt_{dev_key}"),
                    format!("{live_n}/{total_n}"),
                    theme::ts_mono(10.5),
                    p.ink_dim,
                    kit,
                ));
            tree = tree.child(dev_hdr);

            if !dev_collapsed {
                let mut dev_body = col()
                    .key(format!("dev_body_{dev_key}"))
                    .w_full()
                    .gap(2.0)
                    .transition(theme::fold_transition());
                for proj in dev.projects {
                    let proj_key = format!("{dev_key}::{}", proj.project_name);
                    let proj_collapsed = s.collapsed_projects.contains(&proj_key);
                    let proj_key_toggle = proj_key.clone();
                    let proj_hdr = row()
                        .key(format!("proj_hdr_{proj_key}"))
                        .w_full()
                        .center_y()
                        .gap(4.0)
                        .pl(14.0)
                        .pr(6.0)
                        .py(3.0)
                        .radius(5.0)
                        .hover(p.hover_fill)
                        .motion(motion::SNAP)
                        .focusable(true)
                        .on_press(move |st: &mut OabRuneState| {
                            st.toggle_project_collapse(proj_key_toggle.clone());
                        })
                        .child(
                            theme::ic(&icons::CHEVRON_RIGHT, 10.0, p.ink_dim)
                                .rotate(if proj_collapsed { 0.0 } else { FRAC_PI_2 })
                                .motion(motion::SNAP),
                        )
                        .child(theme::ic(&icons::FOLDER, 11.5, p.ink_dim))
                        .child(
                            text(&proj.project_name)
                                .grow(1.0)
                                .min_w(0.0)
                                .truncate()
                                .help_when_truncated(proj.project_name.clone())
                                .font(theme::ts_body(11.0))
                                .color(p.ink_dim),
                        )
                        .child(theme::rolling_count(
                            format!("proj_cnt_{proj_key}"),
                            format!("{}", proj.sessions.len()),
                            theme::ts_mono(10.0),
                            p.ink_dim,
                            kit,
                        ));
                    dev_body = dev_body.child(proj_hdr);
                    if !proj_collapsed {
                        let mut proj_body = col()
                            .key(format!("proj_body_{proj_key}"))
                            .w_full()
                            .gap(2.0)
                            .transition(theme::fold_transition());
                        for sess in proj.sessions {
                            proj_body = proj_body.child(session_leaf_row(s, sess, &p));
                        }
                        dev_body = dev_body.child(proj_body);
                    }
                }
                tree = tree.child(dev_body);
            }
        }
    }

    // Collapsible History / Conversations section
    let hist_hdr = row()
        .key("sidebar_history_toggle")
        .w_full()
        .center_y()
        .gap(5.0)
        .px(6.0)
        .py(5.0)
        .radius(6.0)
        .hover(p.hover_fill)
        .motion(motion::SNAP)
        .focusable(true)
        .on_press(|st: &mut OabRuneState| {
            st.history_open = !st.history_open;
        })
        .child(
            theme::ic(&icons::CHEVRON_RIGHT, 11.0, p.ink_dim)
                .rotate(if s.history_open { FRAC_PI_2 } else { 0.0 })
                .motion(motion::SNAP),
        )
        .child(
            text(format!("对话历史 ({})", s.panel.conversations.len()))
                .grow(1.0)
                .font(theme::ts_medium(11.5))
                .color(p.ink_muted),
        );

    tree = tree.child(el().h(6.0)).child(hist_hdr);

    if s.history_open {
        let mut hist_body = col()
            .key("hist_body")
            .w_full()
            .gap(2.0)
            .transition(theme::fold_transition());

        let ctrl_row = row()
            .w_full()
            .center_y()
            .gap(4.0)
            .px(4.0)
            .flex_wrap()
            .child(
                theme::ghost_pill_label(
                    "conv_filter_pending",
                    None,
                    "待回",
                    11.0,
                    s.panel.pending_only,
                    p.ink,
                    if s.panel.pending_only { p.ink } else { p.ink_dim },
                    &p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.panel.pending_only = !st.panel.pending_only;
                    st.panel.conversation_offset = 0;
                    st.send_action(st.panel.refresh_action());
                }),
            )
            .child(
                theme::ghost_pill_label(
                    "conv_filter_suppressed",
                    None,
                    "含归档",
                    11.0,
                    s.panel.include_suppressed,
                    p.ink,
                    if s.panel.include_suppressed { p.ink } else { p.ink_dim },
                    &p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.panel.include_suppressed = !st.panel.include_suppressed;
                    st.panel.conversation_offset = 0;
                    st.send_action(st.panel.refresh_action());
                }),
            )
            .child(el().grow(1.0))
            .child(
                theme::ghost_pill_label(
                    "conv_clear_all",
                    Some(&icons::TRASH),
                    "归档",
                    11.0,
                    false,
                    p.ink_dim,
                    p.ink_dim,
                    &p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.panel.request_clear_all_conversations();
                }),
            );
        hist_body = hist_body.child(ctrl_row);

        let q_lower = s.panel.search_query.trim().to_ascii_lowercase();
        let convs: Vec<_> = s
            .panel
            .conversations
            .iter()
            .filter(|c| {
                if q_lower.is_empty() {
                    return true;
                }
                let sender_name = c
                    .last_message
                    .from_agent_name
                    .as_deref()
                    .filter(|n| !n.trim().is_empty() && *n != "oab")
                    .map(str::to_string)
                    .unwrap_or_else(|| s.panel.friendly_agent_label(&c.last_message.from_agent_id));
                c.conversation_id.to_ascii_lowercase().contains(&q_lower)
                    || sender_name.to_ascii_lowercase().contains(&q_lower)
                    || c.last_message.content.to_ascii_lowercase().contains(&q_lower)
            })
            .collect();

        if convs.is_empty() {
            hist_body = hist_body.child(
                el().px(8.0)
                    .py(6.0)
                    .child(text("暂无匹配对话").font(theme::ts_body(11.5)).color(p.ink_dim)),
            );
        } else {
            for c in convs {
                let cid = c.conversation_id.clone();
                let selected = s.panel.primary_view == PrimaryView::Workspace
                    && matches!(
                        &s.panel.workspace_target,
                        Some(WorkspaceTarget::Conversation { conversation_id }) if *conversation_id == cid
                    );
                let short: String = cid.chars().take(10).collect();
                let from_lbl = s.panel.friendly_agent_label(&c.last_message.from_agent_id);
                let title = if from_lbl == "oab-panel" {
                    if let Some(to_id) = &c.last_message.to_agent_id {
                        format!("{} · #{short}", s.panel.friendly_agent_label(to_id))
                    } else {
                        format!("广播 · #{short}")
                    }
                } else {
                    format!("{from_lbl} · #{short}")
                };
                let mut r = row()
                    .key(format!("conv_leaf_{cid}"))
                    .w_full()
                    .center_y()
                    .gap(6.0)
                    .px(8.0)
                    .py(5.0)
                    .radius(6.0)
                    .hover(if selected { Color::TRANSPARENT } else { p.hover_fill })
                    .press_scale(0.985)
                    .motion(motion::SNAP)
                    .transition(theme::row_fade_transition())
                    .focusable(true)
                    .on_press(move |st: &mut OabRuneState| {
                        st.select_conversation(cid.clone());
                    })
                    .child(theme::matched_pill_slot(
                        "sidebar_tree_pill",
                        selected,
                        6.0,
                        p.layer_02,
                    ));
                r = r
                    .child(theme::ic(
                        &icons::COMMENT,
                        12.0,
                        if selected { p.ink } else { p.ink_dim },
                    ))
                    .child(
                        text(&title)
                            .grow(1.0)
                            .min_w(0.0)
                            .truncate()
                            .help_when_truncated(title.clone())
                            .font(if selected {
                                theme::ts_medium(12.0)
                            } else {
                                theme::ts_body(12.0)
                            })
                            .color(if selected { p.ink } else { p.ink_muted }),
                    );
                if let Some(control) = s.panel.pause_of(&c.conversation_id) {
                    r = r.child(text(pause_mark(control)).font(theme::ts_body(10.5)).color(p.warning));
                }
                let pending_n = c.pending_count.unwrap_or(0);
                if pending_n > 0 {
                    r = r.child(
                        text(format!("{pending_n}"))
                            .font(theme::ts_mono(10.5))
                            .color(p.warning),
                    );
                } else if c.suppressed.unwrap_or(false) {
                    r = r.child(text("归档").font(theme::ts_body(10.5)).color(p.ink_dim));
                }
                hist_body = hist_body.child(r);
            }
        }

        let has_prev = s.panel.conversation_offset > 0;
        let has_next = s.panel.conversations.len() as u32 >= PAGE_SIZE;
        if has_prev || has_next {
            let page_num = s.panel.conversation_offset / PAGE_SIZE + 1;
            let mut pager = row().w_full().center_y().gap(6.0).px(6.0).py(2.0);
            if has_prev {
                pager = pager.child(
                    theme::ghost_pill_label(
                        "conv_prev_page",
                        Some(&icons::CHEVRON_LEFT),
                        "上一页",
                        11.0,
                        false,
                        p.ink_muted,
                        p.ink_muted,
                        &p,
                    )
                    .on_press(|st: &mut OabRuneState| {
                        st.panel.conversation_offset =
                            st.panel.conversation_offset.saturating_sub(PAGE_SIZE);
                        st.send_action(st.panel.refresh_action());
                    }),
                );
            }
            pager = pager.child(el().grow(1.0)).child(
                text(format!("第 {page_num} 页"))
                    .font(theme::ts_mono(10.5))
                    .color(p.ink_dim),
            );
            if has_next {
                pager = pager.child(
                    theme::ghost_pill_label(
                        "conv_next_page",
                        Some(&icons::CHEVRON_RIGHT),
                        "下一页",
                        11.0,
                        false,
                        p.ink_muted,
                        p.ink_muted,
                        &p,
                    )
                    .on_press(|st: &mut OabRuneState| {
                        st.panel.conversation_offset =
                            st.panel.conversation_offset.saturating_add(PAGE_SIZE);
                        st.send_action(st.panel.refresh_action());
                    }),
                );
            }
            hist_body = hist_body.child(pager);
        }
        tree = tree.child(hist_body);
    }

    let scroll_area = col()
        .key("workspace_left_nav_wrap")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .mount_whole()
        .scroll(ScrollSpec::default())
        .child(tree);

    // 5. Pinned Sidebar Footer (Hub, Tailnet, Quick Ops, Theme)
    let footer = view_sidebar_footer(s, &p);

    let open = s.sidebar_open;
    let dim = el()
        .key("oab_sidebar_dim")
        .pin(Some(0.0), Some(0.0), Some(0.0), Some(0.0))
        .fill(p.bg_deep)
        .opacity(if open { 0.0 } else { 0.5 })
        .opacity_motion(theme::dim_veil_anim())
        .a11y_hidden();

    let mut inner = col()
        .key("oab_sidebar_inner")
        .w(268.0)
        .h_full()
        .fill(p.bg_deep)
        .pin(None, Some(0.0), Some(0.0), Some(0.0))
        .frame_motion(theme::SIDE_SPRING)
        .child(nav_group)
        .child(filter_box)
        .child(theme::hairline_h(&p))
        .child(scroll_area)
        .child(theme::hairline_h(&p))
        .child(footer)
        .child(dim);

    if !open {
        inner = inner.inert().a11y_hidden();
    }

    el().key("oab_sidebar")
        .w(if open { 268.0 } else { 0.0 })
        .h_full()
        .clip_x()
        .motion(theme::SIDE_SPRING)
        .child(inner)
}

fn nav_item(
    key: &'static str,
    ic_ref: &'static rune::Icon,
    label: &str,
    badge: String,
    active: bool,
    p: &theme::Palette,
    kit: &Kit,
) -> El {
    row()
        .key(key)
        .w_full()
        .h(30.0)
        .px(8.0)
        .center_y()
        .gap(8.0)
        .radius(6.0)
        .hover(if active { Color::TRANSPARENT } else { p.hover_fill })
        .press(p.active_fill)
        .press_scale(0.985)
        .motion(motion::SNAP)
        .focusable(true)
        .label(label)
        .child(theme::matched_pill_slot(
            "sidebar_nav_pill",
            active,
            6.0,
            p.layer_02,
        ))
        .child(theme::ic(
            ic_ref,
            14.0,
            if active { p.ink } else { p.ink_muted },
        ))
    .child(
        text(label)
            .grow(1.0)
            .font(if active {
                theme::ts_medium(13.0)
            } else {
                theme::ts_body(13.0)
            })
            .color(if active { p.ink } else { p.ink_muted }),
    )
    .child(theme::rolling_count(
        format!("{key}_cnt"),
        badge,
        theme::ts_mono(11.0),
        p.ink_dim,
        kit,
    ))
}

fn session_leaf_row(s: &OabRuneState, sess: &DiscoveredSession, p: &theme::Palette) -> El {
    let exact_id = session_exact_id(sess);
    let title = session_friendly_title(sess);
    let is_remote = sess.peer_id.is_some();
    let selected = s.panel.primary_view == PrimaryView::Workspace
        && matches!(
            &s.panel.workspace_target,
            Some(WorkspaceTarget::Session {
                exact_id: sel_eid,
                short_id: sel_sid,
                peer_id: sel_pid,
            }) if (*sel_pid == sess.peer_id)
                && ((*sel_eid == exact_id && exact_id.is_some())
                    || (sel_eid.is_none() && exact_id.is_none() && *sel_sid == sess.short_id))
        );

    let eid_click = exact_id.clone();
    let sid_click = sess.short_id.clone();
    let pid_click = sess.peer_id.clone();

    let mut top_line = row()
        .w_full()
        .center_y()
        .gap(7.0)
        .child(theme::monogram_badge(
            &sess.harness,
            &sess.project_name,
            s.panel.dark_mode,
            18.0,
        ))
        .child(
            text(&title)
                .grow(1.0)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(title.clone())
                .font(if selected {
                    theme::ts_medium(12.5)
                } else {
                    theme::ts_body(12.5)
                })
                .color(if selected { p.ink } else { p.ink_muted }),
        )
        .child(theme::status_dot(sess, s.panel.dark_mode));

    let subtitle = format!("{} · {} · #{}", sess.project_name, sess.harness_display, sess.short_id);
    let mut sub_row = row()
        .w_full()
        .center_y()
        .pl(25.0)
        .gap(4.0)
        .child(
            text(&subtitle)
                .grow(1.0)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(subtitle.clone())
                .font(theme::ts_body(11.0))
                .color(p.ink_dim),
        );

    if !is_remote {
        if let Some(target) = session_wake_target(sess, &s.panel.backend_url) {
            let waking = s.panel.is_waking(target);
            let target_owned = target.to_string();
            let wake_lbl = if waking { "唤醒中" } else { "唤醒" };
            let mut badge = row()
                .key(format!("tree_wake_{}", sess.short_id))
                .center_y()
                .gap(3.0)
                .px(5.0)
                .py(1.0)
                .radius(4.0)
                .fill(p.accent_bg)
                .hover(p.hover_fill)
                .press_scale(0.95)
                .motion(motion::SNAP)
                .focusable(true)
                .on_press(move |st: &mut OabRuneState| {
                    if let Some(act) = st.panel.begin_wake(&target_owned) {
                        st.send_action(act);
                    }
                });
            if waking {
                badge = badge.child(Spinner::new().size(10.0).color(p.accent).build(s.kit()));
            }
            badge = badge.child(text(wake_lbl).font(theme::ts_medium(10.5)).color(p.accent));
            sub_row = sub_row.child(badge);
        } else if sess.healable && dormant_state(sess).is_none() && s.panel.supports("heal") {
            if let Some(eid_heal) = exact_id {
                let badge = row()
                    .key(format!("tree_heal_{}", sess.short_id))
                    .px(5.0)
                    .py(1.0)
                    .radius(4.0)
                    .fill(p.warning_bg)
                    .hover(p.hover_fill)
                    .focusable(true)
                    .on_press(move |st: &mut OabRuneState| {
                        st.send_action(crate::state::UiAction::HealOne {
                            target: eid_heal.clone(),
                            identity: st.panel.identity.clone(),
                        });
                    })
                    .child(text("恢复").font(theme::ts_medium(10.5)).color(p.warning));
                sub_row = sub_row.child(badge);
            }
        }
    }

    // Keep top_line clean
    let _ = &mut top_line;

    col()
        .key(format!(
            "sess_leaf_{}_{}",
            sess.peer_id.as_deref().unwrap_or("local"),
            sess.short_id
        ))
        .w_full()
        .px(7.0)
        .py(5.0)
        .gap(2.0)
        .radius(6.0)
        .hover(if selected { Color::TRANSPARENT } else { p.hover_fill })
        .press_scale(0.985)
        .motion(motion::SNAP)
        .transition(theme::row_fade_transition())
        .focusable(true)
        .on_press(move |st: &mut OabRuneState| {
            st.select_session(eid_click.clone(), sid_click.clone(), pid_click.clone());
        })
        .child(theme::matched_pill_slot(
            "sidebar_tree_pill",
            selected,
            6.0,
            p.layer_02,
        ))
        .child(top_line)
        .child(sub_row)
}

fn view_sidebar_footer(s: &OabRuneState, p: &theme::Palette) -> El {
    let hub_dot_col = if s.panel.in_maintenance() {
        p.info
    } else if s.panel.connection_error.is_some() {
        p.danger
    } else if s.panel.hub_ready() {
        p.success
    } else {
        p.warning
    };
    let hub_label = if s.panel.in_maintenance() {
        "维护中".to_string()
    } else if s.panel.connection_error.is_some() {
        "离线".to_string()
    } else if let Some(st) = &s.panel.status {
        format!("Hub v{}", st.version)
    } else {
        "连接中...".to_string()
    };

    let recoverable_count = s
        .panel
        .status
        .as_ref()
        .map(|st| st.counts.recoverable)
        .unwrap_or(0);

    let hub_indicator = if s.panel.in_maintenance() || (s.panel.status.is_none() && s.panel.connection_error.is_none()) {
        Loader::new().size(11.0).color(hub_dot_col).build(s.kit())
    } else {
        theme::live_dot(
            hub_dot_col,
            7.0,
            s.panel.hub_ready() && !s.panel.in_maintenance(),
        )
    };

    let hub_btn = row()
        .key("footer_hub_btn")
        .grow(1.0)
        .min_w(0.0)
        .center_y()
        .gap(6.0)
        .px(6.0)
        .py(4.0)
        .radius(6.0)
        .fill(if s.open_overlay == Some(Overlay::Hub) {
            p.layer_02
        } else {
            Color::TRANSPARENT
        })
        .hover(p.hover_fill)
        .press_scale(0.97)
        .motion(motion::SNAP)
        .focusable(true)
        .on_press(|st: &mut OabRuneState| st.toggle_overlay(Overlay::Hub))
        .child(hub_indicator)
        .child(
            text(&hub_label)
                .grow(1.0)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(hub_label.clone())
                .font(theme::ts_medium(12.0))
                .color(p.ink),
        );

    let mut top_footer = row()
        .key("sidebar_top_footer")
        .w_full()
        .center_y()
        .gap(3.0)
        .instant_changes()
        .child(hub_btn);

    if s.panel.supports("heal") && recoverable_count > 0 {
        top_footer = top_footer.child(
            theme::ghost_pill_label(
                "footer_heal_btn",
                Some(&icons::RESET),
                &format!("{recoverable_count}"),
                11.0,
                false,
                p.warning,
                p.warning,
                p,
            )
            .help("一键恢复全部可恢复会话")
            .on_press(|st: &mut OabRuneState| {
                st.send_action(crate::state::UiAction::HealAll {
                    identity: st.panel.identity.clone(),
                });
            }),
        );
    }

    top_footer = top_footer
        .child(
            theme::ghost_pill_label(
                "footer_refresh_btn",
                Some(&icons::OUTLINE_ROTATE_CLOCKWISE),
                "",
                13.0,
                false,
                p.ink_muted,
                p.ink_muted,
                p,
            )
            .help("刷新状态 (Ctrl/Cmd+R)")
            .on_press(|st: &mut OabRuneState| {
                st.send_action(st.panel.refresh_action());
                st.send_action(crate::state::UiAction::RefreshPeers {
                    identity: st.panel.identity.clone(),
                    force: false,
                });
            }),
        )
        .child(
            theme::ghost_pill_label(
                "theme_toggle_btn",
                Some(&icons::APPEARANCE),
                "",
                13.0,
                false,
                p.ink_muted,
                p.ink_muted,
                p,
            )
            .help(if s.panel.dark_mode {
                "切换为浅色主题"
            } else {
                "切换为深色主题"
            })
            .on_press(|st: &mut OabRuneState| {
                st.panel.dark_mode = !st.panel.dark_mode;
            }),
        );

    let (ts_col, ts_txt) = match &s.panel.mesh_status {
        Some(m) if !m.enabled => (p.ink_dim, "Tailnet 未启用".to_string()),
        Some(m) => {
            let ready = m
                .peers
                .iter()
                .filter(|pr| !pr.is_self && pr.bridge_state == PeerBridgeState::BridgeReady)
                .count();
            let total = m.peers.iter().filter(|pr| !pr.is_self).count();
            let c = if ready > 0 { p.info } else { p.ink_muted };
            (c, format!("Tailnet · {ready}/{total} 就绪"))
        }
        None => (p.ink_dim, "Tailnet 探测中...".to_string()),
    };

    let tailnet_leading = if s.panel.mesh_status.is_none() {
        Loader::new().size(12.0).color(ts_col).build(s.kit())
    } else {
        theme::ic(&icons::GLOBE, 13.0, ts_col)
    };

    let tailnet_btn = row()
        .key("footer_tailnet_btn")
        .w_full()
        .center_y()
        .gap(6.0)
        .px(6.0)
        .py(4.0)
        .radius(6.0)
        .fill(if s.open_overlay == Some(Overlay::Tailnet) {
            p.layer_02
        } else {
            Color::TRANSPARENT
        })
        .hover(p.hover_fill)
        .press_scale(0.97)
        .motion(motion::SNAP)
        .focusable(true)
        .on_press(|st: &mut OabRuneState| st.toggle_overlay(Overlay::Tailnet))
        .child(tailnet_leading)
        .child(
            text(&ts_txt)
                .grow(1.0)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(ts_txt.clone())
                .font(theme::ts_body(11.5))
                .color(ts_col),
        )
        .child(theme::ic(&icons::CHEVRON_RIGHT, 11.0, p.ink_dim));

    col()
        .w_full()
        .px(8.0)
        .py(8.0)
        .gap(4.0)
        .child(top_footer)
        .child(tailnet_btn)
}
