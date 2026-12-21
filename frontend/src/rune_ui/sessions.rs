use crate::state::{
    MatrixSortCol, SessionQuickFilter, UiAction, dormant_state, filter_sessions,
    is_live_bridge_state, session_exact_id, session_friendly_title, session_wake_target,
};
use crate::ui::app_state::{OabRuneState, Overlay};
use crate::ui::theme;
use oab_protocol::api::DiscoveredSession;
use rune::tok::motion;
use rune::{El, ScrollSpec, Tx, Vec2, col, el, row, text};
use rune_kit::TextInput;
use rune_theme_opencode::icons;

pub fn view(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let all_list = s.panel.all_sessions();
    let filtered = filter_sessions(
        &all_list,
        &s.panel.search_query,
        &s.panel.harness_filter,
        s.panel.include_dropped,
    );
    let total = all_list.len();
    let live_n = filtered
        .iter()
        .filter(|sess| is_live_bridge_state(&sess.bridge_state))
        .count();
    let rec_n = filtered
        .iter()
        .filter(|sess| sess.healable && dormant_state(sess).is_none())
        .count();

    let mut top_hdr = row()
        .key("matrix_hdr")
        .w_full()
        .h(46.0)
        .px(16.0)
        .center_y()
        .gap(8.0)
        .instant_changes()
        .child(theme::ic(&icons::STATUS, 15.0, p.ink))
        .child(text("进程矩阵").font(theme::ts_strong(14.0)).color(p.ink))
        .child(
            row()
                .center_y()
                .gap(4.0)
                .child(text("显示").font(theme::ts_body(12.0)).color(p.ink_muted))
                .child(theme::rolling_count(
                    "mtx_hdr_shown",
                    format!("{}/{total}", filtered.len()),
                    theme::ts_mono(12.0),
                    p.ink_muted,
                    kit,
                ))
                .child(text("· 在线").font(theme::ts_body(12.0)).color(p.ink_muted))
                .child(theme::rolling_count(
                    "mtx_hdr_live",
                    format!("{live_n}"),
                    theme::ts_mono(12.0),
                    p.success,
                    kit,
                ))
                .child(text("· 可恢复").font(theme::ts_body(12.0)).color(p.ink_muted))
                .child(theme::rolling_count(
                    "mtx_hdr_rec",
                    format!("{rec_n}"),
                    theme::ts_mono(12.0),
                    if rec_n > 0 { p.warning } else { p.ink_muted },
                    kit,
                )),
        )
        .child(el().grow(1.0));

    if s.panel.supports("heal") {
        top_hdr = top_hdr.child(
            theme::subtle_button(
                "mtx_heal_all",
                Some(&icons::RESET),
                "一键恢复",
                rec_n > 0,
                &p,
            )
            .on_press(|st: &mut OabRuneState| {
                st.send_action(UiAction::HealAll {
                    identity: st.panel.identity.clone(),
                });
            }),
        );
    }
    if s.panel.supports("gc") {
        top_hdr = top_hdr.child(
            theme::subtle_button("mtx_gc", Some(&icons::TRASH), "清理 GC", true, &p)
                .on_press(|st: &mut OabRuneState| {
                    st.panel.request_run_gc();
                }),
        );
    }
    top_hdr = top_hdr.child(
        theme::subtle_button("mtx_refresh", Some(&icons::OUTLINE_ROTATE_CLOCKWISE), "刷新", true, &p)
            .on_press(|st: &mut OabRuneState| {
                st.send_action(st.panel.refresh_action());
                st.send_action(UiAction::RefreshPeers {
                    identity: st.panel.identity.clone(),
                    force: true,
                });
            }),
    );

    let search_input = el().key("oab_matrix_search_input").child(
        TextInput::new(&s.search_edit)
            .width(Some(230.0))
            .placeholder("搜索项目、Harness、PID、设备...")
            .on_edit(|st: &mut OabRuneState| &mut st.search_edit)
            .build(kit),
    );

    let harness_label = format!("Harness: {}", s.panel.harness_filter);
    let harness_btn = theme::subtle_button(
        "mtx_harness_btn",
        Some(&icons::CHEVRON_DOWN),
        &harness_label,
        true,
        &p,
    )
    .on_press(|st: &mut OabRuneState| {
        st.toggle_overlay(Overlay::MatrixHarnessFilter);
    });

    let state_label = format!("状态: {}", s.panel.tree_filter_chip.label());
    let state_btn = theme::subtle_button(
        "mtx_state_btn",
        Some(&icons::CHEVRON_DOWN),
        &state_label,
        true,
        &p,
    )
    .on_press(|st: &mut OabRuneState| {
        st.toggle_overlay(Overlay::MatrixStateFilter);
    });

    let dropped_cb = theme::checkbox_row(
        "mtx_include_dropped",
        s.panel.include_dropped,
        "含已断开/未桥接",
        true,
        &p,
        |st: &mut OabRuneState, _| {
            st.panel.include_dropped = !st.panel.include_dropped;
        },
    );

    let mut toolbar = row()
        .w_full()
        .center_y()
        .gap(8.0)
        .px(16.0)
        .py(8.0)
        .flex_wrap()
        .child(search_input)
        .child(harness_btn)
        .child(state_btn)
        .child(dropped_cb)
        .child(el().grow(1.0));

    let has_filter = !s.panel.search_query.is_empty()
        || s.panel.harness_filter != "all"
        || s.panel.tree_filter_chip != SessionQuickFilter::All;
    if has_filter {
        toolbar = toolbar.child(
            theme::ghost_pill_label(
                "mtx_clear_filters",
                Some(&icons::CLOSE),
                "重置筛选",
                11.5,
                false,
                p.ink_muted,
                p.ink_muted,
                &p,
            )
            .on_press(|st: &mut OabRuneState| {
                st.clear_search();
                st.panel.harness_filter = "all".into();
                st.panel.tree_filter_chip = SessionQuickFilter::All;
            }),
        );
    }

    let hdr_row = row()
        .w_full()
        .center_y()
        .px(12.0)
        .py(8.0)
        .gap(8.0)
        .fill(p.layer_01)
        .child(sort_hdr("状态", MatrixSortCol::State, 96.0, s, &p))
        .child(sort_hdr("设备", MatrixSortCol::Device, 108.0, s, &p))
        .child(sort_hdr("项目", MatrixSortCol::Project, 130.0, s, &p))
        .child(sort_hdr("Harness", MatrixSortCol::Harness, 108.0, s, &p))
        .child(sort_hdr("名称 / 备注", MatrixSortCol::Name, 120.0, s, &p).grow(1.0).min_w(0.0))
        .child(sort_hdr("PID", MatrixSortCol::Pid, 64.0, s, &p))
        .child(
            text("操作")
                .w(204.0)
                .font(theme::ts_medium(11.5))
                .color(p.ink_dim),
        );

    let mut body = col().w_full().gap(2.0).px(8.0).py(6.0);
    if filtered.is_empty() {
        body = body.child(
            el().w_full().py(42.0).center().child(
                text("当前筛选条件下没有匹配的进程或会话。")
                    .font(theme::ts_body(13.0))
                    .color(p.ink_dim),
            ),
        );
    } else {
        for (idx, sess) in filtered.iter().enumerate() {
            body = body.child(matrix_row(s, sess, idx % 2 == 1, &p));
        }
    }

    col()
        .key("matrix_view")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .fill(p.bg_base)
        .transition(theme::page_middle_transition(s.last_view_dir))
        .child(top_hdr)
        .child(theme::hairline_h(&p))
        .child(toolbar)
        .child(theme::hairline_h(&p))
        .child(hdr_row)
        .child(theme::hairline_h(&p))
        .child(
            col()
                .key("matrix_scroll")
                .w_full()
                .grow(1.0)
                .min_h(0.0)
                .mount_whole()
                .scroll(ScrollSpec::default())
                .child(body),
        )
}

fn sort_hdr(
    label: &str,
    col_id: MatrixSortCol,
    width: f32,
    s: &OabRuneState,
    p: &theme::Palette,
) -> El {
    let active = s.panel.matrix_sort.0 == col_id;
    let arrow = if active {
        if s.panel.matrix_sort.1 { " ↑" } else { " ↓" }
    } else {
        ""
    };
    row()
        .key(format!("mtx_sort_{label}"))
        .w(width)
        .center_y()
        .px(4.0)
        .py(2.0)
        .radius(4.0)
        .hover(p.hover_fill)
        .focusable(true)
        .on_press(move |st: &mut OabRuneState| {
            if st.panel.matrix_sort.0 == col_id {
                st.panel.matrix_sort.1 = !st.panel.matrix_sort.1;
            } else {
                st.panel.matrix_sort = (col_id, true);
            }
        })
        .child(
            text(format!("{label}{arrow}"))
                .font(if active {
                    theme::ts_strong(11.5)
                } else {
                    theme::ts_medium(11.5)
                })
                .color(if active { p.ink } else { p.ink_muted }),
        )
}

fn matrix_row(
    s: &OabRuneState,
    sess: &DiscoveredSession,
    striped: bool,
    p: &theme::Palette,
) -> El {
    let exact_id = session_exact_id(sess);
    let title = session_friendly_title(sess);
    let is_remote = sess.peer_id.is_some();

    let summary = match sess
        .remarks
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
    {
        Some(rem) => format!("{title} · {rem}"),
        None => title.clone(),
    };
    let pid_text = sess
        .pid
        .map(|v| v.to_string())
        .unwrap_or_else(|| "-".to_string());

    let mut ops = row().w(204.0).center_y().gap(3.0);
    let eid_chat = exact_id.clone();
    let sid_chat = sess.short_id.clone();
    let pid_chat = sess.peer_id.clone();
    ops = ops.child(
        theme::ghost_pill_label(
            format!("mtx_chat_{}", sess.short_id),
            Some(&icons::COMMENT),
            "对话",
            11.5,
            false,
            p.accent,
            p.accent,
            p,
        )
        .on_press(move |st: &mut OabRuneState| {
            st.select_session(eid_chat.clone(), sid_chat.clone(), pid_chat.clone());
        }),
    );

    if let Some(eid) = &exact_id {
        let eid_cp = eid.clone();
        ops = ops.child(
            theme::ghost_pill_label(
                format!("mtx_cp_{eid}"),
                Some(&icons::COPY),
                "",
                12.0,
                false,
                p.ink_muted,
                p.ink_muted,
                p,
            )
            .on_press(move |st: &mut OabRuneState, tx: &mut Tx| {
                tx.copy(eid_cp.clone());
                st.push_toast(false, format!("已复制 ID: {eid_cp}"));
            }),
        );
    }

    if !is_remote {
        if let Some(eid) = &exact_id {
            if let Some(target) = session_wake_target(sess, &s.panel.backend_url) {
                let waking = s.panel.is_waking(target);
                let target_owned = target.to_string();
                ops = ops.child(
                    theme::ghost_pill_label(
                        format!("mtx_wake_{eid}"),
                        Some(&icons::MCP),
                        if waking { "唤醒中" } else { "唤醒" },
                        11.5,
                        false,
                        p.accent,
                        p.accent,
                        p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        if let Some(act) = st.panel.begin_wake(&target_owned) {
                            st.send_action(act);
                        }
                    }),
                );
            }
            if sess.healable && dormant_state(sess).is_none() && s.panel.supports("heal") {
                let eid_heal = eid.clone();
                ops = ops.child(
                    theme::ghost_pill_label(
                        format!("mtx_heal_{eid}"),
                        Some(&icons::RESET),
                        "恢复",
                        11.5,
                        false,
                        p.warning,
                        p.warning,
                        p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        st.send_action(UiAction::HealOne {
                            target: eid_heal.clone(),
                            identity: st.panel.identity.clone(),
                        });
                    }),
                );
            }

            let eid_edit = eid.clone();
            let sid_edit = sess.short_id.clone();
            let name_edit = sess.name.clone();
            let rem_edit = sess.remarks.clone();
            ops = ops.child(
                theme::ghost_pill_label(
                    format!("mtx_edit_{eid}"),
                    Some(&icons::EDIT),
                    "",
                    12.0,
                    false,
                    p.ink_muted,
                    p.ink_muted,
                    p,
                )
                .on_press(move |st: &mut OabRuneState| {
                    st.panel.request_edit_metadata(
                        eid_edit.clone(),
                        sid_edit.clone(),
                        name_edit.clone(),
                        rem_edit.clone(),
                    );
                    st.sync_modal_edits();
                }),
            );
        }

        if sess.agent_id.is_some() {
            if let Some(eid) = &exact_id {
                let eid_rm = eid.clone();
                let title_rm = title.clone();
                ops = ops.child(
                    theme::ghost_pill_label(
                        format!("mtx_rm_{eid}"),
                        Some(&icons::TRASH),
                        "",
                        12.0,
                        false,
                        p.danger,
                        p.danger,
                        p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        st.panel
                            .request_remove_session(eid_rm.clone(), title_rm.clone());
                    }),
                );
            }
        }
    }

    row()
        .key(format!("mtx_row_{}", sess.short_id))
        .w_full()
        .center_y()
        .px(10.0)
        .py(7.0)
        .gap(8.0)
        .radius(6.0)
        .fill(if striped { p.layer_01 } else { p.bg_base })
        .hover(p.hover_fill)
        .transition(theme::row_fade_transition())
        .motion(motion::REFLOW)
        .child(el().w(96.0).child(theme::status_pill(sess, s.panel.dark_mode)))
        .child(
            el().w(108.0).child(theme::device_tag(
                sess.peer_id.as_deref(),
                sess.peer_display_name.as_deref(),
                s.panel.dark_mode,
            )),
        )
        .child(
            text(&sess.project_name)
                .w(130.0)
                .truncate()
                .help_when_truncated(sess.project_name.clone())
                .font(theme::ts_body(12.5))
                .color(p.ink),
        )
        .child(
            row()
                .w(108.0)
                .center_y()
                .gap(6.0)
                .child(theme::monogram_badge(
                    &sess.harness,
                    &sess.project_name,
                    s.panel.dark_mode,
                    18.0,
                ))
                .child(
                    text(&sess.harness_display)
                        .min_w(0.0)
                        .truncate()
                        .font(theme::ts_medium(12.0))
                        .color(p.ink),
                ),
        )
        .child(
            text(&summary)
                .grow(1.0)
                .min_w(0.0)
                .truncate()
                .help_when_truncated(summary.clone())
                .font(theme::ts_body(12.5))
                .color(p.ink),
        )
        .child(
            text(pid_text)
                .w(64.0)
                .font(theme::ts_mono(12.0))
                .color(p.ink_muted),
        )
        .child(ops)
}

pub fn matrix_popover_view(s: &OabRuneState) -> Option<El> {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let left_offset = if s.sidebar_open { 540.0 } else { 270.0 };
    match s.open_overlay {
        Some(Overlay::MatrixHarnessFilter) => {
            let mut items = col().gap(2.0);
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
                let active = s.panel.harness_filter == h;
                items = items.child(
                    theme::ghost_pill_label(
                        format!("mtx_h_opt_{h}"),
                        if active { Some(&icons::CHECK) } else { None },
                        h,
                        12.5,
                        active,
                        p.accent,
                        if active { p.ink } else { p.ink_muted },
                        &p,
                    )
                    .w_full()
                    .on_press(move |st: &mut OabRuneState| {
                        st.panel.harness_filter = h.to_string();
                        st.close_overlay();
                    }),
                );
            }
            let card = col()
                .key("matrix_harness_popover")
                .absolute(left_offset, 142.0)
                .w(170.0)
                .padding(8.0)
                .radius(10.0)
                .fill(p.elevated)
                .border(1.0, p.hairline_strong)
                .transition(theme::popover_anchored_transition(Vec2::new(0.25, 0.0), 0.0, -6.0))
                .on_press(|_: &mut OabRuneState| {})
                .child(items);
            Some(theme::elevate(card, kit, &kit.elevation.overlay))
        }
        Some(Overlay::MatrixStateFilter) => {
            let mut items = col().gap(2.0);
            for filter in [
                SessionQuickFilter::All,
                SessionQuickFilter::LiveOnly,
                SessionQuickFilter::Sleeping,
                SessionQuickFilter::DeepSleep,
                SessionQuickFilter::PendingReply,
                SessionQuickFilter::Recoverable,
            ] {
                let active = s.panel.tree_filter_chip == filter;
                items = items.child(
                    theme::ghost_pill_label(
                        format!("mtx_s_opt_{}", filter.label()),
                        if active { Some(&icons::CHECK) } else { None },
                        filter.label(),
                        12.5,
                        active,
                        p.accent,
                        if active { p.ink } else { p.ink_muted },
                        &p,
                    )
                    .w_full()
                    .on_press(move |st: &mut OabRuneState| {
                        st.panel.tree_filter_chip = filter;
                        st.close_overlay();
                    }),
                );
            }
            let card = col()
                .key("matrix_state_popover")
                .absolute(left_offset + 125.0, 142.0)
                .w(170.0)
                .padding(8.0)
                .radius(10.0)
                .fill(p.elevated)
                .border(1.0, p.hairline_strong)
                .transition(theme::popover_anchored_transition(Vec2::new(0.25, 0.0), 0.0, -6.0))
                .on_press(|_: &mut OabRuneState| {})
                .child(items);
            Some(theme::elevate(card, kit, &kit.elevation.overlay))
        }
        _ => None,
    }
}
