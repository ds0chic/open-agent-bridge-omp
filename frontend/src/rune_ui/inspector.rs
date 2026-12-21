use crate::state::{session_exact_id, session_friendly_title};
use crate::ui::app_state::OabRuneState;
use crate::ui::theme;
use rune::{El, ScrollSpec, Tx, col, el, row, text};
use rune_theme_opencode::icons;

pub fn view(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let mut body = col()
        .key("oab_inspector_body")
        .w_full()
        .gap(10.0)
        .instant_changes();

    if let Some(sess) = s.panel.resolve_selected_session() {
        let exact_id = session_exact_id(&sess);
        let title = session_friendly_title(&sess);
        body = body
            .child(
                row()
                    .w_full()
                    .center_y()
                    .gap(8.0)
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
                                    .font(theme::ts_strong(13.5))
                                    .color(p.ink),
                            )
                            .child(
                                row()
                                    .center_y()
                                    .gap(6.0)
                                    .child(theme::status_pill(&sess, s.panel.dark_mode))
                                    .child(theme::device_tag(
                                        sess.peer_id.as_deref(),
                                        sess.peer_display_name.as_deref(),
                                        s.panel.dark_mode,
                                    )),
                            ),
                    ),
            )
            .child(copyable_field(
                "精确寻址 ID (target)",
                exact_id.as_deref().unwrap_or("(未生成)"),
                &p,
            ));

        if let Some(nid) = &sess.native_session_id {
            body = body.child(copyable_field("原生 Session ID", nid, &p));
        }
        body = body.child(copyable_field("项目路径", &sess.project_path, &p));

        if let Some(pid) = sess.pid {
            body = body.child(
                text(format!("PID: {pid} (Host: {:?})", sess.host_pid))
                    .font(theme::ts_mono(11.5))
                    .color(p.ink_muted),
            );
        }
        if !sess.process_chain.is_empty() {
            let mut chain = col()
                .w_full()
                .gap(2.0)
                .child(text("进程树链路").font(theme::ts_body(11.5)).color(p.ink_dim));
            for node in &sess.process_chain {
                let line = format!("  └─ {}: {}", node.pid, node.exe_name);
                chain = chain.child(
                    text(&line)
                        .truncate()
                        .help_when_truncated(line.clone())
                        .font(theme::ts_mono(11.0))
                        .color(p.ink_muted),
                );
            }
            body = body.child(chain);
        }
        if let Some(status) = s.panel.status.as_ref().filter(|st| st.identity == sess.identity) {
            for (i, e) in status.recent_links.iter().rev().filter(|e| e.matches(&sess)).take(6).enumerate() {
                if i == 0 { body = body.child(text("最近连接变化").font(theme::ts_body(11.5)).color(p.ink_dim)); }
                use oab_protocol::api::LinkChange::*;
                let label = match e.change {
                    Connected => "连接建立", Rebound => "新连接已接手", Released => "会话已解绑",
                    PeerClosed => "对端关闭连接", HeartbeatTimedOut => "心跳超时", HubDraining => "Hub 进入维护",
                    ObserverLagged => "变更通知积压", Superseded => "旧连接被取代", StaleClaim => "会话代次已过期", Unknown => "连接中断（原因未知）",
                };
                if let Some(at) = chrono::DateTime::from_timestamp_millis(e.at) {
                    body = body.child(text(format!("{}  {label}", at.with_timezone(&chrono::Local).format("%m-%d %H:%M:%S")))
                        .font(theme::ts_mono(11.0)).color(p.ink_muted));
                }
            }
        }
        if let Some(reason) = &sess.heal_reason {
            body = body.child(
                col()
                    .w_full()
                    .padding(8.0)
                    .radius(8.0)
                    .fill(p.warning_bg)
                    .border(1.0, theme::with_alpha(p.warning, 0.25))
                    .child(
                        text(format!("桥接诊断: {reason}"))
                            .font(theme::ts_body(11.5))
                            .color(p.warning)
                            .wrap(),
                    ),
            );
        }

        body = body.child(theme::hairline_h(&p));
        if sess.peer_id.is_none() {
            body = body.child(
                text("本机会话管理")
                    .font(theme::ts_medium(12.0))
                    .color(p.ink_muted),
            );
            if let Some(eid) = &exact_id {
                let eid_e = eid.clone();
                let sid_e = sess.short_id.clone();
                let name_e = sess.name.clone();
                let rem_e = sess.remarks.clone();
                body = body.child(
                    theme::subtle_button(
                        "insp_edit_meta",
                        Some(&icons::EDIT),
                        "编辑名称与备注",
                        true,
                        &p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        st.panel.request_edit_metadata(
                            eid_e.clone(),
                            sid_e.clone(),
                            name_e.clone(),
                            rem_e.clone(),
                        );
                        st.sync_modal_edits();
                    }),
                );
                if sess.agent_id.is_some() {
                    let eid_r = eid.clone();
                    let title_r = title.clone();
                    body = body.child(
                        theme::ghost_pill_label(
                            "insp_remove_sess",
                            Some(&icons::TRASH),
                            "从 Hub 注销此会话",
                            12.0,
                            false,
                            p.danger,
                            p.danger,
                            &p,
                        )
                        .on_press(move |st: &mut OabRuneState| {
                            st.panel
                                .request_remove_session(eid_r.clone(), title_r.clone());
                        }),
                    );
                }
            }
        } else {
            body = body.child(
                text("此会话位于远端 Tailscale 设备，支持跨设备收发消息；本地进程运维请在对端设备执行。")
                    .font(theme::ts_body(11.5))
                    .color(p.ink_dim)
                    .wrap(),
            );
        }
        body = body.child(theme::hairline_h(&p));
    }

    if let Some(cid) = &s.panel.selected_conv_id {
        body = body.child(copyable_field("当前对话 ID", cid, &p));
    }

    if let Some(st) = &s.panel.inspected_msg_status {
        let st_col = match st.state.as_str() {
            "unknown" => p.warning,
            "failed" => p.danger,
            _ => p.ink,
        };
        let mut diag = col()
            .key(format!("insp_diag_{}", st.message_id))
            .w_full()
            .padding(10.0)
            .gap(5.0)
            .radius(8.0)
            .fill(p.layer_01)
            .border(1.0, p.hairline)
            .transition(theme::card_enter_transition())
            .child(
                row()
                    .center_y()
                    .gap(5.0)
                    .child(theme::ic(&icons::STATUS, 13.0, p.ink))
                    .child(text("消息状态诊断").font(theme::ts_strong(12.5)).color(p.ink)),
            )
            .child(
                text(&st.message_id)
                    .font(theme::ts_mono(11.0))
                    .color(p.ink_dim)
                    .wrap(),
            )
            .child(
                text(format!(
                    "查询时状态: {} · 当时最新回执: {:?}",
                    st.state, st.last_ack_state
                ))
                .font(theme::ts_body(12.0))
                .color(st_col)
                .wrap(),
            )
            .child(
                text(format!(
                    "轮次 {} · 目标存活 {:?} · 可重发 {}",
                    st.attempt_count, st.target_live, st.resendable
                ))
                .font(theme::ts_body(11.5))
                .color(p.ink_muted)
                .wrap(),
            );
        if let Some(det) = &st.last_ack_detail {
            diag = diag.child(
                text(format!("详情: {det}"))
                    .font(theme::ts_body(11.5))
                    .color(p.ink_muted)
                    .wrap(),
            );
        }
        if let Some(reason) = &st.resend_block_reason {
            diag = diag.child(
                text(format!("限制: {reason}"))
                    .font(theme::ts_body(11.5))
                    .color(p.warning)
                    .wrap(),
            );
        }
        body = body.child(diag);
    } else {
        body = body.child(
            text(
                s.panel
                    .inspection_notice
                    .as_deref()
                    .unwrap_or("点击消息上的「状态」按钮，可在此查看投递回执与重发诊断。"),
            )
            .font(theme::ts_body(11.5))
            .color(p.ink_dim)
            .wrap(),
        );
    }

    let open = s.panel.inspector_open;
    let dim = el()
        .key("oab_inspector_dim")
        .pin(Some(0.0), Some(0.0), Some(0.0), Some(0.0))
        .fill(p.bg_deep)
        .opacity(if open { 0.0 } else { 0.5 })
        .opacity_motion(theme::dim_veil_anim())
        .a11y_hidden();

    let mut inner = row()
        .key("oab_inspector_inner")
        .w(304.0)
        .h_full()
        .pin(Some(0.0), Some(0.0), None, Some(0.0))
        .frame_motion(theme::SIDE_SPRING)
        .child(el().w(1.0).h_full().fill(p.hairline).a11y_hidden())
        .child(
            col()
                .w(303.0)
                .min_w(0.0)
                .h_full()
                .px(12.0)
                .py(10.0)
                .gap(8.0)
                .fill(p.bg_deep)
                .child(
                    row()
                        .w_full()
                        .center_y()
                        .gap(6.0)
                        .child(theme::ic(&icons::INFO, 13.5, p.ink))
                        .child(
                            text("详情与回执")
                                .font(theme::ts_strong(13.0))
                                .color(p.ink),
                        )
                        .child(el().grow(1.0))
                        .child(
                            theme::ghost_pill_label(
                                "insp_close_btn",
                                Some(&icons::LAYOUT_RIGHT_FULL),
                                "",
                                13.5,
                                false,
                                p.ink_muted,
                                p.ink_muted,
                                &p,
                            )
                            .on_press(|st: &mut OabRuneState| {
                                st.panel.inspector_open = false;
                            }),
                        ),
                )
                .child(theme::hairline_h(&p))
                .child(
                    col()
                        .key("workspace_inspector_scroll")
                        .w_full()
                        .grow(1.0)
                        .min_h(0.0)
                        .mount_whole()
                        .scroll(ScrollSpec::default())
                        .child(body),
                ),
        )
        .child(dim);

    if !open {
        inner = inner.inert().a11y_hidden();
    }

    el().key("workspace_right_inspector")
        .w(if open { 304.0 } else { 0.0 })
        .h_full()
        .clip_x()
        .motion(theme::SIDE_SPRING)
        .child(inner)
}

fn copyable_field(label: &str, value: &str, p: &theme::Palette) -> El {
    let val_owned = value.to_string();
    let lbl_owned = label.to_string();
    col()
        .w_full()
        .gap(3.0)
        .child(text(label).font(theme::ts_body(11.5)).color(p.ink_dim))
        .child(
            row()
                .w_full()
                .center_y()
                .gap(6.0)
                .px(8.0)
                .py(5.0)
                .radius(6.0)
                .fill(p.layer_01)
                .border(1.0, p.hairline)
                .child(
                    text(value)
                        .grow(1.0)
                        .min_w(0.0)
                        .font(theme::ts_mono(11.5))
                        .color(p.ink_muted)
                        .wrap(),
                )
                .child(
                    theme::ghost_pill_label(
                        format!("cp_field_{label}"),
                        Some(&icons::COPY),
                        "",
                        12.0,
                        false,
                        p.ink_dim,
                        p.ink_dim,
                        p,
                    )
                    .on_press(move |st: &mut OabRuneState, tx: &mut Tx| {
                        tx.copy(val_owned.clone());
                        st.push_toast(false, format!("已复制 {lbl_owned}"));
                    }),
                ),
        )
}
