use crate::state::{UiAction, WorkspaceTarget, pause_mark};
use crate::ui::app_state::{OabRuneState, Overlay};
use crate::ui::theme;
use rune::tok::motion;
use rune::{El, Key, ScrollSpec, Transition, Tx, Vec2, col, el, row, text};
use rune_kit::TextInput;
use rune_theme_opencode::icons;

pub fn switch_backend_from_draft(st: &mut OabRuneState) {
    st.sync_edits_to_panel();
    let next_url = crate::api_client::normalize_backend_url(&st.panel.backend_url_draft);
    if next_url.is_empty() {
        return;
    }
    match oab_sys::hub::resolve_backend(Some(next_url), None) {
        Ok(url) if url == st.panel.backend_url => {
            st.send_action(st.panel.refresh_action());
        }
        Ok(url) => {
            st.panel.switch_backend(url.clone());
            st.set_backend_draft(&url);
            st.send_action(UiAction::SwitchBackend(url));
        }
        Err(e) => {
            st.push_toast(true, format!("Hub 地址与当前配置不符：{e}"));
        }
    }
}

pub fn view_hub_popover(s: &OabRuneState) -> Option<El> {
    if s.open_overlay != Some(Overlay::Hub) {
        return None;
    }
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();

    let url_input = el().key("hub_popover_url_input").grow(1.0).min_w(0.0).child(
        TextInput::new(&s.backend_url_edit)
            .width(None)
            .placeholder("http://127.0.0.1:4999")
            .on_edit(|st: &mut OabRuneState| &mut st.backend_url_edit)
            .on_key_preview(|st: &mut OabRuneState, ev, _| {
                if st.backend_url_edit.is_composing() { return false; }
                if ev.key == Key::Enter {
                    switch_backend_from_draft(st);
                    return true;
                }
                false
            })
            .build(kit),
    );

    let mut card = col()
        .key("hub_popover_card")
        .w(400.0)
        .padding(14.0)
        .gap(8.0)
        .radius(10.0)
        .fill(p.elevated)
        .border(1.0, p.hairline_strong)
        .transition(theme::popover_anchored_transition(Vec2::new(0.15, 1.0), 0.0, 6.0))
        .on_press(|_: &mut OabRuneState| {})
        .child(
            row()
                .w_full()
                .center_y()
                .gap(6.0)
                .child(theme::ic(&icons::SERVER, 14.0, p.ink))
                .child(
                    text(format!(
                        "本机 Hub 连接 · {}",
                        oab_sys::hub::profile_name()
                    ))
                    .font(theme::ts_strong(13.5))
                    .color(p.ink),
                )
                .child(el().grow(1.0))
                .child(
                    text(format!("id: {}", s.panel.identity))
                        .font(theme::ts_mono(11.0))
                        .color(p.ink_dim),
                ),
        )
        .child(
            row()
                .w_full()
                .center_y()
                .gap(6.0)
                .child(url_input)
                .child(
                    theme::subtle_button("hub_switch_btn", None, "切换/重连", true, &p)
                        .on_press(|st: &mut OabRuneState| switch_backend_from_draft(st)),
                ),
        );

    if let Some(st) = &s.panel.status {
        card = card
            .child(theme::hairline_h(&p))
            .child(
                text(format!(
                    "v{} · 在线 {} · 替身 {} · 可恢复 {} · 待Attach {}",
                    st.version,
                    st.counts.online,
                    st.counts.surrogates,
                    st.counts.recoverable,
                    st.counts.needs_attach
                ))
                .font(theme::ts_body(12.0))
                .color(p.ink_muted)
                .wrap(),
            );
        if st.counts.sleeping != 0 || st.counts.deep_sleep != 0 {
            card = card.child(
                text(format!(
                    "本机休眠 {} · 深睡 {}",
                    st.counts.sleeping, st.counts.deep_sleep
                ))
                .font(theme::ts_body(12.0))
                .color(p.ink_muted),
            );
        }
        card = card.child(
            text(format!(
                "未桥接 {} · 待回 {} · 已归档 {} · WS {}",
                st.counts.unbridged,
                st.counts.pending_replies,
                st.counts.suppressed_conversations,
                st.counts.ws_connections
            ))
            .font(theme::ts_body(12.0))
            .color(p.ink_muted),
        );
        if let Some(sha) = st.hub_sha256.as_deref() {
            card = card.child(
                text(format!("SHA-256: {sha}"))
                    .font(theme::ts_mono(10.5))
                    .color(p.ink_dim)
                    .wrap(),
            );
        }
        if let Some(ts_addr) = &st.tailscale_listen_addr {
            card = card.child(
                text(format!("Tailscale 监听: {ts_addr}"))
                    .font(theme::ts_body(12.0))
                    .color(p.ink_muted),
            );
        }
        let mcp_ep = st.http_mcp_endpoint.clone();
        card = card.child(
            row()
                .w_full()
                .center_y()
                .gap(6.0)
                .child(
                    text(format!("HTTP MCP: {mcp_ep}"))
                        .grow(1.0)
                        .font(theme::ts_mono(11.0))
                        .color(p.ink_muted)
                        .wrap(),
                )
                .child(
                    theme::ghost_pill_label(
                        "hub_copy_mcp",
                        Some(&icons::COPY),
                        "",
                        12.0,
                        false,
                        p.ink_muted,
                        p.ink_muted,
                        &p,
                    )
                    .on_press(move |st: &mut OabRuneState, tx: &mut Tx| {
                        tx.copy(mcp_ep.clone());
                        st.push_toast(false, "已复制 HTTP MCP Endpoint");
                    }),
                ),
        );

        let mut ops = row().w_full().center_y().gap(6.0);
        if s.panel.supports("heal") {
            ops = ops.child(
                theme::subtle_button(
                    "hub_popover_heal",
                    Some(&icons::RESET),
                    "一键恢复",
                    true,
                    &p,
                )
                .on_press(|state: &mut OabRuneState| {
                    state.send_action(UiAction::HealAll {
                        identity: state.panel.identity.clone(),
                    });
                    state.close_overlay();
                }),
            );
        }
        if s.panel.supports("gc") {
            ops = ops.child(
                theme::subtle_button(
                    "hub_popover_gc",
                    Some(&icons::TRASH),
                    "清理 GC",
                    true,
                    &p,
                )
                .on_press(|state: &mut OabRuneState| {
                    state.close_overlay();
                    state.panel.request_run_gc();
                }),
            );
        }
        card = card.child(theme::hairline_h(&p)).child(ops);
    } else if s.panel.connection_error.is_some() {
        card = card.child(theme::hairline_h(&p)).child(
            text("尚未连接到后端服务，请确认 oab-server 已启动。")
                .font(theme::ts_body(12.0))
                .color(p.danger),
        );
    }

    card = theme::elevate(card, kit, &kit.elevation.overlay);
    let left_x = if s.sidebar_open { 14.0 } else { 18.0 };
    Some(
        col()
            .key("hub_popover_wrap")
            .absolute(left_x, 0.0)
            .h_full()
            .justify_end()
            .pb(64.0)
            .transition(Transition::none())
            .child(card),
    )
}

pub fn view_tailnet_popover(s: &OabRuneState) -> Option<El> {
    if s.open_overlay != Some(Overlay::Tailnet) {
        return None;
    }
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();

    let mut card = col()
        .key("tailnet_popover_card")
        .w(470.0)
        .max_h(420.0)
        .padding(14.0)
        .gap(8.0)
        .radius(10.0)
        .fill(p.elevated)
        .border(1.0, p.hairline_strong)
        .transition(theme::popover_anchored_transition(Vec2::new(0.15, 1.0), 0.0, 6.0))
        .on_press(|_: &mut OabRuneState| {})
        .child(
            row()
                .w_full()
                .center_y()
                .gap(6.0)
                .child(theme::ic(&icons::GLOBE, 13.5, p.ink))
                .child(
                    text("Tailscale 跨设备互联")
                        .font(theme::ts_strong(13.5))
                        .color(p.ink),
                )
                .child(el().grow(1.0))
                .child(
                    theme::subtle_button(
                        "tailnet_probe_btn",
                        Some(&icons::RESET),
                        "探测设备",
                        true,
                        &p,
                    )
                    .on_press(|st: &mut OabRuneState| {
                        st.send_action(UiAction::RefreshPeers {
                            identity: st.panel.identity.clone(),
                            force: true,
                        });
                    }),
                ),
        )
        .child(theme::hairline_h(&p));

    if let Some(note) = &s.panel.peer_notice {
        card = card.child(
            text(note)
                .font(theme::ts_body(12.0))
                .color(p.warning)
                .wrap(),
        );
    }

    if let Some(mesh) = &s.panel.mesh_status {
        card = card.child(
            text(format!(
                "状态: {} · 本机: {} · 监听: {}",
                mesh.backend_state,
                mesh.self_peer_id.as_deref().unwrap_or("-"),
                mesh.listen_addr.as_deref().unwrap_or("未绑定")
            ))
            .font(theme::ts_body(12.0))
            .color(p.ink_muted)
            .wrap(),
        );
        if let Some(det) = &mesh.detail {
            card = card.child(
                text(det)
                    .font(theme::ts_body(12.0))
                    .color(p.warning)
                    .wrap(),
            );
        }
        if mesh.peers.is_empty() {
            card = card.child(
                text("当前未发现 Tailnet 节点。")
                    .font(theme::ts_body(12.0))
                    .color(p.ink_dim),
            );
        } else {
            let mut rows = col().w_full().gap(4.0);
            for peer in &mesh.peers {
                let name = if peer.is_self {
                    format!("{} (本机)", peer.display_name)
                } else {
                    peer.display_name.clone()
                };
                let ip = peer
                    .tailscale_ips
                    .first()
                    .map(String::as_str)
                    .unwrap_or("-");
                let (st_txt, st_col) =
                    theme::peer_state_badge(&peer.bridge_state, s.panel.dark_mode);
                rows = rows.child(
                    row()
                        .w_full()
                        .center_y()
                        .gap(8.0)
                        .px(8.0)
                        .py(5.0)
                        .radius(6.0)
                        .fill(p.layer_01)
                        .child(
                            text(&name)
                                .grow(1.0)
                                .min_w(0.0)
                                .truncate()
                                .help_when_truncated(name.clone())
                                .font(theme::ts_body(12.0))
                                .color(p.ink),
                        )
                        .child(
                            text(ip)
                                .w(110.0)
                                .font(theme::ts_mono(11.5))
                                .color(p.ink_muted),
                        )
                        .child(text(st_txt).w(82.0).font(theme::ts_body(11.5)).color(st_col))
                        .child(
                            text(format!("{} 会话", peer.online_sessions))
                                .w(52.0)
                                .font(theme::ts_body(11.5))
                                .color(p.ink_dim),
                        ),
                );
            }
            card = card.child(
                col()
                    .w_full()
                    .max_h(240.0)
                    .scroll(ScrollSpec::default())
                    .child(rows),
            );
        }
    } else if s.panel.peer_notice.is_none() {
        card = card.child(
            text("正在获取 Tailscale 设备状态...")
                .font(theme::ts_body(12.0))
                .color(p.ink_dim),
        );
    }

    card = theme::elevate(card, kit, &kit.elevation.overlay);
    let left_x = if s.sidebar_open { 14.0 } else { 18.0 };
    Some(
        col()
            .key("tailnet_popover_wrap")
            .absolute(left_x, 0.0)
            .h_full()
            .justify_end()
            .pb(38.0)
            .transition(Transition::none())
            .child(card),
    )
}

pub fn view_thread_switcher(s: &OabRuneState) -> Option<El> {
    if s.open_overlay != Some(Overlay::ThreadSwitcher) {
        return None;
    }
    let Some(WorkspaceTarget::Session {
        exact_id: Some(eid),
        ..
    }) = &s.panel.workspace_target
    else {
        return None;
    };

    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let threads = s.panel.threads_for_agent(eid);

    let mut list = col().w_full().gap(3.0).child(
        theme::ghost_pill_label(
            "thread_pop_new",
            Some(&icons::PLUS),
            "开启全新 1:1 对话",
            12.0,
            s.panel.selected_conv_id.is_none(),
            p.accent,
            p.ink,
            &p,
        )
        .w_full()
        .on_press(|st: &mut OabRuneState| {
            st.sync_edits_to_panel();
            st.panel.start_new_1to1_conversation();
            st.sync_composer_draft();
            st.close_overlay();
        }),
    );

    if !threads.is_empty() {
        list = list.child(theme::hairline_h(&p));
        for th in threads {
            let cid = th.conversation_id.clone();
            let active = s.panel.selected_conv_id.as_deref() == Some(cid.as_str());
            let short: String = cid.chars().take(12).collect();
            let mut label = format!("#{short}");
            if let Some(cnt) = th.pending_count.filter(|&n| n > 0) {
                label.push_str(&format!(" · {cnt}待回"));
            }
            if let Some(control) = s.panel.pause_of(&cid) {
                label.push_str(&format!(" · {}", pause_mark(control)));
            }
            if th.suppressed.unwrap_or(false) {
                label.push_str(" (已归档)");
            }
            list = list.child(
                theme::ghost_pill_label(
                    format!("thread_opt_{cid}"),
                    if active { Some(&icons::CHECK) } else { None },
                    &label,
                    12.0,
                    active,
                    p.accent,
                    if active { p.ink } else { p.ink_muted },
                    &p,
                )
                .w_full()
                .on_press(move |st: &mut OabRuneState| {
                    st.sync_edits_to_panel();
                    st.panel.select_conversation(cid.clone());
                    st.send_action(UiAction::SelectConversation {
                        conv_id: cid.clone(),
                        include_suppressed: true,
                    });
                    st.sync_composer_draft();
                    st.close_overlay();
                }),
            );
        }
    }

    let mut card = col()
        .key("thread_switcher_popover")
        .w(280.0)
        .max_h(320.0)
        .padding(8.0)
        .radius(10.0)
        .fill(p.elevated)
        .border(1.0, p.hairline_strong)
        .transition(theme::popover_anchored_transition(Vec2::new(0.85, 0.0), 0.0, -6.0))
        .on_press(|_: &mut OabRuneState| {})
        .child(col().w_full().scroll(ScrollSpec::default()).child(list));
    card = theme::elevate(card, kit, &kit.elevation.overlay);

    Some(
        row()
            .key("thread_switcher_wrap")
            .absolute(0.0, 88.0)
            .w_full()
            .justify_end()
            .pr(if s.panel.inspector_open { 324.0 } else { 20.0 })
            .transition(Transition::none())
            .child(card),
    )
}

pub fn view_toasts(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let mut stack = col().key("oab_toast_stack").w(340.0).gap(6.0);

    for toast in &s.toasts {
        let accent = if toast.is_err { p.danger } else { p.success };
        let tid = toast.id;
        let mut card = row()
            .key(format!("toast_{tid}"))
            .w_full()
            .center_y()
            .gap(8.0)
            .px(12.0)
            .py(9.0)
            .radius(8.0)
            .fill(p.elevated)
            .border(1.0, theme::with_alpha(accent, 0.45))
            .transition(
                Transition::offset(0.0, 12.0)
                    .combined(Transition::opacity())
                    .hold_layout()
                    .springs(motion::pair::SNAP),
            )
            .motion(motion::REFLOW)
            .on_press(move |st: &mut OabRuneState| {
                st.toasts.retain(|t| t.id != tid);
            })
            .child(theme::ic(
                if toast.is_err {
                    &icons::WARNING
                } else {
                    &icons::CIRCLE_CHECK
                },
                14.0,
                accent,
            ))
            .child(
                text(&toast.message)
                    .grow(1.0)
                    .font(theme::ts_body(12.5))
                    .color(p.ink)
                    .wrap(),
            );
        card = theme::elevate(card, kit, &kit.elevation.floating);
        stack = stack.child(card);
    }

    stack
        .pin(None, None, Some(16.0), Some(16.0))
        .transition(Transition::none())
}
