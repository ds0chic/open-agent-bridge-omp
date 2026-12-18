pub mod connectors;
pub mod conversations;
pub mod modals;
pub mod sessions;
pub mod theme;
pub mod workspace;

use crate::state::{parity_tooltip, PanelState, PrimaryView, UiAction};
use eframe::egui;
use egui_commonmark::CommonMarkCache;
use egui_ltreeview::TreeViewState;
use lucide_icons::Icon;
use tokio::sync::mpsc::UnboundedSender;

/// Enables native-feeling 8-direction window resizing on frameless (`with_decorations(false)`) windows.
fn handle_frameless_resize(ctx: &egui::Context) {
    let is_maximized = ctx.input(|i| i.viewport().maximized.unwrap_or(false));
    if is_maximized {
        return;
    }
    let Some(outer_rect) = ctx.input(|i| i.viewport().inner_rect) else {
        return;
    };
    let size = outer_rect.size();
    let Some(pos) = ctx.input(|i| i.pointer.hover_pos()) else {
        return;
    };
    let margin = 5.0;
    let left = pos.x <= margin;
    let right = pos.x >= size.x - margin;
    let top = pos.y <= margin;
    let bottom = pos.y >= size.y - margin;

    let dir = match (left, right, top, bottom) {
        (true, false, true, false) => Some(egui::ResizeDirection::NorthWest),
        (false, true, true, false) => Some(egui::ResizeDirection::NorthEast),
        (true, false, false, true) => Some(egui::ResizeDirection::SouthWest),
        (false, true, false, true) => Some(egui::ResizeDirection::SouthEast),
        (true, false, false, false) => Some(egui::ResizeDirection::West),
        (false, true, false, false) => Some(egui::ResizeDirection::East),
        (false, false, true, false) => Some(egui::ResizeDirection::North),
        (false, false, false, true) => Some(egui::ResizeDirection::South),
        _ => None,
    };

    if let Some(d) = dir {
        let cursor = match d {
            egui::ResizeDirection::North | egui::ResizeDirection::South => {
                egui::CursorIcon::ResizeVertical
            }
            egui::ResizeDirection::East | egui::ResizeDirection::West => {
                egui::CursorIcon::ResizeHorizontal
            }
            egui::ResizeDirection::NorthWest | egui::ResizeDirection::SouthEast => {
                egui::CursorIcon::ResizeNwSe
            }
            egui::ResizeDirection::NorthEast | egui::ResizeDirection::SouthWest => {
                egui::CursorIcon::ResizeNeSw
            }
        };
        ctx.set_cursor_icon(cursor);
        if ctx.input(|i| i.pointer.primary_pressed()) {
            ctx.send_viewport_cmd(egui::ViewportCommand::BeginResize(d));
        }
    }
}

pub fn render_app(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    tree_state: &mut TreeViewState<u64>,
    md_cache: &mut CommonMarkCache,
    ime_state: &workspace::ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    let ctx = ui.ctx().clone();
    let p = theme::palette(state.dark_mode);
    handle_frameless_resize(&ctx);

    // 1. Unified Frameless Top Bar (replaces the separate Windows OS titlebar completely!)
    let top_bar_resp = egui::Panel::top("oab_top_bar")
        .exact_size(44.0)
        .frame(theme::topbar_frame(&p))
        .show_separator_line(false)
        .show(ui, |ui| {
            let bar_rect = ui.max_rect();
            let drag_resp = ui.interact(
                bar_rect,
                egui::Id::unique("oab_titlebar_drag_area"),
                egui::Sense::click_and_drag(),
            );
            if drag_resp.drag_started_by(egui::PointerButton::Primary) {
                ctx.send_viewport_cmd(egui::ViewportCommand::StartDrag);
            }
            if drag_resp.double_clicked() {
                let is_max = ctx.input(|i| i.viewport().maximized.unwrap_or(false));
                ctx.send_viewport_cmd(egui::ViewportCommand::Maximized(!is_max));
            }

            ui.horizontal_centered(|ui| {
                // Brand mark (subtle, clean)
                egui::Frame::new()
                    .fill(p.accent_soft)
                    .corner_radius(egui::CornerRadius::same(6))
                    .inner_margin(egui::Margin::symmetric(6, 3))
                    .show(ui, |ui| {
                        ui.add(
                            egui::Label::new(
                                egui::RichText::new("OAB")
                                    .size(11.5)
                                    .strong()
                                    .color(p.accent),
                            )
                            .selectable(false),
                        );
                    });

                // Local Hub Status Ghost Pill + Popup (colored live dot + quiet muted text)
                let maintenance = state.in_maintenance();
                let hub_offline = !maintenance && state.connection_error.is_some();
                let hub_dot_col = if maintenance {
                    p.info
                } else if hub_offline {
                    p.danger
                } else if state.hub_ready() {
                    p.success
                } else {
                    p.warning
                };
                let mut hub_job = egui::text::LayoutJob::default();
                let mut dot_fmt =
                    egui::TextFormat::simple(egui::FontId::proportional(10.0), hub_dot_col);
                dot_fmt.valign = egui::Align::Center;
                hub_job.append("● ", 0.0, dot_fmt);
                let mut txt_fmt = egui::TextFormat::simple(
                    egui::FontId::proportional(12.5),
                    if maintenance { p.info } else if hub_offline { p.danger } else { p.ink_muted },
                );
                txt_fmt.valign = egui::Align::Center;
                hub_job.append(
                    if maintenance {
                        "Hub 维护中 "
                    } else if hub_offline {
                        "Hub 离线 "
                    } else if state.hub_ready() {
                        "本机 Hub "
                    } else {
                        "连接中 "
                    },
                    0.0,
                    txt_fmt,
                );
                if let Some(id) = state.live_hub_id() {
                    hub_job.append(&format!("{id} "), 0.0,
                        egui::TextFormat::simple(egui::FontId::monospace(12.0), p.ink_muted));
                }
                let mut chev_fmt =
                    egui::TextFormat::simple(theme::lucide_font(11.5), p.ink_dim);
                chev_fmt.valign = egui::Align::Center;
                hub_job.append(&char::from(Icon::ChevronDown).to_string(), 0.0, chev_fmt);
                let hub_btn = ui.add(theme::ghost_pill(hub_job, false, &p));
                egui::Popup::from_toggle_button_response(&hub_btn)
                    .close_behavior(egui::PopupCloseBehavior::CloseOnClickOutside)
                    .width(370.0)
                    .show(|ui| {
                        ui.strong(format!("本机 Hub 连接与状态 · {}", oab_sys::hub::profile_name()));
                        ui.label(
                            egui::RichText::new(format!("命名空间 (identity): {}", state.identity))
                                .small()
                                .color(p.ink_muted),
                        );
                        ui.add_space(6.0);

                        ui.label(egui::RichText::new("后端服务地址").small().color(p.ink_muted));
                        ui.horizontal(|ui| {
                            let resp = ui.add(
                                egui::TextEdit::singleline(&mut state.backend_url_draft)
                                    .desired_width(245.0)
                                    .hint_text("http://127.0.0.1:4999"),
                            );
                            let do_switch = ui
                                .add(theme::subtle_button("切换/重连", &p))
                                .on_hover_text(parity_tooltip(
                                    "GET /api/v1/status + WS /api/v1/ws",
                                    "hub_status()",
                                ))
                                .clicked()
                                || (!ime_state.composing
                                    && !ime_state.had_ime_event_this_frame
                                    && resp.lost_focus()
                                    && ui.input(|i| i.key_pressed(egui::Key::Enter)));
                            if do_switch {
                                let next_url = crate::api_client::normalize_backend_url(&state.backend_url_draft);
                                if !next_url.is_empty() {
                                    match oab_sys::hub::resolve_backend(Some(next_url), None) {
                                        Ok(url) if url == state.backend_url => {
                                            let _ = action_tx.send(state.refresh_action());
                                        }
                                        Ok(url) => {
                                            state.switch_backend(url.clone());
                                            let _ = action_tx.send(UiAction::SwitchBackend(url));
                                        }
                                        Err(e) => state.push_toast(true, format!("Hub 地址与当前配置不符：{e}")),
                                    }
                                }
                            }
                        });

                        if let Some(st) = state.status.clone() {
                            theme::soft_separator(ui, &p);
                            ui.label(
                                egui::RichText::new(format!(
                                    "v{}  ·  在线 {}  ·  替身 {}  ·  可恢复 {}  ·  待Attach {}",
                                    st.version,
                                    st.counts.online,
                                    st.counts.surrogates,
                                    st.counts.recoverable,
                                    st.counts.needs_attach
                                ))
                                .small()
                                .color(p.ink_muted),
                            );
                            if let Some(sha) = st.hub_sha256.as_deref() {
                                ui.label(egui::RichText::new(format!("最近快照 · Hub SHA-256: {sha}"))
                                    .monospace().small().color(p.ink_muted));
                            }
                            if st.counts.sleeping != 0 || st.counts.deep_sleep != 0 {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "本机休眠 {}  ·  深睡 {}",
                                        st.counts.sleeping, st.counts.deep_sleep
                                    ))
                                    .small()
                                    .color(p.ink_muted),
                                );
                            }
                            ui.label(
                                egui::RichText::new(format!(
                                    "未桥接 {}  ·  待回 {}  ·  已归档 {}  ·  WS {}",
                                    st.counts.unbridged,
                                    st.counts.pending_replies,
                                    st.counts.suppressed_conversations,
                                    st.counts.ws_connections
                                ))
                                .small()
                                .color(p.ink_muted),
                            );
                            if let Some(ts_addr) = &st.tailscale_listen_addr {
                                ui.label(
                                    egui::RichText::new(format!("Tailscale 监听: {ts_addr}"))
                                        .small()
                                        .color(p.ink_muted),
                                );
                            }
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "HTTP MCP: {}",
                                        st.http_mcp_endpoint
                                    ))
                                    .small()
                                    .monospace()
                                    .color(p.ink_muted),
                                );
                                if ui
                                    .add(theme::ghost_pill(
                                        theme::ic_rich(Icon::Copy, 13.0, p.ink_muted),
                                        false,
                                        &p,
                                    ))
                                    .on_hover_text("复制 HTTP MCP 地址")
                                    .clicked()
                                {
                                    ui.ctx().copy_text(st.http_mcp_endpoint.clone());
                                    state.push_toast(false, "已复制 HTTP MCP Endpoint");
                                }
                            });
                        } else if hub_offline {
                            theme::soft_separator(ui, &p);
                            ui.colored_label(p.danger, "尚未连接到后端服务，请确认 oab-server 已启动。");
                        }
                    });

                // Tailnet Ghost Pill + Popup
                let ready_peers = state.ready_peer_count();
                let total_other_peers = state
                    .mesh_status
                    .as_ref()
                    .map(|m| m.peers.iter().filter(|p| !p.is_self).count())
                    .unwrap_or(0);
                let ts_text = if state.peer_notice.is_some() {
                    "Tailnet 未更新".to_string()
                } else if let Some(mesh) = &state.mesh_status {
                    if !mesh.enabled || mesh.backend_state == "Disabled" {
                        "Tailnet 已禁用".to_string()
                    } else if mesh.backend_state == "Running" {
                        format!("Tailnet {ready_peers}/{total_other_peers}")
                    } else {
                        format!("Tailnet {}", mesh.backend_state)
                    }
                } else {
                    format!("Tailnet {ready_peers}")
                };
                let ts_col = if state.peer_notice.is_some() {
                    p.warning
                } else if ready_peers > 0 { p.info } else { p.ink_muted };
                let ts_btn = ui.add(theme::ghost_pill(
                    theme::ic_chevron_job(Icon::Globe, &ts_text, 12.5, ts_col, ts_col, p.ink_dim),
                    false,
                    &p,
                ));
                egui::Popup::from_toggle_button_response(&ts_btn)
                    .close_behavior(egui::PopupCloseBehavior::CloseOnClickOutside)
                    .width(470.0)
                    .show(|ui| {
                        ui.horizontal(|ui| {
                            ui.label(theme::ic_job(
                                Icon::Globe,
                                "Tailscale 跨设备互联",
                                13.5,
                                p.ink,
                            ));
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui
                                        .add(theme::subtle_button(
                                            theme::ic_job(Icon::RefreshCw, "探测设备", 12.5, p.ink),
                                            &p,
                                        ))
                                        .on_hover_text(parity_tooltip(
                                            "GET /api/v1/peers?refresh=true",
                                            "list_peers(refresh=true)",
                                        ))
                                        .clicked()
                                    {
                                        let _ = action_tx.send(UiAction::RefreshPeers {
                                            identity: state.identity.clone(),
                                            force: true,
                                        });
                                    }
                                },
                            );
                        });
                        theme::soft_separator(ui, &p);
                        if let Some(note) = &state.peer_notice {
                            ui.colored_label(p.warning, note);
                        }
                        if let Some(mesh) = &state.mesh_status {
                            ui.label(
                                egui::RichText::new(format!(
                                    "状态: {}  ·  本机: {}  ·  监听: {}",
                                    mesh.backend_state,
                                    mesh.self_peer_id.as_deref().unwrap_or("-"),
                                    mesh.listen_addr.as_deref().unwrap_or("未绑定")
                                ))
                                .small()
                                .color(p.ink_muted),
                            );
                            if let Some(det) = &mesh.detail {
                                ui.label(egui::RichText::new(det).small().color(p.warning));
                            }
                            ui.add_space(6.0);
                            if mesh.peers.is_empty() {
                                ui.label(
                                    egui::RichText::new("当前未发现 Tailnet 节点。")
                                        .small()
                                        .color(p.ink_dim),
                                );
                            } else {
                                egui::Grid::new("tailnet_peers_popup_grid")
                                    .striped(true)
                                    .spacing([12.0, 5.0])
                                    .show(ui, |ui| {
                                        ui.label(egui::RichText::new("设备").small().color(p.ink_dim));
                                        ui.label(egui::RichText::new("peerId").small().color(p.ink_dim));
                                        ui.label(egui::RichText::new("IP").small().color(p.ink_dim));
                                        ui.label(egui::RichText::new("状态").small().color(p.ink_dim));
                                        ui.label(egui::RichText::new("会话").small().color(p.ink_dim));
                                        ui.end_row();

                                        for peer in &mesh.peers {
                                            let name = if peer.is_self {
                                                format!("{} (本机)", peer.display_name)
                                            } else {
                                                peer.display_name.clone()
                                            };
                                            ui.label(name);
                                            ui.monospace(&peer.peer_id);
                                            ui.monospace(
                                                peer.tailscale_ips
                                                    .first()
                                                    .map(String::as_str)
                                                    .unwrap_or("-"),
                                            );
                                            let (st_txt, st_col) = theme::peer_state_badge(
                                                &peer.bridge_state,
                                                state.dark_mode,
                                            );
                                            ui.colored_label(st_col, st_txt);
                                            ui.label(peer.online_sessions.to_string());
                                            ui.end_row();
                                        }
                                    });
                            }
                        } else if state.peer_notice.is_none() {
                            ui.label(
                                egui::RichText::new("正在获取 Tailscale 设备状态...")
                                    .small()
                                    .color(p.ink_dim),
                            );
                        }
                    });

                theme::vertical_hairline(ui, &p, 18.0);

                // Segmented Primary Navigation (quiet Linear pill track — no neon blue blocks!)
                let total_sess = state.sessions.len() + state.remote_sessions.len();
                egui::Frame::new()
                    .fill(if state.dark_mode {
                        p.canvas
                    } else {
                        p.hover_fill
                    })
                    .corner_radius(egui::CornerRadius::same(8))
                    .inner_margin(egui::Margin::same(2))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 2.0;
                            let matrix_lbl = format!("进程矩阵 ({total_sess})");
                            let tabs = [
                                (PrimaryView::Workspace, Icon::MessageSquare, "工作台"),
                                (PrimaryView::Matrix, Icon::LayoutGrid, matrix_lbl.as_str()),
                                (PrimaryView::Connectors, Icon::Plug, "接入中心"),
                            ];
                            for (view, icon, lbl) in tabs {
                                let active = state.primary_view == view;
                                let btn_fill = if active {
                                    if state.dark_mode {
                                        p.active_fill
                                    } else {
                                        p.elevated
                                    }
                                } else {
                                    egui::Color32::TRANSPARENT
                                };
                                let txt_col = if active { p.ink } else { p.ink_muted };
                                let ic_col = if active { p.ink } else { p.ink_dim };
                                if ui
                                    .add(
                                        egui::Button::new(theme::ic_job_split(
                                            icon, lbl, 12.5, ic_col, txt_col,
                                        ))
                                        .fill(btn_fill)
                                        .stroke(egui::Stroke::NONE)
                                        .corner_radius(egui::CornerRadius::same(6)),
                                    )
                                    .clicked()
                                {
                                    state.primary_view = view;
                                }
                            }
                        });
                    });

                // Right Side: Subtle Tool Icon Buttons + Integrated Frameless Window Controls (— □ ×)
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = 3.0;

                    // Close Button (subtle until hovered, turns crisp red on hover)
                    let close_btn = ui.add(
                        egui::Button::new(theme::ic_rich(Icon::X, 14.0, p.ink_muted))
                            .fill(egui::Color32::TRANSPARENT)
                            .stroke(egui::Stroke::NONE)
                            .min_size(egui::vec2(30.0, 26.0))
                            .corner_radius(egui::CornerRadius::same(6)),
                    );
                    if close_btn.hovered() {
                        ui.painter().rect_filled(
                            close_btn.rect,
                            egui::CornerRadius::same(6),
                            p.danger,
                        );
                        ui.painter().text(
                            close_btn.rect.center(),
                            egui::Align2::CENTER_CENTER,
                            char::from(Icon::X).to_string(),
                            theme::lucide_font(14.0),
                            egui::Color32::WHITE,
                        );
                    }
                    if close_btn.on_hover_text("关闭窗口").clicked() {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                    }

                    // Maximize / Restore Button
                    let is_max = ctx.input(|i| i.viewport().maximized.unwrap_or(false));
                    let max_icon = if is_max { Icon::Minimize2 } else { Icon::Square };
                    if ui
                        .add(
                            theme::ghost_pill(
                                theme::ic_rich(max_icon, 12.5, p.ink_muted),
                                false,
                                &p,
                            )
                            .min_size(egui::vec2(28.0, 26.0)),
                        )
                        .on_hover_text(if is_max { "还原窗口" } else { "最大化窗口" })
                        .clicked()
                    {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Maximized(!is_max));
                    }

                    // Minimize Button
                    if ui
                        .add(
                            theme::ghost_pill(
                                theme::ic_rich(Icon::Minus, 13.5, p.ink_muted),
                                false,
                                &p,
                            )
                            .min_size(egui::vec2(28.0, 26.0)),
                        )
                        .on_hover_text("最小化窗口")
                        .clicked()
                    {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
                    }

                    theme::vertical_hairline(ui, &p, 16.0);

                    // Theme Toggle Icon
                    let theme_ic = if state.dark_mode {
                        Icon::Sun
                    } else {
                        Icon::Moon
                    };
                    if ui
                        .add(
                            theme::ghost_pill(
                                theme::ic_rich(theme_ic, 14.0, p.ink_muted),
                                false,
                                &p,
                            )
                            .min_size(egui::vec2(28.0, 26.0)),
                        )
                        .on_hover_text(if state.dark_mode {
                            "切换至浅色主题"
                        } else {
                            "切换至深色主题"
                        })
                        .clicked()
                    {
                        state.dark_mode = !state.dark_mode;
                    }

                    // Refresh Icon
                    if ui
                        .add(
                            theme::ghost_pill(
                                theme::ic_rich(Icon::RefreshCw, 13.5, p.ink_muted),
                                false,
                                &p,
                            )
                            .min_size(egui::vec2(28.0, 26.0)),
                        )
                        .on_hover_text(parity_tooltip(
                            "刷新状态与设备 (Ctrl+R) · GET /api/v1/status?includeSessions=true + /conversations",
                            "hub_status() + find_sessions() + channel_inbox()",
                        ))
                        .clicked()
                    {
                        let _ = action_tx.send(state.refresh_action());
                        let _ = action_tx.send(UiAction::RefreshPeers {
                            identity: state.identity.clone(),
                            force: false,
                        });
                    }

                    // GC Icon
                    if ui
                        .add_enabled(
                            state.supports("gc"),
                            theme::ghost_pill(
                                theme::ic_rich(Icon::BrushCleaning, 13.5, p.ink_muted),
                                false,
                                &p,
                            )
                            .min_size(egui::vec2(28.0, 26.0)),
                        )
                        .on_disabled_hover_text("当前 Hub 未开放清理功能")
                        .on_hover_text(parity_tooltip(
                            "清理陈旧残留 (GC) · POST /api/v1/gc",
                            "heal_session(gc=true)",
                        ))
                        .clicked()
                    {
                        state.request_run_gc();
                    }

                    // Heal Button (quiet ghost icon; lights up amber badge only when recoverable > 0)
                    let recov = state
                        .status
                        .as_ref()
                        .map(|s| s.counts.recoverable)
                        .unwrap_or(0);
                    let heal_btn = if recov > 0 {
                        theme::ghost_pill(
                            theme::ic_job(Icon::Zap, &format!("自愈 ({recov})"), 12.5, p.warning),
                            false,
                            &p,
                        )
                        .min_size(egui::vec2(28.0, 26.0))
                    } else {
                        theme::ghost_pill(
                            theme::ic_rich(Icon::Zap, 13.5, p.ink_muted),
                            false,
                            &p,
                        )
                        .min_size(egui::vec2(28.0, 26.0))
                    };
                    if ui
                        .add_enabled(state.supports("heal"), heal_btn)
                        .on_disabled_hover_text("当前 Hub 未开放恢复功能")
                        .on_hover_text(parity_tooltip(
                            "一键恢复掉线会话 · POST /api/v1/heal {all:true}",
                            "heal_session(all=true)",
                        ))
                        .clicked()
                    {
                        let _ = action_tx.send(UiAction::HealAll {
                            identity: state.identity.clone(),
                        });
                    }
                });
            });
        });
    theme::paint_rect_bottom_hairline(ui, top_bar_resp.response.rect, &p);

    // Never turn a planned maintenance response into a disconnect alarm.
    if state.in_maintenance() || state.connection_error.is_some() {
        let maintenance = state.in_maintenance();
        let color = if maintenance { p.info } else { p.danger };
        let banner_resp = egui::Panel::top("oab_connection_banner")
            .frame(
                egui::Frame::new()
                    .fill(egui::Color32::from_rgba_unmultiplied(
                        color.r(),
                        color.g(),
                        color.b(),
                        28,
                    ))
                    .inner_margin(egui::Margin::symmetric(14, 7)),
            )
            .show_separator_line(false)
            .show(ui, |ui| {
                ui.horizontal_wrapped(|ui| {
                    if maintenance {
                        ui.label(theme::ic_job(
                            Icon::RefreshCw,
                            "Hub 维护/重启中。草稿已保留，恢复后自动刷新，不会自动重发。",
                            13.0,
                            color,
                        ));
                    } else if let Some(detail) = &state.connection_error {
                        ui.label(theme::ic_job(
                            Icon::TriangleAlert,
                            &format!("后端未同步 {} · {detail}", state.backend_url),
                            13.0,
                            color,
                        ));
                        if ui
                            .add(theme::subtle_button(
                                theme::ic_job(Icon::RefreshCw, "立即重试", 12.5, p.ink),
                                &p,
                            ))
                            .clicked()
                        {
                            let _ = action_tx.send(state.refresh_action());
                        }
                    }
                });
            });
        theme::paint_rect_bottom_hairline(ui, banner_resp.response.rect, &p);
    }

    // 3. Main View Content
    match state.primary_view {
        PrimaryView::Workspace => {
            workspace::render(ui, state, tree_state, md_cache, ime_state, action_tx);
        }
        PrimaryView::Matrix => {
            sessions::render(ui, state, action_tx);
        }
        PrimaryView::Connectors => {
            connectors::render(ui, state, action_tx);
        }
    }

    // 4. Modal Overlay
    modals::render_active_modal(&ctx, state, ime_state, action_tx);

    // 5. Crisp 1px outer border around frameless window when not maximized
    let is_max = ctx.input(|i| i.viewport().maximized.unwrap_or(false));
    if !is_max {
        let screen = ctx.content_rect();
        ctx.layer_painter(egui::LayerId::new(
            egui::Order::Foreground,
            egui::Id::unique("oab_window_border"),
        ))
        .rect_stroke(
            screen,
            egui::CornerRadius::ZERO,
            egui::Stroke::new(1.0, p.hairline_strong),
            egui::StrokeKind::Inside,
        );
    }
}
