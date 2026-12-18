use crate::state::{
    dormant_state, filter_sessions, matches_session_filter, parity_tooltip, session_exact_id,
    session_friendly_title, session_status_rank, session_wake_target, MatrixSortCol, PanelState,
    SessionQuickFilter, UiAction,
};
use crate::ui::theme;
use eframe::egui;
use egui_extras::{Column, TableBuilder};
use lucide_icons::Icon;
use oab_protocol::api::DiscoveredSession;
use tokio::sync::mpsc::UnboundedSender;

fn sort_sessions(list: &mut [DiscoveredSession], col: MatrixSortCol, asc: bool) {
    list.sort_by(|a, b| {
        let ord = match col {
            MatrixSortCol::State => session_status_rank(a)
                .cmp(&session_status_rank(b))
                .then_with(|| a.project_name.cmp(&b.project_name)),
            MatrixSortCol::Device => {
                let key_a = (
                    a.peer_id.is_some(),
                    a.peer_display_name
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .or(a.peer_id.as_deref())
                        .unwrap_or("")
                        .to_lowercase(),
                );
                let key_b = (
                    b.peer_id.is_some(),
                    b.peer_display_name
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .or(b.peer_id.as_deref())
                        .unwrap_or("")
                        .to_lowercase(),
                );
                key_a.cmp(&key_b)
            }
            MatrixSortCol::Project => a
                .project_name
                .to_lowercase()
                .cmp(&b.project_name.to_lowercase()),
            MatrixSortCol::Harness => a.harness.to_lowercase().cmp(&b.harness.to_lowercase()),
            MatrixSortCol::Name => session_friendly_title(a)
                .to_lowercase()
                .cmp(&session_friendly_title(b).to_lowercase()),
            MatrixSortCol::Pid => a.pid.unwrap_or(0).cmp(&b.pid.unwrap_or(0)),
        };
        if asc {
            ord
        } else {
            ord.reverse()
        }
    });
}

fn sortable_header(
    ui: &mut egui::Ui,
    label: &str,
    col: MatrixSortCol,
    current: &mut (MatrixSortCol, bool),
    p: &theme::Palette,
) {
    let arrow = if current.0 == col {
        if current.1 {
            " ↑"
        } else {
            " ↓"
        }
    } else {
        ""
    };
    let active = current.0 == col;
    if ui
        .add(theme::ghost_pill(
            egui::RichText::new(format!("{label}{arrow}"))
                .small()
                .strong()
                .color(if active { p.ink } else { p.ink_muted }),
            false,
            p,
        ))
        .clicked()
    {
        if active {
            current.1 = !current.1;
        } else {
            *current = (col, true);
        }
    }
}

pub fn render(ui: &mut egui::Ui, state: &mut PanelState, action_tx: &UnboundedSender<UiAction>) {
    let p = theme::palette(state.dark_mode);
    egui::CentralPanel::default()
        .frame(theme::canvas_frame(&p))
        .show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                // Soft rounded search box
                egui::Frame::new()
                    .fill(p.sidebar)
                    .stroke(egui::Stroke::new(1.0, p.hairline))
                    .corner_radius(egui::CornerRadius::same(8))
                    .inner_margin(egui::Margin::symmetric(9, 4))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.label(theme::ic_rich(Icon::Search, 13.0, p.ink_dim));
                            let resp = ui.add(
                                egui::TextEdit::singleline(&mut state.search_query)
                                    .frame(egui::Frame::NONE)
                                    .desired_width(220.0)
                                    .hint_text("搜索设备 / 项目 / PID / 备注"),
                            );
                            if state.focus_search_requested {
                                resp.request_focus();
                                state.focus_search_requested = false;
                            }
                            if !state.search_query.is_empty()
                                && ui
                                    .add(theme::ghost_pill(
                                        theme::ic_rich(Icon::X, 12.0, p.ink_dim),
                                        false,
                                        &p,
                                    ))
                                    .clicked()
                            {
                                state.search_query.clear();
                            }
                        });
                    });

                ui.add_space(6.0);
                ui.label(egui::RichText::new("Harness").small().color(p.ink_muted));
                egui::ComboBox::from_id_salt("matrix_harness_filter_combo")
                    .selected_text(&state.harness_filter)
                    .show_ui(ui, |ui| {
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
                            ui.selectable_value(&mut state.harness_filter, h.to_string(), h);
                        }
                    });

                ui.add_space(6.0);
                egui::ComboBox::from_id_salt("matrix_session_state_filter")
                    .selected_text(state.tree_filter_chip.label())
                    .show_ui(ui, |ui| {
                        for filter in [
                            SessionQuickFilter::All,
                            SessionQuickFilter::LiveOnly,
                            SessionQuickFilter::Sleeping,
                            SessionQuickFilter::DeepSleep,
                            SessionQuickFilter::PendingReply,
                            SessionQuickFilter::Recoverable,
                        ] {
                            ui.selectable_value(&mut state.tree_filter_chip, filter, filter.label());
                        }
                    });
                ui.add_space(6.0);
                theme::checkbox(ui, &mut state.include_dropped, "显示掉线 / 未桥接进程", &p)
                    .on_hover_text(parity_tooltip(
                        "GET /api/v1/sessions?includeDropped=true",
                        "find_sessions(includeDropped=true)",
                    ));
            });

            theme::soft_separator(ui, &p);

            let all = state.all_sessions();
            let pending = state.pending_agent_ids();
            let mut visible: Vec<DiscoveredSession> = filter_sessions(
                &all,
                &state.search_query,
                &state.harness_filter,
                state.include_dropped,
            )
            .into_iter()
            .filter(|s| matches_session_filter(s, state.tree_filter_chip, &pending))
            .cloned()
            .collect();

            sort_sessions(&mut visible, state.matrix_sort.0, state.matrix_sort.1);

            if visible.is_empty() {
                ui.vertical_centered(|ui| {
                    ui.add_space(80.0);
                    ui.label(
                        egui::RichText::new("当前没有匹配的会话进程")
                            .color(p.ink_muted),
                    );
                });
                return;
            }

            let dark_mode = state.dark_mode;
            let avail_h = ui.available_height();

            egui::ScrollArea::horizontal()
                .id_salt("oab_sessions_matrix_hscroll")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    TableBuilder::new(ui)
                        .id_salt("oab_sessions_matrix_table")
                        .striped(true)
                        .resizable(true)
                        .vscroll(true)
                        .min_scrolled_height(240.0)
                        .max_scroll_height(avail_h)
                        .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
                        .column(Column::initial(104.0).at_least(86.0))
                        .column(Column::initial(132.0).at_least(92.0))
                        .column(Column::initial(155.0).at_least(100.0).clip(true))
                        .column(Column::initial(105.0).at_least(80.0))
                        .column(Column::remainder().at_least(170.0).clip(true))
                        .column(Column::initial(74.0).at_least(60.0))
                        .column(Column::initial(276.0).at_least(250.0))
                        .header(32.0, |mut header| {
                            header.col(|ui| {
                                sortable_header(
                                    ui,
                                    "状态",
                                    MatrixSortCol::State,
                                    &mut state.matrix_sort,
                                    &p,
                                );
                            });
                            header.col(|ui| {
                                sortable_header(
                                    ui,
                                    "设备",
                                    MatrixSortCol::Device,
                                    &mut state.matrix_sort,
                                    &p,
                                );
                            });
                            header.col(|ui| {
                                sortable_header(
                                    ui,
                                    "项目",
                                    MatrixSortCol::Project,
                                    &mut state.matrix_sort,
                                    &p,
                                );
                            });
                            header.col(|ui| {
                                sortable_header(
                                    ui,
                                    "Harness",
                                    MatrixSortCol::Harness,
                                    &mut state.matrix_sort,
                                    &p,
                                );
                            });
                            header.col(|ui| {
                                sortable_header(
                                    ui,
                                    "会话名称 / 备注",
                                    MatrixSortCol::Name,
                                    &mut state.matrix_sort,
                                    &p,
                                );
                            });
                            header.col(|ui| {
                                sortable_header(
                                    ui,
                                    "PID",
                                    MatrixSortCol::Pid,
                                    &mut state.matrix_sort,
                                    &p,
                                );
                            });
                            header.col(|ui| {
                                ui.label(
                                    egui::RichText::new("操作")
                                        .small()
                                        .strong()
                                        .color(p.ink_muted),
                                );
                            });
                        })
                        .body(|body| {
                            body.rows(38.0, visible.len(), |mut row| {
                                let s = &visible[row.index()];
                                let exact_id = session_exact_id(s);
                                let title = session_friendly_title(s);
                                let is_remote = s.peer_id.is_some();

                                row.col(|ui| {
                                    theme::status_pill(ui, s, dark_mode, false);
                                });
                                row.col(|ui| {
                                    theme::device_tag(
                                        ui,
                                        s.peer_id.as_deref(),
                                        s.peer_display_name.as_deref(),
                                        dark_mode,
                                    );
                                });
                                row.col(|ui| {
                                    ui.label(&s.project_name).on_hover_text(&s.project_path);
                                });
                                row.col(|ui| {
                                    ui.label(
                                        egui::RichText::new(&s.harness_display)
                                            .strong()
                                            .color(p.ink),
                                    );
                                });
                                row.col(|ui| {
                                    let mut summary = title.clone();
                                    if let Some(rem) =
                                        s.remarks.as_deref().filter(|r| !r.trim().is_empty())
                                    {
                                        summary.push_str(&format!("  ·  {rem}"));
                                    }
                                    let resp = ui.label(summary);
                                    if let Some(reason) = &s.heal_reason {
                                        resp.on_hover_text(format!("诊断: {reason}"));
                                    }
                                });
                                row.col(|ui| {
                                    if let Some(pid) = s.pid {
                                        let chain_tip = if s.process_chain.is_empty() {
                                            format!("PID: {pid}")
                                        } else {
                                            s.process_chain
                                                .iter()
                                                .map(|p| format!("{}:{}", p.pid, p.exe_name))
                                                .collect::<Vec<_>>()
                                                .join(" → ")
                                        };
                                        ui.label(
                                            egui::RichText::new(pid.to_string())
                                                .monospace()
                                                .color(p.ink_muted),
                                        )
                                        .on_hover_text(chain_tip);
                                    } else {
                                        ui.label(egui::RichText::new("-").color(p.ink_dim));
                                    }
                                });
                                row.col(|ui| {
                                    if ui
                                        .add(theme::ghost_pill(
                                            theme::ic_job(Icon::MessageSquare, "对话", 11.5, p.accent),
                                            false,
                                            &p,
                                        ))
                                        .on_hover_text("跳转至工作台与该会话直聊")
                                        .clicked()
                                    {
                                        let acts = state.select_session_node(
                                            exact_id.clone(),
                                            s.short_id.clone(),
                                            s.peer_id.clone(),
                                        );
                                        for a in acts {
                                            let _ = action_tx.send(a);
                                        }
                                    }

                                    if let Some(eid) = &exact_id {
                                        if ui
                                            .add(theme::ghost_pill(
                                                theme::ic_rich(Icon::Copy, 12.0, p.ink_muted),
                                                false,
                                                &p,
                                            ))
                                            .on_hover_text(format!("复制精确寻址 ID: {eid}"))
                                            .clicked()
                                        {
                                            ui.ctx().copy_text(eid.clone());
                                            state.push_toast(false, format!("已复制 ID: {eid}"));
                                        }
                                    }

                                    if !is_remote {
                                        if let Some(eid) = &exact_id {
                                            if let Some(target) =
                                                session_wake_target(s, &state.backend_url)
                                            {
                                                let waking = state.is_waking(target);
                                                if ui
                                                    .add_enabled(!waking, theme::ghost_pill(
                                                        theme::ic_job(
                                                            Icon::Zap,
                                                            if waking { "唤醒中" } else { "唤醒" },
                                                            11.5,
                                                            p.accent,
                                                        ),
                                                        false, &p,
                                                    ))
                                                    .on_hover_text("仅恢复已打开会话的 OAB 收信，不启动客户端")
                                                    .clicked()
                                                {
                                                    if let Some(action) = state.begin_wake(target) {
                                                        let _ = action_tx.send(action);
                                                    }
                                                }
                                            }
                                            if s.healable && dormant_state(s).is_none()
                                                && ui
                                                    .add_enabled(state.supports("heal"), theme::ghost_pill(
                                                        theme::ic_job(
                                                            Icon::Zap,
                                                            "恢复",
                                                            11.5,
                                                            p.warning,
                                                        ),
                                                        false,
                                                        &p,
                                                    ))
                                                    .on_hover_text(parity_tooltip(
                                                        "POST /api/v1/heal {target}",
                                                        &format!("heal_session(target=\"{eid}\")"),
                                                    ))
                                                    .clicked()
                                            {
                                                let _ = action_tx.send(UiAction::HealOne {
                                                    target: eid.clone(),
                                                    identity: state.identity.clone(),
                                                });
                                            }

                                            if ui
                                                .add(theme::ghost_pill(
                                                    theme::ic_rich(Icon::Pencil, 12.0, p.ink_muted),
                                                    false,
                                                    &p,
                                                ))
                                                .on_hover_text(parity_tooltip(
                                                    "编辑名称/备注 · POST /api/v1/sessions/metadata",
                                                    &format!(
                                                        "manage_session(action=\"update\", target=\"{eid}\")"
                                                    ),
                                                ))
                                                .clicked()
                                            {
                                                state.request_edit_metadata(
                                                    eid.clone(),
                                                    s.short_id.clone(),
                                                    s.name.clone(),
                                                    s.remarks.clone(),
                                                );
                                            }
                                        }

                                        if s.agent_id.is_some() {
                                            if let Some(eid) = &exact_id {
                                                if ui
                                                    .add(theme::ghost_pill(
                                                        theme::ic_rich(Icon::Trash2, 12.0, p.danger),
                                                        false,
                                                        &p,
                                                    ))
                                                    .on_hover_text(parity_tooltip(
                                                        &format!(
                                                            "从 Hub 注销 · DELETE /api/v1/sessions/{eid}"
                                                        ),
                                                        &format!(
                                                            "manage_session(action=\"remove\", target=\"{eid}\")"
                                                        ),
                                                    ))
                                                    .clicked()
                                                {
                                                    state.request_remove_session(eid.clone(), title);
                                                }
                                            }
                                        }
                                    }
                                });
                            });
                        });
                });
        });
}
