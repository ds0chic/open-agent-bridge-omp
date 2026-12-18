use crate::state::{
    dormant_state, filter_workspace_tree_sessions, group_sessions_by_device, session_is_sendable,
    session_wake_target,
    is_panel_1to1_entry, parity_tooltip, session_exact_id, session_friendly_title, ActiveModal,
    PanelState, PrimaryView, SessionQuickFilter, UiAction, WorkspaceRequest, WorkspaceTarget, PAGE_SIZE,
};
use crate::ui::{conversations, theme};
use eframe::egui;
use egui_commonmark::CommonMarkCache;
use egui_ltreeview::{Action as TreeAction, NodeBuilder, TreeView, TreeViewState};
use lucide_icons::Icon;
use oab_protocol::api::{BridgeState, DiscoveredSession, ReplyRequest, SendRequest};
use std::collections::HashMap;
use tokio::sync::mpsc::UnboundedSender;

#[derive(Default)]
pub struct ImeGuardState {
    pub composing: bool,
    pub had_ime_event_this_frame: bool,
    pub last_focused: Option<egui::Id>,
}

impl ImeGuardState {
    pub fn begin_frame(&mut self, ctx: &egui::Context) {
        self.had_ime_event_this_frame = false;
        let cur_focused = ctx.memory(|m| m.focused());
        if cur_focused != self.last_focused {
            self.composing = false;
            self.last_focused = cur_focused;
        }
        ctx.input(|i| {
            for ev in &i.events {
                match ev {
                    egui::Event::Ime(ime) => match ime {
                        egui::ImeEvent::Preedit { text, .. } => {
                            if !text.is_empty() {
                                self.composing = true;
                                self.had_ime_event_this_frame = true;
                            } else if self.composing {
                                self.composing = false;
                                self.had_ime_event_this_frame = true;
                            }
                        }
                        egui::ImeEvent::Commit(text) => {
                            if !text.is_empty() || self.composing {
                                self.had_ime_event_this_frame = true;
                            }
                            self.composing = false;
                        }
                        _ => {
                            self.composing = false;
                        }
                    },
                    egui::Event::PointerButton { pressed: true, .. } | egui::Event::Text(_) => {
                        self.composing = false;
                    }
                    _ => {}
                }
            }
        });
    }
}

#[derive(Clone)]
enum NavNodeAction {
    Session {
        exact_id: Option<String>,
        short_id: String,
        peer_id: Option<String>,
    },
    Broadcast,
    Conversation(String),
}

fn tree_session_node_id(peer_id: Option<&str>, short_id: &str, exact_id: Option<&str>) -> u64 {
    egui::Id::unique((
        "tree_sess",
        peer_id.unwrap_or("local"),
        exact_id.unwrap_or(short_id),
    ))
    .value()
}

fn tree_broadcast_node_id() -> u64 {
    egui::Id::unique("tree_broadcast_local").value()
}

fn tree_conv_node_id(conv_id: &str) -> u64 {
    egui::Id::unique(("tree_conv", conv_id)).value()
}

fn active_tree_node_id(target: Option<&WorkspaceTarget>) -> Option<u64> {
    match target? {
        WorkspaceTarget::Session {
            exact_id,
            short_id,
            peer_id,
        } => Some(tree_session_node_id(
            peer_id.as_deref(),
            short_id,
            exact_id.as_deref(),
        )),
        WorkspaceTarget::Broadcast => Some(tree_broadcast_node_id()),
        WorkspaceTarget::Conversation { conversation_id } => Some(tree_conv_node_id(conversation_id)),
    }
}

pub fn render(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    tree_state: &mut TreeViewState<u64>,
    md_cache: &mut CommonMarkCache,
    ime_state: &ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    let p = theme::palette(state.dark_mode);

    let expected_opt = active_tree_node_id(state.workspace_target.as_ref());
    if state.last_synced_tree_node_id != expected_opt {
        state.last_synced_tree_node_id = expected_opt;
        if let Some(expected_id) = expected_opt {
            if tree_state.selected().first().copied() != Some(expected_id) {
                tree_state.set_one_selected(expected_id);
            }
        }
    }

    let total_w = ui.available_width();
    let side_max = (total_w * 0.34).clamp(240.0, 420.0);

    // 1. Left Resizable Navigation Sidebar (soft tonal separation + hairline border)
    let left_resp = egui::Panel::left("workspace_nav")
        .frame(theme::sidebar_frame(&p, true, false))
        .show_separator_line(false)
        .resizable(true)
        .default_size(274.0)
        .min_size(215.0)
        .max_size(side_max)
        .show(ui, |ui| {
            render_left_nav(ui, state, &p, tree_state, action_tx);
        });
    theme::paint_rect_right_hairline(ui, left_resp.response.rect, &p);

    // 2. Right Animated Collapsible Inspector Drawer
    let prev_open = state.inspector_open;
    let mut open_flag = prev_open;
    if let Some(right_resp) = egui::Panel::right("workspace_inspector")
        .frame(theme::sidebar_frame(&p, false, true))
        .show_separator_line(false)
        .resizable(true)
        .default_size(300.0)
        .min_size(240.0)
        .max_size(side_max)
        .show_collapsible(ui, &mut open_flag, |ui| {
            render_right_inspector(ui, state, &p);
        })
    {
        theme::paint_rect_left_hairline(ui, right_resp.response.rect, &p);
    }
    if state.inspector_open == prev_open {
        state.inspector_open = open_flag;
    }

    // 3. Center Canvas
    let center_panel = if state.workspace_target.is_some() {
        egui::CentralPanel::default().frame(egui::Frame::new().fill(p.canvas))
    } else {
        egui::CentralPanel::default().frame(theme::canvas_frame(&p))
    };
    center_panel.show(ui, |ui| {
        render_center_workspace(ui, state, &p, md_cache, ime_state, action_tx);
    });
}

fn render_left_nav(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    p: &theme::Palette,
    tree_state: &mut TreeViewState<u64>,
    action_tx: &UnboundedSender<UiAction>,
) {
    // Rounded soft search bar
    egui::Frame::new()
        .fill(if state.dark_mode {
            p.canvas
        } else {
            p.elevated
        })
        .stroke(egui::Stroke::new(1.0, p.hairline))
        .corner_radius(egui::CornerRadius::same(8))
        .inner_margin(egui::Margin::symmetric(9, 5))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(theme::ic_rich(Icon::Search, 13.0, p.ink_dim));
                let search_id = egui::Id::unique("workspace_search_input");
                let query_empty = state.search_query.is_empty();
                let avail_w = ui.available_width();
                let resp = ui.add(
                    egui::TextEdit::singleline(&mut state.search_query)
                        .id(search_id)
                        .frame(egui::Frame::NONE)
                        .desired_width(if query_empty {
                            avail_w
                        } else {
                            (avail_w - 22.0).max(60.0)
                        })
                        .hint_text("搜索设备 / 项目 / 会话 (Ctrl+F)"),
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
                            p,
                        ))
                        .on_hover_text("清空搜索")
                        .clicked()
                {
                    state.search_query.clear();
                }
            });
        });

    ui.add_space(6.0);

    // Quiet Segmented Quick Filter Chips (neutral active fill, never screaming blue)
    let pending_cnt = state
        .status
        .as_ref()
        .map(|s| s.counts.pending_replies)
        .unwrap_or(0);
    let recov_cnt = state
        .status
        .as_ref()
        .map(|s| s.counts.recoverable + s.counts.needs_attach)
        .unwrap_or(0);

    ui.horizontal_wrapped(|ui| {
        ui.spacing_mut().item_spacing.x = 3.0;
        let chips = [
            (SessionQuickFilter::All, "全部".to_string()),
            (SessionQuickFilter::LiveOnly, "在线".to_string()),
            (SessionQuickFilter::Sleeping, "休眠".to_string()),
            (SessionQuickFilter::DeepSleep, "深睡".to_string()),
            (
                SessionQuickFilter::PendingReply,
                if pending_cnt > 0 {
                    format!("待回 {pending_cnt}")
                } else {
                    "待回".into()
                },
            ),
            (
                SessionQuickFilter::Recoverable,
                if recov_cnt > 0 {
                    format!("可恢复 {recov_cnt}")
                } else {
                    "可恢复".into()
                },
            ),
        ];
        for (chip, lbl) in chips {
            let active = state.tree_filter_chip == chip;
            if ui
                .add(theme::ghost_pill(
                    egui::RichText::new(lbl)
                        .size(12.0)
                        .color(if active { p.ink } else { p.ink_muted }),
                    active,
                    p,
                ))
                .clicked()
            {
                state.tree_filter_chip = chip;
            }
        }
    });

    theme::soft_separator(ui, p);

    let combined = state.all_sessions();
    let pending_agents = state.pending_agent_ids();
    let filtered = filter_workspace_tree_sessions(
        &combined,
        &state.search_query,
        state.tree_filter_chip,
        &pending_agents,
    );
    let owned_filtered: Vec<DiscoveredSession> = filtered.into_iter().cloned().collect();
    let local_host = state.local_display_hostname();
    let device_groups = group_sessions_by_device(&local_host, &owned_filtered);

    let local_live_count = state
        .sessions
        .iter()
        .filter(|s| {
            session_is_sendable(s)
                && s.agent_id.as_deref().is_some_and(|aid| aid != "oab-panel")
        })
        .count();
    let conv_entries = state.conversations.clone();
    let dark_mode = state.dark_mode;
    let is_searching = !state.search_query.trim().is_empty();

    let mut node_map: HashMap<u64, NavNodeAction> = HashMap::new();
    let mut trigger_clear_all = false;

    // Pinned clean bottom footer inside sidebar
    egui::Panel::bottom("workspace_nav_footer")
        .frame(
            egui::Frame::new()
                .fill(p.sidebar)
                .inner_margin(egui::Margin {
                    left: 0,
                    right: 0,
                    top: 8,
                    bottom: 2,
                }),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            theme::soft_separator(ui, p);
            ui.horizontal_wrapped(|ui| {
                let pend_changed = theme::checkbox(
                    ui,
                    &mut state.pending_only,
                    egui::RichText::new("仅待回").small().color(p.ink_muted),
                    p,
                )
                .changed();
                let arch_changed = theme::checkbox(
                    ui,
                    &mut state.include_suppressed,
                    egui::RichText::new("含归档").small().color(p.ink_muted),
                    p,
                )
                .on_hover_text(parity_tooltip(
                    "GET /api/v1/conversations?includeSuppressed=true",
                    "channel_inbox(includeSuppressed=true)",
                ))
                .changed();
                if pend_changed || arch_changed {
                    state.conversation_offset = 0;
                    let _ = action_tx.send(state.refresh_action());
                }

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .add(theme::ghost_pill(
                            theme::ic_job(Icon::Trash2, "归档全部", 11.5, p.ink_dim),
                            false,
                            p,
                        ))
                        .on_hover_text(parity_tooltip(
                            "POST /api/v1/conversations/{id}/suppress (all active)",
                            "channel_clear(all=true)",
                        ))
                        .clicked()
                    {
                        trigger_clear_all = true;
                    }
                });
            });

            if state.conversation_offset > 0 || state.conversations.len() == PAGE_SIZE as usize {
                ui.horizontal(|ui| {
                    if state.conversation_offset > 0
                        && ui
                            .add(theme::ghost_pill(
                                theme::ic_job(Icon::ChevronLeft, "上一页", 11.5, p.ink_muted),
                                false,
                                p,
                            ))
                            .clicked()
                    {
                        state.conversation_offset =
                            state.conversation_offset.saturating_sub(PAGE_SIZE);
                        let _ = action_tx.send(state.refresh_action());
                    }
                    if state.conversations.len() == PAGE_SIZE as usize
                        && ui
                            .add(theme::ghost_pill(
                                theme::ic_job(Icon::ChevronRight, "加载更多", 11.5, p.ink_muted),
                                false,
                                p,
                            ))
                            .clicked()
                    {
                        state.conversation_offset =
                            state.conversation_offset.saturating_add(PAGE_SIZE);
                        let _ = action_tx.send(state.refresh_action());
                    }
                });
            }
        });

    egui::ScrollArea::vertical()
        .id_salt("workspace_left_tree_scroll")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            let tree_max_w = ui.available_width();
            let (_resp, actions) = TreeView::new(egui::Id::unique("oab_workspace_ltree"))
                .override_indent(Some(13.0))
                .default_node_height(Some(25.0))
                .allow_drag_and_drop(false)
                .allow_multi_selection(false)
                .fill_available_height(false)
                .max_width(tree_max_w)
                .show_state(ui, tree_state, |builder| {
                    for dev in &device_groups {
                        let dev_id = egui::Id::unique((
                            "tree_dev",
                            dev.peer_id.as_deref().unwrap_or("local"),
                        ))
                        .value();
                        let dev_icon = if dev.is_local {
                            Icon::Monitor
                        } else {
                            Icon::Globe
                        };
                        let sess_total: usize = dev.projects.iter().map(|pr| pr.sessions.len()).sum();
                        let dev_lbl = format!("{}  ({sess_total})", dev.display_name);

                        let dev_open = builder.node(
                            NodeBuilder::dir(dev_id)
                                .default_open(true)
                                .label(theme::ic_job_split(
                                    dev_icon,
                                    &dev_lbl,
                                    12.5,
                                    p.ink_muted,
                                    p.ink,
                                )),
                        );
                        if dev_open {
                            if dev.projects.is_empty() {
                                let empty_id = egui::Id::unique((
                                    "tree_dev_empty",
                                    dev.peer_id.as_deref().unwrap_or("local"),
                                ))
                                .value();
                                builder.node(
                                    NodeBuilder::leaf(empty_id).label(
                                        egui::RichText::new("当前筛选无会话")
                                            .small()
                                            .color(p.ink_dim),
                                    ),
                                );
                            }

                            // Collect bare Unbridged-only processes into a single collapsible bucket
                            // so they don't spam 2-line fake project folders at the top of the tree!
                            let mut unbridged_bucket: Vec<&DiscoveredSession> = Vec::new();
                            let mut has_active_projects = false;

                            for proj in &dev.projects {
                                let all_unbridged = proj
                                    .sessions
                                    .iter()
                                    .all(|s| s.bridge_state == BridgeState::Unbridged);
                                if all_unbridged {
                                    unbridged_bucket.extend(proj.sessions.iter().copied());
                                    continue;
                                }
                                has_active_projects = true;

                                let proj_id = egui::Id::unique((
                                    "tree_proj",
                                    dev.peer_id.as_deref().unwrap_or("local"),
                                    &proj.project_name,
                                ))
                                .value();
                                let proj_open = builder.node(
                                    NodeBuilder::dir(proj_id)
                                        .default_open(true)
                                        .label(theme::ic_job_split(
                                            Icon::Folder,
                                            &proj.project_name,
                                            12.5,
                                            p.ink_dim,
                                            p.ink_muted,
                                        )),
                                );
                                if proj_open {
                                    for s in &proj.sessions {
                                        add_session_tree_leaf(
                                            builder,
                                            s,
                                            &pending_agents,
                                            &mut node_map,
                                            dark_mode,
                                            p,
                                        );
                                    }
                                }
                                builder.close_dir();
                            }

                            if !unbridged_bucket.is_empty() {
                                let ub_id = egui::Id::unique((
                                    "tree_unbridged_bucket",
                                    dev.peer_id.as_deref().unwrap_or("local"),
                                ))
                                .value();
                                let ub_open = builder.node(
                                    NodeBuilder::dir(ub_id)
                                        .default_open(!has_active_projects || is_searching)
                                        .label(theme::ic_job(
                                            Icon::Cpu,
                                            &format!("未接入进程 ({})", unbridged_bucket.len()),
                                            12.0,
                                            p.ink_dim,
                                        )),
                                );
                                if ub_open {
                                    for s in &unbridged_bucket {
                                        add_session_tree_leaf(
                                            builder,
                                            s,
                                            &pending_agents,
                                            &mut node_map,
                                            dark_mode,
                                            p,
                                        );
                                    }
                                }
                                builder.close_dir();
                            }
                        }
                        builder.close_dir();
                    }

                    // Lower Section: Channels & Recent Conversation History
                    let chan_dir_id = egui::Id::unique("tree_channels_section").value();
                    let chan_open = builder.node(
                        NodeBuilder::dir(chan_dir_id)
                            .default_open(true)
                            .label(theme::ic_job_split(
                                Icon::MessageSquare,
                                &format!("频道与对话 ({})", conv_entries.len()),
                                12.5,
                                p.ink_muted,
                                p.ink,
                            )),
                    );
                    if chan_open {
                        let bc_id = tree_broadcast_node_id();
                        node_map.insert(bc_id, NavNodeAction::Broadcast);
                        builder.node(NodeBuilder::leaf(bc_id).label(theme::ic_job(
                            Icon::Megaphone,
                            &format!("本机全员广播 ({local_live_count})"),
                            12.5,
                            p.warning,
                        )));

                        for entry in &conv_entries {
                            let cid = entry.conversation_id.clone();
                            let nid = tree_conv_node_id(&cid);
                            node_map.insert(nid, NavNodeAction::Conversation(cid.clone()));
                            let from = state.friendly_agent_label(&entry.last_message.from_agent_id);
                            let to = entry
                                .last_message
                                .to_agent_id
                                .as_deref()
                                .map(|id| state.friendly_agent_label(id))
                                .unwrap_or_else(|| "*".into());
                            let archived = state.archived_conv_ids.contains(&entry.conversation_id);
                            let pend = entry.pending_reply;
                            let lbl = format!("{from} ↔ {to}");
                            let warn_c = p.warning;
                            let dim_c = p.ink_dim;
                            let txt_c = if archived { p.ink_dim } else { p.ink_muted };

                            builder.node(NodeBuilder::leaf(nid).label_ui(move |ui| {
                                ui.horizontal(|ui| {
                                    if pend {
                                        ui.colored_label(warn_c, "●");
                                    }
                                    if archived {
                                        ui.label(egui::RichText::new("[归档]").small().color(dim_c));
                                    }
                                    ui.add(
                                        egui::Label::new(
                                            egui::RichText::new(&lbl).size(12.5).color(txt_c),
                                        )
                                        .selectable(false)
                                        .truncate(),
                                    );
                                });
                            }));
                        }
                    }
                    builder.close_dir();
                });

            for act in actions {
                let picked = match act {
                    TreeAction::SetSelected(ids) => ids.first().copied(),
                    TreeAction::Activate(a) => a.selected.first().copied(),
                    _ => None,
                };
                if let Some(nid) = picked {
                    if let Some(nav_act) = node_map.get(&nid).cloned() {
                        match nav_act {
                            NavNodeAction::Session {
                                exact_id,
                                short_id,
                                peer_id,
                            } => {
                                let already_same = matches!(
                                    &state.workspace_target,
                                    Some(WorkspaceTarget::Session {
                                        exact_id: cur_e,
                                        short_id: cur_s,
                                        peer_id: cur_p,
                                    }) if cur_e == &exact_id && cur_s == &short_id && cur_p == &peer_id
                                );
                                if !already_same {
                                    for a in state.select_session_node(exact_id, short_id, peer_id)
                                    {
                                        let _ = action_tx.send(a);
                                    }
                                }
                            }
                            NavNodeAction::Broadcast => {
                                if state.workspace_target != Some(WorkspaceTarget::Broadcast) {
                                    state.select_broadcast_node();
                                }
                            }
                            NavNodeAction::Conversation(cid) => {
                                let already_same = matches!(
                                    &state.workspace_target,
                                    Some(WorkspaceTarget::Conversation { conversation_id }) if conversation_id == &cid
                                );
                                if !already_same {
                                    let a = state.select_conversation_node(cid);
                                    let _ = action_tx.send(a);
                                }
                            }
                        }
                    }
                }
            }
        });

    if trigger_clear_all {
        state.request_clear_all_conversations();
    }
}

fn add_session_tree_leaf(
    builder: &mut egui_ltreeview::TreeViewBuilder<'_, u64>,
    s: &DiscoveredSession,
    pending_agents: &std::collections::HashSet<String>,
    node_map: &mut HashMap<u64, NavNodeAction>,
    dark_mode: bool,
    p: &theme::Palette,
) {
    let eid = session_exact_id(s);
    let nid = tree_session_node_id(s.peer_id.as_deref(), &s.short_id, eid.as_deref());
    node_map.insert(
        nid,
        NavNodeAction::Session {
            exact_id: eid.clone(),
            short_id: s.short_id.clone(),
            peer_id: s.peer_id.clone(),
        },
    );
    let (glyph, st_lbl, col) = theme::session_glyph_and_color(s, dark_mode);
    let dormant = dormant_state(s).is_some();
    let title = session_friendly_title(s);
    let rem_opt = s
        .remarks
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .map(str::to_string);
    let has_pending = eid.as_deref().is_some_and(|id| pending_agents.contains(id));
    let txt_col = if session_is_sendable(s) {
        p.ink
    } else {
        p.ink_muted
    };
    let warn_c = p.warning;
    let dim_c = p.ink_dim;

    builder.node(NodeBuilder::leaf(nid).label_ui(move |ui| {
        ui.horizontal(|ui| {
            ui.colored_label(col, egui::RichText::new(glyph).size(11.0));
            ui.add(
                egui::Label::new(egui::RichText::new(&title).size(12.5).color(txt_col))
                    .selectable(false)
                    .truncate(),
            );
            if dormant {
                ui.colored_label(col, egui::RichText::new(st_lbl).small());
            } else if has_pending {
                ui.colored_label(warn_c, egui::RichText::new("待回").small().strong());
            } else if let Some(rem) = &rem_opt {
                let short_r: String = rem.chars().take(10).collect();
                ui.label(egui::RichText::new(format!("· {short_r}")).small().color(dim_c));
            }
        });
    }));
}

fn render_right_inspector(ui: &mut egui::Ui, state: &mut PanelState, p: &theme::Palette) {
    ui.horizontal(|ui| {
        ui.label(theme::ic_job(Icon::Info, "会话与回执详情", 13.5, p.ink));
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if ui
                .add(theme::ghost_pill(
                    theme::ic_rich(Icon::PanelRightClose, 14.0, p.ink_muted),
                    false,
                    p,
                ))
                .on_hover_text("收起详情抽屉 (Esc)")
                .clicked()
            {
                state.inspector_open = false;
            }
        });
    });
    theme::soft_separator(ui, p);

    egui::ScrollArea::vertical()
        .id_salt("workspace_inspector_scroll")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            if let Some(s) = state.resolve_selected_session() {
                let exact_id = session_exact_id(&s);
                let title = session_friendly_title(&s);
                ui.strong(&title);
                theme::device_tag(
                    ui,
                    s.peer_id.as_deref(),
                    s.peer_display_name.as_deref(),
                    state.dark_mode,
                );
                ui.add_space(8.0);

                copyable_field(
                    ui,
                    state,
                    p,
                    "精确寻址 ID (target)",
                    exact_id.as_deref().unwrap_or("(未生成)"),
                );
                if let Some(nid) = &s.native_session_id {
                    copyable_field(ui, state, p, "原生 Session ID", nid);
                }
                copyable_field(ui, state, p, "项目路径", &s.project_path);

                if let Some(pid) = s.pid {
                    ui.label(
                        egui::RichText::new(format!("PID: {pid}  (Host: {:?})", s.host_pid))
                            .small()
                            .monospace()
                            .color(p.ink_muted),
                    );
                }
                if !s.process_chain.is_empty() {
                    ui.add_space(6.0);
                    ui.label(egui::RichText::new("进程树链路").small().color(p.ink_dim));
                    for proc_node in &s.process_chain {
                        ui.label(
                            egui::RichText::new(format!(
                                "  └─ {}: {}",
                                proc_node.pid, proc_node.exe_name
                            ))
                            .small()
                            .monospace()
                            .color(p.ink_muted),
                        );
                    }
                }
                if let Some(reason) = &s.heal_reason {
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(format!("桥接诊断: {reason}"))
                            .small()
                            .color(p.warning),
                    );
                }

                theme::soft_separator(ui, p);
                if s.peer_id.is_none() {
                    ui.label(
                        egui::RichText::new("本机会话管理")
                            .small()
                            .strong()
                            .color(p.ink_muted),
                    );
                    ui.add_space(4.0);
                    if let Some(eid) = &exact_id {
                        if ui
                            .add(theme::subtle_button(
                                theme::ic_job(Icon::Pencil, "编辑名称与备注", 12.5, p.ink),
                                p,
                            ))
                            .on_hover_text(parity_tooltip(
                                "POST /api/v1/sessions/metadata",
                                &format!("manage_session(action=\"update\", target=\"{eid}\")"),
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
                            ui.add_space(4.0);
                            if ui
                                .add(theme::ghost_pill(
                                    theme::ic_job(Icon::Trash2, "从 Hub 注销此会话", 12.5, p.danger),
                                    false,
                                    p,
                                ))
                                .on_hover_text(parity_tooltip(
                                    &format!("DELETE /api/v1/sessions/{eid}"),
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
                } else {
                    ui.label(
                        egui::RichText::new(
                            "此会话位于远端 Tailscale 设备，支持跨设备收发消息；本地进程运维请在对端设备执行。",
                        )
                        .small()
                        .color(p.ink_dim),
                    );
                }
                theme::soft_separator(ui, p);
            }

            if let Some(cid) = state.selected_conv_id.clone() {
                copyable_field(ui, state, p, "当前对话 ID", &cid);
            }

            if let Some(st) = state.inspected_msg_status.clone() {
                ui.add_space(6.0);
                egui::Frame::new()
                    .fill(p.canvas)
                    .stroke(egui::Stroke::new(1.0, p.hairline))
                    .corner_radius(egui::CornerRadius::same(8))
                    .inner_margin(egui::Margin::same(10))
                    .show(ui, |ui| {
                        ui.label(theme::ic_job(Icon::Activity, "消息状态诊断", 13.0, p.ink));
                        ui.label(
                            egui::RichText::new(&st.message_id)
                                .small()
                                .monospace()
                                .color(p.ink_dim),
                        );
                        let color = match st.state.as_str() {
                            "unknown" => p.warning,
                            "failed" => p.danger,
                            _ => p.ink,
                        };
                        ui.colored_label(color, format!(
                            "查询时状态: {}  ·  当时最新回执: {:?}",
                            st.state, st.last_ack_state
                        ));
                        ui.label(
                            egui::RichText::new(format!(
                                "轮次 {}  ·  目标存活 {:?}  ·  可重发 {}",
                                st.attempt_count, st.target_live, st.resendable
                            ))
                            .small()
                            .color(p.ink_muted),
                        );
                        if let Some(det) = &st.last_ack_detail {
                            ui.label(egui::RichText::new(format!("详情: {det}")).small().color(p.ink_muted));
                        }
                        if let Some(reason) = &st.resend_block_reason {
                            ui.label(
                                egui::RichText::new(format!("限制: {reason}"))
                                    .small()
                                    .color(p.warning),
                            );
                        }
                    });
            } else {
                ui.label(
                    egui::RichText::new(state.inspection_notice.as_deref().unwrap_or(
                        "点击消息卡片上的「状态」可在此查看投递回执与重发诊断。"
                    ))
                        .small()
                        .color(p.ink_dim),
                );
            }
        });
}

fn copyable_field(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    p: &theme::Palette,
    label: &str,
    value: &str,
) {
    ui.label(egui::RichText::new(label).small().color(p.ink_dim));
    egui::Frame::new()
        .fill(p.canvas)
        .stroke(egui::Stroke::new(1.0, p.hairline))
        .corner_radius(egui::CornerRadius::same(6))
        .inner_margin(egui::Margin::symmetric(8, 4))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.add(
                    egui::Label::new(
                        egui::RichText::new(value)
                            .monospace()
                            .small()
                            .color(p.ink_muted),
                    )
                    .truncate(),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .add(theme::ghost_pill(
                            theme::ic_rich(Icon::Copy, 12.0, p.ink_dim),
                            false,
                            p,
                        ))
                        .on_hover_text("复制到剪贴板")
                        .clicked()
                    {
                        ui.ctx().copy_text(value.to_string());
                        state.push_toast(false, format!("已复制 {label}"));
                    }
                });
            });
        });
    ui.add_space(6.0);
}

fn render_center_workspace(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    p: &theme::Palette,
    md_cache: &mut CommonMarkCache,
    ime_state: &ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    match state.workspace_target.clone() {
        None => {
            let avail_h = ui.available_height();
            ui.add_space((avail_h * 0.28).clamp(40.0, 150.0));
            ui.vertical_centered(|ui| {
                ui.set_max_width(420.0);
                ui.heading("Open Agent Bridge");
                ui.add_space(6.0);
                ui.label(
                    egui::RichText::new(
                        "从左侧点击任意在线 Agent 会话即可开始 1:1 多行对话并实时追踪回执。",
                    )
                    .color(p.ink_muted),
                );
                ui.add_space(14.0);
                if ui
                    .add(theme::subtle_button(
                        theme::ic_job(Icon::Plug, "前往接入中心配置 Agent", 13.0, p.ink),
                        p,
                    ))
                    .clicked()
                {
                    state.primary_view = PrimaryView::Connectors;
                }
            });
        }
        Some(WorkspaceTarget::Broadcast) => {
            render_broadcast_workspace(ui, state, p, ime_state, action_tx);
        }
        Some(WorkspaceTarget::Conversation { conversation_id }) => {
            render_conversation_observer_workspace(
                ui,
                state,
                p,
                &conversation_id,
                md_cache,
                ime_state,
                action_tx,
            );
        }
        Some(WorkspaceTarget::Session {
            exact_id,
            short_id,
            peer_id,
        }) => {
            render_session_1to1_workspace(
                ui,
                state,
                p,
                exact_id,
                short_id,
                peer_id,
                md_cache,
                ime_state,
                action_tx,
            );
        }
    }
}

fn render_broadcast_workspace(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    p: &theme::Palette,
    ime_state: &ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    let live_count = state
        .sessions
        .iter()
        .filter(|s| {
            session_is_sendable(s)
                && s.agent_id.as_deref().is_some_and(|aid| aid != "oab-panel")
        })
        .count();

    let broadcast_hdr = egui::Panel::top("workspace_broadcast_header")
        .frame(
            egui::Frame::new()
                .fill(p.canvas)
                .inner_margin(egui::Margin::symmetric(18, 11)),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                ui.label(theme::ic_job(
                    Icon::Megaphone,
                    &format!("本机全员广播 ({live_count} 个在线目标)"),
                    15.0,
                    p.warning,
                ));
                ui.label(
                    egui::RichText::new("仅发往本机在线会话，物理隔离于单聊")
                        .small()
                        .color(p.ink_dim),
                );
            });
        });
    theme::paint_rect_bottom_hairline(ui, broadcast_hdr.response.rect, p);

    let draft_key = state.draft_key(&WorkspaceTarget::Broadcast);
    egui::Panel::bottom("workspace_broadcast_composer")
        .frame(
            egui::Frame::new()
                .fill(p.canvas)
                .inner_margin(egui::Margin::symmetric(18, 12)),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            let can_send = live_count > 0 && !state.sending_in_flight && !state.in_maintenance();
            let composer_id = PanelState::composer_id(&draft_key);
            let focused = ui.memory(|m| m.has_focus(composer_id));
            egui::Frame::new()
                .fill(p.elevated)
                .stroke(egui::Stroke::new(
                    1.0,
                    if focused { p.warning } else { p.hairline_strong },
                ))
                .corner_radius(egui::CornerRadius::same(12))
                .inner_margin(egui::Margin::symmetric(14, 10))
                .show(ui, |ui| {
                    let triggered = render_ime_safe_multiline_editor(
                        ui,
                        state,
                        &draft_key,
                        ime_state,
                        can_send,
                        "输入要同时广播给本机所有在线 Agent 的指令...",
                    );
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        ui.label(
                            egui::RichText::new("Enter 广播 · Shift+Enter 换行")
                                .small()
                                .color(p.ink_dim),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            let bc_btn = if state.sending_in_flight {
                                egui::Button::new(
                                    egui::RichText::new("正在广播...")
                                        .strong()
                                        .color(egui::Color32::WHITE),
                                )
                            } else {
                                egui::Button::new(theme::ic_job(
                                    Icon::Megaphone,
                                    &format!("广播给 {live_count} 个在线会话"),
                                    13.0,
                                    egui::Color32::WHITE,
                                ))
                            }
                            .fill(p.warning)
                            .stroke(egui::Stroke::NONE)
                            .corner_radius(egui::CornerRadius::same(7));
                            let clicked = ui
                                .add_enabled(can_send, bc_btn)
                                .on_hover_text(parity_tooltip(
                                    "POST /api/v1/send {broadcast:true}",
                                    "send(broadcast=true, message=...)",
                                ))
                                .clicked();
                            if (clicked || triggered) && can_send {
                                let msg =
                                    state.drafts.get(&draft_key).cloned().unwrap_or_default();
                                if !msg.trim().is_empty() {
                                    state.sending_in_flight = true;
                                    let _ = action_tx.send(UiAction::Submit {
                                        request: WorkspaceRequest::Send(SendRequest {
                                            broadcast: Some(true),
                                            message: msg,
                                            identity: Some(state.identity.clone()),
                                            expects_response: Some(true),
                                            ..Default::default()
                                        }),
                                        revive_conv_id: None,
                                        draft_key: draft_key.clone(),
                                    });
                                }
                            }
                        });
                    });
                });
        });

    egui::CentralPanel::default()
        .frame(theme::canvas_frame(p))
        .show(ui, |ui| {
            if state.broadcast_history.is_empty() {
                let avail_h = ui.available_height();
                ui.add_space((avail_h * 0.24).clamp(32.0, 130.0));
                ui.vertical_centered(|ui| {
                    ui.set_max_width(420.0);
                    let (icon_rect, _) =
                        ui.allocate_exact_size(egui::vec2(46.0, 46.0), egui::Sense::hover());
                    ui.painter().rect(
                        icon_rect,
                        egui::CornerRadius::same(12),
                        p.sidebar,
                        egui::Stroke::new(1.0, p.hairline),
                        egui::StrokeKind::Inside,
                    );
                    ui.painter().text(
                        icon_rect.center(),
                        egui::Align2::CENTER_CENTER,
                        char::from(Icon::Megaphone).to_string(),
                        theme::lucide_font(21.0),
                        p.warning,
                    );
                    ui.add_space(12.0);
                    ui.label(egui::RichText::new("本机全员广播频道").size(15.0).strong());
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(
                            "广播会为每个在线会话生成独立回执；收到回复后可在左栏点击对应会话继续 1:1 追问。",
                        )
                        .color(p.ink_dim),
                    );
                });
            } else {
                egui::ScrollArea::vertical()
                    .id_salt("broadcast_history_scroll")
                    .show(ui, |ui| {
                        for item in &state.broadcast_history {
                            egui::Frame::new()
                                .fill(p.sidebar)
                                .stroke(egui::Stroke::new(1.0, p.hairline))
                                .corner_radius(egui::CornerRadius::same(10))
                                .inner_margin(egui::Margin::symmetric(14, 10))
                                .show(ui, |ui| {
                                    ui.set_width(ui.available_width());
                                    ui.horizontal(|ui| {
                                        ui.label(theme::ic_job(
                                            Icon::Megaphone,
                                            &format!("已提交 {} 条广播 · 即时失败 {}", item.sent_count, item.failed_count),
                                            13.0,
                                            p.ink,
                                        ));
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                ui.label(
                                                    egui::RichText::new(&item.timestamp_str)
                                                        .small()
                                                        .color(p.ink_dim),
                                                );
                                            },
                                        );
                                    });
                                    ui.add_space(4.0);
                                    ui.label(&item.message_preview);
                                });
                            ui.add_space(8.0);
                        }
                    });
            }
        });
}

#[allow(clippy::too_many_arguments)]
fn render_conversation_observer_workspace(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    p: &theme::Palette,
    conv_id: &str,
    md_cache: &mut CommonMarkCache,
    ime_state: &ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    let detail_opt = state
        .selected_conv_detail
        .clone()
        .filter(|d| d.conversation_id == conv_id);

    let participants = detail_opt.as_ref()
        .map(|d| d.participants.as_slice())
        .unwrap_or_default();

    let obs_hdr = egui::Panel::top("workspace_conv_obs_header")
        .frame(
            egui::Frame::new()
                .fill(p.canvas)
                .inner_margin(egui::Margin::symmetric(18, 11)),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                let title = if participants.is_empty() {
                    format!("对话线程 ({conv_id})")
                } else {
                    let names: Vec<String> = participants
                        .iter()
                        .map(|pid| state.friendly_agent_label(pid))
                        .collect();
                    names.join("  ↔  ")
                };
                ui.strong(egui::RichText::new(title).size(15.0));

                for pid in participants {
                    if let Some(s) = state
                        .sessions
                        .iter()
                        .chain(state.remote_sessions.iter())
                        .find(|s| session_exact_id(s).as_deref() == Some(pid.as_str()))
                        .cloned()
                    {
                        if ui
                            .add(theme::ghost_pill(
                                theme::ic_job(
                                    Icon::MessageSquare,
                                    &format!("与 {} 直聊", session_friendly_title(&s)),
                                    11.5,
                                    p.accent,
                                ),
                                false,
                                p,
                            ))
                            .clicked()
                        {
                            let acts = state.select_session_node(
                                session_exact_id(&s),
                                s.short_id,
                                s.peer_id,
                            );
                            for a in acts {
                                let _ = action_tx.send(a);
                            }
                        }
                    }
                }

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let insp_ic = if state.inspector_open {
                        Icon::PanelRightClose
                    } else {
                        Icon::PanelRightOpen
                    };
                    if ui
                        .add(theme::ghost_pill(
                            theme::ic_job(
                                insp_ic,
                                "详情",
                                12.5,
                                if state.inspector_open {
                                    p.ink
                                } else {
                                    p.ink_muted
                                },
                            ),
                            state.inspector_open,
                            p,
                        ))
                        .clicked()
                    {
                        state.inspector_open = !state.inspector_open;
                    }
                    render_archive_toggle_button(ui, state, p, conv_id, action_tx);
                });
            });
        });
    theme::paint_rect_bottom_hairline(ui, obs_hdr.response.rect, p);

    let single_1to1_partner = if participants.len() == 1
        && detail_opt.as_ref().is_some_and(|d| d.includes_panel)
    {
        Some(participants[0].clone())
    } else {
        None
    };

    let draft_key = state.draft_key(&WorkspaceTarget::Conversation {
        conversation_id: conv_id.to_owned(),
    });
    egui::Panel::bottom("workspace_conv_obs_composer")
        .frame(
            egui::Frame::new()
                .fill(p.canvas)
                .inner_margin(egui::Margin::symmetric(18, 12)),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            if state.selected_reply_to.is_some() || single_1to1_partner.is_some() {
                let reply_target = state.selected_reply_to.as_deref().and_then(|id| {
                    detail_opt.as_ref()?.panel_reply_target(id)
                });
                let send_target = if state.selected_reply_to.is_some() {
                    reply_target
                } else {
                    single_1to1_partner.as_deref()
                };
                let dormant = send_target.is_some_and(|id| state.target_is_dormant(id));
                let can_send = !state.in_maintenance() && !state.sending_in_flight && !dormant && send_target.is_some();
                let composer_id = PanelState::composer_id(&draft_key);
                let focused = ui.memory(|m| m.has_focus(composer_id));
                egui::Frame::new()
                    .fill(p.elevated)
                    .stroke(egui::Stroke::new(
                        1.0,
                        if focused { p.accent } else { p.hairline_strong },
                    ))
                    .corner_radius(egui::CornerRadius::same(12))
                    .inner_margin(egui::Margin::symmetric(14, 10))
                    .show(ui, |ui| {
                        render_reply_chip(ui, state, p);
                        let hint = if dormant {
                            "目标会话已休眠，请先在该会话页面显式唤醒。"
                        } else if state.selected_reply_to.is_some() {
                            if reply_target.is_some() {
                                "输入对此提问的回复..."
                            } else {
                                "此消息已不可回复，请取消指定回复。"
                            }
                        } else {
                            "输入后续追问..."
                        };
                        let triggered = render_ime_safe_multiline_editor(
                            ui, state, &draft_key, ime_state, can_send, hint,
                        );
                        ui.add_space(6.0);
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Enter 发送 · Shift+Enter 换行")
                                    .small()
                                    .color(p.ink_dim),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    let send_btn = if state.sending_in_flight {
                                        theme::primary_button(
                                            egui::RichText::new("发送中...")
                                                .strong()
                                                .color(egui::Color32::WHITE),
                                            p,
                                        )
                                    } else if state.selected_reply_to.is_some() {
                                        theme::ic_primary_button(Icon::Reply, "发送回复", p)
                                    } else {
                                        theme::ic_primary_button(Icon::SendHorizontal, "发送", p)
                                    };
                                    if (ui.add_enabled(can_send, send_btn).clicked() || triggered)
                                        && can_send
                                    {
                                        let msg = state
                                            .drafts
                                            .get(&draft_key)
                                            .cloned()
                                            .unwrap_or_default();
                                        if !msg.trim().is_empty() {
                                            state.sending_in_flight = true;
                                            let revive = (state.selected_conversation_is_archived()
                                                == Some(true))
                                            .then(|| conv_id.to_string());
                                            if let Some(rep_to) = state.selected_reply_to.clone() {
                                                let _ =
                                                    action_tx.send(UiAction::Submit {
                                                        request: WorkspaceRequest::Reply(ReplyRequest {
                                                            to: reply_target.map(str::to_owned),
                                                            message: msg,
                                                            conversation_id: Some(
                                                                conv_id.to_string(),
                                                            ),
                                                            reply_to: Some(rep_to),
                                                            from_agent_id: Some("oab-panel".into()),
                                                            identity: Some(state.identity.clone()),
                                                            ..Default::default()
                                                        }),
                                                        revive_conv_id: revive,
                                                        draft_key: draft_key.clone(),
                                                    });
                                            } else if let Some(partner) = &single_1to1_partner {
                                                let is_local_partner =
                                                    oab_protocol::api::parse_peer_target(partner)
                                                        .is_none();
                                                let _ =
                                                    action_tx.send(UiAction::Submit {
                                                        request: WorkspaceRequest::Send(SendRequest {
                                                            target: Some(partner.clone()),
                                                            conversation_id: Some(
                                                                conv_id.to_string(),
                                                            ),
                                                            message: msg,
                                                            identity: Some(state.identity.clone()),
                                                            expects_response: Some(true),
                                                            auto_heal: Some(
                                                                state.auto_heal_on_send
                                                                    && state.supports("heal")
                                                                    && is_local_partner,
                                                            ),
                                                            ..Default::default()
                                                        }),
                                                        revive_conv_id: revive,
                                                        draft_key: draft_key.clone(),
                                                    });
                                            }
                                        }
                                    }
                                },
                            );
                        });
                    });
            } else {
                egui::Frame::new()
                    .fill(p.sidebar)
                    .stroke(egui::Stroke::new(1.0, p.hairline))
                    .corner_radius(egui::CornerRadius::same(10))
                    .inner_margin(egui::Margin::symmetric(12, 8))
                    .show(ui, |ui| {
                        ui.label(theme::ic_job(
                            Icon::Eye,
                            "当前为 Agent 间内部协作对话（只读观察）；点击上方「与 ... 直聊」可开启 1:1 对话。",
                            12.0,
                            p.ink_muted,
                        ));
                    });
            }
        });

    egui::CentralPanel::default()
        .frame(theme::canvas_frame(p))
        .show(ui, |ui| {
            conversations::render_timeline(
                ui,
                state,
                detail_opt.as_deref(),
                "正在加载对话",
                "对话详情加载完成后将自动显示在此处。",
                md_cache,
                action_tx,
            );
        });
}

#[allow(clippy::too_many_arguments)]
fn render_session_1to1_workspace(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    p: &theme::Palette,
    exact_id: Option<String>,
    short_id: String,
    peer_id: Option<String>,
    md_cache: &mut CommonMarkCache,
    ime_state: &ImeGuardState,
    action_tx: &UnboundedSender<UiAction>,
) {
    let resolved_opt = state.resolve_selected_session();
    let is_remote = peer_id.is_some();
    let is_live = resolved_opt
        .as_ref()
        .is_some_and(session_is_sendable);
    let dormant = resolved_opt.as_ref().and_then(dormant_state).is_some();
    let wake_target = resolved_opt.as_ref()
        .and_then(|s| session_wake_target(s, &state.backend_url))
        .filter(|id| exact_id.as_deref() == Some(*id));
    let can_heal = state.supports("heal");
    let healable_local = !is_remote
        && !dormant
        && exact_id.is_some()
        && resolved_opt.as_ref().is_some_and(|s| s.healable);

    let friendly_title = resolved_opt
        .as_ref()
        .map(session_friendly_title)
        .unwrap_or_else(|| format!("会话 #{short_id}"));

    // 1. Clean Seamless Session Header
    let session_hdr = egui::Panel::top("workspace_session_header")
        .frame(
            egui::Frame::new()
                .fill(p.canvas)
                .inner_margin(egui::Margin::symmetric(18, 11)),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                if let Some(s) = &resolved_opt {
                    theme::status_pill(ui, s, state.dark_mode, false);
                    ui.strong(egui::RichText::new(&friendly_title).size(15.0));
                    theme::device_tag(
                        ui,
                        s.peer_id.as_deref(),
                        s.peer_display_name.as_deref(),
                        state.dark_mode,
                    );
                    ui.label(theme::ic_job(Icon::Folder, &s.project_name, 11.5, p.ink_dim));
                    if let Some(rem) = s.remarks.as_deref().filter(|r| !r.trim().is_empty()) {
                        ui.label(
                            egui::RichText::new(format!("· {rem}"))
                                .small()
                                .color(p.accent),
                        );
                    }
                } else {
                    ui.strong(egui::RichText::new(&friendly_title).size(15.0));
                    ui.label(egui::RichText::new("(已离线)").small().color(p.ink_dim));
                }

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let insp_ic = if state.inspector_open {
                        Icon::PanelRightClose
                    } else {
                        Icon::PanelRightOpen
                    };
                    if ui
                        .add(theme::ghost_pill(
                            theme::ic_job(
                                insp_ic,
                                "详情",
                                12.5,
                                if state.inspector_open {
                                    p.ink
                                } else {
                                    p.ink_muted
                                },
                            ),
                            state.inspector_open,
                            p,
                        ))
                        .on_hover_text("展开 / 收起右侧底层 ID 与进程诊断抽屉")
                        .clicked()
                    {
                        state.inspector_open = !state.inspector_open;
                    }

                    if let Some(cid) = state.selected_conv_id.clone() {
                        if state.forced_new_conv_id.as_deref() != Some(cid.as_str()) {
                            render_archive_toggle_button(ui, state, p, &cid, action_tx);
                        }
                    }

                    if !is_remote {
                        if let (Some(eid), Some(s)) = (&exact_id, &resolved_opt) {
                            if ui
                                .add(theme::ghost_pill(
                                    theme::ic_job(Icon::Pencil, "备注", 12.5, p.ink_muted),
                                    false,
                                    p,
                                ))
                                .on_hover_text(parity_tooltip(
                                    "POST /api/v1/sessions/metadata",
                                    &format!("manage_session(action=\"update\", target=\"{eid}\")"),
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
                    }

                    if exact_id.is_some()
                        && ui
                            .add(theme::ghost_pill(
                                theme::ic_job(Icon::Plus, "新对话", 12.5, p.ink_muted),
                                false,
                                p,
                            ))
                            .on_hover_text("开启一个新的独立 1:1 对话线程")
                            .clicked()
                    {
                        state.start_new_1to1_conversation();
                    }
                });
            });

            // Thread Switcher Row
            if let Some(eid) = &exact_id {
                if let Some(notice) = &state.agent_notice {
                    ui.colored_label(p.warning, notice);
                }
                let threads: Vec<_> = state
                    .threads_for_agent(eid)
                    .into_iter()
                    .filter(|t| is_panel_1to1_entry(t, eid))
                    .collect();
                if !threads.is_empty() || state.forced_new_conv_id.is_some() {
                    ui.add_space(4.0);
                    ui.horizontal_wrapped(|ui| {
                        ui.label(egui::RichText::new("对话线程").small().color(p.ink_dim));
                        let current_label: egui::WidgetText = match &state.selected_conv_id {
                            Some(cid)
                                if state.forced_new_conv_id.as_deref() == Some(cid.as_str()) =>
                            {
                                theme::ic_job(Icon::Sparkles, "新建 1:1 对话", 12.5, p.ink).into()
                            }
                            Some(cid) => {
                                if let Some(found) =
                                    threads.iter().find(|t| &t.conversation_id == cid)
                                {
                                    format_thread_combo_label(found).into()
                                } else {
                                    let short_cid: String = cid.chars().take(14).collect();
                                    format!("1:1 对话 ({short_cid})").into()
                                }
                            }
                            None => {
                                theme::ic_job(Icon::Sparkles, "新建 1:1 对话", 12.5, p.ink).into()
                            }
                        };

                        let combo_w = (ui.available_width() - 20.0).clamp(160.0, 290.0);
                        egui::ComboBox::from_id_salt(("session_thread_switcher", eid))
                            .selected_text(current_label)
                            .width(combo_w)
                            .show_ui(ui, |ui| {
                                let is_new_draft = state.forced_new_conv_id.as_ref().is_some_and(
                                    |fc| state.selected_conv_id.as_ref() == Some(fc),
                                );
                                if ui
                                    .selectable_label(
                                        is_new_draft,
                                        theme::ic_job(
                                            Icon::Plus,
                                            "开启全新 1:1 对话",
                                            12.5,
                                            p.ink,
                                        ),
                                    )
                                    .clicked()
                                {
                                    state.start_new_1to1_conversation();
                                }
                                for t in &threads {
                                    let selected = state.selected_conv_id.as_deref()
                                        == Some(t.conversation_id.as_str());
                                    let lbl = format_thread_combo_label(t);
                                    if ui.selectable_label(selected, lbl).clicked() {
                                        state.forced_new_conv_id = None;
                                        state.select_conversation(t.conversation_id.clone());
                                        let _ = action_tx.send(UiAction::SelectConversation {
                                            conv_id: t.conversation_id.clone(),
                                            include_suppressed: true,
                                        });
                                    }
                                }
                            });
                    });
                }
            }

            // Soft Tinted Diagnostic Banner (zero ugly dark borders!)
            if !is_live {
                ui.add_space(6.0);
                if dormant {
                    ui.horizontal_wrapped(|ui| {
                        if let Some(target) = wake_target {
                            ui.label(egui::RichText::new("会话仍已打开，唤醒后才可派发消息。").color(p.ink_muted));
                            let waking = state.is_waking(target);
                            if ui
                                .add_enabled(!waking, theme::subtle_button(
                                    theme::ic_job(
                                        Icon::Zap,
                                        if waking { "唤醒中" } else { "唤醒会话" },
                                        12.5,
                                        p.ink,
                                    ),
                                    p,
                                ))
                                .on_hover_text("只恢复该会话的 OAB 收信，不启动客户端，也不重发旧消息。")
                                .clicked()
                            {
                                if let Some(action) = state.begin_wake(target) {
                                    let _ = action_tx.send(action);
                                }
                            }
                        } else {
                            let reason = if is_remote || !crate::api_client::is_loopback_backend(&state.backend_url) {
                                "无法在此唤醒。请在会话所在设备的本地 Hub 操作。"
                            } else {
                                "暂未确认该会话仍可收信。刷新状态后再试。"
                            };
                            ui.label(egui::RichText::new(reason).color(p.ink_muted));
                        }
                    });
                } else if healable_local {
                    let eid = exact_id.clone().unwrap_or_default();
                    let reason = resolved_opt
                        .as_ref()
                        .and_then(|s| s.heal_reason.clone())
                        .unwrap_or_else(|| "检测到本地侧车/管道可原位恢复".into());
                    egui::Frame::new()
                        .fill(egui::Color32::from_rgba_unmultiplied(
                            p.warning.r(),
                            p.warning.g(),
                            p.warning.b(),
                            22,
                        ))
                        .stroke(egui::Stroke::new(
                            1.0,
                            egui::Color32::from_rgba_unmultiplied(
                                p.warning.r(),
                                p.warning.g(),
                                p.warning.b(),
                                68,
                            ),
                        ))
                        .corner_radius(egui::CornerRadius::same(8))
                        .inner_margin(egui::Margin::symmetric(12, 7))
                        .show(ui, |ui| {
                            ui.horizontal_wrapped(|ui| {
                                ui.label(theme::ic_job(
                                    Icon::Zap,
                                    &if can_heal { format!("会话当前掉线，支持一键恢复 ({reason})") } else { "会话掉线，当前 Hub 未开放恢复功能。".into() },
                                    13.0,
                                    p.warning,
                                ));
                                if ui
                                    .add_enabled(can_heal, theme::subtle_button(
                                        theme::ic_job(Icon::Zap, "立即恢复桥接", 12.5, p.ink),
                                        p,
                                    ))
                                    .on_hover_text(parity_tooltip(
                                        "POST /api/v1/heal {target}",
                                        &format!("heal_session(target=\"{eid}\")"),
                                    ))
                                    .clicked()
                                {
                                    let _ = action_tx.send(UiAction::HealOne {
                                        target: eid,
                                        identity: state.identity.clone(),
                                    });
                                }
                            });
                        });
                } else {
                    egui::Frame::new()
                        .fill(p.sidebar)
                        .stroke(egui::Stroke::new(1.0, p.hairline))
                        .corner_radius(egui::CornerRadius::same(8))
                        .inner_margin(egui::Margin::symmetric(12, 7))
                        .show(ui, |ui| {
                            ui.horizontal_wrapped(|ui| {
                                if is_remote {
                                    ui.label(
                                        egui::RichText::new(
                                            "该远端 Tailscale 会话目前已离线，请在对端设备重新启动后再发信。",
                                        )
                                        .small()
                                        .color(p.ink_muted),
                                    );
                                } else {
                                    ui.label(
                                        egui::RichText::new(
                                            "该进程尚未安装 OAB 唤醒连接器（或尚未 Attach），暂不可直接投递消息。",
                                        )
                                        .small()
                                        .color(p.ink_muted),
                                    );
                                    if ui
                                        .add(theme::subtle_button(
                                            theme::ic_job(Icon::Plug, "前往接入中心", 12.5, p.ink),
                                            p,
                                        ))
                                        .clicked()
                                    {
                                        state.primary_view = PrimaryView::Connectors;
                                    }
                                }
                            });
                        });
                }
            }
        });
    theme::paint_rect_bottom_hairline(ui, session_hdr.response.rect, p);

    // 2. Floating Unified Rounded Chat Composer Card
    let draft_key = state.draft_key(&WorkspaceTarget::Session {
        exact_id: exact_id.clone(),
        short_id,
        peer_id: peer_id.clone(),
    });
    let reply_status = state.selected_reply_to.as_deref().map(|id| {
        state.selected_conv_detail.as_ref()?.panel_reply_target(id)
    });
    let reply_is_dormant = reply_status.flatten().is_some_and(|id| state.target_is_dormant(id));
    let reply_is_unavailable = reply_status == Some(None);
    let reply_recipient = reply_status.flatten().map(str::to_owned);
    let can_send = exact_id.is_some()
        && !state.in_maintenance()
        && !state.sending_in_flight
        && !reply_is_dormant
        && !reply_is_unavailable
        && (is_live || (can_heal && healable_local && state.auto_heal_on_send));

    egui::Panel::bottom("workspace_session_composer")
        .frame(
            egui::Frame::new()
                .fill(p.canvas)
                .inner_margin(egui::Margin::symmetric(18, 12)),
        )
        .show_separator_line(false)
        .show(ui, |ui| {
            let composer_id = PanelState::composer_id(&draft_key);
            let focused = ui.memory(|m| m.has_focus(composer_id));
            egui::Frame::new()
                .fill(p.elevated)
                .stroke(egui::Stroke::new(
                    1.0,
                    if focused && can_send {
                        p.accent
                    } else {
                        p.hairline_strong
                    },
                ))
                .corner_radius(egui::CornerRadius::same(12))
                .inner_margin(egui::Margin::symmetric(14, 10))
                .show(ui, |ui| {
                    render_reply_chip(ui, state, p);

                    let hint = if reply_is_unavailable {
                        "此消息已不可回复，请取消指定回复。"
                    } else if dormant || reply_is_dormant {
                        "请先显式唤醒目标会话，再发送或回复。"
                    } else if !can_send && healable_local && can_heal {
                        "请先点击上方「立即恢复桥接」，或勾选下方自动恢复后再发送..."
                    } else if !can_send {
                        "当前会话未接入或已离线，暂不可直接发送消息"
                    } else if state.selected_reply_to.is_some() {
                        "输入对此提问的回复..."
                    } else {
                        "给 Agent 发送指令或追问..."
                    };

                    let enter_triggered = render_ime_safe_multiline_editor(
                        ui, state, &draft_key, ime_state, can_send, hint,
                    );

                    ui.add_space(6.0);
                    ui.horizontal_wrapped(|ui| {
                        if !is_remote && !dormant {
                            ui.add_enabled_ui(can_heal, |ui| theme::checkbox(
                                ui,
                                &mut state.auto_heal_on_send,
                                egui::RichText::new("掉线时自动恢复").small().color(p.ink_muted),
                                p,
                            )).inner
                            .on_hover_text(parity_tooltip(
                                "POST /api/v1/send {autoHeal:true}",
                                "send(autoHeal=true)",
                            ));
                            ui.add_space(6.0);
                        }
                        ui.label(
                            egui::RichText::new("Enter 发送 · Shift+Enter 换行")
                                .small()
                                .color(p.ink_dim),
                        );

                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            let is_reply_mode = state.selected_reply_to.is_some()
                                && state.selected_conv_id.is_some();
                            let send_btn = if state.sending_in_flight {
                                theme::primary_button(
                                    egui::RichText::new("发送中...")
                                        .strong()
                                        .color(egui::Color32::WHITE),
                                    p,
                                )
                            } else if is_reply_mode {
                                theme::ic_primary_button(Icon::Reply, "发送回复", p)
                            } else {
                                theme::ic_primary_button(Icon::SendHorizontal, "发送", p)
                            };
                            let tip = if is_reply_mode {
                                parity_tooltip(
                                    "POST /api/v1/reply",
                                    "reply(conversationId=..., replyTo=..., message=...)",
                                )
                            } else {
                                parity_tooltip(
                                    "POST /api/v1/send",
                                    &format!(
                                        "send(target=\"{}\", message=...)",
                                        exact_id.as_deref().unwrap_or("")
                                    ),
                                )
                            };

                            let clicked = ui
                                .add_enabled(can_send, send_btn)
                                .on_hover_text(tip)
                                .clicked();

                            if (clicked || enter_triggered) && can_send {
                                let msg =
                                    state.drafts.get(&draft_key).cloned().unwrap_or_default();
                                if !msg.trim().is_empty() {
                                    if let Some(eid) = exact_id.clone() {
                                        state.sending_in_flight = true;
                                        let revive = (state.selected_conversation_is_archived()
                                            == Some(true))
                                        .then(|| state.selected_conv_id.clone())
                                        .flatten();
                                        if let (Some(rep_to), Some(cid)) = (
                                            state.selected_reply_to.clone(),
                                            state.selected_conv_id.clone(),
                                        ) {
                                            let _ = action_tx.send(UiAction::Submit {
                                                request: WorkspaceRequest::Reply(ReplyRequest {
                                                    to: reply_recipient,
                                                    message: msg,
                                                    conversation_id: Some(cid),
                                                    reply_to: Some(rep_to),
                                                    from_agent_id: Some("oab-panel".into()),
                                                    identity: Some(state.identity.clone()),
                                                    ..Default::default()
                                                }),
                                                revive_conv_id: revive,
                                                draft_key: draft_key.clone(),
                                            });
                                        } else {
                                            let _ = action_tx.send(UiAction::Submit {
                                                request: WorkspaceRequest::Send(SendRequest {
                                                    target: Some(eid),
                                                    conversation_id: state.selected_conv_id.clone(),
                                                    message: msg,
                                                    identity: Some(state.identity.clone()),
                                                    expects_response: Some(true),
                                                    auto_heal: Some(
                                                        state.auto_heal_on_send && state.supports("heal") && !is_remote,
                                                    ),
                                                    ..Default::default()
                                                }),
                                                revive_conv_id: revive,
                                                draft_key: draft_key.clone(),
                                            });
                                        }
                                    }
                                }
                            }
                        });
                    });
                });
        });

    // 3. Center Adaptive Markdown Timeline
    let detail_opt = state.selected_conv_detail.clone().filter(|d| {
        state
            .selected_conv_id
            .as_deref()
            .is_some_and(|sel| sel == d.conversation_id.as_str())
    });
    let empty_title = format!("与 {friendly_title} 开始对话");
    let empty_hint = "在下方输入多行指令按 Enter 发送，实时查看投递回执与 Markdown 代码回复。";
    egui::CentralPanel::default()
        .frame(theme::canvas_frame(p))
        .show(ui, |ui| {
            conversations::render_timeline(
                ui,
                state,
                detail_opt.as_deref(),
                &empty_title,
                empty_hint,
                md_cache,
                action_tx,
            );
        });
}

fn format_thread_combo_label(
    entry: &oab_protocol::compat::ChannelConversationListEntry,
) -> String {
    let arch = if entry.suppressed.unwrap_or(false) {
        " [已归档]"
    } else {
        ""
    };
    let preview: String = entry
        .last_message
        .content
        .lines()
        .next()
        .unwrap_or("")
        .chars()
        .take(24)
        .collect();
    if preview.is_empty() {
        format!("1:1 直聊{arch}")
    } else {
        format!("1:1 直聊{arch} · {preview}")
    }
}

fn render_archive_toggle_button(
    ui: &mut egui::Ui,
    state: &PanelState,
    p: &theme::Palette,
    conv_id: &str,
    action_tx: &UnboundedSender<UiAction>,
) {
    let archived = state.selected_conversation_is_archived().unwrap_or(false);
    if archived {
        if ui
            .add(theme::ghost_pill(
                theme::ic_job(Icon::ArchiveRestore, "恢复归档", 12.5, p.accent),
                false,
                p,
            ))
            .on_hover_text(parity_tooltip(
                &format!("POST /api/v1/conversations/{conv_id}/revive"),
                &format!("channel_clear(conversationId=\"{conv_id}\", revive=true)"),
            ))
            .clicked()
        {
            let _ = action_tx.send(UiAction::ReviveConversation(conv_id.to_string()));
        }
    } else if ui
        .add(theme::ghost_pill(
            theme::ic_job(Icon::Archive, "归档", 12.5, p.ink_muted),
            false,
            p,
        ))
        .on_hover_text(parity_tooltip(
            &format!("POST /api/v1/conversations/{conv_id}/suppress"),
            &format!("channel_clear(conversationId=\"{conv_id}\")"),
        ))
        .clicked()
    {
        let _ = action_tx.send(UiAction::SuppressConversation(conv_id.to_string()));
    }
}

fn render_reply_chip(ui: &mut egui::Ui, state: &mut PanelState, p: &theme::Palette) {
    if let Some(mid) = state.selected_reply_to.clone() {
        ui.horizontal(|ui| {
            let short_m: String = mid.chars().take(16).collect();
            ui.label(theme::ic_job(
                Icon::Reply,
                &format!("正在回复入站提问 ({short_m})"),
                11.5,
                p.accent,
            ));
            if ui
                .add(theme::ghost_pill(
                    theme::ic_rich(Icon::X, 12.0, p.ink_dim),
                    false,
                    p,
                ))
                .on_hover_text("取消指定回复 (Esc)")
                .clicked()
            {
                state.selected_reply_to = None;
            }
        });
        ui.add_space(4.0);
    }
}

/// Multi-line borderless composer with stable widget ID, CJK IME frame-level Enter guard,
/// and exact unmodified Enter consumption (`Shift+Enter` always inserts a newline).
fn render_ime_safe_multiline_editor(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    draft_key: &str,
    ime_state: &ImeGuardState,
    enabled: bool,
    hint: &str,
) -> bool {
    let composer_id = PanelState::composer_id(draft_key);
    let mut enter_send = false;
    if enabled
        && state.active_modal == ActiveModal::None
        && !egui::Popup::is_any_open(ui.ctx())
        && !ime_state.composing
        && !ime_state.had_ime_event_this_frame
        && ui.memory(|m| m.has_focus(composer_id))
        && ui.input_mut(|i| {
            let mut hit = false;
            i.events.retain(|ev| {
                if matches!(
                    ev,
                    egui::Event::Key {
                        key: egui::Key::Enter,
                        pressed: true,
                        modifiers,
                        ..
                    } if modifiers.is_none()
                ) {
                    hit = true;
                    false
                } else {
                    true
                }
            });
            hit
        })
    {
        enter_send = true;
    }

    let draft = state.drafts.entry(draft_key.to_string()).or_default();
    ui.add_enabled(
        enabled,
        egui::TextEdit::multiline(draft)
            .id(composer_id)
            .frame(egui::Frame::NONE)
            .desired_rows(3)
            .desired_width(f32::INFINITY)
            .hint_text(hint),
    );
    enter_send
}
