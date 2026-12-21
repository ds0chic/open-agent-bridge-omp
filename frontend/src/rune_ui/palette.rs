use crate::state::{
    PrimaryView, UiAction, session_exact_id, session_friendly_title,
};
use crate::ui::app_state::{OabRuneState, Overlay};
use crate::ui::theme;
use rune::tok::motion;
use rune::{Color, El, Key, ScrollSpec, Vec2, col, el, row, text};
use rune_kit::TextInput;
use rune_theme_opencode::icons;

#[derive(Clone)]
enum PaletteAction {
    SelectSession {
        exact_id: Option<String>,
        short_id: String,
        peer_id: Option<String>,
    },
    GoHome,
    GoMatrix,
    GoConnectors,
    GoBroadcast,
    ToggleTheme,
    ToggleInspector,
    RefreshAll,
    HealAll,
    RunGc,
    OpenHub,
    OpenTailnet,
}

struct PaletteEntry {
    id: String,
    title: String,
    subtitle: String,
    badge: String,
    harness: Option<(String, String)>,
    icon: &'static rune::Icon,
    action: PaletteAction,
}

fn collect_entries(s: &OabRuneState) -> Vec<PaletteEntry> {
    let q = s.palette_edit.text.trim().to_ascii_lowercase();
    let mut items = Vec::new();

    // 1. Sessions
    for sess in s.panel.all_sessions() {
        let title = session_friendly_title(&sess);
        let subtitle = format!(
            "{} · {} · #{}",
            sess.project_name, sess.harness_display, sess.short_id
        );
        let device = sess
            .peer_display_name
            .as_deref()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or("本机")
            .to_string();
        if q.is_empty()
            || title.to_ascii_lowercase().contains(&q)
            || subtitle.to_ascii_lowercase().contains(&q)
            || device.to_ascii_lowercase().contains(&q)
        {
            items.push(PaletteEntry {
                id: format!("sess_{}", sess.short_id),
                title,
                subtitle,
                badge: device,
                harness: Some((sess.harness.clone(), sess.project_name.clone())),
                icon: &icons::COMMENT,
                action: PaletteAction::SelectSession {
                    exact_id: session_exact_id(&sess),
                    short_id: sess.short_id.clone(),
                    peer_id: sess.peer_id.clone(),
                },
            });
        }
    }

    // 2. Navigation & Commands
    let cmds = vec![
        PaletteEntry {
            id: "cmd_home".into(),
            title: "工作台总览".into(),
            subtitle: "返回 Bridge 首页与活跃会话速览".into(),
            badge: "视图".into(),
            harness: None,
            icon: &icons::WORKSPACE,
            action: PaletteAction::GoHome,
        },
        PaletteEntry {
            id: "cmd_matrix".into(),
            title: "进程矩阵".into(),
            subtitle: "查看与筛选全网 Agent 进程状态".into(),
            badge: "⌘2".into(),
            harness: None,
            icon: &icons::STATUS,
            action: PaletteAction::GoMatrix,
        },
        PaletteEntry {
            id: "cmd_connectors".into(),
            title: "接入中心".into(),
            subtitle: "安装或管理 Harness / MCP 桥接扩展".into(),
            badge: "⌘3".into(),
            harness: None,
            icon: &icons::MCP,
            action: PaletteAction::GoConnectors,
        },
        PaletteEntry {
            id: "cmd_broadcast".into(),
            title: "群发广播".into(),
            subtitle: "向所有在线本机 Agent 同步下发指令".into(),
            badge: "广播".into(),
            harness: None,
            icon: &icons::SHARE,
            action: PaletteAction::GoBroadcast,
        },
        PaletteEntry {
            id: "cmd_theme".into(),
            title: if s.panel.dark_mode {
                "切换为浅色主题".into()
            } else {
                "切换为深色主题".into()
            },
            subtitle: "即时切换 OpenCode Light / Dark 外观".into(),
            badge: "外观".into(),
            harness: None,
            icon: &icons::APPEARANCE,
            action: PaletteAction::ToggleTheme,
        },
        PaletteEntry {
            id: "cmd_inspector".into(),
            title: if s.panel.inspector_open {
                "收起右侧详情栏".into()
            } else {
                "展开右侧详情栏".into()
            },
            subtitle: "查看会话标识、进程链与回执诊断".into(),
            badge: "⌘I".into(),
            harness: None,
            icon: &icons::LAYOUT_RIGHT_PARTIAL,
            action: PaletteAction::ToggleInspector,
        },
        PaletteEntry {
            id: "cmd_refresh".into(),
            title: "刷新 Hub 与 Tailnet 状态".into(),
            subtitle: "立即拉取最新会话与远端设备列表".into(),
            badge: "⌘R".into(),
            harness: None,
            icon: &icons::OUTLINE_ROTATE_CLOCKWISE,
            action: PaletteAction::RefreshAll,
        },
        PaletteEntry {
            id: "cmd_hub".into(),
            title: "Hub 连接与状态配置".into(),
            subtitle: "查看或切换本机 Hub 地址与 MCP 端点".into(),
            badge: "系统".into(),
            harness: None,
            icon: &icons::SERVER,
            action: PaletteAction::OpenHub,
        },
        PaletteEntry {
            id: "cmd_tailnet".into(),
            title: "Tailscale 跨设备互联".into(),
            subtitle: "查看 Tailnet 节点在线状态与强制探测".into(),
            badge: "网络".into(),
            harness: None,
            icon: &icons::GLOBE,
            action: PaletteAction::OpenTailnet,
        },
    ];

    for cmd in cmds {
        if q.is_empty()
            || cmd.title.to_ascii_lowercase().contains(&q)
            || cmd.subtitle.to_ascii_lowercase().contains(&q)
        {
            items.push(cmd);
        }
    }

    if s.panel.supports("heal")
        && (q.is_empty() || "一键恢复 heal".contains(&q))
    {
        items.push(PaletteEntry {
            id: "cmd_heal".into(),
            title: "一键恢复可恢复会话".into(),
            subtitle: "对所有可原位恢复的断开会话执行 Heal".into(),
            badge: "运维".into(),
            harness: None,
            icon: &icons::RESET,
            action: PaletteAction::HealAll,
        });
    }

    if s.panel.supports("gc") && (q.is_empty() || "清理 gc".contains(&q)) {
        items.push(PaletteEntry {
            id: "cmd_gc".into(),
            title: "清理过期侧车与替身 (GC)".into(),
            subtitle: "回收已退出进程残留的过期文件".into(),
            badge: "运维".into(),
            harness: None,
            icon: &icons::TRASH,
            action: PaletteAction::RunGc,
        });
    }

    items.truncate(16);
    items
}

fn execute_action(st: &mut OabRuneState, action: PaletteAction) {
    st.close_overlay();
    match action {
        PaletteAction::SelectSession {
            exact_id,
            short_id,
            peer_id,
        } => {
            st.select_session(exact_id, short_id, peer_id);
        }
        PaletteAction::GoHome => {
            st.switch_primary_view(PrimaryView::Workspace);
            st.panel.workspace_target = None;
        }
        PaletteAction::GoMatrix => {
            st.switch_primary_view(PrimaryView::Matrix);
        }
        PaletteAction::GoConnectors => {
            st.switch_primary_view(PrimaryView::Connectors);
        }
        PaletteAction::GoBroadcast => {
            st.select_broadcast();
        }
        PaletteAction::ToggleTheme => {
            st.panel.dark_mode = !st.panel.dark_mode;
        }
        PaletteAction::ToggleInspector => {
            st.switch_primary_view(PrimaryView::Workspace);
            st.panel.inspector_open = !st.panel.inspector_open;
        }
        PaletteAction::RefreshAll => {
            st.send_action(st.panel.refresh_action());
            st.send_action(UiAction::RefreshPeers {
                identity: st.panel.identity.clone(),
                force: true,
            });
        }
        PaletteAction::HealAll => {
            st.send_action(UiAction::HealAll {
                identity: st.panel.identity.clone(),
            });
        }
        PaletteAction::RunGc => {
            st.panel.request_run_gc();
        }
        PaletteAction::OpenHub => {
            st.open_overlay = Some(Overlay::Hub);
        }
        PaletteAction::OpenTailnet => {
            st.open_overlay = Some(Overlay::Tailnet);
        }
    }
}

pub fn view(s: &OabRuneState) -> Option<El> {
    if s.open_overlay != Some(Overlay::QuickSwitcher) {
        return None;
    }
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let entries = collect_entries(s);
    let count = entries.len();
    let selected_idx = if count == 0 {
        0
    } else {
        s.palette_selected.min(count - 1)
    };

    let actions: Vec<PaletteAction> = entries.iter().map(|e| e.action.clone()).collect();

    let search_input = el().key("oab_palette_input").grow(1.0).min_w(0.0).child(
        TextInput::new(&s.palette_edit)
            .plain()
            .width(None)
            .placeholder("跳转到会话、视图或执行命令...")
            .on_edit(|st: &mut OabRuneState| &mut st.palette_edit)
            .on_key_preview(move |st: &mut OabRuneState, ev, _tx| {
                if st.palette_edit.is_composing() { return false; }
                let len = collect_entries(st).len();
                match ev.key {
                    Key::Escape => {
                        st.close_overlay();
                        true
                    }
                    Key::Down => {
                        if len > 0 {
                            st.palette_selected = (st.palette_selected + 1) % len;
                        }
                        true
                    }
                    Key::Up => {
                        if len > 0 {
                            st.palette_selected = if st.palette_selected == 0 {
                                len - 1
                            } else {
                                st.palette_selected - 1
                            };
                        }
                        true
                    }
                    Key::Enter => {
                        if let Some(act) = actions.get(st.palette_selected.min(len.saturating_sub(1))).cloned() {
                            execute_action(st, act);
                        }
                        true
                    }
                    _ => false,
                }
            })
            .build(kit),
    );

    let top_bar = row()
        .w_full()
        .center_y()
        .gap(8.0)
        .px(14.0)
        .py(10.0)
        .child(theme::ic(&icons::MAGNIFYING_GLASS, 15.0, p.ink_muted))
        .child(search_input)
        .child(
            text("ESC")
                .font(theme::ts_mono(10.5))
                .color(p.ink_dim),
        );

    let mut list_col = col().w_full().padding(6.0).gap(2.0);
    if entries.is_empty() {
        list_col = list_col.child(
            el().w_full().py(24.0).center().child(
                text("没有匹配的会话或命令")
                    .font(theme::ts_body(12.5))
                    .color(p.ink_dim),
            ),
        );
    } else {
        for (idx, entry) in entries.into_iter().enumerate() {
            let active = idx == selected_idx;
            let act = entry.action;
            let leading = if let Some((h, proj)) = entry.harness {
                theme::monogram_badge(&h, &proj, s.panel.dark_mode, 18.0)
            } else {
                theme::ic(entry.icon, 14.0, if active { p.ink } else { p.ink_muted })
            };
            let item = row()
                .key(format!("palette_item_{}", entry.id))
                .w_full()
                .center_y()
                .gap(10.0)
                .px(10.0)
                .py(7.0)
                .radius(7.0)
                .hover(if active { Color::TRANSPARENT } else { p.hover_fill })
                .press_scale(0.985)
                .motion(motion::SNAP)
                .focusable(true)
                .on_press(move |st: &mut OabRuneState| {
                    execute_action(st, act.clone());
                })
                .child(theme::matched_pill_slot(
                    "palette_active_pill",
                    active,
                    7.0,
                    p.layer_02,
                ));
            list_col = list_col.child(
                item.child(leading)
                    .child(
                        col()
                            .grow(1.0)
                            .min_w(0.0)
                            .gap(1.0)
                            .child(
                                text(&entry.title)
                                    .truncate()
                                    .help_when_truncated(entry.title.clone())
                                    .font(theme::ts_medium(13.0))
                                    .color(p.ink),
                            )
                            .child(
                                text(&entry.subtitle)
                                    .truncate()
                                    .help_when_truncated(entry.subtitle.clone())
                                    .font(theme::ts_body(11.0))
                                    .color(p.ink_dim),
                            ),
                    )
                    .child(
                        row()
                            .px(6.0)
                            .py(2.0)
                            .radius(5.0)
                            .fill(p.layer_01)
                            .child(
                                text(entry.badge)
                                    .font(theme::ts_mono(10.5))
                                    .color(p.ink_muted),
                            ),
                    ),
            );
        }
    }

    let footer = row()
        .w_full()
        .center_y()
        .gap(12.0)
        .px(14.0)
        .py(7.0)
        .child(
            text("↑↓ 选择 · Enter 确认 · Esc 关闭")
                .font(theme::ts_body(11.0))
                .color(p.ink_dim),
        )
        .child(el().grow(1.0))
        .child(
            text("Ctrl/Cmd+K")
                .font(theme::ts_mono(10.5))
                .color(p.ink_dim),
        );

    let mut card = col()
        .key("oab_quick_switcher")
        .modal(true, |st: &mut OabRuneState| st.close_overlay())
        .w(540.0)
        .radius(12.0)
        .fill(p.elevated)
        .border(1.0, p.hairline_strong)
        .transition(theme::popover_anchored_transition(Vec2::new(0.5, 0.0), 0.0, -8.0))
        .on_press(|_: &mut OabRuneState| {})
        .child(top_bar)
        .child(theme::hairline_h(&p))
        .child(
            col()
                .w_full()
                .max_h(320.0)
                .scroll(ScrollSpec::default())
                .child(list_col),
        )
        .child(theme::hairline_h(&p))
        .child(footer);

    card = theme::elevate(card, kit, &kit.elevation.overlay);

    Some(
        col()
            .key("oab_quick_switcher_backdrop")
            .absolute(0.0, 0.0)
            .w_full()
            .h_full()
            .items_center()
            .pt(84.0)
            .fill(theme::with_alpha(p.scrim, 0.35))
            .transition(theme::modal_scrim_transition())
            .on_press(|st: &mut OabRuneState| st.close_overlay())
            .child(card),
    )
}
