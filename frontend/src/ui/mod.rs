pub mod app_state;
pub mod chat;
pub mod composer;
pub mod connectors;
pub mod conversations;
pub mod inspector;
pub mod modals;
pub mod overlays;
pub mod palette;
pub mod sessions;
pub mod sidebar;
pub mod theme;

use crate::state::{PrimaryView, session_friendly_title};
use app_state::OabRuneState;
use rune::tok::motion;
use rune::{El, Transition, col, el, row, text};
use rune_kit::Spinner;
use rune_theme_opencode::icons;

pub const TITLEBAR_H: f32 = 40.0;

pub fn view(s: &OabRuneState, cx: &mut rune::Cx<OabRuneState>) -> El {
    let p = theme::palette(s.panel.dark_mode);
    cx.caption_color(p.ink);
    cx.titlebar_height(TITLEBAR_H);
    let insets = cx.chrome_insets();

    let sheet_corners = if s.sidebar_open {
        [10.0, 0.0, 0.0, 0.0]
    } else {
        [0.0; 4]
    };
    let mut main_sheet = col()
        .key("oab_main_sheet")
        .w_full()
        .grow(1.0)
        .min_w(0.0)
        .min_h(0.0)
        .fill(p.bg_base)
        .corners(sheet_corners)
        .clip_corners(sheet_corners)
        .motion(theme::SIDE_SPRING);

    if s.sidebar_open {
        main_sheet = main_sheet.border(1.0, p.hairline);
    }

    if let Some(banner) = view_status_banner(s, &p) {
        main_sheet = main_sheet.child(banner);
    }

    let body = match s.panel.primary_view {
        PrimaryView::Workspace => row()
            .key("oab_workspace_split")
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .fill(p.bg_base)
            .transition(theme::page_edge_transition(false))
            .child(
                col()
                    .grow(1.0)
                    .min_w(0.0)
                    .h_full()
                    .min_h(0.0)
                    .motion(theme::SIDE_SPRING)
                    .child(chat::view(s)),
            )
            .child(inspector::view(s)),
        PrimaryView::Matrix => sessions::view(s),
        PrimaryView::Connectors => connectors::view(s),
    };

    let page_stage = col()
        .key("oab_page_stage")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .clip_soft(0.0)
        .child(body);

    main_sheet = main_sheet
        .child(page_stage)
        .child(
            theme::hairline_h(&p)
                .key("oab_sheet_footer_sep")
                .transition(Transition::none()),
        )
        .child(view_sheet_footer(s, &p));

    let main_wrap = col()
        .key("oab_main_wrap")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .pt(if s.sidebar_open { 1.0 } else { 0.0 })
        .motion(theme::SIDE_SPRING)
        .child(main_sheet);

    let titlebar = view_titlebar(s, &p, insets);
    let body_row = row()
        .key("oab_body_row")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .child(sidebar::view(s))
        .child(main_wrap);

    let shell = col()
        .key("oab_root_shell")
        .w_full()
        .h_full()
        .fill(p.bg_deep)
        .motion(motion::SETTLE)
        .child(titlebar)
        .child(body_row);

    let mut root = el()
        .key("oab_root_stack")
        .w_full()
        .h_full()
        .child(shell);

    if let Some(overlay) = &s.open_overlay {
        if *overlay != crate::ui::app_state::Overlay::QuickSwitcher {
            root = root.child(
                el().key("oab_overlay_backdrop")
                    .absolute(0.0, 0.0)
                    .w_full()
                    .h_full()
                    .transition(Transition::opacity().springs(motion::pair::SNAP))
                    .on_press(|st: &mut OabRuneState| st.close_overlay()),
            );
        }
        if let Some(pop) = overlays::view_hub_popover(s)
            .or_else(|| overlays::view_tailnet_popover(s))
            .or_else(|| overlays::view_thread_switcher(s))
            .or_else(|| sessions::matrix_popover_view(s))
            .or_else(|| palette::view(s))
        {
            root = root.child(pop);
        }
    }

    if let Some(modal) = modals::view(s) {
        root = root.child(modal);
    }

    root = root.child(overlays::view_toasts(s));

    root
}

fn view_status_banner(s: &OabRuneState, p: &theme::Palette) -> Option<El> {
    let maintenance = s.panel.in_maintenance();
    if !maintenance && s.panel.connection_error.is_none() {
        return None;
    }
    let col_accent = if maintenance { p.info } else { p.danger };
    let bg = if maintenance { p.info_bg } else { p.danger_bg };
    let mut r = row()
        .key("oab_connection_banner")
        .w_full()
        .center_y()
        .gap(10.0)
        .px(16.0)
        .py(7.0)
        .flex_wrap()
        .fill(bg)
        .transition(
            Transition::offset(0.0, -8.0)
                .combined(Transition::opacity())
                .hold_layout()
                .springs(motion::pair::SNAP),
        );

    if maintenance {
        r = r
            .child(Spinner::new().size(13.0).color(col_accent).build(s.kit()))
            .child(
                text("Hub 维护/重启中。草稿已保留，恢复后自动刷新，不会自动重发。")
                    .font(theme::ts_body(12.5))
                    .color(col_accent),
            );
    } else if let Some(detail) = &s.panel.connection_error {
        r = r
            .child(theme::ic(&icons::WARNING, 13.0, col_accent))
            .child(
                text(format!("后端未同步 {} · {detail}", s.panel.backend_url))
                    .font(theme::ts_body(12.5))
                    .color(col_accent),
            )
            .child(
                theme::subtle_button(
                    "banner_retry_btn",
                    Some(&icons::RESET),
                    "立即重试",
                    true,
                    p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.send_action(st.panel.refresh_action());
                }),
            );
    }
    Some(r)
}

fn view_sheet_footer(s: &OabRuneState, p: &theme::Palette) -> El {
    let left_text = if let Some(sess) = s.panel.resolve_selected_session() {
        let title = session_friendly_title(&sess);
        format!("{} · {} · #{}", sess.project_path, title, sess.short_id)
    } else {
        format!("{} · {}", s.panel.backend_url, s.panel.identity)
    };

    let ws_col = if s.panel.ws_connected {
        p.success
    } else {
        p.ink_dim
    };
    let ws_label = if s.panel.ws_connected {
        "WS 实时"
    } else {
        "轮询中"
    };

    row()
        .key("oab_sheet_footer")
        .w_full()
        .h(28.0)
        .px(14.0)
        .center_y()
        .gap(10.0)
        .fill(p.bg_base)
        .instant_changes()
        .child(theme::ic(&icons::FOLDER, 12.0, p.ink_dim))
        .child(
            text(&left_text)
                .grow(1.0)
                .min_w(0.0)
                .truncate_middle()
                .help_when_truncated(left_text.clone())
                .font(theme::ts_mono(11.0))
                .color(p.ink_dim),
        )
        .child(
            row()
                .center_y()
                .gap(5.0)
                .child(theme::live_dot(ws_col, 6.0, s.panel.ws_connected))
                .child(text(ws_label).font(theme::ts_body(11.0)).color(p.ink_muted)),
        )
        .child(
            text("⌘K 快捷面板 · ⌘B 侧栏 · ⌘I 详情")
                .font(theme::ts_body(11.0))
                .color(p.ink_dim),
        )
}

fn view_titlebar(s: &OabRuneState, p: &theme::Palette, insets: rune::ChromeInsets) -> El {
    let toggle_btn = theme::ghost_pill_label(
        if s.sidebar_open {
            "sidebar_collapse_btn"
        } else {
            "sidebar_expand_btn"
        },
        Some(if s.sidebar_open {
            &icons::LAYOUT_LEFT_PARTIAL
        } else {
            &icons::LAYOUT_LEFT
        }),
        "",
        14.0,
        false,
        p.ink_muted,
        p.ink_muted,
        p,
    )
    .help(if s.sidebar_open {
        "收起侧边栏 (Ctrl/Cmd+B)"
    } else {
        "展开侧边栏 (Ctrl/Cmd+B)"
    })
    .on_press(|st: &mut OabRuneState| {
        st.sidebar_open = !st.sidebar_open;
    });

    let brand = row()
        .key("sidebar_brand_home")
        .center_y()
        .gap(7.0)
        .px(6.0)
        .py(4.0)
        .radius(6.0)
        .hover(p.hover_fill)
        .press(p.active_fill)
        .motion(motion::SNAPPY)
        .focusable(true)
        .on_press(|st: &mut OabRuneState| {
            st.switch_primary_view(PrimaryView::Workspace);
            st.panel.workspace_target = None;
            st.close_overlay();
        })
        .child(el().size(8.0, 8.0).radius(4.0).fill(p.brand).a11y_hidden())
        .child(text("OAB").font(theme::ts_strong(13.0)).color(p.ink))
        .child(
            text(oab_sys::hub::profile_name())
                .font(theme::ts_body(11.0))
                .color(p.ink_dim),
        );

    let palette_btn = theme::ghost_pill_label(
        "sidebar_palette_btn",
        Some(&icons::MAGNIFYING_GLASS),
        "⌘K",
        11.0,
        false,
        p.ink_dim,
        p.ink_dim,
        p,
    )
    .help("快速切换 (Ctrl/Cmd+K)")
    .on_press(|st: &mut OabRuneState| {
        st.open_quick_switcher();
    });

    row()
        .key("oab_titlebar")
        .w_full()
        .h(TITLEBAR_H)
        .fill(p.bg_deep)
        .center_y()
        .window_drag()
        .pl(insets.leading + 10.0)
        .pr(insets.trailing + 10.0)
        .gap(6.0)
        .instant_changes()
        .child(toggle_btn)
        .child(brand)
        .child(palette_btn)
        .child(el().grow(1.0))
}
