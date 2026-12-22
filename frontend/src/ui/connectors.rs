use crate::state::{PanelState, UiAction};
use crate::ui::app_state::OabRuneState;
use crate::ui::theme;
use oab_protocol::api::{ConnectorMode, ConnectorSetupRequest, HarnessDescriptor};
use rune::tok::motion;
use rune::{El, ScrollSpec, Tx, col, el, row, text};
use rune_kit::{Badge, BadgeVariant, TextInput};
use rune_theme_opencode::icons;
use std::f32::consts::FRAC_PI_2;

pub fn view(s: &OabRuneState) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let installed_n = s.panel.harnesses.iter().filter(|h| h.installed).count();
    let total_n = s.panel.harnesses.len();

    let top_hdr = row()
        .key("connectors_hdr")
        .w_full()
        .h(46.0)
        .px(16.0)
        .center_y()
        .gap(8.0)
        .instant_changes()
        .child(theme::ic(&icons::MCP, 15.0, p.ink))
        .child(text("接入中心").font(theme::ts_strong(14.0)).color(p.ink))
        .child(
            Badge::new(format!("已检测到配置 {installed_n}/{total_n}"))
                .variant(if installed_n > 0 {
                    BadgeVariant::Success
                } else {
                    BadgeVariant::Neutral
                })
                .build(kit),
        )
        .child(el().grow(1.0))
        .child(
            theme::ghost_pill_label(
                "conn_intro_toggle",
                Some(&icons::CHEVRON_RIGHT),
                "桥接模式说明",
                12.0,
                s.connectors_intro_open,
                p.ink_muted,
                p.ink_muted,
                &p,
            )
            .on_press(|st: &mut OabRuneState| {
                st.connectors_intro_open = !st.connectors_intro_open;
            }),
        );

    let mut content = col().w_full().max_w(980.0).gap(12.0);

    if s.connectors_intro_open {
        content = content.child(
            col()
                .key("conn_intro_card")
                .w_full()
                .padding(12.0)
                .gap(4.0)
                .radius(10.0)
                .fill(p.layer_01)
                .border(1.0, p.hairline)
                .transition(theme::fold_transition())
                .child(
                    text("· Direct WS Plugin: 原生内置 WebSocket 扩展，自动注册并在本面板发起对话或任务后主动唤醒对应终端。")
                        .font(theme::ts_body(12.0))
                        .color(p.ink_muted)
                        .wrap(),
                )
                .child(
                    text("· Plain MCP: 纯 MCP 协议接入，无需安装外部扩展但仅支持被动轮询或单次调用，适合轻量化快速桥接。")
                        .font(theme::ts_body(12.0))
                        .color(p.ink_muted)
                        .wrap(),
                )
                .child(
                    text(crate::state::parity_tooltip("/mcp", "oab.send"))
                        .font(theme::ts_mono(11.0))
                        .color(p.ink_dim)
                        .wrap(),
                ),
        );
    }

    let path_input = el().key("conn_project_path_input").grow(1.0).min_w(0.0).child(
        TextInput::new(&s.setup_project_edit)
            .width(None)
            .placeholder("填写目标项目路径")
            .on_edit(|st: &mut OabRuneState| &mut st.setup_project_edit)
            .build(kit),
    );

    let setup_bar = row()
        .key("conn_setup_bar")
        .w_full()
        .center_y()
        .gap(10.0)
        .px(14.0)
        .py(10.0)
        .radius(10.0)
        .fill(p.layer_01)
        .border(1.0, p.hairline)
        .flex_wrap()
        .transition(rune::Transition::none())
        .child(
            text("目标项目路径")
                .font(theme::ts_medium(12.0))
                .color(p.ink_muted),
        )
        .child(path_input)
        .child(text("面板只写入指定项目。用户级或桌面接入请在 Hub 所在机器使用 CLI。").font(theme::ts_body(12.0)).color(p.ink_dim));

    content = content.child(setup_bar);

    for h in &s.panel.harnesses {
        content = content.child(harness_card(s, h, &p));
    }

    col()
        .key("connectors_view")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .fill(p.bg_base)
        .transition(theme::page_edge_transition(true))
        .child(top_hdr)
        .child(theme::hairline_h(&p))
        .child(
            col()
                .key("connectors_scroll")
                .w_full()
                .grow(1.0)
                .min_h(0.0)
                .items_center()
                .px(24.0)
                .py(18.0)
                .mount_whole()
                .scroll(ScrollSpec::default())
                .child(content),
        )
}

fn harness_card(s: &OabRuneState, h: &HarnessDescriptor, p: &theme::Palette) -> El {
    let kit = s.kit();
    let mode_text = match h.connector_mode {
        ConnectorMode::ChildEnvSocket => "Child Env Socket",
        ConnectorMode::HostPluginPipe => "Host Plugin Pipe",
        ConnectorMode::HookHandshakeRpc => "Hook Handshake RPC",
        ConnectorMode::DaemonWrapperWs => "Daemon Wrapper WS",
        ConnectorMode::LeaderAcpStdio => "Leader ACP Stdio",
        ConnectorMode::DirectWsPlugin => "Direct WS Plugin",
        ConnectorMode::BackendHttpMcpOnly => "HTTP MCP Only",
    };

    let header = row()
        .w_full()
        .center_y()
        .gap(8.0)
        .flex_wrap()
        .child(theme::monogram_badge(
            &h.id,
            &h.display_name,
            s.panel.dark_mode,
            22.0,
        ))
        .child(
            text(&h.display_name)
                .font(theme::ts_strong(14.0))
                .color(p.ink),
        )
        .child(
            Badge::new(if h.installed { "已检测到配置" } else { "未确认配置" })
                .variant(if h.installed {
                    BadgeVariant::Success
                } else {
                    BadgeVariant::Neutral
                })
                .build(kit),
        )
        .child(
            Badge::new(mode_text)
                .variant(if h.plain_mcp_supported {
                    BadgeVariant::Subtle
                } else {
                    BadgeVariant::Accent
                })
                .build(kit),
        );

    let mut actions = row().w_full().center_y().gap(8.0).flex_wrap();
    if !matches!(h.id.as_str(), "dsh" | "http-mcp") {
        let id = h.id.clone();
        let enabled = project_setup_request(&id, &s.panel).is_some();
        let mut button = theme::primary_button(format!("harness_install_{id}"), Some(&icons::MCP),
            "写入项目配置", enabled, p.accent);
        if enabled {
            button = button.on_press(move |st: &mut OabRuneState| {
                st.sync_edits_to_panel();
                if let Some(req) = project_setup_request(&id, &st.panel) {
                    st.send_action(UiAction::SetupHarness { harness_id: id.clone(), req });
                }
            });
        }
        actions = actions.child(button);
    }

    if !h.config_snippet.is_empty() {
        let snippet_cp = h.config_snippet.clone();
        let dname = h.display_name.clone();
        actions = actions.child(
            theme::subtle_button(
                format!("harness_copy_cfg_{}", h.id),
                Some(&icons::COPY),
                "复制配置",
                true,
                p,
            )
            .on_press(move |st: &mut OabRuneState, tx: &mut Tx| {
                tx.copy(snippet_cp.clone());
                st.push_toast(false, format!("已复制 [{dname}] 配置片段"));
            }),
        );
    }

    if !h.setup_command.is_empty() {
        let cmd_cp = h.setup_command.clone();
        actions = actions.child(
            theme::ghost_pill_label(
                format!("harness_copy_cmd_{}", h.id),
                Some(&icons::TERMINAL),
                "复制 CLI 命令",
                12.0,
                false,
                p.ink_muted,
                p.ink_muted,
                p,
            )
            .on_press(move |st: &mut OabRuneState, tx: &mut Tx| {
                tx.copy(cmd_cp.clone());
                st.push_toast(false, format!("已复制命令: {cmd_cp}"));
            }),
        );
    }

    let mut card = col()
        .key(format!("harness_card_{}", h.id))
        .w_full()
        .px(16.0)
        .py(14.0)
        .gap(6.0)
        .radius(10.0)
        .fill(p.layer_01)
        .border(1.0, p.hairline)
        .transition(rune::Transition::none())
        .child(header)
        .child(
            text(&h.status_detail)
                .font(theme::ts_body(12.5))
                .color(p.ink_muted)
                .wrap(),
        )
        .child(
            text(format!(
                "唤醒机制: {}  ·  {}",
                h.wake_mechanism, h.plain_mcp_limitation
            ))
            .font(theme::ts_body(12.0))
            .color(p.ink_dim)
            .wrap(),
        )
        .child(actions);

    if !h.config_snippet.is_empty() {
        let expanded = s.expanded_snippets.contains(&h.id);
        let hid_toggle = h.id.clone();
        card = card.child(
            row()
                .key(format!("harness_snip_toggle_{}", h.id))
                .center_y()
                .gap(4.0)
                .px(4.0)
                .py(2.0)
                .radius(4.0)
                .hover(p.hover_fill)
                .focusable(true)
                .on_press(move |st: &mut OabRuneState| {
                    if !st.expanded_snippets.remove(&hid_toggle) {
                        st.expanded_snippets.insert(hid_toggle.clone());
                    }
                })
                .child(
                    theme::ic(&icons::CHEVRON_RIGHT, 11.0, p.ink_dim)
                        .rotate(if expanded { FRAC_PI_2 } else { 0.0 })
                        .motion(motion::SNAP),
                )
                .child(
                    text("查看配置片段")
                        .font(theme::ts_body(12.0))
                        .color(p.ink_dim),
                ),
        );
        if expanded {
            card = card.child(
                el().key(format!("harness_snip_box_{}", h.id))
                    .w_full()
                    .padding(10.0)
                    .radius(8.0)
                    .fill(p.bg_base)
                    .border(1.0, p.hairline)
                    .transition(theme::fold_transition())
                    .child(
                        text(&h.config_snippet)
                            .font(theme::ts_mono(11.5))
                            .color(p.ink_muted)
                            .wrap(),
                    ),
            );
        }
    }

    card
}
/// HTTP connector setup is project-scoped. Direct HTTP MCP needs no setup;
/// DSH's plugin is installed by its own CLI, not by the Hub.
fn project_setup_request(id: &str, state: &PanelState) -> Option<ConnectorSetupRequest> {
    let path = state.setup_project_path.trim();
    if state.in_maintenance() || path.is_empty() || matches!(id, "dsh" | "http-mcp") {
        return None;
    }
    Some(ConnectorSetupRequest {
        project_path: Some(path.to_owned()),
        identity: state.explicit_identity.then(|| state.identity.clone()),
        desktop: Some(false),
        backend_url: Some(state.backend_url.clone()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panel_offers_only_explicit_project_writes() {
        let mut state = PanelState::new("http://127.0.0.1:5002".into());
        assert!(project_setup_request("omp", &state).is_none());
        state.setup_project_path = "    ".into();
        assert!(project_setup_request("claude", &state).is_none());
        state.setup_project_path = "  /chosen/project  ".into();
        let req = project_setup_request("antigravity", &state).unwrap();
        assert_eq!(req.project_path.as_deref(), Some("/chosen/project"));
        assert_eq!(req.desktop, Some(false));
        assert_eq!(req.identity, None);
        state.explicit_identity = true;
        assert_eq!(project_setup_request("omp", &state).unwrap().identity.as_deref(), Some(state.identity.as_str()));
        assert_eq!(req.backend_url.as_deref(), Some(state.backend_url.as_str()));
        // Verify connector exclusions independently, with a valid project and a healthy Hub.
        assert!(project_setup_request("dsh", &state).is_none());
        assert!(project_setup_request("http-mcp", &state).is_none());
        let backend = state.backend_url.clone();
        state.apply_update(crate::state::UiUpdate::maintenance(&backend, std::time::Duration::from_secs(1)));
        assert!(project_setup_request("omp", &state).is_none());
    }
}
