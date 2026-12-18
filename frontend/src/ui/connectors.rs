use crate::state::{parity_tooltip, PanelState, UiAction};
use crate::ui::theme;
use eframe::egui;
use lucide_icons::Icon;
use oab_protocol::api::{ConnectorMode, ConnectorSetupRequest, HarnessDescriptor};
use tokio::sync::mpsc::UnboundedSender;

fn mode_name(m: &ConnectorMode) -> &'static str {
    match m {
        ConnectorMode::ChildEnvSocket => "子进程 Env Socket",
        ConnectorMode::HostPluginPipe => "宿主扩展 Pipe (TS)",
        ConnectorMode::HookHandshakeRpc => "Hooks + Attach CSRF",
        ConnectorMode::DaemonWrapperWs => "WS Wrapper 守护",
        ConnectorMode::LeaderAcpStdio => "ACP Leader Stdio",
        ConnectorMode::DirectWsPlugin => "直连 /ws 插件",
        ConnectorMode::BackendHttpMcpOnly => "纯后端 HTTP MCP",
    }
}

pub fn render(ui: &mut egui::Ui, state: &mut PanelState, action_tx: &UnboundedSender<UiAction>) {
    let p = theme::palette(state.dark_mode);
    egui::CentralPanel::default()
        .frame(theme::canvas_frame(&p))
        .show(ui, |ui| {
            egui::CollapsingHeader::new(theme::ic_job(
                Icon::Lightbulb,
                "架构说明：为什么 OAB 同时提供「纯 HTTP MCP」与「专属唤醒连接器」？",
                13.0,
                p.ink_muted,
            ))
            .default_open(false)
            .show(ui, |ui| {
                ui.label(
                    egui::RichText::new("1) Tool Plane（工具面）：控制端、编排器或脚本可直接连 POST /mcp（只接后端 oab-server），零前端、零本地适配器即可调用全部 16 个工具（含 Tailscale 跨机工具）。")
                        .color(p.ink_muted),
                );
                ui.label(
                    egui::RichText::new("2) Wake & Binding Plane（唤醒与绑话面）：普通 MCP 只能被动响应，沉睡中的 Coding Agent 需要各自 Harness 专属连接器才能在空闲时被实时唤醒并绑定精确 PID 与原生 Session ID。")
                        .color(p.ink_muted),
                );
            });

            ui.add_space(6.0);
            ui.horizontal_wrapped(|ui| {
                ui.label(egui::RichText::new("目标项目路径").small().color(p.ink_muted));
                ui.add(
                    egui::TextEdit::singleline(&mut state.setup_project_path)
                        .desired_width(340.0)
                        .hint_text("C:\\path\\to\\project"),
                );
                ui.weak("面板仅写入指定的项目目录。用户级或桌面接入请在 Hub 所在机器运行相应 CLI 命令。");
            });

            theme::soft_separator(ui, &p);

            let harnesses = state.harnesses.clone();
            if harnesses.is_empty() {
                ui.vertical_centered(|ui| {
                    ui.add_space(64.0);
                    ui.label(
                        egui::RichText::new("尚未获取到 Harness 列表，请确认后端已连接后点击右上角刷新。")
                            .color(p.ink_muted),
                    );
                });
                return;
            }

            let (installed, pending): (Vec<HarnessDescriptor>, Vec<HarnessDescriptor>) =
                harnesses.into_iter().partition(|h| h.installed);

            egui::ScrollArea::vertical()
                .id_salt("connectors_scroll_area")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    if !installed.is_empty() {
                        ui.label(
                            egui::RichText::new(format!("已检测到配置 ({})", installed.len()))
                                .size(13.0)
                                .strong()
                                .color(p.ink_muted),
                        );
                        ui.add_space(6.0);
                        for h in &installed {
                            render_harness_card(ui, state, h, &p, action_tx);
                        }
                        ui.add_space(10.0);
                    }

                    if !pending.is_empty() {
                        ui.label(
                            egui::RichText::new(format!("未确认配置 ({})", pending.len()))
                                .size(13.0)
                                .strong()
                                .color(p.ink_muted),
                        );
                        ui.add_space(6.0);
                        for h in &pending {
                            render_harness_card(ui, state, h, &p, action_tx);
                        }
                    }
                });
        });
}

fn render_harness_card(
    ui: &mut egui::Ui,
    state: &mut PanelState,
    h: &HarnessDescriptor,
    p: &theme::Palette,
    action_tx: &UnboundedSender<UiAction>,
) {
    egui::Frame::new()
        .fill(p.sidebar)
        .stroke(egui::Stroke::new(1.0, p.hairline))
        .corner_radius(egui::CornerRadius::same(10))
        .inner_margin(egui::Margin::symmetric(14, 12))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal_wrapped(|ui| {
                let (dot_lbl, dot_col) = if h.installed {
                    ("● 已检测到配置", p.success)
                } else {
                    ("○ 未确认配置", p.warning)
                };
                ui.colored_label(dot_col, egui::RichText::new(dot_lbl).small().strong());
                ui.strong(egui::RichText::new(&h.display_name).size(14.5));
                ui.label(
                    egui::RichText::new(&h.id)
                        .small()
                        .monospace()
                        .color(p.ink_dim),
                );
                ui.label(
                    egui::RichText::new(format!("·  {}", mode_name(&h.connector_mode)))
                        .small()
                        .color(p.ink_muted),
                );
                let (mcp_txt, mcp_col) = if h.plain_mcp_supported {
                    ("纯 MCP 支持", p.success)
                } else {
                    ("需唤醒连接器", p.ink_muted)
                };
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.label(egui::RichText::new(mcp_txt).small().color(mcp_col));
                });
            });

            ui.add_space(3.0);
            ui.label(
                egui::RichText::new(&h.status_detail)
                    .small()
                    .color(p.ink_muted),
            );
            ui.label(
                egui::RichText::new(format!(
                    "唤醒机制: {}  ·  {}",
                    h.wake_mechanism, h.plain_mcp_limitation
                ))
                .small()
                .color(p.ink_dim),
            );

            ui.add_space(6.0);
            ui.horizontal_wrapped(|ui| {
                if let Some(req) = project_setup_request(&h.id, state) {
                    let btn = theme::subtle_button(theme::ic_job(Icon::Zap, "写入项目配置", 12.5, p.ink), p);
                    if ui.add_enabled(!state.in_maintenance(), btn).on_hover_text(parity_tooltip(
                        &format!("POST /api/v1/harnesses/{}/setup", h.id),
                        &format!("manage_connectors(action=\"setup\", harness=\"{}\")", h.id),
                    )).clicked() {
                        let _ = action_tx.send(UiAction::SetupHarness {
                            harness_id: h.id.clone(), req,
                        });
                    }
                } else if h.id != "http-mcp" && h.id != "dsh" {
                    ui.weak("写入项目配置前请先填写路径");
                }

                if !h.config_snippet.is_empty()
                    && ui
                        .add(theme::subtle_button(
                            theme::ic_job(Icon::Copy, "复制配置", 12.5, p.ink),
                            p,
                        ))
                        .on_hover_text(parity_tooltip(
                            "GET /api/v1/harnesses",
                            "manage_connectors(action=\"list\")",
                        ))
                        .clicked()
                {
                    ui.ctx().copy_text(h.config_snippet.clone());
                    state.push_toast(false, format!("已复制 [{}] 配置片段", h.display_name));
                }

                if !h.setup_command.is_empty()
                    && ui
                        .add(theme::ghost_pill(
                            theme::ic_job(Icon::Terminal, "复制 CLI 命令", 12.0, p.ink_muted),
                            false,
                            p,
                        ))
                        .on_hover_text(&h.setup_command)
                        .clicked()
                {
                    ui.ctx().copy_text(h.setup_command.clone());
                    state.push_toast(false, format!("已复制命令: {}", h.setup_command));
                }
            });

            if !h.config_snippet.is_empty() {
                ui.add_space(4.0);
                egui::CollapsingHeader::new(
                    egui::RichText::new("查看配置片段")
                        .small()
                        .color(p.ink_dim),
                )
                .id_salt(("harness_snippet_preview", &h.id))
                .default_open(false)
                .show(ui, |ui| {
                    let mut snippet = h.config_snippet.as_str();
                    ui.add(
                        egui::TextEdit::multiline(&mut snippet)
                            .font(egui::TextStyle::Monospace)
                            .desired_rows(3)
                            .desired_width(f32::INFINITY),
                    );
                });
            }
        });
    ui.add_space(8.0);
}

/// HTTP connector setup is project-scoped. Direct HTTP MCP needs no setup;
/// DSH's plugin is installed by its own CLI, not by the Hub.
fn project_setup_request(id: &str, state: &PanelState) -> Option<ConnectorSetupRequest> {
    let path = state.setup_project_path.trim();
    if path.is_empty() || matches!(id, "dsh" | "http-mcp") {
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
        assert!(project_setup_request("dsh", &state).is_none());
        assert!(project_setup_request("http-mcp", &state).is_none());
    }
}
