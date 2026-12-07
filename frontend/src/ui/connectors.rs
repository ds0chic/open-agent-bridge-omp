use crate::state::{parity_tooltip, PanelState, UiAction};
use eframe::egui;
use oab_protocol::api::{ConnectorMode, ConnectorSetupRequest};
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
    ui.group(|ui| {
        ui.strong("为什么 OAB 不能只当普通 MCP 接入，而又支持“只接后端”? ");
        ui.label("1) Tool Plane（工具面）：控制端/编排器/外部脚本可直接连 `POST /mcp`（只接后端 `oab-server.exe`），零前端、零本地适配器即可调用全部 15 个工具。");
        ui.label("2) Wake & Binding Plane（唤醒与绑话面）：普通 MCP 只能“被动响应”，沉睡中的 Coding Agent 需要各自 Harness 专属的 Connector（管道 / Hook+Attach / WS Wrapper / ACP）才能在空闲时被实时唤醒并绑定精确 PID 与 Native Session ID。");
    });

    ui.add_space(4.0);
    ui.horizontal_wrapped(|ui| {
        ui.label("安装目标项目目录:");
        ui.add(
            egui::TextEdit::singleline(&mut state.setup_project_path)
                .desired_width(340.0)
                .hint_text("C:\\path\\to\\project"),
        );
        ui.checkbox(&mut state.setup_desktop, "全局/桌面模式 (antigravity/opencode 等)");
    });

    ui.separator();

    let harnesses = state.harnesses.clone();
    if harnesses.is_empty() {
        ui.label("尚未获取到 Harness 列表，请确认后端已连接后点击「刷新」。");
        return;
    }

    egui::ScrollArea::vertical().show(ui, |ui| {
        for h in harnesses {
            ui.group(|ui| {
                ui.horizontal_wrapped(|ui| {
                    let inst_col = if h.installed {
                        egui::Color32::from_rgb(46, 184, 92)
                    } else {
                        egui::Color32::from_rgb(200, 160, 70)
                    };
                    ui.colored_label(inst_col, if h.installed { "✓ 已接入/可用" } else { "· 未配置" });
                    ui.strong(&h.display_name);
                    ui.monospace(format!("[{}]", h.id));
                    ui.label(format!("模式: {}", mode_name(&h.connector_mode)));
                    let mcp_col = if h.plain_mcp_supported {
                        egui::Color32::from_rgb(46, 184, 92)
                    } else {
                        egui::Color32::from_rgb(235, 110, 80)
                    };
                    ui.colored_label(
                        mcp_col,
                        if h.plain_mcp_supported {
                            "纯 MCP: 支持"
                        } else {
                            "纯 MCP: 不足 (需 Wake Connector)"
                        },
                    );
                });

                ui.small(format!("状态: {}", h.status_detail));
                ui.small(format!("限制说明: {}", h.plain_mcp_limitation));
                ui.small(format!("唤醒机制: {}", h.wake_mechanism));

                ui.horizontal_wrapped(|ui| {
                    if ui
                        .button("⚡ 一键安装接入配置")
                        .on_hover_text(parity_tooltip(
                            &format!("POST /api/v1/harnesses/{}/setup", h.id),
                            &format!("manage_connectors(action=\"setup\", harness=\"{}\")", h.id),
                        ))
                        .clicked()
                    {
                        let proj = if state.setup_project_path.trim().is_empty() {
                            None
                        } else {
                            Some(state.setup_project_path.trim().to_string())
                        };
                        let _ = action_tx.send(UiAction::SetupHarness {
                            harness_id: h.id.clone(),
                            req: ConnectorSetupRequest {
                                project_path: proj,
                                identity: Some(state.identity.clone()),
                                desktop: Some(state.setup_desktop),
                                backend_url: Some(state.backend_url.clone()),
                            },
                        });
                    }

                    if ui
                        .button("📋 复制配置片段")
                        .on_hover_text(parity_tooltip(
                            "GET /api/v1/harnesses",
                            "manage_connectors(action=\"list\")",
                        ))
                        .clicked()
                    {
                        ui.ctx().copy_text(h.config_snippet.clone());
                        state.banner_is_err = false;
                        state.banner_text = format!("已复制 [{}] 配置片段到剪贴板", h.id);
                    }
                    ui.monospace(format!("命令: {}", h.setup_command));
                });

                if !h.config_snippet.is_empty() {
                    let mut snippet = h.config_snippet.clone();
                    ui.add(
                        egui::TextEdit::multiline(&mut snippet)
                            .font(egui::TextStyle::Monospace)
                            .desired_rows(3)
                            .desired_width(f32::INFINITY),
                    );
                }
            });
            ui.add_space(4.0);
        }
    });
}
