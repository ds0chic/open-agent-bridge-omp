pub mod connectors;
pub mod conversations;
pub mod sessions;

use crate::state::{parity_tooltip, ActiveTab, PanelState, UiAction};
use eframe::egui;
use tokio::sync::mpsc::UnboundedSender;

pub fn render_app(ctx: &egui::Context, state: &mut PanelState, action_tx: &UnboundedSender<UiAction>) {
    egui::TopBottomPanel::top("oab_top_bar").show(ctx, |ui| {
        ui.add_space(4.0);
        ui.horizontal_wrapped(|ui| {
            ui.heading("Open Agent Bridge V2");
            ui.separator();

            let ws_color = if state.ws_connected {
                egui::Color32::from_rgb(46, 184, 92)
            } else {
                egui::Color32::from_rgb(220, 76, 70)
            };
            ui.colored_label(
                ws_color,
                if state.ws_connected { "● WS 已连接" } else { "○ WS 离线" },
            );

            ui.label("后端:");
            let resp = ui.add(
                egui::TextEdit::singleline(&mut state.backend_url_draft)
                    .desired_width(190.0)
                    .hint_text("http://127.0.0.1:4999"),
            );
            let switch_clicked = ui
                .button("重连/切换后端")
                .on_hover_text(parity_tooltip(
                    "GET /api/v1/status + WS /api/v1/ws",
                    "hub_status()",
                ))
                .clicked()
                || (resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)));
            if switch_clicked {
                let next_url = state.backend_url_draft.trim().trim_end_matches('/').to_string();
                if !next_url.is_empty() {
                    state.switch_backend(next_url.clone());
                    let _ = action_tx.send(UiAction::SwitchBackend(next_url));
                }
            }

            ui.separator();
            if ui
                .button("🔄 刷新")
                .on_hover_text(parity_tooltip(
                    "GET /api/v1/status + /sessions + /harnesses + /conversations",
                    "hub_status() + find_sessions() + channel_inbox()",
                ))
                .clicked()
            {
                let _ = action_tx.send(UiAction::RefreshAll {
                    offset: state.conversation_offset,
                    identity: state.identity.clone(),
                    pending_only: state.pending_only,
                    include_suppressed: state.include_suppressed,
                    selected_conv_id: state.selected_conv_id.clone(),
                });
            }

            if ui
                .button("🩺 一键恢复全部掉线")
                .on_hover_text(parity_tooltip(
                    "POST /api/v1/heal {all:true}",
                    "heal_session(all=true)",
                ))
                .clicked()
            {
                let _ = action_tx.send(UiAction::HealAll {
                    identity: state.identity.clone(),
                });
            }

            if ui
                .button("🧹 清理陈旧残留 (GC)")
                .on_hover_text(parity_tooltip(
                    "POST /api/v1/gc",
                    "heal_session(gc=true)",
                ))
                .clicked()
            {
                let _ = action_tx.send(UiAction::RunGc {
                    identity: state.identity.clone(),
                });
            }
        });

        ui.add_space(3.0);
        ui.horizontal_wrapped(|ui| {
            ui.selectable_value(&mut state.active_tab, ActiveTab::Sessions, "🖥 会话与进程矩阵");
            ui.selectable_value(&mut state.active_tab, ActiveTab::Conversations, "💬 对话与回执流");
            ui.selectable_value(&mut state.active_tab, ActiveTab::Connectors, "🔌 Harness 接入中心");

            if let Some(st) = &state.status {
                ui.separator();
                ui.label(format!(
                    "在线:{}  替身:{}  可恢复:{}  待Attach:{}  待回:{}  归档:{}  |  HTTP MCP: {}",
                    st.counts.online,
                    st.counts.surrogates,
                    st.counts.recoverable,
                    st.counts.needs_attach,
                    st.counts.pending_replies,
                    st.counts.suppressed_conversations,
                    st.http_mcp_endpoint
                ));
            }
        });
        ui.add_space(4.0);
    });

    egui::TopBottomPanel::bottom("oab_bottom_status").show(ctx, |ui| {
        ui.add_space(2.0);
        let color = if state.banner_is_err {
            egui::Color32::from_rgb(235, 90, 90)
        } else {
            egui::Color32::from_rgb(130, 210, 150)
        };
        ui.colored_label(color, &state.banner_text);
        ui.add_space(2.0);
    });

    egui::CentralPanel::default().show(ctx, |ui| match state.active_tab {
        ActiveTab::Sessions => sessions::render(ui, state, action_tx),
        ActiveTab::Conversations => conversations::render(ui, state, action_tx),
        ActiveTab::Connectors => connectors::render(ui, state, action_tx),
    });
}
