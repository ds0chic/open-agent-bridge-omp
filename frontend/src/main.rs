#![cfg_attr(windows, windows_subsystem = "windows")]

mod api_client;
mod delivery;
mod refresh;
mod state;
mod timeline;
mod ui;
mod worker;

use anyhow::Result;
use api_client::{spawn_ws_watcher, WsNotice};
use eframe::egui;
use egui_commonmark::CommonMarkCache;
use egui_ltreeview::TreeViewState;
use egui_notify::Toasts;
use refresh::run_self_check;
use state::{ActiveModal, PanelState, PrimaryView, UiAction, UiUpdate};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use ui::workspace::ImeGuardState;
use worker::{spawn_worker, WorkerEvent};

struct CliArgs {
    backend_url: String,
    identity: String,
    explicit_identity: bool,
    self_check: bool,
    dark_mode: bool,
    initial_view: PrimaryView,
    screenshot_out: Option<String>,
}

fn parse_args() -> Result<CliArgs> {
    let mut backend_url = None;
    let mut profile = std::env::var("OAB_PROFILE").unwrap_or_else(|_| "default".into());
    let mut port = None;
    let mut identity = std::env::var("AGENT_BRIDGE_IDENTITY")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "global".into());
    let mut explicit_identity = false;
    let mut self_check = false;
    let mut dark_mode = true;
    let mut initial_view = PrimaryView::Workspace;
    let mut screenshot_out = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--backend-url" | "--registry-url" => {
                backend_url = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("缺少 Hub 地址"))?,
                );
            }
            "--profile" => {
                profile = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("缺少 profile 名称"))?;
            }
            "--port" => {
                port = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("缺少 Hub 端口"))?
                        .parse::<u16>()?,
                );
            }
            s if s.starts_with("--profile=") => profile = s[10..].to_owned(),
            s if s.starts_with("--port=") => port = Some(s[7..].parse::<u16>()?),
            s if s.starts_with("--backend-url=") => backend_url = Some(s[14..].to_owned()),
            s if s.starts_with("--identity=") => {
                identity = s[11..].to_owned();
                explicit_identity = true;
            }
            "--identity" => {
                identity = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("缺少 identity"))?;
                explicit_identity = true;
            }
            "--self-check" => {
                self_check = true;
            }
            "--theme" => {
                if let Some(val) = args.next() {
                    dark_mode = !val.eq_ignore_ascii_case("light");
                }
            }
            "--view" => {
                if let Some(val) = args.next() {
                    initial_view = match val.to_ascii_lowercase().as_str() {
                        "matrix" | "sessions" => PrimaryView::Matrix,
                        "connectors" | "setup" => PrimaryView::Connectors,
                        _ => PrimaryView::Workspace,
                    };
                }
            }
            "--screenshot-out" => {
                if let Some(val) = args.next() {
                    screenshot_out = Some(val);
                }
            }
            _ => {}
        }
    }
    anyhow::ensure!(!identity.trim().is_empty(), "缺少 identity");
    oab_sys::hub::select_profile(&profile)?;
    if oab_sys::hub::profile_name() == "default" && backend_url.is_none() && port.is_none() {
        backend_url = oab_protocol::configured_backend_url();
        if backend_url.is_none() {
            port = std::env::var("OAB_PORT")
                .ok()
                .map(|p| p.parse())
                .transpose()?;
        }
    }
    let backend_url = oab_sys::hub::resolve_backend(backend_url, port)?;
    Ok(CliArgs {
        backend_url: api_client::normalize_backend_url(&backend_url),
        identity,
        explicit_identity,
        self_check,
        dark_mode,
        initial_view,
        screenshot_out,
    })
}

fn write_color_image_bmp(path: &str, img: &egui::ColorImage) -> std::io::Result<()> {
    let w = img.size[0] as u32;
    let h = img.size[1] as u32;
    let row_bytes = w * 4;
    let pixel_bytes = row_bytes * h;
    let file_size = 54u32 + pixel_bytes;
    let mut out = Vec::with_capacity(file_size as usize);
    out.extend_from_slice(b"BM");
    out.extend_from_slice(&file_size.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&54u32.to_le_bytes());
    out.extend_from_slice(&40u32.to_le_bytes());
    out.extend_from_slice(&(w as i32).to_le_bytes());
    out.extend_from_slice(&(-(h as i32)).to_le_bytes()); // top-down DIB
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&32u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&pixel_bytes.to_le_bytes());
    out.extend_from_slice(&2835i32.to_le_bytes());
    out.extend_from_slice(&2835i32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    for px in &img.pixels {
        out.push(px.b());
        out.push(px.g());
        out.push(px.r());
        out.push(px.a());
    }
    std::fs::write(path, out)
}

fn load_first_available_font(paths: &[&str]) -> Option<Vec<u8>> {
    paths.iter().find_map(|p| std::fs::read(p).ok())
}

#[cfg(target_os = "linux")]
fn load_user_emoji_font() -> Option<Vec<u8>> {
    // Allow an unpackaged panel to use a standard per-user font installation.
    // Noto Color Emoji is not a substitute: this build uses outline emoji glyphs.
    let data_home = std::env::var_os("XDG_DATA_HOME")
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| {
            std::env::var_os("HOME").map(|p| std::path::PathBuf::from(p).join(".local/share"))
        })?;
    ["NotoEmoji-Regular.ttf", "NotoEmoji[wght].ttf"]
        .iter()
        .find_map(|name| std::fs::read(data_home.join("fonts").join(name)).ok())
}

fn configure_cjk_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();

    // Register bundled Lucide linear vector icon font in its OWN isolated FontFamily("lucide")
    // so Windows seguisym.ttf / msyh.ttc / emoji-icon-font PUA glyphs can NEVER hijack Lucide icons!
    fonts.font_data.insert(
        "lucide".into(),
        Arc::new(
            egui::FontData::from_static(lucide_icons::LUCIDE_FONT_BYTES).tweak(egui::FontTweak {
                scale: 1.0,
                y_offset_factor: 0.02,
                ..Default::default()
            }),
        ),
    );
    fonts.families.insert(
        egui::FontFamily::Name("lucide".into()),
        vec!["lucide".into()],
    );

    let cjk_candidates = [
        // Windows
        "C:\\Windows\\Fonts\\msyh.ttc",
        "C:\\Windows\\Fonts\\msyhbd.ttc",
        "C:\\Windows\\Fonts\\simhei.ttf",
        "C:\\Windows\\Fonts\\simsun.ttc",
        // macOS
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/System/Library/Fonts/STHeiti Light.ttc",
        // Linux
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    ];
    if let Some(bytes) = load_first_available_font(&cjk_candidates) {
        fonts
            .font_data
            .insert("cjk".into(), Arc::new(egui::FontData::from_owned(bytes)));
        if let Some(fam) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
            fam.insert(0, "cjk".into());
        }
        if let Some(fam) = fonts.families.get_mut(&egui::FontFamily::Monospace) {
            // Keep Hack first for ASCII code alignment, then CJK right after Hack
            let pos = if fam.is_empty() { 0 } else { 1 };
            fam.insert(pos, "cjk".into());
        }
    }

    // System symbol font (covers arrows, geometric & technical symbols)
    let symbol_candidates = [
        "C:\\Windows\\Fonts\\seguisym.ttf",
        "/System/Library/Fonts/Apple Symbols.ttf",
        "/usr/share/fonts/truetype/noto/NotoSansSymbols2-Regular.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ];
    if let Some(bytes) = load_first_available_font(&symbol_candidates) {
        fonts.font_data.insert(
            "sys_symbol".into(),
            Arc::new(egui::FontData::from_owned(bytes)),
        );
        for fam_key in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
            if let Some(fam) = fonts.families.get_mut(&fam_key) {
                let insert_at = fam
                    .iter()
                    .position(|n| n == "egui-icons")
                    .unwrap_or(fam.len());
                fam.insert(insert_at, "sys_symbol".into());
            }
        }
    }

    // System monochrome outline emoji font (covers Unicode 10..15 emojis inside session titles/chat like `🥧`)
    let emoji_candidates = [
        "C:\\Windows\\Fonts\\seguiemj.ttf",
        "/usr/share/fonts/truetype/noto/NotoEmoji-Regular.ttf",
    ];
    let emoji_bytes = load_first_available_font(&emoji_candidates);
    #[cfg(target_os = "linux")]
    let emoji_bytes = emoji_bytes.or_else(load_user_emoji_font);
    if let Some(bytes) = emoji_bytes {
        fonts.font_data.insert(
            "sys_emoji".into(),
            Arc::new(egui::FontData::from_owned(bytes).tweak(egui::FontTweak {
                scale: 0.92,
                ..Default::default()
            })),
        );
        for fam_key in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
            if let Some(fam) = fonts.families.get_mut(&fam_key) {
                fam.push("sys_emoji".into());
            }
        }
    }

    ctx.set_fonts(fonts);
}

struct OabPanelApp {
    state: PanelState,
    tree_state: TreeViewState<u64>,
    md_cache: CommonMarkCache,
    toasts: Toasts,
    ime_state: ImeGuardState,
    applied_dark_mode: Option<bool>,
    title_status: String,
    screenshot_out: Option<String>,
    screenshot_frames: u32,
    action_tx: mpsc::UnboundedSender<UiAction>,
    update_rx: mpsc::UnboundedReceiver<WorkerEvent>,
    ws_rx: mpsc::UnboundedReceiver<WsNotice>,
}

impl OabPanelApp {
    #[allow(clippy::too_many_arguments)]
    fn new(
        cc: &eframe::CreationContext<'_>,
        backend_url: String,
        identity: String,
        explicit_identity: bool,
        initial_dark_mode: bool,
        initial_view: PrimaryView,
        screenshot_out: Option<String>,
        action_tx: mpsc::UnboundedSender<UiAction>,
        update_rx: mpsc::UnboundedReceiver<WorkerEvent>,
        ws_rx: mpsc::UnboundedReceiver<WsNotice>,
    ) -> Self {
        configure_cjk_fonts(&cc.egui_ctx);
        let mut state = PanelState::new(backend_url);
        state.identity = identity;
        state.explicit_identity = explicit_identity;
        state.dark_mode = initial_dark_mode;
        state.primary_view = initial_view;
        ui::theme::apply_theme(&cc.egui_ctx, state.dark_mode);
        let applied_dark_mode = Some(state.dark_mode);
        Self {
            state,
            tree_state: TreeViewState::default(),
            md_cache: CommonMarkCache::default(),
            toasts: Toasts::default(),
            ime_state: ImeGuardState::default(),
            applied_dark_mode,
            title_status: String::new(),
            screenshot_out,
            screenshot_frames: 0,
            action_tx,
            update_rx,
            ws_rx,
        }
    }

    fn handle_global_shortcuts(&mut self, ctx: &egui::Context) {
        // Ctrl+F -> Focus search input (when no modal is open)
        if self.state.active_modal == ActiveModal::None
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::F))
        {
            if self.state.primary_view == PrimaryView::Connectors {
                self.state.primary_view = PrimaryView::Workspace;
            }
            self.state.focus_search_requested = true;
        }

        // Ctrl+R -> Refresh local & remote peers
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::R)) {
            let _ = self.action_tx.send(self.state.refresh_action());
            let _ = self.action_tx.send(UiAction::RefreshPeers {
                identity: self.state.identity.clone(),
                force: true,
            });
        }

        // 5-level single-consume Esc priority stack:
        // 1. IME composition cancel (never steal Esc during IME!)
        // 2. Open Popup / ComboBox
        // 3. ActiveModal cancel
        // 4. Cancel selected reply-to chip (restoring composer focus!)
        // 5. Collapse right Inspector drawer (restoring composer focus!)
        let popup_open = egui::Popup::is_any_open(ctx);
        let has_dismissible = popup_open
            || self.state.active_modal != ActiveModal::None
            || self.state.selected_reply_to.is_some()
            || self.state.inspector_open;
        if !self.ime_state.composing
            && !self.ime_state.had_ime_event_this_frame
            && has_dismissible
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
        {
            let focused_composer = self
                .state
                .workspace_target
                .as_ref()
                .map(|target| self.state.draft_key(target))
                .map(|key| crate::state::PanelState::composer_id(&key))
                .filter(|id| ctx.memory(|m| m.had_focus_last_frame(*id)));
            if popup_open {
                egui::Popup::close_all(ctx);
            } else if self.state.active_modal != ActiveModal::None {
                self.state.cancel_modal();
            } else if self.state.selected_reply_to.is_some() {
                self.state.selected_reply_to = None;
                if let Some(composer_id) = focused_composer {
                    ctx.memory_mut(|m| m.request_focus(composer_id));
                }
            } else if self.state.inspector_open {
                self.state.inspector_open = false;
                if let Some(composer_id) = focused_composer {
                    ctx.memory_mut(|m| m.request_focus(composer_id));
                }
            }
        }
    }
}

impl eframe::App for OabPanelApp {
    fn logic(&mut self, _ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let mut need_refresh = false;
        while let Ok((generation, upd)) = self.update_rx.try_recv() {
            if generation == self.state.backend_generation {
                need_refresh |= self.state.apply_update(upd);
            }
        }
        while let Ok(notice) = self.ws_rx.try_recv() {
            match notice {
                WsNotice::Connected {
                    generation,
                    connected,
                } if generation == self.state.backend_generation => {
                    self.state.observe_ws(connected);
                }
                WsNotice::Maintenance {
                    generation,
                    retry_after,
                } if generation == self.state.backend_generation => {
                    self.state
                        .apply_update(UiUpdate::maintenance(&self.state.backend_url, retry_after));
                }
                WsNotice::RefreshNeeded { generation }
                    if generation == self.state.backend_generation =>
                {
                    need_refresh = true;
                }
                _ => {} // Discard late socket notifications, including A → B → A.
            }
        }

        let title_status = self.state.title_status();
        if self.title_status != title_status {
            self.title_status = title_status.into();
            _ctx.send_viewport_cmd(egui::ViewportCommand::Title(format!(
                "Open Agent Bridge · {} · {title_status}",
                oab_sys::hub::profile_name()
            )));
        }

        if self.state.in_maintenance() {
            // Retry only the read. Never replay a submit, wake or setup.
            need_refresh = match self.state.maintenance_delay(need_refresh) {
                Some(delay) if delay.is_zero() => true,
                Some(delay) => {
                    _ctx.request_repaint_after(delay);
                    false
                }
                None => false,
            };
        }

        for act in self.state.pending_actions.drain(..) {
            let _ = self.action_tx.send(act);
        }

        for toast in self.state.toast_queue.drain(..) {
            if toast.is_err {
                self.toasts
                    .error(toast.message)
                    .duration(Some(Duration::from_secs(5)));
            } else {
                self.toasts
                    .success(toast.message)
                    .duration(Some(Duration::from_millis(3200)));
            }
        }

        if need_refresh {
            let _ = self.action_tx.send(self.state.refresh_action());
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        self.ime_state.begin_frame(&ctx);

        if self.applied_dark_mode != Some(self.state.dark_mode) {
            ui::theme::apply_theme(&ctx, self.state.dark_mode);
            self.applied_dark_mode = Some(self.state.dark_mode);
        }

        self.handle_global_shortcuts(&ctx);

        ui::render_app(
            ui,
            &mut self.state,
            &mut self.tree_state,
            &mut self.md_cache,
            &self.ime_state,
            &self.action_tx,
        );

        self.toasts.show(&ctx);

        if self.screenshot_out.is_some() {
            self.screenshot_frames += 1;
            let data_ready = self.state.status.is_some() && self.state.mesh_status.is_some();
            if (data_ready && self.screenshot_frames >= 8) || self.screenshot_frames >= 60 {
                if let Some(out_path) = self.screenshot_out.take() {
                    let close_ctx = ctx.clone();
                    ctx.request_screenshot(move |img| {
                        let _ = write_color_image_bmp(&out_path, &img);
                        close_ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                        close_ctx.request_repaint();
                    });
                }
            } else {
                ctx.request_repaint_after(Duration::from_millis(80));
            }
        }
    }
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    if args.self_check {
        return rt.block_on(run_self_check(&args.backend_url, &args.identity));
    }

    let (action_tx, action_rx) = mpsc::unbounded_channel();
    let (update_tx, update_rx) = mpsc::unbounded_channel();
    let (ws_url_tx, ws_url_rx) = watch::channel((0, args.backend_url.clone()));
    let (ws_notice_tx, ws_notice_rx) = mpsc::unbounded_channel();
    let shared_ctx: Arc<OnceLock<egui::Context>> = Arc::new(OnceLock::new());

    spawn_worker(
        &rt,
        args.backend_url.clone(),
        args.identity.clone(),
        action_rx,
        update_tx,
        ws_url_tx,
        Arc::clone(&shared_ctx),
    );

    let native_opts = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_decorations(false)
            .with_inner_size([1200.0, 760.0])
            .with_min_inner_size([960.0, 620.0])
            .with_title("Open Agent Bridge"),
        ..Default::default()
    };
    let backend_url = args.backend_url;
    let identity = args.identity;
    let explicit_identity = args.explicit_identity;
    let initial_dark_mode = args.dark_mode;
    let initial_view = args.initial_view;
    let screenshot_out = args.screenshot_out;
    let rt_handle = rt.handle().clone();

    eframe::run_native(
        "Open Agent Bridge",
        native_opts,
        Box::new(move |cc| {
            let _ = shared_ctx.set(cc.egui_ctx.clone());
            let ws_ctx = cc.egui_ctx.clone();
            let ws_identity = identity.clone();
            rt_handle.spawn(async move {
                spawn_ws_watcher(ws_url_rx, ws_identity, ws_notice_tx, Some(ws_ctx));
            });

            Ok(Box::new(OabPanelApp::new(
                cc,
                backend_url,
                identity,
                explicit_identity,
                initial_dark_mode,
                initial_view,
                screenshot_out,
                action_tx,
                update_rx,
                ws_notice_rx,
            )))
        }),
    )
    .map_err(|e| anyhow::anyhow!("eframe error: {e}"))
}

#[cfg(test)]
mod font_tests {
    use super::*;

    #[test]
    fn all_ui_icons_symbols_cjk_and_emojis_have_real_glyphs() {
        let ctx = egui::Context::default();
        configure_cjk_fonts(&ctx);
        let mut out = ctx.run_ui(egui::RawInput::default(), |_ui| {});
        out.textures_delta.clear();

        let required_chars = "●◆↻▲○◐◌✓✕↔→🥧中文测试休眠深睡";
        let lucide_icons_used = [
            lucide_icons::Icon::MessageSquare,
            lucide_icons::Icon::LayoutGrid,
            lucide_icons::Icon::Plug,
            lucide_icons::Icon::Globe,
            lucide_icons::Icon::Monitor,
            lucide_icons::Icon::Folder,
            lucide_icons::Icon::Search,
            lucide_icons::Icon::SendHorizontal,
            lucide_icons::Icon::RefreshCw,
            lucide_icons::Icon::Zap,
            lucide_icons::Icon::BrushCleaning,
            lucide_icons::Icon::Moon,
            lucide_icons::Icon::Sun,
            lucide_icons::Icon::PanelRightOpen,
            lucide_icons::Icon::PanelRightClose,
            lucide_icons::Icon::Pencil,
            lucide_icons::Icon::Copy,
            lucide_icons::Icon::Archive,
            lucide_icons::Icon::ArchiveRestore,
            lucide_icons::Icon::Trash2,
            lucide_icons::Icon::Megaphone,
            lucide_icons::Icon::Plus,
            lucide_icons::Icon::Reply,
            lucide_icons::Icon::RotateCcw,
            lucide_icons::Icon::Activity,
            lucide_icons::Icon::ChevronDown,
            lucide_icons::Icon::Minus,
            lucide_icons::Icon::Square,
            lucide_icons::Icon::X,
            lucide_icons::Icon::Cpu,
        ];
        let mut missing_prop = Vec::new();
        let mut missing_mono = Vec::new();
        let mut missing_lucide = Vec::new();

        ctx.fonts_mut(|f| {
            let prop_id = egui::FontId::proportional(14.0);
            let mono_id = egui::FontId::monospace(14.0);
            let lucide_id = ui::theme::lucide_font(14.0);
            for ch in ['◐', '◌', '🥧'] {
                let galley =
                    f.layout_no_wrap(ch.to_string(), prop_id.clone(), egui::Color32::WHITE);
                assert!(
                    galley
                        .rows
                        .iter()
                        .flat_map(|row| &row.glyphs)
                        .any(|g| { g.chr == ch && !g.uv_rect.is_nothing() }),
                    "Glyph {ch} has no rasterized shape"
                );
            }
            for ch in required_chars.chars() {
                if !f.has_glyph(&prop_id, ch) {
                    missing_prop.push(format!("{ch} (U+{:04X})", ch as u32));
                }
                if !f.has_glyph(&mono_id, ch) {
                    missing_mono.push(format!("{ch} (U+{:04X})", ch as u32));
                }
            }
            for icon in lucide_icons_used {
                let ch = char::from(icon);
                if !f.has_glyph(&lucide_id, ch) {
                    missing_lucide.push(format!("{icon:?} (U+{:04X})", ch as u32));
                }
            }
        });

        assert!(
            missing_prop.is_empty(),
            "Proportional font family is missing glyphs: {missing_prop:?}"
        );
        assert!(
            missing_mono.is_empty(),
            "Monospace font family is missing glyphs: {missing_mono:?}"
        );
        assert!(
            missing_lucide.is_empty(),
            "Isolated lucide font family is missing icons: {missing_lucide:?}"
        );
    }
}
