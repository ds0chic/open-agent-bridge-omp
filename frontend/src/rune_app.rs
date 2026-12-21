//! Rune adapts the same panel state machine; worker threads only signal the UI.
use super::*;
use crate::ui::app_state::OabRuneState;
use rune::{AppSpec, Key, KeyEvent, Tx};
use std::time::{Duration, Instant};

fn load_app_fonts() -> &'static [&'static [u8]] {
    static FONTS: OnceLock<&'static [&'static [u8]]> = OnceLock::new();
    FONTS.get_or_init(|| {
        let mut list: Vec<&'static [u8]> = rune_theme_opencode::FONTS.to_vec();
        #[cfg(target_os = "windows")]
        let candidates = [
            r"C:\Windows\Fonts\msyh.ttc",
            r"C:\Windows\Fonts\msyh.ttf",
            r"C:\Windows\Fonts\simhei.ttf",
            r"C:\Windows\Fonts\seguisym.ttf",
        ];
        #[cfg(not(target_os = "windows"))]
        let candidates: [&str; 0] = [];
        for path in candidates {
            if let Ok(bytes) = std::fs::read(path) {
                let leaked: &'static [u8] = Box::leak(bytes.into_boxed_slice());
                list.push(leaked);
            }
        }
        Box::leak(list.into_boxed_slice())
    })
}

fn font_families() -> (&'static str, &'static str) {
    (
        "Inter, Microsoft YaHei UI, Microsoft YaHei, SimHei",
        "IBM Plex Mono, Microsoft YaHei UI, Microsoft YaHei",
    )
}

pub(super) fn run(args: CliArgs, rt: tokio::runtime::Runtime) -> Result<()> {
    let (actions, action_rx) = mpsc::unbounded_channel();
    let (updates, update_rx) = mpsc::unbounded_channel();
    let (url_tx, url_rx) = watch::channel((0, args.backend_url.clone()));
    let (notices, notice_rx) = mpsc::unbounded_channel();
    let mut panel = PanelState::new(args.backend_url.clone());
    panel.identity = args.identity.clone();
    panel.explicit_identity = args.explicit_identity;
    panel.dark_mode = args.dark_mode;
    panel.primary_view = args.initial_view;
    let mut state = OabRuneState::new(panel, actions, update_rx, notice_rx);
    let capture = args.screenshot_out.is_some();
    state.screenshot = args.screenshot_out.map(|p| (p, Instant::now()));
    let result = state.capture_result.clone();
    let wake = state.wake.clone();
    spawn_worker(&rt, args.backend_url, args.identity.clone(), action_rx, updates, url_tx, wake.clone());
    {
        let _guard = rt.enter();
        spawn_ws_watcher(url_rx, args.identity, notices, Some(Arc::new(move || {
            if let Some(cb) = wake.get() { cb(); }
        })));
    }

    let spec = panel_spec();
    spec.with_state(state).args(Vec::<String>::new())
        .titlebar(rune::Titlebar::new(ui::TITLEBAR_H)).run();
    if capture {
        match result.get() {
            Some(Ok(())) => (),
            Some(Err(e)) => anyhow::bail!("面板截图失败：{e}"),
            None => anyhow::bail!("截图完成前面板已关闭"),
        }
    }
    Ok(())
}

fn panel_spec() -> AppSpec<OabRuneState> {
    AppSpec {
        min_size: Some((960., 620.)),
        setup: Some(|st, cb| { let _ = st.wake.set(cb.clone()); cb(); }),
        poll: Some(poll),
        on_key: Some(on_key),
        fonts: load_app_fonts(),
        families: font_families(),
        ..AppSpec::without_init("Open Agent Bridge", (1200., 760.), ui::view)
    }
}

fn poll(s: &mut OabRuneState, _: f64, tx: &mut Tx) -> bool {
    let changed = s.drain_backend_events(tx);
    if let Some((_, start)) = &s.screenshot {
        let elapsed = start.elapsed();
        if (s.panel.status.is_some() && s.panel.mesh_status.is_some() && elapsed >= Duration::from_millis(560))
            || elapsed >= Duration::from_secs(5) {
            let (path, _) = s.screenshot.take().expect("screenshot requested");
            tx.capture_frame(move |s: &mut OabRuneState, pixels, tx| {
                let result = pixels.map_err(|e| format!("{e:?}")).and_then(|px|
                    write_bmp(&path, px.width, px.height, &px.rgba).map_err(|e| e.to_string()));
                let _ = s.capture_result.set(result);
                tx.quit();
            });
        } else { tx.wake_after(Duration::from_millis(80)); }
    }
    changed
}

// Keep the existing --screenshot-out contract: top-down, 32-bit BGRA BMP.
fn write_bmp(path: &str, w: u32, h: u32, rgba: &[u8]) -> Result<()> {
    let bytes = w.checked_mul(h).and_then(|n| n.checked_mul(4))
        .filter(|n| *n as usize == rgba.len()).ok_or_else(|| anyhow::anyhow!("截图尺寸无效"))?;
    let total = bytes.checked_add(54).ok_or_else(|| anyhow::anyhow!("截图过大"))?;
    anyhow::ensure!(w > 0 && h > 0 && w <= i32::MAX as u32 && h <= i32::MAX as u32, "截图尺寸无效");
    let mut out = Vec::with_capacity(total as usize);
    out.extend_from_slice(b"BM");
    for n in [total, 0, 54, 40, w, (-(h as i32)) as u32, (32 << 16) | 1, 0, bytes, 2835, 2835, 0, 0] {
        out.extend_from_slice(&n.to_le_bytes());
    }
    for p in rgba.chunks_exact(4) { out.extend_from_slice(&[p[2], p[1], p[0], p[3]]); }
    std::fs::write(path, out)?;
    Ok(())
}

fn on_key(s: &mut OabRuneState, ev: &KeyEvent, tx: &mut Tx) -> bool {
    if [&s.search_edit, &s.palette_edit, &s.backend_url_edit, &s.composer_edit,
        &s.setup_project_edit, &s.modal_name_edit, &s.modal_remarks_edit].into_iter().any(|e| e.is_composing()) {
        return false;
    }
    match ev.key {
        Key::Escape if s.open_overlay.is_some() => s.close_overlay(),
        Key::Escape if s.panel.active_modal != ActiveModal::None => s.panel.cancel_modal(),
        Key::Escape if s.panel.selected_reply_to.is_some() => { s.panel.selected_reply_to = None; tx.focus("oab_composer_editor", false); }
        Key::Escape if s.panel.inspector_open => { s.panel.inspector_open = false; tx.focus("oab_composer_editor", false); }
        Key::Command('f') if s.panel.active_modal == ActiveModal::None => {
            if s.panel.primary_view == PrimaryView::Connectors { s.switch_primary_view(PrimaryView::Workspace); }
            s.panel.focus_search_requested = true;
        }
        Key::Command('1') if s.panel.active_modal == ActiveModal::None => s.switch_primary_view(PrimaryView::Workspace),
        Key::Command('2') if s.panel.active_modal == ActiveModal::None => s.switch_primary_view(PrimaryView::Matrix),
        Key::Command('3') if s.panel.active_modal == ActiveModal::None => s.switch_primary_view(PrimaryView::Connectors),
        Key::Command('k') if s.panel.active_modal == ActiveModal::None => s.open_quick_switcher(),
        Key::Command('b') if s.panel.active_modal == ActiveModal::None => s.sidebar_open = !s.sidebar_open,
        Key::Command('i') if s.panel.active_modal == ActiveModal::None => s.panel.inspector_open = !s.panel.inspector_open,
        Key::Command('r') => {
            s.send_action(s.panel.refresh_action());
            s.send_action(UiAction::RefreshPeers { identity: s.panel.identity.clone(), force: true });
        }
        _ => return false,
    }
    true
}

#[cfg(test)]
mod tests {
    #[test]
    fn headless_notebook_panel_navigation_and_controls() {
        use super::*;
        let (actions, _rx) = mpsc::unbounded_channel();
        let (_updates, update_rx) = mpsc::unbounded_channel();
        let (_notices, notice_rx) = mpsc::unbounded_channel();
        let panel = PanelState::new("http://127.0.0.1:1".into());
        let state = OabRuneState::new(panel, actions, update_rx, notice_rx);
        let mut rt = rune::App::new(panel_spec()).with_state(state)
            .titlebar(rune::Titlebar::new(ui::TITLEBAR_H))
            .headless_runtime((1200., 760.), rune::Env::new(true, 1.0));
        rt.frame(0.0);
        assert!(rt.find("oab_sidebar").is_some());
        assert!(rt.find("oab_main_sheet").is_some());
        assert!(rt.state.wake.get().is_some());
        let initial = rt.state.panel.dark_mode;
        let (x, y) = rt.find("theme_toggle_btn").unwrap();
        rt.pointer_down(x, y); rt.pointer_up(x, y); rt.frame(0.35);
        assert_ne!(initial, rt.state.panel.dark_mode);
        rt.key(KeyEvent { key: Key::Command('k'), mods: rune::Mods::NONE });
        rt.frame(0.35);
        assert!(rt.find("oab_quick_switcher").is_some());
        rt.key(KeyEvent { key: Key::Escape, mods: rune::Mods::NONE });
        rt.frame(0.35);
        assert!(rt.state.open_overlay.is_none());
        rt.key(KeyEvent { key: Key::Command('2'), mods: rune::Mods::NONE });
        rt.frame(0.35);
        assert_eq!(rt.state.panel.primary_view, PrimaryView::Matrix);
        assert!(rt.find("oab_matrix_search_input").is_some());
        rt.key(KeyEvent { key: Key::Command('3'), mods: rune::Mods::NONE });
        rt.frame(0.35);
        assert_eq!(rt.state.panel.primary_view, PrimaryView::Connectors);
        assert!(rt.find("connectors_view").is_some());
        assert!(rt.state.panel.setup_project_path.is_empty());
        assert!(rt.find("conn_setup_desktop_cb").is_none());
    }

    #[test]
    fn screenshot_keeps_32bit_top_down_bmp_contract() {
        let path = std::env::temp_dir().join(format!("oab-panel-{}.bmp", uuid::Uuid::new_v4()));
        super::write_bmp(path.to_str().unwrap(), 1, 1, &[11,22,33,255]).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(&bytes[0..2], b"BM"); assert_eq!(bytes.len(), 58);
        assert_eq!(&bytes[22..26], &(-1_i32).to_le_bytes());
        assert_eq!(&bytes[54..], &[33,22,11,255]);
    }
}
