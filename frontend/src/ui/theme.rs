use crate::timeline::{AckStepStatus, AckStepperModel};
use eframe::egui;
use lucide_icons::Icon;
use oab_protocol::api::{BridgeState, DiscoveredSession, LifecycleState, PeerBridgeState};

/// Linear-inspired neutral obsidian & crisp paper palette.
/// Separation comes from subtle tonal steps + whisper-thin 1px hairlines,
/// never harsh black/dark-gray borders or neon chrome.
#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub canvas: egui::Color32,
    pub sidebar: egui::Color32,
    pub elevated: egui::Color32,
    pub hover_fill: egui::Color32,
    pub active_fill: egui::Color32,
    pub hairline: egui::Color32,
    pub hairline_strong: egui::Color32,
    pub accent: egui::Color32,
    pub accent_soft: egui::Color32,
    pub ink: egui::Color32,
    pub ink_muted: egui::Color32,
    pub ink_dim: egui::Color32,
    pub success: egui::Color32,
    pub info: egui::Color32,
    pub warning: egui::Color32,
    pub danger: egui::Color32,
}

pub fn palette(dark_mode: bool) -> Palette {
    if dark_mode {
        Palette {
            canvas: egui::Color32::from_rgb(13, 14, 17),        // #0D0E11
            sidebar: egui::Color32::from_rgb(18, 19, 23),       // #121317
            elevated: egui::Color32::from_rgb(24, 26, 31),      // #181A1F
            hover_fill: egui::Color32::from_rgb(31, 34, 41),    // #1F2229
            active_fill: egui::Color32::from_rgb(38, 41, 50),   // #262932
            hairline: egui::Color32::from_rgb(33, 36, 43),      // #21242B (whisper-soft!)
            hairline_strong: egui::Color32::from_rgb(48, 52, 62), // #30343E
            accent: egui::Color32::from_rgb(94, 106, 210),      // #5E6AD2 Linear indigo
            accent_soft: egui::Color32::from_rgba_unmultiplied(94, 106, 210, 28),
            ink: egui::Color32::from_rgb(242, 243, 246),        // #F2F3F6
            ink_muted: egui::Color32::from_rgb(154, 160, 172),  // #9AA0AC
            ink_dim: egui::Color32::from_rgb(102, 108, 120),    // #666C78
            success: egui::Color32::from_rgb(56, 193, 114),
            info: egui::Color32::from_rgb(96, 165, 250),
            warning: egui::Color32::from_rgb(230, 174, 58),
            danger: egui::Color32::from_rgb(235, 87, 87),
        }
    } else {
        Palette {
            canvas: egui::Color32::from_rgb(255, 255, 255),     // #FFFFFF
            sidebar: egui::Color32::from_rgb(246, 247, 249),    // #F6F7F9
            elevated: egui::Color32::from_rgb(255, 255, 255),   // #FFFFFF
            hover_fill: egui::Color32::from_rgb(236, 238, 242), // #ECEEF2
            active_fill: egui::Color32::from_rgb(228, 231, 238), // #E4E7EE
            hairline: egui::Color32::from_rgb(234, 236, 240),   // #EAECEF (zero harsh black lines!)
            hairline_strong: egui::Color32::from_rgb(213, 217, 224), // #D5D9E0
            accent: egui::Color32::from_rgb(94, 106, 210),      // #5E6AD2
            accent_soft: egui::Color32::from_rgba_unmultiplied(94, 106, 210, 22),
            ink: egui::Color32::from_rgb(20, 22, 26),           // #14161A
            ink_muted: egui::Color32::from_rgb(92, 98, 110),    // #5C626E
            ink_dim: egui::Color32::from_rgb(142, 148, 160),    // #8E94A0
            success: egui::Color32::from_rgb(26, 137, 68),
            info: egui::Color32::from_rgb(37, 99, 235),
            warning: egui::Color32::from_rgb(184, 125, 16),
            danger: egui::Color32::from_rgb(212, 46, 46),
        }
    }
}

pub fn lucide_family() -> egui::FontFamily {
    egui::FontFamily::Name("lucide".into())
}

pub fn lucide_font(size: f32) -> egui::FontId {
    egui::FontId::new(size, lucide_family())
}

/// Single Lucide icon glyph rendered strictly in the isolated `lucide` font family.
pub fn ic_rich(icon: Icon, size: f32, color: egui::Color32) -> egui::RichText {
    egui::RichText::new(char::from(icon).to_string())
        .font(lucide_font(size))
        .color(color)
}

/// Lucide icon + proportional text combined in a vertically centered `LayoutJob`
/// (immune to Windows seguisym / emoji-icon-font PUA collisions).
pub fn ic_job(icon: Icon, label: &str, size: f32, color: egui::Color32) -> egui::text::LayoutJob {
    ic_job_split(icon, label, size, color, color)
}

/// Lucide icon + proportional text with independent icon and text colors.
pub fn ic_job_split(
    icon: Icon,
    label: &str,
    size: f32,
    icon_color: egui::Color32,
    text_color: egui::Color32,
) -> egui::text::LayoutJob {
    let mut job = egui::text::LayoutJob::default();
    let mut ic_fmt = egui::TextFormat::simple(lucide_font(size), icon_color);
    ic_fmt.valign = egui::Align::Center;
    job.append(&char::from(icon).to_string(), 0.0, ic_fmt);

    let mut txt_fmt = egui::TextFormat::simple(egui::FontId::proportional(size), text_color);
    txt_fmt.valign = egui::Align::Center;
    job.append(&format!("  {label}"), 0.0, txt_fmt);
    job
}

/// Leading Lucide icon + label + trailing chevron (for topbar dropdown triggers).
pub fn ic_chevron_job(
    icon: Icon,
    label: &str,
    size: f32,
    icon_color: egui::Color32,
    text_color: egui::Color32,
    chev_color: egui::Color32,
) -> egui::text::LayoutJob {
    let mut job = ic_job_split(icon, label, size, icon_color, text_color);
    let mut sp_fmt = egui::TextFormat::simple(egui::FontId::proportional(size), text_color);
    sp_fmt.valign = egui::Align::Center;
    job.append(" ", 0.0, sp_fmt);
    let mut chev_fmt = egui::TextFormat::simple(lucide_font((size - 1.0).max(10.0)), chev_color);
    chev_fmt.valign = egui::Align::Center;
    job.append(&char::from(Icon::ChevronDown).to_string(), 0.0, chev_fmt);
    job
}

/// Crisp visible checkbox (explicit subtle 1px border so it stays clear on elevated cards & light mode).
pub fn checkbox(
    ui: &mut egui::Ui,
    checked: &mut bool,
    text: impl Into<egui::WidgetText>,
    p: &Palette,
) -> egui::Response {
    ui.scope(|ui| {
        let v = &mut ui.style_mut().visuals;
        v.widgets.inactive.bg_fill = p.canvas;
        v.widgets.inactive.bg_stroke = egui::Stroke::new(1.0, p.hairline_strong);
        v.widgets.hovered.bg_stroke = egui::Stroke::new(1.0, p.accent);
        v.widgets.active.bg_stroke = egui::Stroke::new(1.0, p.accent);
        ui.checkbox(checked, text)
    })
    .inner
}

pub fn apply_theme(ctx: &egui::Context, dark_mode: bool) {
    ctx.set_theme(if dark_mode {
        egui::ThemePreference::Dark
    } else {
        egui::ThemePreference::Light
    });

    ctx.all_styles_mut(|style| {
        style.spacing.item_spacing = egui::vec2(7.0, 6.0);
        style.spacing.button_padding = egui::vec2(9.0, 5.0);
        style.spacing.window_margin = egui::Margin::same(14);
        style.spacing.menu_margin = egui::Margin::same(8);
        style.spacing.scroll.bar_width = 5.0;
        style.spacing.scroll.bar_inner_margin = 2.0;

        style.text_styles.insert(
            egui::TextStyle::Heading,
            egui::FontId::new(16.0, egui::FontFamily::Proportional),
        );
        style.text_styles.insert(
            egui::TextStyle::Body,
            egui::FontId::new(13.5, egui::FontFamily::Proportional),
        );
        style.text_styles.insert(
            egui::TextStyle::Button,
            egui::FontId::new(13.0, egui::FontFamily::Proportional),
        );
        style.text_styles.insert(
            egui::TextStyle::Small,
            egui::FontId::new(11.5, egui::FontFamily::Proportional),
        );
        style.text_styles.insert(
            egui::TextStyle::Monospace,
            egui::FontId::new(12.5, egui::FontFamily::Monospace),
        );

        let r6 = egui::CornerRadius::same(6);
        style.visuals.window_corner_radius = egui::CornerRadius::same(10);
        style.visuals.menu_corner_radius = egui::CornerRadius::same(8);
        style.visuals.widgets.noninteractive.corner_radius = r6;
        style.visuals.widgets.inactive.corner_radius = r6;
        style.visuals.widgets.hovered.corner_radius = r6;
        style.visuals.widgets.active.corner_radius = r6;
        style.visuals.widgets.open.corner_radius = r6;
    });

    for (theme_kind, is_dark) in [(egui::Theme::Dark, true), (egui::Theme::Light, false)] {
        let p = palette(is_dark);
        ctx.style_mut_of(theme_kind, |style| {
            style.visuals.panel_fill = p.canvas;
            style.visuals.window_fill = p.elevated;
            style.visuals.extreme_bg_color = if is_dark { p.canvas } else { p.sidebar };
            style.visuals.faint_bg_color = if is_dark {
                egui::Color32::from_rgb(20, 22, 27)
            } else {
                egui::Color32::from_rgb(249, 250, 252)
            };
            style.visuals.window_stroke = egui::Stroke::new(1.0, p.hairline);
            style.visuals.override_text_color = Some(p.ink);
            style.visuals.weak_text_alpha = 0.62;

            // Whisper-soft hairline instead of egui's harsh default gray/black borders!
            style.visuals.widgets.noninteractive.bg_fill = p.canvas;
            style.visuals.widgets.noninteractive.weak_bg_fill = p.sidebar;
            style.visuals.widgets.noninteractive.bg_stroke = egui::Stroke::new(1.0, p.hairline);
            style.visuals.widgets.noninteractive.fg_stroke = egui::Stroke::new(1.0, p.ink_muted);

            // Clean modern borderless/subtle buttons by default
            style.visuals.widgets.inactive.bg_fill = p.elevated;
            style.visuals.widgets.inactive.weak_bg_fill = egui::Color32::TRANSPARENT;
            style.visuals.widgets.inactive.bg_stroke = egui::Stroke::NONE;
            style.visuals.widgets.inactive.fg_stroke = egui::Stroke::new(1.0, p.ink);

            style.visuals.widgets.hovered.bg_fill = p.hover_fill;
            style.visuals.widgets.hovered.weak_bg_fill = p.hover_fill;
            style.visuals.widgets.hovered.bg_stroke = egui::Stroke::NONE;
            style.visuals.widgets.hovered.fg_stroke = egui::Stroke::new(1.0, p.ink);
            style.visuals.widgets.hovered.expansion = 0.0;

            style.visuals.widgets.active.bg_fill = p.active_fill;
            style.visuals.widgets.active.weak_bg_fill = p.active_fill;
            style.visuals.widgets.active.bg_stroke = egui::Stroke::NONE;
            style.visuals.widgets.active.fg_stroke = egui::Stroke::new(1.0, p.ink);
            style.visuals.widgets.active.expansion = 0.0;

            style.visuals.widgets.open.bg_fill = p.active_fill;
            style.visuals.widgets.open.weak_bg_fill = p.active_fill;
            style.visuals.widgets.open.bg_stroke = egui::Stroke::new(1.0, p.hairline_strong);
            style.visuals.widgets.open.fg_stroke = egui::Stroke::new(1.0, p.ink);

            // Restrained neutral selection highlight (no garish blue blocks everywhere!)
            style.visuals.selection.bg_fill = p.active_fill;
            style.visuals.selection.stroke = egui::Stroke::new(1.0, p.ink);

            style.visuals.popup_shadow = egui::epaint::Shadow {
                offset: [0, 6],
                blur: 18,
                spread: 0,
                color: egui::Color32::from_black_alpha(if is_dark { 110 } else { 24 }),
            };
            style.visuals.window_shadow = style.visuals.popup_shadow;
        });
    }
}

pub fn sidebar_frame(p: &Palette, border_right: bool, border_left: bool) -> egui::Frame {
    let _ = (border_right, border_left);
    egui::Frame::new()
        .fill(p.sidebar)
        .inner_margin(egui::Margin::symmetric(10, 8))
}

pub fn canvas_frame(p: &Palette) -> egui::Frame {
    egui::Frame::new()
        .fill(p.canvas)
        .inner_margin(egui::Margin::symmetric(16, 10))
}

pub fn topbar_frame(p: &Palette) -> egui::Frame {
    egui::Frame::new()
        .fill(p.sidebar)
        .inner_margin(egui::Margin {
            left: 12,
            right: 6,
            top: 6,
            bottom: 6,
        })
}

pub fn paint_rect_bottom_hairline(ui: &egui::Ui, rect: egui::Rect, p: &Palette) {
    ui.painter().line_segment(
        [
            egui::pos2(rect.left(), rect.bottom()),
            egui::pos2(rect.right(), rect.bottom()),
        ],
        egui::Stroke::new(1.0, p.hairline),
    );
}

pub fn paint_rect_right_hairline(ui: &egui::Ui, rect: egui::Rect, p: &Palette) {
    ui.painter().line_segment(
        [
            egui::pos2(rect.right(), rect.top()),
            egui::pos2(rect.right(), rect.bottom()),
        ],
        egui::Stroke::new(1.0, p.hairline),
    );
}

pub fn paint_rect_left_hairline(ui: &egui::Ui, rect: egui::Rect, p: &Palette) {
    ui.painter().line_segment(
        [
            egui::pos2(rect.left(), rect.top()),
            egui::pos2(rect.left(), rect.bottom()),
        ],
        egui::Stroke::new(1.0, p.hairline),
    );
}

pub fn soft_separator(ui: &mut egui::Ui, p: &Palette) {
    ui.add_space(3.0);
    let (rect, _) = ui.allocate_exact_size(
        egui::vec2(ui.available_width().max(1.0), 1.0),
        egui::Sense::hover(),
    );
    ui.painter().line_segment(
        [rect.left_center(), rect.right_center()],
        egui::Stroke::new(1.0, p.hairline),
    );
    ui.add_space(3.0);
}

pub fn vertical_hairline(ui: &mut egui::Ui, p: &Palette, height: f32) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(9.0, height), egui::Sense::hover());
    ui.painter().line_segment(
        [
            egui::pos2(rect.center().x, rect.top() + 2.0),
            egui::pos2(rect.center().x, rect.bottom() - 2.0),
        ],
        egui::Stroke::new(1.0, p.hairline_strong),
    );
}

/// Ghost pill button: transparent when idle, soft fill on hover or when active.
pub fn ghost_pill<'a>(label: impl Into<egui::WidgetText>, active: bool, p: &Palette) -> egui::Button<'a> {
    egui::Button::new(label)
        .fill(if active {
            p.active_fill
        } else {
            egui::Color32::TRANSPARENT
        })
        .stroke(egui::Stroke::NONE)
        .corner_radius(egui::CornerRadius::same(6))
}

/// Subtle bordered secondary button (used sparingly in headers & modals).
pub fn subtle_button<'a>(label: impl Into<egui::WidgetText>, p: &Palette) -> egui::Button<'a> {
    egui::Button::new(label)
        .fill(p.elevated)
        .stroke(egui::Stroke::new(1.0, p.hairline_strong))
        .corner_radius(egui::CornerRadius::same(6))
}

/// Single primary CTA style (Linear indigo `#5E6AD2`).
pub fn primary_button<'a>(label: impl Into<egui::WidgetText>, p: &Palette) -> egui::Button<'a> {
    egui::Button::new(label)
        .fill(p.accent)
        .stroke(egui::Stroke::NONE)
        .corner_radius(egui::CornerRadius::same(7))
}

/// Primary CTA with crisp white Lucide icon + white label.
pub fn ic_primary_button<'a>(icon: Icon, label: &str, p: &Palette) -> egui::Button<'a> {
    primary_button(ic_job(icon, label, 13.0, egui::Color32::WHITE), p)
}

pub fn bridge_glyph_and_color(
    state: &BridgeState,
    dark_mode: bool,
) -> (&'static str, &'static str, egui::Color32) {
    let p = palette(dark_mode);
    match state {
        BridgeState::Online => ("●", "在线", p.success),
        BridgeState::SurrogateOnline => ("◆", "替身在线", p.info),
        BridgeState::DroppedRecoverable => ("↻", "可恢复", p.warning),
        BridgeState::NeedsAttach => ("▲", "需 Attach", p.warning),
        BridgeState::Unbridged => ("○", "未桥接", p.ink_dim),
    }
}

pub fn session_glyph_and_color(
    session: &DiscoveredSession,
    dark_mode: bool,
) -> (&'static str, &'static str, egui::Color32) {
    let p = palette(dark_mode);
    match crate::state::dormant_state(session) {
        Some(LifecycleState::Sleeping) => ("◐", "休眠", p.ink_muted),
        Some(LifecycleState::DeepSleep) => ("◌", "深睡", p.ink_dim),
        _ => bridge_glyph_and_color(&session.bridge_state, dark_mode),
    }
}

pub fn status_pill(ui: &mut egui::Ui, session: &DiscoveredSession, dark_mode: bool, compact: bool) {
    let (glyph, label, color) = session_glyph_and_color(session, dark_mode);
    let text = if compact {
        glyph.to_string()
    } else {
        format!("{glyph} {label}")
    };
    let bg = egui::Color32::from_rgba_unmultiplied(color.r(), color.g(), color.b(), 24);
    let pill = egui::Frame::new()
        .fill(bg)
        .stroke(egui::Stroke::NONE)
        .corner_radius(egui::CornerRadius::same(99))
        .inner_margin(egui::Margin::symmetric(8, 2))
        .show(ui, |ui| {
            ui.add(
                egui::Label::new(egui::RichText::new(text).small().strong().color(color))
                    .selectable(false),
            );
        });
    if let Some(last) = session.lifecycle.as_ref().and_then(|l| {
        chrono::DateTime::from_timestamp_millis(l.last_activity_at)
    }) {
        pill.response.on_hover_text(format!(
            "最近实际活动：{}",
            last.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M")
        ));
    }
}

pub fn peer_state_badge(state: &PeerBridgeState, dark_mode: bool) -> (&'static str, egui::Color32) {
    let p = palette(dark_mode);
    match state {
        PeerBridgeState::BridgeReady => ("● OAB 就绪", p.success),
        PeerBridgeState::TailscaleOnlineNoOab => ("○ 在线(未启OAB)", p.ink_muted),
        PeerBridgeState::PeerUnauthorized => ("✕ 未授权账号", p.danger),
        PeerBridgeState::TailscaleOffline => ("· 离线", p.ink_dim),
    }
}

pub fn device_tag(
    ui: &mut egui::Ui,
    peer_id: Option<&str>,
    peer_display: Option<&str>,
    dark_mode: bool,
) {
    let p = palette(dark_mode);
    let (icon, name, col) = match peer_id {
        Some(pid) => {
            let disp = peer_display.filter(|s| !s.trim().is_empty()).unwrap_or(pid);
            (Icon::Globe, disp.to_string(), p.info)
        }
        None => (Icon::Monitor, "本机".to_string(), p.ink_muted),
    };
    ui.add(
        egui::Label::new(ic_job(icon, &name, 11.5, col)).selectable(false),
    );
}

pub fn ack_stepper(ui: &mut egui::Ui, model: &AckStepperModel, dark_mode: bool) {
    let p = palette(dark_mode);
    ui.horizontal_wrapped(|ui| {
        if model.attempt_count > 1 {
            ui.label(
                egui::RichText::new(format!("#重试{}", model.attempt_count))
                    .small()
                    .strong()
                    .color(p.accent),
            );
        }
        for (idx, (label, status)) in model.steps.iter().enumerate() {
            if idx > 0 {
                ui.label(egui::RichText::new("—").small().color(p.hairline_strong));
            }
            let resp = match status {
                AckStepStatus::Reached => ui.label(ic_job(Icon::Check, label, 11.5, p.success)),
                AckStepStatus::Current => {
                    ui.label(egui::RichText::new(format!("● {label}")).small().color(p.accent))
                }
                AckStepStatus::Unknown => ui.label(ic_job(Icon::TriangleAlert, label, 11.5, p.warning)),
                AckStepStatus::Failed => ui.label(ic_job(Icon::X, label, 11.5, p.danger)),
                AckStepStatus::Pending => {
                    ui.label(egui::RichText::new(format!("· {label}")).small().color(p.ink_dim))
                }
            };
            if matches!(status, AckStepStatus::Failed | AckStepStatus::Unknown) {
                if let Some(det) = &model.failure_detail {
                    if !det.is_empty() {
                        resp.on_hover_text(det);
                    }
                }
            }
        }
    });
    if let Some(det) = &model.failure_detail {
        if !det.is_empty() {
            let short: String = det.chars().take(88).collect();
            let uncertain = model.steps.iter().any(|s| s.1 == AckStepStatus::Unknown);
            ui.label(
                egui::RichText::new(format!("原因: {short}"))
                    .small()
                    .color(if uncertain { p.warning } else { p.danger }),
            ).on_hover_text(det);
        }
    }
}
