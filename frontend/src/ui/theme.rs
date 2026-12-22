use crate::timeline::{AckStepStatus, AckStepperModel};
use crate::ui::app_state::OabRuneState;
use oab_protocol::api::{BridgeState, DiscoveredSession, LifecycleState, PeerBridgeState};
use rune::tok::motion;
use rune::{
    Anim, Color, Curve, Easing, Edge, Effect, El, Icon, LoopSpec, Shadow, Spring, SpringPair,
    TextStyle, Transition, Tx, Vec2, el, icon, row, text,
};
use rune_kit::{Button, ButtonVariant, Checkbox, ControlSize, Kit, RollingText};

#[inline]
pub fn with_alpha(c: Color, alpha: f32) -> Color {
    Color {
        r: c.r,
        g: c.g,
        b: c.b,
        a: alpha,
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub bg_deep: Color,
    pub bg_base: Color,
    pub layer_01: Color,
    pub layer_02: Color,
    pub layer_03: Color,
    pub elevated: Color,
    pub hover_fill: Color,
    pub active_fill: Color,
    pub hairline: Color,
    pub hairline_strong: Color,
    pub brand: Color,
    pub accent: Color,
    pub accent_bg: Color,
    pub submit_bg: Color,
    pub submit_icon: Color,
    pub ink: Color,
    pub ink_muted: Color,
    pub ink_dim: Color,
    pub success: Color,
    pub success_bg: Color,
    pub info: Color,
    pub info_bg: Color,
    pub warning: Color,
    pub warning_bg: Color,
    pub danger: Color,
    pub danger_bg: Color,
    pub scrim: Color,
}

pub fn palette(dark_mode: bool) -> Palette {
    let k = rune_theme_opencode::kit(dark_mode);
    let c = &k.c;
    Palette {
        bg_deep: c.bg_deep,
        bg_base: c.bg_base,
        layer_01: c.layer_01,
        layer_02: c.layer_02,
        layer_03: c.layer_03,
        elevated: c.surface_float,
        hover_fill: c.hover,
        active_fill: c.pressed,
        hairline: c.border_muted,
        hairline_strong: c.border_base,
        brand: rune_theme_opencode::brand(dark_mode),
        accent: c.text_accent,
        accent_bg: c.bg_accent,
        submit_bg: c.bg_inverse,
        submit_icon: c.submit_icon,
        ink: c.text_base,
        ink_muted: c.text_muted,
        ink_dim: c.text_faint,
        success: c.success.fg,
        success_bg: c.success.bg,
        info: c.info.fg,
        info_bg: c.info.bg,
        warning: c.warning.fg,
        warning_bg: c.warning.bg,
        danger: c.danger.fg,
        danger_bg: c.danger.bg,
        scrim: c.scrim,
    }
}

pub fn elevate(el: El, kit: &Kit, layers: &[Shadow]) -> El {
    kit.elevate(el, layers)
}

pub fn rolling_count(
    key: impl Into<String>,
    val: impl Into<String>,
    font: TextStyle,
    color: Color,
    kit: &Kit,
) -> El {
    RollingText::new(key, val)
        .duration(0.36)
        .font(font)
        .color(color)
        .trailing()
        .build(kit)
}

pub fn live_dot(color: Color, size: f32, breathing: bool) -> El {
    let dot = el()
        .size(size, size)
        .radius(size * 0.5)
        .fill(color)
        .motion(motion::SNAP)
        .a11y_hidden();
    if breathing {
        dot.looping(LoopSpec::opacity(2.4, 0.0, 0.45, 1.0))
    } else {
        dot
    }
}

pub fn matched_highlight(id: &'static str, radius: f32, fill: Color) -> El {
    el().key(id)
        .absolute(0.0, 0.0)
        .w_full()
        .h_full()
        .radius(radius)
        .fill(fill)
        .matched(id)
        .matched_in_place()
        .matched_motion(motion::SNAP)
        .a11y_hidden()
}

pub const SIDE_SPRING: Spring = Spring::new(0.3, 0.0);
pub const ROW_GLIDE: Spring = Spring::new(0.26, 0.0);

pub fn dim_veil_anim() -> Anim {
    Anim::new(Curve::tween(0.22, Easing::EASE_OUT))
}

pub fn matched_pill_slot(id: &'static str, active: bool, radius: f32, fill: Color) -> El {
    let mut slot = el()
        .key("_pill_slot")
        .absolute(0.0, 0.0)
        .w_full()
        .h_full()
        .transition(Transition::none())
        .a11y_hidden();
    if active {
        slot = slot.child(matched_highlight(id, radius, fill));
    }
    slot
}

pub fn page_edge_transition(from_right: bool) -> Transition {
    let dx = if from_right { 28.0 } else { -28.0 };
    Transition {
        insertion: Effect {
            offset: Vec2::new(dx, 0.0),
            opacity: 0.0,
            opacity_window: (0.22, 1.0),
            ..Effect::IDENTITY
        },
        removal: Effect {
            offset: Vec2::new(dx, 0.0),
            opacity: 0.0,
            opacity_window: (0.40, 1.0),
            ..Effect::IDENTITY
        },
        pop_layout: true,
        springs: SpringPair::new(Spring::new(0.24, 0.0), Spring::new(0.14, 0.0)),
    }
}

pub fn page_middle_transition(dir: f32) -> Transition {
    let d = if dir < 0.0 { -1.0 } else { 1.0 };
    Transition {
        insertion: Effect {
            offset: Vec2::new(28.0 * d, 0.0),
            opacity: 0.0,
            opacity_window: (0.22, 1.0),
            ..Effect::IDENTITY
        },
        removal: Effect {
            scale: 0.985,
            opacity: 0.0,
            opacity_window: (0.40, 1.0),
            ..Effect::IDENTITY
        },
        pop_layout: true,
        springs: SpringPair::new(Spring::new(0.24, 0.0), Spring::new(0.14, 0.0)),
    }
}

pub fn content_swap_transition() -> Transition {
    Transition {
        insertion: Effect {
            offset: Vec2::new(0.0, 10.0),
            opacity: 0.0,
            opacity_window: (0.22, 1.0),
            ..Effect::IDENTITY
        },
        removal: Effect {
            offset: Vec2::new(0.0, -6.0),
            opacity: 0.0,
            opacity_window: (0.40, 1.0),
            ..Effect::IDENTITY
        },
        pop_layout: true,
        springs: SpringPair::new(Spring::new(0.20, 0.0), Spring::new(0.13, 0.0)),
    }
}

pub fn fold_transition() -> Transition {
    Transition::reveal(Edge::Top)
        .combined(Transition::opacity())
        .hold_layout()
        .springs(SpringPair::new(Spring::new(0.26, 0.0), Spring::new(0.22, 0.0)))
}

pub fn row_fade_transition() -> Transition {
    Transition::scale(0.96)
        .combined(Transition::opacity())
        .hold_layout()
        .springs(SpringPair::new(Spring::new(0.22, 0.0), Spring::new(0.20, 0.0)))
}

pub fn popover_anchored_transition(anchor: Vec2, dx: f32, dy: f32) -> Transition {
    Transition::scale_anchor(0.95, anchor)
        .combined(Transition::offset(dx, dy))
        .combined(Transition::opacity())
        .springs(SpringPair::new(Spring::new(0.16, 0.0), Spring::new(0.11, 0.0)))
}

pub fn modal_transition() -> Transition {
    Transition::scale(0.96)
        .combined(Transition::opacity())
        .springs(SpringPair::new(Spring::new(0.2, 0.0), Spring::new(0.15, 0.0)))
}

pub fn modal_scrim_transition() -> Transition {
    Transition::opacity()
        .springs(SpringPair::new(Spring::new(0.2, 0.0), Spring::new(0.15, 0.0)))
}

pub fn card_enter_transition() -> Transition {
    Transition::offset(0.0, 8.0)
        .combined(Transition::opacity())
        .springs(motion::pair::SETTLE)
}

pub fn ts_body(size: f32) -> TextStyle {
    TextStyle::new(size, 400.0).lh((size * 1.42).round())
}

pub fn ts_medium(size: f32) -> TextStyle {
    TextStyle::new(size, 500.0).lh((size * 1.42).round())
}

pub fn ts_strong(size: f32) -> TextStyle {
    TextStyle::new(size, 600.0).lh((size * 1.42).round())
}

pub fn ts_mono(size: f32) -> TextStyle {
    TextStyle::new(size, 400.0).mono().lh((size * 1.42).round())
}

/// The theme's icon set has no pause sign; same grid and weight as its `STOP`.
pub static PAUSE: Icon = Icon {
    name: "pause",
    view: 16.0,
    body: r#"<path d="M6.5 3H4V13H6.5V3ZM12 3H9.5V13H12V3Z" fill="currentColor"/>"#,
};

pub fn ic(i: &'static Icon, size: f32, color: Color) -> El {
    icon(i, size).color(color).a11y_hidden()
}

pub fn hairline_h(p: &Palette) -> El {
    el().w_full().h(1.0).fill(p.hairline).a11y_hidden()
}

/// OpenCode-style rounded square monogram badge (`[A]`, `[C]`, `[O]`, etc.)
pub fn monogram_badge(harness: &str, project: &str, dark_mode: bool, size: f32) -> El {
    let lower = harness.trim().to_ascii_lowercase();
    let (ch, scale_name) = match lower.as_str() {
        "antigravity" | "agy" => ("A", "lilac"),
        "claude" | "claude-code" => ("C", "ember"),
        "omp" | "oh-my-pi" => ("O", "mint"),
        "opencode" => ("OC", "cobalt"),
        "codex" => ("X", "amber"),
        "dsh" => ("D", "blue"),
        "grok" => ("G", "solaris"),
        _ => {
            let scales = ["cobalt", "mint", "lilac", "amber", "coral", "blue"];
            let hash = project
                .bytes()
                .fold(0usize, |acc, b| acc.wrapping_mul(31).wrapping_add(b as usize));
            let s = scales[hash % scales.len()];
            let first = project
                .chars()
                .find(|c| c.is_ascii_alphanumeric())
                .or_else(|| harness.chars().find(|c| c.is_ascii_alphanumeric()))
                .unwrap_or('?');
            let mut buf = [0u8; 4];
            let ch_str = first.to_ascii_uppercase().encode_utf8(&mut buf);
            let bg = rune_theme_opencode::scale(s, dark_mode, if dark_mode { 4 } else { 3 });
            let fg = rune_theme_opencode::scale(s, dark_mode, 11);
            let font_sz = if size <= 18.0 { 10.0 } else { 11.0 };
            return el()
                .size(size, size)
                .radius((size * 0.25).clamp(4.0, 6.0))
                .center()
                .fill(bg)
                .border(1.0, with_alpha(fg, 0.22))
                .child(text(ch_str).font(ts_strong(font_sz)).color(fg).a11y_hidden());
        }
    };

    let bg = rune_theme_opencode::scale(scale_name, dark_mode, if dark_mode { 4 } else { 3 });
    let fg = rune_theme_opencode::scale(scale_name, dark_mode, 11);
    let font_sz = if ch.len() > 1 {
        (size * 0.44).max(8.5)
    } else if size <= 18.0 {
        10.0
    } else {
        11.0
    };
    el()
        .size(size, size)
        .radius((size * 0.25).clamp(4.0, 6.0))
        .center()
        .fill(bg)
        .border(1.0, with_alpha(fg, 0.22))
        .child(text(ch).font(ts_strong(font_sz)).color(fg).a11y_hidden())
}

pub fn ghost_pill_row(
    key: impl Into<String>,
    active: bool,
    p: &Palette,
    content: El,
) -> El {
    row()
        .key(key.into())
        .center_y()
        .gap(5.0)
        .px(8.0)
        .py(4.0)
        .radius(6.0)
        .fill(if active { p.layer_02 } else { Color::TRANSPARENT })
        .hover(if active { p.layer_02 } else { p.hover_fill })
        .press(p.active_fill)
        .press_scale(0.97)
        .motion(motion::SNAP)
        .focusable(true)
        .child(content)
}

#[allow(clippy::too_many_arguments)]
pub fn ghost_pill_label(
    key: impl Into<String>,
    ic_ref: Option<&'static Icon>,
    label: &str,
    size: f32,
    active: bool,
    ic_color: Color,
    txt_color: Color,
    p: &Palette,
) -> El {
    let mut inner = row().center_y().gap(5.0);
    if let Some(i) = ic_ref {
        inner = inner.child(ic(i, size, ic_color));
    }
    if !label.is_empty() {
        inner = inner.child(
            text(label)
                .font(if active { ts_strong(size) } else { ts_body(size) })
                .color(txt_color)
                .a11y_hidden(),
        );
    }
    ghost_pill_row(key, active, p, inner).label(label)
}

pub fn subtle_button(
    key: impl Into<String>,
    ic_ref: Option<&'static Icon>,
    label: &str,
    enabled: bool,
    p: &Palette,
) -> El {
    let kit = rune_theme_opencode::kit(p.bg_base.r < 0.2);
    let mut b = Button::new(label)
        .variant(ButtonVariant::Neutral)
        .control_size(ControlSize::Regular)
        .disabled(!enabled);
    if let Some(i) = ic_ref {
        b = b.icon(i);
    }
    el().key(key.into()).child(b.build(kit))
}

pub fn primary_button(
    key: impl Into<String>,
    ic_ref: Option<&'static Icon>,
    label: &str,
    enabled: bool,
    fill_color: Color,
) -> El {
    let mut inner = row().center_y().gap(5.0);
    let fg = rune::Color::WHITE;
    if let Some(i) = ic_ref {
        inner = inner.child(ic(i, 12.5, fg));
    }
    inner = inner.child(text(label).font(ts_medium(12.5)).color(fg).a11y_hidden());
    let mut b = row()
        .key(key.into())
        .center_y()
        .px(11.0)
        .py(5.0)
        .radius(6.0)
        .fill(fill_color)
        .label(label)
        .child(inner);
    if enabled {
        b = b
            .hover(with_alpha(fill_color, 0.86))
            .press(with_alpha(fill_color, 0.74))
            .press_scale(0.97)
            .motion(motion::SNAP)
            .focusable(true);
    } else {
        b = b.opacity(0.45);
    }
    b
}

pub fn checkbox_row(
    key: impl Into<String>,
    checked: bool,
    label: &str,
    enabled: bool,
    p: &Palette,
    on_toggle: impl Fn(&mut OabRuneState, &mut Tx) + 'static,
) -> El {
    let kit = rune_theme_opencode::kit(p.bg_base.r < 0.2);
    el().key(key.into()).child(
        Checkbox::new(checked)
            .label(label)
            .aria_disabled(!enabled)
            .on_toggle_tx(on_toggle)
            .build(kit),
    )
}

pub fn bridge_glyph_and_color(
    state: &BridgeState,
    dark_mode: bool,
) -> (&'static str, &'static str, Color) {
    let p = palette(dark_mode);
    match state {
        BridgeState::Online => ("●", "在线", p.success),
        BridgeState::SurrogateOnline => ("◐", "替身在线", p.info),
        BridgeState::DroppedRecoverable => ("◔", "可恢复", p.warning),
        BridgeState::NeedsAttach => ("◑", "待Attach", p.warning),
        BridgeState::Unbridged => ("○", "未桥接", p.ink_dim),
    }
}

pub fn session_glyph_and_color(
    s: &DiscoveredSession,
    dark_mode: bool,
) -> (&'static str, &'static str, Color) {
    let p = palette(dark_mode);
    match s.lifecycle.as_ref().map(|life| life.state) {
        Some(LifecycleState::Sleeping) => return ("◐", "休眠", p.warning),
        Some(LifecycleState::DeepSleep) => return ("○", "深睡", p.ink_dim),
        Some(LifecycleState::Active) | None => {}
    }
    bridge_glyph_and_color(&s.bridge_state, dark_mode)
}

pub fn status_dot(s: &DiscoveredSession, dark_mode: bool) -> El {
    let (_glyph, _label, col) = session_glyph_and_color(s, dark_mode);
    let breathing = s.lifecycle.as_ref().is_none_or(|l| l.state == LifecycleState::Active)
        && matches!(
            s.bridge_state,
            BridgeState::Online | BridgeState::SurrogateOnline
        );
    live_dot(col, 7.0, breathing)
}

pub fn status_pill(s: &DiscoveredSession, dark_mode: bool) -> El {
    let (glyph, label, col) = session_glyph_and_color(s, dark_mode);
    row()
        .center_y()
        .gap(4.0)
        .px(7.0)
        .py(2.0)
        .radius(6.0)
        .fill(with_alpha(col, if dark_mode { 0.14 } else { 0.11 }))
        .border(1.0, with_alpha(col, 0.22))
        .child(text(glyph).font(ts_body(10.0)).color(col))
        .child(text(label).font(ts_medium(11.0)).color(col))
}

pub fn peer_state_badge(state: &PeerBridgeState, dark_mode: bool) -> (&'static str, Color) {
    let p = palette(dark_mode);
    match state {
        PeerBridgeState::BridgeReady => ("● 就绪", p.success),
        PeerBridgeState::PeerUnauthorized => ("◔ 需登录", p.warning),
        PeerBridgeState::TailscaleOnlineNoOab => ("○ 未开Bridge", p.ink_dim),
        PeerBridgeState::TailscaleOffline => ("✕ 离线", p.danger),
    }
}

pub fn device_tag(
    peer_id: Option<&str>,
    peer_name: Option<&str>,
    dark_mode: bool,
) -> El {
    let p = palette(dark_mode);
    let (label, col, bg) = if let Some(pid) = peer_id {
        let name = peer_name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(pid);
        (name.to_string(), p.info, p.info_bg)
    } else {
        ("本机".to_string(), p.ink_muted, p.layer_02)
    };
    row()
        .center_y()
        .px(7.0)
        .py(2.0)
        .radius(5.0)
        .fill(bg)
        .child(text(label).font(ts_body(11.0)).color(col))
}

pub fn ack_stepper(model: &AckStepperModel, dark_mode: bool) -> El {
    let p = palette(dark_mode);
    let mut r = row().center_y().gap(6.0).flex_wrap();
    for (idx, (label, status)) in model.steps.iter().enumerate() {
        if idx > 0 {
            r = r.child(text("›").font(ts_body(11.0)).color(p.ink_dim));
        }
        let (glyph, col) = match status {
            AckStepStatus::Reached => ("✓", p.success),
            AckStepStatus::Current => ("●", p.info),
            AckStepStatus::Pending => ("…", p.ink_dim),
            AckStepStatus::Unknown => ("?", p.warning),
            AckStepStatus::Failed => ("✕", p.danger),
        };
        r = r.child(
            row()
                .center_y()
                .gap(3.0)
                .motion(motion::SNAP)
                .child(text(glyph).font(ts_strong(11.0)).color(col).motion(motion::SNAP))
                .child(text(*label).font(ts_body(11.5)).color(col).motion(motion::SNAP)),
        );
    }
    if let Some(detail) = &model.failure_detail {
        r = r.child(
            text(format!("· {detail}"))
                .font(ts_body(11.5))
                .color(p.danger),
        );
    }
    r
}
