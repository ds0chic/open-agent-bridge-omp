use crate::state::{
    WorkspaceRequest, WorkspaceTarget, dormant_state, session_is_sendable, session_wake_target,
};
use crate::ui::app_state::OabRuneState;
use crate::ui::theme;
use oab_protocol::api::{ReplyRequest, SendRequest};
use rune::tok::motion;
use rune::{El, Key, col, el, row, text};
use rune_kit::{Loader, Spinner, TextArea};
use rune_theme_opencode::icons;

pub struct ComposerConfig<'a> {
    pub placeholder: &'a str,
    pub can_send: bool,
    pub is_reply_mode: bool,
    pub show_auto_heal: bool,
    pub callout: Option<El>,
    pub left_note: Option<String>,
}

pub fn reply_chip(s: &OabRuneState, p: &theme::Palette) -> Option<El> {
    let rep_id = s.panel.selected_reply_to.as_ref()?;
    let short: String = rep_id.chars().take(12).collect();
    Some(
        row()
            .key("composer_reply_chip")
            .w_full()
            .center_y()
            .gap(8.0)
            .px(10.0)
            .py(5.0)
            .radius(7.0)
            .fill(p.layer_02)
            .border(1.0, p.hairline)
            .transition(theme::fold_transition())
            .child(theme::ic(&icons::ENTER, 12.0, p.accent))
            .child(
                text(format!("正在回复提问 #{short}"))
                    .font(theme::ts_medium(12.0))
                    .color(p.ink),
            )
            .child(el().grow(1.0))
            .child(
                theme::ghost_pill_label(
                    "composer_cancel_reply",
                    Some(&icons::CLOSE),
                    "取消",
                    11.5,
                    false,
                    p.ink_muted,
                    p.ink_muted,
                    p,
                )
                .on_press(|st: &mut OabRuneState| {
                    st.panel.selected_reply_to = None;
                }),
            ),
    )
}

pub fn view_composer_card(
    s: &OabRuneState,
    cfg: ComposerConfig<'_>,
    on_submit: impl Fn(&mut OabRuneState) + 'static + Clone,
) -> El {
    let p = theme::palette(s.panel.dark_mode);
    let kit = s.kit();
    let on_enter = on_submit.clone();

    let editor = el()
        .key("oab_composer_editor")
        .w_full()
        .transition(rune::Transition::none())
        .child(
        TextArea::new(&s.composer_edit)
            .plain()
            .width(None)
            .auto_grow(2, 6)
            .placeholder(cfg.placeholder)
            .on_edit(|st: &mut OabRuneState| &mut st.composer_edit)
            .on_key_preview(move |st: &mut OabRuneState, ev, _| {
                if !st.composer_edit.is_composing() && ev.key == Key::Enter && !ev.mods.shift && !ev.mods.ctrl && !ev.mods.cmd && !ev.mods.alt {
                    on_enter(st);
                    return true;
                }
                false
            })
            .build(kit),
    );

    let send_enabled = cfg.can_send && !s.composer_is_empty();
    let send_glyph = if s.panel.sending_in_flight {
        Loader::new().size(15.0).color(p.submit_icon).build(kit)
    } else {
        theme::ic(
            &icons::ARROW_UP,
            15.0,
            if send_enabled { p.submit_icon } else { p.ink_dim },
        )
    };
    let send_btn = el()
        .key("composer_send_btn")
        .size(30.0, 30.0)
        .radius(8.0)
        .center()
        .fill(if send_enabled { p.submit_bg } else { p.layer_03 })
        .motion(motion::SNAP)
        .label(if cfg.is_reply_mode { "发送回复" } else { "发送" })
        .child(send_glyph);
    let send_btn = if send_enabled {
        send_btn
            .hover(theme::with_alpha(p.submit_bg, 0.85))
            .press(theme::with_alpha(p.submit_bg, 0.72))
            .press_scale(0.92)
            .motion(motion::SNAP)
            .focusable(true)
            .on_press(move |st: &mut OabRuneState| on_submit(st))
    } else {
        send_btn
    };

    let mut toolbar = row()
        .key("oab_composer_toolbar")
        .w_full()
        .center_y()
        .gap(8.0)
        .px(4.0)
        .instant_changes();
    if cfg.show_auto_heal {
        toolbar = toolbar.child(theme::checkbox_row(
            "composer_auto_heal",
            s.panel.auto_heal_on_send,
            "断线时自动原位恢复",
            true,
            &p,
            |st: &mut OabRuneState, _| {
                st.panel.auto_heal_on_send = !st.panel.auto_heal_on_send;
            },
        ));
    }
    if let Some(note) = cfg.left_note {
        toolbar = toolbar.child(
            text(note)
                .font(theme::ts_body(11.5))
                .color(p.ink_dim),
        );
    }
    toolbar = toolbar
        .child(el().grow(1.0))
        .child(
            text("Enter 发送 · Shift+Enter 换行")
                .font(theme::ts_body(11.0))
                .color(p.ink_dim),
        )
        .child(send_btn);

    let mut card = col()
        .key("oab_composer_dock")
        .w_full()
        .px(12.0)
        .py(10.0)
        .gap(6.0)
        .radius(12.0)
        .fill(p.layer_01)
        .border(1.0, p.hairline_strong);
    card = theme::elevate(card, kit, &kit.elevation.floating);

    if let Some(callout) = cfg.callout {
        card = card.child(callout);
    }
    if let Some(chip) = reply_chip(s, &p) {
        card = card.child(chip);
    }
    card = card.child(editor).child(toolbar);

    col()
        .w_full()
        .items_center()
        .px(24.0)
        .pt(6.0)
        .pb(12.0)
        .child(col().w_full().max_w(780.0).child(card))
}

pub fn dormant_or_heal_callout(
    s: &OabRuneState,
    exact_id: Option<&str>,
    is_remote: bool,
    p: &theme::Palette,
) -> Option<El> {
    let sess = s.panel.resolve_selected_session()?;
    let d_state = dormant_state(&sess);
    if d_state.is_some() {
        let target_opt = (!is_remote)
            .then(|| session_wake_target(&sess, &s.panel.backend_url).map(str::to_owned))
            .flatten();
        let mut bar = row()
            .key("composer_dormant_callout")
            .w_full()
            .center_y()
            .gap(8.0)
            .px(10.0)
            .py(6.0)
            .radius(8.0)
            .fill(p.warning_bg)
            .border(1.0, theme::with_alpha(p.warning, 0.25))
            .transition(theme::fold_transition())
            .child(theme::ic(&icons::WARNING, 13.0, p.warning))
            .child(
                text(if is_remote {
                    "远端会话当前处于休眠/深睡状态，需先在对端设备唤醒后才能收发。"
                } else {
                    "此会话当前处于休眠/深睡状态，需先唤醒后才能发送消息。"
                })
                .grow(1.0)
                .font(theme::ts_body(12.0))
                .color(p.warning)
                .wrap(),
            );
        if let Some(t) = target_opt {
            let waking = s.panel.is_waking(&t);
            if waking {
                bar = bar.child(
                    row()
                        .key("composer_wake_btn")
                        .center_y()
                        .gap(6.0)
                        .px(10.0)
                        .py(5.0)
                        .radius(7.0)
                        .fill(p.layer_01)
                        .border(1.0, p.hairline_strong)
                        .child(Spinner::new().size(13.0).color(p.accent).build(s.kit()))
                        .child(text("唤醒中...").font(theme::ts_body(12.0)).color(p.ink_muted)),
                );
            } else {
                bar = bar.child(
                    theme::subtle_button(
                        "composer_wake_btn",
                        Some(&icons::MCP),
                        "立即唤醒",
                        true,
                        p,
                    )
                    .on_press(move |st: &mut OabRuneState| {
                        if let Some(act) = st.panel.begin_wake(&t) {
                            st.send_action(act);
                        }
                    }),
                );
            }
        }
        return Some(bar);
    }

    if !session_is_sendable(&sess) && !is_remote && sess.healable && s.panel.supports("heal") {
        if let Some(eid) = exact_id {
            let eid_h = eid.to_owned();
            return Some(
                row()
                    .key("composer_heal_callout")
                    .w_full()
                    .center_y()
                    .gap(8.0)
                    .px(10.0)
                    .py(6.0)
                    .radius(8.0)
                    .fill(p.warning_bg)
                    .border(1.0, theme::with_alpha(p.warning, 0.25))
                    .transition(theme::fold_transition())
                    .child(theme::ic(&icons::WARNING, 13.0, p.warning))
                    .child(
                        text("WebSocket 通道已断开（可原位恢复）。开启下方「自动恢复」可直接发送。")
                            .grow(1.0)
                            .font(theme::ts_body(12.0))
                            .color(p.warning)
                            .wrap(),
                    )
                    .child(
                        theme::subtle_button(
                            "composer_heal_btn",
                            Some(&icons::RESET),
                            "立即恢复",
                            true,
                            p,
                        )
                        .on_press(move |st: &mut OabRuneState| {
                            st.send_action(crate::state::UiAction::HealOne {
                                target: eid_h.clone(),
                                identity: st.panel.identity.clone(),
                            });
                        }),
                    ),
            );
        }
    }
    None
}

pub fn submit_broadcast(st: &mut OabRuneState) {
    st.sync_edits_to_panel();
    let live_count = st
        .panel
        .sessions
        .iter()
        .filter(|sess| {
            session_is_sendable(sess)
                && sess
                    .agent_id
                    .as_deref()
                    .is_some_and(|aid| aid != "oab-panel")
        })
        .count();
    let can_send = live_count > 0 && !st.panel.sending_in_flight && !st.panel.in_maintenance();
    if !can_send || st.composer_is_empty() {
        return;
    }
    let draft_key = st.panel.draft_key(&WorkspaceTarget::Broadcast);
    let msg = st.composer_edit.text.clone();
    st.panel.sending_in_flight = true;
    st.send_action(crate::state::UiAction::Submit {
        request: WorkspaceRequest::Send(SendRequest {
            broadcast: Some(true),
            message: msg,
            identity: Some(st.panel.identity.clone()),
            expects_response: Some(true),
            ..Default::default()
        }),
        revive_conv_id: None,
        draft_key,
    });
}

pub fn submit_observer(st: &mut OabRuneState, conv_id: &str) {
    st.sync_edits_to_panel();
    if st.composer_is_empty() || st.panel.sending_in_flight || st.panel.in_maintenance()
        || st.panel.conversation_blocks_send(Some(conv_id))
    {
        return;
    }
    let detail_opt = st
        .panel
        .selected_conv_detail
        .as_ref()
        .filter(|d| d.conversation_id == conv_id);
    let (participants, includes_panel) = timeline_participants(detail_opt.map(|v| &**v));
    let reply_target = st
        .panel
        .selected_reply_to
        .as_deref()
        .and_then(|id| detail_opt?.panel_reply_target(id))
        .map(str::to_owned);
    let single_1to1_partner = if participants.len() == 1 && includes_panel {
        Some(participants[0].clone())
    } else {
        None
    };
    let target = if st.panel.selected_reply_to.is_some() {
        reply_target.clone()
    } else {
        single_1to1_partner.clone()
    };
    let Some(send_target) = target else {
        return;
    };
    if st.panel.target_is_dormant(&send_target) {
        return;
    }

    let draft_key = st.panel.draft_key(&WorkspaceTarget::Conversation {
        conversation_id: conv_id.to_owned(),
    });
    let msg = st.composer_edit.text.clone();
    st.panel.sending_in_flight = true;
    let revive = (st.panel.selected_conversation_is_archived() == Some(true))
        .then(|| conv_id.to_owned());

    if let Some(rep_to) = st.panel.selected_reply_to.clone() {
        st.send_action(crate::state::UiAction::Submit {
            request: WorkspaceRequest::Reply(ReplyRequest {
                to: Some(send_target),
                message: msg,
                conversation_id: Some(conv_id.to_owned()),
                reply_to: Some(rep_to),
                from_agent_id: Some("oab-panel".into()),
                identity: Some(st.panel.identity.clone()),
                ..Default::default()
            }),
            revive_conv_id: revive,
            draft_key,
        });
    } else {
        st.send_action(crate::state::UiAction::Submit {
            request: WorkspaceRequest::Send(SendRequest {
                auto_heal: Some(st.panel.auto_heal_on_send && st.panel.supports("heal")
                    && oab_protocol::api::parse_peer_target(&send_target).is_none()),
                target: Some(send_target),
                conversation_id: Some(conv_id.to_owned()),
                message: msg,
                identity: Some(st.panel.identity.clone()),
                expects_response: Some(true),
                ..Default::default()
            }),
            revive_conv_id: revive,
            draft_key,
        });
    }
}

pub fn submit_session_1to1(st: &mut OabRuneState) {
    st.sync_edits_to_panel();
    let Some(WorkspaceTarget::Session {
        exact_id,
        short_id,
        peer_id,
    }) = st.panel.workspace_target.clone()
    else {
        return;
    };
    let Some(eid) = exact_id.clone() else {
        return;
    };
    if st.composer_is_empty() || st.panel.sending_in_flight || st.panel.in_maintenance()
        || st.panel.conversation_blocks_send(st.panel.selected_conv_id.as_deref())
    {
        return;
    }

    let resolved_opt = st.panel.resolve_selected_session();
    let is_remote = peer_id.is_some();
    let is_live = resolved_opt.as_ref().is_some_and(session_is_sendable);
    let dormant = resolved_opt.as_ref().and_then(dormant_state).is_some();
    let can_heal = st.panel.supports("heal");
    let healable_local = !is_remote
        && !dormant
        && resolved_opt.as_ref().is_some_and(|sess| sess.healable);

    let reply_status = st
        .panel
        .selected_reply_to
        .as_deref()
        .map(|id| st.panel.selected_conv_detail.as_ref()?.panel_reply_target(id));
    let reply_is_dormant = reply_status
        .flatten()
        .is_some_and(|id| st.panel.target_is_dormant(id));
    let reply_is_unavailable = reply_status == Some(None);
    let reply_recipient = reply_status.flatten().map(str::to_owned);

    let can_send = !reply_is_dormant
        && !reply_is_unavailable
        && (is_live || (can_heal && healable_local && st.panel.auto_heal_on_send));
    if !can_send {
        return;
    }

    let draft_key = st.panel.draft_key(&WorkspaceTarget::Session {
        exact_id: Some(eid.clone()),
        short_id,
        peer_id,
    });
    let msg = st.composer_edit.text.clone();
    st.panel.sending_in_flight = true;
    let revive = (st.panel.selected_conversation_is_archived() == Some(true))
        .then(|| st.panel.selected_conv_id.clone())
        .flatten();

    if let (Some(rep_to), Some(cid)) = (
        st.panel.selected_reply_to.clone(),
        st.panel.selected_conv_id.clone(),
    ) {
        st.send_action(crate::state::UiAction::Submit {
            request: WorkspaceRequest::Reply(ReplyRequest {
                to: reply_recipient,
                message: msg,
                conversation_id: Some(cid),
                reply_to: Some(rep_to),
                from_agent_id: Some("oab-panel".into()),
                identity: Some(st.panel.identity.clone()),
                ..Default::default()
            }),
            revive_conv_id: revive,
            draft_key,
        });
    } else {
        st.send_action(crate::state::UiAction::Submit {
            request: WorkspaceRequest::Send(SendRequest {
                target: Some(eid),
                conversation_id: st.panel.selected_conv_id.clone(),
                message: msg,
                identity: Some(st.panel.identity.clone()),
                expects_response: Some(true),
                auto_heal: Some(st.panel.auto_heal_on_send && can_heal && !is_remote),
                ..Default::default()
            }),
            revive_conv_id: revive,
            draft_key,
        });
    }
}

pub fn timeline_participants(detail: Option<&crate::timeline::Timeline>) -> (Vec<String>, bool) {
    match detail {
        Some(d) => (d.participants.clone(), d.includes_panel),
        None => (Vec::new(), false),
    }
}
