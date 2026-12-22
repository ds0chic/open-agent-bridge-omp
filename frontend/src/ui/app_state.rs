use crate::api_client::WsNotice;
use crate::state::{ActiveModal, PanelState, PrimaryView, ReceiptError, UiAction, UiUpdate};
use crate::worker::WorkerEvent;
use rune::{TextEdit, Tx};
use rune_kit::Kit;
use std::collections::HashSet;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Overlay {
    Hub,
    Tailnet,
    ThreadSwitcher,
    MatrixHarnessFilter,
    MatrixStateFilter,
    QuickSwitcher,
}

#[derive(Debug, Clone)]
pub struct ActiveToast {
    pub id: u64,
    pub message: String,
    pub is_err: bool,
    pub expires_at: Instant,
}

pub struct OabRuneState {
    pub panel: PanelState,
    pub action_tx: mpsc::UnboundedSender<UiAction>,
    pub update_rx: mpsc::UnboundedReceiver<WorkerEvent>,
    pub ws_rx: mpsc::UnboundedReceiver<WsNotice>,

    pub sidebar_open: bool,
    pub history_open: bool,
    pub last_view_dir: f32,
    pub open_overlay: Option<Overlay>,
    pub collapsed_devices: HashSet<String>,
    pub collapsed_projects: HashSet<String>,
    pub connectors_intro_open: bool,
    pub expanded_snippets: HashSet<String>,
    pub toasts: Vec<ActiveToast>,
    pub next_toast_id: u64,

    // Quick switcher (Cmd/Ctrl+K) state
    pub palette_edit: TextEdit,
    pub palette_selected: usize,
    pub focus_palette_requested: bool,

    // TextEdit models kept synchronized with PanelState string fields.
    pub search_edit: TextEdit,
    pub backend_url_edit: TextEdit,
    pub composer_edit: TextEdit,
    pub composer_draft_key: String,
    pub setup_project_edit: TextEdit,
    pub modal_name_edit: TextEdit,
    pub modal_remarks_edit: TextEdit,
    pub modal_last_target: Option<String>,

    pub title_status: String,
    pub wake: crate::WakeSlot,
    pub screenshot: Option<(String, Instant)>,
    pub capture_result: std::sync::Arc<std::sync::OnceLock<Result<(), String>>>,
}

impl OabRuneState {
    pub fn new(
        panel: PanelState,
        action_tx: mpsc::UnboundedSender<UiAction>,
        update_rx: mpsc::UnboundedReceiver<WorkerEvent>,
        ws_rx: mpsc::UnboundedReceiver<WsNotice>,
    ) -> Self {
        let search_edit = TextEdit::new(&panel.search_query);
        let backend_url_edit = TextEdit::new(&panel.backend_url_draft);
        let setup_project_edit = TextEdit::new(&panel.setup_project_path);
        let composer_draft_key = panel
            .workspace_target
            .as_ref()
            .map(|t| panel.draft_key(t))
            .unwrap_or_default();
        let initial_draft = panel
            .drafts
            .get(&composer_draft_key)
            .cloned()
            .unwrap_or_default();
        Self {
            panel,
            action_tx,
            update_rx,
            ws_rx,
            sidebar_open: true,
            history_open: true,
            last_view_dir: 1.0,
            open_overlay: None,
            collapsed_devices: HashSet::new(),
            collapsed_projects: HashSet::new(),
            connectors_intro_open: false,
            expanded_snippets: HashSet::new(),
            toasts: Vec::new(),
            next_toast_id: 1,
            palette_edit: TextEdit::default(),
            palette_selected: 0,
            focus_palette_requested: false,
            search_edit,
            backend_url_edit,
            composer_edit: TextEdit::new(initial_draft),
            composer_draft_key,
            setup_project_edit,
            modal_name_edit: TextEdit::default(),
            modal_remarks_edit: TextEdit::default(),
            modal_last_target: None,
            title_status: String::new(),
            wake: Default::default(),
            screenshot: None,
            capture_result: Default::default(),
        }
    }

    pub fn kit(&self) -> &'static Kit {
        rune_theme_opencode::kit(self.panel.dark_mode)
    }

    pub fn open_quick_switcher(&mut self) {
        self.palette_edit.clear();
        self.palette_selected = 0;
        self.open_overlay = Some(Overlay::QuickSwitcher);
        self.focus_palette_requested = true;
    }

    pub fn close_overlay(&mut self) {
        self.open_overlay = None;
    }

    pub fn switch_primary_view(&mut self, next: PrimaryView) {
        let rank = |v: PrimaryView| match v {
            PrimaryView::Workspace => 0_i32,
            PrimaryView::Matrix => 1,
            PrimaryView::Connectors => 2,
        };
        let cur = rank(self.panel.primary_view);
        let nxt = rank(next);
        if nxt != cur {
            self.last_view_dir = if nxt > cur { 1.0 } else { -1.0 };
        }
        self.panel.primary_view = next;
    }

    pub fn toggle_overlay(&mut self, target: Overlay) {
        if self.open_overlay.as_ref() == Some(&target) {
            self.open_overlay = None;
        } else {
            if target == Overlay::QuickSwitcher {
                self.open_quick_switcher();
            } else {
                self.open_overlay = Some(target);
            }
        }
    }

    pub fn current_draft_key(&self) -> String {
        self.panel
            .workspace_target
            .as_ref()
            .map(|t| self.panel.draft_key(t))
            .unwrap_or_default()
    }

    /// Save the active `composer_edit` into `panel.drafts` and, if target changed,
    /// reload `composer_edit` from `panel.drafts`.
    pub fn sync_composer_draft(&mut self) {
        let desired_key = self.current_draft_key();
        if self.composer_draft_key != desired_key {
            if !self.composer_draft_key.is_empty() {
                if self.composer_edit.text.is_empty() {
                    self.panel.drafts.remove(&self.composer_draft_key);
                } else {
                    self.panel
                        .drafts
                        .insert(self.composer_draft_key.clone(), self.composer_edit.text.clone());
                }
            }
            let next_text = self
                .panel
                .drafts
                .get(&desired_key)
                .cloned()
                .unwrap_or_default();
            self.composer_edit = TextEdit::new(next_text);
            self.composer_draft_key = desired_key;
        } else if !desired_key.is_empty() {
            if self.composer_edit.text.is_empty() {
                self.panel.drafts.remove(&desired_key);
            } else {
                self.panel
                    .drafts
                    .insert(desired_key, self.composer_edit.text.clone());
            }
        }
    }

    pub fn sync_edits_to_panel(&mut self) {
        self.panel.search_query = self.search_edit.text.clone();
        self.panel.backend_url_draft = self.backend_url_edit.text.clone();
        self.panel.setup_project_path = self.setup_project_edit.text.clone();
        self.sync_composer_draft();
        if let ActiveModal::EditMetadata { name, remarks, .. } = &mut self.panel.active_modal {
            *name = self.modal_name_edit.text.clone();
            *remarks = self.modal_remarks_edit.text.clone();
        }
    }

    pub fn sync_modal_edits(&mut self) {
        match &self.panel.active_modal {
            ActiveModal::EditMetadata {
                target,
                name,
                remarks,
                ..
            } => {
                if self.modal_last_target.as_deref() != Some(target.as_str()) {
                    self.modal_name_edit = TextEdit::new(name);
                    self.modal_remarks_edit = TextEdit::new(remarks);
                    self.modal_last_target = Some(target.clone());
                }
            }
            _ => {
                self.modal_last_target = None;
            }
        }
    }

    pub fn push_toast(&mut self, is_err: bool, msg: impl Into<String>) {
        self.panel.push_toast(is_err, msg.into());
    }

    pub fn flush_toasts(&mut self) -> bool {
        let now = Instant::now();
        let before = self.toasts.len();
        self.toasts.retain(|t| t.expires_at > now);
        let mut changed = self.toasts.len() != before;
        for t in self.panel.toast_queue.drain(..) {
            let dur = if t.is_err {
                Duration::from_secs(5)
            } else {
                Duration::from_millis(3200)
            };
            let id = self.next_toast_id;
            self.next_toast_id = self.next_toast_id.wrapping_add(1);
            self.toasts.push(ActiveToast {
                id,
                message: t.message,
                is_err: t.is_err,
                expires_at: now + dur,
            });
            changed = true;
        }
        if self.toasts.len() > 4 {
            let drop_n = self.toasts.len() - 4;
            self.toasts.drain(0..drop_n);
        }
        changed
    }

    pub fn drain_backend_events(&mut self, tx: &mut Tx) -> bool {
        let mut changed = false;
        self.sync_modal_edits();
        self.sync_edits_to_panel();
        let mut refresh = crate::refresh::RefreshBatch::default();

        while let Ok((generation, upd)) = self.update_rx.try_recv() {
            if generation == self.panel.backend_generation {
                // PanelState owns the receipt check: never clear a newer edit or a
                // draft for a different reply, conversation, generation or backend.
                let key = self.composer_draft_key.clone();
                let recorded = matches!(&upd, UiUpdate::SendRecorded { draft_key, backend, failed: false, .. }
                    if *draft_key == key && *backend == self.panel.backend_url);
                refresh.full_if(self.panel.apply_update(upd));
                if recorded && !self.panel.drafts.contains_key(&key) {
                    self.composer_edit.clear();
                }
                changed = true;
            }
        }

        while let Ok(notice) = self.ws_rx.try_recv() {
            changed |= refresh.observe(&mut self.panel, notice);
        }

        let title_status = self.panel.title_status();
        if self.title_status != title_status {
            self.title_status = title_status.into();
            tx.set_title(format!(
                "Open Agent Bridge · {} · {title_status}",
                oab_sys::hub::profile_name()
            ));
            changed = true;
        }

        let (refresh_action, next_read) = refresh.finish(&mut self.panel);
        if let Some(delay) = next_read {
            tx.wake_after(delay);
        }

        for act in std::mem::take(&mut self.panel.pending_actions) {
            self.send_action(act);
            changed = true;
        }

        if let Some(action) = refresh_action {
            let _ = self.action_tx.send(action);
        }

        changed |= self.flush_toasts();
        if let Some(earliest) = self.toasts.iter().map(|t| t.expires_at).min() {
            let now = Instant::now();
            if earliest > now {
                tx.wake_after(earliest - now);
            }
        }

        if self.panel.focus_search_requested {
            self.panel.focus_search_requested = false;
            if self.panel.primary_view == PrimaryView::Workspace {
                self.sidebar_open = true;
            }
            tx.focus(if self.panel.primary_view == PrimaryView::Matrix { "oab_matrix_search_input" } else { "oab_search_input" }, false);
            changed = true;
        }

        if self.focus_palette_requested {
            self.focus_palette_requested = false;
            tx.focus("oab_palette_input", false);
            changed = true;
        }

        self.sync_modal_edits();
        let key = self.current_draft_key();
        if self.composer_draft_key != key {
            // The state machine may have migrated a reconnect draft key. The
            // old key was flushed before applying updates; do not reinsert it.
            self.composer_edit = TextEdit::new(self.panel.drafts.get(&key).cloned().unwrap_or_default());
            self.composer_draft_key = key;
        }

        changed
    }

    pub fn send_action(&mut self, action: UiAction) {
        let read = matches!(&action, UiAction::SwitchBackend(_) | UiAction::RefreshAll(_) |
            UiAction::RefreshPeers { .. } | UiAction::SelectConversation { .. } |
            UiAction::BindAgentConversations { .. } | UiAction::InspectMessageStatus { .. });
        let (action, reason) = if !read && self.panel.in_maintenance() {
            (action, "Hub 正在维护，未发出此操作。")
        } else {
            match self.action_tx.send(action) {
                Ok(()) => return,
                Err(err) => (err.0, "面板工作线程已停止，未发出此操作。"),
            }
        };
        let backend = self.panel.backend_url.clone();
        match action {
            UiAction::Submit { .. } => { self.panel.apply_update(UiUpdate::SendFailed { backend, error: reason.into() }); }
            UiAction::WakeSession { target, .. } => { self.panel.apply_update(UiUpdate::WakeResult { backend, target, outcome: Err(reason.into()) }); }
            UiAction::SetConversationPaused { conv_id, paused } => {
                let outcome = Err(ReceiptError { message: reason.into(), retry_after: None });
                self.panel.apply_update(UiUpdate::ConversationPauseFinished { backend, conv_id, paused, outcome });
            }
            _ => self.panel.push_toast(true, reason),
        }
    }

    pub fn clear_search(&mut self) {
        self.search_edit.clear();
        self.panel.search_query.clear();
    }

    pub fn set_backend_draft(&mut self, url: &str) {
        self.backend_url_edit = TextEdit::new(url);
        self.panel.backend_url_draft = url.to_string();
    }

    pub fn select_session(&mut self, exact_id: Option<String>, short_id: String, peer_id: Option<String>) {
        self.sync_edits_to_panel();
        for a in self.panel.select_session_node(exact_id, short_id, peer_id) {
            let _ = self.action_tx.send(a);
        }
        self.switch_primary_view(PrimaryView::Workspace);
        self.sync_composer_draft();
    }

    pub fn select_broadcast(&mut self) {
        self.sync_edits_to_panel();
        self.panel.select_broadcast_node();
        self.switch_primary_view(PrimaryView::Workspace);
        self.sync_composer_draft();
    }

    pub fn select_conversation(&mut self, conv_id: String) {
        self.sync_edits_to_panel();
        let a = self.panel.select_conversation_node(conv_id);
        let _ = self.action_tx.send(a);
        self.switch_primary_view(PrimaryView::Workspace);
        self.sync_composer_draft();
    }

    pub fn toggle_device_collapse(&mut self, key: String) {
        if !self.collapsed_devices.remove(&key) {
            self.collapsed_devices.insert(key);
        }
    }

    pub fn toggle_project_collapse(&mut self, key: String) {
        if !self.collapsed_projects.remove(&key) {
            self.collapsed_projects.insert(key);
        }
    }

    pub fn composer_is_empty(&self) -> bool {
        self.composer_edit.text.trim().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::WorkspaceTarget;

    fn state() -> (OabRuneState, mpsc::UnboundedSender<WorkerEvent>, mpsc::UnboundedReceiver<UiAction>) {
        let mut p = PanelState::new("http://127.0.0.1:5002".into());
        p.workspace_target = Some(WorkspaceTarget::Broadcast);
        let (tx, rx) = mpsc::unbounded_channel();
        let (updates, urx) = mpsc::unbounded_channel();
        let (_, ws) = mpsc::unbounded_channel();
        (OabRuneState::new(p, tx, urx, ws), updates, rx)
    }

    fn receipt(st: &OabRuneState, submitted: &str, failed: bool) -> UiUpdate {
        UiUpdate::SendRecorded {
            backend: st.panel.backend_url.clone(), confirmation: None,
            submitted_text: submitted.into(), submitted_reply: None, submitted_from: None,
            failed, conversation_id: None, broadcast_summary: None,
            draft_key: st.composer_draft_key.clone(), message: String::new()
        }
    }

    #[test]
    fn three_views_mount_without_a_hub_or_native_window() {
        for (page, key) in [(PrimaryView::Workspace, "oab_workspace_split"), (PrimaryView::Matrix, "matrix_view"), (PrimaryView::Connectors, "connectors_view")] {
            let (mut st, _updates, _actions) = state();
            st.panel.workspace_target = None;
            st.switch_primary_view(page);
            let mut rt = rune::Runtime::new(st, crate::ui::view, (1200.,760.), rune::Env::new(true,1.));
            rt.frame(0.);
            rt.settle_all();
            rt.frame(1./60.);
            assert!(rt.presented(key).is_some(), "view not mounted: {key}");
        }
    }

    #[test]
    fn receipt_respects_concurrent_edit_and_failure_then_clears_matching_success() {
        let (mut st, updates, _actions) = state();
        st.composer_edit = TextEdit::new("第二份草稿");
        for (submitted, failed, expected) in [
            ("已提交", false, "第二份草稿"),
            ("第二份草稿", true, "第二份草稿"),
            ("第二份草稿", false, "")
        ] {
            updates.send((0, receipt(&st, submitted, failed))).unwrap();
            st.drain_backend_events(&mut Tx::default());
            assert_eq!(st.composer_edit.text, expected);
            assert_eq!(st.panel.drafts.get(&st.composer_draft_key).map(String::as_str).unwrap_or(""), expected);
        }
    }

    #[test]
    fn stale_generation_and_maintenance_do_not_replay_submits() {
        let (mut st, updates, mut actions) = state();
        st.composer_edit = TextEdit::new("保留");
        updates.send((12, receipt(&st, "保留", false))).unwrap();
        updates.send((0, UiUpdate::maintenance(&st.panel.backend_url, Duration::from_secs(2)))).unwrap();
        st.drain_backend_events(&mut Tx::default());
        assert_eq!(st.composer_edit.text, "保留");
        assert!(st.panel.in_maintenance());
        st.send_action(UiAction::HealAll { identity: "qa".into() });
        while let Ok(a) = actions.try_recv() { assert!(matches!(a, UiAction::RefreshAll(_))); }
    }

    /// A panel at a 1:1 conversation with `control`, or at a Hub that reports none.
    fn at_conversation(control: serde_json::Value) -> (rune::Runtime<OabRuneState>, mpsc::UnboundedReceiver<UiAction>) {
        let (mut st, _updates, actions) = state();
        let act = st.panel.select_conversation_node("c".into());
        assert!(matches!(act, UiAction::SelectConversation { .. }));
        let mut detail = serde_json::json!({"conversationId":"c","acknowledgements":[],"messages":[
            {"conversationId":"c","messageId":"q","content":"问题","createdAt":1,
             "fromAgentId":"agent","toAgentId":"oab-panel"}]});
        if !control.is_null() {
            detail["control"] = control;
        }
        st.panel.apply_update(UiUpdate::ConversationDetail {
            backend: st.panel.backend_url.clone(),
            detail: serde_json::from_value(detail).unwrap(),
        });
        st.sync_composer_draft();
        st.composer_edit = TextEdit::new("草稿");
        let mut rt = rune::Runtime::new(st, crate::ui::view, (1200., 760.), rune::Env::new(true, 1.));
        settle(&mut rt);
        (rt, actions)
    }

    fn settle(rt: &mut rune::Runtime<OabRuneState>) {
        rt.frame(1. / 60.);
        rt.settle_all();
        rt.frame(1. / 60.);
    }

    #[test]
    fn a_persons_pause_shows_a_line_and_holds_the_draft_until_resumed() {
        let paused = serde_json::json!({"paused":true,"pauseReason":"person","multiTurn":false,"maxTurns":20,"turnCount":0});
        let (mut rt, mut actions) = at_conversation(paused);
        assert!(rt.presented("workspace_pause_banner").is_some());
        assert!(rt.presented("msg_reply_q").is_none());
        rt.click("composer_send_btn");
        crate::ui::composer::submit_observer(&mut rt.state, "c"); // what Enter calls
        assert!(actions.try_recv().is_err() && !rt.state.panel.sending_in_flight);
        assert_eq!(rt.state.composer_edit.text, "草稿");

        rt.click("workspace_pause_toggle");
        assert!(matches!(actions.try_recv(), Ok(UiAction::SetConversationPaused { conv_id, paused: false }) if conv_id == "c"));
        settle(&mut rt);
        rt.click("workspace_pause_toggle"); // still under way
        assert!(actions.try_recv().is_err());

        let backend = rt.state.panel.backend_url.clone();
        rt.state.panel.apply_update(UiUpdate::ConversationPauseFinished {
            backend, conv_id: "c".into(), paused: false, outcome: Ok(()),
        });
        settle(&mut rt);
        assert!(rt.presented("workspace_pause_banner").is_none());
        assert!(rt.presented("msg_reply_q").is_some());
        rt.click("composer_send_btn");
        assert!(matches!(actions.try_recv(), Ok(UiAction::Submit { .. })));
    }

    #[test]
    fn a_limit_pause_shows_a_line_but_still_sends() {
        let limited = serde_json::json!({"paused":true,"pauseReason":"limit","multiTurn":true,"maxTurns":6,"turnCount":6});
        let (mut rt, mut actions) = at_conversation(limited);
        assert!(rt.presented("workspace_pause_banner").is_some());
        rt.click("composer_send_btn");
        assert!(matches!(actions.try_recv(), Ok(UiAction::Submit { .. })));
    }

    #[test]
    fn an_older_hub_offers_no_pause_and_maintenance_releases_the_button() {
        let (rt, _actions) = at_conversation(serde_json::Value::Null);
        assert!(rt.presented("workspace_archive_toggle").is_some());
        assert!(rt.presented("workspace_pause_toggle").is_none());
        assert!(rt.presented("workspace_pause_banner").is_none());

        let (mut rt, mut actions) = at_conversation(serde_json::json!({}));
        let maintenance = UiUpdate::maintenance(&rt.state.panel.backend_url, Duration::from_secs(2));
        rt.state.panel.apply_update(maintenance);
        rt.click("workspace_pause_toggle");
        assert!(actions.try_recv().is_err());
        assert!(!rt.state.panel.is_pausing("c") && rt.state.panel.pause_of("c").is_none());
        assert!(rt.state.panel.toast_queue.last().unwrap().message.contains("维护"));
    }
}
