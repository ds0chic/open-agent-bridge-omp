use crate::timeline::Timeline;
use std::rc::Rc;
use std::time::{Duration, Instant};
use oab_protocol::api::{
    BridgeState, ConnectorSetupRequest, DiscoveredSession, HarnessDescriptor, HealReport,
    LifecycleState, MetadataUpdateRequest, PeerBridgeState, ReplyRequest, SendRequest, ServerStatusResponse,
    TailscaleMeshStatus,
};
use oab_protocol::compat::{
    ChannelConversationListEntry, ChannelConversationSnapshot, ConversationControlView,
    MessageStatusView,
};
use std::collections::{BTreeMap, HashMap, HashSet};

pub const PAGE_SIZE: u32 = 50;
pub const DEFAULT_VISIBLE_MESSAGES: usize = 80;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrimaryView {
    Workspace,
    Matrix,
    Connectors,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionQuickFilter {
    All,
    LiveOnly,
    Sleeping,
    DeepSleep,
    PendingReply,
    Recoverable,
}

impl SessionQuickFilter {
    pub fn label(self) -> &'static str {
        match self {
            Self::All => "全部",
            Self::LiveOnly => "在线",
            Self::Sleeping => "休眠",
            Self::DeepSleep => "深睡",
            Self::PendingReply => "待回",
            Self::Recoverable => "可恢复",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixSortCol {
    State,
    Device,
    Project,
    Harness,
    Name,
    Pid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceTarget {
    Session {
        exact_id: Option<String>,
        short_id: String,
        peer_id: Option<String>,
    },
    Conversation {
        conversation_id: String,
    },
    Broadcast,
}

impl WorkspaceTarget {
    fn draft_suffix(&self) -> String {
        match self {
            WorkspaceTarget::Session {
                exact_id,
                short_id,
                peer_id,
            } => match exact_id {
                Some(eid) => format!("sess:{eid}"),
                None => format!(
                    "sess-short:{}:{}",
                    peer_id.as_deref().unwrap_or("local"),
                    short_id
                ),
            },
            WorkspaceTarget::Conversation { conversation_id } => {
                format!("conv:{conversation_id}")
            }
            WorkspaceTarget::Broadcast => "broadcast:local".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActiveModal {
    None,
    EditMetadata {
        target: String,
        short_id: String,
        name: String,
        remarks: String,
    },
    ConfirmClearAllConversations,
    ConfirmRemoveSession {
        target: String,
        display_label: String,
    },
    ConfirmRunGc,
}

#[derive(Debug, Clone)]
pub struct BroadcastBatchSummary {
    pub timestamp_str: String,
    pub message_preview: String,
    pub sent_count: u64,
    pub failed_count: u64,
}

#[derive(Debug, Clone)]
pub struct ToastEvent {
    pub is_err: bool,
    pub message: String,
}

// Ordered by coverage: every conversation event may also change the status counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum RefreshScope {
    Presence,
    Conversations,
    #[default]
    Full,
}

#[derive(Debug, Clone, Default)]
pub struct RefreshRequest {
    pub scope: RefreshScope,
    pub ws_epoch: u64,
    pub identity: String,
    pub offset: u32,
    pub pending_only: bool,
    pub include_suppressed: bool,
    pub selected_conv_id: Option<String>,
    pub bound_agent_id: Option<String>,
}

impl RefreshRequest {
    // Newer selection wins, but never drop a dirty domain or merge different scopes.
    pub fn merge_previous(&mut self, old: &Self) {
        if self.identity == old.identity && self.ws_epoch == old.ws_epoch {
            self.scope = self.scope.max(old.scope);
        } else {
            self.scope = RefreshScope::Full;
        }
    }

    pub fn initial(identity: &str) -> Self {
        Self { identity: identity.into(), ..Self::default() }
    }
}

#[derive(Debug, Clone)]
pub enum PeerRefresh {
    Ready { mesh: TailscaleMeshStatus, sessions: Vec<DiscoveredSession> },
    Unsupported,
    Failed(String),
}

#[derive(Debug, Clone)]
pub enum WorkspaceRequest {
    Send(SendRequest),
    Reply(ReplyRequest),
}

#[derive(Debug, Clone)]
pub enum UiAction {
    SwitchBackend(String),
    RefreshAll(RefreshRequest),
    RefreshPeers {
        identity: String,
        force: bool,
    },
    BindAgentConversations {
        identity: String,
        agent_id: String,
    },
    HealAll {
        identity: String,
    },
    HealOne {
        target: String,
        identity: String,
    },
    RunGc {
        identity: String,
    },
    WakeSession {
        target: String,
        identity: String,
        backend: String,
    },
    UpdateMetadata(MetadataUpdateRequest),
    RemoveSession {
        target: String,
        identity: String,
    },
    Submit {
        request: WorkspaceRequest,
        revive_conv_id: Option<String>,
        draft_key: String,
    },
    SelectConversation {
        conv_id: String,
        include_suppressed: bool,
    },
    SuppressConversation(String),
    ReviveConversation(String),
    SetConversationPaused {
        conv_id: String,
        paused: bool,
    },
    ClearAllConversations {
        identity: String,
    },
    InspectMessageStatus {
        selection: u64,
        conv_id: String,
        msg_id: String,
    },
    ResendMessage {
        conv_id: String,
        msg_id: String,
    },
    SetupHarness {
        harness_id: String,
        req: ConnectorSetupRequest,
    },
}

#[derive(Debug, Clone)]
pub struct ReceiptError {
    pub message: String,
    pub retry_after: Option<Duration>,
}

#[derive(Debug, Clone)]
pub enum UiUpdate {
    /// `backend` is the hub the data was read from; the panel drops data from a
    /// hub it has since switched away from.
    Snapshot {
        backend: String,
        request: RefreshRequest,
        status: Box<ServerStatusResponse>,
        harnesses: Vec<HarnessDescriptor>,
        sessions: Vec<DiscoveredSession>,
        conversations: Vec<ChannelConversationListEntry>,
        agent_conversations: Option<Result<Vec<ChannelConversationListEntry>, String>>,
        detail: Option<ChannelConversationSnapshot>,
    },
    WakeResult {
        backend: String,
        target: String,
        outcome: Result<bool, String>,
    },
    ConversationArchiveChanged {
        backend: String,
        conv_id: Option<String>,
        archived: bool,
    },
    ConversationPauseFinished {
        backend: String,
        conv_id: String,
        paused: bool,
        outcome: Result<(), ReceiptError>,
    },
    PeersLoaded {
        backend: String,
        result: PeerRefresh,
        user_triggered: bool,
    },
    AgentConversationsLoaded {
        backend: String,
        agent_id: String,
        list: Vec<ChannelConversationListEntry>,
    },
    ConversationDetail {
        backend: String,
        detail: ChannelConversationSnapshot,
    },
    MessageStatus {
        selection: u64,
        backend: String,
        conv_id: String,
        outcome: Result<MessageStatusView, ReceiptError>,
    },
    MessageResendFinished {
        backend: String,
        conv_id: String,
        msg_id: String,
        outcome: Result<(), ReceiptError>,
    },
    SendRecorded {
        backend: String,
        confirmation: Option<crate::delivery::SubmissionKey>,
        submitted_text: String,
        submitted_reply: Option<String>,
        submitted_from: Option<String>,
        failed: bool,
        conversation_id: Option<String>,
        broadcast_summary: Option<BroadcastBatchSummary>,
        draft_key: String,
        message: String,
    },
    SendFailed {
        backend: String,
        error: String,
    },
    HealCompleted {
        backend: String,
        report: HealReport,
    },
    Info {
        message: String,
        trigger_refresh: bool,
    },
    Maintenance {
        backend: String,
        retry_after: Duration,
        finished_send: bool,
        finished_wake: Option<String>,
    },
    ConnectionError {
        backend: String,
        error: String,
    },
    Error(String),
}

impl UiUpdate {
    pub fn maintenance(backend: &str, retry_after: Duration) -> Self {
        Self::Maintenance {
            backend: backend.to_owned(), retry_after, finished_send: false, finished_wake: None,
        }
    }
}

struct Maintenance {
    since: Instant,
    next_read: Option<Instant>,
}

pub struct PanelState {
    pub backend_url: String,
    pub backend_generation: u64,
    pub explicit_identity: bool,
    maintenance: Option<Maintenance>,
    pub backend_url_draft: String,
    pub identity: String,
    pub ws_connected: bool,
    awaiting_reconnect_snapshot: bool,
    ws_epoch: u64,
    pub primary_view: PrimaryView,

    pub status: Option<ServerStatusResponse>,
    pub harnesses: Vec<HarnessDescriptor>,
    pub sessions: Vec<DiscoveredSession>,
    pub remote_sessions: Vec<DiscoveredSession>,
    pub mesh_status: Option<TailscaleMeshStatus>,
    pub peer_notice: Option<String>,
    pub conversations: Vec<ChannelConversationListEntry>,
    pub agent_conversations: Vec<ChannelConversationListEntry>,
    pub agent_notice: Option<String>,
    pub bound_agent_for_conversations: Option<String>,

    pub workspace_target: Option<WorkspaceTarget>,
    pub forced_new_conv_id: Option<String>,
    pub selected_conv_id: Option<String>,
    pub selected_conv_detail: Option<Rc<Timeline>>,
    pub selected_reply_to: Option<String>,
    inspection_selection: u64,
    inspected_msg_id: Option<String>,
    pub inspection_notice: Option<String>,
    pub inspected_msg_status: Option<MessageStatusView>,

    pub drafts: HashMap<String, String>,
    pub sending_in_flight: bool,
    waking_sessions: HashSet<String>,
    /// Conversations whose pause or resume is still on its way to the Hub.
    pausing_convs: HashSet<String>,
    pub inspector_open: bool,
    pub dark_mode: bool,
    pub auto_heal_on_send: bool,
    pub active_modal: ActiveModal,

    // Tree & Matrix filters / sorting
    pub search_query: String,
    pub focus_search_requested: bool,
    pub tree_filter_chip: SessionQuickFilter,
    pub harness_filter: String,
    pub include_dropped: bool,
    pub matrix_sort: (MatrixSortCol, bool),

    // Conversation list pagination & archive toggle
    pub conversation_offset: u32,
    pub pending_only: bool,
    pub include_suppressed: bool,
    pub visible_msg_limit: usize,

    // Broadcast local log
    pub broadcast_history: Vec<BroadcastBatchSummary>,

    // Harness setup form
    pub setup_project_path: String,

    // Non-blocking toast queue, queued follow-up actions & persistent connection state
    pub toast_queue: Vec<ToastEvent>,
    pub pending_actions: Vec<UiAction>,
    pub archived_conv_ids: HashSet<String>,
    /// Pause state as last read, by conversation. An older Hub sends none.
    conv_controls: HashMap<String, ConversationControlView>,
    pub last_synced_tree_node_id: Option<u64>,
    pub connection_error: Option<String>,
    pub local_hostname: String,
}

fn detect_local_hostname() -> String {
    ["COMPUTERNAME", "HOSTNAME"]
        .into_iter()
        .filter_map(|k| std::env::var(k).ok())
        .map(|s| s.trim().to_string())
        .find(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".into())
}

/// Any other reason, or none, counts as a person's pause: the Hub then refuses all messages.
pub fn paused_by_limit(control: &ConversationControlView) -> bool {
    control.pause_reason.as_deref() == Some("limit")
}

/// The short mark beside a paused conversation in a list.
pub fn pause_mark(control: &ConversationControlView) -> &'static str {
    if paused_by_limit(control) { "达上限" } else { "已暂停" }
}

/// The line shown at the open conversation.
pub fn pause_notice(control: &ConversationControlView) -> String {
    match control.pause_reason.as_deref() {
        Some("limit") => format!(
            "自动往返已达上限（{}/{} 轮），后续自动追问已暂停。发来新任务消息会解除暂停。",
            control.turn_count, control.max_turns
        ),
        Some("person") => "此对话已由人工暂停，取消暂停前不能收发新消息。".into(),
        _ => "此对话已暂停，取消暂停前不能收发新消息。".into(),
    }
}

impl PanelState {
    pub fn new(backend_url: String) -> Self {
        let backend_url = crate::api_client::normalize_backend_url(&backend_url);
        Self {
            backend_url: backend_url.clone(),
            backend_generation: 0,
            explicit_identity: false,
            maintenance: None,
            backend_url_draft: backend_url,
            identity: "global".into(),
            ws_connected: false,
            awaiting_reconnect_snapshot: false,
            ws_epoch: 0,
            primary_view: PrimaryView::Workspace,
            status: None,
            harnesses: Vec::new(),
            sessions: Vec::new(),
            remote_sessions: Vec::new(),
            mesh_status: None,
            peer_notice: None,
            conversations: Vec::new(),
            agent_conversations: Vec::new(),
            agent_notice: None,
            bound_agent_for_conversations: None,
            workspace_target: None,
            forced_new_conv_id: None,
            selected_conv_id: None,
            selected_conv_detail: None,
            selected_reply_to: None,
            inspection_selection: 0,
            inspected_msg_id: None,
            inspection_notice: None,
            inspected_msg_status: None,
            drafts: HashMap::new(),
            sending_in_flight: false,
            waking_sessions: HashSet::new(),
            pausing_convs: HashSet::new(),
            inspector_open: false,
            dark_mode: true,
            auto_heal_on_send: false,
            active_modal: ActiveModal::None,
            search_query: String::new(),
            focus_search_requested: false,
            tree_filter_chip: SessionQuickFilter::All,
            harness_filter: "all".into(),
            include_dropped: true,
            matrix_sort: (MatrixSortCol::State, true),
            conversation_offset: 0,
            pending_only: false,
            include_suppressed: false,
            visible_msg_limit: DEFAULT_VISIBLE_MESSAGES,
            broadcast_history: Vec::new(),
            setup_project_path: String::new(),
            toast_queue: Vec::new(),
            pending_actions: Vec::new(),
            archived_conv_ids: HashSet::new(),
            conv_controls: HashMap::new(),
            last_synced_tree_node_id: None,
            connection_error: None,
            local_hostname: detect_local_hostname(),
        }
    }

    pub fn observe_ws(&mut self, connected: bool) {
        self.ws_connected = connected;
        if !connected {
            self.ws_epoch += 1;
            self.awaiting_reconnect_snapshot = true;
        }
    }

    pub fn hub_ready(&self) -> bool {
        self.ws_connected && !self.awaiting_reconnect_snapshot && self.status.is_some()
            && !self.in_maintenance() && self.connection_error.is_none()
    }

    pub fn live_hub_id(&self) -> Option<&str> {
        if !self.hub_ready() { return None; }
        let sha = self.status.as_ref()?.hub_sha256.as_deref()?;
        (sha.len() == 64 && sha.bytes().all(|c| c.is_ascii_hexdigit())).then(|| &sha[..8])
    }

    pub fn title_status(&self) -> &str {
        if self.in_maintenance() {
            "maintenance"
        } else if !self.hub_ready() {
            "reconnecting"
        } else {
            self.live_hub_id().unwrap_or("connected")
        }
    }

    pub fn supports(&self, feature: &str) -> bool {
        !self.awaiting_reconnect_snapshot && !self.in_maintenance() && self.connection_error.is_none() &&
            self.status.as_ref().is_some_and(|s| s.capabilities.iter().any(|c| c == feature))
    }

    pub fn in_maintenance(&self) -> bool {
        self.maintenance.is_some()
    }

    /// At most one automatic snapshot may be outstanding. A later 503 or
    /// transient reconnect failure schedules another read, never another write.
    pub fn maintenance_delay(&mut self, requested: bool) -> Option<Duration> {
        let maintenance = self.maintenance.as_mut()?;
        // A concurrent write can obsolete the in-flight read. Allow the
        // replacement snapshot but never shorten a pending Retry-After.
        if requested && maintenance.next_read.is_none() {
            maintenance.next_read = Some(Instant::now());
        }
        let delay = maintenance.next_read?.saturating_duration_since(Instant::now());
        if delay.is_zero() {
            maintenance.next_read = None;
        }
        Some(delay)
    }

    pub fn draft_key(&self, target: &WorkspaceTarget) -> String {
        // URL and identity are independent scopes, even for a local broadcast.
        format!("{}\0{}\0{}", self.backend_url, self.identity, target.draft_suffix())
    }

    pub fn refresh_action(&self) -> UiAction {
        self.refresh_scoped(RefreshScope::Full)
    }

    pub fn refresh_scoped(&self, scope: RefreshScope) -> UiAction {
        let scope = if self.awaiting_reconnect_snapshot || self.status.is_none() || self.in_maintenance()
            || self.connection_error.is_some()
        { RefreshScope::Full } else { scope };
        UiAction::RefreshAll(RefreshRequest {
            scope,
            ws_epoch: self.ws_epoch,
            identity: self.identity.clone(),
            offset: self.conversation_offset,
            pending_only: self.pending_only,
            include_suppressed: self.include_suppressed,
            selected_conv_id: self.selected_conv_id.clone(),
            bound_agent_id: self.bound_agent_for_conversations.clone(),
        })
    }

    pub fn push_toast(&mut self, is_err: bool, message: impl Into<String>) {
        self.toast_queue.push(ToastEvent {
            is_err,
            message: message.into(),
        });
    }

    /// Points the panel at another hub and forgets everything read from the old one.
    pub fn switch_backend(&mut self, url: String) {
        let url = crate::api_client::normalize_backend_url(&url);
        self.backend_generation += 1;
        self.ws_epoch = 0;
        self.maintenance = None;
        self.auto_heal_on_send = false;
        self.backend_url = url.clone();
        self.backend_url_draft = url;
        self.ws_connected = false;
        self.awaiting_reconnect_snapshot = false;
        self.status = None;
        self.harnesses.clear();
        self.sessions.clear();
        self.remote_sessions.clear();
        self.mesh_status = None;
        self.peer_notice = None;
        self.conversation_offset = 0;
        self.pending_only = false;
        self.include_suppressed = false;
        self.conversations.clear();
        self.agent_conversations.clear();
        self.agent_notice = None;
        self.bound_agent_for_conversations = None;
        self.workspace_target = None;
        self.forced_new_conv_id = None;
        self.selected_conv_id = None;
        self.selected_conv_detail = None;
        self.selected_reply_to = None;
        self.clear_inspection();
        self.sending_in_flight = false;
        self.waking_sessions.clear();
        self.pausing_convs.clear();
        self.active_modal = ActiveModal::None;
        self.broadcast_history.clear();
        self.pending_actions.clear();
        self.toast_queue.clear();
        self.archived_conv_ids.clear();
        self.conv_controls.clear();
        self.last_synced_tree_node_id = None;
        self.connection_error = None;
        self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;
    }

    // Update archive and pause state only from the rows just fetched. The other page
    // can still hold a stale copy of the same thread after a successful revival.
    fn remember_conversation_flags(&mut self, rows: &[ChannelConversationListEntry]) {
        for c in rows {
            match c.suppressed {
                Some(true) => {
                    self.archived_conv_ids.insert(c.conversation_id.clone());
                }
                // Active entries omit suppressed on V2 hubs.
                Some(false) | None => {
                    self.archived_conv_ids.remove(&c.conversation_id);
                }
            }
            self.remember_control(&c.conversation_id, c.control.as_ref());
        }
    }

    fn remember_control(&mut self, conv_id: &str, control: Option<&ConversationControlView>) {
        match control {
            Some(control) => {
                self.conv_controls.insert(conv_id.to_owned(), control.clone());
            }
            None => {
                self.conv_controls.remove(conv_id);
            }
        }
    }

    fn set_agent_conversations(&mut self, list: Vec<ChannelConversationListEntry>) {
        self.remember_conversation_flags(&list);
        self.agent_conversations = list;
        self.agent_notice = None;
    }

    /// Combined local + remote sessions currently known to the panel.
    pub fn all_sessions(&self) -> Vec<DiscoveredSession> {
        let mut combined = Vec::with_capacity(self.sessions.len() + self.remote_sessions.len());
        combined.extend(self.sessions.iter().cloned());
        combined.extend(self.remote_sessions.iter().cloned());
        combined
    }

    pub fn local_display_hostname(&self) -> String {
        if let Some(mesh) = &self.mesh_status {
            if let Some(me) = mesh.peers.iter().find(|p| p.is_self) {
                if !me.display_name.trim().is_empty() {
                    return me.display_name.clone();
                }
            }
        }
        self.local_hostname.clone()
    }

    pub fn ready_peer_count(&self) -> usize {
        if let Some(mesh) = &self.mesh_status {
            return mesh
                .peers
                .iter()
                .filter(|p| !p.is_self && p.bridge_state == PeerBridgeState::BridgeReady)
                .count();
        }
        self.status
            .as_ref()
            .and_then(|s| s.ready_peers)
            .unwrap_or(0)
    }

    /// Look up the live `DiscoveredSession` matching a `WorkspaceTarget::Session`.
    pub fn resolve_selected_session(&self) -> Option<DiscoveredSession> {
        let WorkspaceTarget::Session {
            exact_id,
            short_id,
            peer_id,
        } = self.workspace_target.as_ref()?
        else {
            return None;
        };
        let pool: &[DiscoveredSession] = if peer_id.is_some() {
            &self.remote_sessions
        } else {
            &self.sessions
        };
        if let Some(eid) = exact_id {
            if let Some(found) = pool.iter().find(|s| {
                session_exact_id(s).as_deref() == Some(eid.as_str())
                    || s.agent_id.as_deref() == Some(eid.as_str())
                    || s.native_session_id.as_deref() == Some(eid.as_str())
                    || s.peer_id.as_deref().is_some_and(|p| {
                        s.native_session_id
                            .as_deref()
                            .is_some_and(|ns| oab_protocol::api::qualify_peer_target(p, ns) == *eid)
                    })
            }) {
                return Some(found.clone());
            }
            // An exact target disappeared. Never substitute a row sharing a display id.
            return None;
        }
        pool.iter()
            .find(|s| s.peer_id == *peer_id && s.short_id == *short_id && session_exact_id(s).is_none())
            .cloned()
    }

    fn reconcile_selected_session_target(&mut self) {
        let Some(WorkspaceTarget::Session {
            exact_id: old_eid,
            short_id: old_short,
            peer_id: old_peer,
        }) = self.workspace_target.clone()
        else {
            return;
        };
        let old_key = self.draft_key(&WorkspaceTarget::Session {
            exact_id: old_eid.clone(),
            short_id: old_short.clone(),
            peer_id: old_peer.clone(),
        });

        let Some(found) = self.resolve_selected_session() else {
            return;
        };
        let new_eid = session_exact_id(&found);
        let new_short = found.short_id.clone();
        let new_peer = found.peer_id.clone();

        if (new_eid.as_ref(), &new_short, new_peer.as_ref())
            != (old_eid.as_ref(), &old_short, old_peer.as_ref())
        {
            let new_target = WorkspaceTarget::Session {
                exact_id: new_eid.clone(),
                short_id: new_short,
                peer_id: new_peer,
            };
            let new_key = self.draft_key(&new_target);
            if old_key != new_key {
                if let Some(draft) = self.drafts.remove(&old_key) {
                    self.drafts.entry(new_key).or_insert(draft);
                }
            }
            self.workspace_target = Some(new_target);
            if let Some(ref eid) = new_eid {
                if old_eid.as_ref() != Some(eid) {
                    self.agent_notice = None;
                    self.agent_conversations.clear();
                    self.bound_agent_for_conversations = Some(eid.clone());
                    self.pending_actions.push(UiAction::BindAgentConversations {
                        identity: self.identity.clone(),
                        agent_id: eid.clone(),
                    });
                }
            }
        }

        if let Some(eid) = new_eid {
            if self.selected_conv_id.is_none() && self.forced_new_conv_id.is_none() {
                if let Some(best_cid) = self.find_best_1to1_conversation_id(&eid) {
                    self.select_conversation(best_cid.clone());
                    self.pending_actions.push(UiAction::SelectConversation {
                        conv_id: best_cid,
                        include_suppressed: true,
                    });
                }
            }
        }
    }

    /// Friendly display name for any `agent_id` (resolves known local/remote sessions first).
    pub fn friendly_agent_label(&self, agent_id: &str) -> String {
        if agent_id == "oab-panel" {
            return "你 (面板)".into();
        }
        if agent_id == "oab-http-mcp" {
            return "HTTP MCP 调用端".into();
        }
        for s in self.sessions.iter().chain(self.remote_sessions.iter()) {
            if s.agent_id.as_deref() == Some(agent_id)
                || s.native_session_id.as_deref() == Some(agent_id)
            {
                let base = session_friendly_title(s);
                return match &s.peer_display_name {
                    Some(pd) => format!("{base} @{pd}"),
                    None => base,
                };
            }
        }
        agent_id.to_string()
    }

    fn clear_inspection(&mut self) {
        self.inspection_selection += 1;
        self.inspected_msg_id = None;
        self.inspection_notice = None;
        self.inspected_msg_status = None;
    }

    pub fn inspect_message(&mut self, conv_id: String, msg_id: String) -> UiAction {
        self.clear_inspection();
        self.inspected_msg_id = Some(msg_id.clone());
        self.inspection_notice = Some(format!("正在查询 {msg_id} 的投递回执…"));
        self.inspector_open = true;
        UiAction::InspectMessageStatus {
            selection: self.inspection_selection,
            conv_id,
            msg_id,
        }
    }

    pub fn select_conversation(&mut self, conv_id: String) {
        if self.selected_conv_id.as_deref() != Some(conv_id.as_str()) {
            self.selected_conv_detail = None;
            self.selected_reply_to = None;
            self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;
            self.clear_inspection();
        }
        self.selected_conv_id = Some(conv_id);
    }

    pub fn select_conversation_node(&mut self, conv_id: String) -> UiAction {
        self.primary_view = PrimaryView::Workspace;
        self.workspace_target = Some(WorkspaceTarget::Conversation {
            conversation_id: conv_id.clone(),
        });
        self.forced_new_conv_id = None;
        self.select_conversation(conv_id.clone());
        UiAction::SelectConversation {
            conv_id,
            include_suppressed: true,
        }
    }

    pub fn select_broadcast_node(&mut self) {
        self.primary_view = PrimaryView::Workspace;
        self.workspace_target = Some(WorkspaceTarget::Broadcast);
        self.forced_new_conv_id = None;
        self.selected_conv_id = None;
        self.selected_conv_detail = None;
        self.selected_reply_to = None;
        self.clear_inspection();
    }

    /// Selects a session in the Workspace and binds ONLY a 1:1 `oab-panel <-> exact_id`
    /// conversation (never hijacking an internal `AgentA <-> AgentB` conversation).
    pub fn select_session_node(
        &mut self,
        exact_id: Option<String>,
        short_id: String,
        peer_id: Option<String>,
    ) -> Vec<UiAction> {
        self.primary_view = PrimaryView::Workspace;
        self.workspace_target = Some(WorkspaceTarget::Session {
            exact_id: exact_id.clone(),
            short_id,
            peer_id,
        });
        self.forced_new_conv_id = None;
        self.selected_reply_to = None;
        self.clear_inspection();
        self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;

        let mut actions = Vec::new();
        if let Some(eid) = exact_id {
            if self.bound_agent_for_conversations.as_deref() != Some(eid.as_str()) {
                self.agent_conversations.clear();
                self.agent_notice = None;
                self.bound_agent_for_conversations = Some(eid.clone());
            }
            if let Some(best_cid) = self.find_best_1to1_conversation_id(&eid) {
                self.select_conversation(best_cid.clone());
                actions.push(UiAction::SelectConversation {
                    conv_id: best_cid,
                    include_suppressed: true,
                });
            } else {
                self.selected_conv_id = None;
                self.selected_conv_detail = None;
            }
            actions.push(UiAction::BindAgentConversations {
                identity: self.identity.clone(),
                agent_id: eid,
            });
        } else {
            self.selected_conv_id = None;
            self.selected_conv_detail = None;
        }
        actions
    }

    /// Starts a fresh independent 1:1 conversation ID for the currently selected session.
    pub fn start_new_1to1_conversation(&mut self) -> String {
        let cid = format!("conv-{}", uuid::Uuid::new_v4());
        self.forced_new_conv_id = Some(cid.clone());
        self.selected_conv_id = Some(cid.clone());
        self.selected_conv_detail = None;
        self.selected_reply_to = None;
        self.clear_inspection();
        self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;
        cid
    }

    pub fn find_best_1to1_conversation_id(&self, exact_id: &str) -> Option<String> {
        let mut seen = HashSet::new();
        let mut candidates: Vec<&ChannelConversationListEntry> = self
            .conversations
            .iter()
            .chain(self.agent_conversations.iter())
            .filter(|c| is_panel_1to1_entry(c, exact_id) && seen.insert(c.conversation_id.clone()))
            .collect();
        if candidates.is_empty() {
            return None;
        }
        candidates.sort_by(|a, b| {
            let a_arch = self.archived_conv_ids.contains(&a.conversation_id);
            let b_arch = self.archived_conv_ids.contains(&b.conversation_id);
            (!b_arch)
                .cmp(&(!a_arch))
                .then_with(|| b.last_message.created_at.cmp(&a.last_message.created_at))
        });
        Some(candidates[0].conversation_id.clone())
    }

    /// All conversations involving `exact_id` (1:1 panel threads first, then internal agent threads).
    pub fn threads_for_agent(&self, exact_id: &str) -> Vec<ChannelConversationListEntry> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for c in self
            .conversations
            .iter()
            .chain(self.agent_conversations.iter())
        {
            let involves = c.last_message.from_agent_id == exact_id
                || c.last_message.to_agent_id.as_deref() == Some(exact_id);
            if involves && seen.insert(c.conversation_id.clone()) {
                let mut copy = c.clone();
                copy.suppressed = Some(self.archived_conv_ids.contains(&copy.conversation_id));
                out.push(copy);
            }
        }
        out.sort_by(|a, b| {
            let a_1to1 = is_panel_1to1_entry(a, exact_id);
            let b_1to1 = is_panel_1to1_entry(b, exact_id);
            b_1to1
                .cmp(&a_1to1)
                .then_with(|| b.last_message.created_at.cmp(&a.last_message.created_at))
        });
        out
    }

    pub fn selected_conversation_is_archived(&self) -> Option<bool> {
        let cid = self.selected_conv_id.as_deref()?;
        if self.archived_conv_ids.contains(cid) {
            return Some(true);
        }
        self.conversations
            .iter()
            .chain(self.agent_conversations.iter())
            .find(|c| c.conversation_id == cid)
            .map(|_| false)
    }

    /// Whether the Hub reports a pause state at all; without one the panel offers no pause.
    pub fn knows_pause_state(&self, conv_id: &str) -> bool {
        self.conv_controls.contains_key(conv_id)
    }

    pub fn pause_of(&self, conv_id: &str) -> Option<&ConversationControlView> {
        self.conv_controls.get(conv_id).filter(|c| c.paused)
    }

    pub fn is_pausing(&self, conv_id: &str) -> bool {
        self.pausing_convs.contains(conv_id)
    }

    /// The Hub refuses every message while a person holds the conversation, and
    /// the write lane runs in order, so a send behind a pause under way would fail.
    /// The turn limit stops only automatic questions, not what is sent from here.
    pub fn conversation_blocks_send(&self, conv_id: Option<&str>) -> bool {
        conv_id.is_some_and(|id| {
            self.is_pausing(id) || self.pause_of(id).is_some_and(|c| !paused_by_limit(c))
        })
    }

    pub fn begin_pause_change(&mut self, conv_id: &str, paused: bool) -> Option<UiAction> {
        if !self.knows_pause_state(conv_id) || !self.pausing_convs.insert(conv_id.to_owned()) {
            return None;
        }
        Some(UiAction::SetConversationPaused { conv_id: conv_id.to_owned(), paused })
    }

    // --- Modal Staging State Machine (Testable Headlessly) ---

    pub fn request_edit_metadata(
        &mut self,
        target: String,
        short_id: String,
        name: Option<String>,
        remarks: Option<String>,
    ) {
        self.active_modal = ActiveModal::EditMetadata {
            target,
            short_id,
            name: name.unwrap_or_default(),
            remarks: remarks.unwrap_or_default(),
        };
    }

    pub fn request_clear_all_conversations(&mut self) {
        self.active_modal = ActiveModal::ConfirmClearAllConversations;
    }

    pub fn request_remove_session(&mut self, target: String, display_label: String) {
        self.active_modal = ActiveModal::ConfirmRemoveSession {
            target,
            display_label,
        };
    }

    pub fn request_run_gc(&mut self) {
        self.active_modal = ActiveModal::ConfirmRunGc;
    }

    pub fn cancel_modal(&mut self) {
        self.active_modal = ActiveModal::None;
    }

    pub fn confirm_modal(&mut self) -> Option<UiAction> {
        // A rejected confirmation must not consume an edit or queue a write for recovery.
        if self.in_maintenance() {
            return None;
        }
        let modal = std::mem::replace(&mut self.active_modal, ActiveModal::None);
        match modal {
            ActiveModal::None => None,
            ActiveModal::EditMetadata {
                target,
                name,
                remarks,
                ..
            } => Some(UiAction::UpdateMetadata(MetadataUpdateRequest {
                target: Some(target),
                client: None,
                session_id: None,
                identity: Some(self.identity.clone()),
                name: Some(name),
                remarks: Some(remarks),
            })),
            ActiveModal::ConfirmClearAllConversations => Some(UiAction::ClearAllConversations {
                identity: self.identity.clone(),
            }),
            ActiveModal::ConfirmRemoveSession { target, .. } => Some(UiAction::RemoveSession {
                target,
                identity: self.identity.clone(),
            }),
            ActiveModal::ConfirmRunGc => Some(UiAction::RunGc {
                identity: self.identity.clone(),
            }),
        }
    }

    /// Applies a worker update; returns any follow-up actions to dispatch (e.g. RefreshAll or SelectConversation).
    pub fn apply_update(&mut self, upd: UiUpdate) -> bool {
        match upd {
            UiUpdate::Snapshot {
                backend,
                request,
                status,
                harnesses,
                sessions,
                conversations,
                agent_conversations,
                detail,
            } => {
                if backend != self.backend_url || request.identity != self.identity || request.ws_epoch != self.ws_epoch {
                    return false;
                }
                if request.scope != RefreshScope::Full {
                    if self.connection_error.is_some() {
                        // A read queued before the failure succeeded. Probe all domains once;
                        // invalidate the rest of that cohort so none can clear or retrigger recovery.
                        self.ws_epoch += 1;
                        return true;
                    }
                    if self.awaiting_reconnect_snapshot || self.in_maintenance() || self.status.is_none() {
                        return false;
                    }
                }
                self.connection_error = None;
                self.maintenance = None;
                self.status = Some(*status);
                if self.ws_connected {
                    self.awaiting_reconnect_snapshot = false;
                }
                if !self.supports("heal") {
                    self.auto_heal_on_send = false;
                }
                if request.scope == RefreshScope::Full {
                    self.harnesses = harnesses;
                }
                self.sessions = sessions;
                if request.scope >= RefreshScope::Conversations && request.offset == self.conversation_offset
                    && request.pending_only == self.pending_only
                    && request.include_suppressed == self.include_suppressed
                {
                    self.remember_conversation_flags(&conversations);
                    self.conversations = conversations;
                }
                if request.scope >= RefreshScope::Conversations && request.bound_agent_id == self.bound_agent_for_conversations {
                    match agent_conversations {
                        Some(Ok(list)) => self.set_agent_conversations(list),
                        Some(Err(error)) => self.agent_notice = Some(error),
                        None => {}
                    }
                }
                // A missing detail is authoritative only for the selection that was requested.
                if request.scope >= RefreshScope::Conversations && request.selected_conv_id == self.selected_conv_id {
                    let detail =
                        detail.filter(|d| self.selected_conv_id.as_ref() == Some(&d.conversation_id));
                    if let Some(d) = &detail {
                        self.remember_control(&d.conversation_id, d.control.as_ref());
                    }
                    self.selected_conv_detail = detail.map(|d| Rc::new(Timeline::from(d)));
                }

                self.reconcile_selected_session_target();

                // First non-empty snapshot auto-selects the first live session so new users
                // immediately land on a ready-to-chat workspace without clicking around.
                if self.workspace_target.is_none() {
                    if let Some(first_live) = self
                        .sessions
                        .iter()
                        .find(|s| session_is_sendable(s))
                        .or_else(|| {
                            self.remote_sessions
                                .iter()
                                .find(|s| session_is_sendable(s))
                        })
                        .or_else(|| self.sessions.first())
                        .cloned()
                    {
                        let prev_view = self.primary_view;
                        let eid = session_exact_id(&first_live);
                        let acts = self.select_session_node(
                            eid,
                            first_live.short_id,
                            first_live.peer_id,
                        );
                        self.primary_view = prev_view;
                        self.pending_actions.extend(acts);
                    }
                }
                false
            }
            UiUpdate::ConversationArchiveChanged {
                backend,
                conv_id,
                archived,
            } => {
                if backend != self.backend_url {
                    return false;
                }
                let note = match (&conv_id, archived) {
                    (None, _) => "已归档活跃对话历史",
                    (Some(_), true) => "已归档此对话历史",
                    (Some(_), false) => "已恢复归档对话",
                };
                match conv_id {
                    Some(cid) => {
                        if archived {
                            self.archived_conv_ids.insert(cid.clone());
                        } else {
                            self.archived_conv_ids.remove(&cid);
                        }
                    }
                    None if archived => {
                        if let Some(cur) = &self.selected_conv_id {
                            if self.forced_new_conv_id.as_ref() != Some(cur) {
                                self.archived_conv_ids.insert(cur.clone());
                            }
                        }
                        for c in self
                            .conversations
                            .iter()
                            .chain(self.agent_conversations.iter())
                        {
                            self.archived_conv_ids.insert(c.conversation_id.clone());
                        }
                    }
                    None => {}
                }
                self.push_toast(false, note);
                true
            }
            UiUpdate::ConversationPauseFinished { backend, conv_id, paused, outcome } => {
                if backend != self.backend_url {
                    return false;
                }
                self.pausing_convs.remove(&conv_id);
                match outcome {
                    Ok(()) => {
                        // Either way the Hub starts the turn count again.
                        let control = self.conv_controls.entry(conv_id.clone()).or_default();
                        control.paused = paused;
                        control.pause_reason = paused.then(|| "person".into());
                        control.turn_count = 0;
                        // The person may have opened another conversation meanwhile.
                        let short: String = conv_id.chars().take(10).collect();
                        let done = if paused { "已暂停" } else { "已取消暂停" };
                        self.push_toast(false, format!("{done}对话 #{short}"));
                    }
                    Err(error) => {
                        let what = if paused { "暂停对话" } else { "取消暂停" };
                        self.push_toast(true, format!("{what}未获确认：{}", error.message));
                        if let Some(wait) = error.retry_after {
                            self.apply_update(UiUpdate::maintenance(&backend, wait));
                        }
                    }
                }
                // A failed answer may still follow a change that took effect.
                true
            }
            UiUpdate::PeersLoaded {
                backend,
                result,
                user_triggered,
            } => {
                if backend != self.backend_url {
                    return false;
                }
                let (mesh, sessions) = match result {
                    PeerRefresh::Ready { mesh, sessions } => (mesh, sessions),
                    PeerRefresh::Failed(error) => {
                        let note = if self.mesh_status.is_some() {
                            format!("{error}。当前显示上次成功刷新的数据。")
                        } else { error };
                        if user_triggered {
                            self.push_toast(true, &note);
                        }
                        self.peer_notice = Some(note);
                        return false;
                    }
                    PeerRefresh::Unsupported => {
                        self.mesh_status = None;
                        self.remote_sessions.clear();
                        self.peer_notice = Some("当前后端不支持跨设备发现。".into());
                        return false;
                    }
                };
                self.peer_notice = None;
                self.mesh_status = Some(mesh);
                self.remote_sessions = sessions;
                self.reconcile_selected_session_target();

                if self.workspace_target.is_none() {
                    if let Some(first_remote) = self
                        .remote_sessions
                        .iter()
                        .find(|s| session_is_sendable(s))
                        .cloned()
                    {
                        let prev_view = self.primary_view;
                        let eid = session_exact_id(&first_remote);
                        let acts = self.select_session_node(
                            eid,
                            first_remote.short_id,
                            first_remote.peer_id,
                        );
                        self.primary_view = prev_view;
                        self.pending_actions.extend(acts);
                    }
                }

                if user_triggered {
                    self.push_toast(
                        false,
                        format!(
                            "Tailnet 设备已刷新: {} 台对端就绪，{} 个远端会话在线",
                            self.ready_peer_count(),
                            self.remote_sessions.len()
                        ),
                    );
                }
                false
            }
            UiUpdate::AgentConversationsLoaded {
                backend,
                agent_id,
                list,
            } => {
                if backend != self.backend_url {
                    return false;
                }
                if self.bound_agent_for_conversations.as_deref() == Some(agent_id.as_str()) {
                    self.set_agent_conversations(list);
                    if let Some(WorkspaceTarget::Session {
                        exact_id: Some(cur_eid),
                        ..
                    }) = &self.workspace_target
                    {
                        if cur_eid == &agent_id
                            && self.forced_new_conv_id.is_none()
                            && self.selected_conv_id.is_none()
                        {
                            if let Some(cid) = self.find_best_1to1_conversation_id(&agent_id) {
                                self.select_conversation(cid.clone());
                                self.pending_actions.push(UiAction::SelectConversation {
                                    conv_id: cid,
                                    include_suppressed: true,
                                });
                            }
                        }
                    }
                }
                false
            }
            UiUpdate::ConversationDetail { backend, detail } => {
                if backend == self.backend_url
                    && self.selected_conv_id.as_deref() == Some(detail.conversation_id.as_str())
                {
                    self.remember_control(&detail.conversation_id, detail.control.as_ref());
                    self.selected_conv_detail = Some(Rc::new(Timeline::from(detail)));
                }
                false
            }
            UiUpdate::MessageStatus { selection, backend, conv_id, outcome } => {
                if backend != self.backend_url || self.inspection_selection != selection
                    || self.selected_conv_id.as_deref() != Some(conv_id.as_str())
                {
                    return false;
                }
                match outcome {
                    Ok(view) => {
                        self.inspection_notice = None;
                        self.inspected_msg_status = Some(view);
                    }
                    Err(error) => {
                        self.inspected_msg_status = None;
                        self.inspection_notice = Some(error.message);
                        if let Some(wait) = error.retry_after {
                            self.apply_update(UiUpdate::maintenance(&backend, wait));
                        }
                    }
                }
                false
            }
            UiUpdate::MessageResendFinished { backend, conv_id, msg_id, outcome } => {
                if backend != self.backend_url { return false; }
                if self.selected_conv_id.as_ref() == Some(&conv_id)
                    && self.inspected_msg_id.as_ref() == Some(&msg_id)
                {
                    // A POST may have changed the attempt even if its response was lost.
                    // Discard both a displayed receipt and any GET still in flight.
                    self.clear_inspection();
                    self.inspection_notice = Some(format!("旧轮次的回执已清除，请再点「状态」查询 {msg_id}。"));
                }
                match outcome {
                    Ok(()) => self.push_toast(false, format!("已请求重发 ({msg_id})，送达以回执为准。")),
                    Err(error) => {
                        self.push_toast(true, error.message);
                        if let Some(wait) = error.retry_after {
                            self.apply_update(UiUpdate::maintenance(&backend, wait));
                        }
                    }
                }
                true
            }
            UiUpdate::SendRecorded {
                confirmation,
                backend,
                submitted_text,
                submitted_reply,
                submitted_from,
                failed,
                conversation_id,
                broadcast_summary,
                draft_key,
                message,
                ..
            } => {
                if backend != self.backend_url {
                    return false;
                }
                self.sending_in_flight = false;
                if !failed {
                    if let Some(key) = confirmation {
                        key.confirm(&draft_key);
                    }
                }
                if let Some(summary) = broadcast_summary {
                    self.broadcast_history.insert(0, summary);
                    self.broadcast_history.truncate(30);
                }
                if let Some(ref cid) = conversation_id {
                    self.archived_conv_ids.remove(cid);
                }
                let still_on_same_target = self
                    .workspace_target
                    .as_ref()
                    .map(|target| self.draft_key(target))
                    .as_deref()
                    == Some(draft_key.as_str());
                let same_composer = still_on_same_target && self.selected_conv_id == submitted_from;
                let unchanged = self.drafts.get(&draft_key).is_none_or(|d| d == &submitted_text)
                    && (!same_composer || self.selected_reply_to == submitted_reply);
                if !failed && unchanged {
                    self.drafts.remove(&draft_key);
                }
                if same_composer && unchanged {
                    // A kept draft still answers the same question; dropping the target would
                    // turn it into a new message or hide the observer composer.
                    if !failed {
                        self.selected_reply_to = None;
                    }
                    self.forced_new_conv_id = None;
                    if let Some(cid) = conversation_id {
                        self.select_conversation(cid);
                    }
                }
                self.push_toast(failed, message);
                true
            }
            UiUpdate::SendFailed { backend, error } => {
                if backend != self.backend_url {
                    return false;
                }
                // Keep drafts[draft_key] intact so the user never loses a multi-line prompt!
                self.sending_in_flight = false;
                self.push_toast(true, error);
                // Reconcile a possible archive change or an uncertain submission; never auto-retry.
                true
            }
            UiUpdate::HealCompleted { backend, report } => {
                if backend != self.backend_url {
                    return false;
                }
                if report.attempted == 0 {
                    self.push_toast(false, "当前没有待恢复的掉线会话");
                } else if report.healed == report.attempted && report.results.len() == report.attempted && report.results.iter().all(|r| r.ok) {
                    self.push_toast(
                        false,
                        format!("已恢复 {}/{} 个会话桥接", report.healed, report.attempted),
                    );
                } else {
                    let details: Vec<String> = report
                        .results
                        .iter()
                        .filter(|r| !r.ok)
                        .map(|r| format!("{}: {}", r.harness, r.detail))
                        .collect();
                    let suffix = if details.is_empty() {
                        "未命中可自愈目标".to_string()
                    } else {
                        details.join("; ")
                    };
                    self.push_toast(
                        true,
                        format!(
                            "自愈结果 ({}/{} 成功): {}",
                            report.healed, report.attempted, suffix
                        ),
                    );
                }
                true
            }
            UiUpdate::WakeResult { backend, target, outcome } => {
                if backend != self.backend_url {
                    return false;
                }
                self.waking_sessions.remove(&target);
                match outcome {
                    Ok(true) => self.push_toast(false, "会话已唤醒，可以派发消息。"),
                    Ok(false) => self.push_toast(false, "会话已经在线。"),
                    Err(err) => self.push_toast(true, format!("唤醒未获确认：{err}")),
                }
                // The operation or a concurrent routing change may have completed.
                true
            }
            UiUpdate::Info {
                message,
                trigger_refresh,
            } => {
                self.push_toast(false, message);
                trigger_refresh
            }
            UiUpdate::Maintenance { backend, retry_after, finished_send, finished_wake } => {
                if backend != self.backend_url { return false; }
                if finished_send { self.sending_in_flight = false; }
                if let Some(target) = finished_wake { self.waking_sessions.remove(&target); }
                self.connection_error = None;
                let now = Instant::now();
                if self.maintenance.is_none() {
                    // A successful full read begun before drain is not evidence of recovery.
                    self.ws_epoch += 1;
                }
                let maintenance = self.maintenance.get_or_insert(Maintenance { since: now, next_read: None });
                maintenance.next_read.get_or_insert(now + retry_after);
                false
            }
            UiUpdate::ConnectionError { backend, error } => {
                if backend == self.backend_url {
                    if let Some(m) = &mut self.maintenance {
                        if m.since.elapsed() < Duration::from_secs(15) {
                            m.next_read.get_or_insert(Instant::now() + Duration::from_secs(1));
                            return false;
                        }
                    }
                    self.maintenance = None;
                    self.connection_error = Some(error.clone());
                    self.push_toast(true, error);
                }
                false
            }
            UiUpdate::Error(err) => {
                self.push_toast(true, err);
                false
            }
        }
    }

    pub fn is_waking(&self, target: &str) -> bool {
        self.waking_sessions.contains(target)
    }

    pub fn begin_wake(&mut self, target: &str) -> Option<UiAction> {
        let eligible = self.sessions.iter().any(|s| {
            session_wake_target(s, &self.backend_url) == Some(target)
        });
        if !eligible || !self.waking_sessions.insert(target.to_owned()) {
            return None;
        }
        Some(UiAction::WakeSession {
            target: target.to_owned(),
            identity: self.identity.clone(),
            backend: self.backend_url.clone(),
        })
    }

    pub fn target_is_dormant(&self, id: &str) -> bool {
        self.sessions.iter().chain(&self.remote_sessions).any(|s| {
            dormant_state(s).is_some()
                && (session_exact_id(s).as_deref() == Some(id)
                    || (s.peer_id.is_none() && s.native_session_id.as_deref() == Some(id)))
        })
    }

    pub fn pending_agent_ids(&self) -> HashSet<String> {
        let mut set = HashSet::new();
        for c in &self.conversations {
            if c.pending_reply {
                set.insert(c.last_message.from_agent_id.clone());
                if let Some(to) = &c.last_message.to_agent_id {
                    set.insert(to.clone());
                }
            }
        }
        set
    }
}

pub fn session_exact_id(s: &DiscoveredSession) -> Option<String> {
    let raw = s.agent_id.clone().or_else(|| s.native_session_id.clone())?;
    if let Some(pid) = &s.peer_id {
        if oab_protocol::api::parse_peer_target(&raw).is_none() {
            return Some(oab_protocol::api::qualify_peer_target(pid, &raw));
        }
    }
    Some(raw)
}

pub fn session_friendly_title(s: &DiscoveredSession) -> String {
    match s.name.as_deref().map(str::trim).filter(|n| !n.is_empty()) {
        Some(name) if name != s.harness && name != s.harness_display => {
            let n_low = name.to_lowercase();
            let h_disp_low = s.harness_display.to_lowercase();
            let h_low = s.harness.to_lowercase();
            if (!h_disp_low.is_empty() && n_low.contains(&h_disp_low))
                || (!h_low.is_empty() && n_low.contains(&h_low))
            {
                name.to_string()
            } else {
                format!("{} · {}", s.harness_display, name)
            }
        }
        _ => format!("{} · #{}", s.harness_display, s.short_id),
    }
}

pub fn is_live_bridge_state(st: &BridgeState) -> bool {
    matches!(st, BridgeState::Online | BridgeState::SurrogateOnline)
}

pub fn dormant_state(s: &DiscoveredSession) -> Option<LifecycleState> {
    // If a route no longer exists, presence takes priority over the idle annotation.
    if !is_live_bridge_state(&s.bridge_state) {
        return None;
    }
    s.lifecycle.as_ref().map(|l| l.state).filter(|state| {
        matches!(state, LifecycleState::Sleeping | LifecycleState::DeepSleep)
    })
}

pub fn session_is_sendable(s: &DiscoveredSession) -> bool {
    is_live_bridge_state(&s.bridge_state) && dormant_state(s).is_none()
}

pub fn session_wake_target<'a>(s: &'a DiscoveredSession, backend: &str) -> Option<&'a str> {
    if s.peer_id.is_some()
        || !crate::api_client::is_loopback_backend(backend)
        || dormant_state(s).is_none()
        || !s.lifecycle.as_ref().is_some_and(|l| l.wakeable)
    {
        return None;
    }
    s.agent_id.as_deref().filter(|id| !id.trim().is_empty() && !id.contains("::"))
}

pub fn session_status_rank(s: &DiscoveredSession) -> u8 {
    match dormant_state(s) {
        Some(LifecycleState::Sleeping) => 5,
        Some(LifecycleState::DeepSleep) => 6,
        _ => bridge_state_rank(&s.bridge_state),
    }
}

pub fn is_panel_1to1_entry(entry: &ChannelConversationListEntry, exact_id: &str) -> bool {
    let from = entry.last_message.from_agent_id.as_str();
    let to = entry.last_message.to_agent_id.as_deref();
    (from == "oab-panel" && to == Some(exact_id))
        || (from == exact_id && to == Some("oab-panel"))
}

// --- Device -> Project -> Session Grouping Projection ---

#[derive(Debug, Clone)]
pub struct ProjectGroup<'a> {
    pub project_name: String,
    pub sessions: Vec<&'a DiscoveredSession>,
}

#[derive(Debug, Clone)]
pub struct DeviceGroup<'a> {
    pub peer_id: Option<String>,
    pub display_name: String,
    pub is_local: bool,
    pub projects: Vec<ProjectGroup<'a>>,
}

fn bridge_state_rank(st: &BridgeState) -> u8 {
    match st {
        BridgeState::Online => 0,
        BridgeState::SurrogateOnline => 1,
        BridgeState::DroppedRecoverable => 2,
        BridgeState::NeedsAttach => 3,
        BridgeState::Unbridged => 4,
    }
}

pub fn group_sessions_by_device<'a>(
    local_hostname: &str,
    sessions: &'a [DiscoveredSession],
) -> Vec<DeviceGroup<'a>> {
    let mut local_projects: BTreeMap<String, Vec<&'a DiscoveredSession>> = BTreeMap::new();
    let mut remote_devices: HashMap<String, (String, BTreeMap<String, Vec<&'a DiscoveredSession>>)> =
        HashMap::new();

    for s in sessions {
        let proj = if s.project_name.trim().is_empty() {
            "(未归属项目)".to_string()
        } else {
            s.project_name.clone()
        };
        if let Some(pid) = &s.peer_id {
            let disp = s
                .peer_display_name
                .clone()
                .filter(|d| !d.trim().is_empty())
                .unwrap_or_else(|| pid.clone());
            let entry = remote_devices
                .entry(pid.clone())
                .or_insert_with(|| (disp, BTreeMap::new()));
            entry.1.entry(proj).or_default().push(s);
        } else {
            local_projects.entry(proj).or_default().push(s);
        }
    }

    let build_projects = |map: BTreeMap<String, Vec<&'a DiscoveredSession>>| -> Vec<ProjectGroup<'a>> {
        let mut projs: Vec<ProjectGroup<'a>> = map
            .into_iter()
            .map(|(project_name, mut list)| {
                list.sort_by(|a, b| {
                    session_status_rank(a)
                        .cmp(&session_status_rank(b))
                        .then_with(|| session_friendly_title(a).cmp(&session_friendly_title(b)))
                });
                ProjectGroup {
                    project_name,
                    sessions: list,
                }
            })
            .collect();
        projs.sort_by(|a, b| {
            let tier = |p: &ProjectGroup<'_>| -> u8 {
                if p.sessions.iter().any(|s| session_is_sendable(s)) {
                    0
                } else if p.sessions.iter().any(|s| {
                    matches!(
                        s.bridge_state,
                        BridgeState::DroppedRecoverable | BridgeState::NeedsAttach
                    )
                }) {
                    1
                } else {
                    2
                }
            };
            tier(a)
                .cmp(&tier(b))
                .then_with(|| a.project_name.to_lowercase().cmp(&b.project_name.to_lowercase()))
        });
        projs
    };

    let mut groups = Vec::new();
    groups.push(DeviceGroup {
        peer_id: None,
        display_name: format!("本机 ({local_hostname})"),
        is_local: true,
        projects: build_projects(local_projects),
    });

    let mut remotes: Vec<DeviceGroup<'a>> = remote_devices
        .into_iter()
        .map(|(pid, (disp, map))| DeviceGroup {
            peer_id: Some(pid),
            display_name: disp,
            is_local: false,
            projects: build_projects(map),
        })
        .collect();
    remotes.sort_by_key(|g| g.display_name.to_lowercase());
    groups.extend(remotes);
    groups
}

pub fn filter_sessions<'a>(
    sessions: &'a [DiscoveredSession],
    query: &str,
    harness_filter: &str,
    include_dropped: bool,
) -> Vec<&'a DiscoveredSession> {
    let q_low = query.trim().trim_start_matches('#').to_lowercase();
    let h_low = harness_filter.trim().to_lowercase();
    sessions
        .iter()
        .filter(|s| {
            if !include_dropped && !is_live_bridge_state(&s.bridge_state) {
                return false;
            }
            if !h_low.is_empty() && h_low != "all" && s.harness.to_lowercase() != h_low {
                return false;
            }
            if q_low.is_empty() {
                return true;
            }
            s.short_id.to_lowercase().contains(&q_low)
                || s.agent_id.as_deref().is_some_and(|id| id.to_lowercase().contains(&q_low))
                || s.native_session_id.as_deref().is_some_and(|id| id.to_lowercase().contains(&q_low))
                || s.harness.to_lowercase().contains(&q_low)
                || s.harness_display.to_lowercase().contains(&q_low)
                || s.project_name.to_lowercase().contains(&q_low)
                || s.project_path.to_lowercase().contains(&q_low)
                || s.peer_id
                    .as_deref()
                    .is_some_and(|p| p.to_lowercase().contains(&q_low))
                || s.peer_display_name
                    .as_deref()
                    .is_some_and(|p| p.to_lowercase().contains(&q_low))
                || s.name
                    .as_deref()
                    .is_some_and(|n| n.to_lowercase().contains(&q_low))
                || s.remarks
                    .as_deref()
                    .is_some_and(|r| r.to_lowercase().contains(&q_low))
                || s.pid.is_some_and(|p| p.to_string().contains(&q_low))
        })
        .collect()
}

pub fn filter_workspace_tree_sessions<'a>(
    sessions: &'a [DiscoveredSession],
    query: &str,
    chip: SessionQuickFilter,
    pending_agents: &HashSet<String>,
) -> Vec<&'a DiscoveredSession> {
    filter_sessions(sessions, query, "all", true)
        .into_iter()
        .filter(|s| matches_session_filter(s, chip, pending_agents))
        .collect()
}

pub fn matches_session_filter(
    s: &DiscoveredSession,
    chip: SessionQuickFilter,
    pending_agents: &HashSet<String>,
) -> bool {
    match chip {
        SessionQuickFilter::All => true,
        SessionQuickFilter::LiveOnly => session_is_sendable(s),
        SessionQuickFilter::Sleeping => dormant_state(s) == Some(LifecycleState::Sleeping),
        SessionQuickFilter::DeepSleep => dormant_state(s) == Some(LifecycleState::DeepSleep),
        SessionQuickFilter::PendingReply => session_exact_id(s)
            .is_some_and(|eid| pending_agents.contains(&eid)),
        SessionQuickFilter::Recoverable => {
            s.peer_id.is_none()
                && dormant_state(s).is_none()
                && (s.healable
                    || matches!(
                        s.bridge_state,
                        BridgeState::DroppedRecoverable | BridgeState::NeedsAttach
                    ))
        }
    }
}

pub fn parity_tooltip(rest_endpoint: &str, mcp_tool: &str) -> String {
    format!("REST: {rest_endpoint}\nAgent MCP 等价工具: {mcp_tool}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{ChannelMessage, ChannelMessageKind};

    fn sample_session(
        short_id: &str,
        harness: &str,
        state: BridgeState,
        pid: u32,
    ) -> DiscoveredSession {
        DiscoveredSession {
            short_id: short_id.into(),
            agent_id: Some(format!("client-{harness}-{short_id}")),
            harness: harness.into(),
            harness_display: harness.into(),
            native_session_id: Some(format!("sid-{short_id}")),
            name: Some(format!("sess-{short_id}")),
            remarks: Some("worker".into()),
            identity: "global".into(),
            project_path: "C:\\work\\demo".into(),
            project_name: "demo".into(),
            pid: Some(pid),
            host_pid: Some(pid),
            process_chain: vec![],
            bridge_state: state,
            lifecycle: None,
            healable: false,
            heal_reason: None,
            endpoint_hint: None,
            sidecar_path: None,
            ws_connected: true,
            healthy: true,
            peer_id: None,
            peer_display_name: None,
        }
    }

    #[test]
    fn lifecycle_filters_distinguish_active_dormant_offline_and_legacy_routes() {
        use oab_protocol::api::SessionLifecycle;
        let legacy = sample_session("legacy", "omp", BridgeState::Online, 1);
        let mut active = sample_session("active", "omp", BridgeState::Online, 1);
        active.lifecycle = Some(SessionLifecycle { state: LifecycleState::Active, last_activity_at: 10, wakeable: false });
        let mut sleeping = sample_session("sleeping", "codex", BridgeState::Online, 2);
        sleeping.lifecycle = Some(SessionLifecycle { state: LifecycleState::Sleeping, last_activity_at: 10, wakeable: true });
        let mut deep = sample_session("deep", "antigravity", BridgeState::SurrogateOnline, 3);
        deep.lifecycle = Some(SessionLifecycle { state: LifecycleState::DeepSleep, last_activity_at: 10, wakeable: true });
        let mut offline = sleeping.clone();
        offline.short_id = "offline".into();
        offline.bridge_state = BridgeState::DroppedRecoverable;
        let sessions = [legacy, active, sleeping, deep, offline];
        let pending = HashSet::new();
        let only = |chip| filter_workspace_tree_sessions(&sessions, "", chip, &pending)
            .iter().map(|s| s.short_id.as_str()).collect::<Vec<_>>();
        assert_eq!(only(SessionQuickFilter::LiveOnly), ["legacy", "active"]);
        assert_eq!(only(SessionQuickFilter::Sleeping), ["sleeping"]);
        assert_eq!(only(SessionQuickFilter::DeepSleep), ["deep"]);
        assert_eq!(only(SessionQuickFilter::Recoverable), ["offline"]);
        assert_eq!(filter_workspace_tree_sessions(&sessions, "SID-DEEP", SessionQuickFilter::DeepSleep, &pending).len(), 1);
    }

    #[test]
    fn waking_needs_a_connected_dormant_exact_local_agent() {
        use oab_protocol::api::SessionLifecycle;
        let local = "http://127.0.0.1:4999";
        let mut s = sample_session("exact", "opencode", BridgeState::Online, 1);
        assert_eq!(session_wake_target(&s, local), None);
        s.lifecycle = Some(SessionLifecycle { state: LifecycleState::Sleeping, last_activity_at: 10, wakeable: true });
        assert_eq!(session_wake_target(&s, local), Some("client-opencode-exact"));
        assert_eq!(session_wake_target(&s, "http://100.64.0.2:4999"), None);
        s.peer_id = Some("office".into());
        assert_eq!(session_wake_target(&s, local), None);
        s.peer_id = None;
        s.lifecycle.as_mut().unwrap().wakeable = false;
        assert_eq!(session_wake_target(&s, local), None);
        s.lifecycle.as_mut().unwrap().wakeable = true;
        s.agent_id = None;
        assert_eq!(session_wake_target(&s, local), None);
    }

    #[test]
    fn wake_click_is_deduplicated_and_scoped_to_the_current_hub() {
        use oab_protocol::api::SessionLifecycle;
        let backend = "http://127.0.0.1:4999".to_owned();
        let mut panel = PanelState::new(backend.clone());
        let mut s = sample_session("exact", "dsh", BridgeState::Online, 1);
        s.lifecycle = Some(SessionLifecycle {
            state: LifecycleState::DeepSleep, last_activity_at: 0, wakeable: true,
        });
        panel.sessions = vec![s];
        assert!(panel.begin_wake("exact").is_none());
        let target = "client-dsh-exact".to_owned();
        assert!(matches!(panel.begin_wake(&target), Some(UiAction::WakeSession { .. })));
        assert!(panel.begin_wake(&target).is_none());
        assert!(!panel.apply_update(UiUpdate::WakeResult {
            backend: "http://127.0.0.1:5000".into(),
            target: target.clone(),
            outcome: Ok(true),
        }));
        assert!(panel.is_waking(&target));
        assert!(panel.apply_update(UiUpdate::WakeResult {
            backend,
            target: target.clone(),
            outcome: Err("route lost".into()),
        }));
        assert!(!panel.is_waking(&target));
    }

    #[test]
    fn selected_exact_id_cannot_fall_back_to_a_different_row_with_the_same_short_id() {
        let mut panel = PanelState::new("http://127.0.0.1:4999".into());
        let mut other = sample_session("same", "omp", BridgeState::Online, 1);
        other.agent_id = Some("not-selected".into());
        panel.sessions = vec![other];
        panel.select_session_node(Some("missing".into()), "same".into(), None);
        assert!(panel.resolve_selected_session().is_none());
    }

    fn make_conv_entry(
        cid: &str,
        from: &str,
        to: Option<&str>,
        created_at: i64,
        suppressed: bool,
    ) -> ChannelConversationListEntry {
        ChannelConversationListEntry {
            conversation_id: cid.into(),
            last_message: ChannelMessage {
                conversation_id: cid.into(),
                message_id: format!("m-{cid}"),
                reply_to: None,
                from_agent_id: from.into(),
                from_agent_name: None,
                to_agent_id: to.map(str::to_string),
                task_id: None,
                kind: ChannelMessageKind::Chat,
                content: "hello".into(),
                meta: None,
                created_at,
                expires_at: None,
                attempt_count: Some(1),
                requires_ack: Some(true),
                expects_response: Some(true),
                identity: Some("global".into()),
            },
            last_ack_state: None,
            pending_count: None,
            pending_message_ids: None,
            status: None,
            pending_reply: false,
            expired: false,
            suppressed: Some(suppressed),
            control: None,
        }
    }

    fn snapshot_from(backend: &str, conv: &str) -> UiUpdate {
        let status: ServerStatusResponse = serde_json::from_value(serde_json::json!({
            "status": "ok", "version": "2.0.0", "uptimeMs": 1, "identity": "team-b",
            "counts": {
                "online": 0, "surrogates": 0, "recoverable": 0, "needsAttach": 0,
                "unbridged": 0, "pendingReplies": 0, "suppressedConversations": 0,
                "wsConnections": 0
            },
            "dbPath": "db", "runtimeDir": "run", "httpMcpEndpoint": format!("{backend}/mcp")
        }))
        .unwrap();
        UiUpdate::Snapshot {
            backend: backend.into(),
            request: RefreshRequest {
                selected_conv_id: Some(conv.into()),
                ..RefreshRequest::initial("global")
            },
            status: Box::new(status),
            harnesses: vec![],
            sessions: vec![sample_session("1111aaaa", "claude", BridgeState::Online, 1)],
            conversations: vec![],
            agent_conversations: None,
            detail: Some(ChannelConversationSnapshot {
                conversation_id: conv.into(),
                messages: vec![],
                acknowledgements: vec![],
                control: None,
            }),
        }
    }

    #[test]
    fn rune_modal_keeps_draft_through_maintenance_until_explicit_confirmation() {
        use crate::ui::app_state::OabRuneState;
        use rune::{Env, Key, KeyEvent, Mods, Runtime, TextEdit};
        use tokio::sync::mpsc::unbounded_channel;

        let backend = "http://127.0.0.1:5002";
        let mut panel = PanelState::new(backend.into());
        panel.observe_ws(true);
        panel.request_edit_metadata("one".into(), "s1".into(), None, None);
        let (send, mut actions) = unbounded_channel();
        let (_, updates) = unbounded_channel();
        let (_, ws) = unbounded_channel();
        let mut ui = OabRuneState::new(panel, send, updates, ws);
        ui.sync_modal_edits();
        ui.modal_name_edit = TextEdit::new("edited name");
        ui.modal_remarks_edit = TextEdit::new("edited notes");
        ui.panel.apply_update(UiUpdate::maintenance(backend, Duration::from_secs(1)));
        let mut rt = Runtime::new(ui, crate::ui::view, (1200., 760.), Env::new(true, 1.));
        rt.frame(0.);
        rt.settle_all();
        rt.frame(1./60.);
        for field in ["modal_edit_name", "modal_edit_remarks"] {
            let (x, y) = rt.find(field).unwrap();
            rt.pointer_down(x, y);
            rt.pointer_up(x, y);
            rt.key(KeyEvent { key: Key::Enter, mods: Mods::default() });
            rt.frame(1./60.);
        }
        let (x, y) = rt.find("modal_confirm_edit").unwrap();
        rt.pointer_down(x, y);
        rt.pointer_up(x, y);
        rt.frame(1./60.);
        assert!(matches!(&rt.state.panel.active_modal,
            ActiveModal::EditMetadata { name, remarks, .. } if name == "edited name" && remarks == "edited notes"));
        assert!(actions.try_recv().is_err());

        let mut healthy = snapshot_from(backend, "c");
        if let UiUpdate::Snapshot { request, .. } = &mut healthy {
            request.ws_epoch = rt.state.panel.ws_epoch;
        }
        rt.state.panel.apply_update(healthy);
        assert!(rt.state.panel.hub_ready());
        assert!(actions.try_recv().is_err()); // recovery itself never submits
        rt.frame(1./60.);
        rt.settle_all();
        rt.frame(1./60.);
        rt.click("modal_confirm_edit");
        assert!(matches!(actions.try_recv(), Ok(UiAction::UpdateMetadata(m))
            if m.target.as_deref() == Some("one") && m.name.as_deref() == Some("edited name")
                && m.remarks.as_deref() == Some("edited notes")));
        assert_eq!(rt.state.panel.active_modal, ActiveModal::None);
        rt.key(KeyEvent { key: Key::Enter, mods: Mods::default() });
        assert!(actions.try_recv().is_err());
    }

    #[test]
    fn narrow_read_does_not_clear_other_domains_or_satisfy_reconnect() {
        let base = "http://127.0.0.1:1234";
        let mut st = PanelState::new(base.into());
        st.observe_ws(true);
        st.apply_update(snapshot_from(base,"c"));
        st.select_conversation("c".into());
        st.apply_update(snapshot_from(base,"c"));
        st.conversations.push(make_conv_entry("c","a",Some("b"),1,false));
        st.harnesses.push(oab_protocol::api::HarnessDescriptor {
            id: "h".into(), display_name: "H".into(), connector_mode: oab_protocol::api::ConnectorMode::BackendHttpMcpOnly,
            plain_mcp_supported: true, plain_mcp_limitation: String::new(), wake_mechanism: String::new(),
            setup_command: String::new(), installed:false, status_detail:String::new(), config_snippet:String::new(),
        });
        let mut narrow = snapshot_from(base,"c");
        if let UiUpdate::Snapshot { request, detail, .. } = &mut narrow {
            request.scope = RefreshScope::Presence;
            *detail = None; // not read; NOT an authoritative 404
        }
        st.apply_update(narrow.clone());
        assert_eq!(st.harnesses.len(),1);
        assert_eq!(st.conversations.len(),1);
        assert!(st.selected_conv_detail.is_some());
        st.observe_ws(false);
        st.observe_ws(true);
        assert!(!st.hub_ready());
        // A pre-gap full and a new-epoch narrow response cannot announce recovery.
        st.apply_update(snapshot_from(base,"c"));
        if let UiUpdate::Snapshot { request, .. } = &mut narrow { request.ws_epoch = st.ws_epoch; }
        st.apply_update(narrow);
        assert!(!st.hub_ready());
        let mut recovered = snapshot_from(base,"c");
        if let UiUpdate::Snapshot { request, .. } = &mut recovered { request.ws_epoch = st.ws_epoch; }
        st.apply_update(recovered);
        assert!(st.hub_ready());
    }

    #[test]
    fn pending_narrow_success_schedules_one_full_recovery_without_a_new_notice() {
        use crate::refresh::RefreshBatch;
        let base = "http://127.0.0.1:5002";
        let mut st = PanelState::new(base.into());
        st.observe_ws(true);
        st.apply_update(snapshot_from(base, "c"));
        let UiAction::RefreshAll(pending) = st.refresh_scoped(RefreshScope::Presence) else { panic!() };
        assert_eq!(pending.scope, RefreshScope::Presence);
        let make_narrow = |backend: &str, request: RefreshRequest| {
            let mut upd = snapshot_from(backend, "c");
            if let UiUpdate::Snapshot { request: r, .. } = &mut upd { *r = request; }
            upd
        };
        // The first full read failed while the narrow read was already enqueued.
        assert!(!st.apply_update(UiUpdate::ConnectionError { backend: base.into(), error: "offline".into() }));
        for stale in [
            make_narrow("http://127.0.0.1:5003", pending.clone()),
            make_narrow(base, RefreshRequest { identity: "another".into(), ..pending.clone() }),
            make_narrow(base, RefreshRequest { ws_epoch: 123, ..pending.clone() }),
        ] {
            assert!(!st.apply_update(stale));
        }

        let mut batch = RefreshBatch::default();
        let follow_up = st.apply_update(make_narrow(base, pending.clone()));
        assert!(follow_up);
        batch.full_if(follow_up);
        // The same cohort cannot request a second recovery, even on a different UI tick.
        assert!(!st.apply_update(make_narrow(base, pending.clone())));
        assert_eq!(st.connection_error.as_deref(), Some("offline"));
        let (Some(UiAction::RefreshAll(recovery)), None) = batch.finish(&mut st) else { panic!() };
        assert_eq!(recovery.scope, RefreshScope::Full);
        assert_eq!(recovery.identity, pending.identity);
        assert_ne!(recovery.ws_epoch, pending.ws_epoch);
        assert!(!st.apply_update(make_narrow(base, recovery)));
        assert!(st.hub_ready());
        assert!(st.connection_error.is_none());
        assert!(!st.apply_update(make_narrow(base, pending)));
        assert!(RefreshBatch::default().finish(&mut st).0.is_none());
    }

    #[test]
    fn backend_switch_drops_old_hub_data_and_late_snapshots() {
        let mut st = PanelState::new("http://127.0.0.1:4997".into());
        st.apply_update(snapshot_from("http://127.0.0.1:4997", "old-conv"));
        st.selected_conv_id = Some("old-conv".into());
        assert_eq!(st.sessions.len(), 1);

        st.switch_backend("http://127.0.0.1:4996".into());
        assert!(st.status.is_none());
        assert!(st.sessions.is_empty());
        assert!(st.workspace_target.is_none());
        assert!(st.selected_conv_id.is_none());
        assert!(st.selected_conv_detail.is_none());

        // A refresh that was in flight against the old hub arrives late.
        st.apply_update(snapshot_from("http://127.0.0.1:4997", "old-conv"));
        assert!(st.status.is_none());
        assert!(st.selected_conv_detail.is_none());

        st.selected_conv_id = Some("new-conv".into());
        st.workspace_target = Some(WorkspaceTarget::Conversation {
            conversation_id: "new-conv".into(),
        });
        st.apply_update(snapshot_from("http://127.0.0.1:4996", "new-conv"));
        assert_eq!(
            st.selected_conv_detail.as_ref().unwrap().conversation_id,
            "new-conv"
        );
    }

    #[test]
    fn peer_errors_preserve_last_good_data_but_empty_results_replace_it() {
        let mut st = PanelState::new("hub".into());
        let update = |result, user_triggered| UiUpdate::PeersLoaded {
            backend: "hub".into(), result, user_triggered,
        };
        let mut remote = sample_session("remote", "omp", BridgeState::Online, 1);
        remote.peer_id = Some("other".into());
        let ready = |sessions| PeerRefresh::Ready { mesh: TailscaleMeshStatus::default(), sessions };
        st.apply_update(update(ready(vec![remote]), false));
        st.apply_update(update(PeerRefresh::Failed("timeout".into()), false));
        assert_eq!(st.remote_sessions.len(), 1);
        assert!(st.peer_notice.as_deref().unwrap().contains("timeout"));
        assert!(st.toast_queue.is_empty());
        st.apply_update(update(PeerRefresh::Failed("offline".into()), true));
        assert!(st.toast_queue.last().unwrap().is_err);
        st.apply_update(update(ready(vec![]), true));
        assert!(st.remote_sessions.is_empty() && st.peer_notice.is_none());
        assert!(!st.toast_queue.last().unwrap().is_err);
        st.apply_update(update(PeerRefresh::Unsupported, false));
        assert!(st.mesh_status.is_none() && st.peer_notice.is_some());
        st.switch_backend("another".into());
        assert!(st.peer_notice.is_none());
    }

    #[test]
    fn revived_thread_does_not_reuse_an_old_archive_flag() {
        let mut st = PanelState::new("hub".into());
        st.bound_agent_for_conversations = Some("agent".into());
        st.select_conversation("c".into());
        let mut row = make_conv_entry("c", "agent", Some("oab-panel"), 1, true);
        st.conversations.push(row.clone());
        st.archived_conv_ids.insert("c".into());
        row.suppressed = None;
        st.apply_update(UiUpdate::AgentConversationsLoaded {
            backend: "hub".into(),
            agent_id: "agent".into(),
            list: vec![row],
        });
        assert_eq!(st.selected_conversation_is_archived(), Some(false));
        assert_eq!(st.threads_for_agent("agent")[0].suppressed, Some(false));
    }

    fn control(reason: Option<&str>) -> ConversationControlView {
        ConversationControlView {
            paused: true, pause_reason: reason.map(Into::into), multi_turn: true, max_turns: 6, turn_count: 6,
        }
    }

    fn detail_with(conv: &str, control: Option<ConversationControlView>) -> UiUpdate {
        UiUpdate::ConversationDetail {
            backend: "hub".into(),
            detail: ChannelConversationSnapshot {
                conversation_id: conv.into(), messages: vec![], acknowledgements: vec![], control,
            },
        }
    }

    fn pause_result(backend: &str, paused: bool, outcome: Result<(), &str>) -> UiUpdate {
        UiUpdate::ConversationPauseFinished {
            backend: backend.into(), conv_id: "c".into(), paused,
            outcome: outcome.map_err(|e| ReceiptError { message: e.into(), retry_after: None }),
        }
    }

    #[test]
    fn pause_state_follows_the_rows_and_detail_just_read() {
        let mut st = PanelState::new("hub".into());
        st.select_conversation_node("c".into());
        assert!(!st.knows_pause_state("c"));
        let mut row = make_conv_entry("c", "agent", Some("oab-panel"), 1, false);
        row.control = Some(control(Some("person")));
        let mut read = snapshot_from("hub", "c");
        if let UiUpdate::Snapshot { conversations, detail, .. } = &mut read {
            conversations.push(row.clone());
            detail.as_mut().unwrap().control = row.control.clone();
        }
        st.apply_update(read);
        assert_eq!(pause_mark(st.pause_of("c").unwrap()), "已暂停");

        // A late detail of another conversation changes nothing here.
        st.apply_update(detail_with("other", Some(control(None))));
        assert!(!st.knows_pause_state("other"));
        st.apply_update(detail_with("c", Some(ConversationControlView::default())));
        assert!(st.pause_of("c").is_none() && st.knows_pause_state("c"));

        // An older Hub reports no control: no mark and nothing to press.
        st.apply_update(detail_with("c", None));
        assert!(st.pause_of("c").is_none());
        assert!(st.begin_pause_change("c", true).is_none());
        assert!(!st.conversation_blocks_send(Some("c")));
    }

    #[test]
    fn only_a_limit_pause_lets_the_panel_send() {
        let mut st = PanelState::new("hub".into());
        st.select_conversation("c".into());
        for (reason, blocks, words) in [
            (Some("person"), true, "人工暂停"),
            (None, true, "此对话已暂停"),
            (Some("something new"), true, "此对话已暂停"),
            (Some("limit"), false, "6/6"),
        ] {
            st.apply_update(detail_with("c", Some(control(reason))));
            assert_eq!(st.conversation_blocks_send(Some("c")), blocks, "{reason:?}");
            let notice = pause_notice(st.pause_of("c").unwrap());
            assert!(notice.contains(words), "{notice}");
            assert_eq!(notice.contains("人工"), reason == Some("person"));
        }
        // No conversation chosen yet, or one the Hub has not seen.
        assert!(!st.conversation_blocks_send(None));
        assert!(!st.conversation_blocks_send(Some("conv-new")));
    }

    #[test]
    fn a_pause_is_sent_once_and_its_result_stays_with_its_conversation() {
        let mut st = PanelState::new("hub".into());
        st.select_conversation("c".into());
        st.apply_update(detail_with("c", Some(ConversationControlView { turn_count: 4, ..Default::default() })));
        assert!(matches!(st.begin_pause_change("c", true),
            Some(UiAction::SetConversationPaused { conv_id, paused: true }) if conv_id == "c"));
        assert!(st.begin_pause_change("c", true).is_none());
        // The write lane is ordered: a message sent now would arrive after the pause.
        assert!(st.conversation_blocks_send(Some("c")));

        // The result comes back after the person opened another conversation.
        st.select_conversation("d".into());
        st.apply_update(detail_with("d", Some(ConversationControlView::default())));
        assert!(!st.apply_update(pause_result("another-hub", true, Ok(()))));
        assert!(st.is_pausing("c"));
        assert!(st.apply_update(pause_result("hub", true, Ok(()))));
        assert!(!st.is_pausing("c"));
        assert_eq!(st.pause_of("c").unwrap().pause_reason.as_deref(), Some("person"));
        assert_eq!(st.pause_of("c").unwrap().turn_count, 0);
        assert!(st.pause_of("d").is_none() && !st.conversation_blocks_send(Some("d")));
        assert!(st.toast_queue.last().unwrap().message.contains("#c"));

        // A refusal shows the Hub's words, keeps the state and can be tried again.
        assert!(st.begin_pause_change("c", false).is_some());
        assert!(st.apply_update(pause_result("hub", false, Err("HTTP 404: Conversation not found"))));
        assert!(st.pause_of("c").is_some() && !st.is_pausing("c"));
        let toast = st.toast_queue.last().unwrap();
        assert!(toast.is_err && toast.message.contains("Conversation not found"));
        assert!(st.begin_pause_change("c", false).is_some());
        assert!(st.apply_update(pause_result("hub", false, Ok(()))));
        assert!(st.pause_of("c").is_none() && st.knows_pause_state("c"));

        // Nothing survives a switch to another Hub.
        assert!(st.begin_pause_change("c", true).is_some());
        st.switch_backend("another-hub".into());
        assert!(!st.is_pausing("c") && !st.knows_pause_state("c"));
        assert!(!st.apply_update(pause_result("hub", true, Ok(()))));
        assert!(!st.knows_pause_state("c") && st.toast_queue.is_empty());
    }

    #[test]
    fn old_refresh_does_not_replace_the_new_page_binding_or_detail() {
        let mut st = PanelState::new("hub".into());
        st.select_conversation("current".into());
        st.workspace_target = Some(WorkspaceTarget::Conversation { conversation_id: "current".into() });
        st.apply_update(snapshot_from("hub", "current"));
        st.conversation_offset = PAGE_SIZE;
        st.bound_agent_for_conversations = Some("new-agent".into());
        let row = make_conv_entry("current", "new-agent", Some("oab-panel"), 9, false);
        st.conversations.push(row.clone());
        st.agent_conversations.push(row);
        let mut late = snapshot_from("hub", "old");
        if let UiUpdate::Snapshot { request, agent_conversations, .. } = &mut late {
            request.bound_agent_id = Some("old-agent".into());
            *agent_conversations = Some(Ok(vec![]));
        }
        st.apply_update(late);
        assert_eq!(st.conversations.len(), 1);
        assert_eq!(st.agent_conversations.len(), 1);
        assert_eq!(st.selected_conv_detail.as_ref().unwrap().conversation_id, "current");
    }

    #[test]
    fn snapshot_without_detail_clears_the_open_conversation() {
        let mut st = PanelState::new("http://127.0.0.1:4997".into());
        st.selected_conv_id = Some("c1".into());
        st.workspace_target = Some(WorkspaceTarget::Conversation {
            conversation_id: "c1".into(),
        });
        st.apply_update(snapshot_from("http://127.0.0.1:4997", "c1"));
        assert!(st.selected_conv_detail.is_some());
        let UiUpdate::Snapshot {
            backend,
            request,
            status,
            harnesses,
            sessions,
            conversations,
            ..
        } = snapshot_from("http://127.0.0.1:4997", "c1")
        else {
            unreachable!()
        };
        st.apply_update(UiUpdate::Snapshot {
            backend,
            request,
            status,
            harnesses,
            sessions,
            conversations,
            agent_conversations: None,
            detail: None,
        });
        assert!(st.selected_conv_detail.is_none());
    }

    #[test]
    fn r3_05_selecting_conversation_invalidates_previous_detail_and_drops_late_responses() {
        let mut st = PanelState::new("http://127.0.0.1:4997".into());
        st.workspace_target = Some(WorkspaceTarget::Conversation {
            conversation_id: "conv-a".into(),
        });
        st.select_conversation("conv-a".into());
        st.apply_update(UiUpdate::ConversationDetail {
            backend: "http://127.0.0.1:4997".into(),
            detail: ChannelConversationSnapshot {
                conversation_id: "conv-a".into(),
                messages: vec![],
                acknowledgements: vec![],
                control: None,
            },
        });
        assert_eq!(
            st.selected_conv_detail.as_ref().unwrap().conversation_id,
            "conv-a"
        );

        st.selected_reply_to = Some("msg-a-1".into());
        st.select_conversation("conv-b".into());
        assert_eq!(st.selected_conv_id.as_deref(), Some("conv-b"));
        assert!(st.selected_conv_detail.is_none());
        assert!(st.selected_reply_to.is_none());
        assert!(st.inspected_msg_status.is_none());

        // Late detail or snapshot for conv-a on the SAME backend is ignored
        st.apply_update(UiUpdate::ConversationDetail {
            backend: "http://127.0.0.1:4997".into(),
            detail: ChannelConversationSnapshot {
                conversation_id: "conv-a".into(),
                messages: vec![],
                acknowledgements: vec![],
                control: None,
            },
        });
        assert!(st.selected_conv_detail.is_none());
        st.apply_update(snapshot_from("http://127.0.0.1:4997", "conv-a"));
        assert!(st.selected_conv_detail.is_none());

        // Matching detail for conv-b is accepted
        st.apply_update(UiUpdate::ConversationDetail {
            backend: "http://127.0.0.1:4997".into(),
            detail: ChannelConversationSnapshot {
                conversation_id: "conv-b".into(),
                messages: vec![],
                acknowledgements: vec![],
                control: None,
            },
        });
        assert_eq!(
            st.selected_conv_detail.as_ref().unwrap().conversation_id,
            "conv-b"
        );
    }

    #[test]
    fn session_filter_and_parity_tooltip_work() {
        let list = vec![
            sample_session("1111aaaa", "claude", BridgeState::Online, 1001),
            sample_session("2222bbbb", "codex", BridgeState::DroppedRecoverable, 2002),
        ];
        assert_eq!(filter_sessions(&list, "", "all", true).len(), 2);
        assert_eq!(filter_sessions(&list, "", "all", false).len(), 1);
        assert_eq!(filter_sessions(&list, "#2222", "codex", true).len(), 1);
        assert_eq!(filter_sessions(&list, "1001", "all", true).len(), 1);

        let tip = parity_tooltip("POST /api/v1/heal", "heal_session(all=true)");
        assert!(tip.contains("POST /api/v1/heal"));
        assert!(tip.contains("heal_session"));
    }

    #[test]
    fn selecting_session_binds_1to1_conversation_without_cross_agent_hijack() {
        let mut st = PanelState::new("http://127.0.0.1:4999".into());
        let agent_a = "client-claude-1111aaaa";
        let agent_b = "client-codex-2222bbbb";

        // Only an internal AgentA <-> AgentB thread exists initially — must NOT be hijacked!
        st.conversations = vec![make_conv_entry(
            "conv-agent-internal",
            agent_a,
            Some(agent_b),
            100,
            false,
        )];
        let actions = st.select_session_node(Some(agent_a.into()), "1111aaaa".into(), None);
        assert!(
            st.selected_conv_id.is_none(),
            "must enter clean 1:1 draft instead of hijacking AgentA <-> AgentB thread"
        );
        assert!(actions
            .iter()
            .any(|a| matches!(a, UiAction::BindAgentConversations { .. })));

        // Draft survives SendFailed!
        let dkey = st.draft_key(st.workspace_target.as_ref().unwrap());
        st.drafts
            .insert(dkey.clone(), "multi-line\nimportant prompt".into());
        st.sending_in_flight = true;
        st.apply_update(UiUpdate::SendFailed {
            backend: "http://127.0.0.1:4999".into(),
            error: "target temporarily busy".into(),
        });
        assert!(!st.sending_in_flight);
        assert_eq!(
            st.drafts.get(&dkey).map(String::as_str),
            Some("multi-line\nimportant prompt")
        );

        // SendRecorded clears draft and locks the returned 1:1 conversationId!
        st.sending_in_flight = true;
        let need_refresh = st.apply_update(UiUpdate::SendRecorded {
            confirmation: None,
            submitted_text: "multi-line\nimportant prompt".into(),
            submitted_reply: None,
            submitted_from: None,
            failed: false,
            backend: "http://127.0.0.1:4999".into(),
            conversation_id: Some("conv-panel-1to1".into()),
            broadcast_summary: None,
            draft_key: dkey.clone(),
            message: "已发送".into(),
        });
        assert!(need_refresh);
        assert!(!st.sending_in_flight);
        assert!(!st.drafts.contains_key(&dkey));
        assert_eq!(st.selected_conv_id.as_deref(), Some("conv-panel-1to1"));

        // Re-selecting AgentA when a real 1:1 thread exists binds `conv-panel-1to1`, not `conv-agent-internal`
        st.conversations
            .push(make_conv_entry("conv-panel-1to1", "oab-panel", Some(agent_a), 200, false));
        st.select_session_node(Some(agent_a.into()), "1111aaaa".into(), None);
        assert_eq!(st.selected_conv_id.as_deref(), Some("conv-panel-1to1"));
    }

    #[test]
    fn destructive_actions_stage_modal_before_dispatch() {
        let mut st = PanelState::new("http://127.0.0.1:4999".into());
        assert_eq!(st.active_modal, ActiveModal::None);

        st.request_clear_all_conversations();
        assert_eq!(st.active_modal, ActiveModal::ConfirmClearAllConversations);
        st.cancel_modal();
        assert_eq!(st.active_modal, ActiveModal::None);
        assert!(st.confirm_modal().is_none());

        st.request_clear_all_conversations();
        assert!(matches!(
            st.confirm_modal(),
            Some(UiAction::ClearAllConversations { .. })
        ));
        assert_eq!(st.active_modal, ActiveModal::None);

        st.request_remove_session("client-claude-1111".into(), "Claude · main".into());
        assert!(matches!(
            st.confirm_modal(),
            Some(UiAction::RemoveSession { target, .. }) if target == "client-claude-1111"
        ));

        st.request_run_gc();
        assert!(matches!(st.confirm_modal(), Some(UiAction::RunGc { .. })));
    }

    #[test]
    fn device_tree_groups_local_first_then_peers() {
        let mut s_mac = sample_session("mac1", "claude", BridgeState::Online, 200);
        s_mac.peer_id = Some("zetamacbook-pro".into());
        s_mac.peer_display_name = Some("Zeta的MacBook Pro".into());
        s_mac.project_name = "zeta-mac".into();

        let mut s_alpha_peer = sample_session("box1", "codex", BridgeState::Online, 300);
        s_alpha_peer.peer_id = Some("alpha-devbox".into());
        s_alpha_peer.peer_display_name = Some("Alpha DevBox".into());
        s_alpha_peer.project_name = "core".into();

        let mut s_local_b = sample_session("loc2", "codex", BridgeState::DroppedRecoverable, 102);
        s_local_b.project_name = "proj-b".into();
        let mut s_local_a = sample_session("loc1", "antigravity", BridgeState::Online, 101);
        s_local_a.project_name = "proj-a".into();

        let all = vec![s_mac, s_local_b, s_alpha_peer, s_local_a];
        let groups = group_sessions_by_device("DESKTOP-WIN", &all);

        assert_eq!(groups.len(), 3);
        assert!(groups[0].is_local);
        assert_eq!(groups[0].display_name, "本机 (DESKTOP-WIN)");
        assert_eq!(groups[0].projects.len(), 2);
        assert_eq!(groups[0].projects[0].project_name, "proj-a");
        assert_eq!(groups[0].projects[1].project_name, "proj-b");

        // Peers sorted ascending by display_name
        assert_eq!(groups[1].peer_id.as_deref(), Some("alpha-devbox"));
        assert_eq!(groups[2].peer_id.as_deref(), Some("zetamacbook-pro"));
    }

    #[test]
    fn post_heal_session_upgrade_and_inflight_send_isolation() {
        let mut st = PanelState::new("http://127.0.0.1:4999".into());

        // 1. DroppedRecoverable session initially has `agent_id: None`, `native_session_id: Some("sid-drop")`
        let mut dropped = sample_session("drop1111", "claude", BridgeState::DroppedRecoverable, 500);
        dropped.agent_id = None;
        dropped.native_session_id = Some("sid-drop".into());
        dropped.healable = true;
        st.sessions = vec![dropped.clone()];

        st.select_session_node(Some("sid-drop".into()), "drop1111".into(), None);
        let old_dkey = st.draft_key(st.workspace_target.as_ref().unwrap());
        st.drafts.insert(old_dkey, "draft while dropped".into());

        // 2. After healing, Snapshot arrives with `agent_id: Some("client-claude-healed99")`, `short_id: "healed99"`
        let mut healed = dropped;
        healed.bridge_state = BridgeState::SurrogateOnline;
        healed.agent_id = Some("client-claude-healed99".into());
        healed.short_id = "healed99".into();

        let UiUpdate::Snapshot { status, .. } = snapshot_from("http://127.0.0.1:4999", "unused") else {
            unreachable!()
        };
        st.apply_update(UiUpdate::Snapshot {
            backend: "http://127.0.0.1:4999".into(),
            request: RefreshRequest::initial("global"),
            status,
            harnesses: vec![],
            sessions: vec![
                healed,
                sample_session("other222", "codex", BridgeState::Online, 600),
            ],
            conversations: vec![],
            agent_conversations: None,
            detail: None,
        });

        let resolved = st.resolve_selected_session().expect("must still resolve healed session");
        assert_eq!(resolved.bridge_state, BridgeState::SurrogateOnline);
        assert_eq!(
            st.workspace_target,
            Some(WorkspaceTarget::Session {
                exact_id: Some("client-claude-healed99".into()),
                short_id: "healed99".into(),
                peer_id: None,
            })
        );
        let new_dkey = st.draft_key(st.workspace_target.as_ref().unwrap());
        assert_eq!(
            st.drafts.get(&new_dkey).map(String::as_str),
            Some("draft while dropped"),
            "unsent draft must migrate cleanly across post-heal ID upgrade"
        );

        // 3. User switches to `other222` while a send to `client-claude-healed99` is in flight:
        //    `SendRecorded` for `new_dkey` must NOT overwrite `other222`'s `selected_conv_id`!
        st.select_session_node(Some("client-codex-other222".into()), "other222".into(), None);
        assert!(st.selected_conv_id.is_none());
        st.apply_update(UiUpdate::SendRecorded {
            confirmation: None,
            submitted_text: "draft while dropped".into(),
            submitted_reply: None,
            submitted_from: None,
            failed: false,
            backend: "http://127.0.0.1:4999".into(),
            conversation_id: Some("conv-healed-1to1".into()),
            broadcast_summary: None,
            draft_key: new_dkey.clone(),
            message: "已发送".into(),
        });
        assert!(!st.drafts.contains_key(&new_dkey));
        assert!(
            st.selected_conv_id.is_none(),
            "SendRecorded from Session A must not hijack Session B's selected_conv_id"
        );

        // 4. Archiving an open conversation remains known as archived even when omitted from active page
        st.select_conversation("conv-arch-test".into());
        st.apply_update(UiUpdate::ConversationArchiveChanged {
            backend: "http://127.0.0.1:4999".into(),
            conv_id: Some("conv-arch-test".into()),
            archived: true,
        });
        assert_eq!(st.selected_conversation_is_archived(), Some(true));
    }

    #[test]
    fn ready_hash_and_capabilities_follow_the_fresh_snapshot_only() {
        let mut st = PanelState::new("hub".into());
        let mut first = snapshot_from("hub", "c");
        if let UiUpdate::Snapshot { status, .. } = &mut first {
            status.capabilities.push("heal".into());
            status.hub_sha256 = Some("a".repeat(64));
        }
        assert!(!st.supports("gc") && !st.supports("heal"));
        st.observe_ws(true);
        st.apply_update(first);
        assert!(st.supports("heal") && !st.supports("gc"));
        assert_eq!(st.title_status(), "aaaaaaaa");
        st.apply_update(UiUpdate::maintenance("hub", Duration::ZERO));
        assert_eq!(st.title_status(), "maintenance");
        assert!(!st.supports("heal") && st.live_hub_id().is_none());
        assert_eq!(st.maintenance_delay(false), Some(Duration::ZERO));
        assert_eq!(st.maintenance_delay(false), None);
        assert_eq!(st.maintenance_delay(true), Some(Duration::ZERO)); // replaced stale read
        st.apply_update(UiUpdate::ConnectionError { backend: "hub".into(), error: "reset".into() });
        assert!(st.connection_error.is_none() && st.toast_queue.is_empty());
        st.observe_ws(false);
        st.observe_ws(true);
        assert_eq!(st.title_status(), "maintenance");
        let mut second = snapshot_from("hub", "c");
        if let UiUpdate::Snapshot { request, status, .. } = &mut second {
            request.ws_epoch = st.ws_epoch; // the reconnect read was issued after the gap
            status.capabilities.push("gc".into());
            status.hub_sha256 = Some("b".repeat(64));
        }
        st.apply_update(second);
        assert!(st.supports("gc") && !st.supports("heal"));
        assert_eq!(st.title_status(), "bbbbbbbb");
        st.observe_ws(false);
        st.observe_ws(true);
        assert_eq!(st.title_status(), "reconnecting");
        assert!(!st.supports("gc"));
        let mut legacy = snapshot_from("hub", "c");
        if let UiUpdate::Snapshot { request, .. } = &mut legacy { request.ws_epoch = st.ws_epoch; }
        st.apply_update(legacy); // fresh legacy Hub advertises neither
        assert!(!st.supports("gc") && !st.supports("heal"));
        assert_eq!(st.title_status(), "connected");
    }
}
