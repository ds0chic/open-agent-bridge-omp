use oab_protocol::api::{
    BridgeState, ConnectorSetupRequest, DiscoveredSession, HarnessDescriptor, HealReport,
    MetadataUpdateRequest, PeerBridgeState, ReplyRequest, SendRequest, ServerStatusResponse,
    TailscaleMeshStatus,
};
use oab_protocol::compat::{
    is_resendable_failure, ChannelAck, ChannelConversationListEntry, ChannelConversationSnapshot,
    ChannelDeliveryState, MessageStatusView,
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
    PendingReply,
    Recoverable,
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
    pub fn draft_key(&self) -> String {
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
}

#[derive(Debug, Clone)]
pub struct ToastEvent {
    pub is_err: bool,
    pub message: String,
}

#[derive(Debug, Clone)]
pub enum UiAction {
    SwitchBackend(String),
    RefreshAll {
        identity: String,
        offset: u32,
        pending_only: bool,
        include_suppressed: bool,
        selected_conv_id: Option<String>,
        bound_agent_id: Option<String>,
    },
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
    UpdateMetadata(MetadataUpdateRequest),
    RemoveSession {
        target: String,
        identity: String,
    },
    SendInWorkspace {
        req: SendRequest,
        revive_conv_id: Option<String>,
        draft_key: String,
    },
    ReplyInWorkspace {
        req: ReplyRequest,
        revive_conv_id: Option<String>,
        draft_key: String,
    },
    SelectConversation {
        conv_id: String,
        include_suppressed: bool,
    },
    SuppressConversation(String),
    ReviveConversation(String),
    ClearAllConversations {
        identity: String,
    },
    InspectMessageStatus {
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
pub enum UiUpdate {
    /// `backend` is the hub the data was read from; the panel drops data from a
    /// hub it has since switched away from.
    Snapshot {
        backend: String,
        status: ServerStatusResponse,
        harnesses: Vec<HarnessDescriptor>,
        sessions: Vec<DiscoveredSession>,
        conversations: Vec<ChannelConversationListEntry>,
        agent_conversations: Option<Vec<ChannelConversationListEntry>>,
        detail: Option<ChannelConversationSnapshot>,
    },
    ConversationArchiveChanged {
        backend: String,
        conv_id: Option<String>,
        archived: bool,
    },
    PeersLoaded {
        backend: String,
        mesh_status: Option<TailscaleMeshStatus>,
        remote_sessions: Vec<DiscoveredSession>,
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
        backend: String,
        conv_id: String,
        view: MessageStatusView,
    },
    SendSucceeded {
        backend: String,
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
    ConnectionError {
        backend: String,
        error: String,
    },
    Error(String),
}

pub struct PanelState {
    pub backend_url: String,
    pub backend_url_draft: String,
    pub identity: String,
    pub ws_connected: bool,
    pub primary_view: PrimaryView,

    pub status: Option<ServerStatusResponse>,
    pub harnesses: Vec<HarnessDescriptor>,
    pub sessions: Vec<DiscoveredSession>,
    pub remote_sessions: Vec<DiscoveredSession>,
    pub mesh_status: Option<TailscaleMeshStatus>,
    pub conversations: Vec<ChannelConversationListEntry>,
    pub agent_conversations: Vec<ChannelConversationListEntry>,
    pub bound_agent_for_conversations: Option<String>,

    pub workspace_target: Option<WorkspaceTarget>,
    pub forced_new_conv_id: Option<String>,
    pub selected_conv_id: Option<String>,
    pub selected_conv_detail: Option<ChannelConversationSnapshot>,
    pub selected_reply_to: Option<String>,
    pub inspected_msg_status: Option<MessageStatusView>,

    pub drafts: HashMap<String, String>,
    pub sending_in_flight: bool,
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
    pub setup_desktop: bool,

    // Non-blocking toast queue, queued follow-up actions & persistent connection state
    pub toast_queue: Vec<ToastEvent>,
    pub pending_actions: Vec<UiAction>,
    pub archived_conv_ids: HashSet<String>,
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

impl PanelState {
    pub fn new(backend_url: String) -> Self {
        let cwd = std::env::current_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| ".".into());
        Self {
            backend_url: backend_url.clone(),
            backend_url_draft: backend_url,
            identity: "global".into(),
            ws_connected: false,
            primary_view: PrimaryView::Workspace,
            status: None,
            harnesses: Vec::new(),
            sessions: Vec::new(),
            remote_sessions: Vec::new(),
            mesh_status: None,
            conversations: Vec::new(),
            agent_conversations: Vec::new(),
            bound_agent_for_conversations: None,
            workspace_target: None,
            forced_new_conv_id: None,
            selected_conv_id: None,
            selected_conv_detail: None,
            selected_reply_to: None,
            inspected_msg_status: None,
            drafts: HashMap::new(),
            sending_in_flight: false,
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
            setup_project_path: cwd,
            setup_desktop: true,
            toast_queue: Vec::new(),
            pending_actions: Vec::new(),
            archived_conv_ids: HashSet::new(),
            last_synced_tree_node_id: None,
            connection_error: None,
            local_hostname: detect_local_hostname(),
        }
    }

    pub fn push_toast(&mut self, is_err: bool, message: impl Into<String>) {
        self.toast_queue.push(ToastEvent {
            is_err,
            message: message.into(),
        });
    }

    /// Points the panel at another hub and forgets everything read from the old one.
    pub fn switch_backend(&mut self, url: String) {
        self.backend_url = url.clone();
        self.backend_url_draft = url;
        self.ws_connected = false;
        self.status = None;
        self.harnesses.clear();
        self.sessions.clear();
        self.remote_sessions.clear();
        self.mesh_status = None;
        self.conversation_offset = 0;
        self.pending_only = false;
        self.include_suppressed = false;
        self.conversations.clear();
        self.agent_conversations.clear();
        self.bound_agent_for_conversations = None;
        self.workspace_target = None;
        self.forced_new_conv_id = None;
        self.selected_conv_id = None;
        self.selected_conv_detail = None;
        self.selected_reply_to = None;
        self.inspected_msg_status = None;
        self.sending_in_flight = false;
        self.active_modal = ActiveModal::None;
        self.broadcast_history.clear();
        self.pending_actions.clear();
        self.archived_conv_ids.clear();
        self.last_synced_tree_node_id = None;
        self.connection_error = None;
        self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;
    }

    fn sync_archived_flags(&mut self) {
        for c in self.agent_conversations.iter().chain(self.conversations.iter()) {
            match c.suppressed {
                Some(true) => {
                    self.archived_conv_ids.insert(c.conversation_id.clone());
                }
                Some(false) => {
                    self.archived_conv_ids.remove(&c.conversation_id);
                }
                None => {}
            }
        }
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
        }
        pool.iter()
            .find(|s| s.peer_id == *peer_id && s.short_id == *short_id)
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
        let old_key = WorkspaceTarget::Session {
            exact_id: old_eid.clone(),
            short_id: old_short.clone(),
            peer_id: old_peer.clone(),
        }
        .draft_key();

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
            let new_key = new_target.draft_key();
            if old_key != new_key {
                if let Some(draft) = self.drafts.remove(&old_key) {
                    self.drafts.entry(new_key).or_insert(draft);
                }
            }
            self.workspace_target = Some(new_target);
            if let Some(ref eid) = new_eid {
                if old_eid.as_ref() != Some(eid) {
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

    pub fn select_conversation(&mut self, conv_id: String) {
        if self.selected_conv_id.as_deref() != Some(conv_id.as_str()) {
            self.selected_conv_detail = None;
            self.selected_reply_to = None;
            self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;
        }
        self.selected_conv_id = Some(conv_id);
        self.inspected_msg_status = None;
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
        self.inspected_msg_status = None;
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
        self.inspected_msg_status = None;
        self.visible_msg_limit = DEFAULT_VISIBLE_MESSAGES;

        let mut actions = Vec::new();
        if let Some(eid) = exact_id {
            if self.bound_agent_for_conversations.as_deref() != Some(eid.as_str()) {
                self.agent_conversations.clear();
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
        self.inspected_msg_status = None;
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
            let a_arch = self.archived_conv_ids.contains(&a.conversation_id)
                || a.suppressed.unwrap_or(false);
            let b_arch = self.archived_conv_ids.contains(&b.conversation_id)
                || b.suppressed.unwrap_or(false);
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
                if self.archived_conv_ids.contains(&copy.conversation_id) {
                    copy.suppressed = Some(true);
                }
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
            .map(|c| c.suppressed.unwrap_or(false))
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
                status,
                harnesses,
                sessions,
                conversations,
                agent_conversations,
                detail,
            } => {
                if backend != self.backend_url {
                    return false;
                }
                self.connection_error = None;
                self.status = Some(status);
                self.harnesses = harnesses;
                self.sessions = sessions;
                self.conversations = conversations;
                if let Some(ac) = agent_conversations {
                    self.agent_conversations = ac;
                }
                self.sync_archived_flags();
                self.selected_conv_detail = detail.filter(|d| {
                    self.selected_conv_id
                        .as_deref()
                        .is_none_or(|sel| sel == d.conversation_id.as_str())
                });

                self.reconcile_selected_session_target();

                // First non-empty snapshot auto-selects the first live session so new users
                // immediately land on a ready-to-chat workspace without clicking around.
                if self.workspace_target.is_none() {
                    if let Some(first_live) = self
                        .sessions
                        .iter()
                        .find(|s| is_live_bridge_state(&s.bridge_state))
                        .or_else(|| {
                            self.remote_sessions
                                .iter()
                                .find(|s| is_live_bridge_state(&s.bridge_state))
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
                match conv_id {
                    Some(cid) => {
                        if archived {
                            self.archived_conv_ids.insert(cid.clone());
                        } else {
                            self.archived_conv_ids.remove(&cid);
                        }
                        for c in self
                            .conversations
                            .iter_mut()
                            .chain(self.agent_conversations.iter_mut())
                        {
                            if c.conversation_id == cid {
                                c.suppressed = Some(archived);
                            }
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
                            .iter_mut()
                            .chain(self.agent_conversations.iter_mut())
                        {
                            c.suppressed = Some(true);
                            self.archived_conv_ids.insert(c.conversation_id.clone());
                        }
                    }
                    None => {}
                }
                false
            }
            UiUpdate::PeersLoaded {
                backend,
                mesh_status,
                remote_sessions,
                user_triggered,
            } => {
                if backend != self.backend_url {
                    return false;
                }
                let ready_cnt = mesh_status
                    .as_ref()
                    .map(|m| {
                        m.peers
                            .iter()
                            .filter(|p| !p.is_self && p.bridge_state == PeerBridgeState::BridgeReady)
                            .count()
                    })
                    .unwrap_or(0);
                self.mesh_status = mesh_status;
                self.remote_sessions = remote_sessions;
                self.reconcile_selected_session_target();

                if self.workspace_target.is_none() {
                    if let Some(first_remote) = self
                        .remote_sessions
                        .iter()
                        .find(|s| is_live_bridge_state(&s.bridge_state))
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
                            ready_cnt,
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
                    self.agent_conversations = list;
                    self.sync_archived_flags();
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
                    self.selected_conv_detail = Some(detail);
                }
                false
            }
            UiUpdate::MessageStatus {
                backend,
                conv_id,
                view,
            } => {
                if backend == self.backend_url
                    && self.selected_conv_id.as_deref() == Some(conv_id.as_str())
                {
                    self.inspected_msg_status = Some(view);
                    self.inspector_open = true;
                }
                false
            }
            UiUpdate::SendSucceeded {
                backend,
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
                self.drafts.remove(&draft_key);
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
                    .map(WorkspaceTarget::draft_key)
                    .as_deref()
                    == Some(draft_key.as_str());
                if still_on_same_target {
                    self.selected_reply_to = None;
                    self.forced_new_conv_id = None;
                    if let Some(cid) = conversation_id {
                        self.select_conversation(cid);
                    }
                }
                self.push_toast(false, message);
                true
            }
            UiUpdate::SendFailed { backend, error } => {
                if backend != self.backend_url {
                    return false;
                }
                // Keep drafts[draft_key] intact so the user never loses a multi-line prompt!
                self.sending_in_flight = false;
                self.push_toast(true, error);
                false
            }
            UiUpdate::HealCompleted { backend, report } => {
                if backend != self.backend_url {
                    return false;
                }
                if report.attempted == 0 {
                    self.push_toast(false, "当前没有待恢复的掉线会话");
                } else if report.healed > 0 && report.results.iter().all(|r| r.ok) {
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
            UiUpdate::Info {
                message,
                trigger_refresh,
            } => {
                self.push_toast(false, message);
                trigger_refresh
            }
            UiUpdate::ConnectionError { backend, error } => {
                if backend == self.backend_url {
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
                    bridge_state_rank(&a.bridge_state)
                        .cmp(&bridge_state_rank(&b.bridge_state))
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
                if p.sessions.iter().any(|s| is_live_bridge_state(&s.bridge_state)) {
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

// --- ACK Stepper Pure Model ---

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckStepStatus {
    Pending,
    Reached,
    Current,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckStepperModel {
    pub steps: Vec<(&'static str, AckStepStatus)>,
    pub attempt_count: u32,
    pub failure_detail: Option<String>,
    pub is_resendable: bool,
}

pub fn build_ack_stepper_model(
    all_acks: &[ChannelAck],
    message_id: &str,
    attempt_count: Option<u32>,
    expects_response: Option<bool>,
) -> AckStepperModel {
    let cur_attempt = attempt_count.unwrap_or(1);
    let msg_acks: Vec<&ChannelAck> = all_acks
        .iter()
        .filter(|a| a.message_id == message_id)
        .collect();
    let delivered_any_attempt = msg_acks.iter().any(|a| {
        matches!(
            a.state,
            ChannelDeliveryState::DisplayedToClient | ChannelDeliveryState::Answered
        )
    });
    let cur_acks: Vec<&ChannelAck> = msg_acks
        .into_iter()
        .filter(|a| a.attempt_count.unwrap_or(1) == cur_attempt)
        .collect();

    let labels: &[&'static str] = if expects_response == Some(false) {
        &["排队", "到桥", "已送达"]
    } else {
        &["排队", "到桥", "已送达", "已回复"]
    };
    let max_idx = labels.len() - 1;

    let mut highest_ok: usize = 0; // A persisted message is always at least Queued (step 0)
    let mut failed_detail: Option<String> = None;
    let mut last_was_failed = false;

    for a in &cur_acks {
        match a.state {
            ChannelDeliveryState::Queued => {
                last_was_failed = false;
            }
            ChannelDeliveryState::DeliveredToBridge => {
                highest_ok = highest_ok.max(1);
                last_was_failed = false;
            }
            ChannelDeliveryState::DisplayedToClient => {
                highest_ok = highest_ok.max(2);
                last_was_failed = false;
            }
            ChannelDeliveryState::Answered => {
                highest_ok = highest_ok.max(max_idx);
                last_was_failed = false;
            }
            ChannelDeliveryState::Failed => {
                last_was_failed = true;
                failed_detail = Some(a.detail.clone().unwrap_or_default());
            }
        }
    }

    let mut steps = Vec::with_capacity(labels.len());
    if last_was_failed {
        let fail_idx = (highest_ok + 1).min(max_idx);
        for (idx, &lbl) in labels.iter().enumerate() {
            let st = if idx < fail_idx {
                AckStepStatus::Reached
            } else if idx == fail_idx {
                AckStepStatus::Failed
            } else {
                AckStepStatus::Pending
            };
            steps.push((lbl, st));
        }
    } else {
        for (idx, &lbl) in labels.iter().enumerate() {
            let st = if idx < highest_ok || highest_ok == max_idx && idx == max_idx {
                AckStepStatus::Reached
            } else if idx == highest_ok {
                AckStepStatus::Current
            } else {
                AckStepStatus::Pending
            };
            steps.push((lbl, st));
        }
    }

    let is_resendable = last_was_failed
        && !delivered_any_attempt
        && is_resendable_failure(failed_detail.as_deref());

    AckStepperModel {
        steps,
        attempt_count: cur_attempt,
        failure_detail: if last_was_failed { failed_detail } else { None },
        is_resendable,
    }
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
        .filter(|s| match chip {
            SessionQuickFilter::All => true,
            SessionQuickFilter::LiveOnly => is_live_bridge_state(&s.bridge_state),
            SessionQuickFilter::PendingReply => session_exact_id(s)
                .is_some_and(|eid| pending_agents.contains(&eid)),
            SessionQuickFilter::Recoverable => {
                s.peer_id.is_none()
                    && (s.healable
                        || matches!(
                            s.bridge_state,
                            BridgeState::DroppedRecoverable | BridgeState::NeedsAttach
                        ))
            }
        })
        .collect()
}

pub fn parity_tooltip(rest_endpoint: &str, mcp_tool: &str) -> String {
    format!("REST: {rest_endpoint}\nAgent MCP 等价工具: {mcp_tool}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{ChannelMessage, ChannelMessageKind, PRE_NATIVE_FAILURE};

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
            status,
            harnesses: vec![],
            sessions: vec![sample_session("1111aaaa", "claude", BridgeState::Online, 1)],
            conversations: vec![],
            agent_conversations: None,
            detail: Some(ChannelConversationSnapshot {
                conversation_id: conv.into(),
                messages: vec![],
                acknowledgements: vec![],
            }),
        }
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
        let dkey = st.workspace_target.as_ref().unwrap().draft_key();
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

        // SendSucceeded clears draft and locks the returned 1:1 conversationId!
        st.sending_in_flight = true;
        let need_refresh = st.apply_update(UiUpdate::SendSucceeded {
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
    fn ack_stepper_filters_by_current_attempt_and_respects_expects_response() {
        let acks = vec![
            // Attempt 1 failed pre-native
            ChannelAck {
                conversation_id: "c1".into(),
                message_id: "m1".into(),
                state: ChannelDeliveryState::DeliveredToBridge,
                actor_id: "hub".into(),
                actor_type: "hub".into(),
                timestamp: 10,
                detail: None,
                attempt_count: Some(1),
            },
            ChannelAck {
                conversation_id: "c1".into(),
                message_id: "m1".into(),
                state: ChannelDeliveryState::Failed,
                actor_id: "hub".into(),
                actor_type: "hub".into(),
                timestamp: 11,
                detail: Some(format!("{PRE_NATIVE_FAILURE} pipe timeout")),
                attempt_count: Some(1),
            },
            // Attempt 2 succeeded (`DisplayedToClient`)
            ChannelAck {
                conversation_id: "c1".into(),
                message_id: "m1".into(),
                state: ChannelDeliveryState::DeliveredToBridge,
                actor_id: "hub".into(),
                actor_type: "hub".into(),
                timestamp: 20,
                detail: None,
                attempt_count: Some(2),
            },
            ChannelAck {
                conversation_id: "c1".into(),
                message_id: "m1".into(),
                state: ChannelDeliveryState::DisplayedToClient,
                actor_id: "client".into(),
                actor_type: "client".into(),
                timestamp: 21,
                detail: None,
                attempt_count: Some(2),
            },
        ];

        // Viewing Attempt 1 while `attempt_count = Some(1)` -> failed & resendable
        let m_att1 = build_ack_stepper_model(&acks[..2], "m1", Some(1), Some(true));
        assert_eq!(m_att1.steps.len(), 4);
        assert!(m_att1.is_resendable);
        assert!(m_att1.steps.iter().any(|(_, s)| *s == AckStepStatus::Failed));

        // Viewing Attempt 2 (`attempt_count = Some(2)`) -> NOT stained red by Attempt 1's failure!
        let m_att2 = build_ack_stepper_model(&acks, "m1", Some(2), Some(true));
        assert_eq!(m_att2.steps.len(), 4);
        assert!(!m_att2.is_resendable);
        assert!(m_att2.failure_detail.is_none());
        assert!(!m_att2.steps.iter().any(|(_, s)| *s == AckStepStatus::Failed));
        assert_eq!(m_att2.steps[2], ("已送达", AckStepStatus::Current));

        // Reply message (`expects_response = Some(false)`) -> 3-step terminal bar (`已送达` is Reached)
        let m_no_resp = build_ack_stepper_model(&acks, "m1", Some(2), Some(false));
        assert_eq!(m_no_resp.steps.len(), 3);
        assert_eq!(m_no_resp.steps[2], ("已送达", AckStepStatus::Reached));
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
        let old_dkey = st.workspace_target.as_ref().unwrap().draft_key();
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
        let new_dkey = st.workspace_target.as_ref().unwrap().draft_key();
        assert_eq!(
            st.drafts.get(&new_dkey).map(String::as_str),
            Some("draft while dropped"),
            "unsent draft must migrate cleanly across post-heal ID upgrade"
        );

        // 3. User switches to `other222` while a send to `client-claude-healed99` is in flight:
        //    `SendSucceeded` for `new_dkey` must NOT overwrite `other222`'s `selected_conv_id`!
        st.select_session_node(Some("client-codex-other222".into()), "other222".into(), None);
        assert!(st.selected_conv_id.is_none());
        st.apply_update(UiUpdate::SendSucceeded {
            backend: "http://127.0.0.1:4999".into(),
            conversation_id: Some("conv-healed-1to1".into()),
            broadcast_summary: None,
            draft_key: new_dkey.clone(),
            message: "已发送".into(),
        });
        assert!(!st.drafts.contains_key(&new_dkey));
        assert!(
            st.selected_conv_id.is_none(),
            "SendSucceeded from Session A must not hijack Session B's selected_conv_id"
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
}
