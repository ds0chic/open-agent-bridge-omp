pub const PAGE_SIZE: u32 = 50;
use oab_protocol::api::{
    BridgeState, ConnectorSetupRequest, DiscoveredSession, HarnessDescriptor, MetadataUpdateRequest,
    ReplyRequest, SendRequest, ServerStatusResponse,
};
use oab_protocol::compat::{
    ChannelConversationListEntry, ChannelConversationSnapshot, MessageStatusView,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveTab {
    Sessions,
    Conversations,
    Connectors,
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
    Send(SendRequest),
    Reply(ReplyRequest),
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
        detail: Option<ChannelConversationSnapshot>,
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
    Info {
        message: String,
        trigger_refresh: bool,
    },
    Error(String),
}

pub struct PanelState {
    pub backend_url: String,
    pub backend_url_draft: String,
    pub identity: String,
    pub ws_connected: bool,
    pub active_tab: ActiveTab,

    pub status: Option<ServerStatusResponse>,
    pub harnesses: Vec<HarnessDescriptor>,
    pub sessions: Vec<DiscoveredSession>,
    pub conversations: Vec<ChannelConversationListEntry>,
    pub selected_conv_id: Option<String>,
    pub selected_conv_detail: Option<ChannelConversationSnapshot>,
    pub selected_reply_to: Option<String>,
    pub inspected_msg_status: Option<MessageStatusView>,

    // Session filters & quick send
    pub search_query: String,
    pub harness_filter: String,
    pub include_dropped: bool,
    pub send_target: String,
    pub send_message: String,
    pub broadcast_mode: bool,

    // Inline metadata editor
    pub editing_target: Option<String>,
    pub edit_name: String,
    pub edit_remarks: String,

    // Conversation filters & inline reply
    pub conversation_offset: u32,
    pub pending_only: bool,
    pub include_suppressed: bool,
    pub reply_draft: String,

    // Harness setup form
    pub setup_project_path: String,
    pub setup_desktop: bool,

    pub banner_text: String,
    pub banner_is_err: bool,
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
            active_tab: ActiveTab::Sessions,
            status: None,
            harnesses: Vec::new(),
            sessions: Vec::new(),
            conversations: Vec::new(),
            selected_conv_id: None,
            selected_conv_detail: None,
            selected_reply_to: None,
            inspected_msg_status: None,
            search_query: String::new(),
            harness_filter: "all".into(),
            include_dropped: true,
            send_target: String::new(),
            send_message: String::new(),
            broadcast_mode: false,
            editing_target: None,
            edit_name: String::new(),
            edit_remarks: String::new(),
            conversation_offset: 0,
            pending_only: false,
            include_suppressed: false,
            reply_draft: String::new(),
            setup_project_path: cwd,
            setup_desktop: true,
            banner_text: "正在连接后端服务...".into(),
            banner_is_err: false,
        }
    }

    /// Points the panel at another hub and forgets everything read from the old one.
    pub fn switch_backend(&mut self, url: String) {
        self.backend_url = url;
        self.status = None;
        self.harnesses.clear();
        self.sessions.clear();
        self.conversation_offset = 0;
        self.conversations.clear();
        self.selected_conv_id = None;
        self.selected_conv_detail = None;
        self.selected_reply_to = None;
        self.inspected_msg_status = None;
        self.editing_target = None;
    }

    /// Applies a worker update; returns whether the panel should refresh.
    pub fn select_conversation(&mut self, conv_id: String) {
        if self.selected_conv_id.as_deref() != Some(conv_id.as_str()) {
            self.selected_conv_detail = None;
            self.selected_reply_to = None;
        }
        self.selected_conv_id = Some(conv_id);
        self.inspected_msg_status = None;
    }

    pub fn apply_update(&mut self, upd: UiUpdate) -> bool {
        match upd {
            UiUpdate::Snapshot {
                backend,
                status,
                harnesses,
                sessions,
                conversations,
                detail,
            } => {
                if backend != self.backend_url {
                    return false;
                }
                self.status = Some(status);
                self.harnesses = harnesses;
                self.sessions = sessions;
                self.conversations = conversations;
                self.selected_conv_detail = detail.filter(|d| {
                    self.selected_conv_id
                        .as_deref()
                        .is_none_or(|sel| sel == d.conversation_id.as_str())
                });
                self.banner_is_err = false;
                self.banner_text = format!("后端已同步 ({})", self.backend_url);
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
                }
                false
            }
            UiUpdate::Info {
                message,
                trigger_refresh,
            } => {
                self.banner_is_err = false;
                self.banner_text = message;
                trigger_refresh
            }
            UiUpdate::Error(err) => {
                self.banner_is_err = true;
                self.banner_text = err;
                false
            }
        }
    }

    pub fn filtered_sessions(&self) -> Vec<&DiscoveredSession> {
        filter_sessions(
            &self.sessions,
            &self.search_query,
            &self.harness_filter,
            self.include_dropped,
        )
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
            if !include_dropped
                && !matches!(
                    s.bridge_state,
                    BridgeState::Online | BridgeState::SurrogateOnline
                )
            {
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
                || s.project_name.to_lowercase().contains(&q_low)
                || s.project_path.to_lowercase().contains(&q_low)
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

pub fn parity_tooltip(rest_endpoint: &str, mcp_tool: &str) -> String {
    format!("REST: {rest_endpoint}\nAgent MCP 等价工具: {mcp_tool}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_session(short_id: &str, harness: &str, state: BridgeState, pid: u32) -> DiscoveredSession {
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
        assert!(st.selected_conv_id.is_none());
        assert!(st.selected_conv_detail.is_none());

        // A refresh that was in flight against the old hub arrives late.
        st.apply_update(snapshot_from("http://127.0.0.1:4997", "old-conv"));
        assert!(st.status.is_none());
        assert!(st.selected_conv_detail.is_none());

        st.apply_update(snapshot_from("http://127.0.0.1:4996", "new-conv"));
        assert_eq!(
            st.selected_conv_detail.as_ref().unwrap().conversation_id,
            "new-conv"
        );
    }

    #[test]
    fn snapshot_without_detail_clears_the_open_conversation() {
        let mut st = PanelState::new("http://127.0.0.1:4997".into());
        st.apply_update(snapshot_from("http://127.0.0.1:4997", "c1"));
        let UiUpdate::Snapshot { backend, status, harnesses, sessions, conversations, .. } =
            snapshot_from("http://127.0.0.1:4997", "c1")
        else {
            unreachable!()
        };
        st.apply_update(UiUpdate::Snapshot {
            backend,
            status,
            harnesses,
            sessions,
            conversations,
            detail: None,
        });
        assert!(st.selected_conv_detail.is_none());
    }

    #[test]
    fn r3_05_selecting_conversation_invalidates_previous_detail_and_drops_late_responses() {
        let mut st = PanelState::new("http://127.0.0.1:4997".into());
        st.select_conversation("conv-a".into());
        st.apply_update(UiUpdate::ConversationDetail {
            backend: "http://127.0.0.1:4997".into(),
            detail: ChannelConversationSnapshot {
                conversation_id: "conv-a".into(),
                messages: vec![],
                acknowledgements: vec![],
            },
        });
        assert_eq!(st.selected_conv_detail.as_ref().unwrap().conversation_id, "conv-a");

        // Selecting conv-b immediately clears conv-a detail, reply target & status, even if conv-b load fails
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
        assert_eq!(st.selected_conv_detail.as_ref().unwrap().conversation_id, "conv-b");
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
}
