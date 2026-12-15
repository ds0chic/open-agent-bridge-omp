use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// Internal opt-in Hub coordinator and receipt handshake generation.
pub const MANAGED_HUB_FORMAT: u32 = 2;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AgentSkill {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_modes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_modes: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    #[serde(default)]
    pub streaming: bool,
    #[serde(default)]
    pub push_notifications: bool,
    #[serde(default)]
    pub state_transition_history: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AgentCard {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub url: String,
    #[serde(default = "default_card_version")]
    pub version: String,
    #[serde(default)]
    pub capabilities: AgentCapabilities,
    #[serde(default)]
    pub skills: Vec<AgentSkill>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_input_modes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_output_modes: Option<Vec<String>>,
}

fn default_card_version() -> String {
    "2.0.0".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientInfo {
    pub client_name: String,
    pub client_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionTransport {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionInfo {
    pub client: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remarks: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<SessionTransport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRegistration {
    pub agent_id: String,
    pub name: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub ws_url: String,
    #[serde(default)]
    pub port: u16,
    #[serde(default)]
    pub project_path: String,
    #[serde(default)]
    pub project_name: String,
    #[serde(default = "default_unknown")]
    pub project_type: String,
    #[serde(default)]
    pub card: AgentCard,
    #[serde(default)]
    pub registered_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_info: Option<ClientInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

fn default_unknown() -> String {
    "unknown".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistryEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<crate::api::SessionLifecycle>,
    #[serde(flatten)]
    pub registration: AgentRegistration,
    pub last_heartbeat: i64,
    pub healthy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ws_connected: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChannelMessageKind {
    #[default]
    Chat,
    TaskRequest,
    TaskResult,
    Ack,
    Error,
    Presence,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChannelDeliveryState {
    Queued,
    DeliveredToBridge,
    DisplayedToClient,
    Answered,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelMessage {
    pub conversation_id: String,
    pub message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    pub from_agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_agent_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default)]
    pub kind: ChannelMessageKind,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta: Option<HashMap<String, Value>>,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_ack: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expects_response: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelAck {
    pub conversation_id: String,
    pub message_id: String,
    pub state: ChannelDeliveryState,
    pub actor_id: String,
    pub actor_type: String,
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_count: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelConversationSnapshot {
    pub conversation_id: String,
    pub messages: Vec<ChannelMessage>,
    pub acknowledgements: Vec<ChannelAck>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelConversationListEntry {
    pub conversation_id: String,
    pub last_message: ChannelMessage,
    pub pending_reply: bool,
    pub expired: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ack_state: Option<ChannelDeliveryState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_message_ids: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suppressed: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageAckSummary {
    pub state: ChannelDeliveryState,
    pub actor_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_count: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageStatusView {
    pub conversation_id: String,
    pub message_id: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ack_state: Option<ChannelDeliveryState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ack_detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ack_at: Option<i64>,
    pub from_agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_session_id: Option<String>,
    pub attempt_count: u32,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    pub content_preview: String,
    pub delivered_earlier: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_live: Option<bool>,
    pub resendable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resend_block_reason: Option<String>,
    pub acks: Vec<MessageAckSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientSessionMetadata {
    pub client: String,
    pub identity: String,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remarks: Option<String>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistryEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub timestamp: String,
    pub data: Value,
}

pub const PRE_NATIVE_FAILURE: &str = "delivery_failed_pre_native:";
pub const POST_ACCEPT_FAILURE: &str = "delivery_failed_after_accept:";
pub const DELIVERY_UNKNOWN: &str = "delivery_unknown:";

pub fn is_resendable_failure(detail: Option<&str>) -> bool {
    detail.is_some_and(|d| d.starts_with(PRE_NATIVE_FAILURE))
}

pub fn is_unknown_failure(detail: Option<&str>) -> bool {
    detail.is_some_and(|d| d.starts_with(DELIVERY_UNKNOWN))
}

pub fn short_id_of(seed: &str) -> String {
    let trimmed = seed.trim();
    if trimmed.len() <= 8 {
        return trimmed.to_string();
    }
    trimmed[trimmed.len() - 8..].to_string()
}
