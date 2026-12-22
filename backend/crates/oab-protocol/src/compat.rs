use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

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
    #[serde(alias = "dispatched")]
    DeliveredToBridge,
    /// Accepted by the receiving adapter. Neither insertion nor display.
    Accepted,
    /// An exact message was witnessed in the target session's active branch.
    /// Not attestation of persistence, display, or provider consumption.
    NativeInserted,
    #[serde(alias = "displayed")]
    DisplayedToClient,
    Answered,
    Failed,
    Unknown,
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

/// Minted only by the Hub, never copied from arbitrary ACK text. The
/// numeric value is the exact attempt for which handoff was ruled out.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RefusalProof {
    NotQueued(u32),
    LocalOmp(u32),
    DirectAdapter(u32),
    ManagedOmp(u32),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<RefusalProof>,
}

/// Whether messages may flow in a conversation, and why not.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ConversationControlView {
    pub paused: bool,
    /// `person` or `limit`; absent when not paused or paused by an older Hub.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    pub multi_turn: bool,
    pub max_turns: u32,
    pub turn_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelConversationSnapshot {
    pub conversation_id: String,
    pub messages: Vec<ChannelMessage>,
    pub acknowledgements: Vec<ChannelAck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<ConversationControlView>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<ConversationControlView>,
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

/// Entry IDs and native session IDs are opaque Unicode, not ASCII slugs.
pub fn valid_native_id(value: &str) -> bool {
    !value.is_empty() && value.chars().count() <= 256 && !value.chars().any(char::is_control)
}

pub const PRE_NATIVE_FAILURE: &str = "delivery_failed_pre_native:";
pub const POST_ACCEPT_FAILURE: &str = "delivery_failed_after_accept:";
pub const DELIVERY_UNKNOWN: &str = "delivery_unknown:";

pub fn is_resendable_failure(ack: &ChannelAck) -> bool {
    let Some(proof) = ack.refusal else { return false };
    let attempt = match proof {
        RefusalProof::NotQueued(n) | RefusalProof::DirectAdapter(n) | RefusalProof::LocalOmp(n) | RefusalProof::ManagedOmp(n) => n,
    };
    ack.state == ChannelDeliveryState::Failed && attempt > 0 && ack.attempt_count == Some(attempt)
        && ack.detail.as_deref().and_then(|d| d.strip_prefix(PRE_NATIVE_FAILURE))
            .is_some_and(|reason| !reason.trim().is_empty())
}

pub fn is_unknown_failure(ack: &ChannelAck) -> bool {
    // The legacy pre-native prefix included arbitrary callback exceptions.
    // Free text (including an absent detail) can never authorize re-injection.
    ack.state == ChannelDeliveryState::Unknown
        || (ack.state == ChannelDeliveryState::Failed
            && !is_resendable_failure(ack)
            && !ack.detail.as_deref().is_some_and(|d| d.starts_with(POST_ACCEPT_FAILURE)))
}

/// Chronological inputs. A positive receipt wins; otherwise any uncertainty
/// blocks retry across all attempts. Only the latest current-attempt refusal
/// may authorize a retry. Missing ACKs and bridge-only receipts cannot do so.
pub fn decisive_ack<'a>(acks: impl IntoIterator<Item = &'a ChannelAck>, attempt: u32) -> Option<&'a ChannelAck> {
    acks.into_iter().filter_map(|ack| {
        let current = ack.attempt_count.unwrap_or(1) == attempt;
        let priority = match ack.state {
            ChannelDeliveryState::Answered => 8,
            ChannelDeliveryState::DisplayedToClient => 7,
            ChannelDeliveryState::NativeInserted => 6,
            ChannelDeliveryState::Unknown => 5,
            ChannelDeliveryState::Failed if is_unknown_failure(ack) => 5,
            ChannelDeliveryState::Failed if !is_resendable_failure(ack) => 4,
            ChannelDeliveryState::Accepted => 3,
            ChannelDeliveryState::Failed if current => 2,
            ChannelDeliveryState::DeliveredToBridge if current => 1,
            ChannelDeliveryState::Queued if current => 0,
            _ => return None,
        };
        Some((priority, ack))
    }).max_by_key(|(priority, _)| *priority).map(|(_, ack)| ack)
}

pub fn short_id_of(seed: &str) -> String {
    let trimmed = seed.trim();
    // Never split a UTF-8 code point in a native ID.
    let start = trimmed.char_indices().rev().nth(7).map_or(0, |(i, _)| i);
    trimmed[start..].to_owned()
}

#[cfg(test)]
mod v4_tests {
    use super::*;
    #[test]
    fn session_and_entry_ids_are_bounded_unicode() {
        assert!(valid_native_id("project:会话-123"));
        assert!(valid_native_id(&"猫".repeat(256)));
        assert!(!valid_native_id(&"猫".repeat(257)));
        assert!(!valid_native_id("abc\t"));
        assert!(!valid_native_id(""));
        assert_eq!(short_id_of("1234测试abcde"), "4测试abcde");
    }
}
