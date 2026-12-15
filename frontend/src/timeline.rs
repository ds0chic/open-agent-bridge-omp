use oab_protocol::compat::{
    is_resendable_failure, ChannelAck, ChannelConversationSnapshot, ChannelDeliveryState,
    ChannelMessage,
};
use std::collections::{HashMap, HashSet};

/// Immutable presentation data for one snapshot. The UI can borrow it across a
/// frame while selection changes, without copying history or rescanning all ACKs.
pub struct Timeline {
    pub conversation_id: String,
    pub messages: Vec<(ChannelMessage, AckStepperModel)>,
    pub participants: Vec<String>,
    pub includes_panel: bool,
}

impl Timeline {
    pub fn panel_reply_target(&self, message_id: &str) -> Option<&str> {
        self.messages
            .iter()
            .find(|(message, _)| message.message_id == message_id)
            .and_then(|(message, receipt)| panel_reply_target(message, receipt))
    }
}

pub fn panel_reply_target<'a>(message: &'a ChannelMessage, receipt: &AckStepperModel) -> Option<&'a str> {
    let addressed_to_panel = message.to_agent_id.as_deref().is_none_or(|to| to == "oab-panel");
    (message.from_agent_id != "oab-panel"
        && addressed_to_panel
        && message.expects_response != Some(false)
        && !receipt.answered)
        .then_some(message.from_agent_id.as_str())
}

impl From<ChannelConversationSnapshot> for Timeline {
    fn from(snapshot: ChannelConversationSnapshot) -> Self {
        let mut by_message: HashMap<&str, Vec<&ChannelAck>> = HashMap::new();
        for ack in &snapshot.acknowledgements {
            by_message.entry(&ack.message_id).or_default().push(ack);
        }
        let mut seen = HashSet::new();
        let participants = snapshot
            .messages
            .iter()
            .flat_map(|m| std::iter::once(m.from_agent_id.as_str()).chain(m.to_agent_id.as_deref()))
            .filter(|id| seen.insert(*id) && *id != "oab-panel")
            .map(str::to_owned)
            .collect();
        let includes_panel = seen.contains("oab-panel");
        let messages = snapshot
            .messages
            .into_iter()
            .map(|msg| {
                let acks = by_message
                    .remove(msg.message_id.as_str())
                    .unwrap_or_default();
                let stepper =
                    build_ack_stepper_model(acks, msg.attempt_count, msg.expects_response);
                (msg, stepper)
            })
            .collect();
        Self {
            conversation_id: snapshot.conversation_id,
            messages,
            participants,
            includes_panel,
        }
    }
}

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
    pub answered: bool,
}

fn build_ack_stepper_model<'a>(
    acks: impl IntoIterator<Item = &'a ChannelAck>,
    attempt_count: Option<u32>,
    expects_response: Option<bool>,
) -> AckStepperModel {
    let cur_attempt = attempt_count.unwrap_or(1);
    let mut delivered_any_attempt = false;
    let mut answered = false;

    let labels: &[&'static str] = if expects_response == Some(false) {
        &["排队", "到桥", "已送达"]
    } else {
        &["排队", "到桥", "已送达", "已回复"]
    };
    let max_idx = labels.len() - 1;

    let mut highest_ok: usize = 0; // A persisted message is always at least Queued (step 0)
    let mut failed_detail: Option<String> = None;
    let mut last_was_failed = false;

    for a in acks {
        answered |= a.state == ChannelDeliveryState::Answered;
        delivered_any_attempt |= answered || a.state == ChannelDeliveryState::DisplayedToClient;
        if a.attempt_count.unwrap_or(1) != cur_attempt {
            continue;
        }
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
        answered,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::PRE_NATIVE_FAILURE;

    #[test]
    fn panel_can_reply_only_to_its_own_inbound_questions() {
        let snapshot = serde_json::from_value::<ChannelConversationSnapshot>(serde_json::json!({
            "conversationId": "thread",
            "messages": [
                {"conversationId":"thread","messageId":"direct","content":"question","createdAt":1,
                 "fromAgentId":"a","toAgentId":"oab-panel"},
                {"conversationId":"thread","messageId":"internal","content":"question","createdAt":2,
                 "fromAgentId":"a","toAgentId":"b"},
                {"conversationId":"thread","messageId":"outgoing","content":"question","createdAt":3,
                 "fromAgentId":"oab-panel","toAgentId":"a"},
                {"conversationId":"thread","messageId":"broadcast","content":"question","createdAt":4,
                 "fromAgentId":"a"},
                {"conversationId":"thread","messageId":"notice","content":"notice","createdAt":5,
                 "fromAgentId":"a","toAgentId":"oab-panel","expectsResponse":false},
                {"conversationId":"thread","messageId":"answered","content":"question","createdAt":6,
                 "fromAgentId":"a","toAgentId":"oab-panel"}
            ],
            "acknowledgements": [
                {"conversationId":"thread","messageId":"answered","state":"answered",
                 "actorId":"oab-panel","actorType":"client","timestamp":7}
            ]
        }))
        .unwrap();
        let timeline = Timeline::from(snapshot);
        assert_eq!(timeline.panel_reply_target("direct"), Some("a"));
        assert_eq!(timeline.panel_reply_target("broadcast"), Some("a"));
        for id in ["internal", "outgoing", "notice", "answered", "missing"] {
            assert_eq!(timeline.panel_reply_target(id), None);
        }
    }

    #[test]
    fn timeline_keeps_participants_in_order_and_receipts_on_the_right_message() {
        let snapshot = serde_json::from_value::<ChannelConversationSnapshot>(serde_json::json!({
            "conversationId": "c",
            "messages": [
                {"conversationId":"c","messageId":"first","content":"a","createdAt":1,
                 "fromAgentId":"b","toAgentId":"oab-panel","attemptCount":2},
                {"conversationId":"c","messageId":"second","content":"b","createdAt":2,
                 "fromAgentId":"a","toAgentId":"b"}
            ],
            "acknowledgements": [
                {"conversationId":"c","messageId":"first","state":"answered",
                 "actorId":"b","actorType":"client","timestamp":2,"attemptCount":1},
                {"conversationId":"c","messageId":"second","state":"delivered_to_bridge",
                 "actorId":"a","actorType":"bridge","timestamp":3},
                {"conversationId":"c","messageId":"first","state":"failed",
                 "actorId":"b","actorType":"bridge","timestamp":4,"attemptCount":2,
                 "detail":format!("{PRE_NATIVE_FAILURE} offline")}
            ]
        }))
        .unwrap();
        let timeline = Timeline::from(snapshot);
        assert_eq!(timeline.participants, ["b", "a"]);
        assert!(timeline.includes_panel);
        let first = &timeline.messages[0].1;
        assert!(first.answered && !first.is_resendable);
        let second = &timeline.messages[1].1;
        assert!(!second.answered && second.failure_detail.is_none());
        assert_eq!(second.steps[1].1, AckStepStatus::Current);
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
        let m_att1 = build_ack_stepper_model(&acks[..2], Some(1), Some(true));
        assert_eq!(m_att1.steps.len(), 4);
        assert!(m_att1.is_resendable);
        assert!(m_att1
            .steps
            .iter()
            .any(|(_, s)| *s == AckStepStatus::Failed));

        // Viewing Attempt 2 (`attempt_count = Some(2)`) -> NOT stained red by Attempt 1's failure!
        let m_att2 = build_ack_stepper_model(&acks, Some(2), Some(true));
        assert_eq!(m_att2.steps.len(), 4);
        assert!(!m_att2.is_resendable);
        assert!(m_att2.failure_detail.is_none());
        assert!(!m_att2
            .steps
            .iter()
            .any(|(_, s)| *s == AckStepStatus::Failed));
        assert_eq!(m_att2.steps[2], ("已送达", AckStepStatus::Current));

        // Reply message (`expects_response = Some(false)`) -> 3-step terminal bar (`已送达` is Reached)
        let m_no_resp = build_ack_stepper_model(&acks, Some(2), Some(false));
        assert_eq!(m_no_resp.steps.len(), 3);
        assert_eq!(m_no_resp.steps[2], ("已送达", AckStepStatus::Reached));
    }
}
