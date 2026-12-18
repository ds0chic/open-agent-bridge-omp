use oab_protocol::compat::{
    decisive_ack, is_resendable_failure, is_unknown_failure, ChannelAck,
    ChannelConversationSnapshot, ChannelDeliveryState, ChannelMessage,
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

pub fn panel_reply_target<'a>(
    message: &'a ChannelMessage,
    receipt: &AckStepperModel,
) -> Option<&'a str> {
    let addressed_to_panel = message
        .to_agent_id
        .as_deref()
        .is_none_or(|to| to == "oab-panel");
    (message.from_agent_id != "oab-panel"
        && addressed_to_panel
        && message.expects_response != Some(false)
        && message
            .expires_at
            .is_none_or(|until| until >= chrono::Utc::now().timestamp_millis())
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
                let mut stepper =
                    build_ack_stepper_model(acks, msg.attempt_count, msg.expects_response);
                if msg
                    .expires_at
                    .is_some_and(|until| until < chrono::Utc::now().timestamp_millis())
                {
                    stepper.is_resendable = false;
                }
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
    Unknown,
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

    let mut dispatched = false;
    let mut accepted = false;
    let mut inserted = false;
    let mut displayed = false;
    let effective = decisive_ack(
        acks.into_iter().inspect(|ack| {
            let current = ack.attempt_count.unwrap_or(1) == cur_attempt;
            match ack.state {
                ChannelDeliveryState::DeliveredToBridge if current => dispatched = true,
                ChannelDeliveryState::Accepted => accepted = true,
                ChannelDeliveryState::NativeInserted => inserted = true,
                ChannelDeliveryState::DisplayedToClient => displayed = true,
                _ => {}
            }
        }),
        cur_attempt,
    );

    let answered = effective.is_some_and(|a| a.state == ChannelDeliveryState::Answered);
    let uncertain = effective.is_some_and(is_unknown_failure);
    let failed = effective.is_some_and(|a| a.state == ChannelDeliveryState::Failed);
    let mut labels = vec!["排队", "已转交"];
    let mut reached = usize::from(dispatched);
    // Never infer insertion from acceptance, or display from insertion. Keep
    // older receipts compact when the receiver has no acceptance stage.
    if accepted {
        labels.push("已接收");
        reached = labels.len() - 1;
    }
    if inserted {
        labels.push("已进入会话");
        reached = labels.len() - 1;
    }
    if displayed || (!inserted && !answered) {
        labels.push("已送达");
        if displayed {
            reached = labels.len() - 1;
        }
    }
    if answered || expects_response != Some(false) {
        labels.push("已回复");
        if answered {
            reached = labels.len() - 1;
        }
    }
    let last = labels.len() - 1;
    let steps = labels
        .into_iter()
        .enumerate()
        .map(|(index, label)| {
            if failed && index == (reached + 1).min(last) {
                if uncertain {
                    return ("结果未知", AckStepStatus::Unknown);
                }
                return ("投递失败", AckStepStatus::Failed);
            }
            let status = if index < reached || index == reached && (failed || reached == last) {
                AckStepStatus::Reached
            } else if index == reached {
                AckStepStatus::Current
            } else {
                AckStepStatus::Pending
            };
            (label, status)
        })
        .collect();
    let failure_detail = if uncertain {
        let warning = "投递结果未知，请先查询消息状态，不要重发。";
        Some(
            match effective
                .and_then(|a| a.detail.as_deref())
                .filter(|d| !d.is_empty())
            {
                Some(reason) => format!("{warning} {reason}"),
                None => warning.to_owned(),
            },
        )
    } else if failed {
        effective.and_then(|a| a.detail.clone())
    } else {
        None
    };
    AckStepperModel {
        steps,
        attempt_count: cur_attempt,
        failure_detail,
        is_resendable: effective.is_some_and(is_resendable_failure),
        answered,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{RefusalProof, PRE_NATIVE_FAILURE};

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
                 "detail":format!("{PRE_NATIVE_FAILURE} offline"), "refusal":{"not_queued":2}}
            ]
        }))
        .unwrap();
        let timeline = Timeline::from(snapshot);
        assert_eq!(timeline.participants, ["b", "a"]);
        assert!(timeline.includes_panel);
        let first = &timeline.messages[0].1;
        assert!(first.answered && !first.is_resendable);
        assert!(!first.steps.iter().any(|(label, _)| *label == "已送达"));
        let second = &timeline.messages[1].1;
        assert!(!second.answered && second.failure_detail.is_none());
        assert_eq!(second.steps[1].1, AckStepStatus::Current);
    }

    #[test]
    fn late_refusals_and_unknowns_cannot_erase_a_positive_receipt() {
        let unknown = ChannelAck {
            conversation_id: "c".into(),
            message_id: "m".into(),
            refusal: None,
            actor_id: "target".into(),
            actor_type: "client".into(),
            state: ChannelDeliveryState::Failed,
            timestamp: 1,
            attempt_count: Some(1),
            detail: Some("delivery_failed_pre_native: arbitrary callback message".into()),
        };
        let confirmed = ChannelAck {
            state: ChannelDeliveryState::DisplayedToClient,
            detail: None,
            ..unknown.clone()
        };
        for attempt in [1, 2] {
            let refused = ChannelAck {
                timestamp: 2,
                attempt_count: Some(attempt),
                refusal: Some(RefusalProof::NotQueued(attempt)),
                detail: Some(format!("{PRE_NATIVE_FAILURE} offline")),
                ..unknown.clone()
            };
            let model = build_ack_stepper_model([&unknown, &refused], Some(attempt), Some(false));
            assert!(!model.is_resendable);
            assert!(model.failure_detail.as_deref().unwrap().contains("未知"));
            assert!(!model
                .steps
                .iter()
                .any(|(_, status)| *status == AckStepStatus::Failed));
            for ordered in [
                [&confirmed, &unknown, &refused],
                [&unknown, &refused, &confirmed],
            ] {
                let model = build_ack_stepper_model(ordered, Some(attempt), Some(false));
                assert!(!model.is_resendable && model.failure_detail.is_none());
                assert_eq!(model.steps[2].1, AckStepStatus::Reached);
            }
        }
    }

    #[test]
    fn accepted_is_not_insertion_and_unknown_keeps_the_original_reason() {
        let mut a: ChannelAck = serde_json::from_value(serde_json::json!({
            "conversationId":"c","messageId":"m","actorId":"client","actorType":"client",
            "state":"accepted","timestamp":3
        }))
        .unwrap();
        let pending = build_ack_stepper_model([&a], Some(1), Some(false));
        assert!(pending.steps.contains(&("已接收", AckStepStatus::Current)));
        assert!(pending.steps.contains(&("已送达", AckStepStatus::Pending)));
        assert!(!pending.answered && !pending.is_resendable);
        let accepted = a.clone();
        a.state = ChannelDeliveryState::Failed;
        a.detail = Some("delivery_unknown: branch changed (A → B)".into());
        let unknown = build_ack_stepper_model([&a, &accepted], Some(1), Some(true));
        assert!(unknown
            .steps
            .contains(&("结果未知", AckStepStatus::Unknown)));
        assert!(unknown
            .failure_detail
            .as_deref()
            .unwrap()
            .contains("branch changed (A → B)"));
        assert!(!unknown.is_resendable && !unknown.answered);
        a.state = ChannelDeliveryState::NativeInserted;
        a.detail = None;
        let witnessed = build_ack_stepper_model([&a, &accepted], Some(1), Some(false));
        assert!(witnessed
            .steps
            .contains(&("已进入会话", AckStepStatus::Reached)));
        assert!(!witnessed.steps.iter().any(|s| s.0 == "已送达"));
        assert!(!witnessed.answered);
    }

    #[test]
    fn logical_native_receipt_does_not_claim_display_or_answer() {
        let inserted = ChannelAck {
            conversation_id: "c".into(),
            message_id: "m".into(),
            state: ChannelDeliveryState::NativeInserted,
            actor_id: "target".into(),
            actor_type: "client".into(),
            timestamp: 2,
            attempt_count: Some(1),
            detail: None,
            refusal: None,
        };
        let pending_reply = build_ack_stepper_model([&inserted], Some(1), Some(true));
        assert_eq!(
            pending_reply.steps[2],
            ("已进入会话", AckStepStatus::Current)
        );
        assert_eq!(pending_reply.steps[3], ("已回复", AckStepStatus::Pending));
        assert!(!pending_reply.answered && !pending_reply.is_resendable);
    }

    #[test]
    fn ack_stepper_filters_by_current_attempt_and_respects_expects_response() {
        let acks = vec![
            // Attempt 1 failed pre-native
            ChannelAck {
                refusal: None,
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
                refusal: Some(RefusalProof::NotQueued(1)),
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
                refusal: None,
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
                refusal: None,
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
