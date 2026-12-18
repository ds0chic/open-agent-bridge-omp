use oab_protocol::compat::{short_id_of, ChannelMessage};

pub const PROMPT_MARKER: &str = "[open-agent-bridge] Channel message";

pub fn build_injection_prompt(message: &ChannelMessage, reply_tool: &str, relayed: bool) -> String {
    let sender = message
        .from_agent_name
        .as_deref()
        .unwrap_or(&message.from_agent_id);
    let sender_short = short_id_of(&message.from_agent_id);
    let expects_reply = message.expects_response.unwrap_or(true);

    let title = if expects_reply {
        format!("{PROMPT_MARKER} — reply required")
    } else {
        format!("{PROMPT_MARKER} — informational (no reply)")
    };

    let mut header_lines = vec![title, format!("From agent: {sender} ({sender_short})")];
    if let Some(task_id) = &message.task_id {
        if !task_id.is_empty() {
            header_lines.push(format!("Task: {task_id}"));
        }
    }
    let header = header_lines.join("\n");

    let body = format!(
        "----- BEGIN MESSAGE -----\n{}\n----- END MESSAGE -----",
        message.content
    );

    let instructions = if expects_reply && relayed {
        [
            "▶ Answer the sender in your final message for this turn — the bridge",
            "  relays it to them. Do NOT call a reply tool.",
            "",
            "Do the work the message asks for first, then end the turn with the",
            "answer itself, not a plan. If you cannot help, say so briefly.",
        ]
        .join("\n")
    } else if expects_reply {
        let to = message.to_agent_id.as_deref().filter(|s| !s.is_empty());
        let mut lines = vec![
            "▶ Reply to the sender now — they are waiting on this turn.".to_string(),
        ];
        if let Some(to) = to {
            lines.push(format!("Your session (fromAgentId): {to}"));
        }
        lines.extend([
            String::new(),
            format!("  {reply_tool}"),
            "    message: \"<your answer here>\"".to_string(),
            String::new(),
            "  Or with explicit thread IDs (for multiple concurrent threads):".to_string(),
            format!("    agentId:        \"{}\"", message.from_agent_id),
            format!("    conversationId: \"{}\"", message.conversation_id),
            format!("    replyTo:        \"{}\"", message.message_id),
        ]);
        if let Some(to) = to {
            lines.push(format!("    fromAgentId:    \"{to}\""));
        }
        lines.push(String::new());
        if let Some(to) = to {
            lines.push(format!(
                "On a single-session host `reply(message=\"...\")` is enough; on a shared multi-session host always pass `fromAgentId: \"{to}\"` (your own ID, not `agentId`)."
            ));
        } else {
            lines.push("If this is your only pending thread, `reply(message=\"...\")` is enough.".to_string());
        }
        lines.extend([
            "Do the work the message asks for first and put the result in `message`.".to_string(),
            "Use `reply`, not `send` / `message_client_session`. Earlier turns:".to_string(),
            "`channel_inbox(pendingOnly=false)`.".to_string(),
        ]);
        lines.join("\n")
    } else {
        [
            "Informational — do NOT call",
            &format!("{reply_tool}; a reply to this message is dropped."),
            "Treat the content as context. For a question, open a new thread with `send`.",
        ]
        .join("\n")
    };

    format!("{header}\n\n{body}\n\n{instructions}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::ChannelMessageKind;

    #[test]
    fn injection_prompt_includes_from_agent_id_when_to_agent_id_present() {
        let msg = ChannelMessage {
            conversation_id: "conv-1".into(),
            message_id: "msg-1".into(),
            reply_to: None,
            from_agent_id: "sender-1".into(),
            from_agent_name: Some("alice".into()),
            to_agent_id: Some("recipient-99".into()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: "hello".into(),
            meta: None,
            created_at: 1,
            expires_at: None,
            attempt_count: Some(1),
            requires_ack: None,
            expects_response: Some(true),
            identity: Some("global".into()),
        };
        let prompt = build_injection_prompt(&msg, "reply", false);
        assert!(prompt.contains("Your session (fromAgentId): recipient-99"), "{prompt}");
        assert!(prompt.contains("fromAgentId:    \"recipient-99\""), "{prompt}");
        assert!(
            prompt.contains("always pass `fromAgentId: \"recipient-99\"` (your own ID, not `agentId`)"),
            "{prompt}"
        );
    }
}
