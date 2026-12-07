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
        [
            "▶ Reply to the sender now — they are waiting on this turn.",
            "",
            &format!("  {reply_tool}"),
            "    message: \"<your answer here>\"",
            "",
            "  Or with explicit thread IDs (for multiple concurrent threads):",
            &format!("    agentId:        \"{}\"", message.from_agent_id),
            &format!("    conversationId: \"{}\"", message.conversation_id),
            &format!("    replyTo:        \"{}\"", message.message_id),
            "",
            "If this is your only pending thread, `reply(message=\"...\")` is enough.",
            "Do the work the message asks for first and put the result in `message`.",
            "Use `reply`, not `send` / `message_client_session`. Earlier turns:",
            "`channel_inbox(pendingOnly=false)`.",
        ]
        .join("\n")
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
