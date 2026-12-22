//! `oab conversations`: see which conversations are paused, pause and resume them.
use anyhow::{bail, ensure, Context, Result};
use clap::Subcommand;
use oab_protocol::compat::{ChannelConversationListEntry, ConversationControlView};
use reqwest::{RequestBuilder, Response, StatusCode, Url};
use serde_json::Value;

const PAGE: usize = 200;

#[derive(Subcommand)]
pub(crate) enum Conversations {
    /// List conversations with their participants and pause state, newest first
    List {
        /// Only the ones that are paused
        #[arg(long)]
        paused: bool,
        #[arg(long)]
        json: bool,
    },
    /// Stop every new message, reply, broadcast copy and resend in one conversation
    Pause { conversation_id: String },
    /// Let messages through again, with a fresh turn count
    Resume { conversation_id: String },
}

pub(crate) async fn run(command: Conversations, backend_url: &str, identity: &str) -> Result<()> {
    match command {
        Conversations::List { paused, json } => list(backend_url, identity, paused, json).await,
        Conversations::Pause { conversation_id } => set_paused(backend_url, identity, &conversation_id, true).await,
        Conversations::Resume { conversation_id } => set_paused(backend_url, identity, &conversation_id, false).await,
    }
}

fn endpoint(backend_url: &str, identity: &str, segments: &[&str]) -> Result<Url> {
    let mut url = Url::parse(&format!("{}/api/v1/conversations", backend_url.trim_end_matches('/')))?;
    url.path_segments_mut().map_err(|_| anyhow::anyhow!("Invalid Hub endpoint"))?.extend(segments);
    url.query_pairs_mut().append_pair("identity", identity);
    Ok(url)
}

async fn call(request: RequestBuilder, backend_url: &str) -> Result<Response> {
    request.send().await.with_context(|| {
        format!("Cannot reach the Hub at {backend_url}. Start it with `oab up`, or check --profile and --backend-url")
    })
}

fn state(control: Option<&ConversationControlView>) -> String {
    let Some(control) = control else { return "pause state unknown".into() };
    if !control.paused {
        return "open".into();
    }
    match control.pause_reason.as_deref() {
        Some("person") => "paused by a person".into(),
        Some("limit") => format!("paused at the turn limit ({})", control.max_turns),
        _ => "paused, reason not recorded".into(),
    }
}

async fn list(backend_url: &str, identity: &str, paused_only: bool, json: bool) -> Result<()> {
    let client = crate::http_client(backend_url)?;
    let mut entries: Vec<ChannelConversationListEntry> = Vec::new();
    for offset in (0..).step_by(PAGE) {
        // An archived conversation can be paused as well, and then needs a resume too.
        let page = client.get(endpoint(backend_url, identity, &[])?).query(&[
            ("limit", PAGE.to_string()),
            ("offset", offset.to_string()),
            ("includeSuppressed", "true".into()),
        ]);
        let page: Vec<_> = call(page, backend_url).await?.error_for_status()?.json().await?;
        let last = page.len() < PAGE;
        entries.extend(page);
        if last {
            break;
        }
    }
    let unknown = entries.iter().any(|e| e.control.is_none());
    if paused_only {
        ensure!(!unknown, "The Hub at {backend_url} is older than 2.5.0 and does not say which conversations are paused. Update it first");
        entries.retain(|e| e.control.as_ref().is_some_and(|c| c.paused));
    }
    if json {
        println!("{}", serde_json::to_string_pretty(&entries)?);
        return Ok(());
    }
    if entries.is_empty() {
        println!("No {}conversations in identity `{identity}`.", if paused_only { "paused " } else { "" });
    }
    for entry in &entries {
        let last = &entry.last_message;
        println!(
            "  {}  {} -> {}  {}{}",
            entry.conversation_id.escape_debug(),
            last.from_agent_id.escape_debug(),
            last.to_agent_id.as_deref().unwrap_or("everyone").escape_debug(),
            state(entry.control.as_ref()),
            if entry.suppressed == Some(true) { " (archived)" } else { "" }
        );
    }
    if unknown {
        println!("This Hub is older than 2.5.0 and does not say which conversations are paused.");
    }
    Ok(())
}

async fn set_paused(backend_url: &str, identity: &str, id: &str, paused: bool) -> Result<()> {
    ensure!(!matches!(id, "" | "." | ".."), "Invalid conversation ID");
    let (action, done) = if paused { ("pause", "is paused. No new message goes through until a person resumes it") } else { ("resume", "is open again") };
    let client = crate::http_client(backend_url)?;
    let response = call(client.post(endpoint(backend_url, identity, &[id, action])?), backend_url).await?;
    let status = response.status();
    if status.is_success() {
        println!("Conversation {} {done}.", id.escape_debug());
        return Ok(());
    }
    let body: Value = response.json().await.unwrap_or_default();
    match body["error"].as_str() {
        Some(_) if status == StatusCode::NOT_FOUND => bail!(
            "No conversation `{}` in identity `{identity}`. It must be the complete ID; `oab conversations list` prints them, and --identity selects another identity",
            id.escape_debug()
        ),
        Some(error) => bail!("{action} failed ({status}): {error}"),
        None => bail!("{action} failed ({status}). This Hub may be too old to {action} a conversation"),
    }
}
