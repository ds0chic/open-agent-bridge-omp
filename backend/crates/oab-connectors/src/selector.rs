//! Exact session addressing.
//!
//! A session is addressed only by its full bridge `agentId` or its full native
//! session id. Prefixes, short ids, PIDs, names, harness aliases and project
//! substrings are never resolved: a wrong guess would deliver a turn into an
//! unrelated live session.

use oab_protocol::api::{BridgeState, DiscoveredSession};

#[derive(Debug, Clone)]
pub enum SelectionError {
    NotFound {
        query: String,
        available: Vec<DiscoveredSession>,
    },
    Ambiguous {
        query: String,
        matches: Vec<DiscoveredSession>,
    },
}

impl std::fmt::Display for SelectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SelectionError::NotFound { query, available } => {
                writeln!(
                    f,
                    "No session has agentId or native session id exactly \"{query}\". Prefixes, names, PIDs and projects are not resolved."
                )?;
                if available.is_empty() {
                    write!(f, "No sessions are currently online or discoverable.")
                } else {
                    writeln!(f, "Available sessions:")?;
                    for s in available.iter().take(12) {
                        writeln!(f, "  {}", format_candidate(s))?;
                    }
                    Ok(())
                }
            }
            SelectionError::Ambiguous { query, matches } => {
                writeln!(
                    f,
                    "Id \"{query}\" is bound to {} sessions (refusing to guess):",
                    matches.len()
                )?;
                for s in matches {
                    writeln!(f, "  {}", format_candidate(s))?;
                }
                write!(f, "Pass the full agentId of the intended session.")
            }
        }
    }
}

impl std::error::Error for SelectionError {}

pub fn format_candidate(s: &DiscoveredSession) -> String {
    let state = match s.bridge_state {
        BridgeState::Online => "online",
        BridgeState::SurrogateOnline => "surrogate",
        BridgeState::DroppedRecoverable => "dropped(healable)",
        BridgeState::NeedsAttach => "needs-attach",
        BridgeState::Unbridged => "unbridged",
    };
    let name_str = s
        .name
        .as_deref()
        .filter(|n| !n.is_empty())
        .map(|n| format!(" \"{n}\""))
        .unwrap_or_default();
    let harness_tag = match s.peer_id.as_deref() {
        Some(peer) if !peer.is_empty() => format!("{}@{peer}", s.harness),
        _ => s.harness.clone(),
    };
    format!(
        "[{harness_tag}]{} {} agentId={} sessionId={} [{}]",
        name_str,
        s.project_name,
        s.agent_id.as_deref().unwrap_or("-"),
        s.native_session_id.as_deref().unwrap_or("-"),
        state
    )
}

/// Resolve `raw_query` against `candidates` by exact `agent_id` or exact
/// `native_session_id` only.
pub fn resolve_target<'a>(
    raw_query: &str,
    candidates: &'a [DiscoveredSession],
) -> Result<&'a DiscoveredSession, SelectionError> {
    let query = raw_query.trim();
    let matches: Vec<&DiscoveredSession> = if query.is_empty() {
        Vec::new()
    } else {
        candidates
            .iter()
            .filter(|c| {
                c.agent_id.as_deref() == Some(query)
                    || c.native_session_id.as_deref() == Some(query)
            })
            .collect()
    };
    match matches.len() {
        0 => Err(SelectionError::NotFound {
            query: raw_query.to_string(),
            available: candidates.to_vec(),
        }),
        1 => Ok(matches[0]),
        _ => Err(SelectionError::Ambiguous {
            query: query.to_string(),
            matches: matches.into_iter().cloned().collect(),
        }),
    }
}
