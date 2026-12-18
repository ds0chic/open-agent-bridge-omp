use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const HEADER_SESSION_TOKEN: &str = "x-oab-session-token";
pub const HEADER_CLIENT_MESSAGE_ID: &str = "x-oab-client-message-id";
pub const HEADER_AGENT_ID_ENCODED: &str = "x-oab-agent-id-encoded";
pub const HEADER_AGENT_ID: &str = "x-oab-agent-id";
pub const HEADER_AGENT_NAME: &str = "x-oab-agent-name";
pub const HEADER_AGENT_NAME_ENCODED: &str = "x-oab-agent-name-encoded";

/// RFC-3986-style percent-encoding for UTF-8 strings passed inside HTTP headers.
pub fn encode_header_utf8(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Decodes a percent-encoded UTF-8 header value produced by [`encode_header_utf8`].
pub fn decode_header_utf8(encoded: &str) -> Option<String> {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = *bytes.get(i + 1)? as char;
            let lo = *bytes.get(i + 2)? as char;
            let hex = [hi, lo];
            let s: String = hex.iter().collect();
            let val = u8::from_str_radix(&s, 16).ok()?;
            out.push(val);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Returns true if `raw` is a valid non-empty ASCII HTTP header value without leading/trailing spaces.
pub fn is_valid_ascii_header_value(raw: &str) -> bool {
    !raw.is_empty()
        && !raw.starts_with(' ')
        && !raw.ends_with(' ')
        && raw.bytes().all(|b| matches!(b, 0x20..=0x7E))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    #[serde(default)]
    pub jsonrpc: Option<String>,
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

pub fn mcp_tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "hub_status",
            "description": "Inspect backend Hub status, uptime, counts (online, surrogates, recoverable, pending replies, suppressed), and HTTP MCP endpoint.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "list_peers",
            "description": "Discover devices in the local Tailscale Tailnet and their Open Agent Bridge V2 readiness (`bridge_ready`, `peer_unauthorized`, `tailscale_online_no_oab`, `tailscale_offline`), canonical `peerId`, OS, and live session counts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "refresh": { "type": "boolean", "description": "Force an immediate Tailnet & peer health refresh bypassing the 15s cache" }
                }
            }
        }),
        json!({
            "name": "find_sessions",
            "description": "Discover live AND dropped-but-recoverable agent sessions with their exact agentId / native session id, PID, OS process chain, and bridge state. Pass `includePeers=true` (or `peer='<peerId>'`) to include live sessions across Tailscale peers (returned with `<peerId>::<agentId>`). The query filter is for browsing only; send, heal and manage_session take exact ids.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Filter by agentId, native id, shortId, PID, project, peer, or session name" },
                    "state": { "type": "string", "enum": ["active", "sleeping", "deep_sleep"], "description": "Logical routing for physically live, bound sessions only." },
                    "view": { "type": "string", "enum": ["full", "pick"], "description": "Use pick for compact exact targets and availability." },
                    "harness": { "type": "string", "description": "Filter by harness id (claude, omp, opencode, antigravity, codex, grok, dsh)" },
                    "includeDropped": { "type": "boolean", "description": "Include dropped/unattached local sessions (default: true)" },
                    "includePeers": { "type": "boolean", "description": "Include live sessions from ready Tailscale peer devices (default: false)" },
                    "peer": { "type": "string", "description": "Filter sessions to a specific Tailscale `peerId` (or `local`)" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "wake_session",
            "description": "Explicitly reactivate one already open, registered local client by its exact agentId. No process launch, history restore, peer wake or message replay. Repeated calls are idempotent.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["target"],
                "properties": {
                    "target": { "type": "string", "description": "Full local agentId from find_sessions" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "list_agents",
            "description": "V1-compatible alias returning currently registered Hub agents and client sessions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "identity": { "type": "string" },
                    "skill": { "type": "string" },
                    "project": { "type": "string" },
                    "healthyOnly": { "type": "boolean" },
                    "includeClients": { "type": "boolean" }
                }
            }
        }),
        json!({
            "name": "send",
            "description": "Send a message to one live session addressed by its EXACT agentId or native session id (`target`) or native session id (`sessionId`), or broadcast=true to all live sessions. Prefixes, names, PIDs and projects are never resolved. Offline and sleeping targets fail explicitly; use wake_session first for a sleeping local session. Nothing is stored for replay. autoHeal=true (opt-in) first tries to recover a dropped session with that exact id.",
            "inputSchema": {
                "type": "object",
                "required": ["message"],
                "properties": {
                    "target": { "type": "string", "description": "Full agentId, full native session id, or `<peerId>::<agentId>` for a remote Tailscale peer session" },
                    "sessionId": { "type": "string", "description": "Full native session id" },
                    "mode": { "type": "string", "enum": ["followup", "steer", "inject"], "description": "DSH only: one directly addressed, connected local session; no broadcast, peer target, or autoHeal." },
                    "broadcast": { "type": "boolean", "description": "Broadcast to all live sessions in this identity" },
                    "message": { "type": "string" },
                    "fromAgentId": { "type": "string", "description": "Optional explicit sender agentId (or native sessionId) when calling from a shared multi-session host like Antigravity or OpenCode" },
                    "autoHeal": { "type": "boolean", "description": "Opt-in: recover a dropped session with this exact id before sending (default false)" },
                    "expectsResponse": { "type": "boolean" },
                    "conversationId": { "type": "string" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "message_client_session",
            "description": "V1-compatible send tool. Address the target by exact `clientId` (agentId) or exact native `sessionId`. `project` (+ `clientType`) is accepted only for sessions that are not session-bound and must match exactly one; Claude/Codex/OMP/Grok/Antigravity sessions must be addressed exactly. Offline and sleeping targets fail explicitly; use wake_session first for a sleeping local session. Nothing is stored for replay.",
            "inputSchema": {
                "type": "object",
                "required": ["message"],
                "properties": {
                    "clientId": { "type": "string", "description": "Exact agentId" },
                    "sessionId": { "type": "string", "description": "Exact native session id" },
                    "target": { "type": "string", "description": "Exact agentId or native session id" },
                    "project": { "type": "string" },
                    "clientType": { "type": "string" },
                    "conversationId": { "type": "string" },
                    "message": { "type": "string" },
                    "expectsResponse": { "type": "boolean" },
                    "autoHeal": { "type": "boolean", "description": "Opt-in heal of a dropped session with this exact id (default false)" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "reply",
            "description": "Reply to an incoming message or conversation thread. Only `message` is required when unambiguous; pass `conversationId` or `to` or explicit IDs to disambiguate.",
            "inputSchema": {
                "type": "object",
                "required": ["message"],
                "properties": {
                    "message": { "type": "string" },
                    "fromAgentId": { "type": "string", "description": "Optional explicit sender agentId (or native sessionId) when calling from a shared multi-session host" },
                    "agentId": { "type": "string" },
                    "conversationId": { "type": "string" },
                    "replyTo": { "type": "string" },
                    "to": { "type": "string" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "heal_session",
            "description": "Recover dropped peer bridges (Hub surrogates, Antigravity auto-attach hook) and/or run stale sidecar GC (gc=true).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "target": { "type": "string" },
                    "all": { "type": "boolean" },
                    "gc": { "type": "boolean", "description": "Clean up dead PID sidecars and stale Hub entries" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "manage_session",
            "description": "Inspect, rename/annotate (`action='update'`), or remove from Hub (`action='remove'`) a session addressed by exact agentId or native session id (or self when target omitted).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["inspect", "update", "remove"] },
                    "target": { "type": "string", "description": "Exact agentId or native session id; omit for current session" },
                    "name": { "type": "string" },
                    "remarks": { "type": "string" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "session_info",
            "description": "V1-compatible alias for inspecting or updating the current session's name and remarks.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "identity": { "type": "string" },
                    "name": { "type": "string" },
                    "remarks": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "channel_inbox",
            "description": "List conversations (pending, active, or archived when includeSuppressed=true) or read one conversation's messages and ACK receipts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pendingOnly": { "type": "boolean" },
                    "limit": { "type": "integer", "minimum": 0, "maximum": 200, "default": 50 },
                    "offset": { "type": "integer", "minimum": 0 },
                    "includeSuppressed": { "type": "boolean" },
                    "conversationId": { "type": "string" },
                    "identity": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "channel_clear",
            "description": "Archive (suppress) one or all conversations, or restore an archived conversation with revive=true.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "identity": { "type": "string" },
                    "conversationId": { "type": "string" },
                    "all": { "type": "boolean" },
                    "revive": { "type": "boolean", "description": "Restore a previously archived conversation" }
                }
            }
        }),
        json!({
            "name": "message_status",
            "description": "Inspect delivery state and resendability of a sent message.",
            "inputSchema": {
                "type": "object",
                "required": ["messageId"],
                "properties": {
                    "identity": { "type": "string" },
                    "messageId": { "type": "string" },
                    "conversationId": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "resend_message",
            "description": "Resend a message that failed pre-native.",
            "inputSchema": {
                "type": "object",
                "required": ["messageId"],
                "properties": {
                    "identity": { "type": "string" },
                    "messageId": { "type": "string" },
                    "conversationId": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "manage_connectors",
            "description": "List/diagnose why each Harness needs its wake connector beyond plain MCP (`action='list'|'doctor'`), or install/configure a harness (`action='setup'`).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["list", "doctor", "setup"] },
                    "harness": { "type": "string", "description": "claude, omp, opencode, antigravity, codex, grok, dsh" },
                    "projectPath": { "type": "string", "description": "Target project directory for project-scoped install" },
                    "identity": { "type": "string" },
                    "desktop": { "type": "boolean" }
                }
            }
        }),
        json!({
            "name": "agent_bridge_guide",
            "description": "Quick architecture & tool reference (Tool Plane vs Wake Plane, TargetSelector, 1:1 UI parity tools).",
            "inputSchema": {
                "type": "object",
                "properties": { "topic": { "type": "string" } }
            }
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_tools_declare_optional_identity_and_only_send_declares_mode() {
        let tools = mcp_tool_definitions();
        for name in ["list_agents", "session_info", "channel_clear", "message_status", "resend_message"] {
            let tool = tools.iter().find(|t| t["name"] == name).unwrap();
            let schema = &tool["inputSchema"];
            assert_eq!(schema["properties"]["identity"]["type"], "string", "{name}");
            assert!(!schema["required"].as_array().is_some_and(|r| r.iter().any(|v| v == "identity")));
        }
        let with_mode: Vec<_> = tools.iter().filter(|t| t["inputSchema"]["properties"].get("mode").is_some()).collect();
        assert_eq!(with_mode.len(), 1);
        assert_eq!(with_mode[0]["name"], "send");
        assert_eq!(with_mode[0]["inputSchema"]["properties"]["mode"]["enum"], json!(["followup", "steer", "inject"]));
    }

    #[test]
    fn header_utf8_roundtrip_and_ascii_validation() {
        let cases = [
            "Fastsh 项目优化分析",
            "YiCloud Test网页使用体验与租户管理 (fork #1)",
            "🚀 agent\nline2\t!",
            "plain-ascii_1.0~ok",
            "",
        ];
        for raw in cases {
            let enc = encode_header_utf8(raw);
            assert!(
                enc.bytes().all(|b| b.is_ascii() && !b.is_ascii_control()),
                "encoded header must be visible ASCII: {enc}"
            );
            assert_eq!(decode_header_utf8(&enc).as_deref(), Some(raw));
        }
        assert!(decode_header_utf8("%ZZ").is_none());
        assert!(decode_header_utf8("%2").is_none());
        assert!(decode_header_utf8("%FF%FE").is_none());

        assert!(is_valid_ascii_header_value("ascii name"));
        assert!(!is_valid_ascii_header_value(""));
        assert!(!is_valid_ascii_header_value(" leading"));
        assert!(!is_valid_ascii_header_value("trailing "));
        assert!(!is_valid_ascii_header_value("Fastsh 项目优化分析"));
        assert!(!is_valid_ascii_header_value("line1\nline2"));
    }
}
