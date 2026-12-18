pub mod api;
pub mod compat;
pub mod mcp;

pub const DEFAULT_BACKEND_URL: &str = "http://127.0.0.1:4999";

pub fn configured_backend_url() -> Option<String> {
    ["OAB_BACKEND_URL", "AGENT_BRIDGE_REGISTRY_URL"].into_iter()
        .filter_map(|key| std::env::var(key).ok()).find(|url| !url.trim().is_empty())
}

pub fn default_backend_url() -> String {
    configured_backend_url().unwrap_or_else(|| DEFAULT_BACKEND_URL.into())
}

pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::api::*;
    use super::compat::*;
    use super::mcp::mcp_tool_definitions;

    #[test]
    fn protocol_dtos_and_mcp_defs_roundtrip() {
        let desc = HarnessDescriptor {
            id: "claude".into(),
            display_name: "Claude Code".into(),
            connector_mode: ConnectorMode::ChildEnvSocket,
            plain_mcp_supported: false,
            plain_mcp_limitation: "Needs child env".into(),
            wake_mechanism: "Named pipe".into(),
            setup_command: "oab setup claude".into(),
            installed: true,
            status_detail: "ok".into(),
            config_snippet: "{}".into(),
        };
        let raw = serde_json::to_string(&desc).unwrap();
        assert!(raw.contains("\"connectorMode\":\"child_env_socket\""));
        let back: HarnessDescriptor = serde_json::from_str(&raw).unwrap();
        assert_eq!(back.id, "claude");

        let tools = mcp_tool_definitions();
        let names: Vec<&str> = tools
            .iter()
            .filter_map(|t| t.get("name").and_then(|v| v.as_str()))
            .collect();
        assert_eq!(names.len(), 10);
        for required in [
            "hub_status",
            "list_peers",
            "find_sessions",
            "send",
            "reply",
            "channel_inbox",
            "message_status",
            "resend_message",
            "manage_session",
            "heal_session",
        ] {
            assert!(names.contains(&required), "missing tool {required}");
        }

        let _ = ChannelMessageKind::Chat;
    }

    #[test]
    fn tailscale_peer_id_and_target_parsing_rules() {
        // HostName="localhost" on iPhone uses MagicDNS first label "iphone-demo"
        assert_eq!(
            canonical_peer_id("iphone-demo.example-net.ts.net.", "n12345"),
            Some("iphone-demo".into())
        );
        // HostName with Chinese/spaces uses clean MagicDNS first label
        assert_eq!(
            canonical_peer_id("AliceMacBook-Pro.example-net.ts.net.", "n999"),
            Some("alicemacbook-pro".into())
        );
        // Reserved words "localhost" and "local" fall back to sanitized stable ID
        assert_eq!(
            canonical_peer_id("localhost.example-net.ts.net.", "AbC_123"),
            Some("node-abc123".into())
        );
        assert_eq!(
            canonical_peer_id("local.example-net.ts.net.", "xyz-789"),
            Some("node-xyz-789".into())
        );
        // Empty DNSName falls back to stable ID
        assert_eq!(canonical_peer_id("", "nodekey:370f"), Some("node-nodekey370f".into()));

        assert_eq!(
            parse_peer_target("alicemacbook-pro::client-claude-1234"),
            Some(("alicemacbook-pro", "client-claude-1234"))
        );
        assert_eq!(
            parse_peer_target("local::antigravity:global:1"),
            Some(("local", "antigravity:global:1"))
        );
        // Multi-hop nested "::" or reserved "localhost::" or uppercase invalid slug rejected
        assert_eq!(parse_peer_target("a::b::c"), None);
        assert_eq!(parse_peer_target("localhost::abc"), None);
        assert_eq!(parse_peer_target("BAD_CAPS::abc"), None);
        assert_eq!(parse_peer_target("plain-local-agent-id"), None);

        // Idempotent qualification prevents double prefixing
        assert_eq!(
            qualify_peer_target("peer-linux", "agent-1"),
            "peer-linux::agent-1"
        );
        assert_eq!(
            qualify_peer_target("peer-linux", "peer-linux::agent-1"),
            "peer-linux::agent-1"
        );
    }
}
