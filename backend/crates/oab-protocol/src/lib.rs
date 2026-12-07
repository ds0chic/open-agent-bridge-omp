pub mod api;
pub mod compat;
pub mod mcp;

pub const DEFAULT_BACKEND_URL: &str = "http://127.0.0.1:4999";

pub fn default_backend_url() -> String {
    ["OAB_BACKEND_URL", "AGENT_BRIDGE_REGISTRY_URL"].into_iter()
        .filter_map(|key| std::env::var(key).ok()).find(|url| !url.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_BACKEND_URL.into())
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
        for required in [
            "hub_status",
            "find_sessions",
            "send",
            "reply",
            "heal_session",
            "manage_session",
            "channel_inbox",
            "channel_clear",
            "manage_connectors",
        ] {
            assert!(names.contains(&required), "missing tool {required}");
        }

        let _ = ChannelMessageKind::Chat;
    }
}
