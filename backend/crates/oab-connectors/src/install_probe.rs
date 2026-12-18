//! Read-only checks for OAB's named entries. An installed harness or a project
//! that wasn't inspected is not evidence that its bridge connector is configured.
use serde_json::Value;
use std::path::Path;

fn entry(path: &Path) -> Option<Value> {
    let mut root = crate::config_edit::read_json_object(path).ok()?;
    root.get_mut("mcpServers")?.as_object_mut()?.remove("open-agent-bridge")
}

fn starts_bridge<'a>(command: Option<&str>, mut args: impl Iterator<Item = Option<&'a str>>) -> bool {
    let Some(command) = command.filter(|s| !s.trim().is_empty()) else { return false };
    // Older installations ran the packaged CLI with Node.
    let executable = command.rsplit(['/', '\\']).next().unwrap_or(command);
    if executable.eq_ignore_ascii_case("node") || executable.eq_ignore_ascii_case("node.exe") {
        if !args.next().flatten().is_some_and(|arg| {
            let script = arg.replace('\\', "/");
            script == "dist/cli/index.js" || script.ends_with("/dist/cli/index.js")
        }) { return false; }
    } else if !["oab", "oab.exe", "open-agent-bridge", "open-agent-bridge.exe"]
        .iter().any(|name| executable.eq_ignore_ascii_case(name)) {
        return false;
    }
    args.next().flatten() == Some("mcp") && args.next().flatten() == Some("start")
}

pub(super) fn claude(path: &Path) -> bool {
    entry(path).is_some_and(|e| {
        e["disabled"] != true && e["enabled"] != false
            && starts_bridge(e["command"].as_str(), e["args"].as_array().into_iter().flatten().map(Value::as_str))
    })
}

pub(super) fn toml_stdio(path: &Path) -> bool {
    let Some(doc) = std::fs::read_to_string(path).ok()
        .and_then(|s| s.parse::<toml_edit::DocumentMut>().ok()) else { return false };
    has_toml_stdio(&doc)
}

pub(super) fn has_toml_stdio(doc: &toml_edit::DocumentMut) -> bool {
    let Some(e) = doc.get("mcp_servers").and_then(|v| v.get("open-agent-bridge")) else {
        return false;
    };
    e.get("enabled").and_then(|v| v.as_bool()) != Some(false)
        && starts_bridge(e.get("command").and_then(|v| v.as_str()),
            e.get("args").and_then(|v| v.as_array()).into_iter().flat_map(|a| a.iter()).map(|v| v.as_str()))
}

// Probe the stored URL as written; installer defaults do not apply at runtime.
fn omp_endpoint(url: &str) -> bool {
    let Some(port) = url.strip_prefix("http://127.0.0.1:")
        .or_else(|| url.strip_prefix("http://localhost:"))
        .and_then(|rest| rest.strip_suffix("/mcp")) else { return false };
    port.parse::<u16>().is_ok_and(|n| n != 0 && port == n.to_string())
}

pub(super) fn omp(root: &Path) -> bool {
    root.join("extensions/open-agent-bridge.ts").is_file()
        && entry(&root.join("mcp.json")).is_some_and(|e| {
            let Some(profile) = e["headers"]["X-OAB-Profile"].as_str() else { return false };
            let identity = e["headers"].get("X-OAB-Identity").filter(|v| !v.is_null());
            e["type"] == "http" && e["enabled"] == false
                && e["url"].as_str().is_some_and(omp_endpoint)
                && oab_sys::hub::normalize_profile(profile).is_ok_and(|s| s == profile)
                && identity.is_none_or(|v| v.as_str().is_some_and(|s| crate::config_edit::check_identity(s).is_ok()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_enabled_named_stdio_entries_are_reported() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("settings.json");
        for (content, expected) in [
            (r#"{"mcpServers":{"other":{"command":"oab","args":["mcp","start"]}}}"#, false),
            (r#"{"mcpServers":{"open-agent-bridge":{"command":"other","args":["mcp","start"]}}}"#, false),
            (r#"{"mcpServers":{"open-agent-bridge":{"command":"/bin/oab","args":["mcp","start","--identity","team"]}}}"#, true),
            (r#"{"mcpServers":{"open-agent-bridge":{"command":"node","args":["C:/repo/dist/cli/index.js","mcp","start"]}}}"#, true),
        ] {
            std::fs::write(&p, content).unwrap();
            assert_eq!(claude(&p), expected);
        }
        let p = dir.path().join("config.toml");
        for (content, expected) in [
            ("# open-agent-bridge", false),
            ("[mcp_servers.open-agent-bridge]\ncommand='oab'\nargs=['mcp','start']", true),
            ("[mcp_servers.open-agent-bridge]\nenabled=false\ncommand='oab'\nargs=['mcp','start']", false),
        ] {
            std::fs::write(&p, content).unwrap();
            assert_eq!(toml_stdio(&p), expected);
        }
    }

    #[test]
    fn omp_needs_its_extension_and_matching_direct_configuration() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        std::fs::create_dir(dir.join("extensions")).unwrap();
        assert!(!omp(dir));
        let p = dir.join("mcp.json");
        let mut entry = super::super::omp::http_entry("default", None, Some("http://localhost:5002")).unwrap();
        std::fs::write(&p, serde_json::json!({"mcpServers":{"open-agent-bridge":entry}}).to_string()).unwrap();
        assert!(!omp(dir));
        std::fs::write(dir.join("extensions/open-agent-bridge.ts"), "// fixture").unwrap();
        assert!(omp(dir));
        for (url, configured) in [("/mcp", false), ("http://localhost:5002/mcp", true)] {
            entry["url"] = url.into();
            std::fs::write(&p, serde_json::json!({"mcpServers":{"open-agent-bridge":entry}}).to_string()).unwrap();
            assert_eq!(omp(dir), configured, "{url}");
        }
        std::fs::write(p, "{}").unwrap();
        assert!(!omp(dir));
    }
}
