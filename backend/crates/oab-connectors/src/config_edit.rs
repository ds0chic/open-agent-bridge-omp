//! Structured, atomic edits of harness configuration files (RC-8, AST-04/09).
//!
//! Setup parses the user's existing document, changes only the entries OAB owns, and
//! replaces the file with one rename. A file that does not parse is an error: it is never
//! treated as empty and overwritten.

use anyhow::{bail, Context, Result};
use serde_json::{Map, Value};
use std::path::Path;
use toml_edit::{Array, DocumentMut, Item, Table};

/// Write `contents` to a sibling temp file, then rename it over `path`.
pub fn write_atomic(path: &Path, contents: &str) -> Result<()> {
    use std::io::Write;
    let parent = path
        .parent()
        .with_context(|| format!("{} has no parent directory", path.display()))?;
    std::fs::create_dir_all(parent)?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".oab-")
        .tempfile_in(parent)
        .with_context(|| format!("create temp file in {}", parent.display()))?;
    tmp.write_all(contents.as_bytes())?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)
        .map_err(|e| e.error)
        .with_context(|| format!("replace {}", path.display()))?;
    Ok(())
}

/// A missing file reads as an empty object; a file that is not a JSON object is an error.
pub fn read_json_object(path: &Path) -> Result<Map<String, Value>> {
    if !path.exists() {
        return Ok(Map::new());
    }
    let text = std::fs::read_to_string(path)?;
    match serde_json::from_str::<Value>(&text)
        .with_context(|| format!("{} is not valid JSON; fix or move it before running setup", path.display()))?
    {
        Value::Object(map) => Ok(map),
        _ => bail!("{} is not a JSON object; fix or move it before running setup", path.display()),
    }
}

pub fn write_json_object(path: &Path, doc: Map<String, Value>) -> Result<()> {
    write_atomic(path, &(serde_json::to_string_pretty(&Value::Object(doc))? + "\n"))
}

/// Set `mcpServers.<name>` in a JSON MCP config, keeping every other key and server.
pub fn upsert_json_mcp_server(path: &Path, name: &str, server: Value) -> Result<()> {
    let mut doc = read_json_object(path)?;
    let servers = doc
        .entry("mcpServers")
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(servers) = servers.as_object_mut() else {
        bail!("{}: `mcpServers` is not an object", path.display());
    };
    servers.insert(name.to_string(), server);
    write_json_object(path, doc)
}

/// Parse `path` as TOML (missing = empty), let `edit` change it, and write it back atomically.
pub fn edit_toml(path: &Path, edit: impl FnOnce(&mut DocumentMut) -> Result<()>) -> Result<()> {
    let text = if path.exists() {
        std::fs::read_to_string(path)?
    } else {
        String::new()
    };
    let mut doc: DocumentMut = text
        .parse()
        .with_context(|| format!("{} is not valid TOML; fix or move it before running setup", path.display()))?;
    edit(&mut doc)?;
    write_atomic(path, &doc.to_string())
}

/// The table at `key` in `parent`, created (as an implicit parent table) when absent.
fn child_table<'a>(parent: &'a mut Table, key: &str, path_for_errors: &str) -> Result<&'a mut Table> {
    let item = parent.entry(key).or_insert_with(|| {
        let mut t = Table::new();
        t.set_implicit(true);
        Item::Table(t)
    });
    item.as_table_mut()
        .with_context(|| format!("`{path_for_errors}` exists but is not a table"))
}

/// Set `[mcp_servers.<name>] command/args`, keeping that table's other keys.
pub fn set_toml_mcp_server(doc: &mut DocumentMut, name: &str, command: &str, args: &[&str]) -> Result<()> {
    let servers = child_table(doc.as_table_mut(), "mcp_servers", "mcp_servers")?;
    let server = child_table(servers, name, &format!("mcp_servers.{name}"))?;
    server.set_implicit(false);
    server["command"] = toml_edit::value(command);
    server["args"] = toml_edit::value(args.iter().copied().collect::<Array>());
    Ok(())
}

/// Set `[<table>] <key> = true`, keeping the table's other keys.
pub fn set_toml_flag(doc: &mut DocumentMut, table: &str, key: &str) -> Result<()> {
    let t = child_table(doc.as_table_mut(), table, table)?;
    t.set_implicit(false);
    t[key] = toml_edit::value(true);
    Ok(())
}

/// A missing identity must remain absent so the launcher can choose it at run time.
pub fn mcp_start_args(identity: Option<&str>, backend_url: Option<&str>) -> Vec<String> {
    let mut args = vec!["mcp".to_string(), "start".to_string()];
    if let Some(identity) = identity {
        if identity.starts_with('-') {
            args.push(format!("--identity={identity}"));
        } else {
            args.extend(["--identity".to_owned(), identity.to_owned()]);
        }
    }
    let profile = oab_sys::hub::profile_name();
    if profile != "default" {
        args.push(format!("--profile={profile}"));
    }
    if let Some(url) = backend_url.map(str::trim).filter(|u| !u.is_empty()) {
        if profile != "default" || url.trim_end_matches('/') != oab_protocol::DEFAULT_BACKEND_URL {
            args.push("--backend-url".to_string());
            args.push(url.to_string());
        }
    }
    args
}

/// The identity is a namespace token; it is embedded in hook command lines, so it may only
/// hold characters that need no quoting (RC-8, AST-07).
pub fn check_identity(identity: &str) -> Result<()> {
    if identity.is_empty()
        || !identity
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
    {
        bail!("identity `{identity}` may only contain ASCII letters, digits, `-`, `_`, `.` and `:`");
    }
    Ok(())
}

#[cfg(test)]
mod v4_tests {
    use super::*;
    use crate::ConnectorRegistry;
    use oab_protocol::api::ConnectorSetupRequest;
    use serde_json::json;

    #[test]
    fn leading_dash_identity_is_a_value_not_an_option() {
        assert!(mcp_start_args(Some("-team"),None).contains(&"--identity=-team".into()));
    }

    #[test]
    fn project_setup_can_revert_an_explicit_identity_to_runtime_selection() {
        let root = tempfile::tempdir().unwrap();
        let project = root.path().join("test-project");
        let connectors = root.path().join("connectors");
        let bin = root.path().join("test-bridge");
        let url = "http://127.0.0.1:58081";
        write_atomic(&connectors.join("opencode/agent-bridge.ts"),
            "const MCP_ENTRY = { command: [\"oab\", \"mcp\", \"start\"] };").unwrap();
        let registry = ConnectorRegistry::new();
        for identity in [Some("operator-choice"), None] {
            let req = ConnectorSetupRequest {
                project_path: Some(project.display().to_string()),
                desktop: Some(false), identity: identity.map(str::to_owned),
                backend_url: Some(url.into()),
            };
            for harness in ["claude", "codex", "antigravity", "grok", "opencode"] {
                let result = registry.by_id(harness).unwrap().setup(&req, &bin, Some(&connectors)).unwrap();
                assert!(result.ok);
                let cfg = std::fs::read_to_string(&result.written_paths[0]).unwrap();
                assert_eq!(cfg.contains("--identity"), identity.is_some(), "{harness}");
                assert_eq!(cfg.contains("operator-choice"), identity.is_some(), "{harness}");
                assert!(!cfg.contains("\"global\""), "{harness}");
                assert!(cfg.contains(url), "{harness}");
            }
        }
    }

    #[test]
    fn desktop_setup_replaces_explicit_identity_on_both_hooks_and_stdio() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("fixture");
        let config = root.path().join("config");
        let bin = root.path().join("bridge with spaces");
        let url = "http://127.0.0.1:58082";
        write_atomic(&source.join("plugin.json"),r#"{"name":"oab"}"#).unwrap();
        for identity in [Some("chosen"), None] {
            crate::antigravity::install_desktop_with_url(
                &config, &source, &bin, identity, Some(url),
            ).unwrap();
            let plugin = config.join("plugins/oab");
            let mcp = read_json_object(&plugin.join("mcp_config.json")).unwrap();
            assert_eq!(mcp["mcpServers"]["open-agent-bridge"]["args"],
                json!(mcp_start_args(identity,Some(url))));
            let hooks = read_json_object(&plugin.join("hooks.json")).unwrap();
            for name in ["SessionStart","Stop"] {
                let command = hooks["open-agent-bridge"][name][0]["command"].as_str().unwrap();
                assert!(command.contains(url));
                assert_eq!(command.contains("--identity"),identity.is_some());
                if let Some(id)=identity { assert!(command.contains(id)); }
            }
        }
    }
}
