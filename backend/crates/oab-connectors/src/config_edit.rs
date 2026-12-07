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
    let parent = path
        .parent()
        .with_context(|| format!("{} has no parent directory", path.display()))?;
    std::fs::create_dir_all(parent)?;
    let mut tmp_name = path.file_name().unwrap_or_default().to_os_string();
    tmp_name.push(".oab-tmp");
    let tmp = parent.join(tmp_name);
    std::fs::write(&tmp, contents)?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("replace {} with {}", path.display(), tmp.display()))?;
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

/// Build `oab mcp start` argv, preserving explicit non-default `--backend-url` (AST-10).
pub fn mcp_start_args(identity: &str, backend_url: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "mcp".to_string(),
        "start".to_string(),
        "--identity".to_string(),
        identity.to_string(),
    ];
    if let Some(url) = backend_url.map(str::trim).filter(|u| !u.is_empty()) {
        if url.trim_end_matches('/') != oab_protocol::DEFAULT_BACKEND_URL {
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
