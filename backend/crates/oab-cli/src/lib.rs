pub mod antigravity;
pub mod codex_wrap;
mod conversations;
mod launch;
mod hub;
pub mod mcp_stdio;
pub mod setup;

use anyhow::Result;
use clap::{Parser, Subcommand};
use oab_connectors::selector::format_candidate;
use oab_protocol::api::{
    DiscoveredSession, GcReport, HealReport, LifecycleState, PeerBridgeState, ServerStatusResponse,
    TailscaleMeshStatus,
};
use oab_protocol::compat::RegistryEntry;
use serde_json::{json, Value};
use setup::sibling_bin;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "oab",
    version,
    about = "Open-Agent-Bridge CLI — manages headless oab-server, Harness connectors, MCP stdio adapter, and panel"
)]
struct Cli {
    /// Select one local Hub and its log/state directories. Use --profile=-name for leading hyphens.
    #[arg(long, global=true, env="OAB_PROFILE", default_value="default")]
    profile: String,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the profile. Stop legacy V2/V3 Hubs first for one-time migration.
    Up {
        #[arg(long)]
        backend_url: Option<String>,
        #[arg(long, env = "OAB_PORT")]
        port: Option<u16>,
        #[arg(long)]
        db: Option<PathBuf>,
        /// Never migrate an existing legacy database (for automatic launchers).
        #[arg(long)]
        no_migrate: bool,
        /// Optional explicit package for offline enrollment.
        #[arg(long, requires = "sha256")]
        binary: Option<PathBuf>,
        #[arg(long, requires = "binary")]
        sha256: Option<String>,
    },
    /// Replace only the running Hub with a verified compatible package.
    UpgradeHub {
        #[arg(long)]
        backend_url: Option<String>,
        #[arg(long, env = "OAB_PORT")]
        port: Option<u16>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        binary: PathBuf,
        #[arg(long)]
        sha256: String,
    },
    /// Drain and stop this profile's running Hub.
    Down {
        #[arg(long)]
        backend_url: Option<String>,
        #[arg(long, env = "OAB_PORT")]
        port: Option<u16>,
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// Show backend server status & HTTP MCP endpoint
    Status {
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        json: bool,
    },
    /// List registered agents & client sessions
    List {
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        json: bool,
    },
    /// Discover Tailscale peer devices and their Open Agent Bridge V2 readiness
    Peers {
        #[arg(long)]
        refresh: bool,
        #[arg(long)]
        json: bool,
        #[arg(long, default_value = "")]
        backend_url: String,
    },
    /// Discover live AND dropped-but-recoverable local (and optional Tailscale peer) sessions
    Discover {
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        query: Option<String>,
        #[arg(long)]
        harness: Option<String>,
        #[arg(long, value_parser = ["active", "sleeping", "deep_sleep"])]
        state: Option<String>,
        #[arg(long)]
        peers: bool,
        #[arg(long)]
        peer: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Reactivate one already-open, local sleeping session by exact ID
    Wake {
        target: String,
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        /// Print the legacy JSON response (also the default with redirected input or output).
        #[arg(long)]
        json: bool,
    },
    /// Recover dropped peer bridges and optionally GC stale sidecars
    Heal {
        target: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        gc: bool,
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        json: bool,
    },
    /// Clean up stale sidecar files for dead PIDs and prune dead surrogates
    Gc {
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long)]
        json: bool,
    },
    /// Remove specific targets or all dead agents from backend
    Prune {
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        targets: Vec<String>,
        #[arg(long)]
        all: bool,
        #[arg(short = 'y', long)]
        yes: bool,
        #[arg(long, default_value = "")]
        backend_url: String,
    },
    /// Send a message to an exact agentId or native session id, or --broadcast
    Send {
        #[arg(required = true, num_args = 1..=2, value_name = "TARGET_AND_OR_MESSAGE")]
        positional: Vec<String>,
        #[arg(short, long)]
        target: Option<String>,
        #[arg(long)]
        broadcast: bool,
        /// V4 only: reuse the same ASCII key on retry for the exact same user intent only.
        #[arg(long, value_parser = parse_client_message_id, conflicts_with = "broadcast")]
        client_message_id: Option<String>,
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        /// Heal a dropped target before sending (off by default: an offline target fails)
        #[arg(long)]
        heal: bool,
        /// Print the legacy JSON response (also the default with redirected input or output).
        #[arg(long)]
        json: bool,
    },
    /// Alias for `send`
    Ask {
        target: String,
        message: String,
        /// V4 only: reuse the same ASCII key on retry for the exact same user intent only.
        #[arg(long, value_parser = parse_client_message_id)]
        client_message_id: Option<String>,
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
    /// List conversations, and pause or resume one by its exact ID
    Conversations {
        #[command(subcommand)]
        sub: conversations::Conversations,
        #[arg(long, global = true, default_value = "")]
        backend_url: String,
        #[arg(long, global = true, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
    /// Launch the optional decoupled GUI panel (`oab-panel`) pointed at backend_url
    Panel {
        #[arg(long, default_value = "")]
        backend_url: String,
    },
    /// Diagnose environment, backend, HTTP MCP, and all HarnessConnectors
    Doctor {
        #[arg(long, default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
    /// Install/configure claude, omp, opencode, antigravity, codex, grok, dsh, http-mcp, or all.
    /// all skips undetected hosts. Name one explicitly to preconfigure it.
    Setup {
        harness: String,
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long)]
        identity: Option<String>,
        #[arg(long)]
        desktop: bool,
        #[arg(long, default_value = "")]
        backend_url: String,
    },
    /// Compatibility alias for `setup`
    Init {
        #[arg(long)]
        client: Option<String>,
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long)]
        identity: Option<String>,
    },
    /// MCP stdio adapter commands
    Mcp {
        #[command(subcommand)]
        sub: McpSub,
    },
    /// Open one fresh integrated CLI in this terminal (no history restore)
    Launch {
        #[arg(value_enum)]
        adapter: launch::Adapter,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        /// OpenCode only: use a fresh private profile without existing logins/history
        #[arg(long)]
        isolated: bool,
    },
    /// Wrap interactive CLIs with wake+thread binding (currently `codex`)
    Wrap {
        #[command(subcommand)]
        sub: WrapSub,
    },
    /// Antigravity (`agy`) plugin, attach & hook commands
    Antigravity {
        #[command(subcommand)]
        sub: AgySub,
    },
    /// OMP (`oh-my-pi`) extension installer alias
    Omp {
        #[command(subcommand)]
        sub: OmpSub,
    },
    /// OpenCode plugin installer alias
    Opencode {
        #[command(subcommand)]
        sub: OpenCodeSub,
    },
}

#[derive(Subcommand)]
enum McpSub {
    /// Start stdio JSON-RPC 2.0 MCP adapter bridging local host session to oab-server
    Start {
        #[arg(long, alias = "registry-url", default_value = "")]
        backend_url: String,
        #[arg(long, env = "AGENT_BRIDGE_PROJECT")]
        project: Option<PathBuf>,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        no_auto_start: bool,
    },
    /// Write `.mcp.json` in a project directory
    WriteConfig {
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long)]
        identity: Option<String>,
    },
}

#[derive(Subcommand)]
enum WrapSub {
    /// Start `codex app-server --listen ws://...` + bind exact threadId + launch `codex`
    Codex {
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long)]
        thread_id: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

#[derive(Subcommand)]
enum AgySub {
    InstallPlugin {
        #[arg(long)]
        desktop: bool,
        #[arg(long)]
        plugin_dir: Option<PathBuf>,
    },
    Attach,
    HookSessionStart {
        #[arg(long)]
        project: Option<String>,
        #[arg(long, alias = "registry-url", default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
    HookStop {
        #[arg(long)]
        project: Option<String>,
        #[arg(long, alias = "registry-url", default_value = "")]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
}

#[derive(Subcommand)]
enum OmpSub {
    InstallExtension {
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long)]
        identity: Option<String>,
    },
}

#[derive(Subcommand)]
enum OpenCodeSub {
    InstallPlugin {
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long)]
        global: bool,
    },
}

fn is_loopback_http_url(base: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(base) else { return false };
    if !matches!(url.scheme(), "http" | "https") {
        return false;
    }
    url.host_str().is_some_and(|host| {
        host == "localhost"
            || host.trim_matches(['[', ']']).parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    })
}

fn http_client(base: &str) -> Result<reqwest::Client> {
    if is_loopback_http_url(base) {
        return oab_connectors::local_http_client();
    }
    Ok(reqwest::Client::builder().timeout(Duration::from_secs(15)).build()?)
}

async fn backend_online(client: &reqwest::Client, base: &str) -> Result<bool> {
    let response = match client.get(format!("{}/health", base.trim_end_matches('/'))).send().await {
        Ok(response) => response.error_for_status()?,
        Err(e) if e.is_connect() => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    let health: serde_json::Value = response.json().await?;
    anyhow::ensure!(health["product"] == "open-agent-bridge" && health["protocolMajor"] == 2 && health["status"] == "ok",
        "{base} does not serve a healthy Open Agent Bridge V2 backend");
    let profile = oab_sys::hub::profile_name();
    anyhow::ensure!(health["hub"]["profile"] == profile ||
        (profile == "default" && health.get("hub").is_none()),
        "Hub does not serve profile {profile}");
    Ok(true)
}

async fn ensure_backend(client: &reqwest::Client, base: &str, auto_start: bool, db: Option<PathBuf>) -> Result<()> {
    if backend_online(client, base).await? {
        return Ok(());
    }
    anyhow::ensure!(auto_start, "Backend {base} is unreachable");
    hub::run(Some(base.to_owned()), None, db, hub::Action::Up { package: None, no_migrate: true }).await?;
    Ok(())
}

fn hub_status_label(status: &str) -> &'static str {
    match status {
        "ok" => "✓ oab-server: up",
        "starting" => "! oab-server: starting",
        "draining" => "! oab-server: draining",
        _ => "? oab-server: reachable; readiness unconfirmed",
    }
}

async fn cmd_status(backend_url: &str, identity: &str, json_out: bool) -> Result<()> {
    let client = http_client(backend_url)?;
    let url = format!("{}/api/v1/status", backend_url.trim_end_matches('/'));
    match client.get(&url).query(&[("identity", identity)]).send().await {
        Ok(r) if r.status().is_success() => {
            let s: ServerStatusResponse = r.json().await?;
            if json_out {
                println!("{}", serde_json::to_string_pretty(&s)?);
                return Ok(());
            }
            println!("{} ({backend_url})", hub_status_label(&s.status));
            println!("  Version:    {}", s.version);
            println!("  HTTP MCP:   {}", s.http_mcp_endpoint);
            println!(
                "  Sessions:   online={} sleeping={} deep_sleep={} surrogates={} recoverable={} needsAttach={} unbridged={}",
                s.counts.online,
                s.counts.sleeping,
                s.counts.deep_sleep,
                s.counts.surrogates,
                s.counts.recoverable,
                s.counts.needs_attach,
                s.counts.unbridged
            );
            println!(
                "  Messages:   pending={} archived={} ws={}",
                s.counts.pending_replies, s.counts.suppressed_conversations, s.counts.ws_connections
            );
            if let Some(ready) = s.ready_peers {
                println!(
                    "  Tailscale:  listen={} readyPeers={}",
                    s.tailscale_listen_addr.as_deref().unwrap_or("unbound"),
                    ready
                );
            }
        }
        Ok(response) => {
            let status = response.status();
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                let body: Value = response.json().await.unwrap_or_default();
                if body["code"].as_str() == Some("hub_draining") {
                    println!("! oab-server: not ready (starting or draining) ({backend_url})");
                    return Ok(());
                }
            }
            println!("? oab-server: status unavailable (HTTP {status}) ({backend_url})");
        }
        Err(error) => {
            println!("? oab-server: status unconfirmed ({backend_url}): {error}");
        }
    }
    Ok(())
}

fn lifecycle_label(state: LifecycleState) -> &'static str {
    match state {
        LifecycleState::Active => "active",
        LifecycleState::Sleeping => "sleeping",
        LifecycleState::DeepSleep => "deep_sleep",
    }
}

async fn cmd_list(backend_url: &str, identity: &str, json_out: bool) -> Result<()> {
    let client = http_client(backend_url)?;
    let agents: Vec<RegistryEntry> = client
        .get(format!("{}/agents", backend_url.trim_end_matches('/')))
        .query(&[("identity", identity)])
        .send().await?.error_for_status()?.json().await?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&agents)?);
        return Ok(());
    }
    if agents.is_empty() {
        println!("No agents registered.");
        return Ok(());
    }
    for a in agents {
        let r = &a.registration;
        let ws = if a.ws_connected.unwrap_or(false) { "ws" } else { "-" };
        let lifecycle = a.lifecycle.as_ref().map_or_else(String::new, |state| {
            format!(" lifecycle={}", lifecycle_label(state.state))
        });
        let binding = if r.session_status.as_deref() == Some("unbound") {
            " unbound (not routable)"
        } else {
            ""
        };
        println!(
            "  {}  {:<18} [{}:{}] pid={}{lifecycle}{binding}",
            r.agent_id,
            r.name,
            r.entry_type.as_deref().unwrap_or("agent"),
            ws,
            r.pid.map_or_else(|| "-".to_owned(), |pid| pid.to_string())
        );
    }
    Ok(())
}

async fn cmd_peers(backend_url: &str, refresh: bool, json_out: bool) -> Result<()> {
    let client = http_client(backend_url)?;
    let url = format!(
        "{}/api/v1/peers?refresh={refresh}",
        backend_url.trim_end_matches('/')
    );
    let mesh: TailscaleMeshStatus = client.get(&url).send().await?.error_for_status()?.json().await?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&mesh)?);
        return Ok(());
    }
    if !mesh.enabled {
        println!("· Tailscale mesh disabled on {backend_url}");
        return Ok(());
    }
    println!(
        "Tailscale Mesh: state={} tailnet={} self={} listen={}",
        mesh.backend_state,
        mesh.tailnet_name.as_deref().unwrap_or("-"),
        mesh.self_peer_id.as_deref().unwrap_or("-"),
        mesh.listen_addr.as_deref().unwrap_or("unbound")
    );
    if let Some(det) = &mesh.detail {
        println!("  note: {det}");
    }
    for p in &mesh.peers {
        let icon = match p.bridge_state {
            PeerBridgeState::BridgeReady => "✓",
            PeerBridgeState::PeerUnauthorized => "!",
            PeerBridgeState::TailscaleOnlineNoOab => "·",
            PeerBridgeState::TailscaleOffline => "○",
        };
        let self_tag = if p.is_self { " (self)" } else { "" };
        println!(
            "  {icon} {:<24} {:<24} {:<9} {:<21} state={:?} sessions={}",
            p.peer_id,
            format!("{}{self_tag}", p.display_name),
            p.os,
            p.preferred_addr.as_deref().unwrap_or("-"),
            p.bridge_state,
            p.online_sessions
        );
    }
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "Existing private discovery handler mirrors explicit CLI filters")]
async fn cmd_discover(
    backend_url: &str,
    identity: &str,
    query: Option<&str>,
    harness: Option<&str>,
    state: Option<&str>,
    include_peers: bool,
    peer_filter: Option<&str>,
    json_out: bool,
) -> Result<()> {
    let client = http_client(backend_url)?;
    let mut url = reqwest::Url::parse(&format!(
        "{}/api/v1/sessions",
        backend_url.trim_end_matches('/')
    ))?;
    {
        let mut pairs = url.query_pairs_mut();
        pairs.append_pair("identity", identity);
        if include_peers || peer_filter.is_some() {
            pairs.append_pair("includePeers", "true");
        }
        if let Some(p) = peer_filter {
            pairs.append_pair("peer", p);
        }
        if let Some(q) = query {
            pairs.append_pair("query", q);
        }
        if let Some(state) = state {
            pairs.append_pair("state", state);
        }
        if let Some(h) = harness {
            pairs.append_pair("harness", h);
        }
    }
    let mut list: Vec<DiscoveredSession> = client.get(url).send().await?.error_for_status()?.json().await?;
    if let Some(state) = state {
        anyhow::ensure!(
            list.is_empty() || list.iter().any(|session| session.lifecycle.is_some()),
            "This Hub did not return lifecycle state. Upgrade it or omit --state."
        );
        list.retain(|session| {
            session.lifecycle.as_ref().is_some_and(|session| lifecycle_label(session.state) == state)
        });
    }
    if json_out {
        println!("{}", serde_json::to_string_pretty(&list)?);
        return Ok(());
    }
    if list.is_empty() {
        println!("No sessions discovered.");
        return Ok(());
    }
    for s in &list {
        let label = format_candidate(s);
        match &s.lifecycle {
            Some(lifecycle) => println!(
                "{label} lifecycle={} wakeable={}",
                lifecycle_label(lifecycle.state),
                lifecycle.wakeable,
            ),
            None => println!("{label}"),
        }
    }
    Ok(())
}

fn machine_output(force_json: bool) -> bool {
    force_json || !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal()
}

async fn cmd_wake(backend_url: &str, identity: &str, target: &str, json_out: bool) -> Result<()> {
    let target = target.trim();
    anyhow::ensure!(!target.is_empty() && !target.contains("::"), "Wake requires one exact local agentId");
    let backend_url = launch::loopback_base(backend_url)?;
    let client = launch::local_http_client()?;
    let res = client
        .post(format!("{}/api/v1/sessions/wake", backend_url.trim_end_matches('/')))
        .json(&json!({"identity": identity, "target": target}))
        .send().await?;
    let status = res.status();
    let body: Value = res.json().await?;
    anyhow::ensure!(status.is_success(), "Wake failed ({status}): {body}");
    anyhow::ensure!(
        body.get("ok").and_then(Value::as_bool) == Some(true)
            && body.get("agentId").and_then(Value::as_str) == Some(target),
        "Hub did not confirm that the requested exact session woke up"
    );
    if machine_output(json_out) {
        println!("{}", serde_json::to_string_pretty(&body)?);
    } else {
        let status = match body["changed"].as_bool() {
            Some(true) => "woke up",
            Some(false) => "was already active",
            None => "is active",
        };
        println!("Local session {target:?} {status}.");
    }
    Ok(())
}

async fn cmd_heal(
    backend_url: &str,
    target: Option<&str>,
    all: bool,
    gc: bool,
    identity: &str,
    json_out: bool,
) -> Result<()> {
    let client = http_client(backend_url)?;
    let res = client
        .post(format!("{}/api/v1/heal", backend_url.trim_end_matches('/')))
        .json(&json!({
            "target": target,
            "all": all || target.is_none(),
            "gc": gc,
            "identity": identity
        }))
        .send()
        .await?;
    let status = res.status();
    let raw_body = res.text().await?;
    if !status.is_success() {
        if json_out {
            println!("{raw_body}");
        }
        anyhow::bail!("heal failed ({status}): {raw_body}");
    }
    let val: Value = serde_json::from_str(&raw_body)?;
    let rep: HealReport = serde_json::from_value(val.clone())?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&val)?);
        if rep.results.iter().any(|r| !r.ok) {
            anyhow::bail!("one or more heal operations failed");
        }
        return Ok(());
    }
    println!("Heal attempted={} healed={}", rep.attempted, rep.healed);
    let mut any_failed = false;
    for r in rep.results {
        if !r.ok {
            any_failed = true;
        }
        println!("  [{}] #{} ({}) {} - {}", if r.ok { "OK" } else { "ERR" }, r.target, r.harness, r.action, r.detail);
    }
    if any_failed {
        anyhow::bail!("one or more heal operations failed");
    }
    Ok(())
}

async fn cmd_gc(backend_url: &str, json_out: bool) -> Result<()> {
    let client = http_client(backend_url)?;
    let rep: GcReport = client
        .post(format!("{}/api/v1/gc", backend_url.trim_end_matches('/')))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&rep)?);
        return Ok(());
    }
    println!(
        "GC removed {} stale sidecar(s), {} dead surrogate(s)",
        rep.removed_sidecars, rep.removed_agents
    );
    Ok(())
}

async fn cmd_prune(backend_url: &str, targets: &[String], all: bool) -> Result<()> {
    let client = http_client(backend_url)?;
    let base = backend_url.trim_end_matches('/');
    if all && targets.is_empty() {
        let rep: GcReport = client.post(format!("{base}/api/v1/gc")).send().await?.error_for_status()?.json().await?;
        println!("Pruned {} stale item(s).", rep.removed_sidecars + rep.removed_agents);
        return Ok(());
    }
    let mut failed = Vec::new();
    for t in targets {
        let mut url = reqwest::Url::parse(&format!("{base}/api/v1/sessions"))?;
        anyhow::ensure!(!matches!(t.as_str(), "" | "." | ".."), "Invalid session ID");
        url.path_segments_mut().map_err(|_| anyhow::anyhow!("Invalid Hub endpoint"))?.push(t);
        let r = client.delete(url).send().await?;
        let status = r.status();
        let val: Value = r.json().await.unwrap_or_default();
        println!("{t}: {val}");
        if !status.is_success() {
            failed.push(format!("{t} ({status})"));
        }
    }
    if !failed.is_empty() {
        anyhow::bail!("prune failed for: {}", failed.join(", "));
    }
    Ok(())
}

fn parse_client_message_id(key: &str) -> std::result::Result<String, String> {
    if key.len() <= 256 && oab_protocol::mcp::is_valid_ascii_header_value(key) {
        return Ok(key.to_owned());
    }
    Err("Expected 1–256 visible ASCII characters, with no surrounding spaces".into())
}

async fn cmd_send(
    backend_url: &str,
    target: Option<&str>,
    broadcast: bool,
    message: &str,
    identity: &str,
    auto_heal: bool,
    client_message_id: Option<&str>,
    json_out: bool,
) -> Result<()> {
    let client = http_client(backend_url)?;
    let mut request = client
        .post(format!("{}/api/v1/send", backend_url.trim_end_matches('/')))
        .query(&[("includeReceipt", "true")])
        .json(&json!({
            "target": target,
            "broadcast": broadcast,
            "message": message,
            "identity": identity,
            "autoHeal": auto_heal
        }));
    if let Some(key) = client_message_id {
        request = request.header(oab_protocol::mcp::HEADER_CLIENT_MESSAGE_ID, key);
    }
    let res = request.send()
        .await.map_err(|error| anyhow::anyhow!(
            "Hub response not confirmed: {error}. Check the original conversation; do not retry automatically."
        ))?;
    let status = res.status();
    let mut val: Value = res.json().await.unwrap_or_default();
    if status.is_success() {
        let summary = if let Some(count) = val["sentCount"].as_u64() {
            let failed = val["failedCount"].as_u64().unwrap_or(0);
            format!("{count} broadcast copies recorded; {failed} immediate dispatch issues. Check the original IDs before repeating.")
        } else if let Some(id) = val["message"]["messageId"].as_str() {
            let id = id.escape_debug();
            // The existing REST receipt does not distinguish a definitive
            // refusal from two-sided uncertainty. Do not guess from Failed.
            if matches!(val["deliveryState"].as_str(), Some("failed" | "unknown")) {
                format!("Delivery not confirmed for message {id}. Check its original status; do not retry automatically.")
            } else {
                format!("Message {id} recorded. Check its receipt for delivery.")
            }
        } else {
            "Hub returned no message ID. Check the original conversation before retrying.".to_owned()
        };
        if !machine_output(json_out) {
            println!("{summary}");
            for one in val["skipped"].as_array().into_iter().flatten() {
                println!("Skipped {}: {}", one["targetAgentId"], one["error"].as_str().unwrap_or_default().escape_debug());
            }
            return Ok(());
        }
        eprintln!("{summary}");
        // The opt-in receipt informs the text above, not the legacy stdout shape.
        if let Some(body) = val.as_object_mut() {
            body.remove("deliveryState");
            body.remove("failedCount");
        }
        println!("{}", serde_json::to_string_pretty(&val)?);
        Ok(())
    } else {
        let message = val.get("error").and_then(|v| v.as_str()).unwrap_or("send failed");
        if status.is_server_error() && val["code"].as_str() != Some("hub_draining") {
            anyhow::bail!("{message}. Check the original conversation; do not retry automatically.");
        }
        anyhow::bail!("{message}");
    }
}

fn cmd_panel(backend_url: &str) -> Result<()> {
    let panel = sibling_bin("oab-panel");
    if !panel.exists() {
        anyhow::bail!(
            "oab-panel executable not found at {}. Build `frontend/` if GUI is desired (backend works standalone).",
            panel.display()
        );
    }
    let mut cmd = std::process::Command::new(panel);
    let log=oab_sys::hub::open_log("panel.log")?;
    cmd.args(["--backend-url", backend_url])
        .arg(format!("--profile={}", oab_sys::hub::profile_name()))
        .stdout(log.try_clone()?).stderr(log);
    cmd.spawn()?;
    Ok(())
}

impl Commands {
    fn resolve_backend(&mut self) -> Result<()> {
        let url = match self {
            Self::Status { backend_url, .. } | Self::List { backend_url, .. }
            | Self::Peers { backend_url, .. } | Self::Discover { backend_url, .. }
            | Self::Wake { backend_url, .. } | Self::Heal { backend_url, .. }
            | Self::Gc { backend_url, .. } | Self::Prune { backend_url, .. }
            | Self::Send { backend_url, .. } | Self::Ask { backend_url, .. }
            | Self::Conversations { backend_url, .. }
            | Self::Panel { backend_url } | Self::Doctor { backend_url, .. }
            | Self::Setup { backend_url, .. }
            | Self::Mcp { sub: McpSub::Start { backend_url, .. } }
            | Self::Antigravity { sub: AgySub::HookSessionStart { backend_url, .. }
                | AgySub::HookStop { backend_url, .. } } => backend_url,
            _ => return Ok(()),
        };
        *url = hub::backend_url((!url.is_empty()).then(|| url.clone()))?;
        Ok(())
    }
}

static MCP_LOG: std::sync::OnceLock<std::sync::Mutex<std::fs::File>> = std::sync::OnceLock::new();

pub(crate) fn set_mcp_log_client(client: &str) {
    let Some(log) = MCP_LOG.get() else { return };
    let name: String = client.chars().filter(|c| c.is_ascii_alphanumeric() || matches!(*c, '-' | '_'))
        .take(32).collect();
    if !name.is_empty() {
        if let Ok(file) = oab_sys::hub::open_log(&format!("mcp-{}.log", name.to_ascii_lowercase())) {
            *log.lock().expect("MCP log") = file;
        }
    }
}

fn mcp_log_writer() -> Box<dyn std::io::Write> {
    if let Some(file) = MCP_LOG.get().and_then(|log| log.lock().ok()?.try_clone().ok()) {
        return Box::new(file);
    }
    Box::new(std::io::stderr())
}

pub async fn run_cli() -> Result<()> {
    use tracing_subscriber::fmt::writer::BoxMakeWriter;
    let mut cli = Cli::parse();
    oab_sys::proc_tree::keep_inherited_handles_private();
    oab_sys::hub::select_profile(&cli.profile)?;
    cli.command.resolve_backend()?;
    // Reserved stdout is the JSON-RPC stream; only tracing goes to the log.
    let writer = if matches!(cli.command, Commands::Mcp { sub: McpSub::Start { .. } }) {
        if let Ok(log) = oab_sys::hub::open_log("mcp-stdio.log") {
            let _ = MCP_LOG.set(std::sync::Mutex::new(log));
        }
        BoxMakeWriter::new(mcp_log_writer)
    } else {
        BoxMakeWriter::new(std::io::stderr)
    };
    let _ = tracing_subscriber::fmt()
        .with_writer(writer)
        .with_ansi(false)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")))
        .try_init();

    match cli.command {
        Commands::Up { backend_url, port, db, binary, sha256, no_migrate } => {
            let url = hub::run(backend_url, port, db, hub::Action::Up { package: binary.zip(sha256), no_migrate }).await?;
            println!("Hub online at {url}");
            Ok(())
        }
        Commands::UpgradeHub { backend_url, port, db, binary, sha256 } => {
            let url = hub::run(backend_url, port, db, hub::Action::Upgrade(binary, sha256)).await?;
            println!("Verified replacement Hub online at {url}");
            Ok(())
        }
        Commands::Down { backend_url, port, db } => {
            let url = hub::run(backend_url, port, db, hub::Action::Down).await?;
            println!("Hub offline at {url}");
            Ok(())
        }
        Commands::Launch { adapter, identity, isolated } => launch::run(adapter, identity, isolated).await,
        Commands::Status { backend_url, identity, json } => cmd_status(&backend_url, &identity, json).await,
        Commands::List { backend_url, identity, json } =>
            cmd_list(&backend_url, &identity, json).await,
        Commands::Peers {
            refresh,
            json,
            backend_url,
        } => cmd_peers(&backend_url, refresh, json).await,
        Commands::Discover {
            backend_url,
            identity,
            query,
            harness,
            state,
            peers,
            peer,
            json,
        } => {
            cmd_discover(
                &backend_url,
                &identity,
                query.as_deref(),
                harness.as_deref(),
                state.as_deref(),
                peers,
                peer.as_deref(),
                json,
            )
            .await
        }
        Commands::Wake { target, backend_url, identity, json } =>
            cmd_wake(&backend_url, &identity, &target, json).await,
        Commands::Heal {
            target,
            all,
            gc,
            backend_url,
            identity,
            json,
        } => cmd_heal(&backend_url, target.as_deref(), all, gc, &identity, json).await,
        Commands::Gc { backend_url, json } => cmd_gc(&backend_url, json).await,
        Commands::Prune {
            targets,
            all,
            yes: _,
            backend_url,
        } => cmd_prune(&backend_url, &targets, all).await,
        Commands::Send {
            positional,
            target,
            broadcast,
            backend_url,
            identity,
            heal,
            client_message_id,
            json,
        } => {
            let (resolved_target, message) = resolve_send_args(positional, target, broadcast)?;
            cmd_send(
                &backend_url,
                resolved_target.as_deref(),
                broadcast,
                &message,
                &identity,
                heal,
                client_message_id.as_deref(),
                json,
            )
            .await
        }
        Commands::Ask {
            target,
            message,
            backend_url,
            identity,
            client_message_id,
        } => cmd_send(&backend_url, Some(&target), false, &message, &identity, false, client_message_id.as_deref(), true).await,
        Commands::Conversations { sub, backend_url, identity } =>
            conversations::run(sub, &backend_url, &identity).await,
        Commands::Panel { backend_url } => cmd_panel(&backend_url),
        Commands::Doctor { backend_url, identity } => setup::cmd_doctor(&backend_url, &identity).await,
        Commands::Setup {
            harness,
            project,
            identity,
            desktop,
            backend_url,
        } => setup::cmd_setup(&harness, project, identity.as_deref(), desktop, &backend_url),
        Commands::Init {
            client,
            project,
            identity,
        } => {
            let h = client.unwrap_or_else(|| "claude".into());
            setup::cmd_setup(&h, project, identity.as_deref(), true, &hub::backend_url(None)?)
        }
        Commands::Mcp { sub } => match sub {
            McpSub::Start {
                backend_url,
                project,
                identity,
                no_auto_start,
            } => {
                let proj = project
                    .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
                    .display()
                    .to_string();
                mcp_stdio::run_mcp_streams(
                    mcp_stdio::McpOptions {
                        backend_url,
                        project_path: proj,
                        identity,
                        host_pid: None,
                        auto_start_backend: !no_auto_start,
                    },
                    tokio::io::stdin(),
                    tokio::io::stdout(),
                )
                .await
            }
            McpSub::WriteConfig { project, identity } => {
                setup::cmd_setup("claude", project, identity.as_deref(), false, &hub::backend_url(None)?)
            }
        },
        Commands::Wrap { sub } => match sub {
            WrapSub::Codex {
                project,
                thread_id,
                name,
                args,
            } => codex_wrap::cmd_wrap_codex(project, thread_id, name, args).await,
        },
        Commands::Antigravity { sub } => match sub {
            AgySub::InstallPlugin {
                desktop,
                plugin_dir,
            } => antigravity::cmd_install_plugin(desktop, plugin_dir),
            AgySub::Attach => antigravity::cmd_attach().await,
            AgySub::HookSessionStart {
                project,
                backend_url,
                identity,
            } => antigravity::cmd_hook_session_start(&backend_url, project, &identity).await,
            AgySub::HookStop {
                project,
                backend_url,
                identity,
            } => antigravity::cmd_hook_stop(&backend_url, project, &identity).await,
        },
        Commands::Omp { sub } => match sub {
            OmpSub::InstallExtension { project, identity } => {
                setup::cmd_setup("omp", project, identity.as_deref(), false, &hub::backend_url(None)?)
            }
        },
        Commands::Opencode { sub } => match sub {
            OpenCodeSub::InstallPlugin { project, global } => {
                setup::cmd_setup("opencode", if global { None } else { project }, None, global, &hub::backend_url(None)?)
            }
        },
    }
}

fn resolve_send_args(
    positional: Vec<String>,
    target: Option<String>,
    broadcast: bool,
) -> Result<(Option<String>, String)> {
    if broadcast {
        if positional.len() != 1 || target.is_some() {
            anyhow::bail!("Usage with --broadcast: oab send --broadcast <MESSAGE>");
        }
        return Ok((None, positional.into_iter().next().unwrap()));
    }
    if let Some(t) = target {
        if positional.len() != 1 {
            anyhow::bail!("Usage with --target: oab send --target <TARGET> <MESSAGE>");
        }
        return Ok((Some(t), positional.into_iter().next().unwrap()));
    }
    if positional.len() == 2 {
        let mut it = positional.into_iter();
        let t = it.next().unwrap();
        let m = it.next().unwrap();
        return Ok((Some(t), m));
    }
    anyhow::bail!("Usage: oab send <TARGET> <MESSAGE> or oab send --broadcast <MESSAGE>")
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn profiles_and_lifecycle_flags_are_shared_across_platforms() {
        let cli = Cli::try_parse_from(["oab", "up", "--profile", "Dev", "--port", "5002"]).unwrap();
        assert_eq!(cli.profile, "Dev");
        assert!(matches!(cli.command, Commands::Up {port: Some(5002), backend_url: None, ..}));
        assert_eq!(Cli::try_parse_from(["oab", "up", "--profile=-dev", "--port", "5002"]).unwrap().profile, "-dev");
        let relay = Cli::try_parse_from(["oab", "up", "--port", "5002", "--profile", "dev", "--no-migrate"]).unwrap();
        assert!(matches!(relay.command, Commands::Up {no_migrate: true, ..}));
        let wrapper = Cli::try_parse_from(["oab", "wrap", "codex", "--project", "C:/a b", "--name", "worker", "--profile", "dev", "--", "claim prompt"]).unwrap();
        assert_eq!(wrapper.profile, "dev");
        assert!(Cli::try_parse_from(["oab","up","--binary","server"]).is_err());
        assert!(Cli::try_parse_from(["oab","--profile","dev","upgrade-hub","--binary","next","--sha256","digest"]).is_ok());
        assert!(Cli::try_parse_from(["oab","upgrade-hub","--recover"]).is_err());
        assert!(Cli::try_parse_from(["oab","down","--profile","dev","--port","5002"]).is_ok());
        let setup = Cli::try_parse_from(["oab","setup","omp"]).unwrap();
        assert!(matches!(setup.command, Commands::Setup {identity:None,..}));
    }

    #[test]
    fn send_and_ask_accept_only_unambiguous_retry_keys() {
        for sub in ["send", "ask"] {
            let cli = Cli::try_parse_from(["oab", sub, "target", "body", "--client-message-id", "request:1-2"]).unwrap();
            let key = match cli.command {
                Commands::Send { client_message_id, .. } | Commands::Ask { client_message_id, .. } => client_message_id,
                _ => panic!("expected direct send"),
            };
            assert_eq!(key.as_deref(), Some("request:1-2"));
        }
        for key in ["", " id", "x\n", &"a".repeat(257)] {
            assert!(parse_client_message_id(key).is_err());
        }
        assert!(Cli::try_parse_from(["oab", "send", "--broadcast", "body", "--client-message-id", "id"]).is_err());
    }

    #[test]
    fn prune_requires_exactly_one_selector() {
        use clap::error::ErrorKind;
        for (args, kind) in [
            (vec!["oab", "prune"], ErrorKind::MissingRequiredArgument),
            (vec!["oab", "prune", "--yes"], ErrorKind::MissingRequiredArgument),
            (vec!["oab", "prune", "fixture", "--all"], ErrorKind::ArgumentConflict),
        ] {
            assert_eq!(Cli::try_parse_from(args).err().unwrap().kind(), kind);
        }
        for args in [
            vec!["oab", "prune", "--all"],
            vec!["oab", "prune", "--all", "--yes"],
            vec!["oab", "prune", "one", "two"],
            vec!["oab", "prune", "-y", "one"],
        ] {
            assert!(Cli::try_parse_from(args).is_ok());
        }
    }

    #[test]
    fn status_labels_do_not_promote_unknown_readiness() {
        assert_eq!(hub_status_label("ok"), "✓ oab-server: up");
        assert!(hub_status_label("starting").ends_with(": starting"));
        assert!(hub_status_label("draining").ends_with(": draining"));
        assert!(hub_status_label("").ends_with("readiness unconfirmed"));
    }

    #[tokio::test]
    async fn rc9_foreign_health_is_refused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let body = r#"{"status":"ok","product":"fixture","protocolMajor":2}"#;
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        });
        let error = ensure_backend(&http_client(&base).unwrap(), &base, true, None).await.unwrap_err();
        assert!(error.to_string().contains("does not serve"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn r4_r3_07_doctor_heal_and_prune_exit_nonzero_on_errors() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // 1. Offline backend -> doctor returns Err
        let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_addr = dead.local_addr().unwrap();
        drop(dead);
        assert!(setup::cmd_doctor(&format!("http://{dead_addr}"), "global").await.is_err());

        // 2. Mock server returning failed heal item + 409 on session delete
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let (status, body) = if req.starts_with("POST /api/v1/heal") {
                    (
                        "200 OK",
                        r#"{"attempted":1,"healed":0,"results":[{"target":"x","harness":"omp","ok":false,"action":"failed","agentId":null,"detail":"offline"}]}"#,
                    )
                } else {
                    ("409 Conflict", r#"{"error":"not registered"}"#)
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        assert!(cmd_heal(&base, Some("x"), false, false, "global", false).await.is_err());
        assert!(cmd_prune(&base, &["missing-agent".to_string()], false).await.is_err());
    }

    #[test]
    fn cli_definition_and_send_variants_are_valid() {
        Cli::command().debug_assert();

        let p1 = Cli::try_parse_from(["oab", "send", "client-claude-dc17488f", "hello"]).unwrap();
        match p1.command {
            Commands::Send {
                positional,
                target,
                broadcast,
                ..
            } => {
                let (t, m) = resolve_send_args(positional, target, broadcast).unwrap();
                assert_eq!(t.as_deref(), Some("client-claude-dc17488f"));
                assert_eq!(m, "hello");
            }
            _ => panic!("expected Send"),
        }

        let p2 = Cli::try_parse_from(["oab", "send", "--broadcast", "standup"]).unwrap();
        match p2.command {
            Commands::Send {
                positional,
                target,
                broadcast,
                ..
            } => {
                assert!(broadcast);
                let (t, m) = resolve_send_args(positional, target, broadcast).unwrap();
                assert_eq!(t, None);
                assert_eq!(m, "standup");
            }
            _ => panic!("expected Send"),
        }
    }
}
