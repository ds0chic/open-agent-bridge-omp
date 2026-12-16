pub mod antigravity;
pub mod codex_wrap;
mod launch;
#[cfg(windows)]
mod managed_hub;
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
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "oab",
    version,
    about = "Open-Agent-Bridge V2 CLI — manages headless oab-server, Harness connectors, MCP stdio adapter, and panel"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the headless backend server (`oab-server`) in the background (:4999)
    Up {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, env = "OAB_PORT")]
        port: Option<u16>,
        #[arg(long, env = "OAB_DB")]
        db: Option<PathBuf>,
        /// Enroll a stopped loopback Hub in Windows Dev managed upgrades.
        #[cfg(windows)]
        #[arg(long, requires = "hub_sha256")]
        managed_hub: bool,
        /// Verified SHA-256 of the installed sibling oab-server executable.
        #[cfg(windows)]
        #[arg(long, requires = "managed_hub")]
        hub_sha256: Option<String>,
    },
    /// Replace only an enrolled loopback Hub with a verified local executable.
    #[cfg(windows)]
    UpgradeHub {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, env = "OAB_DB")]
        db: Option<PathBuf>,
        #[arg(long, required_unless_present = "recover", conflicts_with = "recover")]
        binary: Option<PathBuf>,
        #[arg(long, required_unless_present = "recover", conflicts_with = "recover")]
        sha256: Option<String>,
        /// Recover an interrupted managed transition without replaying a message.
        #[arg(long)]
        recover: bool,
    },
    /// Stop the running backend server
    Down {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
    },
    /// Show backend server status & HTTP MCP endpoint
    Status {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        json: bool,
    },
    /// List registered agents & client sessions
    List {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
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
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
    },
    /// Discover live AND dropped-but-recoverable local (and optional Tailscale peer) sessions
    Discover {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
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
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
    /// Recover dropped peer bridges and optionally GC stale sidecars
    Heal {
        target: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        gc: bool,
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        #[arg(long)]
        json: bool,
    },
    /// Clean up stale sidecar files for dead PIDs and prune dead surrogates
    Gc {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long)]
        json: bool,
    },
    /// Remove specific targets or all dead agents from backend
    Prune {
        targets: Vec<String>,
        #[arg(long)]
        all: bool,
        #[arg(short = 'y', long)]
        yes: bool,
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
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
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
        /// Heal a dropped target before sending (off by default: an offline target fails)
        #[arg(long)]
        heal: bool,
    },
    /// Alias for `send`
    Ask {
        target: String,
        message: String,
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global", env = "AGENT_BRIDGE_IDENTITY")]
        identity: String,
    },
    /// Launch the optional decoupled GUI panel (`oab-panel`) pointed at backend_url
    Panel {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
    },
    /// Diagnose environment, backend, HTTP MCP, and all HarnessConnectors
    Doctor {
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
    },
    /// Install/configure a HarnessConnector (claude, omp, opencode, antigravity, codex, grok, dsh, http-mcp, all)
    Setup {
        harness: String,
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long, default_value = "global")]
        identity: String,
        #[arg(long)]
        desktop: bool,
        #[arg(long, default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
    },
    /// Compatibility alias for `setup`
    Init {
        #[arg(long)]
        client: Option<String>,
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long, default_value = "global")]
        identity: String,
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
        #[arg(long, alias = "registry-url", default_value_t = oab_protocol::default_backend_url())]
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
        #[arg(long, default_value = "global")]
        identity: String,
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
        #[arg(long, alias = "registry-url", default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global")]
        identity: String,
    },
    HookStop {
        #[arg(long)]
        project: Option<String>,
        #[arg(long, alias = "registry-url", default_value_t = oab_protocol::default_backend_url())]
        backend_url: String,
        #[arg(long, default_value = "global")]
        identity: String,
    },
}

#[derive(Subcommand)]
enum OmpSub {
    #[cfg(windows)]
    #[command(hide = true)]
    ParentOwner,
    InstallExtension {
        #[arg(long)]
        project: Option<PathBuf>,
        #[arg(long, default_value = "global")]
        identity: String,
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

fn hub_http_builder(base: &str) -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    if is_loopback_http_url(base) {
        // Do not forward local Hub requests (or a redirect to another host) via
        // ambient proxy settings. Explicitly configured remote URLs retain defaults.
        builder.no_proxy().redirect(reqwest::redirect::Policy::none())
    } else {
        builder
    }
}

fn http_client(base: &str) -> Result<reqwest::Client> {
    Ok(hub_http_builder(base).timeout(Duration::from_secs(15)).build()?)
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
    Ok(true)
}

async fn ensure_backend(client: &reqwest::Client, base: &str, auto_start: bool, db: Option<PathBuf>) -> Result<()> {
    #[cfg(windows)]
    if auto_start && managed_hub::start_if_configured(base, db.as_deref()).await? {
        return Ok(());
    }
    if backend_online(client, base).await? {
        #[cfg(windows)]
        let _ = managed_hub::verify_existing_if_configured(base, db.as_deref()).await?;
        return Ok(());
    }
    let url = reqwest::Url::parse(base)?;
    let host = url.host_str().unwrap_or_default().trim_matches(['[', ']']);
    let ip = if host.eq_ignore_ascii_case("localhost") { std::net::IpAddr::from([127,0,0,1]) }
             else { host.parse().map_err(|_| anyhow::anyhow!("Backend {base} is unreachable"))? };
    anyhow::ensure!(auto_start && ip.is_loopback() && url.scheme() == "http" && url.path() == "/", "Backend {base} is unreachable");
    let port = url.port_or_known_default().ok_or_else(|| anyhow::anyhow!("Missing backend port"))?;
    let make_cmd = |flags: u32| {
        let mut cmd = std::process::Command::new(sibling_bin("oab-server"));
        cmd.args(["--port", &port.to_string(), "--host", &ip.to_string(), "--headless"]);
        if let Some(ref path) = db { cmd.arg("--db").arg(path); }
        cmd.stdin(std::process::Stdio::null()).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
        #[cfg(windows)] {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(flags);
        }
        #[cfg(not(windows))]
        let _ = flags;
        cmd
    };
    const CREATE_NO_WINDOW: u32 = 0x08000000;
    const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x01000000;
    let mut child = match make_cmd(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB).spawn() {
        Ok(child) => child,
        Err(_) => make_cmd(CREATE_NO_WINDOW).spawn()?,
    };
    for _ in 0..30 {
        if let Some(status) = child.try_wait()? { anyhow::bail!("oab-server exited with {status}"); }
        if backend_online(client, base).await? { return Ok(()); }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    child.kill()?;
    child.wait()?;
    anyhow::bail!("Timed out waiting for oab-server at {base}")
}

async fn cmd_up(backend_url: &str, port: Option<u16>, db: Option<PathBuf>) -> Result<()> {
    let mut url = reqwest::Url::parse(backend_url)?;
    if let Some(port) = port { url.set_port(Some(port)).map_err(|_| anyhow::anyhow!("Invalid backend URL"))?; }
    ensure_backend(&http_client(url.as_str())?, url.as_str(), true, db).await?;
    println!("oab-server online at {url}");
    Ok(())
}

async fn cmd_down(backend_url: &str) -> Result<()> {
    let client = http_client(backend_url)?;
    let url = format!("{}/api/v1/shutdown", backend_url.trim_end_matches('/'));
    if !backend_online(&client, backend_url).await? { println!("oab-server is offline"); return Ok(()); }
    match client.post(&url).send().await {
        Ok(r) if r.status().is_success() => println!("✓ oab-server stopped"),
        Ok(r) => anyhow::bail!("oab-server responded {}", r.status()),
        Err(e) => return Err(e.into()),
    }
    Ok(())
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
            println!("✓ oab-server: up ({backend_url})");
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
        _ => {
            println!("✗ oab-server: down ({backend_url})");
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
            "  {}  {:<18} [{}:{}] pid={:?}{lifecycle}{binding}",
            r.agent_id,
            r.name,
            r.entry_type.as_deref().unwrap_or("agent"),
            ws,
            r.pid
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

async fn cmd_wake(backend_url: &str, identity: &str, target: &str) -> Result<()> {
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
    println!("{}", serde_json::to_string_pretty(&body)?);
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
        let r = client.delete(format!("{base}/api/v1/sessions/{t}")).send().await?;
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

async fn cmd_send(
    backend_url: &str,
    target: Option<&str>,
    broadcast: bool,
    message: &str,
    identity: &str,
    auto_heal: bool,
) -> Result<()> {
    let client = http_client(backend_url)?;
    let res = client
        .post(format!("{}/api/v1/send", backend_url.trim_end_matches('/')))
        .json(&json!({
            "target": target,
            "broadcast": broadcast,
            "message": message,
            "identity": identity,
            "autoHeal": auto_heal
        }))
        .send()
        .await?;
    let status = res.status();
    let val: Value = res.json().await.unwrap_or_default();
    if status.is_success() {
        println!("{}", serde_json::to_string_pretty(&val)?);
        Ok(())
    } else {
        anyhow::bail!("{}", val.get("error").and_then(|v| v.as_str()).unwrap_or("send failed"));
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
    cmd.args(["--backend-url", backend_url]);
    cmd.spawn()?;
    Ok(())
}

pub async fn run_cli() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .try_init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Up {
            backend_url,
            port,
            db,
            #[cfg(windows)]
            managed_hub,
            #[cfg(windows)]
            hub_sha256,
        } => {
            #[cfg(windows)]
            if managed_hub {
                return self::managed_hub::bootstrap(
                    &backend_url, port, db.as_deref(), hub_sha256.as_deref().expect("clap requires digest"),
                ).await;
            }
            cmd_up(&backend_url, port, db).await
        }
        #[cfg(windows)]
        Commands::UpgradeHub { backend_url, db, binary, sha256, recover } => {
            if recover {
                managed_hub::recover(&backend_url, db.as_deref()).await
            } else {
                managed_hub::upgrade(
                    &backend_url, db.as_deref(), binary.as_deref().expect("clap requires binary"),
                    sha256.as_deref().expect("clap requires digest"),
                ).await
            }
        }
        Commands::Down { backend_url } => cmd_down(&backend_url).await,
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
        Commands::Wake { target, backend_url, identity } =>
            cmd_wake(&backend_url, &identity, &target).await,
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
        } => {
            let (resolved_target, message) = resolve_send_args(positional, target, broadcast)?;
            cmd_send(
                &backend_url,
                resolved_target.as_deref(),
                broadcast,
                &message,
                &identity,
                heal,
            )
            .await
        }
        Commands::Ask {
            target,
            message,
            backend_url,
            identity,
        } => cmd_send(&backend_url, Some(&target), false, &message, &identity, false).await,
        Commands::Panel { backend_url } => cmd_panel(&backend_url),
        Commands::Doctor { backend_url } => setup::cmd_doctor(&backend_url).await,
        Commands::Setup {
            harness,
            project,
            identity,
            desktop,
            backend_url,
        } => setup::cmd_setup(&harness, project, &identity, desktop, &backend_url),
        Commands::Init {
            client,
            project,
            identity,
        } => {
            let h = client.unwrap_or_else(|| "claude".into());
            setup::cmd_setup(&h, project, &identity, true, &oab_protocol::default_backend_url())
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
                setup::cmd_setup("claude", project, &identity, false, &oab_protocol::default_backend_url())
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
            #[cfg(windows)]
            OmpSub::ParentOwner => {
                let owner = oab_sys::proc_tree::direct_parent_owner()
                    .ok_or_else(|| anyhow::anyhow!("could not verify the OMP parent process"))?;
                println!("{}", serde_json::json!({"pid": owner.pid, "procStart": owner.proc_start}));
                Ok(())
            }
            OmpSub::InstallExtension { project, identity } => {
                setup::cmd_setup("omp", project, &identity, false, &oab_protocol::default_backend_url())
            }
        },
        Commands::Opencode { sub } => match sub {
            OpenCodeSub::InstallPlugin { project, global } => {
                setup::cmd_setup("opencode", if global { None } else { project }, "global", global, &oab_protocol::default_backend_url())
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
        assert!(setup::cmd_doctor(&format!("http://{dead_addr}")).await.is_err());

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
