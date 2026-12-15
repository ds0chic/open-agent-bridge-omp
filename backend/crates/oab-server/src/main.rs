#![cfg_attr(windows, windows_subsystem = "windows")]

use anyhow::{Context, Result};
use clap::Parser;
use oab_server::state::AppState;
use oab_server::tailscale::TailscaleConfig;
use oab_store::BridgeStore;
use oab_sys::hub_owner::{beside_db, canonical_db, try_lease, writer_lease};
use oab_sys::proc_tree::default_db_path;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

#[cfg(windows)]
use oab_server::managed_hub::Startup as ManagedStartup;
#[cfg(not(windows))]
type ManagedStartup = ();

#[derive(Debug, Parser)]
#[command(
    name = "oab-server",
    version,
    about = "Open Agent Bridge V2 Headless Backend Server (REST + WS + Streamable HTTP MCP)"
)]
struct Cli {
    /// Host address to bind
    #[arg(long, default_value = "127.0.0.1", env = "OAB_HOST")]
    host: String,
    /// Port to listen on
    #[arg(long, default_value_t = 4999, env = "OAB_PORT")]
    port: u16,
    /// Path to SQLite store
    #[arg(long, env = "OAB_DB")]
    db: Option<PathBuf>,
    /// Disable host process and pipe discovery and use only records under this directory.
    #[arg(long)]
    isolated_root: Option<PathBuf>,
    /// Explicitly run headless (default; accepted for script compatibility)
    #[arg(long)]
    headless: bool,
    /// Disable Tailscale cross-device peer discovery and peer listener
    #[arg(long, env = "OAB_NO_TAILSCALE")]
    no_tailscale: bool,
    /// Port used by the dedicated Tailscale peer listener and peer discovery probes
    #[arg(long, env = "OAB_PEER_PORT")]
    peer_port: Option<u16>,
    /// Comma-separated Tailscale ACL tags authorized to exchange peer messages (e.g. tag:oab)
    #[arg(long, env = "OAB_TAILSCALE_ALLOW_TAGS", value_delimiter = ',')]
    tailscale_allow_tags: Vec<String>,
    /// Authorize all nodes in the current Tailnet (only for private single-trust tailnets)
    #[arg(long, env = "OAB_TAILSCALE_ALLOW_TAILNET")]
    tailscale_allow_tailnet: bool,
    /// Optional explicit path to the `tailscale` CLI executable
    #[arg(long, env = "OAB_TAILSCALE_BIN")]
    tailscale_bin: Option<PathBuf>,
    /// Reserved for startup by the local managed-Hub coordinator.
    #[cfg(windows)]
    #[arg(long, hide = true)]
    managed_launch: bool,
    /// Describe compatibility without opening a database or listening.
    #[cfg(windows)]
    #[arg(long, hide = true)]
    managed_package_info: bool,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    #[cfg(windows)]
    if cli.managed_package_info {
        let info = oab_sys::hub_upgrade::PackageInfo {
            product: "open-agent-bridge".into(),
            protocol: oab_sys::hub_upgrade::FORMAT,
            schema: oab_sys::hub_upgrade::SCHEMA,
            arch: std::env::consts::ARCH.into(),
            version: env!("CARGO_PKG_VERSION").into(),
        };
        println!("{}", serde_json::to_string(&info)?);
        return Ok(());
    }
    let db_path = canonical_db(&cli.db.clone().unwrap_or_else(default_db_path))
        .context("resolve Hub database")?;
    let (_database_owner, managed) = admit_start(&cli, &db_path)?;

    // Keep the lease in the outer scope, through runtime shutdown. Detached
    // tasks must not be able to write after giving the next process ownership.
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let result = runtime.block_on(run(cli, db_path, managed));
    drop(runtime);
    result
}

fn admit_start(cli: &Cli, db: &std::path::Path) -> Result<(std::fs::File, Option<ManagedStartup>)> {
    #[cfg(windows)]
    if cli.managed_launch {
        use std::io::{BufRead, Read};
        anyhow::ensure!(cli.host == "127.0.0.1" && cli.port == 4999 && cli.no_tailscale && cli.isolated_root.is_none()
            && canonical_db(&default_db_path())?.as_path() == db,
            "managed Hub requires a fixed IPv4 loopback listener with Tailscale disabled");
        let mut line = String::new();
        std::io::stdin().lock().take(65).read_line(&mut line)?;
        anyhow::ensure!(line.len() <= 64, "invalid managed Hub reservation");
        let id = uuid::Uuid::parse_str(line.trim())?;
        let (owner, startup) = oab_server::managed_hub::admit(db, cli.port, id)?;
        return Ok((owner, Some(startup)));
    }
    #[cfg(not(windows))]
    let _ = cli;
    let _startup = try_lease(&beside_db(db, ".oab-switch.lock")?)
        .context("Hub is switching or another start is in progress")?;
    #[cfg(windows)]
    if let Ok(layout) = oab_sys::hub_upgrade::Layout::for_db(db) {
        anyhow::ensure!(layout.deployment()?.is_none(), "this Hub is managed; start it with oab up");
    }
    Ok((writer_lease(db).with_context(|| {
        format!("acquire exclusive Hub database lease for {}", db.display())
    })?, None))
}

async fn run(cli: Cli, db_path: PathBuf, _managed: Option<ManagedStartup>) -> Result<()> {
    // Fail on a busy listener before opening or migrating the database.
    let addr = SocketAddr::new(cli.host.parse()?, cli.port);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    #[cfg(windows)]
    let stable_schema = _managed.as_ref().is_some_and(|m| !m.initializes_database());
    #[cfg(not(windows))]
    let stable_schema = false;
    let store = Arc::new(if stable_schema {
        BridgeStore::open_rollback_compatible(&db_path)?
    } else {
        BridgeStore::open(&db_path)?
    });
    let (shutdown_tx, shutdown_rx) = mpsc::unbounded_channel();
    let ts_cfg = TailscaleConfig {
        enabled: !cli.no_tailscale && cli.isolated_root.is_none(),
        peer_port: cli.peer_port.unwrap_or(cli.port),
        allow_tags: cli
            .tailscale_allow_tags
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        allow_all_tailnet: cli.tailscale_allow_tailnet,
        tailscale_bin: cli.tailscale_bin,
    };
    let state = match cli.isolated_root {
        Some(root) => AppState::new_isolated(store, shutdown_tx, root),
        None => AppState::new_with_tailscale(store, shutdown_tx, ts_cfg),
    };
    #[cfg(windows)]
    if let Some(managed) = _managed {
        oab_server::managed_hub::enable(&state, managed)?;
    }
    oab_server::serve_listener(state, shutdown_rx, listener).await
}
