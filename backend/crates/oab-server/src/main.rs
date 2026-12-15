#![cfg_attr(windows, windows_subsystem = "windows")]

use anyhow::{Context, Result};
use clap::Parser;
use oab_server::state::AppState;
use oab_server::tailscale::TailscaleConfig;
use oab_store::BridgeStore;
use oab_sys::hub_owner::{canonical_db, writer_lease};
use oab_sys::proc_tree::default_db_path;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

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
    let db_path = canonical_db(&cli.db.clone().unwrap_or_else(default_db_path))
        .context("resolve Hub database")?;
    let _database_owner = writer_lease(&db_path)
        .with_context(|| format!("acquire exclusive Hub database lease for {}", db_path.display()))?;

    // Keep the lease in the outer scope, through runtime shutdown. Detached
    // tasks must not be able to write after giving the next process ownership.
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let result = runtime.block_on(run(cli, db_path));
    drop(runtime);
    result
}

async fn run(cli: Cli, db_path: PathBuf) -> Result<()> {
    // Fail on a busy listener before opening or migrating the database.
    let addr = SocketAddr::new(cli.host.parse()?, cli.port);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let store = Arc::new(BridgeStore::open(&db_path)?);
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
    oab_server::serve_listener(state, shutdown_rx, listener).await
}
