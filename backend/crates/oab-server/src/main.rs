use anyhow::Result;
use clap::Parser;
use oab_server::state::AppState;
use oab_store::BridgeStore;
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
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let db_path = cli.db.unwrap_or_else(default_db_path);
    let store = Arc::new(BridgeStore::open(&db_path)?);
    let (shutdown_tx, shutdown_rx) = mpsc::unbounded_channel();
    let state = match cli.isolated_root {
        Some(root) => AppState::new_isolated(store, shutdown_tx, root),
        None => AppState::new(store, shutdown_tx),
    };
    let addr = SocketAddr::new(cli.host.parse()?, cli.port);
    oab_server::serve(state, shutdown_rx, addr).await
}
