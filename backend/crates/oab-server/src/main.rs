#![cfg_attr(windows, windows_subsystem = "windows")]

use anyhow::{anyhow, ensure, Context, Result};
use clap::Parser;
use oab_server::{admin, state::AppState, tailscale::TailscaleConfig};
use oab_store::{BridgeStore, MigrationRequired, SCHEMA_VERSION};
use oab_sys::{
    hub::{self, Runtime, Settings, DEFAULT_PROFILE, PROTOCOL},
    proc_tree::ProcessOwner,
};
use std::{
    fs,
    io::{self, BufRead, Read},
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{mpsc, oneshot},
};
use uuid::Uuid;

#[derive(Parser)]
#[command(
    name = "oab-server",
    version,
    about = "Open Agent Bridge headless Hub (REST + WS + HTTP MCP)"
)]
struct Cli {
    #[arg(long,default_value=DEFAULT_PROFILE,env="OAB_PROFILE")]
    profile: String,
    /// Local control and client traffic always bind IPv4 loopback.
    #[arg(long, default_value = "127.0.0.1", env = "OAB_HOST")]
    host: String,
    #[arg(long, env = "OAB_PORT")]
    port: Option<u16>,
    #[arg(long)]
    db: Option<PathBuf>,
    /// Disable ambient host discovery. Also scope logs and control files to this root.
    #[arg(long)]
    isolated_root: Option<PathBuf>,
    #[arg(long)]
    headless: bool,
    #[arg(long, env = "OAB_NO_TAILSCALE",value_parser=clap::builder::BoolishValueParser::new())]
    no_tailscale: bool,
    #[arg(long, env = "OAB_PEER_PORT")]
    peer_port: Option<u16>,
    #[arg(long, env = "OAB_TAILSCALE_ALLOW_TAGS", value_delimiter = ',')]
    tailscale_allow_tags: Vec<String>,
    #[arg(long, env = "OAB_TAILSCALE_ALLOW_TAILNET",value_parser=clap::builder::BoolishValueParser::new())]
    tailscale_allow_tailnet: bool,
    #[arg(long, env = "OAB_TAILSCALE_BIN")]
    tailscale_bin: Option<PathBuf>,
    /// Refuse migration also when `oab up` starts this Hub. Without `oab up` an
    /// existing older database is always refused.
    #[arg(long)]
    no_migrate: bool,
    /// Verify a candidate's configuration without opening SQLite or listening.
    #[arg(long)]
    check_config: bool,
    #[arg(long, hide = true, requires = "expected_sha256")]
    launch_id: Option<String>,
    #[arg(long, hide = true)]
    expected_sha256: Option<String>,
    #[arg(long, hide = true)]
    settings_json: Option<String>,
}

impl Cli {
    fn settings(&self) -> Result<Settings> {
        let mut config = if let Some(s) = &self.settings_json {
            serde_json::from_str(s)?
        } else {
            Settings {
                no_tailscale: self.no_tailscale,
                peer_port: self.peer_port,
                allow_tags: self
                    .tailscale_allow_tags
                    .iter()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
                allow_tailnet: self.tailscale_allow_tailnet,
                tailscale_bin: self.tailscale_bin.clone(),
            }
        };
        ensure!(config.peer_port != Some(0), "invalid peer port");
        if self.isolated_root.is_some() || hub::profile_name() != DEFAULT_PROFILE {
            config.no_tailscale = true;
        }
        Ok(config)
    }
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let cli = Cli::parse();
    ensure!(
        cli.host == "127.0.0.1",
        "Hub must bind 127.0.0.1; use the separate Tailscale peer listener for peers"
    );
    if let Some(root) = &cli.isolated_root {
        hub::select_profile_at(&cli.profile, root.clone())?;
    } else {
        hub::select_profile(&cli.profile)?;
    }
    let profile = hub::profile_name();
    let settings = cli.settings()?;
    // Direct launches serialize against the same one-shot lock as CLI starts.
    // A coordinated child has a private stdin pipe and cannot activate alone.
    let profile_switch = if cli.check_config {
        None
    } else if cli.launch_id.is_some() {
        ensure!(
            matches!(hub::switch_lease(),Err(e) if e.kind()==io::ErrorKind::WouldBlock),
            "missing startup coordinator"
        );
        None
    } else {
        Some(hub::switch_lease().context("another Hub lifecycle operation is underway")?)
    };
    let previous = hub::read_runtime()?;
    let port = hub::requested_port(None, cli.port, previous.as_ref())?;
    let database = hub::database(
        hub::configured_db(cli.db.clone()).as_deref(),
        previous.as_ref(),
    )?;
    let database_id = hub::path_id(&database)?;
    let binary = fs::canonicalize(std::env::current_exe()?)?;
    let sha256 = hub::hash_file(&binary)?;
    ensure!(
        cli.expected_sha256.as_ref().is_none_or(|s| s == &sha256),
        "Hub executable changed since preflight"
    );
    if cli.check_config {
        println!(
            "{}",
            serde_json::json!({"product":"open-agent-bridge","version":env!("CARGO_PKG_VERSION"),
            "profile":profile,"port":port,"protocol":PROTOCOL,"schema":SCHEMA_VERSION,
            "sha256":sha256,"databaseId":database_id,"settings":settings})
        );
        return Ok(());
    }

    let direct = if let Some(profile_switch) = profile_switch {
        Some((
            profile_switch,
            hub::database_switch_lease(&database).context("this database is switching")?,
        ))
    } else {
        ensure!(
            matches!(hub::database_switch_lease(&database),Err(e) if e.kind()==io::ErrorKind::WouldBlock),
            "missing database switch owner"
        );
        None
    };
    let _owner = hub::profile_lease().context("this profile already has a Hub")?;
    let process =
        ProcessOwner::capture(std::process::id()).context("identify Hub process creation time")?;
    let instance_id = match &cli.launch_id {
        Some(id) => Uuid::parse_str(id)?.to_string(),
        None => Uuid::new_v4().to_string(),
    };
    let instance = Runtime {
        profile: profile.to_owned(),
        port,
        protocol: PROTOCOL,
        schema: SCHEMA_VERSION,
        pid: process.pid,
        proc_start: process.proc_start,
        pid_domain: process.pid_domain,
        instance_id,
        started_at: oab_store::now_ms(),
        admin_token: Uuid::new_v4().to_string(),
        sha256,
        binary,
        version: env!("CARGO_PKG_VERSION").into(),
        database,
        database_id,
        settings,
    };
    // Validate serialization and file access while the old schema is untouched.
    serde_json::to_vec(&instance)?;
    drop(tempfile::NamedTempFile::new_in(hub::profile_dir())?);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let listener = runtime.block_on(bind(port))?;
    // BridgeStore holds the canonical writer lease through final runtime drop.
    // Only the coordinator behind an explicit `oab up` may migrate. Whatever else
    // starts this executable may do so unasked, and may kill it halfway.
    let store = Arc::new(
        (if cli.no_migrate || cli.launch_id.is_none() {
            BridgeStore::open_current(&instance.database).map_err(|error| {
                if !error.is::<MigrationRequired>() {
                    return error;
                }
                let command = hub::up_command(&instance.binary, &instance.sha256, port, &instance.database);
                anyhow!("{error}. A person has to run this once; it backs the database up first:\n{command}")
            })
        } else {
            BridgeStore::open(&instance.database)
        })
        .with_context(|| format!("open Hub database {}", instance.database.display()))?,
    );
    let result = runtime.block_on(run(cli, instance, listener, Arc::clone(&store), direct));
    drop(runtime);
    drop(store);
    result
}

async fn bind(port: u16) -> Result<TcpListener> {
    // Windows may need a short interval to retire the previous listener.
    // Never open the database if another program continues to own the port.
    for delay in [25, 75, 150, 300] {
        match bind_once(port) {
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                tokio::time::sleep(Duration::from_millis(delay)).await
            }
            result => return Ok(result?),
        }
    }
    bind_once(port).with_context(|| format!("reserve 127.0.0.1:{port} before SQLite migration"))
}

fn bind_once(port: u16) -> io::Result<TcpListener> {
    let socket = TcpSocket::new_v4()?;
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        use windows_sys::Win32::Networking::WinSock::{
            setsockopt, WSAGetLastError, SOCKET, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
        };
        let exclusive = 1i32;
        // No wildcard or second Windows binding may share the selected endpoint.
        if unsafe {
            setsockopt(
                socket.as_raw_socket() as SOCKET,
                SOL_SOCKET,
                SO_EXCLUSIVEADDRUSE,
                (&exclusive as *const i32).cast(),
                std::mem::size_of_val(&exclusive) as i32,
            )
        } != 0
        {
            return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
        }
    }
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    socket.bind(addr)?;
    socket.listen(1024)
}

async fn wait_for_activation(id: &str) -> Result<()> {
    let (tx, rx) = oneshot::channel();
    // A dedicated blocking stdin read never stalls runtime shutdown. Parent
    // death closes this pipe; no on-disk reservation needs to be repaired.
    std::thread::spawn(move || {
        let mut line = String::new();
        let read = io::stdin().lock().take(80).read_line(&mut line);
        let _ = tx.send(read.map(|_| line));
    });
    let line = tokio::time::timeout(Duration::from_secs(12), rx)
        .await
        .context("coordinator timed out")???;
    ensure!(
        line == format!("activate {id}\n"),
        "coordinator left before activation"
    );
    Ok(())
}

async fn run(
    cli: Cli,
    instance: Runtime,
    listener: TcpListener,
    store: Arc<BridgeStore>,
    direct: Option<(fs::File, fs::File)>,
) -> Result<()> {
    let (tx, rx) = mpsc::unbounded_channel();
    let isolated = cli
        .isolated_root
        .or_else(|| (hub::profile_name() != DEFAULT_PROFILE).then(hub::profile_dir));
    let cfg = &instance.settings;
    let state = match isolated {
        Some(root) => AppState::new_isolated(store, tx, root),
        None => AppState::new_with_tailscale(
            store,
            tx,
            TailscaleConfig {
                enabled: !cfg.no_tailscale,
                peer_port: cfg.peer_port.unwrap_or(instance.port),
                allow_tags: cfg.allow_tags.clone(),
                allow_all_tailnet: cfg.allow_tailnet,
                tailscale_bin: cfg.tailscale_bin.clone(),
            },
        ),
    };
    admin::prepare(&state, instance)?;
    let server = oab_server::serve_listener(Arc::clone(&state), rx, listener);
    tokio::pin!(server);
    if let Some(id) = cli.launch_id {
        tokio::select! {
            biased;
            _ = admin::closing_signal(&state) => return Ok(()),
            result=&mut server=>return result,
            approved=wait_for_activation(&id)=>approved?,
        }
    }
    if !admin::activate(&state)? {
        return Ok(());
    }
    drop(direct);
    server.await
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn package_preflight_and_child_share_the_same_cli_contract() {
        Cli::command().debug_assert();
        let args = [
            "oab-server",
            "--headless",
            "--host",
            "127.0.0.1",
            "--profile",
            "Dev",
            "--port",
            "5002",
            "--expected-sha256",
            "digest",
            "--db",
            "temporary.sqlite",
        ];
        let probe = Cli::try_parse_from(args.into_iter().chain(["--check-config"])).unwrap();
        assert!(probe.check_config);
        assert_eq!(
            Cli::try_parse_from(["oab-server", "--profile=-dev", "--port", "5002"])
                .unwrap()
                .profile,
            "-dev"
        );
        assert_eq!(probe.port, Some(5002));
        let settings = Settings {
            no_tailscale: true,
            ..Default::default()
        };
        let raw = serde_json::to_string(&settings).unwrap();
        let child = Cli::try_parse_from(args.into_iter().chain([
            "--settings-json",
            &raw,
            "--no-migrate",
            "--launch-id",
            "instance",
        ]))
        .unwrap();
        assert!(child.no_migrate);
        assert_eq!(child.settings().unwrap(), settings);
        assert_eq!(child.db, probe.db);
        assert_eq!(child.profile, probe.profile);
        assert!(Cli::try_parse_from(["oab-server", "--launch-id", "unpaired"]).is_err());
    }
}
