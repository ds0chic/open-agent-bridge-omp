#![cfg_attr(windows, windows_subsystem = "windows")]

mod api_client;
mod delivery;
mod refresh;
mod state;
mod timeline;
#[cfg(feature = "rune-ui")]
#[path = "rune_ui/mod.rs"]
mod ui;
#[cfg(not(feature = "rune-ui"))]
mod ui;
#[cfg(not(feature = "rune-ui"))]
mod legacy;
#[cfg(feature = "rune-ui")]
mod rune_app;
mod worker;

use anyhow::Result;
use api_client::spawn_ws_watcher;
use refresh::run_self_check;
use state::{ActiveModal, PanelState, PrimaryView, UiAction};
use std::sync::{Arc, OnceLock};
use tokio::sync::{mpsc, watch};
use worker::spawn_worker;

type WakeCallback = Arc<dyn Fn() + Send + Sync>;
type WakeSlot = Arc<OnceLock<WakeCallback>>;

struct CliArgs {
    backend_url: String,
    identity: String,
    explicit_identity: bool,
    self_check: bool,
    dark_mode: bool,
    initial_view: PrimaryView,
    screenshot_out: Option<String>,
}

fn parse_args() -> Result<CliArgs> {
    let mut backend_url = None;
    let mut profile = std::env::var("OAB_PROFILE").unwrap_or_else(|_| "default".into());
    let mut port = None;
    let mut identity = std::env::var("AGENT_BRIDGE_IDENTITY")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "global".into());
    let mut explicit_identity = false;
    let mut self_check = false;
    let mut dark_mode = true;
    let mut initial_view = PrimaryView::Workspace;
    let mut screenshot_out = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--backend-url" | "--registry-url" => {
                backend_url = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("缺少 Hub 地址"))?,
                );
            }
            "--profile" => {
                profile = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("缺少 profile 名称"))?;
            }
            "--port" => {
                port = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("缺少 Hub 端口"))?
                        .parse::<u16>()?,
                );
            }
            s if s.starts_with("--profile=") => profile = s[10..].to_owned(),
            s if s.starts_with("--port=") => port = Some(s[7..].parse::<u16>()?),
            s if s.starts_with("--backend-url=") => backend_url = Some(s[14..].to_owned()),
            s if s.starts_with("--identity=") => {
                identity = s[11..].to_owned();
                explicit_identity = true;
            }
            "--identity" => {
                identity = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("缺少 identity"))?;
                explicit_identity = true;
            }
            "--self-check" => {
                self_check = true;
            }
            "--theme" => {
                if let Some(val) = args.next() {
                    dark_mode = !val.eq_ignore_ascii_case("light");
                }
            }
            "--view" => {
                if let Some(val) = args.next() {
                    initial_view = match val.to_ascii_lowercase().as_str() {
                        "matrix" | "sessions" => PrimaryView::Matrix,
                        "connectors" | "setup" => PrimaryView::Connectors,
                        _ => PrimaryView::Workspace,
                    };
                }
            }
            "--screenshot-out" => {
                if let Some(val) = args.next() {
                    screenshot_out = Some(val);
                }
            }
            _ => {}
        }
    }
    anyhow::ensure!(!identity.trim().is_empty(), "缺少 identity");
    oab_sys::hub::select_profile(&profile)?;
    if oab_sys::hub::profile_name() == "default" && backend_url.is_none() && port.is_none() {
        backend_url = oab_protocol::configured_backend_url();
        if backend_url.is_none() {
            port = std::env::var("OAB_PORT")
                .ok()
                .map(|p| p.parse())
                .transpose()?;
        }
    }
    let backend_url = oab_sys::hub::resolve_backend(backend_url, port)?;
    Ok(CliArgs {
        backend_url: api_client::normalize_backend_url(&backend_url),
        identity,
        explicit_identity,
        self_check,
        dark_mode,
        initial_view,
        screenshot_out,
    })
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    if args.self_check {
        return rt.block_on(run_self_check(&args.backend_url, &args.identity));
    }

    #[cfg(feature = "rune-ui")]
    return rune_app::run(args, rt);
    #[cfg(not(feature = "rune-ui"))]
    return legacy::run(args, rt);
}
