use anyhow::{Context, Result};
use command_group::{CommandGroup, GroupChild};
use oab_sys::proc_tree::ProcessOwner;
use std::io::Write;

struct AppServer(GroupChild);
impl Drop for AppServer {
    fn drop(&mut self) {
        if let Err(e) = self.0.kill() { eprintln!("[oab wrap codex] stopping app-server group: {e}"); }
        if let Err(e) = self.0.wait() { eprintln!("[oab wrap codex] reaping app-server group: {e}"); }
    }
}

use futures_util::{SinkExt, StreamExt};
use oab_connectors::codex::codex_binding_path;
use oab_sys::proc_tree::state_dir;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message as WsMsg;

fn pick_free_port() -> Result<u16> {
    let l = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(l.local_addr()?.port())
}

pub async fn cmd_wrap_codex(
    project: Option<PathBuf>,
    thread_id_opt: Option<String>,
    name_opt: Option<String>,
    extra_args: Vec<String>,
) -> Result<()> {
    let project_path = project
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
        .display()
        .to_string();

    let port = pick_free_port()?;
    let ws_url = format!("ws://127.0.0.1:{port}");

    let codex_bin = if cfg!(windows) { "codex.cmd" } else { "codex" };
    let mut app_cmd = std::process::Command::new(codex_bin);
    app_cmd
        .args(["app-server", "--listen", &ws_url])
        .current_dir(&project_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        app_cmd.creation_flags(0x08000000);
    }
    let mut group = app_cmd.group();
    #[cfg(windows)]
    group.kill_on_drop(true);
    let mut app = AppServer(group.spawn()?);
    let owner = ProcessOwner::capture(app.0.id()).context("app-server exited during startup")?;
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            if let Some(status) = app.0.inner().try_wait()? { anyhow::bail!("app-server exited with {status}"); }
            match tokio_tungstenite::connect_async(&ws_url).await {
                Ok(connection) => return Ok(connection),
                Err(tokio_tungstenite::tungstenite::Error::Io(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused =>
                    tokio::time::sleep(Duration::from_millis(100)).await,
                Err(e) => return Err(anyhow::Error::from(e)),
            }
        }
    }).await??;
    let owner = oab_sys::proc_tree::listener_in_tree(port, owner)?;
    let bound_tid = tokio::time::timeout(Duration::from_secs(6), async {
        for (id, method, params) in [
            (1, "initialize", json!({"clientInfo":{"name":"open-agent-bridge","version":env!("CARGO_PKG_VERSION")}})),
            (2, if thread_id_opt.is_some() { "thread/resume" } else { "thread/start" },
                match &thread_id_opt { Some(tid) => json!({"threadId":tid,"cwd":project_path}), None => json!({"cwd":project_path}) }),
        ] {
            ws.send(WsMsg::Text(json!({"id":id,"method":method,"params":params}).to_string().into())).await?;
            while let Some(frame) = ws.next().await {
                let WsMsg::Text(raw) = frame? else { continue };
                let message: Value = serde_json::from_str(&raw)?;
                if message["id"].as_u64() != Some(id) { continue; }
                if let Some(e) = message.get("error") { anyhow::bail!("{method} failed: {e}"); }
                if id == 2 {
                    let tid = message["result"]["thread"]["id"].as_str().filter(|s| !s.is_empty()).context("app-server returned no thread id")?;
                    anyhow::ensure!(thread_id_opt.as_deref().is_none_or(|expected| expected==tid), "app-server resumed a different thread");
                    return Ok(tid.to_owned());
                }
                break;
            }
        }
        anyhow::bail!("app-server closed before confirming the thread")
    }).await??;
    let binding_path = codex_binding_path(&ws_url, &state_dir());
    let parent = binding_path.parent().context("missing binding directory")?;
    std::fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    let mut rec = serde_json::to_value(owner)?;
    rec.as_object_mut().unwrap().extend(json!({ "version":1, "client":"codex", "sessionId":bound_tid,
        "name":name_opt, "projectPath":project_path, "endpoint":ws_url }).as_object().unwrap().clone());
    serde_json::to_writer(file.as_file_mut(), &rec)?;
    file.flush()?;
    let binding = file.into_temp_path().persist(&binding_path).map_err(|e| e.error);
    binding?;
    let _remove_on_exit = tempfile::TempPath::try_from_path(&binding_path)?;
    eprintln!(
        "✓ [oab wrap codex] app-server={ws_url} threadId={bound_tid} (binding: {})",
        binding_path.display()
    );

    // Spawn interactive `codex resume <thread_id>` unless user passed `--headless`
    let headless = extra_args.iter().any(|a| a == "--headless");
    if headless {
        let _ = tokio::signal::ctrl_c().await;
    } else {
        let mut tui_cmd = std::process::Command::new(codex_bin);
        tui_cmd
            .args(["resume", &bound_tid])
            .args(extra_args)
            .current_dir(&project_path)
            .env("AGENT_BRIDGE_CODEX_WS_URL", &ws_url)
            .env("AGENT_BRIDGE_CODEX_THREAD_ID", &bound_tid);
        let status = tui_cmd.status()?;
        anyhow::ensure!(status.success(), "codex exited with {status}");
        eprintln!("[oab wrap codex] codex exited with {status}");
    }

    Ok(())
}
