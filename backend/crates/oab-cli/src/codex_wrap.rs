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
use oab_connectors::codex::{codex_binding_path, initialize_codex_ws};
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use oab_sys::proc_tree::state_dir;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message as WsMsg;

fn pick_free_port() -> Result<u16> {
    let l = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(l.local_addr()?.port())
}

async fn thread_rpc(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    id: u64,
    method: &str,
    params: Value,
) -> Result<Value> {
    ws.send(WsMsg::Text(json!({"id":id,"method":method,"params":params}).to_string().into())).await?;
    while let Some(frame) = ws.next().await {
        let WsMsg::Text(raw) = frame? else { continue };
        let message: Value = serde_json::from_str(&raw)?;
        if message["id"].as_u64() != Some(id) { continue; }
        if let Some(error) = message.get("error") { anyhow::bail!("{method} failed: {error}"); }
        return message.get("result").cloned().with_context(|| format!("{method} returned no result"));
    }
    anyhow::bail!("app-server closed before {method} completed")
}

pub async fn cmd_wrap_codex(
    project: Option<PathBuf>,
    thread_id_opt: Option<String>,
    name_opt: Option<String>,
    extra_args: Vec<String>,
) -> Result<()> {
    #[cfg(windows)]
    let codex_bin = crate::launch::codex_for_wrap(project.as_deref())?;
    #[cfg(not(windows))]
    let codex_bin = PathBuf::from("codex");
    let base = crate::hub::backend_url(None)?;
    cmd_wrap_codex_using(
        project, thread_id_opt, name_opt, extra_args, &codex_bin,
        None,
        |cmd| {
            cmd.env("OAB_BACKEND_URL", &base)
                .env("OAB_PROFILE", oab_sys::hub::profile_name());
            Ok(())
        },
        |mut child, _, _| async move {
            let status = child.wait()?;
            anyhow::ensure!(status.success(), "codex exited with {status}");
            Ok(())
        },
    ).await
}

#[expect(clippy::too_many_arguments, reason = "Existing private wrapper mirrors explicit CLI inputs and its test hooks")]
pub(crate) async fn cmd_wrap_codex_using<F, Fut>(
    project: Option<PathBuf>,
    thread_id_opt: Option<String>,
    name_opt: Option<String>,
    extra_args: Vec<String>,
    codex_bin: &Path,
    known_native_ids: Option<&HashSet<String>>,
    configure: impl Fn(&mut Command) -> Result<()>,
    wait_interactive: F,
) -> Result<()>
where
    F: FnOnce(Child, String, ProcessOwner) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let require_new_uuid = known_native_ids.is_some();
    let project_path = project
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
        .display()
        .to_string();

    let port = pick_free_port()?;
    let ws_url = format!("ws://127.0.0.1:{port}");

    let mut app_cmd = Command::new(codex_bin);
    configure(&mut app_cmd)?;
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
    let headless = extra_args.iter().any(|a| a == "--headless");
    let bound_tid = tokio::time::timeout(Duration::from_secs(6), async {
        initialize_codex_ws(&mut ws).await?;
        let mut params = json!({"cwd":project_path});
        if let Some(tid) = &thread_id_opt { params["threadId"] = json!(tid); }
        params["config"] = {
            // Override only bridge routing fields for this thread. No inherited credentials,
            // extra environment values, or edits to account/project configuration.
            let mut config = serde_json::Map::new();
            config.insert("mcp_servers.open-agent-bridge.env.AGENT_BRIDGE_CODEX_WS_URL".into(), json!(ws_url));
            let oab_state_dir = oab_sys::proc_tree::base_state_dir();
            let oab_state_dir = if oab_state_dir.is_absolute() { oab_state_dir } else { std::env::current_dir()?.join(oab_state_dir) };
            config.insert("mcp_servers.open-agent-bridge.env.AGENT_BRIDGE_STATE_DIR".into(), json!(oab_state_dir));
            for (var, value) in app_cmd.get_envs() {
                if let (Some(var @ ("OAB_BACKEND_URL" | "OAB_PROFILE" | "AGENT_BRIDGE_IDENTITY")), Some(value)) = (var.to_str(), value.and_then(|v| v.to_str())) {
                    config.insert(format!("mcp_servers.open-agent-bridge.env.{var}"), json!(value));
                }
            }
            Value::Object(config)
        };
        let method = if thread_id_opt.is_some() { "thread/resume" } else { "thread/start" };
        let result = thread_rpc(&mut ws, 2, method, params).await?;
        let tid = result["thread"]["id"].as_str().filter(|s| !s.is_empty()).context("app-server returned no thread id")?;
        anyhow::ensure!(thread_id_opt.as_deref().is_none_or(|expected| expected == tid), "app-server resumed a different thread");
        if let Some(known_native_ids) = known_native_ids {
            let id = uuid::Uuid::parse_str(tid)
                .context("app-server did not give the launcher a fresh canonical UUID")?;
            anyhow::ensure!(
                thread_id_opt.is_none() && id.to_string() == tid,
                "app-server did not give the launcher a fresh canonical UUID"
            );
            anyhow::ensure!(
                !known_native_ids.iter().any(|known| uuid::Uuid::parse_str(known).is_ok_and(|known| known == id)),
                "Codex returned a previously registered session ID; refusing to save metadata or open it"
            );
        }
        if thread_id_opt.is_none() && !headless {
            // Codex does not attach a second client to a completely unpersisted thread.
            // Save only a thread we just started; never rename a resumed thread.
            let result = thread_rpc(&mut ws, 3, "thread/name/set",
                json!({"threadId":tid,"name":name_opt.as_deref().unwrap_or("OAB launch")})).await?;
            anyhow::ensure!(result.is_object(), "thread/name/set returned an invalid result");
        }
        Ok::<_, anyhow::Error>(tid.to_owned())
    }).await??;
    let binding_path = codex_binding_path(&ws_url, &state_dir());
    let parent = binding_path.parent().context("missing binding directory")?;
    std::fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    let mut rec = serde_json::to_value(&owner)?;
    rec.as_object_mut().unwrap().extend(json!({ "version":1, "client":"codex", "sessionId":bound_tid,
        "name":name_opt, "projectPath":project_path, "endpoint":ws_url, "strictHostBinding":require_new_uuid }).as_object().unwrap().clone());
    serde_json::to_writer(file.as_file_mut(), &rec)?;
    file.flush()?;
    let binding = file.into_temp_path().persist(&binding_path).map_err(|e| e.error);
    binding?;
    let _remove_on_exit = tempfile::TempPath::try_from_path(&binding_path)?;
    eprintln!(
        "✓ [oab wrap codex] app-server={ws_url} threadId={bound_tid} (binding: {})",
        binding_path.display()
    );

    if headless {
        let _ = tokio::signal::ctrl_c().await;
    } else {
        let mut tui_cmd = Command::new(codex_bin);
        configure(&mut tui_cmd)?;
        tui_cmd.args(["resume", &bound_tid, "--remote", &ws_url]);
        tui_cmd.args(extra_args)
            .current_dir(&project_path)
            .env("AGENT_BRIDGE_CODEX_WS_URL", &ws_url)
            .env("AGENT_BRIDGE_CODEX_THREAD_ID", &bound_tid);
        wait_interactive(tui_cmd.spawn()?, bound_tid, owner).await?;
        eprintln!("[oab wrap codex] interactive client exited");
    }

    Ok(())
}
