use reqwest::Client;
use serde_json::json;
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

struct ServerProcess(Child);

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if let Ok(None) = self.0.try_wait() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn start_server(root: &TempDir, sibling_cli: bool) -> (ServerProcess, String, PathBuf) {
    let bin_dir = root.path().join("bin");
    let cwd = root.path().join("cwd");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(root.path().join("isolated")).unwrap();
    let server_bin = bin_dir.join(if cfg!(windows) { "oab-server.exe" } else { "oab-server" });
    fs::copy(env!("CARGO_BIN_EXE_oab-server"), &server_bin).unwrap();
    if sibling_cli {
        fs::write(bin_dir.join(if cfg!(windows) { "oab.exe" } else { "oab" }), b"test executable path").unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = fs::metadata(&server_bin).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&server_bin, permissions).unwrap();
    }

    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    let child = Command::new(server_bin)
        .args(["--host", "127.0.0.1", "--port", &port.to_string()])
        .arg("--db")
        .arg(root.path().join("hub.sqlite"))
        .arg("--isolated-root")
        .arg(root.path().join("isolated"))
        .current_dir(&cwd)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    (ServerProcess(child), format!("http://127.0.0.1:{port}"), cwd)
}

async fn wait_ready(server: &mut ServerProcess, base: &str, client: &Client) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            panic!("oab-server exited before readiness: {status}");
        }
        if client.get(format!("{base}/health")).send().await.is_ok() {
            return;
        }
        assert!(Instant::now() < deadline, "oab-server did not become ready");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn setup_refuses_when_sibling_oab_binary_is_missing_without_writing_config() {
    let root = tempfile::tempdir().unwrap();
    let (mut server, base, _) = start_server(&root, false);
    let client = Client::new();
    wait_ready(&mut server, &base, &client).await;
    let project = root.path().join("project");
    fs::create_dir_all(&project).unwrap();

    let response = client
        .post(format!("{base}/api/v1/harnesses/codex/setup"))
        .json(&json!({ "projectPath": project.to_string_lossy() }))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    assert_eq!(status, 500, "setup accepted a missing oab CLI: {body}");
    assert!(!project.join(".codex/config.toml").exists());
}

#[tokio::test]
async fn setup_over_http_mcp_writes_claude_config_with_sibling_cli() {
    let root = tempfile::tempdir().unwrap();
    let (mut server, base, _) = start_server(&root, true);
    let client = Client::new();
    wait_ready(&mut server, &base, &client).await;
    let project = root.path().join("project");
    fs::create_dir_all(&project).unwrap();

    let response: serde_json::Value = client
        .post(format!("{base}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "manage_connectors",
                "arguments": {
                    "action": "setup",
                    "harness": "claude",
                    "projectPath": project.to_string_lossy()
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["result"]["isError"], true, "{response}");
    let text = response["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(text.contains("oab setup claude"), "{response}");
    assert!(!project.join(".mcp.json").exists());

    let rest = client
        .post(format!("{base}/api/v1/harnesses/claude/setup"))
        .json(&json!({ "projectPath": project.to_string_lossy() }))
        .send()
        .await
        .unwrap();
    assert_eq!(rest.status().as_u16(), 200);
    assert!(project.join(".mcp.json").exists());
}

#[tokio::test]
async fn setup_requires_an_explicit_project_path_for_codex() {
    let root = tempfile::tempdir().unwrap();
    let (mut server, base, cwd) = start_server(&root, true);
    let client = Client::new();
    wait_ready(&mut server, &base, &client).await;

    let response = client
        .post(format!("{base}/api/v1/harnesses/codex/setup"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    assert_eq!(status, 400, "setup accepted an implicit working directory: {body}");
    assert!(!cwd.join(".codex/config.toml").exists());
}
