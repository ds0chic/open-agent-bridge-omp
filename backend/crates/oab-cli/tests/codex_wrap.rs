#![cfg(target_os = "linux")]

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{fs, io::Write, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tokio::process::Command;
use tokio_tungstenite::tungstenite::Message;

const NEW: &str = "01901234-abcd-7678-babc-01901234abcd";
const OLD: &str = "01909876-abcd-7678-babc-01909876abcd";

// Run only as the fake codex app-server. Record every received RPC before replying.
#[tokio::test]
async fn fixture_app_server() {
    let Ok(endpoint) = std::env::var("FIXTURE_ENDPOINT") else {
        return;
    };
    let dir = std::env::current_dir().unwrap();
    let address = endpoint.strip_prefix("ws://127.0.0.1:").unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener =
            tokio::net::TcpListener::bind(("127.0.0.1", address.parse::<u16>().unwrap()))
                .await
                .unwrap();
        let mut socket = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let mut log = fs::File::create(dir.join("rpc")).unwrap();
        while let Some(Ok(Message::Text(raw))) = socket.next().await {
            let req: Value = serde_json::from_str(&raw).unwrap();
            writeln!(log, "{raw}").unwrap();
            let result = match req["method"].as_str().unwrap() {
                "initialize" => json!({"serverName":"wrap fixture"}),
                "initialized" => continue,
                "thread/start" => json!({"thread":{"id":NEW}}),
                "thread/resume" => json!({"thread":{"id":req["params"]["threadId"]}}),
                "thread/name/set" => json!({}),
                other => panic!("unexpected RPC: {other}"),
            };
            socket
                .send(Message::Text(
                    json!({"id":req["id"],"result":result}).to_string().into(),
                ))
                .await
                .unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn standalone_new_joins_owned_endpoint_after_save() {
    check(false, false).await;
}
#[tokio::test]
async fn standalone_existing_joins_owned_endpoint_without_rename() {
    check(true, false).await;
}
#[tokio::test]
async fn standalone_headless_publishes_binding_without_tui_or_rename() {
    check(false, true).await;
}

async fn check(existing: bool, headless: bool) {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mock = dir.join("codex");
    fs::write(
        &mock,
        r#"#!/bin/sh
set -eu
if [ "$1" = app-server ]; then
    printf '%s\n' "$@" > app-argv
    export FIXTURE_ENDPOINT="$3"
    exec "$FIXTURE_TEST_EXE" --exact fixture_app_server
fi
printf '%s\n' "$@" > tui-argv
printf '%s\n' "$AGENT_BRIDGE_CODEX_WS_URL" "$AGENT_BRIDGE_CODEX_THREAD_ID" > tui-env
cp "$AGENT_BRIDGE_STATE_DIR"/sessions/codex-*.json binding
"#,
    )
    .unwrap();
    fs::set_permissions(mock, fs::Permissions::from_mode(0o700)).unwrap();
    let state = dir.join("state");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oab"));
    cmd.env_clear()
        .env(
            "PATH",
            std::env::join_paths([dir, Path::new("/usr/bin")]).unwrap(),
        )
        .env("HOME", dir)
        .env("FIXTURE_TEST_EXE", std::env::current_exe().unwrap())
        .env("AGENT_BRIDGE_STATE_DIR", &state)
        .env("OAB_PROFILE", "default")
        .env("OAB_BACKEND_URL", "http://127.0.0.1:54321")
        .env("TEST_UNRELATED", "must-not-be-in-rpc")
        .current_dir(dir)
        .args(["wrap", "codex", "--name", "Fixture alias"]);
    if existing {
        cmd.args(["--thread-id", OLD]);
    }
    cmd.args([
        "--",
        if headless {
            "--headless"
        } else {
            "--no-alt-screen"
        },
    ]);
    let mut child = cmd.kill_on_drop(true).spawn().unwrap();
    if headless {
        // Wait for the binding and Tokio's SIGINT handler (no timing-only Ctrl-C race).
        let pid = child.id().unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(child.try_wait().unwrap().is_none(), "headless exited early");
                let binding = fs::read_dir(state.join("sessions"))
                    .ok()
                    .and_then(|mut entries| {
                        entries.find_map(|e| {
                            e.ok()
                                .map(|e| e.path())
                                .filter(|p| p.extension().is_some_and(|e| e == "json"))
                        })
                    });
                let sigint = fs::read_to_string(format!("/proc/{pid}/status"))
                    .unwrap()
                    .lines()
                    .find_map(|l| {
                        l.strip_prefix("SigCgt:")
                            .and_then(|v| u64::from_str_radix(v.trim(), 16).ok())
                    })
                    .unwrap()
                    & 2
                    != 0;
                if let (Some(binding), true) = (binding, sigint) {
                    fs::copy(binding, dir.join("binding")).unwrap();
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(Command::new("/usr/bin/kill")
            .args(["-INT", &pid.to_string()])
            .status()
            .await
            .unwrap()
            .success());
    }
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "{status}");
    let argv = fs::read_to_string(dir.join("app-argv")).unwrap();
    let argv: Vec<_> = argv.lines().collect();
    let endpoint = argv[2];
    assert!(endpoint.starts_with("ws://127.0.0.1:"));
    assert_eq!(argv, ["app-server", "--listen", endpoint]);
    let tid = if existing { OLD } else { NEW };
    let bind: Value = serde_json::from_slice(&fs::read(dir.join("binding")).unwrap()).unwrap();
    assert_eq!(bind["endpoint"], endpoint);
    assert_eq!(bind["sessionId"], tid);
    assert_eq!(bind["strictHostBinding"], false);
    assert!(!oab_connectors::codex::codex_binding_path(endpoint, &state).exists());
    let log = fs::read_to_string(dir.join("rpc")).unwrap();
    let calls: Vec<Value> = log
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let method = if existing {
        "thread/resume"
    } else {
        "thread/start"
    };
    let mut expected = vec!["initialize", "initialized", method];
    if !existing && !headless {
        expected.push("thread/name/set");
    }
    assert_eq!(
        calls
            .iter()
            .map(|c| c["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    let params = &calls[2]["params"];
    assert_eq!(
        params.get("threadId").and_then(Value::as_str),
        existing.then_some(OLD)
    );
    assert_eq!(
        params["config"],
        json!({
            "mcp_servers.open-agent-bridge.env.AGENT_BRIDGE_CODEX_WS_URL":endpoint,
            "mcp_servers.open-agent-bridge.env.AGENT_BRIDGE_STATE_DIR":state,
            "mcp_servers.open-agent-bridge.env.OAB_PROFILE":"default",
            "mcp_servers.open-agent-bridge.env.OAB_BACKEND_URL":"http://127.0.0.1:54321",
        })
    );
    if !existing && !headless {
        assert_eq!(
            calls[3]["params"],
            json!({"threadId":NEW,"name":"Fixture alias"})
        );
    }
    if headless {
        assert!(!dir.join("tui-argv").exists());
    } else {
        assert_eq!(
            fs::read_to_string(dir.join("tui-argv"))
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            ["resume", tid, "--remote", endpoint, "--no-alt-screen"]
        );
        assert_eq!(
            fs::read_to_string(dir.join("tui-env"))
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            [endpoint, tid]
        );
    }
}
