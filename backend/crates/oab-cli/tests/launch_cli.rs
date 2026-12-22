use std::process::Command;

#[test]
fn launch_is_an_explicit_cli_without_remote_or_provider_arguments() {
    let cli = env!("CARGO_BIN_EXE_oab");
    let help = Command::new(cli)
        .args(["launch", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    let text = String::from_utf8_lossy(&help.stdout);
    assert!(text.contains("codex") && text.contains("omp") && !text.contains("antigravity"));
    for args in [
        vec!["launch", "antigravity"],
        vec!["launch", "omp", "--backend-url", "http://127.0.0.1:4999"],
        vec!["launch", "omp", "--", "--resume", "old-session"],
        vec!["launch", "claude", "--cwd", "project"],
        vec!["launch", "omp", "--isolated"],
        vec!["launch", "omp", "--isolated"],
    ] {
        let result = Command::new(cli).args(args).output().unwrap();
        assert!(!result.status.success());
    }
    let unsupported = Command::new(cli)
        .args(["launch", "opencode"])
        .output()
        .unwrap();
    assert!(!unsupported.status.success());
    assert!(String::from_utf8_lossy(&unsupported.stderr).contains("shared profile cannot prove"));
    let grok = Command::new(cli).args(["launch", "grok"]).output().unwrap();
    assert!(!grok.status.success());
    assert!(
        String::from_utf8_lossy(&grok.stderr).contains("shared leader owns session registrations")
    );
    let grok = Command::new(cli).args(["launch", "grok"]).output().unwrap();
    assert!(!grok.status.success());
    assert!(
        String::from_utf8_lossy(&grok.stderr).contains("shared leader owns session registrations")
    );
}

#[test]
fn non_terminal_launch_stops_before_contacting_hub_or_starting_an_adapter() {
    let result = Command::new(env!("CARGO_BIN_EXE_oab"))
        .args(["launch", "omp"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("interactively in a local terminal"));
}

#[test]
fn omp_cli_advertises_install_extension_and_rejects_parent_owner() {
    let cli = env!("CARGO_BIN_EXE_oab");
    let help = Command::new(cli).args(["omp", "--help"]).output().unwrap();
    assert!(help.status.success(), "{:?}", help.stderr);
    assert!(String::from_utf8_lossy(&help.stdout).contains("install-extension"));

    let obsolete = Command::new(cli)
        .args(["omp", "parent-owner"])
        .output()
        .unwrap();
    assert_eq!(obsolete.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&obsolete.stderr).contains("parent-owner"));
}

#[cfg(target_os = "linux")]
#[test]
fn omp_launch_waits_for_the_fresh_child_id_not_a_stale_registration() {
    assert_verified_launch("omp");
}

#[cfg(target_os = "linux")]
#[test]
fn claude_launch_proves_its_generated_exact_session_id() {
    assert_verified_launch("claude");
}

#[cfg(target_os = "linux")]
#[test]
fn codex_launch_verifies_the_exact_new_thread_created_by_app_server() {
    assert_verified_launch("codex");
}

#[cfg(target_os = "linux")]
#[test]
fn codex_launch_does_not_open_or_report_registration_when_fresh_save_fails() {
    verify_launch("codex", MockCodex::FailSave);
}

#[cfg(target_os = "linux")]
#[test]
fn codex_launch_rejects_a_known_thread_before_any_metadata_write_or_tui() {
    verify_launch("codex", MockCodex::ExistingThread);
}

#[cfg(target_os = "linux")]
#[test]
fn opencode_launch_preflights_and_opens_only_a_private_profile() {
    assert_verified_launch("opencode");
}

#[cfg(target_os = "linux")]
#[test]
fn fake_codex_app_server() {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use tokio_tungstenite::tungstenite::Message;
    let Ok(ws) = std::env::var("OAB_TEST_APP_SERVER_WS") else {
        return;
    };
    let addr = ws
        .strip_prefix("ws://127.0.0.1:")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", addr))
                .await
                .unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let init: Value =
                serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(init["method"], "initialize");
            assert!(init["id"].is_u64());
            ws.send(Message::Text(
                json!({"id":init["id"],"result":{"serverName":"strict test app-server"}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            let notification: Value =
                serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(notification, json!({"method":"initialized"}));
            let start: Value =
                serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(start["method"], "thread/start");
            assert!(start.get("params").unwrap().get("threadId").is_none());
            let commands = start["params"]["config"]
                .as_object()
                .expect("per-thread MCP configuration");
            assert_eq!(
                commands["mcp_servers.open-agent-bridge.env.AGENT_BRIDGE_CODEX_WS_URL"],
                std::env::var("OAB_TEST_APP_SERVER_WS").unwrap()
            );
            assert_eq!(
                commands.len(),
                5,
                "no broader app-server environment override"
            );
            assert_eq!(
                commands["mcp_servers.open-agent-bridge.env.AGENT_BRIDGE_IDENTITY"],
                "test"
            );
            assert_eq!(
                commands["mcp_servers.open-agent-bridge.env.OAB_PROFILE"],
                "default"
            );
            for key in ["OAB_BACKEND_URL", "AGENT_BRIDGE_STATE_DIR"] {
                assert_eq!(
                    commands[&format!("mcp_servers.open-agent-bridge.env.{key}")],
                    std::env::var(key).unwrap()
                );
            }
            let fixture = std::path::PathBuf::from(std::env::var_os("OAB_TEST_FIXTURE").unwrap());
            let existing_thread = std::env::var_os("OAB_TEST_EXISTING_CODEX_THREAD").is_some();
            if existing_thread {
                std::fs::write(fixture.with_extension("existing-thread"), "").unwrap();
            }
            let result = json!({"thread":{"id":std::env::var("OAB_TEST_EXACT_TID").unwrap()}});
            ws.send(Message::Text(
                json!({"id":start["id"],"result":result}).to_string().into(),
            ))
            .await
            .unwrap();
            if existing_thread {
                while let Some(Ok(message)) = ws.next().await {
                    if message.is_text() {
                        std::fs::write(fixture.with_extension("unexpected-write"), "").unwrap();
                        panic!("stale thread must not receive any post-start RPC");
                    }
                }
                return;
            }
            let name: Value =
                serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(name["method"], "thread/name/set");
            assert_eq!(
                name["params"],
                json!({
                    "threadId":std::env::var("OAB_TEST_EXACT_TID").unwrap(),
                    "name":"OAB launch"
                })
            );
            let failed = std::env::var_os("OAB_TEST_FAIL_CODEX_SAVE").is_some();
            std::fs::write(
                fixture.with_extension(if failed { "save-failed" } else { "saved" }),
                "",
            )
            .unwrap();
            let reply = if failed {
                json!({"id":name["id"],"error":{"code":-32000,"message":"test metadata refused"}})
            } else {
                json!({"id":name["id"],"result":{}})
            };
            ws.send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
            // Keep the fake app-server owner current while the TUI registers.
            let _ = ws.next().await;
            let _ = ws.next().await;
        });
}

#[cfg(target_os = "linux")]
fn assert_verified_launch(adapter: &'static str) {
    verify_launch(adapter, MockCodex::Success);
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
enum MockCodex {
    Success,
    FailSave,
    ExistingThread,
}

#[cfg(target_os = "linux")]
fn verify_launch(adapter: &'static str, codex_mode: MockCodex) {
    use serde_json::json;
    use std::fs;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::time::{Duration, Instant};

    // The CI image has util-linux script. Keep the pure verification, parser and lock tests
    // portable; if the PTY helper is absent, this Linux-only integration test does not apply.
    if !Path::new("/usr/bin/script").is_file() {
        eprintln!("Skipping PTY integration fixture: /usr/bin/script is unavailable");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let bin = temp.path().join("bin");
    fs::create_dir(&bin).unwrap();
    let project = temp.path().join("workspace");
    fs::create_dir(&project).unwrap();
    let fixture = temp.path().join("fake-registration");
    let mock = bin.join(adapter);
    let arguments = match adapter {
        "omp" | "claude" => {
            r#"
test "$#" -eq 2 && test "$1" = --session-id
"#
        }
        "codex" => {
            r#"
if [ "$1" = "app-server" ]; then
    test "$#" -eq 3 && test "$2" = "--listen"
    export OAB_TEST_APP_SERVER_WS="$3"
    printf '%s\n' "$$" > "$OAB_TEST_FIXTURE.owner"
    exec "$OAB_TEST_EXE" --exact fake_codex_app_server
fi
test "$#" -ge 4 && test "$1" = resume && test "$2" = "$OAB_TEST_EXACT_TID"
test "$3" = --remote && test "$4" = "$AGENT_BRIDGE_CODEX_WS_URL"
test "$AGENT_BRIDGE_CODEX_THREAD_ID" = "$OAB_TEST_EXACT_TID"
test -f "$OAB_TEST_FIXTURE.saved"
read -r OAB_TEST_REGISTRANT < "$OAB_TEST_FIXTURE.owner"
"#
        }
        "opencode" => {
            r#"
if [ "$1" = "--help" ]; then
    printf 'usage: opencode --standalone\n'
    exit 0
fi
if [ "$1" = "debug" ] && [ "$2" = "paths" ]; then
    case "$3" in
        data) printf '%s\n' "$XDG_DATA_HOME/opencode" ;;
        db) printf '%s\n' "$OPENCODE_DB" ;;
        *) exit 9 ;;
    esac
    exit 0
fi
test "$#" -eq 1 && test "$1" = --standalone
test "$OPENCODE_DB" = "$XDG_DATA_HOME/opencode/oab-session.db"
test ! -e "$XDG_DATA_HOME/opencode/auth.json"
test ! -e "$OPENCODE_DB"
printf 'SQLite format 3\000' > "$OPENCODE_DB"
set -- native "$OAB_TEST_EXACT_TID"
"#
        }
        _ => panic!("unknown fixture adapter"),
    };
    let common = r#"
test "$AGENT_BRIDGE_IDENTITY" = test
printf '%s %s\n' "${OAB_TEST_REGISTRANT:-$$}" "$2" > "$OAB_TEST_FIXTURE"
# Bounded: wait for the test server to supply the exact registration.
i=0
while [ ! -f "$OAB_TEST_FIXTURE.done" ]; do
    sleep 0.05
    i=$((i + 1))
    test "$i" -lt 200
done
sleep 1
"#;
    fs::write(&mock, format!("#!/bin/sh\nset -eu\n{arguments}{common}")).unwrap();
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700)).unwrap();

    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let server_fixture = fixture.clone();
    let exact_tid = uuid::Uuid::new_v4().to_string();
    let previous_native_id = if matches!(codex_mode, MockCodex::ExistingThread) {
        exact_tid.to_uppercase()
    } else {
        "old-thread".to_owned()
    };
    let server = std::thread::spawn(move || {
        let stop = Instant::now() + Duration::from_secs(9);
        let mut sent_fresh = false;
        let mut stale_polls = 0;
        let mut baseline_seen = false;
        loop {
            if sent_fresh
                || server_fixture.with_extension("finished").is_file()
                || Instant::now() >= stop
            {
                return (sent_fresh, stale_polls);
            }
            let (mut socket, _) = match listener.accept() {
                Ok(result) => result,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(e) => panic!("{e}"),
            };
            socket
                .set_read_timeout(Some(Duration::from_secs(1)))
                .unwrap();
            let mut bytes = Vec::new();
            loop {
                let mut buf = [0; 1024];
                let n = socket.read(&mut buf).unwrap();
                bytes.extend_from_slice(&buf[..n]);
                if n == 0 || bytes.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let req = String::from_utf8(bytes).unwrap();
            let row = |id, sid: &str, pid| {
                json!({
                    "agentId": id, "name": "fake fixture", "identity": "test",
                    "entryType": "client", "sessionStatus": "bound", "pid": pid,
                    "healthy": true, "wsConnected": true, "lastHeartbeat": 100,
                    "session": {"id": sid, "client": adapter},
                })
            };
            let response = if req.starts_with("GET /health ") {
                json!({"status":"ok", "product":"open-agent-bridge", "protocolMajor":2})
            } else {
                if !baseline_seen {
                    assert!(req.starts_with("GET /agents?identity=test "), "{req}");
                    baseline_seen = true;
                } else {
                    assert!(
                        req.starts_with("GET /agents?identity=test&transport=ws "),
                        "{req}"
                    );
                    assert!(
                        matches!(codex_mode, MockCodex::Success),
                        "failed launches must not start polling"
                    );
                }
                let snapshot = fs::read_to_string(&server_fixture).unwrap_or_default();
                if snapshot.split_whitespace().count() == 2 {
                    let mut record = snapshot.split_whitespace();
                    let pid = record.next().unwrap().parse::<u32>().unwrap();
                    let sid = record.next().unwrap();
                    assert!(uuid::Uuid::parse_str(sid).is_ok());
                    stale_polls += 1;
                    if stale_polls == 2 {
                        sent_fresh = true;
                        json!([
                            row("client-fake-old", "old-thread", pid),
                            row("client-fake-new", sid, pid)
                        ])
                    } else {
                        json!([row("client-fake-old", "old-thread", pid)])
                    }
                } else {
                    json!([row("client-fake-old", &previous_native_id, 1)])
                }
            }
            .to_string();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
            if sent_fresh {
                fs::write(server_fixture.with_extension("done"), "").unwrap();
            }
        }
    });

    let mut launch_cmd = Command::new("/usr/bin/script");
    if adapter == "codex" {
        // Keep the operator's profile and adapter settings out of the fixture.
        launch_cmd
            .env_clear()
            .env("HOME", temp.path())
            .env("OAB_PROFILE", "default");
    }
    match codex_mode {
        MockCodex::FailSave => {
            launch_cmd.env("OAB_TEST_FAIL_CODEX_SAVE", "1");
        }
        MockCodex::ExistingThread => {
            launch_cmd.env("OAB_TEST_EXISTING_CODEX_THREAD", "1");
        }
        MockCodex::Success => {}
    }
    let result = launch_cmd
        .args([
            "-q",
            "-e",
            "-c",
            if adapter == "opencode" {
                "exec \"$OAB_TEST_CLI\" launch opencode --isolated"
            } else if adapter == "claude" {
                "exec \"$OAB_TEST_CLI\" launch claude --identity test"
            } else {
                "exec \"$OAB_TEST_CLI\" launch \"$OAB_TEST_ADAPTER\""
            },
            "/dev/null",
        ])
        .current_dir(project)
        .env(
            "PATH",
            std::env::join_paths([bin, "/usr/bin".into()]).unwrap(),
        )
        .env("OAB_TEST_CLI", env!("CARGO_BIN_EXE_oab"))
        .env("OAB_TEST_ADAPTER", adapter)
        .env("OAB_TEST_EXE", std::env::current_exe().unwrap())
        .env("OAB_TEST_EXACT_TID", exact_tid)
        .env("OAB_TEST_FIXTURE", &fixture)
        .env("AGENT_BRIDGE_STATE_DIR", temp.path().join("state"))
        .env("OAB_BACKEND_URL", format!("http://{addr}"))
        .env(
            "AGENT_BRIDGE_IDENTITY",
            if adapter == "claude" {
                "not-test"
            } else {
                "test"
            },
        )
        .output()
        .unwrap();
    fs::write(fixture.with_extension("finished"), "").unwrap();
    let observed = server.join().unwrap();
    let output = String::from_utf8_lossy(&result.stdout);
    if !matches!(codex_mode, MockCodex::Success) {
        assert_eq!(observed, (false, 0));
        assert!(!result.status.success(), "{output}");
        if matches!(codex_mode, MockCodex::ExistingThread) {
            assert!(
                output.contains("previously registered session ID"),
                "{output}"
            );
            assert!(fixture.with_extension("existing-thread").is_file());
            for suffix in ["unexpected-write", "saved", "save-failed"] {
                assert!(!fixture.with_extension(suffix).exists(), "{suffix}");
            }
        } else {
            assert!(output.contains("test metadata refused"), "{output}");
        }
        assert!(
            !output.contains("live MCP registration verified"),
            "{output}"
        );
        assert!(!fixture.exists(), "interactive Codex must not start");
        assert!(
            !temp.path().join("state/sessions").exists(),
            "must not publish a binding"
        );
        return;
    }
    assert_eq!(observed, (true, 2));
    assert!(result.status.success(), "{output}");
    assert!(
        output.contains("live MCP registration verified: agentId=\"client-fake-new\""),
        "{output}"
    );
    assert!(!output.contains("agentId=\"client-fake-old\""), "{output}");
    if adapter == "opencode" {
        let launch = fs::read_dir(temp.path().join("state/launch")).unwrap();
        assert!(launch
            .filter_map(Result::ok)
            .any(|e| { e.path().join("opencode/oab-session.db").is_file() }));
        assert!(
            output.contains("independent sign-in and history"),
            "{output}"
        );
    }
}

fn run_against_local_stub(
    args: &[&str],
    body: serde_json::Value,
) -> (String, std::process::Output) {
    run_against_local_stub_with_scope(args, body, None)
}

fn run_against_local_stub_with_scope(
    args: &[&str],
    body: serde_json::Value,
    env_identity: Option<&str>,
) -> (String, std::process::Output) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < until =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => panic!("{e}"),
            }
        };
        // Winsock inherits the listener's nonblocking mode on accept.
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let mut request = Vec::new();
        loop {
            let mut buf = [0; 1024];
            let n = socket.read(&mut buf).unwrap();
            assert!(n > 0);
            request.extend_from_slice(&buf[..n]);
            if let Some(header_end) = request.windows(4).position(|b| b == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..header_end]).to_ascii_lowercase();
                let content_len = headers
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .and_then(|n| n.parse::<usize>().ok())
                    .unwrap_or(0);
                if request.len() >= header_end + 4 + content_len {
                    break;
                }
            }
        }
        let body = body.to_string();
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        String::from_utf8(request).unwrap()
    });
    let mut command = Command::new(env!("CARGO_BIN_EXE_oab"));
    command.args(args).args(["--backend-url", &base]);
    if let Some(identity) = env_identity {
        command.env("AGENT_BRIDGE_IDENTITY", identity);
    } else {
        command.env_remove("AGENT_BRIDGE_IDENTITY");
    }
    let out = command.output().unwrap();
    (worker.join().unwrap(), out)
}

#[test]
fn wake_cli_requires_an_exact_matching_success_response() {
    use serde_json::json;
    let args = ["wake", "client-test-1", "--identity", "test"];
    let (request, out) = run_against_local_stub(&args, json!({"ok":true,"agentId":"client-wrong"}));
    assert!(request.starts_with("POST /api/v1/sessions/wake "));
    let payload: serde_json::Value =
        serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(payload, json!({"target":"client-test-1","identity":"test"}));
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("did not confirm"));
    let (_, out) = run_against_local_stub(
        &args,
        json!({"ok":true,"agentId":"client-test-1","changed":false}),
    );
    assert!(out.status.success());
}

#[test]
fn discover_state_never_treats_a_legacy_live_row_as_sleeping() {
    use serde_json::json;
    let row = json!({
        "shortId":"legacy", "agentId":"client-legacy", "harness":"omp",
        "harnessDisplay":"OMP", "identity":"test", "projectPath":".", "projectName":"workspace",
        "bridgeState":"online", "healable":false, "wsConnected":true, "healthy":true
    });
    let args = [
        "discover",
        "--state",
        "sleeping",
        "--identity",
        "test",
        "--json",
    ];
    let (request, out) = run_against_local_stub(&args, json!([row]));
    assert!(request.starts_with("GET /api/v1/sessions?") && request.contains("state=sleeping"));
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("did not return lifecycle state"));
}

#[test]
fn lifecycle_cli_identity_has_explicit_then_env_then_global_precedence() {
    use serde_json::json;
    for (explicit, env, expected) in [
        (None, None, "global"),
        (None, Some("configured-team"), "configured-team"),
        (Some("chosen-team"), Some("configured-team"), "chosen-team"),
    ] {
        for (mut args, body, post) in [
            (vec!["list", "--json"], json!([]), false),
            (vec!["discover", "--json"], json!([]), false),
            (
                vec!["status", "--json"],
                json!({
                    "status":"ok", "version":"fixture", "identity":expected, "uptimeMs":1,
                    "counts":{"online":0,"surrogates":0,"recoverable":0,"needsAttach":0,
                        "unbridged":0,"pendingReplies":0,"suppressedConversations":0,"wsConnections":0},
                    "dbPath":"", "runtimeDir":"", "httpMcpEndpoint":""
                }),
                false,
            ),
            (
                vec!["send", "client-exact", "harmless test"],
                json!({"ok":true}),
                true,
            ),
            (
                vec!["ask", "client-exact", "harmless test"],
                json!({"ok":true}),
                true,
            ),
            (
                vec!["wake", "client-exact"],
                json!({"ok":true,"agentId":"client-exact","changed":false}),
                true,
            ),
        ] {
            if let Some(identity) = explicit {
                args.extend(["--identity", identity]);
            }
            let (request, result) = run_against_local_stub_with_scope(&args, body, env);
            assert!(
                result.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            if post {
                let payload: serde_json::Value =
                    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
                assert_eq!(payload["identity"], expected, "{args:?}");
            } else {
                assert!(
                    request
                        .lines()
                        .next()
                        .unwrap()
                        .contains(&format!("identity={expected}")),
                    "{request}"
                );
            }
        }
    }
}

#[test]
fn list_text_marks_unbound_transport_without_changing_json() {
    use serde_json::json;
    let row = json!({
        "agentId":"client-unbound", "name":"native transport", "identity":"test",
        "entryType":"client", "sessionStatus":"unbound", "healthy":true,
        "wsConnected":true, "lastHeartbeat":100, "session":{"id":"","client":"omp"}
    });
    let (_, text) = run_against_local_stub(&["list", "--identity", "test"], json!([row.clone()]));
    assert!(text.status.success());
    assert!(String::from_utf8_lossy(&text.stdout).contains("unbound (not routable)"));
    let (_, json_out) =
        run_against_local_stub(&["list", "--identity", "test", "--json"], json!([row]));
    assert!(json_out.status.success());
    let records: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(records[0]["sessionStatus"], "unbound");
    assert!(!String::from_utf8_lossy(&json_out.stdout).contains("not routable"));
}

/// Run the real binary with real terminal handles and a loopback-only fake Hub.
#[cfg(target_os = "linux")]
#[test]
fn pending_launch_releases_after_real_deadline_and_receipts_obey_terminal_mode() {
    let result = Command::new("python3")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/interactive_cli.py"))
        .arg(env!("CARGO_BIN_EXE_oab"))
        .output().unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
}

#[test]
fn setup_all_skips_undetected_hosts_but_not_present_broken_or_explicit_setups() {
    use std::fs;
    let d = tempfile::tempdir().unwrap();
    let bin = d.path().join("bin");
    let project = d.path().join("project");
    fs::create_dir(&bin).unwrap();
    fs::create_dir(&project).unwrap();
    let run_in = |harness: &str, path: &std::path::Path| {
        Command::new(env!("CARGO_BIN_EXE_oab"))
            .current_dir(&project)
            .env("PATH", path)
            .env("HOME", d.path()).env("USERPROFILE", d.path())
            .env("LOCALAPPDATA", d.path()).env("ProgramFiles", d.path())
            .env("AGENT_BRIDGE_STATE_DIR", d.path().join("state"))
            .args(["setup", harness, "--backend-url", "http://127.0.0.1:9048", "--project"])
            .arg(&project)
            .output().unwrap()
    };
    let run = |harness: &str| run_in(harness, &bin);
    let cfg = project.join(".codex/config.toml");
    let skipped = run("all");
    assert!(skipped.status.success() && !cfg.exists());
    assert!(String::from_utf8_lossy(&skipped.stdout).contains("[codex] skipped: host not detected"));
    // The fixture is only inspected for presence; it is never invoked.
    let nested = project.join("tools").join("bin");
    fs::create_dir_all(&nested).unwrap();
    let name = if cfg!(windows) { "codex.cmd" } else { "codex" };
    let local = nested.join(name);
    fs::write(&local, "").unwrap();
    #[cfg(unix)] {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&local, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let skipped = run_in("all", &nested);
    assert!(skipped.status.success() && !cfg.exists());
    assert!(String::from_utf8_lossy(&skipped.stdout).contains("[codex] skipped"));
    #[cfg(unix)] {
        let alias = d.path().join("bin-alias");
        std::os::unix::fs::symlink(&nested, &alias).unwrap();
        let skipped = run_in("all", &alias);
        assert!(skipped.status.success() && !cfg.exists());
        assert!(String::from_utf8_lossy(&skipped.stdout).contains("[codex] skipped"));
    }
    let explicit = run("codex");
    assert!(explicit.status.success() && cfg.is_file());
    assert!(String::from_utf8_lossy(&explicit.stderr).contains("[codex] host not detected"));
    let host = bin.join(name);
    fs::write(&host, "").unwrap(); // Presence probe never needs to run this file.
    #[cfg(unix)] {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&host, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::write(&cfg, "[broken").unwrap();
    for harness in ["all", "codex"] {
        let result = run(harness);
        assert!(!result.status.success());
        assert_eq!(fs::read(&cfg).unwrap(), b"[broken");
        assert!(!String::from_utf8_lossy(&result.stdout).contains("[codex] skipped"));
    }
    fs::write(&cfg, "").unwrap();
    let works = run("all");
    assert!(works.status.success());
    assert!(String::from_utf8_lossy(&works.stdout).contains("✓ [codex]"));
    assert!(fs::read_to_string(&cfg).unwrap().contains("open-agent-bridge"));
}


#[test]
fn redirected_receipts_keep_exact_legacy_stdout_with_and_without_json() {
    use serde_json::json;
    for (args, response, legacy) in [
        (vec!["wake", "client-local"], json!({"ok":true,"agentId":"client-local","changed":true}),
            json!({"ok":true,"agentId":"client-local","changed":true})),
        (vec!["send", "client-local", "hello"], json!({"ok":true,"message":{"messageId":"m1"},"deliveryState":"unknown"}),
            json!({"ok":true,"message":{"messageId":"m1"}})),
        (vec!["send", "--broadcast", "hello"], json!({"ok":true,"sentCount":1,"failedCount":1,"deliveries":[]}),
            json!({"ok":true,"sentCount":1,"deliveries":[]})),
    ] {
        for force in [false, true] {
            let mut args = args.clone();
            if force { args.push("--json"); }
            let (_, out) = run_against_local_stub(&args, response.clone());
            assert!(out.status.success());
            assert_eq!(String::from_utf8(out.stdout).unwrap(), format!("{}\n", serde_json::to_string_pretty(&legacy).unwrap()));
        }
    }
}

#[test]
fn conversations_show_who_paused_them_and_pause_by_exact_id() {
    use serde_json::json;
    let entry = |id: &str, control: serde_json::Value| json!({
        "conversationId": id, "pendingReply": false, "expired": false, "control": control,
        "lastMessage": {"conversationId": id, "messageId": "m", "fromAgentId": "a", "toAgentId": "b",
            "kind": "chat", "content": "hi", "createdAt": 1}
    });
    let rows = json!([
        entry("by-person", json!({"paused": true, "pauseReason": "person"})),
        entry("by-limit", json!({"paused": true, "pauseReason": "limit", "multiTurn": true, "maxTurns": 6, "turnCount": 6})),
        entry("by-old-hub", json!({"paused": true})),
        entry("resumed", json!({"paused": false})),
    ]);
    let (request, out) = run_against_local_stub(&["conversations", "list", "--paused", "--identity", "team a"], rows);
    assert!(request.starts_with("GET /api/v1/conversations?identity=team+a&limit=200&offset=0&includeSuppressed=true "), "{request}");
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "  by-person  a -> b  paused by a person\n  by-limit  a -> b  paused at the turn limit (6)\n  by-old-hub  a -> b  paused, reason not recorded\n"
    );
    // A Hub before 2.5.0 leaves `control` out. That does not mean "open".
    let old = json!([entry("old", serde_json::Value::Null)]);
    let (_, out) = run_against_local_stub(&["conversations", "list"], old.clone());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.starts_with("  old  a -> b  pause state unknown\n") && !text.contains("open"), "{text}");
    let (_, out) = run_against_local_stub(&["conversations", "list", "--paused"], old);
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("older than 2.5.0"));
    for action in ["pause", "resume"] {
        let (request, out) = run_against_local_stub(&["conversations", action, "a/b ?c", "--identity", "team"], json!({"paused": true}));
        assert!(request.starts_with(&format!("POST /api/v1/conversations/a%2Fb%20%3Fc/{action}?identity=team ")), "{request}");
        assert!(out.status.success());
    }
}
