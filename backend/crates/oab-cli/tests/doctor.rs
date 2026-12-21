use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;

// Drive the real CLI, including clap's env/default precedence. Only the ephemeral fixture
// receives a request; it never starts a Hub or registers an agent.
#[tokio::test]
async fn doctor_selects_identity_and_distinguishes_maintenance_from_offline() {
    let scratch = tempfile::tempdir().unwrap();
    for (environment, flag, expected, status, body, diagnostic) in [
        (
            None,
            None,
            "global",
            "503 Service Unavailable",
            r#"{"code":"hub_draining"}"#,
            "in maintenance",
        ),
        (
            Some("team"),
            None,
            "team",
            "503 Service Unavailable",
            r#"{"code":"other"}"#,
            "HTTP 503",
        ),
        (
            Some("team"),
            Some("cli-id"),
            "cli-id",
            "200 OK",
            r#"{"sessions":[]}"#,
            "Hub session snapshot: 0",
        ),
        (Some("team"), None, "team", "200 OK", r#"{"identity":"team","sessions":[{"shortId":"qa","agentId":"test","harness":"omp","harnessDisplay":"OMP","nativeSessionId":"sid","identity":"team","projectPath":"","projectName":"qa","bridgeState":"online","healable":false,"wsConnected":true,"healthy":true}],"recentLinks":[{"at":1000,"agentId":"test","sessionId":"previous","harness":"omp","change":"superseded"},{"at":1000,"agentId":"test","sessionId":"sid","harness":"omp","change":"peer_closed"}]}"#, "PeerClosed"),
        (
            None,
            Some("cli-id"),
            "cli-id",
            "200 OK",
            "{}",
            "local discovery cannot verify this scope",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut first = String::new();
            reader.read_line(&mut first).await.unwrap();
            let mut line = String::new();
            loop {
                line.clear();
                if reader.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                    break;
                }
            }
            let reply = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
            first
        });
        let mut cli = Command::new(env!("CARGO_BIN_EXE_oab"));
        cli.args([
            "--profile",
            "verify_doctor",
            "doctor",
            "--backend-url",
            &url,
        ])
        .env("AGENT_BRIDGE_STATE_DIR", scratch.path())
        .env_remove("OAB_PORT")
        .env_remove("AGENT_BRIDGE_IDENTITY")
        .kill_on_drop(true);
        if let Some(identity) = environment {
            cli.env("AGENT_BRIDGE_IDENTITY", identity);
        }
        if let Some(identity) = flag {
            cli.args(["--identity", identity]);
        }
        let output = tokio::time::timeout(Duration::from_secs(20), cli.output())
            .await
            .unwrap()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(text.contains(diagnostic), "{text}");
        assert!(!text.contains("Superseded"), "unrelated previous session: {text}");
        assert_eq!(
            output.status.success(),
            body.starts_with(r#"{"sessions":["#) || diagnostic == "PeerClosed",
            "{text}"
        );
        assert!(
            !text.contains("Backend offline") && !text.contains("Local runtime scan"),
            "{text}"
        );
        let request = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        let path = request.split_whitespace().nth(1).unwrap();
        let (path, query) = path.split_once('?').unwrap();
        assert_eq!(path, "/api/v1/status");
        assert!(query.split('&').any(|kv| kv == "includeSessions=true"));
        assert!(query
            .split('&')
            .any(|kv| kv == format!("identity={expected}")));
    }
}
