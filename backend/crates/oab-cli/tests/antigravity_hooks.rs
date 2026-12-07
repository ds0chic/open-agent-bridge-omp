use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn stub_backend(responses: Vec<(u16, Value)>, wait: Duration) -> (String, JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let worker = thread::spawn(move || {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let deadline = Instant::now() + wait;
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(connection) => break connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() >= deadline { return requests; }
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("accepting local hook request: {error}"),
                }
            };
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut request = [0_u8; 4096];
            let read = stream.read(&mut request).unwrap();
            let request_line = String::from_utf8_lossy(&request[..read])
                .lines()
                .next()
                .unwrap_or_default()
                .to_string();
            let payload = serde_json::to_vec(&body).unwrap();
            let reason = if status == 200 { "OK" } else { "Service Unavailable" };
            write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            )
            .unwrap();
            stream.write_all(&payload).unwrap();
            requests.push(request_line);
        }
        requests
    });
    (format!("http://{address}"), worker)
}

fn run_hook_stop(backend: &str, runtime: &TempDir, payload: &str) -> Value {
    let mut child = Command::new(env!("CARGO_BIN_EXE_oab"))
        .args([
            "antigravity",
            "hook-stop",
            "--backend-url",
            backend,
            "--project",
            "C:/same-workspace",
            "--identity",
            "global",
        ])
        .env("XDG_RUNTIME_DIR", runtime.path())
        .env_remove("ANTIGRAVITY_LS_ADDRESS")
        .env_remove("ANTIGRAVITY_CSRF_TOKEN")
        .env_remove("ANTIGRAVITY_CONVERSATION_ID")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(payload.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "hook-stop failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn agent(agent_id: &str, cascade_id: &str) -> Value {
    json!({
        "agentId": agent_id,
        "name": agent_id,
        "identity": "global",
        "entryType": "client",
        "sessionStatus": "bound",
        "projectPath": "C:/same-workspace",
        "session": { "client": "antigravity", "id": cascade_id },
        "lastHeartbeat": 1,
        "healthy": true
    })
}

fn pending(conversation_id: &str, agent_id: &str, peer_name: &str) -> Value {
    json!({
        "conversationId": conversation_id,
        "lastMessage": {
            "conversationId": conversation_id,
            "messageId": format!("message-{conversation_id}"),
            "fromAgentId": format!("peer-{conversation_id}"),
            "fromAgentName": peer_name,
            "toAgentId": agent_id,
            "kind": "chat",
            "content": "pending body",
            "createdAt": 1,
            "identity": "global"
        },
        "pendingReply": true,
        "expired": false,
        "pendingCount": 1
    })
}

#[test]
fn hook_stop_only_counts_pending_messages_for_its_cascade_id() {
    let agents = json!([agent("agy-x", "cascade-x"), agent("agy-y", "cascade-y")]);
    let conversations = json!([
        pending("conv-x", "agy-x", "peer-X"),
        pending("conv-y", "agy-y", "peer-Y")
    ]);
    let (backend, worker) = stub_backend(vec![(200, agents), (200, conversations)], Duration::from_secs(5));
    let runtime = tempfile::tempdir().unwrap();
    let output = run_hook_stop(&backend, &runtime, r#"{"conversationId":"cascade-x"}"#);
    let requests = worker.join().unwrap();
    assert!(requests[0].contains("/agents?"), "unexpected request: {requests:?}");
    assert!(requests[1].contains("/channel/conversations?"), "unexpected request: {requests:?}");
    assert!(requests[1].contains("agentId=agy-x"), "pending lookup was not session-scoped: {requests:?}");
    let reason = output["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("1 pending"), "hook did not identify the addressed message: {output}");
    assert!(reason.contains("peer-X"), "hook omitted the addressed sender: {output}");
    assert!(!reason.contains("peer-Y"), "hook included a different cascade: {output}");
}

#[test]
fn hook_stop_without_cascade_id_does_not_count_pending_mail() {
    let agents = json!([agent("agy-x", "cascade-x"), agent("agy-y", "cascade-y")]);
    let conversations = json!([
        pending("conv-x", "agy-x", "peer-X"),
        pending("conv-y", "agy-y", "peer-Y")
    ]);
    let (backend, worker) = stub_backend(vec![(200, agents), (200, conversations)], Duration::from_secs(5));
    let runtime = tempfile::tempdir().unwrap();
    let output = run_hook_stop(&backend, &runtime, "{}");
    let requests = worker.join().unwrap();
    assert!(requests.is_empty(), "hook queried pending mail without a cascade ID: {requests:?}");
    let reason = output["reason"].as_str().unwrap_or_default();
    assert!(!reason.contains("pending"), "missing cascade ID counted pending mail: {output}");
}

#[test]
fn hook_stop_reports_backend_failure_instead_of_reporting_no_pending_mail() {
    let (backend, worker) = stub_backend(vec![(503, json!({ "error": "hub unavailable" }))], Duration::from_secs(5));
    let runtime = tempfile::tempdir().unwrap();
    let output = run_hook_stop(&backend, &runtime, r#"{"conversationId":"cascade-x"}"#);
    let requests = worker.join().unwrap();
    assert_eq!(requests.len(), 1);
    let reason = output["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("503"), "hook hid the backend failure: {output}");
}
