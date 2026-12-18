use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::proc_tree::ProcessOwner;
use std::io;
use tokio::io::{AsyncBufRead, AsyncReadExt};

pub const MAX_LINE: usize = 1024 * 1024;

pub async fn bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    line: &mut String,
    limit: usize,
) -> io::Result<usize> {
    line.clear();
    let count = reader.take(limit as u64 + 1).read_line(line).await?;
    if count > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "NDJSON line too long",
        ));
    }
    Ok(count)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipeOutcomeKind {
    Accepted,
    PreNative,
    Unknown,
}

#[derive(Debug, Clone)]
pub struct PipeDeliveryOutcome {
    pub ok: bool,
    pub kind: PipeOutcomeKind,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostInboxSessionInfo {
    pub session_id: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostPingReply {
    pub session_id: Option<String>,
    pub project_path: Option<String>,
    pub name: Option<String>,
    #[serde(default)]
    pub sessions: Vec<HostInboxSessionInfo>,
}

pub fn normalize_pipe_path(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('\0');
    #[cfg(windows)]
    {
        if trimmed.starts_with(r"\\.\pipe\") || trimmed.starts_with(r"\\") {
            trimmed.to_string()
        } else {
            format!(r"\\.\pipe\{}", trimmed.trim_start_matches('\\'))
        }
    }
    #[cfg(not(windows))]
    {
        trimmed.to_string()
    }
}

#[cfg(windows)]
pub(crate) async fn open_pipe_with_retry(
    path: &str,
    owner: &ProcessOwner,
    timeout: Duration,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;

    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId;
    if !path.starts_with(r"\\.\pipe\") {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match ClientOptions::new().open(path) {
            Ok(client) => {
                let mut pid = 0;
                if unsafe { GetNamedPipeServerProcessId(client.as_raw_handle(), &mut pid) } == 0 {
                    return Err(io::Error::last_os_error());
                }
                if !owner.is_current(pid) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "inbox owner changed",
                    ));
                }
                return Ok(client);
            }
            Err(e) if e.raw_os_error() == Some(231) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(e);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(unix)]
async fn open_owned_socket(path: &str, owner: &ProcessOwner) -> io::Result<tokio::net::UnixStream> {
    let stream = tokio::net::UnixStream::connect(path).await?;
    let pid = stream
        .peer_cred()?
        .pid()
        .and_then(|p| u32::try_from(p).ok());
    if !pid.is_some_and(|pid| owner.is_current(pid)) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "inbox owner changed",
        ));
    }
    Ok(stream)
}

pub async fn send_ndjson_fire_and_forget(
    socket_path: &str,
    owner: &ProcessOwner,
    frames: &[Value],
    timeout: Duration,
) -> PipeDeliveryOutcome {
    let mut wrote = false;
    let fut = async {
        #[cfg(windows)]
        let mut stream =
            match open_pipe_with_retry(&normalize_pipe_path(socket_path), owner, timeout).await {
                Ok(s) => s,
                Err(e) => {
                    return PipeDeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::PreNative,
                        detail: format!("failed to open inbox pipe {socket_path}: {e}"),
                    };
                }
            };
        #[cfg(not(windows))]
        let mut stream = match open_owned_socket(socket_path, owner).await {
            Ok(s) => s,
            Err(e) => {
                return PipeDeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: format!("failed to connect inbox socket {socket_path}: {e}"),
                };
            }
        };

        for frame in frames {
            let line = format!("{frame}\n");
            wrote = true;
            if let Err(e) = stream.write_all(line.as_bytes()).await {
                return PipeDeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::Unknown,
                    detail: format!("failed to write frame to {socket_path}: {e}"),
                };
            }
        }
        if let Err(error) = stream.flush().await {
            return PipeDeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::Unknown,
                detail: format!("inbox flush error: {error}"),
            };
        }
        PipeDeliveryOutcome {
            ok: true,
            kind: PipeOutcomeKind::Accepted,
            detail: "written to the live session inbox socket".to_string(),
        }
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(res) => res,
        Err(_) => PipeDeliveryOutcome {
            ok: false,
            kind: if wrote {
                PipeOutcomeKind::Unknown
            } else {
                PipeOutcomeKind::PreNative
            },
            detail: format!("timed out opening/writing inbox socket {socket_path}"),
        },
    }
}

/// An acknowledgement is safe only for the exact request that crossed the
/// socket. A generic post-callback rejection is not permission to resend.
fn classify_turn(reply: &Value, id: &str, session: &str) -> PipeDeliveryOutcome {
    if reply["id"].as_str() == Some(id) && reply["sessionId"].as_str() == Some(session) {
        if reply["type"] == "ack" && reply["ok"] == true && reply.get("phase").is_none() {
            return PipeDeliveryOutcome {
                ok: true,
                kind: PipeOutcomeKind::Accepted,
                detail: "turn acknowledged by the bound session".into(),
            };
        }
        if reply["type"] == "rejected"
            && reply["ok"] == false
            && reply["phase"] == "pre_native"
            && matches!(
                reply["code"].as_str(),
                Some("binding_not_current" | "inbox_busy")
            )
        {
            return PipeDeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: reply["code"].as_str().unwrap_or_default().into(),
            };
        }
    }
    PipeDeliveryOutcome {
        ok: false,
        kind: PipeOutcomeKind::Unknown,
        detail: "no conclusive receipt for the bound turn".into(),
    }
}

pub async fn request_ndjson_ack(
    socket_path: &str,
    owner: &ProcessOwner,
    frame: &Value,
    expected_id: Option<&str>,
    timeout: Duration,
) -> PipeDeliveryOutcome {
    let requested_session = frame["sessionId"].as_str().unwrap_or_default();
    if let Some(id) = expected_id {
        if id.is_empty()
            || frame["id"].as_str() != Some(id)
            || requested_session.is_empty()
            || frame["type"] != "user"
        {
            return PipeDeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: "invalid request binding".into(),
            };
        }
    }
    let mut wrote = false;
    let fut = async {
        #[cfg(windows)]
        let stream =
            match open_pipe_with_retry(&normalize_pipe_path(socket_path), owner, timeout).await {
                Ok(s) => s,
                Err(e) => {
                    return PipeDeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::PreNative,
                        detail: format!("inbox pipe error ({socket_path}): {e}"),
                    };
                }
            };
        #[cfg(not(windows))]
        let stream = match open_owned_socket(socket_path, owner).await {
            Ok(s) => s,
            Err(e) => {
                return PipeDeliveryOutcome {
                    ok: false,
                    kind: PipeOutcomeKind::PreNative,
                    detail: format!("inbox socket error ({socket_path}): {e}"),
                };
            }
        };

        let (reader, mut writer) = tokio::io::split(stream);
        let payload = format!("{frame}\n");
        wrote = true;
        if let Err(e) = writer.write_all(payload.as_bytes()).await {
            return PipeDeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::Unknown,
                detail: format!("inbox write error: {e}"),
            };
        }
        let _ = writer.flush().await;

        let mut lines = BufReader::new(reader);
        let mut line = String::new();
        while matches!(bounded_line(&mut lines, &mut line, MAX_LINE).await, Ok(1..)) {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if !line.ends_with('\n') {
                break;
            }
            let Ok(reply) = serde_json::from_str::<Value>(trimmed) else {
                break;
            };
            if let Some(id) = expected_id {
                return classify_turn(&reply, id, requested_session);
            }
            if (frame["type"] == "ping" && reply["type"] == "pong")
                || (frame["type"] == "rebind" && reply["type"] == "rebound" && reply["ok"] == true)
            {
                return PipeDeliveryOutcome {
                    ok: true,
                    kind: PipeOutcomeKind::Accepted,
                    detail: trimmed.to_owned(),
                };
            }
        }
        PipeDeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::Unknown,
            detail: "host closed the inbox socket before acknowledging".to_string(),
        }
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(res) => res,
        Err(_) => PipeDeliveryOutcome {
            ok: false,
            kind: if wrote {
                PipeOutcomeKind::Unknown
            } else {
                PipeOutcomeKind::PreNative
            },
            detail: format!("no acknowledgement within {}ms", timeout.as_millis()),
        },
    }
}

pub async fn ping_host_inbox(
    socket_path: &str,
    owner: &ProcessOwner,
    timeout: Duration,
) -> Option<HostPingReply> {
    let frame = serde_json::json!({ "type": "ping" });
    let outcome = request_ndjson_ack(socket_path, owner, &frame, None, timeout).await;
    if !outcome.ok {
        return None;
    }
    let v: Value = serde_json::from_str(&outcome.detail).ok()?;
    let sessions: Vec<HostInboxSessionInfo> = v
        .get("sessions")
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let sid = item
                        .get("sessionId")
                        .or_else(|| item.get("id"))
                        .and_then(|x| x.as_str())
                        .filter(|s| !s.is_empty())?
                        .to_string();
                    let name = item
                        .get("name")
                        .or_else(|| item.get("title"))
                        .and_then(|x| x.as_str())
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    Some(HostInboxSessionInfo {
                        session_id: sid,
                        name,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Some(HostPingReply {
        session_id: v.get("sessionId").and_then(|x| x.as_str()).map(Into::into),
        project_path: v
            .get("projectPath")
            .and_then(|x| x.as_str())
            .map(Into::into),
        name: v.get("name").and_then(|x| x.as_str()).map(Into::into),
        sessions,
    })
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use tokio::net::windows::named_pipe::ServerOptions;
    use uuid::Uuid;

    #[tokio::test]
    async fn windows_named_pipe_roundtrip_user_and_ping() {
        let pipe_name = format!(r"\\.\pipe\oab-sys-test-{}", Uuid::new_v4());
        let server = ServerOptions::new()
            .first_pipe_instance(true)
            .create(&pipe_name)
            .unwrap();

        let server_task = tokio::spawn(async move {
            server.connect().await.unwrap();
            let (reader, mut writer) = tokio::io::split(server);
            let mut lines = BufReader::new(reader).lines();
            let line = lines.next_line().await.unwrap().unwrap();
            let req: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(req["type"], "user");
            writer
                .write_all(b"{\"type\":\"ack\",\"id\":\"m-1\",\"sessionId\":\"s-1\",\"ok\":true}\n")
                .await
                .unwrap();
            writer.flush().await.unwrap();
        });

        let frame = serde_json::json!({
            "type": "user",
            "id": "m-1",
            "sessionId": "s-1",
            "message": { "role": "user", "content": "hi" }
        });
        let outcome = request_ndjson_ack(
            &pipe_name,
            &ProcessOwner::capture(std::process::id()).unwrap(),
            &frame,
            Some("m-1"),
            Duration::from_secs(2),
        )
        .await;
        assert!(outcome.ok);
        assert_eq!(outcome.kind, PipeOutcomeKind::Accepted);
        server_task.await.unwrap();
    }
}

#[cfg(test)]
mod framing_tests {
    #[tokio::test]
    async fn rc10_line_limit_applies_before_newline_and_resets_between_frames() {
        let mut input = tokio::io::BufReader::new(&b"abc\nd\nabcde"[..]);
        let mut line = String::new();
        for expected in ["abc\n", "d\n"] {
            super::bounded_line(&mut input, &mut line, 4).await.unwrap();
            assert_eq!(line, expected);
        }
        assert_eq!(
            super::bounded_line(&mut input, &mut line, 4)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
    }
}

#[cfg(test)]
mod exact_turn_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn receipt_requires_exact_session_id_and_positive_result() {
        let accepted = json!({"type":"ack","id":"m","sessionId":"s","ok":true});
        assert_eq!(
            classify_turn(&accepted, "m", "s").kind,
            PipeOutcomeKind::Accepted
        );
        let refused = json!({"type":"rejected","id":"m","sessionId":"s","ok":false,
                           "phase":"pre_native","code":"inbox_busy"});
        assert_eq!(
            classify_turn(&refused, "m", "s").kind,
            PipeOutcomeKind::PreNative
        );
        for body in [
            json!({"type":"ack","sessionId":"s","ok":true}),
            json!({"type":"ack","id":"m","sessionId":"s"}),
            json!({"type":"ack","id":"m","sessionId":"t","ok":true}),
            json!({"type":"ack","id":"n","sessionId":"s","ok":true}),
            json!({"type":"rebound","id":"m","sessionId":"s","ok":true}),
            json!({"type":"rejected","id":"m","sessionId":"s","ok":false,"reason":"callback failed"}),
            json!({"type":"rejected","id":"m","sessionId":"s","ok":false,"phase":"pre_native","code":"unknown"}),
        ] {
            assert_eq!(
                classify_turn(&body, "m", "s").kind,
                PipeOutcomeKind::Unknown,
                "{body}"
            );
        }
    }
}
