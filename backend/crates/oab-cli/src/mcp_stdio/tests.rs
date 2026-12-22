use super::*;

#[test]
fn stable_transport_metadata_is_not_advertised_as_a_tool_argument() {
    for name in ["send", "reply"] {
        let args = json!({"text": "sample"});
        let generated = request_envelope(name, args.clone(), None).unwrap();
        assert!(Uuid::parse_str(
            generated["params"]["_meta"]["clientMessageId"]
                .as_str()
                .unwrap()
        )
        .is_ok());
        let provided = request_envelope(
            name,
            args.clone(),
            Some(&json!({"clientMessageId":"fixed-key"})),
        )
        .unwrap();
        assert_eq!(provided["params"]["_meta"]["clientMessageId"], "fixed-key");
        assert_eq!(provided["params"]["arguments"], args);
        for invalid in [json!(""), json!("x\n"), json!(12), json!("s".repeat(257))] {
            assert!(request_envelope(
                name,
                args.clone(),
                Some(&json!({"clientMessageId":invalid}))
            )
            .is_err());
        }
    }
    for tool in stdio_mcp_tool_definitions() {
        assert!(tool["inputSchema"]["properties"]
            .get("clientMessageId")
            .is_none());
    }
    for name in ["resend_message", "manage_session"] {
        assert!(request_envelope(name, json!({}), None).unwrap()["params"]
            .get("_meta")
            .is_none());
    }
}

use oab_connectors::DeliveryEndpoint;
use tokio::io::{AsyncBufReadExt, AsyncReadExt};
use tokio::net::{TcpListener, TcpStream};

#[test]
fn backend_tool_envelope_must_carry_a_result() {
    assert_eq!(
        decode_backend_tool_result(json!({"error":{"code":-32603}}))["isError"],
        true
    );
    assert_eq!(decode_backend_tool_result(Value::Null)["isError"], true);
    assert_eq!(
        decode_backend_tool_result(json!({"result":null}))["isError"],
        true
    );
    let result = json!({"content": [], "isError": false});
    assert_eq!(
        decode_backend_tool_result(json!({"result":result.clone()})),
        result
    );
}

#[test]
fn decode_file_uri_handles_windows_drive() {
    #[cfg(windows)]
    {
        assert_eq!(
            decode_file_uri("file:///C:/work/my%20proj").as_deref(),
            Some("C:\\work\\my proj")
        );
    }
    assert!(decode_file_uri("http://example.com").is_none());
}
#[tokio::test]
async fn stdio_mcp_initialize_and_tools_list_work() {
    let reqs = concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"clientInfo\":{\"name\":\"claude-code\",\"version\":\"1.0\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n"
        );
    let (writer, mut reader) = tokio::io::duplex(8192);
    let listener = mock().await;
    let opts = McpOptions {
        backend_url: base(&listener),
        project_path: ".".into(),
        identity: "global".into(),
        host_pid: Some(std::process::id()),
        auto_start_backend: false,
    };
    // Real MCP clients drain stdout concurrently. tools/list can exceed the
    // duplex buffer; awaiting the writer before reading would deadlock.
    let mut text = String::new();
    let (sent, read) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            run_mcp_streams(opts, reqs.as_bytes(), writer),
            tokio::io::AsyncReadExt::read_to_string(&mut reader, &mut text),
        )
    })
    .await
    .expect("stdio initialize and tools/list timed out");
    sent.unwrap();
    read.unwrap();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        lines[0]["result"]["serverInfo"]["name"],
        "open-agent-bridge"
    );
    let tools = lines[1]["result"]["tools"].as_array().unwrap();
    assert_eq!(tools, &stdio_mcp_tool_definitions());
    let inbox = tools
        .iter()
        .find(|tool| tool["name"] == "channel_inbox")
        .unwrap();
    assert_eq!(
        inbox["inputSchema"]["properties"]["fromAgentId"]["type"],
        "string"
    );
}

#[tokio::test]
async fn a_failed_start_explains_unavailable_tools_until_the_hub_answers() {
    let listener = mock().await;
    let rt = runtime(&listener);
    let error = format!("cannot migrate; run `oab up`\n/logs/hub.log (last 30 lines):\nsecret line");
    rt.set_start_error(Some(start_error_text(&error)));
    let text = |v: Value| v["content"][0]["text"].as_str().unwrap().to_owned();
    let shown = text(rt.hub_unavailable("No action was taken."));
    assert!(shown.starts_with("No action was taken.") && shown.ends_with("run `oab up`\n/logs/hub.log"), "{shown}");
    assert_eq!(start_error_text(&"字".repeat(9_000)).chars().count(), 1_500);

    let params = json!({"name":"find_sessions","arguments":{}});
    let anonymous = Arc::new(Bindings::default());
    let hub = async {
        let request = Request::take(&listener, "POST /mcp").await;
        request.reply("200 OK", &json!({"jsonrpc":"2.0","id":1,"result":{"content":[]}})).await;
    };
    let (answer, ()) = tokio::join!(rt.forward_tool(&params, anonymous), hub);
    assert_ne!(answer["isError"], true, "{answer}");
    assert_eq!(text(rt.hub_unavailable("No action was taken.")), "No action was taken.");
}

pub(super) async fn mock() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn base(mock: &TcpListener) -> String {
    format!("http://{}", mock.local_addr().unwrap())
}

pub(super) fn runtime(mock: &TcpListener) -> Arc<BridgeRuntime> {
    let opts = McpOptions {
        backend_url: base(mock),
        project_path: "/synthetic".into(),
        identity: "test-ns".into(),
        host_pid: Some(std::process::id()),
        auto_start_backend: false,
    };
    let mut rt = BridgeRuntime::new(opts, "synthetic-host".into(), "test".into()).unwrap();
    Arc::get_mut(&mut rt).unwrap().host.env.clear();
    rt
}

pub(super) fn routes() -> Arc<Bindings> {
    let mut bindings = Bindings {
        primary: Some("a".into()),
        multi: true,
        ..Bindings::default()
    };
    for (id, sid) in [("a", "sid-A"), ("b", "sid-B:甲")] {
        bindings.sessions.insert(
            id.into(),
            BoundSession {
                harness: "opencode".into(),
                session_id: sid.into(),
                name: Some(format!("客户端 {id}")),
                remarks: None,
                project_path: None,
                sidecar_path: None,
                transport: SessionTransport {
                    kind: "socket".into(),
                    endpoint: None,
                },
                endpoint: DeliveryEndpoint::HostInboxPipe {
                    owner: ProcessOwner {
                        pid: 0,
                        proc_start: "synthetic".into(),
                        pid_domain: "mock".into(),
                    },
                    pipe: "synthetic-endpoint-never-open".into(),
                    session_id: sid.into(),
                },
            },
        );
    }
    Arc::new(bindings)
}

pub(super) fn activate(rt: &BridgeRuntime, epoch: u64, token: &str) -> Arc<Connection> {
    let bindings = routes();
    let conn = Arc::new(
        Connection::identified(
            &json!({
                "type":"identified_sessions", "agentIds":["a","b"], "sessionToken":token,
                "instanceId":"mock", "sessionEpoch":epoch,
            }),
            bindings.clone(),
            epoch,
        )
        .unwrap(),
    );
    rt.bindings.send_replace(bindings);
    rt.active.send_replace(Some(conn.clone()));
    conn
}

pub(super) struct Request {
    pub(super) stream: TcpStream,
    pub(super) headers: HashMap<String, String>,
    pub(super) body: Value,
}

impl Request {
    pub(super) async fn take(listener: &TcpListener, expected: &str) -> Self {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        assert!(stream.read_line(&mut line).await.unwrap() > 0);
        assert_eq!(line.trim_end(), format!("{expected} HTTP/1.1"));
        let mut headers = HashMap::new();
        loop {
            line.clear();
            assert!(stream.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            let (key, value) = line.split_once(':').unwrap();
            assert!(headers
                .insert(key.to_ascii_lowercase(), value.trim().to_string())
                .is_none());
        }
        if expected.starts_with("POST /exa.") {
            assert_eq!(headers["x-codeium-csrf-token"], "mock-csrf");
            assert!(!headers.contains_key("x-oab-profile"));
            assert!(!headers.contains_key(HEADER_SESSION_TOKEN));
        } else {
            assert_eq!(headers["x-oab-profile"], oab_sys::hub::profile_name());
        }
        let size: usize = headers
            .get("content-length")
            .map_or(0, |s| s.parse().unwrap());
        let mut bytes = vec![0; size];
        stream.read_exact(&mut bytes).await.unwrap();
        let body = if size == 0 {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        Self {
            stream: stream.into_inner(),
            headers,
            body,
        }
    }

    pub(super) async fn reply(mut self, status: &str, value: &Value) {
        let body = value.to_string();
        let response=format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()
        );
        self.stream.write_all(response.as_bytes()).await.unwrap();
        self.stream.shutdown().await.unwrap();
    }
}

#[test]
fn confirmation_requires_exact_unique_claims_and_current_epoch() {
    let good = json!({"type":"identified_sessions","agentIds":["a","b"],"sessionToken":"good","instanceId":"hub1","sessionEpoch":5});
    assert!(Connection::identified(&good, routes(), 5).is_ok());
    for (key, value) in [
        ("agentIds", json!(["a"])),
        ("agentIds", json!(["a", "b", "b"])),
        ("agentIds", json!(["a", "c"])),
        ("sessionEpoch", json!(4)),
        ("sessionToken", json!("")),
        ("sessionToken", json!("bad\n")),
        ("instanceId", Value::Null),
        ("type", json!("identified")),
    ] {
        let mut invalid = good.clone();
        invalid[key] = value;
        assert!(
            Connection::identified(&invalid, routes(), 5).is_err(),
            "{key}"
        );
    }
}

#[tokio::test]
async fn non_primary_caller_must_resolve_exactly() {
    let server = mock().await;
    let rt = runtime(&server);
    let route = routes();
    for tool in ["send", "reply", "manage_session"] {
        assert!(rt
            .resolve_caller_identity(&route, tool, &json!({}))
            .is_err());
        assert!(rt
            .resolve_caller_identity(&route, tool, &json!({"fromAgentId":"foreign"}))
            .is_err());
        for id in ["b", "sid-B:甲"] {
            assert_eq!(
                rt.resolve_caller_identity(&route, tool, &json!({"fromAgentId":id}))
                    .unwrap(),
                (Some("b".into()), Some("客户端 b".into()))
            );
        }
    }
    assert_eq!(rt.identify(&route, 7)["agentIds"], json!(["a", "b"]));
    let mut conflict = route.as_ref().clone();
    conflict.sessions.get_mut("a").unwrap().session_id = "sid-B:甲".into();
    assert!(rt
        .resolve_caller_identity(&conflict, "send", &json!({"fromAgentId":"sid-B:甲"}))
        .is_err());
}

#[tokio::test]
async fn unadmitted_submission_retries_once_preserving_exact_key_actor_and_body() {
    let cases = [
        ("send", "401 Unauthorized", json!({"error":"expired"})),
        ("reply", "401 Unauthorized", json!({"error":"expired"})),
        ("send", "503 Service Unavailable", json!({"code":"hub_draining"})),
    ];
    for (tool, status_line, reject_body) in cases {
        let server = mock().await;
        let rt = runtime(&server);
        let original = activate(&rt, 7, "token-old").bindings.clone();
        let mut params =
            json!({"name":tool,"arguments":{"fromAgentId":"sid-B:甲","text":"sample"}});
        if tool == "reply" {
            params["_meta"] = json!({"clientMessageId":"from-caller"});
        }
        let exercise = rt.forward_tool(&params, original);
        let responder = async {
            let first = Request::take(&server, "POST /mcp").await;
            assert_eq!(first.headers[HEADER_AGENT_ID], "b");
            assert_eq!(first.headers[HEADER_SESSION_TOKEN], "token-old");
            assert_eq!(
                first.headers[oab_protocol::mcp::HEADER_AGENT_NAME_ENCODED],
                oab_protocol::mcp::encode_header_utf8("客户端 b")
            );
            assert!(!first
                .headers
                .contains_key(oab_protocol::mcp::HEADER_AGENT_NAME));
            let body = first.body.clone();
            let key = body["params"]["_meta"]["clientMessageId"].as_str().unwrap();
            if tool == "reply" {
                assert_eq!(key, "from-caller");
            } else {
                assert!(Uuid::parse_str(key).is_ok());
            }
            assert_eq!(
                body["params"]["arguments"],
                json!({"text":"sample","identity":"test-ns"})
            );
            first.reply(status_line, &reject_body).await;
            activate(&rt, 8, "token-new");
            let second = Request::take(&server, "POST /mcp").await;
            assert_eq!(second.headers[HEADER_SESSION_TOKEN], "token-new");
            assert_eq!(second.headers[HEADER_AGENT_ID], "b");
            assert_eq!(second.body, body);
            second
                .reply(
                    "200 OK",
                    &json!({"jsonrpc":"2.0","id":1,"result":{"content":[],"isError":false}}),
                )
                .await;
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(4), async {
            tokio::join!(exercise, responder)
        })
        .await
        .unwrap();
        assert_eq!(result["isError"], false);
    }
}

#[tokio::test]
async fn uncertain_submission_never_retries_after_drop_or_500() {
    for send_500 in [false, true] {
        for tool in ["send", "reply"] {
            let server = mock().await;
            let rt = runtime(&server);
            let original = activate(&rt, 7, "token-old").bindings.clone();
            let params = json!({"name":tool,"arguments":{"fromAgentId":"a","text":"sample"}});
            let responder = async {
                let first = Request::take(&server, "POST /mcp").await;
                if send_500 {
                    first
                        .reply("500 Internal Server Error", &json!({"error":"boom"}))
                        .await;
                } else {
                    drop(first.stream);
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(rt.forward_tool(&params, original), responder)
            })
            .await
            .unwrap();
            assert_eq!(result, submission_unknown());
            assert!(
                tokio::time::timeout(Duration::from_millis(20), server.accept())
                    .await
                    .is_err()
            );
        }
    }
}

#[tokio::test]
async fn no_automatic_resend_and_no_fallback_after_binding_change() {
    for tool in ["resend_message", "send"] {
        let server = mock().await;
        let rt = runtime(&server);
        let original = activate(&rt, 7, "live").bindings.clone();
        let params = json!({"name":tool,"arguments":{"fromAgentId":"a"}});
        let responder = async {
            let req = Request::take(&server, "POST /mcp").await;
            if tool == "resend_message" {
                assert!(req.body["params"].get("_meta").is_none());
            } else {
                rt.bindings.send_replace(Arc::new(Bindings::default()));
                rt.active.send_replace(None);
            }
            drop(req);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(rt.forward_tool(&params, original), responder)
        })
        .await
        .unwrap();
        assert_eq!(result, submission_unknown());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), server.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn startup_unavailable_then_identification_reconnect_and_session_info_on_exact_binding() {
    let mock = mock().await;
    let root = tempfile::tempdir().unwrap();
    let mut rt = runtime(&mock);
    let host = Arc::get_mut(&mut rt).unwrap();
    host.client_name = "claude-code".into();
    host.host.env.insert(
        "CLAUDE_CONFIG_DIR".into(),
        root.path().to_string_lossy().into_owned(),
    );
    let owner = host.owner.clone().expect("current test process");
    let sidecar = root
        .path()
        .join("sessions")
        .join(format!("{}.json", owner.pid));
    std::fs::create_dir(sidecar.parent().unwrap()).unwrap();
    std::fs::write(&sidecar,json!({
        "pid":owner.pid,"procStart":owner.proc_start,"pidDomain":owner.pid_domain,"sessionId":"sid-recovery",
        "messagingSocketPath":"mock-unopened","cwd":"/synthetic","name":"甲","nameSource":"user"
    }).to_string()).unwrap();

    let exercise =
        async {
            let health = Request::take(&mock, "GET /health").await;
            health
                .reply("503 Service Unavailable", &json!({"code":"hub_draining"}))
                .await;
            let initial = Request::take(&mock, "POST /agents/register").await;
            initial
                .reply("503 Service Unavailable", &json!({"code":"hub_draining"}))
                .await;
            let mut previous = None;
            for token in ["first-token", "replacement-token"] {
                let reg = Request::take(&mock, "POST /agents/register").await;
                let saved = reg.body.clone();
                assert_eq!(saved["session"]["id"], "sid-recovery");
                assert_eq!(saved["identity"], "test-ns");
                reg.reply("201 Created", &saved).await;
                let (stream, _) = mock.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                ws.send(WsMsg::Text(
                    json!({"type":"snapshot","agents":[]}).to_string().into(),
                ))
                .await
                .unwrap();
                let claim: Value =
                    serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap())
                        .unwrap();
                assert_eq!(claim["type"], "identify");
                assert_eq!(claim["identity"], "test-ns");
                assert_eq!(claim["profile"], oab_sys::hub::profile_name());
                assert_eq!(claim["agentId"], saved["agentId"]);
                let epoch = claim["sessionEpoch"].as_u64().unwrap();
                assert!(epoch > previous.unwrap_or_default());
                previous = Some(epoch);
                ws.send(WsMsg::Text(json!({
                "type":"identified","agentIds":[saved["agentId"]],"agentId":saved["agentId"],
                "instanceId":"synthetic-hub","sessionToken":token,"sessionEpoch":epoch
            }).to_string().into())).await.unwrap();
                // Ordinary sender-visible events are not native delivery instructions.
                ws.send(WsMsg::Text(
                    json!({"type":"channel.message","data":{"fromAgentId":"a"}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
                ws.send(WsMsg::Ping(vec![1, 2, 3].into())).await.unwrap();
                assert_eq!(
                    ws.next().await.unwrap().unwrap(),
                    WsMsg::Pong(vec![1, 2, 3].into())
                );
                let params = json!({"name":"manage_session","arguments":{}});
                let reply = async {
                    let req = Request::take(&mock, "POST /mcp").await;
                    assert_eq!(req.body["params"]["arguments"]["identity"], "test-ns");
                    assert_eq!(req.headers[HEADER_AGENT_ID], saved["agentId"]);
                    assert_eq!(req.headers[HEADER_SESSION_TOKEN], token);
                    req.reply(
                        "200 OK",
                        &json!({"jsonrpc":"2.0","id":1,"result":{"content":[],"isError":false}}),
                    )
                    .await;
                };
                let (result, ()) = tokio::join!(rt.call_tool(&params), reply);
                assert_eq!(result["isError"], false);
                if token == "first-token" {
                    ws.close(None).await.unwrap();
                } else {
                    use tokio_tungstenite::tungstenite::protocol::{
                        frame::coding::CloseCode, CloseFrame,
                    };
                    ws.close(Some(CloseFrame {
                        code: CloseCode::Library(4001),
                        reason: "superseded".into(),
                    }))
                    .await
                    .unwrap();
                    assert!(
                        tokio::time::timeout(Duration::from_millis(400), mock.accept())
                            .await
                            .is_err()
                    );
                    assert!(rt.active.borrow().is_none());
                }
            }
        };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(rt.clone().background(), exercise);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn retired_omp_stdio_fails_closed_before_health_or_registration() {
    let server = mock().await;
    let opts = runtime(&server).opts.clone();
    let input=concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"clientInfo\":{\"name\":\"omp-coding-agent\"}}}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"send\",\"arguments\":{}}}\n"
    );
    let (writer, mut reader) = tokio::io::duplex(4096);
    let mut text = String::new();
    let (sent, read) = tokio::join!(
        run_mcp_streams(opts, input.as_bytes(), writer),
        reader.read_to_string(&mut text)
    );
    sent.unwrap();
    read.unwrap();
    let replies: Vec<Value> = text
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(replies[0]["error"]["code"], -32600);
    assert_eq!(replies[1]["result"]["isError"], true);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), server.accept())
            .await
            .is_err()
    );
}

async fn hub_link(
    server: &TcpListener,
    token: &str,
) -> (tokio_tungstenite::WebSocketStream<TcpStream>, u64) {
    let req = Request::take(server, "POST /agents/register").await;
    let body = req.body.clone();
    req.reply("201 Created", &body).await;
    let (socket, _) = server.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
    let claim: Value =
        serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(claim["agentIds"], json!(["a"]));
    let epoch = claim["sessionEpoch"].as_u64().unwrap();
    ws.send(WsMsg::Text(
        json!({
            "type":"identified_sessions","sessionEpoch":epoch,"agentIds":["a"],
            "sessionToken":token,"instanceId":"synthetic-hub",
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    (ws, epoch)
}

#[tokio::test]
async fn slow_native_handoff_does_not_block_pong_or_reconnect_and_reports_once_to_successor() {
    let server = mock().await;
    let native = mock().await;
    let rt = runtime(&server);
    let mut route = routes().as_ref().clone();
    route.sessions.remove("b");
    let session = route.sessions.get_mut("a").unwrap();
    session.harness = "antigravity".into();
    session.endpoint = DeliveryEndpoint::AntigravityLs {
        owner: rt.owner.clone().unwrap(),
        url: base(&native),
        csrf: "mock-csrf".into(),
        cascade_id: "sid-A".into(),
    };
    rt.bindings.send_replace(Arc::new(route));
    let exercise = async {
        let health = Request::take(&server, "GET /health").await;
        health
            .reply(
                "200 OK",
                &json!({"product":"open-agent-bridge","protocolMajor":2,"status":"ok",
            "hub":{"profile":oab_sys::hub::profile_name()}}),
            )
            .await;
        let (mut old, epoch) = hub_link(&server, "old-token").await;
        let message = json!({
            "type":"channel.message","sessionEpoch":epoch,"deliveryToken":"pinned","targetSessionId":"sid-A",
            "data":{"toAgentId":"a","fromAgentId":"b","identity":"test-ns","attemptCount":1,
                "createdAt":1,"conversationId":"c","messageId":"m","content":"sample"}
        });
        for _ in 0..2 {
            old.send(WsMsg::Text(message.to_string().into()))
                .await
                .unwrap();
        }
        let read = Request::take(
            &native,
            "POST /exa.language_server_pb.LanguageServerService/GetCascadeTrajectory",
        )
        .await;
        assert_eq!(read.body["cascadeId"], "sid-A");
        read.reply("200 OK", &json!({})).await;
        let call = Request::take(
            &native,
            "POST /exa.language_server_pb.LanguageServerService/SendUserCascadeMessage",
        )
        .await;
        assert_eq!(call.body["cascadeId"], "sid-A");
        assert!(call.body["items"][0]["text"]
            .as_str()
            .unwrap()
            .contains("fromAgentId: \"a\""));
        // Hold the native response open while the WS pings, closes, and
        // re-identifies. A synchronous WS handoff would deadlock here.
        old.send(WsMsg::Ping(vec![7].into())).await.unwrap();
        assert_eq!(
            old.next().await.unwrap().unwrap(),
            WsMsg::Pong(vec![7].into())
        );
        old.close(None).await.unwrap();
        let (mut new, current) = hub_link(&server, "new-token").await;
        assert!(current > epoch);
        call.reply("200 OK", &json!({"cascadeId":"sid-A"})).await;
        let ack = Request::take(&server, "POST /channel/ack").await;
        assert_eq!(ack.headers[HEADER_SESSION_TOKEN], "new-token");
        assert_eq!(ack.body["sessionEpoch"], epoch);
        assert_eq!(ack.body["deliveryToken"], "pinned");
        assert_eq!(ack.body["nativeSessionId"], "sid-A");
        assert_eq!(ack.body["state"], "accepted");
        assert!(ack.body.get("nativeEntryId").is_none());
        let receipt = ack.body.clone();
        ack.reply("200 OK", &receipt).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), native.accept())
                .await
                .is_err()
        );
        new.send(WsMsg::Text(json!({"type":"superseded"}).to_string().into()))
            .await
            .unwrap();
    };
    tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(rt.clone().background(), exercise);
    })
    .await
    .unwrap();
}
