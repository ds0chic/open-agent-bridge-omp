use crate::state::{AgentQuery, AppState};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use oab_connectors::selector::{format_candidate, resolve_target};
use oab_protocol::api::{
    ConnectorSetupRequest, DiscoveredSession, MetadataUpdateRequest, ReplyRequest,
    SendRequest,
};
use oab_protocol::mcp::{
    decode_header_utf8, mcp_tool_definitions, JsonRpcRequest, HEADER_AGENT_ID, HEADER_AGENT_NAME,
    HEADER_AGENT_NAME_ENCODED,
};
use serde_json::{json, Value};
use std::sync::Arc;

pub fn router() -> Router<Arc<AppState>> {
    Router::new().route(
        "/mcp",
        get(handle_mcp_get).post(handle_mcp_post).delete(handle_mcp_delete),
    )
}

async fn handle_mcp_get(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    Json(json!({
        "name": "open-agent-bridge",
        "version": env!("CARGO_PKG_VERSION"),
        "transport": "streamable-http",
        "endpoint": state.http_mcp_endpoint().await,
        "tools": mcp_tool_definitions().len(),
    }))
}

async fn handle_mcp_delete() -> impl IntoResponse {
    StatusCode::OK
}

async fn handle_mcp_post(
    State(state): State<Arc<AppState>>,
    addr: crate::CallerAddress,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let may_wake = crate::local_wake_allowed(addr, &headers);
    let caller_id = headers
        .get(HEADER_AGENT_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let caller_name = headers
        .get(HEADER_AGENT_NAME_ENCODED)
        .and_then(|v| v.to_str().ok())
        .and_then(decode_header_utf8)
        .or_else(|| {
            headers
                .get(HEADER_AGENT_NAME)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        });

    if let Some(arr) = payload.as_array() {
        let mut responses = Vec::new();
        if arr.len() > 64 {
            return (StatusCode::PAYLOAD_TOO_LARGE, Json(json!({ "error": "batch exceeds 64 requests" }))).into_response();
        }
        for item in arr {
            if let Ok(req) = serde_json::from_value::<JsonRpcRequest>(item.clone()) {
                if let Some(resp) = handle_single_rpc(&state, req, caller_id.as_deref(), caller_name.as_deref(), may_wake).await {
                    responses.push(resp);
                }
            }
        }
        if responses.is_empty() {
            return StatusCode::ACCEPTED.into_response();
        }
        return Json(Value::Array(responses)).into_response();
    }

    let req: JsonRpcRequest = match serde_json::from_value(payload) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                })),
            )
                .into_response()
        }
    };

    match handle_single_rpc(&state, req, caller_id.as_deref(), caller_name.as_deref(), may_wake).await {
        Some(resp) => Json(resp).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

async fn handle_single_rpc(
    state: &Arc<AppState>,
    req: JsonRpcRequest,
    caller_id: Option<&str>,
    caller_name: Option<&str>,
    may_wake: bool,
) -> Option<Value> {
    match req.method.as_str() {
        "initialize" => req.id.map(|id_val| {
            let proto = req
                .params
                .get("protocolVersion")
                .and_then(|v| v.as_str())
                .unwrap_or("2025-06-18");
            json!({
                "jsonrpc": "2.0",
                "id": id_val,
                "result": {
                    "protocolVersion": proto,
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": "open-agent-bridge", "version": env!("CARGO_PKG_VERSION") }
                }
            })
        }),
        "notifications/initialized" => None,
        "ping" => req
            .id
            .map(|id_val| json!({ "jsonrpc": "2.0", "id": id_val, "result": {} })),
        "tools/list" => req.id.map(|id_val| {
            json!({
                "jsonrpc": "2.0",
                "id": id_val,
                "result": { "tools": mcp_tool_definitions() }
            })
        }),
        "tools/call" => {
            let name = req
                .params
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let args = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let result = if name == "wake_session" && (!may_wake || req.id.is_none()) {
                err_text("Wake requires a direct local request with a reply id.")
            } else {
                execute_mcp_tool(state, name, args, caller_id, caller_name).await
            };
            req.id.map(|id_val| {
                json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": result
                })
            })
        }
        other => req.id.map(|id_val| {
            json!({
                "jsonrpc": "2.0",
                "id": id_val,
                "error": { "code": -32601, "message": format!("Method not found: {other}") }
            })
        }),
    }
}

fn ok_text(text: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": text.into() }]
    })
}

fn ok_json_text(summary: &str, data: Value) -> Value {
    ok_text(format!(
        "{summary}\n\n{}",
        serde_json::to_string_pretty(&data).unwrap_or_default()
    ))
}

fn err_text(text: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": text.into() }],
        "isError": true
    })
}

pub async fn execute_mcp_tool(
    state: &Arc<AppState>,
    name: &str,
    args: Value,
    caller_id: Option<&str>,
    caller_name: Option<&str>,
) -> Value {
    let identity = args
        .get("identity")
        .and_then(|v| v.as_str())
        .unwrap_or("global");

    match name {
        "hub_status" => {
            let status = match state.server_status(identity).await {
                Ok(s) => s,
                Err(e) => return err_text(e.to_string()),
            };
            let summary = format!(
                "OAB Server {} | online={} surrogates={} sleeping={} deep_sleep={} recoverable={} needs_attach={} unbridged={} | pending={} archived={} ws={} | httpMcp={}",
                status.version,
                status.counts.online,
                status.counts.surrogates,
                status.counts.sleeping,
                status.counts.deep_sleep,
                status.counts.recoverable,
                status.counts.needs_attach,
                status.counts.unbridged,
                status.counts.pending_replies,
                status.counts.suppressed_conversations,
                status.counts.ws_connections,
                status.http_mcp_endpoint
            );
            ok_json_text(&summary, serde_json::to_value(&status).unwrap_or_default())
        }
        "list_peers" => {
            let force = args.get("refresh").and_then(|v| v.as_bool()).unwrap_or(false);
            let mesh = state.tailscale.status_or_refresh(force).await;
            if !mesh.enabled {
                return ok_json_text(
                    "Tailscale cross-device mesh is disabled on this server.",
                    serde_json::to_value(&mesh).unwrap_or_default(),
                );
            }
            let lines: Vec<String> = mesh
                .peers
                .iter()
                .map(|p| {
                    let role = if p.is_self { " (self)" } else { "" };
                    let addr = p.preferred_addr.as_deref().unwrap_or("-");
                    format!(
                        "[{}] {}{} ({}, addr={}, state={:?}, sessions={})",
                        p.peer_id,
                        p.display_name,
                        role,
                        p.os,
                        addr,
                        p.bridge_state,
                        p.online_sessions
                    )
                })
                .collect();
            let header = format!(
                "Tailscale Mesh ({}) | listen={} | peers={}\n{}",
                mesh.backend_state,
                mesh.listen_addr.as_deref().unwrap_or("unbound"),
                mesh.peers.len(),
                lines.join("\n")
            );
            ok_json_text(&header, serde_json::to_value(&mesh).unwrap_or_default())
        }
        "wake_session" => {
            let req: oab_protocol::api::WakeRequest = match serde_json::from_value(args) {
                Ok(req) => req,
                Err(e) => return err_text(format!("Expected one exact local target: {e}")),
            };
            match state.wake_session(req, caller_id).await {
                Ok(answer) => ok_json_text(
                    if answer.changed { "Routing reactivated." } else { "Already active." },
                    json!(answer),
                ),
                Err((_, reason)) => err_text(reason),
            }
        }
        "find_sessions" => {
            let wanted = match args.get("state") {
                None => None,
                Some(v) => match serde_json::from_value::<oab_protocol::api::LifecycleState>(v.clone()) {
                    Ok(state) => Some(state),
                    Err(_) => return err_text("state must be active, sleeping or deep_sleep."),
                },
            };
            let pick = match args.get("view") {
                None => false,
                Some(v) if v == "pick" => true,
                Some(v) if v == "full" => false,
                _ => return err_text("view must be full or pick."),
            };
            let include_dropped = args
                .get("includeDropped")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let include_peers = args
                .get("includePeers")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let peer_filter = args.get("peer").and_then(|v| v.as_str());
            let harness_filter = args
                .get("harness")
                .and_then(|v| v.as_str())
                .map(str::to_lowercase);
            let query = args.get("query").and_then(|v| v.as_str()).map(str::to_string);

            let mut sessions: Vec<DiscoveredSession> = match state
                .discover_sessions_federated(identity, include_peers, peer_filter)
                .await
            {
                Ok(s) => s,
                Err(e) => return err_text(e.to_string()),
            };
            if let Some(wanted) = wanted {
                sessions.retain(|s| s.lifecycle.is_some_and(|l| l.state == wanted));
            }
            if !include_dropped {
                sessions.retain(|s| s.ws_connected || s.agent_id.is_some());
            }
            if let Some(ref h) = harness_filter {
                sessions.retain(|s| s.harness.to_lowercase() == *h);
            }
            if let Some(ref q) = query {
                let low = q.trim().trim_start_matches('#').to_lowercase();
                if !low.is_empty() {
                    sessions.retain(|s| {
                        s.short_id.to_lowercase().contains(&low)
                            || s.agent_id.as_deref().is_some_and(|id| id.to_lowercase().contains(&low))
                            || s.native_session_id.as_deref().is_some_and(|id| id.to_lowercase().contains(&low))
                            || s.project_name.to_lowercase().contains(&low)
                            || s.project_path.to_lowercase().contains(&low)
                            || s.name
                                .as_deref()
                                .is_some_and(|n| n.to_lowercase().contains(&low))
                            || s.remarks
                                .as_deref()
                                .is_some_and(|r| r.to_lowercase().contains(&low))
                            || s.pid.is_some_and(|p| p.to_string() == low)
                            || s.peer_id
                                .as_deref()
                                .is_some_and(|p| p.to_lowercase().contains(&low))
                            || s.peer_display_name
                                .as_deref()
                                .is_some_and(|d| d.to_lowercase().contains(&low))
                    });
                }
            }
            if pick {
                let rows: Vec<_> = sessions.iter().map(|s| json!({
                    "agentId":s.agent_id, "name":s.name, "harness":s.harness, "project":s.project_name,
                    "bridgeState":s.bridge_state, "lifecycle":s.lifecycle,
                })).collect();
                return ok_text(Value::Array(rows).to_string());
            }
            if sessions.is_empty() {
                return ok_text("No matching sessions found.");
            }
            let lines: Vec<String> = sessions.iter().map(|s| {
                let mut line = format_candidate(s);
                if let Some(l) = s.lifecycle {
                    line.push_str(&format!(" routing={}", serde_json::to_value(l.state).unwrap_or_default()));
                }
                line
            }).collect();
            ok_json_text(&lines.join("\n"), serde_json::to_value(&sessions).unwrap_or_default())
        }
        "list_agents" => {
            let include_clients = args
                .get("includeClients")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let healthy_only = args.get("healthyOnly").and_then(|v| v.as_bool());
            let mut entries = state
                .list_agents_enriched(&AgentQuery {
                    skill: args.get("skill").and_then(|v| v.as_str()).map(str::to_string),
                    project: args.get("project").and_then(|v| v.as_str()).map(str::to_string),
                    healthy: healthy_only,
                    transport: None,
                    identity: Some(identity.to_string()),
                    entry_type: None,
                })
                .await;
            if !include_clients {
                entries.retain(|e| e.registration.entry_type.as_deref() != Some("client"));
            }
            ok_text(serde_json::to_string_pretty(&entries).unwrap_or_default())
        }
        "send" => {
            let Some(message) = args.get("message").and_then(|v| v.as_str()) else {
                return err_text("`message` is required.");
            };
            let broadcast = args.get("broadcast").and_then(|v| v.as_bool());
            let target = args.get("target").and_then(|v| v.as_str()).map(str::to_string);
            let req = SendRequest {
                target,
                session_id: args.get("sessionId").and_then(|v| v.as_str()).map(str::to_string),
                broadcast,
                message: message.to_string(),
                from_agent_id: caller_id
                    .map(str::to_string)
                    .or_else(|| args.get("fromAgentId").and_then(|v| v.as_str()).map(str::to_string))
                    .or_else(|| Some("oab-http-mcp".into())),
                from_agent_name: caller_name
                    .map(str::to_string)
                    .or_else(|| args.get("fromAgentName").and_then(|v| v.as_str()).map(str::to_string))
                    .or_else(|| Some("oab-mcp".into())),
                conversation_id: args
                    .get("conversationId")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                identity: Some(identity.to_string()),
                expects_response: args.get("expectsResponse").and_then(|v| v.as_bool()),
                mode: None,
                auto_heal: args.get("autoHeal").and_then(|v| v.as_bool()),
            };
            match state.send_v2(req).await {
                Ok(val) => ok_json_text("Sent message(s)", val),
                Err((_, msg)) => err_text(msg),
            }
        }
        "message_client_session" => {
            let Some(message) = args.get("message").and_then(|v| v.as_str()) else {
                return err_text("`message` is required.");
            };
            let str_arg = |k: &str| args.get(k).and_then(|v| v.as_str()).map(str::to_string);
            let mut target = str_arg("clientId").or_else(|| str_arg("target"));
            let session_id = str_arg("sessionId");
            if target.is_none() && session_id.is_none() {
                if let Some(project) = str_arg("project") {
                    match state
                        .resolve_project_target(&project, str_arg("clientType").as_deref(), identity)
                        .await
                    {
                        Ok(aid) => target = Some(aid),
                        Err((_, msg)) => return err_text(msg),
                    }
                }
            }
            let req = SendRequest {
                target,
                session_id,
                broadcast: None,
                message: message.to_string(),
                from_agent_id: caller_id
                    .map(str::to_string)
                    .or_else(|| Some("oab-http-mcp".into())),
                from_agent_name: caller_name.map(str::to_string).or_else(|| Some("oab-mcp".into())),
                conversation_id: str_arg("conversationId"),
                identity: Some(identity.to_string()),
                expects_response: args.get("expectsResponse").and_then(|v| v.as_bool()),
                mode: None,
                auto_heal: args.get("autoHeal").and_then(|v| v.as_bool()),
            };
            match state.send_v2(req).await {
                Ok(val) => ok_json_text("Sent client session message", val),
                Err((_, msg)) => err_text(msg),
            }
        }
        "reply" => {
            let Some(message) = args.get("message").and_then(|v| v.as_str()) else {
                return err_text("`message` is required.");
            };
            let req = ReplyRequest {
                message: message.to_string(),
                from_agent_id: caller_id
                    .map(str::to_string)
                    .or_else(|| args.get("fromAgentId").and_then(|v| v.as_str()).map(str::to_string))
                    .or_else(|| Some("oab-http-mcp".into())),
                from_agent_name: caller_name
                    .map(str::to_string)
                    .or_else(|| args.get("fromAgentName").and_then(|v| v.as_str()).map(str::to_string))
                    .or_else(|| Some("oab-mcp".into())),
                agent_id: args.get("agentId").and_then(|v| v.as_str()).map(str::to_string),
                conversation_id: args
                    .get("conversationId")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                reply_to: args.get("replyTo").and_then(|v| v.as_str()).map(str::to_string),
                to: args.get("to").and_then(|v| v.as_str()).map(str::to_string),
                identity: Some(identity.to_string()),
            };
            match state.reply_v2(req).await {
                Ok(val) => ok_json_text("Replied", val),
                Err((_, msg)) => err_text(msg),
            }
        }
        "heal_session" => {
            let target = args.get("target").and_then(|v| v.as_str());
            let all = args.get("all").and_then(|v| v.as_bool()).unwrap_or(target.is_none());
            let gc = args.get("gc").and_then(|v| v.as_bool()).unwrap_or(false);
            let (report, gc_report) = match state.heal_targets(target, all, gc, identity).await {
                Ok(r) => r,
                Err(e) => return err_text(e.to_string()),
            };
            let mut lines: Vec<String> = report
                .results
                .iter()
                .map(|r| {
                    format!(
                        "[{}] #{} ({}) action={}: {}",
                        if r.ok { "OK" } else { "ERR" },
                        r.target,
                        r.harness,
                        r.action,
                        r.detail
                    )
                })
                .collect();
            if let Some(ref gc_rep) = gc_report {
                lines.push(format!(
                    "GC: removed {} stale sidecar(s), {} dead surrogate(s)",
                    gc_rep.removed_sidecars, gc_rep.removed_agents
                ));
            }
            if lines.is_empty() {
                lines.push("No recoverable dropped sessions found.".into());
            }
            ok_json_text(
                &lines.join("\n"),
                json!({
                    "healReport": report,
                    "gcReport": gc_report
                }),
            )
        }
        "manage_session" => {
            let action = args
                .get("action")
                .and_then(|v| v.as_str())
                .unwrap_or("inspect");
            let target = args
                .get("target")
                .and_then(|v| v.as_str())
                .or(caller_id);

            match action {
                "inspect" => {
                    let sessions = match state.discover_sessions(identity).await {
                        Ok(s) => s,
                        Err(e) => return err_text(e.to_string()),
                    };
                    let Some(t) = target else {
                        return ok_json_text("All sessions", serde_json::to_value(sessions).unwrap_or_default());
                    };
                    match resolve_target(t, &sessions) {
                        Ok(s) => ok_json_text(&format_candidate(s), serde_json::to_value(s).unwrap_or_default()),
                        Err(e) => err_text(e.to_string()),
                    }
                }
                "update" => {
                    let Some(t) = target else {
                        return err_text("`target` (or caller session binding) is required for action='update'.");
                    };
                    let req = MetadataUpdateRequest {
                        target: Some(t.to_string()),
                        client: None,
                        session_id: None,
                        identity: Some(identity.to_string()),
                        name: args.get("name").and_then(|v| v.as_str()).map(str::to_string),
                        remarks: args.get("remarks").and_then(|v| v.as_str()).map(str::to_string),
                    };
                    match state.update_session_metadata(&req).await {
                        Ok(meta) => ok_json_text("Updated session metadata", serde_json::to_value(meta).unwrap_or_default()),
                        Err((_, msg)) => err_text(msg),
                    }
                }
                "remove" => {
                    let Some(t) = target else {
                        return err_text("`target` is required for action='remove'.");
                    };
                    match state.remove_session(t, identity).await {
                        Ok(ids) => ok_json_text("Removed session from Hub", json!({ "removedAgentIds": ids })),
                        Err((_, msg)) => err_text(msg),
                    }
                }
                other => err_text(format!("Unknown manage_session action: {other} (expected inspect|update|remove)")),
            }
        }
        "session_info" => {
            let new_name = args.get("name").and_then(|v| v.as_str()).map(str::to_string);
            let new_remarks = args.get("remarks").and_then(|v| v.as_str()).map(str::to_string);
            if new_name.is_some() || new_remarks.is_some() {
                if let Some(cid) = caller_id {
                    if let Err((_, msg)) = state
                        .update_session_metadata(&MetadataUpdateRequest {
                            target: Some(cid.to_string()),
                            client: None,
                            session_id: None,
                            identity: Some(identity.to_string()),
                            name: new_name,
                            remarks: new_remarks,
                        })
                        .await
                    {
                        return err_text(msg);
                    }
                } else {
                    return err_text("HTTP MCP caller has no bound session; use `manage_session(action='update', target=...)` instead.");
                }
            }
            if let Some(cid) = caller_id {
                let bound_entry = state.agents.read().await.get(cid).and_then(|e| {
                    (e.registration.identity.as_deref().unwrap_or("global") == identity)
                        .then_some(e.registration.clone())
                });
                if let Some(reg) = bound_entry {
                    let (client, sid, name, remarks, transport) = match reg.session {
                        Some(s) => (s.client, s.id, s.name, s.remarks, s.transport),
                        None => (String::new(), String::new(), None, None, None),
                    };
                    return ok_json_text(
                        "Session info",
                        json!({
                            "agentId": reg.agent_id,
                            "callerId": cid,
                            "client": client,
                            "sessionId": sid,
                            "name": name,
                            "remarks": remarks,
                            "transport": transport,
                            "identity": identity,
                            "httpMcpEndpoint": state.http_mcp_endpoint().await
                        }),
                    );
                }
            }
            ok_json_text(
                "HTTP MCP session info",
                json!({
                    "callerId": caller_id.unwrap_or("oab-http-mcp"),
                    "identity": identity,
                    "httpMcpEndpoint": state.http_mcp_endpoint().await
                }),
            )
        }
        "channel_inbox" => {
            if let Some(conv_id) = args.get("conversationId").and_then(|v| v.as_str()) {
                let inc_sup = args
                    .get("includeSuppressed")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                return match state.conversation_in(conv_id, Some(identity), inc_sup) {
                    Ok(Some(snap)) => ok_text(serde_json::to_string_pretty(&snap).unwrap_or_default()),
                    Ok(None) => err_text(format!("Conversation {conv_id} not found.")),
                    Err(e) => err_text(e.to_string()),
                };
            }
            let pending_only = args
                .get("pendingOnly")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let inc_sup = args
                .get("includeSuppressed")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(50).min(200) as u32;
            let offset = args.get("offset").and_then(Value::as_u64).unwrap_or(0).min(u32::MAX.into()) as u32;
            match state.store.conversation_page(Some(identity), None, pending_only, inc_sup, limit, offset) {
                Ok(list) => ok_text(serde_json::to_string_pretty(&list).unwrap_or_default()),
                Err(e) => err_text(e.to_string()),
            }
        }
        "channel_clear" => {
            let revive = args.get("revive").and_then(|v| v.as_bool()).unwrap_or(false);
            if revive {
                let Some(conv_id) = args.get("conversationId").and_then(|v| v.as_str()) else {
                    return err_text("`conversationId` is required when `revive=true`.");
                };
                return match state.set_conversation_archived(conv_id, Some(identity), false) {
                    Ok(true) => ok_text(format!("Revived conversation {conv_id}.")),
                    Ok(false) => err_text(format!("Conversation {conv_id} was not archived.")),
                    Err(e) => err_text(e.to_string()),
                };
            }

            if args.get("all").and_then(|v| v.as_bool()).unwrap_or(false) {
                let list = match state.conversations_in(Some(identity), false, false) {
                    Ok(list) => list,
                    Err(e) => return err_text(e.to_string()),
                };
                let mut count = 0usize;
                for c in list {
                    match state.set_conversation_archived(&c.conversation_id, Some(identity), true) {
                        Ok(true) => count += 1,
                        Ok(false) => {}
                        Err(e) => return err_text(format!("Cleared {count} conversation(s), then failed: {e}")),
                    }
                }
                return ok_text(format!("Cleared {count} conversation(s)."));
            }

            let Some(conv_id) = args.get("conversationId").and_then(|v| v.as_str()) else {
                return err_text("Provide `conversationId` or `all=true`.");
            };
            match state.set_conversation_archived(conv_id, Some(identity), true) {
                Ok(true) => ok_text(format!("Archived conversation {conv_id}.")),
                Ok(false) => err_text(format!("Conversation {conv_id} not found.")),
                Err(e) => err_text(e.to_string()),
            }
        }
        "message_status" => {
            let Some(msg_id) = args.get("messageId").and_then(|v| v.as_str()) else {
                return err_text("`messageId` is required.");
            };
            let conv_id = match args.get("conversationId").and_then(|v| v.as_str()) {
                Some(c) => c.to_string(),
                None => match state.store.get_message(msg_id) {
                    Ok(Some(m)) => m.conversation_id,
                    Ok(None) => return err_text(format!("Message {msg_id} not found.")),
                    Err(e) => return err_text(e.to_string()),
                },
            };
            match state.message_status_view(&conv_id, msg_id, Some(identity)).await {
                Ok(Some(view)) => ok_text(serde_json::to_string_pretty(&view).unwrap_or_default()),
                Ok(None) => err_text(format!("Message {msg_id} not found.")),
                Err((_, msg)) => err_text(msg),
            }
        }
        "resend_message" => {
            let Some(msg_id) = args.get("messageId").and_then(|v| v.as_str()) else {
                return err_text("`messageId` is required.");
            };
            let conv_id = match args.get("conversationId").and_then(|v| v.as_str()) {
                Some(c) => c.to_string(),
                None => match state.store.get_message(msg_id) {
                    Ok(Some(m)) => m.conversation_id,
                    Ok(None) => return err_text(format!("Message {msg_id} not found.")),
                    Err(e) => return err_text(e.to_string()),
                },
            };
            match state.resend(&conv_id, msg_id, Some(identity)).await {
                Ok(msg) => ok_json_text("Resent message", json!(msg)),
                Err((_, detail)) => err_text(detail["error"].as_str().unwrap_or("Resend failed")),
            }
        }
        "manage_connectors" => {
            let action = args
                .get("action")
                .and_then(|v| v.as_str())
                .unwrap_or("list");
            match action {
                "list" | "doctor" => {
                    let descriptors = state.list_harnesses(identity).await;
                    let summary: Vec<String> = descriptors
                        .iter()
                        .map(|d| {
                            format!(
                                "[{}] {} (mode={:?}, plainMcp={}, status={})",
                                d.id,
                                d.display_name,
                                d.connector_mode,
                                if d.plain_mcp_supported { "yes" } else { "NO" },
                                d.status_detail
                            )
                        })
                        .collect();
                    ok_json_text(
                        &summary.join("\n"),
                        serde_json::to_value(descriptors).unwrap_or_default(),
                    )
                }
                "setup" => {
                    let Some(harness_id) = args.get("harness").and_then(|v| v.as_str()) else {
                        return err_text("`harness` is required for action='setup'.");
                    };
                    let req = ConnectorSetupRequest {
                        project_path: args
                            .get("projectPath")
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                        identity: Some(identity.to_string()),
                        desktop: args.get("desktop").and_then(|v| v.as_bool()),
                        backend_url: args
                            .get("backendUrl")
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                    };
                    match state.setup_harness(harness_id, &req).await {
                        Ok(res) => ok_json_text(&res.detail, serde_json::to_value(&res).unwrap_or_default()),
                        Err((_, msg)) => err_text(msg),
                    }
                }
                other => err_text(format!("Unknown manage_connectors action: {other}")),
            }
        }
        "agent_bridge_guide" => {
            let endpoint = state.http_mcp_endpoint().await;
            ok_text(format!(
                "# Open Agent Bridge V2 Guide\n\n\
                ## 1. Two Planes (Why OAB is NOT just a plain MCP server)\n\
                - **Tool Plane (`POST {}` or `oab mcp start`)**: Gives agents tools (`hub_status`, `find_sessions`, `wake_session`, `send`, `reply`, `heal_session`, `manage_session`, `channel_inbox`, `channel_clear`, `message_status`, `resend_message`, `manage_connectors`). Pure HTTP MCP works backend-only for orchestrators & scripts.\n\
                - **Wake & Session-Binding Plane (`HarnessConnector`)**: Standard MCP is request/response only; an idle coding agent sleeps between turns. Each Harness needs its own local connector (`claude` child env pipe, `omp`/`opencode` host extension pipe, `antigravity` hook+CSRF attach, `codex` app-server WS wrapper, `grok` ACP leader, `dsh` WS plugin) to wake the sleeping LLM and bind exact OS PID + native session ID.\n\n\
                ## 2. Exact Addressing & Tailscale Cross-Device Mesh\n\
                `send`, `message_client_session`, `heal_session` and `manage_session` take only the full `agentId` or the full native session id (`sessionId`) from `find_sessions`/`list_agents`. For remote Tailscale peer devices (inspected via `list_peers` or `find_sessions(includePeers=true)`), address remote sessions as `<peerId>::<agentId>`. Remote agents reply back automatically with `reply(message=...)`.\n\n\
                ## 3. 100% UI Parity\n\
                Every button in `oab-panel` calls `/api/v1/*` and has a 1:1 MCP tool equivalent here.",
                endpoint
            ))
        }
        other => err_text(format!("Unknown tool: {other}")),
    }
}
