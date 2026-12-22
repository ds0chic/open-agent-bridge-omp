use crate::state::{registry::SessionBinding,submissions::client_key};
use oab_protocol::mcp::HEADER_CLIENT_MESSAGE_ID;
use oab_store::ClientRequest;
use crate::state::{AppState, Submission};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use oab_connectors::selector::{format_candidate, resolve_target};
use oab_protocol::api::{
    DiscoveredSession, MetadataUpdateRequest, ReplyRequest,
    DshMode, SendRequest,
};
use oab_protocol::compat::{is_unknown_failure, ChannelDeliveryState};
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
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let auth=match state.authenticate(&headers).await {
        Ok(auth)=>auth,
        Err(code)=>return (code,Json(json!({"error":"invalid session credentials"}))).into_response(),
    };
    let caller_id=auth.as_ref().map(|(id,_)|id.clone()).or_else(||{
        headers.get(HEADER_AGENT_ID).and_then(|v|v.to_str().ok()).map(str::to_owned)
    }).or_else(||headers.get(oab_protocol::mcp::HEADER_AGENT_ID_ENCODED)
        .and_then(|v|v.to_str().ok()).and_then(decode_header_utf8));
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

    let caller=Caller{headers:&headers,auth:auth.as_ref(),id:caller_id.as_deref(),name:caller_name.as_deref()};
    if let Some(arr) = payload.as_array() {
        if arr.len()>1 && headers.contains_key(HEADER_CLIENT_MESSAGE_ID) {
            return (StatusCode::BAD_REQUEST,Json(json!({"error":"use a per-request _meta.clientMessageId in a batch"}))).into_response();
        }
        let mut responses = Vec::new();
        if arr.len() > 64 {
            return (StatusCode::PAYLOAD_TOO_LARGE, Json(json!({ "error": "batch exceeds 64 requests" }))).into_response();
        }
        for item in arr {
            if let Ok(req) = serde_json::from_value::<JsonRpcRequest>(item.clone()) {
                if let Some(resp) = handle_single_rpc(&state, req, &caller).await {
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

    match handle_single_rpc(&state, req, &caller).await {
        Some(resp) => Json(resp).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

struct Caller<'a> {
    headers:&'a HeaderMap,
    auth:Option<&'a (String,SessionBinding)>,
    id:Option<&'a str>,
    name:Option<&'a str>,
}

async fn handle_single_rpc(
    state: &Arc<AppState>,
    req: JsonRpcRequest,
    caller:&Caller<'_>,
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
            let result = scoped_call(state,name,args,caller,req.params.get("_meta").and_then(|v|v.get("clientMessageId"))).await;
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

async fn scoped_call(state:&Arc<AppState>,name:&str,mut args:Value,caller:&Caller<'_>,meta:Option<&Value>)->Value {
    let Some(object)=args.as_object_mut() else {return err_text("arguments must be an object.")};
    let mut actor=caller.id.map(str::to_owned);
    if let Some(value)=object.get("fromAgentId") {
        let Some(id)=value.as_str() else {return err_text("Invalid fromAgentId.")};
        let same_session=caller.auth.is_some_and(|(_,p)|p.session==id && !id.is_empty());
        if actor.as_deref().is_some_and(|v|v!=id) && !same_session {
            return err_text("fromAgentId does not match the caller.");
        }
        if actor.is_none() {actor=Some(id.to_owned());}
    }
    let mut identity=match object.get("identity") {
        None=>None,Some(Value::String(v))=>Some(v.clone()),_=>return err_text("Invalid identity."),
    };
    if state.bind_actor(caller.auth,&mut actor,&mut identity).await.is_err() {
        return err_text("Session, actor or identity mismatch.");
    }
    let identity=identity.unwrap_or_else(||"global".into());
    if caller.auth.is_some(){object.insert("identity".into(),json!(identity));}
    let key=match client_key(caller.headers,meta){
        Ok(k)=>k, Err(_)=>return err_text("Invalid or conflicting clientMessageId."),
    };
    let request=key.filter(|_|matches!(name,"send"|"reply"))
        .map(|client_message_id| ClientRequest{identity:identity.clone(),client_message_id,
            actor_id:actor.clone().unwrap_or_else(||"oab-http-mcp".into()),
            intent:json!({"tool":name,"arguments":args})});
    let bound=caller.auth.map(|(aid,_)|aid.as_str());
    if let Some(aid) = bound {
        state.touch_trusted_activity(aid, &identity).await;
    }
    let display_name=if let Some(aid)=bound {
        state.registry.read().await.agents.get(aid).map(|entry|entry.registration.name.clone())
    } else {None};
    execute_tool(state,name,args,actor.as_deref(),display_name.as_deref().or(caller.name),request,bound).await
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

async fn submission_result(state: &AppState, submission: Submission) -> Value {
    let summary = match &submission {
        Submission::Direct { body, state: dispatch } => {
            let id = body["message"]["messageId"].as_str().unwrap_or("(not returned)");
            if matches!(
                *dispatch,
                ChannelDeliveryState::Failed | ChannelDeliveryState::Unknown
            ) {
                // Only a decisive stored ACK resolves uncertainty.
                let ack = match serde_json::from_value(body["message"].clone()) {
                    Ok(msg) => state.stored_ack_for_attempt(&msg).await.ok().flatten(),
                    Err(_) => None,
                };
                match ack {
                    Some(ack) if ack.state == ChannelDeliveryState::Failed && !is_unknown_failure(&ack) =>
                        format!("Delivery failed for message {id}. Check its status before any manual resend."),
                    Some(ack) if matches!(ack.state, ChannelDeliveryState::NativeInserted
                        | ChannelDeliveryState::DisplayedToClient | ChannelDeliveryState::Answered) =>
                        format!("An acknowledgement is recorded for message {id}. Check its delivery status."),
                    _ => format!("Delivery outcome unknown for message {id}. Check its original status; do not retry automatically."),
                }
            } else {
                format!("Message {id} recorded. Check its receipt for delivery.")
            }
        }
        Submission::Broadcast { deliveries, failed, skipped } => {
            let count = deliveries.len();
            let mut text = if *failed == 0 {
                format!("{count} broadcast copies recorded. Check their receipts for delivery.")
            } else {
                format!("{count} broadcast copies recorded; {failed} dispatches did not confirm delivery. Check their IDs; do not repeat the broadcast.")
            };
            if skipped.is_none() {
                text.push_str("\nThis repeats an earlier broadcast; nothing new was sent. Recipients left out at that time are not listed again.");
            }
            for one in skipped.iter().flatten() {
                text.push_str(&format!(
                    "\nSkipped {}: {}",
                    one["targetAgentId"].as_str().unwrap_or_default(),
                    one["error"].as_str().unwrap_or_default()
                ));
            }
            text
        }
    };
    ok_json_text(&summary, submission.into_json(false))
}

fn submission_error(code: StatusCode, reason: String) -> Value {
    if code.is_server_error() {
        err_text(format!("{reason}. Check the original conversation; do not retry automatically."))
    } else {
        err_text(reason)
    }
}

fn err_text(text: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": text.into() }],
        "isError": true
    })
}

async fn execute_tool(
    state:&Arc<AppState>,name:&str,args:Value,caller_id:Option<&str>,caller_name:Option<&str>,
    request:Option<ClientRequest>,bound:Option<&str>,
)->Value {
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
        "send" => {
            let Some(message) = args.get("message").and_then(|v| v.as_str()) else {
                return err_text("`message` is required.");
            };
            let broadcast = args.get("broadcast").and_then(|v| v.as_bool());
            let target = args.get("target").and_then(|v| v.as_str()).map(str::to_string);
            let mode = match args.get("mode").cloned().map(serde_json::from_value::<DshMode>).transpose() {
                Ok(mode) => mode,
                Err(_) => return err_text("Invalid DSH mode: expected followup, steer, or inject."),
            };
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
                mode,
                auto_heal: args.get("autoHeal").and_then(|v| v.as_bool()),
                multi_turn: args.get("multiTurn").and_then(|v| v.as_bool()),
                max_turns: args
                    .get("maxTurns")
                    .and_then(|v| v.as_u64())
                    .map(|v| v.min(u32::MAX as u64) as u32),
                include_idle: args.get("includeIdle").and_then(|v| v.as_bool()),
            };
            match state.submit_send_with_policy(req,request,mode.is_some()).await {
                Ok(result) => submission_result(state, result).await,
                Err((code, reason)) => submission_error(code, reason),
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
                expects_response: args.get("expectsResponse").and_then(|v| v.as_bool()),
                multi_turn: args.get("multiTurn").and_then(|v| v.as_bool()),
                max_turns: args
                    .get("maxTurns")
                    .and_then(|v| v.as_u64())
                    .map(|v| v.min(u32::MAX as u64) as u32),
            };
            match state.submit_reply_once(req,request).await {
                Ok(result) => submission_result(state, result).await,
                Err((code, reason)) => submission_error(code, reason),
            }
        }
        "heal_session" => {
            if state.registered_only() {return err_text("heal is unavailable on this profile.");}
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
        "channel_inbox" => {
            if let Some(conv_id) = args.get("conversationId").and_then(|v| v.as_str()) {
                let inc_sup = args
                    .get("includeSuppressed")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                return match state.conversation_in(conv_id, Some(identity), inc_sup).await {
                    Ok(Some(mut snap)) => {
                        if let Some(aid)=bound {
                            snap.messages.retain(|m|m.from_agent_id==aid || m.to_agent_id.as_deref().is_none_or(|to|to==aid));
                            if snap.messages.is_empty(){return err_text(format!("Conversation {conv_id} not found."));}
                            let allowed=std::collections::HashSet::<_>::from_iter(snap.messages.iter().map(|m|m.message_id.as_str()));
                            snap.acknowledgements.retain(|a|allowed.contains(a.message_id.as_str()));
                        }
                        ok_text(serde_json::to_string_pretty(&snap).unwrap_or_default())
                    },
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
            match state.page(Some(identity), bound, pending_only, inc_sup, limit, offset).await {
                Ok(list) => ok_text(serde_json::to_string_pretty(&list).unwrap_or_default()),
                Err(e) => err_text(e.to_string()),
            }
        }
        "message_status" => {
            let Some(msg_id) = args.get("messageId").and_then(|v| v.as_str()) else {
                return err_text("`messageId` is required.");
            };
            let conv_id = match args.get("conversationId").and_then(|v| v.as_str()) {
                Some(c) => c.to_string(),
                None => match state.message(msg_id).await {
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
                None => match state.message(msg_id).await {
                    Ok(Some(m)) => m.conversation_id,
                    Ok(None) => return err_text(format!("Message {msg_id} not found.")),
                    Err(e) => return err_text(e.to_string()),
                },
            };
            match state.resend(&conv_id, msg_id, Some(identity)).await {
                Ok(msg) => ok_json_text("Resend attempt recorded. Check the original status for delivery.", json!(msg)),
                Err((_, detail)) => {
                    let message = detail["error"].as_str().unwrap_or("Resend failed");
                    if let Some(attempt) = detail["attemptCount"].as_u64() {
                        err_text(format!("{message} Original message {msg_id}, attempt {attempt}; do not retry automatically."))
                    } else {
                        err_text(message)
                    }
                }
            }
        }
        other => err_text(format!("Unknown tool: {other}")),
    }
}

#[cfg(test)]
#[tokio::test]
async fn submission_text_distinguishes_receipts_without_changing_the_body() {
    use oab_protocol::compat::{ChannelAck, ChannelMessage, RefusalProof, PRE_NATIVE_FAILURE};
    use oab_store::{now_ms, BridgeStore};
    use tokio::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(BridgeStore::open(dir.path().join("receipt.sqlite")).unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let state = AppState::new_isolated(store, tx, dir.path().to_owned());
    let msg: ChannelMessage = serde_json::from_value(json!({
        "conversationId":"test", "messageId":"original", "fromAgentId":"a",
        "toAgentId":"b", "createdAt":now_ms(), "content":"test", "attemptCount":1,
    })).unwrap();
    state.store.create_message(msg.clone()).unwrap();
    let body = json!({"ok":true,"targetAgentId":"b","message":msg});
    let check = async |expected: &str| {
        let result = submission_result(&state, Submission::Direct {
            body: body.clone(), state: ChannelDeliveryState::Failed,
        }).await;
        let (summary, trailing_json) = result["content"][0]["text"].as_str().unwrap().split_once("\n\n").unwrap();
        assert!(summary.starts_with(expected) && summary.contains("original"));
        assert_eq!(serde_json::from_str::<Value>(trailing_json).unwrap(), body);
        assert!(result.get("isError").is_none());
    };
    check("Delivery outcome unknown").await;
    state.record_and_broadcast_ack(ChannelAck {
        refusal: Some(RefusalProof::NotQueued(1)),
        conversation_id:"test".into(), message_id:"original".into(),
        state:ChannelDeliveryState::Failed, actor_type:"bridge".into(), actor_id:"b".into(),
        timestamp:now_ms(), detail:Some(format!("{PRE_NATIVE_FAILURE} fixture")), attempt_count:Some(1),
    }).await.unwrap();
    check("Delivery failed").await;
}
