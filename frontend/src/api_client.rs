use anyhow::Result;
use eframe::egui;
use futures_util::StreamExt;
use oab_protocol::api::{
    ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession, GcReport, HarnessDescriptor,
    HealReport, MetadataUpdateRequest, ReplyRequest, SendRequest, ServerStatusResponse,
    StatusSnapshot, TailscaleMeshStatus,
};
use oab_protocol::compat::{
    ChannelConversationListEntry, ChannelConversationSnapshot, ChannelDeliveryState,
    ClientSessionMetadata, MessageStatusView,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub enum WsNotice {
    Connected { backend: String, connected: bool },
    RefreshNeeded { backend: String },
}

/// Read only the fields the panel needs. Older servers omit dispatch receipts.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionReceipt {
    pub ok: bool,
    pub message: Option<RecordedMessage>,
    pub delivery_state: Option<ChannelDeliveryState>,
    pub sent_count: Option<u64>,
    #[serde(default)]
    pub failed_count: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedMessage {
    pub conversation_id: String,
}

#[derive(Debug, Clone)]
pub struct ApiClient {
    base_url: String,
    http: reqwest::Client,
}

pub fn normalize_backend_url(raw: &str) -> String {
    raw.trim().trim_end_matches('/').to_owned()
}

/// A wake control may only target a hub on the same machine.
pub fn is_loopback_backend(raw: &str) -> bool {
    reqwest::Url::parse(raw).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some_and(|host| {
                host.eq_ignore_ascii_case("localhost")
                    || host
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            })
    })
}

/// A non-success answer from the hub, with its status kept for callers that must tell a
/// refusal from an uncertain outcome.
#[derive(Debug)]
pub struct HttpError {
    pub status: reqwest::StatusCode,
    message: String,
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP {}: {}", self.status, self.message)
    }
}

impl std::error::Error for HttpError {}

impl ApiClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        let base_url = normalize_backend_url(&base_url.into());
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client");
        Self { base_url, http }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn with_base_url(&self, base_url: impl Into<String>) -> Self {
        Self::new(base_url)
    }

    async fn decode_error_or<T: serde::de::DeserializeOwned>(
        &self,
        res: reqwest::Response,
    ) -> Result<T> {
        let status = res.status();
        if status.is_success() {
            Ok(res.json::<T>().await?)
        } else {
            let txt = res.text().await.unwrap_or_default();
            let message = serde_json::from_str::<Value>(&txt)
                .ok()
                .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
                .unwrap_or(txt);
            Err(HttpError { status, message }.into())
        }
    }

    pub async fn fetch_local_status(
        &self,
        identity: &str,
    ) -> Result<(ServerStatusResponse, Vec<DiscoveredSession>)> {
        let res = self
            .http
            .get(format!("{}/api/v1/status", self.base_url))
            .query(&[("identity", identity), ("includeSessions", "true")])
            .send()
            .await?;
        let snapshot: StatusSnapshot = self.decode_error_or(res).await?;
        let sessions = match snapshot.sessions {
            Some(sessions) => sessions,
            // Older hubs ignore includeSessions. Never treat a real error as a legacy hub.
            None => self.fetch_sessions(identity).await?,
        };
        Ok((snapshot.status, sessions))
    }

    pub async fn fetch_harnesses(&self, identity: &str) -> Result<Vec<HarnessDescriptor>> {
        let res = self
            .http
            .get(format!("{}/api/v1/harnesses", self.base_url))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn setup_harness(
        &self,
        harness_id: &str,
        req: &ConnectorSetupRequest,
    ) -> Result<ConnectorSetupResponse> {
        let res = self
            .http
            .post(format!(
                "{}/api/v1/harnesses/{}/setup",
                self.base_url, harness_id
            ))
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    async fn fetch_sessions(&self, identity: &str) -> Result<Vec<DiscoveredSession>> {
        let res = self
            .http
            .get(format!("{}/api/v1/sessions", self.base_url))
            .query(&[("identity", identity), ("includeDropped", "true")])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    /// Fetches Tailscale mesh status; degrades to `Ok(None)` on `404` when
    /// connected to an older single-node backend without `/api/v1/peers`.
    pub async fn fetch_peers(&self, refresh: bool) -> Result<Option<TailscaleMeshStatus>> {
        let res = self
            .http
            .get(format!("{}/api/v1/peers", self.base_url))
            .query(&[("refresh", if refresh { "true" } else { "false" })])
            .send()
            .await?;
        if res.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        self.decode_error_or(res).await.map(Some)
    }

    /// Fetches live sessions discovered across ready Tailscale peers without
    /// blocking high-frequency local WS snapshots.
    pub async fn fetch_remote_sessions(&self, identity: &str) -> Result<Vec<DiscoveredSession>> {
        let res = self
            .http
            .get(format!("{}/api/v1/sessions", self.base_url))
            .query(&[
                ("identity", identity),
                ("includeDropped", "false"),
                ("includePeers", "true"),
            ])
            .send()
            .await?;
        let mut all: Vec<DiscoveredSession> = self.decode_error_or(res).await?;
        all.retain(|s| s.peer_id.is_some());
        Ok(all)
    }

    pub async fn update_session_metadata(
        &self,
        req: &MetadataUpdateRequest,
    ) -> Result<ClientSessionMetadata> {
        let res = self
            .http
            .post(format!("{}/api/v1/sessions/metadata", self.base_url))
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn remove_session(&self, target: &str, identity: &str) -> Result<Value> {
        let res = self
            .http
            .delete(format!("{}/api/v1/sessions/{}", self.base_url, target))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn send_message(&self, req: &SendRequest) -> Result<SubmissionReceipt> {
        let res = self
            .http
            .post(format!("{}/api/v1/send", self.base_url))
            .query(&[("includeReceipt", "true")])
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn reply_message(&self, req: &ReplyRequest) -> Result<SubmissionReceipt> {
        let res = self
            .http
            .post(format!("{}/api/v1/reply", self.base_url))
            .query(&[("includeReceipt", "true")])
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn heal_sessions(
        &self,
        target: Option<&str>,
        all: bool,
        gc: bool,
        identity: &str,
    ) -> Result<HealReport> {
        let res = self
            .http
            .post(format!("{}/api/v1/heal", self.base_url))
            .json(&json!({
                "target": target,
                "all": all,
                "gc": gc,
                "identity": identity,
            }))
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn wake_session(&self, target: &str, identity: &str) -> Result<bool> {
        anyhow::ensure!(is_loopback_backend(&self.base_url), "只允许唤醒本机 Hub 上的会话");
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct WakeReceipt {
            ok: bool,
            changed: bool,
            agent_id: String,
        }
        // Even a loopback endpoint must not redirect a wake operation elsewhere.
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(8))
            .build()?;
        let res = http
            .post(format!("{}/api/v1/sessions/wake", self.base_url))
            .json(&json!({ "target": target, "identity": identity }))
            .send()
            .await?;
        let receipt: WakeReceipt = self.decode_error_or(res).await?;
        anyhow::ensure!(receipt.ok && receipt.agent_id == target, "Hub 未确认指定会话");
        Ok(receipt.changed)
    }

    pub async fn run_gc(&self, identity: &str) -> Result<GcReport> {
        let res = self
            .http
            .post(format!("{}/api/v1/gc", self.base_url))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn fetch_conversations(
        &self,
        pending_only: bool,
        include_suppressed: bool,
        identity: &str,
        offset: u32,
    ) -> Result<Vec<ChannelConversationListEntry>> {
        let res = self
            .http
            .get(format!("{}/api/v1/conversations", self.base_url))
            .query(&[("offset", offset), ("limit", crate::state::PAGE_SIZE)])
            .query(&[
                ("pending", if pending_only { "true" } else { "false" }),
                (
                    "includeSuppressed",
                    if include_suppressed { "true" } else { "false" },
                ),
                ("identity", identity),
            ])
            .send()
            .await?;
        let mut list: Vec<ChannelConversationListEntry> = self.decode_error_or(res).await?;
        list.retain(|c| c.last_message.identity.as_deref().unwrap_or("global") == identity);
        Ok(list)
    }

    /// Queries conversations involving `agent_id` directly so 1:1 binding works
    /// even when the thread sits beyond the top-50 global conversation page.
    pub async fn fetch_conversations_for_agent(
        &self,
        identity: &str,
        agent_id: &str,
    ) -> Result<Vec<ChannelConversationListEntry>> {
        let res = self
            .http
            .get(format!("{}/api/v1/conversations", self.base_url))
            .query(&[
                ("identity", identity),
                ("agentId", agent_id),
                ("includeSuppressed", "true"),
                ("limit", "20"),
            ])
            .send()
            .await?;
        let mut list: Vec<ChannelConversationListEntry> = self.decode_error_or(res).await?;
        list.retain(|c| c.last_message.identity.as_deref().unwrap_or("global") == identity);
        Ok(list)
    }

    /// `Ok(None)` when the hub answers 404: the conversation does not exist in
    /// `identity` (or is archived and `include_suppressed` is false).
    pub async fn fetch_conversation_detail(
        &self,
        conv_id: &str,
        include_suppressed: bool,
        identity: &str,
    ) -> Result<Option<ChannelConversationSnapshot>> {
        let res = self
            .http
            .get(format!(
                "{}/api/v1/conversations/{}",
                self.base_url, conv_id
            ))
            .query(&[
                (
                    "includeSuppressed",
                    if include_suppressed { "true" } else { "false" },
                ),
                ("identity", identity),
            ])
            .send()
            .await?;
        if res.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        self.decode_error_or(res).await.map(Some)
    }

    pub async fn suppress_conversation(&self, conv_id: &str, identity: &str) -> Result<Value> {
        let res = self
            .http
            .post(format!(
                "{}/api/v1/conversations/{}/suppress",
                self.base_url, conv_id
            ))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn revive_conversation(&self, conv_id: &str, identity: &str) -> Result<Value> {
        let res = self
            .http
            .post(format!(
                "{}/api/v1/conversations/{}/revive",
                self.base_url, conv_id
            ))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn clear_all_conversations(&self, identity: &str) -> Result<usize> {
        let mut count = 0;
        loop {
            let page = self.fetch_conversations(false, false, identity, 0).await?;
            if page.is_empty() {
                return Ok(count);
            }
            for conversation in page {
                self.suppress_conversation(&conversation.conversation_id, identity)
                    .await?;
                count += 1;
            }
        }
    }

    pub async fn fetch_message_status(
        &self,
        conv_id: &str,
        msg_id: &str,
        identity: &str,
    ) -> Result<MessageStatusView> {
        let res = self
            .http
            .get(format!(
                "{}/channel/messages/{}/{}/status",
                self.base_url, conv_id, msg_id
            ))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn resend_message(
        &self,
        conv_id: &str,
        msg_id: &str,
        identity: &str,
    ) -> Result<Value> {
        let res = self
            .http
            .post(format!(
                "{}/channel/messages/{}/{}/resend",
                self.base_url, conv_id, msg_id
            ))
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }
}

/// The hub's anonymous WS watchers receive only `hub.changed` notices for the
/// identity named in the query, so the panel watches the identity it shows.
pub fn ws_watch_url(base: &str, identity: &str) -> Result<reqwest::Url> {
    let ws_base = base.trim_end_matches('/').replacen("http", "ws", 1);
    Ok(reqwest::Url::parse_with_params(
        &format!("{ws_base}/api/v1/ws"),
        &[("identity", identity)],
    )?)
}

pub fn spawn_ws_watcher(
    mut url_rx: tokio::sync::watch::Receiver<String>,
    identity: String,
    notice_tx: mpsc::UnboundedSender<WsNotice>,
    egui_ctx: Option<egui::Context>,
) {
    let notify = move |notice: WsNotice| {
        let _ = notice_tx.send(notice);
        if let Some(ctx) = &egui_ctx {
            ctx.request_repaint();
        }
    };

    tokio::spawn(async move {
        'watch: loop {
            let base = url_rx.borrow_and_update().clone();
            let connect = async {
                let ws_url = ws_watch_url(&base, &identity)?;
                anyhow::Ok(tokio_tungstenite::connect_async(ws_url.as_str()).await?)
            };
            // A socket may open but never complete the handshake. Changing the
            // hub must cancel that attempt as well as an established connection.
            let connected = tokio::select! {
                changed = url_rx.changed() => {
                    if changed.is_err() { return; }
                    continue;
                }
                result = tokio::time::timeout(Duration::from_secs(8), connect) => result,
            };
            if let Ok(Ok((mut ws, _))) = connected {
                notify(WsNotice::Connected {
                    backend: base.clone(),
                    connected: true,
                });
                loop {
                    tokio::select! {
                        changed = url_rx.changed() => {
                            if changed.is_err() { return; }
                            continue 'watch;
                        }
                        frame = ws.next() => match frame {
                            Some(Ok(tokio_tungstenite::tungstenite::Message::Text(_))) => {
                                notify(WsNotice::RefreshNeeded { backend: base.clone() });
                            }
                            Some(Ok(_)) => {}
                            _ => break,
                        }
                    }
                }
            }
            notify(WsNotice::Connected {
                backend: base,
                connected: false,
            });
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(1800)) => {}
                changed = url_rx.changed() => if changed.is_err() { return; }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Serves `replies` in order on one listener and returns the request lines seen.
    async fn scripted_hub(
        replies: Vec<(&'static str, String)>,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let mut replies = replies.into_iter();
        routed_hub(replies.len(), move |_| replies.next().unwrap()).await
    }

    async fn routed_hub(
        count: usize,
        mut reply: impl FnMut(&str) -> (&'static str, String) + Send + 'static,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let mut seen = Vec::new();
            for _ in 0..count {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let line = req.lines().next().unwrap();
                let (status, body) = reply(line);
                seen.push(line.to_string());
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
            seen
        });
        (base, handle)
    }

    #[tokio::test]
    async fn switching_hubs_cancels_an_incomplete_websocket_handshake() {
        let old = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let new = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, rx) =
            tokio::sync::watch::channel(format!("http://{}", old.local_addr().unwrap()));
        let (tx, _rx) = mpsc::unbounded_channel();
        spawn_ws_watcher(rx, "global".into(), tx, None);
        let limit = Duration::from_secs(2);
        let (_stalled, _) = tokio::time::timeout(limit, old.accept())
            .await
            .unwrap()
            .unwrap();
        url.send(format!("http://{}", new.local_addr().unwrap()))
            .unwrap();
        tokio::time::timeout(limit, new.accept())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn conversation_calls_carry_the_panel_identity() {
        let not_found =
            json!({ "error": "Conversation c1 not found in identity `team-b`" }).to_string();
        let (base, hub) = scripted_hub(vec![
            ("404 Not Found", not_found),
            ("200 OK", json!({ "ok": true }).to_string()),
            ("200 OK", json!({ "ok": true }).to_string()),
            (
                "409 Conflict",
                json!({ "error": "not resendable" }).to_string(),
            ),
        ])
        .await;
        let client = ApiClient::new(base);
        assert!(client
            .fetch_conversation_detail("c1", false, "team-b")
            .await
            .unwrap()
            .is_none());
        client.suppress_conversation("c1", "team-b").await.unwrap();
        client.revive_conversation("c1", "team-b").await.unwrap();
        let err = client
            .resend_message("c1", "m1", "team-b")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not resendable"));
        let seen = hub.await.unwrap();
        assert_eq!(seen.len(), 4);
        for line in &seen {
            assert!(line.contains("identity=team-b"), "{line}");
        }
    }

    #[tokio::test]
    async fn hub_lifecycle_notification_triggers_a_view_refresh() {
        use futures_util::SinkExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}", listener.local_addr().unwrap());
        let (_url_tx, url_rx) = tokio::sync::watch::channel(backend.clone());
        let (notice_tx, mut notice_rx) = mpsc::unbounded_channel();
        spawn_ws_watcher(url_rx, "global".into(), notice_tx, None);
        let (stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await.unwrap().unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            r#"{"type":"hub.changed"}"#.into(),
        )).await.unwrap();
        let mut refresh = false;
        for _ in 0..2 {
            let notice = tokio::time::timeout(Duration::from_secs(3), notice_rx.recv())
                .await.unwrap().unwrap();
            if matches!(notice, WsNotice::RefreshNeeded { backend: ref got } if got == &backend) {
                refresh = true;
                break;
            }
        }
        assert!(refresh);
    }

    #[tokio::test]
    async fn wake_uses_the_exact_local_endpoint_and_checks_the_receipt() {
        let (base, hub) = scripted_hub(vec![
            ("200 OK", json!({"ok":true,"changed":true,"agentId":"exact-client"}).to_string()),
            ("200 OK", json!({"ok":true,"changed":false,"agentId":"exact-client"}).to_string()),
            ("200 OK", json!({"ok":true,"changed":true,"agentId":"different-client"}).to_string()),
            ("409 Conflict", json!({"error":"session is no longer connected"}).to_string()),
        ]).await;
        let local = ApiClient::new(base);
        assert!(local.wake_session("exact-client", "lab").await.unwrap());
        assert!(!local.wake_session("exact-client", "lab").await.unwrap());
        assert!(local.wake_session("exact-client", "lab").await.is_err());
        let err = local.wake_session("exact-client", "lab").await.unwrap_err();
        assert!(err.to_string().contains("session is no longer connected"));
        for request in hub.await.unwrap() {
            assert_eq!(request, "POST /api/v1/sessions/wake HTTP/1.1");
        }
        assert!(is_loopback_backend("http://localhost:4999"));
        assert!(is_loopback_backend("http://[::1]:4999"));
        assert!(!is_loopback_backend("http://127.0.0.1@100.64.0.2:4999"));
        let err = ApiClient::new("http://192.0.2.1:4999")
            .wake_session("exact-client", "lab").await.unwrap_err();
        assert!(err.to_string().contains("本机"));
    }

    #[tokio::test]
    async fn local_refresh_falls_back_only_when_sessions_are_omitted() {
        let mut status = json!({
            "status": "ok", "version": "2.0.1", "uptimeMs": 12, "identity": "team",
            "counts": oab_protocol::api::StatusCounts::default(),
            "dbPath": "db", "runtimeDir": "run", "httpMcpEndpoint": "/mcp"
        });
        let (base, hub) = scripted_hub(vec![
            ("200 OK", status.to_string()),
            ("200 OK", "[]".into()),
        ])
        .await;
        ApiClient::new(base)
            .fetch_local_status("team")
            .await
            .unwrap();
        let requests = hub.await.unwrap();
        assert!(requests[0].contains("/status?identity=team&includeSessions=true"));
        assert!(requests[1].contains("/sessions?identity=team&includeDropped=true"));

        status["sessions"] = json!([]);
        let (base, hub) = scripted_hub(vec![("200 OK", status.to_string())]).await;
        ApiClient::new(base)
            .fetch_local_status("team")
            .await
            .unwrap();
        assert_eq!(hub.await.unwrap().len(), 1);

        let (base, hub) = scripted_hub(vec![("503 Unavailable", "offline".into())]).await;
        let err = ApiClient::new(base)
            .fetch_local_status("team")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("503"));
        assert_eq!(hub.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn unavailable_thread_list_keeps_last_good_rows_and_refreshes_open_detail() {
        use crate::state::{PanelState, RefreshRequest, UiUpdate};
        let (base, hub) = routed_hub(5, |line| {
            if line.contains("/status?") {
                (
                    "200 OK",
                    json!({
                        "status": "ok", "version": "2", "uptimeMs": 12, "identity": "global",
                        "counts": oab_protocol::api::StatusCounts::default(), "sessions": [],
                        "dbPath": "db", "runtimeDir": "run", "httpMcpEndpoint": "/mcp"
                    })
                    .to_string(),
                )
            } else if line.contains("agentId=client") {
                ("503 Unavailable", "thread list offline".into())
            } else if line.contains("/conversations/c?") {
                (
                    "200 OK",
                    json!({"conversationId":"c","messages":[],"acknowledgements":[]}).to_string(),
                )
            } else {
                ("200 OK", "[]".into())
            }
        })
        .await;
        let client = ApiClient::new(&base);
        let mut state = PanelState::new(base.clone());
        state.bound_agent_for_conversations = Some("client".into());
        state.select_conversation("c".into());
        state.agent_conversations.push(serde_json::from_value(json!({
            "conversationId": "c", "pendingReply": false, "expired": false,
            "lastMessage": {"conversationId":"c","messageId":"m","fromAgentId":"client","content":"old","createdAt":1}
        })).unwrap());
        let req = RefreshRequest {
            bound_agent_id: Some("client".into()),
            selected_conv_id: Some("c".into()),
            ..RefreshRequest::initial("global")
        };
        state.apply_update(crate::refresh::fetch_snapshot(&client, req).await);
        assert!(state.connection_error.is_none() && state.status.is_some());
        assert!(state.selected_conv_detail.is_some());
        assert_eq!(state.agent_conversations.len(), 1);
        assert!(state.agent_notice.as_deref().unwrap().contains("503"));
        state.apply_update(UiUpdate::AgentConversationsLoaded {
            backend: base,
            agent_id: "client".into(),
            list: vec![],
        });
        assert!(state.agent_conversations.is_empty() && state.agent_notice.is_none());
        assert_eq!(hub.await.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn peer_refresh_surfaces_remote_query_errors_and_accepts_a_real_empty_mesh() {
        use crate::state::{PeerRefresh, UiUpdate};
        let mesh = json!({
            "enabled": true, "backendState": "Running", "peers": [{
                "peerId":"test", "displayName":"Test", "dnsName":"test", "os":"linux",
                "online":true, "sameUser":true, "isSelf":false, "probeSkipped":false,
                "bridgeState":"bridge_ready", "onlineSessions":1, "lastCheckedMs":1
            }]
        });
        let (base, hub) = scripted_hub(vec![
            ("200 OK", mesh.to_string()),
            ("503 Unavailable", "test timeout".into()),
            (
                "200 OK",
                json!({"enabled":true,"backendState":"Unavailable","detail":"provider error"})
                    .to_string(),
            ),
            (
                "200 OK",
                json!({"enabled":false,"backendState":"Disabled"}).to_string(),
            ),
            (
                "200 OK",
                json!({"enabled":true,"backendState":"Running","peers":[]}).to_string(),
            ),
        ])
        .await;
        let client = ApiClient::new(format!(" {base}/ "));
        assert_eq!(client.base_url(), base);
        assert!(
            matches!(crate::refresh::fetch_peers(&client, "team", true).await,
            UiUpdate::PeersLoaded { result:PeerRefresh::Failed(msg), user_triggered:true, .. }
                if msg.contains("test timeout"))
        );
        assert!(
            matches!(crate::refresh::fetch_peers(&client, "team", true).await,
            UiUpdate::PeersLoaded { result: PeerRefresh::Failed(msg), .. } if msg.contains("provider error"))
        );
        assert!(
            matches!(crate::refresh::fetch_peers(&client, "team", false).await,
            UiUpdate::PeersLoaded { result: PeerRefresh::Ready { mesh, sessions }, .. }
                if !mesh.enabled && sessions.is_empty())
        );
        assert!(
            matches!(crate::refresh::fetch_peers(&client, "team", false).await,
            UiUpdate::PeersLoaded { result: PeerRefresh::Ready { sessions, .. }, .. }
                if sessions.is_empty())
        );
        let seen = hub.await.unwrap();
        assert_eq!(seen.len(), 5);
        assert!(seen[1].contains("includePeers=true"));
    }

    #[tokio::test]
    async fn fetch_peers_degrades_gracefully_on_legacy_404() {
        let (base, hub) = scripted_hub(vec![(
            "404 Not Found",
            json!({ "error": "not found" }).to_string(),
        )])
        .await;
        let client = ApiClient::new(base);
        assert!(client.fetch_peers(false).await.unwrap().is_none());
        let seen = hub.await.unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].contains("/api/v1/peers?refresh=false"));
    }

    #[tokio::test]
    async fn failed_reply_keeps_its_target_and_refusals_are_not_uncertain() {
        use crate::delivery::submit;
        use crate::state::{PanelState, WorkspaceRequest, WorkspaceTarget};
        let recorded = |state: &str| {
            json!({"ok":true,"message":{"conversationId":"c"},"deliveryState":state}).to_string()
        };
        let refused = json!({"error":"offline"}).to_string();
        let (base, hub) = scripted_hub(vec![
            ("201 Created", recorded("failed")),
            ("409 Conflict", refused.clone()),
            ("201 Created", recorded("queued")),
            ("409 Conflict", refused),
            ("504 Gateway Timeout", json!({"error":"timed out"}).to_string()),
        ])
        .await;
        let client = ApiClient::new(&base);
        let mut st = PanelState::new(base);
        st.select_conversation_node("c".into());
        st.selected_reply_to = Some("question".into());
        let key = st.draft_key(&WorkspaceTarget::Conversation {
            conversation_id: "c".into(),
        });
        st.drafts.insert(key.clone(), "answer".into());
        let reply = WorkspaceRequest::Reply(ReplyRequest {
            conversation_id: Some("c".into()),
            reply_to: Some("question".into()),
            message: "answer".into(),
            ..Default::default()
        });
        let toast = |st: &PanelState| st.toast_queue.last().unwrap().message.clone();

        // Recorded but undelivered, then refused: draft and reply target survive together.
        for expected in ["投递回执异常", "未发送"] {
            st.apply_update(submit(&client, "global", reply.clone(), None, key.clone()).await);
            assert!(toast(&st).contains(expected), "{}", toast(&st));
            assert!(st.drafts.contains_key(&key));
            assert_eq!(st.selected_reply_to.as_deref(), Some("question"));
        }
        st.apply_update(submit(&client, "global", reply.clone(), None, key.clone()).await);
        assert!(!st.drafts.contains_key(&key) && st.selected_reply_to.is_none());

        // A partially stored broadcast and a lost remote response remain unconfirmed.
        let broadcast = WorkspaceRequest::Send(SendRequest {
            message: "all".into(),
            broadcast: Some(true),
            ..Default::default()
        });
        for request in [broadcast, reply] {
            st.apply_update(submit(&client, "global", request, None, key.clone()).await);
            assert!(toast(&st).contains("提交未获确认"), "{}", toast(&st));
        }
        hub.await.unwrap();
    }

    #[tokio::test]
    async fn submission_reports_immediate_failure_and_preserves_the_draft() {
        use crate::state::{PanelState, WorkspaceRequest, WorkspaceTarget};
        let (base, hub) = scripted_hub(vec![
            (
                "201 Created",
                json!({"ok":true,"message":{"conversationId":"c"},"deliveryState":"failed"})
                    .to_string(),
            ),
            (
                "201 Created",
                json!({"ok":true,"message":{"conversationId":"c"}}).to_string(),
            ),
            (
                "201 Created",
                json!({"ok":true,"broadcast":true,"sentCount":3,"failedCount":1}).to_string(),
            ),
            ("500 Internal Server Error", "archive unavailable".into()),
        ])
        .await;
        let client = ApiClient::new(&base);
        let mut st = PanelState::new(base);
        st.workspace_target = Some(WorkspaceTarget::Conversation {
            conversation_id: "c".into(),
        });
        let key = st.draft_key(st.workspace_target.as_ref().unwrap());
        st.drafts.insert(key.clone(), "text".into());
        let send = WorkspaceRequest::Send(SendRequest {
            message: "text".into(),
            ..Default::default()
        });
        let reply = WorkspaceRequest::Reply(ReplyRequest {
            message: "text".into(),
            ..Default::default()
        });
        let broadcast = WorkspaceRequest::Send(SendRequest {
            message: "text".into(),
            broadcast: Some(true),
            ..Default::default()
        });
        st.sending_in_flight = true;
        assert!(st.apply_update(
            crate::delivery::submit(&client, "team", send.clone(), None, key.clone()).await
        ));
        assert_eq!(st.selected_conv_id.as_deref(), Some("c"));
        assert!(!st.sending_in_flight && st.drafts.contains_key(&key));
        assert!(st.toast_queue.last().unwrap().is_err);
        st.apply_update(crate::delivery::submit(&client, "team", reply, None, key.clone()).await);
        assert!(!st.drafts.contains_key(&key)); // Legacy accepted reply with no dispatch field.
        let bc_key = st.draft_key(&WorkspaceTarget::Broadcast);
        st.drafts.insert(bc_key.clone(), "text".into());
        st.apply_update(
            crate::delivery::submit(&client, "team", broadcast, None, bc_key.clone()).await,
        );
        assert!(st.drafts.contains_key(&bc_key));
        assert_eq!(st.broadcast_history[0].failed_count, 1);
        st.switch_backend("http://other-hub".into());
        assert!(!st
            .drafts
            .contains_key(&st.draft_key(&WorkspaceTarget::Broadcast)));
        st.switch_backend(format!(" {}/ ", client.base_url()));
        st.identity = "other".into();
        assert!(!st
            .drafts
            .contains_key(&st.draft_key(&WorkspaceTarget::Broadcast)));
        st.identity = "global".into();
        assert_eq!(
            st.drafts[&st.draft_key(&WorkspaceTarget::Broadcast)],
            "text"
        );
        st.apply_update(
            crate::delivery::submit(&client, "team", send, Some("c".into()), key).await,
        );
        assert!(st.toast_queue.last().unwrap().message.contains("未提交"));
        let seen = hub.await.unwrap();
        assert!(seen[0].contains("/send?includeReceipt=true"));
        assert!(seen[1].contains("/reply?includeReceipt=true"));
        assert!(seen[3].contains("/c/revive?identity=team"));
    }

    #[tokio::test]
    async fn late_reply_does_not_replace_a_new_thread_on_the_same_agent() {
        use crate::state::{PanelState, WorkspaceRequest};
        let (base, hub) = scripted_hub(vec![(
            "201 Created",
            json!({"ok":true,"message":{"conversationId":"original"}}).to_string(),
        )])
        .await;
        let client = ApiClient::new(&base);
        let mut st = PanelState::new(base);
        st.select_session_node(Some("agent".into()), "agent".into(), None);
        st.select_conversation("original".into());
        let key = st.draft_key(st.workspace_target.as_ref().unwrap());
        st.drafts.insert(key.clone(), "text".into());
        st.sending_in_flight = true;
        let request = WorkspaceRequest::Reply(ReplyRequest {
            message: "text".into(),
            conversation_id: Some("original".into()),
            reply_to: Some("m".into()),
            ..Default::default()
        });
        let receipt = crate::delivery::submit(&client, "global", request, None, key.clone()).await;
        let next = st.start_new_1to1_conversation();
        assert!(st.apply_update(receipt));
        assert_eq!(st.selected_conv_id.as_ref(), Some(&next));
        assert_eq!(st.forced_new_conv_id.as_ref(), Some(&next));
        assert!(!st.drafts.contains_key(&key) && !st.sending_in_flight);
        assert!(!st.toast_queue.last().unwrap().is_err);
        hub.await.unwrap();
    }

    #[tokio::test]
    async fn clear_all_reports_a_failed_archive() {
        let (base, hub) = scripted_hub(vec![("200 OK", json!([]).to_string())]).await;
        let client = ApiClient::new(base.clone());
        assert_eq!(client.clear_all_conversations("team-b").await.unwrap(), 0);
        hub.await.unwrap();

        let list = json!([{
            "conversationId": "c1",
            "lastMessage": {
                "conversationId": "c1", "messageId": "m1", "fromAgentId": "a",
                "toAgentId": "b", "content": "x", "createdAt": 1, "identity": "team-b"
            },
            "pendingReply": false,
            "expired": false
        }])
        .to_string();
        let (base, hub) = scripted_hub(vec![
            ("200 OK", list),
            (
                "500 Internal Server Error",
                json!({ "error": "disk full" }).to_string(),
            ),
        ])
        .await;
        let client = ApiClient::new(base);
        let err = client.clear_all_conversations("team-b").await.unwrap_err();
        assert!(err.to_string().contains("disk full"), "{err}");
        hub.await.unwrap();
    }

    #[test]
    fn ws_watch_url_names_the_identity() {
        let url = ws_watch_url("http://127.0.0.1:4997/", "team b").unwrap();
        assert_eq!(
            url.as_str(),
            "ws://127.0.0.1:4997/api/v1/ws?identity=team+b"
        );
    }

    #[tokio::test]
    async fn api_client_parses_status_and_handles_http_errors() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 2048];
                let n = sock.read(&mut buf).await.unwrap();
                let req_str = String::from_utf8_lossy(&buf[..n]);
                let resp = if req_str.starts_with("GET /api/v1/status") {
                    let body = json!({
                        "sessions": [],
                        "status": "ok",
                        "version": "2.0.0",
                        "uptimeMs": 42,
                        "identity": "global",
                        "counts": {
                            "online": 1,
                            "surrogates": 0,
                            "recoverable": 1,
                            "needsAttach": 0,
                            "unbridged": 0,
                            "pendingReplies": 2,
                            "suppressedConversations": 0,
                            "wsConnections": 1
                        },
                        "dbPath": "db.sqlite",
                        "runtimeDir": "run",
                        "httpMcpEndpoint": format!("http://{addr}/mcp")
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else {
                    let body = json!({ "error": "target offline" }).to_string();
                    format!(
                        "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    )
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let client = ApiClient::new(format!("http://{addr}"));
        let (status, sessions) = client.fetch_local_status("global").await.unwrap();
        assert!(sessions.is_empty());
        assert_eq!(status.counts.online, 1);
        assert_eq!(status.counts.recoverable, 1);

        let err = client
            .send_message(&SendRequest {
                target: Some("missing".into()),
                message: "hello".into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("target offline"));
    }
}
