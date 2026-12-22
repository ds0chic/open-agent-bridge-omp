use anyhow::Result;
use crate::{state::RefreshScope, WakeCallback};
use futures_util::{SinkExt, StreamExt};
use oab_protocol::api::{
    ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession, GcReport, HarnessDescriptor,
    HealReport, MetadataUpdateRequest, ReplyRequest, SendRequest, ServerStatusResponse,
    StatusSnapshot, TailscaleMeshStatus,
};
use oab_protocol::compat::{
    ChannelConversationListEntry, ChannelConversationSnapshot, ClientSessionMetadata,
    MessageStatusView,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub enum WsNotice {
    Connected {
        generation: u64,
        connected: bool,
    },
    RefreshNeeded {
        generation: u64,
        scope: RefreshScope,
    },
    Maintenance {
        generation: u64,
        retry_after: Duration,
    },
}

/// Read only the fields the panel needs. Older servers omit dispatch receipts.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionReceipt {
    pub ok: bool,
    pub message: Option<RecordedMessage>,
    pub delivery_state: Option<String>,
    pub sent_count: Option<u64>,
    #[serde(default)]
    pub failed_count: u64,
    /// Broadcast targets left out, for example because their conversation is paused.
    #[serde(default)]
    pub skipped: Vec<Value>,
    /// The Hub had this broadcast already. It no longer knows who was left out.
    #[serde(default)]
    pub replayed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedMessage {
    pub conversation_id: String,
}

#[derive(Clone)]
pub struct ApiClient {
    base_url: String,
    profile: &'static str,
    http: reqwest::Client,
    pub submissions: crate::delivery::Submissions,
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
    retry_after: Option<Duration>,
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP {}: {}", self.status, self.message)
    }
}

impl std::error::Error for HttpError {}

// A read admitted just before drain may still complete with HTTP 200 and an
// explicit non-ready Hub status. Never publish its hash as the new active Hub.
#[derive(Debug)]
struct Transition;
impl std::fmt::Display for Transition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hub 维护中")
    }
}
impl std::error::Error for Transition {}

fn ready(status: &str) -> Result<()> {
    match status {
        "ok" => Ok(()),
        "starting" | "draining" => Err(Transition.into()),
        _ => anyhow::bail!("Hub 未就绪：{status}"),
    }
}

/// Only an explicit Retry-After classifies 503 as maintenance. Preserve
/// ordinary backend/provider failures instead of swallowing every 503.
pub fn maintenance_retry(error: &anyhow::Error) -> Option<Duration> {
    if error.is::<Transition>() {
        return Some(Duration::from_secs(1));
    }
    error.downcast_ref::<HttpError>()?.retry_after
}

fn retry_after(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
) -> Option<Duration> {
    if status != reqwest::StatusCode::SERVICE_UNAVAILABLE {
        return None;
    }
    let secs = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .parse::<u64>()
        .ok()?;
    Some(Duration::from_secs(secs.clamp(1, 60)))
}

/// Append opaque IDs as single URL segments, even when they contain a slash,
/// percent sign, non-ASCII text, a query delimiter or a fragment delimiter.
fn endpoint(base: &str, segments: &[&str]) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(base)?;
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.query().is_none()
            && url.fragment().is_none(),
        "Hub 地址应为 HTTP(S) 服务根地址"
    );
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("无效的 Hub 地址"))?;
        path.pop_if_empty();
        for &part in segments {
            // url::PathSegmentsMut silently skips dot segments. Never let
            // an opaque ID collapse the route to a different resource.
            anyhow::ensure!(
                !matches!(part, "" | "." | "..") && !part.chars().any(char::is_control),
                "无效的路径编号"
            );
            path.push(part);
        }
    }
    Ok(url)
}

const READ_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(12);
const SLOW_TIMEOUT: Duration = Duration::from_secs(35);

impl ApiClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self::for_profile(base_url, oab_sys::hub::profile_name())
    }

    fn for_profile(base_url: impl Into<String>, profile: &'static str) -> Self {
        let base_url = normalize_backend_url(&base_url.into());
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-oab-profile", profile.parse().expect("validated profile"));
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(WRITE_TIMEOUT)
            .build()
            .expect("reqwest client");
        Self {
            base_url,
            profile,
            http,
            submissions: Default::default(),
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn with_base_url(&self, base_url: impl Into<String>) -> Self {
        Self {
            base_url: normalize_backend_url(&base_url.into()),
            ..self.clone()
        }
    }

    fn get(&self, path: &[&str]) -> Result<reqwest::RequestBuilder> {
        Ok(self
            .http
            .get(endpoint(&self.base_url, path)?)
            .timeout(READ_TIMEOUT))
    }

    fn post(&self, path: &[&str]) -> Result<reqwest::RequestBuilder> {
        Ok(self.http.post(endpoint(&self.base_url, path)?))
    }

    async fn decode_error_or<T: serde::de::DeserializeOwned>(
        &self,
        res: reqwest::Response,
    ) -> Result<T> {
        let status = res.status();
        if status.is_success() {
            Ok(res.json::<T>().await?)
        } else {
            let retry_after = retry_after(status, res.headers());
            let txt = res.text().await.unwrap_or_default();
            let message = serde_json::from_str::<Value>(&txt)
                .ok()
                .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
                .unwrap_or(txt);
            Err(HttpError {
                status,
                message,
                retry_after,
            }
            .into())
        }
    }

    /// Legacy V2 ignores profile headers. For an explicit nondefault profile,
    /// confirm a V4 endpoint before any discovery, subscription or write.
    pub async fn verify_profile(&self) -> Result<()> {
        if self.profile == "default" {
            return Ok(());
        }
        let url = endpoint(&self.base_url, &["health"])?;
        let port = url.port_or_known_default().expect("HTTP(S)");
        let response = self.http.get(url).timeout(READ_TIMEOUT).send().await?;
        let health: Value = self.decode_error_or(response).await?;
        anyhow::ensure!(
            health["product"] == "open-agent-bridge"
                && health["protocolMajor"] == 2
                && health["hub"]["protocol"] == 4
                && health["hub"]["profile"] == self.profile
                && health["hub"]["port"] == port
                && health["hub"]["instanceId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty()),
            "端口 {port} 不是所选 Hub（{}），未执行操作",
            self.profile
        );
        ready(health["status"].as_str().unwrap_or(""))
    }

    pub async fn fetch_local_status(
        &self,
        identity: &str,
    ) -> Result<(ServerStatusResponse, Vec<DiscoveredSession>)> {
        let res = self
            .get(&["api", "v1", "status"])?
            .query(&[("identity", identity), ("includeSessions", "true")])
            .send()
            .await?;
        let snapshot: StatusSnapshot = self.decode_error_or(res).await?;
        anyhow::ensure!(
            snapshot.status.identity == identity,
            "Hub 返回了不同的命名空间"
        );
        ready(&snapshot.status.status)?;
        let sessions = match snapshot.sessions {
            Some(sessions) => sessions,
            // Older hubs ignore includeSessions. Never treat a real error as a legacy hub.
            None => self.fetch_sessions(identity).await?,
        };
        Ok((snapshot.status, sessions))
    }

    pub async fn fetch_harnesses(&self, identity: &str) -> Result<Vec<HarnessDescriptor>> {
        let res = self
            .get(&["api", "v1", "harnesses"])?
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
            .post(&["api", "v1", "harnesses", harness_id, "setup"])?
            .timeout(SLOW_TIMEOUT)
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    async fn fetch_sessions(&self, identity: &str) -> Result<Vec<DiscoveredSession>> {
        let res = self
            .get(&["api", "v1", "sessions"])?
            .query(&[("identity", identity), ("includeDropped", "true")])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    /// Fetches Tailscale mesh status; degrades to `Ok(None)` on `404` when
    /// connected to an older single-node backend without `/api/v1/peers`.
    pub async fn fetch_peers(&self, refresh: bool) -> Result<Option<TailscaleMeshStatus>> {
        self.verify_profile().await?;
        let res = self
            .get(&["api", "v1", "peers"])?
            .timeout(SLOW_TIMEOUT)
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
            .get(&["api", "v1", "sessions"])?
            .timeout(SLOW_TIMEOUT)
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
            .post(&["api", "v1", "sessions", "metadata"])?
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn remove_session(&self, target: &str, identity: &str) -> Result<Value> {
        let res = self
            .http
            .delete(endpoint(
                &self.base_url,
                &["api", "v1", "sessions", target],
            )?)
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn send_message(
        &self,
        req: &SendRequest,
        key: Option<&str>,
    ) -> Result<SubmissionReceipt> {
        let mut post = self.post(&["api", "v1", "send"])?;
        if let Some(id) = key {
            post = post.header("X-OAB-Client-Message-Id", id);
        }
        let res = post
            .query(&[("includeReceipt", "true")])
            .json(req)
            .send()
            .await?;
        self.decode_error_or(res).await
    }

    pub async fn reply_message(
        &self,
        req: &ReplyRequest,
        key: Option<&str>,
    ) -> Result<SubmissionReceipt> {
        let mut post = self.post(&["api", "v1", "reply"])?;
        if let Some(id) = key {
            post = post.header("X-OAB-Client-Message-Id", id);
        }
        let res = post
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
            .post(&["api", "v1", "heal"])?
            .timeout(SLOW_TIMEOUT)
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
        anyhow::ensure!(
            is_loopback_backend(&self.base_url),
            "只允许唤醒本机 Hub 上的会话"
        );
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct WakeReceipt {
            ok: bool,
            changed: bool,
            agent_id: String,
        }
        // The shared client rejects redirects, even for loopback URLs.
        let res = self
            .post(&["api", "v1", "sessions", "wake"])?
            .json(&json!({ "target": target, "identity": identity }))
            .send()
            .await?;
        let receipt: WakeReceipt = self.decode_error_or(res).await?;
        anyhow::ensure!(
            receipt.ok && receipt.agent_id == target,
            "Hub 未确认指定会话"
        );
        Ok(receipt.changed)
    }

    pub async fn run_gc(&self, identity: &str) -> Result<GcReport> {
        let res = self
            .post(&["api", "v1", "gc"])?
            .timeout(SLOW_TIMEOUT)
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
            .get(&["api", "v1", "conversations"])?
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
            .get(&["api", "v1", "conversations"])?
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
            .get(&["api", "v1", "conversations", conv_id])?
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
            .post(&["api", "v1", "conversations", conv_id, "suppress"])?
            .query(&[("identity", identity)])
            .send()
            .await?;
        let result: Value = self.decode_error_or(res).await?;
        anyhow::ensure!(
            result["suppressed"] == true || result["ok"] == true,
            "Hub 未确认归档状态"
        );
        Ok(result)
    }

    pub async fn revive_conversation(&self, conv_id: &str, identity: &str) -> Result<Value> {
        let res = self
            .post(&["api", "v1", "conversations", conv_id, "revive"])?
            .query(&[("identity", identity)])
            .send()
            .await?;
        let result: Value = self.decode_error_or(res).await?;
        anyhow::ensure!(
            result["revived"] == true || result["ok"] == true,
            "Hub 未确认归档状态"
        );
        Ok(result)
    }

    pub async fn set_conversation_paused(
        &self,
        conv_id: &str,
        identity: &str,
        paused: bool,
    ) -> Result<()> {
        let verb = if paused { "pause" } else { "resume" };
        let res = self
            .post(&["api", "v1", "conversations", conv_id, verb])?
            .query(&[("identity", identity)])
            .send()
            .await?;
        let result: Value = self.decode_error_or(res).await?;
        anyhow::ensure!(result["paused"] == paused, "Hub 未确认暂停状态");
        Ok(())
    }

    pub async fn clear_all_conversations(&self, identity: &str) -> Result<usize> {
        let mut count = 0;
        let mut archived = std::collections::HashSet::new();
        loop {
            let page = self.fetch_conversations(false, false, identity, 0).await?;
            if page.is_empty() {
                return Ok(count);
            }
            for conversation in page {
                anyhow::ensure!(
                    archived.insert(conversation.conversation_id.clone()),
                    "归档后数据未更新，已停止批量操作"
                );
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
            .get(&["channel", "messages", conv_id, msg_id, "status"])?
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
            .post(&["channel", "messages", conv_id, msg_id, "resend"])?
            .query(&[("identity", identity)])
            .send()
            .await?;
        self.decode_error_or(res).await
    }
}

/// The hub's anonymous WS watchers receive only `hub.changed` notices for the
/// identity named in the query, so the panel watches the identity it shows.
pub fn ws_watch_url(base: &str, identity: &str) -> Result<reqwest::Url> {
    let mut url = endpoint(base, &["api", "v1", "ws"])?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|_| anyhow::anyhow!("无效的 Hub WS 地址"))?;
    url.query_pairs_mut().append_pair("identity", identity);
    Ok(url)
}

fn ws_maintenance_retry(frame: &Value) -> Option<Duration> {
    match frame["type"].as_str()? {
        "hub.draining" => Some(Duration::from_secs(1)),
        "error" if frame["code"].as_str() == Some("hub_draining") => {
            let secs = frame["retryAfter"].as_u64().unwrap_or(1);
            Some(Duration::from_secs(secs.clamp(1, 60)))
        }
        _ => None,
    }
}

// Anonymous notices deliberately omit message IDs, targets and sequence numbers.
fn change_scope(frame: &Value, identity: &str) -> Option<RefreshScope> {
    match frame["type"].as_str() {
        Some("snapshot" | "pong" | "hello_ok") => None,
        Some("hub.changed") => {
            let data = &frame["data"];
            match data["identity"].as_str() {
                Some(ns) if ns != identity => return None,
                None => return Some(RefreshScope::Full), // Legacy/unknown shape.
                _ => {}
            }
            Some(match data["event"].as_str() {
                Some("agent.registered" | "agent.deregistered" | "agent.offline" | "session.lifecycle") => RefreshScope::Presence,
                Some("channel.message" | "channel.ack" | "channel.expired" | "channel.conversation.suppressed" | "channel.conversation.revived"
                    | "channel.conversation.paused" | "channel.conversation.resumed") => RefreshScope::Conversations,
                _ => RefreshScope::Full,
            })
        }
        _ => Some(RefreshScope::Full),
    }
}

pub fn spawn_ws_watcher(
    mut url_rx: tokio::sync::watch::Receiver<(u64, String)>,
    identity: String,
    notice_tx: mpsc::UnboundedSender<WsNotice>,
    wake: Option<WakeCallback>,
) {
    let notify = move |notice: WsNotice| {
        let _ = notice_tx.send(notice);
        if let Some(wake) = &wake {
            wake();
        }
    };

    tokio::spawn(async move {
        use tokio::time::{sleep_until, Instant};
        use tokio_tungstenite::tungstenite::{Error as WsError, Message};

        let profile = oab_sys::hub::profile_name();
        let verifier = (profile != "default").then(|| ApiClient::new(url_rx.borrow().1.clone()));
        let mut reconnect = false;
        'watch: loop {
            let (generation, base) = url_rx.borrow_and_update().clone();
            let connect = async {
                if let Some(client) = &verifier {
                    client.with_base_url(&base).verify_profile().await?;
                }
                let ws_url = ws_watch_url(&base, &identity)?;
                use tokio_tungstenite::tungstenite::client::IntoClientRequest;
                let mut request = ws_url.as_str().into_client_request()?;
                request
                    .headers_mut()
                    .insert("x-oab-profile", profile.parse()?);
                anyhow::Ok(tokio_tungstenite::connect_async(request).await?)
            };
            let connected = tokio::select! {
                changed = url_rx.changed() => {
                    if changed.is_err() { return; }
                    reconnect = false;
                    continue;
                }
                result = tokio::time::timeout(Duration::from_secs(3), connect) => result,
            };
            let mut backoff = Duration::from_millis(900);
            match connected {
                Ok(Ok((mut ws, _))) => {
                    notify(WsNotice::Connected {
                        generation,
                        connected: true,
                    });
                    // The HTTP worker already owns the initial snapshot. Only a
                    // reconnection or a real change asks for another one.
                    let mut pending = reconnect.then(|| (RefreshWindow::new(Instant::now()), RefreshScope::Full));
                    loop {
                        let delay = async {
                            match pending {
                                Some((window, _)) => sleep_until(window.deadline).await,
                                None => std::future::pending::<()>().await,
                            }
                        };
                        tokio::select! {
                            biased;
                            changed = url_rx.changed() => {
                                if changed.is_err() { return; }
                                reconnect = false;
                                continue 'watch;
                            }
                            _ = delay => {
                                if let Some((_, scope)) = pending.take() {
                                    notify(WsNotice::RefreshNeeded { generation, scope });
                                }
                            }
                            frame = ws.next() => match frame {
                                Some(Ok(Message::Text(raw))) => {
                                    let frame = serde_json::from_str::<Value>(&raw).unwrap_or(Value::Null);
                                    if let Some(retry_after) = ws_maintenance_retry(&frame) {
                                        pending = None;
                                        notify(WsNotice::Maintenance { generation, retry_after });
                                        continue;
                                    }
                                    if let Some(scope) = change_scope(&frame, &identity) {
                                        let now = Instant::now();
                                        let (window, dirty) = pending.get_or_insert_with(|| (RefreshWindow::new(now), scope));
                                        *dirty = (*dirty).max(scope);
                                        window.push(now);
                                    }
                                }
                                Some(Ok(Message::Ping(_))) => {
                                    // tungstenite queues Pong automatically. Flush it
                                    // even if this read-only socket never sends text.
                                    if !matches!(tokio::time::timeout(Duration::from_secs(2), ws.flush()).await, Ok(Ok(()))) {
                                        break;
                                    }
                                }
                                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                                _ => {}
                            }
                        }
                    }
                }
                Ok(Err(error)) => {
                    let wait = maintenance_retry(&error).or_else(|| {
                        match error.downcast_ref::<WsError>() {
                            Some(WsError::Http(response)) => {
                                retry_after(response.status(), response.headers())
                            }
                            _ => None,
                        }
                    });
                    if let Some(retry_after) = wait {
                        backoff = retry_after;
                        notify(WsNotice::Maintenance {
                            generation,
                            retry_after,
                        });
                    }
                }
                Err(_) => {}
            }
            notify(WsNotice::Connected {
                generation,
                connected: false,
            });
            reconnect = true;
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                changed = url_rx.changed() => {
                    if changed.is_err() { return; }
                    reconnect = false;
                }
            }
        }
    });
}

#[derive(Clone, Copy)]
struct RefreshWindow {
    deadline: tokio::time::Instant,
    limit: tokio::time::Instant,
}

impl RefreshWindow {
    fn new(now: tokio::time::Instant) -> Self {
        Self {
            deadline: now + Duration::from_millis(150),
            limit: now + Duration::from_secs(1),
        }
    }

    fn push(&mut self, now: tokio::time::Instant) {
        // A sustained stream still refreshes at least once per second.
        self.deadline = (now + Duration::from_millis(150)).min(self.limit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_request(sock: &mut tokio::net::TcpStream) -> String {
        let mut data = Vec::<u8>::new();
        loop {
            assert!(sock.read_buf(&mut data).await.unwrap() != 0);
            assert!(data.len() < 32768);
            if let Some(end) = data.windows(4).position(|s| s == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&data[..end]).unwrap();
                let size = headers
                    .lines()
                    .filter_map(|s| s.split_once(':'))
                    .find_map(|(name, val)| {
                        name.eq_ignore_ascii_case("Content-Length")
                            .then(|| val.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                if data.len() >= end + 4 + size {
                    return String::from_utf8(data).unwrap();
                }
            }
        }
    }

    async fn respond(sock: &mut tokio::net::TcpStream, status: &str, body: &str) {
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        );
        sock.write_all(response.as_bytes()).await.unwrap();
    }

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
                let request = read_request(&mut sock).await;
                let (status, body) = reply(&request);
                seen.push(request.lines().next().unwrap().to_string());
                respond(&mut sock, status, &body).await;
            }
            seen
        });
        (base, handle)
    }

    #[test]
    fn ws_drain_error_uses_the_bounded_retry_hint() {
        let mut frame = json!({"type":"error","code":"hub_draining","retryAfter":1});
        for (hint, expected) in [(1, 1), (5, 5), (0, 1), (90, 60)] {
            frame["retryAfter"] = json!(hint);
            assert_eq!(
                ws_maintenance_retry(&frame),
                Some(Duration::from_secs(expected))
            );
        }
        assert_eq!(
            ws_maintenance_retry(&json!({"type":"hub.draining"})),
            Some(Duration::from_secs(1))
        );
    }

    #[test]
    fn ws_unrelated_frames_are_not_maintenance() {
        for frame in [
            json!({"type":"error","code":"provider_failed","retryAfter":1}),
            json!({"type":"error","error":"hub_draining"}),
            json!({"type":"hub.changed","code":"hub_draining"}),
        ] {
            assert_eq!(ws_maintenance_retry(&frame), None);
        }
    }

    #[tokio::test]
    async fn switching_hubs_cancels_an_incomplete_websocket_handshake() {
        let old = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let new = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, rx) =
            tokio::sync::watch::channel((0, format!("http://{}", old.local_addr().unwrap())));
        let (tx, _rx) = mpsc::unbounded_channel();
        spawn_ws_watcher(rx, "global".into(), tx, None);
        let limit = Duration::from_secs(2);
        let (_stalled, _) = tokio::time::timeout(limit, old.accept())
            .await
            .unwrap()
            .unwrap();
        url.send((1, format!("http://{}", new.local_addr().unwrap())))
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
        let (_url_tx, url_rx) = tokio::sync::watch::channel((12, backend));
        let (notice_tx, mut notice_rx) = mpsc::unbounded_channel();
        spawn_ws_watcher(url_rx, "global".into(), notice_tx, None);
        let (stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            r#"{"type":"hub.changed"}"#.into(),
        ))
        .await
        .unwrap();
        let mut refresh = false;
        for _ in 0..2 {
            let notice = tokio::time::timeout(Duration::from_secs(3), notice_rx.recv())
                .await
                .unwrap()
                .unwrap();
            if matches!(notice, WsNotice::RefreshNeeded { generation: 12, scope: RefreshScope::Full }) {
                refresh = true;
                break;
            }
        }
        assert!(refresh);
    }

    #[tokio::test]
    async fn wake_uses_the_exact_local_endpoint_and_checks_the_receipt() {
        let (base, hub) = scripted_hub(vec![
            (
                "200 OK",
                json!({"ok":true,"changed":true,"agentId":"exact-client"}).to_string(),
            ),
            (
                "200 OK",
                json!({"ok":true,"changed":false,"agentId":"exact-client"}).to_string(),
            ),
            (
                "200 OK",
                json!({"ok":true,"changed":true,"agentId":"different-client"}).to_string(),
            ),
            (
                "409 Conflict",
                json!({"error":"session is no longer connected"}).to_string(),
            ),
        ])
        .await;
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
            .wake_session("exact-client", "lab")
            .await
            .unwrap_err();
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

    #[test]
    fn anonymous_change_scopes_are_identity_specific_and_conservative() {
        for (event, scope) in [
            ("agent.registered", RefreshScope::Presence),
            ("agent.deregistered", RefreshScope::Presence),
            ("agent.offline", RefreshScope::Presence),
            ("session.lifecycle", RefreshScope::Presence),
            ("channel.message", RefreshScope::Conversations),
            ("channel.ack", RefreshScope::Conversations),
            ("channel.expired", RefreshScope::Conversations),
            ("channel.conversation.suppressed", RefreshScope::Conversations),
            ("channel.conversation.revived", RefreshScope::Conversations),
            ("channel.conversation.paused", RefreshScope::Conversations),
            ("channel.conversation.resumed", RefreshScope::Conversations),
            ("new.event", RefreshScope::Full),
        ] {
            let f = json!({"type":"hub.changed","data":{"identity":"a","event":event}});
            assert_eq!(change_scope(&f,"a"), Some(scope));
            assert_eq!(change_scope(&f,"b"), None);
        }
        for frame in [Value::Null, json!({}), json!({"type":"hub.changed"}), json!({"type":"error","error":"event lag; reconnect to refresh"})] {
            assert_eq!(change_scope(&frame,"a"), Some(RefreshScope::Full));
        }
        for ty in ["hello_ok","pong","snapshot"] {
            assert_eq!(change_scope(&json!({"type":ty}), "a"), None);
        }
    }

    #[tokio::test]
    async fn scoped_refresh_makes_only_the_budgeted_gets_with_selected_context() {
        use crate::state::{RefreshRequest, UiUpdate};
        for bound in [false, true] {
            for (scope, count) in [
                (RefreshScope::Presence, 1),
                (RefreshScope::Conversations, if bound { 4 } else { 2 }),
                (RefreshScope::Full, if bound { 5 } else { 3 }),
            ] {
                let (base, hub) = routed_hub(count, |line| {
                    let body = if line.contains("/status?") {
                        json!({"status":"ok","version":"2","uptimeMs":1,"identity":"test",
                            "counts":oab_protocol::api::StatusCounts::default(),"sessions":[],
                            "dbPath":"db","runtimeDir":"run","httpMcpEndpoint":"/mcp"})
                    } else if line.contains("/conversations/c?") {
                        json!({"conversationId":"c","messages":[],"acknowledgements":[]})
                    } else { json!([]) };
                    ("200 OK", body.to_string())
                }).await;
                let req = RefreshRequest {
                    scope, bound_agent_id: bound.then(|| "client".into()), selected_conv_id: bound.then(|| "c".into()),
                    ..RefreshRequest::initial("test")
                };
                let upd = crate::refresh::fetch_snapshot(&ApiClient::for_profile(base,"default"),req).await;
                let UiUpdate::Snapshot { agent_conversations, detail, .. } = upd else { panic!("{upd:?}"); };
                let has_detail = bound && scope >= RefreshScope::Conversations;
                assert_eq!(agent_conversations.is_some_and(|v| v.is_ok()),has_detail);
                assert_eq!(detail.is_some(),has_detail);
                let seen = tokio::time::timeout(Duration::from_secs(3),hub).await.unwrap().unwrap();
                assert_eq!(seen.len(),count);
                assert!(seen.iter().all(|l| l.starts_with("GET ") && l.contains("identity=test")));
                assert_eq!(seen.iter().filter(|l| l.contains("/status?") && l.contains("includeSessions=true")).count(),1);
                assert_eq!(seen.iter().filter(|l| l.contains("/harnesses?")).count(),usize::from(scope == RefreshScope::Full));
                assert_eq!(seen.iter().filter(|l| l.contains("/conversations?") && !l.contains("agentId=")).count(),usize::from(scope >= RefreshScope::Conversations));
                assert_eq!(seen.iter().filter(|l| l.contains("agentId=client")).count(), usize::from(has_detail));
                assert_eq!(seen.iter().filter(|l| l.contains("/conversations/c?")).count(), usize::from(has_detail));
            }
        }
    }

    #[tokio::test]
    async fn websocket_presence_burst_reaches_the_render_batch_and_only_one_status_get() {
        use crate::refresh::{fetch_snapshot, RefreshBatch};
        use crate::state::{PanelState, RefreshRequest, UiAction};
        use tokio::time::timeout;
        use tokio_tungstenite::tungstenite::Message;

        let mut reads = 0;
        let (http, server) = routed_hub(4, move |line| {
            let body = if line.contains("/status?") {
                reads += 1;
                json!({"status":"ok","version":"2","uptimeMs":reads,"identity":"global",
                    "counts":oab_protocol::api::StatusCounts::default(),"sessions":[],
                    "dbPath":"db","runtimeDir":"run","httpMcpEndpoint":"/mcp"})
            } else { json!([]) };
            ("200 OK", body.to_string())
        }).await;
        let client = ApiClient::for_profile(&http, "default");
        let mut panel = PanelState::new(http);
        panel.apply_update(fetch_snapshot(&client, RefreshRequest::initial("global")).await);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_url_tx, url_rx) = tokio::sync::watch::channel((0, format!("http://{}", listener.local_addr().unwrap())));
        let (tx, mut notices) = mpsc::unbounded_channel();
        spawn_ws_watcher(url_rx, "global".into(), tx, None);
        let limit = Duration::from_secs(3);
        let (sock, _) = timeout(limit, listener.accept()).await.unwrap().unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        let mut batch = RefreshBatch::default();
        batch.observe(&mut panel, timeout(limit, notices.recv()).await.unwrap().unwrap());
        assert!(panel.hub_ready());
        for _ in 0..12 {
            ws.send(Message::text(r#"{"type":"hub.changed","data":{"identity":"global","event":"session.lifecycle"}}"#)).await.unwrap();
        }
        batch.observe(&mut panel, timeout(limit, notices.recv()).await.unwrap().unwrap());
        let (action, delay) = batch.finish(&mut panel);
        assert!(delay.is_none());
        let Some(UiAction::RefreshAll(req)) = action else { panic!("expected a read"); };
        assert_eq!(req.scope, RefreshScope::Presence);
        panel.apply_update(fetch_snapshot(&client, req).await);
        assert_eq!(panel.status.as_ref().unwrap().uptime_ms, 2);
        assert!(timeout(Duration::from_millis(220), notices.recv()).await.is_err());
        let requests = timeout(limit, server).await.unwrap().unwrap();
        assert_eq!(requests.len(), 4);
        assert!(requests.iter().all(|r| r.starts_with("GET ")));
        assert!(requests[3].contains("/status?identity=global&includeSessions=true"));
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
            (
                "504 Gateway Timeout",
                json!({"error":"timed out"}).to_string(),
            ),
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
                json!({"ok":true,"broadcast":true,"sentCount":3,"failedCount":1,
                    "skipped":[{"targetAgentId":"a","conversationId":"p","error":"Conversation p is paused"}]}).to_string(),
            ),
            (
                "201 Created",
                json!({"ok":true,"broadcast":true,"sentCount":3,"replayed":true}).to_string(),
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
            crate::delivery::submit(&client, "team", broadcast.clone(), None, bc_key.clone()).await,
        );
        assert!(st.drafts.contains_key(&bc_key));
        assert_eq!(st.broadcast_history[0].failed_count, 1);
        let note = &st.toast_queue.last().unwrap().message;
        assert!(note.contains("另有 1 个会话未发送") && note.contains("is paused"), "{note}");
        let repeated = crate::delivery::submit(&client, "team", broadcast, None, bc_key.clone()).await;
        assert!(matches!(&repeated, crate::state::UiUpdate::SendRecorded { message, .. } if message.contains("本次没有重发")));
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
        assert!(seen[4].contains("/c/revive?identity=team"));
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
            .send_message(
                &SendRequest {
                    target: Some("missing".into()),
                    message: "hello".into(),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("target offline"));
    }

    #[tokio::test]
    async fn opaque_ids_are_single_segments_on_all_dynamic_routes() {
        let (base, hub) = routed_hub(9, |_| ("409 Conflict", "{}".into())).await;
        let client = ApiClient::new(&base);
        let id = "a/b?#%中文";
        let encoded = "a%2Fb%3F%23%25%E4%B8%AD%E6%96%87";
        let team = "a + 名";
        assert!(client
            .fetch_conversation_detail(id, false, team)
            .await
            .is_err());
        assert!(client.suppress_conversation(id, team).await.is_err());
        assert!(client.revive_conversation(id, team).await.is_err());
        assert!(client.fetch_message_status(id, id, team).await.is_err());
        assert!(client.resend_message(id, id, team).await.is_err());
        assert!(client.remove_session(id, team).await.is_err());
        assert!(client.set_conversation_paused(id, team, true).await.is_err());
        assert!(client.set_conversation_paused(id, team, false).await.is_err());
        assert!(client.setup_harness(id, &Default::default()).await.is_err());
        let requests = hub.await.unwrap();
        let routes = [
            format!("GET /api/v1/conversations/{encoded}?includeSuppressed=false&"),
            format!("POST /api/v1/conversations/{encoded}/suppress?"),
            format!("POST /api/v1/conversations/{encoded}/revive?"),
            format!("GET /channel/messages/{encoded}/{encoded}/status?"),
            format!("POST /channel/messages/{encoded}/{encoded}/resend?"),
            format!("DELETE /api/v1/sessions/{encoded}?"),
            format!("POST /api/v1/conversations/{encoded}/pause?"),
            format!("POST /api/v1/conversations/{encoded}/resume?"),
        ];
        for (line, route) in requests.iter().zip(routes) {
            assert_eq!(line, &format!("{route}identity=a+%2B+%E5%90%8D HTTP/1.1"));
        }
        assert_eq!(
            requests[8],
            format!("POST /api/v1/harnesses/{encoded}/setup HTTP/1.1")
        );
        for invalid in ["", ".", "..", "\n"] {
            assert!(endpoint(&base, &["messages", invalid, "status"]).is_err());
        }
    }

    #[tokio::test]
    async fn reply_retry_survives_maintenance_lost_result_and_discarded_completion() {
        use crate::delivery::submit;
        use crate::state::{PanelState, UiUpdate, WorkspaceRequest, WorkspaceTarget};
        let (ids_tx, mut ids_rx) = mpsc::unbounded_channel();
        let mut attempts = 0;
        let (base, hub) = routed_hub(5, move |request| {
            let header = |name: &str| {
                request
                    .lines()
                    .filter_map(|s| s.split_once(':'))
                    .find_map(|(k, v)| k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned()))
                    .unwrap()
            };
            assert_eq!(header("X-OAB-Profile"), "default");
            ids_tx.send(header("X-OAB-Client-Message-Id")).unwrap();
            attempts += 1;
            match attempts {
                1 => ("503 Service Unavailable\r\nRetry-After: 3", "{}".into()),
                2 => ("504 Gateway Timeout", "{}".into()),
                _ => (
                    "201 Created",
                    json!({
                        "ok":true, "message":{"conversationId":"c"}, "deliveryState":"accepted"
                    })
                    .to_string(),
                ),
            }
        })
        .await;
        let client = ApiClient::new(&base);
        let mut st = PanelState::new(base);
        st.select_conversation_node("c".into());
        st.selected_reply_to = Some("question".into());
        let draft = st.draft_key(&WorkspaceTarget::Conversation {
            conversation_id: "c".into(),
        });
        st.drafts.insert(draft.clone(), "reply".into());
        let send = || {
            submit(
                &client,
                "global",
                WorkspaceRequest::Reply(ReplyRequest {
                    conversation_id: Some("c".into()),
                    reply_to: Some("question".into()),
                    message: "reply".into(),
                    ..Default::default()
                }),
                None,
                draft.clone(),
            )
        };

        st.sending_in_flight = true;
        assert!(!st.apply_update(send().await));
        assert!(st.in_maintenance() && !st.sending_in_flight);
        assert!(st.connection_error.is_none() && st.toast_queue.is_empty());
        assert_eq!(st.drafts[&draft], "reply");
        assert_eq!(st.selected_reply_to.as_deref(), Some("question"));
        assert!(st.maintenance_delay(true).unwrap() > Duration::from_secs(1));
        assert!(matches!(send().await, UiUpdate::SendFailed { .. }));
        // Discard a stale result after a Hub switch. It cannot clear the key.
        assert!(matches!(
            send().await,
            UiUpdate::SendRecorded { failed: false, .. }
        ));
        let update = send().await;
        st.drafts.insert(draft.clone(), "new draft".into());
        st.selected_reply_to = Some("new question".into());
        assert!(st.apply_update(update));
        assert_eq!(st.drafts[&draft], "new draft");
        assert_eq!(st.selected_reply_to.as_deref(), Some("new question"));
        // A subsequent explicit send of the same text is a new intent.
        assert!(matches!(
            send().await,
            UiUpdate::SendRecorded { failed: false, .. }
        ));
        hub.await.unwrap();
        let id = ids_rx.recv().await.unwrap();
        assert!(uuid::Uuid::parse_str(&id).is_ok());
        for _ in 0..3 {
            assert_eq!(ids_rx.recv().await.unwrap(), id);
        }
        assert_ne!(ids_rx.recv().await.unwrap(), id);
    }

    #[tokio::test]
    async fn watcher_debounces_changes_but_not_initial_snapshot_ping_or_disconnect() {
        use tokio::time::timeout;
        use tokio_tungstenite::tungstenite::{
            handshake::server::{Request, Response},
            Message,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (_url_tx, url_rx) = tokio::sync::watch::channel((17, base));
        let (tx, mut notices) = mpsc::unbounded_channel();
        spawn_ws_watcher(url_rx, "global".into(), tx, None);
        let limit = Duration::from_secs(2);
        let quiet = Duration::from_millis(220);
        let (stream, _) = timeout(limit, listener.accept()).await.unwrap().unwrap();
        let mut ws = tokio_tungstenite::accept_hdr_async(stream, |req: &Request, res: Response| {
            assert_eq!(req.headers()["X-OAB-Profile"], "default");
            Ok(res)
        })
        .await
        .unwrap();
        assert!(matches!(
            timeout(limit, notices.recv()).await.unwrap(),
            Some(WsNotice::Connected {
                generation: 17,
                connected: true
            })
        ));
        ws.send(Message::text(r#"{"type":"snapshot"}"#))
            .await
            .unwrap();
        ws.send(Message::Ping(b"test".to_vec().into()))
            .await
            .unwrap();
        assert!(matches!(timeout(limit, ws.next()).await.unwrap(),
            Some(Ok(Message::Pong(payload))) if payload.as_ref() == b"test"));
        assert!(timeout(quiet, notices.recv()).await.is_err());
        ws.send(Message::text(r#"{"type":"hub.changed","data":{"identity":"other","event":"agent.offline"}}"#)).await.unwrap();
        assert!(timeout(quiet, notices.recv()).await.is_err());
        for event in ["agent.offline", "channel.message", "agent.registered"] {
            ws.send(Message::text(json!({"type":"hub.changed","data":{"identity":"global","event":event}}).to_string())).await.unwrap();
        }
        assert!(matches!(timeout(limit, notices.recv()).await.unwrap(),
            Some(WsNotice::RefreshNeeded {generation:17, scope:RefreshScope::Conversations})));
        assert!(timeout(quiet, notices.recv()).await.is_err());
        for _ in 0..12 {
            ws.send(Message::text(r#"{"type":"hub.changed"}"#))
                .await
                .unwrap();
        }
        assert!(matches!(
            timeout(limit, notices.recv()).await.unwrap(),
            Some(WsNotice::RefreshNeeded { generation: 17, scope: RefreshScope::Full })
        ));
        assert!(timeout(quiet, notices.recv()).await.is_err());
        ws.close(None).await.unwrap();
        assert!(matches!(
            timeout(limit, notices.recv()).await.unwrap(),
            Some(WsNotice::Connected {
                generation: 17,
                connected: false
            })
        ));
        assert!(timeout(quiet, notices.recv()).await.is_err());
    }

    #[test]
    fn debounce_deadline_moves_only_within_one_second_budget() {
        let start = tokio::time::Instant::now();
        let mut window = RefreshWindow::new(start);
        assert_eq!(window.deadline - start, Duration::from_millis(150));
        window.push(start + Duration::from_millis(115));
        assert_eq!(window.deadline - start, Duration::from_millis(265));
        window.push(start + Duration::from_millis(985));
        assert_eq!(window.deadline - start, Duration::from_secs(1));
    }

    #[test]
    fn slow_snapshot_cannot_block_submit_or_restore_pre_write_status() {
        use crate::state::{UiAction, UiUpdate, WorkspaceRequest};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(3), async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let (actions, rx) = mpsc::unbounded_channel();
                let (tx, mut events) = mpsc::unbounded_channel();
                let (ws, _rx) = tokio::sync::watch::channel((0, base.clone()));
                crate::worker::spawn_worker(&rt, base.clone(), "global".into(), rx, tx, ws, Default::default());
                let mut delayed = None;
                for _ in 0..5 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let request = read_request(&mut stream).await;
                    let line = request.lines().next().unwrap();
                    if line.starts_with("GET /api/v1/status?") {
                        delayed = Some(stream);
                        actions.send(UiAction::Submit {
                            request: WorkspaceRequest::Send(SendRequest {
                                message:"hello".into(), target:Some("local".into()), ..Default::default()
                            }),
                            revive_conv_id: None, draft_key: "draft".into(),
                        }).unwrap();
                    } else if line.starts_with("POST /api/v1/send?") {
                        assert!(delayed.is_some());
                        respond(&mut stream, "201 Created",
                            r#"{"ok":true,"message":{"conversationId":"c"},"deliveryState":"queued"}"#).await;
                    } else if line.starts_with("GET /api/v1/peers?") {
                        respond(&mut stream, "404 Not Found", "{}").await;
                    } else {
                        respond(&mut stream, "200 OK", "[]").await;
                    }
                }
                loop {
                    match events.recv().await.unwrap() {
                        (0, UiUpdate::SendRecorded {failed: false, ..}) => break,
                        (0, UiUpdate::PeersLoaded {..}) => {},
                        e => panic!("unexpected update: {e:?}"),
                    }
                }
                // A completed write has already invalidated this old snapshot.
                respond(delayed.as_mut().unwrap(), "200 OK", &json!({
                    "status":"ok", "version":"old", "uptimeMs":4, "identity":"global",
                    "counts":oab_protocol::api::StatusCounts::default(), "sessions":[],
                    "dbPath":"db", "runtimeDir":"run", "httpMcpEndpoint":"/mcp"
                }).to_string()).await;
                // Serial read lane: this request is a barrier for the stale response.
                actions.send(UiAction::SelectConversation {
                    conv_id:"c".into(), include_suppressed:false
                }).unwrap();
                let (mut next, _) = listener.accept().await.unwrap();
                assert!(read_request(&mut next).await.starts_with("GET /api/v1/conversations/c?"));
                respond(&mut next, "404 Not Found", "{}").await;
                loop {
                    match events.recv().await.unwrap() {
                        (0, UiUpdate::Error(e)) if e.contains("不存在") => break,
                        (0, UiUpdate::PeersLoaded {..}) => {},
                        e => panic!("late event: {e:?}"),
                    }
                }
                // A status click is not part of a replacement snapshot. Hold the
                // real worker request across an unrelated, completed write.
                let mut panel = crate::state::PanelState::new(base);
                panel.select_conversation("c".into());
                actions.send(panel.inspect_message("c".into(), "m".into())).unwrap();
                let (mut receipt, _) = listener.accept().await.unwrap();
                assert!(read_request(&mut receipt).await.starts_with("GET /channel/messages/c/m/status?"));
                actions.send(UiAction::SuppressConversation("other".into())).unwrap();
                let (mut archive, _) = listener.accept().await.unwrap();
                assert!(read_request(&mut archive).await.starts_with("POST /api/v1/conversations/other/suppress?"));
                respond(&mut archive, "200 OK", r#"{"ok":true}"#).await;
                let (0, update @ UiUpdate::ConversationArchiveChanged { .. }) = events.recv().await.unwrap()
                    else { panic!("expected archive completion before the receipt"); };
                assert!(panel.apply_update(update));
                respond(&mut receipt, "200 OK", &json!({
                    "conversationId":"c", "messageId":"m", "state":"accepted",
                    "fromAgentId":"sender", "attemptCount":1, "createdAt":1,
                    "contentPreview":"hello", "deliveredEarlier":true, "resendable":false, "acks":[]
                }).to_string()).await;
                let (0, update @ UiUpdate::MessageStatus { .. }) = events.recv().await.unwrap()
                    else { panic!("expected the requested receipt"); };
                panel.apply_update(update.clone());
                assert_eq!(panel.inspected_msg_status.as_ref().unwrap().message_id, "m");
                // A newer click in the same conversation cancels the old selection.
                let _ = panel.inspect_message("c".into(), "next".into());
                panel.apply_update(update);
                assert!(panel.inspected_msg_status.is_none());

                for (http, change_selection, expect_maintenance) in [
                    ("503 Service Unavailable", false, false),
                    ("404 Not Found", false, false),
                    ("503 Service Unavailable\r\nRetry-After: 2", true, false),
                    ("503 Service Unavailable\r\nRetry-After: 2", false, true),
                ] {
                    actions.send(panel.inspect_message("c".into(), "m".into())).unwrap();
                    let (mut receipt, _) = listener.accept().await.unwrap();
                    assert!(read_request(&mut receipt).await.starts_with("GET /channel/messages/c/m/status?"));
                    actions.send(UiAction::SuppressConversation("other".into())).unwrap();
                    let (mut archive, _) = listener.accept().await.unwrap();
                    assert!(read_request(&mut archive).await.starts_with("POST /api/v1/conversations/other/suppress?"));
                    respond(&mut archive, "200 OK", r#"{"ok":true}"#).await;
                    let (0, update @ UiUpdate::ConversationArchiveChanged { .. }) = events.recv().await.unwrap()
                        else { panic!("expected unrelated write"); };
                    panel.apply_update(update);
                    if change_selection {
                        let _ = panel.inspect_message("c".into(), "next".into());
                    }
                    respond(&mut receipt, http, r#"{"error":"fixture receipt unavailable"}"#).await;
                    let (0, update @ UiUpdate::MessageStatus { .. }) = events.recv().await.unwrap()
                        else { panic!("expected scoped receipt error"); };
                    panel.apply_update(update);
                    let notice = panel.inspection_notice.as_deref().unwrap();
                    if change_selection {
                        assert!(notice.contains("next") && !notice.contains("fixture"));
                    } else {
                        assert!(notice.contains(&http[..3]) && notice.contains("fixture receipt unavailable"));
                    }
                    assert_eq!(panel.in_maintenance(), expect_maintenance);
                }
                // A separate panel view starts healthy. Delay attempt one's receipt
                // beyond a confirmed resend of the SAME message.
                let mut panel = crate::state::PanelState::new(panel.backend_url.clone());
                panel.select_conversation("c".into());
                actions.send(panel.inspect_message("c".into(), "m".into())).unwrap();
                let (mut old, _) = listener.accept().await.unwrap();
                assert!(read_request(&mut old).await.starts_with("GET /channel/messages/c/m/status?"));
                actions.send(UiAction::ResendMessage { conv_id: "c".into(), msg_id: "m".into() }).unwrap();
                let (mut resend, _) = listener.accept().await.unwrap();
                assert!(read_request(&mut resend).await.starts_with("POST /channel/messages/c/m/resend?"));
                respond(&mut resend, "200 OK", r#"{"ok":true,"message":{"conversationId":"c","messageId":"m"},"deliveryState":"queued"}"#).await;
                let (0, update @ UiUpdate::MessageResendFinished { outcome: Ok(()), .. }) = events.recv().await.unwrap()
                    else { panic!("expected confirmed resend"); };
                panel.apply_update(update);
                let view = |attempt| json!({
                    "conversationId":"c", "messageId":"m", "state":"accepted",
                    "fromAgentId":"sender", "attemptCount":attempt, "createdAt":1,
                    "contentPreview":"hello", "deliveredEarlier":true, "resendable":false, "acks":[]
                }).to_string();
                respond(&mut old, "200 OK", &view(1)).await;
                let (0, update @ UiUpdate::MessageStatus { .. }) = events.recv().await.unwrap()
                    else { panic!("expected late attempt one read"); };
                panel.apply_update(update);
                assert!(panel.inspected_msg_status.is_none());
                assert!(panel.inspection_notice.as_deref().unwrap().contains("再点"));
                assert!(panel.pending_actions.is_empty());
                actions.send(panel.inspect_message("c".into(), "m".into())).unwrap();
                let (mut fresh, _) = listener.accept().await.unwrap();
                assert!(read_request(&mut fresh).await.starts_with("GET /channel/messages/c/m/status?"));
                respond(&mut fresh, "200 OK", &view(2)).await;
                let (0, update @ UiUpdate::MessageStatus { .. }) = events.recv().await.unwrap()
                    else { panic!("expected fresh read"); };
                panel.apply_update(update);
                assert_eq!(panel.inspected_msg_status.as_ref().unwrap().attempt_count, 2);
                assert!(panel.inspection_notice.is_none());
            }).await.expect("the write lane must not wait for the read timeout");
        });
    }

    #[tokio::test]
    async fn pause_and_resume_need_the_hubs_confirmation() {
        let (base, hub) = scripted_hub(vec![
            ("200 OK", r#"{"paused":true}"#.into()),
            ("200 OK", r#"{"resumed":true,"paused":false}"#.into()),
            ("200 OK", r#"{"ok":true}"#.into()),
            ("200 OK", r#"{"paused":true}"#.into()),
        ])
        .await;
        let client = ApiClient::new(base);
        client.set_conversation_paused("c", "team", true).await.unwrap();
        client.set_conversation_paused("c", "team", false).await.unwrap();
        assert!(client.set_conversation_paused("c", "team", true).await.is_err());
        assert!(client.set_conversation_paused("c", "team", false).await.is_err());
        hub.await.unwrap();
    }

    #[test]
    fn worker_reports_every_pause_outcome_to_its_own_conversation() {
        use crate::state::{UiAction, UiUpdate};
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            // The initial snapshot and peer probe share the listener; only the POSTs matter.
            let mut answers = vec![
                ("200 OK", r#"{"paused":true}"#),
                ("404 Not Found", r#"{"error":"Conversation not found"}"#),
                ("503 Service Unavailable\r\nRetry-After: 3", "{}"),
            ].into_iter();
            let (base, _hub) = routed_hub(usize::MAX, move |request| {
                if request.starts_with("POST ") {
                    assert!(request.contains("identity=team"));
                    let (status, body) = answers.next().unwrap();
                    (status, body.into())
                } else {
                    ("404 Not Found", "{}".into())
                }
            }).await;
            let (actions, rx) = mpsc::unbounded_channel();
            let (tx, mut events) = mpsc::unbounded_channel();
            let (ws, _rx) = tokio::sync::watch::channel((0, base.clone()));
            crate::worker::spawn_worker(&rt, base, "team".into(), rx, tx, ws, Default::default());
            for (conv, pause) in [("a", true), ("b", false), ("c", true)] {
                actions.send(UiAction::SetConversationPaused { conv_id: conv.into(), paused: pause }).unwrap();
                let outcome = tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        if let (0, UiUpdate::ConversationPauseFinished { conv_id, paused, outcome, .. }) = events.recv().await.unwrap() {
                            assert_eq!((conv_id.as_str(), paused), (conv, pause));
                            break outcome;
                        }
                    }
                }).await.unwrap();
                match conv {
                    "a" => outcome.unwrap(),
                    "b" => assert!(outcome.unwrap_err().message.contains("Conversation not found")),
                    _ => assert_eq!(outcome.unwrap_err().retry_after, Some(Duration::from_secs(3))),
                }
            }
        });
    }

    #[tokio::test]
    async fn custom_profile_never_probes_legacy_or_wrong_hub_sessions() {
        use crate::state::{RefreshRequest, UiUpdate};
        for hub_identity in [
            json!(null),
            json!({"profile":"other","protocol":4,"instanceId":"server"}),
        ] {
            let (base, requests) =
                scripted_hub(vec![("200 OK", json!({
                "product":"open-agent-bridge","protocolMajor":2,"status":"ok","hub":hub_identity
            }).to_string())])
                .await;
            let client = ApiClient::for_profile(base, "dev");
            let result =
                crate::refresh::fetch_snapshot(&client, RefreshRequest::initial("global")).await;
            assert!(
                matches!(result, UiUpdate::ConnectionError {error, ..} if error.contains("dev"))
            );
            assert_eq!(requests.await.unwrap(), ["GET /health HTTP/1.1"]);
        }
    }

    #[tokio::test]
    async fn late_draining_status_is_maintenance_not_a_fresh_snapshot() {
        let (base, requests) = scripted_hub(vec![(
            "200 OK",
            json!({
                "status":"draining", "version":"4", "uptimeMs":1, "identity":"global",
                "counts":oab_protocol::api::StatusCounts::default(),
                "dbPath":"db", "runtimeDir":"run", "httpMcpEndpoint":"/mcp"
            })
            .to_string(),
        )])
        .await;
        let error = ApiClient::new(base)
            .fetch_local_status("global")
            .await
            .unwrap_err();
        assert_eq!(maintenance_retry(&error), Some(Duration::from_secs(1)));
        assert_eq!(requests.await.unwrap().len(), 1); // never the V2 fallback
    }

    #[tokio::test]
    async fn nondefault_snapshot_checks_the_bound_port_and_sends_the_same_profile() {
        use crate::state::{RefreshRequest, UiUpdate};
        let (base, requests) = routed_hub(4, |request| {
            let headers = request.to_ascii_lowercase();
            assert!(headers.contains("\r\nx-oab-profile: dev\r\n"));
            let port = headers
                .lines()
                .find_map(|line| line.strip_prefix("host: 127.0.0.1:"))
                .unwrap()
                .parse::<u16>()
                .unwrap();
            let body = if request.starts_with("GET /health ") {
                json!({"product":"open-agent-bridge", "protocolMajor":2, "status":"ok",
                    "hub":{"protocol":4,"port":port,"profile":"dev","instanceId":"fixture"}})
            } else if request.starts_with("GET /api/v1/status?") {
                json!({"status":"ok", "version":"4", "uptimeMs":1, "identity":"global",
                    "counts":oab_protocol::api::StatusCounts::default(), "sessions":[],
                    "dbPath":"db", "runtimeDir":"run", "httpMcpEndpoint":"/mcp",
                    "capabilities":["client_message_id"], "hubSha256":"c".repeat(64)})
            } else {
                json!([])
            };
            ("200 OK", body.to_string())
        })
        .await;
        let client = ApiClient::for_profile(base, "dev");
        let response =
            crate::refresh::fetch_snapshot(&client, RefreshRequest::initial("global")).await;
        assert!(matches!(response, UiUpdate::Snapshot { status, .. }
            if status.hub_sha256 == Some("c".repeat(64)) && status.capabilities == ["client_message_id"]));
        assert_eq!(requests.await.unwrap()[0], "GET /health HTTP/1.1");
    }

    #[tokio::test]
    async fn empty_broadcast_and_unknown_receipt_preserve_the_draft() {
        use crate::state::{PanelState, WorkspaceRequest};
        let (base, requests) = scripted_hub(vec![
            (
                "201 Created",
                json!({"ok":true,"sentCount":0,"failedCount":0}).to_string(),
            ),
            (
                "201 Created",
                json!({"ok":true,"message":{"conversationId":"c"},"deliveryState":"unknown"})
                    .to_string(),
            ),
        ])
        .await;
        let client = ApiClient::new(&base);
        let mut state = PanelState::new(base);
        state.drafts.insert("draft".into(), "note".into());
        for broadcast in [true, false] {
            state.sending_in_flight = true;
            let request = WorkspaceRequest::Send(SendRequest {
                broadcast: Some(broadcast),
                message: "note".into(),
                ..Default::default()
            });
            let update =
                crate::delivery::submit(&client, "global", request, None, "draft".into()).await;
            state.apply_update(update);
            assert_eq!(state.drafts["draft"], "note");
            assert!(!state.sending_in_flight && state.toast_queue.last().unwrap().is_err);
        }
        requests.await.unwrap();
    }
}
