use crate::routes_peer;
use crate::state::AppState;
use anyhow::{Context, Result};
use axum::http::StatusCode;
use oab_protocol::api::{
    canonical_peer_id, is_valid_peer_slug, sanitize_stable_node_slug, DiscoveredSession,
    PeerBridgeState, PeerDeliverRequest, PeerDeliverResponse, PeerHelloResponse,
    PeerMessageStatusResponse, PeerNode, TailscaleMeshStatus,
};
use oab_store::now_ms;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, Mutex, RwLock, Semaphore};

pub const PEER_VERSION_HEADER: &str = "x-oab-peer-version";
pub const PEER_VERSION_VALUE: &str = "1";
pub const PEER_AUTH_HEADER: &str = "x-oab-peer-auth";
pub const MOCK_REMOTE_IP_HEADER: &str = "x-oab-mock-remote-ip";

const SNAPSHOT_TTL_MS: i64 = 15_000;
const FORCE_REFRESH_COOLDOWN_MS: i64 = 2_000;
const WHOIS_POS_TTL_MS: i64 = 60_000;
const WHOIS_NEG_TTL_MS: i64 = 30_000;
const WHOIS_CACHE_CAP: usize = 256;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone)]
pub struct TailscaleConfig {
    pub enabled: bool,
    pub peer_port: u16,
    pub allow_tags: Vec<String>,
    pub allow_all_tailnet: bool,
    pub tailscale_bin: Option<PathBuf>,
}

impl Default for TailscaleConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            peer_port: 4999,
            allow_tags: Vec::new(),
            allow_all_tailnet: false,
            tailscale_bin: None,
        }
    }
}

impl TailscaleConfig {
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone)]
pub struct AuthorizedPeer {
    pub peer_id: String,
    pub display_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RawTailnet {
    #[serde(rename = "Name", default)]
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RawPeerStatus {
    #[serde(rename = "ID", default)]
    pub id: String,
    #[serde(rename = "UserID", default)]
    pub user_id: i64,
    #[serde(rename = "HostName", default)]
    pub host_name: String,
    #[serde(rename = "DNSName", default)]
    pub dns_name: String,
    #[serde(rename = "OS", default)]
    pub os: String,
    #[serde(rename = "TailscaleIPs", default)]
    pub tailscale_ips: Option<Vec<String>>,
    #[serde(rename = "Tags", default)]
    pub tags: Option<Vec<String>>,
    #[serde(rename = "Online", default)]
    pub online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RawTailscaleStatus {
    #[serde(rename = "BackendState", default)]
    pub backend_state: String,
    #[serde(rename = "MagicDNSSuffix", default)]
    pub magic_dns_suffix: Option<String>,
    #[serde(rename = "CurrentTailnet", default)]
    pub current_tailnet: Option<RawTailnet>,
    #[serde(rename = "Self", default)]
    pub self_node: Option<RawPeerStatus>,
    #[serde(rename = "Peer", default)]
    pub peer: Option<HashMap<String, RawPeerStatus>>,
    #[serde(rename = "User", default)]
    pub user: Option<HashMap<String, RawWhoIsUserProfile>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RawWhoIsNode {
    #[serde(rename = "ID", default)]
    pub id: i64,
    #[serde(rename = "StableID", default)]
    pub stable_id: String,
    #[serde(rename = "Name", default)]
    pub name: String,
    #[serde(rename = "Hostinfo", default)]
    pub hostinfo: Option<serde_json::Value>,
    #[serde(rename = "User", default)]
    pub user: i64,
    #[serde(rename = "Tags", default)]
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RawWhoIsUserProfile {
    #[serde(rename = "ID", default)]
    pub id: i64,
    #[serde(rename = "LoginName", default)]
    pub login_name: String,
    #[serde(rename = "DisplayName", default)]
    pub display_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RawWhoIsResponse {
    #[serde(rename = "Node", default)]
    pub node: RawWhoIsNode,
    #[serde(rename = "UserProfile", default)]
    pub user_profile: Option<RawWhoIsUserProfile>,
}

pub trait TailscaleProvider: Send + Sync + 'static {
    fn status(&self) -> BoxFuture<'_, Result<RawTailscaleStatus>>;
    fn whois(&self, ip: IpAddr) -> BoxFuture<'_, Result<RawWhoIsResponse>>;
}

pub struct CliTailscaleProvider {
    bin_override: Option<PathBuf>,
}

impl CliTailscaleProvider {
    pub fn new(bin_override: Option<PathBuf>) -> Self {
        Self { bin_override }
    }

    fn resolve_bin(&self) -> Option<PathBuf> {
        if let Some(ref b) = self.bin_override {
            if b.exists() {
                return Some(b.clone());
            }
        }
        if let Ok(env_bin) = std::env::var("OAB_TAILSCALE_BIN") {
            let p = PathBuf::from(env_bin.trim());
            if p.exists() {
                return Some(p);
            }
        }
        let candidates: &[&str] = if cfg!(windows) {
            &[
                r"C:\Program Files\Tailscale\tailscale.exe",
                r"C:\Program Files (x86)\Tailscale\tailscale.exe",
            ]
        } else if cfg!(target_os = "macos") {
            &[
                "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
                "/opt/homebrew/bin/tailscale",
                "/usr/local/bin/tailscale",
                "/usr/bin/tailscale",
            ]
        } else {
            &[
                "/usr/bin/tailscale",
                "/usr/local/bin/tailscale",
                "/usr/sbin/tailscale",
            ]
        };
        for c in candidates {
            let p = Path::new(c);
            if p.is_file() {
                return Some(p.to_path_buf());
            }
        }
        // Fallback to PATH lookup
        let bare = if cfg!(windows) { "tailscale.exe" } else { "tailscale" };
        std::env::var_os("PATH").and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|dir| dir.join(bare))
                .find(|full| full.is_file())
        })
    }

    async fn run_json(&self, args: &[&str], timeout: Duration) -> Result<Vec<u8>> {
        let Some(bin) = self.resolve_bin() else {
            anyhow::bail!("tailscale CLI not found");
        };
        let mut cmd = tokio::process::Command::new(bin);
        cmd.args(args)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        #[cfg(windows)]
        {
            cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
        }
        let out = tokio::time::timeout(timeout, cmd.output())
            .await
            .context("tailscale CLI timed out")??;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            anyhow::bail!("tailscale {:?} exited {}: {}", args, out.status, stderr.trim());
        }
        Ok(out.stdout)
    }
}

impl TailscaleProvider for CliTailscaleProvider {
    fn status(&self) -> BoxFuture<'_, Result<RawTailscaleStatus>> {
        Box::pin(async move {
            let bytes = self.run_json(&["status", "--json"], Duration::from_secs(3)).await?;
            Ok(serde_json::from_slice(&bytes)?)
        })
    }

    fn whois(&self, ip: IpAddr) -> BoxFuture<'_, Result<RawWhoIsResponse>> {
        Box::pin(async move {
            let ip_str = ip.to_string();
            let bytes = self
                .run_json(&["whois", "--json", &ip_str], Duration::from_secs(2))
                .await?;
            Ok(serde_json::from_slice(&bytes)?)
        })
    }
}

pub fn is_tailscale_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            o[0] == 100 && (o[1] & 0xC0) == 64
        }
        IpAddr::V6(v6) => {
            let s = v6.segments();
            s[0] == 0xfd7a && s[1] == 0x115c && s[2] == 0xa1e0
        }
    }
}

fn is_mobile_os(os: &str) -> bool {
    matches!(
        os.trim().to_ascii_lowercase().as_str(),
        "ios" | "android" | "tvos"
    )
}

fn has_non_empty_tags(tags: &Option<Vec<String>>) -> bool {
    tags.as_ref().is_some_and(|v| v.iter().any(|t| !t.trim().is_empty()))
}

fn is_tagged_user_profile(
    users: &Option<HashMap<String, RawWhoIsUserProfile>>,
    user_id: i64,
) -> bool {
    users
        .as_ref()
        .and_then(|m| m.get(&user_id.to_string()))
        .is_some_and(|u| u.login_name.trim().eq_ignore_ascii_case("tagged-devices"))
}

fn pick_preferred_tailscale_ip(ips: &Option<Vec<String>>) -> (Vec<String>, Option<IpAddr>) {
    let mut valid_strs = Vec::new();
    let mut first_v4 = None;
    let mut first_v6 = None;
    if let Some(list) = ips {
        for raw in list {
            if let Ok(ip) = raw.trim().parse::<IpAddr>() {
                if is_tailscale_ip(ip) {
                    valid_strs.push(ip.to_string());
                    match ip {
                        IpAddr::V4(_) if first_v4.is_none() => first_v4 = Some(ip),
                        IpAddr::V6(_) if first_v6.is_none() => first_v6 = Some(ip),
                        _ => {}
                    }
                }
            }
        }
    }
    valid_strs.sort_by_key(|s| matches!(s.parse::<IpAddr>(), Ok(IpAddr::V6(_))));
    (valid_strs, first_v4.or(first_v6))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerEndpointOverride {
    Port(u16),
    Addr(SocketAddr),
}

fn parse_peer_endpoints(raw: &str) -> HashMap<String, PeerEndpointOverride> {
    let mut out = HashMap::new();
    for entry in raw.split([',', ';']) {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((peer_id, val)) = entry.split_once('=') else {
            continue;
        };
        let peer_id = peer_id.trim();
        let val = val.trim();
        if peer_id.is_empty() || val.is_empty() {
            continue;
        }
        if let Ok(port) = val.parse::<u16>() {
            if port != 0 {
                out.insert(peer_id.to_owned(), PeerEndpointOverride::Port(port));
            }
        } else if let Ok(addr) = val.parse::<SocketAddr>() {
            if addr.port() != 0 {
                out.insert(peer_id.to_owned(), PeerEndpointOverride::Addr(addr));
            }
        }
    }
    out
}

#[derive(Clone)]
struct CachedWhois {
    result: Result<AuthorizedPeer, String>,
    expires_at_ms: i64,
}

struct SelfIdentity {
    peer_id: String,
    stable_id: String,
    display_name: String,
    user_id: i64,
    is_tagged: bool,
}

struct ActiveListener {
    bound_addr: SocketAddr,
    stop_tx: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
}

struct MockTransport {
    endpoints: Arc<RwLock<HashMap<IpAddr, SocketAddr>>>,
    self_simulated_ip: IpAddr,
}

pub struct TailscaleManager {
    config: TailscaleConfig,
    provider: Arc<dyn TailscaleProvider>,
    http_probe: reqwest::Client,
    http_deliver: reqwest::Client,
    snapshot: RwLock<TailscaleMeshStatus>,
    self_identity: RwLock<Option<SelfIdentity>>,
    ip_to_peer: RwLock<HashMap<IpAddr, (AuthorizedPeer, bool)>>,
    stable_id_to_peer: RwLock<HashMap<String, String>>,
    peer_endpoints: RwLock<HashMap<String, PeerEndpointOverride>>,
    last_refresh_ms: RwLock<i64>,
    refresh_lock: Mutex<()>,
    whois_sem: Semaphore,
    probe_sem: Arc<Semaphore>,
    whois_cache: RwLock<HashMap<IpAddr, CachedWhois>>,
    listener: Mutex<Option<ActiveListener>>,
    listener_error: Mutex<Option<String>>,
    listener_notify: tokio::sync::Notify,
    bg_stop: Mutex<Option<oneshot::Sender<()>>>,
    mock: Option<MockTransport>,
}

impl TailscaleManager {
    pub fn new(config: TailscaleConfig) -> Arc<Self> {
        let bin = config.tailscale_bin.clone();
        Self::with_provider(config, Arc::new(CliTailscaleProvider::new(bin)), None)
    }

    pub fn new_mock(
        config: TailscaleConfig,
        provider: Arc<dyn TailscaleProvider>,
        endpoints: Arc<RwLock<HashMap<IpAddr, SocketAddr>>>,
        self_simulated_ip: IpAddr,
    ) -> Arc<Self> {
        Self::with_provider(
            config,
            provider,
            Some(MockTransport {
                endpoints,
                self_simulated_ip,
            }),
        )
    }

    fn with_provider(
        config: TailscaleConfig,
        provider: Arc<dyn TailscaleProvider>,
        mock: Option<MockTransport>,
    ) -> Arc<Self> {
        let initial = TailscaleMeshStatus {
            enabled: config.enabled,
            backend_state: if config.enabled {
                "Uninitialized".into()
            } else {
                "Disabled".into()
            },
            ..Default::default()
        };
        let http_probe = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(1200))
            .timeout(Duration::from_millis(2000))
            .no_proxy()
            .build()
            .expect("reqwest probe client");
        let http_deliver = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(2000))
            .timeout(Duration::from_secs(6))
            .no_proxy()
            .build()
            .expect("reqwest deliver client");

        let env_endpoints = std::env::var("OAB_PEER_ENDPOINTS")
            .map(|raw| parse_peer_endpoints(&raw))
            .unwrap_or_default();

        Arc::new(Self {
            config,
            provider,
            http_probe,
            http_deliver,
            snapshot: RwLock::new(initial),
            self_identity: RwLock::new(None),
            ip_to_peer: RwLock::new(HashMap::new()),
            stable_id_to_peer: RwLock::new(HashMap::new()),
            peer_endpoints: RwLock::new(env_endpoints),
            last_refresh_ms: RwLock::new(0),
            refresh_lock: Mutex::new(()),
            whois_sem: Semaphore::new(2),
            probe_sem: Arc::new(Semaphore::new(8)),
            whois_cache: RwLock::new(HashMap::new()),
            listener: Mutex::new(None),
            listener_error: Mutex::new(None),
            listener_notify: tokio::sync::Notify::new(),
            bg_stop: Mutex::new(None),
            mock,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    pub fn is_mock(&self) -> bool {
        self.mock.is_some()
    }

    pub async fn self_peer_id(&self) -> Option<String> {
        if let Some(ref s) = *self.self_identity.read().await {
            return Some(s.peer_id.clone());
        }
        if !self.config.enabled {
            return None;
        }
        let _ = self.status_or_refresh(false).await;
        self.self_identity.read().await.as_ref().map(|s| s.peer_id.clone())
    }

    pub async fn self_display_name(&self) -> String {
        self.self_identity
            .read()
            .await
            .as_ref()
            .map(|s| s.display_name.clone())
            .unwrap_or_else(|| "local".into())
    }

    pub async fn cached_snapshot(&self) -> TailscaleMeshStatus {
        self.snapshot.read().await.clone()
    }

    async fn evict_revoked_whois(&self) {
        let dir = self.ip_to_peer.read().await;
        let mut cache = self.whois_cache.write().await;
        cache.retain(|ip, _| matches!(dir.get(ip), Some((_, true))));
    }

    pub async fn status_or_refresh(&self, force: bool) -> TailscaleMeshStatus {
        if !self.config.enabled {
            return self.cached_snapshot().await;
        }
        let now = now_ms();
        let last = *self.last_refresh_ms.read().await;
        let stale = last == 0 || (now - last) >= SNAPSHOT_TTL_MS;
        let can_force = force && (last == 0 || (now - last) >= FORCE_REFRESH_COOLDOWN_MS);
        if !stale && !can_force {
            self.evict_revoked_whois().await;
            return self.cached_snapshot().await;
        }
        self.refresh_now(false).await
    }

    pub async fn refresh_now(&self, bypass_cooldown: bool) -> TailscaleMeshStatus {
        if !self.config.enabled {
            return self.cached_snapshot().await;
        }
        let _guard = self.refresh_lock.lock().await;
        let now = now_ms();
        let last = *self.last_refresh_ms.read().await;
        if !bypass_cooldown && last > 0 && (now - last) < FORCE_REFRESH_COOLDOWN_MS {
            return self.cached_snapshot().await;
        }

        let raw = match self.provider.status().await {
            Ok(r) => r,
            Err(e) => {
                let mut snap = self.snapshot.write().await;
                snap.enabled = true;
                snap.backend_state = "Unavailable".into();
                snap.detail = Some(e.to_string());
                *self.last_refresh_ms.write().await = now_ms();
                return snap.clone();
            }
        };

        let Some(raw_self) = raw.self_node.as_ref() else {
            *self.self_identity.write().await = None;
            self.ip_to_peer.write().await.clear();
            self.stable_id_to_peer.write().await.clear();
            self.whois_cache.write().await.clear();
            let listen_addr = self
                .listener
                .lock()
                .await
                .as_ref()
                .map(|l| l.bound_addr.to_string());
            let status = TailscaleMeshStatus {
                enabled: true,
                backend_state: raw.backend_state,
                tailnet_name: raw.current_tailnet.map(|t| t.name),
                listen_addr,
                detail: Some("Tailscale has no active Self node".into()),
                ..Default::default()
            };
            *self.snapshot.write().await = status.clone();
            *self.last_refresh_ms.write().await = now_ms();
            return status;
        };

        let self_pid = canonical_peer_id(&raw_self.dns_name, &raw_self.id)
            .unwrap_or_else(|| "node-self".into());
        let self_display = if raw_self.host_name.trim().is_empty() {
            self_pid.clone()
        } else {
            raw_self.host_name.trim().to_string()
        };
        let (self_ips, self_pref_ip) = pick_preferred_tailscale_ip(&raw_self.tailscale_ips);
        let self_tagged = has_non_empty_tags(&raw_self.tags)
            || is_tagged_user_profile(&raw.user, raw_self.user_id);
        let self_ident = SelfIdentity {
            peer_id: self_pid.clone(),
            stable_id: raw_self.id.clone(),
            display_name: self_display.clone(),
            user_id: raw_self.user_id,
            is_tagged: self_tagged,
        };

        let mut assigned_ids = HashSet::from([self_pid.clone()]);
        let mut ip_directory: HashMap<IpAddr, (AuthorizedPeer, bool)> = HashMap::new();
        let mut stable_id_directory: HashMap<String, String> = HashMap::new();
        let peer_endpoints = self.peer_endpoints.read().await.clone();
        if !raw_self.id.is_empty() {
            stable_id_directory.insert(raw_self.id.clone(), self_pid.clone());
        }
        for ip_s in &self_ips {
            if let Ok(ip) = ip_s.parse::<IpAddr>() {
                ip_directory.insert(
                    ip,
                    (
                        AuthorizedPeer {
                            peer_id: self_pid.clone(),
                            display_name: self_display.clone(),
                        },
                        false,
                    ),
                );
            }
        }

        let self_peer_node = PeerNode {
            peer_id: self_pid.clone(),
            display_name: self_display.clone(),
            dns_name: raw_self.dns_name.trim_end_matches('.').to_string(),
            os: raw_self.os.clone(),
            tailscale_ips: self_ips,
            preferred_addr: self_pref_ip
                .map(|ip| SocketAddr::new(ip, self.config.peer_port).to_string()),
            online: raw_self.online,
            same_user: true,
            is_self: true,
            probe_skipped: true,
            bridge_state: if raw_self.online {
                PeerBridgeState::BridgeReady
            } else {
                PeerBridgeState::TailscaleOffline
            },
            oab_version: Some(oab_protocol::version().into()),
            online_sessions: 0,
            last_checked_ms: now_ms(),
            detail: None,
        };

        // Deterministically sort raw peers by stable ID before assigning disambiguated peer_ids
        let mut raw_peers: Vec<RawPeerStatus> = raw
            .peer
            .unwrap_or_default()
            .into_values()
            .filter(|p| p.id != raw_self.id)
            .collect();
        raw_peers.sort_by(|a, b| a.id.cmp(&b.id));

        struct PendingProbe {
            node: PeerNode,
            target_ip: Option<IpAddr>,
            authorized: bool,
        }

        let mut items: Vec<PendingProbe> = Vec::with_capacity(raw_peers.len());
        for rp in raw_peers {
            let mut pid = canonical_peer_id(&rp.dns_name, &rp.id)
                .unwrap_or_else(|| format!("node-{}", rp.user_id.unsigned_abs()));
            if assigned_ids.contains(&pid) {
                let tail: String = rp
                    .id
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric())
                    .rev()
                    .take(6)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<String>()
                    .to_ascii_lowercase();
                let base_pid: String = pid.chars().take(56).collect();
                let base_pid = base_pid.trim_end_matches('-');
                let candidate = format!(
                    "{base_pid}-{}",
                    if tail.is_empty() { "ext" } else { &tail }
                );
                if is_valid_peer_slug(&candidate) {
                    pid = candidate;
                }
            }
            assigned_ids.insert(pid.clone());
            if !rp.id.is_empty() {
                stable_id_directory.insert(rp.id.clone(), pid.clone());
            }

            let display = if rp.host_name.trim().is_empty()
                || rp.host_name.trim().eq_ignore_ascii_case("localhost")
            {
                pid.clone()
            } else {
                rp.host_name.trim().to_string()
            };

            let (ips, pref_ip) = pick_preferred_tailscale_ip(&rp.tailscale_ips);
            let peer_tagged = has_non_empty_tags(&rp.tags)
                || is_tagged_user_profile(&raw.user, rp.user_id);
            let same_human_user = !self_ident.is_tagged
                && !peer_tagged
                && self_ident.user_id != 0
                && rp.user_id == self_ident.user_id;
            let authorized = self.check_policy(same_human_user, rp.tags.as_deref());

            for ip_s in &ips {
                if let Ok(ip) = ip_s.parse::<IpAddr>() {
                    ip_directory.insert(
                        ip,
                        (
                            AuthorizedPeer {
                                peer_id: pid.clone(),
                                display_name: display.clone(),
                            },
                            authorized,
                        ),
                    );
                }
            }

            let (validated_ip, validated_port, endpoint_err) = match peer_endpoints.get(&pid) {
                None => (pref_ip, self.config.peer_port, None),
                Some(PeerEndpointOverride::Port(port)) => (pref_ip, *port, None),
                Some(PeerEndpointOverride::Addr(addr)) => {
                    let ip_verified = ips
                        .iter()
                        .any(|s| s.parse::<IpAddr>().ok() == Some(addr.ip()));
                    if ip_verified {
                        (Some(addr.ip()), addr.port(), None)
                    } else {
                        (
                            None,
                            addr.port(),
                            Some(format!(
                                "OAB_PEER_ENDPOINTS IP {} is not in verified Tailscale IPs for `{pid}`",
                                addr.ip()
                            )),
                        )
                    }
                }
            };

            let mobile = is_mobile_os(&rp.os);
            let (initial_state, skip_probe, detail) = if !rp.online {
                (PeerBridgeState::TailscaleOffline, true, None)
            } else if mobile {
                (
                    PeerBridgeState::TailscaleOnlineNoOab,
                    true,
                    Some("Mobile device (probe skipped)".into()),
                )
            } else if !authorized {
                (
                    PeerBridgeState::PeerUnauthorized,
                    true,
                    Some("Not authorized by local Tailscale UserID/tag policy".into()),
                )
            } else if let Some(err_msg) = endpoint_err {
                (PeerBridgeState::TailscaleOnlineNoOab, true, Some(err_msg))
            } else if validated_ip.is_none() {
                (
                    PeerBridgeState::TailscaleOnlineNoOab,
                    true,
                    Some("No valid Tailscale IP".into()),
                )
            } else {
                (PeerBridgeState::TailscaleOnlineNoOab, false, None)
            };

            items.push(PendingProbe {
                node: PeerNode {
                    peer_id: pid,
                    display_name: display,
                    dns_name: rp.dns_name.trim_end_matches('.').to_string(),
                    os: rp.os,
                    tailscale_ips: ips,
                    preferred_addr: validated_ip
                        .map(|ip| SocketAddr::new(ip, validated_port).to_string()),
                    online: rp.online,
                    same_user: same_human_user,
                    is_self: false,
                    probe_skipped: skip_probe,
                    bridge_state: initial_state,
                    oab_version: None,
                    online_sessions: 0,
                    last_checked_ms: now_ms(),
                    detail,
                },
                target_ip: if skip_probe { None } else { validated_ip },
                authorized,
            });
        }

        // Update directory & flush stale whois entries before probing
        *self.self_identity.write().await = Some(self_ident);
        *self.ip_to_peer.write().await = ip_directory;
        *self.stable_id_to_peer.write().await = stable_id_directory;
        self.whois_cache.write().await.clear();

        // Concurrently probe eligible peers
        let mut join_set = tokio::task::JoinSet::new();
        for item in items {
            if let (Some(ip), true) = (item.target_ip, item.authorized) {
                let sem = Arc::clone(&self.probe_sem);
                let client = self.http_probe.clone();
                let url_opt = self.peer_endpoint_url(ip, "/api/v1/peer/hello").await;
                let mock_ip = self.mock.as_ref().map(|m| m.self_simulated_ip.to_string());
                join_set.spawn(async move {
                    let mut node = item.node;
                    let _permit = sem.acquire().await;
                    let Some(url) = url_opt else {
                        node.bridge_state = PeerBridgeState::TailscaleOnlineNoOab;
                        node.detail = Some("Peer endpoint not mapped".into());
                        return node;
                    };
                    let mut req = client
                        .get(&url)
                        .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE);
                    if let Some(mip) = mock_ip {
                        req = req.header(MOCK_REMOTE_IP_HEADER, mip);
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            match resp.json::<PeerHelloResponse>().await {
                                Ok(hello) if hello.peer_id == node.peer_id => {
                                    node.bridge_state = PeerBridgeState::BridgeReady;
                                    node.oab_version = Some(hello.version);
                                    node.online_sessions = hello.online_sessions;
                                    node.detail = None;
                                }
                                Ok(hello) => {
                                    node.bridge_state = PeerBridgeState::TailscaleOnlineNoOab;
                                    node.detail = Some(format!(
                                        "Peer ID mismatch (remote reported `{}`, expected `{}`)",
                                        hello.peer_id, node.peer_id
                                    ));
                                }
                                Err(e) => {
                                    node.bridge_state = PeerBridgeState::TailscaleOnlineNoOab;
                                    node.detail = Some(format!("Invalid hello JSON: {e}"));
                                }
                            }
                        }
                        Ok(resp) if resp.status() == StatusCode::FORBIDDEN => {
                            let is_oab_denied = resp
                                .headers()
                                .get(PEER_AUTH_HEADER)
                                .and_then(|v| v.to_str().ok())
                                == Some("denied");
                            if is_oab_denied {
                                node.bridge_state = PeerBridgeState::PeerUnauthorized;
                                node.detail =
                                    Some("Remote oab-server rejected authorization".into());
                            } else {
                                node.bridge_state = PeerBridgeState::TailscaleOnlineNoOab;
                                node.detail = Some(format!(
                                    "{} returned non-OAB HTTP 403",
                                    resp.url().origin().ascii_serialization()
                                ));
                            }
                        }
                        Ok(resp) => {
                            node.bridge_state = PeerBridgeState::TailscaleOnlineNoOab;
                            node.detail = Some(format!("HTTP {}", resp.status()));
                        }
                        Err(e) => {
                            node.bridge_state = PeerBridgeState::TailscaleOnlineNoOab;
                            node.detail = Some(format!("oab-server unreachable: {e}"));
                        }
                    }
                    node.last_checked_ms = now_ms();
                    node
                });
            } else {
                let node = item.node;
                join_set.spawn(async move { node });
            }
        }

        let mut peers = vec![self_peer_node];
        while let Some(Ok(node)) = join_set.join_next().await {
            peers.push(node);
        }
        peers.sort_by(|a, b| {
            b.is_self
                .cmp(&a.is_self)
                .then_with(|| a.peer_id.cmp(&b.peer_id))
        });

        let current_bound = self.listener.lock().await.as_ref().map(|l| l.bound_addr);
        if self.mock.is_none() && raw.backend_state == "Running" && raw_self.online {
            if let Some(ip) = self_pref_ip {
                let desired = SocketAddr::new(ip, self.config.peer_port);
                if current_bound != Some(desired) {
                    self.listener_notify.notify_one();
                }
            }
        }
        let listen_addr = current_bound.map(|a| a.to_string());
        let detail = self.listener_error.lock().await.clone();

        let status = TailscaleMeshStatus {
            enabled: true,
            backend_state: raw.backend_state,
            tailnet_name: raw.current_tailnet.map(|t| t.name),
            self_peer_id: Some(self_pid),
            listen_addr,
            detail,
            peers,
        };
        *self.snapshot.write().await = status.clone();
        *self.last_refresh_ms.write().await = now_ms();
        status
    }

    fn check_policy(&self, same_human_user: bool, peer_tags: Option<&[String]>) -> bool {
        if self.config.allow_all_tailnet {
            return true;
        }
        if same_human_user {
            return true;
        }
        if !self.config.allow_tags.is_empty() {
            if let Some(tags) = peer_tags {
                for pt in tags {
                    if self
                        .config
                        .allow_tags
                        .iter()
                        .any(|allowed| allowed.eq_ignore_ascii_case(pt.trim()))
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    async fn peer_endpoint_url(&self, peer_ip: IpAddr, path_and_query: &str) -> Option<String> {
        let addr = if let Some(ref mock) = self.mock {
            *mock.endpoints.read().await.get(&peer_ip)?
        } else {
            let port = {
                let peer_id = self
                    .ip_to_peer
                    .read()
                    .await
                    .get(&peer_ip)
                    .map(|(p, _)| p.peer_id.clone());
                match peer_id {
                    Some(pid) => match self.peer_endpoints.read().await.get(&pid) {
                        Some(PeerEndpointOverride::Port(p)) => *p,
                        Some(PeerEndpointOverride::Addr(a)) if a.ip() == peer_ip => a.port(),
                        _ => self.config.peer_port,
                    },
                    None => self.config.peer_port,
                }
            };
            SocketAddr::new(peer_ip, port)
        };
        Some(format!("http://{addr}{path_and_query}"))
    }

    pub async fn authorize_peer_ip(&self, remote_ip: IpAddr) -> Result<AuthorizedPeer, String> {
        if !self.config.enabled {
            return Err("Tailscale mesh is disabled".into());
        }
        if !is_tailscale_ip(remote_ip) {
            return Err(format!("Source IP {remote_ip} is not in Tailscale address space"));
        }

        // 1. Check in-memory Tailnet directory from latest status snapshot
        if self.self_identity.read().await.is_none() {
            let _ = self.status_or_refresh(false).await;
        }
        if let Some((peer, allowed)) = self.ip_to_peer.read().await.get(&remote_ip).cloned() {
            return if allowed {
                Ok(peer)
            } else {
                Err(format!(
                    "Tailscale peer `{}` ({remote_ip}) is not authorized",
                    peer.peer_id
                ))
            };
        }

        // 2. Check bounded positive/negative whois cache
        let now = now_ms();
        if let Some(entry) = self.whois_cache.read().await.get(&remote_ip).cloned() {
            if entry.expires_at_ms > now {
                return entry.result;
            }
        }

        // 3. Concurrency-limited `tailscale whois --json <ip>` fallback for newly joined peers
        let _permit = self
            .whois_sem
            .acquire()
            .await
            .map_err(|_| "whois semaphore closed".to_string())?;
        let now = now_ms();
        if let Some(entry) = self.whois_cache.read().await.get(&remote_ip).cloned() {
            if entry.expires_at_ms > now {
                return entry.result;
            }
        }

        let res = match self.provider.whois(remote_ip).await {
            Ok(w) => {
                let self_guard = self.self_identity.read().await;
                let Some(self_id) = self_guard.as_ref() else {
                    return Err("Local Tailscale identity unavailable".into());
                };
                let stable = if !w.node.stable_id.is_empty() {
                    w.node.stable_id.clone()
                } else {
                    w.node.id.to_string()
                };
                let pid = canonical_peer_id(&w.node.name, &stable)
                    .or_else(|| sanitize_stable_node_slug(&stable))
                    .unwrap_or_else(|| "node-peer".into());
                if let Some(pinned) = self.stable_id_to_peer.read().await.get(&stable) {
                    if pinned != &pid {
                        return Err(format!(
                            "Tailscale stable ID `{stable}` is pinned to `{pinned}`, not `{pid}`"
                        ));
                    }
                }
                if (!self_id.stable_id.is_empty() && w.node.stable_id == self_id.stable_id)
                    || pid == self_id.peer_id
                {
                    return Err("Local self IP is not authorized as a remote peer".into());
                }
                let peer_user = if w.node.user != 0 {
                    w.node.user
                } else {
                    w.user_profile.as_ref().map(|u| u.id).unwrap_or(0)
                };
                let login = w
                    .user_profile
                    .as_ref()
                    .map(|u| u.login_name.as_str())
                    .unwrap_or("");
                let peer_tagged = has_non_empty_tags(&w.node.tags)
                    || login.eq_ignore_ascii_case("tagged-devices");
                let same_human = !self_id.is_tagged
                    && !peer_tagged
                    && self_id.user_id != 0
                    && peer_user == self_id.user_id;
                if self.check_policy(same_human, w.node.tags.as_deref()) {
                    let disp = w
                        .node
                        .name
                        .trim_end_matches('.')
                        .split('.')
                        .next()
                        .unwrap_or(&pid)
                        .to_string();
                    Ok(AuthorizedPeer {
                        peer_id: pid,
                        display_name: disp,
                    })
                } else {
                    Err(format!("Tailscale node `{pid}` is not authorized"))
                }
            }
            Err(e) => Err(format!("tailscale whois failed for {remote_ip}: {e}")),
        };

        let ttl = if res.is_ok() {
            WHOIS_POS_TTL_MS
        } else {
            WHOIS_NEG_TTL_MS
        };
        let mut cache = self.whois_cache.write().await;
        if cache.len() >= WHOIS_CACHE_CAP {
            cache.retain(|_, v| v.expires_at_ms > now);
            if cache.len() >= WHOIS_CACHE_CAP {
                cache.clear();
            }
        }
        cache.insert(
            remote_ip,
            CachedWhois {
                result: res.clone(),
                expires_at_ms: now + ttl,
            },
        );
        res
    }

    pub async fn resolve_ready_peer(
        &self,
        peer_id: &str,
        allow_refresh_on_miss: bool,
    ) -> Result<(PeerNode, IpAddr), (StatusCode, String)> {
        if !self.config.enabled {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "Tailscale cross-device mesh is disabled on this server.".into(),
            ));
        }
        let mut snap = self.status_or_refresh(false).await;
        let mut found = snap.peers.iter().find(|p| p.peer_id == peer_id).cloned();
        if allow_refresh_on_miss
            && found
                .as_ref()
                .is_none_or(|p| p.bridge_state != PeerBridgeState::BridgeReady)
        {
            snap = self.refresh_now(false).await;
            found = snap.peers.iter().find(|p| p.peer_id == peer_id).cloned();
        }
        let Some(node) = found else {
            return Err((
                StatusCode::NOT_FOUND,
                format!("Unknown Tailscale peer `{peer_id}`. Run `oab peers` or `list_peers` to inspect devices."),
            ));
        };
        match node.bridge_state {
            PeerBridgeState::BridgeReady => {
                let ip = node
                    .preferred_addr
                    .as_deref()
                    .and_then(|s| s.parse::<SocketAddr>().ok())
                    .map(|a| a.ip())
                    .filter(|cand| {
                        node.tailscale_ips
                            .iter()
                            .any(|s| s.parse::<IpAddr>().ok() == Some(*cand))
                    })
                    .or_else(|| {
                        node.tailscale_ips
                            .iter()
                            .find_map(|s| s.parse::<IpAddr>().ok())
                    })
                    .ok_or_else(|| {
                        (
                            StatusCode::BAD_GATEWAY,
                            format!("Tailscale peer `{peer_id}` has no valid Tailscale IP."),
                        )
                    })?;
                Ok((node, ip))
            }
            PeerBridgeState::PeerUnauthorized => Err((
                StatusCode::FORBIDDEN,
                format!(
                    "Tailscale peer `{peer_id}` is unauthorized ({}).",
                    node.detail.as_deref().unwrap_or("UserID/ACL mismatch")
                ),
            )),
            PeerBridgeState::TailscaleOffline => Err((
                StatusCode::CONFLICT,
                format!("Tailscale peer `{peer_id}` is currently offline; the message was not stored."),
            )),
            PeerBridgeState::TailscaleOnlineNoOab => Err((
                StatusCode::BAD_GATEWAY,
                format!(
                    "Tailscale peer `{peer_id}` is online in Tailscale, but oab-server is not reachable ({}); the message was not stored.",
                    node.detail.as_deref().unwrap_or("port closed")
                ),
            )),
        }
    }

    pub async fn fetch_peer_sessions(
        &self,
        peer_ip: IpAddr,
        identity: &str,
    ) -> Result<Vec<DiscoveredSession>> {
        let mut url_obj = reqwest::Url::parse(
            &self
                .peer_endpoint_url(peer_ip, "/api/v1/peer/sessions")
                .await
                .context("peer endpoint unmapped")?,
        )?;
        url_obj.query_pairs_mut().append_pair("identity", identity);
        let mut req = self
            .http_probe
            .get(url_obj)
            .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE);
        if let Some(ref mock) = self.mock {
            req = req.header(MOCK_REMOTE_IP_HEADER, mock.self_simulated_ip.to_string());
        }
        let resp = req.send().await?.error_for_status()?;
        Ok(resp.json().await?)
    }

    pub async fn deliver_to_peer(
        &self,
        peer_id: &str,
        payload: &PeerDeliverRequest,
    ) -> Result<Result<PeerDeliverResponse, (StatusCode, String)>, reqwest::Error> {
        let (_node, mut ip) = match self.resolve_ready_peer(peer_id, true).await {
            Ok(v) => v,
            Err(err) => return Ok(Err(err)),
        };

        for attempt in 0..2 {
            let Some(url) = self.peer_endpoint_url(ip, "/api/v1/peer/deliver").await else {
                return Ok(Err((
                    StatusCode::BAD_GATEWAY,
                    format!("Tailscale peer `{peer_id}` has no reachable endpoint."),
                )));
            };
            let mut req = self
                .http_deliver
                .post(&url)
                .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE)
                .json(payload);
            if let Some(ref mock) = self.mock {
                req = req.header(MOCK_REMOTE_IP_HEADER, mock.self_simulated_ip.to_string());
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        let parsed: PeerDeliverResponse = resp.json().await?;
                        return Ok(Ok(parsed));
                    }
                    let body: serde_json::Value = resp.json().await.unwrap_or_default();
                    let err_msg = body
                        .get("error")
                        .and_then(|v| v.as_str())
                        .unwrap_or("Remote peer rejected delivery")
                        .to_string();
                    return Ok(Err((status, err_msg)));
                }
                Err(e) if e.is_connect() && attempt == 0 => {
                    // Refresh once in case the peer woke up with a rotated Tailscale IP
                    let snap = self.refresh_now(true).await;
                    if let Some(new_ip) = snap
                        .peers
                        .iter()
                        .find(|p| p.peer_id == peer_id && p.bridge_state == PeerBridgeState::BridgeReady)
                        .and_then(|p| p.tailscale_ips.iter().find_map(|s| s.parse::<IpAddr>().ok()))
                    {
                        ip = new_ip;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    pub async fn fetch_peer_message_status(
        &self,
        peer_id: &str,
        conv_id: &str,
        msg_id: &str,
        identity: &str,
    ) -> Option<PeerMessageStatusResponse> {
        let (_node, ip) = self.resolve_ready_peer(peer_id, false).await.ok()?;
        let mut url_obj =
            reqwest::Url::parse(&self.peer_endpoint_url(ip, "/api/v1/peer/messages").await?)
                .ok()?;
        url_obj
            .path_segments_mut()
            .ok()?
            .extend(&[conv_id, msg_id, "status"]);
        url_obj.query_pairs_mut().append_pair("identity", identity);
        let mut req = self
            .http_probe
            .get(url_obj)
            .header(PEER_VERSION_HEADER, PEER_VERSION_VALUE);
        if let Some(ref mock) = self.mock {
            req = req.header(MOCK_REMOTE_IP_HEADER, mock.self_simulated_ip.to_string());
        }
        let resp = req.send().await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        resp.json().await.ok()
    }

    pub async fn ensure_local_peer_listener(&self, state: &Arc<AppState>) {
        if !self.config.enabled || self.mock.is_some() {
            return;
        }
        let raw = match self.provider.status().await {
            Ok(r) => r,
            Err(_) => {
                self.stop_listener().await;
                return;
            }
        };
        self.apply_listener_status(state, &raw).await;
    }

    async fn apply_listener_status(&self, state: &Arc<AppState>, raw: &RawTailscaleStatus) {
        let (valid_self_ips, desired_ip) = if raw.backend_state == "Running" {
            if let Some(s) = raw.self_node.as_ref().filter(|s| s.online) {
                let (ips, pref) = pick_preferred_tailscale_ip(&s.tailscale_ips);
                let set: HashSet<IpAddr> = ips.iter().filter_map(|v| v.parse().ok()).collect();
                (set, pref)
            } else {
                (HashSet::new(), None)
            }
        } else {
            (HashSet::new(), None)
        };

        let Some(ts_ip) = desired_ip else {
            self.stop_listener().await;
            self.whois_cache.write().await.clear();
            self.ip_to_peer.write().await.clear();
            *self.listener_error.lock().await = None;
            self.snapshot.write().await.listen_addr = None;
            return;
        };
        let desired_addr = SocketAddr::new(ts_ip, self.config.peer_port);

        let vanished_prev = {
            let guard = self.listener.lock().await;
            if guard.as_ref().is_some_and(|l| l.bound_addr == desired_addr) {
                return;
            }
            guard
                .as_ref()
                .is_some_and(|l| !valid_self_ips.contains(&l.bound_addr.ip()))
        };
        if vanished_prev {
            self.stop_listener().await;
            self.whois_cache.write().await.clear();
            self.ip_to_peer.write().await.clear();
        }

        match tokio::net::TcpListener::bind(desired_addr).await {
            Ok(listener) => {
                let bound = listener.local_addr().unwrap_or(desired_addr);
                let (stop_tx, stop_rx) = oneshot::channel::<()>();
                let app = routes_peer::peer_router(Arc::clone(state))
                    .into_make_service_with_connect_info::<SocketAddr>();
                tracing::info!("Tailscale peer mesh listening on http://{bound}");
                let handle = tokio::spawn(async move {
                    let _ = axum::serve(listener, app)
                        .with_graceful_shutdown(async move {
                            let _ = stop_rx.await;
                        })
                        .await;
                });
                let old_listener = self.listener.lock().await.replace(ActiveListener {
                    bound_addr: bound,
                    stop_tx,
                    handle,
                });
                if let Some(prev) = old_listener {
                    Self::await_listener_stop(prev).await;
                }
                *self.listener_error.lock().await = None;
                let mut snap = self.snapshot.write().await;
                snap.listen_addr = Some(bound.to_string());
                snap.detail = None;
            }
            Err(e) => {
                tracing::warn!(
                    "Tailscale peer listener failed to bind {desired_addr} (local 127.0.0.1 unaffected): {e}"
                );
                let err_msg = format!("Failed to bind Tailscale listener {desired_addr}: {e}");
                *self.listener_error.lock().await = Some(err_msg.clone());
                let mut snap = self.snapshot.write().await;
                if !vanished_prev && self.listener.lock().await.is_some() {
                    snap.detail = Some(err_msg);
                } else {
                    snap.listen_addr = None;
                    snap.detail = Some(err_msg);
                }
            }
        }
    }

    pub fn spawn_background_loop(self: &Arc<Self>, state: Arc<AppState>) {
        if !self.config.enabled || self.mock.is_some() {
            return;
        }
        let mgr = Arc::clone(self);
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        if let Ok(mut slot) = self.bg_stop.try_lock() {
            *slot = Some(stop_tx);
        }
        tokio::spawn(async move {
            mgr.ensure_local_peer_listener(&state).await;
            let _ = mgr.status_or_refresh(false).await;
            let mut ticker = tokio::time::interval(Duration::from_secs(60));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    _ = mgr.listener_notify.notified() => {
                        mgr.ensure_local_peer_listener(&state).await;
                    }
                    _ = ticker.tick() => {
                        mgr.ensure_local_peer_listener(&state).await;
                    }
                }
            }
        });
    }

    async fn await_listener_stop(prev: ActiveListener) {
        let _ = prev.stop_tx.send(());
        let mut handle = prev.handle;
        if tokio::time::timeout(Duration::from_secs(3), &mut handle)
            .await
            .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
    }

    async fn stop_listener(&self) {
        let prev = self.listener.lock().await.take();
        if let Some(prev) = prev {
            Self::await_listener_stop(prev).await;
        }
    }

    pub async fn shutdown(&self) {
        if let Some(stop) = self.bg_stop.lock().await.take() {
            let _ = stop.send(());
        }
        self.stop_listener().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_store::BridgeStore;

    struct StaticProvider {
        status: RwLock<RawTailscaleStatus>,
    }

    impl TailscaleProvider for StaticProvider {
        fn status(&self) -> BoxFuture<'_, Result<RawTailscaleStatus>> {
            Box::pin(async move { Ok(self.status.read().await.clone()) })
        }
        fn whois(&self, _ip: IpAddr) -> BoxFuture<'_, Result<RawWhoIsResponse>> {
            Box::pin(async move { anyhow::bail!("whois unavailable in test") })
        }
    }

    fn test_status(self_ips: Vec<&str>, peers: Vec<(&str, &str, Vec<&str>, i64)>) -> RawTailscaleStatus {
        let mut peer_map = HashMap::new();
        for (idx, (id, dns, ips, uid)) in peers.into_iter().enumerate() {
            peer_map.insert(
                format!("k{idx}"),
                RawPeerStatus {
                    id: id.into(),
                    user_id: uid,
                    host_name: dns.split('.').next().unwrap_or(dns).into(),
                    dns_name: dns.into(),
                    os: "linux".into(),
                    tailscale_ips: Some(ips.into_iter().map(str::to_owned).collect()),
                    tags: None,
                    online: true,
                },
            );
        }
        RawTailscaleStatus {
            backend_state: "Running".into(),
            self_node: Some(RawPeerStatus {
                id: "self-id".into(),
                user_id: 100,
                host_name: "local-box".into(),
                dns_name: "local-box.tail.ts.net.".into(),
                os: "linux".into(),
                tailscale_ips: Some(self_ips.into_iter().map(str::to_owned).collect()),
                tags: None,
                online: true,
            }),
            peer: Some(peer_map),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn status_or_refresh_immediately_evicts_revoked_or_missing_whois_entries() {
        let provider = Arc::new(StaticProvider {
            status: RwLock::new(test_status(
                vec!["100.64.0.1"],
                vec![("peer-a-id", "peer-a.tail.ts.net.", vec!["100.64.0.2"], 100)],
            )),
        });
        let mgr = TailscaleManager::with_provider(TailscaleConfig::default(), provider, None);
        mgr.refresh_now(true).await;

        let peer_ip: IpAddr = "100.64.0.2".parse().unwrap();
        let missing_ip: IpAddr = "100.64.0.99".parse().unwrap();
        {
            let mut cache = mgr.whois_cache.write().await;
            cache.insert(
                peer_ip,
                CachedWhois {
                    result: Ok(AuthorizedPeer {
                        peer_id: "peer-a".into(),
                        display_name: "peer-a".into(),
                    }),
                    expires_at_ms: now_ms() + 60_000,
                },
            );
            cache.insert(
                missing_ip,
                CachedWhois {
                    result: Ok(AuthorizedPeer {
                        peer_id: "ghost".into(),
                        display_name: "ghost".into(),
                    }),
                    expires_at_ms: now_ms() + 60_000,
                },
            );
        }

        // Revoke peer-a in ip_to_peer (allowed = false) without waiting for TTL expiry.
        if let Some((_, allowed)) = mgr.ip_to_peer.write().await.get_mut(&peer_ip) {
            *allowed = false;
        }

        let _ = mgr.status_or_refresh(false).await;
        let cache = mgr.whois_cache.read().await;
        assert!(!cache.contains_key(&peer_ip), "revoked peer must be evicted");
        assert!(!cache.contains_key(&missing_ip), "missing peer must be evicted");
        drop(cache);

        assert!(mgr.authorize_peer_ip(peer_ip).await.is_err());
    }

    #[tokio::test]
    async fn vanished_self_ip_stops_listener_and_clears_caches() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(BridgeStore::open(dir.path().join("ts.sqlite")).unwrap());
        let (shutdown, _rx) = tokio::sync::mpsc::unbounded_channel();
        let state = AppState::new_isolated(store, shutdown, dir.path().to_owned());

        let provider = Arc::new(StaticProvider {
            status: RwLock::new(test_status(vec!["100.64.0.1"], vec![])),
        });
        let mgr = TailscaleManager::with_provider(TailscaleConfig::default(), provider, None);

        // Simulate an active listener bound to an old Tailscale IP that vanishes.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _ = stop_rx.await;
            drop(listener);
        });
        *mgr.listener.lock().await = Some(ActiveListener {
            bound_addr: bound,
            stop_tx,
            handle,
        });
        let cached_ip: IpAddr = "100.64.0.5".parse().unwrap();
        mgr.whois_cache.write().await.insert(
            cached_ip,
            CachedWhois {
                result: Err("stale".into()),
                expires_at_ms: now_ms() + 60_000,
            },
        );
        mgr.ip_to_peer.write().await.insert(
            cached_ip,
            (
                AuthorizedPeer {
                    peer_id: "p".into(),
                    display_name: "p".into(),
                },
                true,
            ),
        );

        // Self node now has desired_ip = None (offline).
        let mut offline = test_status(vec![], vec![]);
        offline.backend_state = "Stopped".into();
        mgr.apply_listener_status(&state, &offline).await;

        assert!(mgr.listener.lock().await.is_none());
        assert!(mgr.whois_cache.read().await.is_empty());
        assert!(mgr.ip_to_peer.read().await.is_empty());
    }

    #[tokio::test]
    async fn shutdown_awaits_listener_join_handle() {
        let provider = Arc::new(StaticProvider {
            status: RwLock::new(test_status(vec![], vec![])),
        });
        let mgr = TailscaleManager::with_provider(TailscaleConfig::default(), provider, None);

        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished_flag = Arc::clone(&finished);
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _ = stop_rx.await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            finished_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        *mgr.listener.lock().await = Some(ActiveListener {
            bound_addr: "127.0.0.1:0".parse().unwrap(),
            stop_tx,
            handle,
        });

        mgr.shutdown().await;
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
        assert!(mgr.listener.lock().await.is_none());
    }

    #[tokio::test]
    async fn peer_endpoints_override_validates_verified_tailscale_ip() {
        let provider = Arc::new(StaticProvider {
            status: RwLock::new(test_status(
                vec!["100.64.0.1"],
                vec![("peer-a-id", "peer-a.tail.ts.net.", vec!["100.64.0.2"], 100)],
            )),
        });
        let mgr = TailscaleManager::with_provider(TailscaleConfig::default(), provider, None);
        *mgr.peer_endpoints.write().await = parse_peer_endpoints("peer-a=100.64.0.99:5555");
        let snap = mgr.refresh_now(true).await;
        let node = snap.peers.iter().find(|p| p.peer_id == "peer-a").unwrap();
        assert_eq!(node.bridge_state, PeerBridgeState::TailscaleOnlineNoOab);
        assert!(
            node.detail
                .as_deref()
                .is_some_and(|d| d.contains("not in verified Tailscale IPs")),
            "unexpected detail: {:?}",
            node.detail
        );
    }
}
