//! OMP registers itself on the Hub socket. Never synthesize an OMP route
//! from a PID, a stale file, or another harness's inbox.
use crate::{
    BoundSession, BoxFuture, DeliveryEndpoint, DeliveryOutcome, HarnessConnector, HealPlan,
    HostContext, PipeOutcomeKind, SystemSnapshot,
};
use anyhow::{ensure, Context, Result};
use oab_protocol::api::{
    ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub struct OmpConnector;

/// Keep the native MCP duplicate disabled (OMP 19.x reads "enabled").
/// The extension reads this HTTP entry beside its own install, not the
/// current workspace's config. No companion command or credentials.
pub(super) fn http_entry(profile: &str, identity: Option<&str>, backend: Option<&str>) -> Result<Value> {
    let base = match backend.map(str::trim).filter(|s| !s.is_empty()) {
        Some(url) => url.trim_end_matches('/'),
        None if profile == "default" => oab_protocol::DEFAULT_BACKEND_URL,
        None => anyhow::bail!("OMP setup needs the Hub URL for profile {profile}"),
    };
    let raw_port = base
        .strip_prefix("http://127.0.0.1:")
        .or_else(|| base.strip_prefix("http://localhost:"))
        .context("OMP requires an explicit loopback HTTP endpoint")?;
    let port = raw_port.parse::<u16>().context("invalid OMP Hub port")?;
    ensure!(
        port != 0 && port.to_string() == raw_port,
        "invalid OMP Hub port"
    );
    let mut headers = json!({"X-OAB-Profile": profile});
    if let Some(identity) = identity {
        crate::config_edit::check_identity(identity)?;
        headers["X-OAB-Identity"] = json!(identity);
    }
    Ok(json!({
        "type": "http",
        "url": format!("http://127.0.0.1:{port}/mcp"),
        "headers": headers,
        "enabled": false,
        "disabled": true
    }))
}

impl HarnessConnector for OmpConnector {
    fn id(&self) -> &'static str {
        "omp"
    }

    fn display_name(&self) -> &'static str {
        "OMP (oh-my-pi)"
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let installed = dirs::home_dir().is_some_and(|home|
            crate::install_probe::omp(&home.join(".omp/agent")));
        HarnessDescriptor {
            id: "omp".into(),
            display_name: self.display_name().into(),
            connector_mode: ConnectorMode::DirectWsPlugin,
            plain_mcp_supported: false,
            plain_mcp_limitation: "普通 MCP 无法触发 OMP 的 followUp 新轮次，请使用 OMP 扩展。"
                .into(),
            wake_mechanism: "扩展通过本地 WebSocket 直接注册并接收消息，通过 HTTP /mcp 调用工具。"
                .into(),
            setup_command: "oab setup omp".into(),
            installed,
            status_detail: if installed {
                "已检测到用户级 OMP 扩展和 OAB 直连配置".into()
            } else {
                "未确认用户级 OMP 扩展和直连配置；不检查项目级 .omp/".into()
            },
            config_snippet: "oab setup omp".into(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, _env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "omp" || lower.starts_with("omp-") || lower.contains("oh-my-pi")
    }

    fn supports_surrogate(&self) -> bool {
        false
    }

    fn resolve_host_session<'a>(
        &'a self,
        _: &'a HostContext,
    ) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async { None })
    }

    fn deliver_turn<'a>(
        &'a self,
        _: &'a DeliveryEndpoint,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(async {
            DeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: "OMP requires an active direct WebSocket registration".into(),
            }
        })
    }

    fn discover_local<'a>(
        &'a self,
        _: &'a SystemSnapshot,
    ) -> BoxFuture<'a, Vec<DiscoveredSession>> {
        // ConnectorRegistry::complete_sessions projects the Hub's canonical registrations.
        Box::pin(async { Vec::new() })
    }

    fn heal<'a>(
        &'a self,
        target: &'a DiscoveredSession,
        snap: &'a SystemSnapshot,
    ) -> BoxFuture<'a, HealPlan> {
        Box::pin(async move {
            if let (Some(sid), Some(aid)) = (&target.native_session_id, &target.agent_id) {
                if target.identity == snap.identity
                    && snap.find_live_session("omp", sid).is_some_and(|e| {
                        e.registration.agent_id == *aid
                            && e.registration.url != crate::SURROGATE_URL
                    })
                {
                    return HealPlan::AlreadyOnline {
                        agent_id: aid.clone(),
                    };
                }
            }
            HealPlan::Failed {
                detail: "No active OMP socket; start the Hub and let the installed OMP extension reconnect".into(),
            }
        })
    }

    fn gc_stale(&self, _: &SystemSnapshot) -> Vec<String> {
        Vec::new()
    }

    fn setup(
        &self,
        req: &ConnectorSetupRequest,
        _oab_bin: &Path,
        connectors_dir: Option<&Path>,
    ) -> Result<ConnectorSetupResponse> {
        let src = connectors_dir
            .context("connectors/ directory not found")?
            .join("omp/agent-bridge.ts");
        let ext_src =
            std::fs::read_to_string(&src).with_context(|| format!("read {}", src.display()))?;
        let root = match req.project_path.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(p) => PathBuf::from(p).join(".omp"),
            None => dirs::home_dir().context("no home dir")?.join(".omp/agent"),
        };
        let ext_dest = root.join("extensions/open-agent-bridge.ts");
        let mcp_path = root.join("mcp.json");
        let server = http_entry(
            oab_sys::hub::profile_name(),
            req.identity.as_deref(),
            req.backend_url.as_deref(),
        )?;
        let prev_mcp = mcp_path
            .exists()
            .then(|| std::fs::read(&mcp_path))
            .transpose()?;
        // Validate and update mcp.json BEFORE replacing the installed extension (R3-06).
        crate::config_edit::upsert_json_mcp_server(&mcp_path, "open-agent-bridge", server)?;
        if let Err(e) = crate::config_edit::write_atomic(&ext_dest, &ext_src) {
            let rb = match prev_mcp {
                Some(bytes) => std::fs::write(&mcp_path, bytes),
                None => std::fs::remove_file(&mcp_path),
            };
            return match rb {
                Ok(()) => Err(e),
                Err(rb_err) => Err(e.context(format!(
                    "also failed to restore {}: {rb_err}",
                    mcp_path.display()
                ))),
            };
        }
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "omp".into(),
            written_paths: vec![
                ext_dest.display().to_string(),
                mcp_path.display().to_string(),
            ],
            detail: format!("已安装 OMP 直连扩展与配置到 {}", ext_dest.display()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nondefault_profile_never_falls_back_to_the_default_hub_or_stamps_identity() {
        let entry = http_entry("dev", None, Some("http://localhost:5042/")).unwrap();
        assert_eq!(entry["url"], "http://127.0.0.1:5042/mcp");
        assert_eq!(entry["headers"], json!({"X-OAB-Profile": "dev"}));
        assert!(http_entry("dev", None, None).is_err());
        assert!(http_entry("default", Some("bad identity"), None).is_err());
        for url in [
            "http://127.0.0.1:0",
            "http://127.0.0.1:65536",
            "http://127.0.0.1:5000/other",
            "https://127.0.0.1:5020",
            "http://example.invalid:5002",
            "http://127.0.0.1:12@elsewhere",
        ] {
            assert!(http_entry("dev", None, Some(url)).is_err(), "{url}");
        }
    }
}
