use crate::{
    BoxFuture, BoundSession, DeliveryEndpoint, DeliveryOutcome, HarnessConnector, HealPlan,
    HostContext, PipeOutcomeKind, SystemSnapshot,
};
use anyhow::Result;
use oab_protocol::api::{
    ConnectorMode, ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession,
    HarnessDescriptor,
};
use std::collections::HashMap;
use std::path::Path;

pub struct DshConnector;

impl HarnessConnector for DshConnector {
    fn id(&self) -> &'static str {
        "dsh"
    }

    fn display_name(&self) -> &'static str {
        "DeepSeek Harness (DSH)"
    }

    fn requires_exact_addressing(&self) -> bool {
        false
    }

    fn supports_surrogate(&self) -> bool {
        false
    }

    fn descriptor(&self) -> HarnessDescriptor {
        let dsh_dir = oab_sys::proc_tree::find_connectors_dir()
            .and_then(|c| c.parent().map(|r| r.join("dsh")));
        HarnessDescriptor {
            id: "dsh".into(),
            display_name: "DeepSeek Harness (DSH)".into(),
            connector_mode: ConnectorMode::DirectWsPlugin,
            plain_mcp_supported: false,
            plain_mcp_limitation: "DSH 窗口/网页客户端支持离线目录恢复 (agents.resume)，需要 Cordis 插件直连后端 WebSocket 接收 deliver 帧。".into(),
            wake_mechanism: "Cordis 插件 (`dsh/`) 通过 WebSocket 连入后端 :4999/ws (`hello` / `catalog` / `deliver` / `ack`)。".into(),
            setup_command: "dsh plugin add <repo>/dsh".into(),
            installed: false, // A bundled plugin is not evidence of a host installation.
            status_detail: if let Some(d) = dsh_dir.filter(|d| d.join("lib/plugin.js").is_file()) {
                format!("随包插件位于 {}；未确认 DSH 已接入", d.display())
            } else {
                "未检测到随包 DSH 插件；未确认 DSH 已接入".into()
            },
            config_snippet: "dsh plugin --profile web add <repo>/dsh".into(),
        }
    }

    fn matches_mcp_client(&self, client_name: &str, _env: &HashMap<String, String>) -> bool {
        let lower = client_name.to_lowercase();
        lower == "dsh" || lower.contains("deepseek-harness")
    }

    fn resolve_host_session<'a>(&'a self, _ctx: &'a HostContext) -> BoxFuture<'a, Option<BoundSession>> {
        Box::pin(async move {
            None
        })
    }

    fn deliver_turn<'a>(
        &'a self,
        _endpoint: &'a DeliveryEndpoint,
        _message_id: &'a str,
        _content: &'a str,
    ) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(async {
            DeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::PreNative,
                detail: "DSH delivery is routed directly by oab-server over the DSH WebSocket".into(),
            }
        })
    }

    fn discover_local<'a>(&'a self, _snap: &'a SystemSnapshot) -> BoxFuture<'a, Vec<DiscoveredSession>> {
        Box::pin(async { Vec::new() })
    }

    fn heal<'a>(
        &'a self,
        target: &'a DiscoveredSession,
        _snap: &'a SystemSnapshot,
    ) -> BoxFuture<'a, HealPlan> {
        Box::pin(async move {
            if let Some(aid) = &target.agent_id {
                if target.ws_connected && target.healthy {
                    return HealPlan::AlreadyOnline { agent_id: aid.clone() };
                }
            }
            HealPlan::NeedsManualOrHook {
                detail: "DSH reconnects automatically via its plugin WebSocket".into(),
            }
        })
    }

    fn gc_stale(&self, _snap: &SystemSnapshot) -> Vec<String> {
        Vec::new()
    }

    fn setup(
        &self,
        _req: &ConnectorSetupRequest,
        _oab_bin: &Path,
        connectors_dir: Option<&Path>,
    ) -> Result<ConnectorSetupResponse> {
        let dsh_path = connectors_dir
            .and_then(|c| c.parent().map(|r| r.join("dsh")))
            .unwrap_or_else(|| std::path::PathBuf::from("dsh"));
        Ok(ConnectorSetupResponse {
            ok: true,
            harness: "dsh".into(),
            written_paths: vec![],
            detail: format!("请执行: dsh plugin add {}", dsh_path.display()),
        })
    }
}
