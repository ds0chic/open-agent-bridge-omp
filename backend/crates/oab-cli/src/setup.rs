use anyhow::Result;
use oab_connectors::{ConnectorRegistry, SystemSnapshot};
use oab_protocol::api::{ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession, LifecycleState};
use oab_sys::proc_tree::find_connectors_dir;
use std::path::PathBuf;

pub fn sibling_bin(name: &str) -> PathBuf {
    let exe_name = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_string()
    };
    if let Ok(exe) = std::env::current_exe() {
        let candidate = exe.with_file_name(&exe_name);
        if candidate.exists() {
            return candidate;
        }
    }
    PathBuf::from(exe_name)
}

pub fn cmd_setup(
    harness: &str,
    project: Option<PathBuf>,
    identity: Option<&str>,
    desktop: bool,
    backend_url: &str,
) -> Result<()> {
    let registry = ConnectorRegistry::new();
    let oab_bin = std::env::current_exe().unwrap_or_else(|_| sibling_bin("oab"));
    let connectors_dir = find_connectors_dir();
    let req = ConnectorSetupRequest {
        project_path: project.map(|p| p.display().to_string()),
        identity: identity.map(str::to_owned),
        desktop: Some(desktop),
        backend_url: Some(backend_url.to_string()),
    };

    if harness.eq_ignore_ascii_case("http-mcp") {
        let d = oab_connectors::http_mcp_descriptor(backend_url);
        println!("✓ {} [Direct HTTP MCP]", d.display_name);
        println!("  {}", d.status_detail);
        println!("{}", d.config_snippet);
        return Ok(());
    }

    if harness.eq_ignore_ascii_case("all") {
        let results = registry
            .connectors()
            .iter()
            .map(|c| (c.id(), c.setup(&req, &oab_bin, connectors_dir.as_deref())))
            .collect();
        return report_setup_all(results);
    }

    let Some(driver) = registry.by_id(harness) else {
        anyhow::bail!(
            "Unknown harness `{harness}`. Valid values: all, http-mcp, claude, omp, opencode, antigravity, codex, grok, dsh"
        );
    };
    let res = driver.setup(&req, &oab_bin, connectors_dir.as_deref())?;
    println!("✓ [{}] {}", res.harness, res.detail);
    for p in &res.written_paths {
        println!("  wrote: {p}");
    }
    Ok(())
}

/// Print every harness's real outcome; any failure makes the whole run fail (RC-8, AST-18).
fn report_setup_all(results: Vec<(&str, Result<ConnectorSetupResponse>)>) -> Result<()> {
    let mut failed = Vec::new();
    for (id, res) in results {
        match res {
            Ok(res) => {
                println!("✓ [{}] {}", res.harness, res.detail);
                for p in &res.written_paths {
                    println!("  wrote: {p}");
                }
            }
            Err(e) => {
                println!("✗ [{id}] failed: {e:#}");
                failed.push(id);
            }
        }
    }
    if !failed.is_empty() {
        anyhow::bail!("setup failed for: {}", failed.join(", "));
    }
    Ok(())
}

pub async fn cmd_doctor(backend_url: &str, identity: &str) -> Result<()> {
    let base = backend_url.trim_end_matches('/');
    println!("open-agent-bridge Doctor");
    println!("────────────────────────────────────────");
    let exe = std::env::current_exe()?;
    println!("✓ CLI Binary:    {}", exe.display());
    let server_bin = sibling_bin("oab-server");
    println!(
        "{} Server Binary: {}",
        if server_bin.exists() { "✓" } else { "!" },
        server_bin.display()
    );
    let panel_bin = sibling_bin("oab-panel");
    println!(
        "{} Panel Binary:  {} {}",
        if panel_bin.exists() { "✓" } else { "·" },
        panel_bin.display(),
        if panel_bin.exists() { "" } else { "(optional — backend-only mode supported)" }
    );
    if let Some(cdir) = find_connectors_dir() {
        println!("✓ Connectors:    {}", cdir.display());
    } else {
        println!("! Connectors dir not found beside executable");
    }

    let client = crate::http_client(base)?;
    let status_res = client.get(format!("{base}/api/v1/status"))
        .query(&[("includeSessions", "true"), ("identity", identity)]).send().await;
    let mut hub_sessions: Option<Vec<DiscoveredSession>> = None;
    let backend_ok = match status_res {
        Ok(r) if r.status().is_success() => {
            let v: serde_json::Value = r.json().await.unwrap_or_default();
            hub_sessions = v.get("sessions")
                .and_then(|rows| serde_json::from_value(rows.clone()).ok());
            println!(
                "✓ Backend online at {base} (HTTP MCP: {})",
                v.get("httpMcpEndpoint").and_then(|x| x.as_str()).unwrap_or("")
            );
            if let Some(ready) = v.get("readyPeers").and_then(|x| x.as_u64()) {
                let ts_addr = v
                    .get("tailscaleListenAddr")
                    .and_then(|x| x.as_str())
                    .unwrap_or("unbound");
                println!("✓ Tailscale Mesh: listen={ts_addr} readyPeers={ready}");
            }
            true
        }
        Ok(response) => {
            let status = response.status();
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                let body: serde_json::Value = response.json().await.unwrap_or_default();
                if body["code"].as_str() == Some("hub_draining") {
                    anyhow::bail!("Backend in maintenance at {base} (starting or draining); retry shortly");
                }
            }
            anyhow::bail!("Backend status unavailable at {base} (HTTP {status})");
        }
        Err(_) => {
            println!("✗ Backend offline at {base} (start headless with `oab up` or `oab-server`)");
            false
        }
    };

    let registry = ConnectorRegistry::new();
    println!("\nHarness Connectors (Tool Plane vs Wake Plane):");
    for d in registry.descriptors(base) {
        let icon = if d.installed { "✓" } else { "·" };
        println!(
            "  {icon} {:<12} {:<30} plainMCP={:<3} mode={:?}",
            d.id,
            d.display_name,
            if d.plain_mcp_supported { "yes" } else { "NO" },
            d.connector_mode
        );
        println!("      status: {}", d.status_detail);
        println!("      wake:   {}", d.wake_mechanism);
    }

    let (discovered, source) = match hub_sessions {
        Some(sessions) => (sessions, "Hub session snapshot"),
        None if identity != "global" || oab_sys::hub::profile_name() != oab_sys::hub::DEFAULT_PROFILE => {
            anyhow::bail!("Hub session snapshot unavailable for identity {identity} at {base}; local discovery cannot verify this scope");
        }
        None => {
            // Preserve the legacy/offline doctor result without pretending an
            // unregistered process is online in the configured Hub.
            let snap = SystemSnapshot::capture(Vec::new(), "global");
            (registry.discover_all(&snap).await, "Local runtime scan")
        }
    };
    println!("\n{source}: {} session(s) detected.", discovered.len());
    for s in discovered {
        println!(
            "  - #{:<8} {:<11} {:<18} pid={:<6} state={:?}{}",
            s.short_id,
            s.harness,
            s.project_name,
            s.pid.map(|p| p.to_string()).unwrap_or_else(|| "-".into()),
            s.bridge_state,
            doctor_lifecycle_suffix(s.lifecycle.map(|life| life.state)),
        );
    }
    if !backend_ok {
        anyhow::bail!("Backend offline at {base}");
    }
    Ok(())
}

fn doctor_lifecycle_suffix(lifecycle: Option<LifecycleState>) -> &'static str {
    match lifecycle {
        Some(LifecycleState::Active) => " lifecycle=active",
        Some(LifecycleState::Sleeping) => " lifecycle=sleeping",
        Some(LifecycleState::DeepSleep) => " lifecycle=deep_sleep",
        None => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doctor_keeps_transport_state_separate_from_routing_lifecycle() {
        assert_eq!(doctor_lifecycle_suffix(Some(LifecycleState::Active)), " lifecycle=active");
        assert_eq!(doctor_lifecycle_suffix(Some(LifecycleState::Sleeping)), " lifecycle=sleeping");
        assert_eq!(doctor_lifecycle_suffix(Some(LifecycleState::DeepSleep)), " lifecycle=deep_sleep");
        assert_eq!(doctor_lifecycle_suffix(None), "");
    }

    /// RC-8 (AST-18): one failed harness fails `setup all` and is named in the error.
    #[test]
    fn setup_all_fails_when_any_harness_fails() {
        let ok = || {
            Ok(ConnectorSetupResponse {
                ok: true,
                harness: "claude".into(),
                written_paths: vec![],
                detail: "done".into(),
            })
        };
        assert!(report_setup_all(vec![("claude", ok())]).is_ok());
        let err = report_setup_all(vec![("claude", ok()), ("codex", Err(anyhow::anyhow!("bad toml")))])
            .unwrap_err();
        assert!(err.to_string().contains("codex"), "{err}");
    }
}
