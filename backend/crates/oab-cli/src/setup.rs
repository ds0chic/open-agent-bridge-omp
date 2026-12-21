use anyhow::{Context, Result};
use oab_connectors::{ConnectorRegistry, SystemSnapshot};
use oab_protocol::api::{ConnectorSetupRequest, ConnectorSetupResponse, DiscoveredSession, LifecycleState};
use oab_sys::proc_tree::find_connectors_dir;
use std::path::{Path, PathBuf};
use crate::launch::{absent, first_found, path_dirs, probe_executable, same_dir};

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

// HarnessDescriptor::installed describes OAB configuration, not host presence.
// Only look for host programs; never execute them or infer an installation from
// bundled connector assets, an old config directory, or a project-local shim.
fn setup_dirs(project: Option<&Path>) -> Result<Vec<Result<PathBuf>>> {
    let cwd = std::env::current_dir()?.canonicalize()?;
    let home = dirs::home_dir().and_then(|p| p.canonicalize().ok());
    let project = match project.map(Path::canonicalize).transpose() {
        Ok(p) => p,
        Err(e) if absent(&e) => None, // A not-yet-created project has no installed PATH shims.
        Err(e) => return Err(e).context("could not inspect the specified project"),
    };
    Ok(path_dirs(|dir| outside_project(dir, &cwd, home.as_deref(), project.as_deref())))
}

// All four paths are canonical. Global setup from HOME or a drive root must
// still see ordinary user/system bins unless that project was explicitly named.
fn outside_project(dir: &Path, cwd: &Path, home: Option<&Path>, project: Option<&Path>) -> bool {
    let working = (cwd.parent().is_some() && !home.is_some_and(|p| same_dir(p, cwd))).then_some(cwd);
    ![working, project].into_iter().flatten().any(|root| dir.ancestors().any(|p| same_dir(p, root)))
}

fn desktop_apps(_id: &str) -> Vec<PathBuf> {
    #[cfg(windows)]
    if _id == "antigravity" {
        return [
            ("LOCALAPPDATA", "Programs/Antigravity/Antigravity.exe"),
            ("ProgramFiles", "Antigravity/Antigravity.exe"),
        ].into_iter().filter_map(|(key, suffix)| {
            std::env::var_os(key).map(PathBuf::from).filter(|p| p.is_absolute()).map(|p| p.join(suffix))
        }).collect();
    }
    #[cfg(target_os = "macos")]
    if _id == "antigravity" {
        return std::iter::once(PathBuf::from("/Applications"))
            .chain(dirs::home_dir().map(|p| p.join("Applications")))
            .map(|p| p.join("Antigravity.app/Contents/MacOS/Electron")).collect();
    }
    Vec::new()
}

fn host_detected(id: &str, dirs: &[Result<PathBuf>]) -> Result<bool> {
    let names = if id == "antigravity" { &["agy", "antigravity"][..] } else { std::slice::from_ref(&id) };
    let checks = dirs.iter().map(|candidate| {
        let dir = candidate.as_ref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
        first_found(names.iter().map(|name| probe_executable(name, dir)))
    });
    first_found(checks.chain(desktop_apps(id).into_iter().map(crate::launch::executable_at)))
        .map(|path| path.is_some())
}

fn explicit_setup<T>(id: &str, detected: Result<bool>, setup: impl FnOnce() -> Result<T>) -> Result<T> {
    match detected {
        Ok(true) => {}
        Ok(false) => eprintln!("! [{id}] host not detected; preparing the explicitly requested configuration"),
        Err(e) => eprintln!("! [{id}] could not check host availability: {e:#}; preparing the explicitly requested configuration"),
    }
    setup()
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
        project_path: project.as_ref().map(|p| p.display().to_string()),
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
        let dirs = setup_dirs(project.as_deref())?;
        let results = registry.connectors().iter().filter_map(|c| {
            let id = c.id();
            match host_detected(id, &dirs) {
                Ok(true) => Some((id, c.setup(&req, &oab_bin, connectors_dir.as_deref()))),
                Ok(false) => {
                    println!("· [{id}] skipped: host not detected");
                    None
                }
                Err(e) => Some((id, Err(e.context("could not check host availability")))),
            }
        }).collect();
        return report_setup_all(results);
    }

    let Some(driver) = registry.by_id(harness) else {
        anyhow::bail!(
            "Unknown harness `{harness}`. Valid values: all, http-mcp, claude, omp, opencode, antigravity, codex, grok, dsh"
        );
    };
    let detected = setup_dirs(project.as_deref()).and_then(|dirs| host_detected(driver.id(), &dirs));
    let res = explicit_setup(driver.id(), detected, || driver.setup(&req, &oab_bin, connectors_dir.as_deref()))?;
    anyhow::ensure!(res.ok, "setup failed for {}: {}", res.harness, res.detail);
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
            Ok(res) if !res.ok => {
                println!("✗ [{id}] failed: {}", res.detail);
                failed.push(id);
            }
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
    let mut links: Vec<oab_protocol::api::LinkEvent> = Vec::new();
    let backend_ok = match status_res {
        Ok(r) if r.status().is_success() => {
            let v: serde_json::Value = r.json().await.unwrap_or_default();
            if v["identity"].as_str() == Some(identity) {
                links = v.get("recentLinks").and_then(|rows| serde_json::from_value(rows.clone()).ok()).unwrap_or_default();
            }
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
        for e in links.iter().rev().filter(|e| s.identity == identity && e.matches(&s)).take(6) {
            if let Some(at) = chrono::DateTime::from_timestamp_millis(e.at) {
                println!("      {} {:?}", at.to_rfc3339(), e.change);
            }
        }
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

    #[test]
    fn project_filter_respects_components_and_explicit_scope() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        let volume_root = home.ancestors().last().unwrap();
        let project = home.join("demo");
        let nested = project.join("node_modules").join(".bin");
        let sibling = home.join("demo-tools");
        let user_bin = home.join(".local").join("bin");
        for (cwd, explicit, path, allow) in [
            (home.as_path(), None, user_bin.as_path(), true),
            (volume_root, None, user_bin.as_path(), true),
            (home.as_path(), Some(home.as_path()), user_bin.as_path(), false),
            (home.as_path(), Some(project.as_path()), nested.as_path(), false),
            (project.as_path(), None, nested.as_path(), false),
            (project.as_path(), None, project.as_path(), false),
            (project.as_path(), None, sibling.as_path(), true),
            (project.as_path(), None, user_bin.as_path(), true),
        ] {
            assert_eq!(outside_project(path, cwd, Some(&home), explicit), allow, "{path:?}");
        }
    }

    #[test]
    fn detection_returns_a_match_before_an_error_but_never_calls_uncertainty_absence() {
        let denied = || Err(anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::PermissionDenied)));
        assert_eq!(first_found([denied(), Ok(None), Ok(Some(7))]).unwrap(), Some(7));
        let err = first_found::<i32>([denied(), Ok(None), Err(anyhow::anyhow!("later"))]).unwrap_err();
        assert_eq!(err.downcast_ref::<std::io::Error>().unwrap().kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(first_found::<i32>([Ok(None)]).unwrap(), None);
    }

    #[test]
    fn later_valid_host_supersedes_an_uninspectable_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let host = tmp.path().join(if cfg!(windows) { "agy.cmd" } else { "agy" });
        std::fs::write(&host, "").unwrap();
        #[cfg(unix)] {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&host, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let dirs = [Err(anyhow::anyhow!("fixture: early probe inconclusive")), Ok(tmp.path().to_path_buf())];
        assert!(host_detected("antigravity", &dirs).unwrap());
        assert!(host_detected("fixture-absent", &dirs).unwrap_err().to_string().contains("early probe"));
    }

    #[test]
    fn explicit_setup_does_not_promote_a_probe_error_to_a_configuration_error() {
        let probe = || Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into());
        assert_eq!(explicit_setup("fixture", probe(), || Ok(7)).unwrap(), 7);
        let failure = explicit_setup::<()>("fixture", probe(), || anyhow::bail!("fixture config failure")).unwrap_err();
        assert_eq!(failure.to_string(), "fixture config failure");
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
