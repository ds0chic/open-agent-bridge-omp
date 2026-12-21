use anyhow::{bail, ensure, Context, Result};
use oab_protocol::api::LifecycleState;
use oab_protocol::compat::RegistryEntry;
use oab_sys::proc_tree::{state_dir, ProcessOwner, ProcessSnapshot};
use std::cell::OnceCell;
use std::collections::HashSet;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::Duration;
use tokio::time::{sleep_until, Instant};

#[path = "launch_opencode.rs"]
mod opencode;

const VERIFY_WINDOW: Duration = Duration::from_secs(35);
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub(crate) enum Adapter {
    Claude,
    Codex,
    Omp,
    /// Manual only: a shared leader owns the live registrations
    Grok,
    /// OpenCode V2, with explicit --isolated (never the shared profile)
    Opencode,
}

impl Adapter {
    fn id(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Omp => "omp",
            Self::Grok => "grok",
            Self::Opencode => "opencode",
        }
    }
}

#[derive(Debug)]
struct Recipe {
    args: Vec<String>,
    expected_session: Option<String>,
    wrapper: bool,
}

fn recipe(adapter: Adapter, isolated: bool, fresh_id: String) -> Result<Recipe> {
    ensure!(
        !isolated || matches!(adapter, Adapter::Opencode),
        "--isolated is only for OpenCode V2"
    );
    let plan = match adapter {
        Adapter::Claude | Adapter::Omp => Recipe {
            args: vec!["--session-id".into(), fresh_id.clone()],
            expected_session: Some(fresh_id),
            wrapper: false,
        },
        Adapter::Codex => Recipe {
            // The wrapper creates a fresh thread via thread/start when no thread ID is supplied.
            args: vec!["wrap".into(), "codex".into()],
            expected_session: None,
            wrapper: true,
        },
        Adapter::Grok => bail!(
            "Automatic Grok launch is unavailable: the shared leader owns session registrations, so the new CLI process cannot prove which live session it opened. Open Grok locally with its configured leader and use the exact registered ID."
        ),
        Adapter::Opencode if isolated => Recipe {
            args: vec!["--standalone".into()],
            expected_session: None,
            wrapper: false,
        },
        Adapter::Opencode => bail!(
            "OpenCode's shared profile cannot prove a fresh session. Use oab launch opencode --isolated for a fresh private profile without your ordinary session history or database-backed sign-ins."
        ),
    };
    Ok(plan)
}

pub(crate) fn loopback_base(raw: &str) -> Result<String> {
    let mut url = reqwest::Url::parse(raw).context("Invalid local OAB backend URL")?;
    let host = url.host_str().unwrap_or_default().trim_matches(['[', ']']);
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    ensure!(
        loopback
            && url.scheme() == "http"
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none(),
        "oab launch requires a plain local loopback OAB URL"
    );
    if host.eq_ignore_ascii_case("localhost") {
        url.set_host(Some("127.0.0.1"))
            .context("could not normalize loopback host")?;
    }
    Ok(url.as_str().trim_end_matches('/').to_string())
}

fn lock_launch(dir: &Path, adapter: Adapter) -> Result<File> {
    std::fs::create_dir_all(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(format!("launch-{}.lock", adapter.id())))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => bail!(
            "A local {} launch is already starting",
            adapter.id()
        ),
        Err(TryLockError::Error(e)) => Err(e).context("Could not lock local launch"),
    }
}

/// Canonical directories in PATH order. An uninspectable entry is inconclusive,
/// not proof that a later executable is absent.
pub(super) fn path_dirs(keep: impl Fn(&Path) -> bool) -> Vec<Result<PathBuf>> {
    let mut dirs = Vec::new();
    let mut seen = HashSet::new();
    let raw = std::env::var_os("PATH").unwrap_or_default();
    for entry in std::env::split_paths(&raw).filter(|p| p.is_absolute()) {
        let checked = entry.canonicalize().and_then(|dir| {
            if keep(&dir) && std::fs::metadata(&dir)?.is_dir() && seen.insert(dir.clone()) {
                Ok(Some(dir))
            } else {
                Ok(None)
            }
        });
        match checked {
            Ok(Some(dir)) => dirs.push(Ok(dir)),
            Err(e) if !absent(&e) => dirs.push(Err(e).with_context(|| format!("could not inspect {}", entry.display()))),
            _ => {}
        }
    }
    dirs
}

pub(super) fn same_dir(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    { a.as_os_str().eq_ignore_ascii_case(b.as_os_str()) }
    #[cfg(not(windows))]
    { a == b }
}

fn executable_dirs(cwd: &Path) -> Vec<PathBuf> {
    path_dirs(|dir| !same_dir(dir, cwd)).into_iter().flatten().collect()
}

pub(super) fn absent(e: &std::io::Error) -> bool {
    matches!(e.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory)
}

pub(super) fn first_found<T>(checks: impl IntoIterator<Item = Result<Option<T>>>) -> Result<Option<T>> {
    let mut error = None;
    for check in checks {
        match check {
            Ok(Some(found)) => return Ok(Some(found)),
            Err(e) if error.is_none() => error = Some(e),
            _ => {}
        }
    }
    error.map_or(Ok(None), Err)
}

pub(super) fn executable_at(path: PathBuf) -> Result<Option<PathBuf>> {
    let metadata = match std::fs::metadata(&path) {
        Ok(m) if m.is_file() => m,
        Ok(_) => return Ok(None),
        Err(e) if absent(&e) => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("could not inspect {}", path.display())),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Ok(None);
        }
    }
    #[cfg(not(unix))]
    let _ = metadata;
    Ok(Some(path))
}

pub(super) fn probe_executable(name: &str, dir: &Path) -> Result<Option<PathBuf>> {
    #[cfg(windows)]
    let names = [format!("{name}.exe"), format!("{name}.cmd")];
    #[cfg(not(windows))]
    let names = [name.to_owned()];
    first_found(names.iter().map(|n| executable_at(dir.join(n))))
}

fn find_executable(name: &str, dirs: &[PathBuf]) -> Result<PathBuf> {
    first_found(dirs.iter().map(|dir| probe_executable(name, dir)))?.with_context(|| format!(
        "{name} was not found in the operator's absolute PATH directories (the project directory is never searched)"
    ))
}

#[cfg(windows)]
pub(super) fn codex_for_wrap(project: Option<&Path>) -> Result<PathBuf> {
    let cwd = std::env::current_dir()?.canonicalize()?;
    let mut dirs = executable_dirs(&cwd);
    if let Some(project) = project {
        let project = project.canonicalize()?;
        dirs.retain(|dir| !dir.as_os_str().eq_ignore_ascii_case(project.as_os_str()));
    }
    find_executable("codex", &dirs)
}

#[derive(Default)]
struct ExistingIds {
    agents: HashSet<String>,
    native_sessions: HashSet<String>,
}

fn existing_ids(rows: &[RegistryEntry], adapter: Adapter) -> ExistingIds {
    // Snapshot even inactive and unbound rows; rebinding an occupied agent ID
    // is not evidence that this invocation started a new Agent.
    ExistingIds {
        agents: rows
            .iter()
            .map(|e| e.registration.agent_id.clone())
            .collect(),
        native_sessions: rows
            .iter()
            .filter_map(|e| e.registration.session.as_ref())
            .filter(|s| s.client == adapter.id())
            .map(|s| s.id.clone())
            .collect(),
    }
}

fn verified_registration<'a>(
    rows: &'a [RegistryEntry],
    adapter: Adapter,
    scope: &str,
    previously_registered: &ExistingIds,
    expected_session: Option<&str>,
    mut owns_process: impl FnMut(u32) -> bool,
) -> Option<(&'a str, &'a str)> {
    let mut matches = rows.iter().filter_map(|row| {
        let reg = &row.registration;
        if !row.healthy
            || row.ws_connected != Some(true)
            || row
                .lifecycle
                .is_some_and(|state| state.state != LifecycleState::Active)
            || reg.entry_type.as_deref() != Some("client")
            || reg.session_status.as_deref() != Some("bound")
            || reg.identity.as_deref().unwrap_or("global") != scope
            || reg.url == "surrogate://hub"
            || reg.agent_id.trim().is_empty()
            || previously_registered.agents.contains(&reg.agent_id)
        {
            return None;
        }
        let session = reg.session.as_ref()?;
        if session.client != adapter.id()
            || session.id.trim().is_empty()
            || previously_registered.native_sessions.contains(&session.id)
            || expected_session.is_some_and(|id| id != session.id)
            || !owns_process(reg.pid?)
        {
            return None;
        }
        Some((reg.agent_id.as_str(), session.id.as_str()))
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

fn lazy_process_tree(
    mut capture: impl FnMut() -> ProcessSnapshot,
    owner_pid: u32,
) -> impl FnMut(u32) -> bool {
    let snapshot = OnceCell::new();
    move |pid| {
        pid == owner_pid
            || snapshot
                .get_or_init(&mut capture)
                .ancestry(pid, 32)
                .iter()
                .any(|p| p.pid == owner_pid)
    }
}

async fn registrations(
    client: &reqwest::Client,
    base: &str,
    scope: &str,
    ws_only: bool,
) -> Result<Vec<RegistryEntry>> {
    let request = client
        .get(format!("{base}/agents"))
        .timeout(Duration::from_secs(2))
        .query(&[("identity", scope)]);
    let request = if ws_only {
        request.query(&[("transport", "ws")])
    } else {
        request
    };
    Ok(request.send().await?.error_for_status()?.json().await?)
}

fn terminal_attached() -> bool {
    std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal()
        && std::io::stderr().is_terminal()
}

fn report(message: std::fmt::Arguments<'_>) {
    // Closed terminal output must not unwind the launcher or drop its child guard.
    let _ = writeln!(std::io::stderr().lock(), "{message}");
}

pub(crate) async fn run(adapter: Adapter, scope: String, isolated: bool) -> Result<()> {
    // Resolve fixed behavior before touching process state.
    let plan = recipe(adapter, isolated, uuid::Uuid::new_v4().to_string())?;
    ensure!(
        terminal_attached(),
        "oab launch runs interactively in a local terminal; it is not available through MCP or background tasks"
    );
    let cwd = std::env::current_dir()?.canonicalize()?;
    let dirs = executable_dirs(&cwd);
    let path = find_executable(adapter.id(), &dirs)?;
    let base = loopback_base(&crate::hub::backend_url(None)?)?;
    ensure!(!scope.trim().is_empty(), "OAB identity cannot be empty");
    let client = local_http_client()?;
    ensure!(
        super::backend_online(&client, &base).await?,
        "Start the local OAB Hub first with oab up"
    );
    let launch_state = state_dir().join("launch");
    let lock = lock_launch(&launch_state, adapter)?;
    let before = existing_ids(
        &registrations(&client, &base, &scope, false).await?,
        adapter,
    );
    let path_env = std::env::join_paths(&dirs)?;
    let configure = |command: &mut Command| {
        command
            .env("PATH", &path_env)
            .env("OAB_BACKEND_URL", &base)
            .env("OAB_PROFILE", oab_sys::hub::profile_name())
            .env("AGENT_BRIDGE_REGISTRY_URL", &base)
            .env("AGENT_BRIDGE_IDENTITY", &scope)
            .env_remove("GROK_SESSION_ID")
            .env_remove("AGENT_BRIDGE_CODEX_THREAD_ID")
            .env_remove("AGENT_BRIDGE_CODEX_WS_URL");
        #[cfg(windows)]
        command.env("NoDefaultCurrentDirectoryInExePath", "1");
        Ok(())
    };
    if plan.wrapper {
        let monitor_base = base.clone();
        let monitor_scope = scope.clone();
        let known_native_ids = before.native_sessions.clone();
        return crate::codex_wrap::cmd_wrap_codex_using(
            Some(std::env::current_dir()?),
            None,
            None,
            vec![],
            &path,
            Some(&known_native_ids),
            configure,
            move |child, tid, app_owner| async move {
                monitor_launch(
                    child,
                    adapter,
                    client,
                    monitor_base,
                    monitor_scope,
                    before,
                    Some(tid),
                    Some(app_owner),
                    None,
                    lock,
                )
                .await
            },
        )
        .await;
    }
    let mut command = Command::new(&path);
    command
        .args(&plan.args)
        .current_dir(std::env::current_dir()?);
    configure(&mut command)?;
    let profile = isolated
        .then(|| opencode::Profile::create(&launch_state))
        .transpose()?;
    if let Some(profile) = &profile {
        profile.verify(&path, configure).await?;
        profile.configure(&mut command);
    }
    // Use the operator's terminal. Do not inject input, change permissions, or hide trust prompts.
    let child = command
        .spawn()
        .with_context(|| format!("Could not start {}", adapter.id()))?;
    let private_database = profile.map(|profile| {
        let (path, database) = profile.retain();
        report(format_args!("OAB: this OpenCode profile has independent sign-in and history. Its private data is retained at {path:?}."));
        database
    });
    monitor_launch(
        child,
        adapter,
        client,
        base,
        scope,
        before,
        plan.expected_session,
        None,
        private_database,
        lock,
    )
    .await
}

pub(crate) fn local_http_client() -> Result<reqwest::Client> {
    oab_connectors::local_http_client()
}

#[allow(clippy::too_many_arguments)]
async fn monitor_launch(
    mut child: Child,
    adapter: Adapter,
    client: reqwest::Client,
    base: String,
    scope: String,
    before: ExistingIds,
    expected_session: Option<String>,
    registered_process_owner: Option<ProcessOwner>,
    private_database: Option<PathBuf>,
    lock: File,
) -> Result<()> {
    // Codex registers through its owned app-server, not through the remote TUI.
    let owner = registered_process_owner.or_else(|| ProcessOwner::capture(child.id()));
    let deadline = Instant::now() + VERIFY_WINDOW;
    report(format_args!(
        "OAB: {} started; waiting for its exact MCP registration.",
        adapter.id()
    ));

    let mut confirmed = false;
    while Instant::now() < deadline && terminal_attached() {
        match child.try_wait() {
            Ok(Some(status)) => bail!(
                "{} exited before OAB verified a fresh live MCP registration ({status})",
                adapter.id()
            ),
            Ok(None) => {}
            // Stop verification without treating an uncertain child state as success.
            Err(_) => break,
        }
        let Some(owner) = owner.as_ref() else { break };
        if let Ok(Ok(rows)) =
            tokio::time::timeout_at(deadline, registrations(&client, &base, &scope, true)).await
        {
            let mut in_launch_tree = lazy_process_tree(ProcessSnapshot::capture, owner.pid);
            if let Some((agent, session)) = verified_registration(
                &rows,
                adapter,
                &scope,
                &before,
                expected_session.as_deref(),
                |pid| {
                    owner.is_current(owner.pid)
                        && in_launch_tree(pid)
                        && ProcessOwner::capture(pid).is_some()
                        && (pid == owner.pid || owner.is_current(owner.pid))
                },
            ) {
                if private_database
                    .as_deref()
                    .is_some_and(|p| !opencode::database_opened(p))
                {
                    sleep_until((Instant::now() + POLL_INTERVAL).min(deadline)).await;
                    continue;
                }
                if !matches!(child.try_wait(), Ok(None)) {
                    break;
                }
                // Do not display control characters from a registered name or ID.
                report(format_args!(
                    "OAB: live MCP registration verified: agentId={agent:?} sessionId={session:?}"
                ));
                confirmed = true;
                break;
            }
        }
        sleep_until((Instant::now() + POLL_INTERVAL).min(deadline)).await;
    }
    // Serialize registration checks, not the subsequent interactive session.
    drop(lock);
    if !confirmed {
        report(format_args!(
            "OAB: pending; a fresh live MCP registration was not verified for identity {scope:?}. Complete any native prompts and check oab list --json for that identity before dispatching work. If missing or unbound, check the installed connector targets this Hub and identity; retained setup flags may override launch defaults."
        ));
        if matches!(adapter, Adapter::Opencode) {
            report(format_args!(
                "OAB: an actual first interaction in the isolated OpenCode session may be necessary before it registers."
            ));
        }
    }
    // A pending child retains its terminal; never retry, adopt a later row, or kill it.
    let status = child.wait()?;
    ensure!(status.success(), "{} exited with {status}", adapter.id());
    ensure!(confirmed, "Exited without a verified live MCP registration");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[cfg(windows)]
    #[test]
    fn codex_resolver_accepts_exe_and_cmd_in_the_selected_directory() {
        let dir = tempfile::tempdir().unwrap();
        let dirs = [dir.path().to_owned()];
        let cmd = dir.path().join("codex.cmd");
        let exe = dir.path().join("codex.exe");
        std::fs::write(&cmd, b"").unwrap();
        assert_eq!(find_executable("codex", &dirs).unwrap(), cmd);
        std::fs::write(&exe, b"").unwrap();
        assert_eq!(find_executable("codex", &dirs).unwrap(), exe);
    }

    fn entry(agent: &str, sid: &str, pid: u32) -> RegistryEntry {
        serde_json::from_value(json!({
            "agentId": agent, "name": "test entry", "identity": "lab",
            "sessionStatus": "bound", "entryType": "client", "pid": pid,
            "session": {"client": "omp", "id": sid},
            "lastHeartbeat": 100, "wsConnected": true, "healthy": true
        }))
        .unwrap()
    }

    #[test]
    fn fixed_plans_cannot_restore_old_sessions() {
        for adapter in [Adapter::Claude, Adapter::Omp] {
            let plan = recipe(adapter, false, "fresh".into()).unwrap();
            assert_eq!(plan.args, ["--session-id", "fresh"]);
            assert_eq!(plan.expected_session.as_deref(), Some("fresh"));
            assert!(!plan.wrapper);
        }
        let plan = recipe(Adapter::Codex, false, "unused".into()).unwrap();
        assert_eq!(plan.args, ["wrap", "codex"]);
        assert!(plan.wrapper);
        assert!(recipe(Adapter::Grok, false, "unused".into()).is_err());
        assert!(recipe(Adapter::Opencode, false, "unused".into()).is_err());
        assert_eq!(
            recipe(Adapter::Opencode, true, "unused".into())
                .unwrap()
                .args,
            ["--standalone"]
        );
        assert!(recipe(Adapter::Omp, true, "unused".into()).is_err());
    }

    #[test]
    fn only_an_exact_fresh_registration_from_the_right_process_is_confirmed() {
        let old = entry("client-old", "old", 111);
        let before = existing_ids(std::slice::from_ref(&old), Adapter::Omp);
        let fresh = entry("client-fresh", "fresh", 111);
        for prior in [
            entry("client-old", "fresh", 111),
            entry("client-fresh", "old", 111),
        ] {
            assert!(
                verified_registration(&[prior], Adapter::Omp, "lab", &before, None, |p| p == 111)
                    .is_none()
            );
        }
        let foreign = entry("client-other-window", "fresh", 666);
        let mut unbound = entry("client-unbound", "fresh", 111);
        unbound.registration.session_status = Some("unbound".into());
        let mut surrogate = entry("client-surrogate", "fresh", 111);
        surrogate.registration.url = "surrogate://hub".into();
        let mut dead = entry("client-disconnected", "fresh", 111);
        dead.ws_connected = Some(false);
        let mut sleeping = entry("client-sleeping", "fresh", 111);
        sleeping.lifecycle = Some(oab_protocol::api::SessionLifecycle {
            state: LifecycleState::DeepSleep,
            last_activity_at: 0,
            wakeable: true,
        });
        let mut merely_sleeping = entry("client-idle", "fresh", 111);
        merely_sleeping.lifecycle = sleeping.lifecycle.map(|mut state| {
            state.state = LifecycleState::Sleeping;
            state
        });
        let rows = vec![
            old,
            unbound,
            surrogate,
            dead,
            foreign,
            sleeping,
            merely_sleeping,
            fresh,
        ];
        assert_eq!(
            verified_registration(&rows, Adapter::Omp, "lab", &before, Some("fresh"), |p| p
                == 111),
            Some(("client-fresh", "fresh"))
        );
        assert!(verified_registration(
            &rows[..7],
            Adapter::Omp,
            "lab",
            &before,
            Some("fresh"),
            |p| p == 111
        )
        .is_none());
        assert!(verified_registration(
            &rows,
            Adapter::Omp,
            "another-identity",
            &before,
            Some("fresh"),
            |p| p == 111
        )
        .is_none());
        assert!(verified_registration(
            &rows,
            Adapter::Claude,
            "lab",
            &before,
            Some("fresh"),
            |p| p == 111
        )
        .is_none());
        assert!(
            verified_registration(&rows, Adapter::Omp, "lab", &before, None, |_| true).is_none()
        );
    }

    #[test]
    fn registration_poll_captures_process_tree_only_once_when_needed() {
        use std::cell::Cell;
        let calls = Cell::new(0);
        let mut in_tree = lazy_process_tree(
            || {
                calls.set(calls.get() + 1);
                ProcessSnapshot::from_nodes(Vec::new())
            },
            111,
        );
        let prior = entry("client-sticky", "old", 666);
        let before = existing_ids(std::slice::from_ref(&prior), Adapter::Omp);
        let reset = entry("client-sticky", "new", 666);
        let mut sleeping = entry("client-sleeping", "new", 666);
        sleeping.lifecycle = Some(oab_protocol::api::SessionLifecycle {
            state: LifecycleState::Sleeping,
            last_activity_at: 0,
            wakeable: true,
        });
        for rows in [&[][..], &[reset, sleeping][..]] {
            assert!(verified_registration(
                rows,
                Adapter::Omp,
                "lab",
                &before,
                Some("new"),
                &mut in_tree
            )
            .is_none());
        }
        assert_eq!(calls.get(), 0);
        let direct = [entry("client-direct", "new", 111)];
        assert_eq!(
            verified_registration(
                &direct,
                Adapter::Omp,
                "lab",
                &before,
                Some("new"),
                &mut in_tree
            ),
            Some(("client-direct", "new"))
        );
        assert_eq!(calls.get(), 0);
        let pending = [entry("client-1", "new", 666), entry("client-2", "new", 777)];
        assert!(verified_registration(
            &pending,
            Adapter::Omp,
            "lab",
            &before,
            Some("new"),
            &mut in_tree
        )
        .is_none());
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn launch_lock_coalesces_same_adapter_and_is_released() {
        let dir = tempfile::tempdir().unwrap();
        let first = lock_launch(dir.path(), Adapter::Omp).unwrap();
        assert!(lock_launch(dir.path(), Adapter::Omp).is_err());
        assert!(lock_launch(dir.path(), Adapter::Claude).is_ok());
        drop(first);
        assert!(lock_launch(dir.path(), Adapter::Omp).is_ok());
    }

    #[test]
    fn launch_rejects_remote_and_redirect_style_endpoints() {
        for url in [
            "https://localhost/",
            "http://localhost.attacker.invalid/",
            "http://127.0.0.1/foo",
            "http://user@127.0.0.1/",
            "http://127.0.0.1/?remote=yes",
            "http://10.1.2.3/",
        ] {
            assert!(loopback_base(url).is_err(), "{url}");
        }
        assert_eq!(
            loopback_base("http://127.0.0.1:4999/").unwrap(),
            "http://127.0.0.1:4999"
        );
        assert!(loopback_base("http://[::1]:4999/").is_ok());
    }
}
