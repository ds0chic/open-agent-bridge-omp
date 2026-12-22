//! One short-lived coordinator per profile. The child binds and migrates
//! before advertising passive readiness. No writable service until the exact
//! launch is confirmed; no pending journal or resident supervisor.
use anyhow::{bail, ensure, Context, Result};
use oab_store::{schema_version, SCHEMA_VERSION};
use oab_sys::{
    hub::{self, Runtime, Settings, DEFAULT_PROFILE, PROTOCOL},
    hub_owner::{beside_db, writer_lease},
    proc_tree::ProcessOwner,
};
use serde_json::Value;
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, Command},
    time::{sleep, timeout, Instant},
};
use uuid::Uuid;

const START: Duration = Duration::from_secs(20);
// Windows loopback TCP connect takes ~2s to return WSAECONNREFUSED on a closed port.
const PROBE: Duration = Duration::from_secs(3);
const LOG: &str = "hub.log";

pub(super) fn backend_url(explicit: Option<String>) -> Result<String> {
    let configured = explicit.or_else(|| {
        (hub::profile_name() == DEFAULT_PROFILE)
            .then(oab_protocol::configured_backend_url)
            .flatten()
    });
    let port = std::env::var("OAB_PORT")
        .ok()
        .filter(|p| !p.is_empty())
        .map(|s| s.parse())
        .transpose()?;
    hub::resolve_backend(configured, port)
}

pub(super) enum Action {
    Up {
        package: Option<(PathBuf, String)>,
        no_migrate: bool,
    },
    Upgrade(PathBuf, String),
    Down,
}

struct Target {
    port: u16,
    base: String,
    db: PathBuf,
    db_id: String,
    client: reqwest::Client,
}

struct Package {
    path: PathBuf,
    sha256: String,
    version: String,
    settings: Settings,
}

async fn lock_switch() -> Result<File> {
    let deadline = Instant::now() + START;
    loop {
        match hub::switch_lease() {
            Ok(lock) => return Ok(lock),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                sleep(Duration::from_millis(80)).await
            }
            Err(e) => return Err(e).context("another Hub lifecycle operation is underway"),
        }
    }
}

fn owner_current(r: &Runtime) -> bool {
    r.owner().is_current(r.pid)
}

fn verify_health(body: &Value, r: &Runtime) -> Result<()> {
    ensure!(
        body["status"] == "ok"
            && body["product"] == "open-agent-bridge"
            && body["protocolMajor"] == 2
            && body["version"] == r.version
            && body["httpMcpEndpoint"] == format!("{}/mcp", hub::base_url(r.port))
            && body["hub"] == r.health(),
        "health does not identify the selected ready Hub generation"
    );
    Ok(())
}

// The Store keeps the first valid image and creates fresh timestamped siblings
// on later drains. Do not rediscover the "latest" backup by sorting filenames.
struct PriorBackups {
    numbered: std::collections::HashSet<std::ffi::OsString>,
    canonical: Option<String>,
}

impl PriorBackups {
    fn read(r: &Runtime) -> Result<Self> {
        let canonical = beside_db(&r.database, &format!(".v{}.bak", r.schema))?;
        let prefix = backup_prefix(r)?;
        let mut numbered = std::collections::HashSet::new();
        for entry in fs::read_dir(r.database.parent().context("missing DB directory")?)? {
            let name = entry?.file_name();
            if name.to_str().is_some_and(|n| numbered_backup(n, &prefix)) {
                numbered.insert(name);
            }
        }
        let canonical = match fs::symlink_metadata(&canonical) {
            Ok(m) if m.is_file() => {
                Some(hub::hash_file(&canonical).context("snapshot prior backup")?)
            }
            Ok(_) => bail!("canonical backup is not a regular file"),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            numbered,
            canonical,
        })
    }
}

fn backup_prefix(r: &Runtime) -> Result<String> {
    let name = r
        .database
        .file_name()
        .and_then(|n| n.to_str())
        .context("invalid DB filename")?;
    Ok(format!("{name}.v{}.", r.schema))
}

fn numbered_backup(name: &str, prefix: &str) -> bool {
    let Some(stamp) = name
        .strip_prefix(prefix)
        .and_then(|s| s.strip_suffix(".bak"))
    else {
        return false;
    };
    let (stamp, count) = stamp
        .split_once('.')
        .map_or((stamp, None), |(s, c)| (s, Some(c)));
    stamp
        .parse::<i64>()
        .is_ok_and(|v| v > 0 && v.to_string() == stamp)
        && count.is_none_or(|s| s.parse::<u32>().is_ok_and(|v| v > 0 && v.to_string() == s))
}

fn verify_drain(body: &Value, r: &Runtime, before: &PriorBackups) -> Result<PathBuf> {
    ensure!(
        body["drained"] == true && body["hub"] == r.health(),
        "drain and backup not confirmed for the original generation"
    );
    let path = Path::new(body["backup"].as_str().context("missing drain backup")?);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("invalid drain backup")?;
    let prefix = backup_prefix(r)?;
    let canonical = name == format!("{prefix}bak");
    ensure!(
        r.database.with_file_name(name).as_os_str() == path.as_os_str()
            && (canonical
                || (numbered_backup(name, &prefix)
                    && !before.numbered.contains(std::ffi::OsStr::new(name)))),
        "unexpected or pre-existing drain backup"
    );
    let meta = fs::symlink_metadata(path)?;
    ensure!(meta.is_file(), "drain backup is not a regular file");
    if let Some(old) = before.canonical.as_ref().filter(|_| canonical) {
        // Legacy hubs may replace an invalid canonical image. No old file
        // handle survives the POST: Windows must be free to rename over it.
        ensure!(
            *old != hub::hash_file(path).context("verify fresh backup")?,
            "canonical drain backup was not replaced"
        );
    }
    Ok(path.to_owned())
}

fn own_server() -> Result<PathBuf> {
    Ok(std::env::current_exe()?.with_file_name(format!("oab-server{}", std::env::consts::EXE_SUFFIX)))
}

fn rollback_compatible(previous: u32, current: u32) -> bool {
    previous == SCHEMA_VERSION && current == previous
}

/// The retained stdin is the unspent one-shot authorization. Once taken,
/// even a failed write is ambiguous. Never kill a possibly activated Hub.
async fn finish_failed_start(
    child: &mut Child,
    existing_no_migrate: bool,
    grace: Duration,
) -> Result<&'static str> {
    let never_authorized = child.stdin.take().is_some();
    if let Ok(status) = timeout(grace, child.wait()).await {
        status.context("wait for failed Hub child")?;
        return Ok("child exit confirmed");
    }
    if !never_authorized {
        return Ok("activation may have reached the child; exit unconfirmed, no forced stop");
    }
    if !existing_no_migrate {
        return Ok(
            "The Hub was not stopped, because it may still be creating or migrating the database. A large one takes minutes. Wait, then run the same command again",
        );
    }
    // Kill and reap only the Child returned by this spawn, never a listener
    // or PID inferred from health. A successful start never takes this path.
    timeout(Duration::from_secs(2), child.kill())
        .await
        .context("timed out reaping the provisional Hub child")?
        .context("stop and reap the provisional Hub child")?;
    Ok("unactivated child stopped; exit confirmed")
}

impl Target {
    fn new(port: u16, db: PathBuf) -> Result<Self> {
        let base = hub::base_url(port);
        let db_id = hub::path_id(&db)?;
        Ok(Self {
            port,
            db,
            db_id,
            client: crate::http_client(&base)?,
            base,
        })
    }

    /// The command that starts the Hub of this CLI's own release.
    fn up_command(&self, server: &Path) -> String {
        let sha256 = hub::hash_file(server).unwrap_or_else(|_| "<its SHA-256>".into());
        hub::up_command(server, &sha256, self.port, &self.db)
    }

    /// The schema of `what` differs from the one that this CLI's release uses.
    fn schema_mismatch(&self, what: &str, schema: &Value) -> String {
        let differs = format!("{what} uses database schema {schema}, this oab uses {SCHEMA_VERSION}.");
        if schema.as_u64().is_some_and(|v| v > SCHEMA_VERSION.into()) {
            return format!("{differs} Use the `oab` of that newer release");
        }
        let Ok(server) = own_server() else { return differs };
        format!(
            "{differs} A running Hub cannot be switched across schemas. Stop it, then start this release once, \
             which backs up the database and migrates it:\n{}\n{}",
            hub::oab_command(&server, &["down", "--port", &self.port.to_string()]),
            self.up_command(&server)
        )
    }

    async fn health(&self) -> Result<Option<Value>> {
        let response = match self
            .client
            .get(format!("{}/health", self.base))
            .timeout(PROBE)
            .send()
            .await
        {
            Ok(response) => response,
            Err(e) if e.is_connect() && !e.is_timeout() => return Ok(None),
            // The port is reserved before the database is opened.
            Err(e) if e.is_timeout() => {
                return Err(e).with_context(|| {
                    format!("no answer from {}. A Hub may be migrating its database there: wait, then run the same command again. Otherwise another program uses this port", self.base)
                })
            }
            Err(e) => return Err(e).context("could not verify local Hub endpoint"),
        };
        let status = response.status();
        let body: Value = response.json().await.context("expected Hub health JSON")?;
        ensure!(
            body["product"] == "open-agent-bridge" && body["protocolMajor"] == 2,
            "{} does not serve Open Agent Bridge",
            self.base
        );
        ensure!(body["hub"]["protocol"]==PROTOCOL,
            "first V2/V3 to V4 enrollment requires an offline maintenance window; stop the old Hub before running oab up");
        ensure!(
            (status.is_success() && body["status"] == "ok")
                || (status.as_u16() == 503
                    && matches!(body["status"].as_str(), Some("starting" | "draining"))),
            "unexpected Hub readiness: {status}"
        );
        Ok(Some(body))
    }

    fn verify(&self, body: &Value, r: &Runtime) -> Result<()> {
        ensure!(
            r.port == self.port
                && r.database == self.db
                && r.profile == hub::profile_name()
                && owner_current(r),
            "runtime owner, profile, database or endpoint does not match the selected Hub"
        );
        verify_health(body, r)
    }

    fn command(&self, binary: &Path, digest: &str, settings: Option<&Settings>) -> Result<Command> {
        let mut command = Command::new(binary);
        command
            .args([
                "--headless",
                "--host",
                "127.0.0.1",
                &format!("--profile={}", hub::profile_name()),
                "--port",
                &self.port.to_string(),
                "--expected-sha256",
                digest,
                "--db",
            ])
            .arg(&self.db);
        if let Some(settings) = settings {
            command
                .arg("--settings-json")
                .arg(serde_json::to_string(settings)?);
        }
        #[cfg(windows)]
        command.creation_flags(0x0800_0000);
        Ok(command)
    }

    async fn preflight(
        &self,
        path: &Path,
        expected: Option<&str>,
        settings: Option<&Settings>,
    ) -> Result<Package> {
        let path = fs::canonicalize(path).with_context(|| {
            format!(
                "locate Hub binary {}; supply --binary and --sha256 if it moved",
                path.display()
            )
        })?;
        let sha256 = hub::hash_file(&path)?;
        if let Some(exp) = expected {
            ensure!(
                exp.eq_ignore_ascii_case(&sha256),
                "Hub SHA-256 mismatch for {}: expected {exp}, got {sha256}.\nIf you intentionally replaced the Hub binary, run this, or the same with `upgrade-hub` instead of `up` while a Hub runs:\n{}",
                path.display(),
                hub::up_command(&path, &sha256, self.port, &self.db),
            );
        }
        let run = |arg: &str| -> Result<Command> {
            let mut cmd = self.command(&path, &sha256, settings)?;
            cmd.arg(arg)
                .arg("--no-migrate")
                .stdin(Stdio::null())
                .kill_on_drop(true);
            Ok(cmd)
        };
        let version = timeout(Duration::from_secs(5), run("--version")?.output()).await??;
        ensure!(version.status.success(), "Hub version check failed");
        let info = timeout(Duration::from_secs(5), run("--check-config")?.output()).await??;
        ensure!(
            info.status.success(),
            "Hub configuration rejected: {}",
            String::from_utf8_lossy(&info.stderr)
        );
        let body: Value = serde_json::from_slice(&info.stdout)?;
        let v = body["version"]
            .as_str()
            .context("candidate version missing")?;
        let effective: Settings = serde_json::from_value(body["settings"].clone())?;
        ensure!(
            body["schema"] == SCHEMA_VERSION,
            self.schema_mismatch(&path.display().to_string(), &body["schema"])
        );
        ensure!(
            String::from_utf8(version.stdout)?.trim() == format!("oab-server {v}")
                && body["product"] == "open-agent-bridge"
                && body["protocol"] == PROTOCOL
                && body["sha256"] == sha256
                && body["profile"] == hub::profile_name()
                && body["port"] == self.port
                && body["databaseId"] == self.db_id
                && settings.is_none_or(|s| s == &effective),
            "Hub package or configuration mismatch; existing Hub left running"
        );
        Ok(Package {
            path,
            sha256,
            version: v.to_owned(),
            settings: effective,
        })
    }

    fn spawn(&self, pkg: &Package, id: &str, no_migrate: bool) -> Result<Child> {
        let actual_sha256 = hub::hash_file(&pkg.path)?;
        ensure!(
            actual_sha256.eq_ignore_ascii_case(&pkg.sha256),
            "Hub binary digest changed before spawn for {}: expected {}, got {actual_sha256}",
            pkg.path.display(),
            pkg.sha256
        );
        let log = hub::open_log(LOG)?;
        let mut cmd = self.command(&pkg.path, &pkg.sha256, Some(&pkg.settings))?;
        if no_migrate {
            cmd.arg("--no-migrate");
        }
        cmd.arg("--launch-id")
            .arg(id)
            .stdin(Stdio::piped())
            .stdout(log.try_clone()?)
            .stderr(log);
        #[cfg(windows)]
        {
            // Attempt job breakaway where supported; fall back to an ordinary
            // windowless child if the host does not permit it.
            match cmd.creation_flags(0x0900_0000).spawn() {
                Ok(child) => return Ok(child),
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                    cmd.creation_flags(0x0800_0000);
                }
                Err(e) => return Err(e.into()),
            }
        }
        #[cfg(unix)]
        cmd.process_group(0);
        Ok(cmd.spawn()?)
    }

    async fn wait_health(&self, child: &mut Child, expected: &str) -> Result<Value> {
        let deadline = Instant::now() + START;
        loop {
            if let Some(exit) = child.try_wait()? {
                bail!("Hub exited during startup: {exit}");
            }
            match self.health().await {
                Ok(Some(body)) if body["status"] == expected => return Ok(body),
                Ok(Some(body)) if expected == "ok" && body["status"] == "starting" => {}
                Ok(Some(_)) => bail!("Hub reached an unexpected readiness state"),
                Ok(None) => {}
                Err(e)
                    if e.downcast_ref::<reqwest::Error>()
                        .is_some_and(|e| e.is_timeout() || e.is_request()) => {}
                Err(e) => return Err(e),
            }
            ensure!(
                Instant::now() < deadline,
                "timeout waiting for Hub {expected}"
            );
            sleep(Duration::from_millis(65)).await;
        }
    }

    async fn start(&self, pkg: &Package, no_migrate: bool) -> Result<()> {
        let id = Uuid::new_v4().to_string();
        // Only the existing-database, no-migration path is eligible for a
        // forced pre-activation stop. Capture this before the child can create it.
        let existing_no_migrate = no_migrate && self.db.is_file();
        let mut child = self.spawn(pkg, &id, no_migrate).with_context(|| {
            format!(
                "launch {} failed; {} (last 30 lines):\n{}",
                pkg.path.display(),
                hub::log_path(LOG).display(),
                hub::tail_log(LOG)
            )
        })?;
        let result = async {
            let pid = child.id().context("Hub child exited before startup")?;
            let prepared = self.wait_health(&mut child, "starting").await?;
            let owner =
                ProcessOwner::capture(pid).context("could not confirm Hub child creation time")?;
            let seen = &prepared["hub"];
            ensure!(
                seen["instanceId"] == id
                    && seen["pid"] == pid
                    && seen["procStart"] == owner.proc_start
                    && seen["pidDomain"] == owner.pid_domain
                    && seen["profile"] == hub::profile_name()
                    && seen["databaseId"] == self.db_id
                    && seen["port"] == self.port
                    && seen["sha256"] == pkg.sha256
                    && seen["schema"] == SCHEMA_VERSION
                    && prepared["version"] == pkg.version,
                "provisional listener does not belong to this child, package or profile"
            );
            let mut pipe = child.stdin.take().context("missing activation pipe")?;
            pipe.write_all(format!("activate {id}\n").as_bytes())
                .await?;
            drop(pipe);
            let ready = self.wait_health(&mut child, "ok").await?;
            let runtime = hub::read_runtime()?.context("missing Hub runtime after launch")?;
            self.verify(&ready, &runtime)?;
            ensure!(
                ready["hub"] == *seen
                    && runtime.binary == pkg.path
                    && runtime.settings == pkg.settings
                    && child.try_wait()?.is_none(),
                "ready Hub changed since provisional check"
            );
            Ok(())
        }
        .await;
        if let Err(error) = result {
            let cleanup =
                finish_failed_start(&mut child, existing_no_migrate, Duration::from_secs(2))
                    .await
                    .unwrap_or_else(|e| {
                        tracing::warn!("failed Hub child cleanup: {e:#}");
                        "child cleanup failed; exit unconfirmed"
                    });
            bail!(
                "{error:#}\n{cleanup}\n{} (last 30 lines):\n{}",
                hub::log_path(LOG).display(),
                hub::tail_log(LOG)
            );
        }
        Ok(())
    }

    async fn stop(&self, r: &Runtime, operation: &str) -> Result<PathBuf> {
        let before = PriorBackups::read(r)?;
        // Package checks can take seconds. Re-verify the original process and
        // its endpoint immediately before sending a control credential.
        let current = self
            .health()
            .await?
            .context("original Hub disappeared before drain")?;
        self.verify(&current, r)?;
        let response = self
            .client
            .post(format!("{}/admin/{operation}", self.base))
            .bearer_auth(&r.admin_token)
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .context("drain response not confirmed; no replacement launched")?;
        ensure!(
            response.status().is_success(),
            "Hub refused {operation} ({}); no replacement launched",
            response.status()
        );
        let body: Value = response.json().await?;
        let backup = verify_drain(&body, r, &before)?;
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if !owner_current(r) && hub::profile_lease().is_ok() && writer_lease(&self.db).is_ok() {
                ensure!(
                    schema_version(&backup).with_context(|| format!(
                        "cannot verify drained backup {}",
                        backup.display()
                    ))? == r.schema,
                    "unexpected schema in drained backup; no replacement launched"
                );
                return Ok(backup);
            }
            ensure!(
                Instant::now() < deadline,
                "old Hub exit and lease release not confirmed; no replacement launched"
            );
            sleep(Duration::from_millis(75)).await;
        }
    }

    async fn switch(&self, old: &Runtime, path: &Path, hash: &str) -> Result<()> {
        let candidate = self
            .preflight(path, Some(hash), Some(&old.settings))
            .await?;
        let previous = self
            .preflight(&old.binary, Some(&old.sha256), Some(&old.settings))
            .await?;
        ensure!(
            old.sha256 != candidate.sha256,
            "this Hub package is already active"
        );
        let backup = self.stop(old, "drain").await?;
        let Err(error) = self.start(&candidate, true).await else {
            return Ok(());
        };
        // A lost ready response must not provoke a second launch. An actual
        // schema change must never start the previous executable.
        {
            let _owner = hub::profile_lease()
                .with_context(|| format!("{error:#}\nprofile still active; no rollback"))?;
            let _db = writer_lease(&self.db)
                .with_context(|| format!("{error:#}\ndatabase owner still active; no rollback"))?;
            let version = schema_version(&self.db)
                .with_context(|| format!("{error:#}\ncheck schema offline; no rollback"))?;
            ensure!(
                rollback_compatible(old.schema, version),
                "{error:#}\nschema changed; restore {} offline before using the old package",
                backup.display()
            );
        }
        self.start(&previous, true)
            .await
            .with_context(|| format!("{error:#}\nold Hub restart also failed"))?;
        bail!("{error:#}\nprevious compatible Hub restarted and verified")
    }
}

pub(super) async fn run(
    configured: Option<String>,
    port: Option<u16>,
    db: Option<PathBuf>,
    action: Action,
) -> Result<String> {
    let _switch = lock_switch().await?;
    let prior = hub::read_runtime()?;
    let configured = configured.or_else(|| {
        (hub::profile_name() == DEFAULT_PROFILE)
            .then(oab_protocol::configured_backend_url)
            .flatten()
    });
    let port = hub::requested_port(configured.as_deref(), port, prior.as_ref())?;
    if let Some(old) = &prior {
        ensure!(
            old.port == port
                || (!owner_current(old)
                    && matches!(
                        action,
                        Action::Up {
                            no_migrate: false,
                            ..
                        }
                    )),
            "selected profile belongs to port {}, not {port}",
            old.port
        );
    }
    let db = hub::database(hub::configured_db(db).as_deref(), prior.as_ref())?;
    let _db_switch = hub::database_switch_lease(&db)
        .context("another Hub lifecycle operation holds this database")?;
    let target = Target::new(port, db)?;
    let observed = target.health().await?;
    match (observed, action) {
        (Some(body), action) => {
            let current = prior
                .as_ref()
                .context("endpoint has no local runtime binding for the selected profile")?;
            target.verify(&body, current)?;
            ensure!(
                current.schema == SCHEMA_VERSION || matches!(action, Action::Down),
                target.schema_mismatch("the running Hub", &current.schema.into())
            );
            match action {
                Action::Up { package: None, .. } => {}
                Action::Up {
                    package: Some((path, hash)),
                    ..
                } => ensure!(
                    current.binary == fs::canonicalize(&path)?
                        && current.sha256.eq_ignore_ascii_case(&hash),
                    "different Hub package already running; use upgrade-hub"
                ),
                Action::Down => {
                    target.stop(current, "shutdown").await?;
                }
                Action::Upgrade(path, hash) => target.switch(current, &path, &hash).await?,
            }
        }
        (None, Action::Down) => ensure!(
            prior.as_ref().is_none_or(|r| !owner_current(r))
                && hub::profile_lease().is_ok()
                && writer_lease(&target.db).is_ok(),
            "Hub is unreachable but its owner has not exited"
        ),
        (None, Action::Upgrade(..)) => {
            bail!("no running V4 Hub; perform the first offline migration with oab up")
        }
        (
            None,
            Action::Up {
                package: explicit,
                no_migrate,
            },
        ) => {
            let prior = prior.as_ref();
            ensure!(
                prior.is_none_or(|r| !owner_current(r)) && hub::profile_lease().is_ok(),
                "Hub owner is still running; not starting a second instance"
            );
            let (path, digest) = match explicit {
                Some((path, hash)) => (path, Some(hash)),
                None => match prior {
                    Some(r) => (r.binary.clone(), Some(r.sha256.clone())),
                    None => (own_server()?, None),
                },
            };
            let before = if target.db.is_file() {
                Some(schema_version(&target.db)?)
            } else {
                None
            };
            if let Some(v) = before.filter(|v| no_migrate && *v < SCHEMA_VERSION) {
                bail!(
                    "automatic startup cannot migrate this database from schema {v} to {SCHEMA_VERSION}. \
                     A person has to run this once; it backs the database up first:\n{}",
                    target.up_command(&own_server()?)
                );
            }
            let pkg = target
                .preflight(&path, digest.as_deref(), prior.map(|r| &r.settings))
                .await?;
            if let Err(error) = target.start(&pkg, no_migrate).await {
                if let Some(v) = before.filter(|v| *v != SCHEMA_VERSION) {
                    let backup = beside_db(&target.db, &format!(".v{v}.bak"))?;
                    if schema_version(&target.db).is_ok_and(|after| after != v)
                        && (v != 0 || backup.is_file())
                    {
                        bail!("{error:#}\nschema migration committed; never start an older Hub against this DB. Restore {} offline first.",
                            backup.display());
                    }
                }
                return Err(error);
            }
        }
    }
    Ok(target.base)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn health_must_match_the_full_bound_instance() {
        let dir = tempfile::tempdir().unwrap();
        let r = Runtime {
            profile: "test".into(),
            port: 5432,
            protocol: PROTOCOL,
            schema: SCHEMA_VERSION,
            pid: 42,
            proc_start: "123".into(),
            pid_domain: "linux:example".into(),
            instance_id: Uuid::new_v4().to_string(),
            started_at: 7,
            admin_token: Uuid::new_v4().to_string(),
            sha256: "a".repeat(64),
            binary: "binary".into(),
            version: "fixture".into(),
            database: dir.path().join("db"),
            database_id: "d".repeat(64),
            settings: Settings::default(),
        };
        let body = json!({"status":"ok","product":"open-agent-bridge","protocolMajor":2,"version":"fixture",
            "httpMcpEndpoint":"http://127.0.0.1:5432/mcp","hub":r.health()});
        assert!(verify_health(&body, &r).is_ok());
        assert!(!body.to_string().contains(&r.admin_token));
        let expected_bak = dir.path().join(format!("db.v{SCHEMA_VERSION}.bak"));
        let before = PriorBackups::read(&r).unwrap();
        fs::write(&expected_bak, b"canonical").unwrap();
        let mut receipt = json!({"drained":true, "hub": r.health(), "backup":expected_bak});
        assert_eq!(
            verify_drain(&receipt, &r, &before).unwrap(),
            PathBuf::from(&expected_bak)
        );
        let stale = dir.path().join(format!("db.v{SCHEMA_VERSION}.100.bak"));
        fs::write(&stale, b"prior").unwrap();
        let next = PriorBackups::read(&r).unwrap();
        assert!(verify_drain(&receipt, &r, &next).is_err());
        receipt["backup"] = json!(stale);
        assert!(verify_drain(&receipt, &r, &next).is_err());
        // Same length, different inode and bytes, as when Store repairs an invalid canonical.
        let replacement = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
        fs::write(replacement.path(), b"replaced!").unwrap();
        replacement.persist(&expected_bak).unwrap();
        receipt["backup"] = json!(expected_bak);
        assert_eq!(verify_drain(&receipt, &r, &next).unwrap(), expected_bak);
        for suffix in ["101.bak", "101.1.bak"] {
            let image = dir.path().join(format!("db.v{SCHEMA_VERSION}.{suffix}"));
            fs::write(&image, b"current").unwrap();
            receipt["backup"] = json!(image);
            assert_eq!(verify_drain(&receipt, &r, &next).unwrap(), image);
        }
        for bad in ["0.bak", "101.0.bak", "001.bak", "101.2.1.bak", "abc.bak"] {
            let image = dir.path().join(format!("db.v{SCHEMA_VERSION}.{bad}"));
            fs::write(&image, b"wrong").unwrap();
            receipt["backup"] = json!(image);
            assert!(verify_drain(&receipt, &r, &next).is_err());
        }
        receipt["backup"] = json!(format!("another.v{SCHEMA_VERSION}.bak"));
        assert!(verify_drain(&receipt, &r, &before).is_err());
        receipt["backup"] = json!(expected_bak);
        receipt["drained"] = json!(false);
        assert!(verify_drain(&receipt, &r, &before).is_err());
        receipt["drained"] = json!(true);
        receipt["hub"]["instanceId"] = json!("stale");
        assert!(verify_drain(&receipt, &r, &before).is_err());
        for key in [
            "pid",
            "procStart",
            "instanceId",
            "sha256",
            "profile",
            "databaseId",
            "port",
            "schema",
        ] {
            let mut bad = body.clone();
            bad["hub"][key] = Value::Null;
            assert!(verify_health(&bad, &r).is_err(), "{key}");
        }
        let mut bad = body;
        bad["status"] = json!("starting");
        assert!(verify_health(&bad, &r).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn failed_start_reaps_only_unapproved_existing_db_child() {
        for (existing_no_migrate, activation_attempted, must_reap) in [
            (true, false, true),
            (true, true, false),
            (false, false, false),
        ] {
            let mut child = Command::new("sleep")
                .arg("30")
                .stdin(Stdio::piped())
                .kill_on_drop(true) // test fixture only
                .spawn()
                .unwrap();
            if activation_attempted {
                drop(child.stdin.take());
            }
            finish_failed_start(&mut child, existing_no_migrate, Duration::from_millis(10))
                .await
                .unwrap();
            assert_eq!(child.try_wait().unwrap().is_some(), must_reap);
            if !must_reap {
                child.kill().await.unwrap();
            }
        }
    }

    #[test]
    fn never_roll_back_across_a_committed_schema_change() {
        assert!(rollback_compatible(SCHEMA_VERSION, SCHEMA_VERSION));
        assert!(!rollback_compatible(4, SCHEMA_VERSION));
        assert!(!rollback_compatible(3, SCHEMA_VERSION));
        assert!(!rollback_compatible(2, SCHEMA_VERSION));
        assert!(!rollback_compatible(SCHEMA_VERSION, SCHEMA_VERSION + 1));
        assert!(!rollback_compatible(4, 4));
    }

    #[tokio::test]
    async fn up_refuses_swapped_binary_without_explicit_sha256() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("oab-server.exe");
        std::fs::write(&bin, b"original-binary").unwrap();
        let expected_sha = hub::hash_file(&bin).unwrap();

        // Swap binary on disk without updating runtime.json or passing --sha256.
        std::fs::write(&bin, b"tampered-binary").unwrap();
        let actual_sha = hub::hash_file(&bin).unwrap();

        let target = Target::new(5499, dir.path().join("registry-v2.sqlite")).unwrap();
        let err = target
            .preflight(&bin, Some(&expected_sha), None)
            .await
            .err()
            .expect("swapped binary must be refused");
        let msg = format!("{err:#}");
        assert!(
            msg.contains(&expected_sha),
            "missing expected sha in: {msg}"
        );
        assert!(msg.contains(&actual_sha), "missing actual sha in: {msg}");
        assert!(msg.contains("--sha256"), "missing --sha256 hint in: {msg}");
        assert!(
            msg.contains("upgrade-hub"),
            "missing upgrade-hub hint in: {msg}"
        );

        // Also verify spawn re-verifies the binary digest before launching.
        let pkg = Package {
            path: bin.clone(),
            sha256: expected_sha.clone(),
            version: "2.2.1".into(),
            settings: Settings::default(),
        };
        let spawn_err = target
            .spawn(&pkg, "launch-id", false)
            .err()
            .expect("spawn must re-verify digest");
        let spawn_msg = format!("{spawn_err:#}");
        assert!(
            spawn_msg.contains(&expected_sha),
            "missing expected sha in: {spawn_msg}"
        );
        assert!(
            spawn_msg.contains(&actual_sha),
            "missing actual sha in: {spawn_msg}"
        );
    }
}
