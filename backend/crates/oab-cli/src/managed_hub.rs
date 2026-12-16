//! One-shot Windows Dev coordinator. Manages only an explicitly enrolled,
//! same-user local Hub, never a harness or an externally managed server.
use anyhow::{anyhow, ensure, Context, Result};
use oab_sys::{
    hub_owner::{canonical_db, try_lease, writer_lease},
    hub_upgrade::{
        self, Artifact, Deployment, Instance, Layout, PackageInfo, ProcessExit, Reservation, FORMAT, SCHEMA,
    },
    proc_tree::{default_db_path, ProcessOwner},
};
use serde_json::Value;
use std::{fs::File, io::{self, Read, Write}, path::{Path, PathBuf}, process::Stdio, time::Duration};
use tokio::{io::AsyncWriteExt, process::{Child, Command}, time::{sleep, timeout, Instant}};
use uuid::Uuid;

const MANAGED_PORT: u16 = 4999;
const BINARY_LIMIT: u64 = 128 * 1024 * 1024;
const START_BUDGET: Duration = Duration::from_secs(8);
const EXIT_BUDGET: Duration = Duration::from_secs(5);

struct Target {
    base: String,
    port: u16,
    db: PathBuf,
    layout: Layout,
    http: reqwest::Client,
}

fn port_for(url: &str, port: Option<u16>) -> Result<u16> {
    let address = reqwest::Url::parse(url)?;
    ensure!(address.scheme() == "http"
        && matches!(address.host_str(), Some("127.0.0.1" | "localhost"))
        && address.username().is_empty() && address.password().is_none()
        && address.path() == "/" && address.query().is_none() && address.fragment().is_none(),
        "managed Hub needs a fixed local IPv4 HTTP endpoint");
    ensure!(address.port_or_known_default() == Some(MANAGED_PORT)
        && port.is_none_or(|p| p == MANAGED_PORT),
        "managed Hub Dev supports only the existing default port 4999");
    Ok(MANAGED_PORT)
}

impl Target {
    fn new(url: &str, port: Option<u16>, db: Option<&Path>) -> Result<Self> {
        let port = port_for(url, port)?;
        let base = format!("http://127.0.0.1:{port}");
        let path = db.map(Path::to_path_buf).or_else(|| std::env::var_os("OAB_DB").map(PathBuf::from))
            .unwrap_or_else(default_db_path);
        let db = canonical_db(&path).context("qa-gate=target-db-canonical;")?;
        ensure!(db == canonical_db(&default_db_path()).context("qa-gate=target-default-db-canonical;")?,
            "qa-gate=target-db-not-default; managed Hub Dev supports only the adapter's default database; custom --db is not supported");
        let layout = Layout::for_db(&db).context("qa-gate=target-layout;")?;
        let http = crate::hub_http_builder(&base).timeout(Duration::from_millis(750)).build().context("qa-gate=target-http-client;")?;
        Ok(Self { base, port, db, layout, http })
    }

    async fn health(&self) -> Result<Option<Value>> {
        let response = match self.http.get(format!("{}/health", self.base)).send().await {
            Ok(response) => response,
            Err(e) if e.is_connect() && !e.is_timeout() => return Ok(None),
            Err(e) => {
                let code = if e.is_timeout() { "qa-gate=health-timeout;" } else { "qa-gate=health-transport;" };
                return Err(e).context(code);
            }
        };
        let body: Value = response.error_for_status().context("qa-gate=health-status;")?
            .json().await.context("qa-gate=health-json;")?;
        ensure!(body["product"] == "open-agent-bridge" && body["protocolMajor"] == 2,
            "qa-gate=health-product-or-major; endpoint is owned by an unsupported service; nothing was stopped");
        Ok(Some(body))
    }

    async fn waiting_health(&self) -> Result<Option<Value>> {
        match self.health().await {
            Err(err) if err.downcast_ref::<reqwest::Error>().is_some_and(|e| e.is_timeout()) => Ok(None),
            other => other,
        }
    }

    fn check_port(&self, deployment: &Deployment) -> Result<()> {
        ensure!(self.port == deployment.port, "this database is managed on a different port");
        Ok(())
    }

    fn check_live(&self, body: &Value, expected: &Artifact) -> Result<Instance> {
        let instance: Instance = hub_upgrade::read_optional(&self.layout.instance()).context("qa-gate=instance-read;")?
            .context("qa-gate=instance-missing; endpoint is not a managed Hub; stop it at an agreed maintenance window first")?;
        verify_health(body, &instance, expected, self.layout.db_id())?;
        ensure!(instance.owner.is_current(instance.owner.pid), "qa-gate=owner; managed Hub owner is no longer current");
        Ok(instance)
    }

    fn journal(&self, deployment: &Deployment) -> Result<()> {
        Ok(hub_upgrade::write_record(&self.layout.journal(), deployment)?)
    }
}

fn verify_health(body: &Value, instance: &Instance, expected: &Artifact, db_id: &str) -> Result<()> {
    ensure!(body["managedHub"]["protocol"] == FORMAT, "qa-gate=match-protocol;");
    ensure!(body["managedHub"]["instanceId"].as_str() == Some(instance.id.to_string().as_str()),
        "qa-gate=match-instance;");
    ensure!(body["managedHub"]["databaseId"].as_str() == Some(db_id), "qa-gate=match-db;");
    ensure!(body["version"].as_str() == Some(expected.version.as_str()), "qa-gate=match-version;");
    ensure!(&instance.artifact == expected, "qa-gate=match-artifact;");
    Ok(())
}

fn verify_binary(layout: &Layout, artifact: &Artifact) -> Result<PathBuf> {
    let binary = layout.package(&artifact.sha256)?;
    ensure!(hub_upgrade::hash_file(&binary)? == artifact.sha256,
        "managed Hub executable hash does not match the pinned package");
    Ok(binary)
}

async fn stage(layout: &Layout, path: &Path, digest: &str) -> Result<Artifact> {
    let digest = digest.to_ascii_lowercase();
    ensure!(hub_upgrade::valid_digest(&digest), "provide the verified executable SHA-256");
    let dest = layout.package(&digest)?;
    if !dest.try_exists()? {
        ensure!(std::fs::metadata(path)?.is_file(), "candidate is not a regular file");
        let mut source = File::open(path)?.take(BINARY_LIMIT + 1);
        let mut stage = tempfile::NamedTempFile::new_in(&layout.dir)?;
        let bytes = io::copy(&mut source, &mut stage)?;
        ensure!(bytes > 0 && bytes <= BINARY_LIMIT, "candidate package exceeds the executable limit");
        stage.flush()?;
        stage.as_file().sync_all()?;
        ensure!(hub_upgrade::hash_file(stage.path())? == digest, "candidate SHA-256 does not match");
        stage.persist_noclobber(&dest).map_err(|e| e.error)?;
    }
    ensure!(hub_upgrade::hash_file(&dest)? == digest, "staged Hub SHA-256 does not match");
    let result = timeout(Duration::from_secs(3), Command::new(&dest)
        .arg("--managed-package-info").stdin(Stdio::null()).stderr(Stdio::null())
        .kill_on_drop(true).output()).await.context("candidate did not describe its package")??;
    ensure!(result.status.success() && result.stdout.len() <= hub_upgrade::MAX_CONTROL,
        "candidate does not implement this managed Hub generation");
    let info: PackageInfo = serde_json::from_slice(&result.stdout)?;
    ensure!(info.product == "open-agent-bridge" && info.protocol == FORMAT
        && info.schema == SCHEMA && info.arch == std::env::consts::ARCH && !info.version.is_empty(),
        "candidate differs in product, protocol, database schema or architecture");
    Ok(Artifact { sha256: digest, version: info.version })
}

fn spawn(binary: &Path, target: &Target) -> io::Result<Child> {
    const NO_WINDOW: u32 = 0x0800_0000;
    const BREAKAWAY: u32 = 0x0100_0000;
    let mut command = Command::new(binary);
    command.args(["--managed-launch", "--headless", "--no-tailscale", "--host", "127.0.0.1"])
        .arg("--port").arg(target.port.to_string()).arg("--db").arg(&target.db)
        .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null());
    command.creation_flags(NO_WINDOW | BREAKAWAY);
    match command.spawn() {
        Ok(child) => Ok(child),
        Err(_) => command.creation_flags(NO_WINDOW).spawn(),
    }
}

async fn prepared(target: &Target, child: &mut Child, reserved: &Reservation) -> Result<Instance> {
    let mut stdin = child.stdin.take().context("managed startup pipe unavailable")?;
    stdin.write_all(format!("{}\n", reserved.instance).as_bytes()).await?;
    drop(stdin);
    loop {
        if let Some(exit) = child.try_wait()? {
            return Err(anyhow!("reserved Hub exited before readiness: {exit}"));
        }
        if let Some(health) = target.waiting_health().await? {
            let instance = target.check_live(&health, &reserved.artifact)?;
            ensure!(instance.id == reserved.instance && child.id() == Some(instance.owner.pid),
                "port was not acquired by the reserved replacement");
            ensure!(health["status"] == "starting", "reserved Hub entered the wrong startup phase");
            return Ok(instance);
        }
        sleep(Duration::from_millis(60)).await;
    }
}

fn reserve(
    target: &Target,
    deployment: &mut Deployment,
    artifact: Artifact,
    initialize_db: bool,
) -> Result<Reservation> {
    let reserved = Reservation {
        coordinator: ProcessOwner::capture(std::process::id()).context("cannot identify upgrade coordinator")?,
        instance: Uuid::new_v4(),
        artifact,
        initialize_db,
    };
    let mut next = deployment.clone();
    next.pending = Some(reserved.clone());
    target.journal(&next)?;
    *deployment = next;
    Ok(reserved)
}

async fn launch(target: &Target, deployment: &mut Deployment, reserved: &Reservation) -> Result<()> {
    let binary = verify_binary(&target.layout, &reserved.artifact)?;
    let mut child = spawn(&binary, target)?;
    let prepared = match timeout(START_BUDGET, prepared(target, &mut child, reserved)).await {
        Ok(Ok(instance)) => instance,
        failed => {
            let reason = match failed {
                Ok(Err(e)) => e,
                Err(_) => anyhow!("reserved Hub did not become ready for activation"),
                Ok(Ok(_)) => unreachable!(),
            };
            // Only a child we started and have not activated can be stopped
            // this way; it has never had permission to admit business traffic.
            if child.try_wait()?.is_none() {
                child.start_kill().context("could not stop the unactivated replacement")?;
                timeout(EXIT_BUDGET, child.wait()).await
                    .context("unactivated replacement exit not confirmed")??;
            }
            return Err(reason);
        }
    };

    let mut committed = deployment.clone();
    committed.current = Some(reserved.artifact.clone());
    committed.active_instance = Some(reserved.instance.to_string());
    committed.pending = None;
    target.journal(&committed)?;
    *deployment = committed;
    let active = async {
        loop {
            if let Some(exit) = child.try_wait()? {
                return Err(anyhow!("committed managed Hub exited: {exit}; use oab up to recover the active version"));
            }
            if let Some(health) = target.waiting_health().await? {
                verify_health(&health, &prepared, &reserved.artifact, target.layout.db_id())?;
                if health["status"] == "ok" && prepared.owner.is_current(prepared.owner.pid) {
                    return Ok(());
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    };
    // Once committed it may have accepted traffic. Do not kill or replay on
    // an uncertain readback or attempt an unverified rollback.
    timeout(Duration::from_secs(3), active).await
        .context("activation was committed but readiness readback is pending")?
}

fn prove_vacant(target: &Target) -> Result<()> {
    hub_upgrade::probe_ipv4_port(target.port)
        .with_context(|| format!("could not exclusively bind IPv4 port {}; no existing listener was stopped", target.port))?;
    drop(writer_lease(&target.db).context("previous Hub has not released the database")?);
    // The probe must release the port. The child separately binds the actual
    // loopback address before opening SQLite and must prove its identity.
    Ok(())
}

pub(crate) async fn bootstrap(url: &str, port: Option<u16>, db: Option<&Path>, sha: &str) -> Result<()> {
    let target = Target::new(url, port, db)?;
    let _switch = try_lease(&target.layout.switch_lock).context("another Hub start or upgrade is in progress")?;
    ensure!(target.layout.deployment()?.is_none(),
        "this database is already enrolled; use oab up or oab upgrade-hub");
    prove_vacant(&target).context("stop any legacy/unmanaged Hub in a maintenance window before enrollment")?;
    target.layout.ensure()?;
    let artifact = stage(&target.layout, &crate::setup::sibling_bin("oab-server"), sha).await?;
    let mut deployment = Deployment { format: FORMAT, port: target.port, current: None, active_instance: None, pending: None };
    let reserved = reserve(&target, &mut deployment, artifact, true)?;
    launch(&target, &mut deployment, &reserved).await?;
    println!("Managed loopback Hub ready at {} (Tailscale disabled).", target.base);
    Ok(())
}

fn configured_target(url: &str, db: Option<&Path>) -> Result<Option<Target>> {
    if port_for(url, None).is_err() || !default_db_path().parent().is_some_and(Path::exists) {
        return Ok(None);
    }
    let canonical = canonical_db(&default_db_path()).context("qa-gate=config-default-canonical;")?;
    let layout = match Layout::for_db(&canonical) {
        Ok(layout) => layout,
        Err(e) if e.kind() == io::ErrorKind::InvalidInput => return Ok(None),
        Err(e) => return Err(e).context("qa-gate=config-layout;"),
    };
    if !layout.journal().try_exists().context("qa-gate=config-journal-probe;")? {
        return Ok(None);
    }
    Ok(Some(Target::new(url, None, db)?))
}

pub(crate) async fn verify_existing_if_configured(url: &str, db: Option<&Path>) -> Result<Option<String>> {
    if let Some(target) = configured_target(url, db)? {
        let deployment = target.layout.deployment().map_err(|e| {
            let code = match e.kind() {
                io::ErrorKind::InvalidData => "qa-gate=journal-shape;",
                io::ErrorKind::WouldBlock => "qa-gate=journal-busy;",
                _ => "qa-gate=journal-read;",
            };
            anyhow::Error::new(e).context(code)
        })?.context("qa-gate=journal-missing; managed Hub journal disappeared")?;
        target.check_port(&deployment).context("qa-gate=journal-port;")?;
        let health = target.health().await?.context("qa-gate=health-disconnected; managed Hub endpoint is temporarily unavailable")?;
        let artifact = deployment.current.context("qa-gate=journal-artifact-missing; managed Hub has not finished activating")?;
        let live = target.check_live(&health, &artifact)?;
        ensure!(deployment.active_instance.as_deref() == Some(live.id.to_string().as_str()),
            "qa-gate=active-instance; healthy Hub instance differs from the activation journal");
        ensure!(health["status"] == "ok", "qa-gate=status-not-ready; managed Hub is not ready");
        return Ok(Some(live.id.to_string()));
    }
    Ok(None)
}

pub(crate) async fn start_if_configured(url: &str, db: Option<&Path>) -> Result<bool> {
    let Some(target) = configured_target(url, db)? else { return Ok(false) };
    let _switch = try_lease(&target.layout.switch_lock).context("another Hub start or upgrade is in progress")?;
    let mut deployment = target.layout.deployment()?.context("managed Hub journal disappeared")?;
    target.check_port(&deployment)?;
    ensure!(deployment.pending.is_none(), "managed Hub has an unfinished operation; use oab upgrade-hub --recover");
    let artifact = deployment.current.clone().context("no previously approved active Hub")?;
    if let Err(vacancy) = prove_vacant(&target) {
        let health = target.health().await?.ok_or(vacancy)?;
        let live = target.check_live(&health, &artifact)?;
        ensure!(deployment.active_instance.as_deref() == Some(live.id.to_string().as_str()),
            "healthy Hub instance differs from the activation journal");
        ensure!(health["status"] == "ok", "managed Hub is not ready");
        return Ok(true);
    }
    let reserved = reserve(&target, &mut deployment, artifact, false)?;
    launch(&target, &mut deployment, &reserved).await?;
    Ok(true)
}

async fn wait_for_exit(exit: &ProcessExit) -> Result<()> {
    let wait = async {
        loop {
            if exit.exited()? { return Ok::<_, io::Error>(()); }
            sleep(Duration::from_millis(50)).await;
        }
    };
    timeout(EXIT_BUDGET, wait).await.context("old Hub process exit is not confirmed")??;
    Ok(())
}

pub(crate) async fn upgrade(url: &str, db: Option<&Path>, binary: &Path, sha: &str) -> Result<()> {
    let target = Target::new(url, None, db)?;
    let _switch = try_lease(&target.layout.switch_lock).context("another Hub start or upgrade is in progress")?;
    let mut deployment = target.layout.deployment()?
        .context("endpoint is unmanaged; enroll a verified Hub in a maintenance window first")?;
    target.check_port(&deployment)?;
    ensure!(deployment.pending.is_none(), "finish the pending operation with oab upgrade-hub --recover");
    let old = deployment.current.clone().context("no rollback-capable active Hub")?;
    verify_binary(&target.layout, &old)?;
    let candidate = stage(&target.layout, binary, sha).await?;
    ensure!(candidate.sha256 != old.sha256, "candidate is already the approved active Hub");

    let health = target.health().await?.context("no running managed Hub; start it with oab up")?;
    ensure!(health["status"] == "ok", "managed Hub is not ready");
    let old_instance = target.check_live(&health, &old)?;
    ensure!(deployment.active_instance.as_deref() == Some(old_instance.id.to_string().as_str()),
        "running Hub is not the committed managed instance");
    let old_exit = ProcessExit::open(&old_instance.owner)?;
    let reserved = reserve(&target, &mut deployment, candidate, false)?;
    match hub_upgrade::request_control(&old_instance, Some(reserved.instance)).await {
        Ok(reply) if !reply.accepted => {
            let live = target.health().await?.context("old Hub disappeared after refusing drain")?;
            ensure!(live["status"] == "ok" && target.check_live(&live, &old)?.id == old_instance.id,
                "old Hub no longer matches the original instance; keep the recovery journal");
            deployment.pending = None;
            target.journal(&deployment)?;
            anyhow::bail!("Hub refused upgrade preflight or could not drain; the previous Hub still accepts work");
        }
        Ok(_) => {},
        Err(e) => {
            eprintln!("Drain acknowledgement unavailable; waiting only for verified exit: {e}");
        }
    }
    wait_for_exit(&old_exit).await?;
    prove_vacant(&target)?;

    if let Err(error) = launch(&target, &mut deployment, &reserved).await {
        let mut actual = target.layout.deployment()?.context("managed Hub journal disappeared")?;
        if actual.current.as_ref() != Some(&old)
            || actual.pending.as_ref().map(|r| r.instance) != Some(reserved.instance)
        {
            return Err(error).context("activation outcome changed; no automatic rollback");
        }
        prove_vacant(&target).context("cannot prove replacement stopped; no rollback was started")?;
        let rollback = reserve(&target, &mut actual, old, false)?;
        launch(&target, &mut actual, &rollback).await
            .with_context(|| format!("candidate failed ({error:#}); rollback also failed; recovery record preserved"))?;
        return Err(error).context("candidate failed before activation; the previous Hub is serving the same database");
    }

    println!("Hub switched to {} at {}. Existing harnesses can reconnect normally.", reserved.artifact.version, target.base);
    Ok(())
}

pub(crate) async fn recover(url: &str, db: Option<&Path>) -> Result<()> {
    let target = Target::new(url, None, db)?;
    let _switch = try_lease(&target.layout.switch_lock).context("another Hub start or upgrade is in progress")?;
    let mut deployment = target.layout.deployment()?.context("no managed Hub journal")?;
    target.check_port(&deployment)?;
    let pending = deployment.pending.clone().context("no interrupted operation; use oab up")?;
    ensure!(!pending.coordinator.is_current(pending.coordinator.pid),
        "the recorded coordinator is still running; no recovery was attempted");
    if let Err(vacancy) = prove_vacant(&target) {
        let health = target.health().await?.ok_or(vacancy)?;
        if let Some(old) = deployment.current.as_ref() {
            // Recovery never signals a live process. Clear a prepared record
            // only when the prior active instance is still demonstrably healthy.
            ensure!(health["status"] == "ok", "wait for the recorded Hub to finish closing");
            let instance = target.check_live(&health, old)?;
            ensure!(deployment.active_instance.as_deref() == Some(instance.id.to_string().as_str()),
                "running Hub is not the committed managed instance");
            ensure!(hub_upgrade::request_control(&instance, None).await?.accepted,
                "the original Hub did not confirm it is still accepting work");
            deployment.pending = None;
            target.journal(&deployment)?;
            println!("Previous managed Hub is still serving; cleared interrupted upgrade.");
            return Ok(());
        }
        anyhow::bail!("wait for the uncommitted managed Hub to exit before recovery");
    }
    let initialize_db = deployment.current.is_none() && pending.initialize_db;
    let artifact = deployment.current.clone().unwrap_or(pending.artifact);
    let reserved = reserve(&target, &mut deployment, artifact, initialize_db)?;
    launch(&target, &mut deployment, &reserved).await?;
    println!("Managed Hub recovered at {}.", target.base);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_fixed_loopback_http_urls_enable_the_managed_flow() {
        assert_eq!(port_for("http://127.0.0.1:4999", None).unwrap(), 4999);
        assert_eq!(port_for("http://localhost:4999/", Some(4999)).unwrap(), 4999);
        assert!(port_for("http://localhost:4999/", Some(5002)).is_err());
        assert!(port_for("http://localhost:5002", None).is_err());
        assert!(port_for("http://127.0.0.1:0", None).is_err());
        assert!(port_for("http://127.0.0.1:4999/mcp", None).is_err());
        assert!(port_for("https://127.0.0.1:4999", None).is_err());
    }

    #[test]
    fn readiness_requires_artifact_and_instance_not_only_a_healthy_version() {
        let a = Artifact { sha256: "a".repeat(64), version: "2.1.0".into() };
        let instance = Instance {
            owner: ProcessOwner { pid: 42, proc_start: "test".into(), pid_domain: "test".into() },
            id: Uuid::new_v4(),
            artifact: a.clone(),
        };
        let ok = serde_json::json!({"status":"ok","version":"2.1.0",
            "managedHub":{"protocol": FORMAT,"instanceId": instance.id.to_string(),"databaseId":"test-db"}});
        assert!(verify_health(&ok, &instance, &a, "test-db").is_ok());
        assert_eq!(verify_health(&ok, &instance, &a, "different-db").unwrap_err().to_string(), "qa-gate=match-db;");
        let mut wrong = ok.clone();
        wrong["managedHub"]["instanceId"] = serde_json::json!(Uuid::new_v4().to_string());
        assert_eq!(verify_health(&wrong, &instance, &a, "test-db").unwrap_err().to_string(), "qa-gate=match-instance;");
        wrong["managedHub"]["protocol"] = serde_json::Value::Null;
        assert_eq!(verify_health(&wrong, &instance, &a, "different-db").unwrap_err().to_string(), "qa-gate=match-protocol;");
        assert!(verify_health(&ok, &instance, &Artifact { sha256:"b".repeat(64), ..a }, "test-db").is_err());
    }
}
