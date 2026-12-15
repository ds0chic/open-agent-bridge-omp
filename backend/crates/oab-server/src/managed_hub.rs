//! Explicit Windows-only local Hub upgrade. The peer listener is not part of
//! this lifecycle until it has a joined shutdown path.
use anyhow::{ensure, Context, Result};
use oab_sys::{
    hub_owner::{try_lease, writer_lease},
    hub_upgrade::{self, DrainReply, DrainRequest, Instance, Layout, Reservation, DRAIN_BUDGET, MAX_CONTROL},
    proc_tree::ProcessOwner,
};
use std::{fs::File, io, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::windows::named_pipe::NamedPipeServer,
};
use uuid::Uuid;

use crate::{drain::Drain, state::AppState};

pub struct Startup {
    layout: Layout,
    reservation: Reservation,
}

impl Startup {
    pub fn initializes_database(&self) -> bool {
        self.reservation.initialize_db
    }
}

pub fn admit(db: &Path, port: u16, instance: Uuid) -> Result<(File, Startup)> {
    let layout = Layout::for_db(db)?;
    layout.ensure()?;
    // Only the reserved launch can enter while the CLI owns the start gate.
    match try_lease(&layout.switch_lock) {
        Ok(_) => anyhow::bail!("managed Hub has no live startup coordinator"),
        Err(err) if err.kind() == io::ErrorKind::WouldBlock => {},
        Err(err) => return Err(err.into()),
    }
    let deployment = layout.deployment()?.context("missing managed Hub journal")?;
    let reservation = deployment.pending.context("missing managed Hub reservation")?;
    ensure!(deployment.port == port && reservation.instance == instance,
        "managed Hub reservation does not match this listener or instance");
    ensure!(reservation.coordinator.is_current(reservation.coordinator.pid),
        "managed Hub coordinator is no longer present");
    let expected = std::fs::canonicalize(layout.package(&reservation.artifact.sha256)?)?;
    let binary = std::fs::canonicalize(std::env::current_exe()?)?;
    ensure!(binary == expected && reservation.artifact.version == env!("CARGO_PKG_VERSION"),
        "managed Hub executable does not match the approved reservation");
    ensure!(hub_upgrade::hash_file(&binary)? == reservation.artifact.sha256,
        "managed Hub executable hash no longer matches");
    let owner = writer_lease(db).context("previous Hub still owns the database")?;
    Ok((owner, Startup { layout, reservation }))
}

pub fn enable(state: &Arc<AppState>, startup: Startup) -> Result<()> {
    let instance = Instance {
        owner: ProcessOwner::capture(std::process::id()).context("cannot identify managed Hub process")?,
        id: startup.reservation.instance,
        version: env!("CARGO_PKG_VERSION").into(),
    };
    let pipe = hub_upgrade::control_pipe(instance.id)?;
    state.drain.set(Arc::new(Drain::default()))
        .map_err(|_| anyhow::anyhow!("managed drain already initialized"))?;
    state.managed_instance.set(instance.id)
        .map_err(|_| anyhow::anyhow!("managed instance already initialized"))?;
    hub_upgrade::write_record(&startup.layout.instance(), &instance)?;
    tokio::spawn(serve_control(state.clone(), pipe, instance.id));
    Ok(())
}

async fn serve_control(state: Arc<AppState>, mut pipe: NamedPipeServer, instance: Uuid) {
    loop {
        if let Err(err) = pipe.connect().await {
            tracing::warn!("managed Hub control pipe closed: {err}");
            return;
        }
        let request = tokio::time::timeout(Duration::from_millis(750), async {
            let mut line = String::new();
            let mut reader = BufReader::new(&mut pipe);
            oab_sys::pipe_io::bounded_line(&mut reader, &mut line, MAX_CONTROL).await?;
            serde_json::from_str::<DrainRequest>(&line).map_err(io::Error::from)
        }).await;
        let accepted = if matches!(request, Ok(Ok(request)) if request.drain_instance == instance) {
            state.drain.get().expect("managed gate").close_when_idle(DRAIN_BUDGET).await
        } else {
            false
        };
        let mut reply = serde_json::to_vec(&DrainReply { accepted }).expect("serialize drain result");
        reply.push(b'\n');
        let _ = tokio::time::timeout(Duration::from_millis(350), pipe.write_all(&reply)).await;
        let _ = pipe.disconnect();
        if accepted {
            if !state.drain.get().expect("managed gate").wait_for_sockets(Duration::from_millis(650)).await {
                tracing::warn!("managed Hub is closing remaining watcher sockets");
            }
            // The coordinator waits for actual process exit and the next
            // process must acquire the writer lease. This is only a signal.
            let _ = state.shutdown_tx.send(());
            return;
        }
    }
}
