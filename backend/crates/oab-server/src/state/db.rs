//! One bounded FIFO per Hub. SQLite never runs on a Tokio worker or inside
//! the registry critical section. Admission follows a queued job, even when
//! its HTTP request goes away before SQLite returns.
use super::*;
use anyhow::{anyhow, Result};
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;
pub(super) struct DatabaseQueue(mpsc::Sender<Job>);

impl DatabaseQueue {
    pub(super) fn new() -> Self {
        let (tx, mut rx) = mpsc::channel::<Job>(128);
        std::thread::Builder::new()
            .name("oab-sqlite".into())
            .spawn(move || {
                while let Some(job) = rx.blocking_recv() {
                    job();
                }
            })
            .expect("cannot start the Hub SQLite worker");
        Self(tx)
    }
}

pub(crate) struct Pending<T>(oneshot::Receiver<Result<T>>);
impl<T> Pending<T> {
    pub(crate) async fn wait(self) -> Result<T> {
        self.0
            .await
            .map_err(|_| anyhow!("Hub SQLite worker unavailable"))?
    }
}
impl AppState {
    fn job<T, F>(&self, f: F) -> Result<(Job, Pending<T>)>
    where
        T: Send + 'static,
        F: FnOnce(&BridgeStore) -> Result<T> + Send + 'static,
    {
        let permit = match self.drain.get() {
            Some(gate) => Some(
                gate.continuation()
                    .ok_or_else(|| anyhow!("Hub is closing"))?,
            ),
            None => None,
        };
        let store = self.store.clone();
        let (tx, rx) = oneshot::channel();
        Ok((
            Box::new(move || {
                let _permit = permit;
                let _ = tx.send(f(&store));
            }),
            Pending(rx),
        ))
    }

    /// For registry transitions, reserve the FIFO order without waiting on
    /// SQLite under the lock. Await Pending::wait only after dropping it.
    pub(crate) fn enqueue<T, F>(&self, f: F) -> Result<Pending<T>>
    where
        T: Send + 'static,
        F: FnOnce(&BridgeStore) -> Result<T> + Send + 'static,
    {
        let (job, rx) = self.job(f)?;
        self.db_queue
            .0
            .try_send(job)
            .map_err(|_| anyhow!("Hub database queue busy"))?;
        Ok(rx)
    }

    pub(crate) async fn db<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&BridgeStore) -> Result<T> + Send + 'static,
    {
        let (job, rx) = self.job(f)?;
        self.db_queue
            .0
            .send(job)
            .await
            .map_err(|_| anyhow!("Hub SQLite worker unavailable"))?;
        rx.wait().await
    }

    pub(crate) async fn message(&self, id: &str) -> Result<Option<ChannelMessage>> {
        let id = id.to_owned();
        self.db(move |s| s.get_message(&id)).await
    }

    pub(crate) async fn receipts(
        &self,
        conversation: &str,
        id: &str,
        scope: Option<&str>,
    ) -> Result<Option<oab_store::MessageReceipts>> {
        let (conversation, id, scope) = (
            conversation.to_owned(),
            id.to_owned(),
            scope.map(str::to_owned),
        );
        self.db(move |s| s.message_receipts(&conversation, &id, scope.as_deref()))
            .await
    }

    pub(crate) async fn page(
        &self,
        scope: Option<&str>,
        agent: Option<&str>,
        pending: bool,
        include_suppressed: bool,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ChannelConversationListEntry>> {
        let (scope, agent) = (scope.map(str::to_owned), agent.map(str::to_owned));
        self.db(move |s| {
            s.conversation_page(
                scope.as_deref(),
                agent.as_deref(),
                pending,
                include_suppressed,
                limit,
                offset,
            )
        })
        .await
    }

    pub(crate) async fn known_dsh(&self, target: &str) -> Result<bool> {
        let target = target.to_owned();
        self.db(move |s| s.known_dsh_session(&target)).await
    }
}
