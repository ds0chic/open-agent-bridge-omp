//! A mounted endpoint is not necessarily a live session. Only trust
//! session-specific evidence; never start, attach, or read history here.
use super::*;
use std::time::Duration;

pub(super) use oab_connectors::EndpointPresence as Presence;

impl SurrogateTarget {
    pub(super) fn matches(&self, reg: &AgentRegistration) -> bool {
        reg.url == SURROGATE_URL
            && reg.pid == Some(self.pid)
            && reg.identity.as_deref().unwrap_or("global") == self.identity
            && reg
                .session
                .as_ref()
                .is_some_and(|s| s.client == self.harness && s.id == self.session_id)
    }
}

impl AppState {
    /// Pin the complete mount, including the endpoint owner generation, while
    /// probing without the registry locks. A successor cannot inherit this proof.
    pub(super) async fn checked_mount(&self, aid: &str, m: &SurrogateTarget) -> Presence {
        let presence = self.exact_presence(m).await;
        let registry = self.registry.read().await;
        if registry.surrogates.get(aid) != Some(m)
            || registry.agents
                .get(aid)
                .is_none_or(|entry| !m.matches(&entry.registration))
        {
            return Presence::Gone;
        }
        presence
    }

    /// Bound aggregate wait as well as each native ping. Unfinished lookups
    /// never confer liveness. CLI registration polls skip this pass entirely.
    pub(super) async fn mount_snapshot(
        &self,
        regs: Vec<AgentRegistration>,
    ) -> HashMap<String, Presence> {
        use futures_util::{stream, StreamExt};
        if regs.is_empty() {
            return HashMap::new();
        }
        stream::iter(regs)
            .map(|reg| async move {
                let mount = self.registry.read().await.surrogates.get(&reg.agent_id).cloned();
                let presence = match mount.filter(|m| m.matches(&reg)) {
                    Some(m) => self.checked_mount(&reg.agent_id, &m).await,
                    None => Presence::Gone,
                };
                (reg.agent_id, presence)
            })
            .buffer_unordered(8)
            .take_until(tokio::time::sleep(Duration::from_millis(1800)))
            .collect()
            .await
    }

    // No registry/WS lock is held across sidecar I/O or a host ping.
    pub(super) async fn exact_presence(&self, m: &SurrogateTarget) -> Presence {
        if self.check_surrogate(m).is_err() {
            return Presence::Gone;
        }
        #[cfg(test)]
        if self.isolated_dirs.is_some() {
            if let DeliveryEndpoint::HostInboxPipe {
                owner,
                pipe,
                session_id,
            } = &m.endpoint
            {
                let pong = self.test_inbox.lock().unwrap().get(pipe).cloned();
                return oab_connectors::opencode::host_inbox_presence(
                    pong.as_ref(),
                    owner,
                    m.pid,
                    session_id,
                    &m.session_id,
                );
            }
        }
        let Some(connector) = self.connectors.by_id(&m.harness) else {
            return Presence::Unknown;
        };
        connector
            .probe_endpoint(&m.endpoint, &m.session_id, m.pid, m.sidecar_path.as_deref())
            .await
    }
}
