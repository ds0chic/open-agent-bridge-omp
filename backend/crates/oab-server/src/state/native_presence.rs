//! A mounted endpoint is not necessarily a live session. Only trust
//! session-specific evidence; never start, attach, or read history here.
use super::*;
use oab_sys::pipe_io::{ping_host_inbox, HostPingReply};
use oab_sys::proc_tree::ProcessOwner;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Presence {
    Verified,
    Gone,
    Unknown,
}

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
    pub(super) fn omp_switched(&self, reg: &AgentRegistration) -> bool {
        let (Some(pid), Some(session)) = (reg.pid, &reg.session) else {
            return false;
        };
        session.client == "omp"
            && oab_connectors::omp::current_session_id(pid, &self.runtime_dir_path())
                .is_some_and(|sid| sid != session.id)
    }

    async fn inbox_snapshot(&self, pipe: &str, owner: &ProcessOwner) -> Option<HostPingReply> {
        #[cfg(test)]
        if self.isolated_dirs.is_some() {
            return self.test_inbox.lock().unwrap().get(pipe).cloned();
        }
        ping_host_inbox(pipe, owner, Duration::from_millis(500)).await
    }

    /// Pin the complete mount, including the endpoint owner generation, while
    /// probing without the registry locks. A successor cannot inherit this proof.
    pub(super) async fn checked_mount(&self, aid: &str, m: &SurrogateTarget) -> Presence {
        let presence = self.exact_presence(m).await;
        let mounts = self.surrogates.read().await;
        if mounts.get(aid) != Some(m)
            || self
                .agents
                .read()
                .await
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
                let mount = self.surrogates.read().await.get(&reg.agent_id).cloned();
                let presence = match mount.filter(|m| m.matches(&reg)) {
                    Some(m) => self.checked_mount(&reg.agent_id, &m).await,
                    None => Presence::Gone,
                };
                (reg.agent_id, presence)
            })
            .buffer_unordered(8)
            .take_until(tokio::time::sleep(Duration::from_millis(650)))
            .collect()
            .await
    }

    // No registry/WS lock is held across sidecar I/O or a host ping.
    pub(super) async fn exact_presence(&self, m: &SurrogateTarget) -> Presence {
        use Presence::*;
        if self.check_surrogate(m).is_err() {
            return Gone;
        }
        match (&*m.harness, &m.endpoint) {
            // The Claude connector already verified the owner and current
            // session ID in its per-process sidecar, not just process liveness.
            ("claude", DeliveryEndpoint::ClaudePipe { owner, .. }) => {
                if owner.is_current(m.pid) {
                    Verified
                } else {
                    Gone
                }
            }
            (
                "omp" | "opencode",
                DeliveryEndpoint::HostInboxPipe {
                    owner,
                    pipe,
                    session_id,
                },
            ) => {
                if session_id != &m.session_id || !owner.is_current(m.pid) {
                    return Gone;
                }
                if m.harness == "omp"
                    && oab_connectors::omp::current_session_id(m.pid, &self.runtime_dir_path())
                        .is_some_and(|id| &id != session_id)
                {
                    return Gone;
                }
                let Some(pong) = self.inbox_snapshot(pipe, owner).await else {
                    return Unknown;
                };
                if !owner.is_current(m.pid) {
                    return Gone;
                }
                if m.harness == "opencode" {
                    // The primary tab is NOT evidence that another tab is open.
                    if pong.sessions.iter().any(|s| &s.session_id == session_id) {
                        Verified
                    } else {
                        Gone
                    }
                } else {
                    match pong.session_id {
                        Some(id) if &id == session_id => Verified,
                        Some(_) => Gone,
                        None => Unknown,
                    }
                }
            }
            (
                "codex",
                DeliveryEndpoint::CodexWs {
                    owner,
                    ws_url,
                    thread_id,
                },
            ) => {
                if thread_id != &m.session_id || !owner.is_current(m.pid) {
                    return Gone;
                }
                let Some(path) = m.sidecar_path.as_deref() else {
                    return Unknown;
                };
                if oab_connectors::codex::mounted_thread_loaded(owner, path, ws_url, thread_id)
                    .await
                {
                    Verified
                } else {
                    Gone
                }
            }
            // A PID, a saved thread, or a shared app-server alone is insufficient.
            _ => Unknown,
        }
    }
}
