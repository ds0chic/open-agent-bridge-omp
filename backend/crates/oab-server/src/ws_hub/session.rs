use super::*;
use crate::state::registry::SessionBinding;

impl Connection {
    fn claim<'a>(&self, state: &AppState, frame: &'a Value) -> anyhow::Result<(&'a str, u64)> {
        anyhow::ensure!(
            frame["protocolVersion"] == 4,
            "unsupported session protocol"
        );
        let identity = field(frame, "identity")?;
        anyhow::ensure!(
            self.mode == Mode::Observer || self.scope.identity == identity,
            "cannot change identity"
        );
        let profile = frame
            .get("profile")
            .map(|_| field(frame, "profile"))
            .transpose()?
            .unwrap_or("default");
        anyhow::ensure!(
            profile.eq_ignore_ascii_case(state.profile()),
            "wrong profile"
        );
        let epoch = frame["sessionEpoch"]
            .as_u64()
            .filter(|n| *n > self.epoch)
            .ok_or_else(|| anyhow::anyhow!("stale session epoch"))?;
        Ok((identity, epoch))
    }

    pub(super) async fn omp(&mut self, state: &AppState, frame: &Value) -> anyhow::Result<()> {
        let (identity, epoch) = self.claim(state, frame)?;
        anyhow::ensure!(
            field(frame, "client")? == "omp",
            "unsupported direct client"
        );
        let sid = field(frame, "sessionId")?;
        let cwd = frame["cwd"].as_str().unwrap_or("");
        let name = frame["name"]
            .as_str()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or(sid);
        // The caller freezes its original project path, not the mutable
        // display cwd. This is a path, not a 256-character native ID.
        let project = match frame.get("projectKey") {
            None => None,
            Some(Value::String(p)) if !p.is_empty() && !p.contains('\0') => Some(p.as_str()),
            Some(_) => anyhow::bail!("invalid projectKey"),
        };
        let mut aid = oab_connectors::build_stable_client_agent_id(
            "omp-coding-agent",
            project.unwrap_or(cwd),
            identity,
            sid,
        );
        let mut entry = state
            .prepare_entry(serde_json::from_value(json!({
                "agentId":aid,"name":name,"projectPath":cwd,
                "projectName":Path::new(cwd).file_name().and_then(|s|s.to_str()).unwrap_or("omp"),
                "entryType":"client","identity":identity,"pid":frame["pid"],"registeredAt":now_ms(),
                "clientInfo":{"clientName":"omp-coding-agent","clientVersion":"4"},
                "session":{"id":sid,"client":"omp","name":name,"transport":{"kind":"ws"}},
                "sessionStatus":"bound"
            }))?)
            .await?;
        let token = Uuid::new_v4().to_string();
        let mut retired = Vec::new();
        {
            let mut index = state.registry.write().await;
            anyhow::ensure!(
                index.ws_clients.contains_key(&self.id),
                "connection superseded"
            );
            // A keyless legacy update can reuse only this connection's
            // exact owner. Never find an actor by identity + SID: a second
            // project may have an identical native SID and a higher epoch.
            if let Some(known) = self.scope.agent_ids.iter().find(|id| {
                index.binding(id).is_some_and(|b| {
                    b.connection == self.id
                        && b.direct_omp
                        && b.identity == identity
                        && b.session == sid
                })
            }) {
                anyhow::ensure!(
                    project.is_none() || known == &aid,
                    "session project changed"
                );
                aid.clone_from(known);
                entry.registration.agent_id.clone_from(known);
            }
            if frame.get("agentId").is_some() {
                anyhow::ensure!(field(frame, "agentId")? == aid, "agent/session mismatch");
            }
            let mut replace = None;
            if index.agents.contains_key(&aid) {
                let prev = index
                    .binding(&aid)
                    .filter(|b| b.direct_omp && b.identity == identity && b.session == sid)
                    .ok_or_else(|| anyhow::anyhow!("agent already owned"))?;
                if prev.epoch >= epoch {
                    let offline = index.retire(self.id, LinkChange::StaleClaim);
                    drop(index);
                    state.notify_offline(offline);
                    anyhow::bail!("stale session epoch")
                }
                if prev.connection != self.id {
                    replace = Some(prev.connection);
                }
            }
            self.enqueue(json!({"type":"hello_ok","agentId":aid,"instanceId":state.instance(),
                "sessionToken":token,"identity":identity,"profile":state.profile(),"sessionId":sid,"sessionEpoch":epoch,
                "serverCapabilities":["session_v4","client_message_id","native_inserted","channel.ack"],"pingIntervalMs":15000}))?;
            if let Some(old) = replace {
                retired = index.retire(old, LinkChange::Superseded);
            }
            for old in self.scope.agent_ids.iter().filter(|id| **id != aid) {
                if let Some(ns) = index.release(old, self.id) {
                    retired.push((ns, old.clone()));
                }
            }
            if index.agent_ws.get(&aid) != Some(&self.id) {
                index.links.note(&entry.registration, if replace.is_some() { LinkChange::Rebound } else { LinkChange::Connected });
            }
            index.agents.insert(aid.clone(), entry.clone());
            index.agent_ws.insert(aid.clone(), self.id);
            index.bindings.insert(
                aid.clone(),
                SessionBinding {
                    connection: self.id,
                    identity: identity.into(),
                    session: sid.into(),
                    epoch,
                    token,
                    direct_omp: true,
                },
            );
        }
        retired.retain(|(_, id)| id != &aid);
        state.notify_offline(retired);
        self.scope = ConnScope {
            identity: identity.into(),
            agent_ids: HashSet::from([aid]),
        };
        self.mode = Mode::Omp;
        self.epoch = epoch;
        state.publish(identity, None, "agent.registered", json!(entry));
        Ok(())
    }

    pub(super) async fn identify(&mut self, state: &AppState, frame: &Value) -> anyhow::Result<()> {
        let single = frame["type"] == "identify";
        let requested = if single {
            vec![field(frame, "agentId")?.to_owned()]
        } else {
            ids(&frame["agentIds"])?
        };
        let desired: HashSet<String> = requested.iter().cloned().collect();
        let modern = frame.get("protocolVersion").is_some() || frame.get("sessionEpoch").is_some();
        let (mut identity, epoch) = if modern {
            let (ident, e) = self.claim(state, frame)?;
            (Some(ident.to_owned()), e)
        } else {
            anyhow::ensure!(self.epoch == 0, "cannot downgrade session");
            (
                frame
                    .get("identity")
                    .map(|_| field(frame, "identity").map(str::to_owned))
                    .transpose()?,
                0,
            )
        };
        let mut index = state.registry.write().await;
        anyhow::ensure!(
            index.ws_clients.contains_key(&self.id),
            "connection superseded"
        );
        let mut replace = HashSet::new();
        let mut registrations = Vec::with_capacity(requested.len());
        // Validate the whole group before changing any route.
        for aid in &requested {
            let entry = index
                .agents
                .get(aid)
                .ok_or_else(|| anyhow::anyhow!("agent {aid} is not registered"))?;
            let reg = &entry.registration;
            let ns = reg.identity.as_deref().unwrap_or("global");
            anyhow::ensure!(
                identity.get_or_insert_with(|| ns.into()) == ns,
                "identity mismatch"
            );
            anyhow::ensure!(
                reg.url != "dsh://ws"
                    && !index.surrogates.contains_key(aid)
                    && !reg.session.as_ref().is_some_and(|s| s.client == "omp"),
                "not a stdio registration"
            );
            if let Some(owner) = index.agent_ws.get(aid).filter(|owner| **owner != self.id) {
                let binding = index.binding(aid);
                if !modern
                    || binding.is_none_or(|b| b.direct_omp || b.identity != ns || b.epoch >= epoch)
                {
                    if modern
                        && binding
                            .is_some_and(|b| !b.direct_omp && b.identity == ns && b.epoch >= epoch)
                    {
                        let offline = index.retire(self.id, LinkChange::StaleClaim);
                        drop(index);
                        state.notify_offline(offline);
                    }
                    anyhow::bail!("agent {aid} is already identified on another live connection");
                }
                replace.insert(*owner);
            }
            let change = match index.agent_ws.get(aid) {
                Some(owner) if *owner == self.id => None,
                Some(_) => Some(LinkChange::Rebound),
                None => Some(LinkChange::Connected),
            };
            registrations.push((entry.clone(), change));
        }
        let identity = identity.unwrap_or_else(|| self.scope.identity.clone());
        anyhow::ensure!(
            self.mode == Mode::Observer || self.scope.identity == identity,
            "cannot change identity"
        );
        let token = Uuid::new_v4().to_string();
        let mut response = json!({"type":if single {"identified"} else {"identified_sessions"},"agentIds":requested});
        if single {
            response["agentId"] = json!(requested[0]);
        }
        if modern {
            response["sessionToken"] = json!(token);
            response["instanceId"] = json!(state.instance());
            response["sessionEpoch"] = json!(epoch);
        }
        self.enqueue(response)?;
        let mut retired = Vec::new();
        for prev in replace {
            retired.extend(index.retire(prev, LinkChange::Superseded));
        }
        for prev in self.scope.agent_ids.difference(&desired) {
            if let Some(ns) = index.release(prev, self.id) {
                retired.push((ns, prev.clone()));
            }
        }
        for (mut entry, change) in registrations {
            if let Some(kind) = change { index.links.note(&entry.registration, kind); }
            let aid = entry.registration.agent_id.clone();
            entry.last_heartbeat = now_ms();
            entry.healthy = true;
            if modern {
                let session = entry
                    .registration
                    .session
                    .as_ref()
                    .map(|s| s.id.clone())
                    .unwrap_or_default();
                index.bindings.insert(
                    aid.clone(),
                    SessionBinding {
                        connection: self.id,
                        identity: identity.clone(),
                        session,
                        epoch,
                        token: token.clone(),
                        direct_omp: false,
                    },
                );
            }
            index.agent_ws.insert(aid.clone(), self.id);
            index.agents.insert(aid, entry);
        }
        drop(index);
        retired.retain(|(_, aid)| !desired.contains(aid));
        state.notify_offline(retired);
        let changed = desired != self.scope.agent_ids;
        self.scope = ConnScope {
            identity: identity.clone(),
            agent_ids: desired,
        };
        self.mode = Mode::Stdio;
        self.epoch = epoch;
        if changed {
            state.publish(&identity, Some(vec![]), "session.lifecycle", Value::Null);
        }
        Ok(())
    }
}
