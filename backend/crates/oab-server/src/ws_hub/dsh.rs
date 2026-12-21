use super::*;
use crate::state::{registry::RegistryState, DshConnState};
use oab_store::DshSessionRecord;

impl Connection {
    pub(super) async fn dsh(&mut self, state: &AppState, frame: &Value) -> anyhow::Result<()> {
        let mut conn = state
            .registry
            .read()
            .await
            .dsh_conns
            .get(&self.id)
            .cloned()
            .unwrap_or_else(|| DshConnState {
                identity: self.scope.identity.clone(),
                token: Uuid::new_v4().to_string(),
                ..Default::default()
            });
        if let Some(v) = frame.get("identity") {
            anyhow::ensure!(
                self.mode == Mode::Observer || v == &conn.identity,
                "cannot change identity"
            );
            conn.identity = field(frame, "identity")?.into();
        }
        if let Some(n) = frame["pid"].as_u64() {
            conn.pid = Some(n.try_into()?);
        }
        if let Some(v) = frame["host"].as_str() {
            conn.host = Some(v.into());
        }
        if let Some(v) = frame["processName"].as_str() {
            conn.process_name = v.into();
        }
        if let Some(v) = frame.get("sessions") {
            conn.sessions = ids(v)?.into_iter().collect();
        }
        if let Some(v) = frame.get("catalog") {
            // The catalog includes history, so it may be much larger than the
            // live set. Never add its IDs to the authorization indexes.
            conn.catalog = v
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("invalid catalog"))?
                .iter()
                .filter_map(Value::as_str)
                .filter(|v| valid_native_id(v))
                .take(4096)
                .map(str::to_owned)
                .collect();
        }
        let valid = |index: &RegistryState| {
            index.ws_clients.contains_key(&self.id)
                && conn.sessions.iter().all(|sid| {
                    !index.agents.contains_key(sid)
                        || index.dsh_owner(sid, &conn.identity) == Some(self.id)
                })
        };
        anyhow::ensure!(
            valid(&*state.registry.read().await),
            "session already owned"
        );
        let mut entries = Vec::new();
        let mut rows = Vec::new();
        let mut catalog: Vec<_> = conn.catalog.iter().cloned().collect();
        catalog.sort_unstable();
        for sid in &conn.sessions {
            let name = frame["names"][sid]
                .as_str()
                .filter(|v| !v.is_empty())
                .unwrap_or(sid);
            let project = frame["projects"][sid].as_str().unwrap_or("");
            let entry=state.prepare_entry(serde_json::from_value(json!({
                "agentId":sid,"name":name,"url":"dsh://ws","projectPath":project,
                "projectName":Path::new(project).file_name().and_then(|s|s.to_str()).unwrap_or("dsh"),
                "projectType":"dsh","entryType":"client","identity":conn.identity,"host":conn.host,
                "pid":conn.pid,"registeredAt":now_ms(),"clientInfo":{"clientName":"dsh","clientVersion":"4"},
                "session":{"id":sid,"client":"dsh","name":name,"transport":{"kind":"ws"}},
                "sessionStatus":"bound"
            }))?).await?;
            rows.push(DshSessionRecord {
                agent_id: sid.clone(),
                kind: "dsh".into(),
                name: entry.registration.name.clone(),
                project: project.into(),
                identity: conn.identity.clone(),
                pid: conn.pid,
                host: conn.host.clone(),
                status: "online".into(),
                catalog: catalog.clone(),
                updated_at: now_ms(),
            });
            entries.push(entry);
        }
        let mut retired = Vec::new();
        let pending = {
            let mut index = state.registry.write().await;
            anyhow::ensure!(valid(&index), "session ownership changed");
            let slot = self
                .tx
                .try_reserve()
                .map_err(|_| anyhow::anyhow!("connection queue unavailable"))?;
            let pending = state
                .enqueue(move |s| rows.iter().try_for_each(|rec| s.upsert_dsh_session(rec)))?;
            for sid in self.scope.agent_ids.difference(&conn.sessions) {
                if index.dsh_session_ws.get(sid) == Some(&self.id) {
                    index.remove(sid);
                    retired.push((conn.identity.clone(), sid.clone()));
                }
            }
            for entry in &entries {
                let sid = &entry.registration.agent_id;
                if index.dsh_session_ws.get(sid) != Some(&self.id) {
                    index.links.note(&entry.registration, LinkChange::Connected);
                }
                index.agents.insert(sid.clone(), entry.clone());
                index.dsh_session_ws.insert(sid.clone(), self.id);
            }
            slot.send(
                json!({"type":"welcome","identity":conn.identity,"sessions":conn.sessions,
                "sessionToken":conn.token,"instanceId":state.instance()})
                .to_string().into(),
            );
            index.dsh_conns.insert(self.id, conn.clone());
            pending
        };
        self.scope = ConnScope {
            identity: conn.identity.clone(),
            agent_ids: conn.sessions,
        };
        self.mode = Mode::Dsh;
        state.notify_offline(retired);
        for entry in entries {
            state.publish(&conn.identity, None, "agent.registered", json!(entry));
        }
        pending.wait().await
    }
}
