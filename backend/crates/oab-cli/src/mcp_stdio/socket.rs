use super::*;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

impl Connection {
    pub(super) fn identified(reply: &Value, bindings: Arc<Bindings>, epoch: u64) -> Result<Self> {
        let expected = if bindings.multi {
            "identified_sessions"
        } else {
            "identified"
        };
        ensure!(
            reply["type"] == expected && reply["sessionEpoch"].as_u64() == Some(epoch),
            "wrong WS confirmation generation"
        );
        ensure!(
            reply["instanceId"].as_str().is_some_and(valid_native_id),
            "missing Hub instance"
        );
        let token = reply["sessionToken"]
            .as_str()
            .filter(|s| oab_protocol::mcp::is_valid_ascii_header_value(s))
            .context("missing session credential")?
            .to_owned();
        let ids: Vec<String> = serde_json::from_value(reply["agentIds"].clone())?;
        let count = ids.len();
        let ids: HashSet<_> = ids.into_iter().collect();
        ensure!(
            !ids.is_empty()
                && count == ids.len()
                && ids == bindings.ids().into_iter().collect()
                && reply
                    .get("agentId")
                    .is_none_or(|v| v.as_str() == bindings.primary.as_deref()),
            "WS confirmation did not bind exactly the requested sessions"
        );
        Ok(Self {
            epoch,
            token,
            ids,
            bindings,
        })
    }
}

impl BridgeRuntime {
    pub(super) fn identify(&self, route: &Bindings, epoch: u64) -> Value {
        let mut claim = json!({
            "protocolVersion": 4,
            "identity": self.opts.identity,
            "profile": oab_sys::hub::profile_name(),
            "sessionEpoch": epoch,
        });
        if route.multi {
            claim["type"] = json!("identify_sessions");
            claim["agentIds"] = json!(route.ids());
        } else {
            claim["type"] = json!("identify");
            claim["agentId"] = json!(route.primary);
        }
        claim
    }

    async fn register(&self, route: &Bindings) -> Result<()> {
        let url = format!(
            "{}/agents/register",
            self.opts.backend_url.trim_end_matches('/')
        );
        for actor in route.ids() {
            let bound = route.sessions.get(&actor);
            let reg = self.build_registration_for(actor, bound);
            let response = self
                .http
                .post(&url)
                .timeout(Duration::from_secs(3))
                .json(&reg)
                .send()
                .await?
                .error_for_status()?;
            let saved = response.json::<AgentRegistration>().await?;
            ensure!(
                saved.agent_id == reg.agent_id
                    && saved.identity == reg.identity
                    && saved.session.as_ref().map(|s| (&s.client, &s.id))
                        == reg.session.as_ref().map(|s| (&s.client, &s.id)),
                "registration did not preserve the requested session"
            );
        }
        Ok(())
    }

    pub(super) async fn socket_loop(&self, dispatcher: &delivery::Dispatcher) {
        let mut changes = self.bindings.subscribe();
        let mut delay = 250;
        // A stale adapter should not be able to leapfrog a newly started
        // owner simply by retrying with the latest wall-clock timestamp.
        let mut epoch = chrono::Utc::now().timestamp_micros().max(1) as u64;
        loop {
            let desired = changes.borrow_and_update().clone();
            if desired.primary.is_none() {
                if changes.changed().await.is_err() {
                    return;
                }
                continue;
            }
            epoch += 1;
            let result = self
                .serve_socket(desired, &mut epoch, &mut changes, dispatcher)
                .await;
            if matches!(result, Ok(())) {
                // Sticky: this socket loop will not reconnect. Publish before
                // clearing active so both pending and future callers see it.
                self.superseded.store(true, Ordering::Release);
            }
            if self.active.send_replace(None).is_some() {
                delay = 250;
            }
            match result {
                Ok(()) => return, // Explicitly superseded by a newer owner.
                Err(error) => tracing::debug!("socket unavailable: {error}"),
            }
            tokio::select! {
                _ = changes.changed() => {},
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {
                    delay = (delay * 2).min(2_000);
                }
            }
        }
    }

    async fn serve_socket(
        &self,
        bindings: Arc<Bindings>,
        epoch: &mut u64,
        changes: &mut tokio::sync::watch::Receiver<Arc<Bindings>>,
        dispatcher: &delivery::Dispatcher,
    ) -> Result<()> {
        self.register(&bindings).await?;
        let url = format!(
            "{}/ws",
            self.opts
                .backend_url
                .trim_end_matches('/')
                .replacen("http", "ws", 1)
        );
        let mut req = url.into_client_request()?;
        req.headers_mut()
            .insert("x-oab-profile", oab_sys::hub::profile_name().parse()?);
        let (mut socket, _) = tokio::time::timeout(
            Duration::from_secs(4),
            tokio_tungstenite::connect_async(req),
        )
        .await??;
        // Only a successful reconnect invalidates the cached host binding;
        // retries while the Hub is offline never poll local session state.
        let current = self.refresh_host_binding().await;
        ensure!(
            Arc::ptr_eq(&current, &bindings),
            "bindings changed before identification"
        );
        let claim = self.identify(&bindings, *epoch);
        let connection = tokio::time::timeout(Duration::from_secs(4), async {
            socket.send(WsMsg::Text(claim.to_string().into())).await?;
            loop {
                let msg = socket
                    .next()
                    .await
                    .context("closed before WS identification")??;
                match msg {
                    WsMsg::Ping(_) => socket.flush().await?,
                    WsMsg::Text(txt) => {
                        let reply: Value = serde_json::from_str(&txt)?;
                        match reply["type"].as_str() {
                            Some("identified" | "identified_sessions") => {
                                return Connection::identified(&reply, bindings, *epoch).map(Some)
                            }
                            Some("superseded") => return Ok(None),
                            Some("error") => anyhow::bail!("WS identification refused"),
                            _ => {}
                        }
                    }
                    WsMsg::Close(Some(close)) if u16::from(close.code) == 4001 => return Ok(None),
                    WsMsg::Close(_) => anyhow::bail!("socket closed before identification"),
                    _ => {}
                }
            }
        })
        .await??;
        let Some(connection) = connection else {
            return Ok(());
        };
        let mut connection = Arc::new(connection);
        ensure!(
            Arc::ptr_eq(&self.bindings.borrow(), &connection.bindings),
            "bindings changed during connect"
        );
        self.active.send_replace(Some(connection.clone()));
        self.set_start_error(None);
        let mut deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        loop {
            tokio::select! {
                changed = changes.changed() => {
                    if changed.is_err() {
                        anyhow::bail!("bindings channel closed");
                    }
                    let next = changes.borrow_and_update().clone();
                    if next.primary.is_none() {
                        let _ = socket.close(None).await;
                        anyhow::bail!("bindings cleared");
                    }
                    self.register(&next).await?;
                    *epoch += 1;
                    let claim = self.identify(&next, *epoch);
                    let updated = tokio::time::timeout(Duration::from_secs(4), async {
                        socket.send(WsMsg::Text(claim.to_string().into())).await?;
                        loop {
                            let msg = socket
                                .next()
                                .await
                                .context("closed during WS re-identification")??;
                            match msg {
                                WsMsg::Ping(_) => socket.flush().await?,
                                WsMsg::Text(txt) => {
                                    let reply: Value = serde_json::from_str(&txt)?;
                                    match reply["type"].as_str() {
                                        Some("identified" | "identified_sessions") => {
                                            return Connection::identified(&reply, next.clone(), *epoch).map(Some)
                                        }
                                        Some("channel.message") if reply.get("deliveryToken").is_some() => {
                                            dispatcher.receive(&connection, &self.opts.identity, reply)?;
                                        }
                                        Some("superseded") => return Ok(None),
                                        Some("error") => anyhow::bail!("WS re-identification refused"),
                                        _ => {}
                                    }
                                }
                                WsMsg::Close(Some(close)) if u16::from(close.code) == 4001 => return Ok(None),
                                WsMsg::Close(_) => anyhow::bail!("socket closed during re-identification"),
                                _ => {}
                            }
                        }
                    })
                    .await??;
                    let Some(next_conn) = updated else {
                        self.superseded.store(true, Ordering::Release);
                        return Ok(());
                    };
                    connection = Arc::new(next_conn);
                    self.active.send_replace(Some(connection.clone()));
                    deadline = tokio::time::Instant::now() + Duration::from_secs(40);
                }
                next = tokio::time::timeout_at(deadline, socket.next()) => {
                    let frame = next?.context("WS stream closed")??;
                    deadline = tokio::time::Instant::now() + Duration::from_secs(40);
                    match frame {
                        // Tungstenite enqueues a matching Pong on read. Flush it now,
                        // independent of native work, backpressure and HTTP retries.
                        WsMsg::Ping(_) => {
                            tokio::time::timeout(Duration::from_secs(2), socket.flush()).await??
                        }
                        WsMsg::Close(Some(close)) if u16::from(close.code) == 4001 => {
                            self.superseded.store(true, Ordering::Release);
                            return Ok(());
                        }
                        WsMsg::Close(_) => anyhow::bail!("WS closed"),
                        WsMsg::Text(txt) => {
                            let frame: Value = serde_json::from_str(&txt)?;
                            match frame["type"].as_str() {
                                // A conversation event may also be visible to the
                                // sender. Only directed delivery frames carry a pin.
                                Some("channel.message") if frame.get("deliveryToken").is_some() => {
                                    dispatcher.receive(&connection, &self.opts.identity, frame)?;
                                }
                                Some("superseded") => {
                                    self.superseded.store(true, Ordering::Release);
                                    return Ok(());
                                }
                                Some("error") => anyhow::bail!("Hub refused a frame"),
                                _ => {}
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}
