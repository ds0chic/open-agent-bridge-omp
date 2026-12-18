//! WS ingress is non-blocking. Before admitting a native job, reserve space
//! for its outcome. Retries retain only the original proof and ACK, never the
//! prompt, and cannot re-enter the native API.
use super::*;
use oab_connectors::{prompt::build_injection_prompt, DeliveryOutcome, PipeOutcomeKind};
use oab_protocol::compat::{
    ChannelDeliveryState, ChannelMessage, DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE,
};
use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Mutex as SyncMutex;

const WORK_ITEMS: usize = 32;
const RECEIPTS: usize = 64;
const RECENT: usize = 512;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Intent {
    actor: String,
    session: String,
    conversation: String,
    message: String,
    attempt: u32,
}

#[derive(Clone)]
struct Stamp {
    intent: Intent,
    epoch: u64,
    proof: String,
}

struct Incoming {
    stamp: Stamp,
    msg: ChannelMessage,
    target: BoundSession,
}

impl Incoming {
    fn decode(conn: &Connection, identity: &str, mut frame: Value) -> Result<Self> {
        let msg: ChannelMessage = serde_json::from_value(frame["data"].take())?;
        let actor = msg
            .to_agent_id
            .as_deref()
            .context("missing delivery actor")?;
        let target = conn
            .bindings
            .sessions
            .get(actor)
            .context("delivery outside active sessions")?;
        let session = frame["targetSessionId"]
            .as_str()
            .context("missing session pin")?;
        let attempt = msg
            .attempt_count
            .filter(|n| *n != 0)
            .context("missing original attempt")?;
        let proof = frame["deliveryToken"]
            .as_str()
            .filter(|s| valid_native_id(s))
            .context("missing delivery pin")?;
        ensure!(
            conn.ids.contains(actor)
                && msg.identity.as_deref().unwrap_or("global") == identity
                && frame["sessionEpoch"].as_u64() == Some(conn.epoch)
                && target.session_id == session
                && valid_native_id(session)
                && valid_native_id(&msg.conversation_id)
                && valid_native_id(&msg.message_id)
                && msg
                    .meta
                    .as_ref()
                    .and_then(|m| m.get("targetSessionId"))
                    .is_none_or(|s| s.as_str() == Some(session)),
            "delivery origin mismatch"
        );
        let intent = Intent {
            actor: actor.to_owned(),
            session: session.to_owned(),
            conversation: msg.conversation_id.clone(),
            message: msg.message_id.clone(),
            attempt,
        };
        Ok(Self {
            stamp: Stamp {
                intent,
                epoch: conn.epoch,
                proof: proof.into(),
            },
            msg,
            target: target.clone(),
        })
    }

    async fn handoff(&self, rt: &BridgeRuntime) -> DeliveryOutcome {
        let refused = |detail: &str| DeliveryOutcome {
            ok: false,
            kind: PipeOutcomeKind::PreNative,
            detail: detail.to_owned(),
        };
        let intent = &self.stamp.intent;
        if self.msg.from_agent_id == intent.actor {
            return refused("Self-delivery is not a native handoff");
        }
        let current = rt.refresh_host_binding().await;
        if !current.sessions.get(&intent.actor).is_some_and(|bound| {
            bound.harness == self.target.harness
                && bound.session_id == intent.session
                && bound.endpoint == self.target.endpoint
        }) {
            return refused("Original native session or owner is no longer bound");
        }
        if self
            .msg
            .expires_at
            .is_some_and(|deadline| deadline <= chrono::Utc::now().timestamp_millis())
        {
            return refused("Message expired in the local queue");
        }
        let mut prompt =
            build_injection_prompt(&self.msg, "reply (open-agent-bridge MCP tool)", false);
        if current.multi && self.msg.expects_response.unwrap_or(true) {
            prompt.push_str(&format!(
                "\nUse fromAgentId: {} for this session.",
                json!(intent.actor)
            ));
        }
        let delivery_key = format!("{}:{}", intent.message, intent.attempt);
        rt.connectors
            .deliver_turn(
                &self.target.harness,
                &self.target.endpoint,
                &delivery_key,
                &prompt,
            )
            .await
    }
}

#[derive(Clone)]
pub(super) struct Receipt {
    stamp: Stamp,
    body: Arc<Value>,
}

impl Receipt {
    fn outcome(stamp: Stamp, result: DeliveryOutcome) -> Self {
        let (state, detail, refused) = match (result.ok, result.kind) {
            (true, PipeOutcomeKind::Accepted) => {
                (ChannelDeliveryState::Accepted, result.detail, false)
            }
            (false, PipeOutcomeKind::PreNative) => (
                ChannelDeliveryState::Failed,
                format!("{PRE_NATIVE_FAILURE} {}", result.detail),
                true,
            ),
            _ => (
                ChannelDeliveryState::Failed,
                format!("{DELIVERY_UNKNOWN} {}", result.detail),
                false,
            ),
        };
        let key = &stamp.intent;
        let mut body = json!({
            "conversationId": key.conversation, "messageId": key.message, "attemptCount": key.attempt,
            "state": state, "actorId": key.actor, "actorType": "client",
            "nativeSessionId": key.session, "sessionEpoch": stamp.epoch,
            "deliveryToken": stamp.proof, "timestamp": chrono::Utc::now().timestamp_millis(),
            "detail": detail.chars().take(2048).collect::<String>(),
        });
        if refused {
            body["phase"] = json!("pre_native");
        }
        Self {
            stamp,
            body: Arc::new(body),
        }
    }

    fn owner_matches(&self, conn: &Connection) -> bool {
        let key = &self.stamp.intent;
        conn.ids.contains(&key.actor)
            && conn
                .bindings
                .sessions
                .get(&key.actor)
                .is_some_and(|current| current.session_id == key.session)
    }

    fn confirmed(&self, saved: &Value) -> bool {
        // Never accept a proxy's generic HTTP 200 as a receipt. Deduplication
        // may return the original timestamp rather than the retry's time.
        [
            "conversationId",
            "messageId",
            "actorId",
            "actorType",
            "attemptCount",
            "state",
            "detail",
        ]
        .iter()
        .all(|&k| saved[k] == self.body[k])
    }

    async fn report(&self, rt: &BridgeRuntime) {
        let mut owner = rt.active.subscribe();
        let mut backoff = 200;
        loop {
            let current = owner.borrow_and_update().clone();
            let mut delay = backoff;
            if let Some(current) = current.filter(|c| self.owner_matches(c)) {
                let req = rt
                    .http
                    .post(format!(
                        "{}/channel/ack",
                        rt.opts.backend_url.trim_end_matches('/')
                    ))
                    .header(HEADER_AGENT_ID, &self.stamp.intent.actor)
                    .header(HEADER_SESSION_TOKEN, &current.token)
                    .timeout(Duration::from_secs(3))
                    .json(self.body.as_ref());
                if let Ok(reply) = req.send().await {
                    match reply.status().as_u16() {
                        200 => {
                            if let Ok(saved) = reply.json::<Value>().await {
                                if self.confirmed(&saved) {
                                    return;
                                }
                            }
                            tracing::warn!(
                                "missing or mismatched Hub receipt; retrying original ACK"
                            );
                        }
                        401 | 403 | 408 | 429 | 500..=599 => {
                            if reply.status().as_u16() == 503 {
                                delay = delay.max(1000);
                            }
                        }
                        409 if owner.has_changed().unwrap_or(false) => continue,
                        status => {
                            tracing::warn!(status, "Hub refused the original delivery receipt");
                            return;
                        }
                    }
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(delay)) => backoff = (backoff * 2).min(2000),
                change = owner.changed() => {
                    if change.is_err() { return; }
                    backoff = 200;
                }
            }
        }
    }
}

pub(super) struct Job {
    incoming: Incoming,
    reserved: mpsc::OwnedPermit<Receipt>,
}

#[derive(Default)]
struct Book {
    // None denotes an in-flight intent, which cannot be evicted. Resident
    // work and queued jobs are bounded by their channels independently.
    entries: HashMap<Intent, Option<Receipt>>,
    settled: VecDeque<Intent>,
}

impl Book {
    fn settle(&mut self, receipt: &Receipt) {
        let key = &receipt.stamp.intent;
        self.entries.insert(key.clone(), Some(receipt.clone()));
        self.settled.push_back(key.clone());
        if self.settled.len() > RECENT {
            if let Some(old) = self.settled.pop_front() {
                self.entries.remove(&old);
            }
        }
    }
}

pub(super) struct Dispatcher {
    jobs: mpsc::Sender<Job>,
    receipts: mpsc::Sender<Receipt>,
    book: SyncMutex<Book>,
}

impl Dispatcher {
    pub(super) fn new() -> (Self, mpsc::Receiver<Job>, mpsc::Receiver<Receipt>) {
        let (jobs, job_rx) = mpsc::channel(WORK_ITEMS);
        let (receipts, receipt_rx) = mpsc::channel(RECEIPTS);
        (
            Self {
                jobs,
                receipts,
                book: SyncMutex::new(Book::default()),
            },
            job_rx,
            receipt_rx,
        )
    }

    pub(super) fn receive(&self, conn: &Connection, identity: &str, frame: Value) -> Result<()> {
        let incoming = Incoming::decode(conn, identity, frame)?;
        let key = &incoming.stamp.intent;
        let mut book = self.book.lock().expect("delivery book");
        if let Some(seen) = book.entries.get(key) {
            if let Some(receipt) = seen {
                if receipt.stamp.epoch == incoming.stamp.epoch
                    && receipt.stamp.proof == incoming.stamp.proof
                {
                    let _ = self.receipts.try_send(receipt.clone());
                }
            }
            return Ok(());
        }
        let reserved = self
            .receipts
            .clone()
            .try_reserve_owned()
            .map_err(|_| anyhow::anyhow!("receipt backlog full; no handoff attempted"))?;
        match self.jobs.try_reserve() {
            Ok(slot) => {
                book.entries.insert(key.clone(), None);
                slot.send(Job { incoming, reserved });
            }
            Err(_) => {
                let receipt = Receipt::outcome(
                    incoming.stamp,
                    DeliveryOutcome {
                        ok: false,
                        kind: PipeOutcomeKind::PreNative,
                        detail: "Native worker queue is full".into(),
                    },
                );
                book.settle(&receipt);
                reserved.send(receipt);
            }
        }
        Ok(())
    }

    pub(super) async fn deliver(&self, rt: &BridgeRuntime, jobs: mpsc::Receiver<Job>) {
        // Independent sessions can progress, but each actor's calls are FIFO.
        let lanes = std::array::from_fn::<_, 16, _>(|_| Mutex::new(()));
        receiver(jobs)
            .for_each_concurrent(8, |job| {
                let mut hash = DefaultHasher::new();
                job.incoming.stamp.intent.actor.hash(&mut hash);
                let lane = &lanes[hash.finish() as usize % lanes.len()];
                async move {
                    let _turn = lane.lock().await;
                    let outcome = job.incoming.handoff(rt).await;
                    let receipt = Receipt::outcome(job.incoming.stamp, outcome);
                    self.book.lock().expect("delivery book").settle(&receipt);
                    job.reserved.send(receipt);
                }
            })
            .await;
    }
}

fn receiver<T>(rx: mpsc::Receiver<T>) -> impl futures_util::Stream<Item = T> {
    futures_util::stream::unfold(rx, |mut rx| async move { Some((rx.recv().await?, rx)) })
}

pub(super) async fn ack_worker(rt: &BridgeRuntime, receipts: mpsc::Receiver<Receipt>) {
    receiver(receipts)
        .for_each_concurrent(16, |receipt| async move {
            // A vanished session must not block another session's receipts forever.
            // No retry path, including timeout, can call a native connector.
            if tokio::time::timeout(Duration::from_secs(120), receipt.report(rt))
                .await
                .is_err()
            {
                tracing::warn!(
                    "delivery receipt timed out without confirmation; native outcome not replayed"
                );
            }
        })
        .await;
}

#[cfg(test)]
mod tests {
    use super::super::tests::{activate, mock, runtime, Request};
    use super::*;

    fn frame(id: &str) -> Value {
        json!({
            "type":"channel.message","deliveryToken":"original-proof","sessionEpoch":11,
            "targetSessionId":"sid-B:甲",
            "data":{"conversationId":"conversation","messageId":id,"attemptCount":2,
                "fromAgentId":"a","toAgentId":"b","content":"sample","createdAt":1,
                "identity":"test-ns","meta":{"targetSessionId":"sid-B:甲"}}
        })
    }

    fn accepted() -> DeliveryOutcome {
        DeliveryOutcome {
            ok: true,
            kind: PipeOutcomeKind::Accepted,
            detail: "owned".into(),
        }
    }

    #[tokio::test]
    async fn incoming_requires_original_actor_attempt_identity_and_generation() {
        let listener = mock().await;
        let rt = runtime(&listener);
        let conn = activate(&rt, 11, "token");
        for (path, value) in [
            ("/sessionEpoch", json!(10)),
            ("/targetSessionId", json!("other")),
            ("/data/meta/targetSessionId", json!("other")),
            ("/deliveryToken", json!("")),
            ("/data/identity", json!("other")),
            ("/data/attemptCount", json!(0)),
            ("/data/attemptCount", Value::Null),
            ("/data/toAgentId", json!("a")),
            ("/data/toAgentId", json!("not-bound")),
            ("/data/messageId", json!("bad\n")),
        ] {
            let mut invalid = frame("m1");
            *invalid.pointer_mut(path).unwrap() = value;
            assert!(
                Incoming::decode(&conn, "test-ns", invalid).is_err(),
                "{path}"
            );
        }
        let first = Incoming::decode(&conn, "test-ns", frame("m1")).unwrap();
        let ack = Receipt::outcome(first.stamp.clone(), accepted());
        assert_eq!(ack.body["state"], "accepted");
        assert!(ack.body.get("nativeEntryId").is_none());
        assert_eq!(ack.body["actorId"], "b");
        let failed = Receipt::outcome(
            first.stamp,
            DeliveryOutcome {
                ok: false,
                kind: PipeOutcomeKind::Unknown,
                detail: "reply lost".into(),
            },
        );
        assert_eq!(failed.body["state"], "failed");
        assert!(failed.body["detail"]
            .as_str()
            .unwrap()
            .starts_with(DELIVERY_UNKNOWN));
        assert!(failed.body.get("phase").is_none());
    }

    #[tokio::test]
    async fn bounded_native_queue_saturates_without_rejecting_an_inflight_duplicate() {
        let listener = mock().await;
        let rt = runtime(&listener);
        let conn = activate(&rt, 11, "token");
        let (dispatcher, jobs, mut receipts) = Dispatcher::new();
        for n in 0..WORK_ITEMS {
            dispatcher
                .receive(&conn, "test-ns", frame(&format!("m{n}")))
                .unwrap();
        }
        dispatcher.receive(&conn, "test-ns", frame("m0")).unwrap();
        assert_eq!(jobs.len(), WORK_ITEMS);
        assert!(receipts.is_empty());
        dispatcher
            .receive(&conn, "test-ns", frame("overflow"))
            .unwrap();
        let refusal = receipts.try_recv().unwrap();
        assert_eq!(refusal.body["phase"], "pre_native");
        assert_eq!(refusal.body["messageId"], "overflow");
        assert!(refusal.body["detail"]
            .as_str()
            .unwrap()
            .starts_with(PRE_NATIVE_FAILURE));
    }

    #[tokio::test]
    async fn queued_expiry_or_binding_change_reports_pre_native_for_pinned_addressee() {
        let listener = mock().await;
        let rt = runtime(&listener);
        let conn = activate(&rt, 11, "token");
        let (dispatcher, jobs, mut receipts) = Dispatcher::new();
        let mut expired = frame("expired");
        expired["data"]["expiresAt"] = json!(1);
        dispatcher
            .receive(&conn, "test-ns", expired.clone())
            .unwrap();
        let verify = async {
            let ack = receipts.recv().await.unwrap();
            assert_eq!(ack.body["phase"], "pre_native");
            assert_eq!(ack.body["actorId"], "b");
            assert_eq!(ack.body["nativeSessionId"], "sid-B:甲");
            dispatcher.receive(&conn, "test-ns", expired).unwrap();
            assert_eq!(receipts.recv().await.unwrap().body, ack.body);
            rt.bindings.send_replace(Arc::new(Bindings::default()));
            dispatcher.receive(&conn, "test-ns", frame("late")).unwrap();
            let late = receipts.recv().await.unwrap();
            assert_eq!(late.body["messageId"], "late");
            assert_eq!(late.body["phase"], "pre_native");
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                _=dispatcher.deliver(&rt,jobs)=>panic!("worker exited"),
                _=verify=>{}
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn retries_only_the_original_receipt_while_current_credentials_rotate() {
        let listener = mock().await;
        let rt = runtime(&listener);
        let conn = activate(&rt, 11, "old-token");
        let frame = Incoming::decode(&conn, "test-ns", frame("delivered")).unwrap();
        let ack = Receipt::outcome(frame.stamp, accepted());
        let responder = async {
            let first = Request::take(&listener, "POST /channel/ack").await;
            assert_eq!(first.headers[HEADER_SESSION_TOKEN], "old-token");
            assert_eq!(first.headers[HEADER_AGENT_ID], "b");
            assert_eq!(first.body, *ack.body);
            first
                .reply("503 Service Unavailable", &json!({"code":"hub_draining"}))
                .await;
            activate(&rt, 12, "new-token");
            let wrong = Request::take(&listener, "POST /channel/ack").await;
            assert_eq!(wrong.headers[HEADER_SESSION_TOKEN], "new-token");
            wrong
                .reply("200 OK", &json!({"messageId":"unrelated"}))
                .await;
            let final_req = Request::take(&listener, "POST /channel/ack").await;
            assert_eq!(final_req.body, *ack.body);
            assert_eq!(final_req.body["deliveryToken"], "original-proof");
            assert_eq!(final_req.body["sessionEpoch"], 11);
            assert_eq!(final_req.body["attemptCount"], 2);
            assert_eq!(final_req.headers[HEADER_SESSION_TOKEN], "new-token");
            let mut saved = final_req.body.clone();
            saved["timestamp"] = json!(123);
            final_req.reply("200 OK", &saved).await;
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(ack.report(&rt), responder)
        })
        .await
        .unwrap();
    }
}
