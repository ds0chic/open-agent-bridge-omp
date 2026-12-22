//! Storage-only migration, replay, contention and failure contracts. No live Hub.
use super::*;
use oab_protocol::compat::{ChannelDeliveryState as State, ConversationControlView};
use serde_json::json;
use std::{sync::Barrier, thread};

fn legacy_v2(path: &Path) -> Connection {
    let mut db = Connection::open(path).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    let tx = db.transaction().unwrap();
    initialize_base_schema(&tx).unwrap();
    tx.execute_batch(include_str!("../schema_v1.sql")).unwrap();
    tx.execute_batch(include_str!("../schema_v2.sql")).unwrap();
    tx.execute_batch("PRAGMA user_version=2").unwrap();
    tx.commit().unwrap();
    db
}

fn put(db: &Connection, msg: &ChannelMessage) {
    db.execute(
        "INSERT INTO channel_messages VALUES(?1,?2,?3,?4)",
        params![
            msg.message_id,
            msg.conversation_id,
            msg.created_at,
            message_payload(msg, None).unwrap()
        ],
    )
    .unwrap();
}

fn fact(db: &Connection, id: &str, ack: &ChannelAck, extra: Option<(&str, serde_json::Value)>) {
    let mut value = serde_json::to_value(ack).unwrap();
    if let Some((name, v)) = extra {
        value[name] = v;
    }
    db.execute(
        "INSERT INTO channel_acks VALUES(?1,?2,?3,?4,?5)",
        params![
            id,
            ack.conversation_id,
            ack.message_id,
            ack.timestamp,
            value.to_string()
        ],
    )
    .unwrap();
}

fn count(db: &Connection, sql: &str) -> usize {
    db.query_row(sql, [], |r| r.get(0)).unwrap()
}

fn current_status(store: &BridgeStore, msg: &ChannelMessage, expected: &str) {
    let r = store
        .message_receipts(&msg.conversation_id, &msg.message_id, Some("global"))
        .unwrap()
        .unwrap();
    let full = store
        .get_conversation(&msg.conversation_id)
        .unwrap()
        .unwrap();
    let view = r.status(true, None);
    assert_eq!(view.state, expected);
    assert_eq!(
        serde_json::to_value(&view).unwrap(),
        serde_json::to_value(classify_message_status(&full, msg, Some(true), None)).unwrap()
    );
    let row = store
        .list_conversations(false)
        .unwrap()
        .into_iter()
        .find(|r| r.conversation_id == msg.conversation_id)
        .unwrap();
    assert_eq!(row.status.as_deref(), Some(expected));
    assert_eq!(row.last_ack_state, view.last_ack_state);
}

#[test]
fn v2_wal_backup_migrates_facts_and_rebuilds_colliding_keys_and_pending() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("registry-v2.sqlite");
    let db = legacy_v2(&path);
    let msg = rc7_message("history");
    let mut pending = rc7_message("pending");
    pending.conversation_id = "pending-thread".into();
    put(&db, &msg);
    put(&db, &pending);
    let refusal = refused("history", 1);
    let ambiguous = ChannelAck {
        detail: Some("delivery_unknown: interrupted".into()),
        refusal: None,
        ..refusal.clone()
    };
    let actor = ChannelAck {
        actor_type: "bridge".into(),
        ..ambiguous.clone()
    };
    for (id, ack) in [
        ("first", &refusal),
        ("duplicate", &refusal),
        ("ambiguous", &ambiguous),
        ("actor", &actor),
    ] {
        fact(&db, id, ack, None);
    }
    fact(
        &db,
        "expiry",
        &ambiguous,
        Some(("_oabExpiryV1", json!(true))),
    );
    db.execute_batch(
        "DELETE FROM channel_pending;
         INSERT INTO channel_pending VALUES('wrong','rc7-c',0,1,0);
         INSERT INTO channel_ack_dedup VALUES('legacy','actor','rc7-c');
         INSERT INTO dsh_inbox_reads VALUES('global','a2','history');
         INSERT INTO client_sessions VALUES('omp','global','sid','private name','memo',4);",
    )
    .unwrap();
    assert!(
        dir.path()
            .join("registry-v2.sqlite-wal")
            .metadata()
            .unwrap()
            .len()
            > 32
    );
    let store = BridgeStore::open(&path).unwrap();
    assert_eq!(schema_version(&path).unwrap(), crate::SCHEMA_VERSION);
    let backup_path = dir.path().join("registry-v2.sqlite.v2.bak");
    assert_eq!(schema_version(&backup_path).unwrap(), 2);
    let backup =
        Connection::open_with_flags(&backup_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    assert_eq!(
        count(
            &backup,
            "SELECT count(*) FROM channel_pending WHERE message_id='wrong'"
        ),
        1
    );
    assert_eq!(count(&backup, "SELECT count(*) FROM channel_acks"), 5);
    assert_eq!(count(&db, "SELECT count(*) FROM channel_acks"), 5);
    assert_eq!(count(&db, "SELECT count(*) FROM channel_ack_dedup"), 2);
    assert_eq!(count(&db, "SELECT count(*) FROM dsh_inbox_reads"), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM client_sessions WHERE name='private name'"
        ),
        1
    );
    assert_eq!(
        store.pending_message_ids("pending-thread").unwrap(),
        ["pending"]
    );
    assert!(store.pending_message_ids("rc7-c").unwrap().is_empty());
    let r = store
        .message_receipts("rc7-c", "history", None)
        .unwrap()
        .unwrap();
    assert_eq!(r.acknowledgements.len(), 4);
    assert!(!r.status(true, None).resendable);
    current_status(&store, &msg, "unknown");
    assert!(store.bump_message_attempt("history", 1).unwrap().is_none());
    for ack in [&refusal, &ambiguous, &actor] {
        let prior = store
            .record_routed_ack(&msg, ack, |_| ReceiptAccess::Accept, |_| panic!())
            .unwrap()
            .unwrap();
        assert!(!prior.1);
    }
    let other = ChannelAck {
        detail: Some("different detail".into()),
        ..actor
    };
    assert!(store
        .record_routed_ack(&msg, &other, |_| ReceiptAccess::Accept, |_| panic!())
        .unwrap()
        .is_none());
    drop(db);
    drop(backup);
    drop(store);
    let reopened = BridgeStore::open(&path).unwrap();
    current_status(&reopened, &msg, "unknown");
    let image = reopened.backup().unwrap();
    assert_eq!(schema_version(&image).unwrap(), crate::SCHEMA_VERSION);
    assert_eq!(schema_version(&backup_path).unwrap(), 2);
    // Explicit offline restore from the SQLite backup, never copying active WAL files.
    let restore = dir.path().join("restored.sqlite");
    let mut dest = Connection::open(&restore).unwrap();
    dest.restore(
        rusqlite::DatabaseName::Main,
        &backup_path,
        None::<fn(rusqlite::backup::Progress)>,
    )
    .unwrap();
    drop(dest);
    assert_eq!(schema_version(&restore).unwrap(), 2);
    let restored = BridgeStore::open(&restore).unwrap();
    current_status(&restored, &msg, "unknown");
}

#[test]
fn v3_private_witness_survives_and_obsolete_guard_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v3.sqlite");
    let db = legacy_v2(&path);
    let mut msg = rc7_message("v3");
    msg.expires_at = Some(10);
    db.execute(
        "INSERT INTO channel_messages VALUES(?1,?2,?3,?4)",
        params![
            msg.message_id,
            msg.conversation_id,
            msg.created_at,
            message_payload(&msg, Some(ReceiptRoute::NativeOnly)).unwrap()
        ],
    )
    .unwrap();
    let mut ack = plain("v3", State::DeliveredToBridge);
    fact(&db, "provisional", &ack, None);
    ack.state = State::NativeInserted;
    fact(
        &db,
        "proof",
        &ack,
        Some((
            "_oabNativeInsertionV3",
            json!({"nativeSessionId":"sid","nativeEntryId":"old-id"}),
        )),
    );
    db.execute_batch(
        "CREATE TRIGGER oab_native_insert_guard_v3 BEFORE INSERT ON channel_acks
           BEGIN SELECT RAISE(ABORT,'obsolete guard'); END;
         PRAGMA user_version=3;",
    )
    .unwrap();
    drop(db);
    let store = BridgeStore::open(&path).unwrap();
    assert_eq!(
        schema_version(&dir.path().join("v3.sqlite.v3.bak")).unwrap(),
        3
    );
    current_status(&store, &msg, "native_inserted");
    assert!(store.expire_due(100).unwrap().is_empty());
    assert_eq!(store.pending_message_ids("rc7-c").unwrap(), ["v3"]);
    assert!(
        store
            .record_routed_ack(
                &msg,
                &plain("v3", State::DisplayedToClient),
                |_| ReceiptAccess::Accept,
                |_| {}
            )
            .unwrap()
            .unwrap()
            .1
    );
    current_status(&store, &msg, "displayed");
    let db = Connection::open(&path).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name='oab_native_insert_guard_v3'"
        ),
        0
    );
    assert_eq!(count(&db,"SELECT count(*) FROM channel_acks WHERE json_type(payload_json,'$._oabNativeInsertionV3')='object'"),1);
}

#[test]
fn failed_backup_or_failed_rebuild_never_commits_v4() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("old.sqlite");
    let db = legacy_v2(&db_path);
    put(&db, &rc7_message("migration-fault"));
    fact(&db, "refused", &refused("migration-fault", 1), None);
    db.execute_batch(
        "INSERT INTO channel_ack_dedup VALUES('v2-key','refused','rc7-c');
         CREATE TRIGGER fail_rebuild BEFORE INSERT ON channel_ack_dedup
         BEGIN SELECT RAISE(ABORT,'forced rebuild fault'); END;",
    )
    .unwrap();
    let wal = dir.path().join("old.sqlite.v2.bak-wal");
    std::fs::write(&wal, b"previous backup in use").unwrap();
    assert!(BridgeStore::open(&db_path).is_err());
    assert_eq!(schema_version(&db_path).unwrap(), 2);
    assert_eq!(std::fs::read(&wal).unwrap(), b"previous backup in use");
    std::fs::remove_file(wal).unwrap();
    assert!(BridgeStore::open(&db_path).is_err());
    assert_eq!(schema_version(&db_path).unwrap(), 2);
    assert_eq!(
        schema_version(&dir.path().join("old.sqlite.v2.bak")).unwrap(),
        2
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM channel_ack_dedup WHERE dedup_key='v2-key'"
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name='oab_client_requests'"
        ),
        0
    );
    db.execute_batch("DROP TRIGGER fail_rebuild").unwrap();
    drop(db);
    drop(BridgeStore::open(&db_path).unwrap());
    assert_eq!(schema_version(&db_path).unwrap(), crate::SCHEMA_VERSION);
}

fn plain(mid: &str, state: State) -> ChannelAck {
    ChannelAck {
        state,
        refusal: None,
        detail: None,
        ..refused(mid, 1)
    }
}

fn pin() -> DeliveryBinding {
    DeliveryBinding {
        session_id: "run:分支-1".into(),
        session_epoch: u64::MAX,
        delivery_token: "private-attempt-credential".into(),
    }
}

#[test]
fn concurrent_bound_ack_replay_is_exact_and_monotonic_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("receipts.sqlite");
    let store = BridgeStore::open(&path).unwrap();
    let mut msg = rc7_message("bound");
    msg.meta = Some([("targetSessionId".into(), json!(pin().session_id))].into());
    msg.expires_at = Some(123);
    let route = Some(ReceiptRoute::NativeOnly);
    store.create_routed_message(msg.clone(), route).unwrap();
    assert!(!store
        .pin_delivery(
            &msg,
            &DeliveryBinding {
                session_id: "other".into(),
                ..pin()
            }
        )
        .unwrap());
    assert!(store.pin_delivery(&msg, &pin()).unwrap());
    assert!(!store.pin_delivery(&msg, &pin()).unwrap());
    assert!(!store
        .pin_delivery(
            &msg,
            &DeliveryBinding {
                session_epoch: 1,
                ..pin()
            }
        )
        .unwrap());
    let accepted = plain("bound", State::Accepted);
    let n = 16;
    let barrier = Barrier::new(n);
    let results = thread::scope(|scope| {
        let handles: Vec<_> = (0..n)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    store
                        .record_bound_ack(&msg, &accepted, None, &pin())
                        .unwrap()
                        .unwrap()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.iter().filter(|(_, created)| *created).count(), 1);
    current_status(&store, &msg, "accepted");
    assert!(
        !store
            .message_receipts("rc7-c", "bound", None)
            .unwrap()
            .unwrap()
            .status(true, None)
            .resendable
    );
    assert!(store
        .record_routed_ack(&msg, &accepted, |_| ReceiptAccess::Accept, |_| panic!())
        .unwrap()
        .is_none());
    assert!(store
        .record_bound_ack(&msg, &refused("bound", 1), None, &pin())
        .unwrap()
        .is_none());
    assert!(
        store
            .add_ack(ChannelAck {
                actor_type: "bridge".into(),
                timestamp: 10,
                ..plain("bound", State::DeliveredToBridge)
            })
            .unwrap()
            .1
    );
    current_status(&store, &msg, "accepted");
    drop(store);
    let store = BridgeStore::open(&path).unwrap();
    assert_eq!(store.delivery_binding(&msg).unwrap(), Some(pin()));
    let proof = NativeInsertionProof {
        native_session_id: pin().session_id,
        native_entry_id: "枝:abc-123".into(),
    };
    let native = plain("bound", State::NativeInserted);
    assert!(store.add_ack(native.clone()).is_err());
    for invalid in [
        DeliveryBinding {
            session_id: "other".into(),
            ..pin()
        },
        DeliveryBinding {
            session_epoch: 0,
            ..pin()
        },
        DeliveryBinding {
            delivery_token: "other".into(),
            ..pin()
        },
    ] {
        assert!(store
            .record_bound_ack(&msg, &native, Some(&proof), &invalid)
            .unwrap()
            .is_none());
    }
    for invalid in [
        NativeInsertionProof {
            native_session_id: "other".into(),
            ..proof.clone()
        },
        NativeInsertionProof {
            native_entry_id: "".into(),
            ..proof.clone()
        },
        NativeInsertionProof {
            native_entry_id: "\n".into(),
            ..proof.clone()
        },
        NativeInsertionProof {
            native_entry_id: "测".repeat(257),
            ..proof.clone()
        },
    ] {
        assert!(store
            .record_bound_ack(&msg, &native, Some(&invalid), &pin())
            .unwrap()
            .is_none());
    }
    for invalid in [
        ChannelAck {
            actor_id: "other".into(),
            ..native.clone()
        },
        ChannelAck {
            actor_type: "other".into(),
            ..native.clone()
        },
        ChannelAck {
            attempt_count: Some(2),
            ..native.clone()
        },
        ChannelAck {
            attempt_count: None,
            ..native.clone()
        },
        ChannelAck {
            conversation_id: "other".into(),
            ..native.clone()
        },
    ] {
        assert!(store
            .record_bound_ack(&msg, &invalid, Some(&proof), &pin())
            .unwrap()
            .is_none());
    }
    assert!(
        store
            .record_bound_ack(&msg, &native, Some(&proof), &pin())
            .unwrap()
            .unwrap()
            .1
    );
    let wrong = NativeInsertionProof {
        native_entry_id: "different".into(),
        ..proof.clone()
    };
    assert!(store
        .record_bound_ack(&msg, &native, Some(&wrong), &pin())
        .unwrap()
        .is_none());
    current_status(&store, &msg, "native_inserted");
    assert_eq!(store.pending_message_ids("rc7-c").unwrap(), ["bound"]);
    assert!(store.expire_due(i64::MAX).unwrap().is_empty());
    assert!(store
        .advance_routed_attempt("bound", 1, 2, route)
        .unwrap()
        .is_none());
    let snapshot = serde_json::to_string(&store.get_conversation("rc7-c").unwrap()).unwrap();
    assert!(
        !snapshot.contains(&pin().delivery_token) && !snapshot.contains(&proof.native_entry_id)
    );
    let displayed = plain("bound", State::DisplayedToClient);
    assert!(
        store
            .record_bound_ack(&msg, &displayed, None, &pin())
            .unwrap()
            .unwrap()
            .1
    );
    current_status(&store, &msg, "displayed");
    assert!(
        store
            .record_bound_ack(&msg, &plain("bound", State::Answered), None, &pin())
            .unwrap()
            .unwrap()
            .1
    );
    current_status(&store, &msg, "answered");
    assert!(store.pending_message_ids("rc7-c").unwrap().is_empty());
    assert!(store
        .record_bound_ack(&msg, &plain("bound", State::Failed), None, &pin())
        .unwrap()
        .is_none());
    let replay = ChannelAck {
        timestamp: 900,
        ..native.clone()
    };
    let (prior, created) = store
        .record_bound_ack(&msg, &replay, Some(&proof), &pin())
        .unwrap()
        .unwrap();
    assert!(!created);
    assert_eq!(prior.timestamp, native.timestamp);
    let altered = ChannelAck {
        detail: Some("changed evidence".into()),
        ..replay
    };
    assert!(store
        .record_bound_ack(&msg, &altered, Some(&proof), &pin())
        .unwrap()
        .is_none());
}

#[test]
fn expiry_marker_never_overwrites_real_refusal_or_unlocks_unproven_retry() {
    let dir = tempfile::tempdir().unwrap();
    let store = BridgeStore::open(dir.path().join("expiry.sqlite")).unwrap();
    let mut msg = rc7_message("expired");
    msg.expires_at = Some(2000);
    store.create_message(msg.clone()).unwrap();
    assert_eq!(store.expire_due(3000).unwrap().len(), 1);
    assert!(store.expire_due(3001).unwrap().is_empty());
    assert!(store.pending_message_ids("rc7-c").unwrap().is_empty());
    assert!(store.list_conversations(false).unwrap()[0].expired);
    current_status(&store, &msg, "queued");
    assert!(store.bump_message_attempt("expired", 1).unwrap().is_none());
    store.add_ack(refused("expired", 1)).unwrap();
    current_status(&store, &msg, "failed");
    assert!(store
        .bump_message_attempt_at("expired", 1, 4000)
        .unwrap()
        .is_some());
    assert_eq!(store.pending_message_ids("rc7-c").unwrap(), ["expired"]);
}

fn request(key: &str, actor: &str, op: &str) -> ClientRequest {
    ClientRequest {
        identity: "global".into(),
        actor_id: actor.into(),
        client_message_id: key.into(),
        intent: json!({"operation":op,"input":{"message":"x","target":"a2"}}),
    }
}

#[test]
fn concurrent_sends_collapse_to_one_message_and_survive_lost_response() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retry.sqlite");
    let store = BridgeStore::open(&path).unwrap();
    let req = request("intent-1", "a1", "send");
    let n = 12;
    let barrier = Barrier::new(n);
    let results = thread::scope(|scope| {
        let handles: Vec<_> = (0..n)
            .map(|i| {
                let id = format!("generated-{i}");
                let (store, req, barrier) = (&store, &req, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    store
                        .create_routed_message_once(rc7_message(&id), None, Some(req))
                        .unwrap()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.iter().filter(|(_, created)| *created).count(), 1);
    let id = &results[0].0.message_id;
    assert!(results.iter().all(|(m, _)| m.message_id == *id));
    assert_eq!(
        store
            .get_conversation("rc7-c")
            .unwrap()
            .unwrap()
            .messages
            .len(),
        1
    );
    drop(store);
    let store = BridgeStore::open(&path).unwrap();
    assert_eq!(store.lookup_request(&req).unwrap().unwrap().message_id, *id);
    let new_body = ClientRequest {
        intent: json!({"operation":"send","input":{"message":"y","target":"a2"}}),
        ..req.clone()
    };
    assert!(store
        .lookup_request(&new_body)
        .unwrap_err()
        .is::<RequestConflict>());
    assert!(store
        .create_routed_message_once(rc7_message("new"), None, Some(&new_body))
        .unwrap_err()
        .is::<RequestConflict>());
    assert!(store.get_message("new").unwrap().is_none());
    let other_actor = request("intent-1", "other", "send");
    assert!(store.lookup_request(&other_actor).unwrap().is_none());
    assert!(store
        .create_routed_message_once(rc7_message("forged"), None, Some(&other_actor))
        .unwrap_err()
        .is::<RequestConflict>());
    let mut collision = rc7_message(id);
    collision.content = "changed".into();
    assert!(store
        .create_message(collision)
        .unwrap_err()
        .is::<RequestConflict>());
    let prior = store
        .create_routed_message_once(rc7_message("retry"), None, Some(&req))
        .unwrap();
    assert!(!prior.1);
    assert_eq!(prior.0.message_id, *id);
}

#[test]
fn reply_request_answer_and_projection_commit_together_and_retry_without_pending_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reply.sqlite");
    let store = BridgeStore::open(&path).unwrap();
    let question = rc7_message("question");
    store.create_message(question).unwrap();
    let req = request("reply-intent", "a2", "reply");
    let reply = ChannelMessage {
        from_agent_id: "a2".into(),
        to_agent_id: Some("a1".into()),
        expects_response: Some(false),
        reply_to: Some("question".into()),
        ..rc7_message("reply-1")
    };
    let answered = plain("question", State::Answered);
    store
        .exec_raw_batch(
            "CREATE TRIGGER force_request_failure BEFORE INSERT ON oab_client_requests
        BEGIN SELECT RAISE(ABORT,'test rollback'); END;",
        )
        .unwrap();
    assert!(store
        .create_routed_reply_once(reply.clone(), answered.clone(), None, Some(&req))
        .is_err());
    assert!(store.get_message("reply-1").unwrap().is_none());
    assert!(store
        .get_conversation("rc7-c")
        .unwrap()
        .unwrap()
        .acknowledgements
        .is_empty());
    assert_eq!(store.pending_message_ids("rc7-c").unwrap(), ["question"]);
    assert!(store.lookup_request(&req).unwrap().is_none());
    store
        .exec_raw_batch("DROP TRIGGER force_request_failure")
        .unwrap();
    let result = store
        .create_routed_reply_once(reply.clone(), answered.clone(), None, Some(&req))
        .unwrap();
    assert!(result.2 && store.pending_message_ids("rc7-c").unwrap().is_empty());
    drop(store);
    let store = BridgeStore::open(&path).unwrap();
    assert_eq!(
        store.lookup_request(&req).unwrap().unwrap().message_id,
        "reply-1"
    );
    let later = ChannelAck {
        timestamp: 999,
        ..answered.clone()
    };
    let retry = ChannelMessage {
        message_id: "reply-2".into(),
        ..reply.clone()
    };
    let (saved, ack, created) = store
        .create_routed_reply_once(retry, later, None, Some(&req))
        .unwrap();
    assert!(!created);
    assert_eq!(saved.message_id, "reply-1");
    assert_eq!(ack.timestamp, answered.timestamp);
    assert!(!store.create_reply(reply, answered).unwrap().2);
    assert_eq!(
        store
            .get_conversation("rc7-c")
            .unwrap()
            .unwrap()
            .messages
            .len(),
        2
    );
    assert!(store.get_message("reply-2").unwrap().is_none());
    assert!(store
        .create_routed_message_once(rc7_message("wrong-route"), None, Some(&req))
        .is_err());
}

#[test]
fn broadcast_request_is_atomic_and_preserves_the_original_ordered_fanout() {
    let dir = tempfile::tempdir().unwrap();
    let store = BridgeStore::open(dir.path().join("broadcast.sqlite")).unwrap();
    let req = request("broadcast-intent", "a1", "broadcast");
    let make = |id: &str| {
        (
            ChannelMessage {
                to_agent_id: Some(format!("target-{id}")),
                conversation_id: format!("thread-{id}"),
                ..rc7_message(id)
            },
            ReceiptRoute::InboxAllowed,
        )
    };
    let original = vec![make("b"), make("a")];
    store.exec_raw_batch(
        "CREATE TRIGGER force_second_failure BEFORE INSERT ON channel_messages WHEN NEW.message_id='a'
        BEGIN SELECT RAISE(ABORT,'test rollback'); END;").unwrap();
    assert!(store.create_broadcast_once(original.clone(), Some(&req)).is_err());
    assert!(store.lookup_broadcast(&req).unwrap().is_none());
    assert!(store.get_message("b").unwrap().is_none());
    store
        .exec_raw_batch("DROP TRIGGER force_second_failure")
        .unwrap();
    assert!(store.create_broadcast_once(original, Some(&req)).unwrap().1);
    let (same, created) = store.create_broadcast_once(vec![make("c")], Some(&req)).unwrap();
    assert!(!created);
    assert_eq!(
        same.iter()
            .map(|m| m.message_id.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
    assert!(store.get_message("c").unwrap().is_none());
    assert_eq!(store.lookup_broadcast(&req).unwrap().unwrap().len(), 2);
    assert!(store
        .lookup_request(&req)
        .unwrap_err()
        .is::<RequestConflict>());
    let mut altered = req;
    altered.intent["input"]["message"] = json!("new");
    assert!(store
        .lookup_broadcast(&altered)
        .unwrap_err()
        .is::<RequestConflict>());
}

#[test]
fn stale_attempt_and_stale_binding_cannot_settle_new_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let store = BridgeStore::open(dir.path().join("resend.sqlite")).unwrap();
    let route = Some(ReceiptRoute::NativeOnly);
    let old = rc7_message("retry");
    store.create_routed_message(old.clone(), route).unwrap();
    assert!(store.pin_delivery(&old, &pin()).unwrap());
    let refusal = ChannelAck {
        refusal: Some(RefusalProof::DirectAdapter(1)),
        ..refused("retry", 1)
    };
    assert!(
        store
            .record_bound_ack(&old, &refusal, None, &pin())
            .unwrap()
            .unwrap()
            .1
    );
    let current = store
        .advance_routed_attempt("retry", 1, 2, route)
        .unwrap()
        .unwrap();
    assert!(store.delivery_binding(&old).unwrap().is_none());
    assert!(!store.pin_delivery(&old, &pin()).unwrap());
    let fresh = DeliveryBinding {
        session_epoch: 102,
        delivery_token: "different-token".into(),
        ..pin()
    };
    assert!(store.pin_delivery(&current, &fresh).unwrap());
    assert!(store
        .record_bound_ack(&old, &refusal, None, &pin())
        .unwrap()
        .is_none());
    let accepted = ChannelAck {
        attempt_count: Some(2),
        ..plain("retry", State::Accepted)
    };
    assert!(store
        .record_bound_ack(&current, &accepted, None, &pin())
        .unwrap()
        .is_none());
    assert!(
        store
            .record_bound_ack(&current, &accepted, None, &fresh)
            .unwrap()
            .unwrap()
            .1
    );
    current_status(&store, &current, "accepted");
}

#[test]
fn bound_proof_can_arrive_before_bridge_dispatch_and_unpinned_inbox_can_progress() {
    let dir = tempfile::tempdir().unwrap();
    let store = BridgeStore::open(dir.path().join("out-of-order.sqlite")).unwrap();
    let msg = rc7_message("first-proof");
    store
        .create_routed_message(msg.clone(), Some(ReceiptRoute::NativeOnly))
        .unwrap();
    assert!(!store
        .pin_delivery(
            &msg,
            &DeliveryBinding {
                session_epoch: 0,
                ..pin()
            }
        )
        .unwrap());
    assert!(store.pin_delivery(&msg, &pin()).unwrap());
    let proof = NativeInsertionProof {
        native_session_id: pin().session_id,
        native_entry_id: "测".repeat(256),
    };
    let ack = plain("first-proof", State::NativeInserted);
    assert!(
        store
            .record_bound_ack(&msg, &ack, Some(&proof), &pin())
            .unwrap()
            .unwrap()
            .1
    );
    current_status(&store, &msg, "native_inserted");
    let delayed = ChannelAck {
        actor_type: "bridge".into(),
        ..plain("first-proof", State::DeliveredToBridge)
    };
    assert!(store.add_ack(delayed).unwrap().1);
    current_status(&store, &msg, "native_inserted");
    let inbox = ChannelMessage {
        conversation_id: "inbox".into(),
        ..rc7_message("inbox-msg")
    };
    store
        .create_routed_message(inbox.clone(), Some(ReceiptRoute::InboxAllowed))
        .unwrap();
    let to_inbox = |state| ChannelAck {
        conversation_id: "inbox".into(),
        ..plain("inbox-msg", state)
    };
    for state in [State::Accepted, State::DisplayedToClient, State::Answered] {
        let next = to_inbox(state);
        let accepted = |route| {
            assert_eq!(route, Some(ReceiptRoute::InboxAllowed));
            ReceiptAccess::Accept
        };
        assert!(
            store
                .record_routed_ack(&inbox, &next, accepted, |_| {})
                .unwrap()
                .unwrap()
                .1
        );
        assert!(
            !store
                .record_routed_ack(&inbox, &next, accepted, |_| panic!())
                .unwrap()
                .unwrap()
                .1
        );
    }
    assert!(!store.pin_delivery(&inbox, &pin()).unwrap());
    current_status(&store, &inbox, "answered");
}

#[test]
fn keyed_retry_preserves_json_semantics_without_persisting_a_second_message_body() {
    let dir = tempfile::tempdir().unwrap();
    let store = BridgeStore::open(dir.path().join("intent.sqlite")).unwrap();
    let mut req = request("body-hash", "a1", "send");
    req.intent = serde_json::from_str(
        r#"{"operation":"send","input":{"message":"synthetic text","target":"a2"}}"#,
    )
    .unwrap();
    let msg = ChannelMessage {
        content: "synthetic text".into(),
        ..rc7_message("canonical")
    };
    store
        .create_routed_message_once(msg, None, Some(&req))
        .unwrap();
    req.intent = serde_json::from_str(
        r#"{"input":{"target":"a2", "message": "synthetic text"}, "operation":"send"}"#,
    )
    .unwrap();
    assert_eq!(
        store.lookup_request(&req).unwrap().unwrap().message_id,
        "canonical"
    );
    let db = Connection::open(store.db_path()).unwrap();
    assert_eq!(count(&db,"SELECT count(*) FROM oab_client_requests WHERE typeof(intent)='blob' AND length(intent)=32"),1);
    req.intent["input"]["target"] = json!("different");
    assert!(store
        .lookup_request(&req)
        .unwrap_err()
        .is::<RequestConflict>());
}

#[test]
fn large_wal_backup_steps_are_portable_and_preserve_the_last_good_backup_on_fault() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.sqlite");
    let store = BridgeStore::open(&path).unwrap();
    let msg = ChannelMessage {
        content: "synthetic message".repeat(150_000),
        ..rc7_message("large")
    };
    store.create_message(msg.clone()).unwrap();
    let image = store.backup().unwrap();
    assert_eq!(schema_version(&image).unwrap(), SCHEMA_VERSION);
    let sidecar = dir
        .path()
        .join(format!("large.sqlite.v{SCHEMA_VERSION}.bak-shm"));
    std::fs::write(&sidecar, b"busy").unwrap();
    store.create_message(rc7_message("after-image")).unwrap();
    assert!(store.backup().is_err());
    std::fs::remove_file(sidecar).unwrap();
    let restored = dir.path().join("restored-v4.sqlite");
    let mut db = Connection::open(&restored).unwrap();
    db.restore(
        rusqlite::DatabaseName::Main,
        &image,
        None::<fn(rusqlite::backup::Progress)>,
    )
    .unwrap();
    drop(db);
    let reopened = BridgeStore::open(&restored).unwrap();
    assert_eq!(
        reopened.get_message("large").unwrap().unwrap().content,
        msg.content
    );
    assert!(reopened.get_message("after-image").unwrap().is_none());
}

#[test]
fn implicit_start_never_enrolls_an_existing_legacy_store() {
    let root = tempfile::tempdir().unwrap();
    let legacy = root.path().join("legacy.sqlite");
    drop(legacy_v2(&legacy));
    assert!(BridgeStore::open_current(&legacy).is_err());
    assert_eq!(crate::schema_version(&legacy).unwrap(), 2);
    assert!(!root.path().join("legacy.sqlite.v2.bak").exists());
    let fresh = root.path().join("new.sqlite");
    drop(BridgeStore::open_current(&fresh).unwrap());
    assert_eq!(crate::schema_version(&fresh).unwrap(), SCHEMA_VERSION);
    drop(BridgeStore::open_current(&fresh).unwrap());
    let unknown = root.path().join("unversioned.sqlite");
    std::fs::write(&unknown, []).unwrap();
    assert!(BridgeStore::open_current(&unknown).is_err());
}

#[test]
fn bare_peer_reply_namespace_never_authorizes_a_different_actor_or_local_send() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("delegated.sqlite");
    let store = BridgeStore::open(&path).unwrap();
    let question = ChannelMessage {
        from_agent_id: "origin::a1".into(),
        ..rc7_message("question")
    };
    store.create_message(question.clone()).unwrap();
    let request = ClientRequest {
        intent: json!({"operation":"reply","request":{"message":"x"}}),
        ..request("one-key", "oab-panel", "reply")
    };
    let reply = ChannelMessage {
        from_agent_id: "a2".into(),
        to_agent_id: Some(question.from_agent_id.clone()),
        expects_response: Some(false),
        reply_to: Some(question.message_id.clone()),
        ..rc7_message("reply")
    };
    let answer = plain("question", State::Answered);
    let wrong_actor = ChannelMessage {
        from_agent_id: "a3".into(),
        ..reply.clone()
    };
    let wrong_target = ChannelMessage {
        to_agent_id: Some("origin::other".into()),
        ..reply.clone()
    };
    let explicit = ClientRequest {
        intent: json!({"operation":"reply","request":{"message":"x","fromAgentId":"oab-panel"}}),
        ..request.clone()
    };
    for (message, key, route) in [
        (&wrong_actor, &request, None),
        (&wrong_target, &request, None),
        (&reply, &explicit, None),
        (&reply, &request, Some(ReceiptRoute::InboxAllowed)),
    ] {
        let ack = ChannelAck {
            actor_id: message.from_agent_id.clone(),
            ..answer.clone()
        };
        let err = store
            .create_routed_reply_once(message.clone(), ack, route, Some(key))
            .unwrap_err();
        assert!(err.is::<RequestConflict>());
    }
    assert!(store
        .create_routed_message_once(reply.clone(), None, Some(&request))
        .is_err());
    assert_eq!(store.pending_message_ids("rc7-c").unwrap(), ["question"]);
    assert!(store.get_message("reply").unwrap().is_none());
    assert!(store.lookup_request(&request).unwrap().is_none());

    let (_, _, created) = store
        .create_routed_reply_once(reply, answer, None, Some(&request))
        .unwrap();
    assert!(created);
    drop(store);
    let reopened = BridgeStore::open(path).unwrap();
    let same = reopened.lookup_request(&request).unwrap().unwrap();
    assert_eq!(same.message_id, "reply");
    assert_eq!(same.from_agent_id, "a2");
    assert!(reopened.pending_message_ids("rc7-c").unwrap().is_empty());
    assert!(reopened
        .lookup_request(&explicit)
        .unwrap_err()
        .is::<RequestConflict>());
}

#[test]
fn identical_rereport_of_legacy_failed_unknown_and_explicit_unknown() {
    use oab_protocol::compat::DELIVERY_UNKNOWN;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unknown-rereport.sqlite");
    let store = BridgeStore::open(&path).unwrap();
    let msg = ChannelMessage {
        to_agent_id: Some("peer-b::a2".into()),
        ..rc7_message("m-unknown")
    };
    store.create_message(msg.clone()).unwrap();

    // 1. Legacy Failed(delivery_unknown: ...) stored in DB, then re-reported as Unknown.
    let legacy_ack = ChannelAck {
        conversation_id: msg.conversation_id.clone(),
        message_id: msg.message_id.clone(),
        state: State::Failed,
        actor_id: "peer-b::a2".into(),
        actor_type: "peer".into(),
        timestamp: 100,
        detail: Some(format!("{DELIVERY_UNKNOWN} timeout")),
        attempt_count: Some(1),
        refusal: None,
    };
    let (_, created1) = store.add_ack(legacy_ack.clone()).unwrap();
    assert!(created1);

    let rereport_unknown = ChannelAck {
        state: State::Unknown,
        timestamp: 200,
        ..legacy_ack.clone()
    };
    let (saved, created2) = store.add_ack(rereport_unknown.clone()).unwrap();
    assert!(!created2, "re-report of legacy Failed(delivery_unknown:) as Unknown must be idempotent");
    assert_eq!(saved.state, State::Failed);

    // Also via record_routed_ack (the strict commit_ack path):
    let routed = store
        .record_routed_ack(&msg, &rereport_unknown, |_| ReceiptAccess::Accept, |_| {})
        .unwrap();
    let (saved_routed, created_routed) = routed.expect("must not be rejected as Prior::Conflict");
    assert!(!created_routed);
    assert_eq!(saved_routed.state, State::Failed);

    // 2. Explicit Unknown stored in DB, then re-reported as Unknown.
    let msg2 = ChannelMessage {
        to_agent_id: Some("peer-b::a3".into()),
        ..rc7_message("m-unknown-2")
    };
    store.create_message(msg2.clone()).unwrap();
    let explicit_unknown = ChannelAck {
        conversation_id: msg2.conversation_id.clone(),
        message_id: msg2.message_id.clone(),
        state: State::Unknown,
        actor_id: "peer-b::a3".into(),
        actor_type: "peer".into(),
        timestamp: 300,
        detail: Some(format!("{DELIVERY_UNKNOWN} 504")),
        attempt_count: Some(1),
        refusal: None,
    };
    let (_, c1) = store.add_ack(explicit_unknown.clone()).unwrap();
    assert!(c1);
    let (s2, c2) = store
        .record_routed_ack(
            &msg2,
            &ChannelAck {
                timestamp: 400,
                ..explicit_unknown
            },
            |_| ReceiptAccess::Accept,
            |_| {},
        )
        .unwrap()
        .expect("explicit Unknown re-report must succeed idempotently");
    assert!(!c2);
    assert_eq!(s2.state, State::Unknown);
}

#[test]
fn existing_valid_v4_backup_is_not_overwritten_on_migration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mig.sqlite");
    // Create a minimal v4 DB with channel_messages and channel_acks.
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE channel_messages (message_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, created_at INTEGER NOT NULL, payload_json TEXT NOT NULL);
         CREATE TABLE channel_acks (ack_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, message_id TEXT NOT NULL, timestamp INTEGER NOT NULL, payload_json TEXT NOT NULL);
         PRAGMA user_version = 4;",
    )
    .unwrap();
    drop(conn);

    // Pre-create a valid standalone .v4.bak with sentinel data.
    let bak_path = dir.path().join("mig.sqlite.v4.bak");
    let bak_conn = Connection::open(&bak_path).unwrap();
    bak_conn
        .execute_batch(
            "CREATE TABLE sentinel (val TEXT NOT NULL);
             INSERT INTO sentinel VALUES ('preserve-me');
             PRAGMA journal_mode=DELETE;
             PRAGMA user_version = 4;",
        )
        .unwrap();
    drop(bak_conn);
    let original_bytes = std::fs::read(&bak_path).unwrap();

    // Opening with migration (v4 -> v5) must NOT overwrite the existing valid .v4.bak.
    let store = BridgeStore::open(&path).unwrap();
    assert_eq!(schema_version(store.db_path()).unwrap(), SCHEMA_VERSION);
    assert_eq!(std::fs::read(&bak_path).unwrap(), original_bytes);

    // A sibling .v4.<ts>.bak should have been created instead.
    let has_sibling = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.starts_with("mig.sqlite.v4.") && name.ends_with(".bak")
        });
    assert!(has_sibling, "expected a sibling .v4.<ts>.bak backup file");
}

/// 2.4.0 stored no reason. Only the pairs that it locked at their turn limit may
/// open by themselves; every other pause waits for a person.
#[test]
fn v5_pauses_get_their_reason_and_implicit_start_leaves_them_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.sqlite");
    let message = |conv: &str, id: String| ChannelMessage { conversation_id: conv.into(), ..rc7_message(&id) };
    // conversation, multi_turn, max_turns, turn_count, paused, reason after the upgrade
    let rows = [
        ("limit", 1, 2, 2, 1, Some("limit")),
        ("limit-with-a-smaller-request", 1, 20, 2, 1, None),
        ("person", 1, 20, 1, 1, None),
        ("person-on-a-plain-conversation", 0, 20, 0, 1, None),
        ("at-the-limit-but-open", 1, 2, 2, 0, None),
    ];
    {
        let store = BridgeStore::open(&path).unwrap();
        store.exec_raw_batch("ALTER TABLE oab_conversation_controls DROP COLUMN pause_reason; PRAGMA user_version=5;").unwrap();
        for (conv, multi, max, turns, paused, _) in rows {
            store.exec_raw_batch(&format!(
                "INSERT INTO oab_conversation_controls VALUES('{conv}','global',{multi},{max},{turns},{paused},7)"
            )).unwrap();
        }
        put(&store.conn.lock().unwrap(), &message("limit", "old".into()));
    }
    // Leftovers of a killed backup, and files that only look like one.
    let stale = [".oab-backup-hub.sqlite.aB3dE6", ".oab-backup-hub.sqlite.aB3dE6-journal"];
    let kept = [".oab-backup-other.sqlite.aB3dE6", ".oab-backup-hub.sqlite.aB3dE67", ".oab-backup-hub.sqlite.aB-dE6", ".oab-backup-aB3dE6"];
    for name in stale.iter().chain(&kept) {
        std::fs::write(dir.path().join(name), b"x").unwrap();
    }
    let backup = dir.path().join("hub.sqlite.v5.bak");
    let refused = BridgeStore::open_current(&path).err().unwrap();
    assert_eq!(refused.downcast_ref(), Some(&crate::MigrationRequired(5)));
    assert_eq!(schema_version(&path).unwrap(), 5);
    assert!(!backup.exists() && dir.path().join(stale[0]).exists());

    let store = BridgeStore::open(&path).unwrap();
    assert!(stale.iter().all(|name| !dir.path().join(name).exists()));
    assert!(kept.iter().all(|name| dir.path().join(name).exists()));
    assert_eq!(schema_version(&path).unwrap(), SCHEMA_VERSION);
    assert_eq!(schema_version(&backup).unwrap(), 5);
    let old = Connection::open(&backup).unwrap();
    assert_eq!(count(&old, "SELECT count(*) FROM oab_conversation_controls"), rows.len());
    assert!(old.prepare("SELECT pause_reason FROM oab_conversation_controls").is_err());
    assert!(store.get_message("old").unwrap().is_some());
    for (conv, multi, max, turns, paused, reason) in rows {
        let after = store.get_conversation_control(conv, "global").unwrap().unwrap();
        assert_eq!(after, ConversationControlView {
            paused: paused == 1, pause_reason: reason.map(str::to_owned),
            multi_turn: multi == 1, max_turns: max, turn_count: turns,
        }, "{conv}");
        // The new task that the server starts for a plain send.
        store.restart_conversation_turns(conv, "global").unwrap();
        let sent = store.create_message(message(conv, format!("new-{conv}")));
        if paused == 1 && reason.is_none() {
            assert!(sent.unwrap_err().is::<ConversationPaused>(), "{conv}");
            assert!(store.set_conversation_paused(conv, "global", false).unwrap());
            store.create_message(message(conv, format!("new-{conv}"))).unwrap();
        } else {
            sent.unwrap();
        }
    }
}
