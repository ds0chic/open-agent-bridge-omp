use crate::{now_ms, BridgeStore, ConversationIdentityConflict};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConversationControl {
    pub conversation_id: String,
    pub identity: String,
    pub multi_turn: bool,
    pub max_turns: u32,
    pub turn_count: u32,
    pub paused: bool,
    pub updated_at: i64,
}

impl ConversationControl {
    /// The turn limit paused this conversation, not a person: a manual pause
    /// clears the count.
    pub fn at_limit(&self) -> bool {
        self.multi_turn && self.turn_count >= self.max_turns
    }
}

/// `paused` after a write that ends a limit pause. A manual pause has no turns on it.
const LIFT_LIMIT_PAUSE: &str = "CASE WHEN turn_count >= max_turns THEN 0 ELSE paused END";

fn read_control_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConversationControl> {
    Ok(ConversationControl {
        conversation_id: row.get(0)?,
        identity: row.get(1)?,
        multi_turn: row.get::<_, i64>(2)? != 0,
        max_turns: row.get::<_, i64>(3)?.max(1) as u32,
        turn_count: row.get::<_, i64>(4)?.max(0) as u32,
        paused: row.get::<_, i64>(5)? != 0,
        updated_at: row.get(6)?,
    })
}

fn select_control_in(
    tx: &Transaction<'_>,
    conversation_id: &str,
    identity: &str,
) -> Result<Option<ConversationControl>> {
    Ok(tx
        .query_row(
            "SELECT conversation_id, identity, multi_turn, max_turns, turn_count, paused, updated_at
             FROM oab_conversation_controls
             WHERE conversation_id = ?1 AND identity = ?2",
            params![conversation_id, identity],
            read_control_row,
        )
        .optional()?)
}

impl BridgeStore {
    pub fn get_conversation_control(
        &self,
        conversation_id: &str,
        identity: &str,
    ) -> Result<Option<ConversationControl>> {
        self.with_conn(|conn| {
            Ok(conn
                .query_row(
                    "SELECT conversation_id, identity, multi_turn, max_turns, turn_count, paused, updated_at
                     FROM oab_conversation_controls
                     WHERE conversation_id = ?1 AND identity = ?2",
                    params![conversation_id, identity],
                    read_control_row,
                )
                .optional()?)
        })
    }

    pub fn upsert_conversation_control(
        &self,
        conversation_id: &str,
        identity: &str,
        multi_turn: bool,
        max_turns: u32,
    ) -> Result<ConversationControl> {
        let clamped_max = max_turns.clamp(1, 200);
        let now = now_ms();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let existing_ident: Option<String> = tx
                .query_row(
                    "SELECT identity FROM oab_conversation_controls WHERE conversation_id = ?1",
                    params![conversation_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(existing) = existing_ident {
                if existing != identity {
                    return Err(ConversationIdentityConflict {
                        conversation_id: conversation_id.to_owned(),
                        existing_identity: existing,
                        requested_identity: identity.to_owned(),
                    }
                    .into());
                }
                tx.execute(
                    &format!(
                        "UPDATE oab_conversation_controls
                         SET multi_turn = ?3, max_turns = ?4, updated_at = ?5
                         WHERE conversation_id = ?1 AND identity = ?2"
                    ),
                    params![
                        conversation_id,
                        identity,
                        i64::from(multi_turn),
                        i64::from(clamped_max),
                        now
                    ],
                )?;
            } else {
                let msg_ident: Option<String> = tx
                    .query_row(
                        "SELECT COALESCE(json_extract(payload_json, '$.identity'), 'global') FROM channel_messages WHERE conversation_id = ?1 LIMIT 1",
                        params![conversation_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if let Some(existing) = msg_ident {
                    if existing != identity {
                        return Err(ConversationIdentityConflict {
                            conversation_id: conversation_id.to_owned(),
                            existing_identity: existing,
                            requested_identity: identity.to_owned(),
                        }
                        .into());
                    }
                }
                tx.execute(
                    "INSERT INTO oab_conversation_controls
                     (conversation_id, identity, multi_turn, max_turns, turn_count, paused, updated_at)
                     VALUES (?1, ?2, ?3, ?4, 0, 0, ?5)",
                    params![
                        conversation_id,
                        identity,
                        i64::from(multi_turn),
                        i64::from(clamped_max),
                        now
                    ],
                )?;
            }
            let ctrl = select_control_in(&tx, conversation_id, identity)?
                .ok_or_else(|| anyhow::anyhow!("failed to reload conversation control"))?;
            tx.commit()?;
            Ok(ctrl)
        })
    }

    /// A person pauses or resumes. Either way the next exchange has its full
    /// number of turns, or a resumed conversation would stop at its next message.
    pub fn set_conversation_paused(
        &self,
        conversation_id: &str,
        identity: &str,
        paused: bool,
    ) -> Result<bool> {
        let now = now_ms();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let rows = tx.execute(
                "UPDATE oab_conversation_controls
                 SET paused = ?3, turn_count = 0, updated_at = ?4
                 WHERE conversation_id = ?1 AND identity = ?2",
                params![conversation_id, identity, i64::from(paused), now],
            )?;
            if rows == 1 {
                tx.commit()?;
                return Ok(true);
            }
            let exists_in_identity: bool = tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM channel_messages
                    WHERE conversation_id = ?1 AND COALESCE(json_extract(payload_json, '$.identity'), 'global') = ?2
                )",
                params![conversation_id, identity],
                |row| row.get(0),
            )?;
            if !exists_in_identity {
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO oab_conversation_controls
                 (conversation_id, identity, multi_turn, max_turns, turn_count, paused, updated_at)
                 VALUES (?1, ?2, 0, 20, 0, ?3, ?4)",
                params![conversation_id, identity, i64::from(paused), now],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// The turn limit pauses the conversation. The spent turns stay on record.
    pub fn pause_conversation_at_limit(
        &self,
        conversation_id: &str,
        identity: &str,
        max_turns: u32,
    ) -> Result<()> {
        let now = now_ms();
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE oab_conversation_controls
                 SET paused = 1, max_turns = ?3, updated_at = ?4
                 WHERE conversation_id = ?1 AND identity = ?2 AND turn_count >= ?3",
                params![conversation_id, identity, i64::from(max_turns), now],
            )?;
            Ok(())
        })
    }

    /// A new task starts as an ordinary conversation: asking back needs
    /// `multiTurn` again, earlier turns no longer count, and a limit pause ends.
    pub fn restart_conversation_turns(&self, conversation_id: &str, identity: &str) -> Result<()> {
        let now = now_ms();
        self.with_conn(|conn| {
            conn.execute(
                &format!(
                    "UPDATE oab_conversation_controls
                     SET multi_turn = 0, turn_count = 0, updated_at = ?3, paused = {LIFT_LIMIT_PAUSE}
                     WHERE conversation_id = ?1 AND identity = ?2"
                ),
                params![conversation_id, identity, now],
            )?;
            Ok(())
        })
    }

    /// A pause that lands while a message is on its way keeps its count, or the
    /// late turn would make a person's pause look like a limit pause.
    pub fn increment_conversation_turn(
        &self,
        conversation_id: &str,
        identity: &str,
    ) -> Result<ConversationControl> {
        let now = now_ms();
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let rows = tx.execute(
                "UPDATE oab_conversation_controls
                 SET turn_count = turn_count + (paused = 0), updated_at = ?3
                 WHERE conversation_id = ?1 AND identity = ?2",
                params![conversation_id, identity, now],
            )?;
            anyhow::ensure!(rows == 1, "missing conversation control record");
            let ctrl = select_control_in(&tx, conversation_id, identity)?
                .ok_or_else(|| anyhow::anyhow!("missing conversation control record"))?;
            tx.commit()?;
            Ok(ctrl)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{ChannelMessage, ChannelMessageKind};

    fn test_store() -> (BridgeStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("controls.sqlite")).unwrap();
        (store, dir)
    }

    #[test]
    fn conversation_controls_lifecycle_and_identity_scoping() {
        let (store, _dir) = test_store();
        assert!(store.get_conversation_control("c1", "ns1").unwrap().is_none());
        assert!(!store.set_conversation_paused("c1", "ns1", true).unwrap());

        let ctrl = store.upsert_conversation_control("c1", "ns1", true, 5).unwrap();
        assert!(ctrl.multi_turn);
        assert_eq!(ctrl.max_turns, 5);
        assert_eq!(ctrl.turn_count, 0);
        assert!(!ctrl.paused);

        assert!(store.get_conversation_control("c1", "ns2").unwrap().is_none());
        assert!(store.upsert_conversation_control("c1", "ns2", true, 5).is_err());

        let inc = store.increment_conversation_turn("c1", "ns1").unwrap();
        assert_eq!(inc.turn_count, 1);

        assert!(store.set_conversation_paused("c1", "ns1", true).unwrap());
        assert!(!store.set_conversation_paused("c1", "ns2", false).unwrap());
        assert!(store.get_conversation_control("c1", "ns1").unwrap().unwrap().paused);

        assert!(store.set_conversation_paused("c1", "ns1", false).unwrap());
        assert!(!store.get_conversation_control("c1", "ns1").unwrap().unwrap().paused);

        // A person's pause or resume starts a fresh count, and no new task lifts the pause.
        assert_eq!(store.get_conversation_control("c1", "ns1").unwrap().unwrap().turn_count, 0);
        store.set_conversation_paused("c1", "ns1", true).unwrap();
        assert_eq!(store.increment_conversation_turn("c1", "ns1").unwrap().turn_count, 0);
        store.restart_conversation_turns("c1", "ns1").unwrap();
        assert!(store.upsert_conversation_control("c1", "ns1", true, 1).unwrap().paused);
        store.set_conversation_paused("c1", "ns1", false).unwrap();

        // A limit pause keeps its count until a new task lifts it.
        store.increment_conversation_turn("c1", "ns1").unwrap();
        store.pause_conversation_at_limit("c1", "ns1", 1).unwrap();
        let limited = store.get_conversation_control("c1", "ns1").unwrap().unwrap();
        assert!(limited.paused && limited.at_limit());
        store.restart_conversation_turns("c1", "ns1").unwrap();
        let lifted = store.get_conversation_control("c1", "ns1").unwrap().unwrap();
        assert!(!lifted.paused && !lifted.multi_turn && lifted.turn_count == 0);

        // Existing message conversation without control row can be paused in its own identity
        store
            .create_message(ChannelMessage {
                conversation_id: "c2".into(),
                message_id: "m2".into(),
                reply_to: None,
                from_agent_id: "a".into(),
                from_agent_name: None,
                to_agent_id: Some("b".into()),
                task_id: None,
                kind: ChannelMessageKind::Chat,
                content: "hi".into(),
                meta: None,
                created_at: 1,
                expires_at: None,
                attempt_count: Some(1),
                requires_ack: Some(true),
                expects_response: Some(false),
                identity: Some("ns1".into()),
            })
            .unwrap();
        assert!(!store.set_conversation_paused("c2", "ns2", true).unwrap());
        assert!(store.set_conversation_paused("c2", "ns1", true).unwrap());
        let c2 = store.get_conversation_control("c2", "ns1").unwrap().unwrap();
        assert!(c2.paused);
        assert!(!c2.multi_turn);
    }
}
