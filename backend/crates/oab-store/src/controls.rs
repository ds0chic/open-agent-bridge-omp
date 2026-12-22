//! Whether a conversation may take new messages: its turn count, its pause and
//! who paused it. The transaction that stores a message or a new attempt checks
//! the pause again, so no route can miss it or race with it.
use crate::{now_ms, BridgeStore, ConversationIdentityConflict};
use anyhow::{ensure, Result};
use oab_protocol::compat::ConversationControlView;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::fmt;

const PERSON: &str = "person";
/// The only pause that a new task lifts and that still lets a last answer through.
const LIMIT: &str = "limit";

/// A person paused this conversation, or an older Hub did without a reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationPaused {
    pub conversation_id: String,
    pub identity: String,
}

impl fmt::Display for ConversationPaused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Conversation {} is paused, so nothing was sent. {}",
            self.conversation_id,
            resume_hint(&self.conversation_id, &self.identity)
        )
    }
}

impl std::error::Error for ConversationPaused {}

/// Agents read this too, and they choose conversation IDs. Never print one
/// into a command that a shell would read as more than a plain word.
pub fn resume_hint(conversation_id: &str, identity: &str) -> String {
    let word = |value: &str, name: &str| {
        let plain = value.bytes().all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c));
        if plain && !value.starts_with('-') { value.to_owned() } else { format!("<{name}>") }
    };
    let mut command = format!("oab conversations resume {}", word(conversation_id, "conversationId"));
    if identity != "global" {
        command.push_str(&format!(" --identity {}", word(identity, "identity")));
    }
    let profile = oab_sys::hub::profile_name();
    if profile != oab_sys::hub::DEFAULT_PROFILE {
        command.push_str(&format!(" --profile={profile}"));
    }
    format!("Only a person may resume it, in the panel or with `{command}`. Agents: tell the user, and do not resume it or work around it.")
}

/// Columns of `oab_conversation_controls c` in the order that `read_control` takes.
pub(crate) const CONTROL_COLUMNS: &str =
    "c.paused, c.pause_reason, c.multi_turn, c.max_turns, c.turn_count";

/// None where an outer join found no control row.
pub(crate) fn read_control(
    row: &rusqlite::Row<'_>,
    first: usize,
) -> rusqlite::Result<Option<ConversationControlView>> {
    let Some(paused) = row.get(first)? else { return Ok(None) };
    Ok(Some(ConversationControlView {
        paused,
        pause_reason: row.get(first + 1)?,
        multi_turn: row.get(first + 2)?,
        max_turns: row.get(first + 3)?,
        turn_count: row.get(first + 4)?,
    }))
}

pub(crate) fn control_in(
    conn: &Connection,
    conversation_id: &str,
    identity: &str,
) -> Result<Option<ConversationControlView>> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT {CONTROL_COLUMNS} FROM oab_conversation_controls c
             WHERE c.conversation_id = ?1 AND c.identity = ?2"
        ))?
        .query_row(params![conversation_id, identity], |row| read_control(row, 0))
        .optional()?
        .flatten())
}

/// Refuse while a person's pause, or one of unknown origin, is on.
pub(crate) fn open_control(
    conn: &Connection,
    conversation_id: &str,
    identity: &str,
) -> Result<Option<ConversationControlView>> {
    let control = control_in(conn, conversation_id, identity)?;
    ensure!(
        control.as_ref().is_none_or(|c| !c.paused || c.pause_reason.as_deref() == Some(LIMIT)),
        ConversationPaused {
            conversation_id: conversation_id.to_owned(),
            identity: identity.to_owned(),
        }
    );
    Ok(control)
}

impl BridgeStore {
    pub fn get_conversation_control(
        &self,
        conversation_id: &str,
        identity: &str,
    ) -> Result<Option<ConversationControlView>> {
        self.with_conn(|conn| control_in(conn, conversation_id, identity))
    }

    /// The same, but `ConversationPaused` unless new messages may be admitted.
    pub fn open_conversation_control(
        &self,
        conversation_id: &str,
        identity: &str,
    ) -> Result<Option<ConversationControlView>> {
        self.with_conn(|conn| open_control(conn, conversation_id, identity))
    }

    pub fn upsert_conversation_control(
        &self,
        conversation_id: &str,
        identity: &str,
        multi_turn: bool,
        max_turns: u32,
    ) -> Result<()> {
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
                    "UPDATE oab_conversation_controls
                     SET multi_turn = ?3, max_turns = ?4, updated_at = ?5
                     WHERE conversation_id = ?1 AND identity = ?2",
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
            tx.commit()?;
            Ok(())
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
        let reason = paused.then_some(PERSON);
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let rows = tx.execute(
                "UPDATE oab_conversation_controls
                 SET paused = ?3, pause_reason = ?4, turn_count = 0, updated_at = ?5
                 WHERE conversation_id = ?1 AND identity = ?2",
                params![conversation_id, identity, paused, reason, now],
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
            // Hubs before identities were enforced let two of them share one ID.
            // The ID has one control row, and here it belongs to the other one.
            let owner: Option<String> = tx
                .query_row(
                    "SELECT identity FROM oab_conversation_controls WHERE conversation_id = ?1",
                    [conversation_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(existing_identity) = owner {
                return Err(ConversationIdentityConflict {
                    conversation_id: conversation_id.to_owned(),
                    existing_identity,
                    requested_identity: identity.to_owned(),
                }
                .into());
            }
            tx.execute(
                "INSERT INTO oab_conversation_controls
                 (conversation_id, identity, paused, pause_reason, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![conversation_id, identity, paused, reason, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// The turn limit pauses the conversation, unless a person was faster.
    /// The spent turns stay on record. Returns whether this call paused it.
    pub fn pause_conversation_at_limit(
        &self,
        conversation_id: &str,
        identity: &str,
        max_turns: u32,
    ) -> Result<bool> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE oab_conversation_controls
                 SET paused = 1, pause_reason = ?5, max_turns = ?3, updated_at = ?4
                 WHERE conversation_id = ?1 AND identity = ?2 AND paused = 0 AND turn_count >= ?3",
                params![conversation_id, identity, max_turns, now_ms(), LIMIT],
            )? == 1)
        })
    }

    /// A new task starts as an ordinary conversation: asking back needs
    /// `multiTurn` again, earlier turns no longer count, and a limit pause ends.
    /// Returns whether this call ended one.
    pub fn restart_conversation_turns(&self, conversation_id: &str, identity: &str) -> Result<bool> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let lifted = tx.execute(
                "UPDATE oab_conversation_controls SET paused = 0, pause_reason = NULL
                 WHERE conversation_id = ?1 AND identity = ?2 AND paused = 1 AND pause_reason = ?3",
                params![conversation_id, identity, LIMIT],
            )? == 1;
            tx.execute(
                "UPDATE oab_conversation_controls SET multi_turn = 0, turn_count = 0, updated_at = ?3
                 WHERE conversation_id = ?1 AND identity = ?2 AND paused = 0",
                params![conversation_id, identity, now_ms()],
            )?;
            tx.commit()?;
            Ok(lifted)
        })
    }

    pub fn increment_conversation_turn(&self, conversation_id: &str, identity: &str) -> Result<()> {
        self.with_conn(|conn| {
            let rows = conn.execute(
                "UPDATE oab_conversation_controls
                 SET turn_count = turn_count + 1, updated_at = ?3
                 WHERE conversation_id = ?1 AND identity = ?2",
                params![conversation_id, identity, now_ms()],
            )?;
            ensure!(rows == 1, "missing conversation control record");
            Ok(())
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

        store.upsert_conversation_control("c1", "ns1", true, 5).unwrap();
        let get = || store.get_conversation_control("c1", "ns1").unwrap().unwrap();
        let fresh = ConversationControlView { multi_turn: true, max_turns: 5, ..Default::default() };
        assert_eq!(get(), fresh);
        assert!(store.get_conversation_control("c1", "ns2").unwrap().is_none());
        assert!(store.upsert_conversation_control("c1", "ns2", true, 5).is_err());

        store.increment_conversation_turn("c1", "ns1").unwrap();
        assert_eq!(get().turn_count, 1);

        // A person's pause starts a fresh count. Neither a new task, a higher
        // limit, late turns nor the limit itself changes it into anything else.
        assert!(store.set_conversation_paused("c1", "ns1", true).unwrap());
        assert!(!store.set_conversation_paused("c1", "ns2", false).unwrap());
        assert_eq!(get().turn_count, 0);
        store.increment_conversation_turn("c1", "ns1").unwrap();
        store.upsert_conversation_control("c1", "ns1", true, 1).unwrap();
        assert!(!store.pause_conversation_at_limit("c1", "ns1", 1).unwrap());
        assert!(!store.restart_conversation_turns("c1", "ns1").unwrap());
        assert!(get().paused && get().pause_reason.as_deref() == Some(PERSON));
        let refused = store.open_conversation_control("c1", "ns1").unwrap_err();
        assert!(refused.is::<ConversationPaused>());
        assert!(store.set_conversation_paused("c1", "ns1", false).unwrap());
        assert!(!get().paused && get().pause_reason.is_none() && get().turn_count == 0);

        // A limit pause stays until a new task lifts it.
        assert!(!store.pause_conversation_at_limit("c1", "ns1", 1).unwrap(), "no turn was used");
        store.increment_conversation_turn("c1", "ns1").unwrap();
        assert!(store.pause_conversation_at_limit("c1", "ns1", 1).unwrap());
        assert_eq!(get().pause_reason.as_deref(), Some(LIMIT));
        assert!(store.open_conversation_control("c1", "ns1").is_ok());
        assert!(store.restart_conversation_turns("c1", "ns1").unwrap());
        assert!(!store.restart_conversation_turns("c1", "ns1").unwrap(), "already open");
        assert_eq!(get(), ConversationControlView { max_turns: 1, ..Default::default() });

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

        // An old database can hold one ID in two identities. Only one can have the pause.
        store
            .exec_raw_batch("INSERT INTO channel_messages SELECT 'm3', conversation_id, 2, json_set(payload_json,'$.identity','ns2','$.messageId','m3') FROM channel_messages WHERE message_id='m2'")
            .unwrap();
        for paused in [true, false] {
            let refused = store.set_conversation_paused("c2", "ns2", paused).unwrap_err();
            assert!(refused.is::<ConversationIdentityConflict>(), "{refused:#}");
        }
        assert!(store.get_conversation_control("c2", "ns1").unwrap().unwrap().paused);
    }

    #[test]
    fn the_resume_command_never_repeats_an_unsafe_id() {
        let hint = resume_hint("conv-1:a_b.c", "team");
        assert!(hint.contains("`oab conversations resume conv-1:a_b.c --identity team`"), "{hint}");
        for id in ["x; rm -rf ~", "$(id)", "--all", "a`b"] {
            let hint = resume_hint(id, "global");
            assert!(hint.contains("resume <conversationId>`") && !hint.contains(id), "{hint}");
        }
    }
}
