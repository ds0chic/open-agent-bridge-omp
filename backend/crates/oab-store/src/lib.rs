mod dsh_inbox;
mod message_status;

pub use message_status::{classify_message_status, MessageReceipts};

use anyhow::{Context, Result};
use oab_protocol::compat::{
    ChannelAck, ChannelConversationListEntry, ChannelConversationSnapshot, ChannelDeliveryState,
    ChannelMessage, ClientSessionMetadata,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationIdentityConflict {
    pub conversation_id: String,
    pub existing_identity: String,
    pub requested_identity: String,
}

impl fmt::Display for ConversationIdentityConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Conversation {} belongs to identity `{}` and cannot be written from `{}`.",
            self.conversation_id, self.existing_identity, self.requested_identity
        )
    }
}

impl std::error::Error for ConversationIdentityConflict {}

#[derive(Debug, Clone)]
pub struct DshSessionRecord {
    pub agent_id: String,
    pub kind: String,
    pub name: String,
    pub project: String,
    pub identity: String,
    pub pid: Option<u32>,
    pub host: Option<String>,
    pub status: String,
    pub catalog: Vec<String>,
    pub updated_at: i64,
}

pub struct BridgeStore {
    db_path: PathBuf,
    conn: Mutex<Connection>,
    stable_schema: bool,
}

impl BridgeStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_policy(path.as_ref(), false)
    }

    /// A live cutover has no migration budget. Both generations must use the
    /// established schema and rollback reads the same, current WAL database.
    pub fn open_rollback_compatible(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_policy(path.as_ref(), true)
    }

    /// Read-only preflight of the exact current store before a managed drain.
    pub fn preflight_managed_reopen(&self) -> Result<()> {
        let conn = Connection::open_with_flags(&self.db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(std::time::Duration::from_secs(2))?;
        validate_managed_schema(&conn)
    }

    fn open_with_policy(path: &Path, stable_schema: bool) -> Result<Self> {
        let db_path = path.to_path_buf();
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = open_for_policy(&db_path, stable_schema)?;
        Ok(Self {
            db_path,
            conn: Mutex::new(conn),
            stable_schema,
        })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn exec_raw_batch(&self, sql: &str) -> Result<()> {
        self.with_conn(|conn| Ok(conn.execute_batch(sql)?))
    }

    fn with_conn<T>(&self, mut f: impl FnMut(&Connection) -> Result<T>) -> Result<T> {
        let mut guard = self.conn.lock().expect("store mutex poisoned");
        match f(&guard) {
            Ok(v) => Ok(v),
            Err(e) if e.to_string().to_lowercase().contains("readonly database") => {
                *guard = open_for_policy(&self.db_path, self.stable_schema)?;
                f(&guard)
            }
            Err(e) => Err(e),
        }
    }

    /// Re-registering an existing native session must not reset its idle clock.
    pub fn session_activity(&self, identity: &str, client: &str, sid: &str, initial: i64) -> Result<i64> {
        Ok(self.session_clock(identity, client, sid, initial)?.0)
    }

    /// The second value is the greatest dormant threshold this session passed
    /// since explicit wake. A timestamp correction cannot lower it.
    pub fn session_clock(&self, identity: &str, client: &str, sid: &str, initial: i64) -> Result<(i64, i64)> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO oab_activity(identity,client,session_id,last_activity_at)
                 VALUES(?1,?2,?3,?4)",
                params![identity, client, sid, initial],
            )?;
            Ok(conn.query_row(
                "SELECT last_activity_at, idle_floor_ms FROM oab_activity WHERE identity=?1 AND client=?2 AND session_id=?3",
                params![identity, client, sid],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
    }

    pub fn mark_dormant(&self, identity: &str, client: &str, sid: &str, floor: i64) -> Result<()> {
        self.with_conn(|conn| {
            let rows = conn.execute(
                "UPDATE oab_activity SET idle_floor_ms=MAX(idle_floor_ms,?4)
                 WHERE identity=?1 AND client=?2 AND session_id=?3",
                params![identity, client, sid, floor],
            )?;
            anyhow::ensure!(rows == 1, "missing open-session activity record");
            Ok(())
        })
    }

    /// Explicit reactivation is the only operation allowed to lower the floor.
    /// Use the corrected clock even if it predates the old last_activity_at.
    pub fn reactivate_session(&self, identity: &str, client: &str, sid: &str, now: i64) -> Result<()> {
        self.with_conn(|conn| {
            let rows = conn.execute(
                "UPDATE oab_activity SET idle_floor_ms=0, last_activity_at=?4
                 WHERE identity=?1 AND client=?2 AND session_id=?3",
                params![identity, client, sid, now],
            )?;
            anyhow::ensure!(rows == 1, "missing open-session activity record");
            Ok(())
        })
    }

    pub fn record_activity(&self, identity: &str, client: &str, sid: &str, now: i64) -> Result<()> {
        self.with_conn(|conn| {
            let rows = conn.execute(
                "UPDATE oab_activity SET last_activity_at=MAX(last_activity_at,?4)
                 WHERE identity=?1 AND client=?2 AND session_id=?3 AND idle_floor_ms=0",
                params![identity, client, sid, now],
            )?;
            anyhow::ensure!(rows == 1, "missing open-session activity record");
            Ok(())
        })
    }

    pub fn create_message(&self, msg: ChannelMessage) -> Result<(ChannelMessage, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let req_identity = msg.identity.as_deref().unwrap_or("global");
            let existing: Option<String> = tx
                .query_row(
                    "SELECT payload_json FROM channel_messages WHERE message_id = ?1",
                    params![msg.message_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(raw) = existing {
                let decoded: ChannelMessage = serde_json::from_str(&raw)?;
                let ex_ident = decoded.identity.as_deref().unwrap_or("global");
                if decoded.conversation_id != msg.conversation_id || ex_ident != req_identity {
                    return Err(ConversationIdentityConflict {
                        conversation_id: msg.conversation_id.clone(),
                        existing_identity: ex_ident.to_string(),
                        requested_identity: req_identity.to_string(),
                    }
                    .into());
                }
                tx.commit()?;
                return Ok((decoded, false));
            }
            let head_ident: Option<String> = tx
                .query_row(
                    "SELECT identity FROM channel_heads WHERE conversation_id = ?1",
                    params![msg.conversation_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(existing_identity) = head_ident.filter(|h| h != req_identity) {
                return Err(ConversationIdentityConflict {
                    conversation_id: msg.conversation_id.clone(),
                    existing_identity,
                    requested_identity: req_identity.to_string(),
                }
                .into());
            }
            let raw = serde_json::to_string(&msg)?;
            tx.execute(
                "INSERT INTO channel_messages (message_id, conversation_id, created_at, payload_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![msg.message_id, msg.conversation_id, msg.created_at, raw],
            )?;
            tx.commit()?;
            Ok((msg.clone(), true))
        })
    }

    pub fn create_reply(
        &self,
        reply_msg: ChannelMessage,
        answered_ack: ChannelAck,
    ) -> Result<(ChannelMessage, ChannelAck, bool)> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let req_identity = reply_msg.identity.as_deref().unwrap_or("global");
            let head_ident: Option<String> = tx
                .query_row(
                    "SELECT identity FROM channel_heads WHERE conversation_id = ?1",
                    params![reply_msg.conversation_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(existing_identity) = head_ident.filter(|h| h != req_identity) {
                return Err(ConversationIdentityConflict {
                    conversation_id: reply_msg.conversation_id.clone(),
                    existing_identity,
                    requested_identity: req_identity.to_string(),
                }
                .into());
            }
            let raw = serde_json::to_string(&reply_msg)?;
            tx.execute(
                "INSERT INTO channel_messages (message_id, conversation_id, created_at, payload_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![reply_msg.message_id, reply_msg.conversation_id, reply_msg.created_at, raw],
            )?;
            let (saved_ack, ack_inserted) = insert_ack(&tx, &answered_ack)?;
            tx.commit()?;
            Ok((reply_msg.clone(), saved_ack, ack_inserted))
        })
    }

    pub fn pending_message_ids(&self, conversation_id: &str) -> Result<Vec<String>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT message_id FROM channel_pending WHERE conversation_id = ?1 ORDER BY created_at, message_id",
            )?;
            let ids = stmt
                .query_map([conversation_id], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(ids)
        })
    }

    pub fn get_message(&self, message_id: &str) -> Result<Option<ChannelMessage>> {
        self.with_conn(|conn| {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT payload_json FROM channel_messages WHERE message_id = ?1",
                    params![message_id],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(match raw {
                Some(s) => Some(serde_json::from_str(&s)?),
                None => None,
            })
        })
    }

    pub fn bump_message_attempt(&self, message_id: &str, expected_attempt: u32) -> Result<Option<ChannelMessage>> {
        self.bump_message_attempt_at(message_id, expected_attempt, now_ms())
    }

    pub fn bump_message_attempt_at(
        &self,
        message_id: &str,
        expected_attempt: u32,
        now: i64,
    ) -> Result<Option<ChannelMessage>> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let raw: Option<String> = tx
                .query_row(
                    "SELECT payload_json FROM channel_messages WHERE message_id = ?1",
                    params![message_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(raw) = raw else {
                return Ok(None);
            };
            let mut msg: ChannelMessage = serde_json::from_str(&raw)?;
            if msg.attempt_count.unwrap_or(1) != expected_attempt {
                return Ok(None);
            }
            msg.attempt_count = Some(expected_attempt + 1);
            if msg.expires_at.is_some() {
                msg.expires_at = Some(now + 300_000);
            }
            let next = serde_json::to_string(&msg)?;
            let changed = tx.execute(
                "UPDATE channel_messages SET payload_json = ?1 WHERE message_id = ?2 AND payload_json = ?3
                 AND NOT EXISTS (SELECT 1 FROM channel_acks WHERE message_id = ?2
                 AND json_extract(payload_json, '$.state') IN ('answered','displayed_to_client'))",
                params![next, message_id, raw],
            )?;
            if changed == 1 {
                tx.commit()?;
                Ok(Some(msg))
            } else {
                Ok(None)
            }
        })
    }

    pub fn add_ack(&self, ack: ChannelAck) -> Result<(ChannelAck, bool)> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let result = insert_ack(&tx, &ack)?;
            tx.commit()?;
            Ok(result)
        })
    }

    pub fn suppress_conversation(&self, conversation_id: &str) -> Result<bool> {
        self.with_conn(|conn| {
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM channel_messages WHERE conversation_id = ?1 LIMIT 1",
                    params![conversation_id],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_none() {
                return Ok(false);
            }
            conn.execute(
                "INSERT OR REPLACE INTO channel_suppressed_conversations (conversation_id, suppressed_at)
                 VALUES (?1, ?2)",
                params![conversation_id, now_ms()],
            )?;
            Ok(true)
        })
    }

    pub fn revive_conversation(&self, conversation_id: &str) -> Result<bool> {
        self.with_conn(|conn| {
            let n = conn.execute(
                "DELETE FROM channel_suppressed_conversations WHERE conversation_id = ?1",
                params![conversation_id],
            )?;
            Ok(n > 0)
        })
    }

    pub fn count_suppressed_conversations(&self) -> Result<usize> {
        self.with_conn(|conn| {
            let cnt: i64 = conn.query_row(
                "SELECT COUNT(*) FROM channel_suppressed_conversations",
                [],
                |row| row.get(0),
            )?;
            Ok(cnt.max(0) as usize)
        })
    }

    pub fn get_conversation(&self, conversation_id: &str) -> Result<Option<ChannelConversationSnapshot>> {
        self.get_conversation_ex(conversation_id, false)
    }

    pub fn get_conversation_ex(
        &self,
        conversation_id: &str,
        include_suppressed: bool,
    ) -> Result<Option<ChannelConversationSnapshot>> {
        self.with_conn(|conn| {
            if !include_suppressed {
                let suppressed: Option<i64> = conn
                    .query_row(
                        "SELECT suppressed_at FROM channel_suppressed_conversations WHERE conversation_id = ?1",
                        params![conversation_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if suppressed.is_some() {
                    return Ok(None);
                }
            }

            let messages = payloads(conn,
                "SELECT message_id, payload_json FROM channel_messages WHERE conversation_id = ?1 ORDER BY created_at, rowid",
                params![conversation_id])?;
            if messages.is_empty() {
                return Ok(None);
            }

            let acknowledgements = payloads(conn,
                "SELECT ack_id, payload_json FROM channel_acks WHERE conversation_id = ?1 ORDER BY timestamp, rowid",
                params![conversation_id])?;

            Ok(Some(ChannelConversationSnapshot {
                conversation_id: conversation_id.to_string(),
                messages,
                acknowledgements,
            }))
        })
    }

    pub fn get_conversation_by_message_id(
        &self,
        message_id: &str,
    ) -> Result<Option<ChannelConversationSnapshot>> {
        let Some(msg) = self.get_message(message_id)? else {
            return Ok(None);
        };
        self.get_conversation(&msg.conversation_id)
    }

    pub fn list_conversations(&self, pending_only: bool) -> Result<Vec<ChannelConversationListEntry>> {
        self.list_conversations_ex(pending_only, false)
    }

    pub fn list_conversations_ex(
        &self,
        pending_only: bool,
        include_suppressed: bool,
    ) -> Result<Vec<ChannelConversationListEntry>> {
        self.conversation_page(None, None, pending_only, include_suppressed, u32::MAX, 0)
    }

    pub fn conversation_page(&self, identity: Option<&str>, agent: Option<&str>, pending_only: bool,
        include_suppressed: bool, limit: u32, offset: u32) -> Result<Vec<ChannelConversationListEntry>> {
        self.with_conn(|conn| {
            let mut sql = String::from("SELECT m.message_id, m.payload_json, s.conversation_id IS NOT NULL,
                (SELECT a.payload_json FROM channel_acks a WHERE a.message_id=h.message_id AND
                 coalesce(json_extract(a.payload_json,'$.attemptCount'),1)=coalesce(CASE WHEN json_valid(m.payload_json) THEN json_extract(m.payload_json,'$.attemptCount') END,1)
                 ORDER BY a.timestamp DESC, a.rowid DESC LIMIT 1)
                FROM channel_heads h JOIN channel_messages m ON m.message_id=h.message_id
                LEFT JOIN channel_suppressed_conversations s ON s.conversation_id=h.conversation_id WHERE 1");
            if identity.is_some() { sql.push_str(" AND h.identity=?1"); }
            if agent.is_some() { sql.push_str(" AND (h.sender=?2 OR h.recipient IS NULL OR h.recipient=?2)"); }
            if pending_only || !include_suppressed { sql.push_str(" AND s.conversation_id IS NULL"); }
            if pending_only { sql.push_str(" AND EXISTS(SELECT 1 FROM channel_pending p WHERE p.conversation_id=h.conversation_id)"); }
            sql.push_str(" ORDER BY h.created_at DESC, h.conversation_id LIMIT ?3 OFFSET ?4");
            let mut stmt = conn.prepare_cached(&sql)?;
            let mut rows = stmt.query(params![identity, agent, limit, offset])?;
            let mut pending = conn.prepare_cached("SELECT message_id FROM channel_pending WHERE conversation_id=?1 ORDER BY created_at,message_id")?;
            let now = now_ms();
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                let last: ChannelMessage = serde_json::from_str(&row.get::<_, String>(1)?)
                    .with_context(|| format!("Invalid payload in row {id}"))?;
                let archived: bool = row.get(2)?;
                let ack = row.get::<_, Option<String>>(3)?.map(|raw| serde_json::from_str::<ChannelAck>(&raw)).transpose()?;
                let last_ack_state = ack.map(|a| a.state);
                let pending_ids = pending.query_map([&last.conversation_id], |r| r.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
                let pending_reply = !pending_ids.is_empty();
                let expired = last.expires_at.is_some_and(|exp| now > exp);
                let status = if archived { "archived" } else { match last_ack_state {
                    Some(ChannelDeliveryState::Failed) => "failed",
                    Some(ChannelDeliveryState::Answered) => "answered",
                    _ if expired && pending_reply => "expired",
                    _ if pending_reply => "pending", _ => "active",
                }};
                entries.push(ChannelConversationListEntry { conversation_id: last.conversation_id.clone(), last_message: last,
                    pending_reply, expired, last_ack_state, pending_count: Some(pending_ids.len()),
                    pending_message_ids: Some(pending_ids), status: Some(status.into()), suppressed: archived.then_some(true) });
            }
            Ok(entries)
        })
    }

    pub fn inbox_counts(&self, identity: &str) -> Result<(usize, usize)> {
        self.with_conn(|conn| Ok(conn.query_row("SELECT
            count(*) FILTER (WHERE s.conversation_id IS NULL AND EXISTS(SELECT 1 FROM channel_pending p WHERE p.conversation_id=h.conversation_id)),
            count(s.conversation_id) FROM channel_heads h LEFT JOIN channel_suppressed_conversations s USING(conversation_id)
            WHERE h.identity=?1", [identity], |r| Ok((r.get(0)?, r.get(1)?)))?))
    }

    pub fn upsert_client_session_metadata(
        &self,
        client: &str,
        identity: &str,
        session_id: &str,
        name: Option<&str>,
        remarks: Option<&str>,
    ) -> Result<ClientSessionMetadata> {
        let updated_at = now_ms();
        self.with_conn(|conn| Ok(conn.query_row(
            "INSERT INTO client_sessions (client, identity, session_id, name, remarks, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(client, identity, session_id) DO UPDATE SET
               name = coalesce(excluded.name, client_sessions.name),
               remarks = coalesce(excluded.remarks, client_sessions.remarks),
               updated_at = excluded.updated_at
             RETURNING name, remarks",
            params![client, identity, session_id, name, remarks, updated_at],
            |row| Ok(ClientSessionMetadata {
                client: client.to_string(),
                identity: identity.to_string(),
                session_id: session_id.to_string(),
                name: row.get(0)?,
                remarks: row.get(1)?,
                updated_at,
            }),
        )?))
    }

    /// Identities under which a native session has ever registered (RC-5 ownership).
    pub fn session_identities(&self, session_id: &str) -> Result<Vec<String>> {
        self.with_conn(|conn| {
            let mut stmt =
                conn.prepare("SELECT DISTINCT identity FROM client_sessions WHERE session_id = ?1")?;
            let ids = stmt
                .query_map(params![session_id], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(ids)
        })
    }

    pub fn get_client_session_metadata(
        &self,
        client: &str,
        identity: &str,
        session_id: &str,
    ) -> Result<Option<ClientSessionMetadata>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT client, identity, session_id, name, remarks, updated_at
                 FROM client_sessions
                 WHERE client = ?1 AND identity = ?2 AND session_id = ?3",
                params![client, identity, session_id],
                |row| {
                    Ok(ClientSessionMetadata {
                        client: row.get(0)?,
                        identity: row.get(1)?,
                        session_id: row.get(2)?,
                        name: row.get(3)?,
                        remarks: row.get(4)?,
                        updated_at: row.get(5)?,
                    })
                },
            )
            .optional()
            .map_err(Into::into)
        })
    }

    pub fn upsert_dsh_session(&self, rec: &DshSessionRecord) -> Result<()> {
        let catalog_json = serde_json::to_string(&rec.catalog)?;
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO dsh_sessions (agent_id, kind, name, project, identity, pid, host, status, catalog_json, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(agent_id) DO UPDATE SET
                   kind = excluded.kind,
                   name = excluded.name,
                   project = excluded.project,
                   identity = excluded.identity,
                   pid = excluded.pid,
                   host = excluded.host,
                   status = excluded.status,
                   catalog_json = excluded.catalog_json,
                   updated_at = excluded.updated_at",
                params![
                    rec.agent_id,
                    rec.kind,
                    rec.name,
                    rec.project,
                    rec.identity,
                    rec.pid.map(|p| p as i64),
                    rec.host,
                    rec.status,
                    catalog_json,
                    rec.updated_at
                ],
            )?;
            Ok(())
        })
    }

    pub fn known_dsh_session(&self, target: &str) -> Result<bool> {
        self.with_conn(|conn| Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM dsh_sessions WHERE agent_id=?1)", [target], |r| r.get(0))?))
    }

    pub fn expire_due(&self, now: i64) -> Result<Vec<ChannelAck>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let due: Vec<ChannelMessage> = payloads(&tx,
                "SELECT m.message_id, m.payload_json FROM channel_pending p JOIN channel_messages m USING(message_id)
                 WHERE p.due < ?1 AND NOT EXISTS (SELECT 1 FROM channel_suppressed_conversations s WHERE s.conversation_id=p.conversation_id)",
                [now])?;
            let mut saved = Vec::with_capacity(due.len());
            for m in due {
                let ack = ChannelAck { conversation_id: m.conversation_id, message_id: m.message_id,
                    state: ChannelDeliveryState::Failed, actor_id: "registry".into(), actor_type: "registry".into(),
                    timestamp: now, detail: Some("Expired without reply".into()), attempt_count: m.attempt_count };
                if insert_ack(&tx, &ack)?.1 { saved.push(ack); }
            }
            tx.commit()?;
            Ok(saved)
        })
    }
}

fn payloads<T: serde::de::DeserializeOwned>(conn: &Connection, sql: &str, args: impl rusqlite::Params) -> Result<Vec<T>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(args)?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let raw: String = row.get(1).with_context(|| format!("Reading row {id}"))?;
        result.push(serde_json::from_str(&raw).with_context(|| format!("Invalid payload in row {id}"))?);
    }
    Ok(result)
}

fn ack_key(ack: &ChannelAck) -> serde_json::Result<String> {
    serde_json::to_string(&(&ack.message_id, &ack.state, ack.attempt_count.unwrap_or(1), &ack.actor_id, &ack.actor_type))
}

fn insert_ack(conn: &Connection, ack: &ChannelAck) -> Result<(ChannelAck, bool)> {
    let key = ack_key(ack)?;
    let existing: Option<String> = conn.query_row(
        "SELECT a.payload_json FROM channel_ack_dedup d JOIN channel_acks a USING(ack_id) WHERE d.dedup_key=?1",
        [&key], |row| row.get(0)).optional()?;
    if let Some(raw) = existing { return Ok((serde_json::from_str(&raw)?, false)); }
    let id = Uuid::new_v4().to_string();
    conn.execute("INSERT INTO channel_acks (ack_id, conversation_id, message_id, timestamp, payload_json)
                  VALUES (?1, ?2, ?3, ?4, ?5)", params![id, ack.conversation_id, ack.message_id, ack.timestamp, serde_json::to_string(ack)?])?;
    conn.execute("INSERT INTO channel_ack_dedup (dedup_key, ack_id, conversation_id) VALUES (?1, ?2, ?3)",
                 params![key, id, ack.conversation_id])?;
    Ok((ack.clone(), true))
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// Additive and ignored by pre-lifecycle V2 binaries. Keep the existing
// user_version for rollback; install on current databases as well as upgrades.
const ACTIVITY_DDL: &str = "
        -- Only a high-water mark, not an offline session catalog. Never used to
        -- register, launch, discover or reconnect an agent.
        CREATE TABLE IF NOT EXISTS oab_activity (
          identity TEXT NOT NULL,
          client TEXT NOT NULL,
          session_id TEXT NOT NULL,
          last_activity_at INTEGER NOT NULL,
          idle_floor_ms INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY (identity, client, session_id)
        );";

fn validate_managed_schema(conn: &Connection) -> Result<()> {
    let version: u32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    let wal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    anyhow::ensure!(version == 2 && wal.eq_ignore_ascii_case("wal"),
        "managed Hub requires schema 2 in WAL mode; no migration was applied");

    // Preparing the queries checks actual column/view availability without
    // scanning messages or modifying live data.
    for (kind, name, columns) in [
        ("table", "channel_messages", "message_id, conversation_id, created_at, payload_json"),
        ("table", "channel_acks", "ack_id, conversation_id, message_id, timestamp, payload_json"),
        ("table", "channel_suppressed_conversations", "conversation_id, suppressed_at"),
        ("table", "channel_ack_dedup", "dedup_key, ack_id, conversation_id"),
        ("table", "client_sessions", "client, identity, session_id, name, remarks, updated_at"),
        ("table", "dsh_sessions", "agent_id, kind, name, project, identity, pid, host, status, catalog_json, updated_at"),
        ("table", "dsh_inbox_reads", "identity, agent_id, message_id"),
        ("table", "channel_heads", "conversation_id, message_id, seq, created_at, identity, sender, recipient"),
        ("table", "channel_pending", "message_id, conversation_id, created_at, attempt, due"),
        ("table", "oab_activity", "identity, client, session_id, last_activity_at, idle_floor_ms"),
        ("view", "oab_heads_source", "conversation_id, message_id, seq, created_at, identity, sender, recipient"),
        ("view", "oab_pending_source", "message_id, conversation_id, created_at, attempt, due"),
        ("trigger", "oab_message_added", ""),
        ("trigger", "oab_message_retried", ""),
        ("trigger", "oab_ack_added", ""),
    ] {
        let exists: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type=?1 AND name=?2)",
            params![kind, name], |row| row.get(0),
        )?;
        anyhow::ensure!(exists, "managed Hub schema lacks the expected {kind} {name}");
        if !columns.is_empty() {
            conn.prepare(&format!("SELECT {columns} FROM main.{name} LIMIT 0"))
                .with_context(|| format!("managed Hub cannot read required schema object {name}"))?;
        }
    }
    // EXPLAIN compiles the write and the attached triggers but does not write.
    for sql in [
        "EXPLAIN INSERT INTO channel_messages VALUES (?, ?, ?, ?)",
        "EXPLAIN UPDATE channel_messages SET payload_json=? WHERE message_id=?",
        "EXPLAIN INSERT INTO channel_acks VALUES (?, ?, ?, ?, ?)",
        "EXPLAIN INSERT INTO oab_activity VALUES (?, ?, ?, ?, ?) ON CONFLICT(identity,client,session_id) DO NOTHING",
        "EXPLAIN INSERT INTO client_sessions VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(client,identity,session_id) DO NOTHING",
    ] {
        conn.prepare(sql).context("managed Hub schema does not prepare the required writes")?;
    }
    Ok(())
}

fn open_for_policy(path: &Path, stable_schema: bool) -> Result<Connection> {
    if !stable_schema {
        return open_and_init(path);
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    validate_managed_schema(&conn)?;
    Ok(conn)
}

fn open_and_init(path: &Path) -> Result<Connection> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    let version: u32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    anyhow::ensure!(version <= 2, "Unsupported OAB database schema {version} at {}", path.display());
    conn.execute_batch("PRAGMA journal_mode=WAL")?;
    let has_floor = |db: &Connection| db.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('oab_activity') WHERE name='idle_floor_ms')",
        [], |row| row.get::<_,bool>(0),
    );
    if version == 2 && has_floor(&conn)? {
        return Ok(conn);
    }
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let locked_version = tx.query_row("PRAGMA user_version", [], |r| r.get::<_,u32>(0))?;
    anyhow::ensure!(locked_version <= 2, "Unsupported OAB database schema {locked_version} at {}", path.display());
    tx.execute_batch(ACTIVITY_DDL)?;
    // Recheck under the write lock in case two starters race to update the
    // timestamp-only table used by the earlier prototype.
    if !has_floor(&tx)? {
        tx.execute_batch("ALTER TABLE oab_activity ADD COLUMN idle_floor_ms INTEGER NOT NULL DEFAULT 0")?;
    }
    if locked_version == 0 {
    tx.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS channel_messages (
          message_id TEXT PRIMARY KEY,
          conversation_id TEXT NOT NULL,
          created_at INTEGER NOT NULL,
          payload_json TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_channel_messages_conversation
          ON channel_messages (conversation_id, created_at);

        CREATE TABLE IF NOT EXISTS channel_acks (
          ack_id TEXT PRIMARY KEY,
          conversation_id TEXT NOT NULL,
          message_id TEXT NOT NULL,
          timestamp INTEGER NOT NULL,
          payload_json TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_channel_acks_conversation
          ON channel_acks (conversation_id, timestamp);

        CREATE TABLE IF NOT EXISTS channel_suppressed_conversations (
          conversation_id TEXT PRIMARY KEY,
          suppressed_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS channel_ack_dedup (
          dedup_key TEXT PRIMARY KEY NOT NULL,
          ack_id TEXT NOT NULL,
          conversation_id TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS client_sessions (
          client TEXT NOT NULL,
          identity TEXT NOT NULL,
          session_id TEXT NOT NULL,
          name TEXT,
          remarks TEXT,
          updated_at INTEGER NOT NULL,
          PRIMARY KEY (client, identity, session_id)
        );

        CREATE TABLE IF NOT EXISTS dsh_sessions (
          agent_id TEXT PRIMARY KEY,
          kind TEXT NOT NULL,
          name TEXT NOT NULL,
          project TEXT NOT NULL,
          identity TEXT NOT NULL,
          pid INTEGER,
          host TEXT,
          status TEXT NOT NULL,
          catalog_json TEXT NOT NULL,
          updated_at INTEGER NOT NULL
        );
        ",
    )?;
    tx.execute_batch(include_str!("schema_v1.sql"))?;
    let mut stmt = tx.prepare("SELECT ack_id,payload_json FROM channel_acks ORDER BY timestamp,rowid")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let ack: ChannelAck = serde_json::from_str(&row.get::<_,String>(1)?).with_context(|| format!("Invalid ACK {id}"))?;
        tx.execute("INSERT OR IGNORE INTO channel_ack_dedup(dedup_key,ack_id,conversation_id) VALUES (?1,?2,?3)",
            params![ack_key(&ack)?, id, ack.conversation_id])?;
    }
    }
    if locked_version < 2 {
        tx.execute_batch(include_str!("schema_v2.sql"))?;
        tx.pragma_update(None, "user_version", 2)?;
    }
    tx.commit()?;
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{ChannelMessageKind, PRE_NATIVE_FAILURE};

    #[test]
    fn managed_preflight_rejects_missing_compatibility_trigger_without_repairing_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.sqlite");
        let store = BridgeStore::open(&path).unwrap();
        store.preflight_managed_reopen().unwrap();
        store.exec_raw_batch("DROP TRIGGER oab_ack_added").unwrap();
        assert!(store.preflight_managed_reopen().unwrap_err().to_string().contains("oab_ack_added"));
        assert!(BridgeStore::open_rollback_compatible(&path).is_err());
    }

    #[test]
    fn managed_reopen_requires_complete_current_schema_without_migrating() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.sqlite");
        assert!(BridgeStore::open_rollback_compatible(&path).is_err());
        assert!(!path.exists());
        let store = BridgeStore::open(&path).unwrap();
        store.exec_raw_batch("PRAGMA user_version=1").unwrap();
        drop(store);
        assert!(BridgeStore::open_rollback_compatible(&path).is_err());
        let db = Connection::open(&path).unwrap();
        assert_eq!(db.query_row("PRAGMA user_version", [], |row| row.get::<_,u32>(0)).unwrap(), 1);
        drop(db);
        drop(BridgeStore::open(&path).unwrap());
        assert!(BridgeStore::open_rollback_compatible(&path).is_ok());
    }

    #[test]
    fn store_idempotency_suppress_revive_and_status() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("test.sqlite")).unwrap();

        let msg = ChannelMessage {
            conversation_id: "c1".into(),
            message_id: "m1".into(),
            reply_to: None,
            from_agent_id: "a1".into(),
            from_agent_name: Some("claude".into()),
            to_agent_id: Some("a2".into()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: "hello".into(),
            meta: None,
            created_at: 1000,
            expires_at: None,
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(true),
            identity: Some("global".into()),
        };

        let (_, c1) = store.create_message(msg.clone()).unwrap();
        let (_, c2) = store.create_message(msg.clone()).unwrap();
        assert!(c1 && !c2);

        assert!(store.suppress_conversation("c1").unwrap());
        assert_eq!(store.count_suppressed_conversations().unwrap(), 1);
        assert!(store.list_conversations(false).unwrap().is_empty());
        assert_eq!(store.list_conversations_ex(false, true).unwrap().len(), 1);
        assert!(store.revive_conversation("c1").unwrap());
        assert_eq!(store.list_conversations(false).unwrap().len(), 1);

        let ack = ChannelAck {
            conversation_id: "c1".into(),
            message_id: "m1".into(),
            state: ChannelDeliveryState::Failed,
            actor_id: "a2".into(),
            actor_type: "bridge".into(),
            timestamp: 1005,
            detail: Some(format!("{PRE_NATIVE_FAILURE} offline")),
            attempt_count: Some(1),
        };
        store.add_ack(ack).unwrap();
        let snap = store.get_conversation("c1").unwrap().unwrap();
        let status = classify_message_status(&snap, &msg, Some(true), None);
        assert_eq!(status.state, "failed");
        assert!(status.resendable);
    }

    fn rc7_message(mid: &str) -> ChannelMessage {
        ChannelMessage {
            conversation_id: "rc7-c".into(),
            message_id: mid.into(),
            reply_to: None,
            from_agent_id: "a1".into(),
            from_agent_name: None,
            to_agent_id: Some("a2".into()),
            task_id: None,
            kind: ChannelMessageKind::Chat,
            content: "x".into(),
            meta: None,
            created_at: 1000,
            expires_at: None,
            attempt_count: Some(1),
            requires_ack: Some(true),
            expects_response: Some(true),
            identity: Some("global".into()),
        }
    }

    #[test]
    fn scoped_message_receipts_match_the_full_thread_across_attempts() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("receipts.sqlite")).unwrap();
        let mut msg = rc7_message("target");
        msg.attempt_count = Some(2);
        store.create_message(msg.clone()).unwrap();
        store.create_message(rc7_message("unrelated")).unwrap();
        for (id, attempt, state) in [
            ("target", 1, ChannelDeliveryState::DisplayedToClient),
            ("unrelated", 1, ChannelDeliveryState::Answered),
            ("target", 2, ChannelDeliveryState::DeliveredToBridge),
            ("target", 2, ChannelDeliveryState::Failed),
        ] {
            store.add_ack(ChannelAck {
                conversation_id: msg.conversation_id.clone(), message_id: id.into(), state,
                actor_id: "receiver".into(), actor_type: "bridge".into(),
                timestamp: 1001, // ties must preserve insertion order
                detail: Some(format!("{PRE_NATIVE_FAILURE} offline")), attempt_count: Some(attempt),
            }).unwrap();
        }
        let cid = &msg.conversation_id;
        store.suppress_conversation(cid).unwrap();
        let full = store.get_conversation_ex(cid, true).unwrap().unwrap();
        let reference = classify_message_status(&full, &msg, Some(true), None);
        for scope in [None, Some("global")] {
            let receipts = store.message_receipts(cid, "target", scope).unwrap().unwrap();
            assert_eq!(receipts.acknowledgements.len(), 3);
            let status = receipts.status(true, None);
            assert!(status.delivered_earlier && !status.resendable);
            assert_eq!(serde_json::to_value(status).unwrap(), serde_json::to_value(&reference).unwrap());
        }
        assert!(store.message_receipts(cid, "target", Some("other")).unwrap().is_none());
        assert!(store.message_receipts("other", "target", None).unwrap().is_none());
        assert!(store.message_receipts(cid, "missing", None).unwrap().is_none());
    }

    #[test]
    fn create_message_rejects_message_id_reuse_across_identity_or_conversation() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("ownership.sqlite")).unwrap();
        let mut original = rc7_message("r5o-shared-id");
        original.conversation_id = "r5o-owner-conversation".into();
        original.content = "original secret".into();
        store.create_message(original.clone()).unwrap();

        for (conversation_id, identity) in [
            ("r5o-owner-conversation", "r5o-foreign"),
            ("r5o-foreign-conversation", "global"),
        ] {
            let mut duplicate = original.clone();
            duplicate.conversation_id = conversation_id.into();
            duplicate.identity = Some(identity.into());
            duplicate.content = "replacement secret".into();
            let error = store.create_message(duplicate).unwrap_err();
            assert!(
                error.downcast_ref::<ConversationIdentityConflict>().is_some(),
                "unexpected error: {error:#}"
            );
        }

        let stored = store.get_conversation("r5o-owner-conversation").unwrap().unwrap();
        assert_eq!(stored.messages.len(), 1);
        assert_eq!(stored.messages[0].content, "original secret");
        assert!(store.get_conversation("r5o-foreign-conversation").unwrap().is_none());
    }

    /// RC-7 (OPUS-14): an unreadable row is an error that names the row, never skipped.
    #[test]
    fn rc7_unreadable_rows_are_errors_not_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rc7.sqlite");
        let store = BridgeStore::open(&path).unwrap();
        store.create_message(rc7_message("rc7-good")).unwrap();
        let raw = Connection::open(&path).unwrap();
        raw.execute(
            "INSERT INTO channel_messages (message_id, conversation_id, created_at, payload_json)
             VALUES ('rc7-bad', 'rc7-c', 2000, '{not json')",
            [],
        )
        .unwrap();
        let err = store.get_conversation("rc7-c").expect_err("bad message row was skipped");
        assert!(format!("{err:#}").contains("rc7-bad"), "{err:#}");
        let err = store.list_conversations(false).expect_err("bad message row was skipped in the list");
        assert!(format!("{err:#}").contains("rc7-bad"), "{err:#}");

        raw.execute("DELETE FROM channel_messages WHERE message_id = 'rc7-bad'", []).unwrap();
        raw.execute(
            "INSERT INTO channel_acks (ack_id, conversation_id, message_id, timestamp, payload_json)
             VALUES ('rc7-bad-ack', 'rc7-c', 'rc7-good', 3000, '[]')",
            [],
        )
        .unwrap();
        let err = store.message_receipts("rc7-c", "rc7-good", None).unwrap_err();
        assert!(format!("{err:#}").contains("rc7-bad-ack"), "{err:#}");
        let err = store.get_conversation("rc7-c").expect_err("bad ack row was skipped");
        assert!(format!("{err:#}").contains("rc7-bad-ack"), "{err:#}");
    }

    /// RC-7 (OPUS-09): a resend bumps the attempt only from the attempt it classified, so of
    /// two resends that both saw attempt 1 only one goes through.
    #[test]
    fn rc7_attempt_bump_is_compare_and_swap() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("rc7cas.sqlite")).unwrap();
        store.create_message(rc7_message("rc7-cas")).unwrap();
        let first = store.bump_message_attempt("rc7-cas", 1).unwrap();
        assert_eq!(first.and_then(|m| m.attempt_count), Some(2));
        assert!(store.bump_message_attempt("rc7-cas", 1).unwrap().is_none(), "second bump from attempt 1 went through");
        assert_eq!(store.get_message("rc7-cas").unwrap().unwrap().attempt_count, Some(2));
    }

    #[test]
    fn rc10_page_and_pending_follow_retries_and_replies() {
        let root = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(root.path().join("page.sqlite")).unwrap();
        for i in 0..5 {
            let mut m = rc7_message(&format!("m{i}"));
            m.created_at = i;
            m.conversation_id = format!("c{i}");
            store.create_message(m).unwrap();
        }
        let ids = |page: Vec<ChannelConversationListEntry>| page.into_iter().map(|c| c.conversation_id).collect::<Vec<_>>();
        assert_eq!(ids(store.conversation_page(Some("global"), None, true, false, 2, 2).unwrap()), ["c2", "c1"]);
        let mut reply = rc7_message("replied");
        reply.conversation_id = "c2".into();
        reply.reply_to = Some("m2".into());
        reply.expects_response = Some(false);
        store.create_message(reply).unwrap();
        assert_eq!(ids(store.conversation_page(Some("global"), None, true, false, 2, 2).unwrap()), ["c1", "c0"]);
    }

    #[test]
    fn rc11_reopen_backfills_ack_keys_and_refuses_newer_schema() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("legacy.sqlite");
        let store = BridgeStore::open(&path).unwrap();
        let m = rc7_message("legacy");
        store.create_message(m.clone()).unwrap();
        let ack = ChannelAck { conversation_id: m.conversation_id.clone(), message_id: m.message_id,
            state: ChannelDeliveryState::Answered, actor_id: "peer".into(), actor_type: "client".into(),
            timestamp: 17, detail: None, attempt_count: None };
        store.add_ack(ack.clone()).unwrap();
        drop(store);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("DELETE FROM channel_ack_dedup; PRAGMA user_version=0;").unwrap();
        let migrated = BridgeStore::open(&path).unwrap();
        assert!(!migrated.add_ack(ack).unwrap().1);
        assert_eq!(migrated.get_conversation(&m.conversation_id).unwrap().unwrap().acknowledgements.len(),1);
        drop(migrated);
        conn.execute_batch("PRAGMA user_version=999;").unwrap();
        assert!(BridgeStore::open(&path).is_err());
        assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_,i64>(0)).unwrap(),999);
    }

    #[test]
    fn clock_is_added_to_pre_lifecycle_v2_without_changing_messages_or_schema_version() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("existing-v2.sqlite");
        {
            let store = BridgeStore::open(&db).unwrap();
            store.create_message(rc7_message("old-message")).unwrap();
            // Simulate a populated release 2.0.2 database in this temp directory.
            store.exec_raw_batch("DROP TABLE oab_activity").unwrap();
        }
        let store = BridgeStore::open(&db).unwrap();
        assert!(store.get_message("old-message").unwrap().is_some());
        assert_eq!(store.session_activity("ns", "omp", "s", 10).unwrap(), 10);
        store.record_activity("ns", "omp", "s", 30).unwrap();
        store.record_activity("ns", "omp", "s", 20).unwrap();
        drop(store);
        let store = BridgeStore::open(&db).unwrap();
        assert_eq!(store.session_activity("ns", "omp", "s", 99).unwrap(), 30);
        let conn = Connection::open(&db).unwrap();
        assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), 2);
    }

    #[test]
    fn dormant_floor_survives_upgrade_and_only_wake_resets_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("activity.sqlite");
        {
            let store = BridgeStore::open(&db).unwrap();
            store.session_activity("ns", "omp", "s", 100).unwrap();
            store.exec_raw_batch("ALTER TABLE oab_activity DROP COLUMN idle_floor_ms").unwrap();
        }
        let store = BridgeStore::open(&db).unwrap();
        assert_eq!(store.session_clock("ns","omp","s",0).unwrap(), (100,0));
        store.mark_dormant("ns","omp","s",300).unwrap();
        store.mark_dormant("ns","omp","s",200).unwrap();
        assert!(store.record_activity("ns","omp","s",500).is_err());
        drop(store);
        let store = BridgeStore::open(&db).unwrap();
        assert_eq!(store.session_clock("ns","omp","s",0).unwrap(), (100,300));
        store.reactivate_session("ns","omp","s",75).unwrap();
        assert_eq!(store.session_clock("ns","omp","s",0).unwrap(), (75,0));
    }

    #[test]
    fn schema_one_upgrade_preserves_messages_and_private_read_state_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("one.sqlite");
        let store = BridgeStore::open(&path).unwrap();
        let mut shared = rc7_message("shared");
        shared.to_agent_id = None;
        store.create_message(shared.clone()).unwrap();
        drop(store);
        Connection::open(&path).unwrap().execute_batch(
            "DROP TABLE dsh_inbox_reads; DROP INDEX idx_message_inbox; PRAGMA user_version=1;"
        ).unwrap();
        let upgraded = BridgeStore::open(&path).unwrap();
        assert_eq!(upgraded.mark_dsh_read("global", "a2", Some("rc7-c")).unwrap(), 1);
        assert_eq!(upgraded.mark_dsh_read("global", "a2", None).unwrap(), 0);
        drop(upgraded);
        let reopened = BridgeStore::open(&path).unwrap();
        assert!(reopened.dsh_unread("global", "a2", false).unwrap().is_empty());
        assert_eq!(reopened.dsh_unread("global", "a3", true).unwrap()[0].message_id, shared.message_id);
        assert!(reopened.dsh_unread("other", "a3", false).unwrap().is_empty());
        reopened.create_message(rc7_message("next")).unwrap();
        let unread = reopened.dsh_unread("global", "a2", true).unwrap();
        assert_eq!(unread.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(), ["next"]);
    }

    #[test]
    fn r4_opus_10_manual_resend_refreshes_expired_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("opus10.sqlite")).unwrap();
        let mut msg = rc7_message("m-exp-resend");
        msg.created_at = 1_000;
        msg.expires_at = Some(1_100);
        store.create_message(msg.clone()).unwrap();
        store
            .add_ack(ChannelAck {
                conversation_id: msg.conversation_id.clone(),
                message_id: msg.message_id.clone(),
                state: ChannelDeliveryState::Failed,
                actor_id: "a2".into(),
                actor_type: "bridge".into(),
                timestamp: 1_050,
                detail: Some(format!("{PRE_NATIVE_FAILURE} transient disconnect")),
                attempt_count: Some(1),
            })
            .unwrap();

        // At t = 2_000 (past initial 1_100 deadline), manual resend bumps attempt and refreshes due
        let snap = store.get_conversation(&msg.conversation_id).unwrap().unwrap();
        let st = classify_message_status(&snap, &msg, Some(true), None);
        assert!(st.resendable);

        let bumped = store
            .bump_message_attempt_at(&msg.message_id, 1, 2_000)
            .unwrap()
            .expect("attempt bumped");
        assert_eq!(bumped.attempt_count, Some(2));
        assert_eq!(bumped.expires_at, Some(302_000));

        // Expiry sweep before the refreshed deadline must NOT kill attempt 2
        assert!(store.expire_due(2_500).unwrap().is_empty());
        assert_eq!(store.pending_message_ids(&msg.conversation_id).unwrap(), [msg.message_id.as_str()]);

        // Sweep after the refreshed deadline expires attempt 2 cleanly once
        let expired = store.expire_due(302_001).unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].attempt_count, Some(2));
    }

    #[test]
    fn r4_r3_02_and_ast_02_atomic_reply_and_identity_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("r4-atomic.sqlite")).unwrap();
        let mut q = rc7_message("q-1");
        q.identity = Some("team-a".into());
        store.create_message(q.clone()).unwrap();
        assert_eq!(store.pending_message_ids(&q.conversation_id).unwrap(), ["q-1"]);

        // Cross-identity write into same conversationId fails with ConversationIdentityConflict
        let mut intrude = rc7_message("q-intrude");
        intrude.conversation_id = q.conversation_id.clone();
        intrude.identity = Some("team-b".into());
        let err = store.create_message(intrude).unwrap_err();
        assert!(err.downcast_ref::<ConversationIdentityConflict>().is_some(), "{err:#}");

        // Atomic reply commits reply message, clears pending, and writes Answered ACK together
        let mut reply = rc7_message("r-1");
        reply.from_agent_id = "a2".into();
        reply.to_agent_id = Some("a1".into());
        reply.reply_to = Some("q-1".into());
        reply.expects_response = Some(false);
        reply.identity = Some("team-a".into());
        let ack = ChannelAck {
            conversation_id: q.conversation_id.clone(),
            message_id: "q-1".into(),
            state: ChannelDeliveryState::Answered,
            actor_id: "a2".into(),
            actor_type: "client".into(),
            timestamp: 2_000,
            detail: Some("replied".into()),
            attempt_count: Some(1),
        };
        let (_, _, created) = store.create_reply(reply, ack).unwrap();
        assert!(created);
        assert!(store.pending_message_ids(&q.conversation_id).unwrap().is_empty());
        let snap = store.get_conversation(&q.conversation_id).unwrap().unwrap();
        assert_eq!(snap.messages.len(), 2);
        assert!(snap.acknowledgements.iter().any(|a| a.message_id == "q-1" && a.state == ChannelDeliveryState::Answered));
    }
}
