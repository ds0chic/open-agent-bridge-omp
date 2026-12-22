mod controls;
mod dsh_inbox;
pub use dsh_inbox::DSH_INBOX_LIMIT;
mod migration;
mod requests;
mod receipts;
mod message_status;

pub use controls::{resume_hint, ConversationPaused};
pub use message_status::{classify_message_status, compute_message_status, MessageReceipts};
pub use migration::{schema_version, MigrationRequired, SCHEMA_VERSION};
pub use requests::{ClientRequest, DeliveryBinding, RequestConflict, CLIENT_REQUEST_RETENTION_MS};
use receipts::{ack_key, insert_receipt};

use anyhow::{Context, Result};
use oab_protocol::compat::{
    ChannelAck, ChannelConversationListEntry,
    ChannelConversationSnapshot, ChannelDeliveryState, ChannelMessage, ClientSessionMetadata,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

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

/// One server-selected route is used for both admission and dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReceiptRoute {
    NativeOnly,
    InboxAllowed,
}

pub enum ReceiptAccess {
    Accept,
    ExistingOnly,
    Refuse,
}

// Storage envelope only. Never deserialize this type from an API request or
// serialize it to a caller. In particular, public message.meta is unrelated.
#[derive(serde::Serialize, serde::Deserialize)]
struct StoredMessage<M> {
    #[serde(rename = "_oabRouteV1", default, skip_serializing_if = "Option::is_none")]
    admission: Option<(u32, ReceiptRoute)>,
    #[serde(flatten)]
    message: M,
}

fn message_payload(msg: &ChannelMessage, route: Option<ReceiptRoute>) -> Result<String> {
    let Some(route) = route else { return Ok(serde_json::to_string(msg)?) };
    let attempt = msg.attempt_count.filter(|&n| n > 0).context("Missing delivery attempt")?;
    Ok(serde_json::to_string(&StoredMessage { admission: Some((attempt, route)), message: msg })?)
}

/// Evidence supplied only on the scoped, authenticated original delivery.
/// Neither free-form receipt text nor public message metadata can mint proof.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeInsertionProof {
    pub native_session_id: String,
    pub native_entry_id: String,
}

impl NativeInsertionProof {
    pub fn valid(&self) -> bool {
        oab_protocol::compat::valid_native_id(&self.native_session_id)
            && oab_protocol::compat::valid_native_id(&self.native_entry_id)
    }
}

pub struct BridgeStore {
    db_path: PathBuf,
    conn: Mutex<Connection>,
    // Dropped after SQLite closes, not when startup finishes.
    _writer_lease: std::fs::File,
}

impl BridgeStore {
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
                // Never create or migrate another database during a write retry.
                let conn = Connection::open_with_flags(&self.db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
                conn.busy_timeout(std::time::Duration::from_secs(5))?;
                migration::validate_current(&conn)?;
                *guard = conn;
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
        let Some(next) = expected_attempt.checked_add(1) else { return Ok(None) };
        self.advance_message_attempt_at(message_id, expected_attempt, next, now, None)
    }

    pub fn advance_message_attempt(&self, id: &str, expected: u32, next: u32) -> Result<Option<ChannelMessage>> {
        self.advance_routed_attempt(id, expected, next, None)
    }

    pub fn advance_routed_attempt(
        &self, id: &str, expected: u32, next: u32, route: Option<ReceiptRoute>,
    ) -> Result<Option<ChannelMessage>> {
        self.advance_message_attempt_at(id, expected, next, now_ms(), route)
    }

    fn advance_message_attempt_at(
        &self, message_id: &str, expected_attempt: u32, next_attempt: u32, now: i64, route: Option<ReceiptRoute>,
    ) -> Result<Option<ChannelMessage>> {
        if next_attempt <= expected_attempt { return Ok(None); }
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
            let stored: StoredMessage<ChannelMessage> = serde_json::from_str(&raw)?;
            if stored.admission.is_some_and(|(attempt, prior)| {
                attempt != expected_attempt || route.is_none()
                    || (prior == ReceiptRoute::NativeOnly && route != Some(prior))
            }) {
                return Ok(None);
            }
            let mut msg = stored.message;
            if msg.attempt_count.unwrap_or(1) != expected_attempt {
                return Ok(None);
            }
            // Re-evaluate the current refusal and every veto while holding the
            // same IMMEDIATE transaction as the CAS. No evidence means no retry.
            let receipts = message_status::receipt_rows(&tx,&msg)?;
            if !compute_message_status(&receipts,&msg,None,None).resendable {
                return Ok(None);
            }
            controls::open_control(&tx, &msg.conversation_id, msg.identity.as_deref().unwrap_or("global"))?;
            msg.attempt_count = Some(next_attempt);
            if msg.expires_at.is_some() {
                msg.expires_at = Some(now + 300_000);
            }
            let next = message_payload(&msg, route)?;
            let changed = tx.execute(
                "UPDATE channel_messages SET payload_json = ?1 WHERE message_id = ?2 AND payload_json = ?3
                 AND NOT EXISTS (SELECT 1 FROM channel_acks WHERE message_id = ?2
                 AND json_extract(payload_json, '$.state') IN ('answered','displayed_to_client','native_inserted'))",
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

            let messages: Vec<ChannelMessage> = payloads(conn,
                "SELECT message_id, payload_json FROM channel_messages WHERE conversation_id = ?1 ORDER BY created_at, rowid",
                params![conversation_id])?;
            let Some(last) = messages.last() else { return Ok(None) };
            let control = controls::control_in(conn, conversation_id, last.identity.as_deref().unwrap_or("global"))?;

            let acknowledgements = payloads(conn,
                "SELECT ack_id, payload_json FROM oab_receipt_source WHERE conversation_id = ?1 ORDER BY timestamp, seq",
                params![conversation_id])?;

            Ok(Some(ChannelConversationSnapshot {
                conversation_id: conversation_id.to_string(),
                messages,
                acknowledgements,
                control: Some(control.unwrap_or_default()),
            }))
        })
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
            let mut sql = format!("SELECT m.message_id, m.payload_json, s.conversation_id IS NOT NULL, {}
                FROM channel_heads h JOIN channel_messages m ON m.message_id=h.message_id
                LEFT JOIN oab_conversation_controls c ON c.conversation_id=h.conversation_id AND c.identity=h.identity
                LEFT JOIN channel_suppressed_conversations s ON s.conversation_id=h.conversation_id WHERE 1", controls::CONTROL_COLUMNS);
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
                let facts = message_status::receipt_rows(conn,&last)?;
                let status = compute_message_status(&facts,&last,None,None);
                let pending_ids = pending.query_map([&last.conversation_id], |r| r.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
                let pending_reply = !pending_ids.is_empty();
                let expired = !matches!(status.state.as_str(),"native_inserted"|"displayed"|"answered")
                    && last.expires_at.is_some_and(|exp| now > exp);
                let last_ack_state = status.last_ack_state;
                entries.push(ChannelConversationListEntry { conversation_id: last.conversation_id.clone(), last_message: last,
                    pending_reply, expired, last_ack_state, pending_count: Some(pending_ids.len()),
                    pending_message_ids: Some(pending_ids), status: Some(status.state), suppressed: archived.then_some(true),
                    control: Some(controls::read_control(row, 3)?.unwrap_or_default()) });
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

    /// Batch lookup of registered identities per native `session_id` (chunked for SQLite parameter limits).
    pub fn session_identities_batch(
        &self,
        session_ids: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<String>>> {
        use std::collections::{HashMap, HashSet};
        let mut seen = HashSet::new();
        let unique: Vec<&str> = session_ids
            .iter()
            .map(String::as_str)
            .filter(|id| !id.is_empty() && seen.insert(*id))
            .collect();
        if unique.is_empty() {
            return Ok(HashMap::new());
        }
        self.with_conn(|conn| {
            let mut out: HashMap<String, Vec<String>> = HashMap::new();
            for chunk in unique.chunks(500) {
                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(",");
                let sql = format!(
                    "SELECT DISTINCT session_id, identity FROM client_sessions WHERE session_id IN ({placeholders})"
                );
                let mut stmt = conn.prepare(&sql)?;
                let mut rows = stmt.query(rusqlite::params_from_iter(chunk.iter().copied()))?;
                while let Some(row) = rows.next()? {
                    let sid: String = row.get(0)?;
                    let identity: String = row.get(1)?;
                    out.entry(sid).or_default().push(identity);
                }
            }
            Ok(out)
        })
    }

    /// Pending inbound messages for an identity (and optional conversation) in FIFO order, excluding suppressed conversations.
    pub fn pending_inbound_messages(
        &self,
        identity: &str,
        conv_id: Option<&str>,
    ) -> Result<Vec<ChannelMessage>> {
        self.with_conn(|conn| {
            payloads(
                conn,
                "SELECT m.message_id, m.payload_json
                 FROM channel_pending p
                 JOIN channel_messages m ON m.message_id = p.message_id
                 JOIN channel_heads h ON h.conversation_id = p.conversation_id
                 LEFT JOIN channel_suppressed_conversations s ON s.conversation_id = p.conversation_id
                 WHERE h.identity = ?1
                   AND s.conversation_id IS NULL
                   AND (?2 IS NULL OR p.conversation_id = ?2)
                 ORDER BY p.created_at ASC, p.message_id ASC",
                params![identity, conv_id],
            )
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
                let ack = ChannelAck { refusal: None, conversation_id: m.conversation_id, message_id: m.message_id,
                    state: ChannelDeliveryState::Failed, actor_id: "registry".into(), actor_type: "registry".into(),
                    timestamp: now, detail: Some("Expired without reply".into()), attempt_count: m.attempt_count };
                if insert_receipt(&tx, &ack, true)?.1 { saved.push(ack); }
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

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// Added on upgrade from pre-lifecycle databases, without resetting existing clocks.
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

fn initialize_base_schema(tx: &Transaction<'_>) -> Result<()> {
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::compat::{is_resendable_failure, is_unknown_failure, ChannelMessageKind, RefusalProof, PRE_NATIVE_FAILURE};

    mod v4;

    #[test]
    fn current_reopen_rejects_missing_trigger_without_repair_or_downgrade() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.sqlite");
        let store = BridgeStore::open(&path).unwrap();
        store.exec_raw_batch("DROP TRIGGER oab_ack_added").unwrap();
        assert!(store.backup().unwrap_err().to_string().contains("oab_ack_added"));
        drop(store);
        assert!(BridgeStore::open(&path).is_err());
        assert_eq!(schema_version(&path).unwrap(), SCHEMA_VERSION);
    }

    #[test]
    fn readonly_probe_never_creates_or_migrates_and_second_writer_cannot_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hub.sqlite");
        assert!(schema_version(&path).is_err());
        assert!(!path.exists());
        let store = BridgeStore::open(&path).unwrap();
        store.exec_raw_batch("PRAGMA user_version=1").unwrap();
        assert!(BridgeStore::open(dir.path().join(".").join("hub.sqlite")).is_err());
        assert_eq!(schema_version(&path).unwrap(),1);
        assert!(!dir.path().join("hub.sqlite.v1.bak").exists());
        drop(store);
        drop(BridgeStore::open(&path).unwrap());
        assert_eq!(schema_version(&path).unwrap(), SCHEMA_VERSION);
        assert_eq!(schema_version(&dir.path().join("hub.sqlite.v1.bak")).unwrap(),1);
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
            refusal: Some(RefusalProof::NotQueued(1)),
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

    fn refused(id: &str, attempt: u32) -> ChannelAck {
        ChannelAck {
            conversation_id: "rc7-c".into(), message_id: id.into(), actor_id: "a2".into(),
            actor_type: "client".into(), state: ChannelDeliveryState::Failed, timestamp: 3,
            detail: Some(format!("{PRE_NATIVE_FAILURE} OMP inbox is busy")), attempt_count: Some(attempt),
            refusal: Some(RefusalProof::ManagedOmp(attempt)),
        }
    }

    #[test]
    fn weaker_refusal_never_hides_ambiguous_or_post_accept_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("omp.sqlite")).unwrap();
        for (i, reason) in [
            None,
            Some("unclassified"),
            Some("delivery_unknown: OMP callback failed"),
            Some("delivery_failed_pre_native: synthetic failure"),
            Some("delivery_failed_pre_native: OMP did not accept the frame: synthetic failure"),
            Some("delivery_failed_after_accept: synthetic failure"),
        ].into_iter().enumerate() {
            for refusal_first in [false, true] {
                let id = format!("ambiguous-{i}-{refusal_first}");
                let msg = rc7_message(&id);
                store.create_message(msg.clone()).unwrap();
                let receipts = || store.message_receipts(&msg.conversation_id, &id, None).unwrap().unwrap();
                let safe = refused(&id, 1);
                let veto = ChannelAck { refusal: None, detail: reason.map(str::to_owned), ..safe.clone() };
                let (first, second) = if refusal_first { (&safe, &veto) } else { (&veto, &safe) };
                assert!(store.add_ack(first.clone()).unwrap().1);
                assert_eq!(receipts().status(true, None).resendable, refusal_first);
                assert!(store.add_ack(second.clone()).unwrap().1);
                assert!(!store.add_ack(second.clone()).unwrap().1);
                let snapshot = receipts();
                assert_eq!(snapshot.acknowledgements.len(), 2);
                let status = snapshot.status(true, None);
                let expected = if is_unknown_failure(&veto) { "unknown" } else { "failed" };
                assert_eq!(status.state, expected);
                assert!(!status.resendable);
                assert!(store.bump_message_attempt(&id, 1).unwrap().is_none());
                let mut older = snapshot;
                older.message.attempt_count = Some(2);
                older.acknowledgements.push(refused(&id, 2));
                assert_eq!(older.status(true, None).state, expected);
                assert!(!older.status(true, None).resendable);
                store.add_ack(ChannelAck {
                    state: ChannelDeliveryState::DisplayedToClient, detail: None, refusal: None, timestamp: 1, ..safe
                }).unwrap();
                let resolved = receipts().status(true, None);
                assert_eq!(resolved.state, "displayed");
                assert!(!resolved.resendable);
            }
        }
    }

    #[test]
    fn retry_requires_current_proof_and_skips_network_gaps_in_one_cas() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("retry.sqlite")).unwrap();
        let id = "retry";
        store.create_message(rc7_message(id)).unwrap();
        assert!(store.bump_message_attempt(id, 1).unwrap().is_none());
        store.add_ack(ChannelAck {
            state: ChannelDeliveryState::DeliveredToBridge, refusal: None, detail: None, timestamp: 1, ..refused(id, 1)
        }).unwrap();
        assert!(store.bump_message_attempt(id, 1).unwrap().is_none());
        let mut inconsistent = refused(id, 1);
        inconsistent.refusal = Some(RefusalProof::ManagedOmp(2));
        assert!(!is_resendable_failure(&inconsistent));
        store.add_ack(refused(id, 1)).unwrap();
        let bumped = store.advance_message_attempt(id, 1, 7).unwrap().unwrap();
        assert_eq!(bumped.attempt_count, Some(7));
        assert!(store.advance_message_attempt(id, 1, 9).unwrap().is_none());
        assert!(store.bump_message_attempt(id, 7).unwrap().is_none());
        store.add_ack(refused(id, 7)).unwrap();
        store.add_ack(ChannelAck {
            refusal: None, detail: None, timestamp: 4, ..refused(id, 1)
        }).unwrap();
        assert!(store.bump_message_attempt(id, 7).unwrap().is_none());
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
                refusal: (state == ChannelDeliveryState::Failed).then_some(RefusalProof::NotQueued(attempt)),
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
    fn private_route_survives_retry_and_does_not_cross_the_wire() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("admission.sqlite");
        let store = BridgeStore::open(&path).unwrap();
        let msg = rc7_message("guarded");
        let native = Some(ReceiptRoute::NativeOnly);
        let inbox = Some(ReceiptRoute::InboxAllowed);
        store.create_routed_message(msg.clone(), native).unwrap();
        assert!(!store.create_routed_message(msg.clone(), inbox).unwrap().1);
        let pre = refused("guarded", 1);
        let check = |route| { assert_eq!(route, native); ReceiptAccess::Accept };
        let never: fn(&ChannelAck) = |_| panic!("no release before a successful guarded commit");
        store.exec_raw_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON channel_acks
            BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;").unwrap();
        assert!(store.record_routed_ack(&msg, &pre, check, never).is_err());
        store.exec_raw_batch("DROP TRIGGER fail_receipt").unwrap();
        assert!(store.message_receipts("rc7-c", "guarded", None).unwrap().unwrap().acknowledgements.is_empty());
        store.record_routed_ack(&msg, &pre, check, |_| {}).unwrap().unwrap();
        assert!(store.advance_routed_attempt("guarded", 1, 2, inbox).unwrap().is_none());
        let next = store.advance_routed_attempt("guarded", 1, 2, native).unwrap().unwrap();
        assert!(store.record_routed_ack(&msg, &pre, check, never).unwrap().is_none());
        drop(store);
        let reopened = BridgeStore::open(&path).unwrap();
        let (saved, _) = reopened.record_routed_ack(&next, &refused("guarded", 2), check, |_| {}).unwrap().unwrap();
        assert_eq!(saved.attempt_count, Some(2));
        let snap = reopened.get_conversation("rc7-c").unwrap().unwrap();
        assert!(!serde_json::to_string(&snap).unwrap().contains("_oabRouteV1"));
        let page = reopened.list_conversations(false).unwrap();
        assert!(!serde_json::to_string(&page).unwrap().contains("_oabRouteV1"));
        assert_eq!(reopened.get_message("guarded").unwrap().unwrap().attempt_count, Some(2));
    }

    #[test]
    fn business_answer_is_terminal_and_expiry_is_not_a_delivery_receipt() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("receipts.sqlite")).unwrap();
        let mut msg = rc7_message("pending");
        msg.expires_at = Some(1_050);
        store.create_routed_message(msg.clone(), Some(ReceiptRoute::NativeOnly)).unwrap();
        let expired = store.expire_due(1_051).unwrap();
        assert_eq!(expired.len(), 1);
        let mut reply = rc7_message("reply");
        reply.reply_to = Some("pending".into());
        reply.from_agent_id = "a2".into();
        reply.to_agent_id = Some("a1".into());
        let answered = ChannelAck {
            state: ChannelDeliveryState::Answered, refusal: None, detail: None, ..refused("pending", 1)
        };
        let inbox = Some(ReceiptRoute::InboxAllowed);
        store.create_routed_reply(reply.clone(), answered, inbox).unwrap();
        assert!(store.record_routed_ack(&reply, &refused("reply", 1),
            |route| { assert_eq!(route, inbox); ReceiptAccess::Refuse }, |_| panic!()).unwrap().is_none());
        assert!(store.record_routed_ack(&msg, &refused("pending", 1),
            |_| ReceiptAccess::Accept, |_| panic!()).unwrap().is_none());
        let history = store.get_conversation("rc7-c").unwrap().unwrap();
        assert!(!serde_json::to_string(&history).unwrap().contains("_oabExpiryV1"));
        let computed = classify_message_status(&history, &msg, Some(true), None);
        assert_eq!(computed.state,"answered");
        assert!(!computed.resendable);
    }

    #[test]
    fn legacy_unsuffixed_failed_receipt_is_read_only_and_exact() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("legacy.sqlite")).unwrap();
        let msg = rc7_message("legacy");
        store.create_message(msg.clone()).unwrap();
        let mut ack = refused("legacy", 1);
        ack.refusal = None;
        ack.detail = Some("delivery_failed_pre_native: synthetic failure".into());
        store.add_ack(ack.clone()).unwrap();
        let old = r#"["legacy","failed",1,"a2","client"]"#;
        let changed = store.with_conn(|conn| Ok(conn.execute(
            "UPDATE channel_ack_dedup SET dedup_key=?1 WHERE dedup_key=?2",
            params![old, ack_key(&ack,false)?],
        )?)).unwrap();
        assert_eq!(changed, 1);
        store.exec_raw_batch("PRAGMA user_version=2").unwrap();
        drop(store);
        let store = BridgeStore::open(dir.path().join("legacy.sqlite")).unwrap();
        let existing = |route: Option<ReceiptRoute>| {
            assert!(route.is_none());
            ReceiptAccess::ExistingOnly
        };
        let never: fn(&ChannelAck) = |_| panic!("legacy replay must not release a native receipt");
        let (prior, created) = store.record_routed_ack(&msg, &ack, existing, never).unwrap().unwrap();
        assert!(!created && prior.refusal.is_none());
        for other in [
            ChannelAck { detail: None, ..ack.clone() },
            ChannelAck { attempt_count: Some(2), ..ack.clone() },
            ChannelAck { actor_type: "inbox".into(), ..ack.clone() },
            ChannelAck { actor_id: "other".into(), ..ack.clone() },
            ChannelAck { state: ChannelDeliveryState::DisplayedToClient, ..ack },
        ] {
            assert!(store.record_routed_ack(&msg, &other, existing, never).unwrap().is_none());
        }
        let receipts = store.message_receipts("rc7-c", "legacy", None).unwrap().unwrap();
        assert_eq!(receipts.acknowledgements.len(), 1);
        assert!(!receipts.status(true, None).resendable);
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
        assert!(store.bump_message_attempt("rc7-cas", 1).unwrap().is_none());
        store.add_ack(refused("rc7-cas", 1)).unwrap();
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
            refusal: None,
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
    fn clock_is_added_to_pre_lifecycle_v2_without_changing_messages() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("existing-v2.sqlite");
        {
            let store = BridgeStore::open(&db).unwrap();
            store.create_message(rc7_message("old-message")).unwrap();
            // Simulate a populated release 2.0.2 database in this temp directory.
            store.exec_raw_batch("DROP TABLE oab_activity; PRAGMA user_version=2;").unwrap();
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
        assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), i64::from(SCHEMA_VERSION));
    }

    #[test]
    fn dormant_floor_survives_upgrade_and_only_wake_resets_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("activity.sqlite");
        {
            let store = BridgeStore::open(&db).unwrap();
            store.session_activity("ns", "omp", "s", 100).unwrap();
            store.exec_raw_batch("ALTER TABLE oab_activity DROP COLUMN idle_floor_ms; PRAGMA user_version=2;").unwrap();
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
                refusal: Some(RefusalProof::NotQueued(1)),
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
            refusal: None,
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

    #[test]
    fn prune_expired_client_requests_preserves_pending_and_peer_reply_and_reaps_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("prune.sqlite")).unwrap();

        let make_msg = |id: &str, conv: &str, from: &str, to: &str| -> ChannelMessage {
            let mut m = rc7_message(id);
            m.conversation_id = conv.into();
            m.from_agent_id = from.into();
            m.to_agent_id = Some(to.into());
            m.identity = Some("team-p".into());
            m.attempt_count = Some(1);
            m
        };
        let make_req = |key: &str, actor: &str, op: &str| ClientRequest {
            identity: "team-p".into(),
            actor_id: actor.into(),
            client_message_id: key.into(),
            intent: serde_json::json!({ "op": op, "k": key }),
        };

        // 1. Old settled single request -> prunable
        let q_settled = make_msg("q-settled", "c-settled", "a1", "a2");
        store
            .create_routed_message_once(q_settled.clone(), None, Some(&make_req("k-settled", "a1", "send")))
            .unwrap();
        let mut r_settled = make_msg("r-settled", "c-settled", "a2", "a1");
        r_settled.reply_to = Some("q-settled".into());
        r_settled.expects_response = Some(false);
        let ack_settled = ChannelAck {
            refusal: None,
            conversation_id: "c-settled".into(),
            message_id: "q-settled".into(),
            state: ChannelDeliveryState::Answered,
            actor_id: "a2".into(),
            actor_type: "client".into(),
            timestamp: 100,
            detail: None,
            attempt_count: Some(1),
        };
        store.create_routed_reply_once(r_settled, ack_settled, None, None).unwrap();

        // 2. Old pending single request -> preserved
        let q_pending = make_msg("q-pending", "c-pending", "a1", "a2");
        store
            .create_routed_message_once(q_pending, None, Some(&make_req("k-pending", "a1", "send")))
            .unwrap();

        // 3. Old settled broadcast request -> prunable (+ reaps oab_broadcast_rows)
        let b_done = vec![
            (make_msg("b-done-1", "c-bd-1", "a1", "a2"), ReceiptRoute::NativeOnly),
            (make_msg("b-done-2", "c-bd-2", "a1", "a3"), ReceiptRoute::NativeOnly),
        ];
        store
            .create_broadcast_once(b_done, Some(&make_req("k-b-done", "a1", "broadcast")))
            .unwrap();
        for (mid, conv, actor) in [("b-done-1", "c-bd-1", "a2"), ("b-done-2", "c-bd-2", "a3")] {
            store
                .add_ack(ChannelAck {
                    refusal: None,
                    conversation_id: conv.into(),
                    message_id: mid.into(),
                    state: ChannelDeliveryState::Answered,
                    actor_id: actor.into(),
                    actor_type: "client".into(),
                    timestamp: 100,
                    detail: None,
                    attempt_count: Some(1),
                })
                .unwrap();
        }

        // 4. Old partially-pending broadcast request -> preserved
        let b_open = vec![
            (make_msg("b-open-1", "c-bo-1", "a1", "a2"), ReceiptRoute::NativeOnly),
            (make_msg("b-open-2", "c-bo-2", "a1", "a3"), ReceiptRoute::NativeOnly),
        ];
        store
            .create_broadcast_once(b_open, Some(&make_req("k-b-open", "a1", "broadcast")))
            .unwrap();
        store
            .add_ack(ChannelAck {
                refusal: None,
                conversation_id: "c-bo-1".into(),
                message_id: "b-open-1".into(),
                state: ChannelDeliveryState::Answered,
                actor_id: "a2".into(),
                actor_type: "client".into(),
                timestamp: 100,
                detail: None,
                attempt_count: Some(1),
            })
            .unwrap();

        // 5. Old unconfirmed peer reply (_oabPeerReplyPending = true) -> preserved until confirmed
        let q_peer = make_msg("q-peer", "c-peer", "remote", "a1");
        store.create_message(q_peer.clone()).unwrap();
        let mut r_peer = make_msg("r-peer", "c-peer", "a1", "remote");
        r_peer.reply_to = Some("q-peer".into());
        r_peer.expects_response = Some(false);
        let peer_req = make_req("k-peer", "a1", "reply");
        store
            .create_pending_peer_reply_once(r_peer.clone(), "q-peer", Some(1), Some(&peer_req))
            .unwrap();

        // 6. Fresh settled request -> preserved because created_at >= before_ms
        let q_fresh = make_msg("q-fresh", "c-fresh", "a1", "a2");
        store
            .create_routed_message_once(q_fresh, None, Some(&make_req("k-fresh", "a1", "send")))
            .unwrap();
        store
            .add_ack(ChannelAck {
                refusal: None,
                conversation_id: "c-fresh".into(),
                message_id: "q-fresh".into(),
                state: ChannelDeliveryState::Answered,
                actor_id: "a2".into(),
                actor_type: "client".into(),
                timestamp: 100,
                detail: None,
                attempt_count: Some(1),
            })
            .unwrap();

        // Backdate everything except `k-fresh` before cutoff 10_000.
        store
            .exec_raw_batch(
                "UPDATE oab_client_requests SET created_at = 1000 WHERE client_message_id != 'k-fresh';
                 UPDATE oab_client_requests SET created_at = 20000 WHERE client_message_id = 'k-fresh';",
            )
            .unwrap();

        let deleted = store.prune_expired_client_requests(10_000).unwrap();
        assert_eq!(deleted, 2);

        let (remaining_keys, done_broadcast_rows, open_broadcast_rows): (Vec<String>, i64, i64) =
            store
                .with_conn(|conn| {
                    let mut stmt = conn.prepare(
                        "SELECT client_message_id FROM oab_client_requests ORDER BY client_message_id",
                    )?;
                    let keys = stmt
                        .query_map([], |r| r.get(0))?
                        .collect::<rusqlite::Result<Vec<String>>>()?;
                    let done_rows: i64 = conn.query_row(
                        "SELECT count(*) FROM oab_broadcast_rows WHERE root_id = 'b-done-1'",
                        [],
                        |r| r.get(0),
                    )?;
                    let open_rows: i64 = conn.query_row(
                        "SELECT count(*) FROM oab_broadcast_rows WHERE root_id = 'b-open-1'",
                        [],
                        |r| r.get(0),
                    )?;
                    Ok((keys, done_rows, open_rows))
                })
                .unwrap();
        assert_eq!(remaining_keys, vec!["k-b-open", "k-fresh", "k-peer", "k-pending"]);
        assert_eq!(done_broadcast_rows, 0);
        assert_eq!(open_broadcast_rows, 2);

        // Confirm peer reply -> clears _oabPeerReplyPending -> now prunable
        store.confirm_peer_reply(&r_peer.message_id).unwrap();
        assert_eq!(store.prune_expired_client_requests(10_000).unwrap(), 1);
    }

    #[test]
    fn batch_queries_match_single_queries_and_hit_expected_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let store = BridgeStore::open(dir.path().join("batch-idx.sqlite")).unwrap();

        // Batch session identities parity
        store.upsert_client_session_metadata("claude", "alpha", "sid-1", None, None).unwrap();
        store.upsert_client_session_metadata("codex", "beta", "sid-1", None, None).unwrap();
        store.upsert_client_session_metadata("opencode", "alpha", "sid-2", None, None).unwrap();
        let batched = store
            .session_identities_batch(&[
                "sid-1".into(),
                "sid-2".into(),
                "sid-1".into(),
                "missing".into(),
                "".into(),
            ])
            .unwrap();
        let mut s1_batch = batched["sid-1"].clone();
        s1_batch.sort();
        let mut s1_single = store.session_identities("sid-1").unwrap();
        s1_single.sort();
        assert_eq!(s1_batch, s1_single);
        assert_eq!(batched["sid-2"], store.session_identities("sid-2").unwrap());
        assert!(!batched.contains_key("missing"));

        // Batch pending_inbound_messages parity
        for (id, conv, ns, ts) in [
            ("m-1", "c-1", "alpha", 10),
            ("m-2", "c-2", "alpha", 20),
            ("m-sup", "c-sup", "alpha", 5),
            ("m-other", "c-other", "beta", 15),
        ] {
            let mut msg = rc7_message(id);
            msg.conversation_id = conv.into();
            msg.identity = Some(ns.into());
            msg.created_at = ts;
            store.create_message(msg).unwrap();
        }
        store.suppress_conversation("c-sup").unwrap();

        let alpha_all = store.pending_inbound_messages("alpha", None).unwrap();
        assert_eq!(
            alpha_all.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(),
            vec!["m-1", "m-2"]
        );
        let alpha_c2 = store.pending_inbound_messages("alpha", Some("c-2")).unwrap();
        assert_eq!(
            alpha_c2.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(),
            vec!["m-2"]
        );

        // EXPLAIN QUERY PLAN checks for index hits (no full table scans or temp B-trees)
        let plans = store
            .with_conn(|conn| {
                let explain = |sql: &str| -> Result<Vec<String>> {
                    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let details = stmt
                        .query_map([], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<String>>>()?;
                    Ok(details)
                };
                Ok((
                    explain("SELECT message_id, payload_json FROM channel_messages WHERE conversation_id = 'c-1' ORDER BY created_at, rowid")?,
                    explain("DELETE FROM oab_client_requests WHERE created_at < 10000")?,
                ))
            })
            .unwrap();
        eprintln!("[EXPLAIN channel_messages] {:?}", plans.0);
        eprintln!("[EXPLAIN oab_client_requests] {:?}", plans.1);
        assert!(
            plans.0.iter().any(|d| d.contains("USING INDEX")
                && (d.contains("idx_messages_conv_created") || d.contains("idx_channel_messages_conversation"))),
            "{:?}",
            plans.0
        );
        assert!(!plans.0.iter().any(|d| d.contains("TEMP B-TREE")), "{:?}", plans.0);
        assert!(
            plans.1.iter().any(|d| d.contains("idx_client_requests_created_at")),
            "{:?}",
            plans.1
        );
    }
}
