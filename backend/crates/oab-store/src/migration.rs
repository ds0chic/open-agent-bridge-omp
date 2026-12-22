//! A database is opened only after acquiring its own canonical OS writer lease.
//! The sole durable migration decision is SQLite's transactional user_version.
use crate::{ack_key, initialize_base_schema, BridgeStore, ACTIVITY_DDL};
use anyhow::{ensure, Context, Result};
use oab_protocol::compat::ChannelAck;
use oab_sys::hub_owner::{beside_db, canonical_db, writer_lease};
use rusqlite::{
    backup::{Backup, StepResult},
    params, Connection, OpenFlags, Transaction, TransactionBehavior,
};
use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

pub const SCHEMA_VERSION: u32 = 6;

fn version(conn: &Connection) -> Result<u32> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

/// Read-only rollback probe. Missing, unreadable or newer databases must not
/// be treated as empty or implicitly initialized by a coordinator.
pub fn schema_version(path: &Path) -> Result<u32> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(Duration::from_secs(2))?;
    version(&conn)
}

/// `open_current` found an existing database that only an explicit start may migrate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationRequired(pub u32);

impl fmt::Display for MigrationRequired {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "this database uses schema {} and this Hub {SCHEMA_VERSION}; only an explicit `oab up` migrates it. Nothing was changed",
            self.0
        )
    }
}

impl std::error::Error for MigrationRequired {}

impl BridgeStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_policy(path.as_ref(), true)
    }

    /// Automatic clients may create a fresh Hub or reconnect to a current
    /// store. They never perform first-time legacy maintenance on startup.
    pub fn open_current(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_policy(path.as_ref(), false)
    }

    fn open_with_policy(path: &Path, migrate: bool) -> Result<Self> {
        let db_path = canonical_db(path)?;
        let lease = writer_lease(&db_path).with_context(|| {
            format!("Cannot acquire Hub writer lease for {}", db_path.display())
        })?;
        // The coordinator's earlier preflight is not the authority. Decide
        // while holding the actual database lease, before changing the file.
        let fresh = !db_path.try_exists()?;
        let conn = open_owned(&db_path, migrate, fresh)?;
        Ok(Self {
            db_path,
            conn: Mutex::new(conn),
            _writer_lease: lease,
        })
    }

    /// Called by the draining owner, never by a second process copying live WAL files.
    pub fn backup(&self) -> Result<PathBuf> {
        self.with_conn(|conn| {
            validate_current(conn)?;
            online_backup(conn, self.db_path(), SCHEMA_VERSION)
        })
    }
}

fn is_valid_standalone_backup(path: &Path, expected_version: u32) -> bool {
    for suffix in ["-wal", "-shm", "-journal"] {
        if beside_db(path, suffix).is_ok_and(|p| p.try_exists().unwrap_or(false)) {
            return false;
        }
    }
    let Ok(conn) = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
        return false;
    };
    if version(&conn).ok() != Some(expected_version) {
        return false;
    }
    conn.query_row("PRAGMA quick_check(1)", [], |r| r.get::<_, String>(0))
        .ok()
        .as_deref()
        == Some("ok")
}

const TEMPORARY_SUFFIX: usize = 6;

/// Names the database, because another Hub may keep its own in the same directory.
fn temporary_backup_prefix(db: &Path) -> Result<String> {
    let name = db.file_name().and_then(|n| n.to_str()).context("Hub database name must be UTF-8")?;
    Ok(format!(".oab-backup-{name}."))
}

/// Remove what a killed backup of this database left. The caller holds the
/// writer lease, so none of these files is in use.
fn remove_stale_backups(db: &Path) -> Result<()> {
    let prefix = temporary_backup_prefix(db)?;
    for entry in std::fs::read_dir(db.parent().context("Missing database directory")?)?.flatten() {
        let name = entry.file_name();
        let Some(rest) = name.to_str().and_then(|n| n.strip_prefix(&prefix)) else { continue };
        let random = ["-journal", "-wal", "-shm"].iter().find_map(|s| rest.strip_suffix(s)).unwrap_or(rest);
        if random.len() == TEMPORARY_SUFFIX
            && random.bytes().all(|c| c.is_ascii_alphanumeric())
            && entry.file_type().is_ok_and(|t| t.is_file())
        {
            // A leftover that cannot go wastes space. It is no reason to stop here.
            let _ = std::fs::remove_file(entry.path());
        }
    }
    Ok(())
}

fn online_backup(conn: &Connection, path: &Path, old: u32) -> Result<PathBuf> {
    let mut destination = beside_db(path, &format!(".v{old}.bak"))?;
    let parent = path.parent().context("Missing database directory")?;
    // Never overwrite an existing valid standalone backup; write a unique sibling instead.
    if destination.try_exists()? && is_valid_standalone_backup(&destination, old) {
        let ts = crate::now_ms();
        let mut candidate = beside_db(path, &format!(".v{old}.{ts}.bak"))?;
        let mut counter = 1u32;
        while candidate.try_exists()? {
            candidate = beside_db(path, &format!(".v{old}.{ts}.{counter}.bak"))?;
            counter += 1;
        }
        destination = candidate;
    }
    // Keep the last good backup intact on disk-full, busy, corrupt or interrupted writes.
    for suffix in ["-wal", "-shm", "-journal"] {
        ensure!(
            !beside_db(&destination, suffix)?.try_exists()?,
            "Previous backup has live SQLite sidecars; close it first: {}",
            destination.display()
        );
    }
    let temp = tempfile::Builder::new()
        .prefix(&temporary_backup_prefix(path)?)
        .rand_bytes(TEMPORARY_SUFFIX)
        .tempfile_in(parent)?;
    {
        let mut dest = Connection::open_with_flags(temp.path(), OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        {
            let backup = Backup::new(conn, &mut dest)?;
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut previous = i32::MAX;
            loop {
                match backup.step(256)? {
                    StepResult::Done => break,
                    StepResult::More => {
                        let remaining = backup.progress().remaining;
                        ensure!(
                            remaining < previous,
                            "Source was modified during SQLite backup"
                        );
                        previous = remaining;
                    }
                    StepResult::Busy | StepResult::Locked if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(20))
                    }
                    _ => anyhow::bail!("Cannot complete the SQLite backup; database is busy"),
                }
            }
        }
        // A portable rollback image must be self-contained, including pages
        // that had not been checkpointed into the source database file.
        let mode: String = dest.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
        ensure!(
            mode.eq_ignore_ascii_case("delete") && version(&dest)? == old,
            "SQLite backup mode or rollback version mismatch"
        );
        let check: String = dest.query_row("PRAGMA quick_check(1)", [], |r| r.get(0))?;
        ensure!(check == "ok", "SQLite backup fails quick_check: {check}");
        dest.close().map_err(|(_, error)| error)?;
    }
    temp.as_file().sync_all()?;
    temp.persist(&destination)?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    Ok(destination)
}

fn open_owned(path: &Path, migrate: bool, fresh: bool) -> Result<Connection> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    let old = version(&conn)?;
    ensure!(
        old <= SCHEMA_VERSION,
        "Unsupported OAB database schema {old} at {}",
        path.display()
    );
    if old == SCHEMA_VERSION {
        // Explicitly restored standalone online backups use rollback-journal mode.
        conn.execute_batch("PRAGMA journal_mode=WAL")?;
        validate_current(&conn)?;
        return Ok(conn);
    }
    let data_version =
        |db: &Connection| db.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0));

    let populated: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%')",
        [],
        |r| r.get(0),
    )?;
    ensure!(migrate || (fresh && old == 0 && !populated), MigrationRequired(old));
    if old != 0 || populated {
        conn.prepare("SELECT message_id, conversation_id, created_at, payload_json FROM channel_messages LIMIT 0")
            .context("Not a supported OAB database: missing messages")?;
        conn.prepare("SELECT ack_id, conversation_id, message_id, timestamp, payload_json FROM channel_acks LIMIT 0")
            .context("Not a supported OAB database: missing acknowledgements")?;
    }
    // Switching from rollback journal to WAL can itself advance data_version.
    // Compare like-for-like on both sides of the backup, before any schema writes.
    conn.execute_batch("PRAGMA journal_mode=WAL")?;
    let before = data_version(&conn)?;
    if old != 0 || populated {
        remove_stale_backups(path)?;
        online_backup(&conn, path, old)
            .context("Pre-migration SQLite backup failed; schema unchanged")?;
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure!(
        version(&tx)? == old && data_version(&tx)? == before,
        "Database changed during backup; stop the old Hub before migrating"
    );
    if old < 5 {
        upgrade_to_v5(&tx)?;
    }
    if !has_column(&tx, "oab_conversation_controls", "pause_reason")? {
        tx.execute_batch(include_str!("schema_v6.sql"))?;
    }
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    validate_current(&tx)?;
    tx.commit()?;
    Ok(conn)
}

fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE name=?2)",
        [table, column],
        |r| r.get(0),
    )?)
}

/// Everything a new or an older database needs, up to schema 5. From there on
/// every Hub keeps the pending table and the ACK index current by itself, so
/// later steps need no rebuild.
fn upgrade_to_v5(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(ACTIVITY_DDL)?;
    if !has_column(tx, "oab_activity", "idle_floor_ms")? {
        tx.execute_batch(
            "ALTER TABLE oab_activity ADD COLUMN idle_floor_ms INTEGER NOT NULL DEFAULT 0",
        )?;
    }
    initialize_base_schema(tx)?;
    tx.execute_batch(include_str!("schema_v2.sql"))?;
    tx.execute_batch(include_str!("schema_v4.sql"))?;
    if !has_column(tx, "oab_client_requests", "created_at")? {
        tx.execute_batch(
            "ALTER TABLE oab_client_requests ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0",
        )?;
    }
    tx.execute_batch(include_str!("schema_v5.sql"))?;
    rebuild_ack_index(tx)
}

fn rebuild_ack_index(conn: &Connection) -> Result<()> {
    // One lookup key per logical ACK. Keep *all* historical evidence, including
    // pre-V4 duplicates, distinct actor types and contradictory failures.
    conn.execute("DELETE FROM channel_ack_dedup", [])?;
    let mut stmt = conn.prepare(
        "SELECT ack_id,conversation_id,message_id,payload_json FROM channel_acks ORDER BY timestamp,rowid")?;
    let mut rows = stmt.query([])?;
    let mut insert = conn.prepare(
        "INSERT OR IGNORE INTO channel_ack_dedup(dedup_key,ack_id,conversation_id) VALUES(?1,?2,?3)")?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let raw: String = row.get(3)?;
        let value: serde_json::Value =
            serde_json::from_str(&raw).with_context(|| format!("Invalid ACK {id}"))?;
        let expiry = value
            .get("_oabExpiryV1")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let ack: ChannelAck =
            serde_json::from_value(value).with_context(|| format!("Invalid ACK {id}"))?;
        ensure!(
            ack.conversation_id == row.get::<_, String>(1)?
                && ack.message_id == row.get::<_, String>(2)?,
            "Misbound ACK {id}"
        );
        insert.execute(params![ack_key(&ack, expiry)?, id, ack.conversation_id])?;
    }
    Ok(())
}

pub(crate) fn validate_current(conn: &Connection) -> Result<()> {
    let wal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    ensure!(
        version(conn)? == SCHEMA_VERSION && wal.eq_ignore_ascii_case("wal"),
        "Hub requires schema {SCHEMA_VERSION} in WAL mode"
    );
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
        ("table", "oab_client_requests", "identity, actor_id, client_message_id, intent, kind, message_id, created_at"),
        ("table", "oab_broadcast_rows", "root_id, ordinal, message_id"),
        ("table", "oab_delivery_bindings", "conversation_id, message_id, attempt, identity, actor_id, session_id, session_epoch, delivery_token"),
        ("table", "oab_conversation_controls", "conversation_id, identity, multi_turn, max_turns, turn_count, paused, pause_reason, updated_at"),
        ("index", "idx_client_requests_created_at", ""),
        ("index", "idx_messages_conv_created", ""),
        ("view", "oab_receipt_source", "ack_id, conversation_id, message_id, timestamp, payload_json, seq"),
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
        ensure!(exists, "Hub schema lacks the expected {kind} {name}");
        if !columns.is_empty() {
            conn.prepare(&format!("SELECT {columns} FROM main.{name} LIMIT 0"))
                .with_context(|| format!("Hub cannot read required schema object {name}"))?;
        }
    }
    for sql in [
        "EXPLAIN INSERT INTO channel_messages VALUES (?, ?, ?, ?)",
        "EXPLAIN UPDATE channel_messages SET payload_json=? WHERE message_id=?",
        "EXPLAIN INSERT INTO channel_acks VALUES (?, ?, ?, ?, ?)",
        "EXPLAIN INSERT INTO oab_activity VALUES (?, ?, ?, ?, ?) ON CONFLICT(identity,client,session_id) DO NOTHING",
        "EXPLAIN INSERT INTO client_sessions VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(client,identity,session_id) DO NOTHING",
    ] {
        conn.prepare(sql).context("Hub schema does not prepare the required writes")?;
    }
    Ok(())
}
