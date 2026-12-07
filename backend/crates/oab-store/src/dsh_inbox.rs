use crate::BridgeStore;
use anyhow::{Context, Result};
use oab_protocol::compat::ChannelMessage;
use rusqlite::params;

impl BridgeStore {
    /// The DSH inbox shows at most the newest 500 incoming messages, as in standalone mode.
    pub fn dsh_unread(&self, identity: &str, agent: &str, pending_only: bool) -> Result<Vec<ChannelMessage>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT m.message_id, m.payload_json FROM oab_heads_source h
                 JOIN channel_messages m ON m.message_id=h.message_id
                 WHERE h.identity=?1 AND h.sender<>?2 AND (h.recipient=?2 OR h.recipient IS NULL)
                   AND NOT EXISTS (SELECT 1 FROM dsh_inbox_reads r
                       WHERE r.identity=?1 AND r.agent_id=?2 AND r.message_id=h.message_id)
                   AND NOT EXISTS (SELECT 1 FROM channel_suppressed_conversations s WHERE s.conversation_id=h.conversation_id)
                   AND (NOT ?3 OR coalesce((SELECT json_extract(a.payload_json,'$.state') FROM channel_acks a
                        WHERE a.message_id=m.message_id AND coalesce(json_extract(a.payload_json,'$.attemptCount'),1)
                            = coalesce(json_extract(m.payload_json,'$.attemptCount'),1)
                        ORDER BY a.timestamp DESC,a.rowid DESC LIMIT 1),'') <> 'failed')
                 ORDER BY h.created_at DESC,h.seq DESC LIMIT 500"
            )?;
            let mut rows = stmt.query(params![identity, agent, pending_only])?;
            let mut messages = Vec::new();
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                messages.push(serde_json::from_str(&row.get::<_, String>(1)?)
                    .with_context(|| format!("Invalid payload in row {id}"))?);
            }
            Ok(messages)
        })
    }

    /// A read marker belongs to the recipient and exact message. Later mail stays unread.
    pub fn mark_dsh_read(&self, identity: &str, agent: &str, conversation: Option<&str>) -> Result<usize> {
        self.with_conn(|conn| Ok(conn.execute(
            "INSERT INTO dsh_inbox_reads(identity,agent_id,message_id)
             SELECT ?1,?2,h.message_id FROM oab_heads_source h
             WHERE h.identity=?1 AND h.sender<>?2 AND (h.recipient=?2 OR h.recipient IS NULL)
               AND (?3 IS NULL OR h.conversation_id=?3)
               AND NOT EXISTS (SELECT 1 FROM channel_suppressed_conversations s WHERE s.conversation_id=h.conversation_id)
             ON CONFLICT(identity,agent_id,message_id) DO NOTHING",
            params![identity, agent, conversation],
        )?))
    }
}
