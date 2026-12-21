use crate::BridgeStore;
use anyhow::{Context, Result};
use oab_protocol::compat::ChannelMessage;
use rusqlite::params;

pub const DSH_INBOX_LIMIT: usize = 500;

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
                 ORDER BY h.created_at DESC,h.seq DESC"
            )?;
            let mut rows = stmt.query(params![identity, agent])?;
            let mut messages = Vec::new();
            let now = crate::now_ms();
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                let msg: ChannelMessage = serde_json::from_str(&row.get::<_, String>(1)?)
                    .with_context(|| format!("Invalid payload in row {id}"))?;
                if pending_only {
                    let facts = crate::message_status::receipt_rows(conn,&msg)?;
                    let view = crate::compute_message_status(&facts,&msg,None,None);
                    if matches!(view.state.as_str(),"failed"|"unknown")
                        || (!matches!(view.state.as_str(),"displayed"|"native_inserted"|"answered")
                            && msg.expires_at.is_some_and(|exp| exp < now)) {
                        continue;
                    }
                }
                messages.push(msg);
                if messages.len() == DSH_INBOX_LIMIT { break; }
            }
            Ok(messages)
        })
    }

    /// A read marker belongs to the recipient and exact message. Later mail stays unread.
    pub fn mark_dsh_read(&self, identity: &str, agent: &str, conversation: Option<&str>) -> Result<usize> {
        self.mark_dsh_inbox_read(identity, agent, conversation, None)
    }

    pub fn mark_dsh_inbox_read(&self, identity: &str, agent: &str, conversation: Option<&str>, ids: Option<&[String]>) -> Result<usize> {
        let ids = ids.map(serde_json::to_string).transpose()?;
        let selected = if ids.is_some() { "h.message_id IN (SELECT value FROM json_each(?4))" } else { "?4 IS NULL" };
        self.with_conn(|conn| Ok(conn.execute(
            &format!("INSERT INTO dsh_inbox_reads(identity,agent_id,message_id)
             SELECT ?1,?2,h.message_id FROM oab_heads_source h
             WHERE h.identity=?1 AND h.sender<>?2 AND (h.recipient=?2 OR h.recipient IS NULL)
               AND (?3 IS NULL OR h.conversation_id=?3)
               AND {selected}
               AND NOT EXISTS (SELECT 1 FROM channel_suppressed_conversations s WHERE s.conversation_id=h.conversation_id)
             ON CONFLICT(identity,agent_id,message_id) DO NOTHING"),
            params![identity, agent, conversation, ids],
        )?))
    }
}
