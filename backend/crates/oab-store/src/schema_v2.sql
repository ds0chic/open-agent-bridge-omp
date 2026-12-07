CREATE TABLE IF NOT EXISTS dsh_inbox_reads (
    identity TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY (identity, agent_id, message_id)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_message_inbox ON channel_messages (
    coalesce(CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.identity') END,'global'),
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.toAgentId') END,
    created_at DESC
);
