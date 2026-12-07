CREATE INDEX IF NOT EXISTS idx_ack_attempt ON channel_acks(message_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_reply_to ON channel_messages(conversation_id,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.replyTo') END);

CREATE TABLE IF NOT EXISTS channel_heads (
    conversation_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, seq INTEGER NOT NULL,
    created_at INTEGER NOT NULL, identity TEXT NOT NULL, sender TEXT, recipient TEXT
);
CREATE INDEX IF NOT EXISTS idx_head_identity_time ON channel_heads(identity, created_at DESC, conversation_id);
CREATE INDEX IF NOT EXISTS idx_head_time ON channel_heads(created_at DESC, conversation_id);
CREATE TABLE IF NOT EXISTS channel_pending (
    message_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, created_at INTEGER NOT NULL,
    attempt INTEGER NOT NULL, due INTEGER
);
CREATE INDEX IF NOT EXISTS idx_pending_conversation ON channel_pending(conversation_id, created_at, message_id);
CREATE INDEX IF NOT EXISTS idx_pending_due ON channel_pending(due) WHERE due IS NOT NULL;

CREATE VIEW IF NOT EXISTS oab_heads_source AS
SELECT conversation_id, message_id, rowid AS seq, created_at,
    coalesce(CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.identity') END,'global') AS identity,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.fromAgentId') END AS sender,
    CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.toAgentId') END AS recipient
FROM channel_messages;
CREATE VIEW IF NOT EXISTS oab_pending_source AS
SELECT m.message_id, m.conversation_id, m.created_at,
    coalesce(json_extract(m.payload_json,'$.attemptCount'),1) AS attempt,
    CASE WHEN NOT EXISTS (SELECT 1 FROM channel_acks a WHERE a.message_id=m.message_id
        AND json_extract(a.payload_json,'$.state')='displayed_to_client'
        AND coalesce(json_extract(a.payload_json,'$.attemptCount'),1)=coalesce(json_extract(m.payload_json,'$.attemptCount'),1))
        THEN json_extract(m.payload_json,'$.expiresAt') END AS due
FROM channel_messages m
WHERE CASE WHEN json_valid(m.payload_json) THEN coalesce(json_extract(m.payload_json,'$.expectsResponse'),1) END
    AND NOT EXISTS (SELECT 1 FROM channel_messages r WHERE r.conversation_id=m.conversation_id
        AND CASE WHEN json_valid(r.payload_json) THEN json_extract(r.payload_json,'$.replyTo') END=m.message_id)
    AND NOT EXISTS (SELECT 1 FROM channel_acks a WHERE a.message_id=m.message_id
        AND json_extract(a.payload_json,'$.state') IN ('answered','failed')
        AND coalesce(json_extract(a.payload_json,'$.attemptCount'),1)=coalesce(json_extract(m.payload_json,'$.attemptCount'),1));

DELETE FROM channel_heads;
INSERT INTO channel_heads SELECT h.* FROM oab_heads_source h WHERE h.seq=(
    SELECT rowid FROM channel_messages m WHERE m.conversation_id=h.conversation_id ORDER BY created_at DESC, rowid DESC LIMIT 1);
DELETE FROM channel_pending;
INSERT INTO channel_pending SELECT * FROM oab_pending_source;

CREATE TRIGGER IF NOT EXISTS oab_message_added AFTER INSERT ON channel_messages BEGIN
    INSERT INTO channel_heads SELECT * FROM oab_heads_source WHERE message_id=NEW.message_id
        ON CONFLICT(conversation_id) DO UPDATE SET message_id=excluded.message_id, seq=excluded.seq,
        created_at=excluded.created_at, identity=excluded.identity, sender=excluded.sender, recipient=excluded.recipient
        WHERE (excluded.created_at,excluded.seq)>(channel_heads.created_at,channel_heads.seq);
    DELETE FROM channel_pending WHERE conversation_id=NEW.conversation_id AND message_id=
        CASE WHEN json_valid(NEW.payload_json) THEN json_extract(NEW.payload_json,'$.replyTo') END;
    INSERT INTO channel_pending SELECT * FROM oab_pending_source WHERE message_id=NEW.message_id;
END;
CREATE TRIGGER IF NOT EXISTS oab_message_retried AFTER UPDATE OF payload_json ON channel_messages BEGIN
    DELETE FROM channel_pending WHERE message_id=NEW.message_id;
    INSERT INTO channel_pending SELECT * FROM oab_pending_source WHERE message_id=NEW.message_id;
END;
CREATE TRIGGER IF NOT EXISTS oab_ack_added AFTER INSERT ON channel_acks BEGIN
    DELETE FROM channel_pending WHERE message_id=NEW.message_id AND attempt=coalesce(json_extract(NEW.payload_json,'$.attemptCount'),1)
        AND json_extract(NEW.payload_json,'$.state') IN ('answered','failed');
    UPDATE channel_pending SET due=NULL WHERE message_id=NEW.message_id AND attempt=coalesce(json_extract(NEW.payload_json,'$.attemptCount'),1)
        AND json_extract(NEW.payload_json,'$.state')='displayed_to_client';
END;
