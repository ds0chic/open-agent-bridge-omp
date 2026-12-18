-- Schema v5: explicit 'unknown' state in pending/trigger, pending peer reply guard,
-- client request TTL index, conversation controls table, and message ordering index.
DROP TRIGGER IF EXISTS oab_ack_added;
DROP TRIGGER IF EXISTS oab_message_added;
DROP VIEW IF EXISTS oab_pending_source;

CREATE VIEW oab_pending_source AS
WITH delivery AS (
    SELECT m.*,
        CASE WHEN json_valid(m.payload_json) THEN coalesce(json_extract(m.payload_json,'$.attemptCount'),1) END AS attempt,
        EXISTS (SELECT 1 FROM oab_receipt_source a WHERE a.message_id=m.message_id
            AND a.conversation_id=m.conversation_id
            AND json_extract(a.payload_json,'$.state') IN ('native_inserted','displayed_to_client')) AS positive
    FROM channel_messages m
)
SELECT m.message_id, m.conversation_id, m.created_at, m.attempt,
    CASE WHEN NOT m.positive THEN json_extract(m.payload_json,'$.expiresAt') END AS due
FROM delivery m
WHERE CASE WHEN json_valid(m.payload_json) THEN coalesce(json_extract(m.payload_json,'$.expectsResponse'),1) END
    AND NOT EXISTS (SELECT 1 FROM channel_messages r WHERE r.conversation_id=m.conversation_id
        AND CASE WHEN json_valid(r.payload_json) THEN json_extract(r.payload_json,'$.replyTo') END=m.message_id
        AND json_type(r.payload_json,'$._oabPeerReplyPending') IS NOT 'true')
    AND NOT EXISTS (SELECT 1 FROM channel_acks a WHERE a.message_id=m.message_id
        AND a.conversation_id=m.conversation_id
        AND (json_extract(a.payload_json,'$.state')='answered'
            OR (json_extract(a.payload_json,'$.state') IN ('failed','unknown')
                AND coalesce(json_extract(a.payload_json,'$.attemptCount'),1)=m.attempt AND NOT m.positive)));

DELETE FROM channel_pending;
INSERT INTO channel_pending SELECT * FROM oab_pending_source;

CREATE TRIGGER oab_message_added AFTER INSERT ON channel_messages BEGIN
    INSERT INTO channel_heads SELECT * FROM oab_heads_source WHERE message_id=NEW.message_id
        ON CONFLICT(conversation_id) DO UPDATE SET message_id=excluded.message_id, seq=excluded.seq,
        created_at=excluded.created_at, identity=excluded.identity, sender=excluded.sender, recipient=excluded.recipient
        WHERE (excluded.created_at,excluded.seq)>(channel_heads.created_at,channel_heads.seq);
    DELETE FROM channel_pending WHERE conversation_id=NEW.conversation_id AND message_id=
        CASE WHEN json_valid(NEW.payload_json) AND json_type(NEW.payload_json,'$._oabPeerReplyPending') IS NOT 'true'
            THEN json_extract(NEW.payload_json,'$.replyTo') END;
    INSERT INTO channel_pending SELECT * FROM oab_pending_source WHERE message_id=NEW.message_id;
END;

CREATE TRIGGER oab_ack_added AFTER INSERT ON channel_acks
WHEN json_extract(NEW.payload_json,'$.state') IN ('answered','failed','unknown','displayed_to_client','native_inserted')
BEGIN
    DELETE FROM channel_pending WHERE message_id=NEW.message_id AND conversation_id=NEW.conversation_id;
    INSERT INTO channel_pending SELECT * FROM oab_pending_source
        WHERE message_id=NEW.message_id AND conversation_id=NEW.conversation_id;
END;

CREATE INDEX IF NOT EXISTS idx_client_requests_created_at ON oab_client_requests(created_at);

CREATE TABLE IF NOT EXISTS oab_conversation_controls (
    conversation_id TEXT PRIMARY KEY,
    identity TEXT NOT NULL,
    multi_turn INTEGER NOT NULL DEFAULT 0,
    max_turns INTEGER NOT NULL DEFAULT 20,
    turn_count INTEGER NOT NULL DEFAULT 0,
    paused INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_conv_created ON channel_messages(conversation_id, created_at);
