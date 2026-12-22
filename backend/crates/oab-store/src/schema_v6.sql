-- Schema v6: who paused a conversation. 'person', 'limit', or NULL when it is not
-- paused or an older Hub did not say. NULL is treated like a person's pause.
ALTER TABLE oab_conversation_controls ADD COLUMN pause_reason TEXT;

-- This is how 2.4.0 paused a pair at its turn limit. No new task could lift that pause.
UPDATE oab_conversation_controls SET pause_reason = 'limit'
    WHERE paused = 1 AND multi_turn = 1 AND turn_count >= max_turns;
