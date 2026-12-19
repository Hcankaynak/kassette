-- Key lookups ("every event for order X") are the most common browser filter.
-- Exact and prefix key filters use this index; "contains" still scans.
CREATE INDEX messages_tape_key ON messages(tape_id, key, seq);
