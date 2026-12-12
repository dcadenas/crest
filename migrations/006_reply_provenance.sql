-- Snapshot the identity at reply creation. A later handoff cannot supply these facts.
-- Old replies deliberately retain NULL provenance.
ALTER TABLE messages ADD COLUMN sender_incarnation_id INTEGER REFERENCES incarnations(id);
ALTER TABLE messages ADD COLUMN sender_public_name TEXT;
ALTER TABLE messages ADD COLUMN sender_source TEXT CHECK(sender_source IN ('rex_block','native_session','sender_id'));
CREATE INDEX idx_messages_replies ON messages(reply_to_message_id, id);
