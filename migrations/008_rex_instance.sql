-- Restored terminals may have identical IDs but a new shell in place of the agent.
-- Leave older bindings unverified until explicitly adopted on the current server.
ALTER TABLE incarnations ADD COLUMN rex_instance_id TEXT;
