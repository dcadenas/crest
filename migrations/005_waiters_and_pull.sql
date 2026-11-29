-- Phase 2.5: socket_inbox waiters, ask_pull leases, and ask_pull event sink.

ALTER TABLE agents ADD COLUMN waiter_last_contact_ms INTEGER;
ALTER TABLE agents ADD COLUMN waiter_retired_at_ms INTEGER;

ALTER TABLE deliveries ADD COLUMN delivery_transport TEXT NOT NULL DEFAULT 'rex_prompt'
    CHECK (delivery_transport IN ('rex_prompt', 'socket_inbox', 'ask_pull'));

CREATE INDEX idx_deliveries_socket_inbox
    ON deliveries(delivery_transport, target_agent_id, outcome, scheduled_at_ms, id);

CREATE TABLE ask_pull_leases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ask_message_id INTEGER NOT NULL REFERENCES obligations(ask_message_id),
    waiting_agent_id INTEGER NOT NULL REFERENCES agents(id),
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    claimed_at_ms INTEGER NOT NULL,
    superseded_at_ms INTEGER
);

CREATE INDEX idx_ask_pull_leases_ask
    ON ask_pull_leases(ask_message_id, active);

CREATE TABLE ask_pull_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ask_message_id INTEGER NOT NULL REFERENCES obligations(ask_message_id),
    message_id INTEGER NOT NULL REFERENCES messages(id),
    delivery_id INTEGER NOT NULL REFERENCES deliveries(id),
    event_kind TEXT NOT NULL CHECK (event_kind IN ('reply_progress', 'reply_final', 'cancelled')),
    body TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_ask_pull_events_ask_seq
    ON ask_pull_events(ask_message_id, seq);
