CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at_ms INTEGER NOT NULL
);

CREATE TABLE agents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_name TEXT NOT NULL UNIQUE,
    home_cwd TEXT NOT NULL,
    parent_agent_id INTEGER REFERENCES agents(id),
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE incarnations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id INTEGER NOT NULL REFERENCES agents(id),
    rex_session_id TEXT NOT NULL,
    rex_block_id TEXT NOT NULL,
    backend_kind TEXT NOT NULL,
    native_session_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('starting', 'ready', 'ended', 'failed', 'unknown')),
    start_operation_id INTEGER,
    started_at_ms INTEGER NOT NULL,
    ended_at_ms INTEGER
);

CREATE UNIQUE INDEX idx_incarnations_live_agent
    ON incarnations(agent_id)
    WHERE state IN ('starting', 'ready');

CREATE UNIQUE INDEX idx_incarnations_live_seat
    ON incarnations(rex_session_id, rex_block_id)
    WHERE state IN ('starting', 'ready');

CREATE UNIQUE INDEX idx_incarnations_live_native_session
    ON incarnations(native_session_id)
    WHERE state IN ('starting', 'ready') AND native_session_id IS NOT NULL;

CREATE TABLE operations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL CHECK (kind IN ('start', 'adopt', 'retire')),
    agent_id INTEGER REFERENCES agents(id),
    incarnation_id INTEGER REFERENCES incarnations(id),
    idempotency_key TEXT UNIQUE,
    outcome TEXT NOT NULL CHECK (outcome IN ('declared', 'submitted', 'accepted', 'rejected', 'failed', 'unknown')),
    detail_json TEXT,
    response_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_operations_outcome ON operations(outcome);

CREATE TABLE messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL CHECK (kind IN ('tell', 'ask', 'progress_reply', 'final_reply', 'reminder', 'system_cancellation')),
    sender_agent_id INTEGER REFERENCES agents(id),
    recipient_agent_id INTEGER NOT NULL REFERENCES agents(id),
    reply_to_message_id INTEGER REFERENCES messages(id),
    body TEXT NOT NULL,
    envelope_text TEXT NOT NULL,
    idempotency_key TEXT UNIQUE,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE obligations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ask_message_id INTEGER NOT NULL UNIQUE REFERENCES messages(id),
    waiting_agent_id INTEGER NOT NULL REFERENCES agents(id),
    owing_agent_id INTEGER NOT NULL REFERENCES agents(id),
    state TEXT NOT NULL CHECK (state IN ('open', 'in_progress', 'resolved', 'cancelled', 'orphaned')),
    resolving_message_id INTEGER REFERENCES messages(id),
    cancelled_by_agent_id INTEGER REFERENCES agents(id),
    cancellation_reason TEXT,
    remind_interval_ms INTEGER,
    next_reminder_at_ms INTEGER,
    reminders_disabled INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    last_activity_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_obligations_due
    ON obligations(state, reminders_disabled, next_reminder_at_ms);

CREATE TABLE deliveries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id INTEGER NOT NULL REFERENCES messages(id),
    target_agent_id INTEGER NOT NULL REFERENCES agents(id),
    target_incarnation_id INTEGER REFERENCES incarnations(id),
    outcome TEXT NOT NULL CHECK (outcome IN ('queued', 'submitted', 'accepted', 'failed', 'unknown')),
    submission_evidence TEXT NOT NULL CHECK (submission_evidence IN ('unchecked', 'observed', 'stalled', 'unobserved')),
    hold_reason TEXT,
    error_message TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_deliveries_outcome ON deliveries(outcome, created_at_ms);

CREATE TABLE operator_notices (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    agent_id INTEGER REFERENCES agents(id),
    incarnation_id INTEGER REFERENCES incarnations(id),
    message_id INTEGER REFERENCES messages(id),
    delivery_id INTEGER REFERENCES deliveries(id),
    operation_id INTEGER REFERENCES operations(id),
    summary TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE idempotency_records (
    key TEXT PRIMARY KEY,
    method TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
