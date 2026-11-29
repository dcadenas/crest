-- Phase 2.2: lifecycle parity, placement/attribution, pending renames, archiving,
-- outcome-aware idempotency, and reminder/cancellation tracking.
-- Foreign keys are disabled outside the transaction by the migration runner so
-- table rebuilds preserve existing rows and fail closed on post-commit FK check.

CREATE TABLE agents_v2 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_name TEXT NOT NULL,
    home_cwd TEXT NOT NULL,
    parent_agent_id INTEGER REFERENCES agents_v2(id),
    parentless INTEGER NOT NULL DEFAULT 0,
    delivery_transport TEXT NOT NULL DEFAULT 'rex_prompt' CHECK (delivery_transport IN ('rex_prompt', 'socket_inbox')),
    archived_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL
);

INSERT INTO agents_v2 (id, public_name, home_cwd, parent_agent_id, parentless, delivery_transport, archived_at_ms, created_at_ms)
SELECT id, public_name, home_cwd, parent_agent_id, 0, 'rex_prompt', NULL, created_at_ms
FROM agents;

DROP TABLE agents;
ALTER TABLE agents_v2 RENAME TO agents;

CREATE INDEX idx_agents_public_name ON agents(public_name, archived_at_ms);

CREATE TABLE incarnations_v2 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id INTEGER NOT NULL REFERENCES agents(id),
    rex_session_id TEXT NOT NULL,
    rex_block_id TEXT NOT NULL,
    backend_kind TEXT NOT NULL,
    native_session_id TEXT,
    native_session_updated_at_ms INTEGER,
    pending_rename_name TEXT,
    backend_args_json TEXT NOT NULL DEFAULT '[]',
    requested_model TEXT,
    requested_provider TEXT,
    requested_effort TEXT,
    supersedes_incarnation_id INTEGER REFERENCES incarnations_v2(id),
    state TEXT NOT NULL CHECK (state IN ('starting', 'ready', 'retiring', 'retired', 'lost', 'superseded', 'failed', 'unknown')),
    start_operation_id INTEGER,
    started_at_ms INTEGER NOT NULL,
    ended_at_ms INTEGER
);

INSERT INTO incarnations_v2 (
    id, agent_id, rex_session_id, rex_block_id, backend_kind,
    native_session_id, native_session_updated_at_ms, pending_rename_name,
    backend_args_json, requested_model, requested_provider, requested_effort,
    supersedes_incarnation_id, state, start_operation_id, started_at_ms, ended_at_ms
)
SELECT
    id, agent_id, rex_session_id, rex_block_id, backend_kind,
    native_session_id, NULL, NULL,
    '[]', NULL, NULL, NULL,
    NULL,
    CASE WHEN state = 'ended' THEN 'retired' ELSE state END,
    start_operation_id, started_at_ms, ended_at_ms
FROM incarnations;

DROP TABLE incarnations;
ALTER TABLE incarnations_v2 RENAME TO incarnations;

CREATE UNIQUE INDEX idx_incarnations_ready_agent
    ON incarnations(agent_id)
    WHERE state = 'ready';

CREATE UNIQUE INDEX idx_incarnations_live_seat
    ON incarnations(rex_session_id, rex_block_id)
    WHERE state IN ('starting', 'ready', 'retiring');

CREATE UNIQUE INDEX idx_incarnations_live_native_session
    ON incarnations(native_session_id)
    WHERE state IN ('starting', 'ready', 'retiring') AND native_session_id IS NOT NULL;

CREATE TABLE operations_v2 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL CHECK (kind IN ('start', 'adopt', 'retire', 'rename', 'handoff', 'prompt')),
    agent_id INTEGER REFERENCES agents(id),
    incarnation_id INTEGER REFERENCES incarnations(id),
    idempotency_key TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN ('declared', 'submitted', 'accepted', 'succeeded', 'rejected', 'failed', 'superseded', 'unknown')),
    intent_json TEXT,
    detail_json TEXT,
    response_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

INSERT INTO operations_v2 (
    id, kind, agent_id, incarnation_id, idempotency_key,
    outcome, intent_json, detail_json, response_json, created_at_ms, updated_at_ms
)
SELECT
    id, kind, agent_id, incarnation_id, idempotency_key,
    outcome, NULL, detail_json, response_json, created_at_ms, updated_at_ms
FROM operations;

DROP TABLE operations;
ALTER TABLE operations_v2 RENAME TO operations;

CREATE UNIQUE INDEX idx_operations_live_idempotency
    ON operations(idempotency_key)
    WHERE idempotency_key IS NOT NULL AND outcome NOT IN ('failed', 'rejected');

CREATE INDEX idx_operations_outcome ON operations(outcome);

ALTER TABLE obligations ADD COLUMN snooze_until_ms INTEGER;
ALTER TABLE obligations ADD COLUMN absent_since_ms INTEGER;
ALTER TABLE obligations ADD COLUMN cancelled_waiting_surfaced INTEGER NOT NULL DEFAULT 0;
ALTER TABLE obligations ADD COLUMN cancelled_owing_surfaced INTEGER NOT NULL DEFAULT 0;
ALTER TABLE obligations ADD COLUMN reply_delivery TEXT NOT NULL DEFAULT 'inject' CHECK (reply_delivery IN ('inject', 'pull'));

ALTER TABLE idempotency_records ADD COLUMN outcome TEXT NOT NULL DEFAULT 'succeeded';
ALTER TABLE idempotency_records ADD COLUMN fingerprint TEXT;
