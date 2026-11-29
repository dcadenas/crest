-- Phase 2.4: standalone backend clears and durable context renew policies/cycles.
-- Foreign keys are disabled outside the transaction by the migration runner so
-- rebuilding `operations` preserves existing `operator_notices.operation_id` links.

CREATE TABLE operations_v4 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL CHECK (kind IN ('start', 'adopt', 'retire', 'rename', 'handoff', 'prompt', 'clear', 'renew')),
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

INSERT INTO operations_v4 (
    id, kind, agent_id, incarnation_id, idempotency_key,
    outcome, intent_json, detail_json, response_json, created_at_ms, updated_at_ms
)
SELECT
    id, kind, agent_id, incarnation_id, idempotency_key,
    outcome, intent_json, detail_json, response_json, created_at_ms, updated_at_ms
FROM operations;

DROP TABLE operations;
ALTER TABLE operations_v4 RENAME TO operations;

CREATE UNIQUE INDEX idx_operations_live_idempotency
    ON operations(idempotency_key)
    WHERE idempotency_key IS NOT NULL AND outcome NOT IN ('failed', 'rejected');

CREATE INDEX idx_operations_outcome ON operations(outcome);

ALTER TABLE incarnations ADD COLUMN last_prompt_submitted_at_ms INTEGER;
ALTER TABLE obligations ADD COLUMN renew_id INTEGER;

CREATE TABLE clears (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    operation_id INTEGER NOT NULL REFERENCES operations(id),
    agent_id INTEGER NOT NULL REFERENCES agents(id),
    incarnation_id INTEGER NOT NULL REFERENCES incarnations(id),
    command TEXT NOT NULL,
    rotation_timing TEXT NOT NULL CHECK (rotation_timing IN ('on_clear', 'on_next_prompt')),
    pre_clear_native_session_id TEXT,
    post_clear_native_session_id TEXT,
    settle_gap_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('declared', 'submitted', 'awaiting_rotation', 'succeeded', 'failed', 'unknown')),
    submitted_at_ms INTEGER,
    resolved_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_clears_incarnation_state ON clears(incarnation_id, state, id DESC);

CREATE TABLE renews (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    schedule_id INTEGER REFERENCES schedules(id),
    agent_id INTEGER NOT NULL REFERENCES agents(id),
    incarnation_id INTEGER NOT NULL REFERENCES incarnations(id),
    requester_agent_id INTEGER REFERENCES agents(id),
    prepare_prompt TEXT NOT NULL,
    resume_prompt TEXT NOT NULL,
    on_timeout TEXT NOT NULL CHECK (on_timeout IN ('abort', 'proceed')),
    prepare_timeout_ms INTEGER NOT NULL CHECK (prepare_timeout_ms > 0),
    every_ms INTEGER CHECK (every_ms IS NULL OR every_ms > 0),
    cycle INTEGER NOT NULL DEFAULT 1 CHECK (cycle >= 1),
    scheduled_at_ms INTEGER NOT NULL,
    active_remaining_ms INTEGER,
    occupancy_sampled_at_ms INTEGER,
    phase TEXT NOT NULL CHECK (phase IN (
        'scheduled', 'preparing', 'ready', 'clearing', 'injected',
        'done', 'timed_out', 'aborted', 'terminated'
    )),
    ask_message_id INTEGER REFERENCES messages(id),
    prepare_deadline_ms INTEGER,
    pre_clear_native_session_id TEXT,
    clear_submitted_at_ms INTEGER,
    inject_submitted_at_ms INTEGER,
    silence_notified INTEGER NOT NULL DEFAULT 0,
    settle_gap_ms INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    resolved_at_ms INTEGER,
    termination_reason TEXT
);

CREATE UNIQUE INDEX idx_renews_one_active_per_incarnation
    ON renews(incarnation_id)
    WHERE phase NOT IN ('done', 'aborted', 'terminated');

CREATE INDEX idx_renews_phase_due ON renews(phase, scheduled_at_ms);

CREATE TABLE renew_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    renew_id INTEGER NOT NULL REFERENCES renews(id),
    incarnation_id INTEGER NOT NULL REFERENCES incarnations(id),
    step TEXT NOT NULL CHECK (step IN ('clear', 'inject')),
    outcome TEXT NOT NULL CHECK (outcome IN ('prepared', 'submitted', 'accepted', 'rejected', 'unknown')),
    evidence_json TEXT,
    started_at_ms INTEGER NOT NULL,
    resolved_at_ms INTEGER
);

CREATE INDEX idx_renew_attempts_renew ON renew_attempts(renew_id, started_at_ms);
