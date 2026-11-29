-- Phase 2.3: delayed one-shot deliveries, repeating schedules, firing ledger,
-- and pre-write cancellation evidence.
-- Foreign keys are disabled outside the transaction by the migration runner so
-- rebuilding `deliveries` preserves existing `operator_notices.delivery_id` links.

CREATE TABLE schedules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL CHECK (kind IN ('tell', 'renew')),
    agent_id INTEGER NOT NULL REFERENCES agents(id),
    incarnation_id INTEGER REFERENCES incarnations(id),
    requester_agent_id INTEGER REFERENCES agents(id),
    body TEXT,
    interval_ms INTEGER NOT NULL CHECK (interval_ms > 0),
    clock TEXT NOT NULL CHECK (clock IN ('wall', 'active')),
    next_fire_at_ms INTEGER NOT NULL,
    active_remaining_ms INTEGER,
    occupancy_sampled_at_ms INTEGER,
    cycle INTEGER NOT NULL DEFAULT 1 CHECK (cycle >= 1),
    state TEXT NOT NULL CHECK (state IN ('active', 'cancelled', 'terminated')),
    unavailable_notified INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT,
    created_at_ms INTEGER NOT NULL,
    resolved_at_ms INTEGER,
    termination_reason TEXT,
    CHECK (
        (kind = 'tell' AND incarnation_id IS NULL AND body IS NOT NULL AND clock = 'wall'
            AND active_remaining_ms IS NULL AND occupancy_sampled_at_ms IS NULL)
        OR
        (kind = 'renew' AND incarnation_id IS NOT NULL AND body IS NULL AND clock = 'active'
            AND active_remaining_ms IS NOT NULL)
    )
);

CREATE UNIQUE INDEX idx_schedules_active_idempotency
    ON schedules(idempotency_key)
    WHERE idempotency_key IS NOT NULL AND state = 'active';

CREATE INDEX idx_schedules_due
    ON schedules(state, clock, next_fire_at_ms);

CREATE TABLE schedule_firings (
    schedule_id INTEGER NOT NULL REFERENCES schedules(id),
    cycle INTEGER NOT NULL CHECK (cycle >= 1),
    due_at_ms INTEGER NOT NULL,
    fired_at_ms INTEGER NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('materialized', 'target_unavailable', 'skipped')),
    message_id INTEGER REFERENCES messages(id),
    renew_id INTEGER,
    detail TEXT,
    PRIMARY KEY (schedule_id, cycle),
    CHECK (message_id IS NULL OR renew_id IS NULL)
);

CREATE TABLE deliveries_v3 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id INTEGER NOT NULL REFERENCES messages(id),
    target_agent_id INTEGER NOT NULL REFERENCES agents(id),
    target_incarnation_id INTEGER REFERENCES incarnations(id),
    schedule_id INTEGER REFERENCES schedules(id),
    scheduled_at_ms INTEGER NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('queued', 'submitted', 'accepted', 'failed', 'unknown', 'cancelled')),
    submission_evidence TEXT NOT NULL CHECK (submission_evidence IN ('unchecked', 'observed', 'stalled', 'unobserved')),
    hold_reason TEXT,
    error_message TEXT,
    cancellation_requester_agent_id INTEGER REFERENCES agents(id),
    cancellation_reason TEXT,
    cancelled_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

INSERT INTO deliveries_v3 (
    id, message_id, target_agent_id, target_incarnation_id,
    schedule_id, scheduled_at_ms, outcome, submission_evidence,
    hold_reason, error_message, cancellation_requester_agent_id,
    cancellation_reason, cancelled_at_ms, created_at_ms, updated_at_ms
)
SELECT
    id, message_id, target_agent_id, target_incarnation_id,
    NULL, created_at_ms, outcome, submission_evidence,
    hold_reason, error_message, NULL,
    NULL, NULL, created_at_ms, updated_at_ms
FROM deliveries;

DROP TABLE deliveries;
ALTER TABLE deliveries_v3 RENAME TO deliveries;

CREATE INDEX idx_deliveries_outcome ON deliveries(outcome, scheduled_at_ms, created_at_ms);
CREATE INDEX idx_deliveries_schedule ON deliveries(schedule_id, outcome);
