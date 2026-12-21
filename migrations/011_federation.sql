-- Cross-host federation: peers, local host identity, proxy agents for remote
-- peers, a `peer_federation` delivery transport, and paired obligations.
-- Foreign keys are disabled outside the transaction by the migration runner so
-- the `agents` and `deliveries` rebuilds preserve every dependent row.

CREATE TABLE local_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE peers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    label TEXT NOT NULL UNIQUE,
    remote_host_id TEXT UNIQUE,
    transport TEXT NOT NULL CHECK (transport IN ('rex_forward', 'unix_socket')),
    endpoint TEXT NOT NULL,
    remote_socket TEXT NOT NULL DEFAULT '~/.local/state/crest/crest.sock',
    source TEXT NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'rex_hosts')),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE agents_v11 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_name TEXT NOT NULL,
    home_cwd TEXT NOT NULL,
    parent_agent_id INTEGER REFERENCES agents_v11(id),
    parentless INTEGER NOT NULL DEFAULT 0,
    delivery_transport TEXT NOT NULL DEFAULT 'rex_prompt'
        CHECK (delivery_transport IN ('rex_prompt', 'socket_inbox', 'peer_remote')),
    archived_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    waiter_last_contact_ms INTEGER,
    waiter_retired_at_ms INTEGER,
    waiter_persistent INTEGER NOT NULL DEFAULT 0 CHECK (waiter_persistent IN (0, 1)),
    peer_id INTEGER REFERENCES peers(id),
    remote_agent_name TEXT
);

INSERT INTO agents_v11 (
    id, public_name, home_cwd, parent_agent_id, parentless, delivery_transport,
    archived_at_ms, created_at_ms, waiter_last_contact_ms, waiter_retired_at_ms,
    waiter_persistent
)
SELECT
    id, public_name, home_cwd, parent_agent_id, parentless, delivery_transport,
    archived_at_ms, created_at_ms, waiter_last_contact_ms, waiter_retired_at_ms,
    waiter_persistent
FROM agents;

DROP TABLE agents;
ALTER TABLE agents_v11 RENAME TO agents;

CREATE INDEX idx_agents_public_name ON agents(public_name, archived_at_ms);
CREATE UNIQUE INDEX idx_agents_peer_remote
    ON agents(peer_id, remote_agent_name)
    WHERE delivery_transport = 'peer_remote';

CREATE TABLE deliveries_v11 (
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
    updated_at_ms INTEGER NOT NULL,
    delivery_transport TEXT NOT NULL DEFAULT 'rex_prompt'
        CHECK (delivery_transport IN ('rex_prompt', 'socket_inbox', 'ask_pull', 'peer_federation')),
    peer_next_attempt_at_ms INTEGER,
    peer_attempts INTEGER NOT NULL DEFAULT 0
);

INSERT INTO deliveries_v11 (
    id, message_id, target_agent_id, target_incarnation_id, schedule_id,
    scheduled_at_ms, outcome, submission_evidence, hold_reason, error_message,
    cancellation_requester_agent_id, cancellation_reason, cancelled_at_ms,
    created_at_ms, updated_at_ms, delivery_transport
)
SELECT
    id, message_id, target_agent_id, target_incarnation_id, schedule_id,
    scheduled_at_ms, outcome, submission_evidence, hold_reason, error_message,
    cancellation_requester_agent_id, cancellation_reason, cancelled_at_ms,
    created_at_ms, updated_at_ms, delivery_transport
FROM deliveries;

DROP TABLE deliveries;
ALTER TABLE deliveries_v11 RENAME TO deliveries;

CREATE INDEX idx_deliveries_outcome ON deliveries(outcome, scheduled_at_ms, created_at_ms);
CREATE INDEX idx_deliveries_schedule ON deliveries(schedule_id, outcome);
CREATE INDEX idx_deliveries_socket_inbox
    ON deliveries(delivery_transport, target_agent_id, outcome, scheduled_at_ms, id);
CREATE INDEX idx_deliveries_message_id ON deliveries(message_id);
CREATE INDEX idx_deliveries_peer_federation
    ON deliveries(delivery_transport, outcome, peer_next_attempt_at_ms, id);

-- One row per ask that crosses hosts, on both hosts. The local ask message and
-- obligation exist on each side; this row links them to the remote ask.
CREATE TABLE federated_obligations (
    local_ask_message_id INTEGER PRIMARY KEY REFERENCES messages(id),
    peer_id INTEGER NOT NULL REFERENCES peers(id),
    direction TEXT NOT NULL CHECK (direction IN ('outbound', 'inbound')),
    remote_ask_message_id INTEGER,
    remote_counterparty_name TEXT NOT NULL,
    peer_idempotency_key TEXT NOT NULL UNIQUE,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_federated_obligations_remote
    ON federated_obligations(peer_id, direction, remote_ask_message_id);

-- Replay ledger for inbound peer requests: a repeated key returns the stored response.
CREATE TABLE peer_inbound_ledger (
    peer_id INTEGER NOT NULL REFERENCES peers(id),
    method TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (peer_id, method, idempotency_key)
);
