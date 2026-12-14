-- Performance indexes for hot lookup, reconciliation, report, and sweep queries.

CREATE INDEX idx_incarnations_agent_id ON incarnations(agent_id, id DESC);
CREATE INDEX idx_incarnations_block_id ON incarnations(rex_block_id, id DESC);
CREATE INDEX idx_incarnations_pending_rename
    ON incarnations(pending_rename_name)
    WHERE pending_rename_name IS NOT NULL;
CREATE INDEX idx_operations_incarnation_id ON operations(incarnation_id, id DESC);
CREATE INDEX idx_operations_agent_outcome ON operations(agent_id, outcome);
CREATE INDEX idx_operations_name_kinds
    ON operations(kind)
    WHERE kind IN ('adopt', 'start', 'handoff', 'rename');
CREATE INDEX idx_deliveries_message_id ON deliveries(message_id);
CREATE INDEX idx_obligations_waiting ON obligations(waiting_agent_id, state);
CREATE INDEX idx_obligations_owing ON obligations(owing_agent_id, state);
CREATE INDEX idx_renews_agent_phase ON renews(agent_id, phase);
