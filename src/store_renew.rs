//! Durable `clear` and `renew` state transitions implemented on [`Store`].

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::domain::{
    AgentId, ClearId, ClearState, DeliveryOutcome, IncarnationId, IncarnationState, MessageId,
    MessageKind, OperationId, OperationOutcome, OscState, RenewId, RenewPhase, ReplyDelivery,
    RotationTiming, TimeoutDisposition, clear_protocol_for,
};
use crate::envelope;
use crate::rex::RexSnapshot;
use crate::store::{
    AgentRecord, NewMessageSpec, RecoveryReport, Store, StoreError,
    insert_message_and_delivery_in_tx, load_agent_by_id,
};

/// Default prompt-to-clear/clear-to-prompt settle gap (1.5 seconds).
pub const DEFAULT_CLEAR_SETTLE_MS: i64 = 1_500;
/// Default deadline before emitting a silence notice when session rotation isn't yet observed (60 seconds).
pub const DEFAULT_RENEW_SILENCE_MS: i64 = 60_000;
/// Default post-injection unproven abandonment deadline (5 minutes).
pub const DEFAULT_RENEW_ABANDON_MS: i64 = 5 * 60 * 1000;

/// Durable standalone backend clear record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClearRecord {
    pub clear_id: ClearId,
    pub operation_id: OperationId,
    pub agent_id: AgentId,
    pub public_name: String,
    pub incarnation_id: IncarnationId,
    pub rex_session_id: String,
    pub rex_block_id: String,
    pub backend_kind: String,
    pub command: String,
    pub rotation_timing: RotationTiming,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pre_clear_native_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub post_clear_native_session_id: Option<String>,
    pub settle_gap_ms: i64,
    pub state: ClearState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submitted_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_at_ms: Option<i64>,
    pub created_at_ms: i64,
}

/// Parameters for creating a durable `renew` policy/cycle.
#[derive(Debug, Clone, Copy)]
pub struct RenewSpec<'a> {
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub requester_agent_id: Option<AgentId>,
    pub prepare_prompt: &'a str,
    pub resume_prompt: &'a str,
    pub on_timeout: TimeoutDisposition,
    pub prepare_timeout_ms: i64,
    pub every_ms: Option<i64>,
    pub scheduled_at_ms: i64,
    pub settle_gap_ms: i64,
    pub now_ms: i64,
}

/// Durable context `renew` policy/cycle record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewRecord {
    pub renew_id: RenewId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<i64>,
    pub agent_id: AgentId,
    pub public_name: String,
    pub incarnation_id: IncarnationId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requester_agent_id: Option<AgentId>,
    pub on_timeout: TimeoutDisposition,
    pub prepare_timeout_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub every_ms: Option<i64>,
    pub cycle: i64,
    pub scheduled_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_remaining_ms: Option<i64>,
    pub phase: RenewPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ask_message_id: Option<MessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepare_deadline_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pre_clear_native_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clear_submitted_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inject_submitted_at_ms: Option<i64>,
    pub settle_gap_ms: i64,
    pub created_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
}

/// Dispatch payload for executing a `renew` cycle's `/clear` or `/new` step.
#[derive(Debug, Clone)]
pub struct RenewClearWork {
    pub renew_id: RenewId,
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub rex_session_id: String,
    pub rex_block_id: String,
    pub command: String,
    pub rotation_timing: RotationTiming,
}

/// Dispatch payload for injecting a `renew` cycle's resume prompt.
#[derive(Debug, Clone)]
pub struct RenewInjectWork {
    pub renew_id: RenewId,
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub rex_session_id: String,
    pub rex_block_id: String,
    pub rotation_timing: RotationTiming,
    pub envelope_text: String,
}

impl Store {
    /// Declare a standalone backend clear before any Rex write.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if backend is incompatible, an active renew/clear conflicts,
    /// a previous `unknown` clear lacks rotation proof, or SQLite fails.
    pub fn declare_clear(
        &mut self,
        target: &AgentRecord,
        settle_gap_ms: i64,
        idempotency_key: Option<&str>,
        now_ms: i64,
    ) -> Result<ClearRecord, StoreError> {
        let inc_id = target.incarnation_id.ok_or_else(|| {
            StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation; run `crest who --all`",
                target.public_name
            ))
        })?;
        let backend_kind = target.backend_kind.as_deref().unwrap_or("unknown");
        let proto = clear_protocol_for(backend_kind).ok_or_else(|| StoreError::Conflict {
            code: "incompatible_runtime",
            message: format!("backend `{backend_kind}` does not define a Crest clear command; clear supports claude, codex, opencode, agy, pi, and grok"),
        })?;
        ensure_on_clear_native_session(
            inc_id,
            backend_kind,
            proto.rotation_timing,
            target.native_session_id.as_deref(),
        )?;

        let tx = self.conn.transaction()?;
        ensure_no_clear_conflicts_tx(&tx, inc_id)?;

        tx.execute(
            "INSERT INTO operations (kind, agent_id, incarnation_id, idempotency_key, outcome, intent_json, created_at_ms, updated_at_ms)
             VALUES ('clear', ?1, ?2, ?3, 'declared', ?4, ?5, ?5)",
            params![
                target.agent_id,
                inc_id,
                idempotency_key,
                json!({ "command": proto.command, "rotation_timing": proto.rotation_timing }).to_string(),
                now_ms
            ],
        )?;
        let operation_id =
            OperationId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;

        tx.execute(
            "INSERT INTO clears (
                 operation_id, agent_id, incarnation_id, command, rotation_timing,
                 pre_clear_native_session_id, settle_gap_ms, state, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'declared', ?8)",
            params![
                operation_id,
                target.agent_id,
                inc_id,
                proto.command,
                proto.rotation_timing,
                target.native_session_id,
                settle_gap_ms,
                now_ms
            ],
        )?;
        let clear_id =
            ClearId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        let rec = load_clear_record(&tx, clear_id)?;
        tx.commit()?;
        Ok(rec)
    }

    /// Return how many milliseconds remain before writing a clear/prompt to `incarnation_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn remaining_prompt_settle_ms(
        &self,
        incarnation_id: IncarnationId,
        settle_gap_ms: i64,
        now_ms: i64,
    ) -> Result<i64, StoreError> {
        let last_ts: Option<i64> = self
            .conn
            .query_row(
                "SELECT last_prompt_submitted_at_ms FROM incarnations WHERE id = ?1",
                params![incarnation_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        Ok(last_ts.map_or(0, |ts| {
            ts.saturating_add(settle_gap_ms)
                .saturating_sub(now_ms)
                .max(0)
        }))
    }

    /// Persist `submitted` intent for a standalone `clear` right before writing frames to Rex.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn mark_clear_submitted(
        &mut self,
        clear_id: ClearId,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let (op_id, inc_id): (OperationId, IncarnationId) = tx.query_row(
            "SELECT operation_id, incarnation_id FROM clears WHERE id = ?1",
            params![clear_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.execute(
            "UPDATE clears SET state = 'submitted', submitted_at_ms = ?1 WHERE id = ?2 AND state = 'declared'",
            params![now_ms, clear_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'submitted', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, op_id],
        )?;
        tx.execute(
            "UPDATE incarnations SET last_prompt_submitted_at_ms = ?1 WHERE id = ?2",
            params![now_ms, inc_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Complete Rex submission for a standalone `clear` (`OnNextPrompt` -> `Succeeded`, `OnClear` -> `AwaitingRotation` or `Succeeded` if already rotated).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn complete_clear_after_rex(
        &mut self,
        clear_id: ClearId,
        now_ms: i64,
    ) -> Result<ClearRecord, StoreError> {
        let tx = self.conn.transaction()?;
        let current = load_clear_record(&tx, clear_id)?;
        let current_native: Option<String> = tx.query_row(
            "SELECT native_session_id FROM incarnations WHERE id = ?1",
            params![current.incarnation_id],
            |r| r.get(0),
        )?;
        let base_ts = current.submitted_at_ms.unwrap_or(now_ms);
        bump_queued_deliveries_past_settle_tx(
            &tx,
            current.incarnation_id,
            base_ts,
            current.settle_gap_ms,
        )?;

        let rotated = rotation_observed(
            current.pre_clear_native_session_id.as_deref(),
            current_native.as_deref(),
        );
        if current.rotation_timing == RotationTiming::OnNextPrompt || rotated {
            forget_cleared_session_tx(&tx, &current)?;
            let post_id = rotated.then_some(current_native.as_deref()).flatten();
            tx.execute(
                "UPDATE clears
                 SET state = 'succeeded', post_clear_native_session_id = ?1, resolved_at_ms = ?2
                 WHERE id = ?3",
                params![post_id, now_ms, clear_id],
            )?;
            tx.execute(
                "UPDATE operations SET outcome = 'succeeded', updated_at_ms = ?1 WHERE id = ?2",
                params![now_ms, current.operation_id],
            )?;
        } else {
            tx.execute(
                "UPDATE clears SET state = 'awaiting_rotation' WHERE id = ?1",
                params![clear_id],
            )?;
            tx.execute(
                "UPDATE operations SET outcome = 'accepted', updated_at_ms = ?1 WHERE id = ?2",
                params![now_ms, current.operation_id],
            )?;
        }
        let updated = load_clear_record(&tx, clear_id)?;
        tx.commit()?;
        Ok(updated)
    }

    /// Fail/reject a standalone `clear` when no clear bytes were accepted.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn fail_clear(
        &mut self,
        clear_id: ClearId,
        rejected: bool,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let op_id: OperationId = tx.query_row(
            "SELECT operation_id FROM clears WHERE id = ?1",
            params![clear_id],
            |r| r.get(0),
        )?;
        let op_outcome = if rejected {
            OperationOutcome::Rejected
        } else {
            OperationOutcome::Failed
        };
        tx.execute(
            "UPDATE clears SET state = 'failed', resolved_at_ms = ?1 WHERE id = ?2",
            params![now_ms, clear_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = ?1, detail_json = ?2, updated_at_ms = ?3 WHERE id = ?4",
            params![op_outcome, detail, now_ms, op_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Mark a standalone `clear` `unknown` on transport ambiguity after writing.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn mark_clear_unknown(
        &mut self,
        clear_id: ClearId,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let rec = load_clear_record(&tx, clear_id)?;
        forget_cleared_session_tx(&tx, &rec)?;
        let base_ts = rec.submitted_at_ms.unwrap_or(now_ms);
        bump_queued_deliveries_past_settle_tx(&tx, rec.incarnation_id, base_ts, rec.settle_gap_ms)?;
        tx.execute(
            "UPDATE clears SET state = 'unknown', resolved_at_ms = ?1 WHERE id = ?2",
            params![now_ms, clear_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'unknown', detail_json = ?1, updated_at_ms = ?2 WHERE id = ?3",
            params![reason, now_ms, rec.operation_id],
        )?;
        let summary = format!(
            "clear {clear_id} for `{}` (incarnation {}) ended `unknown`: {reason}",
            rec.public_name, rec.incarnation_id
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, operation_id, summary, created_at_ms)
             VALUES ('clear_unknown', ?1, ?2, ?3, ?4, ?5)",
            params![rec.agent_id, rec.incarnation_id, rec.operation_id, summary, now_ms],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Fetch a standalone `clear` record by ID.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if absent or SQLite fails.
    pub fn get_clear(&self, clear_id: ClearId) -> Result<ClearRecord, StoreError> {
        load_clear_record(&self.conn, clear_id)
    }

    /// Return whether an active standalone `clear` or `renew` holds deliveries to `incarnation_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn incarnation_clear_or_renew_hold(
        &self,
        incarnation_id: IncarnationId,
    ) -> Result<Option<&'static str>, StoreError> {
        let clear_hold: bool = self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM clears
                    WHERE incarnation_id = ?1
                      AND state IN ('declared', 'submitted', 'awaiting_rotation')
                )",
            )?
            .query_row(params![incarnation_id.get()], |r| r.get::<_, i64>(0))?
            != 0;
        if clear_hold {
            return Ok(Some("clear_in_progress"));
        }
        let renew_hold: bool = self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM renews
                    WHERE incarnation_id = ?1
                      AND phase IN ('ready', 'clearing', 'injected')
                )",
            )?
            .query_row(params![incarnation_id.get()], |r| r.get::<_, i64>(0))?
            != 0;
        Ok(renew_hold.then_some("renew_in_progress"))
    }

    /// Create a durable `renew` cycle or recurring policy on an exact `Ready` incarnation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on non-Ready target, incompatible backend, duplicate active renew,
    /// or SQLite failure.
    pub fn create_renew(&mut self, spec: RenewSpec<'_>) -> Result<RenewRecord, StoreError> {
        validate_renew_spec(&spec)?;
        let target = self.resolve_by_incarnation_id(spec.incarnation_id)?;
        if target.agent_id != spec.agent_id
            || target.incarnation_state != Some(IncarnationState::Ready)
        {
            return Err(StoreError::Conflict {
                code: "renew_target_not_ready",
                message: format!(
                    "incarnation {} on agent {} is not `ready`; check `crest who --all`",
                    spec.incarnation_id, spec.agent_id
                ),
            });
        }
        let backend_kind = target.backend_kind.as_deref().unwrap_or("unknown");
        let proto = clear_protocol_for(backend_kind).ok_or_else(|| StoreError::Conflict {
            code: "incompatible_runtime",
            message: format!("backend `{backend_kind}` does not define a Crest clear command; clear supports claude, codex, opencode, agy, pi, and grok"),
        })?;
        ensure_on_clear_native_session(
            spec.incarnation_id,
            backend_kind,
            proto.rotation_timing,
            target.native_session_id.as_deref(),
        )?;

        let tx = self.conn.transaction()?;
        let renew_id = insert_renew_tx(&tx, &spec)?;
        let rec = load_renew_record(&tx, renew_id)?;
        tx.commit()?;
        Ok(rec)
    }

    /// Sample live Rex snapshot occupancy (`working`/`blocked`) for scheduled `--every` renews.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn tick_renew_occupancy(
        &mut self,
        snapshot: &RexSnapshot,
        max_sample_allowance_ms: i64,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let rows = {
            let mut stmt = tx.prepare_cached(
                "SELECT r.id, r.schedule_id, i.rex_session_id, i.rex_block_id,
                        r.active_remaining_ms, r.occupancy_sampled_at_ms
                 FROM renews r
                 JOIN incarnations i ON i.id = r.incarnation_id
                 WHERE r.phase = 'scheduled'
                   AND r.every_ms IS NOT NULL
                   AND i.state = 'ready'",
            )?;
            let mapped = stmt.query_map([], |r| {
                Ok(OccupancyRow {
                    renew_id: r.get(0)?,
                    schedule_id: r.get(1)?,
                    rex_session_id: r.get(2)?,
                    rex_block_id: r.get(3)?,
                    active_remaining_ms: r.get(4)?,
                    occupancy_sampled_at_ms: r.get(5)?,
                })
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };

        for row in rows {
            update_occupancy_row_tx(&tx, &row, snapshot, max_sample_allowance_ms, now_ms)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Advance due `Scheduled` renews to `Preparing`, and settle timed-out `Preparing` renews.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn sweep_renew_prepare_and_timeouts(&mut self, now_ms: i64) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        sweep_due_scheduled_renews_tx(&tx, now_ms)?;
        sweep_prepare_timeouts_tx(&tx, now_ms)?;
        tx.commit()?;
        Ok(())
    }

    /// Emit silence notices (`renew_clear_unproven`) and abandon post-injection unproven cycles.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn sweep_renew_silence_and_abandon(
        &mut self,
        silence_ms: i64,
        abandon_ms: i64,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let active = {
            let mut stmt = tx.prepare_cached(
                "SELECT r.id, r.schedule_id, r.agent_id, r.incarnation_id, r.every_ms, r.cycle, r.phase,
                        r.clear_submitted_at_ms, r.inject_submitted_at_ms, r.silence_notified,
                        r.settle_gap_ms,
                        EXISTS(
                            SELECT 1 FROM renew_attempts ra
                            WHERE ra.renew_id = r.id AND ra.outcome = 'submitted'
                        ) AS has_submitted_attempt
                 FROM renews r
                 WHERE r.phase IN ('clearing', 'injected')",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(ActiveRenewRow {
                    renew_id: r.get(0)?,
                    schedule_id: r.get(1)?,
                    agent_id: r.get(2)?,
                    incarnation_id: r.get(3)?,
                    every_ms: r.get(4)?,
                    cycle: r.get(5)?,
                    phase: r.get(6)?,
                    clear_ts: r.get(7)?,
                    inject_ts: r.get(8)?,
                    silence_notified: r.get::<_, i64>(9)? != 0,
                    settle_gap_ms: r.get(10)?,
                    has_submitted_attempt: r.get::<_, i64>(11)? != 0,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        for row in &active {
            sweep_one_unproven_renew_tx(&tx, row, silence_ms, abandon_ms, now_ms)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Claim at most one `Ready` renew whose settle gap has elapsed and record clear submission intent.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn claim_next_renew_clear(
        &mut self,
        now_ms: i64,
    ) -> Result<Option<RenewClearWork>, StoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<RenewClearCandidate> = tx
            .prepare_cached(
                "SELECT r.id, r.agent_id, r.incarnation_id, i.rex_session_id, i.rex_block_id,
                        i.backend_kind, i.native_session_id, i.last_prompt_submitted_at_ms, r.settle_gap_ms
                 FROM renews r
                 JOIN incarnations i ON i.id = r.incarnation_id
                 WHERE r.phase = 'ready' AND i.state = 'ready'
                 ORDER BY r.id ASC LIMIT 1",
            )?
            .query_row([], |r| {
                Ok(RenewClearCandidate {
                    renew_id: r.get(0)?,
                    agent_id: r.get(1)?,
                    incarnation_id: r.get(2)?,
                    rex_session_id: r.get(3)?,
                    rex_block_id: r.get(4)?,
                    backend_kind: r.get(5)?,
                    native_session_id: r.get(6)?,
                    last_prompt_ts: r.get(7)?,
                    settle_gap_ms: r.get(8)?,
                })
            })
            .optional()?;
        let Some(cand) = row else {
            return Ok(None);
        };
        if cand
            .last_prompt_ts
            .is_some_and(|prev| now_ms < prev.saturating_add(cand.settle_gap_ms))
        {
            return Ok(None);
        }
        let Some(proto) = clear_protocol_for(&cand.backend_kind) else {
            return Ok(None);
        };
        tx.execute(
            "UPDATE renews
             SET phase = 'clearing',
                 pre_clear_native_session_id = ?1,
                 clear_submitted_at_ms = ?2,
                 silence_notified = 0
             WHERE id = ?3 AND phase = 'ready'",
            params![cand.native_session_id, now_ms, cand.renew_id],
        )?;
        tx.execute(
            "UPDATE incarnations SET last_prompt_submitted_at_ms = ?1 WHERE id = ?2",
            params![now_ms, cand.incarnation_id],
        )?;
        tx.execute(
            "INSERT INTO renew_attempts (renew_id, incarnation_id, step, outcome, started_at_ms)
             VALUES (?1, ?2, 'clear', 'submitted', ?3)",
            params![cand.renew_id, cand.incarnation_id, now_ms],
        )?;
        tx.commit()?;
        Ok(Some(RenewClearWork {
            renew_id: cand.renew_id,
            agent_id: cand.agent_id,
            incarnation_id: cand.incarnation_id,
            rex_session_id: cand.rex_session_id,
            rex_block_id: cand.rex_block_id,
            command: proto.command.to_string(),
            rotation_timing: proto.rotation_timing,
        }))
    }

    /// Revert `Clearing -> Ready` when `check_blocked_modal` stopped before writing bytes to Rex.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn revert_renew_clear_blocked(
        &mut self,
        renew_id: RenewId,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE renew_attempts SET outcome = 'rejected', resolved_at_ms = ?1
             WHERE id = (
                 SELECT id FROM renew_attempts
                 WHERE renew_id = ?2 AND step = 'clear' AND outcome = 'submitted'
                 ORDER BY id DESC LIMIT 1
             )",
            params![now_ms, renew_id],
        )?;
        tx.execute(
            "UPDATE renews SET phase = 'ready', clear_submitted_at_ms = NULL WHERE id = ?1 AND phase = 'clearing'",
            params![renew_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Commit Rex clear command result for an active `renew`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_renew_clear_result(
        &mut self,
        renew_id: RenewId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        outcome: &str,
        detail: Option<&str>,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE renew_attempts SET outcome = ?1, evidence_json = ?2, resolved_at_ms = ?3
             WHERE id = (
                 SELECT id FROM renew_attempts
                 WHERE renew_id = ?4 AND step = 'clear' AND outcome = 'submitted'
                 ORDER BY id DESC LIMIT 1
             )",
            params![outcome, detail, now_ms, renew_id],
        )?;
        if matches!(outcome, "accepted" | "unknown") {
            forget_renewed_session_tx(&tx, renew_id, incarnation_id)?;
        }
        if outcome == "unknown" {
            let summary = format!(
                "renew {renew_id} clear submission on incarnation {incarnation_id} ended `unknown`: {}",
                detail.unwrap_or("transport failed")
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
                 VALUES ('renew_clear_unknown', ?1, ?2, ?3, ?4)",
                params![agent_id, incarnation_id, summary, now_ms],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Claim at most one `Clearing` renew eligible for resume injection.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn claim_next_renew_inject(
        &mut self,
        now_ms: i64,
    ) -> Result<Option<RenewInjectWork>, StoreError> {
        let tx = self.conn.transaction()?;
        let rows = {
            let mut stmt = tx.prepare_cached(
                "SELECT r.id, r.agent_id, r.incarnation_id, r.cycle, r.resume_prompt,
                        i.rex_session_id, i.rex_block_id, i.backend_kind,
                        r.pre_clear_native_session_id, i.native_session_id,
                        r.clear_submitted_at_ms, i.last_prompt_submitted_at_ms, r.settle_gap_ms
                 FROM renews r
                 JOIN incarnations i ON i.id = r.incarnation_id
                 WHERE r.phase = 'clearing'
                   AND i.state = 'ready'
                   AND NOT EXISTS (
                       SELECT 1 FROM renew_attempts ra
                       WHERE ra.renew_id = r.id
                         AND ra.step = 'inject'
                         AND r.clear_submitted_at_ms IS NOT NULL
                         AND ra.started_at_ms >= r.clear_submitted_at_ms
                   )
                 ORDER BY r.id ASC",
            )?;
            let mapped = stmt.query_map([], |r| {
                Ok(RenewInjectCandidate {
                    renew_id: r.get(0)?,
                    agent_id: r.get(1)?,
                    incarnation_id: r.get(2)?,
                    cycle: r.get(3)?,
                    resume_prompt: r.get(4)?,
                    rex_session_id: r.get(5)?,
                    rex_block_id: r.get(6)?,
                    backend_kind: r.get(7)?,
                    pre_clear_native_session_id: r.get(8)?,
                    current_native_session_id: r.get(9)?,
                    clear_ts: r.get(10)?,
                    last_prompt_ts: r.get(11)?,
                    settle_gap_ms: r.get(12)?,
                })
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };

        for cand in &rows {
            if let Some(work) = try_claim_inject_candidate_tx(&tx, cand, now_ms)? {
                tx.commit()?;
                return Ok(Some(work));
            }
        }
        Ok(None)
    }

    /// Commit Rex outcome of injecting a `renew` cycle's `resume_prompt`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_renew_inject_result(
        &mut self,
        work: &RenewInjectWork,
        outcome: DeliveryOutcome,
        detail: Option<&str>,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        if outcome == DeliveryOutcome::Queued {
            tx.execute(
                "DELETE FROM renew_attempts
                 WHERE renew_id = ?1 AND step = 'inject' AND outcome = 'submitted'",
                params![work.renew_id],
            )?;
            tx.execute(
                "UPDATE renews SET inject_submitted_at_ms = NULL WHERE id = ?1",
                params![work.renew_id],
            )?;
            tx.commit()?;
            return Ok(());
        }

        finalize_renew_inject_tx(&tx, work, outcome, detail, now_ms)?;
        tx.commit()?;
        Ok(())
    }

    /// Cancel a non-terminal `renew` policy/cycle (`renew-cancel <id> --reason TEXT`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if caller lacks permission, phase is actively `Clearing`
    /// without going unproven, or renew is terminal.
    pub fn cancel_renew(
        &mut self,
        renew_id: RenewId,
        caller: Option<AgentId>,
        reason: &str,
        now_ms: i64,
    ) -> Result<RenewRecord, StoreError> {
        if reason.trim().is_empty() {
            return Err(StoreError::Conflict {
                code: "invalid_reason",
                message: "renew cancellation requires a non-empty --reason".into(),
            });
        }
        let tx = self.conn.transaction()?;
        let current = load_renew_record(&tx, renew_id)?;
        if current.phase.is_terminal() {
            return Err(StoreError::Conflict {
                code: "renew_terminal",
                message: format!(
                    "renew {renew_id} is already `{}`; nothing left to do",
                    current.phase
                ),
            });
        }
        if current.phase == RenewPhase::Clearing {
            let (silence_notified, has_submitted): (bool, bool) = tx.query_row(
                "SELECT r.silence_notified,
                        EXISTS(
                            SELECT 1 FROM renew_attempts ra
                            WHERE ra.renew_id = r.id AND ra.outcome = 'submitted'
                        )
                 FROM renews r WHERE r.id = ?1",
                params![renew_id],
                |r| Ok((r.get::<_, i64>(0)? != 0, r.get::<_, i64>(1)? != 0)),
            )?;
            if !silence_notified || has_submitted {
                return Err(StoreError::Conflict {
                    code: "renew_clearing_active",
                    message: format!(
                        "renew {renew_id} is currently clearing its context; cancel becomes possible once the cycle finishes or goes unproven"
                    ),
                });
            }
        }
        if let Some(caller_id) = caller
            && caller_id != current.agent_id
            && Some(caller_id) != current.requester_agent_id
        {
            return Err(StoreError::Conflict {
                code: "forbidden",
                message: "only the renew requester, target agent, or operator may cancel it; ask one of them to run `crest renew-cancel`".into(),
            });
        }

        if let Some(ask_id) = current.ask_message_id {
            settle_prepare_ask_tx(&tx, ask_id, caller, reason, now_ms)?;
        }
        tx.execute(
            "UPDATE renews SET phase = 'aborted', resolved_at_ms = ?1, termination_reason = ?2 WHERE id = ?3",
            params![now_ms, reason, renew_id],
        )?;
        if current.phase == RenewPhase::Clearing
            && let Some(clear_ts) = current.clear_submitted_at_ms
        {
            bump_queued_deliveries_past_settle_tx(
                &tx,
                current.incarnation_id,
                clear_ts,
                current.settle_gap_ms,
            )?;
        }
        if let Some(sid) = current.schedule_id {
            tx.execute(
                "UPDATE schedules SET state = 'cancelled', resolved_at_ms = ?1, termination_reason = ?2 WHERE id = ?3",
                params![now_ms, reason, sid],
            )?;
        }
        let who = caller.map_or_else(|| "operator".to_string(), |c| format!("agent {c}"));
        let summary = format!(
            "renew {renew_id} on `{}` (incarnation {}) cancelled by {who}: {reason}",
            current.public_name, current.incarnation_id
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('renew_cancelled', ?1, ?2, ?3, ?4)",
            params![current.agent_id, current.incarnation_id, summary, now_ms],
        )?;
        let updated = load_renew_record(&tx, renew_id)?;
        tx.commit()?;
        Ok(updated)
    }

    /// Look up one `renew` record by ID.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if missing.
    pub fn get_renew(&self, renew_id: RenewId) -> Result<RenewRecord, StoreError> {
        load_renew_record(&self.conn, renew_id)
    }

    /// Return whether at least one scheduled `--every` active-occupancy renew exists.
    #[must_use]
    pub fn has_active_occupancy_renews(&self) -> bool {
        self.conn
            .prepare_cached(
                "SELECT EXISTS(
                     SELECT 1 FROM renews
                     WHERE phase = 'scheduled' AND every_ms IS NOT NULL
                 )",
            )
            .and_then(|mut stmt| stmt.query_row([], |r| r.get::<_, i64>(0)))
            .unwrap_or(0)
            != 0
    }
}

struct OccupancyRow {
    renew_id: RenewId,
    schedule_id: Option<i64>,
    rex_session_id: String,
    rex_block_id: String,
    active_remaining_ms: Option<i64>,
    occupancy_sampled_at_ms: Option<i64>,
}

struct ActiveRenewRow {
    renew_id: RenewId,
    schedule_id: Option<i64>,
    agent_id: AgentId,
    incarnation_id: IncarnationId,
    every_ms: Option<i64>,
    cycle: i64,
    phase: RenewPhase,
    clear_ts: Option<i64>,
    inject_ts: Option<i64>,
    silence_notified: bool,
    settle_gap_ms: i64,
    has_submitted_attempt: bool,
}

struct RenewClearCandidate {
    renew_id: RenewId,
    agent_id: AgentId,
    incarnation_id: IncarnationId,
    rex_session_id: String,
    rex_block_id: String,
    backend_kind: String,
    native_session_id: Option<String>,
    last_prompt_ts: Option<i64>,
    settle_gap_ms: i64,
}

struct RenewInjectCandidate {
    renew_id: RenewId,
    agent_id: AgentId,
    incarnation_id: IncarnationId,
    cycle: i64,
    resume_prompt: String,
    rex_session_id: String,
    rex_block_id: String,
    backend_kind: String,
    pre_clear_native_session_id: Option<String>,
    current_native_session_id: Option<String>,
    clear_ts: Option<i64>,
    last_prompt_ts: Option<i64>,
    settle_gap_ms: i64,
}

struct InjectCommitRow {
    schedule_id: Option<i64>,
    every_ms: Option<i64>,
    cycle: i64,
    pre_clear_native_session_id: Option<String>,
    current_native_session_id: Option<String>,
    settle_gap_ms: i64,
}

struct ClearRotationRow {
    clear_id: ClearId,
    operation_id: OperationId,
    state: ClearState,
    pre_clear: Option<String>,
    submitted_at_ms: Option<i64>,
    settle_gap_ms: i64,
}

struct InjectedRenewRow {
    renew_id: RenewId,
    schedule_id: Option<i64>,
    every_ms: Option<i64>,
    cycle: i64,
    pre_clear: Option<String>,
}

struct StrandedClearRow {
    clear_id: ClearId,
    operation_id: OperationId,
    agent_id: AgentId,
    incarnation_id: IncarnationId,
    submitted_at_ms: Option<i64>,
    settle_gap_ms: i64,
}

struct RenewTerminationRow {
    renew_id: RenewId,
    schedule_id: Option<i64>,
    agent_id: AgentId,
    public_name: String,
    ask_message_id: Option<MessageId>,
}

struct DueRenewRow {
    renew_id: RenewId,
    schedule_id: Option<i64>,
    agent_id: AgentId,
    incarnation_id: IncarnationId,
    requester_agent_id: Option<AgentId>,
    prepare_prompt: String,
    resume_prompt: String,
    prepare_timeout_ms: i64,
    cycle: i64,
    due_at_ms: i64,
    settle_gap_ms: i64,
}

struct TimedOutRenewRow {
    renew_id: RenewId,
    schedule_id: Option<i64>,
    agent_id: AgentId,
    incarnation_id: IncarnationId,
    on_timeout: TimeoutDisposition,
    every_ms: Option<i64>,
    cycle: i64,
    ask_message_id: Option<MessageId>,
}

fn ensure_on_clear_native_session(
    inc_id: IncarnationId,
    backend_kind: &str,
    rotation_timing: RotationTiming,
    native_session_id: Option<&str>,
) -> Result<(), StoreError> {
    if rotation_timing == RotationTiming::OnClear && native_session_id.is_none_or(str::is_empty) {
        return Err(StoreError::Conflict {
            code: "missing_native_session",
            message: format!(
                "incarnation {inc_id} (`{backend_kind}`) has no reported `native_session_id`; `{backend_kind}` context reset requires a session hook calling `crest session-report` (install the hook or report the current session first)"
            ),
        });
    }
    Ok(())
}

fn ensure_no_clear_conflicts_tx(
    tx: &Transaction<'_>,
    inc_id: IncarnationId,
) -> Result<(), StoreError> {
    let in_flight_renew: Option<RenewId> = tx
        .query_row(
            "SELECT id FROM renews
             WHERE incarnation_id = ?1
               AND phase IN ('preparing', 'ready', 'clearing', 'injected', 'timed_out')
             LIMIT 1",
            params![inc_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(renew_id) = in_flight_renew {
        return Err(StoreError::Conflict {
            code: "renew_in_flight",
            message: format!(
                "incarnation {inc_id} already has an in-flight renew cycle ({renew_id}); wait for it, or run `crest renew-cancel {renew_id}`"
            ),
        });
    }

    let active_clear: Option<ClearId> = tx
        .query_row(
            "SELECT id FROM clears
             WHERE incarnation_id = ?1 AND state IN ('declared', 'submitted', 'awaiting_rotation')
             LIMIT 1",
            params![inc_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(clear_id) = active_clear {
        return Err(StoreError::Conflict {
            code: "clear_in_progress",
            message: format!(
                "incarnation {inc_id} already has active clear {clear_id}; wait for it to finish (see `crest report --active`)"
            ),
        });
    }

    let unproven_clear: Option<ClearId> = tx
        .query_row(
            "SELECT id FROM clears
             WHERE incarnation_id = ?1
               AND state = 'unknown'
               AND post_clear_native_session_id IS NULL
             ORDER BY id DESC LIMIT 1",
            params![inc_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(prev_id) = unproven_clear {
        return Err(StoreError::Conflict {
            code: "clear_unproven",
            message: format!(
                "incarnation {inc_id} has unproven `unknown` clear {prev_id}; waiting for native session rotation via `crest session-report` before clearing again"
            ),
        });
    }
    Ok(())
}

fn validate_renew_spec(spec: &RenewSpec<'_>) -> Result<(), StoreError> {
    if spec.prepare_timeout_ms <= 0 {
        return Err(StoreError::Conflict {
            code: "invalid_timeout",
            message: "--prepare-timeout must be positive".into(),
        });
    }
    if spec.every_ms.is_some_and(|e| e <= 0) {
        return Err(StoreError::Conflict {
            code: "invalid_interval",
            message: "--every must be positive".into(),
        });
    }
    Ok(())
}

fn insert_renew_tx(tx: &Transaction<'_>, spec: &RenewSpec<'_>) -> Result<RenewId, StoreError> {
    let existing: Option<RenewId> = tx
        .query_row(
            "SELECT id FROM renews
             WHERE incarnation_id = ?1 AND phase NOT IN ('done', 'aborted', 'terminated')
             LIMIT 1",
            params![spec.incarnation_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(prev) = existing {
        return Err(StoreError::Conflict {
            code: "renew_already_active",
            message: format!(
                "incarnation {} already has non-terminal renew {prev}; cancel it with `crest renew-cancel {prev}` first",
                spec.incarnation_id
            ),
        });
    }

    let schedule_id: Option<i64> = if let Some(every_ms) = spec.every_ms {
        tx.execute(
            "INSERT INTO schedules (
                 kind, agent_id, incarnation_id, requester_agent_id, body,
                 interval_ms, clock, next_fire_at_ms, active_remaining_ms,
                 occupancy_sampled_at_ms, cycle, state, created_at_ms
             ) VALUES ('renew', ?1, ?2, ?3, NULL, ?4, 'active', ?5, ?6, NULL, 1, 'active', ?7)",
            params![
                spec.agent_id,
                spec.incarnation_id,
                spec.requester_agent_id,
                every_ms,
                spec.scheduled_at_ms,
                every_ms,
                spec.now_ms
            ],
        )?;
        Some(tx.last_insert_rowid())
    } else {
        None
    };

    tx.execute(
        "INSERT INTO renews (
             schedule_id, agent_id, incarnation_id, requester_agent_id,
             prepare_prompt, resume_prompt, on_timeout, prepare_timeout_ms,
             every_ms, cycle, scheduled_at_ms, active_remaining_ms,
             occupancy_sampled_at_ms, phase, settle_gap_ms, created_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?10, ?11, NULL, 'scheduled', ?12, ?13)",
        params![
            schedule_id,
            spec.agent_id,
            spec.incarnation_id,
            spec.requester_agent_id,
            spec.prepare_prompt,
            spec.resume_prompt,
            spec.on_timeout,
            spec.prepare_timeout_ms,
            spec.every_ms,
            spec.scheduled_at_ms,
            spec.every_ms,
            spec.settle_gap_ms,
            spec.now_ms
        ],
    )?;
    RenewId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
        code: "internal_id",
        message: err.to_string(),
    })
}

fn update_occupancy_row_tx(
    tx: &Transaction<'_>,
    row: &OccupancyRow,
    snapshot: &RexSnapshot,
    max_sample_allowance_ms: i64,
    now_ms: i64,
) -> Result<(), StoreError> {
    let rem = row.active_remaining_ms.unwrap_or(0);
    let is_active_occ = snapshot
        .find_block(&row.rex_session_id, &row.rex_block_id)
        .and_then(|b| b.osc_status.as_ref())
        .is_some_and(|s| matches!(s.state, OscState::Working | OscState::Blocked));
    if is_active_occ {
        let raw_delta = row
            .occupancy_sampled_at_ms
            .map_or(0, |prev| now_ms.saturating_sub(prev));
        let credited = raw_delta.clamp(0, max_sample_allowance_ms);
        let next_rem = rem.saturating_sub(credited).max(0);
        tx.execute(
            "UPDATE renews SET active_remaining_ms = ?1, occupancy_sampled_at_ms = ?2 WHERE id = ?3",
            params![next_rem, now_ms, row.renew_id],
        )?;
        if let Some(sid) = row.schedule_id {
            tx.execute(
                "UPDATE schedules SET active_remaining_ms = ?1, occupancy_sampled_at_ms = ?2 WHERE id = ?3",
                params![next_rem, now_ms, sid],
            )?;
        }
    } else {
        tx.execute(
            "UPDATE renews SET occupancy_sampled_at_ms = NULL WHERE id = ?1",
            params![row.renew_id],
        )?;
        if let Some(sid) = row.schedule_id {
            tx.execute(
                "UPDATE schedules SET occupancy_sampled_at_ms = NULL WHERE id = ?1",
                params![sid],
            )?;
        }
    }
    Ok(())
}

fn sweep_one_unproven_renew_tx(
    tx: &Transaction<'_>,
    row: &ActiveRenewRow,
    silence_ms: i64,
    abandon_ms: i64,
    now_ms: i64,
) -> Result<(), StoreError> {
    let since_ms = match row.phase {
        RenewPhase::Injected => row.inject_ts.or(row.clear_ts),
        _ => row.clear_ts,
    };
    if !row.silence_notified
        && !row.has_submitted_attempt
        && let Some(ts) = since_ms
        && now_ms.saturating_sub(ts) >= silence_ms
    {
        let summary = format!(
            "renew {} cycle {} on incarnation {} has not observed session rotation since {ts}",
            row.renew_id, row.cycle, row.incarnation_id
        );
        tx.execute(
            "UPDATE renews SET silence_notified = 1 WHERE id = ?1",
            params![row.renew_id],
        )?;
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('renew_clear_unproven', ?1, ?2, ?3, ?4)",
            params![row.agent_id, row.incarnation_id, summary, now_ms],
        )?;
    }

    let abandon_info = match row.phase {
        RenewPhase::Injected => row.inject_ts.map(|ts| {
            (
                ts,
                format!(
                    "renew {} cycle {} on incarnation {} ended unproven after resume injection timeout",
                    row.renew_id, row.cycle, row.incarnation_id
                ),
                "session rotation unproven past abandon deadline",
            )
        }),
        RenewPhase::Clearing => row.clear_ts.map(|ts| {
            (
                ts,
                format!(
                    "renew {} cycle {} on incarnation {} ended unproven after clear rotation timeout",
                    row.renew_id, row.cycle, row.incarnation_id
                ),
                "clear rotation unproven past abandon deadline",
            )
        }),
        _ => None,
    };
    if !row.has_submitted_attempt
        && let Some((base_ts, summary, reason)) = abandon_info
        && now_ms.saturating_sub(base_ts) >= abandon_ms
    {
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('renew_cycle_abandoned_unproven', ?1, ?2, ?3, ?4)",
            params![row.agent_id, row.incarnation_id, summary, now_ms],
        )?;
        rearm_or_finish_renew_tx(
            tx,
            row.renew_id,
            row.schedule_id,
            row.every_ms,
            row.cycle,
            RenewPhase::Aborted,
            Some(reason),
            now_ms,
        )?;
        bump_queued_deliveries_past_settle_tx(tx, row.incarnation_id, base_ts, row.settle_gap_ms)?;
    }
    Ok(())
}

fn try_claim_inject_candidate_tx(
    tx: &Transaction<'_>,
    cand: &RenewInjectCandidate,
    now_ms: i64,
) -> Result<Option<RenewInjectWork>, StoreError> {
    let Some(proto) = clear_protocol_for(&cand.backend_kind) else {
        return Ok(None);
    };
    let spacing_base = cand.last_prompt_ts.into_iter().chain(cand.clear_ts).max();
    if let Some(prev) = spacing_base
        && now_ms < prev.saturating_add(cand.settle_gap_ms)
    {
        return Ok(None);
    }
    if proto.rotation_timing == RotationTiming::OnClear
        && !rotation_observed(
            cand.pre_clear_native_session_id.as_deref(),
            cand.current_native_session_id.as_deref(),
        )
    {
        return Ok(None);
    }
    if proto.rotation_timing == RotationTiming::OnNextPrompt {
        let clear_accepted: bool = tx.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM renew_attempts
                 WHERE renew_id = ?1 AND step = 'clear' AND outcome = 'accepted'
                   AND started_at_ms >= COALESCE(?2, 0)
             )",
            params![cand.renew_id, cand.clear_ts],
            |r| r.get(0),
        )?;
        if !clear_accepted {
            return Ok(None);
        }
    }
    let rotation_proved = rotation_observed(
        cand.pre_clear_native_session_id.as_deref(),
        cand.current_native_session_id.as_deref(),
    );
    let envelope_text = envelope::render_renew_resume(
        &cand.renew_id.to_string(),
        &cand.cycle.to_string(),
        &cand.resume_prompt,
        rotation_proved,
    )
    .map_err(|e| StoreError::Conflict {
        code: "envelope_error",
        message: e.to_string(),
    })?;
    tx.execute(
        "UPDATE renews SET inject_submitted_at_ms = ?1 WHERE id = ?2",
        params![now_ms, cand.renew_id],
    )?;
    tx.execute(
        "UPDATE incarnations SET last_prompt_submitted_at_ms = ?1 WHERE id = ?2",
        params![now_ms, cand.incarnation_id],
    )?;
    tx.execute(
        "INSERT INTO renew_attempts (renew_id, incarnation_id, step, outcome, started_at_ms)
         VALUES (?1, ?2, 'inject', 'submitted', ?3)",
        params![cand.renew_id, cand.incarnation_id, now_ms],
    )?;
    Ok(Some(RenewInjectWork {
        renew_id: cand.renew_id,
        agent_id: cand.agent_id,
        incarnation_id: cand.incarnation_id,
        rex_session_id: cand.rex_session_id.clone(),
        rex_block_id: cand.rex_block_id.clone(),
        rotation_timing: proto.rotation_timing,
        envelope_text,
    }))
}

fn finalize_renew_inject_tx(
    tx: &Transaction<'_>,
    work: &RenewInjectWork,
    outcome: DeliveryOutcome,
    detail: Option<&str>,
    now_ms: i64,
) -> Result<(), StoreError> {
    let attempt_outcome = match outcome {
        DeliveryOutcome::Accepted => "accepted",
        DeliveryOutcome::Failed => "rejected",
        _ => "unknown",
    };
    tx.execute(
        "UPDATE renew_attempts SET outcome = ?1, evidence_json = ?2, resolved_at_ms = ?3
         WHERE id = (
             SELECT id FROM renew_attempts
             WHERE renew_id = ?4 AND step = 'inject' AND outcome = 'submitted'
             ORDER BY id DESC LIMIT 1
         )",
        params![attempt_outcome, detail, now_ms, work.renew_id],
    )?;

    let row: Option<InjectCommitRow> = tx
        .query_row(
            "SELECT r.schedule_id, r.every_ms, r.cycle, r.pre_clear_native_session_id,
                    i.native_session_id, r.settle_gap_ms
             FROM renews r
             JOIN incarnations i ON i.id = r.incarnation_id
             WHERE r.id = ?1",
            params![work.renew_id],
            |r| {
                Ok(InjectCommitRow {
                    schedule_id: r.get(0)?,
                    every_ms: r.get(1)?,
                    cycle: r.get(2)?,
                    pre_clear_native_session_id: r.get(3)?,
                    current_native_session_id: r.get(4)?,
                    settle_gap_ms: r.get(5)?,
                })
            },
        )
        .optional()?;
    let Some(info) = row else {
        return Ok(());
    };
    bump_queued_deliveries_past_settle_tx(tx, work.incarnation_id, now_ms, info.settle_gap_ms)?;

    if outcome == DeliveryOutcome::Accepted {
        let rotated = rotation_observed(
            info.pre_clear_native_session_id.as_deref(),
            info.current_native_session_id.as_deref(),
        );
        if work.rotation_timing == RotationTiming::OnClear || rotated {
            rearm_or_finish_renew_tx(
                tx,
                work.renew_id,
                info.schedule_id,
                info.every_ms,
                info.cycle,
                RenewPhase::Done,
                None,
                now_ms,
            )?;
        } else {
            tx.execute(
                "UPDATE renews SET phase = 'injected', silence_notified = 0 WHERE id = ?1",
                params![work.renew_id],
            )?;
        }
    } else {
        tx.execute(
            "UPDATE renews SET phase = 'injected' WHERE id = ?1 AND phase = 'clearing'",
            params![work.renew_id],
        )?;
        if outcome == DeliveryOutcome::Unknown {
            let summary = format!(
                "renew {} resume injection on incarnation {} ended `unknown`: {}",
                work.renew_id,
                work.incarnation_id,
                detail.unwrap_or("transport failed")
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
                 VALUES ('renew_inject_unknown', ?1, ?2, ?3, ?4)",
                params![work.agent_id, work.incarnation_id, summary, now_ms],
            )?;
        }
    }
    Ok(())
}

pub(crate) fn active_renew_summary_for_incarnation(
    conn: &Connection,
    inc_id: IncarnationId,
) -> Result<Option<Value>, StoreError> {
    #[derive(Debug)]
    struct SummaryRow {
        renew_id: RenewId,
        phase: RenewPhase,
        cycle: i64,
        every_ms: Option<i64>,
        scheduled_at_ms: i64,
        active_remaining_ms: Option<i64>,
    }

    let row: Option<SummaryRow> = conn
        .query_row(
            "SELECT id, phase, cycle, every_ms, scheduled_at_ms, active_remaining_ms
             FROM renews
             WHERE incarnation_id = ?1 AND phase NOT IN ('done', 'aborted', 'terminated')
             LIMIT 1",
            params![inc_id],
            |r| {
                Ok(SummaryRow {
                    renew_id: r.get(0)?,
                    phase: r.get(1)?,
                    cycle: r.get(2)?,
                    every_ms: r.get(3)?,
                    scheduled_at_ms: r.get(4)?,
                    active_remaining_ms: r.get(5)?,
                })
            },
        )
        .optional()?;
    Ok(row.map(|r| {
        let mut obj = json!({
            "renew_id": r.renew_id,
            "phase": r.phase,
            "cycle": r.cycle,
            "every_ms": r.every_ms,
        });
        if r.phase == RenewPhase::Scheduled
            && let Some(map) = obj.as_object_mut()
        {
            map.insert("due_at_ms".into(), json!(r.scheduled_at_ms));
            if let Some(rem) = r.active_remaining_ms {
                map.insert("active_remaining_ms".into(), json!(rem));
            }
        }
        obj
    }))
}

pub(crate) fn on_native_session_updated_tx(
    tx: &Transaction<'_>,
    inc_id: IncarnationId,
    new_native_id: &str,
    now_ms: i64,
) -> Result<Vec<ClearId>, StoreError> {
    let mut completed_clears = Vec::new();
    let clear_rows = {
        let mut stmt = tx.prepare(
            "SELECT id, operation_id, state, pre_clear_native_session_id, submitted_at_ms, settle_gap_ms
             FROM clears
             WHERE incarnation_id = ?1
               AND (
                   state = 'awaiting_rotation'
                   OR (state = 'unknown' AND post_clear_native_session_id IS NULL)
               )",
        )?;
        let rows = stmt.query_map(params![inc_id], |r| {
            Ok(ClearRotationRow {
                clear_id: r.get(0)?,
                operation_id: r.get(1)?,
                state: r.get(2)?,
                pre_clear: r.get(3)?,
                submitted_at_ms: r.get(4)?,
                settle_gap_ms: r.get(5)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for cr in clear_rows {
        if !rotation_observed(cr.pre_clear.as_deref(), Some(new_native_id)) {
            continue;
        }
        if cr.state == ClearState::AwaitingRotation {
            tx.execute(
                "UPDATE clears SET state = 'succeeded', post_clear_native_session_id = ?1, resolved_at_ms = ?2 WHERE id = ?3",
                params![new_native_id, now_ms, cr.clear_id],
            )?;
            tx.execute(
                "UPDATE operations SET outcome = 'succeeded', updated_at_ms = ?1 WHERE id = ?2",
                params![now_ms, cr.operation_id],
            )?;
            let base = cr.submitted_at_ms.unwrap_or(now_ms);
            bump_queued_deliveries_past_settle_tx(tx, inc_id, base, cr.settle_gap_ms)?;
            completed_clears.push(cr.clear_id);
        } else if cr.state == ClearState::Unknown {
            tx.execute(
                "UPDATE clears SET post_clear_native_session_id = ?1 WHERE id = ?2",
                params![new_native_id, cr.clear_id],
            )?;
        }
    }

    let injected_renew: Option<InjectedRenewRow> = tx
        .query_row(
            "SELECT id, schedule_id, every_ms, cycle, pre_clear_native_session_id
             FROM renews
             WHERE incarnation_id = ?1 AND phase = 'injected'
             LIMIT 1",
            params![inc_id],
            |r| {
                Ok(InjectedRenewRow {
                    renew_id: r.get(0)?,
                    schedule_id: r.get(1)?,
                    every_ms: r.get(2)?,
                    cycle: r.get(3)?,
                    pre_clear: r.get(4)?,
                })
            },
        )
        .optional()?;
    if let Some(ir) = injected_renew
        && rotation_observed(ir.pre_clear.as_deref(), Some(new_native_id))
    {
        rearm_or_finish_renew_tx(
            tx,
            ir.renew_id,
            ir.schedule_id,
            ir.every_ms,
            ir.cycle,
            RenewPhase::Done,
            None,
            now_ms,
        )?;
    }

    Ok(completed_clears)
}

pub(crate) fn recover_clear_and_renew_tx(
    tx: &Transaction<'_>,
    now_ms: i64,
    report: &mut RecoveryReport,
) -> Result<(), StoreError> {
    let declared_clears: Vec<(ClearId, OperationId)> = {
        let mut stmt =
            tx.prepare("SELECT id, operation_id FROM clears WHERE state = 'declared'")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for (clear_id, op_id) in declared_clears {
        tx.execute(
            "UPDATE clears SET state = 'failed', resolved_at_ms = ?1 WHERE id = ?2",
            params![now_ms, clear_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'failed', updated_at_ms = ?1 WHERE id = ?2 AND outcome = 'declared'",
            params![now_ms, op_id],
        )?;
    }

    let stranded_clears = {
        let mut stmt = tx.prepare(
            "SELECT id, operation_id, agent_id, incarnation_id, submitted_at_ms, settle_gap_ms
             FROM clears
             WHERE state IN ('submitted', 'awaiting_rotation')",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(StrandedClearRow {
                clear_id: r.get(0)?,
                operation_id: r.get(1)?,
                agent_id: r.get(2)?,
                incarnation_id: r.get(3)?,
                submitted_at_ms: r.get(4)?,
                settle_gap_ms: r.get(5)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for sc in stranded_clears {
        forget_cleared_session_tx(tx, &load_clear_record(tx, sc.clear_id)?)?;
        tx.execute(
            "UPDATE clears SET state = 'unknown', resolved_at_ms = ?1 WHERE id = ?2",
            params![now_ms, sc.clear_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'unknown', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, sc.operation_id],
        )?;
        let base = sc.submitted_at_ms.unwrap_or(now_ms);
        bump_queued_deliveries_past_settle_tx(tx, sc.incarnation_id, base, sc.settle_gap_ms)?;
        let summary = format!(
            "clear {} interrupted while awaiting Rex/rotation; marked `unknown` without retrying",
            sc.clear_id
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, operation_id, summary, created_at_ms)
             VALUES ('clear_unknown', ?1, ?2, ?3, ?4, ?5)",
            params![sc.agent_id, sc.incarnation_id, sc.operation_id, summary, now_ms],
        )?;
        report.notices_created += 1;
    }

    let stranded_attempts: Vec<(i64, RenewId, IncarnationId, String)> = {
        let mut stmt = tx.prepare(
            "SELECT id, renew_id, incarnation_id, step FROM renew_attempts WHERE outcome = 'submitted'",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for (att_id, renew_id, inc_id, step) in stranded_attempts {
        if step == "clear" {
            forget_renewed_session_tx(tx, renew_id, inc_id)?;
        }
        tx.execute(
            "UPDATE renew_attempts SET outcome = 'unknown', resolved_at_ms = ?1 WHERE id = ?2",
            params![now_ms, att_id],
        )?;
        let agent_id: AgentId = tx.query_row(
            "SELECT agent_id FROM renews WHERE id = ?1",
            params![renew_id],
            |r| r.get(0),
        )?;
        let summary = format!(
            "renew {renew_id} step `{step}` on incarnation {inc_id} interrupted after submission; marked `unknown`"
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('renew_attempt_unknown', ?1, ?2, ?3, ?4)",
            params![agent_id, inc_id, summary, now_ms],
        )?;
        report.notices_created += 1;
    }
    Ok(())
}

pub(crate) fn terminate_renews_for_incarnation_tx(
    tx: &Transaction<'_>,
    inc_id: IncarnationId,
    reason: &str,
    now_ms: i64,
) -> Result<(), StoreError> {
    let active = {
        let mut stmt = tx.prepare(
            "SELECT r.id, r.schedule_id, r.agent_id, a.public_name, r.ask_message_id
             FROM renews r
             JOIN agents a ON a.id = r.agent_id
             WHERE r.incarnation_id = ?1 AND r.phase NOT IN ('done', 'aborted', 'terminated')",
        )?;
        let rows = stmt.query_map(params![inc_id], |r| {
            Ok(RenewTerminationRow {
                renew_id: r.get(0)?,
                schedule_id: r.get(1)?,
                agent_id: r.get(2)?,
                public_name: r.get(3)?,
                ask_message_id: r.get(4)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for row in active {
        if let Some(ask_msg_id) = row.ask_message_id {
            settle_prepare_ask_tx(tx, ask_msg_id, None, reason, now_ms)?;
        }
        tx.execute(
            "UPDATE renews SET phase = 'terminated', resolved_at_ms = ?1, termination_reason = ?2 WHERE id = ?3",
            params![now_ms, reason, row.renew_id],
        )?;
        if let Some(sid) = row.schedule_id {
            tx.execute(
                "UPDATE schedules SET state = 'terminated', resolved_at_ms = ?1, termination_reason = ?2 WHERE id = ?3",
                params![now_ms, reason, sid],
            )?;
        }
        let summary = format!(
            "renew {} terminated for `{}` (agent {}, incarnation {inc_id}): {reason}",
            row.renew_id, row.public_name, row.agent_id
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('renew_terminated', ?1, ?2, ?3, ?4)",
            params![row.agent_id, inc_id, summary, now_ms],
        )?;
    }
    Ok(())
}

fn sweep_due_scheduled_renews_tx(tx: &Transaction<'_>, now_ms: i64) -> Result<(), StoreError> {
    let candidates = {
        let mut stmt = tx.prepare_cached(
            "SELECT r.id, r.schedule_id, r.agent_id, r.incarnation_id, r.requester_agent_id,
                    r.prepare_prompt, r.resume_prompt, r.prepare_timeout_ms,
                    r.cycle, r.scheduled_at_ms, r.settle_gap_ms
             FROM renews r
             WHERE r.phase = 'scheduled'
               AND (
                   (r.every_ms IS NULL AND r.scheduled_at_ms <= ?1)
                   OR (r.every_ms IS NOT NULL AND COALESCE(r.active_remaining_ms, r.every_ms) <= 0 AND r.scheduled_at_ms <= ?1)
               )
             ORDER BY r.id ASC",
        )?;
        let rows = stmt.query_map(params![now_ms], |r| {
            Ok(DueRenewRow {
                renew_id: r.get(0)?,
                schedule_id: r.get(1)?,
                agent_id: r.get(2)?,
                incarnation_id: r.get(3)?,
                requester_agent_id: r.get(4)?,
                prepare_prompt: r.get(5)?,
                resume_prompt: r.get(6)?,
                prepare_timeout_ms: r.get(7)?,
                cycle: r.get(8)?,
                due_at_ms: r.get(9)?,
                settle_gap_ms: r.get(10)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for cand in &candidates {
        trigger_one_scheduled_renew_tx(tx, cand, now_ms)?;
    }
    Ok(())
}

fn trigger_one_scheduled_renew_tx(
    tx: &Transaction<'_>,
    cand: &DueRenewRow,
    now_ms: i64,
) -> Result<(), StoreError> {
    let active_clear: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM clears
             WHERE incarnation_id = ?1 AND state IN ('declared', 'submitted', 'awaiting_rotation')
         )",
        params![cand.incarnation_id],
        |r| r.get(0),
    )?;
    if active_clear {
        return Ok(());
    }
    let target = load_agent_by_id(tx, cand.agent_id)?;
    if target.incarnation_id != Some(cand.incarnation_id)
        || target.incarnation_state != Some(IncarnationState::Ready)
    {
        return terminate_renews_for_incarnation_tx(
            tx,
            cand.incarnation_id,
            "target incarnation ceased to be ready",
            now_ms,
        );
    }
    let last_prompt: Option<i64> = tx
        .query_row(
            "SELECT last_prompt_submitted_at_ms FROM incarnations WHERE id = ?1",
            params![cand.incarnation_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if last_prompt.is_some_and(|prev| now_ms < prev.saturating_add(cand.settle_gap_ms)) {
        return Ok(());
    }

    let sender_name = match cand.requester_agent_id {
        Some(rid) => {
            load_agent_by_id(tx, rid).map_or_else(|_| "operator".to_string(), |a| a.public_name)
        }
        None => "operator".to_string(),
    };
    let body = envelope::render_renew_prepare_body(
        cand.renew_id.get(),
        cand.cycle,
        &cand.prepare_prompt,
        &cand.resume_prompt,
        cand.prepare_timeout_ms,
    );
    let queued = insert_message_and_delivery_in_tx(
        tx,
        NewMessageSpec {
            kind: MessageKind::Ask,
            sender_agent_id: Some(target.agent_id),
            recipient: &target,
            reply_to_message_id: None,
            body: &body,
            remind_interval_ms: None,
            reply_delivery: ReplyDelivery::Inject,
            now_ms,
        },
        now_ms,
        None,
        None,
        |msg_id| {
            envelope::render_ask(&sender_name, &msg_id.to_string(), &body)
                .map_err(|e| e.to_string())
        },
    )?;
    tx.execute(
        "UPDATE obligations SET renew_id = ?1 WHERE ask_message_id = ?2",
        params![cand.renew_id, queued.message_id],
    )?;
    let deadline = now_ms.saturating_add(cand.prepare_timeout_ms);
    tx.execute(
        "UPDATE renews SET phase = 'preparing', ask_message_id = ?1, prepare_deadline_ms = ?2 WHERE id = ?3",
        params![queued.message_id, deadline, cand.renew_id],
    )?;
    if let Some(sid) = cand.schedule_id {
        tx.execute(
            "INSERT INTO schedule_firings (schedule_id, cycle, due_at_ms, fired_at_ms, outcome, renew_id)
             VALUES (?1, ?2, ?3, ?4, 'materialized', ?5)",
            params![sid, cand.cycle, cand.due_at_ms, now_ms, cand.renew_id],
        )?;
    }
    Ok(())
}

fn sweep_prepare_timeouts_tx(tx: &Transaction<'_>, now_ms: i64) -> Result<(), StoreError> {
    let timed_out = {
        let mut stmt = tx.prepare_cached(
            "SELECT id, schedule_id, agent_id, incarnation_id, on_timeout, every_ms, cycle, ask_message_id
             FROM renews
             WHERE phase = 'preparing' AND prepare_deadline_ms IS NOT NULL AND prepare_deadline_ms <= ?1",
        )?;
        let rows = stmt.query_map(params![now_ms], |r| {
            Ok(TimedOutRenewRow {
                renew_id: r.get(0)?,
                schedule_id: r.get(1)?,
                agent_id: r.get(2)?,
                incarnation_id: r.get(3)?,
                on_timeout: r.get(4)?,
                every_ms: r.get(5)?,
                cycle: r.get(6)?,
                ask_message_id: r.get(7)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for row in timed_out {
        let summary = format!(
            "renew {} cycle {} prepare ask timed out on incarnation {}; disposition={}",
            row.renew_id,
            row.cycle,
            row.incarnation_id,
            row.on_timeout.as_str()
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, message_id, summary, created_at_ms)
             VALUES ('renew_prepare_timeout', ?1, ?2, ?3, ?4, ?5)",
            params![row.agent_id, row.incarnation_id, row.ask_message_id, summary, now_ms],
        )?;
        if let Some(msg_id) = row.ask_message_id {
            settle_prepare_ask_tx(tx, msg_id, None, "renew prepare timed out", now_ms)?;
        }
        match row.on_timeout {
            TimeoutDisposition::Proceed => {
                tx.execute(
                    "UPDATE renews SET phase = 'ready' WHERE id = ?1 AND phase = 'preparing'",
                    params![row.renew_id],
                )?;
            }
            TimeoutDisposition::Abort => {
                rearm_or_finish_renew_tx(
                    tx,
                    row.renew_id,
                    row.schedule_id,
                    row.every_ms,
                    row.cycle,
                    RenewPhase::Aborted,
                    Some("renew prepare ask timed out"),
                    now_ms,
                )?;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn rearm_or_finish_renew_tx(
    tx: &Transaction<'_>,
    renew_id: RenewId,
    schedule_id: Option<i64>,
    every_ms: Option<i64>,
    cycle: i64,
    terminal_phase: RenewPhase,
    reason: Option<&str>,
    now_ms: i64,
) -> Result<(), StoreError> {
    if let Some(interval) = every_ms {
        let next_cycle = cycle.saturating_add(1);
        tx.execute(
            "UPDATE renews
             SET phase = 'scheduled',
                 cycle = ?1,
                 scheduled_at_ms = ?2,
                 active_remaining_ms = ?3,
                 occupancy_sampled_at_ms = NULL,
                 ask_message_id = NULL,
                 prepare_deadline_ms = NULL,
                 pre_clear_native_session_id = NULL,
                 clear_submitted_at_ms = NULL,
                 inject_submitted_at_ms = NULL,
                 silence_notified = 0
             WHERE id = ?4",
            params![next_cycle, now_ms, interval, renew_id],
        )?;
        if let Some(sid) = schedule_id {
            tx.execute(
                "UPDATE schedules
                 SET cycle = ?1, next_fire_at_ms = ?2, active_remaining_ms = ?3, occupancy_sampled_at_ms = NULL
                 WHERE id = ?4",
                params![next_cycle, now_ms, interval, sid],
            )?;
        }
    } else {
        tx.execute(
            "UPDATE renews SET phase = ?1, resolved_at_ms = ?2, termination_reason = ?3 WHERE id = ?4",
            params![terminal_phase, now_ms, reason, renew_id],
        )?;
    }
    Ok(())
}

fn settle_prepare_ask_tx(
    tx: &Transaction<'_>,
    ask_message_id: MessageId,
    caller: Option<AgentId>,
    reason: &str,
    now_ms: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "UPDATE obligations
         SET state = 'cancelled',
             cancelled_by_agent_id = ?1,
             cancellation_reason = ?2,
             reminders_disabled = 1,
             next_reminder_at_ms = NULL,
             cancelled_waiting_surfaced = 1,
             cancelled_owing_surfaced = 1,
             last_activity_at_ms = ?3
         WHERE ask_message_id = ?4 AND state IN ('open', 'in_progress')",
        params![caller, reason, now_ms, ask_message_id],
    )?;
    Ok(())
}

fn bump_queued_deliveries_past_settle_tx(
    tx: &Transaction<'_>,
    inc_id: IncarnationId,
    base_ts: i64,
    settle_gap_ms: i64,
) -> Result<(), StoreError> {
    let due_floor = base_ts.saturating_add(settle_gap_ms);
    tx.execute(
        "UPDATE deliveries
         SET scheduled_at_ms = MAX(scheduled_at_ms, ?1)
         WHERE target_incarnation_id = ?2 AND outcome = 'queued'",
        params![due_floor, inc_id],
    )?;
    Ok(())
}

// After an on-next-prompt clear the old thread is no longer evidence of
// the current conversation. Preserve the checkpoint and any racing new report.
fn forget_previous_session_tx(
    tx: &Transaction<'_>,
    incarnation_id: IncarnationId,
    previous: Option<&str>,
) -> Result<(), StoreError> {
    if let Some(id) = previous {
        tx.execute(
            "UPDATE incarnations SET native_session_id = NULL, native_session_updated_at_ms = NULL
             WHERE id = ?1 AND native_session_id = ?2 AND state = 'ready'",
            params![incarnation_id, id],
        )?;
    }
    Ok(())
}

fn forget_cleared_session_tx(tx: &Transaction<'_>, clear: &ClearRecord) -> Result<(), StoreError> {
    if clear.rotation_timing == RotationTiming::OnNextPrompt {
        forget_previous_session_tx(
            tx,
            clear.incarnation_id,
            clear.pre_clear_native_session_id.as_deref(),
        )?;
    }
    Ok(())
}

fn forget_renewed_session_tx(
    tx: &Transaction<'_>,
    id: RenewId,
    inc: IncarnationId,
) -> Result<(), StoreError> {
    let (backend, previous): (String, Option<String>) = tx.query_row(
        "SELECT i.backend_kind, r.pre_clear_native_session_id FROM renews r
         JOIN incarnations i ON i.id = r.incarnation_id WHERE r.id = ?1 AND i.id = ?2",
        params![id, inc],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if clear_protocol_for(&backend)
        .is_some_and(|p| p.rotation_timing == RotationTiming::OnNextPrompt)
    {
        forget_previous_session_tx(tx, inc, previous.as_deref())?;
    }
    Ok(())
}

fn rotation_observed(pre_clear: Option<&str>, current_native: Option<&str>) -> bool {
    match current_native {
        Some(new_id) if !new_id.is_empty() => pre_clear != Some(new_id),
        _ => false,
    }
}

fn load_clear_record(conn: &Connection, clear_id: ClearId) -> Result<ClearRecord, StoreError> {
    let rec = conn
        .query_row(
            "SELECT c.id, c.operation_id, c.agent_id, a.public_name, c.incarnation_id,
                    i.rex_session_id, i.rex_block_id, i.backend_kind, c.command,
                    c.rotation_timing, c.pre_clear_native_session_id, c.post_clear_native_session_id,
                    c.settle_gap_ms, c.state, c.submitted_at_ms, c.resolved_at_ms, c.created_at_ms
             FROM clears c
             JOIN agents a ON a.id = c.agent_id
             JOIN incarnations i ON i.id = c.incarnation_id
             WHERE c.id = ?1",
            params![clear_id],
            |r| {
                Ok(ClearRecord {
                    clear_id: r.get(0)?,
                    operation_id: r.get(1)?,
                    agent_id: r.get(2)?,
                    public_name: r.get(3)?,
                    incarnation_id: r.get(4)?,
                    rex_session_id: r.get(5)?,
                    rex_block_id: r.get(6)?,
                    backend_kind: r.get(7)?,
                    command: r.get(8)?,
                    rotation_timing: r.get(9)?,
                    pre_clear_native_session_id: r.get(10)?,
                    post_clear_native_session_id: r.get(11)?,
                    settle_gap_ms: r.get(12)?,
                    state: r.get(13)?,
                    submitted_at_ms: r.get(14)?,
                    resolved_at_ms: r.get(15)?,
                    created_at_ms: r.get(16)?,
                })
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("clear {clear_id} not found")))?;
    Ok(rec)
}

fn load_renew_record(conn: &Connection, renew_id: RenewId) -> Result<RenewRecord, StoreError> {
    let rec = conn
        .query_row(
            "SELECT r.id, r.schedule_id, r.agent_id, a.public_name, r.incarnation_id,
                    r.requester_agent_id, r.on_timeout, r.prepare_timeout_ms, r.every_ms,
                    r.cycle, r.scheduled_at_ms, r.active_remaining_ms, r.phase,
                    r.ask_message_id, r.prepare_deadline_ms, r.pre_clear_native_session_id,
                    r.clear_submitted_at_ms, r.inject_submitted_at_ms, r.settle_gap_ms,
                    r.created_at_ms, r.resolved_at_ms, r.termination_reason
             FROM renews r
             JOIN agents a ON a.id = r.agent_id
             WHERE r.id = ?1",
            params![renew_id],
            |r| {
                Ok(RenewRecord {
                    renew_id: r.get(0)?,
                    schedule_id: r.get(1)?,
                    agent_id: r.get(2)?,
                    public_name: r.get(3)?,
                    incarnation_id: r.get(4)?,
                    requester_agent_id: r.get(5)?,
                    on_timeout: r.get(6)?,
                    prepare_timeout_ms: r.get(7)?,
                    every_ms: r.get(8)?,
                    cycle: r.get(9)?,
                    scheduled_at_ms: r.get(10)?,
                    active_remaining_ms: r.get(11)?,
                    phase: r.get(12)?,
                    ask_message_id: r.get(13)?,
                    prepare_deadline_ms: r.get(14)?,
                    pre_clear_native_session_id: r.get(15)?,
                    clear_submitted_at_ms: r.get(16)?,
                    inject_submitted_at_ms: r.get(17)?,
                    settle_gap_ms: r.get(18)?,
                    created_at_ms: r.get(19)?,
                    resolved_at_ms: r.get(20)?,
                    termination_reason: r.get(21)?,
                })
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("renew {renew_id} not found")))?;
    Ok(rec)
}
