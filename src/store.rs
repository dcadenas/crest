//! SQLite durable coordination store and transactional state transitions.

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::domain::{
    AgentId, DeliveryId, DeliveryOutcome, IncarnationId, IncarnationState, MessageId, MessageKind,
    NoticeId, ObligationState, OperationId, OperationOutcome, SubmissionEvidence,
};
use crate::rex::RexSnapshot;

const MIGRATION_001: &str = include_str!("../migrations/001_initial.sql");

/// Default ask reminder cadence (45 minutes).
pub const DEFAULT_REMIND_INTERVAL_MS: i64 = 45 * 60 * 1000;

/// Classified errors raised by the durable store.
#[derive(Debug, Error)]
pub enum StoreError {
    /// Underlying SQLite error.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// Filesystem setup failure when creating database directories.
    #[error("store filesystem error: {0}")]
    Io(#[from] std::io::Error),
    /// Domain conflict or invalid state transition.
    #[error("{code}: {message}")]
    Conflict {
        /// Stable machine-readable error code.
        code: &'static str,
        /// Human-readable reason.
        message: String,
    },
    /// Lookup missed.
    #[error("not_found: {0}")]
    NotFound(String),
}

impl StoreError {
    /// Machine-readable error code for RPC responses.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Sqlite(_) | Self::Io(_) => "internal_error",
            Self::Conflict { code, .. } => code,
            Self::NotFound(_) => "not_found",
        }
    }
}

/// Durable agent summary joined with its latest incarnation if present.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRecord {
    pub agent_id: AgentId,
    pub public_name: String,
    pub home_cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_id: Option<IncarnationId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_state: Option<IncarnationState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rex_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rex_block_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
}

/// Durable obligation summary for `pending` and `ask-info`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObligationRecord {
    pub ask_message_id: MessageId,
    pub waiting_agent_id: AgentId,
    pub waiting_name: String,
    pub owing_agent_id: AgentId,
    pub owing_name: String,
    pub state: ObligationState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolving_message_id: Option<MessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancellation_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remind_interval_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_reminder_at_ms: Option<i64>,
    pub reminders_disabled: bool,
    pub created_at_ms: i64,
    pub last_activity_at_ms: i64,
    pub body: String,
}

/// Queued delivery waiting to be injected into a target Rex block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedDelivery {
    pub delivery_id: DeliveryId,
    pub message_id: MessageId,
    pub kind: MessageKind,
    pub reply_to_message_id: Option<MessageId>,
    pub sender_agent_id: Option<AgentId>,
    pub target_agent_id: AgentId,
    pub target_incarnation_id: IncarnationId,
    pub rex_session_id: String,
    pub rex_block_id: String,
    pub envelope_text: String,
}

/// Durable operator notice entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorNoticeRecord {
    pub notice_id: NoticeId,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_id: Option<IncarnationId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<MessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<DeliveryId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
    pub summary: String,
    pub created_at_ms: i64,
}

/// Summary returned by [`Store::recover`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub operations_marked_unknown: usize,
    pub deliveries_marked_unknown: usize,
    pub incarnations_updated: usize,
    pub notices_created: usize,
}

/// Parameters for declaring a new `start` or `adopt` launch in SQLite.
#[derive(Debug, Clone, Copy)]
pub struct LaunchSpec<'a> {
    pub kind: &'a str,
    pub public_name: &'a str,
    pub home_cwd: &'a str,
    pub parent_agent_id: Option<AgentId>,
    pub rex_session_id: &'a str,
    pub rex_block_id: &'a str,
    pub backend_kind: &'a str,
    pub now_ms: i64,
}

/// Parameters for creating a durable message, queued delivery, and optional ask obligation.
#[derive(Debug, Clone, Copy)]
pub struct NewMessageSpec<'a> {
    pub kind: MessageKind,
    pub sender_agent_id: Option<AgentId>,
    pub recipient: &'a AgentRecord,
    pub reply_to_message_id: Option<MessageId>,
    pub body: &'a str,
    pub remind_interval_ms: Option<i64>,
    pub now_ms: i64,
}

/// Newly created `start` or `adopt` operation + incarnation handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredLaunch {
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub operation_id: OperationId,
}

/// Result of queuing a new message + delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedMessage {
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub target_incarnation_id: IncarnationId,
}

/// SQLite-backed durable state store for Crest.
#[derive(Debug)]
pub struct Store {
    conn: Connection,
}

impl Store {
    /// Open (or create) the SQLite store at `path` and apply schema migrations.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if directory creation, SQLite configuration, or
    /// migrations fail.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.busy_timeout(Duration::from_secs(5))?;
        apply_migrations(&mut conn)?;
        Ok(Self { conn })
    }

    /// Return current epoch milliseconds.
    #[must_use]
    pub fn now_ms() -> i64 {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
    }

    /// Look up a previously committed receipt for `idempotency_key`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Sqlite`] if the query fails.
    pub fn lookup_idempotency(&self, key: &str) -> Result<Option<Value>, StoreError> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT response_json FROM idempotency_records WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?;
        match raw {
            Some(text) => Ok(serde_json::from_str(&text).ok()),
            None => Ok(None),
        }
    }

    /// Record an idempotent response JSON if `key` is provided.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Sqlite`] if the insert fails.
    pub fn record_idempotency(
        &mut self,
        key: &str,
        method: &str,
        response: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let json_text = response.to_string();
        self.conn.execute(
            "INSERT OR IGNORE INTO idempotency_records (key, method, response_json, created_at_ms)
             VALUES (?1, ?2, ?3, ?4)",
            params![key, method, json_text, now_ms],
        )?;
        Ok(())
    }

    /// Idempotently recover stranded `submitted` operations and deliveries to `unknown`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the SQLite transaction fails.
    pub fn recover(&mut self, now_ms: i64) -> Result<RecoveryReport, StoreError> {
        let tx = self.conn.transaction()?;
        let mut report = RecoveryReport::default();

        // Recover stranded submitted operations (`start`, `adopt`, `retire`).
        let stranded_ops: Vec<(OperationId, String, Option<AgentId>, Option<IncarnationId>)> = {
            let mut stmt = tx.prepare(
                "SELECT id, kind, agent_id, incarnation_id FROM operations WHERE outcome = 'submitted'",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        for (op_id, kind, agent_id, inc_id) in stranded_ops {
            tx.execute(
                "UPDATE operations SET outcome = 'unknown', updated_at_ms = ?1 WHERE id = ?2",
                params![now_ms, op_id],
            )?;
            report.operations_marked_unknown += 1;

            if let Some(inc_id) = inc_id {
                let changed = tx.execute(
                    "UPDATE incarnations SET state = ?1 WHERE id = ?2 AND state = 'starting'",
                    params![IncarnationState::Unknown, inc_id],
                )?;
                report.incarnations_updated += changed;
            }

            let summary = format!(
                "operation {op_id} ({kind}) interrupted in `submitted` state; marked `unknown` without retrying"
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, incarnation_id, operation_id, summary, created_at_ms)
                 VALUES ('operation_unknown', ?1, ?2, ?3, ?4, ?5)",
                params![agent_id, inc_id, op_id, summary, now_ms],
            )?;
            report.notices_created += 1;
        }

        // Recover stranded submitted deliveries -> `unknown` (never re-queued!).
        let stranded_deliveries: Vec<(DeliveryId, MessageId, AgentId, Option<IncarnationId>)> = {
            let mut stmt = tx.prepare(
                "SELECT id, message_id, target_agent_id, target_incarnation_id
                 FROM deliveries WHERE outcome = 'submitted'",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        for (del_id, msg_id, agent_id, inc_id) in stranded_deliveries {
            tx.execute(
                "UPDATE deliveries
                 SET outcome = 'unknown', submission_evidence = 'unobserved', updated_at_ms = ?1
                 WHERE id = ?2",
                params![now_ms, del_id],
            )?;
            report.deliveries_marked_unknown += 1;

            let summary = format!(
                "delivery {del_id} for message {msg_id} interrupted after submission; marked `unknown` and will not resend"
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, incarnation_id, message_id, delivery_id, summary, created_at_ms)
                 VALUES ('delivery_unknown', ?1, ?2, ?3, ?4, ?5, ?6)",
                params![agent_id, inc_id, msg_id, del_id, summary, now_ms],
            )?;
            report.notices_created += 1;
        }

        // Clean up any leftover `starting` incarnation whose operation is no longer active.
        let orphan_starting = tx.execute(
            "UPDATE incarnations
             SET state = 'unknown'
             WHERE state = 'starting'
               AND start_operation_id IN (
                   SELECT id FROM operations WHERE outcome IN ('unknown', 'failed', 'rejected')
               )",
            [],
        )?;
        report.incarnations_updated += orphan_starting;

        tx.commit()?;
        Ok(report)
    }

    /// Reconcile `Ready` incarnations against Rex's live snapshot.
    ///
    /// Marks incarnations `ended` when their `(rex_session_id, rex_block_id)` seat
    /// is missing from Rex or has exited. Returns `(agent_id, session_id, block_id, public_name)`
    /// for live seats that still match.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn reconcile_with_snapshot(
        &mut self,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<Vec<AgentRecord>, StoreError> {
        let tx = self.conn.transaction()?;
        let live_agents = load_live_ready_tx(&tx)?;
        let mut still_live = Vec::new();

        for rec in live_agents {
            let (Some(sess), Some(blk), Some(inc_id)) = (
                rec.rex_session_id.as_deref(),
                rec.rex_block_id.as_deref(),
                rec.incarnation_id,
            ) else {
                continue;
            };
            let matched = snapshot.find_block(sess, blk);
            let alive = matched.is_some_and(|b| !b.exited);
            if alive {
                still_live.push(rec);
            } else {
                tx.execute(
                    "UPDATE incarnations SET state = 'ended', ended_at_ms = ?1 WHERE id = ?2",
                    params![now_ms, inc_id],
                )?;
            }
        }
        tx.commit()?;
        Ok(still_live)
    }

    /// Declare a new launch (`start` or `adopt`) on a seat, enforcing alias/seat/cwd invariants.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Conflict`] if a live holder blocks the alias or seat,
    /// or if continuing an existing alias from a different `home_cwd`.
    pub fn declare_launch(&mut self, spec: LaunchSpec<'_>) -> Result<DeclaredLaunch, StoreError> {
        let LaunchSpec {
            kind,
            public_name,
            home_cwd,
            parent_agent_id,
            rex_session_id,
            rex_block_id,
            backend_kind,
            now_ms,
        } = spec;
        let tx = self.conn.transaction()?;

        // Check seat conflict first.
        let seat_holder: Option<(AgentId, String)> = tx
            .query_row(
                "SELECT a.id, a.public_name
                 FROM incarnations i
                 JOIN agents a ON a.id = i.agent_id
                 WHERE i.rex_session_id = ?1 AND i.rex_block_id = ?2 AND i.state IN ('starting', 'ready')",
                params![rex_session_id, rex_block_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((holder_id, holder_name)) = seat_holder {
            return Err(StoreError::Conflict {
                code: "seat_occupied",
                message: format!(
                    "Rex block ({rex_session_id}, {rex_block_id}) already belongs to agent `{holder_name}` (id={holder_id})"
                ),
            });
        }

        let agent_id =
            resolve_or_create_agent_tx(&tx, public_name, home_cwd, parent_agent_id, now_ms)?;

        tx.execute(
            "INSERT INTO incarnations (agent_id, rex_session_id, rex_block_id, backend_kind, state, started_at_ms)
             VALUES (?1, ?2, ?3, ?4, 'starting', ?5)",
            params![agent_id, rex_session_id, rex_block_id, backend_kind, now_ms],
        )?;
        let incarnation_id =
            IncarnationId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;

        tx.execute(
            "INSERT INTO operations (kind, agent_id, incarnation_id, outcome, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, 'declared', ?4, ?4)",
            params![kind, agent_id, incarnation_id, now_ms],
        )?;
        let operation_id =
            OperationId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;

        tx.execute(
            "UPDATE incarnations SET start_operation_id = ?1 WHERE id = ?2",
            params![operation_id, incarnation_id],
        )?;

        tx.commit()?;
        Ok(DeclaredLaunch {
            agent_id,
            incarnation_id,
            operation_id,
        })
    }

    /// Persist `submitted` intent for an operation before touching Rex.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn mark_operation_submitted(
        &mut self,
        operation_id: OperationId,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE operations SET outcome = 'submitted', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, operation_id],
        )?;
        Ok(())
    }

    /// Commit a `start` or `adopt` operation as `accepted` and promote its incarnation to `ready`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_launch_ready(
        &mut self,
        launch: DeclaredLaunch,
        rex_block_id: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE incarnations
             SET rex_block_id = ?1, state = 'ready'
             WHERE id = ?2",
            params![rex_block_id, launch.incarnation_id],
        )?;
        tx.execute(
            "UPDATE operations
             SET outcome = 'accepted', updated_at_ms = ?1
             WHERE id = ?2",
            params![now_ms, launch.operation_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Commit a failed or unknown launch outcome cleanly.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_launch_outcome(
        &mut self,
        launch: DeclaredLaunch,
        outcome: OperationOutcome,
        incarnation_state: IncarnationState,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE incarnations SET state = ?1, ended_at_ms = ?2 WHERE id = ?3",
            params![incarnation_state, now_ms, launch.incarnation_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = ?1, detail_json = ?2, updated_at_ms = ?3 WHERE id = ?4",
            params![outcome, detail, now_ms, launch.operation_id],
        )?;
        if outcome == OperationOutcome::Unknown {
            let summary = format!(
                "launch operation {} ended with unknown outcome: {detail}",
                launch.operation_id
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, incarnation_id, operation_id, summary, created_at_ms)
                 VALUES ('operation_unknown', ?1, ?2, ?3, ?4, ?5)",
                params![launch.agent_id, launch.incarnation_id, launch.operation_id, summary, now_ms],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Record a `SessionStart` hook's backend kind and native session ID onto the live seat.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no live incarnation owns `(session_id, block_id)`.
    pub fn record_native_session(
        &mut self,
        rex_session_id: &str,
        rex_block_id: &str,
        backend_kind: &str,
        native_session_id: &str,
    ) -> Result<AgentRecord, StoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<(AgentId, IncarnationId)> = tx
            .query_row(
                "SELECT agent_id, id
                 FROM incarnations
                 WHERE rex_session_id = ?1 AND rex_block_id = ?2 AND state IN ('starting', 'ready')",
                params![rex_session_id, rex_block_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((agent_id, inc_id)) = row else {
            return Err(StoreError::NotFound(format!(
                "no live Crest agent bound to Rex block ({rex_session_id}, {rex_block_id})"
            )));
        };

        // Ensure no other live incarnation holds this native_session_id.
        let other: Option<AgentId> = tx
            .query_row(
                "SELECT agent_id FROM incarnations
                 WHERE native_session_id = ?1 AND id != ?2 AND state IN ('starting', 'ready')",
                params![native_session_id, inc_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(other_agent) = other {
            return Err(StoreError::Conflict {
                code: "native_session_conflict",
                message: format!(
                    "native session `{native_session_id}` already bound to live agent {other_agent}"
                ),
            });
        }

        if backend_kind == "unknown" || backend_kind.is_empty() {
            tx.execute(
                "UPDATE incarnations SET native_session_id = ?1 WHERE id = ?2",
                params![native_session_id, inc_id],
            )?;
        } else {
            tx.execute(
                "UPDATE incarnations SET backend_kind = ?1, native_session_id = ?2 WHERE id = ?3",
                params![backend_kind, native_session_id, inc_id],
            )?;
        }
        let rec = load_agent_by_id_tx(&tx, agent_id)?;
        tx.commit()?;
        Ok(rec)
    }

    /// List live `Ready` agents, or all agents with latest incarnation if `include_all` is true.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_agents(&self, include_all: bool) -> Result<Vec<AgentRecord>, StoreError> {
        if !include_all {
            return load_live_ready(&self.conn);
        }
        let mut stmt = self.conn.prepare(
            "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                    i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
             FROM agents a
             LEFT JOIN incarnations i ON i.id = (
                 SELECT id FROM incarnations WHERE agent_id = a.id ORDER BY id DESC LIMIT 1
             )
             ORDER BY a.id ASC",
        )?;
        let rows = stmt.query_map([], map_agent_record)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Resolve a live `Ready` agent by exact public alias.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no `Ready` agent holds `name`.
    pub fn resolve_ready_by_name(&self, name: &str) -> Result<AgentRecord, StoreError> {
        let rec: Option<AgentRecord> = self
            .conn
            .query_row(
                "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                        i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
                 FROM agents a
                 JOIN incarnations i ON i.agent_id = a.id
                 WHERE a.public_name = ?1 AND i.state = 'ready'",
                params![name],
                map_agent_record,
            )
            .optional()?;
        rec.ok_or_else(|| StoreError::NotFound(format!("no ready agent named `{name}`")))
    }

    /// Resolve an agent by exact `AgentId` (requiring a `Ready` incarnation when `require_ready`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if absent or not `Ready`.
    pub fn resolve_by_id(
        &self,
        agent_id: AgentId,
        require_ready: bool,
    ) -> Result<AgentRecord, StoreError> {
        let rec = load_agent_by_id(&self.conn, agent_id)?;
        if require_ready && rec.incarnation_state != Some(IncarnationState::Ready) {
            return Err(StoreError::NotFound(format!(
                "agent `{}` (id={agent_id}) is not ready",
                rec.public_name
            )));
        }
        Ok(rec)
    }

    /// Resolve a `Ready` agent by Rex seat `(rex_session_id, rex_block_id)`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no `Ready` incarnation owns the seat.
    pub fn resolve_ready_by_seat(
        &self,
        rex_session_id: &str,
        rex_block_id: &str,
    ) -> Result<AgentRecord, StoreError> {
        let rec: Option<AgentRecord> = self
            .conn
            .query_row(
                "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                        i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
                 FROM agents a
                 JOIN incarnations i ON i.agent_id = a.id
                 WHERE i.rex_session_id = ?1 AND i.rex_block_id = ?2 AND i.state = 'ready'",
                params![rex_session_id, rex_block_id],
                map_agent_record,
            )
            .optional()?;
        rec.ok_or_else(|| {
            StoreError::NotFound(format!(
                "no ready agent bound to Rex seat ({rex_session_id}, {rex_block_id})"
            ))
        })
    }

    /// Resolve a `Ready` agent by native harness session ID (`whoami --session`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no `Ready` agent recorded `native_session_id`.
    pub fn resolve_ready_by_native_session(
        &self,
        native_session_id: &str,
    ) -> Result<AgentRecord, StoreError> {
        let rec: Option<AgentRecord> = self
            .conn
            .query_row(
                "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                        i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
                 FROM agents a
                 JOIN incarnations i ON i.agent_id = a.id
                 WHERE i.native_session_id = ?1 AND i.state = 'ready'",
                params![native_session_id],
                map_agent_record,
            )
            .optional()?;
        rec.ok_or_else(|| {
            StoreError::NotFound(format!(
                "no ready agent recorded native session `{native_session_id}`"
            ))
        })
    }

    /// Persist a new message, queued delivery, and optional ask obligation in one transaction.
    ///
    /// `render_envelope` receives the allocated `MessageId` so `<crest msg=ID …>` carries
    /// the real durable decimal ID.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or validation error.
    pub fn create_message_and_delivery<F>(
        &mut self,
        spec: NewMessageSpec<'_>,
        render_envelope: F,
    ) -> Result<QueuedMessage, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let NewMessageSpec {
            kind,
            sender_agent_id,
            recipient,
            reply_to_message_id,
            body,
            remind_interval_ms,
            now_ms,
        } = spec;
        let target_incarnation_id = recipient.incarnation_id.ok_or_else(|| {
            StoreError::NotFound(format!(
                "recipient `{}` has no ready incarnation",
                recipient.public_name
            ))
        })?;

        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO messages (kind, sender_agent_id, recipient_agent_id, reply_to_message_id, body, envelope_text, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, '', ?6)",
            params![
                kind,
                sender_agent_id,
                recipient.agent_id,
                reply_to_message_id,
                body,
                now_ms
            ],
        )?;
        let message_id =
            MessageId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        let envelope_text = render_envelope(message_id).map_err(|msg| StoreError::Conflict {
            code: "envelope_error",
            message: msg,
        })?;
        tx.execute(
            "UPDATE messages SET envelope_text = ?1 WHERE id = ?2",
            params![envelope_text, message_id],
        )?;

        if kind == MessageKind::Ask {
            let waiting_id = sender_agent_id.ok_or_else(|| StoreError::Conflict {
                code: "sender_required",
                message: "ask requires an identified sender agent".into(),
            })?;
            let (next_reminder, reminders_disabled) = match remind_interval_ms {
                Some(interval) => (Some(now_ms.saturating_add(interval)), 0_i64),
                None => (None, 1_i64),
            };
            tx.execute(
                "INSERT INTO obligations (
                     ask_message_id, waiting_agent_id, owing_agent_id, state,
                     remind_interval_ms, next_reminder_at_ms, reminders_disabled,
                     created_at_ms, last_activity_at_ms
                 ) VALUES (?1, ?2, ?3, 'open', ?4, ?5, ?6, ?7, ?7)",
                params![
                    message_id,
                    waiting_id,
                    recipient.agent_id,
                    remind_interval_ms,
                    next_reminder,
                    reminders_disabled,
                    now_ms
                ],
            )?;
        }

        tx.execute(
            "INSERT INTO deliveries (
                 message_id, target_agent_id, target_incarnation_id,
                 outcome, submission_evidence, created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, 'queued', 'unchecked', ?4, ?4)",
            params![
                message_id,
                recipient.agent_id,
                target_incarnation_id,
                now_ms
            ],
        )?;
        let delivery_id =
            DeliveryId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;

        tx.commit()?;
        Ok(QueuedMessage {
            message_id,
            delivery_id,
            target_incarnation_id,
        })
    }

    /// Fetch queued deliveries whose target incarnation is currently `Ready`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_queued_deliveries(&self) -> Result<Vec<QueuedDelivery>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT d.id, d.message_id, m.kind, m.reply_to_message_id, m.sender_agent_id,
                    d.target_agent_id, i.id, i.rex_session_id, i.rex_block_id, m.envelope_text
             FROM deliveries d
             JOIN messages m ON m.id = d.message_id
             JOIN incarnations i ON i.id = d.target_incarnation_id
             WHERE d.outcome = 'queued' AND i.state = 'ready'
             ORDER BY d.id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(QueuedDelivery {
                delivery_id: row.get(0)?,
                message_id: row.get(1)?,
                kind: row.get(2)?,
                reply_to_message_id: row.get(3)?,
                sender_agent_id: row.get(4)?,
                target_agent_id: row.get(5)?,
                target_incarnation_id: row.get(6)?,
                rex_session_id: row.get(7)?,
                rex_block_id: row.get(8)?,
                envelope_text: row.get(9)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Load a single queued delivery by ID if still `queued` and target incarnation `Ready`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn get_queued_delivery(
        &self,
        delivery_id: DeliveryId,
    ) -> Result<Option<QueuedDelivery>, StoreError> {
        let rec = self
            .conn
            .query_row(
                "SELECT d.id, d.message_id, m.kind, m.reply_to_message_id, m.sender_agent_id,
                        d.target_agent_id, i.id, i.rex_session_id, i.rex_block_id, m.envelope_text
                 FROM deliveries d
                 JOIN messages m ON m.id = d.message_id
                 JOIN incarnations i ON i.id = d.target_incarnation_id
                 WHERE d.id = ?1 AND d.outcome = 'queued' AND i.state = 'ready'",
                params![delivery_id],
                |row| {
                    Ok(QueuedDelivery {
                        delivery_id: row.get(0)?,
                        message_id: row.get(1)?,
                        kind: row.get(2)?,
                        reply_to_message_id: row.get(3)?,
                        sender_agent_id: row.get(4)?,
                        target_agent_id: row.get(5)?,
                        target_incarnation_id: row.get(6)?,
                        rex_session_id: row.get(7)?,
                        rex_block_id: row.get(8)?,
                        envelope_text: row.get(9)?,
                    })
                },
            )
            .optional()?;
        Ok(rec)
    }

    /// Update `hold_reason` on a still-queued delivery (for example `"interactive_blocked"`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn mark_delivery_held(
        &mut self,
        delivery_id: DeliveryId,
        hold_reason: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE deliveries SET hold_reason = ?1, updated_at_ms = ?2 WHERE id = ?3 AND outcome = 'queued'",
            params![hold_reason, now_ms, delivery_id],
        )?;
        Ok(())
    }

    /// Persist `submitted` intent for a delivery before writing WebSocket frames to Rex.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn mark_delivery_submitted(
        &mut self,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE deliveries
             SET outcome = 'submitted', hold_reason = NULL, updated_at_ms = ?1
             WHERE id = ?2 AND outcome = 'queued'",
            params![now_ms, delivery_id],
        )?;
        Ok(())
    }

    /// Commit the post-injection outcome for a delivery and advance correlated obligations.
    ///
    /// - On `DeliveryOutcome::Accepted` for a `ProgressReply`, sets obligation `in_progress`.
    /// - On `DeliveryOutcome::Accepted` for a `FinalReply`, sets obligation `resolved`.
    /// - On `SubmissionEvidence::Stalled` or `DeliveryOutcome::Unknown`, inserts an operator notice.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_delivery_outcome(
        &mut self,
        delivery: &QueuedDelivery,
        outcome: DeliveryOutcome,
        evidence: SubmissionEvidence,
        error_message: Option<&str>,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE deliveries
             SET outcome = ?1, submission_evidence = ?2, error_message = ?3, updated_at_ms = ?4
             WHERE id = ?5",
            params![
                outcome,
                evidence,
                error_message,
                now_ms,
                delivery.delivery_id
            ],
        )?;

        if outcome == DeliveryOutcome::Accepted
            && let Some(ask_id) = delivery.reply_to_message_id
        {
            match delivery.kind {
                MessageKind::ProgressReply => {
                    tx.execute(
                        "UPDATE obligations
                         SET state = CASE WHEN state = 'open' THEN 'in_progress' ELSE state END,
                             last_activity_at_ms = ?1
                         WHERE ask_message_id = ?2 AND state IN ('open', 'in_progress')",
                        params![now_ms, ask_id],
                    )?;
                }
                MessageKind::FinalReply => {
                    tx.execute(
                        "UPDATE obligations
                         SET state = 'resolved',
                             resolving_message_id = ?1,
                             last_activity_at_ms = ?2
                         WHERE ask_message_id = ?3 AND state IN ('open', 'in_progress')",
                        params![delivery.message_id, now_ms, ask_id],
                    )?;
                }
                _ => {}
            }
        }

        if outcome == DeliveryOutcome::Unknown {
            let summary = format!(
                "delivery {} for message {} ended with `unknown` outcome: {}",
                delivery.delivery_id,
                delivery.message_id,
                error_message.unwrap_or("transport failed after write")
            );
            tx.execute(
                "INSERT INTO operator_notices (
                     kind, agent_id, incarnation_id, message_id, delivery_id, summary, created_at_ms
                 ) VALUES ('delivery_unknown', ?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    delivery.target_agent_id,
                    delivery.target_incarnation_id,
                    delivery.message_id,
                    delivery.delivery_id,
                    summary,
                    now_ms
                ],
            )?;
        } else if evidence == SubmissionEvidence::Stalled {
            let summary = format!(
                "delivery {} for message {} stalled (no OSC 7501 working/blocked activity observed)",
                delivery.delivery_id, delivery.message_id
            );
            tx.execute(
                "INSERT INTO operator_notices (
                     kind, agent_id, incarnation_id, message_id, delivery_id, summary, created_at_ms
                 ) VALUES ('submission_stalled', ?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    delivery.target_agent_id,
                    delivery.target_incarnation_id,
                    delivery.message_id,
                    delivery.delivery_id,
                    summary,
                    now_ms
                ],
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Look up one obligation by its ask `MessageId`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if the ask ID does not exist.
    pub fn get_obligation(
        &self,
        ask_message_id: MessageId,
    ) -> Result<ObligationRecord, StoreError> {
        let rec: Option<ObligationRecord> = self
            .conn
            .query_row(
                "SELECT o.ask_message_id, o.waiting_agent_id, w.public_name,
                        o.owing_agent_id, ow.public_name, o.state,
                        o.resolving_message_id, o.cancellation_reason,
                        o.remind_interval_ms, o.next_reminder_at_ms, o.reminders_disabled,
                        o.created_at_ms, o.last_activity_at_ms, m.body
                 FROM obligations o
                 JOIN agents w ON w.id = o.waiting_agent_id
                 JOIN agents ow ON ow.id = o.owing_agent_id
                 JOIN messages m ON m.id = o.ask_message_id
                 WHERE o.ask_message_id = ?1",
                params![ask_message_id],
                map_obligation_record,
            )
            .optional()?;
        rec.ok_or_else(|| StoreError::NotFound(format!("ask {ask_message_id} not found")))
    }

    /// List active obligations (`open` / `in_progress`), optionally filtered to one agent.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_pending_obligations(
        &self,
        agent_filter: Option<AgentId>,
    ) -> Result<Vec<ObligationRecord>, StoreError> {
        let sql = if agent_filter.is_some() {
            "SELECT o.ask_message_id, o.waiting_agent_id, w.public_name,
                    o.owing_agent_id, ow.public_name, o.state,
                    o.resolving_message_id, o.cancellation_reason,
                    o.remind_interval_ms, o.next_reminder_at_ms, o.reminders_disabled,
                    o.created_at_ms, o.last_activity_at_ms, m.body
             FROM obligations o
             JOIN agents w ON w.id = o.waiting_agent_id
             JOIN agents ow ON ow.id = o.owing_agent_id
             JOIN messages m ON m.id = o.ask_message_id
             WHERE o.state IN ('open', 'in_progress')
               AND (o.owing_agent_id = ?1 OR o.waiting_agent_id = ?1)
             ORDER BY o.ask_message_id ASC"
        } else {
            "SELECT o.ask_message_id, o.waiting_agent_id, w.public_name,
                    o.owing_agent_id, ow.public_name, o.state,
                    o.resolving_message_id, o.cancellation_reason,
                    o.remind_interval_ms, o.next_reminder_at_ms, o.reminders_disabled,
                    o.created_at_ms, o.last_activity_at_ms, m.body
             FROM obligations o
             JOIN agents w ON w.id = o.waiting_agent_id
             JOIN agents ow ON ow.id = o.owing_agent_id
             JOIN messages m ON m.id = o.ask_message_id
             WHERE o.state IN ('open', 'in_progress')
             ORDER BY o.ask_message_id ASC"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = if let Some(agent_id) = agent_filter {
            stmt.query_map(params![agent_id], map_obligation_record)?
        } else {
            stmt.query_map([], map_obligation_record)?
        };
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Snooze reminders for an active obligation owed by `caller_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if unauthorized, terminal, or not found.
    pub fn snooze_reminder(
        &mut self,
        ask_message_id: MessageId,
        caller_id: AgentId,
        duration_ms: i64,
        now_ms: i64,
    ) -> Result<ObligationRecord, StoreError> {
        let current = self.get_obligation(ask_message_id)?;
        if current.owing_agent_id != caller_id {
            return Err(StoreError::Conflict {
                code: "not_owing_agent",
                message: format!(
                    "only owing agent `{}` may snooze ask {ask_message_id}",
                    current.owing_name
                ),
            });
        }
        if !current.state.is_active() {
            return Err(StoreError::Conflict {
                code: "obligation_terminal",
                message: format!("ask {ask_message_id} is already `{}`", current.state),
            });
        }
        let next_due = now_ms.saturating_add(duration_ms);
        self.conn.execute(
            "UPDATE obligations
             SET next_reminder_at_ms = ?1, reminders_disabled = 0, last_activity_at_ms = ?2
             WHERE ask_message_id = ?3",
            params![next_due, now_ms, ask_message_id],
        )?;
        self.get_obligation(ask_message_id)
    }

    /// Disable reminders for an active obligation owed by `caller_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if unauthorized, terminal, or not found.
    pub fn disable_reminder(
        &mut self,
        ask_message_id: MessageId,
        caller_id: AgentId,
        now_ms: i64,
    ) -> Result<ObligationRecord, StoreError> {
        let current = self.get_obligation(ask_message_id)?;
        if current.owing_agent_id != caller_id && current.waiting_agent_id != caller_id {
            return Err(StoreError::Conflict {
                code: "not_participant",
                message: format!("agent {caller_id} is not a participant on ask {ask_message_id}"),
            });
        }
        if !current.state.is_active() {
            return Err(StoreError::Conflict {
                code: "obligation_terminal",
                message: format!("ask {ask_message_id} is already `{}`", current.state),
            });
        }
        self.conn.execute(
            "UPDATE obligations
             SET reminders_disabled = 1, next_reminder_at_ms = NULL, last_activity_at_ms = ?1
             WHERE ask_message_id = ?2",
            params![now_ms, ask_message_id],
        )?;
        self.get_obligation(ask_message_id)
    }

    /// Cancel an active obligation and return the counterparty agent ID to notify.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if unauthorized, terminal, or not found.
    pub fn cancel_obligation(
        &mut self,
        ask_message_id: MessageId,
        caller_id: AgentId,
        reason: &str,
        now_ms: i64,
    ) -> Result<(ObligationRecord, AgentId), StoreError> {
        let current = self.get_obligation(ask_message_id)?;
        if current.owing_agent_id != caller_id && current.waiting_agent_id != caller_id {
            return Err(StoreError::Conflict {
                code: "not_participant",
                message: format!("agent {caller_id} is not a participant on ask {ask_message_id}"),
            });
        }
        if !current.state.is_active() {
            return Err(StoreError::Conflict {
                code: "obligation_terminal",
                message: format!("ask {ask_message_id} is already `{}`", current.state),
            });
        }
        self.conn.execute(
            "UPDATE obligations
             SET state = 'cancelled',
                 cancelled_by_agent_id = ?1,
                 cancellation_reason = ?2,
                 reminders_disabled = 1,
                 next_reminder_at_ms = NULL,
                 last_activity_at_ms = ?3
             WHERE ask_message_id = ?4",
            params![caller_id, reason, now_ms, ask_message_id],
        )?;
        let counterparty = if caller_id == current.waiting_agent_id {
            current.owing_agent_id
        } else {
            current.waiting_agent_id
        };
        Ok((self.get_obligation(ask_message_id)?, counterparty))
    }

    /// Claim due active obligations whose `next_reminder_at_ms <= now_ms` and advance their next due time.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn take_due_reminders(&mut self, now_ms: i64) -> Result<Vec<ObligationRecord>, StoreError> {
        let tx = self.conn.transaction()?;
        let due: Vec<ObligationRecord> = {
            let mut stmt = tx.prepare(
                "SELECT o.ask_message_id, o.waiting_agent_id, w.public_name,
                        o.owing_agent_id, ow.public_name, o.state,
                        o.resolving_message_id, o.cancellation_reason,
                        o.remind_interval_ms, o.next_reminder_at_ms, o.reminders_disabled,
                        o.created_at_ms, o.last_activity_at_ms, m.body
                 FROM obligations o
                 JOIN agents w ON w.id = o.waiting_agent_id
                 JOIN agents ow ON ow.id = o.owing_agent_id
                 JOIN messages m ON m.id = o.ask_message_id
                 JOIN incarnations i ON i.agent_id = o.owing_agent_id AND i.state = 'ready'
                 WHERE o.state IN ('open', 'in_progress')
                   AND o.reminders_disabled = 0
                   AND o.next_reminder_at_ms IS NOT NULL
                   AND o.next_reminder_at_ms <= ?1
                 ORDER BY o.next_reminder_at_ms ASC",
            )?;
            let rows = stmt.query_map(params![now_ms], map_obligation_record)?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        for item in &due {
            let interval = item
                .remind_interval_ms
                .unwrap_or(DEFAULT_REMIND_INTERVAL_MS);
            let next_due = now_ms.saturating_add(interval.max(1));
            tx.execute(
                "UPDATE obligations SET next_reminder_at_ms = ?1 WHERE ask_message_id = ?2",
                params![next_due, item.ask_message_id],
            )?;
        }
        tx.commit()?;
        Ok(due)
    }

    /// Declare a `retire` operation for a live `Ready` incarnation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the agent has no `Ready` incarnation.
    pub fn declare_retire(
        &mut self,
        agent: &AgentRecord,
        now_ms: i64,
    ) -> Result<OperationId, StoreError> {
        let inc_id = agent.incarnation_id.ok_or_else(|| {
            StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation",
                agent.public_name
            ))
        })?;
        self.conn.execute(
            "INSERT INTO operations (kind, agent_id, incarnation_id, outcome, created_at_ms, updated_at_ms)
             VALUES ('retire', ?1, ?2, 'declared', ?3, ?3)",
            params![agent.agent_id, inc_id, now_ms],
        )?;
        OperationId::new(self.conn.last_insert_rowid()).map_err(|err| StoreError::Conflict {
            code: "internal_id",
            message: err.to_string(),
        })
    }

    /// Commit a completed `retire` operation, ending the incarnation and orphaning its open obligations.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_retire_accepted(
        &mut self,
        operation_id: OperationId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        now_ms: i64,
    ) -> Result<usize, StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE incarnations SET state = 'ended', ended_at_ms = ?1 WHERE id = ?2",
            params![now_ms, incarnation_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'accepted', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, operation_id],
        )?;
        let orphaned = tx.execute(
            "UPDATE obligations
             SET state = 'orphaned', reminders_disabled = 1, next_reminder_at_ms = NULL, last_activity_at_ms = ?1
             WHERE owing_agent_id = ?2 AND state IN ('open', 'in_progress')",
            params![now_ms, agent_id],
        )?;
        tx.commit()?;
        Ok(orphaned)
    }

    /// Commit a failed or unknown `retire` operation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_retire_non_accepted(
        &mut self,
        operation_id: OperationId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        outcome: OperationOutcome,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE operations SET outcome = ?1, detail_json = ?2, updated_at_ms = ?3 WHERE id = ?4",
            params![outcome, detail, now_ms, operation_id],
        )?;
        if outcome == OperationOutcome::Unknown {
            tx.execute(
                "UPDATE incarnations SET state = 'unknown' WHERE id = ?1 AND state = 'ready'",
                params![incarnation_id],
            )?;
            let summary = format!(
                "retire operation {operation_id} for agent {agent_id} ended with `unknown`: {detail}"
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, incarnation_id, operation_id, summary, created_at_ms)
                 VALUES ('operation_unknown', ?1, ?2, ?3, ?4, ?5)",
                params![agent_id, incarnation_id, operation_id, summary, now_ms],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// List durable operator notices (most recent first).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_notices(&self, limit: usize) -> Result<Vec<OperatorNoticeRecord>, StoreError> {
        let limit_i64 = i64::try_from(limit).unwrap_or(100);
        let mut stmt = self.conn.prepare(
            "SELECT id, kind, agent_id, incarnation_id, message_id, delivery_id, operation_id, summary, created_at_ms
             FROM operator_notices
             ORDER BY id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit_i64], |row| {
            Ok(OperatorNoticeRecord {
                notice_id: row.get(0)?,
                kind: row.get(1)?,
                agent_id: row.get(2)?,
                incarnation_id: row.get(3)?,
                message_id: row.get(4)?,
                delivery_id: row.get(5)?,
                operation_id: row.get(6)?,
                summary: row.get(7)?,
                created_at_ms: row.get(8)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }
}

fn resolve_or_create_agent_tx(
    tx: &Transaction<'_>,
    public_name: &str,
    home_cwd: &str,
    parent_agent_id: Option<AgentId>,
    now_ms: i64,
) -> Result<AgentId, StoreError> {
    let existing: Option<(AgentId, String)> = tx
        .query_row(
            "SELECT id, home_cwd FROM agents WHERE public_name = ?1",
            params![public_name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;

    if let Some((existing_id, recorded_cwd)) = existing {
        let live_inc: Option<IncarnationId> = tx
            .query_row(
                "SELECT id FROM incarnations WHERE agent_id = ?1 AND state IN ('starting', 'ready')",
                params![existing_id],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(inc_id) = live_inc {
            return Err(StoreError::Conflict {
                code: "alias_in_use",
                message: format!("agent `{public_name}` already has live incarnation {inc_id}"),
            });
        }
        if recorded_cwd != home_cwd {
            return Err(StoreError::Conflict {
                code: "home_cwd_mismatch",
                message: format!(
                    "agent `{public_name}` belongs to `{recorded_cwd}`, refusing continuation in `{home_cwd}`"
                ),
            });
        }
        return Ok(existing_id);
    }

    tx.execute(
        "INSERT INTO agents (public_name, home_cwd, parent_agent_id, created_at_ms)
         VALUES (?1, ?2, ?3, ?4)",
        params![public_name, home_cwd, parent_agent_id, now_ms],
    )?;
    AgentId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
        code: "internal_id",
        message: err.to_string(),
    })
}

fn apply_migrations(conn: &mut Connection) -> Result<(), StoreError> {
    let has_table: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations')",
        [],
        |row| row.get(0),
    )?;
    if has_table {
        let applied: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = 1)",
            [],
            |row| row.get(0),
        )?;
        if applied {
            return Ok(());
        }
    }
    let tx = conn.transaction()?;
    tx.execute_batch(MIGRATION_001)?;
    tx.execute(
        "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, ?1)",
        params![Store::now_ms()],
    )?;
    tx.commit()?;
    Ok(())
}

fn load_live_ready(conn: &Connection) -> Result<Vec<AgentRecord>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
         FROM agents a
         JOIN incarnations i ON i.agent_id = a.id
         WHERE i.state = 'ready'
         ORDER BY a.id ASC",
    )?;
    let rows = stmt.query_map([], map_agent_record)?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn load_live_ready_tx(tx: &Transaction<'_>) -> Result<Vec<AgentRecord>, StoreError> {
    let mut stmt = tx.prepare(
        "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
         FROM agents a
         JOIN incarnations i ON i.agent_id = a.id
         WHERE i.state = 'ready'
         ORDER BY a.id ASC",
    )?;
    let rows = stmt.query_map([], map_agent_record)?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn load_agent_by_id(conn: &Connection, agent_id: AgentId) -> Result<AgentRecord, StoreError> {
    let rec: Option<AgentRecord> = conn
        .query_row(
            "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                    i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
             FROM agents a
             LEFT JOIN incarnations i ON i.id = (
                 SELECT id FROM incarnations WHERE agent_id = a.id ORDER BY id DESC LIMIT 1
             )
             WHERE a.id = ?1",
            params![agent_id],
            map_agent_record,
        )
        .optional()?;
    rec.ok_or_else(|| StoreError::NotFound(format!("agent {agent_id} not found")))
}

fn load_agent_by_id_tx(tx: &Transaction<'_>, agent_id: AgentId) -> Result<AgentRecord, StoreError> {
    let rec: Option<AgentRecord> = tx
        .query_row(
            "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id,
                    i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind, i.native_session_id
             FROM agents a
             LEFT JOIN incarnations i ON i.id = (
                 SELECT id FROM incarnations WHERE agent_id = a.id ORDER BY id DESC LIMIT 1
             )
             WHERE a.id = ?1",
            params![agent_id],
            map_agent_record,
        )
        .optional()?;
    rec.ok_or_else(|| StoreError::NotFound(format!("agent {agent_id} not found")))
}

fn map_agent_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    Ok(AgentRecord {
        agent_id: row.get(0)?,
        public_name: row.get(1)?,
        home_cwd: row.get(2)?,
        parent_agent_id: row.get(3)?,
        incarnation_id: row.get(4)?,
        incarnation_state: row.get(5)?,
        rex_session_id: row.get(6)?,
        rex_block_id: row.get(7)?,
        backend_kind: row.get(8)?,
        native_session_id: row.get(9)?,
    })
}

fn map_obligation_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<ObligationRecord> {
    let disabled_int: i64 = row.get(10)?;
    Ok(ObligationRecord {
        ask_message_id: row.get(0)?,
        waiting_agent_id: row.get(1)?,
        waiting_name: row.get(2)?,
        owing_agent_id: row.get(3)?,
        owing_name: row.get(4)?,
        state: row.get(5)?,
        resolving_message_id: row.get(6)?,
        cancellation_reason: row.get(7)?,
        remind_interval_ms: row.get(8)?,
        next_reminder_at_ms: row.get(9)?,
        reminders_disabled: disabled_int != 0,
        created_at_ms: row.get(11)?,
        last_activity_at_ms: row.get(12)?,
        body: row.get(13)?,
    })
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn recover_is_idempotent_on_stranded_submitted_rows() {
        let dir = tempdir().expect("tempdir");
        let db = dir.path().join("crest.sqlite3");
        let mut store = Store::open(&db).expect("open store");

        let launch = store
            .declare_launch(LaunchSpec {
                kind: "start",
                public_name: "worker",
                home_cwd: "/tmp/work",
                parent_agent_id: None,
                rex_session_id: "session:1",
                rex_block_id: "block:1",
                backend_kind: "codex",
                now_ms: 1_000,
            })
            .expect("declare launch");
        store
            .mark_operation_submitted(launch.operation_id, 1_001)
            .expect("mark submitted");

        let first = store.recover(1_002).expect("first recover");
        assert_eq!(first.operations_marked_unknown, 1);
        assert_eq!(first.incarnations_updated, 1);
        assert_eq!(first.notices_created, 1);

        let second = store.recover(1_003).expect("second recover");
        assert_eq!(second, RecoveryReport::default());
        assert_eq!(store.list_notices(10).expect("notices").len(), 1);
    }

    #[test]
    fn continuation_checks_home_cwd_and_preserves_obligations() {
        let dir = tempdir().expect("tempdir");
        let db = dir.path().join("crest.sqlite3");
        let mut store = Store::open(&db).expect("open store");

        let wait_launch = store
            .declare_launch(LaunchSpec {
                kind: "adopt",
                public_name: "coord",
                home_cwd: "/tmp/proj",
                parent_agent_id: None,
                rex_session_id: "s1",
                rex_block_id: "b1",
                backend_kind: "claude",
                now_ms: 100,
            })
            .expect("coord");
        store
            .commit_launch_ready(wait_launch, "b1", 101)
            .expect("ready");

        let work_launch = store
            .declare_launch(LaunchSpec {
                kind: "start",
                public_name: "worker",
                home_cwd: "/tmp/proj",
                parent_agent_id: Some(wait_launch.agent_id),
                rex_session_id: "s1",
                rex_block_id: "b2",
                backend_kind: "codex",
                now_ms: 102,
            })
            .expect("worker");
        store
            .commit_launch_ready(work_launch, "b2", 103)
            .expect("ready");

        let worker = store.resolve_ready_by_name("worker").expect("worker");
        let queued = store
            .create_message_and_delivery(
                NewMessageSpec {
                    kind: MessageKind::Ask,
                    sender_agent_id: Some(wait_launch.agent_id),
                    recipient: &worker,
                    reply_to_message_id: None,
                    body: "do thing",
                    remind_interval_ms: Some(DEFAULT_REMIND_INTERVAL_MS),
                    now_ms: 104,
                },
                |id| {
                    Ok(format!(
                        "<crest from=coord msg={id} reply-to={id}>\ndo thing\n</crest>"
                    ))
                },
            )
            .expect("ask");

        // Simulate block closing -> reconcile ends incarnation.
        store
            .reconcile_with_snapshot(&RexSnapshot::default(), 200)
            .expect("reconcile");

        // Wrong cwd must fail.
        let err = store
            .declare_launch(LaunchSpec {
                kind: "start",
                public_name: "worker",
                home_cwd: "/tmp/other",
                parent_agent_id: None,
                rex_session_id: "s1",
                rex_block_id: "b3",
                backend_kind: "codex",
                now_ms: 201,
            })
            .expect_err("wrong cwd");
        assert_eq!(err.code(), "home_cwd_mismatch");

        // Same cwd continues same AgentId and preserves open obligation.
        let cont = store
            .declare_launch(LaunchSpec {
                kind: "start",
                public_name: "worker",
                home_cwd: "/tmp/proj",
                parent_agent_id: None,
                rex_session_id: "s1",
                rex_block_id: "b3",
                backend_kind: "codex",
                now_ms: 202,
            })
            .expect("same cwd");
        assert_eq!(cont.agent_id, work_launch.agent_id);
        let ob = store.get_obligation(queued.message_id).expect("obligation");
        assert_eq!(ob.state, ObligationState::Open);
    }
}
