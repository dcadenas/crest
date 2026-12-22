//! SQLite durable coordination store and transactional state transitions.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::domain::{
    AgentId, ClearId, DeliveryId, DeliveryOutcome, DeliveryRowTransport, DeliveryTransport,
    IncarnationId, IncarnationState, MessageId, MessageKind, NoticeId, ObligationState,
    OperationId, OperationOutcome, PeerId, RenewId, ReplyDelivery, ScheduleClock,
    ScheduleFiringOutcome, ScheduleId, ScheduleKind, ScheduleState, SubmissionEvidence,
};
use crate::envelope;
use crate::rex::RexSnapshot;
use crate::store_renew::{
    active_renew_summary_for_incarnation, on_native_session_updated_tx, recover_clear_and_renew_tx,
    terminate_renews_for_incarnation_tx,
};
use crate::store_waiter::insert_ask_pull_cancellation_tx;

const MIGRATION_001: &str = include_str!("../migrations/001_initial.sql");
const MIGRATION_002: &str = include_str!("../migrations/002_lifecycle_and_inspection.sql");
const MIGRATION_003: &str = include_str!("../migrations/003_schedules.sql");
const MIGRATION_004: &str = include_str!("../migrations/004_clear_and_renew.sql");
const MIGRATION_008: &str = include_str!("../migrations/008_rex_instance.sql");
const MIGRATION_009: &str = include_str!("../migrations/009_bound_foreground_pid.sql");
const MIGRATION_007: &str = include_str!("../migrations/007_persistent_waiters.sql");
const MIGRATION_006: &str = include_str!("../migrations/006_reply_provenance.sql");
const MIGRATION_005: &str = include_str!("../migrations/005_waiters_and_pull.sql");
const MIGRATION_010: &str = include_str!("../migrations/010_performance_indexes.sql");
const MIGRATION_011: &str = include_str!("../migrations/011_federation.sql");

macro_rules! agent_select_latest {
    () => {
        "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id, a.parentless,
        a.delivery_transport, a.archived_at_ms,
        i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind,
        i.native_session_id, i.pending_rename_name, i.backend_args_json,
        i.requested_model, i.requested_provider, i.requested_effort, i.rex_instance_id,
        i.bound_foreground_pid, a.peer_id, a.remote_agent_name
 FROM agents a
 LEFT JOIN incarnations i ON i.id = (
     SELECT id FROM incarnations WHERE agent_id = a.id ORDER BY id DESC LIMIT 1
 )"
    };
}

macro_rules! obligation_select {
    () => {
        "SELECT o.ask_message_id, o.waiting_agent_id, w.public_name,
        o.owing_agent_id, ow.public_name, o.state,
        o.resolving_message_id, o.cancellation_reason,
        o.remind_interval_ms, o.next_reminder_at_ms, o.snooze_until_ms,
        o.reminders_disabled, o.reply_delivery,
        o.created_at_ms, o.last_activity_at_ms, m.body
 FROM obligations o
 JOIN agents w ON w.id = o.waiting_agent_id
 JOIN agents ow ON ow.id = o.owing_agent_id
 JOIN messages m ON m.id = o.ask_message_id"
    };
}

/// Default ask reminder cadence (45 minutes).
pub const DEFAULT_REMIND_INTERVAL_MS: i64 = 45 * 60 * 1000;

/// Default grace period before an ask with an absent party is orphaned (5 minutes).
pub const DEFAULT_ASK_ORPHAN_GRACE_MS: i64 = 5 * 60 * 1000;

/// Default grace period before settled dead identities are archived (10 minutes).
pub const DEFAULT_ARCHIVE_GRACE_MS: i64 = 10 * 60 * 1000;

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

/// Result of outcome-aware idempotency inspection.
#[derive(Debug, Clone)]
pub enum IdempotencyCheck {
    New,
    Replay(Value),
    Mismatch { prior_outcome: String },
    InFlight,
    Unknown,
    RetryAllowed,
}

/// A client that inspected a Rex seat before reporting a session can bind
/// only the incarnation and thread it actually observed there.
#[derive(Debug, Deserialize)]
pub(crate) struct ExpectedSession {
    pub incarnation_id: IncarnationId,
    pub native_session_id: Option<String>,
}

/// Return whether `agy` launch args permit bypassing the passive `Approve plan` artifact footer.
#[must_use]
pub(crate) fn agy_args_allow_passive_artifact_review(args: &[String]) -> bool {
    let mut idx = 0;
    while idx < args.len() {
        let arg = &args[idx];
        if arg == "--dangerously-skip-permissions" {
            return true;
        }
        let raw_settings = if arg == "--settings" {
            args.get(idx + 1).map(String::as_str)
        } else {
            arg.strip_prefix("--settings=")
        };
        if let Some(raw) = raw_settings
            && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw)
            && map.get("artifactReviewPolicy").and_then(Value::as_str) == Some("always-proceed")
        {
            return true;
        }
        idx += 1;
    }
    false
}

/// Durable agent summary joined with its latest incarnation if present.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRecord {
    pub agent_id: AgentId,
    pub public_name: String,
    pub home_cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    pub parentless: bool,
    pub delivery_transport: DeliveryTransport,
    pub addressable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_id: Option<IncarnationId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_state: Option<IncarnationState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rex_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_foreground_pid: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rex_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rex_block_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_rename_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backend_args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_effort: Option<String>,
    /// Federation peer this proxy agent lives on (`peer_remote` agents only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_id: Option<PeerId>,
    /// Agent alias on the peer host (`peer_remote` agents only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_agent_name: Option<String>,
}

/// Requested launch attribution for an incarnation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestedAttribution {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

/// Attribution evidence read for a specific incarnation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributionRecord {
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub public_name: String,
    pub backend_kind: String,
    pub incarnation_state: IncarnationState,
    pub requested: RequestedAttribution,
    pub requested_backend_args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
}

/// Claimant entry for `name-info` / `who --history` / `who --resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NameClaimant {
    pub agent_id: AgentId,
    pub created_at_ms: i64,
    pub delivery_transport: DeliveryTransport,
    pub has_ready_incarnation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistent: Option<bool>,
    pub addressable: bool,
    pub unresolved_count: i64,
    pub archived: bool,
}

/// Read-only name inspection record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NameInfoRecord {
    pub public_name: String,
    pub claimants: Vec<NameClaimant>,
    pub unresolved: Vec<ObligationRecord>,
}

/// Result of `who --resolve <alias>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NameResolveRecord {
    pub public_name: String,
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_id: Option<IncarnationId>,
    pub delivery_transport: DeliveryTransport,
    pub addressable: bool,
    #[serde(default)]
    pub persistent: bool,
    pub selection_reason: &'static str,
    pub claimants: Vec<NameClaimant>,
    pub unresolved: Vec<ObligationRecord>,
}

/// Fleet report payload for `crest report`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetReport {
    pub generated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_live_at_ms: Option<i64>,
    pub agents: Vec<ReportAgent>,
    pub obligations: Vec<ReportObligation>,
    #[serde(default)]
    pub deliveries: Vec<ReportDelivery>,
    #[serde(default)]
    pub operator_notices: Vec<OperatorNoticeRecord>,
    #[serde(default)]
    pub schedules: Vec<ScheduleRecord>,
    #[serde(default)]
    pub comm_edges: Vec<ReportCommEdge>,
}

/// Active or problematic delivery entry in [`FleetReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportDelivery {
    pub delivery_id: DeliveryId,
    pub message_id: MessageId,
    pub target_agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_incarnation_id: Option<IncarnationId>,
    pub outcome: DeliveryOutcome,
    pub submission_evidence: SubmissionEvidence,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hold_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Aggregate communication edge in [`FleetReport`] (no message bodies).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportCommEdge {
    pub sender_agent_id: AgentId,
    pub recipient_agent_id: AgentId,
    pub message_count: i64,
    pub last_created_at_ms: i64,
    pub kinds: String,
}

/// Live agent summary surfaced in `start` receipts when sharing a working directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedCwdAgent {
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub public_name: String,
    pub backend_kind: String,
    pub incarnation_state: IncarnationState,
}

/// Agent node in [`FleetReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportAgent {
    pub agent_id: AgentId,
    pub public_name: String,
    pub home_cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    pub parentless: bool,
    pub delivery_transport: DeliveryTransport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub incarnations: Vec<ReportIncarnation>,
}

/// Incarnation entry in [`ReportAgent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportIncarnation {
    pub incarnation_id: IncarnationId,
    pub state: IncarnationState,
    pub backend_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rex_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_foreground_pid: Option<i64>,
    pub rex_session_id: String,
    pub rex_block_id: String,
    pub requested: RequestedAttribution,
    pub requested_backend_args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    pub started_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_operation: Option<(OperationId, String, OperationOutcome)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_osc_state: Option<String>,
    /// Live Rex observation of this exact ready seat. Absent for durable-only reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_block: Option<crate::rex::BlockObservation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renew: Option<Value>,
}

/// Obligation entry in [`FleetReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportObligation {
    pub ask_message_id: MessageId,
    pub waiting_agent_id: AgentId,
    pub owing_agent_id: AgentId,
    pub state: ObligationState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolving_message_id: Option<MessageId>,
    pub created_at_ms: i64,
    pub last_activity_at_ms: i64,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snooze_until_ms: Option<i64>,
    pub reminders_disabled: bool,
    pub reply_delivery: ReplyDelivery,
    pub created_at_ms: i64,
    pub last_activity_at_ms: i64,
    pub body: String,
}

/// Unseen ask cancellation surfaced on next `pending` check after re-adoption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnseenCancellation {
    pub ask_message_id: MessageId,
    pub role: &'static str,
    pub reason: String,
    pub cancelled_at_ms: i64,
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
    pub bound_foreground_pid: Option<i64>,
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

/// An orphaned ask along with optional still-addressable waiting/owing agent targets.
pub type OrphanedAskNotification = (ObligationRecord, Option<AgentRecord>, Option<AgentRecord>);

/// Parameters for declaring a new `start`, `handoff`, or `adopt` launch in SQLite.
#[derive(Debug, Clone, Copy)]
pub struct LaunchSpec<'a> {
    pub kind: &'a str,
    pub public_name: &'a str,
    pub home_cwd: &'a str,
    pub parent_agent_id: Option<AgentId>,
    pub parentless: bool,
    pub logical_id: Option<AgentId>,
    pub supersedes_incarnation_id: Option<IncarnationId>,
    pub rex_instance_id: &'a str,
    pub rex_session_id: &'a str,
    pub rex_block_id: &'a str,
    pub backend_kind: &'a str,
    pub backend_args: &'a [String],
    pub requested_model: Option<&'a str>,
    pub requested_provider: Option<&'a str>,
    pub requested_effort: Option<&'a str>,
    pub bound_foreground_pid: Option<i64>,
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
    pub reply_delivery: ReplyDelivery,
    pub now_ms: i64,
}

/// Newly created `start`, `handoff`, or `adopt` operation + incarnation handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredLaunch {
    /// Opaque per-operation key, independent across Crest databases on the same host.
    pub rex_key: uuid::Uuid,
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub operation_id: OperationId,
}

/// Predecessor incarnation demoted to `superseded` when a replacement commits `ready`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersededPredecessor {
    pub incarnation_id: IncarnationId,
    pub public_name: String,
    pub rex_instance_id: Option<String>,
    pub rex_session_id: String,
    pub rex_block_id: String,
}

/// Result of queuing a new message + delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedMessage {
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub target_incarnation_id: Option<IncarnationId>,
    pub delivery_transport: DeliveryRowTransport,
}

/// Parameters for creating a repeating `tell` schedule in SQLite.
#[derive(Debug, Clone, Copy)]
pub struct TellScheduleSpec<'a> {
    pub recipient: &'a AgentRecord,
    pub requester_agent_id: Option<AgentId>,
    pub body: &'a str,
    pub interval_ms: i64,
    pub next_fire_at_ms: i64,
    pub idempotency_key: Option<&'a str>,
    pub now_ms: i64,
}

/// Latest cycle firing summary on a repeating schedule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleFiringRecord {
    pub schedule_id: ScheduleId,
    pub cycle: i64,
    pub due_at_ms: i64,
    pub fired_at_ms: i64,
    pub outcome: ScheduleFiringOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<MessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renew_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Repeating schedule record returned by `schedule.list` / `schedule.cancel` / `tell --every`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub schedule_id: ScheduleId,
    pub kind: ScheduleKind,
    pub agent_id: AgentId,
    pub public_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_id: Option<IncarnationId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requester_agent_id: Option<AgentId>,
    pub body: Option<String>,
    pub idempotency_key: Option<String>,
    pub interval_ms: i64,
    pub clock: ScheduleClock,
    pub next_fire_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_remaining_ms: Option<i64>,
    pub cycle: i64,
    pub state: ScheduleState,
    pub created_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_firing: Option<ScheduleFiringRecord>,
}

/// SQLite-backed durable state store for Crest.
#[derive(Debug)]
pub struct Store {
    pub(crate) conn: Connection,
}

/// Result of searching for a `lost` continuable logical agent matching a reported native session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NativeSessionRelinkLookup {
    None,
    Unique {
        agent_id: AgentId,
        public_name: String,
        backend_kind: String,
    },
    Ambiguous(Vec<String>),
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
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.busy_timeout(Duration::from_secs(5))?;
        apply_migrations(&mut conn)?;
        Ok(Self { conn })
    }

    /// The actual dispatch for an ask, independent of later renames or handoffs.
    pub(crate) fn ask_delivery(&self, ask: MessageId) -> Result<Value, StoreError> {
        Ok(self.conn.query_row(
            "SELECT id, target_agent_id, target_incarnation_id, delivery_transport, outcome
             FROM deliveries WHERE message_id = ?1",
            [ask],
            |row| {
                Ok(serde_json::json!({
                    "delivery_id": row.get::<_, DeliveryId>(0)?,
                    "target_agent_id": row.get::<_, AgentId>(1)?,
                    "target_incarnation_id": row.get::<_, Option<IncarnationId>>(2)?,
                    "transport": row.get::<_, String>(3)?,
                    "outcome": row.get::<_, String>(4)?,
                }))
            },
        )?)
    }

    /// The non-consuming reply ledger, including a final awaiting pull acknowledgement.
    pub(crate) fn reply_history(&self, ask: MessageId) -> Result<Vec<Value>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT m.id, m.kind, m.created_at_ms, d.delivery_transport, d.outcome,
                    m.sender_agent_id, m.sender_public_name, m.sender_incarnation_id, m.sender_source
             FROM messages m JOIN deliveries d ON d.message_id = m.id
             WHERE m.reply_to_message_id = ?1 AND m.kind IN ('progress_reply','final_reply')
             ORDER BY m.id",
        )?;
        let rows = stmt.query_map([ask], |row| {
            let kind = row.get::<_, String>(1)?;
            Ok(serde_json::json!({
                "message_id": row.get::<_, MessageId>(0)?,
                "disposition": if kind == "final_reply" { "final" } else { "progress" },
                "created_at_ms": row.get::<_, i64>(2)?,
                "delivery": {
                    "transport": row.get::<_, String>(3)?,
                    "outcome": row.get::<_, String>(4)?,
                },
                "sender_agent_id": row.get::<_, Option<AgentId>>(5)?,
                "sender_public_name": row.get::<_, Option<String>>(6)?,
                "sender_incarnation_id": row.get::<_, Option<IncarnationId>>(7)?,
                "sender_source": row.get::<_, Option<String>>(8)?,
            }))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Return current epoch milliseconds.
    #[must_use]
    pub fn now_ms() -> i64 {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
    }

    /// Begin or check an outcome-aware idempotency record.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn begin_idempotency(
        &mut self,
        key: &str,
        method: &str,
        fingerprint: &str,
        now_ms: i64,
    ) -> Result<IdempotencyCheck, StoreError> {
        let tx = self.conn.transaction()?;
        let existing: Option<(String, String, Option<String>, String)> = tx
            .prepare_cached(
                "SELECT method, outcome, fingerprint, response_json
                 FROM idempotency_records WHERE key = ?1",
            )?
            .query_row(params![key], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .optional()?;

        let Some((prev_method, outcome, prev_fp, response_json)) = existing else {
            tx.prepare_cached(
                "INSERT INTO idempotency_records (key, method, outcome, fingerprint, response_json, created_at_ms)
                 VALUES (?1, ?2, 'in_flight', ?3, '{}', ?4)",
            )?
            .execute(params![key, method, fingerprint, now_ms])?;
            tx.commit()?;
            return Ok(IdempotencyCheck::New);
        };

        match outcome.as_str() {
            "succeeded" => {
                if prev_method == method
                    && prev_fp.as_deref().is_none_or(|fp| fp == fingerprint)
                    && let Ok(val) = serde_json::from_str::<Value>(&response_json)
                {
                    return Ok(IdempotencyCheck::Replay(val));
                }
                Ok(IdempotencyCheck::Mismatch {
                    prior_outcome: outcome,
                })
            }
            "failed" => {
                tx.prepare_cached(
                    "UPDATE idempotency_records
                     SET method = ?1, outcome = 'in_flight', fingerprint = ?2, created_at_ms = ?3
                     WHERE key = ?4",
                )?
                .execute(params![method, fingerprint, now_ms, key])?;
                tx.commit()?;
                Ok(IdempotencyCheck::RetryAllowed)
            }
            "in_flight" => Ok(IdempotencyCheck::InFlight),
            _ => Ok(IdempotencyCheck::Unknown),
        }
    }

    /// Finalize an idempotency record as `succeeded`, `failed`, or `unknown`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Sqlite`] if the update fails.
    pub fn finish_idempotency(
        &mut self,
        key: &str,
        outcome: &str,
        response: &Value,
    ) -> Result<(), StoreError> {
        self.conn
            .prepare_cached(
                "UPDATE idempotency_records SET outcome = ?1, response_json = ?2 WHERE key = ?3",
            )?
            .execute(params![outcome, response.to_string(), key])?;
        Ok(())
    }

    /// Idempotently recover stranded `submitted` operations, deliveries, and idempotency rows.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the SQLite transaction fails.
    pub fn recover(&mut self, now_ms: i64) -> Result<RecoveryReport, StoreError> {
        let tx = self.conn.transaction()?;
        let mut report = RecoveryReport::default();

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

        tx.execute(
            "UPDATE idempotency_records SET outcome = 'unknown' WHERE outcome = 'in_flight'",
            [],
        )?;

        recover_missed_scheduled_deliveries_tx(&tx, now_ms, &mut report)?;
        recover_clear_and_renew_tx(&tx, now_ms, &mut report)?;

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

    /// An instance comes from the original binding, never from a cached watcher event.
    pub(crate) fn rex_instance(
        &self,
        incarnation: IncarnationId,
    ) -> Result<Option<String>, StoreError> {
        Ok(self
            .conn
            .prepare_cached("SELECT rex_instance_id FROM incarnations WHERE id=?1")?
            .query_row([incarnation], |r| r.get(0))?)
    }

    /// Return the bound foreground process PID for a shell-hosted incarnation, if any.
    pub(crate) fn bound_foreground_pid(
        &self,
        incarnation: IncarnationId,
    ) -> Result<Option<i64>, StoreError> {
        Ok(self
            .conn
            .prepare_cached("SELECT bound_foreground_pid FROM incarnations WHERE id=?1")?
            .query_row([incarnation], |r| r.get(0))?)
    }

    /// Return whether `incarnation_id` is an `agy` seat launched with non-interactive artifact review policy.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn allows_agy_passive_artifact(
        &self,
        incarnation_id: IncarnationId,
    ) -> Result<bool, StoreError> {
        let row: Option<(String, String)> = self
            .conn
            .prepare_cached(
                "SELECT backend_kind, COALESCE(backend_args_json, '[]')
                 FROM incarnations WHERE id = ?1",
            )?
            .query_row([incarnation_id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        let Some((backend_kind, args_json)) = row else {
            return Ok(false);
        };
        if backend_kind != "agy" {
            return Ok(false);
        }
        let args: Vec<String> = serde_json::from_str(&args_json).unwrap_or_default();
        Ok(agy_args_allow_passive_artifact_review(&args))
    }

    /// Mark a `Ready` incarnation `lost` after its bound shell-hosted process exited.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn mark_incarnation_lost_process_exited(
        &mut self,
        incarnation_id: IncarnationId,
        pid: i64,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<(AgentId, String, String, String)> = tx
            .query_row(
                "SELECT i.agent_id, a.public_name, i.rex_session_id, i.rex_block_id
                 FROM incarnations i
                 JOIN agents a ON a.id = i.agent_id
                 WHERE i.id = ?1 AND i.state = 'ready'",
                params![incarnation_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((agent_id, public_name, sess, blk)) = row else {
            return Ok(false);
        };
        tx.execute(
            "UPDATE incarnations
             SET state = 'lost', ended_at_ms = ?1, pending_rename_name = NULL
             WHERE id = ?2 AND state = 'ready'",
            params![now_ms, incarnation_id],
        )?;
        terminate_renews_for_incarnation_tx(
            &tx,
            incarnation_id,
            "bound foreground process exited",
            now_ms,
        )?;
        let summary = format!(
            "agent `{public_name}` (incarnation {incarnation_id}) lost live Rex seat ({sess}, {blk}). \
             bound foreground process (pid {pid}) exited back to shell"
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('incarnation_lost', ?1, ?2, ?3, ?4)",
            params![agent_id, incarnation_id, summary, now_ms],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Reconcile `Ready` incarnations against Rex's live snapshot.
    ///
    /// Settles pending renames against live block labels, marks absent/exited
    /// seats `lost` with an operator notice, and returns still-live seats.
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
        let live_agents = load_live_ready(&tx)?;
        let mut still_live = Vec::new();

        for mut rec in live_agents {
            let (Some(sess), Some(blk), Some(inc_id)) = (
                rec.rex_session_id.as_deref(),
                rec.rex_block_id.as_deref(),
                rec.incarnation_id,
            ) else {
                continue;
            };
            let same_server = rec.rex_instance_id.as_deref() == Some(&snapshot.instance_id);
            let matched = snapshot.blocks.iter().find(|b| b.block_id == blk);
            let process_alive = matched.is_some_and(|obs| {
                rec.bound_foreground_pid
                    .is_none_or(|pid| obs.bound_process_alive(pid))
            });
            let Some(obs) = matched.filter(|b| same_server && !b.exited && process_alive) else {
                tx.execute(
                    "UPDATE incarnations
                     SET state = 'lost', ended_at_ms = ?1, pending_rename_name = NULL
                     WHERE id = ?2 AND state = 'ready'",
                    params![now_ms, inc_id],
                )?;
                terminate_renews_for_incarnation_tx(
                    &tx,
                    inc_id,
                    "incarnation lost Rex seat",
                    now_ms,
                )?;
                let reason = if !same_server {
                    "Rex restarted or the previous binding has no instance ID. Verify the program before adopting it again".to_string()
                } else if matched.is_some_and(|b| !b.exited)
                    && let Some(pid) = rec.bound_foreground_pid
                {
                    format!("bound foreground process (pid {pid}) exited back to shell")
                } else {
                    "block absent or exited".to_string()
                };
                let summary = format!(
                    "agent `{}` (incarnation {inc_id}) lost live Rex seat ({sess}, {blk}). {reason}",
                    rec.public_name
                );
                tx.execute(
                    "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
                     VALUES ('incarnation_lost', ?1, ?2, ?3, ?4)",
                    params![rec.agent_id, inc_id, summary, now_ms],
                )?;
                continue;
            };

            // Rex transfers the running block without changing its ID. A new
            // session is a routing change within this one server instance.
            if obs.session_id != sess {
                tx.execute(
                    "UPDATE incarnations SET rex_session_id=?1 WHERE id=?2 AND state='ready'",
                    params![obs.session_id, inc_id],
                )?;
                rec.rex_session_id = Some(obs.session_id.clone());
            }

            // Only recover interrupted renames. A live RPC still owns its
            // pending name, even if its label event beats the response.
            if let Some(target_name) = rec.pending_rename_name.clone()
                && !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM operations
                    WHERE incarnation_id=?1 AND kind='rename' AND outcome='submitted')",
                    [inc_id],
                    |r| r.get::<_, bool>(0),
                )?
            {
                if obs.label == target_name {
                    tx.execute(
                        "UPDATE agents SET public_name = ?1 WHERE id = ?2",
                        params![target_name, rec.agent_id],
                    )?;
                    tx.execute(
                        "UPDATE incarnations SET pending_rename_name = NULL WHERE id = ?1",
                        params![inc_id],
                    )?;
                    rec.public_name = target_name;
                    rec.pending_rename_name = None;
                } else if obs.label == rec.public_name {
                    tx.execute(
                        "UPDATE incarnations SET pending_rename_name = NULL WHERE id = ?1",
                        params![inc_id],
                    )?;
                    rec.pending_rename_name = None;
                }
            }
            still_live.push(rec);
        }
        settle_unknown_launches_tx(&tx, snapshot, now_ms)?;
        settle_unknown_bound_tx(&tx, snapshot, now_ms)?;
        tx.commit()?;
        Ok(still_live)
    }

    /// Declare a new launch (`start`, `handoff`, or `adopt`) on a seat.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Conflict`] if a live holder blocks the alias or seat,
    /// if `logical_id` is invalid/socket-waiter, or if `home_cwd` differs without
    /// an explicit continuation selector.
    pub fn declare_launch(&mut self, spec: LaunchSpec<'_>) -> Result<DeclaredLaunch, StoreError> {
        let tx = self.conn.transaction()?;
        let launch = Self::declare_launch_tx(&tx, spec)?;
        tx.commit()?;
        Ok(launch)
    }

    /// Automatic registration never continues an old identity or reverses a retirement.
    pub(crate) fn unclaimed(&self, name: &str, block: Option<&str>) -> Result<bool, StoreError> {
        // The current agent row loses the previous name on rename or explicit
        // logical-ID continuation. Launch and rename intents retain those names.
        Ok(self
            .conn
            .prepare_cached(
                "SELECT NOT EXISTS(
                    SELECT 1 FROM agents WHERE public_name = ?1
                    UNION ALL
                    SELECT 1 FROM incarnations WHERE rex_block_id = ?2
                    UNION ALL
                    SELECT 1 FROM incarnations WHERE pending_rename_name = ?1
                    UNION ALL
                    SELECT 1 FROM operations
                    WHERE kind IN ('adopt', 'start', 'handoff', 'rename') AND
                          CASE WHEN json_valid(intent_json) THEN
                            ?1 IN (json_extract(intent_json, '$.public_name'),
                                   json_extract(intent_json, '$.from'),
                                   json_extract(intent_json, '$.to'))
                          END
                )",
            )?
            .query_row(params![name, block], |r| r.get(0))?)
    }

    /// Return whether a Rex block ID has never been bound in `incarnations`.
    pub(crate) fn block_unclaimed(&self, block_id: &str) -> Result<bool, StoreError> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT NOT EXISTS(SELECT 1 FROM incarnations WHERE rex_block_id = ?1)",
            )?
            .query_row(params![block_id], |r| r.get(0))?)
    }

    /// Return whether a Rex block ID has no active or uncertain incarnation.
    pub(crate) fn block_is_unbound(&self, block_id: &str) -> Result<bool, StoreError> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT NOT EXISTS(
                    SELECT 1 FROM incarnations
                    WHERE rex_block_id = ?1
                      AND state IN ('starting', 'ready', 'retiring', 'unknown')
                )",
            )?
            .query_row(params![block_id], |r| r.get(0))?)
    }

    /// Fast check for whether any `lost` incarnation recorded `native_session_id`.
    pub(crate) fn has_lost_native_session(
        &self,
        native_session_id: &str,
    ) -> Result<bool, StoreError> {
        let trimmed = native_session_id.trim();
        if trimmed.is_empty() {
            return Ok(false);
        }
        Ok(self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM incarnations
                    WHERE native_session_id = ?1 AND state = 'lost'
                )",
            )?
            .query_row(params![trimmed], |r| r.get(0))?)
    }

    /// Look up a unique `lost` continuable `rex_prompt` agent matching
    /// `(native_session_id, backend_kind, cwd)` for automatic re-linking on an unbound block.
    ///
    /// Fails closed (returns [`NativeSessionRelinkLookup::None`]) for empty/unknown inputs or
    /// occupied blocks, and returns [`NativeSessionRelinkLookup::Ambiguous`] when more than one
    /// eligible agent matches.
    pub(crate) fn native_session_relink_candidate(
        &self,
        native_session_id: &str,
        backend_kind: &str,
        cwd: &str,
        block_id: &str,
    ) -> Result<NativeSessionRelinkLookup, StoreError> {
        let session = native_session_id.trim();
        let backend = backend_kind.trim();
        if session.is_empty()
            || backend.is_empty()
            || backend.eq_ignore_ascii_case("unknown")
            || !self.block_is_unbound(block_id)?
        {
            return Ok(NativeSessionRelinkLookup::None);
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT a.id, a.public_name, a.home_cwd, i.backend_kind
             FROM agents a
             JOIN incarnations i
               ON i.id = (SELECT MAX(id) FROM incarnations WHERE agent_id = a.id)
             WHERE a.delivery_transport = 'rex_prompt'
               AND a.archived_at_ms IS NULL
               AND i.state = 'lost'
               AND i.native_session_id = ?1
               AND LOWER(i.backend_kind) = LOWER(?2)
               AND NOT EXISTS (
                   SELECT 1 FROM incarnations active
                   WHERE active.agent_id = a.id
                     AND active.state IN ('starting', 'ready', 'retiring', 'unknown')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM incarnations holder
                   JOIN agents holder_agent ON holder_agent.id = holder.agent_id
                   WHERE holder_agent.public_name = a.public_name
                     AND holder.state IN ('starting', 'ready', 'retiring', 'unknown')
               )
             ORDER BY a.id ASC",
        )?;
        let rows = stmt
            .query_map(params![session, backend], |r| {
                Ok((
                    r.get::<_, AgentId>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let cwd_path = Path::new(cwd);
        let mut matches: Vec<(AgentId, String, String)> = rows
            .into_iter()
            .filter(|(_, _, home_cwd, _)| crate::paths::same_dir(Path::new(home_cwd), cwd_path))
            .map(|(agent_id, public_name, _, backend_kind)| (agent_id, public_name, backend_kind))
            .collect();
        match matches.len() {
            0 => Ok(NativeSessionRelinkLookup::None),
            1 => {
                let (agent_id, public_name, backend_kind) = matches.remove(0);
                Ok(NativeSessionRelinkLookup::Unique {
                    agent_id,
                    public_name,
                    backend_kind,
                })
            }
            _ => Ok(NativeSessionRelinkLookup::Ambiguous(
                matches.into_iter().map(|(_, name, _)| name).collect(),
            )),
        }
    }

    /// Return whether a Rex block ID is eligible for initial auto-adoption or shell-hosted re-adoption.
    pub(crate) fn block_may_auto_adopt(&self, block_id: &str) -> Result<bool, StoreError> {
        if self.block_unclaimed(block_id)? {
            return Ok(true);
        }
        let has_active_or_unknown: bool = self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM incarnations
                    WHERE rex_block_id = ?1
                      AND state IN ('starting', 'ready', 'retiring', 'unknown')
                )",
            )?
            .query_row(params![block_id], |r| r.get(0))?;
        if has_active_or_unknown {
            return Ok(false);
        }
        let latest: Option<(IncarnationState, Option<i64>)> = self
            .conn
            .prepare_cached(
                "SELECT state, bound_foreground_pid FROM incarnations
                 WHERE rex_block_id = ?1
                 ORDER BY id DESC LIMIT 1",
            )?
            .query_row(params![block_id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        Ok(matches!(latest, Some((IncarnationState::Lost, Some(_)))))
    }

    /// Return whether a public alias belongs to a lost shell-hosted agent eligible for auto re-adoption.
    pub(crate) fn name_may_auto_readopt(&self, name: &str) -> Result<bool, StoreError> {
        let agent_id: Option<AgentId> = self
            .conn
            .prepare_cached(
                "SELECT id FROM agents
                 WHERE public_name = ?1 AND delivery_transport = 'rex_prompt'
                 ORDER BY created_at_ms DESC, id DESC LIMIT 1",
            )?
            .query_row(params![name], |r| r.get(0))
            .optional()?;
        let Some(agent_id) = agent_id else {
            return Ok(false);
        };
        let has_active_or_unknown: bool = self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM incarnations
                    WHERE agent_id = ?1
                      AND state IN ('starting', 'ready', 'retiring', 'unknown')
                )",
            )?
            .query_row(params![agent_id], |r| r.get(0))?;
        if has_active_or_unknown {
            return Ok(false);
        }
        let latest: Option<(IncarnationState, Option<i64>)> = self
            .conn
            .prepare_cached(
                "SELECT state, bound_foreground_pid FROM incarnations
                 WHERE agent_id = ?1
                 ORDER BY id DESC LIMIT 1",
            )?
            .query_row(params![agent_id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        Ok(matches!(latest, Some((IncarnationState::Lost, Some(_)))))
    }

    /// Return `(AgentId, public_name)` if `block_id` previously hosted a shell-hosted agent in
    /// `cwd` whose latest incarnation became `lost` on the same live Rex server instance.
    pub(crate) fn shell_hosted_readopt_candidate(
        &self,
        rex_instance_id: &str,
        block_id: &str,
        cwd: &str,
    ) -> Result<Option<(AgentId, String)>, StoreError> {
        struct ReadoptCandidateRow {
            agent_id: AgentId,
            public_name: String,
            home_cwd: String,
            transport: DeliveryTransport,
            state: IncarnationState,
            rex_instance_id: Option<String>,
            bound_foreground_pid: Option<i64>,
        }

        let block_busy: bool = self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM incarnations
                    WHERE rex_block_id = ?1
                      AND state IN ('starting', 'ready', 'retiring', 'unknown')
                )",
            )?
            .query_row(params![block_id], |r| r.get(0))?;
        if block_busy {
            return Ok(None);
        }

        let row: Option<ReadoptCandidateRow> = self
            .conn
            .prepare_cached(
                "SELECT i.agent_id, a.public_name, a.home_cwd, a.delivery_transport,
                        i.state, i.rex_instance_id, i.bound_foreground_pid
                 FROM incarnations i
                 JOIN agents a ON a.id = i.agent_id
                 WHERE i.rex_block_id = ?1
                 ORDER BY i.id DESC
                 LIMIT 1",
            )?
            .query_row(params![block_id], |r| {
                Ok(ReadoptCandidateRow {
                    agent_id: r.get(0)?,
                    public_name: r.get(1)?,
                    home_cwd: r.get(2)?,
                    transport: r.get(3)?,
                    state: r.get(4)?,
                    rex_instance_id: r.get(5)?,
                    bound_foreground_pid: r.get(6)?,
                })
            })
            .optional()?;
        let Some(cand) = row else {
            return Ok(None);
        };
        let ReadoptCandidateRow {
            agent_id,
            public_name,
            home_cwd,
            transport,
            state,
            rex_instance_id: recorded_instance,
            bound_foreground_pid: bound_fg_pid,
        } = cand;

        if state != IncarnationState::Lost
            || recorded_instance.as_deref() != Some(rex_instance_id)
            || bound_fg_pid.is_none()
            || transport != DeliveryTransport::RexPrompt
            || !crate::paths::same_dir(Path::new(&home_cwd), Path::new(cwd))
        {
            return Ok(None);
        }

        let name_or_agent_blocked: bool = self
            .conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM incarnations
                    WHERE agent_id = ?1
                      AND state IN ('starting', 'ready', 'retiring', 'unknown')
                    UNION ALL
                    SELECT 1 FROM incarnations
                    WHERE pending_rename_name = ?2
                    UNION ALL
                    SELECT 1 FROM incarnations i
                    JOIN agents a ON a.id = i.agent_id
                    WHERE a.public_name = ?2
                      AND i.state IN ('starting', 'ready', 'retiring')
                )",
            )?
            .query_row(params![agent_id, public_name], |r| r.get(0))?;
        if name_or_agent_blocked {
            return Ok(None);
        }

        Ok(Some((agent_id, public_name)))
    }

    /// Collect all active, historical, and pending alias claims so automatic
    /// name derivation never reuses an existing or prior Crest name.
    pub(crate) fn all_claimed_names(&self) -> Result<Vec<String>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT public_name FROM agents
             UNION
             SELECT pending_rename_name FROM incarnations WHERE pending_rename_name IS NOT NULL
             UNION
             SELECT json_extract(intent_json, '$.public_name') FROM operations
             WHERE kind IN ('adopt', 'start', 'handoff', 'rename')
               AND json_valid(intent_json)
               AND json_extract(intent_json, '$.public_name') IS NOT NULL
             UNION
             SELECT json_extract(intent_json, '$.from') FROM operations
             WHERE kind IN ('adopt', 'start', 'handoff', 'rename')
               AND json_valid(intent_json)
               AND json_extract(intent_json, '$.from') IS NOT NULL
             UNION
             SELECT json_extract(intent_json, '$.to') FROM operations
             WHERE kind IN ('adopt', 'start', 'handoff', 'rename')
               AND json_valid(intent_json)
               AND json_extract(intent_json, '$.to') IS NOT NULL",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// The label already matches. No Rex write needs a separate intent commit.
    pub(crate) fn bind_named_block(
        &mut self,
        spec: LaunchSpec<'_>,
    ) -> Result<(DeclaredLaunch, Vec<SupersededPredecessor>), StoreError> {
        let tx = self.conn.transaction()?;
        let launch = Self::declare_launch_tx(&tx, spec)?;
        let superseded = Self::commit_launch_ready_tx(&tx, launch, spec.rex_block_id, spec.now_ms)?;
        tx.commit()?;
        Ok((launch, superseded))
    }

    fn declare_launch_tx(
        tx: &Transaction<'_>,
        spec: LaunchSpec<'_>,
    ) -> Result<DeclaredLaunch, StoreError> {
        let seat_holder: Option<(AgentId, String)> = tx
            .query_row(
                "SELECT a.id, a.public_name
                 FROM incarnations i
                 JOIN agents a ON a.id = i.agent_id
                 WHERE i.rex_session_id = ?1
                   AND i.rex_block_id = ?2
                   AND i.state IN ('starting', 'ready', 'retiring')",
                params![spec.rex_session_id, spec.rex_block_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((holder_id, holder_name)) = seat_holder {
            return Err(StoreError::Conflict {
                code: "seat_occupied",
                message: format!(
                    "Rex block ({}, {}) already belongs to agent `{holder_name}` (id={holder_id}); inspect it with `crest who {holder_name}`",
                    spec.rex_session_id, spec.rex_block_id
                ),
            });
        }

        let agent_id = resolve_or_create_agent_tx(tx, &spec)?;
        let args_json = serde_json::to_string(spec.backend_args).unwrap_or_else(|_| "[]".into());
        let rex_key =
            uuid::Uuid::from_bytes(tx.query_row("SELECT randomblob(16)", [], |r| r.get(0))?);
        let intent_json = serde_json::json!({
            "rex_key": rex_key.to_string(),
            "kind": spec.kind,
            "public_name": spec.public_name,
            "home_cwd": spec.home_cwd,
            "backend_kind": spec.backend_kind,
            "supersedes_incarnation_id": spec.supersedes_incarnation_id,
        })
        .to_string();

        tx.execute(
            "INSERT INTO incarnations (
                 agent_id, rex_session_id, rex_block_id, backend_kind,
                 backend_args_json, requested_model, requested_provider, requested_effort,
                 supersedes_incarnation_id, state, started_at_ms, rex_instance_id,
                 bound_foreground_pid
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'starting', ?10, ?11, ?12)",
            params![
                agent_id,
                spec.rex_session_id,
                spec.rex_block_id,
                spec.backend_kind,
                args_json,
                spec.requested_model,
                spec.requested_provider,
                spec.requested_effort,
                spec.supersedes_incarnation_id,
                spec.now_ms,
                spec.rex_instance_id,
                spec.bound_foreground_pid
            ],
        )?;
        let incarnation_id =
            IncarnationId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;

        tx.execute(
            "INSERT INTO operations (kind, agent_id, incarnation_id, outcome, intent_json, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, 'declared', ?4, ?5, ?5)",
            params![spec.kind, agent_id, incarnation_id, intent_json, spec.now_ms],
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

        Ok(DeclaredLaunch {
            rex_key,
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

    /// Commit a `start`, `handoff`, or `adopt` operation as `accepted` and promote its incarnation to `ready`.
    ///
    /// Atomically demotes any superseded handoff predecessor (including interrupted
    /// handoffs on the same adopted seat) to `superseded`, returning each newly
    /// superseded predecessor (direct predecessor first).
    ///
    /// # Errors
    ///
    /// Commit a successful launch and its initial message/delivery atomically in one transaction.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or envelope-rendering error.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_launch_ready_and_initial_message<F>(
        &mut self,
        launch: DeclaredLaunch,
        rex_block_id: &str,
        now_ms: i64,
        kind: MessageKind,
        sender_agent_id: Option<AgentId>,
        body: &str,
        remind_interval_ms: Option<i64>,
        reply_delivery: ReplyDelivery,
        render_envelope: F,
    ) -> Result<(Vec<SupersededPredecessor>, QueuedMessage), StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let tx = self.conn.transaction()?;
        let superseded = Self::commit_launch_ready_tx(&tx, launch, rex_block_id, now_ms)?;
        let recipient = load_agent_by_id_tx(&tx, launch.agent_id)?;
        let queued = insert_message_and_delivery_in_tx(
            &tx,
            NewMessageSpec {
                kind,
                sender_agent_id,
                recipient: &recipient,
                reply_to_message_id: None,
                body,
                remind_interval_ms,
                reply_delivery,
                now_ms,
            },
            now_ms,
            None,
            None,
            render_envelope,
        )?;
        tx.commit()?;
        Ok((superseded, queued))
    }

    /// Commit a successful launch/handoff incarnation as `ready` and record its block ID.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_launch_ready(
        &mut self,
        launch: DeclaredLaunch,
        rex_block_id: &str,
        now_ms: i64,
    ) -> Result<Vec<SupersededPredecessor>, StoreError> {
        let tx = self.conn.transaction()?;
        let superseded = Self::commit_launch_ready_tx(&tx, launch, rex_block_id, now_ms)?;
        tx.commit()?;
        Ok(superseded)
    }

    fn load_live_predecessor_tx(
        tx: &Transaction<'_>,
        pred_id: IncarnationId,
    ) -> Result<Option<SupersededPredecessor>, StoreError> {
        Ok(tx
            .query_row(
                "SELECT i.id, a.public_name, i.rex_instance_id, i.rex_session_id, i.rex_block_id
                 FROM incarnations i
                 JOIN agents a ON a.id = i.agent_id
                 WHERE i.id = ?1 AND i.state IN ('starting', 'ready')",
                params![pred_id],
                |r| {
                    Ok(SupersededPredecessor {
                        incarnation_id: r.get(0)?,
                        public_name: r.get(1)?,
                        rex_instance_id: r.get(2)?,
                        rex_session_id: r.get(3)?,
                        rex_block_id: r.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    fn commit_launch_ready_tx(
        tx: &Transaction<'_>,
        launch: DeclaredLaunch,
        rex_block_id: &str,
        now_ms: i64,
    ) -> Result<Vec<SupersededPredecessor>, StoreError> {
        let row: (Option<IncarnationId>, String, String, String) = tx.query_row(
            "SELECT i.supersedes_incarnation_id, i.rex_session_id, o.kind,
                    COALESCE(i.backend_args_json, '[]')
             FROM incarnations i
             LEFT JOIN operations o ON o.id = i.start_operation_id
             WHERE i.id = ?1",
            params![launch.incarnation_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        let (supersedes, rex_session_id, op_kind, _) = row;
        let mut demoted = Vec::new();

        if let Some(pred_id) = supersedes {
            if let Some(pred) = Self::load_live_predecessor_tx(tx, pred_id)? {
                demoted.push(pred);
            }
            tx.execute(
                "UPDATE incarnations SET state = 'superseded', ended_at_ms = ?1
                 WHERE id = ?2 AND state IN ('starting', 'ready')",
                params![now_ms, pred_id],
            )?;
            terminate_renews_for_incarnation_tx(
                tx,
                pred_id,
                "incarnation superseded by handoff",
                now_ms,
            )?;
        }

        if op_kind == "adopt" {
            // If adopting onto the exact seat of an interrupted handoff start, demote its predecessor too.
            let interrupted_preds: Vec<IncarnationId> = {
                let mut stmt = tx.prepare(
                    "SELECT DISTINCT supersedes_incarnation_id
                     FROM incarnations
                     WHERE agent_id = ?1 AND rex_session_id = ?2 AND rex_block_id = ?3
                       AND id != ?4 AND state IN ('unknown', 'failed')
                       AND supersedes_incarnation_id IS NOT NULL",
                )?;
                let rows = stmt.query_map(
                    params![
                        launch.agent_id,
                        rex_session_id,
                        rex_block_id,
                        launch.incarnation_id
                    ],
                    |r| r.get(0),
                )?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            for pred_id in interrupted_preds {
                if !demoted.iter().any(|p| p.incarnation_id == pred_id)
                    && let Some(pred) = Self::load_live_predecessor_tx(tx, pred_id)?
                {
                    demoted.push(pred);
                }
                tx.execute(
                    "UPDATE incarnations SET state = 'superseded', ended_at_ms = ?1
                     WHERE id = ?2 AND state IN ('starting', 'ready')",
                    params![now_ms, pred_id],
                )?;
            }
            tx.execute(
                "UPDATE incarnations SET state = 'superseded', ended_at_ms = COALESCE(ended_at_ms, ?1)
                 WHERE agent_id = ?2 AND rex_session_id = ?3 AND rex_block_id = ?4
                   AND id != ?5 AND state = 'unknown'",
                params![
                    now_ms,
                    launch.agent_id,
                    rex_session_id,
                    rex_block_id,
                    launch.incarnation_id
                ],
            )?;
        }

        tx.execute(
            "UPDATE incarnations SET rex_block_id = ?1, state = 'ready' WHERE id = ?2",
            params![rex_block_id, launch.incarnation_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'accepted', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, launch.operation_id],
        )?;
        Ok(demoted)
    }

    /// Commit a failed, rejected, or unknown launch outcome cleanly.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_launch_outcome(
        &mut self,
        launch: DeclaredLaunch,
        outcome: OperationOutcome,
        incarnation_state: IncarnationState,
        rex_block_id: Option<&str>,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        if let Some(blk) = rex_block_id {
            tx.execute(
                "UPDATE incarnations SET rex_block_id = ?1, state = ?2, ended_at_ms = ?3 WHERE id = ?4",
                params![blk, incarnation_state, now_ms, launch.incarnation_id],
            )?;
        } else {
            tx.execute(
                "UPDATE incarnations SET state = ?1, ended_at_ms = ?2 WHERE id = ?3",
                params![incarnation_state, now_ms, launch.incarnation_id],
            )?;
        }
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

    /// Check whether `(rex_session_id, rex_block_id)` has a unique continuable prior identity.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on ambiguity or SQLite error.
    pub fn find_continuable_seat(
        &self,
        rex_session_id: &str,
        rex_block_id: &str,
    ) -> Result<Option<(AgentRecord, Option<IncarnationId>)>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT i.agent_id
             FROM incarnations i
             WHERE i.rex_session_id = ?1 AND i.rex_block_id = ?2
               AND i.state IN ('lost', 'unknown', 'failed')",
        )?;
        let ids: Vec<AgentId> = stmt
            .query_map(params![rex_session_id, rex_block_id], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        match ids.as_slice() {
            [] => Ok(None),
            [agent_id] => {
                let rec = load_agent_by_id(&self.conn, *agent_id)?;
                if rec.incarnation_state.is_some_and(IncarnationState::is_live) {
                    return Err(StoreError::Conflict {
                        code: "seat_occupied",
                        message: format!(
                            "agent `{}` (id={agent_id}) already holds a live incarnation; retire or hand off that incarnation first",
                            rec.public_name
                        ),
                    });
                }
                let pred: Option<IncarnationId> = self
                    .conn
                    .query_row(
                        "SELECT supersedes_incarnation_id FROM incarnations
                         WHERE agent_id = ?1 AND rex_session_id = ?2 AND rex_block_id = ?3
                           AND state IN ('unknown', 'failed')
                           AND supersedes_incarnation_id IS NOT NULL
                         ORDER BY id DESC LIMIT 1",
                        params![agent_id, rex_session_id, rex_block_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .flatten();
                Ok(Some((rec, pred)))
            }
            many => Err(StoreError::Conflict {
                code: "ambiguous_seat_continuation",
                message: format!(
                    "multiple prior logical agents ({}) match seat ({rex_session_id}, {rex_block_id}); pass --logical-id",
                    many.iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            }),
        }
    }

    /// Declare a `rename` operation and persist `pending_rename_name` before mutating Rex.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Conflict`] if `new_name` is held by another live agent or
    /// if a rename is already pending on the incarnation.
    pub fn declare_rename(
        &mut self,
        agent: &AgentRecord,
        new_name: &str,
        now_ms: i64,
    ) -> Result<(IncarnationId, OperationId), StoreError> {
        let inc_id = agent.incarnation_id.ok_or_else(|| {
            StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation; run `crest who --all`",
                agent.public_name
            ))
        })?;
        let tx = self.conn.transaction()?;
        ensure_name_not_held_live_tx(&tx, new_name, None, Some(agent.agent_id))?;

        let changed = tx.execute(
            "UPDATE incarnations SET pending_rename_name = ?1
             WHERE id = ?2 AND state = 'ready' AND pending_rename_name IS NULL",
            params![new_name, inc_id],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict {
                code: "rename_conflict",
                message: "only a ready incarnation with no pending rename can be renamed; check `crest who` for its state".into(),
            });
        }

        let intent_json = serde_json::json!({
            "from": agent.public_name,
            "to": new_name,
        })
        .to_string();
        tx.execute(
            "INSERT INTO operations (kind, agent_id, incarnation_id, outcome, intent_json, created_at_ms, updated_at_ms)
             VALUES ('rename', ?1, ?2, 'submitted', ?3, ?4, ?4)",
            params![agent.agent_id, inc_id, intent_json, now_ms],
        )?;
        let op_id =
            OperationId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        tx.commit()?;
        Ok((inc_id, op_id))
    }

    /// Commit a confirmed `rename` onto `agents.public_name` without creating a new incarnation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on conflict or SQLite failure.
    pub fn commit_rename(
        &mut self,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        operation_id: OperationId,
        new_name: &str,
        now_ms: i64,
    ) -> Result<AgentRecord, StoreError> {
        let tx = self.conn.transaction()?;
        ensure_name_not_held_live_tx(&tx, new_name, None, Some(agent_id))?;
        let changed = tx.execute(
            "UPDATE incarnations SET pending_rename_name = NULL
             WHERE id = ?1 AND state = 'ready' AND pending_rename_name = ?2",
            params![incarnation_id, new_name],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict {
                code: "rename_conflict",
                message: "no matching pending rename on ready incarnation; check `crest who` and retry the rename".into(),
            });
        }
        tx.execute(
            "UPDATE agents SET public_name = ?1 WHERE id = ?2",
            params![new_name, agent_id],
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'succeeded', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, operation_id],
        )?;
        let rec = load_agent_by_id_tx(&tx, agent_id)?;
        tx.commit()?;
        Ok(rec)
    }

    /// Abandon or mark unknown a `rename` operation after Rex failure.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn finish_rename_error(
        &mut self,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        operation_id: OperationId,
        outcome: OperationOutcome,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        if matches!(
            outcome,
            OperationOutcome::Rejected | OperationOutcome::Failed
        ) {
            tx.execute(
                "UPDATE incarnations SET pending_rename_name = NULL WHERE id = ?1",
                params![incarnation_id],
            )?;
        }
        tx.execute(
            "UPDATE operations SET outcome = ?1, detail_json = ?2, updated_at_ms = ?3 WHERE id = ?4",
            params![outcome, detail, now_ms, operation_id],
        )?;
        if outcome == OperationOutcome::Unknown {
            let summary = format!(
                "rename operation {operation_id} for agent {agent_id} ended with `unknown`: {detail}"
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

    /// Record the block Rex created for a still-`starting` launch, replacing its `pending:` placeholder.
    ///
    /// Called as soon as Rex answers the spawn, before any readiness wait, so a
    /// harness `session-report` from the new block can bind during startup and a
    /// crash during the wait leaves a real seat for recovery and `adopt`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn record_starting_block(
        &mut self,
        incarnation_id: IncarnationId,
        rex_block_id: &str,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE incarnations SET rex_block_id = ?1 WHERE id = ?2 AND state = 'starting'",
            params![rex_block_id, incarnation_id],
        )?;
        Ok(())
    }

    /// Return whether a `starting`, `ready`, or `retiring` incarnation holds the exact seat.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn seat_has_live_incarnation(
        &self,
        rex_session_id: &str,
        rex_block_id: &str,
    ) -> Result<bool, StoreError> {
        Ok(self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM incarnations
             WHERE rex_session_id = ?1 AND rex_block_id = ?2
               AND state IN ('starting', 'ready', 'retiring'))",
            params![rex_session_id, rex_block_id],
            |r| r.get(0),
        )?)
    }

    /// Mark an operation `accepted` without touching any incarnation or obligation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn commit_operation_accepted(
        &mut self,
        operation_id: OperationId,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE operations SET outcome = 'accepted', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, operation_id],
        )?;
        Ok(())
    }

    /// Return the Rex session that a block was bound in, if Crest has ever bound it.
    ///
    /// Rex block IDs are globally unique and never reused, so any historical
    /// incarnation on the block names the right session.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn rex_session_for_block(&self, rex_block_id: &str) -> Result<Option<String>, StoreError> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT rex_session_id FROM incarnations
                 WHERE rex_block_id = ?1
                 ORDER BY CASE WHEN state IN ('starting', 'ready', 'retiring') THEN 0 ELSE 1 END, id DESC
                 LIMIT 1",
            )?
            .query_row(params![rex_block_id], |r| r.get(0))
            .optional()?)
    }

    /// Record a `SessionStart` hook's backend kind and native session ID onto the live seat.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no live incarnation owns `(rex_session_id, rex_block_id)`.
    pub fn record_native_session(
        &mut self,
        rex_session_id: &str,
        rex_block_id: &str,
        backend_kind: &str,
        native_session_id: &str,
        now_ms: i64,
    ) -> Result<(AgentRecord, Vec<ClearId>), StoreError> {
        self.record_native_session_if(
            rex_session_id,
            rex_block_id,
            backend_kind,
            native_session_id,
            None,
            now_ms,
        )
    }

    pub(crate) fn record_native_session_if(
        &mut self,
        rex_session_id: &str,
        rex_block_id: &str,
        backend_kind: &str,
        native_session_id: &str,
        expected: Option<&ExpectedSession>,
        now_ms: i64,
    ) -> Result<(AgentRecord, Vec<ClearId>), StoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<(AgentId, IncarnationId, Option<String>)> = tx
            .query_row(
                "SELECT agent_id, id, native_session_id
                 FROM incarnations
                 WHERE rex_session_id = ?1 AND rex_block_id = ?2 AND state IN ('starting', 'ready')",
                params![rex_session_id, rex_block_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((agent_id, inc_id, current_thread)) = row else {
            return Err(StoreError::NotFound(format!(
                "no live Crest agent bound to Rex block ({rex_session_id}, {rex_block_id}). See `crest adopt --help` to bind a running block first."
            )));
        };

        if let Some(expected) = expected
            && (inc_id != expected.incarnation_id
                || (expected.native_session_id != current_thread
                    && current_thread.as_deref() != Some(native_session_id)))
        {
            return Err(StoreError::Conflict {
                code: "session_changed",
                message:
                    "Rex block changed during session registration. Retry in the current thread"
                        .into(),
            });
        }

        let other: Option<AgentId> = tx
            .query_row(
                "SELECT agent_id FROM incarnations
                 WHERE native_session_id = ?1 AND id != ?2 AND state IN ('starting', 'ready', 'retiring')",
                params![native_session_id, inc_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(other_agent) = other {
            return Err(StoreError::Conflict {
                code: "native_session_conflict",
                message: format!(
                    "native session `{native_session_id}` already bound to live agent {other_agent}; check `crest who --all` for the agent that owns it"
                ),
            });
        }

        if backend_kind == "unknown" || backend_kind.is_empty() {
            tx.execute(
                "UPDATE incarnations
                 SET native_session_id = ?1, native_session_updated_at_ms = ?2
                 WHERE id = ?3",
                params![native_session_id, now_ms, inc_id],
            )?;
        } else {
            tx.execute(
                "UPDATE incarnations
                 SET backend_kind = ?1, native_session_id = ?2, native_session_updated_at_ms = ?3
                 WHERE id = ?4",
                params![backend_kind, native_session_id, now_ms, inc_id],
            )?;
        }
        let completed_clears =
            on_native_session_updated_tx(&tx, inc_id, native_session_id, now_ms)?;
        let rec = load_agent_by_id_tx(&tx, agent_id)?;
        tx.commit()?;
        Ok((rec, completed_clears))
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
        let mut stmt = self.conn.prepare_cached(concat!(
            agent_select_latest!(),
            " WHERE a.delivery_transport != 'peer_remote' ORDER BY a.id ASC"
        ))?;
        let rows = stmt.query_map([], map_agent_record)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Resolve an addressable live agent (`Ready` Rex incarnation or active `socket_inbox` waiter) by exact alias.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no addressable agent holds `name`.
    pub fn resolve_ready_by_name(&self, name: &str) -> Result<AgentRecord, StoreError> {
        let mut stmt = self.conn.prepare_cached(concat!(
            agent_select_latest!(),
            " WHERE a.public_name = ?1
               AND (
                   i.state = 'ready'
                   OR (a.delivery_transport = 'socket_inbox'
                       AND a.archived_at_ms IS NULL
                       AND a.waiter_retired_at_ms IS NULL)
               )"
        ))?;
        let matches: Vec<AgentRecord> = stmt
            .query_map(params![name], map_agent_record)?
            .collect::<Result<Vec<_>, _>>()?;
        match matches.as_slice() {
            [] => Err(StoreError::NotFound(format!(
                "no ready agent named `{name}`. Check `crest who --all`. For an existing unregistered Rex block, see `crest adopt --help`."
            ))),
            [one] => Ok(one.clone()),
            _ => Err(StoreError::Conflict {
                code: "ambiguous_alias",
                message: format!(
                    "multiple addressable agents claim `{name}`; inspect `crest name-info {name}` and target one by id"
                ),
            }),
        }
    }

    /// Resolve an agent by exact `AgentId` (requiring an addressable target when `require_ready`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if absent or not addressable.
    pub fn resolve_by_id(
        &self,
        agent_id: AgentId,
        require_ready: bool,
    ) -> Result<AgentRecord, StoreError> {
        let rec = load_agent_by_id(&self.conn, agent_id)?;
        if require_ready && !rec.addressable {
            return Err(StoreError::NotFound(format!(
                "agent `{}` (id={agent_id}) is not ready",
                rec.public_name
            )));
        }
        Ok(rec)
    }

    /// Resolve an agent by exact `IncarnationId`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if the incarnation does not exist.
    pub fn resolve_by_incarnation_id(
        &self,
        incarnation_id: IncarnationId,
    ) -> Result<AgentRecord, StoreError> {
        let rec: Option<AgentRecord> = self
            .conn
            .prepare_cached(
                "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id, a.parentless,
                    a.delivery_transport, a.archived_at_ms,
                    i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind,
                    i.native_session_id, i.pending_rename_name, i.backend_args_json,
                    i.requested_model, i.requested_provider, i.requested_effort, i.rex_instance_id,
                    i.bound_foreground_pid, a.peer_id, a.remote_agent_name
             FROM incarnations i
             JOIN agents a ON a.id = i.agent_id
             WHERE i.id = ?1",
            )?
            .query_row(params![incarnation_id], map_agent_record)
            .optional()?;
        rec.ok_or_else(|| StoreError::NotFound(format!("incarnation {incarnation_id} not found")))
    }

    /// Resolve a `Ready` agent by Rex block ID (and optional Rex session ID).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if absent or ambiguous across sessions.
    pub fn resolve_ready_by_block(
        &self,
        rex_session_id: Option<&str>,
        rex_block_id: &str,
    ) -> Result<AgentRecord, StoreError> {
        if let Some(sess) = rex_session_id {
            return self.resolve_ready_by_seat(sess, rex_block_id);
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id, a.parentless,
                    a.delivery_transport, a.archived_at_ms,
                    i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind,
                    i.native_session_id, i.pending_rename_name, i.backend_args_json,
                    i.requested_model, i.requested_provider, i.requested_effort, i.rex_instance_id,
                    i.bound_foreground_pid, a.peer_id, a.remote_agent_name
             FROM agents a
             JOIN incarnations i ON i.agent_id = a.id
             WHERE i.rex_block_id = ?1 AND i.state = 'ready'",
        )?;
        let matches: Vec<AgentRecord> = stmt
            .query_map(params![rex_block_id], map_agent_record)?
            .collect::<Result<Vec<_>, _>>()?;
        match matches.as_slice() {
            [] => Err(StoreError::NotFound(format!(
                "no ready agent bound to Rex block `{rex_block_id}`. Check `crest who --all` and `crest adopt --help`."
            ))),
            [one] => Ok(one.clone()),
            _ => Err(StoreError::Conflict {
                code: "ambiguous_block",
                message: format!(
                    "multiple ready agents bound to `{rex_block_id}`; pass --rex-session"
                ),
            }),
        }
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
            .prepare_cached(
                "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id, a.parentless,
                        a.delivery_transport, a.archived_at_ms,
                        i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind,
                        i.native_session_id, i.pending_rename_name, i.backend_args_json,
                        i.requested_model, i.requested_provider, i.requested_effort, i.rex_instance_id,
                        i.bound_foreground_pid, a.peer_id, a.remote_agent_name
                 FROM agents a
                 JOIN incarnations i ON i.agent_id = a.id
                 WHERE i.rex_session_id = ?1 AND i.rex_block_id = ?2 AND i.state = 'ready'",
            )?
            .query_row(params![rex_session_id, rex_block_id], map_agent_record)
            .optional()?;
        rec.ok_or_else(|| {
            StoreError::NotFound(format!(
                "no ready agent bound to Rex seat ({rex_session_id}, {rex_block_id}). Check `crest who --all` and `crest adopt --help`."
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
            .prepare_cached(
                "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id, a.parentless,
                        a.delivery_transport, a.archived_at_ms,
                        i.id, i.state, i.rex_session_id, i.rex_block_id, i.backend_kind,
                        i.native_session_id, i.pending_rename_name, i.backend_args_json,
                        i.requested_model, i.requested_provider, i.requested_effort, i.rex_instance_id,
                        i.bound_foreground_pid, a.peer_id, a.remote_agent_name
                 FROM agents a
                 JOIN incarnations i ON i.agent_id = a.id
                 WHERE i.native_session_id = ?1 AND i.state = 'ready'",
            )?
            .query_row(params![native_session_id], map_agent_record)
            .optional()?;
        rec.ok_or_else(|| {
            StoreError::NotFound(format!(
                "no ready agent recorded native session `{native_session_id}`; run `crest session-report` from the agent's block, or pass --sender-id"
            ))
        })
    }

    /// List live (`starting`, `ready`, or `retiring`) incarnations sharing canonical `cwd`,
    /// excluding `exclude_agent_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_live_agents_sharing_cwd(
        &self,
        cwd: &str,
        exclude_agent_id: AgentId,
    ) -> Result<Vec<SharedCwdAgent>, StoreError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT a.id, i.id, a.public_name, a.home_cwd, i.backend_kind, i.state
             FROM agents a
             JOIN incarnations i ON i.agent_id = a.id
             WHERE a.id != ?1
               AND i.state IN ('starting', 'ready', 'retiring')
             ORDER BY a.id ASC, i.id ASC",
        )?;
        let target = Path::new(cwd);
        let mut out = Vec::new();
        let rows = stmt.query_map(params![exclude_agent_id], |r| {
            Ok((
                r.get::<_, AgentId>(0)?,
                r.get::<_, IncarnationId>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, IncarnationState>(5)?,
            ))
        })?;
        for row in rows {
            let (agent_id, incarnation_id, public_name, home_cwd, backend_kind, incarnation_state) =
                row?;
            if crate::paths::same_dir(Path::new(&home_cwd), target) {
                out.push(SharedCwdAgent {
                    agent_id,
                    incarnation_id,
                    public_name,
                    backend_kind,
                    incarnation_state,
                });
            }
        }
        Ok(out)
    }

    /// Read attribution evidence for an exact `IncarnationId`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if the incarnation is absent.
    pub fn attribution_evidence(
        &self,
        incarnation_id: IncarnationId,
    ) -> Result<AttributionRecord, StoreError> {
        let rec = self.resolve_by_incarnation_id(incarnation_id)?;
        let state = rec.incarnation_state.ok_or_else(|| {
            StoreError::NotFound(format!("incarnation {incarnation_id} has no state"))
        })?;
        Ok(AttributionRecord {
            agent_id: rec.agent_id,
            incarnation_id,
            public_name: rec.public_name,
            backend_kind: rec.backend_kind.unwrap_or_else(|| "unknown".into()),
            incarnation_state: state,
            requested: RequestedAttribution {
                model: rec.requested_model,
                provider: rec.requested_provider,
                effort: rec.requested_effort,
            },
            requested_backend_args: rec.backend_args,
            native_session_id: rec.native_session_id,
        })
    }

    /// Inspect claimants and unresolved obligations for `public_name`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn name_info(
        &self,
        public_name: &str,
        include_archived: bool,
    ) -> Result<NameInfoRecord, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT a.id, a.created_at_ms, a.delivery_transport,
                    EXISTS(SELECT 1 FROM incarnations i WHERE i.agent_id = a.id AND i.state = 'ready'),
                    (SELECT COUNT(*) FROM obligations o
                     WHERE o.state IN ('open', 'in_progress')
                       AND (o.owing_agent_id = a.id OR o.waiting_agent_id = a.id)),
                    a.archived_at_ms IS NOT NULL, a.waiter_persistent
             FROM agents a
             WHERE a.public_name = ?1
               AND (?2 OR a.archived_at_ms IS NULL)
             ORDER BY a.created_at_ms ASC, a.id ASC",
        )?;
        let claimants: Vec<NameClaimant> = stmt
            .query_map(params![public_name, include_archived], |row| {
                let has_ready: i64 = row.get(3)?;
                let transport: DeliveryTransport = row.get(2)?;
                let archived = row.get::<_, i64>(5)? != 0;
                let addressable =
                    has_ready != 0 || (transport == DeliveryTransport::SocketInbox && !archived);
                Ok(NameClaimant {
                    agent_id: row.get(0)?,
                    created_at_ms: row.get(1)?,
                    delivery_transport: transport,
                    has_ready_incarnation: has_ready != 0,
                    persistent: (transport == DeliveryTransport::SocketInbox)
                        .then_some(row.get(6)?),
                    addressable,
                    unresolved_count: row.get(4)?,
                    archived,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut ob_stmt = self.conn.prepare(
            "SELECT o.ask_message_id, o.waiting_agent_id, w.public_name,
                    o.owing_agent_id, ow.public_name, o.state,
                    o.resolving_message_id, o.cancellation_reason,
                    o.remind_interval_ms, o.next_reminder_at_ms, o.snooze_until_ms,
                    o.reminders_disabled, o.reply_delivery,
                    o.created_at_ms, o.last_activity_at_ms, m.body
             FROM obligations o
             JOIN agents w ON w.id = o.waiting_agent_id
             JOIN agents ow ON ow.id = o.owing_agent_id
             JOIN messages m ON m.id = o.ask_message_id
             WHERE o.state IN ('open', 'in_progress')
               AND (w.public_name = ?1 OR ow.public_name = ?1)
             ORDER BY o.ask_message_id ASC",
        )?;
        let unresolved: Vec<ObligationRecord> = ob_stmt
            .query_map(params![public_name], map_obligation_record)?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(NameInfoRecord {
            public_name: public_name.to_string(),
            claimants,
            unresolved,
        })
    }

    /// Resolve which claimant of `public_name` should be continued (`who --resolve`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if no claimant exists or multiple addressable claimants conflict.
    pub fn resolve_name_continue(
        &self,
        public_name: &str,
    ) -> Result<NameResolveRecord, StoreError> {
        let info = self.name_info(public_name, true)?;
        if info.claimants.is_empty() {
            return Err(StoreError::NotFound(format!(
                "no logical agent ever claimed `{public_name}`"
            )));
        }
        let addressable: Vec<&NameClaimant> =
            info.claimants.iter().filter(|c| c.addressable).collect();
        let (selected, selection_reason) = match addressable.as_slice() {
            [one] => (*one, "unique_addressable"),
            [] => (
                info.claimants.last().ok_or_else(|| {
                    StoreError::NotFound(format!("no claimant for `{public_name}`"))
                })?,
                "newest_claimant",
            ),
            _ => {
                return Err(StoreError::Conflict {
                    code: "ambiguous_alias",
                    message: format!(
                        "alias `{public_name}` has multiple addressable claimants; inspect `crest name-info {public_name}` and target one by id"
                    ),
                });
            }
        };
        let incarnation_id = if selected.has_ready_incarnation {
            load_agent_by_id(&self.conn, selected.agent_id)?.incarnation_id
        } else {
            None
        };
        Ok(NameResolveRecord {
            public_name: info.public_name,
            agent_id: selected.agent_id,
            incarnation_id,
            delivery_transport: selected.delivery_transport,
            addressable: selected.addressable,
            persistent: selected.persistent.unwrap_or(false),
            selection_reason,
            claimants: info.claimants,
            unresolved: info.unresolved,
        })
    }

    /// Build a fleet report (optionally scoped to active agents and annotated with live OSC states).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn fleet_report(
        &self,
        active_only: bool,
        live_snapshot: Option<&RexSnapshot>,
        now_ms: i64,
    ) -> Result<FleetReport, StoreError> {
        let mut agents = self.load_report_agents(active_only)?;
        let index_by_id: HashMap<AgentId, usize> = agents
            .iter()
            .enumerate()
            .map(|(idx, a)| (a.agent_id, idx))
            .collect();
        for (agent_id, inc) in self.load_report_incarnations(active_only, live_snapshot)? {
            if let Some(&idx) = index_by_id.get(&agent_id) {
                agents[idx].incarnations.push(inc);
            }
        }
        let obligations = self.load_report_obligations(active_only)?;
        let deliveries = self.load_report_deliveries()?;
        let operator_notices = self.list_notices(50)?;
        let schedules = self.list_schedules(None, false)?;
        let comm_edges = self.load_report_comm_edges()?;
        Ok(FleetReport {
            generated_at_ms: now_ms,
            cached_live_at_ms: None,
            agents,
            obligations,
            deliveries,
            operator_notices,
            schedules,
            comm_edges,
        })
    }

    fn load_report_deliveries(&self) -> Result<Vec<ReportDelivery>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, message_id, target_agent_id, target_incarnation_id,
                    outcome, submission_evidence, hold_reason, error_message,
                    created_at_ms, updated_at_ms
             FROM deliveries
             WHERE outcome IN ('queued', 'submitted', 'unknown', 'failed')
                OR submission_evidence = 'stalled'
             ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ReportDelivery {
                delivery_id: row.get(0)?,
                message_id: row.get(1)?,
                target_agent_id: row.get(2)?,
                target_incarnation_id: row.get(3)?,
                outcome: row.get(4)?,
                submission_evidence: row.get(5)?,
                hold_reason: row.get(6)?,
                error_message: row.get(7)?,
                created_at_ms: row.get(8)?,
                updated_at_ms: row.get(9)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    fn load_report_comm_edges(&self) -> Result<Vec<ReportCommEdge>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT sender_agent_id, recipient_agent_id, count(*), max(created_at_ms),
                    group_concat(DISTINCT kind)
             FROM messages
             WHERE sender_agent_id IS NOT NULL
             GROUP BY sender_agent_id, recipient_agent_id
             ORDER BY count(*) DESC, max(created_at_ms) DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ReportCommEdge {
                sender_agent_id: row.get(0)?,
                recipient_agent_id: row.get(1)?,
                message_count: row.get(2)?,
                last_created_at_ms: row.get(3)?,
                kinds: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    fn load_report_agents(&self, active_only: bool) -> Result<Vec<ReportAgent>, StoreError> {
        let scope_sql = if active_only {
            "WHERE EXISTS (
                 SELECT 1 FROM incarnations i
                 WHERE i.agent_id = a.id AND i.state IN ('starting', 'ready', 'retiring')
             ) OR (
                 a.delivery_transport = 'socket_inbox'
                 AND a.archived_at_ms IS NULL
                 AND a.waiter_retired_at_ms IS NULL
             )"
        } else {
            "WHERE a.delivery_transport != 'peer_remote'"
        };
        let mut agent_stmt = self.conn.prepare(&format!(
            "SELECT a.id, a.public_name, a.home_cwd, a.parent_agent_id, a.parentless,
                    a.delivery_transport, a.archived_at_ms, a.created_at_ms
             FROM agents a
             {scope_sql}
             ORDER BY a.created_at_ms ASC, a.id ASC"
        ))?;
        let rows = agent_stmt.query_map([], |row| {
            Ok(ReportAgent {
                agent_id: row.get(0)?,
                public_name: row.get(1)?,
                home_cwd: row.get(2)?,
                parent_agent_id: row.get(3)?,
                parentless: row.get::<_, i64>(4)? != 0,
                delivery_transport: row.get(5)?,
                archived_at_ms: row.get(6)?,
                created_at_ms: row.get(7)?,
                incarnations: Vec::new(),
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    fn load_report_incarnations(
        &self,
        active_only: bool,
        live_snapshot: Option<&RexSnapshot>,
    ) -> Result<Vec<(AgentId, ReportIncarnation)>, StoreError> {
        let inc_scope = if active_only {
            "WHERE i.state IN ('starting', 'ready', 'retiring')"
        } else {
            ""
        };
        let mut inc_stmt = self.conn.prepare(&format!(
            "SELECT i.agent_id, i.id, i.state, i.backend_kind, i.rex_session_id, i.rex_block_id,
                    i.requested_model, i.requested_provider, i.requested_effort,
                    i.backend_args_json, i.native_session_id, i.started_at_ms, i.ended_at_ms,
                    o.id, o.kind, o.outcome, i.rex_instance_id, i.bound_foreground_pid
             FROM incarnations i
             LEFT JOIN operations o ON o.id = (
                 SELECT id FROM operations WHERE incarnation_id = i.id ORDER BY id DESC LIMIT 1
             )
             {inc_scope}
             ORDER BY i.id DESC"
        ))?;
        let rows = inc_stmt.query_map([], |row| {
            let args_json: String = row.get(9)?;
            let args: Vec<String> = serde_json::from_str(&args_json).unwrap_or_default();
            let op = match (
                row.get::<_, Option<OperationId>>(13)?,
                row.get::<_, Option<String>>(14)?,
                row.get::<_, Option<OperationOutcome>>(15)?,
            ) {
                (Some(id), Some(kind), Some(outcome)) => Some((id, kind, outcome)),
                _ => None,
            };
            let sess: String = row.get(4)?;
            let blk: String = row.get(5)?;
            let state: IncarnationState = row.get(2)?;
            let rex_instance_id: Option<String> = row.get(16)?;
            let bound_foreground_pid: Option<i64> = row.get(17)?;
            let live_block = live_snapshot
                .filter(|snap| rex_instance_id.as_deref() == Some(&snap.instance_id))
                .filter(|_| matches!(state, IncarnationState::Ready | IncarnationState::Starting))
                .and_then(|snap| snap.find_block(&sess, &blk))
                .filter(|obs| {
                    !obs.exited
                        && bound_foreground_pid.is_none_or(|pid| obs.bound_process_alive(pid))
                })
                .cloned();
            let live_osc_state = live_block
                .as_ref()
                .and_then(|obs| obs.osc_status.as_ref())
                .map(|osc| format!("{:?}", osc.state).to_lowercase());
            Ok((
                row.get::<_, AgentId>(0)?,
                ReportIncarnation {
                    incarnation_id: row.get(1)?,
                    state,
                    backend_kind: row.get(3)?,
                    rex_session_id: sess,
                    rex_block_id: blk,
                    requested: RequestedAttribution {
                        model: row.get(6)?,
                        provider: row.get(7)?,
                        effort: row.get(8)?,
                    },
                    requested_backend_args: args,
                    native_session_id: row.get(10)?,
                    started_at_ms: row.get(11)?,
                    ended_at_ms: row.get(12)?,
                    latest_operation: op,
                    rex_instance_id,
                    bound_foreground_pid,
                    live_osc_state,
                    live_block,
                    renew: None,
                },
            ))
        })?;
        let mut out = rows.collect::<Result<Vec<_>, _>>()?;
        for (_, inc) in &mut out {
            inc.renew = active_renew_summary_for_incarnation(&self.conn, inc.incarnation_id)?;
        }
        Ok(out)
    }

    fn load_report_obligations(
        &self,
        active_only: bool,
    ) -> Result<Vec<ReportObligation>, StoreError> {
        let ob_scope = if active_only {
            "WHERE state IN ('open', 'in_progress')"
        } else {
            ""
        };
        let mut ob_stmt = self.conn.prepare(&format!(
            "SELECT ask_message_id, waiting_agent_id, owing_agent_id, state,
                    resolving_message_id, created_at_ms, last_activity_at_ms
             FROM obligations
             {ob_scope}
             ORDER BY ask_message_id ASC"
        ))?;
        let rows = ob_stmt.query_map([], |row| {
            Ok(ReportObligation {
                ask_message_id: row.get(0)?,
                waiting_agent_id: row.get(1)?,
                owing_agent_id: row.get(2)?,
                state: row.get(3)?,
                resolving_message_id: row.get(4)?,
                created_at_ms: row.get(5)?,
                last_activity_at_ms: row.get(6)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Persist a new operator notice explicitly.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn create_operator_notice(
        &mut self,
        kind: &str,
        summary: &str,
        agent_id: Option<AgentId>,
        now_ms: i64,
    ) -> Result<OperatorNoticeRecord, StoreError> {
        self.conn.execute(
            "INSERT INTO operator_notices (kind, agent_id, summary, created_at_ms)
             VALUES (?1, ?2, ?3, ?4)",
            params![kind, agent_id, summary, now_ms],
        )?;
        let notice_id =
            NoticeId::new(self.conn.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        Ok(OperatorNoticeRecord {
            notice_id,
            kind: kind.to_string(),
            agent_id,
            incarnation_id: None,
            message_id: None,
            delivery_id: None,
            operation_id: None,
            summary: summary.to_string(),
            created_at_ms: now_ms,
        })
    }

    /// Persist a new message, queued delivery, and optional ask obligation in one transaction.
    ///
    /// Note: Ask reminder deadline (`next_reminder_at_ms`) stays `NULL` until the ask
    /// delivery commits `accepted`.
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
        let tx = self.conn.transaction()?;
        let queued =
            insert_message_and_delivery_in_tx(&tx, spec, spec.now_ms, None, None, render_envelope)?;
        tx.commit()?;
        Ok(queued)
    }

    /// Store the attribution of an injected or inbox reply before it can be delivered.
    pub(crate) fn create_reply_and_delivery<F>(
        &mut self,
        spec: NewMessageSpec<'_>,
        sender: &AgentRecord,
        source: &str,
        render_envelope: F,
    ) -> Result<QueuedMessage, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let tx = self.conn.transaction()?;
        let queued =
            insert_message_and_delivery_in_tx(&tx, spec, spec.now_ms, None, None, render_envelope)?;
        record_reply_sender(&tx, queued.message_id, sender, source)?;
        tx.commit()?;
        Ok(queued)
    }

    /// Persist a reply to a target-owed `renew` prepare ask without injecting into Rex.
    pub(crate) fn create_internal_renew_reply<F>(
        &mut self,
        spec: NewMessageSpec<'_>,
        sender: &AgentRecord,
        source: &str,
        render_envelope: F,
    ) -> Result<QueuedMessage, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let tx = self.conn.transaction()?;
        let queued =
            insert_message_and_delivery_in_tx(&tx, spec, spec.now_ms, None, None, render_envelope)?;
        record_reply_sender(&tx, queued.message_id, sender, source)?;
        tx.execute(
            "UPDATE deliveries
             SET outcome = 'accepted',
                 submission_evidence = 'unchecked',
                 hold_reason = NULL,
                 updated_at_ms = ?1
             WHERE id = ?2",
            params![spec.now_ms, queued.delivery_id],
        )?;
        advance_obligation_on_accepted_ids_tx(
            &tx,
            queued.message_id,
            spec.kind,
            spec.reply_to_message_id,
            spec.now_ms,
        )?;
        tx.commit()?;
        Ok(queued)
    }

    /// Persist a delayed one-shot `tell` whose delivery waits until `scheduled_at_ms`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or validation error.
    pub fn create_delayed_tell<F>(
        &mut self,
        spec: NewMessageSpec<'_>,
        scheduled_at_ms: i64,
        render_envelope: F,
    ) -> Result<QueuedMessage, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let tx = self.conn.transaction()?;
        let queued = insert_message_and_delivery_in_tx(
            &tx,
            spec,
            scheduled_at_ms,
            None,
            Some("scheduled"),
            render_envelope,
        )?;
        tx.commit()?;
        Ok(queued)
    }

    /// Create a repeating wall-clock `tell` schedule bound to a logical agent.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on validation, idempotency conflict, or SQLite error.
    pub fn create_tell_schedule(
        &mut self,
        spec: TellScheduleSpec<'_>,
    ) -> Result<ScheduleRecord, StoreError> {
        if spec.interval_ms <= 0 {
            return Err(StoreError::Conflict {
                code: "invalid_interval",
                message: "--every interval must be positive".into(),
            });
        }
        let tx = self.conn.transaction()?;
        if let Some(key) = spec.idempotency_key
            && let Some(existing_id) = tx
                .query_row(
                    "SELECT id FROM schedules WHERE idempotency_key = ?1 AND state = 'active'",
                    params![key],
                    |row| row.get::<_, ScheduleId>(0),
                )
                .optional()?
        {
            return load_schedule_record(&tx, existing_id);
        }
        tx.execute(
            "INSERT INTO schedules (
                 kind, agent_id, incarnation_id, requester_agent_id, body,
                 interval_ms, clock, next_fire_at_ms, cycle, state,
                 idempotency_key, created_at_ms
             ) VALUES ('tell', ?1, NULL, ?2, ?3, ?4, 'wall', ?5, 1, 'active', ?6, ?7)",
            params![
                spec.recipient.agent_id,
                spec.requester_agent_id,
                spec.body,
                spec.interval_ms,
                spec.next_fire_at_ms,
                spec.idempotency_key,
                spec.now_ms
            ],
        )?;
        let schedule_id =
            ScheduleId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        let record = load_schedule_record(&tx, schedule_id)?;
        tx.commit()?;
        Ok(record)
    }

    /// Evaluate all due active wall-clock `tell` schedules once, coalescing missed intervals.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn sweep_due_tell_schedules(&mut self, now_ms: i64) -> Result<usize, StoreError> {
        let tx = self.conn.transaction()?;
        let due = {
            let mut stmt = tx.prepare_cached(
                "SELECT id, agent_id, requester_agent_id, body, interval_ms,
                        next_fire_at_ms, cycle, unavailable_notified
                 FROM schedules
                 WHERE kind = 'tell'
                   AND state = 'active'
                   AND clock = 'wall'
                   AND next_fire_at_ms <= ?1
                 ORDER BY next_fire_at_ms ASC, id ASC",
            )?;
            let rows = stmt.query_map(params![now_ms], |row| {
                Ok(DueTellSchedule {
                    schedule_id: row.get(0)?,
                    agent_id: row.get(1)?,
                    requester_agent_id: row.get(2)?,
                    body: row.get(3)?,
                    interval_ms: row.get(4)?,
                    due_at_ms: row.get(5)?,
                    cycle: row.get(6)?,
                    unavailable_notified: row.get::<_, i64>(7)? != 0,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let processed = due.len();
        for sched in &due {
            sweep_one_tell_schedule_tx(&tx, sched, now_ms)?;
        }

        tx.commit()?;
        Ok(processed)
    }

    /// List repeating schedules (read-only) optionally filtered by target agent and state.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn list_schedules(
        &self,
        agent_id: Option<AgentId>,
        include_all: bool,
    ) -> Result<Vec<ScheduleRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id
             FROM schedules
             WHERE (?1 IS NULL OR agent_id = ?1)
               AND (?2 = 1 OR state = 'active')
             ORDER BY id ASC",
        )?;
        let ids: Vec<ScheduleId> = stmt
            .query_map(params![agent_id, i64::from(include_all)], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            out.push(load_schedule_record(&self.conn, id)?);
        }
        Ok(out)
    }

    /// Cancel an active repeating schedule (`requester`, `target`, or operator when `caller` is `None`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on validation, authorization, state, or SQLite error.
    pub fn cancel_schedule(
        &mut self,
        schedule_id: ScheduleId,
        caller: Option<AgentId>,
        reason: &str,
        now_ms: i64,
    ) -> Result<ScheduleRecord, StoreError> {
        if reason.trim().is_empty() {
            return Err(StoreError::Conflict {
                code: "invalid_reason",
                message: "schedule cancellation requires a non-empty --reason".into(),
            });
        }
        let current = load_schedule_record(&self.conn, schedule_id)?;
        if current.state != ScheduleState::Active {
            return Err(StoreError::Conflict {
                code: "schedule_terminal",
                message: format!(
                    "schedule {schedule_id} is already `{}`; nothing left to do",
                    current.state
                ),
            });
        }
        if let Some(caller_id) = caller
            && caller_id != current.agent_id
            && Some(caller_id) != current.requester_agent_id
        {
            return Err(StoreError::Conflict {
                code: "forbidden",
                message: "only the schedule requester, target agent, or operator may cancel it; ask one of them to run `crest schedule-cancel`"
                    .into(),
            });
        }
        self.conn.execute(
            "UPDATE schedules
             SET state = 'cancelled', resolved_at_ms = ?1, termination_reason = ?2
             WHERE id = ?3",
            params![now_ms, reason, schedule_id],
        )?;
        load_schedule_record(&self.conn, schedule_id)
    }

    /// Cancel a pending one-shot scheduled delivery before its first Rex write.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on validation, authorization, state, or SQLite error.
    pub fn cancel_scheduled_delivery(
        &mut self,
        delivery_id: DeliveryId,
        caller: Option<AgentId>,
        reason: &str,
        now_ms: i64,
    ) -> Result<Value, StoreError> {
        if reason.trim().is_empty() {
            return Err(StoreError::Conflict {
                code: "invalid_reason",
                message: "cancellation requires a non-empty --reason".into(),
            });
        }
        let row: Option<(
            MessageId,
            AgentId,
            Option<AgentId>,
            DeliveryOutcome,
            i64,
        )> = self
            .conn
            .query_row(
                "SELECT d.message_id, d.target_agent_id, m.sender_agent_id, d.outcome, d.scheduled_at_ms
                 FROM deliveries d
                 JOIN messages m ON m.id = d.message_id
                 WHERE d.id = ?1",
                params![delivery_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        let (message_id, target_agent_id, sender_agent_id, outcome, scheduled_at_ms) =
            row.ok_or_else(|| StoreError::NotFound(format!("delivery {delivery_id} not found")))?;
        if outcome != DeliveryOutcome::Queued {
            return Err(StoreError::Conflict {
                code: "delivery_not_cancellable",
                message: format!(
                    "delivery {delivery_id} is `{outcome}` and cannot be cancelled after submission; do not resend; inspect `crest notices` and the receipt"
                ),
            });
        }
        if let Some(caller_id) = caller
            && caller_id != target_agent_id
            && Some(caller_id) != sender_agent_id
        {
            return Err(StoreError::Conflict {
                code: "forbidden",
                message:
                    "only the sender, target agent, or operator may cancel a scheduled delivery; ask one of them to run `crest schedule-cancel`"
                        .into(),
            });
        }
        self.conn.execute(
            "UPDATE deliveries
             SET outcome = 'cancelled',
                 hold_reason = NULL,
                 cancellation_requester_agent_id = ?1,
                 cancellation_reason = ?2,
                 cancelled_at_ms = ?3,
                 updated_at_ms = ?3
             WHERE id = ?4 AND outcome = 'queued'",
            params![caller, reason, now_ms, delivery_id],
        )?;
        Ok(serde_json::json!({
            "delivery_id": delivery_id,
            "message_id": message_id,
            "scheduled_at_ms": scheduled_at_ms,
            "outcome": "cancelled",
            "cancellation_reason": reason,
            "cancelled_at_ms": now_ms,
        }))
    }

    /// Fetch queued deliveries whose scheduled due time (`scheduled_at_ms <= now_ms`) has arrived and target is `Ready`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_queued_deliveries(&self, now_ms: i64) -> Result<Vec<QueuedDelivery>, StoreError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT d.id, d.message_id, m.kind, m.reply_to_message_id, m.sender_agent_id,
                    d.target_agent_id, i.id, i.rex_session_id, i.rex_block_id, m.envelope_text,
                    i.bound_foreground_pid
             FROM deliveries d
             JOIN messages m ON m.id = d.message_id
             JOIN incarnations i ON i.id = d.target_incarnation_id
             WHERE d.outcome = 'queued'
               AND d.delivery_transport = 'rex_prompt'
               AND d.scheduled_at_ms <= ?1
               AND i.state = 'ready'
               AND NOT EXISTS (
                   SELECT 1 FROM clears c
                   WHERE c.incarnation_id = i.id
                     AND c.state IN ('declared', 'submitted', 'awaiting_rotation')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM renews r
                   WHERE r.incarnation_id = i.id
                     AND r.phase IN ('ready', 'clearing', 'injected')
               )
             ORDER BY d.scheduled_at_ms ASC, d.id ASC",
        )?;
        let rows = stmt.query_map(params![now_ms], map_queued_delivery)?;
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
            .prepare_cached(
                "SELECT d.id, d.message_id, m.kind, m.reply_to_message_id, m.sender_agent_id,
                        d.target_agent_id, i.id, i.rex_session_id, i.rex_block_id, m.envelope_text,
                        i.bound_foreground_pid
                 FROM deliveries d
                 JOIN messages m ON m.id = d.message_id
                 JOIN incarnations i ON i.id = d.target_incarnation_id
                 WHERE d.id = ?1 AND d.outcome = 'queued' AND i.state = 'ready'",
            )?
            .query_row(params![delivery_id], map_queued_delivery)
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
        self.conn
            .prepare_cached(
                "UPDATE deliveries SET hold_reason = ?1, updated_at_ms = ?2 WHERE id = ?3 AND outcome = 'queued'",
            )?
            .execute(params![hold_reason, now_ms, delivery_id])?;
        Ok(())
    }

    /// Claim one queued prompt and return the current session of its original
    /// incarnation. A transfer can occur while status is being checked.
    ///
    /// # Errors
    ///
    /// Returns `StoreError` if the delivery is no longer queued, the
    /// incarnation is no longer ready or SQLite cannot persist the claim.
    pub fn mark_delivery_submitted(
        &mut self,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<String, StoreError> {
        let tx = self.conn.transaction()?;
        let session = tx
            .prepare_cached(
                "UPDATE incarnations SET last_prompt_submitted_at_ms = ?1
             WHERE state = 'ready' AND id = (
                 SELECT target_incarnation_id FROM deliveries
                 WHERE id = ?2 AND outcome = 'queued'
             ) RETURNING rex_session_id",
            )?
            .query_row(params![now_ms, delivery_id], |r| r.get(0))
            .optional()?
            .ok_or_else(|| StoreError::Conflict {
                code: "delivery_changed",
                message: format!(
                    "delivery {delivery_id} is no longer queued for a ready incarnation"
                ),
            })?;
        tx.prepare_cached(
            "UPDATE deliveries
             SET outcome = 'submitted', hold_reason = NULL, updated_at_ms = ?1
             WHERE id = ?2",
        )?
        .execute(params![now_ms, delivery_id])?;
        tx.commit()?;
        Ok(session)
    }

    /// Commit the post-injection outcome for a delivery and advance correlated obligations.
    ///
    /// - Arms ask reminders when an `Ask` delivery commits `Accepted`.
    /// - On `Accepted` `ProgressReply`, transitions `open -> in_progress` and resets reminder interval without shortening later snooze/deadline.
    /// - On `Accepted` `FinalReply`, resolves the obligation.
    /// - On `Unknown` or `Stalled`, inserts an operator notice.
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
        tx.prepare_cached(
            "UPDATE deliveries
             SET outcome = ?1, submission_evidence = ?2, error_message = ?3, updated_at_ms = ?4
             WHERE id = ?5",
        )?
        .execute(params![
            outcome,
            evidence,
            error_message,
            now_ms,
            delivery.delivery_id
        ])?;

        if outcome == DeliveryOutcome::Accepted {
            advance_obligation_on_accepted_tx(&tx, delivery, now_ms)?;
        }
        record_delivery_notice_tx(&tx, delivery, outcome, evidence, error_message, now_ms)?;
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
            .prepare_cached(concat!(
                obligation_select!(),
                " WHERE o.ask_message_id = ?1"
            ))?
            .query_row(params![ask_message_id], map_obligation_record)
            .optional()?;
        rec.ok_or_else(|| StoreError::NotFound(format!("ask {ask_message_id} not found")))
    }

    /// Return the owning `renew_id` if `ask_message_id` is a renew prepare ask.
    pub(crate) fn obligation_renew_id(
        &self,
        ask_message_id: MessageId,
    ) -> Result<Option<RenewId>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT renew_id FROM obligations WHERE ask_message_id = ?1",
                params![ask_message_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten())
    }

    /// Return the original ask ID if `message_id` is a `progress_reply` authored by `sender_id`
    /// whose ask is still active (`open` or `in_progress`) and owed by `sender_id`.
    pub(crate) fn active_owed_ask_for_progress_reply(
        &self,
        message_id: MessageId,
        sender_id: AgentId,
    ) -> Result<Option<MessageId>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT o.ask_message_id
                 FROM messages m
                 JOIN obligations o ON o.ask_message_id = m.reply_to_message_id
                 WHERE m.id = ?1
                   AND m.kind = 'progress_reply'
                   AND m.sender_agent_id = ?2
                   AND o.owing_agent_id = ?2
                   AND o.state IN ('open', 'in_progress')",
                params![message_id, sender_id],
                |r| r.get(0),
            )
            .optional()?)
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
        let rows = if let Some(agent_id) = agent_filter {
            let mut stmt = self.conn.prepare_cached(concat!(
                obligation_select!(),
                " WHERE o.state IN ('open', 'in_progress')
                   AND (o.owing_agent_id = ?1 OR o.waiting_agent_id = ?1)
                 ORDER BY o.ask_message_id ASC"
            ))?;
            stmt.query_map(params![agent_id], map_obligation_record)?
                .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut stmt = self.conn.prepare_cached(concat!(
                obligation_select!(),
                " WHERE o.state IN ('open', 'in_progress')
                 ORDER BY o.ask_message_id ASC"
            ))?;
            stmt.query_map([], map_obligation_record)?
                .collect::<Result<Vec<_>, _>>()?
        };
        Ok(rows)
    }

    /// Fetch and mark surfaced any unseen cancelled/orphaned asks for `agent_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn take_unseen_cancellations(
        &mut self,
        agent_id: AgentId,
    ) -> Result<Vec<UnseenCancellation>, StoreError> {
        let tx = self.conn.transaction()?;
        let mut out = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT ask_message_id, waiting_agent_id, owing_agent_id,
                        cancellation_reason, last_activity_at_ms,
                        cancelled_waiting_surfaced, cancelled_owing_surfaced
                 FROM obligations
                 WHERE state IN ('cancelled', 'orphaned')
                   AND (
                       (waiting_agent_id = ?1 AND cancelled_waiting_surfaced = 0)
                       OR (owing_agent_id = ?1 AND cancelled_owing_surfaced = 0)
                   )
                 ORDER BY ask_message_id ASC",
            )?;
            let rows = stmt.query_map(params![agent_id], |row| {
                let ask_id: MessageId = row.get(0)?;
                let waiting_id: AgentId = row.get(1)?;
                let reason: Option<String> = row.get(3)?;
                let ts: i64 = row.get(4)?;
                let role = if waiting_id == agent_id {
                    "waiting"
                } else {
                    "owing"
                };
                Ok(UnseenCancellation {
                    ask_message_id: ask_id,
                    role,
                    reason: reason.unwrap_or_else(|| "cancelled".into()),
                    cancelled_at_ms: ts,
                })
            })?;
            for item in rows {
                out.push(item?);
            }
        }

        if !out.is_empty() {
            tx.execute(
                "UPDATE obligations SET cancelled_waiting_surfaced = 1
                 WHERE waiting_agent_id = ?1 AND state IN ('cancelled', 'orphaned') AND cancelled_waiting_surfaced = 0",
                params![agent_id],
            )?;
            tx.execute(
                "UPDATE obligations SET cancelled_owing_surfaced = 1
                 WHERE owing_agent_id = ?1 AND state IN ('cancelled', 'orphaned') AND cancelled_owing_surfaced = 0",
                params![agent_id],
            )?;
        }
        tx.commit()?;
        Ok(out)
    }

    /// Snooze reminders for an active obligation owed by `caller_id` until `until_ms`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if unauthorized, terminal, or not found.
    pub fn snooze_reminder_until(
        &mut self,
        ask_message_id: MessageId,
        caller_id: AgentId,
        until_ms: i64,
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
                message: format!(
                    "ask {ask_message_id} is already `{}`; nothing left to do (see `crest ask-info {ask_message_id}`)",
                    current.state
                ),
            });
        }
        let snooze_until = current
            .snooze_until_ms
            .map_or(until_ms, |v| v.max(until_ms));
        let next_due = current
            .next_reminder_at_ms
            .map_or(snooze_until, |v| v.max(snooze_until));
        self.conn.execute(
            "UPDATE obligations
             SET snooze_until_ms = ?1, next_reminder_at_ms = ?2, reminders_disabled = 0, last_activity_at_ms = ?3
             WHERE ask_message_id = ?4",
            params![snooze_until, next_due, now_ms, ask_message_id],
        )?;
        self.get_obligation(ask_message_id)
    }

    /// Increase reminder cadence for an active obligation owed by `caller_id`.
    ///
    /// Refuses decreasing `remind_interval_ms` and preserves any later deadline or snooze.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if unauthorized, terminal, decreasing, or not found.
    pub fn set_reminder_interval(
        &mut self,
        ask_message_id: MessageId,
        caller_id: AgentId,
        every_ms: i64,
        now_ms: i64,
    ) -> Result<ObligationRecord, StoreError> {
        if every_ms <= 0 {
            return Err(StoreError::Conflict {
                code: "invalid_duration",
                message: "reminder interval must be positive; pass a duration such as 30m".into(),
            });
        }
        let current = self.get_obligation(ask_message_id)?;
        if current.owing_agent_id != caller_id {
            return Err(StoreError::Conflict {
                code: "not_owing_agent",
                message: format!(
                    "only owing agent `{}` may change reminder interval for ask {ask_message_id}",
                    current.owing_name
                ),
            });
        }
        if !current.state.is_active() {
            return Err(StoreError::Conflict {
                code: "obligation_terminal",
                message: format!(
                    "ask {ask_message_id} is already `{}`; nothing left to do (see `crest ask-info {ask_message_id}`)",
                    current.state
                ),
            });
        }
        if let Some(prev) = current.remind_interval_ms
            && every_ms < prev
        {
            return Err(StoreError::Conflict {
                code: "interval_decrease_refused",
                message: format!(
                    "reminder interval {every_ms}ms is shorter than current {prev}ms; only increases are allowed"
                ),
            });
        }
        let min_next = now_ms.saturating_add(every_ms);
        let next_due = current
            .next_reminder_at_ms
            .map_or(min_next, |v| v.max(min_next))
            .max(current.snooze_until_ms.unwrap_or(0));
        self.conn.execute(
            "UPDATE obligations
             SET remind_interval_ms = ?1, next_reminder_at_ms = ?2, reminders_disabled = 0, last_activity_at_ms = ?3
             WHERE ask_message_id = ?4",
            params![every_ms, next_due, now_ms, ask_message_id],
        )?;
        self.get_obligation(ask_message_id)
    }

    /// Disable reminders for an active obligation.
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
                message: format!(
                    "ask {ask_message_id} is already `{}`; nothing left to do (see `crest ask-info {ask_message_id}`)",
                    current.state
                ),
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

    /// Cancel an active obligation and return `(updated_record, counterparty_id, wait_surfaced_flag)`.
    ///
    /// Note: if a party has no `Ready` incarnation at cancel time, its surfaced flag stays `0`
    /// so `pending` surfaces the cancellation after re-adoption.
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
                message: format!(
                    "ask {ask_message_id} is already `{}`; nothing left to do (see `crest ask-info {ask_message_id}`)",
                    current.state
                ),
            });
        }
        let renew_id: Option<RenewId> = self
            .conn
            .query_row(
                "SELECT renew_id FROM obligations WHERE ask_message_id = ?1",
                params![ask_message_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        if let Some(rid) = renew_id {
            return Err(StoreError::Conflict {
                code: "renew_prepare_ask",
                message: format!(
                    "ask {ask_message_id} is a renew prepare ask; cancel with `crest renew-cancel {rid} --reason TEXT`"
                ),
            });
        }
        let waiting_ready = self.resolve_by_id(current.waiting_agent_id, true).is_ok();
        let owing_ready = self.resolve_by_id(current.owing_agent_id, true).is_ok();
        let pull_notify_waiter =
            current.reply_delivery == ReplyDelivery::Pull && caller_id == current.owing_agent_id;
        let waiting_surfaced =
            i64::from(caller_id == current.waiting_agent_id || waiting_ready || pull_notify_waiter);
        let owing_surfaced = i64::from(caller_id == current.owing_agent_id || owing_ready);

        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE obligations
             SET state = 'cancelled',
                 cancelled_by_agent_id = ?1,
                 cancellation_reason = ?2,
                 reminders_disabled = 1,
                 next_reminder_at_ms = NULL,
                 cancelled_waiting_surfaced = ?3,
                 cancelled_owing_surfaced = ?4,
                 last_activity_at_ms = ?5
             WHERE ask_message_id = ?6",
            params![
                caller_id,
                reason,
                waiting_surfaced,
                owing_surfaced,
                now_ms,
                ask_message_id
            ],
        )?;
        if pull_notify_waiter {
            let ask_str = ask_message_id.to_string();
            let waiting_rec = load_agent_by_id_tx(&tx, current.waiting_agent_id)?;
            let env_text =
                envelope::render_waiting_cancellation(&waiting_rec.public_name, &ask_str, reason)
                    .map_err(|e| StoreError::Conflict {
                    code: "envelope_error",
                    message: e.to_string(),
                })?;
            insert_ask_pull_cancellation_tx(
                &tx,
                ask_message_id,
                current.waiting_agent_id,
                None,
                reason,
                &env_text,
                now_ms,
            )?;
        }
        tx.commit()?;
        let counterparty = if caller_id == current.waiting_agent_id {
            current.owing_agent_id
        } else {
            current.waiting_agent_id
        };
        Ok((self.get_obligation(ask_message_id)?, counterparty))
    }

    /// List active obligations due for a reminder right now (without in-flight finals).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_due_reminders(&self, now_ms: i64) -> Result<Vec<ObligationRecord>, StoreError> {
        let mut stmt = self.conn.prepare_cached(concat!(
            obligation_select!(),
            " JOIN incarnations i ON i.agent_id = o.owing_agent_id AND i.state = 'ready'
             WHERE o.state IN ('open', 'in_progress')
               AND o.reminders_disabled = 0
               AND o.next_reminder_at_ms IS NOT NULL
               AND o.next_reminder_at_ms <= ?1
               AND COALESCE(o.snooze_until_ms, 0) <= ?1
               AND NOT EXISTS (
                   SELECT 1 FROM clears c
                   WHERE c.incarnation_id = i.id
                     AND c.state IN ('declared', 'submitted', 'awaiting_rotation')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM renews r
                   WHERE r.incarnation_id = i.id
                     AND r.phase IN ('ready', 'clearing', 'injected')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM messages fm
                   JOIN deliveries fd ON fd.message_id = fm.id
                   WHERE fm.kind = 'final_reply'
                     AND fm.reply_to_message_id = o.ask_message_id
                     AND fd.outcome IN ('queued', 'submitted', 'accepted', 'unknown')
               )
             ORDER BY o.next_reminder_at_ms ASC"
        ))?;
        let rows = stmt.query_map(params![now_ms], map_obligation_record)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Advance `next_reminder_at_ms` for one ask when its reminder is dispatched.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn advance_reminder_deadline(
        &mut self,
        ask_message_id: MessageId,
        interval_ms: i64,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let next_due = now_ms.saturating_add(interval_ms.max(1));
        self.conn.execute(
            "UPDATE obligations SET next_reminder_at_ms = ?1 WHERE ask_message_id = ?2",
            params![next_due, ask_message_id],
        )?;
        Ok(())
    }

    /// Sweep active obligations for sustained party absence past `grace_ms` and settle `orphaned`.
    ///
    /// Returns `(obligation, optional_waiting_target, optional_owing_target)` for each newly orphaned ask.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn sweep_orphan_asks(
        &mut self,
        now_ms: i64,
        grace_ms: i64,
    ) -> Result<Vec<OrphanedAskNotification>, StoreError> {
        let tx = self.conn.transaction()?;
        let active: Vec<(MessageId, AgentId, AgentId, Option<i64>)> = {
            let mut stmt = tx.prepare(
                "SELECT o.ask_message_id, o.waiting_agent_id, o.owing_agent_id, o.absent_since_ms
                 FROM obligations o
                 WHERE o.state IN ('open', 'in_progress')
                   AND NOT EXISTS (
                       SELECT 1 FROM messages fm
                       JOIN deliveries fd ON fd.message_id = fm.id
                       WHERE fm.kind = 'final_reply'
                         AND fm.reply_to_message_id = o.ask_message_id
                         AND fd.outcome IN ('queued', 'submitted', 'accepted', 'unknown')
                   )",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let mut orphaned = Vec::new();
        for (ask_id, waiting_id, owing_id, absent_since) in active {
            let wait_present = agent_present_in_tx(&tx, waiting_id)?;
            let owe_present = agent_present_in_tx(&tx, owing_id)?;
            if wait_present && owe_present {
                if absent_since.is_some() {
                    tx.execute(
                        "UPDATE obligations SET absent_since_ms = NULL WHERE ask_message_id = ?1",
                        params![ask_id],
                    )?;
                }
                continue;
            }
            let since = if let Some(ts) = absent_since {
                ts
            } else {
                tx.execute(
                    "UPDATE obligations SET absent_since_ms = ?1 WHERE ask_message_id = ?2",
                    params![now_ms, ask_id],
                )?;
                now_ms
            };
            if now_ms.saturating_sub(since) < grace_ms {
                continue;
            }
            let missing = match (wait_present, owe_present) {
                (false, false) => "both parties are no longer running",
                (false, true) => "the asker is no longer running",
                (true, false) => "the responder is no longer running",
                (true, true) => unreachable!(),
            };
            let wait_rec = load_agent_by_id_tx(&tx, waiting_id)
                .ok()
                .filter(|r| r.addressable);
            let owe_rec = load_agent_by_id_tx(&tx, owing_id)
                .ok()
                .filter(|r| r.addressable);
            tx.execute(
                "UPDATE obligations
                 SET state = 'orphaned',
                     cancellation_reason = ?1,
                     reminders_disabled = 1,
                     next_reminder_at_ms = NULL,
                     cancelled_waiting_surfaced = ?2,
                     cancelled_owing_surfaced = ?3,
                     last_activity_at_ms = ?4
                 WHERE ask_message_id = ?5",
                params![
                    missing,
                    i64::from(wait_rec.is_some()),
                    i64::from(owe_rec.is_some()),
                    now_ms,
                    ask_id
                ],
            )?;
            let ob = tx
                .prepare_cached(concat!(
                    obligation_select!(),
                    " WHERE o.ask_message_id = ?1"
                ))?
                .query_row(params![ask_id], map_obligation_record)?;
            orphaned.push((ob, wait_rec, owe_rec));
        }
        tx.commit()?;
        Ok(orphaned)
    }

    /// Archive settled dead `rex_prompt` identities older than `grace_ms`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn archive_dead_identities(
        &mut self,
        now_ms: i64,
        grace_ms: i64,
    ) -> Result<usize, StoreError> {
        let count = self.conn.execute(
            "UPDATE agents SET archived_at_ms = ?1
             WHERE archived_at_ms IS NULL
               AND delivery_transport = 'rex_prompt'
               AND EXISTS (SELECT 1 FROM incarnations i WHERE i.agent_id = agents.id)
               AND NOT EXISTS (
                   SELECT 1 FROM incarnations i
                   WHERE i.agent_id = agents.id
                     AND i.state NOT IN ('failed', 'lost', 'retired', 'superseded')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM obligations ob
                   WHERE ob.state IN ('open', 'in_progress')
                     AND (ob.owing_agent_id = agents.id OR ob.waiting_agent_id = agents.id)
               )
               AND NOT EXISTS (
                   SELECT 1 FROM operations op
                   WHERE op.agent_id = agents.id AND op.outcome IN ('declared', 'submitted')
               )
               AND (SELECT MAX(COALESCE(i.ended_at_ms, i.started_at_ms))
                    FROM incarnations i WHERE i.agent_id = agents.id) <= ?1 - ?2",
            params![now_ms, grace_ms],
        )?;
        Ok(count)
    }

    /// Soft-retire a `Ready` incarnation without closing its Rex block.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the agent has no `Ready` incarnation or SQLite fails.
    pub fn retire_soft(
        &mut self,
        agent: &AgentRecord,
        now_ms: i64,
    ) -> Result<(OperationId, IncarnationId, usize), StoreError> {
        let inc_id = agent.incarnation_id.ok_or_else(|| {
            StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation; run `crest who --all`",
                agent.public_name
            ))
        })?;
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE incarnations SET state = 'retired', ended_at_ms = ?1, pending_rename_name = NULL WHERE id = ?2",
            params![now_ms, inc_id],
        )?;
        terminate_renews_for_incarnation_tx(&tx, inc_id, "agent retired", now_ms)?;
        tx.execute(
            "INSERT INTO operations (kind, agent_id, incarnation_id, outcome, created_at_ms, updated_at_ms)
             VALUES ('retire', ?1, ?2, 'succeeded', ?3, ?3)",
            params![agent.agent_id, inc_id, now_ms],
        )?;
        let op_id =
            OperationId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        let orphaned = tx.execute(
            "UPDATE obligations
             SET state = 'orphaned',
                 cancellation_reason = 'agent retired',
                 reminders_disabled = 1,
                 next_reminder_at_ms = NULL,
                 last_activity_at_ms = ?1
             WHERE owing_agent_id = ?2 AND state IN ('open', 'in_progress')",
            params![now_ms, agent.agent_id],
        )?;
        tx.commit()?;
        Ok((op_id, inc_id, orphaned))
    }

    /// Declare a `retire` operation for a live `Ready` incarnation before closing its Rex block.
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
                "agent `{}` has no ready incarnation; run `crest who --all`",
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

    /// Commit a completed `retire --close-block` operation, retiring the incarnation and orphaning owed asks.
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
            "UPDATE incarnations SET state = 'retired', ended_at_ms = ?1, pending_rename_name = NULL WHERE id = ?2",
            params![now_ms, incarnation_id],
        )?;
        terminate_renews_for_incarnation_tx(
            &tx,
            incarnation_id,
            "agent retired (close-block)",
            now_ms,
        )?;
        tx.execute(
            "UPDATE operations SET outcome = 'accepted', updated_at_ms = ?1 WHERE id = ?2",
            params![now_ms, operation_id],
        )?;
        let orphaned = tx.execute(
            "UPDATE obligations
             SET state = 'orphaned',
                 cancellation_reason = 'agent retired',
                 reminders_disabled = 1,
                 next_reminder_at_ms = NULL,
                 last_activity_at_ms = ?1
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
            terminate_renews_for_incarnation_tx(
                &tx,
                incarnation_id,
                "incarnation retire unknown",
                now_ms,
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

pub(crate) fn ensure_name_not_held_live_tx(
    tx: &Transaction<'_>,
    public_name: &str,
    exempt_incarnation_id: Option<IncarnationId>,
    exempt_agent_id: Option<AgentId>,
) -> Result<(), StoreError> {
    let live_holder: Option<(AgentId, IncarnationId)> = tx
        .query_row(
            "SELECT a.id, i.id
             FROM agents a
             JOIN incarnations i ON i.agent_id = a.id
             WHERE a.public_name = ?1
               AND i.state IN ('starting', 'ready', 'retiring')
               AND (?2 IS NULL OR i.id != ?2)
               AND (?3 IS NULL OR a.id != ?3)
             LIMIT 1",
            params![public_name, exempt_incarnation_id, exempt_agent_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((holder_agent, holder_inc)) = live_holder {
        return Err(StoreError::Conflict {
            code: "alias_in_use",
            message: format!(
                "agent `{public_name}` (id={holder_agent}) already has live incarnation {holder_inc}; choose another --name, or retire or hand off that agent first"
            ),
        });
    }
    let waiter_holder: Option<AgentId> = tx
        .query_row(
            "SELECT id FROM agents
             WHERE public_name = ?1
               AND delivery_transport = 'socket_inbox'
               AND archived_at_ms IS NULL
               AND (?2 IS NULL OR id != ?2)
             LIMIT 1",
            params![public_name, exempt_agent_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(waiter_id) = waiter_holder {
        return Err(StoreError::Conflict {
            code: "alias_in_use",
            message: format!("socket waiter {waiter_id} already holds `{public_name}`"),
        });
    }
    Ok(())
}

pub(crate) fn advance_obligation_on_accepted_tx(
    tx: &Transaction<'_>,
    delivery: &QueuedDelivery,
    now_ms: i64,
) -> Result<(), StoreError> {
    advance_obligation_on_accepted_ids_tx(
        tx,
        delivery.message_id,
        delivery.kind,
        delivery.reply_to_message_id,
        now_ms,
    )
}

pub(crate) fn advance_obligation_on_accepted_ids_tx(
    tx: &Transaction<'_>,
    message_id: MessageId,
    kind: MessageKind,
    reply_to_message_id: Option<MessageId>,
    now_ms: i64,
) -> Result<(), StoreError> {
    match kind {
        MessageKind::Ask => {
            tx.execute(
                "UPDATE obligations
                 SET next_reminder_at_ms = CASE
                     WHEN reminders_disabled = 0 AND remind_interval_ms IS NOT NULL
                     THEN MAX(COALESCE(next_reminder_at_ms, 0), ?1 + remind_interval_ms)
                     ELSE next_reminder_at_ms
                 END,
                 last_activity_at_ms = ?1
                 WHERE ask_message_id = ?2 AND state IN ('open', 'in_progress')",
                params![now_ms, message_id],
            )?;
        }
        MessageKind::ProgressReply => {
            if let Some(ask_id) = reply_to_message_id {
                tx.execute(
                    "UPDATE obligations
                     SET state = CASE WHEN state = 'open' THEN 'in_progress' ELSE state END,
                         next_reminder_at_ms = CASE
                             WHEN reminders_disabled = 0 AND remind_interval_ms IS NOT NULL
                             THEN MAX(COALESCE(next_reminder_at_ms, 0), COALESCE(snooze_until_ms, 0), ?1 + remind_interval_ms)
                             ELSE next_reminder_at_ms
                         END,
                         last_activity_at_ms = ?1
                     WHERE ask_message_id = ?2 AND state IN ('open', 'in_progress')",
                    params![now_ms, ask_id],
                )?;
            }
        }
        MessageKind::FinalReply => {
            if let Some(ask_id) = reply_to_message_id {
                let updated = tx.execute(
                    "UPDATE obligations
                     SET state = 'resolved',
                         resolving_message_id = ?1,
                         reminders_disabled = 1,
                         next_reminder_at_ms = NULL,
                         last_activity_at_ms = ?2
                     WHERE ask_message_id = ?3 AND state IN ('open', 'in_progress')",
                    params![message_id, now_ms, ask_id],
                )?;
                if updated > 0 {
                    let renew_id: Option<RenewId> = tx
                        .query_row(
                            "SELECT renew_id FROM obligations WHERE ask_message_id = ?1",
                            params![ask_id],
                            |r| r.get(0),
                        )
                        .optional()?
                        .flatten();
                    if let Some(rid) = renew_id {
                        tx.execute(
                            "UPDATE renews SET phase = 'ready' WHERE id = ?1 AND phase = 'preparing'",
                            params![rid],
                        )?;
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn record_delivery_notice_tx(
    tx: &Transaction<'_>,
    delivery: &QueuedDelivery,
    outcome: DeliveryOutcome,
    evidence: SubmissionEvidence,
    error_message: Option<&str>,
    now_ms: i64,
) -> Result<(), StoreError> {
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
        if delivery.kind == MessageKind::Reminder
            && let Some(ask_id) = delivery.reply_to_message_id
        {
            tx.execute(
                "UPDATE obligations SET reminders_disabled = 1, next_reminder_at_ms = NULL WHERE ask_message_id = ?1",
                params![ask_id],
            )?;
        }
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
    Ok(())
}

fn resolve_or_create_agent_tx(
    tx: &Transaction<'_>,
    spec: &LaunchSpec<'_>,
) -> Result<AgentId, StoreError> {
    if let Some(target_id) = spec.logical_id {
        return continue_explicit_logical_id_tx(tx, target_id, spec);
    }
    ensure_name_not_held_live_tx(tx, spec.public_name, spec.supersedes_incarnation_id, None)?;

    let existing: Option<(AgentId, String, DeliveryTransport)> = tx
        .query_row(
            "SELECT id, home_cwd, delivery_transport FROM agents
             WHERE public_name = ?1
             ORDER BY created_at_ms DESC, id DESC LIMIT 1",
            params![spec.public_name],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;

    if let Some((existing_id, recorded_cwd, transport)) = existing {
        if transport == DeliveryTransport::SocketInbox {
            return Err(StoreError::Conflict {
                code: "transport_mismatch",
                message: format!(
                    "agent `{}` (id={existing_id}) uses `socket_inbox` and cannot bind a Rex block; choose another --name",
                    spec.public_name
                ),
            });
        }
        if !crate::paths::same_dir(Path::new(&recorded_cwd), Path::new(spec.home_cwd)) {
            return Err(StoreError::Conflict {
                code: "home_cwd_mismatch",
                message: format!(
                    "agent `{}` (id={existing_id}) belongs to `{recorded_cwd}`, refusing continuation in `{}`; pass --logical-id {existing_id} or handoff/adopt to move explicitly",
                    spec.public_name, spec.home_cwd
                ),
            });
        }
        tx.execute(
            "UPDATE agents SET archived_at_ms = NULL WHERE id = ?1",
            params![existing_id],
        )?;
        return Ok(existing_id);
    }

    tx.execute(
        "INSERT INTO agents (public_name, home_cwd, parent_agent_id, parentless, delivery_transport, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, 'rex_prompt', ?5)",
        params![
            spec.public_name,
            spec.home_cwd,
            spec.parent_agent_id,
            i64::from(spec.parentless),
            spec.now_ms
        ],
    )?;
    AgentId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
        code: "internal_id",
        message: err.to_string(),
    })
}

fn continue_explicit_logical_id_tx(
    tx: &Transaction<'_>,
    target_id: AgentId,
    spec: &LaunchSpec<'_>,
) -> Result<AgentId, StoreError> {
    let existing: Option<(String, DeliveryTransport)> = tx
        .query_row(
            "SELECT public_name, delivery_transport FROM agents WHERE id = ?1",
            params![target_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((recorded_name, transport)) = existing else {
        return Err(StoreError::NotFound(format!(
            "logical agent {target_id} not found"
        )));
    };
    if transport == DeliveryTransport::SocketInbox {
        return Err(StoreError::Conflict {
            code: "transport_mismatch",
            message: format!(
                "logical agent {target_id} uses `socket_inbox` and cannot bind a Rex block; choose another logical id"
            ),
        });
    }
    let live_inc: Option<IncarnationId> = tx
        .query_row(
            "SELECT id FROM incarnations
             WHERE agent_id = ?1 AND state IN ('starting', 'ready', 'retiring')
               AND (?2 IS NULL OR id != ?2)
             LIMIT 1",
            params![target_id, spec.supersedes_incarnation_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(inc_id) = live_inc {
        return Err(StoreError::Conflict {
            code: "alias_in_use",
            message: format!(
                "logical agent `{recorded_name}` (id={target_id}) already has live incarnation {inc_id}; retire or hand off that agent first"
            ),
        });
    }
    ensure_name_not_held_live_tx(
        tx,
        spec.public_name,
        spec.supersedes_incarnation_id,
        Some(target_id),
    )?;
    tx.execute(
        "UPDATE agents SET public_name = ?1, home_cwd = ?2, archived_at_ms = NULL WHERE id = ?3",
        params![spec.public_name, spec.home_cwd, target_id],
    )?;
    Ok(target_id)
}

struct DueTellSchedule {
    schedule_id: ScheduleId,
    agent_id: AgentId,
    requester_agent_id: Option<AgentId>,
    body: String,
    interval_ms: i64,
    due_at_ms: i64,
    cycle: i64,
    unavailable_notified: bool,
}

/// Settle `unknown` launch incarnations once a fresh snapshot shows nothing that launch could have produced.
///
/// An `unknown` incarnation with no pending or accepted operation becomes `lost` (with an
/// operator notice) when no live Rex block carries its agent's public name and, if the launch
/// recorded a real seat, that seat is not live either. A live block with that name or on that
/// seat is left alone because it may be what the launch produced. The launch operation's own
/// `unknown` outcome is never rewritten.
fn settle_unknown_launches_tx(
    tx: &Transaction<'_>,
    snapshot: &RexSnapshot,
    now_ms: i64,
) -> Result<(), StoreError> {
    let candidates: Vec<(IncarnationId, AgentId, String, String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT i.id, i.agent_id, a.public_name, i.rex_session_id, i.rex_block_id
             FROM incarnations i
             JOIN agents a ON a.id = i.agent_id
             WHERE i.state = 'unknown'
               AND NOT EXISTS (
                   SELECT 1 FROM operations op
                   WHERE (op.id = i.start_operation_id OR op.incarnation_id = i.id)
                     AND op.outcome IN ('declared', 'submitted', 'accepted')
               )",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for (inc_id, agent_id, public_name, sess, blk) in candidates {
        let name_live = snapshot
            .blocks
            .iter()
            .any(|b| !b.exited && b.label == public_name);
        let seat_recorded = !blk.starts_with("pending:");
        let seat_live = seat_recorded
            && snapshot
                .blocks
                .iter()
                .any(|b| b.block_id == blk && !b.exited);
        if name_live || seat_live {
            continue;
        }
        let changed = tx.execute(
            "UPDATE incarnations
             SET state = 'lost', ended_at_ms = COALESCE(ended_at_ms, ?1), pending_rename_name = NULL
             WHERE id = ?2 AND state = 'unknown'",
            params![now_ms, inc_id],
        )?;
        if changed == 0 {
            continue;
        }
        let seat = if seat_recorded {
            format!(" or on seat ({sess}, {blk})")
        } else {
            String::new()
        };
        let summary = format!(
            "agent `{public_name}` (incarnation {inc_id}) had an `unknown` launch and no live Rex block carries its name{seat}; marked `lost`"
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('incarnation_lost', ?1, ?2, ?3, ?4)",
            params![agent_id, inc_id, summary, now_ms],
        )?;
    }
    Ok(())
}

/// Settle `unknown` incarnations that were already bound (accepted launch) once their exact seat is gone.
///
/// A `ready` incarnation becomes `unknown` when an effect on its block (for example
/// `retire --close-block`) loses its Rex transport mid-call. Its seat is exact, so it
/// follows the `Ready` rule: absent or exited in a fresh snapshot means `lost`; a live
/// seat is left alone. In-flight operations keep it untouched, and no operation outcome
/// is rewritten.
fn settle_unknown_bound_tx(
    tx: &Transaction<'_>,
    snapshot: &RexSnapshot,
    now_ms: i64,
) -> Result<(), StoreError> {
    let candidates: Vec<(IncarnationId, AgentId, String, String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT i.id, i.agent_id, a.public_name, i.rex_session_id, i.rex_block_id
             FROM incarnations i
             JOIN agents a ON a.id = i.agent_id
             JOIN operations so ON so.id = i.start_operation_id
             WHERE i.state = 'unknown'
               AND so.outcome IN ('accepted', 'succeeded')
               AND i.rex_block_id NOT LIKE 'pending:%'
               AND NOT EXISTS (
                   SELECT 1 FROM operations op
                   WHERE op.incarnation_id = i.id AND op.outcome IN ('declared', 'submitted')
               )",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for (inc_id, agent_id, public_name, sess, blk) in candidates {
        let instance: Option<String> = tx.query_row(
            "SELECT rex_instance_id FROM incarnations WHERE id=?1",
            [inc_id],
            |r| r.get(0),
        )?;
        if instance.as_deref() == Some(&snapshot.instance_id)
            && snapshot
                .blocks
                .iter()
                .any(|b| b.block_id == blk && !b.exited)
        {
            continue;
        }
        let changed = tx.execute(
            "UPDATE incarnations
             SET state = 'lost', ended_at_ms = COALESCE(ended_at_ms, ?1), pending_rename_name = NULL
             WHERE id = ?2 AND state = 'unknown'",
            params![now_ms, inc_id],
        )?;
        if changed == 0 {
            continue;
        }
        let summary = format!(
            "agent `{public_name}` (incarnation {inc_id}) was `unknown` after an interrupted effect and its seat ({sess}, {blk}) is gone; marked `lost`"
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, summary, created_at_ms)
             VALUES ('incarnation_lost', ?1, ?2, ?3, ?4)",
            params![agent_id, inc_id, summary, now_ms],
        )?;
    }
    Ok(())
}

fn recover_missed_scheduled_deliveries_tx(
    tx: &Transaction<'_>,
    now_ms: i64,
    report: &mut RecoveryReport,
) -> Result<(), StoreError> {
    let missed: Vec<(DeliveryId, MessageId, AgentId, Option<IncarnationId>, i64)> = {
        let mut stmt = tx.prepare(
            "SELECT id, message_id, target_agent_id, target_incarnation_id, scheduled_at_ms
             FROM deliveries
             WHERE outcome = 'queued'
               AND hold_reason = 'scheduled'
               AND scheduled_at_ms < ?1",
        )?;
        let rows = stmt.query_map(params![now_ms], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for (del_id, msg_id, agent_id, inc_id, scheduled_at_ms) in missed {
        tx.execute(
            "UPDATE deliveries
             SET outcome = 'unknown', submission_evidence = 'unobserved', updated_at_ms = ?1
             WHERE id = ?2",
            params![now_ms, del_id],
        )?;
        report.deliveries_marked_unknown += 1;

        let summary = format!(
            "scheduled delivery {del_id} for message {msg_id} missed its due window ({scheduled_at_ms} < {now_ms}) while crestd was stopped; marked `unknown`"
        );
        tx.execute(
            "INSERT INTO operator_notices (kind, agent_id, incarnation_id, message_id, delivery_id, summary, created_at_ms)
             VALUES ('missed_scheduled_delivery', ?1, ?2, ?3, ?4, ?5, ?6)",
            params![agent_id, inc_id, msg_id, del_id, summary, now_ms],
        )?;
        report.notices_created += 1;
    }
    Ok(())
}

fn sweep_one_tell_schedule_tx(
    tx: &Transaction<'_>,
    sched: &DueTellSchedule,
    now_ms: i64,
) -> Result<(), StoreError> {
    let next_due = now_ms.saturating_add(sched.interval_ms);
    let next_cycle = sched.cycle.saturating_add(1);

    let has_in_flight: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM deliveries
             WHERE schedule_id = ?1 AND outcome IN ('queued', 'submitted')
         )",
        params![sched.schedule_id],
        |row| row.get(0),
    )?;
    if has_in_flight {
        tx.execute(
            "INSERT INTO schedule_firings (schedule_id, cycle, due_at_ms, fired_at_ms, outcome, detail)
             VALUES (?1, ?2, ?3, ?4, 'skipped', 'skipped_in_flight')",
            params![sched.schedule_id, sched.cycle, sched.due_at_ms, now_ms],
        )?;
        tx.execute(
            "UPDATE schedules SET cycle = ?1, next_fire_at_ms = ?2 WHERE id = ?3",
            params![next_cycle, next_due, sched.schedule_id],
        )?;
        return Ok(());
    }

    let target = load_agent_by_id(tx, sched.agent_id)?;
    if !target.addressable {
        tx.execute(
            "INSERT INTO schedule_firings (schedule_id, cycle, due_at_ms, fired_at_ms, outcome, detail)
             VALUES (?1, ?2, ?3, ?4, 'target_unavailable', 'target_unavailable')",
            params![sched.schedule_id, sched.cycle, sched.due_at_ms, now_ms],
        )?;
        tx.execute(
            "UPDATE schedules
             SET cycle = ?1, next_fire_at_ms = ?2, unavailable_notified = 1
             WHERE id = ?3",
            params![next_cycle, next_due, sched.schedule_id],
        )?;
        if !sched.unavailable_notified {
            let summary = format!(
                "schedule {} target `{}` (agent {}) is unavailable; cycles will continue checking without repeating this notice",
                sched.schedule_id, target.public_name, sched.agent_id
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, summary, created_at_ms)
                 VALUES ('schedule_target_unavailable', ?1, ?2, ?3)",
                params![sched.agent_id, summary, now_ms],
            )?;
        }
        return Ok(());
    }

    let sender_name = match sched.requester_agent_id {
        Some(req_id) => {
            load_agent_by_id(tx, req_id).map_or_else(|_| "operator".to_string(), |a| a.public_name)
        }
        None => "operator".to_string(),
    };
    let queued = insert_message_and_delivery_in_tx(
        tx,
        NewMessageSpec {
            kind: MessageKind::Tell,
            sender_agent_id: sched.requester_agent_id,
            recipient: &target,
            reply_to_message_id: None,
            body: &sched.body,
            remind_interval_ms: None,
            reply_delivery: ReplyDelivery::Inject,
            now_ms,
        },
        now_ms,
        Some(sched.schedule_id),
        None,
        |msg_id| {
            envelope::render_tell(&sender_name, &msg_id.to_string(), &sched.body)
                .map_err(|e| e.to_string())
        },
    )?;

    tx.execute(
        "INSERT INTO schedule_firings (schedule_id, cycle, due_at_ms, fired_at_ms, outcome, message_id)
         VALUES (?1, ?2, ?3, ?4, 'materialized', ?5)",
        params![
            sched.schedule_id,
            sched.cycle,
            sched.due_at_ms,
            now_ms,
            queued.message_id
        ],
    )?;
    tx.execute(
        "UPDATE schedules
         SET cycle = ?1, next_fire_at_ms = ?2, unavailable_notified = 0
         WHERE id = ?3",
        params![next_cycle, next_due, sched.schedule_id],
    )?;
    Ok(())
}

pub(crate) fn insert_message_and_delivery_in_tx<F>(
    tx: &Transaction<'_>,
    spec: NewMessageSpec<'_>,
    scheduled_at_ms: i64,
    schedule_id: Option<ScheduleId>,
    hold_reason: Option<&str>,
    render_envelope: F,
) -> Result<QueuedMessage, StoreError>
where
    F: FnOnce(MessageId) -> Result<String, String>,
{
    check_message_admission(tx, &spec)?;
    let (delivery_transport, target_incarnation_id) = match spec.recipient.delivery_transport {
        DeliveryTransport::SocketInbox => (DeliveryRowTransport::SocketInbox, None),
        DeliveryTransport::RexPrompt => {
            let inc_id = spec.recipient.incarnation_id.ok_or_else(|| {
                StoreError::NotFound(format!(
                    "recipient `{}` has no ready incarnation; run `crest who --all`; queued messages deliver once it is adopted or restarted",
                    spec.recipient.public_name
                ))
            })?;
            (DeliveryRowTransport::RexPrompt, Some(inc_id))
        }
        DeliveryTransport::PeerRemote => (DeliveryRowTransport::PeerFederation, None),
    };

    tx.execute(
        "INSERT INTO messages (kind, sender_agent_id, recipient_agent_id, reply_to_message_id, body, envelope_text, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, '', ?6)",
        params![
            spec.kind,
            spec.sender_agent_id,
            spec.recipient.agent_id,
            spec.reply_to_message_id,
            spec.body,
            spec.now_ms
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

    if spec.kind == MessageKind::Ask {
        let waiting_id = spec.sender_agent_id.ok_or_else(|| StoreError::Conflict {
            code: "sender_required",
            message: "ask requires an identified sender agent; run from an adopted Rex block, or use `crest tell --from-operator`".into(),
        })?;
        let reminders_disabled = i64::from(spec.remind_interval_ms.is_none());
        tx.execute(
            "INSERT INTO obligations (
                 ask_message_id, waiting_agent_id, owing_agent_id, state,
                 remind_interval_ms, next_reminder_at_ms, reminders_disabled,
                 reply_delivery, created_at_ms, last_activity_at_ms
             ) VALUES (?1, ?2, ?3, 'open', ?4, NULL, ?5, ?6, ?7, ?7)",
            params![
                message_id,
                waiting_id,
                spec.recipient.agent_id,
                spec.remind_interval_ms,
                reminders_disabled,
                spec.reply_delivery,
                spec.now_ms
            ],
        )?;
    }

    tx.execute(
        "INSERT INTO deliveries (
             message_id, target_agent_id, target_incarnation_id, delivery_transport,
             schedule_id, scheduled_at_ms, outcome, submission_evidence, hold_reason,
             created_at_ms, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'queued', 'unchecked', ?7, ?8, ?8)",
        params![
            message_id,
            spec.recipient.agent_id,
            target_incarnation_id,
            delivery_transport,
            schedule_id,
            scheduled_at_ms,
            hold_reason,
            spec.now_ms
        ],
    )?;
    let delivery_id =
        DeliveryId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
            code: "internal_id",
            message: err.to_string(),
        })?;

    Ok(QueuedMessage {
        message_id,
        delivery_id,
        target_incarnation_id,
        delivery_transport,
    })
}

fn load_schedule_record(conn: &Connection, id: ScheduleId) -> Result<ScheduleRecord, StoreError> {
    let rec = conn
        .query_row(
            "SELECT s.id, s.kind, s.agent_id, a.public_name, s.incarnation_id,
                    s.requester_agent_id, s.body, s.idempotency_key, s.interval_ms,
                    s.clock, s.next_fire_at_ms, s.active_remaining_ms, s.cycle, s.state,
                    s.created_at_ms, s.resolved_at_ms, s.termination_reason
             FROM schedules s
             JOIN agents a ON a.id = s.agent_id
             WHERE s.id = ?1",
            params![id],
            |row| {
                let kind: ScheduleKind = row.get(1)?;
                let raw_body: Option<String> = row.get(6)?;
                let raw_idem: Option<String> = row.get(7)?;
                let (body, idempotency_key) = if kind == ScheduleKind::Tell {
                    (raw_body, raw_idem)
                } else {
                    (None, None)
                };
                Ok(ScheduleRecord {
                    schedule_id: row.get(0)?,
                    kind,
                    agent_id: row.get(2)?,
                    public_name: row.get(3)?,
                    incarnation_id: row.get(4)?,
                    requester_agent_id: row.get(5)?,
                    body,
                    idempotency_key,
                    interval_ms: row.get(8)?,
                    clock: row.get(9)?,
                    next_fire_at_ms: row.get(10)?,
                    active_remaining_ms: row.get(11)?,
                    cycle: row.get(12)?,
                    state: row.get(13)?,
                    created_at_ms: row.get(14)?,
                    resolved_at_ms: row.get(15)?,
                    termination_reason: row.get(16)?,
                    latest_firing: None,
                })
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("schedule {id} not found")))?;

    let latest_firing = conn
        .query_row(
            "SELECT schedule_id, cycle, due_at_ms, fired_at_ms, outcome, message_id, renew_id, detail
             FROM schedule_firings
             WHERE schedule_id = ?1
             ORDER BY cycle DESC
             LIMIT 1",
            params![id],
            |row| {
                Ok(ScheduleFiringRecord {
                    schedule_id: row.get(0)?,
                    cycle: row.get(1)?,
                    due_at_ms: row.get(2)?,
                    fired_at_ms: row.get(3)?,
                    outcome: row.get(4)?,
                    message_id: row.get(5)?,
                    renew_id: row.get(6)?,
                    detail: row.get(7)?,
                })
            },
        )
        .optional()?;

    Ok(ScheduleRecord {
        latest_firing,
        ..rec
    })
}

pub(crate) fn record_reply_sender(
    tx: &Transaction<'_>,
    message: MessageId,
    sender: &AgentRecord,
    source: &str,
) -> Result<(), StoreError> {
    tx.execute(
        "UPDATE messages SET sender_incarnation_id=?1, sender_public_name=?2, sender_source=?3
          WHERE id=?4 AND sender_agent_id=?5",
        params![
            sender.incarnation_id,
            sender.public_name,
            source,
            message,
            sender.agent_id
        ],
    )?;
    Ok(())
}

fn check_message_admission(
    tx: &Transaction<'_>,
    spec: &NewMessageSpec<'_>,
) -> Result<(), StoreError> {
    // The daemon serializes retirement admission, but the Rex close runs asynchronously.
    // Once submitted, no new ask can use either side of the retiring binding.
    if spec.kind == MessageKind::Ask
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM operations
            WHERE kind = 'retire' AND outcome = 'submitted' AND agent_id IN (?1, ?2))",
            params![spec.sender_agent_id, spec.recipient.agent_id],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Err(StoreError::Conflict {
            code: "retirement_pending",
            message: "an ask participant is retiring. Resolve the binding again".into(),
        });
    }
    if matches!(
        spec.kind,
        MessageKind::FinalReply | MessageKind::ProgressReply
    ) && let Some(ask) = spec.reply_to_message_id
    {
        check_pending_final(tx, ask)?;
    }
    Ok(())
}

/// A submitted final can remain unacknowledged or have an unknown outcome.
/// Check in the same transaction that will append the next message.
pub(crate) fn check_pending_final(tx: &Transaction<'_>, ask: MessageId) -> Result<(), StoreError> {
    let pending = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages m JOIN deliveries d ON d.message_id = m.id
         WHERE m.reply_to_message_id = ?1 AND m.kind = 'final_reply'
           AND d.outcome NOT IN ('cancelled', 'failed'))",
        [ask],
        |row| row.get::<_, bool>(0),
    )?;
    if pending {
        return Err(StoreError::Conflict {
            code: "final_pending",
            message: format!("ask {ask} already has a final. Reconcile its delivery first"),
        });
    }
    Ok(())
}

fn agent_present_in_tx(tx: &Transaction<'_>, agent_id: AgentId) -> Result<bool, StoreError> {
    let live: i64 = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM incarnations WHERE agent_id = ?1 AND state IN ('starting', 'ready', 'retiring')
         ) OR EXISTS(
             SELECT 1 FROM operations WHERE agent_id = ?1 AND outcome IN ('declared', 'submitted')
         ) OR EXISTS(
             SELECT 1 FROM renews WHERE agent_id = ?1 AND phase IN ('preparing', 'ready', 'clearing', 'injected', 'timed_out')
         ) OR EXISTS(
             SELECT 1 FROM agents WHERE id = ?1 AND delivery_transport = 'socket_inbox' AND archived_at_ms IS NULL
         ) OR EXISTS(
             SELECT 1 FROM agents WHERE id = ?1 AND delivery_transport = 'peer_remote'
         )",
        params![agent_id],
        |r| r.get(0),
    )?;
    Ok(live != 0)
}

fn apply_migrations(conn: &mut Connection) -> Result<(), StoreError> {
    let migrations: &[(i64, &str, bool)] = &[
        (1, MIGRATION_001, false),
        (2, MIGRATION_002, true),
        (3, MIGRATION_003, true),
        (4, MIGRATION_004, true),
        (5, MIGRATION_005, false),
        (6, MIGRATION_006, false),
        (7, MIGRATION_007, false),
        (8, MIGRATION_008, false),
        (9, MIGRATION_009, false),
        (10, MIGRATION_010, false),
        (11, MIGRATION_011, true),
    ];

    let has_table: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations')",
        [],
        |row| row.get(0),
    )?;

    for &(version, sql, needs_fk_off) in migrations {
        let already = if has_table || version > 1 {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = ?1)",
                params![version],
                |row| row.get(0),
            )
            .unwrap_or(false)
        } else {
            false
        };
        if already {
            continue;
        }
        if needs_fk_off {
            conn.pragma_update(None, "foreign_keys", "OFF")?;
        }
        let res = (|| -> Result<(), StoreError> {
            let tx = conn.transaction()?;
            tx.execute_batch(sql)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (?1, ?2)",
                params![version, Store::now_ms()],
            )?;
            tx.commit()?;
            Ok(())
        })();
        if needs_fk_off {
            let _ = conn.pragma_update(None, "foreign_keys", "ON");
        }
        res?;
        if needs_fk_off {
            let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
            let fk_err = stmt.query_map([], |row| row.get::<_, String>(0))?.next();
            if let Some(bad) = fk_err {
                let table = bad?;
                return Err(StoreError::Conflict {
                    code: "migration_fk_violation",
                    message: format!(
                        "foreign_key_check failed on table `{table}` after migration {version}"
                    ),
                });
            }
        }
    }
    Ok(())
}

fn load_live_ready(conn: &Connection) -> Result<Vec<AgentRecord>, StoreError> {
    let mut stmt = conn.prepare_cached(concat!(
        agent_select_latest!(),
        " WHERE i.state = 'ready'
            OR (a.delivery_transport = 'socket_inbox'
                AND a.archived_at_ms IS NULL
                AND a.waiter_retired_at_ms IS NULL)
         ORDER BY a.id ASC"
    ))?;
    let rows = stmt.query_map([], map_agent_record)?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

pub(crate) fn load_agent_by_id(
    conn: &Connection,
    agent_id: AgentId,
) -> Result<AgentRecord, StoreError> {
    let rec: Option<AgentRecord> = conn
        .prepare_cached(concat!(agent_select_latest!(), " WHERE a.id = ?1"))?
        .query_row(params![agent_id], map_agent_record)
        .optional()?;
    rec.ok_or_else(|| StoreError::NotFound(format!("agent {agent_id} not found")))
}

pub(crate) fn load_agent_by_id_tx(
    tx: &Transaction<'_>,
    agent_id: AgentId,
) -> Result<AgentRecord, StoreError> {
    let rec: Option<AgentRecord> = tx
        .prepare_cached(concat!(agent_select_latest!(), " WHERE a.id = ?1"))?
        .query_row(params![agent_id], map_agent_record)
        .optional()?;
    rec.ok_or_else(|| StoreError::NotFound(format!("agent {agent_id} not found")))
}

fn map_agent_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    let parentless_i64: i64 = row.get(4)?;
    let transport: DeliveryTransport = row.get(5)?;
    let archived_at_ms: Option<i64> = row.get(6)?;
    let inc_state: Option<IncarnationState> = row.get(8)?;
    let args_json: Option<String> = row.get(14)?;
    let backend_args: Vec<String> = args_json
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default();
    let addressable = inc_state == Some(IncarnationState::Ready)
        || (transport == DeliveryTransport::SocketInbox && archived_at_ms.is_none())
        || transport == DeliveryTransport::PeerRemote;
    Ok(AgentRecord {
        agent_id: row.get(0)?,
        public_name: row.get(1)?,
        home_cwd: row.get(2)?,
        parent_agent_id: row.get(3)?,
        parentless: parentless_i64 != 0,
        delivery_transport: transport,
        addressable,
        archived_at_ms,
        incarnation_id: row.get(7)?,
        incarnation_state: inc_state,
        rex_session_id: row.get(9)?,
        rex_block_id: row.get(10)?,
        backend_kind: row.get(11)?,
        native_session_id: row.get(12)?,
        pending_rename_name: row.get(13)?,
        backend_args,
        requested_model: row.get(15)?,
        requested_provider: row.get(16)?,
        requested_effort: row.get(17)?,
        rex_instance_id: row.get(18)?,
        bound_foreground_pid: row.get(19)?,
        peer_id: row.get(20)?,
        remote_agent_name: row.get(21)?,
    })
}

fn map_obligation_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<ObligationRecord> {
    let disabled_int: i64 = row.get(11)?;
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
        snooze_until_ms: row.get(10)?,
        reminders_disabled: disabled_int != 0,
        reply_delivery: row.get(12)?,
        created_at_ms: row.get(13)?,
        last_activity_at_ms: row.get(14)?,
        body: row.get(15)?,
    })
}

pub(crate) fn load_queued_delivery_tx(
    tx: &Transaction<'_>,
    delivery_id: DeliveryId,
) -> Result<Option<QueuedDelivery>, StoreError> {
    let rec = tx
        .query_row(
            "SELECT d.id, d.message_id, m.kind, m.reply_to_message_id, m.sender_agent_id,
                    d.target_agent_id, i.id, i.rex_session_id, i.rex_block_id, m.envelope_text,
                    i.bound_foreground_pid
             FROM deliveries d
             JOIN messages m ON m.id = d.message_id
             JOIN incarnations i ON i.id = d.target_incarnation_id
             WHERE d.id = ?1 AND d.outcome = 'queued' AND i.state = 'ready'",
            params![delivery_id],
            map_queued_delivery,
        )
        .optional()?;
    Ok(rec)
}

fn map_queued_delivery(row: &rusqlite::Row<'_>) -> rusqlite::Result<QueuedDelivery> {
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
        bound_foreground_pid: row.get(10)?,
    })
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn basic_launch<'a>(
        kind: &'a str,
        public_name: &'a str,
        home_cwd: &'a str,
        rex_session_id: &'a str,
        rex_block_id: &'a str,
        backend_kind: &'a str,
        now_ms: i64,
    ) -> LaunchSpec<'a> {
        LaunchSpec {
            kind,
            public_name,
            home_cwd,
            parent_agent_id: None,
            parentless: false,
            logical_id: None,
            supersedes_incarnation_id: None,
            rex_instance_id: "test-rex",
            rex_session_id,
            rex_block_id,
            backend_kind,
            backend_args: &[],
            requested_model: None,
            requested_provider: None,
            requested_effort: None,
            bound_foreground_pid: None,
            now_ms,
        }
    }

    #[test]
    fn label_event_during_rename_leaves_commit_to_the_live_request() {
        use crate::rex::BlockObservation;
        let dir = tempdir().unwrap();
        let mut store = Store::open(dir.path().join("test.db")).unwrap();
        store
            .bind_named_block(basic_launch(
                "adopt", "peer", "/tmp", "s", "b", "client", 100,
            ))
            .unwrap();
        let peer = store.resolve_ready_by_name("peer").unwrap();
        let (inc, op) = store.declare_rename(&peer, "renamed", 110).unwrap();
        for label in ["peer", "renamed"] {
            let snap = RexSnapshot {
                instance_id: "test-rex".into(),
                host_id: None,
                sessions: vec![],
                blocks: vec![BlockObservation {
                    session_id: "s".into(),
                    block_id: "b".into(),
                    label: label.into(),
                    creator_name: "com.superlogical.terminal".into(),
                    host_id: None,
                    host: None,
                    placement: "placed".into(),
                    window_id: None,
                    window_label: None,
                    window_block_count: 0,
                    cwd: None,
                    child_pid: None,
                    foreground_pid: None,
                    foreground_name: None,
                    ancestor_pids: Vec::new(),
                    exited: false,
                    osc_status: None,
                }],
            };
            store.reconcile_with_snapshot(&snap, 115).unwrap();
            assert_eq!(
                store
                    .resolve_ready_by_name("peer")
                    .unwrap()
                    .pending_rename_name
                    .as_deref(),
                Some("renamed")
            );
        }
        let renamed = store
            .commit_rename(peer.agent_id, inc, op, "renamed", 120)
            .unwrap();
        assert_eq!(renamed.public_name, "renamed");
    }

    #[test]
    fn matching_label_never_leaves_a_partial_adoption() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(dir.path().join("test.db")).unwrap();
        let agent = basic_launch(
            "adopt",
            "reader",
            "/work",
            "session:test",
            "block:new",
            "custom",
            200,
        );
        store
            .conn
            .execute_batch(
                "CREATE TEMP TRIGGER fail_binding BEFORE UPDATE OF state ON incarnations
             WHEN NEW.state='ready' BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
            )
            .unwrap();
        assert!(store.bind_named_block(agent).is_err());
        assert_eq!(store.list_agents(true).unwrap().len(), 0);
        assert!(store.rex_session_for_block("block:new").unwrap().is_none());
        store
            .conn
            .execute_batch("DROP TRIGGER fail_binding")
            .unwrap();
        let (bound, _) = store.bind_named_block(agent).unwrap();
        assert_eq!(
            store.resolve_ready_by_name("reader").unwrap().agent_id,
            bound.agent_id
        );
    }

    #[test]
    fn migrates_populated_v1_database_cleanly_with_valid_foreign_keys() {
        let dir = tempdir().expect("tempdir");
        let db = dir.path().join("v1.sqlite3");
        {
            let mut conn = Connection::open(&db).expect("open raw");
            conn.pragma_update(None, "foreign_keys", "ON").expect("fk");
            let tx = conn.transaction().expect("tx");
            tx.execute_batch(MIGRATION_001).expect("m1");
            tx.execute(
                "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, 100)",
                [],
            )
            .expect("ver 1");
            tx.execute(
                "INSERT INTO agents (public_name, home_cwd, created_at_ms) VALUES ('alpha', '/tmp/a', 100)",
                [],
            )
            .expect("agent");
            tx.execute(
                "INSERT INTO agents (public_name, home_cwd, parent_agent_id, created_at_ms) VALUES ('beta', '/tmp/b', 1, 105)",
                [],
            )
            .expect("child agent");
            tx.execute(
                "INSERT INTO incarnations (agent_id, rex_session_id, rex_block_id, backend_kind, state, started_at_ms, ended_at_ms)
                 VALUES (1, 's1', 'b1', 'claude', 'ended', 100, 200)",
                [],
            )
            .expect("inc");
            tx.execute(
                "INSERT INTO incarnations (agent_id, rex_session_id, rex_block_id, backend_kind, state, started_at_ms)
                 VALUES (2, 's1', 'b2', 'codex', 'ready', 105)",
                [],
            )
            .expect("child inc");
            tx.execute(
                "INSERT INTO operations (kind, agent_id, incarnation_id, idempotency_key, outcome, created_at_ms, updated_at_ms)
                 VALUES ('start', 1, 1, 'k1', 'accepted', 100, 105)",
                [],
            )
            .expect("op");
            tx.execute(
                "INSERT INTO messages (kind, sender_agent_id, recipient_agent_id, body, envelope_text, created_at_ms)
                 VALUES ('ask', 1, 2, 'hi', '<crest/>', 110)",
                [],
            )
            .expect("msg");
            tx.execute(
                "INSERT INTO obligations (ask_message_id, waiting_agent_id, owing_agent_id, state, created_at_ms, last_activity_at_ms)
                 VALUES (1, 1, 2, 'open', 110, 110)",
                [],
            )
            .expect("ob");
            tx.execute(
                "INSERT INTO deliveries (message_id, target_agent_id, target_incarnation_id, outcome, submission_evidence, created_at_ms, updated_at_ms)
                 VALUES (1, 2, 2, 'accepted', 'observed', 110, 111)",
                [],
            )
            .expect("del");
            tx.commit().expect("commit v1");
        }

        let store = Store::open(&db).expect("migrate v1 -> latest");
        let max_ver: i64 = store
            .conn
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
                r.get(0)
            })
            .expect("max ver");
        assert_eq!(max_ver, 11);
        let fk_violations = store
            .conn
            .prepare("PRAGMA foreign_key_check")
            .expect("fk prep")
            .query_map([], |_| Ok(1_i64))
            .expect("fk map")
            .count();
        assert_eq!(fk_violations, 0);
        let del_transport: String = store
            .conn
            .query_row(
                "SELECT delivery_transport FROM deliveries WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .expect("del transport");
        assert_eq!(del_transport, "rex_prompt");
        let agents = store.list_agents(true).expect("list");
        assert_eq!(agents.len(), 2);
        assert_eq!(agents[0].incarnation_state, Some(IncarnationState::Retired));
        assert_eq!(agents[1].parent_agent_id, Some(agents[0].agent_id));
        assert_eq!(agents[1].incarnation_state, Some(IncarnationState::Ready));
    }

    #[test]
    fn recover_is_idempotent_on_stranded_submitted_rows() {
        let dir = tempdir().expect("tempdir");
        let db = dir.path().join("crest.sqlite3");
        let mut store = Store::open(&db).expect("open store");

        let launch = store
            .declare_launch(basic_launch(
                "start",
                "worker",
                "/tmp/work",
                "session:1",
                "block:1",
                "codex",
                1_000,
            ))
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
            .declare_launch(basic_launch(
                "adopt",
                "coord",
                "/tmp/proj",
                "s1",
                "b1",
                "claude",
                100,
            ))
            .expect("coord");
        store
            .commit_launch_ready(wait_launch, "b1", 101)
            .expect("ready");

        let work_launch = store
            .declare_launch(LaunchSpec {
                parent_agent_id: Some(wait_launch.agent_id),
                ..basic_launch("start", "worker", "/tmp/proj", "s1", "b2", "codex", 102)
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
                    reply_delivery: ReplyDelivery::Inject,
                    now_ms: 104,
                },
                |id| {
                    Ok(format!(
                        "<crest from=coord msg={id} reply-to={id}>\ndo thing\n</crest>"
                    ))
                },
            )
            .expect("ask");
        assert_eq!(
            queued.target_incarnation_id,
            Some(work_launch.incarnation_id)
        );

        store
            .reconcile_with_snapshot(&RexSnapshot::default(), 200)
            .expect("reconcile");

        let err = store
            .declare_launch(basic_launch(
                "start",
                "worker",
                "/tmp/other",
                "s1",
                "b3",
                "codex",
                201,
            ))
            .expect_err("wrong cwd should conflict");
        assert_eq!(err.code(), "home_cwd_mismatch");

        let cont = store
            .declare_launch(basic_launch(
                "start",
                "worker",
                "/tmp/proj",
                "s1",
                "b3",
                "codex",
                202,
            ))
            .expect("same cwd continues");
        assert_eq!(cont.agent_id, work_launch.agent_id);
        store.commit_launch_ready(cont, "b3", 203).expect("ready");

        let pending = store
            .list_pending_obligations(Some(cont.agent_id))
            .expect("pending");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].ask_message_id, queued.message_id);
    }

    #[test]
    fn outcome_aware_idempotency_and_archiving_work() {
        let dir = tempdir().expect("tempdir");
        let db = dir.path().join("crest.sqlite3");
        let mut store = Store::open(&db).expect("open store");

        assert!(matches!(
            store
                .begin_idempotency("k1", "tell", "fp-a", 100)
                .expect("begin"),
            IdempotencyCheck::New
        ));
        assert!(matches!(
            store
                .begin_idempotency("k1", "tell", "fp-a", 101)
                .expect("inflight"),
            IdempotencyCheck::InFlight
        ));
        store
            .finish_idempotency("k1", "failed", &serde_json::json!({"error": "boom"}))
            .expect("fail");
        assert!(matches!(
            store
                .begin_idempotency("k1", "tell", "fp-a", 102)
                .expect("retry"),
            IdempotencyCheck::RetryAllowed
        ));
        store
            .finish_idempotency("k1", "succeeded", &serde_json::json!({"ok": 1}))
            .expect("succeed");
        assert!(matches!(
            store
                .begin_idempotency("k1", "tell", "fp-a", 103)
                .expect("replay"),
            IdempotencyCheck::Replay(_)
        ));
        assert!(matches!(
            store
                .begin_idempotency("k1", "tell", "fp-other", 104)
                .expect("mismatch"),
            IdempotencyCheck::Mismatch { .. }
        ));

        let launch = store
            .declare_launch(basic_launch(
                "adopt",
                "worker",
                "/tmp/proj",
                "s1",
                "b1",
                "codex",
                100,
            ))
            .expect("adopt");
        store.commit_launch_ready(launch, "b1", 101).expect("ready");
        let rec = store.resolve_ready_by_name("worker").expect("worker");
        store.retire_soft(&rec, 200).expect("retire");
        assert_eq!(store.archive_dead_identities(500, 100).expect("archive"), 1);

        let hist = store.name_info("worker", true).expect("history");
        assert_eq!(hist.claimants.len(), 1);
        assert!(hist.claimants[0].archived);
        let live_only = store.name_info("worker", false).expect("non-archived");
        assert_eq!(live_only.claimants, Vec::new());

        let cont = store
            .declare_launch(basic_launch(
                "start",
                "worker",
                "/tmp/proj",
                "s1",
                "b2",
                "codex",
                600,
            ))
            .expect("continue archived");
        assert_eq!(cont.agent_id, launch.agent_id);
        let after = store.resolve_by_id(cont.agent_id, false).expect("loaded");
        assert_eq!(after.archived_at_ms, None);
    }

    #[test]
    fn schedules_coalesce_skip_inflight_notify_unavailable_and_recover_missed_wakes() {
        let dir = tempdir().expect("tempdir");
        let db = dir.path().join("crest.sqlite3");
        let mut store = Store::open(&db).expect("open store");

        let coord = store
            .declare_launch(basic_launch(
                "adopt",
                "coord",
                "/tmp/proj",
                "s1",
                "b1",
                "claude",
                100,
            ))
            .expect("coord");
        store.commit_launch_ready(coord, "b1", 101).expect("ready");
        let worker = store
            .declare_launch(basic_launch(
                "adopt",
                "worker",
                "/tmp/proj",
                "s1",
                "b2",
                "codex",
                102,
            ))
            .expect("worker");
        store.commit_launch_ready(worker, "b2", 103).expect("ready");

        let worker_rec = store.resolve_ready_by_name("worker").expect("worker");
        let delayed = store
            .create_delayed_tell(
                NewMessageSpec {
                    kind: MessageKind::Tell,
                    sender_agent_id: Some(coord.agent_id),
                    recipient: &worker_rec,
                    reply_to_message_id: None,
                    body: "delayed hello",
                    remind_interval_ms: None,
                    reply_delivery: ReplyDelivery::Inject,
                    now_ms: 110,
                },
                500,
                |id| {
                    Ok(format!(
                        "<crest from=coord msg={id}>\ndelayed hello\n</crest>"
                    ))
                },
            )
            .expect("delayed tell");
        assert_eq!(store.list_queued_deliveries(499).expect("q"), Vec::new());
        assert_eq!(store.list_queued_deliveries(500).expect("q2").len(), 1);

        // Missed one-shot wake across daemon downtime becomes unknown + notice.
        let recov = store.recover(600).expect("recover missed wake");
        assert_eq!(recov.deliveries_marked_unknown, 1);
        assert_eq!(recov.notices_created, 1);
        assert_eq!(store.list_queued_deliveries(700).expect("q3"), Vec::new());

        // Repeating tell schedule: coalesces, skips while queued/submitted, warns once while unavailable.
        let sched = store
            .create_tell_schedule(TellScheduleSpec {
                recipient: &worker_rec,
                requester_agent_id: Some(coord.agent_id),
                body: "ping",
                interval_ms: 100,
                next_fire_at_ms: 1000,
                idempotency_key: None,
                now_ms: 700,
            })
            .expect("create schedule");
        assert_eq!(store.sweep_due_tell_schedules(1500).expect("coalesced"), 1);
        let listed = store.list_schedules(None, false).expect("list");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].schedule_id, sched.schedule_id);
        assert_eq!(listed[0].cycle, 2);
        assert_eq!(listed[0].next_fire_at_ms, 1600);
        assert_eq!(
            listed[0].latest_firing.as_ref().expect("firing").outcome,
            ScheduleFiringOutcome::Materialized
        );

        // Prior delivery is still queued -> next due sweep skips as skipped_in_flight.
        assert_eq!(store.sweep_due_tell_schedules(1600).expect("skip"), 1);
        let listed2 = store.list_schedules(None, false).expect("list2");
        assert_eq!(listed2[0].cycle, 3);
        assert_eq!(
            listed2[0].latest_firing.as_ref().expect("f2").outcome,
            ScheduleFiringOutcome::Skipped
        );

        // Mark that first delivery unknown -> should NOT block subsequent cycles.
        let queued = store.list_queued_deliveries(1600).expect("qd");
        store
            .mark_delivery_submitted(queued[0].delivery_id, 1601)
            .expect("sub");
        store.recover(1650).expect("recover unknown");
        let _ = store.retire_soft(&worker_rec, 1660).expect("retire");
        assert_eq!(store.sweep_due_tell_schedules(1700).expect("unavail1"), 1);
        assert_eq!(store.sweep_due_tell_schedules(1800).expect("unavail2"), 1);
        let unavail_notices = store
            .list_notices(20)
            .expect("notices")
            .into_iter()
            .filter(|n| n.kind == "schedule_target_unavailable")
            .count();
        assert_eq!(unavail_notices, 1, "only one notice per unavailable run");
        assert_ne!(delayed.delivery_id.get(), 0);
    }

    #[test]
    fn unknown_retire_settles_to_lost_only_when_seat_is_gone() {
        use crate::rex::BlockObservation;

        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open store");
        let launch = store
            .declare_launch(basic_launch(
                "adopt",
                "worker",
                "/tmp/proj",
                "s1",
                "b1",
                "codex",
                100,
            ))
            .expect("adopt");
        store.commit_launch_ready(launch, "b1", 101).expect("ready");
        let rec = store.resolve_ready_by_name("worker").expect("worker");
        let op = store.declare_retire(&rec, 200).expect("declare retire");
        store.mark_operation_submitted(op, 200).expect("submitted");
        store
            .commit_retire_non_accepted(
                op,
                rec.agent_id,
                launch.incarnation_id,
                OperationOutcome::Unknown,
                "transport dropped",
                201,
            )
            .expect("unknown retire");

        let state = |store: &Store| -> String {
            store
                .conn
                .query_row(
                    "SELECT state FROM incarnations WHERE id = ?1",
                    params![launch.incarnation_id],
                    |r| r.get(0),
                )
                .expect("state")
        };
        let live = RexSnapshot {
            instance_id: "test-rex".into(),
            host_id: None,
            sessions: Vec::new(),
            blocks: vec![BlockObservation {
                session_id: "s1".into(),
                block_id: "b1".into(),
                label: "worker".into(),
                creator_name: "com.superlogical.terminal".into(),
                host_id: None,
                host: None,
                placement: "placed".into(),
                window_id: None,
                window_label: None,
                window_block_count: 0,
                cwd: None,
                child_pid: None,
                foreground_pid: None,
                foreground_name: None,
                ancestor_pids: Vec::new(),
                exited: false,
                osc_status: None,
            }],
        };
        store
            .reconcile_with_snapshot(&live, 300)
            .expect("reconcile live");
        assert_eq!(state(&store), "unknown", "live seat is left alone");
        let mut moved = live;
        moved.blocks[0].session_id = "another".into();
        store.reconcile_with_snapshot(&moved, 330).unwrap();
        assert_eq!(state(&store), "unknown", "the block only moved");
        moved.instance_id = "restarted".into();
        store
            .reconcile_with_snapshot(&moved, 400)
            .expect("reconcile gone");
        assert_eq!(state(&store), "lost");
        let lost_notices = store
            .list_notices(10)
            .expect("notices")
            .iter()
            .filter(|n| n.kind == "incarnation_lost")
            .count();
        assert_eq!(lost_notices, 1);
        let outcome: String = store
            .conn
            .query_row(
                "SELECT outcome FROM operations WHERE id = ?1",
                params![op],
                |r| r.get(0),
            )
            .expect("outcome");
        assert_eq!(outcome, "unknown", "retire outcome is never rewritten");

        store
            .reconcile_with_snapshot(&RexSnapshot::default(), 500)
            .expect("reconcile again");
        assert_eq!(store.list_notices(10).expect("notices").len(), 2);
    }

    #[test]
    fn clear_preserves_a_racing_report_and_forgets_only_uncertain_old_threads() {
        for outcome in ["accepted", "rejected", "unknown", "restart"] {
            let dir = tempdir().unwrap();
            let mut store = Store::open(dir.path().join("crest.sqlite3")).unwrap();
            let launch = store
                .declare_launch(basic_launch("adopt", "worker", "/tmp", "s", "b", "agy", 10))
                .unwrap();
            store.commit_launch_ready(launch, "b", 11).unwrap();
            let (worker, _) = store
                .record_native_session("s", "b", "agy", "before", 12)
                .unwrap();
            let clear = store.declare_clear(&worker, 5, None, 13).unwrap().clear_id;
            store.mark_clear_submitted(clear, 14).unwrap();
            let expected = match outcome {
                "accepted" => {
                    store
                        .record_native_session("s", "b", "agy", "after", 15)
                        .unwrap();
                    let done = store.complete_clear_after_rex(clear, 16).unwrap();
                    assert_eq!(done.post_clear_native_session_id.as_deref(), Some("after"));
                    Some("after")
                }
                "rejected" => {
                    store.fail_clear(clear, true, "not sent", 16).unwrap();
                    Some("before")
                }
                "unknown" => {
                    store
                        .mark_clear_unknown(clear, "response lost", 16)
                        .unwrap();
                    None
                }
                _ => {
                    store.recover(16).unwrap();
                    None
                }
            };
            let current = store.resolve_ready_by_name("worker").unwrap();
            assert_eq!(current.native_session_id.as_deref(), expected, "{outcome}");
            assert_eq!(
                store
                    .get_clear(clear)
                    .unwrap()
                    .pre_clear_native_session_id
                    .as_deref(),
                Some("before")
            );
        }
    }

    #[test]
    fn delayed_session_report_cannot_mutate_reused_rex_block_or_rotated_thread() {
        let dir = tempdir().unwrap();
        let mut store = Store::open(dir.path().join("crest.sqlite3")).unwrap();
        let mut adopt = |name, at| {
            let launch = store
                .declare_launch(basic_launch(
                    "adopt",
                    name,
                    "/tmp/proj",
                    "s",
                    "b",
                    "codex",
                    at,
                ))
                .unwrap();
            store.commit_launch_ready(launch, "b", at + 1).unwrap();
            let rec = store.resolve_ready_by_name(name).unwrap();
            if name == "first" {
                store.retire_soft(&rec, at + 2).unwrap();
            }
            ExpectedSession {
                incarnation_id: rec.incarnation_id.unwrap(),
                native_session_id: None,
            }
        };
        let old = adopt("first", 100);
        let live = adopt("second", 200);
        let mut report = |thread, expected| {
            store.record_native_session_if("s", "b", "codex", thread, Some(expected), 300)
        };
        assert_eq!(report("old", &old).unwrap_err().code(), "session_changed");
        report("current", &live).unwrap();
        report("current", &live).unwrap();
        assert_eq!(
            report("raced", &live).unwrap_err().code(),
            "session_changed"
        );
        let rec = store.resolve_ready_by_name("second").unwrap();
        assert_eq!(rec.native_session_id.as_deref(), Some("current"));
        let previous = ExpectedSession {
            incarnation_id: live.incarnation_id,
            native_session_id: rec.native_session_id,
        };
        let (rotated, _) = store
            .record_native_session_if("s", "b", "codex", "next", Some(&previous), 400)
            .unwrap();
        assert_eq!(rotated.native_session_id.as_deref(), Some("next"));
    }

    #[test]
    fn seat_has_live_incarnation_tracks_only_live_states() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open store");
        assert!(!store.seat_has_live_incarnation("s1", "b1").expect("empty"));
        let launch = store
            .declare_launch(basic_launch(
                "adopt",
                "worker",
                "/tmp/proj",
                "s1",
                "b1",
                "codex",
                100,
            ))
            .expect("adopt");
        store.commit_launch_ready(launch, "b1", 101).expect("ready");
        assert!(
            store
                .seat_has_live_incarnation("s1", "b1")
                .expect("ready seat")
        );
        assert!(
            !store
                .seat_has_live_incarnation("s1", "b2")
                .expect("other seat")
        );
        let rec = store.resolve_ready_by_name("worker").expect("worker");
        store.retire_soft(&rec, 200).expect("retire");
        assert!(
            !store
                .seat_has_live_incarnation("s1", "b1")
                .expect("retired seat")
        );
    }

    #[test]
    fn bound_foreground_pid_reconciles_alive_while_ancestor_and_loses_on_shell_fallback() {
        use crate::rex::BlockObservation;
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open store");
        let launch = store
            .declare_launch(LaunchSpec {
                bound_foreground_pid: Some(500),
                ..basic_launch(
                    "adopt",
                    "divine-agents",
                    "/code/divine-agents",
                    "s1",
                    "b1",
                    "agy",
                    100,
                )
            })
            .expect("declare");
        store.commit_launch_ready(launch, "b1", 101).expect("ready");

        // Running a temporary child command with bound pid 500 in ancestors stays ready.
        let child_snap = RexSnapshot {
            instance_id: "test-rex".into(),
            host_id: None,
            sessions: Vec::new(),
            blocks: vec![BlockObservation {
                session_id: "s1".into(),
                block_id: "b1".into(),
                label: "divine-agents".into(),
                creator_name: "com.superlogical.terminal".into(),
                host_id: None,
                host: None,
                placement: "placed".into(),
                window_id: None,
                window_label: None,
                window_block_count: 0,
                cwd: Some("/code/divine-agents".into()),
                child_pid: Some(100),
                foreground_pid: Some(777),
                foreground_name: Some("cargo".into()),
                ancestor_pids: vec![101, 500],
                exited: false,
                osc_status: None,
            }],
        };
        assert_eq!(
            store
                .reconcile_with_snapshot(&child_snap, 200)
                .unwrap()
                .len(),
            1
        );

        // Exiting agy back to fish marks the incarnation lost even while block stays alive.
        let shell_snap = RexSnapshot {
            instance_id: "test-rex".into(),
            host_id: None,
            sessions: Vec::new(),
            blocks: vec![BlockObservation {
                session_id: "s1".into(),
                block_id: "b1".into(),
                label: "divine-agents".into(),
                creator_name: "com.superlogical.terminal".into(),
                host_id: None,
                host: None,
                placement: "placed".into(),
                window_id: None,
                window_label: None,
                window_block_count: 0,
                cwd: Some("/code/divine-agents".into()),
                child_pid: Some(100),
                foreground_pid: Some(101),
                foreground_name: Some("fish".into()),
                ancestor_pids: Vec::new(),
                exited: false,
                osc_status: None,
            }],
        };
        assert_eq!(store.reconcile_with_snapshot(&shell_snap, 300).unwrap(), []);
        let rec = store
            .resolve_by_incarnation_id(launch.incarnation_id)
            .unwrap();
        assert_eq!(rec.incarnation_state, Some(IncarnationState::Lost));
    }

    #[test]
    fn agy_args_allow_passive_artifact_review_checks_flags_and_settings() {
        assert!(!agy_args_allow_passive_artifact_review(&[]));
        assert!(!agy_args_allow_passive_artifact_review(&[
            "--model".into(),
            "gemini-4-neon".into(),
            "--settings".into(),
            r#"{"artifactReviewPolicy":"request-review"}"#.into(),
        ]));
        assert!(agy_args_allow_passive_artifact_review(&[
            "--dangerously-skip-permissions".into(),
        ]));
        assert!(agy_args_allow_passive_artifact_review(&[
            "--settings".into(),
            r#"{"artifactReviewPolicy":"always-proceed"}"#.into(),
        ]));
        assert!(agy_args_allow_passive_artifact_review(&[
            r#"--settings={"artifactReviewPolicy":"always-proceed"}"#.into(),
        ]));
    }

    #[test]
    fn native_session_relink_candidate_flags_ambiguity_and_filters_cwd_and_backend() {
        let dir = tempdir().unwrap();
        let work_a = dir.path().join("work-a");
        let work_b = dir.path().join("work-b");
        std::fs::create_dir_all(&work_a).unwrap();
        std::fs::create_dir_all(&work_b).unwrap();
        let primary_cwd = work_a.to_str().unwrap();
        let other_cwd = work_b.to_str().unwrap();
        let mut store = Store::open(dir.path().join("crest.sqlite3")).unwrap();

        let make_lost = |store: &mut Store, name: &str, cwd: &str, backend: &str, block: &str| {
            let launch = store
                .declare_launch(LaunchSpec {
                    kind: "adopt",
                    public_name: name,
                    home_cwd: cwd,
                    parent_agent_id: None,
                    parentless: true,
                    logical_id: None,
                    supersedes_incarnation_id: None,
                    rex_instance_id: "old-rex",
                    rex_session_id: "s1",
                    rex_block_id: block,
                    backend_kind: backend,
                    backend_args: &[],
                    requested_model: None,
                    requested_provider: None,
                    requested_effort: None,
                    bound_foreground_pid: None,
                    now_ms: 100,
                })
                .unwrap();
            store.commit_launch_ready(launch, block, 110).unwrap();
            store
                .record_native_session("s1", block, backend, "thread-dup", 120)
                .unwrap();
            let empty = RexSnapshot {
                instance_id: "new-rex".into(),
                host_id: None,
                sessions: Vec::new(),
                blocks: Vec::new(),
            };
            store.reconcile_with_snapshot(&empty, 200).unwrap();
            launch.agent_id
        };

        let id1 = make_lost(&mut store, "alpha", primary_cwd, "claude", "b1");
        assert_eq!(
            store
                .native_session_relink_candidate("thread-dup", "claude", other_cwd, "b-new")
                .unwrap(),
            NativeSessionRelinkLookup::None
        );
        assert_eq!(
            store
                .native_session_relink_candidate("thread-dup", "codex", primary_cwd, "b-new")
                .unwrap(),
            NativeSessionRelinkLookup::None
        );
        assert_eq!(
            store
                .native_session_relink_candidate("thread-dup", "claude", primary_cwd, "b-new")
                .unwrap(),
            NativeSessionRelinkLookup::Unique {
                agent_id: id1,
                public_name: "alpha".into(),
                backend_kind: "claude".into(),
            }
        );

        let _id2 = make_lost(&mut store, "beta", primary_cwd, "claude", "b2");
        assert_eq!(
            store
                .native_session_relink_candidate("thread-dup", "claude", primary_cwd, "b-new")
                .unwrap(),
            NativeSessionRelinkLookup::Ambiguous(vec!["alpha".into(), "beta".into()])
        );
    }

    #[test]
    fn commit_launch_ready_and_initial_message_is_atomic_and_report_includes_accepted_stalled() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open");
        let launch = store
            .declare_launch(LaunchSpec {
                kind: "start",
                public_name: "worker",
                home_cwd: "/repo",
                parent_agent_id: None,
                parentless: true,
                logical_id: None,
                supersedes_incarnation_id: None,
                rex_instance_id: "test-rex",
                rex_session_id: "s1",
                rex_block_id: "pending:1",
                backend_kind: "codex",
                backend_args: &[],
                requested_model: None,
                requested_provider: None,
                requested_effort: None,
                bound_foreground_pid: None,
                now_ms: 100,
            })
            .expect("declare");

        // Envelope failure rolls back BOTH launch readiness AND message insertion.
        let err = store.commit_launch_ready_and_initial_message(
            launch,
            "b1",
            110,
            MessageKind::Tell,
            None,
            "boot task",
            None,
            ReplyDelivery::Inject,
            |_| Err("boom".into()),
        );
        assert!(err.is_err());
        assert_eq!(
            store
                .resolve_by_incarnation_id(launch.incarnation_id)
                .unwrap()
                .incarnation_state,
            Some(IncarnationState::Starting)
        );
        let msg_count: i64 = store
            .conn
            .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
            .unwrap();
        assert_eq!(msg_count, 0);

        // Succeeding commit records ready incarnation + message + delivery together.
        let (_, queued) = store
            .commit_launch_ready_and_initial_message(
                launch,
                "b1",
                120,
                MessageKind::Tell,
                None,
                "boot task",
                None,
                ReplyDelivery::Inject,
                |id| Ok(format!("<crest id={id}>boot task</crest>")),
            )
            .expect("atomic commit");
        assert_eq!(
            store
                .resolve_by_incarnation_id(launch.incarnation_id)
                .unwrap()
                .incarnation_state,
            Some(IncarnationState::Ready)
        );
        let msg_count: i64 = store
            .conn
            .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
            .unwrap();
        assert_eq!(msg_count, 1);

        // Mark delivery accepted + stalled and verify `fleet_report` surfaces it.
        store
            .conn
            .execute(
                "UPDATE deliveries SET outcome = 'accepted', submission_evidence = 'stalled' WHERE id = ?1",
                params![queued.delivery_id],
            )
            .expect("mark accepted stalled");
        let report = store.fleet_report(false, None, 200).expect("report");
        assert_eq!(report.deliveries.len(), 1);
        assert_eq!(report.deliveries[0].outcome, DeliveryOutcome::Accepted);
        assert_eq!(
            report.deliveries[0].submission_evidence,
            SubmissionEvidence::Stalled
        );
    }
}
