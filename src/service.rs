//! Coordination service wiring SQLite durability with Rex runtime operations.

use std::collections::HashSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::domain::{
    AgentId, ClearId, DeliveryId, DeliveryOutcome, DeliveryTransport, IncarnationId,
    IncarnationState, LeaseId, MessageId, MessageKind, OperationId, OperationOutcome,
    PlacementMode, RenewId, ReplyDelivery, ScheduleId, SplitDirection, SplitSide,
    SubmissionEvidence, TimeoutDisposition,
};
use crate::envelope;
use crate::name::{
    aligned_live_name, is_default_rex_label, is_default_rex_window_label, superseded_rex_label,
    valid_crest_name,
};
use crate::rex::{
    BlockObservation, PromptInjectionResult, RexError, RexSnapshot, SpawnPlacement, TerminalLaunch,
    is_shell_program,
};
use crate::store::{
    AgentRecord, DEFAULT_REMIND_INTERVAL_MS, DeclaredLaunch, IdempotencyCheck, LaunchSpec,
    NewMessageSpec, ObligationRecord, QueuedDelivery, RecoveryReport, Store, StoreError,
    SupersededPredecessor, TellScheduleSpec,
};
use crate::store_renew::{ClearRecord, RenewClearWork, RenewInjectWork, RenewSpec};
use crate::store_waiter::{
    AskPullPollResult, NewAskPullReply, SocketInboxDelivery, WaiterRetireOutcome,
};
use crate::test_fault;
use crate::workspace_trust;

mod auto_adopt;
mod federation;

pub use auto_adopt::AutoAdoptPolicy;
pub use federation::{InboundAction, PreparedInbound, RecipientRoute, RemoteStartInitial};

/// Caller identity hints passed on NDJSON RPC requests.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CallerContext {
    /// Optional routing precondition. This is separate from sender identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rex_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rex_block_id: Option<String>,
}

impl CallerContext {
    // A block explicitly targeted after the verb can belong to a different
    // session. Do not mix that block with the caller's ambient session.
    fn target_seat(&self, session: Option<String>, block: Option<String>) -> Self {
        let different_block =
            block.is_some() && self.rex_block_id.is_some() && block != self.rex_block_id;
        Self {
            rex_session_id: session.or_else(|| {
                if different_block {
                    None
                } else {
                    self.rex_session_id.clone()
                }
            }),
            rex_block_id: block.or_else(|| self.rex_block_id.clone()),
            ..Self::default()
        }
    }
}

/// Top-level NDJSON request from `crest` CLI to `crestd`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcRequest {
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub caller: CallerContext,
    #[serde(default)]
    pub params: Value,
}

/// Top-level NDJSON response returned by `crestd`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcErrorBody>,
}

/// Structured error body inside [`RpcResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcErrorBody {
    pub code: String,
    pub message: String,
}

impl RpcResponse {
    /// Construct a successful JSON response.
    #[must_use]
    pub fn success(result: Value) -> Self {
        Self {
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    /// Construct a structured error JSON response.
    #[must_use]
    pub fn failure(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            ok: false,
            result: None,
            error: Some(RpcErrorBody {
                code: code.into(),
                message: message.into(),
            }),
        }
    }
}

/// Service-level failures mapped into [`RpcResponse`] errors.
#[derive(Debug, Error)]
pub enum ServiceError {
    #[error("{code}: {message}")]
    Invalid { code: &'static str, message: String },
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Rex(#[from] RexError),
}

impl ServiceError {
    /// Machine-readable error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Invalid { code, .. } => code,
            Self::Store(err) => err.code(),
            Self::Rex(RexError::Unavailable(_)) => "rex_unavailable",
            Self::Rex(RexError::Incompatible(_)) => "incompatible_runtime",
            Self::Rex(RexError::Rejected { .. }) => "rex_rejected",
            Self::Rex(RexError::UnverifiedLaunch { .. }) => "unverified_launch",
            Self::Rex(RexError::Malformed(_)) => "rex_malformed",
        }
    }
}

/// Initial message requested on `start` or `handoff`.
#[derive(Debug, Clone)]
pub struct InitialMessageIntent {
    pub kind: MessageKind,
    pub sender_agent_id: Option<AgentId>,
    pub sender_name: String,
    pub body: String,
    pub remind_interval_ms: Option<i64>,
    pub reply_delivery: ReplyDelivery,
    pub settle_ms: u64,
}

/// Persisted `start` or `handoff` intent awaiting Rex spawn and optional readiness/settle.
#[derive(Debug, Clone)]
pub struct PreparedStart {
    pub launch: DeclaredLaunch,
    pub terminal: TerminalLaunch,
    pub backend: String,
    pub wait_ready: Option<Duration>,
    pub initial_message: Option<InitialMessageIntent>,
}

/// Result of preparing `adopt` against a fresh Rex snapshot.
#[derive(Debug, Clone)]
pub enum PreparedAdopt {
    /// Block already carried the desired label; launch committed immediately.
    Ready(Value, Vec<LabelRepair>),
    /// Block needs `session.set_block_label` before committing `ready`.
    NeedsLabel {
        launch: DeclaredLaunch,
        session_id: String,
        block_id: String,
        public_name: String,
        home_cwd: String,
        backend_kind: String,
    },
}

/// Result of preparing a `rename` operation.
#[derive(Debug, Clone)]
pub struct PreparedRename {
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub operation_id: OperationId,
    pub rex_session_id: String,
    pub rex_block_id: String,
    pub old_name: String,
    pub home_cwd: String,
    pub new_name: String,
}

/// Result of preparing a `cancel` request.
#[derive(Debug, Clone)]
pub struct PreparedCancel {
    pub updated_json: Value,
    pub delivery: Option<(QueuedDelivery, String)>,
    pub socket_agent_id: Option<AgentId>,
    pub pull_ask_id: Option<MessageId>,
    pub notification_receipt: Option<Value>,
    /// Queued notice to the peer host when the cancelled ask crosses hosts.
    pub peer_delivery_id: Option<DeliveryId>,
}

/// Result of preparing `retire`.
#[derive(Debug, Clone)]
pub enum PreparedRetire {
    /// Soft retire already committed in SQLite without closing the Rex block.
    Completed(Value),
    /// Close-block retire awaiting `RexJob::CloseBlock`.
    CloseBlock {
        operation_id: OperationId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        public_name: String,
        rex_session_id: String,
        rex_block_id: String,
        guard: Option<crate::rex::RetireGuard>,
    },
}

/// Result of preparing a `tell` (`Immediate` Rex, `SocketInbox`, or `Deferred` delayed/scheduled receipt).
#[derive(Debug)]
pub enum PreparedTell {
    Immediate(QueuedDelivery, String),
    SocketInbox {
        agent_id: AgentId,
        response_json: Value,
    },
    Deferred(Value),
    /// Queued for another host; the daemon sends it to the peer.
    Peer {
        delivery_id: DeliveryId,
        response_json: Value,
    },
}

/// Result of preparing an `ask`.
#[derive(Debug)]
pub enum PreparedAsk {
    RexInject(QueuedDelivery, String),
    SocketInbox {
        agent_id: AgentId,
        response_json: Value,
    },
    /// Queued for another host; the daemon sends it to the peer.
    Peer {
        delivery_id: DeliveryId,
        response_json: Value,
    },
}

/// Result of preparing a `reply`.
#[derive(Debug)]
pub enum PreparedReply {
    RexInject(QueuedDelivery, String, MessageId),
    InternalRenew {
        response_json: Value,
    },
    SocketInbox {
        agent_id: AgentId,
        response_json: Value,
    },
    AskPull {
        ask_id: MessageId,
        response_json: Value,
    },
    /// Queued for the host that asked; the daemon sends it to the peer.
    Peer {
        delivery_id: DeliveryId,
        response_json: Value,
    },
}

/// Result of preparing a standalone backend clear before dispatching Rex I/O.
#[derive(Debug, Clone)]
pub struct PreparedClear {
    pub clear: ClearRecord,
    pub remaining_settle_ms: i64,
}

/// Optional queued initial delivery and settle delay returned by `commit_start_ready`.
pub type InitialStartDelivery = Option<(QueuedDelivery, String, u64)>;

#[derive(Debug, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
struct StartParams {
    name: Option<String>,
    cwd: String,
    #[serde(default = "default_backend")]
    backend: LaunchBackend,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    environment: Vec<String>,
    #[serde(default)]
    rex_session_id: Option<String>,
    #[serde(default)]
    wait_ready: bool,
    #[serde(default = "default_readiness_timeout_ms")]
    readiness_timeout_ms: u64,
    #[serde(default)]
    parentless: bool,
    #[serde(default)]
    parent_id: Option<AgentId>,
    #[serde(default)]
    logical_id: Option<AgentId>,
    #[serde(default)]
    requested_model: Option<String>,
    #[serde(default)]
    requested_provider: Option<String>,
    #[serde(default)]
    requested_effort: Option<String>,
    #[serde(default)]
    placement: PlacementMode,
    #[serde(default)]
    split_direction: SplitDirection,
    #[serde(default)]
    split_side: SplitSide,
    #[serde(default)]
    anchor_block: Option<String>,
    #[serde(default)]
    window_id: Option<String>,
    #[serde(default)]
    window_label: Option<String>,
    #[serde(default)]
    ratio: Option<f64>,
    #[serde(default)]
    focus: bool,
    #[serde(default)]
    initial_kind: Option<String>,
    #[serde(default)]
    initial_body: Option<String>,
    #[serde(default)]
    remind_after_ms: Option<i64>,
    #[serde(default)]
    no_remind: bool,
    #[serde(default)]
    reply_delivery: ReplyDelivery,
    #[serde(default)]
    from_operator: bool,
    #[serde(default = "default_settle_ms")]
    settle_ms: u64,
}

#[derive(Debug, Deserialize)]
struct HandoffParams {
    replace_incarnation_id: IncarnationId,
    #[serde(flatten)]
    start: StartParams,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum LaunchBackend {
    Named(String),
    Pinned { kind: String, executable: String },
}

impl LaunchBackend {
    fn kind(&self) -> &str {
        match self {
            Self::Named(kind) | Self::Pinned { kind, .. } => kind,
        }
    }

    fn program(&self) -> &str {
        match self {
            Self::Named(kind) => kind,
            Self::Pinned { executable, .. } => executable,
        }
    }
}

fn default_backend() -> LaunchBackend {
    LaunchBackend::Named("codex".into())
}

const fn default_readiness_timeout_ms() -> u64 {
    5_000
}

const fn default_settle_ms() -> u64 {
    500
}

#[derive(Debug, Default, Deserialize)]
struct AdoptParams {
    name: Option<String>,
    #[serde(default)]
    backend: Option<String>,
    #[serde(default)]
    rex_session_id: Option<String>,
    #[serde(default)]
    rex_block_id: Option<String>,
    #[serde(default)]
    logical_id: Option<AgentId>,
    #[serde(default)]
    parentless: bool,
    #[serde(default)]
    parent_id: Option<AgentId>,
}

#[derive(Debug, Deserialize)]
struct RenameParams {
    #[serde(default)]
    target: Option<String>,
    new_name: String,
}

#[derive(Debug, Deserialize)]
struct SessionReportParams {
    native_session_id: String,
    expected: Option<crate::store::ExpectedSession>,
    #[serde(default = "default_unknown_backend")]
    backend: String,
    #[serde(default)]
    rex_session_id: Option<String>,
    #[serde(default)]
    rex_block_id: Option<String>,
}

fn default_unknown_backend() -> String {
    "unknown".into()
}

#[derive(Debug, Deserialize, Default)]
#[allow(clippy::struct_excessive_bools)]
struct WhoParams {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    rex_block_id: Option<String>,
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    incarnation_id: Option<IncarnationId>,
    #[serde(default)]
    all: bool,
    #[serde(default)]
    history: bool,
    #[serde(default)]
    resolve: bool,
    #[serde(default)]
    refresh: bool,
}

#[derive(Debug, Deserialize)]
struct NameInfoParams {
    name: String,
}

#[derive(Debug, Deserialize, Default)]
struct AttributionParams {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    rex_block_id: Option<String>,
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    incarnation_id: Option<IncarnationId>,
    #[serde(default)]
    refresh: bool,
}

#[derive(Debug, Deserialize, Default)]
struct ReportParams {
    #[serde(default)]
    live: bool,
    #[serde(default)]
    active: bool,
}

#[derive(Debug, Deserialize)]
struct NoticeParams {
    body: String,
}

#[derive(Debug, Deserialize)]
struct TellParams {
    #[serde(default)]
    recipient: Option<String>,
    #[serde(default)]
    recipient_id: Option<AgentId>,
    #[serde(default)]
    host: Option<String>,
    body: String,
    #[serde(default)]
    from_operator: bool,
    #[serde(default)]
    due_in_ms: Option<i64>,
    #[serde(default)]
    due_at_ms: Option<i64>,
    #[serde(default)]
    every_ms: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
struct ScheduleListParams {
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    all: bool,
}

#[derive(Debug, Deserialize)]
struct ScheduleCancelParams {
    #[serde(default)]
    schedule_id: Option<ScheduleId>,
    #[serde(default)]
    delivery_id: Option<DeliveryId>,
    reason: String,
}

#[derive(Debug, Deserialize, Default)]
struct ClearParams {
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    incarnation_id: Option<IncarnationId>,
}

#[derive(Debug, Deserialize)]
struct RenewParams {
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    incarnation_id: Option<IncarnationId>,
    prepare_prompt: String,
    resume_prompt: String,
    on_timeout: TimeoutDisposition,
    #[serde(default = "default_renew_prepare_timeout_ms")]
    prepare_timeout_ms: i64,
    #[serde(default)]
    due_in_ms: Option<i64>,
    #[serde(default)]
    due_at_ms: Option<i64>,
    #[serde(default)]
    every_ms: Option<i64>,
}

const fn default_renew_prepare_timeout_ms() -> i64 {
    15 * 60 * 1000
}

#[derive(Debug, Deserialize)]
struct RenewCancelParams {
    renew_id: RenewId,
    reason: String,
}

#[derive(Debug, Deserialize)]
struct AskParams {
    #[serde(default)]
    recipient: Option<String>,
    #[serde(default)]
    recipient_id: Option<AgentId>,
    #[serde(default)]
    host: Option<String>,
    body: String,
    #[serde(default)]
    remind_after_ms: Option<i64>,
    #[serde(default)]
    no_remind: bool,
    #[serde(default)]
    reply_delivery: ReplyDelivery,
    #[serde(default)]
    from_operator: bool,
}

#[derive(Debug, Deserialize)]
struct WaiterRegisterParams {
    #[serde(default)]
    persistent: bool,
    name: String,
    #[serde(default)]
    parentless: bool,
    #[serde(default)]
    parent_id: Option<AgentId>,
}

#[derive(Debug, Deserialize, Default)]
struct WaiterRetireParams {
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    logical_id: Option<AgentId>,
}

#[derive(Debug, Deserialize)]
struct RepliesClaimParams {
    ask_id: MessageId,
}

#[derive(Debug, Deserialize)]
struct RepliesPollParams {
    ask_id: MessageId,
    after: i64,
    #[serde(default)]
    lease_id: Option<LeaseId>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

/// Result of validating and immediately executing `replies.poll`.
#[derive(Debug, Clone)]
pub struct PreparedRepliesPoll {
    pub result: AskPullPollResult,
    pub caller_id: AgentId,
    pub ask_id: MessageId,
    pub after: i64,
    pub lease_id: Option<LeaseId>,
    pub timeout_ms: u64,
}

#[derive(Debug, Deserialize)]
struct RepliesAckParams {
    ask_id: MessageId,
    message_id: MessageId,
    #[serde(rename = "lease_id")]
    lease: LeaseId,
}

#[derive(Debug, Deserialize)]
struct InboxClaimParams {
    agent_id: AgentId,
}

#[derive(Debug, Deserialize)]
pub struct InboxAckParams {
    pub delivery_id: DeliveryId,
}

#[derive(Debug, Deserialize)]
struct ReplyParams {
    ask_id: MessageId,
    #[serde(default)]
    progress: bool,
    #[serde(default)]
    r#final: bool,
    body: String,
}

#[derive(Debug, Deserialize)]
struct AskIdParams {
    ask_id: MessageId,
}

#[derive(Debug, Deserialize, Default)]
struct PendingParams {
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    mine: bool,
}

#[derive(Debug, Deserialize)]
struct SnoozeParams {
    ask_id: MessageId,
    #[serde(default)]
    duration_ms: Option<i64>,
    #[serde(default)]
    until_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct ReminderIntervalParams {
    ask_id: MessageId,
    every_ms: i64,
}

#[derive(Debug, Deserialize)]
struct CancelParams {
    ask_id: MessageId,
    reason: String,
}

#[derive(Debug, Deserialize)]
struct RetireParams {
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    agent_id: Option<AgentId>,
    #[serde(default)]
    incarnation_id: Option<IncarnationId>,
    #[serde(default)]
    close_block: bool,
    #[serde(default)]
    if_idle: bool,
}

#[derive(Debug, Deserialize, Default)]
struct NoticesParams {
    #[serde(default = "default_notices_limit")]
    limit: usize,
}

const fn default_notices_limit() -> usize {
    50
}

/// Receipt returned for message delivery operations.
#[derive(Debug, Clone, Serialize)]
pub struct DeliveryReceipt {
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub recipient_agent_id: AgentId,
    pub recipient_name: String,
    pub outcome: DeliveryOutcome,
    pub submission_evidence: SubmissionEvidence,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hold_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Core Crest service coordinating SQLite state transitions for `crestd`.
#[derive(Debug)]
pub struct CrestService {
    store: Store,
    observe_timeout: Duration,
    workspace_trust_enabled: bool,
}

/// Block and single-pane default window label repair emitted by snapshot reconciliation
/// or post-handoff predecessor disambiguation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelRepair {
    pub session_id: String,
    pub block_id: String,
    pub block_label: String,
    pub window_label: String,
    pub only_if_block_label: Option<String>,
    pub replaceable_window_labels: Vec<String>,
    pub rex_instance_id: Option<String>,
}

impl CrestService {
    pub(crate) fn rex_instance(&self, id: IncarnationId) -> Result<String, RexError> {
        self.store.rex_instance(id)
            .map_err(|e| RexError::Unavailable(format!("could not read Rex binding {id}: {e}")))?
            .filter(|s| !s.is_empty())
            .ok_or_else(|| RexError::Unavailable(format!("incarnation {id} has no verified Rex instance. Refresh and re-adopt the running program.")))
    }

    /// Create a service instance owning `store`.
    #[must_use]
    pub const fn new(store: Store, observe_timeout: Duration) -> Self {
        Self {
            store,
            observe_timeout,
            workspace_trust_enabled: true,
        }
    }

    /// Enable or disable host workspace-trust preparation during `start`/`handoff`.
    pub const fn set_workspace_trust_enabled(&mut self, enabled: bool) {
        self.workspace_trust_enabled = enabled;
    }

    /// Configured OSC 7501 submission observation window.
    #[must_use]
    pub const fn observe_timeout(&self) -> Duration {
        self.observe_timeout
    }

    /// Run startup recovery on the underlying store.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn startup_recover(&mut self) -> Result<(), StoreError> {
        let _ = self.store.recover(Store::now_ms())?;
        Ok(())
    }

    /// Return whether `method` mutates durable state and participates in idempotency.
    #[must_use]
    pub fn is_mutating(method: &str) -> bool {
        !matches!(
            method,
            "who"
                | "whoami"
                | "name_info"
                | "attribution"
                | "report"
                | "ask_info"
                | "pending"
                | "notices"
                | "schedule_list"
                | "replies_poll"
                | "replies.poll"
                | "inbox_claim"
                | "inbox.claim"
                | "peer_list"
                | "peer_rename"
                | "peer.hello"
        )
    }

    /// Begin outcome-aware idempotency check for `req`.
    ///
    /// Returns `Some(Ok(cached))` on replay, `Some(Err(..))` on conflict/in-flight/unknown,
    /// or `None` when execution should proceed.
    pub fn begin_idempotency(
        &mut self,
        req: &RpcRequest,
        now_ms: i64,
    ) -> Option<Result<Value, ServiceError>> {
        if !Self::is_mutating(&req.method) {
            return None;
        }
        let key = req.idempotency_key.as_deref()?;
        let fingerprint = |caller: &CallerContext| {
            serde_json::json!({
                "method": req.method,
                "caller": caller,
                "params": req.params,
            })
            .to_string()
        };
        let mut check =
            self.store
                .begin_idempotency(key, &req.method, &fingerprint(&req.caller), now_ms);
        // Earlier daemons added the recorded Rex session before computing
        // the fingerprint. Only a settled mismatch may need that exact form.
        if matches!(check, Ok(IdempotencyCheck::Mismatch { .. }))
            && req.caller.rex_session_id.is_none()
            && req.caller.rex_block_id.is_some()
        {
            let mut legacy = req.caller.clone();
            self.complete_caller_seat(&mut legacy);
            if legacy.rex_session_id.is_some() {
                check =
                    self.store
                        .begin_idempotency(key, &req.method, &fingerprint(&legacy), now_ms);
            }
        }
        match check {
            Ok(IdempotencyCheck::New | IdempotencyCheck::RetryAllowed) => None,
            Ok(IdempotencyCheck::Replay(val)) => Some(Ok(val)),
            Ok(IdempotencyCheck::Mismatch { prior_outcome }) => Some(Err(ServiceError::Invalid {
                code: "idempotency_conflict",
                message: format!(
                    "idempotency key `{key}` already settled ({prior_outcome}) for a different request; use a new key for a different request"
                ),
            })),
            Ok(IdempotencyCheck::InFlight) => Some(Err(ServiceError::Invalid {
                code: "idempotency_in_flight",
                message: format!(
                    "idempotency key `{key}` has an operation in_flight; wait, then repeat the identical request with the same key"
                ),
            })),
            Ok(IdempotencyCheck::Unknown) => Some(Err(ServiceError::Invalid {
                code: "idempotency_unknown",
                message: format!(
                    "idempotency key `{key}` has prior outcome `unknown`; inspect notices before retrying"
                ),
            })),
            Err(err) => Some(Err(err.into())),
        }
    }

    /// Finalize the idempotency record after `req` settles.
    pub fn finish_idempotency(&mut self, req: &RpcRequest, res: &Result<Value, ServiceError>) {
        if !Self::is_mutating(&req.method) {
            return;
        }
        let Some(key) = req.idempotency_key.as_deref() else {
            return;
        };
        match res {
            Ok(val) => {
                let _ = self.store.finish_idempotency(key, "succeeded", val);
            }
            Err(err) => {
                let outcome = match err.code() {
                    "rex_unavailable" | "rex_malformed" | "unknown_outcome"
                    | "unverified_launch" | "readiness_timeout" => "unknown",
                    "agent_not_ready" if matches!(req.method.as_str(), "start" | "handoff") => {
                        "unknown"
                    }
                    _ => "failed",
                };
                let body = json!({ "code": err.code(), "message": err.to_string() });
                let _ = self.store.finish_idempotency(key, outcome, &body);
            }
        }
    }

    /// Handle synchronous DB-only RPC methods immediately; return `None` for async Rex methods.
    pub fn try_handle_sync(
        &mut self,
        req: &RpcRequest,
        now_ms: i64,
    ) -> Option<Result<Value, ServiceError>> {
        match req.method.as_str() {
            "whoami" => Some(self.handle_whoami(&req.caller)),
            "name_info" => Some(self.handle_name_info(&req.params)),
            "attribution" => {
                let p: AttributionParams = match parse_params_or_default(&req.params) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
                if p.refresh {
                    None
                } else {
                    Some(self.finish_attribution(&req.caller, &req.params))
                }
            }
            "report" => {
                let p: ReportParams = match parse_params_or_default(&req.params) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
                if p.live {
                    None
                } else {
                    Some(self.finish_report(p.active, None, now_ms))
                }
            }
            "notice" => Some(self.handle_notice(&req.caller, &req.params, now_ms)),
            "ask_info" => Some(self.handle_ask_info(&req.params)),
            "pending" => Some(self.handle_pending(&req.caller, &req.params)),
            "reminder_snooze" => {
                Some(self.handle_reminder_snooze(&req.caller, &req.params, now_ms))
            }
            "reminder_interval" => {
                Some(self.handle_reminder_interval(&req.caller, &req.params, now_ms))
            }
            "reminder_disable" => {
                Some(self.handle_reminder_disable(&req.caller, &req.params, now_ms))
            }
            "notices" => Some(self.handle_notices(&req.params)),
            "schedule_list" => Some(self.handle_schedule_list(&req.params)),
            "schedule_cancel" => {
                Some(self.handle_schedule_cancel(&req.caller, &req.params, now_ms))
            }
            "renew_cancel" => Some(self.handle_renew_cancel(&req.caller, &req.params, now_ms)),
            "waiter_register" => Some(self.handle_waiter_register(&req.params, now_ms)),
            "peer_rename" => Some(self.handle_peer_rename(&req.params, now_ms)),
            "peer.hello" => Some(self.handle_peer_hello()),
            "peer.register" => Some(self.handle_peer_register(&req.params, now_ms)),
            "replies_claim" => Some(self.handle_replies_claim(&req.caller, &req.params, now_ms)),
            "replies_ack" => Some(self.handle_replies_ack(&req.caller, &req.params, now_ms)),
            "session_report" | "renew" | "clear" | "who" | "recover" | "adopt" | "start"
            | "handoff" | "rename" | "tell" | "ask" | "reply" | "cancel" | "retire"
            | "waiter_retire" | "replies_poll" | "replies.poll" | "inbox_claim" | "inbox.claim"
            | "peer_add" | "peer_list" | "peer_remove" | "peer.tell" | "peer.ask"
            | "peer.reply" | "peer.cancel" => None,
            other => Some(Err(ServiceError::Invalid {
                code: "unknown_method",
                message: format!("unknown Crest method `{other}`"),
            })),
        }
    }

    /// Reconcile SQLite incarnations against a live Rex snapshot and return label repairs.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn reconcile_snapshot(
        &mut self,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<Vec<LabelRepair>, ServiceError> {
        let live = self.store.reconcile_with_snapshot(snapshot, now_ms)?;
        let mut repairs = Vec::new();
        for rec in live {
            if let (Some(sess), Some(blk)) = (rec.rex_session_id, rec.rex_block_id)
                && let Some(obs) = snapshot.find_block(&sess, &blk)
                && !obs.is_remote_host(snapshot.host_id.as_deref())
                && (is_default_rex_label(&obs.label)
                    || (obs.label == rec.public_name
                        && obs.window_block_count == 1
                        && obs
                            .window_label
                            .as_deref()
                            .is_some_and(is_default_rex_window_label)))
            {
                let only_if_block_label =
                    (obs.label == rec.public_name).then(|| rec.public_name.clone());
                let window_label = rec.public_name.clone();
                repairs.push(LabelRepair {
                    session_id: sess,
                    block_id: blk,
                    block_label: rec.public_name,
                    window_label,
                    only_if_block_label,
                    replaceable_window_labels: Vec::new(),
                    rex_instance_id: None,
                });
            }
        }
        Ok(repairs)
    }

    /// Return whether `who` needs a live Rex snapshot (`true` for `--refresh` or fleet listings).
    #[must_use]
    pub fn who_needs_snapshot(params: &Value) -> bool {
        let Ok(p) = parse_params_or_default::<WhoParams>(params) else {
            return false;
        };
        if p.history || p.resolve {
            return false;
        }
        p.refresh
            || (p.agent_id.is_none() && p.incarnation_id.is_none() && p.rex_block_id.is_none())
    }

    /// Complete a `who` request after any optional snapshot reconciliation.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on invalid selector combinations or lookup failure.
    pub fn finish_who(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: WhoParams = parse_params_or_default(params)?;
        if usize::from(p.history) + usize::from(p.resolve) + usize::from(p.refresh) > 1 {
            return Err(ServiceError::Invalid {
                code: "conflicting_flags",
                message: "--history, --resolve, and --refresh are mutually exclusive".into(),
            });
        }
        let selector_count = usize::from(p.name.is_some())
            + usize::from(p.rex_block_id.is_some())
            + usize::from(p.agent_id.is_some())
            + usize::from(p.incarnation_id.is_some());

        if p.history {
            let (Some(name), 1) = (p.name.as_deref(), selector_count) else {
                return Err(ServiceError::Invalid {
                    code: "invalid_params",
                    message: "who --history requires exactly one alias".into(),
                });
            };
            let info = self.store.name_info(name, true)?;
            return Ok(serde_json::to_value(info).unwrap_or(Value::Null));
        }
        if p.resolve {
            let (Some(name), 1) = (p.name.as_deref(), selector_count) else {
                return Err(ServiceError::Invalid {
                    code: "invalid_params",
                    message: "who --resolve requires exactly one alias".into(),
                });
            };
            let resolved = self.store.resolve_name_continue(name)?;
            return Ok(serde_json::to_value(resolved).unwrap_or(Value::Null));
        }

        if let Some(inc_id) = p.incarnation_id {
            if selector_count > 1 {
                return Err(ServiceError::Invalid {
                    code: "conflicting_selectors",
                    message: "specify at most one identity selector; pass exactly one".into(),
                });
            }
            let rec = self.store.resolve_by_incarnation_id(inc_id)?;
            return Ok(serde_json::to_value(rec).unwrap_or(Value::Null));
        }
        if let Some(agent_id) = p.agent_id {
            if selector_count > 1 {
                return Err(ServiceError::Invalid {
                    code: "conflicting_selectors",
                    message: "specify at most one identity selector; pass exactly one".into(),
                });
            }
            let rec = self.store.resolve_by_id(agent_id, false)?;
            return Ok(serde_json::to_value(rec).unwrap_or(Value::Null));
        }
        if let Some(blk) = p.rex_block_id.as_deref() {
            if selector_count > 1 {
                return Err(ServiceError::Invalid {
                    code: "conflicting_selectors",
                    message: "specify at most one identity selector; pass exactly one".into(),
                });
            }
            let rec = self.store.resolve_ready_by_block(None, blk)?;
            return Ok(serde_json::to_value(rec).unwrap_or(Value::Null));
        }

        let mut agents = self.store.list_agents(p.all)?;
        if let Some(name) = p.name {
            agents.retain(|a| a.public_name == name);
        }
        Ok(json!({ "agents": agents }))
    }

    /// Complete an `attribution` request.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if the selector is invalid or the incarnation is absent.
    pub fn finish_attribution(
        &self,
        caller: &CallerContext,
        params: &Value,
    ) -> Result<Value, ServiceError> {
        let p: AttributionParams = parse_params_or_default(params)?;
        let selector_count = usize::from(p.name.is_some())
            + usize::from(p.rex_block_id.is_some())
            + usize::from(p.agent_id.is_some())
            + usize::from(p.incarnation_id.is_some());
        if selector_count > 1 {
            return Err(ServiceError::Invalid {
                code: "conflicting_selectors",
                message: "attribution accepts at most one target selector; pass exactly one".into(),
            });
        }
        let inc_id = if let Some(id) = p.incarnation_id {
            id
        } else {
            let rec = if let Some(name) = p.name.as_deref() {
                self.store.resolve_ready_by_name(name)?
            } else if let Some(agent_id) = p.agent_id {
                self.store.resolve_by_id(agent_id, false)?
            } else if let Some(blk) = p.rex_block_id.as_deref() {
                self.store.resolve_ready_by_block(None, blk)?
            } else {
                self.resolve_required_caller(caller)?
            };
            rec.incarnation_id.ok_or_else(|| {
                ServiceError::Store(StoreError::NotFound(format!(
                    "agent `{}` has no incarnation",
                    rec.public_name
                )))
            })?
        };
        let evidence = self.store.attribution_evidence(inc_id)?;
        Ok(serde_json::to_value(evidence).unwrap_or(Value::Null))
    }

    /// Complete a `report` request.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn finish_report(
        &self,
        active: bool,
        snapshot: Option<&RexSnapshot>,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        self.finish_report_with_cache(active, snapshot, None, now_ms)
    }

    /// Format a `report` payload, optionally filling `live_osc_state` and `cached_live_at_ms`
    /// from the daemon's last background snapshot when `snapshot` is `None`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn finish_report_with_cache(
        &self,
        active: bool,
        snapshot: Option<&RexSnapshot>,
        cached: Option<(i64, &RexSnapshot)>,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let osc_source = snapshot.or_else(|| cached.map(|(_, snap)| snap));
        let mut report = self.store.fleet_report(active, osc_source, now_ms)?;
        report.cached_live_at_ms = snapshot
            .map(|_| now_ms)
            .or_else(|| cached.map(|(ts, _)| ts));
        let mut value = serde_json::to_value(report).unwrap_or(Value::Null);
        value["rex_observed"] = json!(snapshot.is_some());
        // Unclaimed seats matter after a crash. Report identifiers and labels only.
        if let Some(snapshot) = snapshot {
            value["rex_api_revision"] = json!(crate::rex::REX_API_REVISION);
            value["rex_instance_id"] = json!(snapshot.instance_id);
            value["rex_sessions"] = json!(snapshot.sessions);
            value["rex_seats"] = json!(
                snapshot
                    .blocks
                    .iter()
                    .map(|b| json!({
                        "session_id": b.session_id,
                        "block_id": b.block_id,
                        "label": b.label,
                    }))
                    .collect::<Vec<_>>()
            );
        }
        Ok(value)
    }

    /// Execute the durable part of `recover` before taking a Rex snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn begin_recover(&mut self, now_ms: i64) -> Result<RecoveryReport, ServiceError> {
        Ok(self.store.recover(now_ms)?)
    }

    /// Format the final `recover` response payload.
    #[must_use]
    pub fn finish_recover(&self, report: RecoveryReport, rex_reconciled: bool) -> Value {
        json!({
            "recovery": report,
            "rex_reconciled": rex_reconciled,
        })
    }

    /// Validate `start` parameters against a fresh snapshot and persist `submitted` launch intent.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on validation, trust error, seat/alias conflict, or SQLite failure.
    pub fn prepare_start_with_snapshot(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<PreparedStart, ServiceError> {
        let p: StartParams = parse_params(params)?;
        self.prepare_launch_common(caller, p, None, snapshot, now_ms)
    }

    /// Validate `handoff` parameters against a fresh snapshot and persist `submitted` launch intent.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if predecessor is not `Ready` or launch validation fails.
    pub fn prepare_handoff_with_snapshot(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<PreparedStart, ServiceError> {
        let p: HandoffParams = parse_params(params)?;
        let pred = self
            .store
            .resolve_by_incarnation_id(p.replace_incarnation_id)?;
        if pred.incarnation_state != Some(IncarnationState::Ready) {
            return Err(ServiceError::Invalid {
                code: "handoff_not_ready",
                message: format!(
                    "predecessor incarnation {} is `{:?}`, expected `ready`; continue the identity with `crest start --name` or `crest adopt` instead",
                    p.replace_incarnation_id, pred.incarnation_state
                ),
            });
        }
        let mut start_p = p.start;
        if start_p.name.is_none() {
            start_p.name = Some(pred.public_name);
        }
        start_p.logical_id = Some(pred.agent_id);
        self.prepare_launch_common(
            caller,
            start_p,
            Some(p.replace_incarnation_id),
            snapshot,
            now_ms,
        )
    }

    fn prepare_launch_common(
        &mut self,
        caller: &CallerContext,
        p: StartParams,
        supersedes: Option<IncarnationId>,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<PreparedStart, ServiceError> {
        validate_launch_params(&p)?;
        let caller = &caller_with_snapshot_session(caller, snapshot);

        let initial_message = self.parse_initial_message(caller, &p)?;
        let session_id = resolve_target_rex_session(
            p.rex_session_id.as_deref(),
            caller.rex_session_id.as_deref(),
            snapshot,
        )?;
        let parent_agent_id = if p.parentless {
            None
        } else if let Some(pid) = p.parent_id {
            Some(pid)
        } else {
            self.resolve_optional_caller_id(caller)?
        };
        let public_name =
            self.resolve_or_derive_name(p.name.clone(), &p.cwd, &format!("{session_id}-new"))?;

        let (placement, has_placed_blocks) =
            resolve_spawn_placement(caller, &p, &session_id, &public_name, snapshot);

        if self.workspace_trust_enabled {
            workspace_trust::prepare_workspace_trust(p.backend.kind(), &p.cwd).map_err(|err| {
                ServiceError::Invalid {
                    code: "workspace_trust_failed",
                    message: format!("failed preparing workspace trust: {err}"),
                }
            })?;
        }
        let effective_args = if self.workspace_trust_enabled {
            workspace_trust::effective_launch_args(p.backend.kind(), &p.cwd, &p.args)
        } else {
            p.args.clone()
        };

        let pending_placeholder = format!("pending:{public_name}:{now_ms}");
        let launch = self.store.declare_launch(LaunchSpec {
            kind: if supersedes.is_some() {
                "handoff"
            } else {
                "start"
            },
            public_name: &public_name,
            home_cwd: &p.cwd,
            parent_agent_id,
            parentless: p.parentless,
            logical_id: p.logical_id,
            supersedes_incarnation_id: supersedes,
            rex_instance_id: &snapshot.instance_id,
            rex_session_id: &session_id,
            rex_block_id: &pending_placeholder,
            backend_kind: p.backend.kind(),
            backend_args: &p.args,
            requested_model: p.requested_model.as_deref(),
            requested_provider: p.requested_provider.as_deref(),
            requested_effort: p.requested_effort.as_deref(),
            bound_foreground_pid: None,
            now_ms,
        })?;
        self.store
            .mark_operation_submitted(launch.operation_id, now_ms)?;

        let mut command = Vec::with_capacity(1 + effective_args.len());
        let mut environment = p
            .environment
            .iter()
            .filter_map(|s| s.split_once('='))
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect::<std::collections::BTreeMap<_, _>>();
        if p.backend.kind() == "agy" {
            // Pin reports to this launch, even if a later registration reuses the block.
            environment.insert(
                "CREST_INCARNATION_ID".into(),
                launch.incarnation_id.to_string(),
            );
        }
        command.push(p.backend.program().to_owned());
        command.extend(effective_args);

        Ok(PreparedStart {
            launch,
            terminal: TerminalLaunch {
                session_id,
                placement,
                has_placed_blocks,
                label: public_name,
                cwd: p.cwd,
                command,
                environment,
                key: launch.rex_key,
            },
            backend: p.backend.kind().to_owned(),
            wait_ready: p
                .wait_ready
                .then(|| Duration::from_millis(p.readiness_timeout_ms)),
            initial_message,
        })
    }

    fn parse_initial_message(
        &self,
        caller: &CallerContext,
        p: &StartParams,
    ) -> Result<Option<InitialMessageIntent>, ServiceError> {
        let Some(kind_str) = p.initial_kind.as_deref() else {
            return Ok(None);
        };
        let kind = match kind_str {
            "tell" => MessageKind::Tell,
            "ask" => MessageKind::Ask,
            other => {
                return Err(ServiceError::Invalid {
                    code: "invalid_params",
                    message: format!("invalid initial message kind `{other}`"),
                });
            }
        };
        let body = p
            .initial_body
            .clone()
            .ok_or_else(|| ServiceError::Invalid {
                code: "missing_body",
                message: "--tell/--ask requires a message body (--body, --file, or --stdin)".into(),
            })?;
        if kind == MessageKind::Ask && p.from_operator {
            return Err(ServiceError::Invalid {
                code: "sender_required",
                message: "start --ask cannot use --from-operator; asks require an agent sender"
                    .into(),
            });
        }
        let sender = if kind == MessageKind::Ask {
            let rec = self.resolve_required_caller(caller)?;
            if p.reply_delivery == ReplyDelivery::Pull
                && rec.delivery_transport == DeliveryTransport::SocketInbox
            {
                return Err(ServiceError::Invalid {
                    code: "invalid_reply_delivery",
                    message: "socket_inbox agents cannot request --reply-delivery pull".into(),
                });
            }
            Some(rec)
        } else if p.from_operator {
            None
        } else {
            self.resolve_optional_caller(caller)?
        };
        let sender_name = sender
            .as_ref()
            .map_or_else(|| "operator".to_string(), |a| a.public_name.clone());
        let remind_interval_ms = if kind == MessageKind::Ask && !p.no_remind {
            Some(
                p.remind_after_ms
                    .unwrap_or(DEFAULT_REMIND_INTERVAL_MS)
                    .max(1),
            )
        } else {
            None
        };
        Ok(Some(InitialMessageIntent {
            kind,
            sender_agent_id: sender.map(|a| a.agent_id),
            sender_name,
            body,
            remind_interval_ms,
            reply_delivery: p.reply_delivery,
            settle_ms: p.settle_ms,
        }))
    }

    /// Commit a failed or unknown `start` when Rex spawn fails.
    #[must_use]
    pub fn fail_start_on_spawn_error(
        &mut self,
        prepared: &PreparedStart,
        err: RexError,
        now_ms: i64,
    ) -> ServiceError {
        if let RexError::Rejected { ref message, .. } = err {
            let _ = self.store.commit_launch_outcome(
                prepared.launch,
                OperationOutcome::Rejected,
                IncarnationState::Failed,
                None,
                message,
                now_ms,
            );
            ServiceError::Invalid {
                code: "rex_rejected",
                message: message.clone(),
            }
        } else {
            let _ = self.store.commit_launch_outcome(
                prepared.launch,
                OperationOutcome::Unknown,
                IncarnationState::Unknown,
                match &err {
                    RexError::UnverifiedLaunch { block_id, .. } => Some(block_id.as_str()),
                    _ => None,
                },
                &err.to_string(),
                now_ms,
            );
            err.into()
        }
    }

    /// Fail `start` if OSC 7501 is still `blocked` at the readiness deadline.
    #[must_use]
    pub fn fail_start_blocked(
        &mut self,
        prepared: &PreparedStart,
        block_id: &str,
        now_ms: i64,
    ) -> ServiceError {
        let message = format!(
            "Rex block ({}, {block_id}) remained `blocked` at the readiness deadline. Resolve it in Rex, then run `crest adopt --logical-id {} --rex-session {} --rex-block {block_id}`",
            prepared.terminal.session_id, prepared.launch.agent_id, prepared.terminal.session_id
        );
        let _ = self.store.commit_launch_outcome(
            prepared.launch,
            OperationOutcome::Rejected,
            IncarnationState::Failed,
            Some(block_id),
            &message,
            now_ms,
        );
        ServiceError::Invalid {
            code: "agent_not_ready",
            message,
        }
    }

    /// Commit an unknown `start` when `wait_ready` times out after block creation.
    #[must_use]
    pub fn fail_start_readiness_timeout(
        &mut self,
        prepared: &PreparedStart,
        block_id: &str,
        timeout: Duration,
        now_ms: i64,
    ) -> ServiceError {
        let message = format!(
            "Rex block ({}, {block_id}) did not report OSC 7501 readiness within {timeout:?}. Inspect the existing terminal for a startup prompt or hook review before adopting it. Do not launch a duplicate.",
            prepared.terminal.session_id
        );
        let _ = self.store.commit_launch_outcome(
            prepared.launch,
            OperationOutcome::Unknown,
            IncarnationState::Unknown,
            Some(block_id),
            &message,
            now_ms,
        );
        ServiceError::Invalid {
            code: "readiness_timeout",
            message,
        }
    }

    /// Commit a successful `start` / `handoff` launch as `ready`, and persist any initial message before settle.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn commit_start_ready(
        &mut self,
        prepared: &PreparedStart,
        block_id: &str,
        now_ms: i64,
    ) -> Result<(Value, InitialStartDelivery, Vec<LabelRepair>), ServiceError> {
        test_fault::pause("start_after_response_before_commit");
        let (superseded, queued_initial) = if let Some(init) = &prepared.initial_message {
            let (sup, queued) = self.store.commit_launch_ready_and_initial_message(
                prepared.launch,
                block_id,
                now_ms,
                init.kind,
                init.sender_agent_id,
                &init.body,
                init.remind_interval_ms,
                init.reply_delivery,
                |msg_id| {
                    if init.kind == MessageKind::Ask {
                        envelope::render_ask(&init.sender_name, &msg_id.to_string(), &init.body)
                    } else {
                        envelope::render_tell(&init.sender_name, &msg_id.to_string(), &init.body)
                    }
                    .map_err(|e| e.to_string())
                },
            )?;
            (sup, Some((queued, init.settle_ms)))
        } else {
            let sup = self
                .store
                .commit_launch_ready(prepared.launch, block_id, now_ms)?;
            (sup, None)
        };
        let repairs = self.build_superseded_label_repairs(&superseded);

        let initial_delivery = if let Some((queued, settle_ms)) = queued_initial {
            let item = self.load_queued_or_err(queued.delivery_id)?;
            Some((item, prepared.terminal.label.clone(), settle_ms))
        } else {
            None
        };

        let shared_cwd_agents = self
            .store
            .list_live_agents_sharing_cwd(&prepared.terminal.cwd, prepared.launch.agent_id)?;
        let mut start_json = json!({
            "agent_id": prepared.launch.agent_id,
            "incarnation_id": prepared.launch.incarnation_id,
            "operation_id": prepared.launch.operation_id,
            "public_name": prepared.terminal.label,
            "home_cwd": prepared.terminal.cwd,
            "rex_session_id": prepared.terminal.session_id,
            "rex_block_id": block_id,
            "backend_kind": prepared.backend,
            "state": IncarnationState::Ready,
            "start_outcome": "succeeded",
        });
        if let Value::Object(ref mut map) = start_json {
            if let Some(pred) = superseded.first() {
                map.insert(
                    "superseded_incarnation_id".into(),
                    json!(pred.incarnation_id),
                );
                if !pred.rex_block_id.starts_with("pending:") {
                    map.insert("superseded_rex_block_id".into(), json!(pred.rex_block_id));
                }
            }
            if !shared_cwd_agents.is_empty() {
                map.insert(
                    "shared_cwd_agents".into(),
                    serde_json::to_value(&shared_cwd_agents).unwrap_or(Value::Null),
                );
            }
        }
        Ok((start_json, initial_delivery, repairs))
    }

    /// Attach `initial_message` receipt onto a committed `start` / `handoff` response.
    #[must_use]
    pub fn attach_start_initial_receipt(mut start_json: Value, receipt: &DeliveryReceipt) -> Value {
        if let Value::Object(ref mut map) = start_json {
            map.insert(
                "initial_message".into(),
                serde_json::to_value(receipt).unwrap_or(Value::Null),
            );
        }
        start_json
    }

    /// Validate `adopt` against a fresh snapshot and either commit immediately or stage `SetBlockLabel`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on missing seat, label conflict, alias conflict, or SQLite failure.
    pub fn prepare_adopt_with_snapshot(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<PreparedAdopt, ServiceError> {
        let p: AdoptParams = parse_params(params)?;
        let target = caller.target_seat(p.rex_session_id.clone(), p.rex_block_id.clone());
        let target = caller_with_snapshot_session(&target, snapshot);
        if p.parentless && p.parent_id.is_some() {
            return Err(ServiceError::Invalid {
                code: "conflicting_parent",
                message: "specify either --parentless or --parent-id, not both".into(),
            });
        }
        let block_id = target.rex_block_id.ok_or_else(|| ServiceError::Invalid {
            code: "missing_rex_seat",
            message: "run inside Rex or use `crest adopt --rex-session SID --rex-block BID` for an existing block".into(),
        })?;
        let session_id = target.rex_session_id.ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "no live Rex block `{block_id}`. Check `rex ls`."
            )))
        })?;

        let block = snapshot.find_block(&session_id, &block_id).ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "Rex block ({session_id}, {block_id}) not found"
            )))
        })?;
        self.adopt_block(
            &snapshot.instance_id,
            snapshot.host_id.as_deref(),
            block,
            p,
            now_ms,
        )
    }

    fn validate_adopt_block(
        local_host_id: Option<&str>,
        block: &BlockObservation,
    ) -> Result<(), ServiceError> {
        let session_id = &block.session_id;
        let block_id = &block.block_id;
        if block.is_remote_host(local_host_id) {
            return Err(ServiceError::Invalid {
                code: "remote_host_block",
                message: format!(
                    "Rex block ({session_id}, {block_id}) runs on a remote host (host_id={:?}, host={:?}); adopt it from the `crestd` running on that host",
                    block.host_id, block.host
                ),
            });
        }
        if block.creator_name != crate::rex::REX_TERMINAL_CREATOR {
            return Err(ServiceError::Invalid {
                code: "non_terminal_block",
                message: format!(
                    "Rex block ({session_id}, {block_id}) has creator `{}`; only `{}` blocks can be adopted as agents",
                    block.creator_name,
                    crate::rex::REX_TERMINAL_CREATOR
                ),
            });
        }
        if block.exited {
            return Err(ServiceError::Invalid {
                code: "block_exited",
                message: format!(
                    "Rex block ({session_id}, {block_id}) has already exited; run `crest who --refresh`, then start or adopt a live block"
                ),
            });
        }
        Ok(())
    }

    fn adopt_block(
        &mut self,
        instance_id: &str,
        local_host_id: Option<&str>,
        block: &BlockObservation,
        p: AdoptParams,
        now_ms: i64,
    ) -> Result<PreparedAdopt, ServiceError> {
        Self::validate_adopt_block(local_host_id, block)?;
        let session_id = block.session_id.clone();
        let block_id = block.block_id.clone();

        let home_cwd = block
            .cwd
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "/".into());

        let (logical_id, supersedes, public_name) =
            self.resolve_adopt_identity(&p, block, &home_cwd)?;

        if !is_default_rex_label(&block.label) && block.label != public_name {
            return Err(ServiceError::Invalid {
                code: "label_conflict",
                message: format!(
                    "Rex block ({session_id}, {block_id}) already carries label `{}`; expected empty/default or `{public_name}`; adopt under that label's name, or clear the label in Rex first",
                    block.label
                ),
            });
        }

        let backend_kind = p
            .backend
            .or_else(|| block.foreground_name.clone())
            .unwrap_or_else(|| "unknown".into());

        let bound_foreground_pid = match (block.child_pid, block.foreground_pid) {
            (Some(child), Some(fg))
                if child > 0
                    && fg > 0
                    && child != fg
                    && !is_shell_program(block.foreground_name.as_deref()) =>
            {
                Some(fg)
            }
            _ => None,
        };

        let spec = LaunchSpec {
            kind: "adopt",
            public_name: &public_name,
            home_cwd: &home_cwd,
            parent_agent_id: if p.parentless { None } else { p.parent_id },
            parentless: p.parentless,
            logical_id,
            supersedes_incarnation_id: supersedes,
            rex_instance_id: instance_id,
            rex_session_id: &session_id,
            rex_block_id: &block_id,
            backend_kind: &backend_kind,
            backend_args: &[],
            requested_model: None,
            requested_provider: None,
            requested_effort: None,
            bound_foreground_pid,
            now_ms,
        };

        if block.label != public_name {
            let launch = self.store.declare_launch(spec)?;
            self.store
                .mark_operation_submitted(launch.operation_id, now_ms)?;
            return Ok(PreparedAdopt::NeedsLabel {
                launch,
                session_id,
                block_id,
                public_name,
                home_cwd,
                backend_kind,
            });
        }

        let (launch, demoted) = self.store.bind_named_block(spec)?;
        let repairs = self.build_superseded_label_repairs(&demoted);
        Ok(PreparedAdopt::Ready(
            json!({
                "agent_id": launch.agent_id,
                "incarnation_id": launch.incarnation_id,
                "operation_id": launch.operation_id,
                "public_name": public_name,
                "home_cwd": home_cwd,
                "rex_session_id": session_id,
                "rex_block_id": block_id,
                "backend_kind": backend_kind,
                "state": IncarnationState::Ready,
            }),
            repairs,
        ))
    }

    /// Complete an `adopt` after `session.set_block_label` returns.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if Rex failed to set the label or SQLite failed.
    #[allow(clippy::too_many_arguments)]
    pub fn finish_adopt_label(
        &mut self,
        launch: DeclaredLaunch,
        session_id: &str,
        block_id: &str,
        public_name: &str,
        home_cwd: &str,
        backend_kind: &str,
        res: Result<(), RexError>,
        now_ms: i64,
    ) -> Result<(Value, Vec<LabelRepair>), ServiceError> {
        if let Err(err) = res {
            self.store.commit_launch_outcome(
                launch,
                OperationOutcome::Unknown,
                IncarnationState::Unknown,
                Some(block_id),
                &err.to_string(),
                now_ms,
            )?;
            return Err(err.into());
        }
        let superseded = self.store.commit_launch_ready(launch, block_id, now_ms)?;
        let repairs = self.build_superseded_label_repairs(&superseded);
        Ok((
            json!({
                "agent_id": launch.agent_id,
                "incarnation_id": launch.incarnation_id,
                "operation_id": launch.operation_id,
                "public_name": public_name,
                "home_cwd": home_cwd,
                "rex_session_id": session_id,
                "rex_block_id": block_id,
                "backend_kind": backend_kind,
                "state": IncarnationState::Ready,
            }),
            repairs,
        ))
    }

    /// Commit or settle an automatic `session.set_block_label` operation.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn commit_auto_adopt_label(
        &mut self,
        launch: DeclaredLaunch,
        block_id: &str,
        res: Result<(), RexError>,
        now_ms: i64,
    ) -> Result<Vec<LabelRepair>, ServiceError> {
        match res {
            Ok(()) => {
                let superseded = self.store.commit_launch_ready(launch, block_id, now_ms)?;
                Ok(self.build_superseded_label_repairs(&superseded))
            }
            Err(err @ RexError::Rejected { .. }) => {
                self.store.commit_launch_outcome(
                    launch,
                    OperationOutcome::Failed,
                    IncarnationState::Failed,
                    Some(block_id),
                    &err.to_string(),
                    now_ms,
                )?;
                Ok(Vec::new())
            }
            Err(err) => {
                self.store.commit_launch_outcome(
                    launch,
                    OperationOutcome::Unknown,
                    IncarnationState::Unknown,
                    Some(block_id),
                    &err.to_string(),
                    now_ms,
                )?;
                Ok(Vec::new())
            }
        }
    }

    fn build_superseded_label_repairs(
        &self,
        superseded: &[SupersededPredecessor],
    ) -> Vec<LabelRepair> {
        let mut repairs = Vec::new();
        for pred in superseded {
            if pred.rex_block_id.starts_with("pending:") {
                continue;
            }
            let Some(instance_id) = pred
                .rex_instance_id
                .as_deref()
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
            else {
                continue;
            };
            if self
                .store
                .seat_has_live_incarnation(&pred.rex_session_id, &pred.rex_block_id)
                .unwrap_or(true)
            {
                continue;
            }
            let target_label = superseded_rex_label(&pred.public_name, pred.incarnation_id);
            repairs.push(LabelRepair {
                session_id: pred.rex_session_id.clone(),
                block_id: pred.rex_block_id.clone(),
                block_label: target_label.clone(),
                window_label: target_label,
                only_if_block_label: Some(pred.public_name.clone()),
                replaceable_window_labels: vec![pred.public_name.clone()],
                rex_instance_id: Some(instance_id),
            });
        }
        repairs
    }

    fn resolve_adopt_identity(
        &self,
        p: &AdoptParams,
        block: &BlockObservation,
        home_cwd: &str,
    ) -> Result<(Option<AgentId>, Option<IncarnationId>, String), ServiceError> {
        let session_id = &block.session_id;
        let block_id = &block.block_id;
        if let Some(lid) = p.logical_id {
            let existing = self.store.resolve_by_id(lid, false)?;
            let name = match &p.name {
                Some(n) => {
                    if !valid_crest_name(n) {
                        return Err(ServiceError::Invalid {
                            code: "invalid_name",
                            message: format!(
                                "invalid Crest alias `{n}`; aliases match ^[a-z][a-z0-9_-]{{0,31}}$"
                            ),
                        });
                    }
                    n.clone()
                }
                None => existing.public_name,
            };
            return Ok((Some(lid), None, name));
        }
        if let Some((cont_rec, pred_id)) = self.store.find_continuable_seat(session_id, block_id)? {
            if let Some(explicit_name) = &p.name
                && explicit_name != &cont_rec.public_name
            {
                return Err(ServiceError::Invalid {
                    code: "seat_identity_conflict",
                    message: format!(
                        "Rex seat ({session_id}, {block_id}) belongs to `{}` (id={}); pass --logical-id {} to rename/move explicitly",
                        cont_rec.public_name, cont_rec.agent_id, cont_rec.agent_id
                    ),
                });
            }
            return Ok((Some(cont_rec.agent_id), pred_id, cont_rec.public_name));
        }
        let preferred = p.name.clone().or_else(|| {
            (!is_default_rex_label(&block.label) && valid_crest_name(&block.label))
                .then(|| block.label.clone())
        });
        let name = self.resolve_or_derive_name(preferred, home_cwd, block_id)?;
        Ok((None, None, name))
    }

    /// Validate and stage a `rename` operation before setting Rex block label.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on invalid name, missing target, or conflict.
    pub fn prepare_rename(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedRename, ServiceError> {
        let p: RenameParams = parse_params(params)?;
        if !valid_crest_name(&p.new_name) {
            return Err(ServiceError::Invalid {
                code: "invalid_name",
                message: format!(
                    "invalid Crest alias `{}`; aliases match ^[a-z][a-z0-9_-]{{0,31}}$",
                    p.new_name
                ),
            });
        }
        let agent = if let Some(target) = p.target.as_deref() {
            if caller.sender_id.is_some() {
                return Err(ServiceError::Invalid {
                    code: "ambiguous_target",
                    message: "specify either alias or --sender-id, not both".into(),
                });
            }
            self.store.resolve_ready_by_name(target)?
        } else {
            self.resolve_required_caller(caller)?
        };
        let rex_session_id = agent.rex_session_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_session_id".into()))
        })?;
        let rex_block_id = agent.rex_block_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_block_id".into()))
        })?;

        let (incarnation_id, operation_id) =
            self.store.declare_rename(&agent, &p.new_name, now_ms)?;
        Ok(PreparedRename {
            agent_id: agent.agent_id,
            incarnation_id,
            operation_id,
            rex_session_id,
            rex_block_id,
            old_name: agent.public_name,
            home_cwd: agent.home_cwd,
            new_name: p.new_name,
        })
    }

    /// Finalize a `rename` operation after Rex `session.set_block_label` returns.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if Rex failed or SQLite failed.
    pub fn finish_rename(
        &mut self,
        prepared: &PreparedRename,
        res: Result<(), RexError>,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        if let Err(err) = res {
            let outcome = match &err {
                RexError::Rejected { .. } => OperationOutcome::Rejected,
                _ => OperationOutcome::Unknown,
            };
            self.store.finish_rename_error(
                prepared.agent_id,
                prepared.incarnation_id,
                prepared.operation_id,
                outcome,
                &err.to_string(),
                now_ms,
            )?;
            return Err(err.into());
        }
        let updated = self.store.commit_rename(
            prepared.agent_id,
            prepared.incarnation_id,
            prepared.operation_id,
            &prepared.new_name,
            now_ms,
        )?;
        Ok(serde_json::to_value(updated).unwrap_or(Value::Null))
    }

    /// Persist a `tell`, delayed one-shot `tell`, or repeating `tell --every` schedule.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on validation, target lookup, or SQLite failure.
    #[allow(clippy::too_many_lines)]
    pub fn prepare_tell(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        idempotency_key: Option<&str>,
        now_ms: i64,
    ) -> Result<PreparedTell, ServiceError> {
        let p: TellParams = parse_params(params)?;
        validate_tell_timing(&p)?;
        let sender = if p.from_operator {
            None
        } else {
            self.resolve_optional_caller(caller)?
        };
        let sender_name = sender
            .as_ref()
            .map_or_else(|| "operator".to_string(), |a| a.public_name.clone());
        let route =
            self.route_recipient(p.recipient.as_deref(), p.recipient_id, p.host.as_deref())?;
        if let RecipientRoute::Peer { host, name } = &route {
            let scheduled =
                p.every_ms.is_some() || p.due_in_ms.or(p.due_at_ms).is_some_and(|due| due > 0);
            let (delivery_id, response_json) = self.prepare_peer_tell(
                sender.as_ref(),
                &sender_name,
                host,
                name,
                &p.body,
                scheduled,
                now_ms,
            )?;
            return Ok(PreparedTell::Peer {
                delivery_id,
                response_json,
            });
        }
        let local_alias = match route {
            RecipientRoute::Local(name) => name,
            RecipientRoute::Peer { .. } => unreachable!(),
        };
        let recipient = self.resolve_target(local_alias.as_deref(), p.recipient_id)?;

        if let Some(every_ms) = p.every_ms {
            let first_due = p
                .due_in_ms
                .map(|d| now_ms.saturating_add(d))
                .or(p.due_at_ms)
                .unwrap_or_else(|| now_ms.saturating_add(every_ms));
            let sched = self.store.create_tell_schedule(TellScheduleSpec {
                recipient: &recipient,
                requester_agent_id: sender.as_ref().map(|a| a.agent_id),
                body: &p.body,
                interval_ms: every_ms,
                next_fire_at_ms: first_due,
                idempotency_key,
                now_ms,
            })?;
            return Ok(PreparedTell::Deferred(
                serde_json::to_value(sched).unwrap_or(Value::Null),
            ));
        }

        let explicit_due = p
            .due_in_ms
            .map(|d| now_ms.saturating_add(d))
            .or(p.due_at_ms);
        if let Some(due_ms) = explicit_due
            && due_ms > now_ms
        {
            let queued = self.store.create_delayed_tell(
                NewMessageSpec {
                    kind: MessageKind::Tell,
                    sender_agent_id: sender.as_ref().map(|a| a.agent_id),
                    recipient: &recipient,
                    reply_to_message_id: None,
                    body: &p.body,
                    remind_interval_ms: None,
                    reply_delivery: ReplyDelivery::Inject,
                    now_ms,
                },
                due_ms,
                |msg_id| {
                    envelope::render_tell(&sender_name, &msg_id.to_string(), &p.body)
                        .map_err(|e| e.to_string())
                },
            )?;
            return Ok(PreparedTell::Deferred(json!({
                "message_id": queued.message_id,
                "delivery_id": queued.delivery_id,
                "recipient": recipient.public_name,
                "outcome": "queued",
                "hold_reason": "scheduled",
                "scheduled_at_ms": due_ms,
            })));
        }

        let queued = self.store.create_message_and_delivery(
            NewMessageSpec {
                kind: MessageKind::Tell,
                sender_agent_id: sender.as_ref().map(|a| a.agent_id),
                recipient: &recipient,
                reply_to_message_id: None,
                body: &p.body,
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            |msg_id| {
                envelope::render_tell(&sender_name, &msg_id.to_string(), &p.body)
                    .map_err(|e| e.to_string())
            },
        )?;
        if recipient.delivery_transport == DeliveryTransport::SocketInbox {
            return Ok(PreparedTell::SocketInbox {
                agent_id: recipient.agent_id,
                response_json: json!({
                    "message_id": queued.message_id,
                    "delivery_id": queued.delivery_id,
                    "recipient": recipient.public_name,
                    "delivery_transport": "socket_inbox",
                    "outcome": "queued",
                }),
            });
        }
        let item = self.load_queued_or_err(queued.delivery_id)?;
        Ok(PreparedTell::Immediate(item, recipient.public_name))
    }

    /// Persist an `ask` message, obligation, and queued delivery before dispatching Rex I/O.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on validation, caller/target lookup, or SQLite failure.
    pub fn prepare_ask(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedAsk, ServiceError> {
        let p: AskParams = parse_params(params)?;
        if p.from_operator {
            return Err(ServiceError::Invalid {
                code: "sender_required",
                message: "ask cannot use --from-operator; asks require an agent sender".into(),
            });
        }
        let sender = self.resolve_required_caller(caller)?;
        if p.reply_delivery == ReplyDelivery::Pull
            && sender.delivery_transport == DeliveryTransport::SocketInbox
        {
            return Err(ServiceError::Invalid {
                code: "invalid_reply_delivery",
                message: "socket_inbox agents cannot request --reply-delivery pull".into(),
            });
        }
        let route =
            self.route_recipient(p.recipient.as_deref(), p.recipient_id, p.host.as_deref())?;
        if let RecipientRoute::Peer { host, name } = &route {
            let (delivery_id, response_json) = self.prepare_peer_ask(
                &sender,
                host,
                name,
                &p.body,
                p.reply_delivery,
                p.remind_after_ms,
                p.no_remind,
                now_ms,
            )?;
            return Ok(PreparedAsk::Peer {
                delivery_id,
                response_json,
            });
        }
        let local_alias = match route {
            RecipientRoute::Local(name) => name,
            RecipientRoute::Peer { .. } => unreachable!(),
        };
        let recipient = self.resolve_target(local_alias.as_deref(), p.recipient_id)?;

        let remind_interval = if p.no_remind {
            None
        } else {
            Some(
                p.remind_after_ms
                    .unwrap_or(DEFAULT_REMIND_INTERVAL_MS)
                    .max(1),
            )
        };

        let queued = self.store.create_message_and_delivery(
            NewMessageSpec {
                kind: MessageKind::Ask,
                sender_agent_id: Some(sender.agent_id),
                recipient: &recipient,
                reply_to_message_id: None,
                body: &p.body,
                remind_interval_ms: remind_interval,
                reply_delivery: p.reply_delivery,
                now_ms,
            },
            |msg_id| {
                envelope::render_ask(&sender.public_name, &msg_id.to_string(), &p.body)
                    .map_err(|e| e.to_string())
            },
        )?;
        if recipient.delivery_transport == DeliveryTransport::SocketInbox {
            return Ok(PreparedAsk::SocketInbox {
                agent_id: recipient.agent_id,
                response_json: json!({
                    "message_id": queued.message_id,
                    "delivery_id": queued.delivery_id,
                    "recipient": recipient.public_name,
                    "delivery_transport": "socket_inbox",
                    "reply_delivery": p.reply_delivery,
                    "outcome": "queued",
                }),
            });
        }
        let item = self.load_queued_or_err(queued.delivery_id)?;
        Ok(PreparedAsk::RexInject(item, recipient.public_name))
    }

    /// Persist a `reply` (`--progress` or `--final`) before dispatching Rex I/O.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if caller is not the owing agent, obligation is terminal, or SQLite fails.
    #[allow(clippy::too_many_lines)]
    pub fn prepare_reply(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedReply, ServiceError> {
        let p: ReplyParams = parse_params(params)?;
        if p.progress == p.r#final {
            return Err(ServiceError::Invalid {
                code: "invalid_reply_mode",
                message: "specify exactly one of --progress or --final".into(),
            });
        }
        let sender = self.resolve_required_caller(caller)?;
        let ob = self.resolve_reply_obligation(p.ask_id, sender.agent_id)?;
        if ob.owing_agent_id != sender.agent_id {
            return Err(ServiceError::Invalid {
                code: "not_owing_agent",
                message: format!(
                    "only owing agent `{}` may reply to ask {}",
                    ob.owing_name, ob.ask_message_id
                ),
            });
        }
        if !ob.state.is_active() {
            return Err(ServiceError::Invalid {
                code: "obligation_terminal",
                message: format!(
                    "ask {} is already `{}`; nothing left to do",
                    ob.ask_message_id, ob.state
                ),
            });
        }

        let ask_str = ob.ask_message_id.to_string();
        if ob.reply_delivery == ReplyDelivery::Pull {
            return self.prepare_ask_pull_reply(&ob, &sender, caller, p.r#final, &p.body, now_ms);
        }

        let recipient = self.store.resolve_by_id(ob.waiting_agent_id, true)?;
        if Self::is_peer_proxy(&recipient) {
            let (delivery_id, response_json) = self.prepare_peer_reply(
                &sender,
                reply_source(caller),
                &recipient,
                ob.ask_message_id,
                p.r#final,
                &p.body,
                now_ms,
            )?;
            return Ok(PreparedReply::Peer {
                delivery_id,
                response_json,
            });
        }
        let kind = if p.r#final {
            MessageKind::FinalReply
        } else {
            MessageKind::ProgressReply
        };
        let is_internal_renew = self.store.obligation_renew_id(ob.ask_message_id)?.is_some()
            && ob.waiting_agent_id == sender.agent_id;
        let spec = NewMessageSpec {
            kind,
            sender_agent_id: Some(sender.agent_id),
            recipient: &recipient,
            reply_to_message_id: Some(ob.ask_message_id),
            body: &p.body,
            remind_interval_ms: None,
            reply_delivery: ReplyDelivery::Inject,
            now_ms,
        };
        let render = |msg_id: MessageId| {
            let msg_str = msg_id.to_string();
            if p.r#final {
                envelope::render_final(&sender.public_name, &ask_str, &msg_str, &p.body)
                    .map_err(|e| e.to_string())
            } else {
                envelope::render_progress(&sender.public_name, &ask_str, &msg_str, &p.body)
                    .map_err(|e| e.to_string())
            }
        };

        if is_internal_renew {
            return self.prepare_internal_renew_reply(
                ob.ask_message_id,
                spec,
                &sender,
                &recipient,
                reply_source(caller),
                render,
            );
        }

        let queued =
            self.store
                .create_reply_and_delivery(spec, &sender, reply_source(caller), render)?;
        if recipient.delivery_transport == DeliveryTransport::SocketInbox {
            let updated = self.store.get_obligation(ob.ask_message_id)?;
            return Ok(PreparedReply::SocketInbox {
                agent_id: recipient.agent_id,
                response_json: reply_response(
                    &json!({
                        "delivery_id": queued.delivery_id,
                        "message_id": queued.message_id,
                        "recipient": recipient.public_name,
                        "recipient_agent_id": recipient.agent_id,
                        "delivery_transport": "socket_inbox",
                        "outcome": "queued",
                    }),
                    updated.state,
                ),
            });
        }
        let item = self.load_queued_or_err(queued.delivery_id)?;
        Ok(PreparedReply::RexInject(
            item,
            recipient.public_name,
            ob.ask_message_id,
        ))
    }

    fn prepare_internal_renew_reply<F>(
        &mut self,
        ask_id: MessageId,
        spec: NewMessageSpec<'_>,
        sender: &AgentRecord,
        recipient: &AgentRecord,
        source: &str,
        render: F,
    ) -> Result<PreparedReply, ServiceError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let delivered = self
            .store
            .create_internal_renew_reply(spec, sender, source, render)?;
        let receipt = DeliveryReceipt {
            message_id: delivered.message_id,
            delivery_id: delivered.delivery_id,
            recipient_agent_id: recipient.agent_id,
            recipient_name: recipient.public_name.clone(),
            outcome: DeliveryOutcome::Accepted,
            submission_evidence: SubmissionEvidence::Unchecked,
            hold_reason: None,
            error: None,
        };
        let response_json = self.finish_reply_delivery(ask_id, &receipt)?;
        Ok(PreparedReply::InternalRenew { response_json })
    }

    fn resolve_reply_obligation(
        &self,
        ask_id: MessageId,
        sender_id: AgentId,
    ) -> Result<ObligationRecord, ServiceError> {
        match self.store.get_obligation(ask_id) {
            Ok(ob) => Ok(ob),
            Err(StoreError::NotFound(_)) => {
                if let Some(orig_ask_id) = self
                    .store
                    .active_owed_ask_for_progress_reply(ask_id, sender_id)?
                {
                    return Err(ServiceError::Store(StoreError::NotFound(format!(
                        "{ask_id} is a progress reply. Check `crest ask-info {orig_ask_id}` and use `crest reply {orig_ask_id}` to answer the original question."
                    ))));
                }
                Err(ServiceError::Store(StoreError::NotFound(format!(
                    "ask {ask_id} not found"
                ))))
            }
            Err(err) => Err(err.into()),
        }
    }

    fn prepare_ask_pull_reply(
        &mut self,
        ob: &ObligationRecord,
        sender: &AgentRecord,
        caller: &CallerContext,
        is_final: bool,
        body: &str,
        now_ms: i64,
    ) -> Result<PreparedReply, ServiceError> {
        let recipient = self.store.resolve_by_id(ob.waiting_agent_id, false)?;
        let ask_str = ob.ask_message_id.to_string();
        let preview_env = if is_final {
            envelope::render_final(&sender.public_name, &ask_str, "pull", body)
        } else {
            envelope::render_progress(&sender.public_name, &ask_str, "pull", body)
        }
        .map_err(|e| ServiceError::Invalid {
            code: "envelope_error",
            message: e.to_string(),
        })?;
        let (message_id, delivery_id, seq, state) =
            self.store.create_ask_pull_reply(NewAskPullReply {
                ask_id: ob.ask_message_id,
                sender,
                sender_source: reply_source(caller),
                waiting_agent: &recipient,
                is_final,
                body,
                envelope_text: &preview_env,
                now_ms,
            })?;
        Ok(PreparedReply::AskPull {
            ask_id: ob.ask_message_id,
            response_json: reply_response(
                &json!({
                    "delivery_id": delivery_id,
                    "message_id": message_id,
                    "recipient": recipient.public_name,
                    "recipient_agent_id": recipient.agent_id,
                    "delivery_transport": "ask_pull",
                    "outcome": "queued",
                    "seq": seq,
                }),
                state,
            ),
        })
    }

    /// Format the `reply` RPC response once delivery finishes.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn finish_reply_delivery(
        &self,
        ask_id: MessageId,
        receipt: &DeliveryReceipt,
    ) -> Result<Value, ServiceError> {
        let updated = self.store.get_obligation(ask_id)?;
        let receipt_json = serde_json::to_value(receipt).unwrap_or(Value::Null);
        Ok(reply_response(&receipt_json, updated.state))
    }

    /// Cancel an obligation and stage a counterparty cancellation notice if addressable.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on authorization/state failure or SQLite error.
    pub fn prepare_cancel(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedCancel, ServiceError> {
        let p: CancelParams = parse_params(params)?;
        let caller_rec = self.resolve_required_caller(caller)?;
        let (updated, counterparty_id) =
            self.store
                .cancel_obligation(p.ask_id, caller_rec.agent_id, &p.reason, now_ms)?;

        let waiting_cancelled = caller_rec.agent_id == updated.waiting_agent_id;
        if updated.reply_delivery == ReplyDelivery::Pull && !waiting_cancelled {
            return Ok(PreparedCancel {
                updated_json: serde_json::to_value(updated).unwrap_or(Value::Null),
                delivery: None,
                socket_agent_id: None,
                pull_ask_id: Some(p.ask_id),
                notification_receipt: Some(json!({
                    "delivery_transport": "ask_pull",
                    "outcome": "queued",
                })),
                peer_delivery_id: None,
            });
        }

        let mut delivery = None;
        let mut socket_agent_id = None;
        let mut notification_receipt = None;
        let mut peer_delivery_id = None;
        let counterparty = self.store.resolve_by_id(counterparty_id, true).ok();
        if let Some(proxy) = counterparty.as_ref().filter(|c| Self::is_peer_proxy(c)) {
            // The counterparty lives on another host: tell that host's daemon.
            // A cancel that arrived from the peer must not be echoed back.
            if !Self::is_peer_proxy(&caller_rec) {
                let delivery_id =
                    self.queue_peer_cancel(&caller_rec, proxy, p.ask_id, &p.reason, now_ms)?;
                notification_receipt = Some(json!({
                    "delivery_id": delivery_id,
                    "recipient": proxy.public_name,
                    "delivery_transport": "peer_federation",
                    "outcome": "queued",
                }));
                peer_delivery_id = Some(delivery_id);
            }
        } else if let Some(counterparty) = counterparty {
            let ask_str = updated.ask_message_id.to_string();
            let queued = self.store.create_message_and_delivery(
                NewMessageSpec {
                    kind: MessageKind::SystemCancellation,
                    sender_agent_id: None,
                    recipient: &counterparty,
                    reply_to_message_id: Some(updated.ask_message_id),
                    body: &p.reason,
                    remind_interval_ms: None,
                    reply_delivery: ReplyDelivery::Inject,
                    now_ms,
                },
                |_| {
                    if waiting_cancelled {
                        envelope::render_owing_cancellation(
                            &counterparty.public_name,
                            &ask_str,
                            &p.reason,
                        )
                    } else {
                        envelope::render_waiting_cancellation(
                            &counterparty.public_name,
                            &ask_str,
                            &p.reason,
                        )
                    }
                    .map_err(|e| e.to_string())
                },
            )?;
            if counterparty.delivery_transport == DeliveryTransport::SocketInbox {
                socket_agent_id = Some(counterparty.agent_id);
                notification_receipt = Some(json!({
                    "message_id": queued.message_id,
                    "delivery_id": queued.delivery_id,
                    "recipient": counterparty.public_name,
                    "delivery_transport": "socket_inbox",
                    "outcome": "queued",
                }));
            } else {
                let item = self.load_queued_or_err(queued.delivery_id)?;
                delivery = Some((item, counterparty.public_name));
            }
        }

        Ok(PreparedCancel {
            updated_json: serde_json::to_value(updated).unwrap_or(Value::Null),
            delivery,
            socket_agent_id,
            pull_ask_id: None,
            notification_receipt,
            peer_delivery_id,
        })
    }

    /// Perform soft `retire` or stage `block.close` `retire --close-block`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if target is missing, ambiguous, or not `Ready`.
    pub fn prepare_retire(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedRetire, ServiceError> {
        let p: RetireParams = parse_params(params)?;
        if p.if_idle && (!p.close_block || p.incarnation_id.is_none()) {
            return Err(ServiceError::Invalid {
                code: "invalid_target",
                message: "--if-idle requires --incarnation ID and --close-block".into(),
            });
        }
        let selector_count = usize::from(p.target.is_some())
            + usize::from(p.agent_id.is_some())
            + usize::from(p.incarnation_id.is_some());
        if selector_count != 1 {
            return Err(ServiceError::Invalid {
                code: "invalid_target",
                message: "retire requires exactly one of <target>, --agent-id, or --incarnation"
                    .into(),
            });
        }
        let agent = if let Some(inc_id) = p.incarnation_id {
            let rec = self.store.resolve_by_incarnation_id(inc_id)?;
            match rec.incarnation_state {
                Some(IncarnationState::Ready) => {}
                // Explicit cleanup of a handoff predecessor's leftover block.
                Some(IncarnationState::Superseded) if p.close_block => {
                    if let (Some(sess), Some(blk)) =
                        (rec.rex_session_id.as_deref(), rec.rex_block_id.as_deref())
                        && self.store.seat_has_live_incarnation(sess, blk)?
                    {
                        return Err(ServiceError::Invalid {
                            code: "seat_occupied",
                            message: format!(
                                "superseded incarnation {inc_id} shares Rex block ({sess}, {blk}) with a live incarnation; refusing to close it"
                            ),
                        });
                    }
                }
                _ => {
                    return Err(ServiceError::Store(StoreError::NotFound(format!(
                        "incarnation {inc_id} is not ready (a superseded incarnation accepts only --close-block)"
                    ))));
                }
            }
            rec
        } else {
            self.resolve_target(p.target.as_deref(), p.agent_id)?
        };

        if p.if_idle {
            self.validate_retire_if_idle(&agent)?;
        }
        if !p.close_block {
            let (operation_id, incarnation_id, orphaned) =
                self.store.retire_soft(&agent, now_ms)?;
            return Ok(PreparedRetire::Completed(json!({
                "agent_id": agent.agent_id,
                "incarnation_id": incarnation_id,
                "operation_id": operation_id,
                "public_name": agent.public_name,
                "state": IncarnationState::Retired,
                "closed_block": false,
                "orphaned_obligations": orphaned,
            })));
        }

        let incarnation_id = agent.incarnation_id.ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation; run `crest who --all`",
                agent.public_name
            )))
        })?;
        let rex_session_id = agent.rex_session_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_session_id".into()))
        })?;
        let rex_block_id = agent.rex_block_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_block_id".into()))
        })?;

        let guard = p
            .if_idle
            .then(|| build_retire_guard(&agent, incarnation_id));

        let operation_id = self.store.declare_retire(&agent, now_ms)?;
        self.store.mark_operation_submitted(operation_id, now_ms)?;
        Ok(PreparedRetire::CloseBlock {
            operation_id,
            agent_id: agent.agent_id,
            incarnation_id,
            guard,
            public_name: agent.public_name,
            rex_session_id,
            rex_block_id,
        })
    }

    fn validate_retire_if_idle(&self, agent: &AgentRecord) -> Result<(), ServiceError> {
        match agent.incarnation_state {
            Some(IncarnationState::Ready)
                if self
                    .store
                    .list_pending_obligations(Some(agent.agent_id))?
                    .is_empty() =>
            {
                Ok(())
            }
            Some(IncarnationState::Superseded) => Ok(()),
            _ => Err(ServiceError::Invalid {
                code: "retire_guard_failed",
                message: "guarded close requires a ready incarnation with no outstanding asks, or a superseded incarnation"
                    .into(),
            }),
        }
    }

    /// Commit the outcome of `retire --close-block` after Rex `block.close` completes.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if Rex failed or SQLite failed.
    pub fn finish_retire(
        &mut self,
        operation_id: OperationId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        public_name: &str,
        res: Result<(), RexError>,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        if let Err(err) = res {
            let outcome = match &err {
                RexError::Rejected { .. } => OperationOutcome::Rejected,
                _ => OperationOutcome::Unknown,
            };
            self.store.commit_retire_non_accepted(
                operation_id,
                agent_id,
                incarnation_id,
                outcome,
                &err.to_string(),
                now_ms,
            )?;
            if let RexError::Rejected { code, message, .. } = &err
                && code == "retire_guard_failed"
            {
                return Err(ServiceError::Invalid {
                    code: "retire_guard_failed",
                    message: message.clone(),
                });
            }
            return Err(err.into());
        }

        let superseded = self
            .store
            .resolve_by_incarnation_id(incarnation_id)
            .is_ok_and(|rec| rec.incarnation_state == Some(IncarnationState::Superseded));
        if superseded {
            self.store.commit_operation_accepted(operation_id, now_ms)?;
            return Ok(json!({
                "agent_id": agent_id,
                "incarnation_id": incarnation_id,
                "operation_id": operation_id,
                "public_name": public_name,
                "state": IncarnationState::Superseded,
                "closed_block": true,
                "orphaned_obligations": 0,
            }));
        }

        let orphaned =
            self.store
                .commit_retire_accepted(operation_id, agent_id, incarnation_id, now_ms)?;

        Ok(json!({
            "agent_id": agent_id,
            "incarnation_id": incarnation_id,
            "operation_id": operation_id,
            "public_name": public_name,
            "state": IncarnationState::Retired,
            "closed_block": true,
            "orphaned_obligations": orphaned,
        }))
    }

    /// Record `hold_reason` on a still-queued delivery and return its receipt.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn hold_delivery(
        &mut self,
        item: &QueuedDelivery,
        recipient_name: &str,
        reason: &str,
        error: Option<String>,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        self.store
            .mark_delivery_held(item.delivery_id, reason, now_ms)?;
        Ok(DeliveryReceipt {
            message_id: item.message_id,
            delivery_id: item.delivery_id,
            recipient_agent_id: item.target_agent_id,
            recipient_name: recipient_name.to_string(),
            outcome: DeliveryOutcome::Queued,
            submission_evidence: SubmissionEvidence::Unchecked,
            hold_reason: Some(reason.to_string()),
            error,
        })
    }

    /// Pause at `deliver_before_write` and persist `submitted` before sending Rex paste/enter.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn begin_delivery_inject(
        &mut self,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<String, ServiceError> {
        test_fault::pause("deliver_before_write");
        Ok(self.store.mark_delivery_submitted(delivery_id, now_ms)?)
    }

    /// Return the bound foreground process PID for a shell-hosted incarnation, if any.
    #[must_use]
    pub fn bound_foreground_pid(&self, incarnation_id: IncarnationId) -> Option<i64> {
        self.store
            .bound_foreground_pid(incarnation_id)
            .ok()
            .flatten()
    }

    /// Return whether `incarnation_id` permits bypassing `agy`'s passive `Approve plan` footer.
    #[must_use]
    pub fn allows_agy_passive_artifact(&self, incarnation_id: IncarnationId) -> bool {
        self.store
            .allows_agy_passive_artifact(incarnation_id)
            .unwrap_or(false)
    }

    /// Mark a `Ready` shell-hosted incarnation `lost` when its bound process exited.
    pub fn mark_incarnation_lost_process_exited(
        &mut self,
        incarnation_id: IncarnationId,
        pid: i64,
        now_ms: i64,
    ) {
        let _ = self
            .store
            .mark_incarnation_lost_process_exited(incarnation_id, pid, now_ms);
    }

    /// Fail a queued delivery and mark its shell-hosted incarnation `lost` when
    /// the bound process exited back to a shell before terminal injection.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn fail_delivery_process_exited(
        &mut self,
        item: &QueuedDelivery,
        recipient_name: &str,
        pid: i64,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        self.store
            .mark_incarnation_lost_process_exited(item.target_incarnation_id, pid, now_ms)?;
        let msg = format!(
            "target `{recipient_name}` bound foreground process (pid {pid}) exited back to shell"
        );
        self.store.commit_delivery_outcome(
            item,
            DeliveryOutcome::Failed,
            SubmissionEvidence::Unchecked,
            Some(&msg),
            now_ms,
        )?;
        Ok(DeliveryReceipt {
            message_id: item.message_id,
            delivery_id: item.delivery_id,
            recipient_agent_id: item.target_agent_id,
            recipient_name: recipient_name.to_string(),
            outcome: DeliveryOutcome::Failed,
            submission_evidence: SubmissionEvidence::Unchecked,
            hold_reason: None,
            error: Some(msg),
        })
    }

    fn hold_queued_delivery(
        &mut self,
        item: &QueuedDelivery,
        recipient_name: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        self.store.commit_delivery_outcome(
            item,
            DeliveryOutcome::Queued,
            SubmissionEvidence::Unchecked,
            None,
            now_ms,
        )?;
        self.store
            .mark_delivery_held(item.delivery_id, reason, now_ms)?;
        Ok(DeliveryReceipt {
            message_id: item.message_id,
            delivery_id: item.delivery_id,
            recipient_agent_id: item.target_agent_id,
            recipient_name: recipient_name.to_string(),
            outcome: DeliveryOutcome::Queued,
            submission_evidence: SubmissionEvidence::Unchecked,
            hold_reason: Some(reason.to_string()),
            error: None,
        })
    }

    /// Commit the outcome of [`RexConnection::inject_prompt`] and return a [`DeliveryReceipt`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn commit_delivery_result(
        &mut self,
        item: &QueuedDelivery,
        recipient_name: &str,
        injection: Result<PromptInjectionResult, RexError>,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        match injection {
            Ok(PromptInjectionResult::HeldInteractiveBlocked { .. }) => {
                self.hold_queued_delivery(item, recipient_name, "interactive_blocked", now_ms)
            }
            Ok(PromptInjectionResult::HeldTurnActive) => {
                self.hold_queued_delivery(item, recipient_name, "turn_active", now_ms)
            }
            Ok(PromptInjectionResult::HeldForegroundBusy) => {
                self.hold_queued_delivery(item, recipient_name, "foreground_busy", now_ms)
            }
            Ok(PromptInjectionResult::TargetProcessExited { pid }) => {
                self.fail_delivery_process_exited(item, recipient_name, pid, now_ms)
            }
            Ok(PromptInjectionResult::Delivered { evidence }) => {
                self.store.commit_delivery_outcome(
                    item,
                    DeliveryOutcome::Accepted,
                    evidence,
                    None,
                    now_ms,
                )?;
                Ok(DeliveryReceipt {
                    message_id: item.message_id,
                    delivery_id: item.delivery_id,
                    recipient_agent_id: item.target_agent_id,
                    recipient_name: recipient_name.to_string(),
                    outcome: DeliveryOutcome::Accepted,
                    submission_evidence: evidence,
                    hold_reason: None,
                    error: None,
                })
            }
            Err(RexError::Rejected { message, .. }) => {
                self.store.commit_delivery_outcome(
                    item,
                    DeliveryOutcome::Failed,
                    SubmissionEvidence::Unobserved,
                    Some(&message),
                    now_ms,
                )?;
                Ok(DeliveryReceipt {
                    message_id: item.message_id,
                    delivery_id: item.delivery_id,
                    recipient_agent_id: item.target_agent_id,
                    recipient_name: recipient_name.to_string(),
                    outcome: DeliveryOutcome::Failed,
                    submission_evidence: SubmissionEvidence::Unobserved,
                    hold_reason: None,
                    error: Some(message),
                })
            }
            Err(err) => {
                let err_msg = err.to_string();
                self.store.commit_delivery_outcome(
                    item,
                    DeliveryOutcome::Unknown,
                    SubmissionEvidence::Unobserved,
                    Some(&err_msg),
                    now_ms,
                )?;
                Ok(DeliveryReceipt {
                    message_id: item.message_id,
                    delivery_id: item.delivery_id,
                    recipient_agent_id: item.target_agent_id,
                    recipient_name: recipient_name.to_string(),
                    outcome: DeliveryOutcome::Unknown,
                    submission_evidence: SubmissionEvidence::Unobserved,
                    hold_reason: None,
                    error: Some(err_msg),
                })
            }
        }
    }

    /// Return due active obligations eligible for reminder checks.
    #[must_use]
    pub fn list_due_reminders(&self, now_ms: i64) -> Vec<ObligationRecord> {
        self.store.list_due_reminders(now_ms).unwrap_or_default()
    }

    /// Check whether a fresh snapshot allows injecting a reminder into `ob.owing_agent_id`
    /// (`Idle`, `Done`, or no OSC 7501 status; never `Working` or `Blocked`), and create the
    /// reminder delivery + advance `next_reminder_at_ms` when allowed.
    pub fn dispatch_reminder_if_idle(
        &mut self,
        ob: &ObligationRecord,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) {
        let Ok(recipient) = self.store.resolve_by_id(ob.owing_agent_id, true) else {
            return;
        };
        let (Some(sess), Some(blk)) = (
            recipient.rex_session_id.as_deref(),
            recipient.rex_block_id.as_deref(),
        ) else {
            return;
        };
        let Some(obs) = snapshot.find_block(sess, blk) else {
            return;
        };
        if obs.exited {
            return;
        }
        if let Some(osc) = &obs.osc_status
            && !matches!(
                osc.state,
                crate::domain::OscState::Idle | crate::domain::OscState::Done
            )
        {
            return;
        }
        let interval = ob.remind_interval_ms.unwrap_or(DEFAULT_REMIND_INTERVAL_MS);
        if self
            .store
            .advance_reminder_deadline(ob.ask_message_id, interval, now_ms)
            .is_err()
        {
            return;
        }
        let ask_str = ob.ask_message_id.to_string();
        let _ = self.store.create_message_and_delivery(
            NewMessageSpec {
                kind: MessageKind::Reminder,
                sender_agent_id: None,
                recipient: &recipient,
                reply_to_message_id: Some(ob.ask_message_id),
                body: "",
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            |_| envelope::render_reminder(&ob.waiting_name, &ask_str).map_err(|e| e.to_string()),
        );
    }

    /// Sweep asks for sustained party absence past `grace_ms` and enqueue cancellation notices
    /// to any still-addressable party.
    pub fn sweep_orphan_asks(&mut self, now_ms: i64, grace_ms: i64) {
        let Ok(orphaned) = self.store.sweep_orphan_asks(now_ms, grace_ms) else {
            return;
        };
        for (ob, wait_rec, owe_rec) in orphaned {
            let ask_str = ob.ask_message_id.to_string();
            let reason = ob
                .cancellation_reason
                .unwrap_or_else(|| "party no longer running".into());
            if let Some(waiter) = wait_rec
                && ob.reply_delivery != ReplyDelivery::Pull
            {
                let _ = self.store.create_message_and_delivery(
                    NewMessageSpec {
                        kind: MessageKind::SystemCancellation,
                        sender_agent_id: None,
                        recipient: &waiter,
                        reply_to_message_id: Some(ob.ask_message_id),
                        body: &reason,
                        remind_interval_ms: None,
                        reply_delivery: ReplyDelivery::Inject,
                        now_ms,
                    },
                    |_| {
                        envelope::render_waiting_cancellation(
                            &waiter.public_name,
                            &ask_str,
                            &reason,
                        )
                        .map_err(|e| e.to_string())
                    },
                );
            }
            if let Some(ower) = owe_rec {
                let _ = self.store.create_message_and_delivery(
                    NewMessageSpec {
                        kind: MessageKind::SystemCancellation,
                        sender_agent_id: None,
                        recipient: &ower,
                        reply_to_message_id: Some(ob.ask_message_id),
                        body: &reason,
                        remind_interval_ms: None,
                        reply_delivery: ReplyDelivery::Inject,
                        now_ms,
                    },
                    |_| {
                        envelope::render_owing_cancellation(&ower.public_name, &ask_str, &reason)
                            .map_err(|e| e.to_string())
                    },
                );
            }
        }
    }

    /// Periodically archive settled dead `rex_prompt` identities older than `grace_ms`.
    pub fn archive_dead_identities(&mut self, now_ms: i64, grace_ms: i64) {
        let _ = self.store.archive_dead_identities(now_ms, grace_ms);
    }

    /// Evaluate due wall-clock repeating `tell` schedules.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn sweep_due_tell_schedules(&mut self, now_ms: i64) -> Result<usize, ServiceError> {
        Ok(self.store.sweep_due_tell_schedules(now_ms)?)
    }

    /// Return an active `clear` or `renew` delivery hold reason for `incarnation_id`, if any.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn incarnation_clear_or_renew_hold(
        &self,
        incarnation_id: IncarnationId,
    ) -> Result<Option<&'static str>, StoreError> {
        self.store.incarnation_clear_or_renew_hold(incarnation_id)
    }

    /// Fetch queued deliveries that are due (`scheduled_at_ms <= now_ms`) and target a `Ready` incarnation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn list_queued_deliveries(&self, now_ms: i64) -> Result<Vec<QueuedDelivery>, StoreError> {
        self.store.list_queued_deliveries(now_ms)
    }

    /// Look up the public alias for `agent_id` (falling back to `"unknown"`).
    #[must_use]
    pub fn agent_name(&self, agent_id: AgentId) -> String {
        self.store
            .resolve_by_id(agent_id, false)
            .map_or_else(|_| "unknown".to_string(), |a| a.public_name)
    }

    fn load_queued_or_err(&self, delivery_id: DeliveryId) -> Result<QueuedDelivery, ServiceError> {
        self.store.get_queued_delivery(delivery_id)?.ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "queued delivery {delivery_id} not found"
            )))
        })
    }

    /// Record native session binding and return any standalone `ClearId`s whose rotation just completed.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on missing seat or native session conflict.
    pub fn handle_session_report_with_clears(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<(Value, Vec<ClearId>), ServiceError> {
        let p: SessionReportParams = parse_params(params)?;
        if p.native_session_id.trim().is_empty() {
            return Err(ServiceError::Invalid {
                code: "invalid_native_session",
                message: "--session-id must not be empty".into(),
            });
        }
        let mut target = caller.target_seat(p.rex_session_id, p.rex_block_id);
        self.complete_caller_seat(&mut target);
        let block_id = target.rex_block_id.ok_or_else(|| ServiceError::Invalid {
            code: "missing_rex_seat",
            message: "session-report needs --rex-block or $REX_BLOCK".into(),
        })?;
        let session_id = target.rex_session_id.ok_or_else(|| ServiceError::Invalid {
            code: "missing_rex_seat",
            message: "no session for this Rex block. Check `crest who --all` and `crest adopt --help` before reporting a native ID.".into(),
        })?;

        let (rec, completed_clears) = self.store.record_native_session_if(
            &session_id,
            &block_id,
            &p.backend,
            &p.native_session_id,
            p.expected.as_ref(),
            now_ms,
        )?;
        Ok((
            serde_json::to_value(rec).unwrap_or(Value::Null),
            completed_clears,
        ))
    }

    fn handle_whoami(&self, caller: &CallerContext) -> Result<Value, ServiceError> {
        let rec = self.resolve_required_caller(caller)?;
        Ok(serde_json::to_value(rec).unwrap_or(Value::Null))
    }

    fn handle_name_info(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: NameInfoParams = parse_params(params)?;
        let info = self.store.name_info(&p.name, false)?;
        let mut value = serde_json::to_value(&info).unwrap_or(Value::Null);
        for (index, row) in info.unresolved.iter().enumerate() {
            let owing = self.store.resolve_by_id(row.owing_agent_id, false)?;
            value["unresolved"][index]["owing_ready"] = json!(owing.addressable);
        }
        Ok(value)
    }

    fn handle_notice(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: NoticeParams = parse_params(params)?;
        if p.body.trim().is_empty() {
            return Err(ServiceError::Invalid {
                code: "invalid_notice",
                message: "notice body must not be empty; pass text with --body, --file, or --stdin"
                    .into(),
            });
        }
        let agent_id = self.resolve_optional_caller_id(caller)?;
        let notice = self
            .store
            .create_operator_notice("operator", &p.body, agent_id, now_ms)?;
        Ok(serde_json::to_value(notice).unwrap_or(Value::Null))
    }

    fn handle_ask_info(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: AskIdParams = parse_params(params)?;
        let ob = self.store.get_obligation(p.ask_id)?;
        let mut value = serde_json::to_value(ob).unwrap_or(Value::Null);
        value["delivery"] = self.store.ask_delivery(p.ask_id)?;
        value["replies"] = json!(self.store.reply_history(p.ask_id)?);
        Ok(value)
    }

    fn handle_schedule_list(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: ScheduleListParams = parse_params_or_default(params)?;
        if p.agent.is_some() && p.agent_id.is_some() {
            return Err(ServiceError::Invalid {
                code: "conflicting_target",
                message: "specify at most one of --agent or --agent-id".into(),
            });
        }
        let agent_filter = if let Some(name) = p.agent {
            Some(self.store.resolve_ready_by_name(&name)?.agent_id)
        } else {
            p.agent_id
        };
        let schedules = self.store.list_schedules(agent_filter, p.all)?;
        Ok(json!({ "schedules": schedules }))
    }

    fn handle_schedule_cancel(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: ScheduleCancelParams = parse_params(params)?;
        let caller_id = self.resolve_optional_caller_id(caller)?;
        match (p.schedule_id, p.delivery_id) {
            (Some(sched_id), None) => {
                let updated = self
                    .store
                    .cancel_schedule(sched_id, caller_id, &p.reason, now_ms)?;
                Ok(serde_json::to_value(updated).unwrap_or(Value::Null))
            }
            (None, Some(del_id)) => Ok(self
                .store
                .cancel_scheduled_delivery(del_id, caller_id, &p.reason, now_ms)?),
            _ => Err(ServiceError::Invalid {
                code: "conflicting_target",
                message: "specify exactly one of <schedule_id> or --delivery-id".into(),
            }),
        }
    }

    /// Declare a standalone `clear` after validating target, runtime compatibility, and settle gap.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on validation, incompatibility, or SQLite failure.
    pub fn prepare_clear(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        idempotency_key: Option<&str>,
        settle_gap_ms: i64,
        now_ms: i64,
    ) -> Result<PreparedClear, ServiceError> {
        let p: ClearParams = parse_params_or_default(params)?;
        let selector_count = usize::from(p.target.is_some())
            + usize::from(p.agent_id.is_some())
            + usize::from(p.incarnation_id.is_some());
        if selector_count > 1 {
            return Err(ServiceError::Invalid {
                code: "conflicting_target",
                message: "specify at most one of <target>, --agent-id, or --incarnation-id".into(),
            });
        }
        let target = if let Some(name) = p.target {
            self.store.resolve_ready_by_name(&name)?
        } else if let Some(id) = p.agent_id {
            self.store.resolve_by_id(id, true)?
        } else if let Some(inc_id) = p.incarnation_id {
            let rec = self.store.resolve_by_incarnation_id(inc_id)?;
            if rec.incarnation_state != Some(IncarnationState::Ready) {
                return Err(ServiceError::Invalid {
                    code: "not_ready",
                    message: format!(
                        "incarnation {inc_id} is not `ready`; check `crest who --all`"
                    ),
                });
            }
            rec
        } else {
            self.resolve_required_caller(caller)?
        };
        let clear = self
            .store
            .declare_clear(&target, settle_gap_ms, idempotency_key, now_ms)?;
        let remaining_settle_ms =
            self.store
                .remaining_prompt_settle_ms(clear.incarnation_id, settle_gap_ms, now_ms)?;
        Ok(PreparedClear {
            clear,
            remaining_settle_ms,
        })
    }

    /// Persist `submitted` intent for a standalone clear before sending Rex frames.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn mark_clear_submitted(
        &mut self,
        clear_id: ClearId,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self.store.mark_clear_submitted(clear_id, now_ms)?)
    }

    /// Complete a standalone clear after Rex accepted `/clear` or `/new`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn complete_clear_after_rex(
        &mut self,
        clear_id: ClearId,
        now_ms: i64,
    ) -> Result<ClearRecord, ServiceError> {
        Ok(self.store.complete_clear_after_rex(clear_id, now_ms)?)
    }

    /// Fail/reject a standalone clear when Rex blocked or rejected it prior to damage.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn fail_clear(
        &mut self,
        clear_id: ClearId,
        rejected: bool,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self.store.fail_clear(clear_id, rejected, detail, now_ms)?)
    }

    /// Record `unknown` outcome and operator notice for an interrupted standalone clear.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn mark_clear_unknown(
        &mut self,
        clear_id: ClearId,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self.store.mark_clear_unknown(clear_id, reason, now_ms)?)
    }

    /// Fetch a standalone `clear` record by ID.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on lookup or SQLite error.
    pub fn get_clear(&self, clear_id: ClearId) -> Result<ClearRecord, ServiceError> {
        Ok(self.store.get_clear(clear_id)?)
    }

    /// Create a durable context `renew` cycle or recurring policy using `settle_gap_ms`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on validation, backend incompatibility, duplicate active renew,
    /// or SQLite failure.
    pub fn handle_renew(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        settle_gap_ms: i64,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: RenewParams = parse_params(params)?;
        if p.prepare_prompt.trim().is_empty() || p.resume_prompt.trim().is_empty() {
            return Err(ServiceError::Invalid {
                code: "invalid_prompt",
                message: "renew requires non-empty --prepare-prompt and --prompt".into(),
            });
        }
        if p.due_in_ms.is_some() && p.due_at_ms.is_some() {
            return Err(ServiceError::Invalid {
                code: "conflicting_due_flags",
                message: "specify at most one of --due-in or --due-at/--due-at-ms".into(),
            });
        }
        if p.due_in_ms.is_some_and(|d| d <= 0) {
            return Err(ServiceError::Invalid {
                code: "invalid_due",
                message: "--due-in must be positive".into(),
            });
        }
        let requester_id = self.resolve_optional_caller_id(caller)?;
        let (agent_id, incarnation_id) = match (p.agent_id, p.incarnation_id) {
            (Some(aid), Some(iid)) => (aid, iid),
            (None, None) => {
                let caller_rec = self.resolve_required_caller(caller)?;
                let inc_id = caller_rec
                    .incarnation_id
                    .ok_or_else(|| ServiceError::Invalid {
                        code: "caller_not_ready",
                        message: "calling agent has no ready incarnation; run `crest whoami`, or `crest adopt` from your Rex block".into(),
                    })?;
                (caller_rec.agent_id, inc_id)
            }
            _ => {
                return Err(ServiceError::Invalid {
                    code: "incomplete_target",
                    message: "renew requires both --agent-id and --incarnation-id, or neither"
                        .into(),
                });
            }
        };
        let scheduled_at_ms = p
            .due_in_ms
            .map(|d| now_ms.saturating_add(d))
            .or(p.due_at_ms)
            .unwrap_or(now_ms);
        let rec = self.store.create_renew(RenewSpec {
            agent_id,
            incarnation_id,
            requester_agent_id: requester_id,
            prepare_prompt: &p.prepare_prompt,
            resume_prompt: &p.resume_prompt,
            on_timeout: p.on_timeout,
            prepare_timeout_ms: p.prepare_timeout_ms,
            every_ms: p.every_ms,
            scheduled_at_ms,
            settle_gap_ms,
            now_ms,
        })?;
        Ok(serde_json::to_value(rec).unwrap_or(Value::Null))
    }

    fn handle_renew_cancel(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: RenewCancelParams = parse_params(params)?;
        let caller_id = self.resolve_optional_caller_id(caller)?;
        let updated = self
            .store
            .cancel_renew(p.renew_id, caller_id, &p.reason, now_ms)?;
        Ok(serde_json::to_value(updated).unwrap_or(Value::Null))
    }

    /// Tick active-occupancy counters on scheduled `--every` renews from a live snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn tick_renew_occupancy(
        &mut self,
        snapshot: &RexSnapshot,
        max_sample_allowance_ms: i64,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self
            .store
            .tick_renew_occupancy(snapshot, max_sample_allowance_ms, now_ms)?)
    }

    /// Advance due renews to `Preparing` and resolve expired prepare deadlines.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn sweep_renew_prepare_and_timeouts(&mut self, now_ms: i64) -> Result<(), ServiceError> {
        Ok(self.store.sweep_renew_prepare_and_timeouts(now_ms)?)
    }

    /// Emit bounded clear-unproven silence notices and abandon post-injection unproven cycles.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn sweep_renew_silence_and_abandon(
        &mut self,
        silence_ms: i64,
        abandon_ms: i64,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self
            .store
            .sweep_renew_silence_and_abandon(silence_ms, abandon_ms, now_ms)?)
    }

    /// Claim the next `Ready` renew eligible for clear command dispatch.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn claim_next_renew_clear(
        &mut self,
        now_ms: i64,
    ) -> Result<Option<RenewClearWork>, ServiceError> {
        Ok(self.store.claim_next_renew_clear(now_ms)?)
    }

    /// Revert `Clearing -> Ready` when blocked before bytes were written.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn revert_renew_clear_blocked(
        &mut self,
        renew_id: RenewId,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self.store.revert_renew_clear_blocked(renew_id, now_ms)?)
    }

    /// Commit clear command outcome for an active renew cycle.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn commit_renew_clear_result(
        &mut self,
        renew_id: RenewId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        outcome: &str,
        detail: Option<&str>,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self.store.commit_renew_clear_result(
            renew_id,
            agent_id,
            incarnation_id,
            outcome,
            detail,
            now_ms,
        )?)
    }

    /// Claim the next `Clearing` renew eligible for resume prompt injection.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn claim_next_renew_inject(
        &mut self,
        now_ms: i64,
    ) -> Result<Option<RenewInjectWork>, ServiceError> {
        Ok(self.store.claim_next_renew_inject(now_ms)?)
    }

    /// Commit resume prompt injection outcome for an active renew cycle.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn commit_renew_inject_result(
        &mut self,
        work: &RenewInjectWork,
        outcome: DeliveryOutcome,
        detail: Option<&str>,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        Ok(self
            .store
            .commit_renew_inject_result(work, outcome, detail, now_ms)?)
    }

    /// Return whether any scheduled `--every` renew needs occupancy sampling.
    #[must_use]
    pub fn has_active_occupancy_renews(&self) -> bool {
        self.store.has_active_occupancy_renews()
    }

    fn handle_pending(
        &mut self,
        caller: &CallerContext,
        params: &Value,
    ) -> Result<Value, ServiceError> {
        let p: PendingParams = parse_params_or_default(params)?;
        let filter = if let Some(name) = p.agent {
            Some(self.store.resolve_ready_by_name(&name)?.agent_id)
        } else if p.mine {
            Some(self.resolve_required_caller(caller)?.agent_id)
        } else {
            None
        };
        let obligations = self.store.list_pending_obligations(filter)?;
        let unseen_cancellations = if let Some(agent_id) = filter {
            self.store.take_unseen_cancellations(agent_id)?
        } else {
            Vec::new()
        };
        Ok(json!({
            "obligations": obligations,
            "unseen_cancellations": unseen_cancellations,
        }))
    }

    fn handle_reminder_snooze(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: SnoozeParams = parse_params(params)?;
        let until_ms = match (p.duration_ms, p.until_ms) {
            (Some(dur), None) if dur > 0 => now_ms.saturating_add(dur),
            (None, Some(until)) if until > 0 => until,
            _ => {
                return Err(ServiceError::Invalid {
                    code: "invalid_duration",
                    message: "specify positive --for <dur> or --until-ms <ms>".into(),
                });
            }
        };
        let caller_rec = self.resolve_required_caller(caller)?;
        let updated =
            self.store
                .snooze_reminder_until(p.ask_id, caller_rec.agent_id, until_ms, now_ms)?;
        Ok(serde_json::to_value(updated).unwrap_or(Value::Null))
    }

    fn handle_reminder_interval(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: ReminderIntervalParams = parse_params(params)?;
        let caller_rec = self.resolve_required_caller(caller)?;
        let updated =
            self.store
                .set_reminder_interval(p.ask_id, caller_rec.agent_id, p.every_ms, now_ms)?;
        Ok(serde_json::to_value(updated).unwrap_or(Value::Null))
    }

    fn handle_reminder_disable(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: AskIdParams = parse_params(params)?;
        let caller_rec = self.resolve_required_caller(caller)?;
        let updated = self
            .store
            .disable_reminder(p.ask_id, caller_rec.agent_id, now_ms)?;
        Ok(serde_json::to_value(updated).unwrap_or(Value::Null))
    }

    fn handle_notices(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: NoticesParams = parse_params_or_default(params)?;
        let notices = self.store.list_notices(p.limit)?;
        Ok(json!({ "notices": notices }))
    }

    fn handle_waiter_register(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: WaiterRegisterParams = parse_params(params)?;
        let rec =
            self.store
                .register_waiter(&p.name, p.parent_id, p.parentless, p.persistent, now_ms)?;
        Ok(serde_json::to_value(rec).unwrap_or(Value::Null))
    }

    /// Retire a `socket_inbox` waiter and return owing-side cancellation work.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on missing/invalid/ambiguous target or SQLite error.
    pub fn handle_waiter_retire(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<WaiterRetireOutcome, ServiceError> {
        let p: WaiterRetireParams = parse_params(params)?;
        let agent = match (p.target.as_deref(), p.logical_id) {
            (Some(_), Some(_)) | (None, None) => {
                return Err(ServiceError::Invalid {
                    code: "invalid_target",
                    message: "waiter-retire requires exactly one of <alias> or --logical-id".into(),
                });
            }
            (Some(alias), None) => self.store.resolve_ready_by_name(alias)?,
            (None, Some(id)) => self.store.resolve_by_id(id, false)?,
        };
        Ok(self.store.retire_waiter(agent.agent_id, now_ms)?)
    }

    fn handle_replies_claim(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: RepliesClaimParams = parse_params(params)?;
        let caller_rec = self.resolve_pull_caller(caller)?;
        let res = self
            .store
            .claim_ask_pull_lease(p.ask_id, caller_rec.agent_id, now_ms)?;
        Ok(serde_json::to_value(res).unwrap_or(Value::Null))
    }

    /// Parse & execute `replies.poll`; returns [`PreparedRepliesPoll`] so the daemon can park long-polls.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on bad params, unauthorized caller, stale lease, or non-pull ask.
    pub fn prepare_replies_poll(
        &self,
        caller: &CallerContext,
        params: &Value,
    ) -> Result<PreparedRepliesPoll, ServiceError> {
        let p: RepliesPollParams = parse_params(params)?;
        let timeout_ms = p.timeout_ms.unwrap_or(0).min(60_000);
        let caller_rec = self.resolve_pull_caller(caller)?;
        let result =
            self.store
                .poll_ask_pull_events(p.ask_id, caller_rec.agent_id, p.after, p.lease_id)?;
        Ok(PreparedRepliesPoll {
            result,
            caller_id: caller_rec.agent_id,
            ask_id: p.ask_id,
            after: p.after,
            lease_id: p.lease_id,
            timeout_ms,
        })
    }

    /// Re-run `ask_pull_events` poll for an already authorized caller (used to wake long-polls).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on stale lease or SQLite error.
    pub fn poll_ask_pull_events(
        &self,
        ask_id: MessageId,
        caller_id: AgentId,
        after: i64,
        lease_id: Option<LeaseId>,
    ) -> Result<AskPullPollResult, ServiceError> {
        Ok(self
            .store
            .poll_ask_pull_events(ask_id, caller_id, after, lease_id)?)
    }

    fn handle_replies_ack(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: RepliesAckParams = parse_params(params)?;
        let caller_rec = self.resolve_pull_caller(caller)?;
        let res = self.store.ack_ask_pull_event(
            p.ask_id,
            p.message_id,
            p.lease,
            caller_rec.agent_id,
            now_ms,
        )?;
        Ok(serde_json::to_value(res).unwrap_or(Value::Null))
    }

    /// Parse & validate `inbox.claim` and mark waiter contact.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if `agent_id` is not an active `socket_inbox` waiter.
    pub fn claim_socket_inbox(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<AgentRecord, ServiceError> {
        let p: InboxClaimParams = parse_params(params)?;
        Ok(self.store.claim_socket_inbox(p.agent_id, now_ms)?)
    }

    /// Touch last-contact timestamp for `agent_id`.
    pub fn touch_waiter_contact(&mut self, agent_id: AgentId, now_ms: i64) {
        let _ = self.store.touch_waiter_contact(agent_id, now_ms);
    }

    /// Fetch due queued `socket_inbox` deliveries for `agent_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite error.
    pub fn list_due_socket_deliveries(
        &self,
        agent_id: AgentId,
        now_ms: i64,
    ) -> Result<Vec<SocketInboxDelivery>, ServiceError> {
        Ok(self.store.list_due_socket_deliveries(agent_id, now_ms)?)
    }

    /// Acknowledge a queued `socket_inbox` delivery.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if delivery does not match waiter or SQLite fails.
    pub fn ack_socket_delivery(
        &mut self,
        agent_id: AgentId,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        Ok(self
            .store
            .ack_socket_delivery(agent_id, delivery_id, now_ms)?)
    }

    /// Auto-retire disconnected `socket_inbox` waiters past `grace_ms`.
    pub fn sweep_expired_waiters(
        &mut self,
        connected: &HashSet<AgentId>,
        grace_ms: i64,
        now_ms: i64,
    ) -> Vec<WaiterRetireOutcome> {
        self.store
            .sweep_expired_waiters(connected, grace_ms, now_ms)
            .unwrap_or_default()
    }

    fn resolve_pull_caller(&self, caller: &CallerContext) -> Result<AgentRecord, ServiceError> {
        if let Some(id) = caller.sender_id {
            return Ok(self.store.resolve_by_id(id, false)?);
        }
        self.resolve_required_caller(caller)
    }

    fn resolve_or_derive_name(
        &self,
        explicit: Option<String>,
        cwd: &str,
        block_seed: &str,
    ) -> Result<String, ServiceError> {
        if let Some(name) = explicit {
            if !valid_crest_name(&name) {
                return Err(ServiceError::Invalid {
                    code: "invalid_name",
                    message: format!(
                        "invalid Crest alias `{name}`; aliases match ^[a-z][a-z0-9_-]{{0,31}}$"
                    ),
                });
            }
            return Ok(name);
        }
        let taken: Vec<String> = self
            .store
            .list_agents(false)?
            .into_iter()
            .map(|a| a.public_name)
            .collect();
        aligned_live_name(cwd, block_seed, taken).map_err(|err| ServiceError::Invalid {
            code: "invalid_name",
            message: err.to_string(),
        })
    }

    fn resolve_target(
        &self,
        alias: Option<&str>,
        agent_id: Option<AgentId>,
    ) -> Result<AgentRecord, ServiceError> {
        match (alias, agent_id) {
            (Some(_), Some(_)) => Err(ServiceError::Invalid {
                code: "ambiguous_target",
                message: "specify either a public alias or --recipient-id/--agent-id, not both"
                    .into(),
            }),
            (Some(name), None) => Ok(self.store.resolve_ready_by_name(name)?),
            (None, Some(id)) => Ok(self.store.resolve_by_id(id, true)?),
            (None, None) => Err(ServiceError::Invalid {
                code: "missing_target",
                message: "target agent alias or id is required; pass an alias or --agent-id ID"
                    .into(),
            }),
        }
    }

    /// Record the Rex block created for a `starting` launch before its readiness wait.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn record_starting_block(
        &mut self,
        prepared: &PreparedStart,
        block_id: &str,
    ) -> Result<(), ServiceError> {
        Ok(self
            .store
            .record_starting_block(prepared.launch.incarnation_id, block_id)?)
    }

    /// Fill a block-only caller's Rex session from Crest's own binding for that block.
    ///
    /// Rex exports `$REX_BLOCK` but not `$REX_SESSION` into blocks. Unbound blocks
    /// (first `adopt`) are filled later from a fresh snapshot.
    pub fn complete_caller_seat(&self, caller: &mut CallerContext) {
        if caller.rex_session_id.is_none()
            && let Some(blk) = caller.rex_block_id.as_deref()
            && let Ok(Some(sess)) = self.store.rex_session_for_block(blk)
        {
            caller.rex_session_id = Some(sess);
        }
    }

    fn resolve_required_caller(&self, caller: &CallerContext) -> Result<AgentRecord, ServiceError> {
        self.resolve_optional_caller(caller)?
            .ok_or_else(|| ServiceError::Invalid {
                code: "caller_unknown",
                message: "Cannot identify the caller. Check `crest who --all`. For an existing identity use --sender-id or --session. For an unregistered block see `crest adopt --help`.".into(),
            })
    }

    fn resolve_optional_caller(
        &self,
        caller: &CallerContext,
    ) -> Result<Option<AgentRecord>, ServiceError> {
        if let Some(id) = caller.sender_id {
            return Ok(Some(self.store.resolve_by_id(id, true)?));
        }
        if let Some(native) = caller.native_session_id.as_deref() {
            return Ok(Some(self.store.resolve_ready_by_native_session(native)?));
        }
        if let (Some(sess), Some(blk)) = (
            caller.rex_session_id.as_deref(),
            caller.rex_block_id.as_deref(),
        ) {
            return match self.store.resolve_ready_by_seat(sess, blk) {
                Ok(rec) => Ok(Some(rec)),
                Err(StoreError::NotFound(_)) => Ok(None),
                Err(err) => Err(err.into()),
            };
        }
        Ok(None)
    }

    fn resolve_optional_caller_id(
        &self,
        caller: &CallerContext,
    ) -> Result<Option<AgentId>, ServiceError> {
        Ok(self.resolve_optional_caller(caller)?.map(|a| a.agent_id))
    }
}

// Same precedence as resolve_optional_caller. Preserve the basis for the
// attribution even after the caller has handed off or changed names.
fn reply_source(caller: &CallerContext) -> &'static str {
    if caller.sender_id.is_some() {
        "sender_id"
    } else if caller.native_session_id.is_some() {
        "native_session"
    } else {
        "rex_block"
    }
}

fn validate_launch_params(p: &StartParams) -> Result<(), ServiceError> {
    if let LaunchBackend::Pinned { kind, executable } = &p.backend
        && (!std::path::Path::new(executable).is_absolute()
            || executable.contains('\0')
            || kind.trim().is_empty())
    {
        return Err(ServiceError::Invalid {
            code: "invalid_executable",
            message: "--executable requires an absolute program path and a backend name".into(),
        });
    }
    for assignment in &p.environment {
        let valid = assignment.split_once('=').is_some_and(|(key, value)| {
            !key.is_empty()
                && !key.starts_with("REX_")
                && !value.contains('\0')
                && key.bytes().enumerate().all(|(i, b)| {
                    b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit())
                })
        });
        if !valid {
            return Err(ServiceError::Invalid {
                code: "invalid_environment",
                message: "expected --env KEY=VALUE with a portable name outside REX_".into(),
            });
        }
    }
    let directory = std::path::Path::new(&p.cwd);
    if !directory.is_absolute() || !directory.join(".").is_dir() {
        return Err(ServiceError::Invalid {
            code: "invalid_cwd",
            message: "--cwd must be an existing, accessible directory on the Rex host".into(),
        });
    }
    if p.parentless && p.parent_id.is_some() {
        return Err(ServiceError::Invalid {
            code: "conflicting_parent",
            message: "specify either --parentless or --parent-id, not both".into(),
        });
    }
    if p.anchor_block.is_some() && p.window_id.is_some() {
        return Err(ServiceError::Invalid {
            code: "conflicting_placement",
            message: "cannot specify both --anchor-block and --window-id".into(),
        });
    }
    if let Some(r) = p.ratio
        && !(r > 0.0 && r < 1.0 && r.is_finite())
    {
        return Err(ServiceError::Invalid {
            code: "invalid_ratio",
            message: "--ratio must be strictly between 0.0 and 1.0".into(),
        });
    }
    Ok(())
}

/// Shape `reply` responses consistently with `tell`/`ask` by exposing top-level
/// `message_id`, `delivery_id`, and `outcome` alongside `receipt` and `obligation_state`.
fn reply_response(receipt: &Value, obligation_state: crate::domain::ObligationState) -> Value {
    let message_id = receipt.get("message_id").cloned().unwrap_or(Value::Null);
    let delivery_id = receipt.get("delivery_id").cloned().unwrap_or(Value::Null);
    let outcome = receipt.get("outcome").cloned().unwrap_or(Value::Null);
    json!({
        "message_id": message_id,
        "delivery_id": delivery_id,
        "outcome": outcome,
        "obligation_state": obligation_state,
        "receipt": receipt,
    })
}

fn build_retire_guard(
    agent: &AgentRecord,
    incarnation_id: IncarnationId,
) -> crate::rex::RetireGuard {
    let mut allowed_labels = vec![agent.public_name.clone()];
    if agent.incarnation_state == Some(IncarnationState::Superseded) {
        allowed_labels.push(superseded_rex_label(&agent.public_name, incarnation_id));
    }
    crate::rex::RetireGuard {
        allowed_labels,
        cwd: agent.home_cwd.clone(),
        backend_kind: agent.backend_kind.clone(),
    }
}

fn resolve_spawn_placement(
    caller: &CallerContext,
    p: &StartParams,
    session_id: &str,
    public_name: &str,
    snapshot: &RexSnapshot,
) -> (SpawnPlacement, bool) {
    let placed_blocks: Vec<&BlockObservation> = snapshot
        .blocks
        .iter()
        .filter(|b| b.session_id == session_id && b.placement == "placed" && !b.exited)
        .collect();
    let has_placed_blocks = !placed_blocks.is_empty();
    let anchor_block_id = p.anchor_block.clone().or_else(|| {
        caller
            .rex_block_id
            .as_deref()
            .filter(|blk| placed_blocks.iter().any(|b| b.block_id == *blk))
            .or_else(|| placed_blocks.first().map(|b| b.block_id.as_str()))
            .map(ToString::to_string)
    });

    let placement = match p.placement {
        PlacementMode::Split => SpawnPlacement::Split {
            direction: p.split_direction,
            side: p.split_side,
            anchor_id: if p.window_id.is_some() {
                None
            } else {
                anchor_block_id
            },
            window_id: p.window_id.clone(),
            ratio: p.ratio,
            focus: p.focus,
        },
        PlacementMode::Window => SpawnPlacement::Window {
            window_label: Some(
                p.window_label
                    .clone()
                    .unwrap_or_else(|| public_name.to_string()),
            ),
            focus: p.focus,
        },
        PlacementMode::Detached => SpawnPlacement::Detached,
    };
    (placement, has_placed_blocks)
}

fn validate_tell_timing(p: &TellParams) -> Result<(), ServiceError> {
    if p.due_in_ms.is_some() && p.due_at_ms.is_some() {
        return Err(ServiceError::Invalid {
            code: "conflicting_due_flags",
            message: "specify at most one of --due-in or --due-at/--due-at-ms".into(),
        });
    }
    if p.due_in_ms.is_some_and(|d| d <= 0) {
        return Err(ServiceError::Invalid {
            code: "invalid_due",
            message: "--due-in must be positive".into(),
        });
    }
    if p.due_at_ms.is_some_and(|ts| ts < 0) {
        return Err(ServiceError::Invalid {
            code: "invalid_due",
            message: "--due-at-ms must be non-negative".into(),
        });
    }
    if p.every_ms.is_some_and(|e| e <= 0) {
        return Err(ServiceError::Invalid {
            code: "invalid_interval",
            message: "--every must be positive".into(),
        });
    }
    Ok(())
}

fn parse_params<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T, ServiceError> {
    serde_json::from_value(params.clone()).map_err(|err| ServiceError::Invalid {
        code: "invalid_params",
        message: err.to_string(),
    })
}

fn parse_params_or_default<T: for<'de> Deserialize<'de> + Default>(
    params: &Value,
) -> Result<T, ServiceError> {
    if params.is_null() {
        Ok(T::default())
    } else {
        parse_params(params)
    }
}

/// Fill a block-only caller's Rex session from a fresh snapshot (Rex exports only `$REX_BLOCK`).
fn caller_with_snapshot_session(caller: &CallerContext, snapshot: &RexSnapshot) -> CallerContext {
    let mut caller = caller.clone();
    if caller.rex_session_id.is_none()
        && let Some(blk) = caller.rex_block_id.as_deref()
        && let Some(obs) = snapshot.blocks.iter().find(|b| b.block_id == blk)
    {
        caller.rex_session_id = Some(obs.session_id.clone());
    }
    caller
}

fn resolve_target_rex_session(
    explicit: Option<&str>,
    ambient: Option<&str>,
    snapshot: &RexSnapshot,
) -> Result<String, ServiceError> {
    if let Some(sess) = explicit.or(ambient) {
        if snapshot.sessions.iter().any(|s| s.session_id == sess) {
            return Ok(sess.to_string());
        }
        return Err(ServiceError::Invalid {
            code: "rex_session_not_found",
            message: format!("Rex session `{sess}` does not exist; list sessions with `rex ls`"),
        });
    }
    match snapshot.sessions.as_slice() {
        [only] => Ok(only.session_id.clone()),
        [] => Err(ServiceError::Invalid {
            code: "no_rex_sessions",
            message: "Rex server has no active sessions; create a Rex session first (`rex ls` lists them)".into(),
        }),
        _ => Err(ServiceError::Invalid {
            code: "ambiguous_rex_session",
            message: "multiple Rex sessions active; pass --rex-session".into(),
        }),
    }
}
