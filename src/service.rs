//! Coordination service wiring SQLite durability with Rex runtime operations.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::domain::{
    AgentId, DeliveryId, DeliveryOutcome, IncarnationId, IncarnationState, MessageId, MessageKind,
    OperationId, OperationOutcome, SubmissionEvidence,
};
use crate::envelope;
use crate::name::{aligned_live_name, is_default_rex_label, valid_crest_name};
use crate::rex::{BlockObservation, PromptInjectionResult, RexError, RexSnapshot};
use crate::store::{
    AgentRecord, DEFAULT_REMIND_INTERVAL_MS, DeclaredLaunch, LaunchSpec, NewMessageSpec,
    QueuedDelivery, RecoveryReport, Store, StoreError,
};
use crate::test_fault;

/// Caller identity hints passed on NDJSON RPC requests.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CallerContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rex_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rex_block_id: Option<String>,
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
            Self::Rex(RexError::Malformed(_)) => "rex_malformed",
        }
    }
}

/// Persisted `start` intent awaiting Rex spawn and optional readiness polling.
#[derive(Debug, Clone)]
pub struct PreparedStart {
    pub launch: DeclaredLaunch,
    pub session_id: String,
    pub anchor_block_id: Option<String>,
    pub has_placed_blocks: bool,
    pub public_name: String,
    pub cwd: String,
    pub backend: String,
    pub command: Vec<String>,
    pub wait_ready: Option<Duration>,
}

/// Result of preparing `adopt` against a fresh Rex snapshot.
#[derive(Debug, Clone)]
pub enum PreparedAdopt {
    /// Block already carried the desired label; launch committed immediately.
    Ready(Value),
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

/// Result of preparing a `cancel` request.
#[derive(Debug, Clone)]
pub struct PreparedCancel {
    pub updated_json: Value,
    pub delivery: Option<(QueuedDelivery, String)>,
}

/// Persisted `retire` intent awaiting Rex `block.close`.
#[derive(Debug, Clone)]
pub struct PreparedRetire {
    pub operation_id: OperationId,
    pub agent_id: AgentId,
    pub incarnation_id: IncarnationId,
    pub public_name: String,
    pub rex_session_id: String,
    pub rex_block_id: String,
}

#[derive(Debug, Deserialize)]
struct StartParams {
    name: Option<String>,
    cwd: String,
    #[serde(default = "default_backend")]
    backend: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    rex_session_id: Option<String>,
    #[serde(default)]
    wait_ready: bool,
    #[serde(default = "default_readiness_timeout_ms")]
    readiness_timeout_ms: u64,
}

fn default_backend() -> String {
    "codex".into()
}

const fn default_readiness_timeout_ms() -> u64 {
    5_000
}

#[derive(Debug, Deserialize)]
struct AdoptParams {
    name: Option<String>,
    #[serde(default)]
    backend: Option<String>,
    #[serde(default)]
    rex_session_id: Option<String>,
    #[serde(default)]
    rex_block_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SessionReportParams {
    native_session_id: String,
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
struct WhoParams {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    all: bool,
}

#[derive(Debug, Deserialize)]
struct TellParams {
    #[serde(default)]
    recipient: Option<String>,
    #[serde(default)]
    recipient_id: Option<AgentId>,
    body: String,
}

#[derive(Debug, Deserialize)]
struct AskParams {
    #[serde(default)]
    recipient: Option<String>,
    #[serde(default)]
    recipient_id: Option<AgentId>,
    body: String,
    #[serde(default)]
    remind_after_ms: Option<i64>,
    #[serde(default)]
    no_remind: bool,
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
    duration_ms: i64,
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
}

impl CrestService {
    /// Create a service instance owning `store`.
    #[must_use]
    pub const fn new(store: Store, observe_timeout: Duration) -> Self {
        Self {
            store,
            observe_timeout,
        }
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
            "who" | "whoami" | "ask_info" | "pending" | "notices"
        )
    }

    /// Look up a cached response for `req.idempotency_key` when applicable.
    #[must_use]
    pub fn check_idempotency(&self, req: &RpcRequest) -> Option<Value> {
        if !Self::is_mutating(&req.method) {
            return None;
        }
        let key = req.idempotency_key.as_deref()?;
        self.store.lookup_idempotency(key).ok().flatten()
    }

    /// Persist a successful response for `req.idempotency_key`.
    pub fn record_idempotency(&mut self, req: &RpcRequest, value: &Value, now_ms: i64) {
        if Self::is_mutating(&req.method)
            && let Some(key) = req.idempotency_key.as_deref()
        {
            let _ = self
                .store
                .record_idempotency(key, &req.method, value, now_ms);
        }
    }

    /// Handle synchronous DB-only RPC methods immediately; return `None` for async Rex methods.
    pub fn try_handle_sync(
        &mut self,
        req: &RpcRequest,
        now_ms: i64,
    ) -> Option<Result<Value, ServiceError>> {
        match req.method.as_str() {
            "session_report" => Some(self.handle_session_report(&req.caller, &req.params)),
            "whoami" => Some(self.handle_whoami(&req.caller)),
            "ask_info" => Some(self.handle_ask_info(&req.params)),
            "pending" => Some(self.handle_pending(&req.caller, &req.params)),
            "reminder_snooze" => {
                Some(self.handle_reminder_snooze(&req.caller, &req.params, now_ms))
            }
            "reminder_disable" => {
                Some(self.handle_reminder_disable(&req.caller, &req.params, now_ms))
            }
            "notices" => Some(self.handle_notices(&req.params)),
            "who" | "recover" | "adopt" | "start" | "tell" | "ask" | "reply" | "cancel"
            | "retire" => None,
            other => Some(Err(ServiceError::Invalid {
                code: "unknown_method",
                message: format!("unknown Crest method `{other}`"),
            })),
        }
    }

    /// Reconcile SQLite incarnations against a live Rex snapshot and return `(session, block, label)` repairs.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn reconcile_snapshot(
        &mut self,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<Vec<(String, String, String)>, ServiceError> {
        let live = self.store.reconcile_with_snapshot(snapshot, now_ms)?;
        let mut repairs = Vec::new();
        for rec in live {
            if let (Some(sess), Some(blk)) = (rec.rex_session_id, rec.rex_block_id)
                && let Some(obs) = snapshot.find_block(&sess, &blk)
                && is_default_rex_label(&obs.label)
            {
                repairs.push((sess, blk, rec.public_name));
            }
        }
        Ok(repairs)
    }

    /// Complete a `who` request after snapshot reconciliation.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on invalid params or SQLite failure.
    pub fn finish_who(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: WhoParams = if params.is_null() {
            WhoParams::default()
        } else {
            parse_params(params)?
        };
        let mut agents = self.store.list_agents(p.all)?;
        if let Some(name) = p.name {
            agents.retain(|a| a.public_name == name);
        }
        Ok(json!({ "agents": agents }))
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
    /// Returns [`ServiceError`] on validation, seat/alias conflict, or SQLite failure.
    pub fn prepare_start_with_snapshot(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<PreparedStart, ServiceError> {
        let p: StartParams = parse_params(params)?;
        if p.cwd.trim().is_empty() {
            return Err(ServiceError::Invalid {
                code: "invalid_cwd",
                message: "--cwd must not be empty".into(),
            });
        }

        let session_id = resolve_target_rex_session(
            p.rex_session_id.as_deref(),
            caller.rex_session_id.as_deref(),
            snapshot,
        )?;
        let parent_agent_id = self.resolve_optional_caller_id(caller)?;
        let public_name =
            self.resolve_or_derive_name(p.name, &p.cwd, &format!("{session_id}-new"))?;

        let placed_blocks: Vec<&BlockObservation> = snapshot
            .blocks
            .iter()
            .filter(|b| b.session_id == session_id && b.placement == "placed" && !b.exited)
            .collect();
        let has_placed_blocks = !placed_blocks.is_empty();
        let anchor_block_id = caller
            .rex_block_id
            .as_deref()
            .filter(|blk| placed_blocks.iter().any(|b| b.block_id == *blk))
            .or_else(|| placed_blocks.first().map(|b| b.block_id.as_str()))
            .map(ToString::to_string);

        let pending_placeholder = format!("pending:{public_name}:{now_ms}");
        let launch = self.store.declare_launch(LaunchSpec {
            kind: "start",
            public_name: &public_name,
            home_cwd: &p.cwd,
            parent_agent_id,
            rex_session_id: &session_id,
            rex_block_id: &pending_placeholder,
            backend_kind: &p.backend,
            now_ms,
        })?;
        self.store
            .mark_operation_submitted(launch.operation_id, now_ms)?;

        let mut command = Vec::with_capacity(1 + p.args.len());
        command.push(p.backend.clone());
        command.extend(p.args.iter().cloned());

        Ok(PreparedStart {
            launch,
            session_id,
            anchor_block_id,
            has_placed_blocks,
            public_name,
            cwd: p.cwd,
            backend: p.backend,
            command,
            wait_ready: p
                .wait_ready
                .then(|| Duration::from_millis(p.readiness_timeout_ms)),
        })
    }

    /// Commit a failed or unknown `start` when Rex spawn fails.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] after persisting the non-accepted launch outcome.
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
                &err.to_string(),
                now_ms,
            );
            err.into()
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
            "Rex block ({}, {block_id}) did not report OSC 7501 readiness within {timeout:?}",
            prepared.session_id
        );
        let _ = self.store.commit_launch_outcome(
            prepared.launch,
            OperationOutcome::Unknown,
            IncarnationState::Unknown,
            &message,
            now_ms,
        );
        ServiceError::Invalid {
            code: "readiness_timeout",
            message,
        }
    }

    /// Commit a successful `start` launch as `ready`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn commit_start_ready(
        &mut self,
        prepared: &PreparedStart,
        block_id: &str,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        test_fault::pause("start_after_response_before_commit");
        self.store
            .commit_launch_ready(prepared.launch, block_id, now_ms)?;
        Ok(json!({
            "agent_id": prepared.launch.agent_id,
            "incarnation_id": prepared.launch.incarnation_id,
            "operation_id": prepared.launch.operation_id,
            "public_name": prepared.public_name,
            "home_cwd": prepared.cwd,
            "rex_session_id": prepared.session_id,
            "rex_block_id": block_id,
            "backend_kind": prepared.backend,
            "state": IncarnationState::Ready,
        }))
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
        let session_id = p
            .rex_session_id
            .or_else(|| caller.rex_session_id.clone())
            .ok_or_else(|| ServiceError::Invalid {
                code: "missing_rex_seat",
                message: "adopt requires --rex-session or ambient $REX_SESSION".into(),
            })?;
        let block_id = p
            .rex_block_id
            .or_else(|| caller.rex_block_id.clone())
            .ok_or_else(|| ServiceError::Invalid {
                code: "missing_rex_seat",
                message: "adopt requires --rex-block or ambient $REX_BLOCK".into(),
            })?;

        let block = snapshot.find_block(&session_id, &block_id).ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "Rex block ({session_id}, {block_id}) not found"
            )))
        })?;
        if block.exited {
            return Err(ServiceError::Invalid {
                code: "block_exited",
                message: format!("Rex block ({session_id}, {block_id}) has already exited"),
            });
        }

        let home_cwd = block
            .cwd
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "/".into());
        let public_name = self.resolve_or_derive_name(p.name, &home_cwd, &block_id)?;

        // Fail closed if Rex already has a different non-default label on this block.
        if !is_default_rex_label(&block.label) && block.label != public_name {
            return Err(ServiceError::Invalid {
                code: "label_conflict",
                message: format!(
                    "Rex block ({session_id}, {block_id}) already carries label `{}`; expected empty/default or `{public_name}`",
                    block.label
                ),
            });
        }

        let backend_kind = p
            .backend
            .or_else(|| block.foreground_name.clone())
            .unwrap_or_else(|| "unknown".into());

        let launch = self.store.declare_launch(LaunchSpec {
            kind: "adopt",
            public_name: &public_name,
            home_cwd: &home_cwd,
            parent_agent_id: None,
            rex_session_id: &session_id,
            rex_block_id: &block_id,
            backend_kind: &backend_kind,
            now_ms,
        })?;

        if block.label != public_name {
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

        self.store.commit_launch_ready(launch, &block_id, now_ms)?;
        Ok(PreparedAdopt::Ready(json!({
            "agent_id": launch.agent_id,
            "incarnation_id": launch.incarnation_id,
            "operation_id": launch.operation_id,
            "public_name": public_name,
            "home_cwd": home_cwd,
            "rex_session_id": session_id,
            "rex_block_id": block_id,
            "backend_kind": backend_kind,
            "state": IncarnationState::Ready,
        })))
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
    ) -> Result<Value, ServiceError> {
        if let Err(err) = res {
            self.store.commit_launch_outcome(
                launch,
                OperationOutcome::Unknown,
                IncarnationState::Unknown,
                &err.to_string(),
                now_ms,
            )?;
            return Err(err.into());
        }
        self.store.commit_launch_ready(launch, block_id, now_ms)?;
        Ok(json!({
            "agent_id": launch.agent_id,
            "incarnation_id": launch.incarnation_id,
            "operation_id": launch.operation_id,
            "public_name": public_name,
            "home_cwd": home_cwd,
            "rex_session_id": session_id,
            "rex_block_id": block_id,
            "backend_kind": backend_kind,
            "state": IncarnationState::Ready,
        }))
    }

    /// Persist a `tell` message and queued delivery before dispatching Rex I/O.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on validation, target lookup, or SQLite failure.
    pub fn prepare_tell(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<(QueuedDelivery, String), ServiceError> {
        let p: TellParams = parse_params(params)?;
        let sender = self.resolve_optional_caller(caller)?;
        let sender_name = sender
            .as_ref()
            .map_or_else(|| "operator".to_string(), |a| a.public_name.clone());
        let recipient = self.resolve_target(p.recipient.as_deref(), p.recipient_id)?;

        let queued = self.store.create_message_and_delivery(
            NewMessageSpec {
                kind: MessageKind::Tell,
                sender_agent_id: sender.as_ref().map(|a| a.agent_id),
                recipient: &recipient,
                reply_to_message_id: None,
                body: &p.body,
                remind_interval_ms: None,
                now_ms,
            },
            |msg_id| {
                envelope::render_tell(&sender_name, &msg_id.to_string(), &p.body)
                    .map_err(|e| e.to_string())
            },
        )?;
        let item = self.load_queued_or_err(queued.delivery_id)?;
        Ok((item, recipient.public_name))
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
    ) -> Result<(QueuedDelivery, String), ServiceError> {
        let p: AskParams = parse_params(params)?;
        let sender = self.resolve_required_caller(caller)?;
        let recipient = self.resolve_target(p.recipient.as_deref(), p.recipient_id)?;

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
                now_ms,
            },
            |msg_id| {
                envelope::render_ask(&sender.public_name, &msg_id.to_string(), &p.body)
                    .map_err(|e| e.to_string())
            },
        )?;
        let item = self.load_queued_or_err(queued.delivery_id)?;
        Ok((item, recipient.public_name))
    }

    /// Persist a `reply` (`--progress` or `--final`) before dispatching Rex I/O.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if caller is not the owing agent, obligation is terminal, or SQLite fails.
    pub fn prepare_reply(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<(QueuedDelivery, String, MessageId), ServiceError> {
        let p: ReplyParams = parse_params(params)?;
        if p.progress == p.r#final {
            return Err(ServiceError::Invalid {
                code: "invalid_reply_mode",
                message: "specify exactly one of --progress or --final".into(),
            });
        }
        let sender = self.resolve_required_caller(caller)?;
        let ob = self.store.get_obligation(p.ask_id)?;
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
                message: format!("ask {} is already `{}`", ob.ask_message_id, ob.state),
            });
        }

        let recipient = self.store.resolve_by_id(ob.waiting_agent_id, true)?;
        let kind = if p.r#final {
            MessageKind::FinalReply
        } else {
            MessageKind::ProgressReply
        };
        let ask_str = ob.ask_message_id.to_string();

        let queued = self.store.create_message_and_delivery(
            NewMessageSpec {
                kind,
                sender_agent_id: Some(sender.agent_id),
                recipient: &recipient,
                reply_to_message_id: Some(ob.ask_message_id),
                body: &p.body,
                remind_interval_ms: None,
                now_ms,
            },
            |msg_id| {
                let msg_str = msg_id.to_string();
                if p.r#final {
                    envelope::render_final(&sender.public_name, &ask_str, &msg_str, &p.body)
                        .map_err(|e| e.to_string())
                } else {
                    envelope::render_progress(&sender.public_name, &ask_str, &msg_str, &p.body)
                        .map_err(|e| e.to_string())
                }
            },
        )?;
        let item = self.load_queued_or_err(queued.delivery_id)?;
        Ok((item, recipient.public_name, ob.ask_message_id))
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
        Ok(json!({
            "receipt": receipt,
            "obligation_state": updated.state,
        }))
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

        let delivery = if let Ok(counterparty) = self.store.resolve_by_id(counterparty_id, true) {
            let ask_str = updated.ask_message_id.to_string();
            let waiting_cancelled = caller_rec.agent_id == updated.waiting_agent_id;
            let queued = self.store.create_message_and_delivery(
                NewMessageSpec {
                    kind: MessageKind::SystemCancellation,
                    sender_agent_id: None,
                    recipient: &counterparty,
                    reply_to_message_id: Some(updated.ask_message_id),
                    body: &p.reason,
                    remind_interval_ms: None,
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
            let item = self.load_queued_or_err(queued.delivery_id)?;
            Some((item, counterparty.public_name))
        } else {
            None
        };

        Ok(PreparedCancel {
            updated_json: serde_json::to_value(updated).unwrap_or(Value::Null),
            delivery,
        })
    }

    /// Declare and mark `submitted` a `retire` operation before calling Rex `block.close`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if target is missing or not `Ready`.
    pub fn prepare_retire(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedRetire, ServiceError> {
        let p: RetireParams = parse_params(params)?;
        let agent = self.resolve_target(p.target.as_deref(), p.agent_id)?;
        let incarnation_id = agent.incarnation_id.ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation",
                agent.public_name
            )))
        })?;
        let rex_session_id = agent.rex_session_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_session_id".into()))
        })?;
        let rex_block_id = agent.rex_block_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_block_id".into()))
        })?;

        let operation_id = self.store.declare_retire(&agent, now_ms)?;
        self.store.mark_operation_submitted(operation_id, now_ms)?;
        Ok(PreparedRetire {
            operation_id,
            agent_id: agent.agent_id,
            incarnation_id,
            public_name: agent.public_name,
            rex_session_id,
            rex_block_id,
        })
    }

    /// Commit the outcome of `retire` after Rex `block.close` completes.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if Rex failed or SQLite failed.
    pub fn finish_retire(
        &mut self,
        prepared: &PreparedRetire,
        res: Result<(), RexError>,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        if let Err(err) = res {
            let outcome = match &err {
                RexError::Rejected { .. } => OperationOutcome::Rejected,
                _ => OperationOutcome::Unknown,
            };
            self.store.commit_retire_non_accepted(
                prepared.operation_id,
                prepared.agent_id,
                prepared.incarnation_id,
                outcome,
                &err.to_string(),
                now_ms,
            )?;
            return Err(err.into());
        }

        let orphaned = self.store.commit_retire_accepted(
            prepared.operation_id,
            prepared.agent_id,
            prepared.incarnation_id,
            now_ms,
        )?;

        Ok(json!({
            "agent_id": prepared.agent_id,
            "incarnation_id": prepared.incarnation_id,
            "operation_id": prepared.operation_id,
            "public_name": prepared.public_name,
            "state": IncarnationState::Ended,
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
    ) -> Result<(), ServiceError> {
        test_fault::pause("deliver_before_write");
        self.store.mark_delivery_submitted(delivery_id, now_ms)?;
        Ok(())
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
                self.store.commit_delivery_outcome(
                    item,
                    DeliveryOutcome::Queued,
                    SubmissionEvidence::Unchecked,
                    None,
                    now_ms,
                )?;
                self.store
                    .mark_delivery_held(item.delivery_id, "interactive_blocked", now_ms)?;
                Ok(DeliveryReceipt {
                    message_id: item.message_id,
                    delivery_id: item.delivery_id,
                    recipient_agent_id: item.target_agent_id,
                    recipient_name: recipient_name.to_string(),
                    outcome: DeliveryOutcome::Queued,
                    submission_evidence: SubmissionEvidence::Unchecked,
                    hold_reason: Some("interactive_blocked".into()),
                    error: None,
                })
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

    /// Generate due reminder messages + queued deliveries in SQLite for the tick loop.
    pub fn generate_due_reminders(&mut self, now_ms: i64) {
        if let Ok(due) = self.store.take_due_reminders(now_ms) {
            for ob in due {
                if let Ok(recipient) = self.store.resolve_by_id(ob.owing_agent_id, true) {
                    let ask_str = ob.ask_message_id.to_string();
                    let _ = self.store.create_message_and_delivery(
                        NewMessageSpec {
                            kind: MessageKind::Reminder,
                            sender_agent_id: None,
                            recipient: &recipient,
                            reply_to_message_id: Some(ob.ask_message_id),
                            body: "",
                            remind_interval_ms: None,
                            now_ms,
                        },
                        |_| {
                            envelope::render_reminder(&ob.waiting_name, &ask_str)
                                .map_err(|e| e.to_string())
                        },
                    );
                }
            }
        }
    }

    /// List all currently queued deliveries targeting `Ready` incarnations.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn list_queued_deliveries(&self) -> Result<Vec<QueuedDelivery>, StoreError> {
        self.store.list_queued_deliveries()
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

    fn handle_session_report(
        &mut self,
        caller: &CallerContext,
        params: &Value,
    ) -> Result<Value, ServiceError> {
        let p: SessionReportParams = parse_params(params)?;
        if p.native_session_id.trim().is_empty() {
            return Err(ServiceError::Invalid {
                code: "invalid_native_session",
                message: "--session-id must not be empty".into(),
            });
        }
        let session_id = p
            .rex_session_id
            .or_else(|| caller.rex_session_id.clone())
            .ok_or_else(|| ServiceError::Invalid {
                code: "missing_rex_seat",
                message: "session-report requires --rex-session or ambient $REX_SESSION".into(),
            })?;
        let block_id = p
            .rex_block_id
            .or_else(|| caller.rex_block_id.clone())
            .ok_or_else(|| ServiceError::Invalid {
                code: "missing_rex_seat",
                message: "session-report requires --rex-block or ambient $REX_BLOCK".into(),
            })?;

        let rec = self.store.record_native_session(
            &session_id,
            &block_id,
            &p.backend,
            &p.native_session_id,
        )?;
        Ok(serde_json::to_value(rec).unwrap_or(Value::Null))
    }

    fn handle_whoami(&self, caller: &CallerContext) -> Result<Value, ServiceError> {
        let rec = self.resolve_required_caller(caller)?;
        Ok(serde_json::to_value(rec).unwrap_or(Value::Null))
    }

    fn handle_ask_info(&self, params: &Value) -> Result<Value, ServiceError> {
        let p: AskIdParams = parse_params(params)?;
        let ob = self.store.get_obligation(p.ask_id)?;
        Ok(serde_json::to_value(ob).unwrap_or(Value::Null))
    }

    fn handle_pending(
        &self,
        caller: &CallerContext,
        params: &Value,
    ) -> Result<Value, ServiceError> {
        let p: PendingParams = if params.is_null() {
            PendingParams::default()
        } else {
            parse_params(params)?
        };
        let filter = if let Some(name) = p.agent {
            Some(self.store.resolve_ready_by_name(&name)?.agent_id)
        } else if p.mine {
            Some(self.resolve_required_caller(caller)?.agent_id)
        } else {
            None
        };
        let obligations = self.store.list_pending_obligations(filter)?;
        Ok(json!({ "obligations": obligations }))
    }

    fn handle_reminder_snooze(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: SnoozeParams = parse_params(params)?;
        if p.duration_ms <= 0 {
            return Err(ServiceError::Invalid {
                code: "invalid_duration",
                message: "snooze duration must be positive".into(),
            });
        }
        let caller_rec = self.resolve_required_caller(caller)?;
        let updated =
            self.store
                .snooze_reminder(p.ask_id, caller_rec.agent_id, p.duration_ms, now_ms)?;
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
        let p: NoticesParams = if params.is_null() {
            NoticesParams::default()
        } else {
            parse_params(params)?
        };
        let notices = self.store.list_notices(p.limit)?;
        Ok(json!({ "notices": notices }))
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
                    message: format!("invalid Crest alias `{name}`"),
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
                message: "target agent alias or id is required".into(),
            }),
        }
    }

    fn resolve_required_caller(&self, caller: &CallerContext) -> Result<AgentRecord, ServiceError> {
        self.resolve_optional_caller(caller)?
            .ok_or_else(|| ServiceError::Invalid {
                code: "caller_unknown",
                message: "cannot identify caller; run inside an adopted/started Rex block or pass --sender-id / --session".into(),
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

fn parse_params<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T, ServiceError> {
    serde_json::from_value(params.clone()).map_err(|err| ServiceError::Invalid {
        code: "invalid_params",
        message: err.to_string(),
    })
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
            message: format!("Rex session `{sess}` does not exist"),
        });
    }
    match snapshot.sessions.as_slice() {
        [only] => Ok(only.session_id.clone()),
        [] => Err(ServiceError::Invalid {
            code: "no_rex_sessions",
            message: "Rex server has no active sessions".into(),
        }),
        _ => Err(ServiceError::Invalid {
            code: "ambiguous_rex_session",
            message: "multiple Rex sessions active; pass --rex-session".into(),
        }),
    }
}
