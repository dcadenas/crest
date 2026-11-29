//! Coordination service wiring SQLite durability with Rex runtime operations.

use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::domain::{
    AgentId, DeliveryId, DeliveryOutcome, IncarnationState, MessageId, MessageKind,
    OperationOutcome, OscState, SubmissionEvidence,
};
use crate::envelope;
use crate::name::{aligned_live_name, is_default_rex_label, valid_crest_name};
use crate::rex::{
    BlockObservation, PromptInjectionResult, RexClient, RexConnection, RexError, RexSnapshot,
};
use crate::store::{
    AgentRecord, DEFAULT_REMIND_INTERVAL_MS, LaunchSpec, NewMessageSpec, QueuedDelivery, Store,
    StoreError,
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

#[derive(Debug, Serialize)]
struct DeliveryReceipt {
    message_id: MessageId,
    delivery_id: DeliveryId,
    recipient_agent_id: AgentId,
    recipient_name: String,
    outcome: DeliveryOutcome,
    submission_evidence: SubmissionEvidence,
    #[serde(skip_serializing_if = "Option::is_none")]
    hold_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// Core Crest service coordinating SQLite and Rex.
#[derive(Debug)]
pub struct CrestService {
    store: Store,
    rex: RexClient,
    observe_timeout: Duration,
}

impl CrestService {
    /// Create a service instance owning `store` and targeting `rex`.
    #[must_use]
    pub fn new(store: Store, rex: RexClient, observe_timeout: Duration) -> Self {
        Self {
            store,
            rex,
            observe_timeout,
        }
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

    /// Dispatch one NDJSON RPC request and return an [`RpcResponse`].
    #[must_use]
    pub fn handle_request(&mut self, req: &RpcRequest) -> RpcResponse {
        let now_ms = Store::now_ms();
        let is_mutating = !matches!(
            req.method.as_str(),
            "who" | "whoami" | "ask_info" | "pending" | "notices"
        );
        if is_mutating
            && let Some(key) = req.idempotency_key.as_deref()
            && let Ok(Some(cached)) = self.store.lookup_idempotency(key)
        {
            return RpcResponse::success(cached);
        }

        match self.dispatch(req, now_ms) {
            Ok(value) => {
                if is_mutating && let Some(key) = req.idempotency_key.as_deref() {
                    let _ = self
                        .store
                        .record_idempotency(key, &req.method, &value, now_ms);
                }
                RpcResponse::success(value)
            }
            Err(err) => RpcResponse::failure(err.code(), err.to_string()),
        }
    }

    /// Periodic daemon tick: drain queued deliveries (e.g. blocks leaving `blocked`)
    /// and send due ask reminders.
    pub fn tick(&mut self) {
        let now_ms = Store::now_ms();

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

        if let Ok(queued) = self.store.list_queued_deliveries() {
            for item in queued {
                let _ = self.deliver_one(&item, now_ms);
            }
        }
    }

    fn dispatch(&mut self, req: &RpcRequest, now_ms: i64) -> Result<Value, ServiceError> {
        match req.method.as_str() {
            "start" => self.handle_start(&req.caller, &req.params, now_ms),
            "adopt" => self.handle_adopt(&req.caller, &req.params, now_ms),
            "session_report" => self.handle_session_report(&req.caller, &req.params),
            "who" => self.handle_who(&req.params, now_ms),
            "whoami" => self.handle_whoami(&req.caller),
            "tell" => self.handle_tell(&req.caller, &req.params, now_ms),
            "ask" => self.handle_ask(&req.caller, &req.params, now_ms),
            "reply" => self.handle_reply(&req.caller, &req.params, now_ms),
            "ask_info" => self.handle_ask_info(&req.params),
            "pending" => self.handle_pending(&req.caller, &req.params),
            "reminder_snooze" => self.handle_reminder_snooze(&req.caller, &req.params, now_ms),
            "reminder_disable" => self.handle_reminder_disable(&req.caller, &req.params, now_ms),
            "cancel" => self.handle_cancel(&req.caller, &req.params, now_ms),
            "retire" => self.handle_retire(&req.params, now_ms),
            "notices" => self.handle_notices(&req.params),
            "recover" => self.handle_recover(now_ms),
            other => Err(ServiceError::Invalid {
                code: "unknown_method",
                message: format!("unknown Crest method `{other}`"),
            }),
        }
    }

    fn reconcile_snapshot(&mut self, now_ms: i64) -> Result<RexSnapshot, ServiceError> {
        let mut conn = self.rex.connect()?;
        let snapshot = conn.snapshot()?;
        let live = self.store.reconcile_with_snapshot(&snapshot, now_ms)?;
        for rec in live {
            if let (Some(sess), Some(blk)) = (rec.rex_session_id, rec.rex_block_id)
                && let Some(obs) = snapshot.find_block(&sess, &blk)
                && is_default_rex_label(&obs.label)
            {
                let _ = conn.set_block_label(&sess, &blk, &rec.public_name);
            }
        }
        Ok(snapshot)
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

    fn handle_start(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: StartParams = parse_params(params)?;
        if p.cwd.trim().is_empty() {
            return Err(ServiceError::Invalid {
                code: "invalid_cwd",
                message: "--cwd must not be empty".into(),
            });
        }

        let snapshot = self.reconcile_snapshot(now_ms)?;
        let session_id = resolve_target_rex_session(
            p.rex_session_id.as_deref(),
            caller.rex_session_id.as_deref(),
            &snapshot,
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
            .or_else(|| placed_blocks.first().map(|b| b.block_id.as_str()));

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

        let mut command = Vec::with_capacity(1 + p.args.len());
        command.push(p.backend.clone());
        command.extend(p.args.iter().cloned());

        let block_id = self.spawn_and_commit_start(
            launch,
            &session_id,
            anchor_block_id,
            has_placed_blocks,
            &public_name,
            &p.cwd,
            &command,
            p.wait_ready
                .then(|| Duration::from_millis(p.readiness_timeout_ms)),
        )?;

        Ok(json!({
            "agent_id": launch.agent_id,
            "incarnation_id": launch.incarnation_id,
            "operation_id": launch.operation_id,
            "public_name": public_name,
            "home_cwd": p.cwd,
            "rex_session_id": session_id,
            "rex_block_id": block_id,
            "backend_kind": p.backend,
            "state": IncarnationState::Ready,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_and_commit_start(
        &mut self,
        launch: crate::store::DeclaredLaunch,
        session_id: &str,
        anchor_block_id: Option<&str>,
        has_placed_blocks: bool,
        public_name: &str,
        cwd: &str,
        command: &[String],
        wait_ready: Option<Duration>,
    ) -> Result<String, ServiceError> {
        self.store
            .mark_operation_submitted(launch.operation_id, Store::now_ms())?;

        let mut conn = match self.rex.connect() {
            Ok(c) => c,
            Err(err) => {
                self.store.commit_launch_outcome(
                    launch,
                    OperationOutcome::Failed,
                    IncarnationState::Failed,
                    &err.to_string(),
                    Store::now_ms(),
                )?;
                return Err(err.into());
            }
        };

        let block_id = match conn.spawn_terminal(
            session_id,
            anchor_block_id,
            has_placed_blocks,
            public_name,
            cwd,
            command,
        ) {
            Ok(id) => id,
            Err(RexError::Rejected { message, .. }) => {
                self.store.commit_launch_outcome(
                    launch,
                    OperationOutcome::Rejected,
                    IncarnationState::Failed,
                    &message,
                    Store::now_ms(),
                )?;
                return Err(ServiceError::Invalid {
                    code: "rex_rejected",
                    message,
                });
            }
            Err(err) => {
                self.store.commit_launch_outcome(
                    launch,
                    OperationOutcome::Unknown,
                    IncarnationState::Unknown,
                    &err.to_string(),
                    Store::now_ms(),
                )?;
                return Err(err.into());
            }
        };

        if let Some(timeout) = wait_ready {
            wait_for_rex_readiness(&mut conn, session_id, &block_id, timeout)?;
        }

        test_fault::pause("start_after_response_before_commit");
        self.store
            .commit_launch_ready(launch, &block_id, Store::now_ms())?;
        Ok(block_id)
    }

    fn handle_adopt(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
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

        let snapshot = self.reconcile_snapshot(now_ms)?;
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
                .mark_operation_submitted(launch.operation_id, Store::now_ms())?;
            let mut conn = self.rex.connect()?;
            if let Err(err) = conn.set_block_label(&session_id, &block_id, &public_name) {
                self.store.commit_launch_outcome(
                    launch,
                    OperationOutcome::Unknown,
                    IncarnationState::Unknown,
                    &err.to_string(),
                    Store::now_ms(),
                )?;
                return Err(err.into());
            }
        }

        self.store
            .commit_launch_ready(launch, &block_id, Store::now_ms())?;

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

    fn handle_who(&mut self, params: &Value, now_ms: i64) -> Result<Value, ServiceError> {
        let p: WhoParams = if params.is_null() {
            WhoParams::default()
        } else {
            parse_params(params)?
        };
        let _ = self.reconcile_snapshot(now_ms);
        let mut agents = self.store.list_agents(p.all)?;
        if let Some(name) = p.name {
            agents.retain(|a| a.public_name == name);
        }
        Ok(json!({ "agents": agents }))
    }

    fn handle_whoami(&self, caller: &CallerContext) -> Result<Value, ServiceError> {
        let rec = self.resolve_required_caller(caller)?;
        Ok(serde_json::to_value(rec).unwrap_or(Value::Null))
    }

    fn handle_tell(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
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

        let receipt = self.deliver_by_id(queued.delivery_id, &recipient.public_name, now_ms)?;
        Ok(serde_json::to_value(receipt).unwrap_or(Value::Null))
    }

    fn handle_ask(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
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

        let receipt = self.deliver_by_id(queued.delivery_id, &recipient.public_name, now_ms)?;
        Ok(serde_json::to_value(receipt).unwrap_or(Value::Null))
    }

    fn handle_reply(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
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

        let receipt = self.deliver_by_id(queued.delivery_id, &recipient.public_name, now_ms)?;
        let updated = self.store.get_obligation(ob.ask_message_id)?;
        Ok(json!({
            "receipt": receipt,
            "obligation_state": updated.state,
        }))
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

    fn handle_cancel(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: CancelParams = parse_params(params)?;
        let caller_rec = self.resolve_required_caller(caller)?;
        let (updated, counterparty_id) =
            self.store
                .cancel_obligation(p.ask_id, caller_rec.agent_id, &p.reason, now_ms)?;

        let mut notification_receipt = None;
        if let Ok(counterparty) = self.store.resolve_by_id(counterparty_id, true) {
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
            notification_receipt =
                Some(self.deliver_by_id(queued.delivery_id, &counterparty.public_name, now_ms)?);
        }

        Ok(json!({
            "obligation": updated,
            "notification_receipt": notification_receipt,
        }))
    }

    fn handle_retire(&mut self, params: &Value, now_ms: i64) -> Result<Value, ServiceError> {
        let p: RetireParams = parse_params(params)?;
        let agent = self.resolve_target(p.target.as_deref(), p.agent_id)?;
        let inc_id = agent.incarnation_id.ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound(format!(
                "agent `{}` has no ready incarnation",
                agent.public_name
            )))
        })?;
        let sess = agent.rex_session_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_session_id".into()))
        })?;
        let blk = agent.rex_block_id.clone().ok_or_else(|| {
            ServiceError::Store(StoreError::NotFound("missing rex_block_id".into()))
        })?;

        let op_id = self.store.declare_retire(&agent, now_ms)?;
        self.store
            .mark_operation_submitted(op_id, Store::now_ms())?;

        let mut conn = match self.rex.connect() {
            Ok(c) => c,
            Err(err) => {
                self.store.commit_retire_non_accepted(
                    op_id,
                    agent.agent_id,
                    inc_id,
                    OperationOutcome::Failed,
                    &err.to_string(),
                    Store::now_ms(),
                )?;
                return Err(err.into());
            }
        };

        if let Err(err) = conn.close_block(&sess, &blk) {
            let outcome = match &err {
                RexError::Rejected { .. } => OperationOutcome::Rejected,
                _ => OperationOutcome::Unknown,
            };
            self.store.commit_retire_non_accepted(
                op_id,
                agent.agent_id,
                inc_id,
                outcome,
                &err.to_string(),
                Store::now_ms(),
            )?;
            return Err(err.into());
        }

        let orphaned =
            self.store
                .commit_retire_accepted(op_id, agent.agent_id, inc_id, Store::now_ms())?;

        Ok(json!({
            "agent_id": agent.agent_id,
            "incarnation_id": inc_id,
            "operation_id": op_id,
            "public_name": agent.public_name,
            "state": IncarnationState::Ended,
            "orphaned_obligations": orphaned,
        }))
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

    fn handle_recover(&mut self, now_ms: i64) -> Result<Value, ServiceError> {
        let report = self.store.recover(now_ms)?;
        let reconciled = self.reconcile_snapshot(now_ms).is_ok();
        Ok(json!({
            "recovery": report,
            "rex_reconciled": reconciled,
        }))
    }

    fn deliver_by_id(
        &mut self,
        delivery_id: DeliveryId,
        recipient_name: &str,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        let item = self
            .store
            .get_queued_delivery(delivery_id)?
            .ok_or_else(|| {
                ServiceError::Store(StoreError::NotFound(format!(
                    "queued delivery {delivery_id} not found"
                )))
            })?;
        self.deliver_one_with_name(&item, recipient_name, now_ms)
    }

    fn deliver_one(
        &mut self,
        item: &QueuedDelivery,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        let rec = self.store.resolve_by_id(item.target_agent_id, false)?;
        self.deliver_one_with_name(item, &rec.public_name, now_ms)
    }

    fn deliver_one_with_name(
        &mut self,
        item: &QueuedDelivery,
        recipient_name: &str,
        now_ms: i64,
    ) -> Result<DeliveryReceipt, ServiceError> {
        let mut conn = match self.rex.connect() {
            Ok(c) => c,
            Err(err) => {
                let msg = err.to_string();
                self.store
                    .mark_delivery_held(item.delivery_id, "rex_unavailable", now_ms)?;
                return Ok(DeliveryReceipt {
                    message_id: item.message_id,
                    delivery_id: item.delivery_id,
                    recipient_agent_id: item.target_agent_id,
                    recipient_name: recipient_name.to_string(),
                    outcome: DeliveryOutcome::Queued,
                    submission_evidence: SubmissionEvidence::Unchecked,
                    hold_reason: Some("rex_unavailable".into()),
                    error: Some(msg),
                });
            }
        };

        // Pre-flight check for interactive modal blocked state BEFORE marking submitted.
        if let Ok(status_val) =
            conn.block_method(&item.rex_session_id, &item.rex_block_id, "program_status")
            && let Some(status) = crate::rex::parse_root_program_status(&status_val)
            && status.state == OscState::Blocked
        {
            self.store
                .mark_delivery_held(item.delivery_id, "interactive_blocked", now_ms)?;
            return Ok(DeliveryReceipt {
                message_id: item.message_id,
                delivery_id: item.delivery_id,
                recipient_agent_id: item.target_agent_id,
                recipient_name: recipient_name.to_string(),
                outcome: DeliveryOutcome::Queued,
                submission_evidence: SubmissionEvidence::Unchecked,
                hold_reason: Some("interactive_blocked".into()),
                error: None,
            });
        }

        test_fault::pause("deliver_before_write");
        self.store
            .mark_delivery_submitted(item.delivery_id, Store::now_ms())?;

        let injection = conn.inject_prompt(
            &item.rex_session_id,
            &item.rex_block_id,
            &item.envelope_text,
            self.observe_timeout,
        );
        self.commit_injection_result(item, recipient_name, injection)
    }

    fn commit_injection_result(
        &mut self,
        item: &QueuedDelivery,
        recipient_name: &str,
        injection: Result<PromptInjectionResult, RexError>,
    ) -> Result<DeliveryReceipt, ServiceError> {
        let now_ms = Store::now_ms();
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

fn wait_for_rex_readiness(
    conn: &mut RexConnection,
    session_id: &str,
    block_id: &str,
    timeout: Duration,
) -> Result<(), ServiceError> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(status_val) = conn.block_method(session_id, block_id, "program_status")
            && let Some(status) = crate::rex::parse_root_program_status(&status_val)
            && matches!(
                status.state,
                OscState::Idle | OscState::Working | OscState::Blocked
            )
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(ServiceError::Invalid {
                code: "readiness_timeout",
                message: format!(
                    "Rex block ({session_id}, {block_id}) did not report OSC 7501 readiness within {timeout:?}"
                ),
            });
        }
        thread::sleep(Duration::from_millis(25));
    }
}
