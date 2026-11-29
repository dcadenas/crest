//! Non-blocking multiplexed NDJSON Unix-socket daemon (`crestd`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use thiserror::Error;

use crate::domain::{DeliveryId, MessageId, OscState};
use crate::rex::{PromptInjectionResult, RexClient, RexError, RexSnapshot};
use crate::rex_exec::{RexEvent, RexExec, RexJob, RexJobResult};
use crate::service::{
    CrestService, DeliveryReceipt, PreparedAdopt, PreparedCancel, PreparedRetire, PreparedStart,
    RpcRequest, RpcResponse, ServiceError,
};
use crate::store::{DeclaredLaunch, QueuedDelivery, RecoveryReport, Store, StoreError};
use crate::test_fault;

const MAX_REQUEST_LINE_BYTES: usize = 16 * 1024 * 1024;
const CLIENT_READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const READY_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Errors starting or running `crestd`.
#[derive(Debug, Error)]
pub enum DaemonError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("daemon socket error: {0}")]
    Io(#[from] io::Error),
    #[error("daemon socket `{0}` already served by another crestd process")]
    AlreadyRunning(String),
}

/// Configuration for `crestd`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonConfig {
    pub socket_path: std::path::PathBuf,
    pub db_path: std::path::PathBuf,
    pub rex_socket_path: std::path::PathBuf,
    pub tick_interval: Duration,
    pub observe_timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientPhase {
    ReadingRequest,
    WaitingResponse,
    WritingThenClose,
}

struct ClientConn {
    id: u64,
    stream: UnixStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
    write_pos: usize,
    phase: ClientPhase,
    accepted_at: Instant,
}

impl ClientConn {
    fn new(id: u64, stream: UnixStream) -> Self {
        Self {
            id,
            stream,
            read_buf: Vec::new(),
            write_buf: Vec::new(),
            write_pos: 0,
            phase: ClientPhase::ReadingRequest,
            accepted_at: Instant::now(),
        }
    }

    fn queue_response(&mut self, response: &RpcResponse) {
        let mut encoded = serde_json::to_vec(response).unwrap_or_else(|err| {
            format!(
                "{{\"ok\":false,\"error\":{{\"code\":\"internal_error\",\"message\":\"{err}\"}}}}"
            )
            .into_bytes()
        });
        encoded.push(b'\n');
        self.write_buf.extend_from_slice(&encoded);
        self.phase = ClientPhase::WritingThenClose;
    }

    fn done_writing(&self) -> bool {
        self.phase == ClientPhase::WritingThenClose && self.write_pos >= self.write_buf.len()
    }
}

#[derive(Debug, Clone)]
enum DeliveryReplyMode {
    Receipt,
    Reply { ask_id: MessageId },
    Cancel { updated_json: Value },
}

#[derive(Debug, Clone)]
struct DeliveryTask {
    client_id: Option<u64>,
    req: Option<RpcRequest>,
    item: QueuedDelivery,
    recipient_name: String,
    reply_mode: DeliveryReplyMode,
}

enum PendingJob {
    Who {
        client_id: u64,
        req: RpcRequest,
    },
    Recover {
        client_id: u64,
        req: RpcRequest,
        report: RecoveryReport,
    },
    AdoptSnapshot {
        client_id: u64,
        req: RpcRequest,
        now_ms: i64,
    },
    AdoptLabel {
        client_id: u64,
        req: RpcRequest,
        launch: DeclaredLaunch,
        session_id: String,
        block_id: String,
        public_name: String,
        home_cwd: String,
        backend_kind: String,
    },
    StartSnapshot {
        client_id: u64,
        req: RpcRequest,
        now_ms: i64,
    },
    StartSpawn {
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedStart,
    },
    StartWaitReady {
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedStart,
        block_id: String,
        deadline: Instant,
        timeout: Duration,
    },
    RetireClose {
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedRetire,
    },
    DeliveryCheckStatus {
        task: DeliveryTask,
    },
    DeliveryInject {
        task: DeliveryTask,
    },
    BackgroundLabelRepair,
}

struct ReadyPollTimer {
    at: Instant,
    client_id: u64,
    req: RpcRequest,
    prepared: PreparedStart,
    block_id: String,
    deadline: Instant,
    timeout: Duration,
}

struct DaemonState {
    service: CrestService,
    exec: RexExec,
    clients: Vec<ClientConn>,
    next_client_id: u64,
    next_job_id: u64,
    pending_jobs: HashMap<u64, PendingJob>,
    ready_timers: Vec<ReadyPollTimer>,
    active_deliveries: HashSet<DeliveryId>,
    active_blocks: HashSet<(String, String)>,
    queued_block_tasks: HashMap<(String, String), VecDeque<DeliveryTask>>,
}

impl DaemonState {
    fn new(service: CrestService, exec: RexExec) -> Self {
        Self {
            service,
            exec,
            clients: Vec::new(),
            next_client_id: 1,
            next_job_id: 1,
            pending_jobs: HashMap::new(),
            ready_timers: Vec::new(),
            active_deliveries: HashSet::new(),
            active_blocks: HashSet::new(),
            queued_block_tasks: HashMap::new(),
        }
    }

    fn alloc_job_id(&mut self) -> u64 {
        let id = self.next_job_id;
        self.next_job_id += 1;
        id
    }

    fn send_client_response(&mut self, client_id: u64, response: &RpcResponse) {
        if let Some(client) = self.clients.iter_mut().find(|c| c.id == client_id) {
            client.queue_response(response);
        }
    }

    fn send_client_result(
        &mut self,
        client_id: u64,
        req: &RpcRequest,
        res: Result<Value, ServiceError>,
        now_ms: i64,
    ) {
        let response = match res {
            Ok(value) => {
                self.service.record_idempotency(req, &value, now_ms);
                RpcResponse::success(value)
            }
            Err(err) => RpcResponse::failure(err.code(), err.to_string()),
        };
        self.send_client_response(client_id, &response);
    }

    fn handle_parsed_request(&mut self, client_id: u64, req: RpcRequest) {
        let now_ms = Store::now_ms();
        if let Some(cached) = self.service.check_idempotency(&req) {
            self.send_client_response(client_id, &RpcResponse::success(cached));
            return;
        }
        if let Some(sync_res) = self.service.try_handle_sync(&req, now_ms) {
            self.send_client_result(client_id, &req, sync_res, now_ms);
            return;
        }

        match req.method.as_str() {
            "who" => self.submit_snapshot_job(PendingJob::Who { client_id, req }),
            "recover" => self.dispatch_recover(client_id, req, now_ms),
            "adopt" => self.submit_snapshot_job(PendingJob::AdoptSnapshot {
                client_id,
                req,
                now_ms,
            }),
            "start" => self.submit_snapshot_job(PendingJob::StartSnapshot {
                client_id,
                req,
                now_ms,
            }),
            "tell" | "ask" | "reply" | "cancel" => {
                self.dispatch_message_rpc(client_id, req, now_ms);
            }
            "retire" => self.dispatch_retire(client_id, req, now_ms),
            other => self.send_client_response(
                client_id,
                &RpcResponse::failure("unknown_method", format!("unknown Crest method `{other}`")),
            ),
        }
    }

    fn submit_snapshot_job(&mut self, pending: PendingJob) {
        let job_id = self.alloc_job_id();
        self.pending_jobs.insert(job_id, pending);
        self.exec.submit(RexJob::Snapshot { job_id });
    }

    fn dispatch_recover(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self.service.begin_recover(now_ms) {
            Ok(report) => self.submit_snapshot_job(PendingJob::Recover {
                client_id,
                req,
                report,
            }),
            Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
        }
    }

    fn dispatch_message_rpc(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match req.method.as_str() {
            "tell" => match self.service.prepare_tell(&req.caller, &req.params, now_ms) {
                Ok((item, recipient_name)) => self.enqueue_delivery(DeliveryTask {
                    client_id: Some(client_id),
                    req: Some(req),
                    item,
                    recipient_name,
                    reply_mode: DeliveryReplyMode::Receipt,
                }),
                Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
            },
            "ask" => match self.service.prepare_ask(&req.caller, &req.params, now_ms) {
                Ok((item, recipient_name)) => self.enqueue_delivery(DeliveryTask {
                    client_id: Some(client_id),
                    req: Some(req),
                    item,
                    recipient_name,
                    reply_mode: DeliveryReplyMode::Receipt,
                }),
                Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
            },
            "reply" => match self.service.prepare_reply(&req.caller, &req.params, now_ms) {
                Ok((item, recipient_name, ask_id)) => self.enqueue_delivery(DeliveryTask {
                    client_id: Some(client_id),
                    req: Some(req),
                    item,
                    recipient_name,
                    reply_mode: DeliveryReplyMode::Reply { ask_id },
                }),
                Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
            },
            "cancel" => match self
                .service
                .prepare_cancel(&req.caller, &req.params, now_ms)
            {
                Ok(PreparedCancel {
                    updated_json,
                    delivery: Some((item, recipient_name)),
                }) => self.enqueue_delivery(DeliveryTask {
                    client_id: Some(client_id),
                    req: Some(req),
                    item,
                    recipient_name,
                    reply_mode: DeliveryReplyMode::Cancel { updated_json },
                }),
                Ok(PreparedCancel {
                    updated_json,
                    delivery: None,
                }) => {
                    let value = serde_json::json!({
                        "obligation": updated_json,
                        "notification_receipt": Value::Null,
                    });
                    self.send_client_result(client_id, &req, Ok(value), now_ms);
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
            },
            _ => unreachable!(),
        }
    }

    fn dispatch_retire(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self.service.prepare_retire(&req.params, now_ms) {
            Ok(prepared) => {
                let job_id = self.alloc_job_id();
                let session_id = prepared.rex_session_id.clone();
                let block_id = prepared.rex_block_id.clone();
                self.pending_jobs.insert(
                    job_id,
                    PendingJob::RetireClose {
                        client_id,
                        req,
                        prepared,
                    },
                );
                self.exec.submit(RexJob::CloseBlock {
                    job_id,
                    session_id,
                    block_id,
                });
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
        }
    }

    fn reconcile_and_repair(&mut self, snapshot: &RexSnapshot, now_ms: i64) {
        if let Ok(repairs) = self.service.reconcile_snapshot(snapshot, now_ms) {
            for (session_id, block_id, label) in repairs {
                let job_id = self.alloc_job_id();
                self.pending_jobs
                    .insert(job_id, PendingJob::BackgroundLabelRepair);
                self.exec.submit(RexJob::SetBlockLabel {
                    job_id,
                    session_id,
                    block_id,
                    label,
                });
            }
        }
    }

    fn enqueue_delivery(&mut self, task: DeliveryTask) {
        if !self.active_deliveries.insert(task.item.delivery_id) {
            return;
        }
        let block_key = (
            task.item.rex_session_id.clone(),
            task.item.rex_block_id.clone(),
        );
        if self.active_blocks.contains(&block_key) {
            self.queued_block_tasks
                .entry(block_key)
                .or_default()
                .push_back(task);
            return;
        }
        self.start_delivery_task(block_key, task);
    }

    fn start_delivery_task(&mut self, block_key: (String, String), task: DeliveryTask) {
        self.active_blocks.insert(block_key.clone());
        let job_id = self.alloc_job_id();
        self.pending_jobs
            .insert(job_id, PendingJob::DeliveryCheckStatus { task });
        self.exec.submit(RexJob::CheckBlockStatus {
            job_id,
            session_id: block_key.0,
            block_id: block_key.1,
        });
    }

    fn complete_delivery_task(
        &mut self,
        task: DeliveryTask,
        res: Result<DeliveryReceipt, ServiceError>,
        held: bool,
        hold_reason: Option<&str>,
        hold_err: Option<&str>,
        now_ms: i64,
    ) {
        self.active_deliveries.remove(&task.item.delivery_id);
        let block_key = (
            task.item.rex_session_id.clone(),
            task.item.rex_block_id.clone(),
        );
        self.active_blocks.remove(&block_key);

        self.reply_for_delivery_task(task, res, now_ms);

        if held {
            // Preserve strict FIFO in SQLite: do not bypass a held earlier delivery on this block.
            if let Some(mut queue) = self.queued_block_tasks.remove(&block_key) {
                let reason = hold_reason.unwrap_or("interactive_blocked");
                while let Some(queued_task) = queue.pop_front() {
                    self.active_deliveries.remove(&queued_task.item.delivery_id);
                    let r = self.service.hold_delivery(
                        &queued_task.item,
                        &queued_task.recipient_name,
                        reason,
                        hold_err.map(ToString::to_string),
                        now_ms,
                    );
                    self.reply_for_delivery_task(queued_task, r, now_ms);
                }
            }
        } else if let Some(queue) = self.queued_block_tasks.get_mut(&block_key)
            && let Some(next_task) = queue.pop_front()
        {
            if queue.is_empty() {
                self.queued_block_tasks.remove(&block_key);
            }
            self.start_delivery_task(block_key, next_task);
        }
    }

    fn reply_for_delivery_task(
        &mut self,
        task: DeliveryTask,
        res: Result<DeliveryReceipt, ServiceError>,
        now_ms: i64,
    ) {
        let Some(client_id) = task.client_id else {
            return;
        };
        let Some(req) = task.req else {
            return;
        };
        let payload = match (task.reply_mode, res) {
            (DeliveryReplyMode::Receipt, Ok(receipt)) => {
                Ok(serde_json::to_value(receipt).unwrap_or(Value::Null))
            }
            (DeliveryReplyMode::Reply { ask_id }, Ok(receipt)) => {
                self.service.finish_reply_delivery(ask_id, &receipt)
            }
            (DeliveryReplyMode::Cancel { updated_json }, Ok(receipt)) => Ok(serde_json::json!({
                "obligation": updated_json,
                "notification_receipt": receipt,
            })),
            (_, Err(err)) => Err(err),
        };
        self.send_client_result(client_id, &req, payload, now_ms);
    }

    fn handle_rex_event(&mut self, ev: RexEvent) {
        let Some(pending) = self.pending_jobs.remove(&ev.job_id) else {
            return;
        };
        let now_ms = Store::now_ms();
        match pending {
            PendingJob::BackgroundLabelRepair => {}
            PendingJob::Who { client_id, req } => {
                if let Ok(RexJobResult::Snapshot(snapshot)) = ev.result {
                    self.reconcile_and_repair(&snapshot, now_ms);
                }
                let res = self.service.finish_who(&req.params);
                self.send_client_result(client_id, &req, res, now_ms);
            }
            PendingJob::Recover {
                client_id,
                req,
                report,
            } => {
                let reconciled = if let Ok(RexJobResult::Snapshot(snapshot)) = ev.result {
                    self.reconcile_and_repair(&snapshot, now_ms);
                    true
                } else {
                    false
                };
                let val = self.service.finish_recover(report, reconciled);
                self.send_client_result(client_id, &req, Ok(val), now_ms);
            }
            PendingJob::AdoptSnapshot {
                client_id,
                req,
                now_ms: req_now_ms,
            } => self.on_adopt_snapshot(client_id, req, req_now_ms, ev.result, now_ms),
            PendingJob::AdoptLabel {
                client_id,
                req,
                launch,
                session_id,
                block_id,
                public_name,
                home_cwd,
                backend_kind,
            } => {
                let unit_res = ev.result.map(|_| ());
                let res = self.service.finish_adopt_label(
                    launch,
                    &session_id,
                    &block_id,
                    &public_name,
                    &home_cwd,
                    &backend_kind,
                    unit_res,
                    now_ms,
                );
                self.send_client_result(client_id, &req, res, now_ms);
            }
            PendingJob::StartSnapshot {
                client_id,
                req,
                now_ms: req_now_ms,
            } => self.on_start_snapshot(client_id, req, req_now_ms, ev.result, now_ms),
            PendingJob::StartSpawn {
                client_id,
                req,
                prepared,
            } => self.on_start_spawn(client_id, req, prepared, ev.result, now_ms),
            PendingJob::StartWaitReady {
                client_id,
                req,
                prepared,
                block_id,
                deadline,
                timeout,
            } => self.on_start_wait_ready(
                client_id, req, prepared, block_id, deadline, timeout, &ev.result, now_ms,
            ),
            PendingJob::RetireClose {
                client_id,
                req,
                prepared,
            } => {
                let unit_res = ev.result.map(|_| ());
                let res = self.service.finish_retire(&prepared, unit_res, now_ms);
                self.send_client_result(client_id, &req, res, now_ms);
            }
            PendingJob::DeliveryCheckStatus { task } => {
                self.on_delivery_check_status(task, ev.result, now_ms);
            }
            PendingJob::DeliveryInject { task } => {
                self.on_delivery_inject(task, ev.result, now_ms);
            }
        }
    }

    fn on_adopt_snapshot(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        req_now_ms: i64,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Ok(RexJobResult::Snapshot(snapshot)) => {
                self.reconcile_and_repair(&snapshot, req_now_ms);
                match self.service.prepare_adopt_with_snapshot(
                    &req.caller,
                    &req.params,
                    &snapshot,
                    req_now_ms,
                ) {
                    Ok(PreparedAdopt::Ready(val)) => {
                        self.send_client_result(client_id, &req, Ok(val), now_ms);
                    }
                    Ok(PreparedAdopt::NeedsLabel {
                        launch,
                        session_id,
                        block_id,
                        public_name,
                        home_cwd,
                        backend_kind,
                    }) => {
                        let job_id = self.alloc_job_id();
                        self.pending_jobs.insert(
                            job_id,
                            PendingJob::AdoptLabel {
                                client_id,
                                req,
                                launch,
                                session_id: session_id.clone(),
                                block_id: block_id.clone(),
                                public_name: public_name.clone(),
                                home_cwd,
                                backend_kind,
                            },
                        );
                        self.exec.submit(RexJob::SetBlockLabel {
                            job_id,
                            session_id,
                            block_id,
                            label: public_name,
                        });
                    }
                    Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
                }
            }
            Ok(_) => self.send_client_result(
                client_id,
                &req,
                Err(ServiceError::Rex(RexError::Malformed(
                    "unexpected Rex job result for adopt snapshot".into(),
                ))),
                now_ms,
            ),
            Err(err) => self.send_client_result(client_id, &req, Err(err.into()), now_ms),
        }
    }

    fn on_start_snapshot(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        req_now_ms: i64,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Ok(RexJobResult::Snapshot(snapshot)) => {
                self.reconcile_and_repair(&snapshot, req_now_ms);
                match self.service.prepare_start_with_snapshot(
                    &req.caller,
                    &req.params,
                    &snapshot,
                    req_now_ms,
                ) {
                    Ok(prepared) => {
                        let job_id = self.alloc_job_id();
                        let session_id = prepared.session_id.clone();
                        let anchor_block_id = prepared.anchor_block_id.clone();
                        let has_placed_blocks = prepared.has_placed_blocks;
                        let label = prepared.public_name.clone();
                        let cwd = prepared.cwd.clone();
                        let command = prepared.command.clone();
                        self.pending_jobs.insert(
                            job_id,
                            PendingJob::StartSpawn {
                                client_id,
                                req,
                                prepared,
                            },
                        );
                        self.exec.submit(RexJob::SpawnTerminal {
                            job_id,
                            session_id,
                            anchor_block_id,
                            has_placed_blocks,
                            label,
                            cwd,
                            command,
                        });
                    }
                    Err(err) => self.send_client_result(client_id, &req, Err(err), now_ms),
                }
            }
            Ok(_) => self.send_client_result(
                client_id,
                &req,
                Err(ServiceError::Rex(RexError::Malformed(
                    "unexpected Rex job result for start snapshot".into(),
                ))),
                now_ms,
            ),
            Err(err) => self.send_client_result(client_id, &req, Err(err.into()), now_ms),
        }
    }

    fn on_start_spawn(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedStart,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Ok(RexJobResult::Spawned { block_id }) => {
                if let Some(timeout) = prepared.wait_ready {
                    let deadline = Instant::now() + timeout;
                    let session_id = prepared.session_id.clone();
                    let job_id = self.alloc_job_id();
                    self.pending_jobs.insert(
                        job_id,
                        PendingJob::StartWaitReady {
                            client_id,
                            req,
                            prepared,
                            block_id: block_id.clone(),
                            deadline,
                            timeout,
                        },
                    );
                    self.exec.submit(RexJob::WaitReadyStep {
                        job_id,
                        session_id,
                        block_id,
                    });
                } else {
                    let res = self
                        .service
                        .commit_start_ready(&prepared, &block_id, now_ms);
                    self.send_client_result(client_id, &req, res, now_ms);
                }
            }
            Ok(_) => {
                let err = self.service.fail_start_on_spawn_error(
                    &prepared,
                    RexError::Malformed("unexpected Rex job result for spawn".into()),
                    now_ms,
                );
                self.send_client_result(client_id, &req, Err(err), now_ms);
            }
            Err(err) => {
                let svc_err = self
                    .service
                    .fail_start_on_spawn_error(&prepared, err, now_ms);
                self.send_client_result(client_id, &req, Err(svc_err), now_ms);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_start_wait_ready(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedStart,
        block_id: String,
        deadline: Instant,
        timeout: Duration,
        result: &Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        let ready = matches!(
            result,
            Ok(RexJobResult::ProgramStatus(Some(obs)))
                if matches!(
                    obs.state,
                    OscState::Idle | OscState::Working | OscState::Blocked
                )
        );
        if ready {
            let res = self
                .service
                .commit_start_ready(&prepared, &block_id, now_ms);
            self.send_client_result(client_id, &req, res, now_ms);
        } else if Instant::now() >= deadline {
            let err = self
                .service
                .fail_start_readiness_timeout(&prepared, &block_id, timeout, now_ms);
            self.send_client_result(client_id, &req, Err(err), now_ms);
        } else {
            let next_at = (Instant::now() + READY_POLL_INTERVAL).min(deadline);
            self.ready_timers.push(ReadyPollTimer {
                at: next_at,
                client_id,
                req,
                prepared,
                block_id,
                deadline,
                timeout,
            });
        }
    }

    fn on_delivery_check_status(
        &mut self,
        task: DeliveryTask,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Err(err) => {
                let err_msg = err.to_string();
                let res = self.service.hold_delivery(
                    &task.item,
                    &task.recipient_name,
                    "rex_unavailable",
                    Some(err_msg.clone()),
                    now_ms,
                );
                self.complete_delivery_task(
                    task,
                    res,
                    true,
                    Some("rex_unavailable"),
                    Some(&err_msg),
                    now_ms,
                );
            }
            Ok(RexJobResult::ProgramStatus(Some(obs))) if obs.state == OscState::Blocked => {
                let res = self.service.hold_delivery(
                    &task.item,
                    &task.recipient_name,
                    "interactive_blocked",
                    None,
                    now_ms,
                );
                self.complete_delivery_task(
                    task,
                    res,
                    true,
                    Some("interactive_blocked"),
                    None,
                    now_ms,
                );
            }
            Ok(_) => {
                if let Err(err) = self
                    .service
                    .begin_delivery_inject(task.item.delivery_id, now_ms)
                {
                    self.complete_delivery_task(task, Err(err), false, None, None, now_ms);
                    return;
                }
                let job_id = self.alloc_job_id();
                let session_id = task.item.rex_session_id.clone();
                let block_id = task.item.rex_block_id.clone();
                let text = task.item.envelope_text.clone();
                let observe_timeout = self.service.observe_timeout();
                self.pending_jobs
                    .insert(job_id, PendingJob::DeliveryInject { task });
                self.exec.submit(RexJob::InjectPrompt {
                    job_id,
                    session_id,
                    block_id,
                    text,
                    observe_timeout,
                });
            }
        }
    }

    fn on_delivery_inject(
        &mut self,
        task: DeliveryTask,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        let inj_res = match result {
            Ok(RexJobResult::Prompt(res)) => Ok(res),
            Ok(_) => Err(RexError::Malformed(
                "unexpected Rex job result for prompt inject".into(),
            )),
            Err(err) => Err(err),
        };
        let held = matches!(
            inj_res,
            Ok(PromptInjectionResult::HeldInteractiveBlocked { .. })
        );
        let recipient_name = task.recipient_name.clone();
        let res = self
            .service
            .commit_delivery_result(&task.item, &recipient_name, inj_res, now_ms);
        self.complete_delivery_task(
            task,
            res,
            held,
            held.then_some("interactive_blocked"),
            None,
            now_ms,
        );
    }

    fn process_due_timers(&mut self) {
        let now = Instant::now();
        let mut remaining = Vec::new();
        let timers = std::mem::take(&mut self.ready_timers);
        for timer in timers {
            if timer.at <= now {
                let session_id = timer.prepared.session_id.clone();
                let block_id = timer.block_id.clone();
                let job_id = self.alloc_job_id();
                self.pending_jobs.insert(
                    job_id,
                    PendingJob::StartWaitReady {
                        client_id: timer.client_id,
                        req: timer.req,
                        prepared: timer.prepared,
                        block_id: block_id.clone(),
                        deadline: timer.deadline,
                        timeout: timer.timeout,
                    },
                );
                self.exec.submit(RexJob::WaitReadyStep {
                    job_id,
                    session_id,
                    block_id,
                });
            } else {
                remaining.push(timer);
            }
        }
        self.ready_timers = remaining;
    }

    fn tick(&mut self) {
        let now_ms = Store::now_ms();
        self.service.generate_due_reminders(now_ms);
        if let Ok(queued) = self.service.list_queued_deliveries() {
            for item in queued {
                let block_key = (item.rex_session_id.clone(), item.rex_block_id.clone());
                if self.active_deliveries.contains(&item.delivery_id)
                    || self.active_blocks.contains(&block_key)
                {
                    continue;
                }
                let recipient_name = self.service.agent_name(item.target_agent_id);
                self.enqueue_delivery(DeliveryTask {
                    client_id: None,
                    req: None,
                    item,
                    recipient_name,
                    reply_mode: DeliveryReplyMode::Receipt,
                });
            }
        }
    }

    fn accept_new_clients(&mut self, listener: &UnixListener) -> bool {
        let mut did_work = false;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    did_work = true;
                    if let Err(err) = stream.set_nonblocking(true) {
                        eprintln!("crestd client nonblocking error: {err}");
                        continue;
                    }
                    let id = self.next_client_id;
                    self.next_client_id += 1;
                    self.clients.push(ClientConn::new(id, stream));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) => {
                    eprintln!("crestd accept error: {err}");
                    break;
                }
            }
        }
        did_work
    }

    fn poll_client_reads(&mut self, drop_clients: &mut HashSet<u64>) -> bool {
        let mut did_work = false;
        let mut ready_requests: Vec<(u64, String)> = Vec::new();
        let mut buf = [0_u8; 8192];

        for client in &mut self.clients {
            if client.phase != ClientPhase::ReadingRequest {
                continue;
            }
            if client.accepted_at.elapsed() >= CLIENT_READ_IDLE_TIMEOUT {
                drop_clients.insert(client.id);
                continue;
            }
            loop {
                match client.stream.read(&mut buf) {
                    Ok(0) => {
                        if client.read_buf.is_empty() {
                            drop_clients.insert(client.id);
                        } else {
                            let line = String::from_utf8_lossy(&client.read_buf).into_owned();
                            ready_requests.push((client.id, line));
                            client.phase = ClientPhase::WaitingResponse;
                        }
                        break;
                    }
                    Ok(n) => {
                        did_work = true;
                        client.read_buf.extend_from_slice(&buf[..n]);
                        if client.read_buf.len() > MAX_REQUEST_LINE_BYTES {
                            client.queue_response(&RpcResponse::failure(
                                "request_too_large",
                                "NDJSON request exceeds maximum size",
                            ));
                            break;
                        }
                        if let Some(nl_pos) = client.read_buf.iter().position(|b| *b == b'\n') {
                            let line_bytes: Vec<u8> = client.read_buf.drain(..=nl_pos).collect();
                            let line = String::from_utf8_lossy(&line_bytes).into_owned();
                            client.phase = ClientPhase::WaitingResponse;
                            ready_requests.push((client.id, line));
                            break;
                        }
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                    Err(_) => {
                        drop_clients.insert(client.id);
                        break;
                    }
                }
            }
        }

        for (client_id, line) in ready_requests {
            did_work = true;
            if line.trim().is_empty() {
                self.send_client_response(
                    client_id,
                    &RpcResponse::failure("empty_request", "expected one NDJSON request line"),
                );
            } else {
                match serde_json::from_str::<RpcRequest>(&line) {
                    Ok(req) => self.handle_parsed_request(client_id, req),
                    Err(err) => self.send_client_response(
                        client_id,
                        &RpcResponse::failure("malformed_request", err.to_string()),
                    ),
                }
            }
        }
        did_work
    }

    fn flush_client_writes(&mut self, drop_clients: &mut HashSet<u64>) -> bool {
        let mut did_work = false;
        for client in &mut self.clients {
            if client.write_pos < client.write_buf.len() {
                loop {
                    match client.stream.write(&client.write_buf[client.write_pos..]) {
                        Ok(0) => {
                            drop_clients.insert(client.id);
                            break;
                        }
                        Ok(n) => {
                            did_work = true;
                            client.write_pos += n;
                            if client.write_pos >= client.write_buf.len() {
                                break;
                            }
                        }
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                        Err(_) => {
                            drop_clients.insert(client.id);
                            break;
                        }
                    }
                }
            }
            if client.done_writing() {
                drop_clients.insert(client.id);
            }
        }
        did_work
    }
}

/// Run the foreground daemon loop until `shutdown` becomes true.
///
/// # Errors
///
/// Returns [`DaemonError`] if the store cannot open/recover or the socket cannot bind.
pub fn run(config: &DaemonConfig, shutdown: &Arc<AtomicBool>) -> Result<(), DaemonError> {
    let store = Store::open(&config.db_path)?;
    let rex = RexClient::new(&config.rex_socket_path, Duration::from_secs(5));
    let mut service = CrestService::new(store, config.observe_timeout);
    service.startup_recover()?;

    prepare_socket_path(&config.socket_path)?;
    let listener = UnixListener::bind(&config.socket_path)?;
    listener.set_nonblocking(true)?;
    test_fault::pause("daemon_bound");

    let exec = RexExec::spawn(rex);
    let mut state = DaemonState::new(service, exec);
    let mut last_tick = Instant::now();

    while !shutdown.load(Ordering::Relaxed) {
        let mut drop_clients = HashSet::new();
        let mut did_work = state.accept_new_clients(&listener);
        did_work |= state.poll_client_reads(&mut drop_clients);

        while let Some(ev) = state.exec.try_recv() {
            did_work = true;
            state.handle_rex_event(ev);
        }

        state.process_due_timers();

        if last_tick.elapsed() >= config.tick_interval {
            state.tick();
            last_tick = Instant::now();
        }

        did_work |= state.flush_client_writes(&mut drop_clients);

        if !drop_clients.is_empty() {
            state.clients.retain(|c| !drop_clients.contains(&c.id));
        }

        if !did_work {
            thread::sleep(Duration::from_millis(10));
        }
    }

    let _ = fs::remove_file(&config.socket_path);
    Ok(())
}

/// Ensure the parent directory exists and no live `crestd` already owns `socket_path`.
///
/// # Errors
///
/// Returns [`DaemonError::AlreadyRunning`] if another daemon responds on `socket_path`,
/// or [`DaemonError::Io`] if directory/file manipulation fails.
pub fn prepare_socket_path(socket_path: &Path) -> Result<(), DaemonError> {
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    if socket_path.exists() {
        if UnixStream::connect(socket_path).is_ok() {
            return Err(DaemonError::AlreadyRunning(
                socket_path.display().to_string(),
            ));
        }
        fs::remove_file(socket_path)?;
    }
    Ok(())
}
