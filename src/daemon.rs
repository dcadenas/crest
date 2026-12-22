//! Non-blocking multiplexed NDJSON Unix-socket daemon (`crestd`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::FileTypeExt;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use thiserror::Error;

use crate::domain::{
    AgentId, ClearId, ClearState, DeliveryId, DeliveryOutcome, IncarnationId, LeaseId, MessageId,
    OperationId, OscState, PeerId, PeerTransportKind,
};
use crate::name::{rex_window_label_for_cwd, sanitize_crest_name};
use crate::peer::{PeerEvent, PeerExec, PeerJob};
use crate::rex::{PromptInjectionResult, RexClient, RexError, RexSnapshot};
use crate::rex_exec::{RexEvent, RexExec, RexJob, RexJobResult};
use crate::service::{
    AutoAdoptPolicy, CallerContext, CrestService, DeliveryReceipt, InboundAction, InboxAckParams,
    PreparedAdopt, PreparedAsk, PreparedCancel, PreparedClear, PreparedInbound, PreparedRename,
    PreparedReply, PreparedRetire, PreparedStart, PreparedTell, RemoteStartInitial, RpcRequest,
    RpcResponse, ServiceError,
};
use crate::store::{
    DEFAULT_ARCHIVE_GRACE_MS, DEFAULT_ASK_ORPHAN_GRACE_MS, DeclaredLaunch, QueuedDelivery,
    RecoveryReport, Store, StoreError,
};
use crate::store_peer::{PeerDeliveryJob, PeerRecord};
use crate::store_renew::{
    ClearRecord, DEFAULT_CLEAR_SETTLE_MS, DEFAULT_RENEW_ABANDON_MS, DEFAULT_RENEW_SILENCE_MS,
    RenewClearWork, RenewInjectWork,
};
use crate::store_waiter::DEFAULT_WAITER_GRACE_MS;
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
    #[error("daemon resource `{0}` already served by another crestd process")]
    AlreadyRunning(String),
}

/// Configuration for `crestd`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonConfig {
    pub socket_path: std::path::PathBuf,
    pub db_path: std::path::PathBuf,
    pub rex_socket_path: std::path::PathBuf,
    /// Optional federation host label advertised to peers.
    pub host_label: Option<String>,
    /// Exact Rex session IDs whose custom-labelled agent terminals may register automatically.
    pub auto_adopt_sessions: Vec<String>,
    /// Exact Rex session IDs excluded from automatic known-agent registration.
    pub auto_adopt_excluded_sessions: Vec<String>,
    pub tick_interval: Duration,
    pub observe_timeout: Duration,
    pub ask_orphan_grace: Duration,
    pub archive_grace: Duration,
    pub clear_settle: Duration,
    pub renew_silence: Duration,
    pub renew_abandon: Duration,
    pub waiter_grace: Duration,
}

impl DaemonConfig {
    /// Construct a configuration with default intervals and grace windows.
    #[must_use]
    pub fn with_defaults(
        socket_path: std::path::PathBuf,
        db_path: std::path::PathBuf,
        rex_socket_path: std::path::PathBuf,
    ) -> Self {
        Self {
            socket_path,
            db_path,
            rex_socket_path,
            host_label: None,
            auto_adopt_sessions: Vec::new(),
            auto_adopt_excluded_sessions: Vec::new(),
            tick_interval: Duration::from_millis(100),
            observe_timeout: Duration::from_millis(500),
            ask_orphan_grace: Duration::from_millis(
                u64::try_from(DEFAULT_ASK_ORPHAN_GRACE_MS).unwrap_or(300_000),
            ),
            archive_grace: Duration::from_millis(
                u64::try_from(DEFAULT_ARCHIVE_GRACE_MS).unwrap_or(600_000),
            ),
            clear_settle: Duration::from_millis(
                u64::try_from(DEFAULT_CLEAR_SETTLE_MS).unwrap_or(1_500),
            ),
            renew_silence: Duration::from_millis(
                u64::try_from(DEFAULT_RENEW_SILENCE_MS).unwrap_or(60_000),
            ),
            renew_abandon: Duration::from_millis(
                u64::try_from(DEFAULT_RENEW_ABANDON_MS).unwrap_or(300_000),
            ),
            waiter_grace: Duration::from_millis(
                u64::try_from(DEFAULT_WAITER_GRACE_MS).unwrap_or(300_000),
            ),
        }
    }

    /// Build the daemon's [`AutoAdoptPolicy`].
    #[must_use]
    pub fn auto_adopt_policy(&self) -> AutoAdoptPolicy {
        AutoAdoptPolicy {
            sessions: self.auto_adopt_sessions.clone(),
            excluded_sessions: self.auto_adopt_excluded_sessions.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientPhase {
    ReadingRequest,
    WaitingResponse,
    WritingThenClose,
    InboxStream { agent_id: AgentId },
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

    fn queue_stream_value<T: serde::Serialize>(&mut self, payload: &T) {
        if let Ok(mut encoded) = serde_json::to_vec(payload) {
            encoded.push(b'\n');
            self.write_buf.extend_from_slice(&encoded);
        }
    }

    fn done_writing(&self) -> bool {
        self.phase == ClientPhase::WritingThenClose && self.write_pos >= self.write_buf.len()
    }
}

struct ParkedReplyPoll {
    req: RpcRequest,
    caller_id: AgentId,
    ask_id: MessageId,
    after: i64,
    lease_id: Option<LeaseId>,
    deadline: Instant,
}

#[derive(Debug, Clone)]
enum DeliveryReplyMode {
    Receipt,
    Reply { ask_id: MessageId },
    Cancel { updated_json: Value },
    StartInitial { start_json: Value },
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
    Registration {
        client_id: u64,
        req: RpcRequest,
    },
    Who {
        client_id: u64,
        req: RpcRequest,
    },
    Attribution {
        client_id: u64,
        req: RpcRequest,
    },
    Report {
        client_id: u64,
        req: RpcRequest,
        active: bool,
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
    RenameLabel {
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedRename,
    },
    StartSnapshot {
        client_id: u64,
        req: RpcRequest,
        is_handoff: bool,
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
        operation_id: OperationId,
        agent_id: AgentId,
        incarnation_id: IncarnationId,
        public_name: String,
    },
    DeliveryCheckStatus {
        task: DeliveryTask,
    },
    DeliveryInject {
        task: DeliveryTask,
    },
    ClearBlock {
        client_id: u64,
        req: RpcRequest,
        clear: ClearRecord,
    },
    RenewClear {
        work: RenewClearWork,
    },
    RenewInject {
        work: RenewInjectWork,
    },
    TickSnapshot,
    BackgroundLabelRepair,
    AutoAdoptLabel {
        launch: DeclaredLaunch,
        block_id: String,
    },
}

enum DeferredAutoAdoptAction {
    IncomingRequest {
        client_id: u64,
        req: RpcRequest,
    },
    Registration {
        client_id: u64,
        req: RpcRequest,
    },
    Who {
        client_id: u64,
        req: RpcRequest,
    },
    Report {
        client_id: u64,
        req: RpcRequest,
        active: bool,
    },
}

enum DaemonTimer {
    ReadyPoll {
        at: Instant,
        client_id: u64,
        req: RpcRequest,
        prepared: PreparedStart,
        block_id: String,
        deadline: Instant,
        timeout: Duration,
    },
    StartSettle {
        at: Instant,
        client_id: u64,
        req: RpcRequest,
        start_json: Value,
        item: QueuedDelivery,
        recipient_name: String,
    },
    ClearSettle {
        at: Instant,
        client_id: u64,
        req: RpcRequest,
        clear: ClearRecord,
    },
}

const PEER_PROBE_BACKOFF_MS: [i64; 5] = [2_000, 5_000, 15_000, 30_000, 60_000];

#[derive(Debug)]
struct PeerRuntimeState {
    pair_state: &'static str,
    last_error: Option<String>,
    next_probe_at_ms: i64,
    probe_attempts: u32,
    probe_in_flight: bool,
}

impl Default for PeerRuntimeState {
    fn default() -> Self {
        Self {
            pair_state: "pending",
            last_error: None,
            next_probe_at_ms: 0,
            probe_attempts: 0,
            probe_in_flight: false,
        }
    }
}

enum PendingPeerJob {
    Hello {
        peer: PeerRecord,
    },
    Delivery {
        job: PeerDeliveryJob,
    },
    Who {
        client_id: u64,
        req: RpcRequest,
        host: String,
    },
    Start {
        client_id: u64,
        req: RpcRequest,
        host: String,
        initial: Option<RemoteStartInitial>,
    },
}

struct DaemonState {
    service: CrestService,
    exec: RexExec,
    peer_exec: PeerExec,
    pending_peer_jobs: HashMap<u64, PendingPeerJob>,
    peer_runtime: HashMap<PeerId, PeerRuntimeState>,
    active_peer_deliveries: HashSet<DeliveryId>,
    active_peers: HashSet<PeerId>,
    next_peer_job_id: u64,
    clients: Vec<ClientConn>,
    next_client_id: u64,
    next_job_id: u64,
    // Snapshot I/O runs in a different lane from spawning and closing blocks.
    snapshot_floor: u64,
    retried_snapshots: HashSet<u64>,
    pending_jobs: HashMap<u64, PendingJob>,
    timers: Vec<DaemonTimer>,
    active_deliveries: HashSet<DeliveryId>,
    // A window transfer changes the route, but the same block still owns
    // pending input and must keep its place in line.
    active_blocks: HashSet<String>,
    queued_block_tasks: HashMap<String, VecDeque<DeliveryTask>>,
    parked_clears: HashMap<ClearId, (u64, RpcRequest)>,
    parked_reply_polls: HashMap<u64, ParkedReplyPoll>,
    offered_socket_deliveries: HashMap<u64, HashSet<DeliveryId>>,
    tick_snapshot_in_flight: bool,
    cached_live_snapshot: Option<(i64, RexSnapshot)>,
    auto_adopt_policy: AutoAdoptPolicy,
    in_flight_auto_adopt_labels: usize,
    deferred_after_auto_adopt: Vec<DeferredAutoAdoptAction>,
    next_snapshot: Instant,
    ask_orphan_grace_ms: i64,
    archive_grace_ms: i64,
    clear_settle_ms: i64,
    renew_silence_ms: i64,
    renew_abandon_ms: i64,
    rex_socket_path: std::path::PathBuf,
    database_path: std::path::PathBuf,
    waiter_grace_ms: i64,
    tick_ms: i64,
}

impl DaemonState {
    fn new(
        service: CrestService,
        exec: RexExec,
        peer_exec: PeerExec,
        config: &DaemonConfig,
    ) -> Self {
        Self {
            service,
            exec,
            peer_exec,
            pending_peer_jobs: HashMap::new(),
            peer_runtime: HashMap::new(),
            active_peer_deliveries: HashSet::new(),
            active_peers: HashSet::new(),
            next_peer_job_id: 1,
            clients: Vec::new(),
            next_client_id: 1,
            next_job_id: 1,
            snapshot_floor: 1,
            retried_snapshots: HashSet::new(),
            pending_jobs: HashMap::new(),
            timers: Vec::new(),
            active_deliveries: HashSet::new(),
            active_blocks: HashSet::new(),
            queued_block_tasks: HashMap::new(),
            parked_clears: HashMap::new(),
            parked_reply_polls: HashMap::new(),
            offered_socket_deliveries: HashMap::new(),
            tick_snapshot_in_flight: false,
            cached_live_snapshot: None,
            auto_adopt_policy: config.auto_adopt_policy(),
            in_flight_auto_adopt_labels: 0,
            deferred_after_auto_adopt: Vec::new(),
            next_snapshot: Instant::now() + Duration::from_secs(5),
            ask_orphan_grace_ms: i64::try_from(config.ask_orphan_grace.as_millis())
                .unwrap_or(i64::MAX),
            archive_grace_ms: i64::try_from(config.archive_grace.as_millis()).unwrap_or(i64::MAX),
            clear_settle_ms: i64::try_from(config.clear_settle.as_millis()).unwrap_or(1_500),
            renew_silence_ms: i64::try_from(config.renew_silence.as_millis()).unwrap_or(60_000),
            renew_abandon_ms: i64::try_from(config.renew_abandon.as_millis()).unwrap_or(300_000),
            rex_socket_path: config.rex_socket_path.clone(),
            database_path: std::path::absolute(&config.db_path)
                .unwrap_or_else(|_| config.db_path.clone()),
            waiter_grace_ms: i64::try_from(config.waiter_grace.as_millis()).unwrap_or(300_000),
            tick_ms: i64::try_from(config.tick_interval.as_millis()).unwrap_or(100),
        }
    }

    fn alloc_job_id(&mut self) -> u64 {
        let id = self.next_job_id;
        self.next_job_id += 1;
        id
    }

    fn alloc_peer_job_id(&mut self) -> u64 {
        let id = self.next_peer_job_id;
        self.next_peer_job_id += 1;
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
    ) {
        self.service.finish_idempotency(req, &res);
        let response = match res {
            Ok(value) => RpcResponse::success(value),
            Err(err) => RpcResponse::failure(err.code(), err.to_string()),
        };
        self.send_client_response(client_id, &response);
    }

    fn wrong_database(&self, req: &RpcRequest) -> bool {
        req.caller
            .expected_database
            .as_deref()
            .is_some_and(|expected| Path::new(expected) != self.database_path)
    }

    fn database_mismatch() -> RpcResponse {
        RpcResponse::failure(
            "database_mismatch",
            "Crest socket belongs to a different database. Check CREST_SOCKET_PATH and CREST_EXPECT_DATABASE.",
        )
    }

    fn handle_parsed_request(&mut self, client_id: u64, req: RpcRequest) {
        // Check before looking up identities, serving old receipts or reserving
        // a key. Two independent databases can have the same numeric agent IDs.
        if self.wrong_database(&req) {
            self.send_client_response(client_id, &Self::database_mismatch());
            return;
        }
        if self.in_flight_auto_adopt_labels > 0 {
            self.deferred_after_auto_adopt
                .push(DeferredAutoAdoptAction::IncomingRequest { client_id, req });
            return;
        }
        // A retry must match the request as supplied, even if the first
        // operation created the block mapping or Rex is now unavailable.
        if let Some(idem_res) = self.service.begin_idempotency(&req, Store::now_ms()) {
            let response = match idem_res {
                Ok(value) => RpcResponse::success(value),
                Err(err) => RpcResponse::failure(err.code(), err.to_string()),
            };
            self.send_client_response(client_id, &response);
            return;
        }
        if self
            .service
            .needs_registration_scan(&req, &self.auto_adopt_policy)
        {
            self.submit_snapshot_job(PendingJob::Registration { client_id, req });
            return;
        }
        self.handle_registered_request(client_id, req);
    }

    fn handle_registered_request(&mut self, client_id: u64, mut req: RpcRequest) {
        let now_ms = Store::now_ms();
        self.service.complete_caller_seat(&mut req.caller);
        if req.method == "report" {
            let active = req
                .params
                .get("active")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let live = req
                .params
                .get("live")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if !live {
                let cached = self
                    .cached_live_snapshot
                    .as_ref()
                    .map(|(ts, snap)| (*ts, snap));
                let res = self
                    .service
                    .finish_report_with_cache(active, None, cached, now_ms);
                self.send_client_result(client_id, &req, res);
                return;
            }
        }
        if let Some(sync_res) = self.service.try_handle_sync(&req, now_ms) {
            self.send_client_result(client_id, &req, sync_res);
            return;
        }

        self.dispatch_request(client_id, req, now_ms);
    }

    #[allow(clippy::too_many_lines)]
    fn dispatch_request(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match req.method.as_str() {
            "peer_add" => match self.service.handle_peer_add(&req.params, now_ms) {
                Ok(peer) => {
                    let mut value = serde_json::to_value(&peer).unwrap_or(Value::Null);
                    if let Some(obj) = value.as_object_mut() {
                        obj.insert("pairing".into(), Value::String("pending".into()));
                    }
                    let rt = self.peer_runtime.entry(peer.peer_id).or_default();
                    rt.pair_state = "pending";
                    rt.last_error = None;
                    rt.next_probe_at_ms = 0;
                    rt.probe_attempts = 0;
                    rt.probe_in_flight = true;
                    self.send_client_result(client_id, &req, Ok(value));
                    self.submit_peer_hello(peer);
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "peer_list" => {
                let res = self.build_peer_list();
                self.send_client_result(client_id, &req, res);
            }
            "peer_remove" => match self.service.handle_peer_remove(&req.params) {
                Ok(removed) => {
                    self.peer_exec.drop_tunnel(removed.peer_id);
                    self.peer_runtime.remove(&removed.peer_id);
                    self.send_client_result(client_id, &req, Ok(json!({ "removed": removed })));
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "peer.tell" | "peer.ask" | "peer.reply" => {
                match self
                    .service
                    .handle_inbound_peer(&req.method, &req.params, now_ms)
                {
                    Ok(PreparedInbound { response, action }) => {
                        self.send_client_result(client_id, &req, Ok(response));
                        match action {
                            InboundAction::None => {}
                            InboundAction::RexInject(item, recipient_name) => {
                                self.enqueue_delivery(DeliveryTask {
                                    client_id: None,
                                    req: None,
                                    item,
                                    recipient_name,
                                    reply_mode: DeliveryReplyMode::Receipt,
                                });
                            }
                            InboundAction::SocketInbox(agent_id) => {
                                self.push_socket_inbox(agent_id, now_ms);
                            }
                        }
                    }
                    Err(err) => self.send_client_result(client_id, &req, Err(err)),
                }
            }
            "peer.cancel" => match self.service.inbound_cancel_request(&req.params, now_ms) {
                Ok(Err(replay)) => self.send_client_result(client_id, &req, Ok(replay)),
                Ok(Ok(cancel_req)) => {
                    let peer_id = cancel_req
                        .params
                        .get("_peer_id")
                        .and_then(Value::as_i64)
                        .and_then(|v| PeerId::new(v).ok());
                    let peer_key = cancel_req
                        .params
                        .get("_peer_key")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    self.dispatch_inbound_cancel(
                        client_id,
                        &req,
                        &cancel_req,
                        peer_id,
                        peer_key.as_deref(),
                        now_ms,
                    );
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "who" => match self.service.remote_who_target(&req.params) {
                Ok(Some((peer, params))) => {
                    let host = peer.label.clone();
                    let job_id = self.alloc_peer_job_id();
                    self.pending_peer_jobs.insert(
                        job_id,
                        PendingPeerJob::Who {
                            client_id,
                            req,
                            host,
                        },
                    );
                    self.peer_exec.submit(PeerJob {
                        job_id,
                        peer,
                        rpc: RpcRequest {
                            method: "who".to_owned(),
                            idempotency_key: None,
                            caller: CallerContext::default(),
                            params,
                        },
                        io_timeout: Duration::from_secs(15),
                    });
                }
                Ok(None) => {
                    if CrestService::who_needs_snapshot(&req.params) {
                        self.submit_snapshot_job(PendingJob::Who { client_id, req });
                    } else {
                        let res = self.service.finish_who(&req.params);
                        self.send_client_result(client_id, &req, res);
                    }
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "attribution" => {
                self.submit_snapshot_job(PendingJob::Attribution { client_id, req });
            }
            "report" => {
                let active = req
                    .params
                    .get("active")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                self.submit_snapshot_job(PendingJob::Report {
                    client_id,
                    req,
                    active,
                });
            }
            "recover" => self.dispatch_recover(client_id, req, now_ms),
            "adopt" => self.submit_snapshot_job(PendingJob::AdoptSnapshot {
                client_id,
                req,
                now_ms,
            }),
            "start" => match self.service.prepare_remote_start(&req.caller, &req.params) {
                Ok(Some((peer, forwarded, initial))) => {
                    let host = peer.label.clone();
                    let idem = req.idempotency_key.clone();
                    let job_id = self.alloc_peer_job_id();
                    self.pending_peer_jobs.insert(
                        job_id,
                        PendingPeerJob::Start {
                            client_id,
                            req,
                            host,
                            initial,
                        },
                    );
                    self.peer_exec.submit(PeerJob {
                        job_id,
                        peer,
                        rpc: RpcRequest {
                            method: "start".to_owned(),
                            idempotency_key: idem,
                            caller: CallerContext::default(),
                            params: forwarded,
                        },
                        io_timeout: Duration::from_secs(60),
                    });
                }
                Ok(None) => self.submit_snapshot_job(PendingJob::StartSnapshot {
                    client_id,
                    req,
                    is_handoff: false,
                    now_ms,
                }),
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "handoff" => self.submit_snapshot_job(PendingJob::StartSnapshot {
                client_id,
                req,
                is_handoff: true,
                now_ms,
            }),
            "session_report" => match self.service.handle_session_report_with_clears(
                &req.caller,
                &req.params,
                now_ms,
            ) {
                Ok((val, completed_clears)) => {
                    self.send_client_result(client_id, &req, Ok(val));
                    for clear_id in completed_clears {
                        if let Some((cid, creq)) = self.parked_clears.remove(&clear_id) {
                            let res = self
                                .service
                                .get_clear(clear_id)
                                .map(|c| serde_json::to_value(c).unwrap_or(Value::Null));
                            self.send_client_result(cid, &creq, res);
                        }
                    }
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "renew" => {
                let res = self.service.handle_renew(
                    &req.caller,
                    &req.params,
                    self.clear_settle_ms,
                    now_ms,
                );
                self.send_client_result(client_id, &req, res);
            }
            "clear" => self.dispatch_clear(client_id, req, now_ms),
            "rename" => self.dispatch_rename(client_id, req, now_ms),
            "tell" | "ask" | "reply" | "cancel" => {
                self.dispatch_message_rpc(client_id, req, now_ms);
            }
            "retire" => self.dispatch_retire(client_id, req, now_ms),
            "waiter_retire" => self.dispatch_waiter_retire(client_id, &req, now_ms),
            "replies_poll" | "replies.poll" => self.dispatch_replies_poll(client_id, req),
            "inbox_claim" | "inbox.claim" => self.dispatch_inbox_claim(client_id, &req, now_ms),
            other => self.send_client_response(
                client_id,
                &RpcResponse::failure("unknown_method", format!("unknown Crest method `{other}`")),
            ),
        }
    }

    fn dispatch_waiter_retire(&mut self, client_id: u64, req: &RpcRequest, now_ms: i64) {
        match self.service.handle_waiter_retire(&req.params, now_ms) {
            Ok(outcome) => {
                let agent_id = outcome.agent_id;
                let response_json = serde_json::json!({
                    "agent_id": agent_id,
                    "targeting_ended": outcome.targeting_ended,
                    "cancelled_asks": outcome.cancelled_asks,
                    "owing_deliveries": outcome.owing_deliveries.len(),
                });
                self.send_client_result(client_id, req, Ok(response_json));
                self.finish_waiter_retire_effects(outcome, now_ms);
            }
            Err(err) => self.send_client_result(client_id, req, Err(err)),
        }
    }

    fn finish_waiter_retire_effects(
        &mut self,
        outcome: crate::store_waiter::WaiterRetireOutcome,
        now_ms: i64,
    ) {
        if outcome.targeting_ended {
            for client in &mut self.clients {
                if client.phase
                    == (ClientPhase::InboxStream {
                        agent_id: outcome.agent_id,
                    })
                {
                    client.phase = ClientPhase::WritingThenClose;
                }
            }
        }
        for sock_agent_id in outcome.socket_notified_agents {
            self.push_socket_inbox(sock_agent_id, now_ms);
        }
        for (item, recipient_name) in outcome.owing_deliveries {
            self.enqueue_delivery(DeliveryTask {
                client_id: None,
                req: None,
                item,
                recipient_name,
                reply_mode: DeliveryReplyMode::Receipt,
            });
        }
    }

    fn dispatch_replies_poll(&mut self, client_id: u64, req: RpcRequest) {
        match self.service.prepare_replies_poll(&req.caller, &req.params) {
            Ok(prep) => {
                if !prep.result.events.is_empty() || prep.timeout_ms == 0 {
                    self.send_client_result(
                        client_id,
                        &req,
                        Ok(serde_json::to_value(prep.result).unwrap_or(Value::Null)),
                    );
                } else {
                    self.parked_reply_polls.insert(
                        client_id,
                        ParkedReplyPoll {
                            req,
                            caller_id: prep.caller_id,
                            ask_id: prep.ask_id,
                            after: prep.after,
                            lease_id: prep.lease_id,
                            deadline: Instant::now() + Duration::from_millis(prep.timeout_ms),
                        },
                    );
                }
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    fn dispatch_inbox_claim(&mut self, client_id: u64, req: &RpcRequest, now_ms: i64) {
        match self.service.claim_socket_inbox(&req.params, now_ms) {
            Ok(agent) => {
                let agent_id = agent.agent_id;
                let resp =
                    RpcResponse::success(serde_json::to_value(&agent).unwrap_or(Value::Null));
                if let Some(client) = self.clients.iter_mut().find(|c| c.id == client_id) {
                    client.phase = ClientPhase::InboxStream { agent_id };
                    client.queue_stream_value(&resp);
                }
                self.push_socket_inbox(agent_id, now_ms);
            }
            Err(err) => self.send_client_result(client_id, req, Err(err)),
        }
    }

    fn push_socket_inbox(&mut self, agent_id: AgentId, now_ms: i64) {
        let Ok(due) = self.service.list_due_socket_deliveries(agent_id, now_ms) else {
            return;
        };
        if due.is_empty() {
            return;
        }
        for client in &mut self.clients {
            if client.phase != (ClientPhase::InboxStream { agent_id }) {
                continue;
            }
            let offered = self.offered_socket_deliveries.entry(client.id).or_default();
            for item in &due {
                if offered.insert(item.delivery_id) {
                    client.queue_stream_value(&serde_json::json!({
                        "event": "inbox.delivery",
                        "delivery": item,
                    }));
                }
            }
        }
    }

    fn wake_parked_reply_polls(&mut self, ask_id: MessageId) {
        let matching_ids: Vec<u64> = self
            .parked_reply_polls
            .iter()
            .filter(|(_, p)| p.ask_id == ask_id)
            .map(|(cid, _)| *cid)
            .collect();
        for client_id in matching_ids {
            let Some(parked) = self.parked_reply_polls.remove(&client_id) else {
                continue;
            };
            match self.service.poll_ask_pull_events(
                parked.ask_id,
                parked.caller_id,
                parked.after,
                parked.lease_id,
            ) {
                Ok(res) if res.events.is_empty() => {
                    self.parked_reply_polls.insert(client_id, parked);
                }
                Ok(res) => {
                    self.send_client_result(
                        client_id,
                        &parked.req,
                        Ok(serde_json::to_value(res).unwrap_or(Value::Null)),
                    );
                }
                Err(err) => self.send_client_result(client_id, &parked.req, Err(err)),
            }
        }
    }

    fn submit_snapshot_job(&mut self, pending: PendingJob) {
        let job_id = self.alloc_job_id();
        self.pending_jobs.insert(job_id, pending);
        self.exec.submit_snapshot(job_id);
    }

    fn dispatch_recover(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self.service.begin_recover(now_ms) {
            Ok(report) => self.submit_snapshot_job(PendingJob::Recover {
                client_id,
                req,
                report,
            }),
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    fn dispatch_rename(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self
            .service
            .prepare_rename(&req.caller, &req.params, now_ms)
        {
            Ok(prepared) => {
                let job_id = self.alloc_job_id();
                let session_id = prepared.rex_session_id.clone();
                let block_id = prepared.rex_block_id.clone();
                let label = prepared.new_name.clone();
                let instance = self.service.rex_instance(prepared.incarnation_id);
                let window_label = Some(label.clone());
                let legacy_window_label =
                    rex_window_label_for_cwd(&prepared.home_cwd, &prepared.old_name);
                let mut replaceable_window_labels = vec![prepared.old_name.clone()];
                if legacy_window_label != prepared.old_name {
                    replaceable_window_labels.push(legacy_window_label);
                }
                self.pending_jobs.insert(
                    job_id,
                    PendingJob::RenameLabel {
                        client_id,
                        req,
                        prepared,
                    },
                );
                self.exec.submit_bound(
                    RexJob::SetBlockLabel {
                        job_id,
                        session_id,
                        block_id,
                        label,
                        window_label,
                        replaceable_window_labels,
                        only_if_block_label: None,
                        with_faults: true,
                    },
                    instance,
                );
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    #[allow(clippy::too_many_lines)]
    fn dispatch_message_rpc(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match req.method.as_str() {
            "tell" => match self.service.prepare_tell(
                &req.caller,
                &req.params,
                req.idempotency_key.as_deref(),
                now_ms,
            ) {
                Ok(PreparedTell::Immediate(item, recipient_name)) => {
                    self.enqueue_delivery(DeliveryTask {
                        client_id: Some(client_id),
                        req: Some(req),
                        item,
                        recipient_name,
                        reply_mode: DeliveryReplyMode::Receipt,
                    });
                }
                Ok(PreparedTell::SocketInbox {
                    agent_id,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.push_socket_inbox(agent_id, now_ms);
                }
                Ok(PreparedTell::Deferred(val)) => {
                    self.send_client_result(client_id, &req, Ok(val));
                }
                Ok(PreparedTell::Peer {
                    delivery_id: _,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.drain_peer_deliveries(now_ms);
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "ask" => match self.service.prepare_ask(&req.caller, &req.params, now_ms) {
                Ok(PreparedAsk::RexInject(item, recipient_name)) => {
                    self.enqueue_delivery(DeliveryTask {
                        client_id: Some(client_id),
                        req: Some(req),
                        item,
                        recipient_name,
                        reply_mode: DeliveryReplyMode::Receipt,
                    });
                }
                Ok(PreparedAsk::SocketInbox {
                    agent_id,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.push_socket_inbox(agent_id, now_ms);
                }
                Ok(PreparedAsk::Peer {
                    delivery_id: _,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.drain_peer_deliveries(now_ms);
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "reply" => match self.service.prepare_reply(&req.caller, &req.params, now_ms) {
                Ok(PreparedReply::RexInject(item, recipient_name, ask_id)) => {
                    self.enqueue_delivery(DeliveryTask {
                        client_id: Some(client_id),
                        req: Some(req),
                        item,
                        recipient_name,
                        reply_mode: DeliveryReplyMode::Reply { ask_id },
                    });
                }
                Ok(PreparedReply::InternalRenew { response_json }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.dispatch_due_renew_work(now_ms);
                }
                Ok(PreparedReply::SocketInbox {
                    agent_id,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.push_socket_inbox(agent_id, now_ms);
                }
                Ok(PreparedReply::AskPull {
                    ask_id,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.wake_parked_reply_polls(ask_id);
                }
                Ok(PreparedReply::Peer {
                    delivery_id: _,
                    response_json,
                }) => {
                    self.send_client_result(client_id, &req, Ok(response_json));
                    self.drain_peer_deliveries(now_ms);
                }
                Err(err) => self.send_client_result(client_id, &req, Err(err)),
            },
            "cancel" => self.dispatch_cancel_rpc(client_id, req, now_ms),
            _ => unreachable!(),
        }
    }

    fn dispatch_cancel_rpc(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self
            .service
            .prepare_cancel(&req.caller, &req.params, now_ms)
        {
            Ok(PreparedCancel {
                updated_json,
                delivery: Some((item, recipient_name)),
                ..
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
                socket_agent_id,
                pull_ask_id,
                notification_receipt,
                peer_delivery_id,
            }) => {
                let value = serde_json::json!({
                    "obligation": updated_json,
                    "notification_receipt": notification_receipt,
                });
                self.send_client_result(client_id, &req, Ok(value));
                if let Some(aid) = socket_agent_id {
                    self.push_socket_inbox(aid, now_ms);
                }
                if let Some(ask_id) = pull_ask_id {
                    self.wake_parked_reply_polls(ask_id);
                }
                if peer_delivery_id.is_some() {
                    self.drain_peer_deliveries(now_ms);
                }
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    fn dispatch_retire(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self.service.prepare_retire(&req.params, now_ms) {
            Ok(PreparedRetire::Completed(val)) => {
                self.send_client_result(client_id, &req, Ok(val));
            }
            Ok(PreparedRetire::CloseBlock {
                operation_id,
                agent_id,
                incarnation_id,
                public_name,
                rex_session_id,
                rex_block_id,
                guard,
            }) => {
                let job_id = self.alloc_job_id();
                self.pending_jobs.insert(
                    job_id,
                    PendingJob::RetireClose {
                        client_id,
                        req,
                        operation_id,
                        agent_id,
                        incarnation_id,
                        public_name,
                    },
                );
                self.exec.submit_bound(
                    RexJob::CloseBlock {
                        job_id,
                        guard,
                        session_id: rex_session_id,
                        block_id: rex_block_id,
                    },
                    self.service.rex_instance(incarnation_id),
                );
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    fn reconcile_and_repair(
        &mut self,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<(), RexError> {
        let repairs = self
            .service
            .reconcile_snapshot(snapshot, now_ms)
            .map_err(|error| {
                RexError::Unavailable(format!("could not reconcile snapshot: {error}"))
            })?;
        self.submit_label_repairs(repairs, Some(&snapshot.instance_id));
        self.cached_live_snapshot = Some((now_ms, snapshot.clone()));
        Ok(())
    }

    fn submit_label_repairs(
        &mut self,
        repairs: Vec<crate::service::LabelRepair>,
        fallback_instance_id: Option<&str>,
    ) {
        for repair in repairs {
            let Some(instance_id) = repair
                .rex_instance_id
                .or_else(|| fallback_instance_id.map(str::to_owned))
            else {
                continue;
            };
            let job_id = self.alloc_job_id();
            self.pending_jobs
                .insert(job_id, PendingJob::BackgroundLabelRepair);
            self.exec.submit_bound(
                RexJob::SetBlockLabel {
                    job_id,
                    session_id: repair.session_id,
                    block_id: repair.block_id,
                    label: repair.block_label,
                    window_label: Some(repair.window_label),
                    replaceable_window_labels: repair.replaceable_window_labels,
                    only_if_block_label: repair.only_if_block_label,
                    with_faults: false,
                },
                Ok(instance_id),
            );
        }
    }

    fn enqueue_delivery(&mut self, task: DeliveryTask) {
        if let Ok(Some(reason)) = self
            .service
            .incarnation_clear_or_renew_hold(task.item.target_incarnation_id)
        {
            let now_ms = Store::now_ms();
            let res =
                self.service
                    .hold_delivery(&task.item, &task.recipient_name, reason, None, now_ms);
            self.reply_for_delivery_task(task, res);
            return;
        }
        if !self.active_deliveries.insert(task.item.delivery_id) {
            return;
        }
        let block_key = task.item.rex_block_id.clone();
        if self.active_blocks.contains(&block_key) {
            self.queued_block_tasks
                .entry(block_key)
                .or_default()
                .push_back(task);
            return;
        }
        self.start_delivery_task(block_key, task);
    }

    fn start_delivery_task(&mut self, block_key: String, task: DeliveryTask) {
        let session_id = task.item.rex_session_id.clone();
        let instance = self.service.rex_instance(task.item.target_incarnation_id);
        let expected_foreground_pid = task.item.bound_foreground_pid;
        let allow_agy_passive_artifact = self
            .service
            .allows_agy_passive_artifact(task.item.target_incarnation_id);
        self.active_blocks.insert(block_key.clone());
        let job_id = self.alloc_job_id();
        self.pending_jobs
            .insert(job_id, PendingJob::DeliveryCheckStatus { task });
        self.exec.submit_bound(
            RexJob::CheckBlockStatus {
                job_id,
                session_id,
                block_id: block_key,
                expected_foreground_pid,
                allow_agy_passive_artifact,
            },
            instance,
        );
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
        let block_key = task.item.rex_block_id.clone();
        self.active_blocks.remove(&block_key);

        self.reply_for_delivery_task(task, res);

        if held {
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
                    self.reply_for_delivery_task(queued_task, r);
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
            (DeliveryReplyMode::StartInitial { start_json }, Ok(receipt)) => Ok(
                CrestService::attach_start_initial_receipt(start_json, &receipt),
            ),
            (DeliveryReplyMode::StartInitial { start_json }, Err(err)) => {
                let mut map = start_json;
                if let Value::Object(ref mut obj) = map {
                    obj.insert(
                        "initial_message_error".into(),
                        serde_json::json!({ "code": err.code(), "message": err.to_string() }),
                    );
                }
                Ok(map)
            }
            (_, Err(err)) => Err(err),
        };
        self.send_client_result(client_id, &req, payload);
    }

    #[allow(clippy::too_many_lines)]
    fn handle_rex_event(&mut self, mut ev: RexEvent) {
        let Some(pending) = self.pending_jobs.remove(&ev.job_id) else {
            return;
        };
        let now_ms = Store::now_ms();
        let retried = self.retried_snapshots.remove(&ev.job_id);
        let mut auto_adopt_labels = Vec::new();
        let mut relink_error: Option<ServiceError> = None;
        if let Ok(RexJobResult::Snapshot(snapshot)) = &ev.result {
            // Applying a list requested before a concurrent launch finished can
            // turn its new Ready incarnation into Lost. Re-observe once, then
            // report unavailability rather than committing a stale absence.
            if ev.job_id < self.snapshot_floor {
                if !retried {
                    self.retried_snapshots.insert(self.next_job_id);
                    self.submit_snapshot_job(pending);
                    return;
                }
                ev.result = Err(RexError::Unavailable(
                    "bindings changed during both Rex observations".into(),
                ));
            } else if let Err(error) = self.reconcile_and_repair(snapshot, now_ms) {
                ev.result = Err(error);
            } else if matches!(
                pending,
                PendingJob::TickSnapshot
                    | PendingJob::Registration { .. }
                    | PendingJob::Who { .. }
                    | PendingJob::Report { .. }
            ) {
                let relinked = if let PendingJob::Registration { req, .. } = &pending
                    && req.method == "session_report"
                {
                    match self.service.try_relink_session_report_with_snapshot(
                        &req.caller,
                        &req.params,
                        snapshot,
                        now_ms,
                    ) {
                        Ok(Some(outcome)) => {
                            auto_adopt_labels = outcome.pending_labels;
                            self.submit_label_repairs(
                                outcome.window_repairs,
                                Some(&snapshot.instance_id),
                            );
                            true
                        }
                        Ok(None) => false,
                        Err(err) => {
                            relink_error = Some(err);
                            true
                        }
                    }
                } else {
                    false
                };
                if !relinked {
                    match self
                        .service
                        .auto_adopt(snapshot, &self.auto_adopt_policy, now_ms)
                    {
                        Ok(outcome) => {
                            auto_adopt_labels = outcome.pending_labels;
                            self.submit_label_repairs(
                                outcome.window_repairs,
                                Some(&snapshot.instance_id),
                            );
                        }
                        Err(error) => {
                            ev.result = Err(RexError::Unavailable(format!(
                                "could not register Rex agents: {error}"
                            )));
                        }
                    }
                }
            }
        }
        if matches!(
            pending,
            PendingJob::AdoptLabel { .. }
                | PendingJob::RenameLabel { .. }
                | PendingJob::RetireClose { .. }
                | PendingJob::StartSpawn { .. }
        ) {
            self.snapshot_floor = self.next_job_id;
        }
        match pending {
            PendingJob::BackgroundLabelRepair => {}
            PendingJob::AutoAdoptLabel { launch, block_id } => {
                if let Ok(repairs) = self.service.commit_auto_adopt_label(
                    launch,
                    &block_id,
                    ev.result.map(|_| ()),
                    now_ms,
                ) {
                    self.submit_label_repairs(repairs, None);
                }
                self.in_flight_auto_adopt_labels =
                    self.in_flight_auto_adopt_labels.saturating_sub(1);
                if self.in_flight_auto_adopt_labels == 0 {
                    self.snapshot_floor = self.next_job_id;
                    self.drain_deferred_after_auto_adopt();
                }
            }
            PendingJob::Registration { client_id, req } => {
                if let Some(err) = relink_error {
                    self.send_client_result(client_id, &req, Err(err));
                    return;
                }
                match ev.result {
                    Ok(RexJobResult::Snapshot(_)) => {
                        self.submit_auto_adopt_labels(auto_adopt_labels);
                        if self.in_flight_auto_adopt_labels > 0 {
                            self.deferred_after_auto_adopt
                                .push(DeferredAutoAdoptAction::Registration { client_id, req });
                        } else {
                            self.handle_registered_request(client_id, req);
                        }
                    }
                    Err(error) => {
                        // We reserved the key but have not dispatched the request.
                        self.send_client_result(client_id, &req, Err(ServiceError::Invalid {
                            code: "registration_unavailable",
                            message: format!("Crest could not check the new Rex binding. The request has not run. {error}"),
                        }));
                    }
                    Ok(_) => unreachable!("registration expects a snapshot"),
                }
            }
            PendingJob::TickSnapshot => {
                self.submit_auto_adopt_labels(auto_adopt_labels);
                self.on_tick_snapshot(&ev.result, now_ms);
            }
            PendingJob::Who { client_id, req } => {
                if ev.result.is_ok() {
                    self.submit_auto_adopt_labels(auto_adopt_labels);
                }
                if self.in_flight_auto_adopt_labels > 0 && ev.result.is_ok() {
                    self.deferred_after_auto_adopt
                        .push(DeferredAutoAdoptAction::Who { client_id, req });
                } else {
                    self.on_read_snapshot(client_id, &req, ev.result, |svc, req, _| {
                        svc.finish_who(&req.params)
                    });
                }
            }
            PendingJob::Attribution { client_id, req } => {
                self.on_read_snapshot(client_id, &req, ev.result, |svc, req, _| {
                    svc.finish_attribution(&req.caller, &req.params)
                });
            }
            PendingJob::Report {
                client_id,
                req,
                active,
            } => {
                if let Ok(RexJobResult::Snapshot(snapshot)) = ev.result {
                    self.submit_auto_adopt_labels(auto_adopt_labels);
                    if self.in_flight_auto_adopt_labels > 0 {
                        self.deferred_after_auto_adopt
                            .push(DeferredAutoAdoptAction::Report {
                                client_id,
                                req,
                                active,
                            });
                    } else {
                        self.send_report_response(
                            client_id,
                            &req,
                            active,
                            Ok(RexJobResult::Snapshot(snapshot)),
                            now_ms,
                        );
                    }
                } else {
                    self.send_report_response(client_id, &req, active, ev.result, now_ms);
                }
            }
            PendingJob::Recover {
                client_id,
                req,
                report,
            } => {
                let reconciled = matches!(ev.result, Ok(RexJobResult::Snapshot(_)));
                let val = self.service.finish_recover(report, reconciled);
                self.send_client_result(client_id, &req, Ok(val));
            }
            PendingJob::AdoptSnapshot {
                client_id,
                req,
                now_ms: req_now_ms,
            } => self.on_adopt_snapshot(client_id, req, req_now_ms, ev.result),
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
                let res = match self.service.finish_adopt_label(
                    launch,
                    &session_id,
                    &block_id,
                    &public_name,
                    &home_cwd,
                    &backend_kind,
                    ev.result.map(|_| ()),
                    now_ms,
                ) {
                    Ok((val, repairs)) => {
                        self.submit_label_repairs(repairs, None);
                        Ok(val)
                    }
                    Err(err) => Err(err),
                };
                self.send_client_result(client_id, &req, res);
            }
            PendingJob::RenameLabel {
                client_id,
                req,
                prepared,
            } => {
                let res = self
                    .service
                    .finish_rename(&prepared, ev.result.map(|_| ()), now_ms);
                self.send_client_result(client_id, &req, res);
            }
            PendingJob::StartSnapshot {
                client_id,
                req,
                is_handoff,
                now_ms: req_now_ms,
            } => self.on_start_snapshot(client_id, req, is_handoff, req_now_ms, ev.result),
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
                operation_id,
                agent_id,
                incarnation_id,
                public_name,
            } => {
                let res = self.service.finish_retire(
                    operation_id,
                    agent_id,
                    incarnation_id,
                    &public_name,
                    ev.result.map(|_| ()),
                    now_ms,
                );
                self.send_client_result(client_id, &req, res);
            }
            PendingJob::DeliveryCheckStatus { task } => {
                self.on_delivery_check_status(task, ev.result, now_ms);
            }
            PendingJob::DeliveryInject { task } => {
                self.on_delivery_inject(task, ev.result, now_ms);
            }
            PendingJob::ClearBlock {
                client_id,
                req,
                clear,
            } => self.on_clear_block(client_id, &req, &clear, ev.result, now_ms),
            PendingJob::RenewClear { work } => self.on_renew_clear(&work, ev.result, now_ms),
            PendingJob::RenewInject { work } => self.on_renew_inject(&work, ev.result, now_ms),
        }
    }

    fn send_report_response(
        &mut self,
        client_id: u64,
        req: &RpcRequest,
        active: bool,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        let path = self.rex_socket_path.clone();
        let database = self.database_path.clone();
        let policy = self.auto_adopt_policy.clone();
        let error = result.as_ref().err().map(ToString::to_string);
        self.on_read_snapshot(client_id, req, result, |svc, _, snap| {
            let mut report = svc.finish_report(active, snap, now_ms)?;
            if snap.is_some() {
                report["rex_socket_path"] = serde_json::json!(path.to_str());
                report["database_path"] = serde_json::json!(database.to_str());
                report["auto_adopt_sessions"] = serde_json::json!(policy.sessions);
                report["auto_adopt_excluded_sessions"] =
                    serde_json::json!(policy.excluded_sessions);
            } else if let Some(reason) = error {
                report["rex_error"] = serde_json::json!(reason);
            }
            Ok(report)
        });
    }

    fn submit_auto_adopt_labels(&mut self, labels: Vec<PreparedAdopt>) {
        for item in labels {
            let PreparedAdopt::NeedsLabel {
                launch,
                session_id,
                block_id,
                public_name,
                ..
            } = item
            else {
                continue;
            };
            self.in_flight_auto_adopt_labels += 1;
            let job_id = self.alloc_job_id();
            let instance = self.service.rex_instance(launch.incarnation_id);
            let window_label = Some(public_name.clone());
            self.pending_jobs.insert(
                job_id,
                PendingJob::AutoAdoptLabel {
                    launch,
                    block_id: block_id.clone(),
                },
            );
            self.exec.submit_bound(
                RexJob::SetBlockLabel {
                    job_id,
                    session_id,
                    block_id,
                    label: public_name,
                    window_label,
                    replaceable_window_labels: Vec::new(),
                    only_if_block_label: None,
                    with_faults: false,
                },
                instance,
            );
        }
    }

    fn drain_deferred_after_auto_adopt(&mut self) {
        let actions = std::mem::take(&mut self.deferred_after_auto_adopt);
        for action in actions {
            match action {
                DeferredAutoAdoptAction::IncomingRequest { client_id, req } => {
                    self.handle_parsed_request(client_id, req);
                }
                DeferredAutoAdoptAction::Registration { client_id, req } => {
                    self.handle_registered_request(client_id, req);
                }
                DeferredAutoAdoptAction::Who { client_id, req } => {
                    self.on_read_snapshot(
                        client_id,
                        &req,
                        Ok(RexJobResult::Unit),
                        |svc, req, _| svc.finish_who(&req.params),
                    );
                }
                DeferredAutoAdoptAction::Report {
                    client_id,
                    req,
                    active,
                } => {
                    self.submit_snapshot_job(PendingJob::Report {
                        client_id,
                        req,
                        active,
                    });
                }
            }
        }
    }

    fn on_read_snapshot<F>(
        &mut self,
        client_id: u64,
        req: &RpcRequest,
        result: Result<RexJobResult, RexError>,
        finish: F,
    ) where
        F: FnOnce(&CrestService, &RpcRequest, Option<&RexSnapshot>) -> Result<Value, ServiceError>,
    {
        let res = if let Ok(RexJobResult::Snapshot(snapshot)) = result {
            finish(&self.service, req, Some(&snapshot))
        } else {
            finish(&self.service, req, None)
        };
        self.send_client_result(client_id, req, res);
    }

    fn on_tick_snapshot(&mut self, result: &Result<RexJobResult, RexError>, now_ms: i64) {
        self.tick_snapshot_in_flight = false;
        let Ok(RexJobResult::Snapshot(snapshot)) = result else {
            return;
        };
        let max_allowance = (self.tick_ms.saturating_mul(2)).max(5_000);
        let _ = self
            .service
            .tick_renew_occupancy(snapshot, max_allowance, now_ms);
        self.service
            .sweep_orphan_asks(now_ms, self.ask_orphan_grace_ms);
        self.service
            .archive_dead_identities(now_ms, self.archive_grace_ms);
        for ob in self.service.list_due_reminders(now_ms) {
            self.service
                .dispatch_reminder_if_idle(&ob, snapshot, now_ms);
        }
        self.drain_queued_deliveries(now_ms);
    }

    fn on_adopt_snapshot(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        req_now_ms: i64,
        result: Result<RexJobResult, RexError>,
    ) {
        match result {
            Ok(RexJobResult::Snapshot(snapshot)) => {
                match self.service.prepare_adopt_with_snapshot(
                    &req.caller,
                    &req.params,
                    &snapshot,
                    req_now_ms,
                ) {
                    Ok(PreparedAdopt::Ready(val, repairs)) => {
                        self.submit_label_repairs(repairs, Some(&snapshot.instance_id));
                        self.send_client_result(client_id, &req, Ok(val));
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
                        let window_label = Some(public_name.clone());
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
                        self.exec.submit_bound(
                            RexJob::SetBlockLabel {
                                job_id,
                                session_id,
                                block_id,
                                label: public_name,
                                window_label,
                                replaceable_window_labels: Vec::new(),
                                only_if_block_label: None,
                                with_faults: false,
                            },
                            self.service.rex_instance(launch.incarnation_id),
                        );
                    }
                    Err(err) => self.send_client_result(client_id, &req, Err(err)),
                }
            }
            Ok(_) => self.send_client_result(
                client_id,
                &req,
                Err(ServiceError::Rex(RexError::Malformed(
                    "unexpected Rex job result for adopt snapshot".into(),
                ))),
            ),
            Err(err) => self.send_client_result(client_id, &req, Err(err.into())),
        }
    }

    fn on_start_snapshot(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        is_handoff: bool,
        req_now_ms: i64,
        result: Result<RexJobResult, RexError>,
    ) {
        match result {
            Ok(RexJobResult::Snapshot(snapshot)) => {
                let prep = if is_handoff {
                    self.service.prepare_handoff_with_snapshot(
                        &req.caller,
                        &req.params,
                        &snapshot,
                        req_now_ms,
                    )
                } else {
                    self.service.prepare_start_with_snapshot(
                        &req.caller,
                        &req.params,
                        &snapshot,
                        req_now_ms,
                    )
                };
                match prep {
                    Ok(prepared) => {
                        let job_id = self.alloc_job_id();
                        let launch = prepared.terminal.clone();
                        let instance = self.service.rex_instance(prepared.launch.incarnation_id);
                        self.pending_jobs.insert(
                            job_id,
                            PendingJob::StartSpawn {
                                client_id,
                                req,
                                prepared,
                            },
                        );
                        self.exec
                            .submit_bound(RexJob::SpawnTerminal { job_id, launch }, instance);
                    }
                    Err(err) => self.send_client_result(client_id, &req, Err(err)),
                }
            }
            Ok(_) => self.send_client_result(
                client_id,
                &req,
                Err(ServiceError::Rex(RexError::Malformed(
                    "unexpected Rex job result for start snapshot".into(),
                ))),
            ),
            Err(err) => self.send_client_result(client_id, &req, Err(err.into())),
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
                    if let Err(err) = self.service.record_starting_block(&prepared, &block_id) {
                        eprintln!("crestd: could not record starting block {block_id}: {err}");
                    }
                    let deadline = Instant::now() + timeout;
                    let session_id = prepared.terminal.session_id.clone();
                    let instance = self.service.rex_instance(prepared.launch.incarnation_id);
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
                    self.exec.submit_bound(
                        RexJob::WaitReadyStep {
                            job_id,
                            session_id,
                            block_id,
                        },
                        instance,
                    );
                } else {
                    self.commit_start_and_maybe_settle(
                        client_id, req, &prepared, &block_id, now_ms,
                    );
                }
            }
            Ok(_) => {
                let err = self.service.fail_start_on_spawn_error(
                    &prepared,
                    RexError::Malformed("unexpected Rex job result for spawn".into()),
                    now_ms,
                );
                self.send_client_result(client_id, &req, Err(err));
            }
            Err(err) => {
                let svc_err = self
                    .service
                    .fail_start_on_spawn_error(&prepared, err, now_ms);
                self.send_client_result(client_id, &req, Err(svc_err));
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
        let mut interval = READY_POLL_INTERVAL;
        if let Ok(RexJobResult::ProgramStatus(Some(obs))) = result {
            // Some backends briefly publish a modal as they load. Keep the known
            // block visible to operators and never type while it is blocked.
            if obs.state == OscState::Blocked && Instant::now() >= deadline {
                let err = self
                    .service
                    .fail_start_blocked(&prepared, &block_id, now_ms);
                self.send_client_result(client_id, &req, Err(err));
                return;
            }
            if obs.state == OscState::Blocked {
                interval = Duration::from_millis(250);
            }
            if matches!(obs.state, OscState::Idle | OscState::Working) {
                self.commit_start_and_maybe_settle(client_id, req, &prepared, &block_id, now_ms);
                return;
            }
        }
        if Instant::now() >= deadline {
            let err = self
                .service
                .fail_start_readiness_timeout(&prepared, &block_id, timeout, now_ms);
            self.send_client_result(client_id, &req, Err(err));
        } else {
            let next_at = (Instant::now() + interval).min(deadline);
            self.timers.push(DaemonTimer::ReadyPoll {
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

    fn commit_start_and_maybe_settle(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        prepared: &PreparedStart,
        block_id: &str,
        now_ms: i64,
    ) {
        self.snapshot_floor = self.next_job_id;
        match self.service.commit_start_ready(prepared, block_id, now_ms) {
            Ok((start_json, None, repairs)) => {
                self.submit_label_repairs(repairs, None);
                self.send_client_result(client_id, &req, Ok(start_json));
            }
            Ok((start_json, Some((item, recipient_name, settle_ms)), repairs)) => {
                self.submit_label_repairs(repairs, None);
                // Keep delivery marked active so periodic tick() won't inject before settle elapses.
                self.active_deliveries.insert(item.delivery_id);
                if settle_ms == 0 {
                    self.active_deliveries.remove(&item.delivery_id);
                    self.enqueue_delivery(DeliveryTask {
                        client_id: Some(client_id),
                        req: Some(req),
                        item,
                        recipient_name,
                        reply_mode: DeliveryReplyMode::StartInitial { start_json },
                    });
                } else {
                    self.timers.push(DaemonTimer::StartSettle {
                        at: Instant::now() + Duration::from_millis(settle_ms),
                        client_id,
                        req,
                        start_json,
                        item,
                        recipient_name,
                    });
                }
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    fn hold_delivery_task(
        &mut self,
        task: DeliveryTask,
        reason: &str,
        error: Option<&str>,
        now_ms: i64,
    ) {
        let res = self.service.hold_delivery(
            &task.item,
            &task.recipient_name,
            reason,
            error.map(str::to_string),
            now_ms,
        );
        self.complete_delivery_task(task, res, true, Some(reason), error, now_ms);
    }

    fn on_delivery_check_status(
        &mut self,
        task: DeliveryTask,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Err(err) => {
                self.hold_delivery_task(task, "rex_unavailable", Some(&err.to_string()), now_ms);
            }
            Ok(RexJobResult::ForegroundBusy) => {
                self.hold_delivery_task(task, "foreground_busy", None, now_ms);
            }
            Ok(RexJobResult::TargetProcessExited { pid }) => {
                let res = self.service.fail_delivery_process_exited(
                    &task.item,
                    &task.recipient_name,
                    pid,
                    now_ms,
                );
                let msg = format!(
                    "target `{}` bound foreground process (pid {pid}) exited back to shell",
                    task.recipient_name
                );
                self.complete_delivery_task(
                    task,
                    res,
                    true,
                    Some("target_unavailable"),
                    Some(&msg),
                    now_ms,
                );
            }
            Ok(RexJobResult::ProgramStatus(Some(obs))) if obs.state == OscState::Blocked => {
                self.hold_delivery_task(task, "interactive_blocked", None, now_ms);
            }
            Ok(_) => {
                if let Ok(Some(reason)) = self
                    .service
                    .incarnation_clear_or_renew_hold(task.item.target_incarnation_id)
                {
                    self.hold_delivery_task(task, reason, None, now_ms);
                    return;
                }
                let session_id = match self
                    .service
                    .begin_delivery_inject(task.item.delivery_id, now_ms)
                {
                    Ok(session) => session,
                    Err(err) => {
                        self.complete_delivery_task(task, Err(err), false, None, None, now_ms);
                        return;
                    }
                };
                let job_id = self.alloc_job_id();
                let block_id = task.item.rex_block_id.clone();
                let text = task.item.envelope_text.clone();
                let instance = self.service.rex_instance(task.item.target_incarnation_id);
                let observe_timeout = self.service.observe_timeout();
                let expected_foreground_pid = task.item.bound_foreground_pid;
                let allow_agy_passive_artifact = self
                    .service
                    .allows_agy_passive_artifact(task.item.target_incarnation_id);
                self.pending_jobs
                    .insert(job_id, PendingJob::DeliveryInject { task });
                self.exec.submit_bound(
                    RexJob::InjectPrompt {
                        job_id,
                        session_id,
                        block_id,
                        text,
                        observe_timeout,
                        expected_foreground_pid,
                        allow_agy_passive_artifact,
                    },
                    instance,
                );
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

    #[allow(clippy::too_many_lines)]
    fn process_due_timers(&mut self) -> bool {
        let mut did_work = false;
        let now = Instant::now();
        let mut remaining = Vec::new();
        let timers = std::mem::take(&mut self.timers);
        for timer in timers {
            match timer {
                DaemonTimer::ReadyPoll {
                    at,
                    client_id,
                    req,
                    prepared,
                    block_id,
                    deadline,
                    timeout,
                } => {
                    if at <= now {
                        did_work = true;
                        let session_id = prepared.terminal.session_id.clone();
                        let instance = self.service.rex_instance(prepared.launch.incarnation_id);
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
                        self.exec.submit_bound(
                            RexJob::WaitReadyStep {
                                job_id,
                                session_id,
                                block_id,
                            },
                            instance,
                        );
                    } else {
                        remaining.push(DaemonTimer::ReadyPoll {
                            at,
                            client_id,
                            req,
                            prepared,
                            block_id,
                            deadline,
                            timeout,
                        });
                    }
                }
                DaemonTimer::StartSettle {
                    at,
                    client_id,
                    req,
                    start_json,
                    item,
                    recipient_name,
                } => {
                    if at <= now {
                        did_work = true;
                        self.active_deliveries.remove(&item.delivery_id);
                        self.enqueue_delivery(DeliveryTask {
                            client_id: Some(client_id),
                            req: Some(req),
                            item,
                            recipient_name,
                            reply_mode: DeliveryReplyMode::StartInitial { start_json },
                        });
                    } else {
                        remaining.push(DaemonTimer::StartSettle {
                            at,
                            client_id,
                            req,
                            start_json,
                            item,
                            recipient_name,
                        });
                    }
                }
                DaemonTimer::ClearSettle {
                    at,
                    client_id,
                    req,
                    clear,
                } => {
                    if at <= now {
                        did_work = true;
                        self.submit_clear_rex(client_id, req, &clear, Store::now_ms());
                    } else {
                        remaining.push(DaemonTimer::ClearSettle {
                            at,
                            client_id,
                            req,
                            clear,
                        });
                    }
                }
            }
        }
        self.timers = remaining;
        did_work |= self.sweep_parked_reply_polls(now);
        did_work
    }

    fn sweep_parked_reply_polls(&mut self, now: Instant) -> bool {
        let expired: Vec<u64> = self
            .parked_reply_polls
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(cid, _)| *cid)
            .collect();
        let did_work = !expired.is_empty();
        for client_id in expired {
            if let Some(parked) = self.parked_reply_polls.remove(&client_id) {
                let res = self
                    .service
                    .poll_ask_pull_events(
                        parked.ask_id,
                        parked.caller_id,
                        parked.after,
                        parked.lease_id,
                    )
                    .map(|r| serde_json::to_value(r).unwrap_or(Value::Null));
                self.send_client_result(client_id, &parked.req, res);
            }
        }
        did_work
    }

    fn tick(&mut self) {
        let now_ms = Store::now_ms();
        let _ = self.service.sweep_due_tell_schedules(now_ms);
        let _ = self.service.sweep_renew_prepare_and_timeouts(now_ms);
        let _ = self.service.sweep_renew_silence_and_abandon(
            self.renew_silence_ms,
            self.renew_abandon_ms,
            now_ms,
        );
        self.dispatch_due_renew_work(now_ms);
        self.drain_queued_deliveries(now_ms);
        self.drain_peer_deliveries(now_ms);
        self.ensure_rex_forward_tunnels(now_ms);

        let connected_waiters: Vec<AgentId> = self
            .clients
            .iter()
            .filter_map(|c| match c.phase {
                ClientPhase::InboxStream { agent_id } => Some(agent_id),
                _ => None,
            })
            .collect();
        let connected_set: HashSet<AgentId> = connected_waiters.iter().copied().collect();
        for aid in &connected_set {
            self.push_socket_inbox(*aid, now_ms);
        }
        let expired =
            self.service
                .sweep_expired_waiters(&connected_set, self.waiter_grace_ms, now_ms);
        for outcome in expired {
            self.finish_waiter_retire_effects(outcome, now_ms);
        }

        if !self.tick_snapshot_in_flight {
            let needs_snapshot = !self.service.list_due_reminders(now_ms).is_empty()
                || self.service.has_active_occupancy_renews()
                || self.ask_orphan_grace_ms <= 5_000
                || Instant::now() >= self.next_snapshot;
            if needs_snapshot {
                self.request_tick_snapshot();
            }
        }
    }

    fn request_tick_snapshot(&mut self) {
        self.tick_snapshot_in_flight = true;
        self.next_snapshot = Instant::now() + Duration::from_secs(5);
        self.submit_snapshot_job(PendingJob::TickSnapshot);
    }

    fn dispatch_clear(&mut self, client_id: u64, req: RpcRequest, now_ms: i64) {
        match self.service.prepare_clear(
            &req.caller,
            &req.params,
            req.idempotency_key.as_deref(),
            self.clear_settle_ms,
            now_ms,
        ) {
            Ok(PreparedClear {
                clear,
                remaining_settle_ms,
            }) => {
                if remaining_settle_ms > 0 {
                    let wait = u64::try_from(remaining_settle_ms).unwrap_or(0);
                    self.timers.push(DaemonTimer::ClearSettle {
                        at: Instant::now() + Duration::from_millis(wait),
                        client_id,
                        req,
                        clear,
                    });
                } else {
                    self.submit_clear_rex(client_id, req, &clear, now_ms);
                }
            }
            Err(err) => self.send_client_result(client_id, &req, Err(err)),
        }
    }

    fn submit_clear_rex(
        &mut self,
        client_id: u64,
        req: RpcRequest,
        clear: &ClearRecord,
        now_ms: i64,
    ) {
        if let Err(err) = self.service.mark_clear_submitted(clear.clear_id, now_ms) {
            self.send_client_result(client_id, &req, Err(err));
            return;
        }
        let job_id = self.alloc_job_id();
        let session_id = clear.rex_session_id.clone();
        let block_id = clear.rex_block_id.clone();
        let command = clear.command.clone();
        let expected_foreground_pid = self.service.bound_foreground_pid(clear.incarnation_id);
        self.pending_jobs.insert(
            job_id,
            PendingJob::ClearBlock {
                client_id,
                req,
                clear: clear.clone(),
            },
        );
        self.exec.submit_bound(
            RexJob::ClearBlock {
                job_id,
                session_id,
                block_id,
                command,
                expected_foreground_pid,
            },
            self.service.rex_instance(clear.incarnation_id),
        );
    }

    fn reject_clear_preflight(
        &mut self,
        client_id: u64,
        req: &RpcRequest,
        clear_id: crate::domain::ClearId,
        code: &'static str,
        reason: String,
        now_ms: i64,
    ) {
        let _ = self.service.fail_clear(clear_id, true, &reason, now_ms);
        self.send_client_result(
            client_id,
            req,
            Err(ServiceError::Invalid {
                code,
                message: reason,
            }),
        );
    }

    fn on_clear_block(
        &mut self,
        client_id: u64,
        req: &RpcRequest,
        clear: &ClearRecord,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Ok(RexJobResult::Prompt(PromptInjectionResult::HeldInteractiveBlocked { kind })) => {
                let reason = format!(
                    "target block is blocked in interactive modal ({})",
                    kind.map_or("modal", |k| match k {
                        crate::domain::OscBlockedKind::Permission => "permission",
                        crate::domain::OscBlockedKind::Question => "question",
                        crate::domain::OscBlockedKind::Auth => "auth",
                    })
                );
                self.reject_clear_preflight(
                    client_id,
                    req,
                    clear.clear_id,
                    "interactive_blocked",
                    reason,
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::HeldTurnActive)) => {
                self.reject_clear_preflight(
                    client_id,
                    req,
                    clear.clear_id,
                    "turn_active",
                    "target block is currently working on an active turn".to_string(),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::HeldForegroundBusy)) => {
                self.reject_clear_preflight(
                    client_id,
                    req,
                    clear.clear_id,
                    "foreground_busy",
                    "target bound process has a foreground child running".to_string(),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::TargetProcessExited { pid })) => {
                self.service.mark_incarnation_lost_process_exited(
                    clear.incarnation_id,
                    pid,
                    now_ms,
                );
                let reason =
                    format!("target bound foreground process (pid {pid}) exited back to shell");
                self.reject_clear_preflight(
                    client_id,
                    req,
                    clear.clear_id,
                    "target_unavailable",
                    reason,
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(_)) => {
                match self
                    .service
                    .complete_clear_after_rex(clear.clear_id, now_ms)
                {
                    Ok(rec) if rec.state == ClearState::Succeeded => {
                        self.send_client_result(
                            client_id,
                            req,
                            Ok(serde_json::to_value(rec).unwrap_or(Value::Null)),
                        );
                    }
                    Ok(rec) => {
                        self.parked_clears
                            .insert(rec.clear_id, (client_id, req.clone()));
                    }
                    Err(err) => self.send_client_result(client_id, req, Err(err)),
                }
            }
            Ok(_) => {
                let msg = "unexpected Rex result for clear";
                let _ = self.service.mark_clear_unknown(clear.clear_id, msg, now_ms);
                self.send_client_result(
                    client_id,
                    req,
                    Err(ServiceError::Invalid {
                        code: "unknown_outcome",
                        message: msg.into(),
                    }),
                );
            }
            Err(err @ RexError::Rejected { .. }) => {
                let msg = err.to_string();
                let _ = self.service.fail_clear(clear.clear_id, true, &msg, now_ms);
                self.send_client_result(client_id, req, Err(err.into()));
            }
            Err(err) => {
                let _ = self
                    .service
                    .mark_clear_unknown(clear.clear_id, &err.to_string(), now_ms);
                self.send_client_result(client_id, req, Err(err.into()));
            }
        }
    }

    fn dispatch_due_renew_work(&mut self, now_ms: i64) {
        if let Ok(Some(work)) = self.service.claim_next_renew_clear(now_ms) {
            let job_id = self.alloc_job_id();
            let instance = self.service.rex_instance(work.incarnation_id);
            let session_id = work.rex_session_id.clone();
            let block_id = work.rex_block_id.clone();
            let command = work.command.clone();
            let expected_foreground_pid = self.service.bound_foreground_pid(work.incarnation_id);
            self.pending_jobs
                .insert(job_id, PendingJob::RenewClear { work });
            self.exec.submit_bound(
                RexJob::ClearBlock {
                    job_id,
                    session_id,
                    block_id,
                    command,
                    expected_foreground_pid,
                },
                instance,
            );
        }
        if let Ok(Some(work)) = self.service.claim_next_renew_inject(now_ms) {
            let job_id = self.alloc_job_id();
            let instance = self.service.rex_instance(work.incarnation_id);
            let session_id = work.rex_session_id.clone();
            let block_id = work.rex_block_id.clone();
            let text = work.envelope_text.clone();
            let observe_timeout = self.service.observe_timeout();
            let expected_foreground_pid = self.service.bound_foreground_pid(work.incarnation_id);
            let allow_agy_passive_artifact = self
                .service
                .allows_agy_passive_artifact(work.incarnation_id);
            self.pending_jobs
                .insert(job_id, PendingJob::RenewInject { work });
            self.exec.submit_bound(
                RexJob::InjectPrompt {
                    job_id,
                    session_id,
                    block_id,
                    text,
                    observe_timeout,
                    expected_foreground_pid,
                    allow_agy_passive_artifact,
                },
                instance,
            );
        }
    }

    fn on_renew_clear(
        &mut self,
        work: &RenewClearWork,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Ok(RexJobResult::Prompt(
                PromptInjectionResult::HeldInteractiveBlocked { .. }
                | PromptInjectionResult::HeldTurnActive
                | PromptInjectionResult::HeldForegroundBusy,
            )) => {
                let _ = self
                    .service
                    .revert_renew_clear_blocked(work.renew_id, now_ms);
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::TargetProcessExited { pid })) => {
                self.service
                    .mark_incarnation_lost_process_exited(work.incarnation_id, pid, now_ms);
                let msg = format!("bound foreground process (pid {pid}) exited back to shell");
                let _ = self.service.commit_renew_clear_result(
                    work.renew_id,
                    work.agent_id,
                    work.incarnation_id,
                    "rejected",
                    Some(&msg),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(_)) => {
                let _ = self.service.commit_renew_clear_result(
                    work.renew_id,
                    work.agent_id,
                    work.incarnation_id,
                    "accepted",
                    None,
                    now_ms,
                );
            }
            Ok(_) => {
                let _ = self.service.commit_renew_clear_result(
                    work.renew_id,
                    work.agent_id,
                    work.incarnation_id,
                    "unknown",
                    Some("unexpected Rex result"),
                    now_ms,
                );
            }
            Err(RexError::Rejected { message, .. }) => {
                let _ = self.service.commit_renew_clear_result(
                    work.renew_id,
                    work.agent_id,
                    work.incarnation_id,
                    "rejected",
                    Some(&message),
                    now_ms,
                );
            }
            Err(err) => {
                let msg = err.to_string();
                let _ = self.service.commit_renew_clear_result(
                    work.renew_id,
                    work.agent_id,
                    work.incarnation_id,
                    "unknown",
                    Some(&msg),
                    now_ms,
                );
            }
        }
    }

    fn on_renew_inject(
        &mut self,
        work: &RenewInjectWork,
        result: Result<RexJobResult, RexError>,
        now_ms: i64,
    ) {
        match result {
            Ok(RexJobResult::Prompt(PromptInjectionResult::HeldInteractiveBlocked { .. })) => {
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Queued,
                    Some("interactive_blocked"),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::HeldTurnActive)) => {
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Queued,
                    Some("turn_active"),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::HeldForegroundBusy)) => {
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Queued,
                    Some("foreground_busy"),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::TargetProcessExited { pid })) => {
                self.service
                    .mark_incarnation_lost_process_exited(work.incarnation_id, pid, now_ms);
                let msg = format!("bound foreground process (pid {pid}) exited back to shell");
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Failed,
                    Some(&msg),
                    now_ms,
                );
            }
            Ok(RexJobResult::Prompt(PromptInjectionResult::Delivered { .. })) => {
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Accepted,
                    None,
                    now_ms,
                );
            }
            Ok(_) => {
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Unknown,
                    Some("unexpected Rex result"),
                    now_ms,
                );
            }
            Err(RexError::Rejected { message, .. }) => {
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Failed,
                    Some(&message),
                    now_ms,
                );
            }
            Err(err) => {
                let msg = err.to_string();
                let _ = self.service.commit_renew_inject_result(
                    work,
                    DeliveryOutcome::Unknown,
                    Some(&msg),
                    now_ms,
                );
            }
        }
    }

    fn drain_queued_deliveries(&mut self, now_ms: i64) {
        if let Ok(queued) = self.service.list_queued_deliveries(now_ms) {
            for item in queued {
                if self.active_deliveries.contains(&item.delivery_id)
                    || self.active_blocks.contains(&item.rex_block_id)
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

    fn dispatch_inbound_cancel(
        &mut self,
        client_id: u64,
        outer_req: &RpcRequest,
        cancel_req: &RpcRequest,
        peer_id: Option<PeerId>,
        peer_key: Option<&str>,
        now_ms: i64,
    ) {
        match self
            .service
            .prepare_cancel(&cancel_req.caller, &cancel_req.params, now_ms)
        {
            Ok(PreparedCancel {
                updated_json,
                delivery,
                socket_agent_id,
                pull_ask_id,
                notification_receipt,
                peer_delivery_id: _,
            }) => {
                let value = serde_json::json!({
                    "obligation": updated_json,
                    "notification_receipt": notification_receipt,
                    "outcome": "cancelled",
                });
                if let (Some(pid), Some(key)) = (peer_id, peer_key) {
                    self.service.record_inbound_cancel(pid, key, &value, now_ms);
                }
                self.send_client_result(client_id, outer_req, Ok(value));
                if let Some((item, recipient_name)) = delivery {
                    self.enqueue_delivery(DeliveryTask {
                        client_id: None,
                        req: None,
                        item,
                        recipient_name,
                        reply_mode: DeliveryReplyMode::Receipt,
                    });
                }
                if let Some(aid) = socket_agent_id {
                    self.push_socket_inbox(aid, now_ms);
                }
                if let Some(ask_id) = pull_ask_id {
                    self.wake_parked_reply_polls(ask_id);
                }
            }
            Err(err) => self.send_client_result(client_id, outer_req, Err(err)),
        }
    }

    fn build_peer_list(&self) -> Result<Value, ServiceError> {
        let local = self.service.local_host().ok();
        let peers = self.service.list_peers()?;
        let queued = self.service.peer_queued_delivery_counts()?;
        let enriched: Vec<Value> = peers
            .into_iter()
            .map(|peer| {
                let rt = self.peer_runtime.get(&peer.peer_id);
                let tunnel = match peer.transport {
                    PeerTransportKind::UnixSocket => "direct",
                    PeerTransportKind::RexForward => {
                        if self.peer_exec.tunnel_is_alive(peer.peer_id) {
                            "up"
                        } else {
                            "down"
                        }
                    }
                };
                let pair_state = if let Some(rt) = rt {
                    rt.pair_state
                } else if peer.remote_host_id.is_some() {
                    "paired"
                } else {
                    "pending"
                };
                let queued_deliveries = queued.get(&peer.peer_id).copied().unwrap_or(0);
                let mut val = serde_json::to_value(&peer).unwrap_or_else(|_| json!({}));
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("tunnel".into(), Value::String(tunnel.into()));
                    obj.insert("pair_state".into(), Value::String(pair_state.into()));
                    obj.insert("queued_deliveries".into(), json!(queued_deliveries));
                    if let Some(err) = rt.and_then(|r| r.last_error.as_deref()) {
                        obj.insert("last_error".into(), Value::String(err.to_owned()));
                    }
                }
                val
            })
            .collect();
        Ok(json!({
            "local": local,
            "peers": enriched,
        }))
    }

    fn ensure_rex_forward_tunnels(&mut self, now_ms: i64) {
        let Ok(peers) = self.service.list_peers() else {
            return;
        };
        for peer in peers {
            if peer.transport != PeerTransportKind::RexForward {
                continue;
            }
            if self.active_peers.contains(&peer.peer_id)
                || self.peer_exec.tunnel_is_alive(peer.peer_id)
            {
                continue;
            }
            let rt = self.peer_runtime.entry(peer.peer_id).or_default();
            if rt.probe_in_flight || now_ms < rt.next_probe_at_ms {
                continue;
            }
            rt.probe_in_flight = true;
            if rt.pair_state != "paired" {
                rt.pair_state = "pending";
            }
            self.submit_peer_hello(peer);
        }
    }

    fn submit_peer_hello(&mut self, peer: PeerRecord) {
        let job_id = self.alloc_peer_job_id();
        self.pending_peer_jobs
            .insert(job_id, PendingPeerJob::Hello { peer: peer.clone() });
        let rpc = if peer.transport == PeerTransportKind::RexForward
            && let Ok(local) = self.service.local_host()
        {
            RpcRequest {
                method: "peer.register".to_owned(),
                idempotency_key: None,
                caller: CallerContext::default(),
                params: serde_json::json!({
                    "origin": {
                        "host_id": local.host_id,
                        "host_label": local.host_label,
                    },
                    "reverse_socket": crate::peer::reverse_socket_for(&local.host_label),
                }),
            }
        } else {
            RpcRequest {
                method: "peer.hello".to_owned(),
                idempotency_key: None,
                caller: CallerContext::default(),
                params: Value::Object(serde_json::Map::new()),
            }
        };
        self.peer_exec.submit(PeerJob {
            job_id,
            peer,
            rpc,
            io_timeout: Duration::from_secs(10),
        });
    }

    fn drain_peer_deliveries(&mut self, now_ms: i64) {
        for (delivery_id, peer_id) in self.service.due_peer_deliveries(now_ms) {
            if self.active_peer_deliveries.contains(&delivery_id)
                || self.active_peers.contains(&peer_id)
            {
                continue;
            }
            let Ok(Some(job)) = self.service.claim_peer_delivery(delivery_id, now_ms) else {
                continue;
            };
            let rpc = CrestService::build_peer_rpc(&job);
            let peer = job.peer.clone();
            self.active_peer_deliveries.insert(delivery_id);
            self.active_peers.insert(peer_id);
            let job_id = self.alloc_peer_job_id();
            self.pending_peer_jobs
                .insert(job_id, PendingPeerJob::Delivery { job });
            self.peer_exec.submit(PeerJob {
                job_id,
                peer,
                rpc,
                io_timeout: Duration::from_secs(15),
            });
        }
    }

    #[allow(clippy::too_many_lines)]
    fn handle_peer_event(&mut self, ev: PeerEvent) {
        let Some(pending) = self.pending_peer_jobs.remove(&ev.job_id) else {
            return;
        };
        let now_ms = Store::now_ms();
        match pending {
            PendingPeerJob::Hello { peer } => {
                let rt = self.peer_runtime.entry(peer.peer_id).or_default();
                rt.probe_in_flight = false;
                match ev.result {
                    Ok(resp) if resp.ok => {
                        let learn_res = if let Some(host_id) = resp
                            .result
                            .as_ref()
                            .and_then(|r| r.get("host_id"))
                            .and_then(Value::as_str)
                        {
                            self.service
                                .learn_peer_host(&peer, host_id, now_ms)
                                .map(|_| ())
                        } else {
                            Ok(())
                        };
                        match learn_res {
                            Ok(()) => {
                                rt.pair_state = "paired";
                                rt.last_error = None;
                                rt.probe_attempts = 0;
                                rt.next_probe_at_ms = 0;
                            }
                            Err(err) => {
                                rt.pair_state = "failed";
                                rt.last_error = Some(err.to_string());
                                let step = (rt.probe_attempts as usize)
                                    .min(PEER_PROBE_BACKOFF_MS.len() - 1);
                                rt.next_probe_at_ms =
                                    now_ms.saturating_add(PEER_PROBE_BACKOFF_MS[step]);
                                rt.probe_attempts = rt.probe_attempts.saturating_add(1);
                            }
                        }
                    }
                    Ok(resp) => {
                        let msg = resp.error.map_or_else(
                            || "peer rejected handshake".to_owned(),
                            |e| format!("{}: {}", e.code, e.message),
                        );
                        rt.pair_state = "failed";
                        rt.last_error = Some(msg);
                        let step =
                            (rt.probe_attempts as usize).min(PEER_PROBE_BACKOFF_MS.len() - 1);
                        rt.next_probe_at_ms = now_ms.saturating_add(PEER_PROBE_BACKOFF_MS[step]);
                        rt.probe_attempts = rt.probe_attempts.saturating_add(1);
                    }
                    Err(err) => {
                        rt.pair_state = "failed";
                        rt.last_error = Some(err.to_string());
                        let step =
                            (rt.probe_attempts as usize).min(PEER_PROBE_BACKOFF_MS.len() - 1);
                        rt.next_probe_at_ms = now_ms.saturating_add(PEER_PROBE_BACKOFF_MS[step]);
                        rt.probe_attempts = rt.probe_attempts.saturating_add(1);
                    }
                }
            }
            PendingPeerJob::Delivery { job } => {
                self.active_peer_deliveries.remove(&job.delivery_id);
                self.active_peers.remove(&job.peer.peer_id);
                if matches!(&ev.result, Ok(resp) if resp.ok) {
                    let rt = self.peer_runtime.entry(job.peer.peer_id).or_default();
                    rt.pair_state = "paired";
                    rt.last_error = None;
                    rt.probe_attempts = 0;
                    rt.next_probe_at_ms = 0;
                }
                self.service.finish_peer_delivery(&job, &ev.result, now_ms);
                // Immediately dispatch the next queued delivery for this peer if ready.
                self.drain_peer_deliveries(now_ms);
            }
            PendingPeerJob::Who {
                client_id,
                req,
                host,
            } => {
                let res = match ev.result {
                    Ok(resp) if resp.ok => {
                        let mut val = resp.result.unwrap_or(Value::Null);
                        if let Some(agents) = val.get_mut("agents").and_then(Value::as_array_mut) {
                            for agent in agents {
                                if let Some(obj) = agent.as_object_mut() {
                                    obj.insert("host".into(), Value::String(host.clone()));
                                }
                            }
                        } else if let Some(obj) = val.as_object_mut() {
                            obj.insert("host".into(), Value::String(host));
                        }
                        Ok(val)
                    }
                    Ok(resp) => {
                        let msg = resp.error.map_or_else(
                            || format!("peer `{host}` rejected who"),
                            |e| format!("{}: {}", e.code, e.message),
                        );
                        Err(ServiceError::Invalid {
                            code: "peer_error",
                            message: msg,
                        })
                    }
                    Err(err) => Err(ServiceError::Invalid {
                        code: "peer_unreachable",
                        message: format!("peer `{host}` unreachable: {err}"),
                    }),
                };
                self.send_client_result(client_id, &req, res);
            }
            PendingPeerJob::Start {
                client_id,
                req,
                host,
                initial,
            } => {
                let res = match ev.result {
                    Ok(resp) if resp.ok => {
                        let mut val = resp.result.unwrap_or(Value::Null);
                        if let Some(obj) = val.as_object_mut() {
                            obj.insert("host".into(), Value::String(host.clone()));
                        }
                        if let Some(ref init) = initial
                            && let Some(remote_name) = val
                                .get("public_name")
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                        {
                            match self.service.finish_remote_start_initial(
                                &host,
                                &remote_name,
                                init,
                                now_ms,
                            ) {
                                Ok((_, receipt)) => {
                                    if let Some(obj) = val.as_object_mut() {
                                        obj.insert("initial_message".into(), receipt);
                                    }
                                    self.drain_peer_deliveries(now_ms);
                                }
                                Err(err) => {
                                    if let Some(obj) = val.as_object_mut() {
                                        obj.insert(
                                            "initial_message_error".into(),
                                            serde_json::json!({
                                                "code": err.code(),
                                                "message": err.to_string(),
                                            }),
                                        );
                                    }
                                }
                            }
                        }
                        Ok(val)
                    }
                    Ok(resp) => {
                        let msg = resp.error.map_or_else(
                            || format!("peer `{host}` rejected start"),
                            |e| format!("{}: {}", e.code, e.message),
                        );
                        Err(ServiceError::Invalid {
                            code: "peer_error",
                            message: msg,
                        })
                    }
                    Err(err) => Err(ServiceError::Invalid {
                        code: "peer_unreachable",
                        message: format!("peer `{host}` unreachable: {err}"),
                    }),
                };
                self.send_client_result(client_id, &req, res);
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
        let mut inbox_lines: Vec<(u64, AgentId, String)> = Vec::new();
        let mut buf = [0_u8; 8192];

        for client in &mut self.clients {
            match client.phase {
                ClientPhase::ReadingRequest => {
                    did_work |= poll_one_request_client(
                        client,
                        &mut buf,
                        drop_clients,
                        &mut ready_requests,
                    );
                }
                ClientPhase::InboxStream { agent_id } => {
                    did_work |= poll_one_inbox_client(
                        client,
                        agent_id,
                        &mut buf,
                        drop_clients,
                        &mut inbox_lines,
                    );
                }
                ClientPhase::WaitingResponse | ClientPhase::WritingThenClose => {}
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
        for (client_id, agent_id, line) in inbox_lines {
            did_work = true;
            self.process_inbox_stream_line(client_id, agent_id, &line);
        }
        did_work
    }

    fn process_inbox_stream_line(&mut self, client_id: u64, agent_id: AgentId, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let resp = match serde_json::from_str::<RpcRequest>(trimmed) {
            Ok(req) if self.wrong_database(&req) => Self::database_mismatch(),
            Ok(req) if req.method == "inbox_ack" || req.method == "inbox.ack" => {
                match serde_json::from_value::<InboxAckParams>(req.params) {
                    Ok(p) => {
                        let now_ms = Store::now_ms();
                        match self
                            .service
                            .ack_socket_delivery(agent_id, p.delivery_id, now_ms)
                        {
                            Ok(val) => {
                                if let Some(offered) =
                                    self.offered_socket_deliveries.get_mut(&client_id)
                                {
                                    offered.remove(&p.delivery_id);
                                }
                                RpcResponse::success(val)
                            }
                            Err(err) => RpcResponse::failure(err.code(), err.to_string()),
                        }
                    }
                    Err(err) => RpcResponse::failure("invalid_params", err.to_string()),
                }
            }
            Ok(req) => RpcResponse::failure(
                "unsupported_stream_method",
                format!(
                    "`{}` is not supported on an `inbox.claim` stream; use `inbox.ack`",
                    req.method
                ),
            ),
            Err(err) => RpcResponse::failure("malformed_request", err.to_string()),
        };
        if let Some(client) = self.clients.iter_mut().find(|c| c.id == client_id) {
            client.queue_stream_value(&resp);
        }
    }

    fn cleanup_dropped_clients(&mut self, drop_clients: &HashSet<u64>, now_ms: i64) {
        let mut closed_waiters = Vec::new();
        for client in &self.clients {
            if drop_clients.contains(&client.id) {
                self.offered_socket_deliveries.remove(&client.id);
                self.parked_reply_polls.remove(&client.id);
                if let ClientPhase::InboxStream { agent_id } = client.phase {
                    closed_waiters.push(agent_id);
                }
            }
        }
        self.clients.retain(|c| !drop_clients.contains(&c.id));
        for agent_id in closed_waiters {
            let still_connected = self
                .clients
                .iter()
                .any(|c| c.phase == (ClientPhase::InboxStream { agent_id }));
            if !still_connected {
                self.service.touch_waiter_contact(agent_id, now_ms);
            }
        }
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
                                client.write_buf.clear();
                                client.write_pos = 0;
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

fn poll_one_request_client(
    client: &mut ClientConn,
    buf: &mut [u8],
    drop_clients: &mut HashSet<u64>,
    ready_requests: &mut Vec<(u64, String)>,
) -> bool {
    if client.accepted_at.elapsed() >= CLIENT_READ_IDLE_TIMEOUT {
        drop_clients.insert(client.id);
        return false;
    }
    let mut did_work = false;
    loop {
        match client.stream.read(buf) {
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
    did_work
}

fn poll_one_inbox_client(
    client: &mut ClientConn,
    agent_id: AgentId,
    buf: &mut [u8],
    drop_clients: &mut HashSet<u64>,
    inbox_lines: &mut Vec<(u64, AgentId, String)>,
) -> bool {
    let mut did_work = false;
    loop {
        match client.stream.read(buf) {
            Ok(0) => {
                drop_clients.insert(client.id);
                break;
            }
            Ok(n) => {
                did_work = true;
                client.read_buf.extend_from_slice(&buf[..n]);
                if client.read_buf.len() > MAX_REQUEST_LINE_BYTES {
                    drop_clients.insert(client.id);
                    break;
                }
                while let Some(nl_pos) = client.read_buf.iter().position(|b| *b == b'\n') {
                    let line_bytes: Vec<u8> = client.read_buf.drain(..=nl_pos).collect();
                    inbox_lines.push((
                        client.id,
                        agent_id,
                        String::from_utf8_lossy(&line_bytes).into_owned(),
                    ));
                }
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
            Err(_) => {
                drop_clients.insert(client.id);
                break;
            }
        }
    }
    did_work
}

/// Hold a sibling lock for the lifetime of a daemon or a migration. Stable lock
/// files survive crashes and never need to be removed or interpreted as PIDs.
///
/// # Errors
///
/// Returns an error if another owner exists or the directory is inaccessible.
pub fn claim_path(path: &Path) -> Result<fs::File, DaemonError> {
    use std::os::unix::fs::OpenOptionsExt;
    if let Some(dir) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(dir)?;
    }
    let mut lock_path = path
        .canonicalize()
        .unwrap_or_else(|_| path.to_owned())
        .into_os_string();
    lock_path.push(".crestd.lock");
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .mode(0o600)
        .read(true)
        .write(true)
        .open(lock_path)?;
    file.try_lock().map_err(|error| match error {
        fs::TryLockError::WouldBlock => DaemonError::AlreadyRunning(path.display().to_string()),
        fs::TryLockError::Error(err) => DaemonError::Io(err),
    })?;
    Ok(file)
}

/// Run the foreground daemon loop until `shutdown` becomes true.
///
/// # Errors
///
/// Returns [`DaemonError`] if the store cannot open/recover or the socket cannot bind.
pub fn run(config: &DaemonConfig, shutdown: &Arc<AtomicBool>) -> Result<(), DaemonError> {
    // Recovery can turn in-flight work into unknown. Establish ownership before
    // opening the store, including when a second socket targets the same database.
    let _database_guard = claim_path(&config.db_path)?;
    let _socket_guard = claim_path(&config.socket_path)?;
    prepare_socket_path(&config.socket_path)?;
    let store = Store::open(&config.db_path)?;
    let rex = RexClient::new(&config.rex_socket_path, Duration::from_secs(5));
    let mut service = CrestService::new(store, config.observe_timeout);
    let default_label = default_host_label();
    let local_host = service.init_local_host(config.host_label.as_deref(), &default_label)?;
    if env::var_os("CREST_TEST_FAULT_SOCKET").is_some()
        || env::var("CREST_DISABLE_WORKSPACE_TRUST").ok().as_deref() == Some("1")
    {
        service.set_workspace_trust_enabled(false);
    }
    service.startup_recover()?;

    let listener = UnixListener::bind(&config.socket_path)?;
    listener.set_nonblocking(true)?;
    let convenience_links =
        ensure_convenience_socket_symlinks(&config.db_path, &config.socket_path);
    test_fault::pause("daemon_bound");

    let (wakeup_tx, wakeup_rx) = crate::wakeup::pipe()?;
    let auto_adopt_policy = config.auto_adopt_policy();
    let mut watch =
        crate::rex::watch::Watch::start(rex.clone(), auto_adopt_policy, Some(wakeup_tx.clone()));
    let tunnel_dir = config
        .socket_path
        .parent()
        .unwrap_or_else(|| Path::new("/tmp"))
        .join("peers");
    let peer_exec = PeerExec::spawn(
        tunnel_dir,
        config.socket_path.clone(),
        local_host.host_label,
        Some(wakeup_tx.clone()),
    );
    let exec = RexExec::spawn_with_wakeup(rex, Some(wakeup_tx));
    let mut state = DaemonState::new(service, exec, peer_exec, config);
    state.ensure_rex_forward_tunnels(Store::now_ms());
    state.request_tick_snapshot();
    let mut last_tick = Instant::now();
    let mut pollfds: Vec<libc::pollfd> = Vec::new();

    while !shutdown.load(Ordering::Relaxed) {
        wakeup_rx.drain();
        let mut drop_clients = HashSet::new();
        let mut did_work = state.accept_new_clients(&listener);
        did_work |= state.poll_client_reads(&mut drop_clients);

        while let Some(ev) = state.exec.try_recv() {
            did_work = true;
            state.handle_rex_event(ev);
        }

        while let Some(ev) = state.peer_exec.try_recv() {
            did_work = true;
            state.handle_peer_event(ev);
        }

        did_work |= state.process_due_timers();
        if !state.tick_snapshot_in_flight
            && let Some(refresh) = watch.take_refresh()
        {
            did_work = true;
            match refresh {
                crate::rex::watch::Refresh::Inventory => state.request_tick_snapshot(),
                crate::rex::watch::Refresh::Deliveries => {
                    let now_ms = Store::now_ms();
                    state.dispatch_due_renew_work(now_ms);
                    state.drain_queued_deliveries(now_ms);
                }
            }
        }

        if last_tick.elapsed() >= config.tick_interval {
            did_work = true;
            state.tick();
            last_tick = Instant::now();
        }

        did_work |= state.flush_client_writes(&mut drop_clients);

        if !drop_clients.is_empty() {
            did_work = true;
            state.cleanup_dropped_clients(&drop_clients, Store::now_ms());
        }

        if !did_work && !shutdown.load(Ordering::Relaxed) {
            poll_wait(
                &listener,
                &wakeup_rx,
                &state,
                &watch,
                last_tick,
                config.tick_interval,
                &mut pollfds,
            );
        }
    }

    let _ = fs::remove_file(&config.socket_path);
    for link in convenience_links {
        remove_symlink_if_pointing_to(&link, &config.socket_path);
    }
    Ok(())
}

fn poll_wait(
    listener: &UnixListener,
    wakeup_rx: &crate::wakeup::WakeupReceiver,
    state: &DaemonState,
    watch: &crate::rex::watch::Watch,
    last_tick: Instant,
    tick_interval: Duration,
    pollfds: &mut Vec<libc::pollfd>,
) {
    pollfds.clear();
    pollfds.push(libc::pollfd {
        fd: listener.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    });
    pollfds.push(libc::pollfd {
        fd: wakeup_rx.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    });
    for client in &state.clients {
        let mut events: i16 = 0;
        if matches!(
            client.phase,
            ClientPhase::ReadingRequest | ClientPhase::InboxStream { .. }
        ) {
            events |= libc::POLLIN;
        }
        if client.write_pos < client.write_buf.len() {
            events |= libc::POLLOUT;
        }
        if events != 0 {
            pollfds.push(libc::pollfd {
                fd: client.stream.as_raw_fd(),
                events,
                revents: 0,
            });
        }
    }

    let now = Instant::now();
    let mut earliest = (last_tick + tick_interval).min(now + Duration::from_millis(100));
    for timer in &state.timers {
        let at = match timer {
            DaemonTimer::ReadyPoll { at, .. }
            | DaemonTimer::StartSettle { at, .. }
            | DaemonTimer::ClearSettle { at, .. } => *at,
        };
        if at < earliest {
            earliest = at;
        }
    }
    for parked in state.parked_reply_polls.values() {
        if parked.deadline < earliest {
            earliest = parked.deadline;
        }
    }
    for client in &state.clients {
        if client.phase == ClientPhase::ReadingRequest {
            let idle_deadline = client.accepted_at + CLIENT_READ_IDLE_TIMEOUT;
            if idle_deadline < earliest {
                earliest = idle_deadline;
            }
        }
    }
    if !state.tick_snapshot_in_flight
        && let Some(refresh_at) = watch.next_refresh_at()
        && refresh_at < earliest
    {
        earliest = refresh_at;
    }

    let wait = earliest.saturating_duration_since(now);
    let mut timeout_ms = i32::try_from(wait.as_millis()).unwrap_or(i32::MAX);
    if !wait.is_zero() && timeout_ms == 0 {
        timeout_ms = 1;
    }
    let nfds = libc::nfds_t::try_from(pollfds.len()).unwrap_or(libc::nfds_t::MAX);
    // SAFETY: `pollfds` is valid for `nfds` elements for the duration of `poll(2)`.
    let _ = unsafe { libc::poll(pollfds.as_mut_ptr(), nfds, timeout_ms) };
}

fn default_host_label() -> String {
    let mut buf = [0_u8; 256];
    // SAFETY: `buf` is valid for `buf.len()` writable bytes.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc == 0 {
        let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Ok(raw) = std::str::from_utf8(&buf[..nul]) {
            let short = raw.split('.').next().unwrap_or(raw);
            if let Some(clean) = sanitize_crest_name(short) {
                return clean;
            }
        }
    }
    "local".to_owned()
}

fn ensure_convenience_socket_symlinks(db_path: &Path, socket_path: &Path) -> Vec<PathBuf> {
    let lookup = |key: &str| {
        if matches!(key, "CREST_SOCKET_PATH" | "CREST_DB_PATH") {
            return None;
        }
        env::var(key).ok().filter(|v| !v.trim().is_empty())
    };
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    let uid = unsafe { libc::geteuid() };
    let defaults = crate::paths::CrestPaths::resolve_with(&lookup, uid, cfg!(target_os = "macos"));
    let state_socket = defaults.db_path.parent().map(|dir| dir.join("crest.sock"));
    ensure_convenience_socket_symlinks_with(
        db_path,
        socket_path,
        &defaults.socket_path,
        state_socket.as_deref(),
    )
}

fn ensure_convenience_socket_symlinks_with(
    db_path: &Path,
    socket_path: &Path,
    default_socket_path: &Path,
    state_socket_path: Option<&Path>,
) -> Vec<PathBuf> {
    let mut created = Vec::new();
    let target = std::path::absolute(socket_path).unwrap_or_else(|_| socket_path.to_path_buf());
    let default_abs = std::path::absolute(default_socket_path)
        .unwrap_or_else(|_| default_socket_path.to_path_buf());
    if let Some(db_dir) = db_path.parent()
        && !db_dir.as_os_str().is_empty()
    {
        let db_link = db_dir.join("crest.sock");
        if let Some(link) = ensure_single_symlink(&db_link, &target) {
            created.push(link);
        }
    }
    if target == default_abs
        && let Some(state_link) = state_socket_path
    {
        let state_abs =
            std::path::absolute(state_link).unwrap_or_else(|_| state_link.to_path_buf());
        let already_managed = created
            .iter()
            .any(|p| std::path::absolute(p).unwrap_or_else(|_| p.clone()) == state_abs);
        if !already_managed && state_abs != target {
            if let Some(parent) = state_link.parent()
                && !parent.as_os_str().is_empty()
            {
                let _ = fs::create_dir_all(parent);
            }
            if let Some(link) = ensure_single_symlink(state_link, &target) {
                created.push(link);
            }
        }
    }
    created
}

fn ensure_single_symlink(link: &Path, target: &Path) -> Option<PathBuf> {
    let link_abs = std::path::absolute(link).unwrap_or_else(|_| link.to_path_buf());
    if link_abs == target {
        return None;
    }
    match fs::symlink_metadata(link) {
        Ok(meta) if meta.file_type().is_symlink() => {
            if fs::read_link(link).ok().as_deref() == Some(target) {
                return Some(link.to_path_buf());
            }
            let _ = fs::remove_file(link);
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Ok(_) | Err(_) => return None,
    }
    std::os::unix::fs::symlink(target, link).ok()?;
    Some(link.to_path_buf())
}

fn remove_symlink_if_pointing_to(link: &Path, socket_path: &Path) {
    let target = std::path::absolute(socket_path).unwrap_or_else(|_| socket_path.to_path_buf());
    if fs::symlink_metadata(link).is_ok_and(|m| m.file_type().is_symlink())
        && fs::read_link(link).ok().as_ref() == Some(&target)
    {
        let _ = fs::remove_file(link);
    }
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
    match fs::symlink_metadata(socket_path) {
        Ok(meta) if meta.file_type().is_socket() => match UnixStream::connect(socket_path) {
            Ok(_) => {
                return Err(DaemonError::AlreadyRunning(
                    socket_path.display().to_string(),
                ));
            }
            Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => {
                fs::remove_file(socket_path)?;
            }
            Err(err) => return Err(err.into()),
        },
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} is not a Unix socket", socket_path.display()),
            )
            .into());
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => (),
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::ensure_convenience_socket_symlinks_with;

    #[test]
    fn convenience_symlinks_include_state_dir_only_for_default_socket() {
        let dir = tempfile::tempdir().unwrap();
        let db_dir = dir.path().join("custom-db");
        fs::create_dir_all(&db_dir).unwrap();
        let db_path = db_dir.join("crest.sqlite3");
        let default_sock = dir.path().join("runtime/crest/crest.sock");
        let state_sock = dir.path().join("state/crest/crest.sock");
        let custom_sock = dir.path().join("other/crest.sock");

        // Custom socket: only <db_dir>/crest.sock is created; state dir is untouched.
        let custom_links = ensure_convenience_socket_symlinks_with(
            &db_path,
            &custom_sock,
            &default_sock,
            Some(&state_sock),
        );
        assert_eq!(custom_links, vec![db_dir.join("crest.sock")]);
        assert!(!state_sock.exists());

        // Default socket: both <db_dir>/crest.sock and state/crest/crest.sock point to it.
        let default_links = ensure_convenience_socket_symlinks_with(
            &db_path,
            &default_sock,
            &default_sock,
            Some(&state_sock),
        );
        assert_eq!(
            default_links,
            vec![db_dir.join("crest.sock"), state_sock.clone()]
        );
        assert_eq!(fs::read_link(&state_sock).unwrap(), default_sock);
        assert_eq!(
            fs::read_link(db_dir.join("crest.sock")).unwrap(),
            default_sock
        );
    }
}
