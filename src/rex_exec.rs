//! Off-thread Rex WebSocket I/O so the daemon loop never blocks on slow RPCs.

use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::rex::{
    ForegroundProcessCheck, OscStatusObservation, PromptInjectionResult, RexClient, RexConnection,
    RexError, RexSnapshot, TerminalLaunch,
};
use crate::wakeup::WakeupSender;

/// Default worker threads serving Rex lanes concurrently.
const DEFAULT_WORKERS: usize = 4;

/// Maximum idle age for reusing an `event_scope = "all"` observation connection.
const OBSERVE_IDLE_TTL: Duration = Duration::from_secs(5);

/// One unit of Rex work executed off the daemon main loop. FIFO within a [`Lane`].
#[derive(Debug)]
pub enum RexJob {
    /// Full live Rex snapshot (`session.bootstrap` + `session.list_blocks` + block details).
    Snapshot { job_id: u64 },
    /// Spawn a terminal block via `session.new_split`, `session.new_window`, or `session.new_block`.
    SpawnTerminal { job_id: u64, launch: TerminalLaunch },
    /// Update a block's display label via `session.set_block_label`.
    SetBlockLabel {
        job_id: u64,
        session_id: String,
        block_id: String,
        label: String,
        window_label: Option<String>,
        replaceable_window_labels: Vec<String>,
        only_if_block_label: Option<String>,
        with_faults: bool,
    },
    /// Close a Rex block via `block.close`.
    CloseBlock {
        job_id: u64,
        guard: Option<crate::rex::RetireGuard>,
        session_id: String,
        block_id: String,
    },
    /// Query `program_status` (and shell-hosted bound PID when set) before committing prompt submission.
    CheckBlockStatus {
        job_id: u64,
        session_id: String,
        block_id: String,
        expected_foreground_pid: Option<i64>,
        allow_agy_passive_artifact: bool,
    },
    /// Poll `program_status` once for non-blocking `start --wait-ready`.
    WaitReadyStep {
        job_id: u64,
        session_id: String,
        block_id: String,
    },
    /// Inject one atomic paste and Enter and observe the target's status.
    InjectPrompt {
        job_id: u64,
        session_id: String,
        block_id: String,
        text: String,
        observe_timeout: Duration,
        expected_foreground_pid: Option<i64>,
        allow_agy_passive_artifact: bool,
    },
    /// Submit a backend clear command with time for the slash menu to settle.
    ClearBlock {
        job_id: u64,
        session_id: String,
        block_id: String,
        command: String,
        expected_foreground_pid: Option<i64>,
    },
}

/// Successful payload produced by a [`RexJob`].
#[derive(Debug, Clone)]
pub enum RexJobResult {
    Snapshot(RexSnapshot),
    Spawned { block_id: String },
    ProgramStatus(Option<OscStatusObservation>),
    ForegroundBusy,
    TargetProcessExited { pid: i64 },
    Prompt(PromptInjectionResult),
    Unit,
}

/// Completion event emitted back to the daemon main loop.
#[derive(Debug)]
pub struct RexEvent {
    pub job_id: u64,
    pub result: Result<RexJobResult, RexError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Lane {
    Snapshot,
    Session(String),
    Block(String),
}

/// Bind before enqueuing. A queued write must never follow a server restart.
struct Work {
    job: RexJob,
    instance: Option<String>,
}

/// Bounded thread pool executing Rex requests off the daemon accept/tick thread.
pub struct RexExec {
    job_tx: Option<Sender<Work>>,
    event_rx: Receiver<RexEvent>,
    queued: HashMap<Lane, VecDeque<Work>>,
    in_flight: HashMap<Lane, u64>,
    coalesced: HashMap<u64, Vec<u64>>,
    pending_events: VecDeque<RexEvent>,
    workers: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for RexExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RexExec")
            .field("queued_lanes", &self.queued.len())
            .field("in_flight", &self.in_flight.len())
            .finish_non_exhaustive()
    }
}

impl Drop for RexExec {
    fn drop(&mut self) {
        self.job_tx.take();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl RexExec {
    /// Spawn the default Rex worker pool.
    #[must_use]
    pub fn spawn(client: RexClient) -> Self {
        Self::spawn_workers_with_wakeup(client, DEFAULT_WORKERS, None)
    }

    /// Spawn the default Rex worker pool with a daemon wakeup handle.
    #[must_use]
    pub(crate) fn spawn_with_wakeup(client: RexClient, wakeup: Option<WakeupSender>) -> Self {
        Self::spawn_workers_with_wakeup(client, DEFAULT_WORKERS, wakeup)
    }

    /// Spawn `workers` worker threads (at least 1).
    #[must_use]
    pub fn spawn_workers(client: RexClient, workers: usize) -> Self {
        Self::spawn_workers_with_wakeup(client, workers, None)
    }

    /// Spawn `workers` worker threads (at least 1) with an optional daemon wakeup handle.
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub(crate) fn spawn_workers_with_wakeup(
        client: RexClient,
        workers: usize,
        wakeup: Option<WakeupSender>,
    ) -> Self {
        let workers = workers.max(1);
        let (job_tx, job_rx) = mpsc::channel();
        let (event_tx, event_rx) = mpsc::channel();
        let job_rx = Arc::new(Mutex::new(job_rx));
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let client = client.clone();
            let event_tx = event_tx.clone();
            let job_rx = Arc::clone(&job_rx);
            let wakeup = wakeup.clone();
            handles.push(thread::spawn(move || {
                worker_loop(&client, &job_rx, &event_tx, wakeup.as_ref());
            }));
        }
        Self {
            job_tx: Some(job_tx),
            event_rx,
            queued: HashMap::new(),
            in_flight: HashMap::new(),
            coalesced: HashMap::new(),
            pending_events: VecDeque::new(),
            workers: handles,
        }
    }

    pub fn submit_snapshot(&mut self, job_id: u64) {
        self.enqueue(Work {
            job: RexJob::Snapshot { job_id },
            instance: None,
        });
    }

    pub(crate) fn submit_bound(&mut self, job: RexJob, instance: Result<String, RexError>) {
        match instance {
            Ok(id) => self.enqueue(Work {
                job,
                instance: Some(id),
            }),
            Err(e) => self.pending_events.push_back(RexEvent {
                job_id: job_id_of(&job),
                result: Err(e),
            }),
        }
    }

    /// Queue `job` behind any active work on its lane, or dispatch immediately.
    ///
    /// Never coalesces into an already in-flight `Snapshot`; only coalesces
    /// into a `Snapshot` still waiting in the lane queue.
    fn enqueue(&mut self, work: Work) {
        let job = &work.job;
        let lane = lane_for(job);
        if let Some(queue) = self.queued.get_mut(&lane) {
            if let Some(leader) = coalescing_leader(queue, job) {
                self.coalesced
                    .entry(leader)
                    .or_default()
                    .push(job_id_of(job));
                return;
            }
            queue.push_back(work);
            return;
        }
        if self.in_flight.contains_key(&lane) {
            self.queued.entry(lane).or_default().push_back(work);
            return;
        }
        self.dispatch(lane, work);
    }

    /// Non-blocking poll for the next completed [`RexEvent`].
    pub fn try_recv(&mut self) -> Option<RexEvent> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Some(ev);
        }
        match self.event_rx.try_recv() {
            Ok(ev) => {
                if let Some(followers) = self.coalesced.remove(&ev.job_id) {
                    for follower in followers {
                        self.pending_events.push_back(RexEvent {
                            job_id: follower,
                            result: ev.result.clone(),
                        });
                    }
                }
                let lane = self
                    .in_flight
                    .iter()
                    .find_map(|(lane, id)| (*id == ev.job_id).then(|| lane.clone()));
                if let Some(lane) = lane {
                    self.in_flight.remove(&lane);
                    if let Some(queue) = self.queued.get_mut(&lane)
                        && let Some(next) = queue.pop_front()
                    {
                        if queue.is_empty() {
                            self.queued.remove(&lane);
                        }
                        self.dispatch(lane, next);
                    }
                }
                Some(ev)
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => None,
        }
    }

    fn dispatch(&mut self, lane: Lane, work: Work) {
        let job_id = job_id_of(&work.job);
        self.in_flight.insert(lane, job_id);
        if let Some(tx) = &self.job_tx {
            let _ = tx.send(work);
        }
    }
}

const fn job_id_of(job: &RexJob) -> u64 {
    match job {
        RexJob::Snapshot { job_id }
        | RexJob::SpawnTerminal { job_id, .. }
        | RexJob::SetBlockLabel { job_id, .. }
        | RexJob::CloseBlock { job_id, .. }
        | RexJob::CheckBlockStatus { job_id, .. }
        | RexJob::WaitReadyStep { job_id, .. }
        | RexJob::InjectPrompt { job_id, .. }
        | RexJob::ClearBlock { job_id, .. } => *job_id,
    }
}

fn lane_for(job: &RexJob) -> Lane {
    match job {
        RexJob::Snapshot { .. } => Lane::Snapshot,
        RexJob::SpawnTerminal { launch, .. } => Lane::Session(launch.session_id.clone()),
        RexJob::SetBlockLabel { block_id, .. }
        | RexJob::CloseBlock { block_id, .. }
        | RexJob::CheckBlockStatus { block_id, .. }
        | RexJob::WaitReadyStep { block_id, .. }
        | RexJob::InjectPrompt { block_id, .. }
        | RexJob::ClearBlock { block_id, .. } => Lane::Block(block_id.clone()),
    }
}

fn coalescing_leader(queue: &VecDeque<Work>, job: &RexJob) -> Option<u64> {
    if !matches!(job, RexJob::Snapshot { .. }) {
        return None;
    }
    queue.iter().find_map(|queued| match &queued.job {
        RexJob::Snapshot { job_id } => Some(*job_id),
        _ => None,
    })
}

#[derive(Default)]
struct WorkerConns {
    session: Option<RexConnection>,
    observe: Option<(RexConnection, Instant)>,
}

impl WorkerConns {
    fn take_session(&mut self) -> Option<RexConnection> {
        let mut conn = self.session.take()?;
        if conn.is_alive() {
            conn.clear_buffered_events();
            Some(conn)
        } else {
            None
        }
    }

    fn put_session(&mut self, conn: RexConnection) {
        self.session = Some(conn);
    }

    fn take_observe(&mut self) -> Option<RexConnection> {
        let (mut conn, last_used) = self.observe.take()?;
        if last_used.elapsed() <= OBSERVE_IDLE_TTL && conn.is_alive() {
            conn.clear_buffered_events();
            Some(conn)
        } else {
            None
        }
    }

    fn put_observe(&mut self, conn: RexConnection) {
        self.observe = Some((conn, Instant::now()));
    }
}

fn worker_loop(
    client: &RexClient,
    job_rx: &Mutex<Receiver<Work>>,
    event_tx: &Sender<RexEvent>,
    wakeup: Option<&WakeupSender>,
) {
    let mut conns = WorkerConns::default();
    loop {
        let job = {
            let guard = job_rx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.recv() {
                Ok(job) => job,
                Err(_) => return,
            }
        };
        let job_id = job_id_of(&job.job);
        let result = execute_job(client, &mut conns, job);
        let _ = event_tx.send(RexEvent { job_id, result });
        if let Some(w) = wakeup {
            w.wake();
        }
    }
}

const fn is_read_only_job(job: &RexJob) -> bool {
    matches!(
        job,
        RexJob::Snapshot { .. } | RexJob::CheckBlockStatus { .. } | RexJob::WaitReadyStep { .. }
    )
}

fn check_expected_instance(conn: &RexConnection, expected: &str) -> Result<(), RexError> {
    if expected != conn.instance_id() {
        return Err(RexError::Rejected {
            method: "session.bootstrap".into(),
            code: "rex_restarted".into(),
            status: 409,
            message: "Rex restarted. Inspect 'crest who --refresh' and adopt the intended running program again.".into(),
        });
    }
    Ok(())
}

fn execute_job(
    client: &RexClient,
    conns: &mut WorkerConns,
    work: Work,
) -> Result<RexJobResult, RexError> {
    let job = work.job;
    if matches!(job, RexJob::Snapshot { .. }) {
        if let Some(mut conn) = conns.take_session() {
            match conn.snapshot() {
                Ok(snap) => {
                    conns.put_session(conn);
                    return Ok(RexJobResult::Snapshot(snap));
                }
                Err(RexError::Unavailable(_)) => {}
                Err(err) => return Err(err),
            }
        }
        let mut conn = client.open_session()?;
        let snap = conn.snapshot()?;
        conns.put_session(conn);
        return Ok(RexJobResult::Snapshot(snap));
    }

    let instance = work
        .instance
        .ok_or_else(|| RexError::Unavailable("missing bound Rex instance".into()))?;
    let observe =
        matches!(&job, RexJob::InjectPrompt { observe_timeout, .. } if !observe_timeout.is_zero());
    let guarded_close = matches!(job, RexJob::CloseBlock { guard: Some(_), .. });

    let map_conn_err = |error: RexError| {
        if guarded_close {
            crate::rex::RetireGuard::refused(&error.to_string())
        } else {
            error
        }
    };

    let cached = if observe {
        conns.take_observe()
    } else {
        conns.take_session()
    };

    let (mut conn, reused) = if let Some(conn) = cached {
        check_expected_instance(&conn, &instance).map_err(map_conn_err)?;
        (conn, true)
    } else {
        let conn = client
            .for_instance(&instance, observe)
            .map_err(map_conn_err)?;
        (conn, false)
    };

    let res = run_bound_job(&mut conn, &job);
    if reused && is_read_only_job(&job) && matches!(res, Err(RexError::Unavailable(_))) {
        drop(conn);
        let mut fresh = client
            .for_instance(&instance, observe)
            .map_err(map_conn_err)?;
        let retry = run_bound_job(&mut fresh, &job);
        if !matches!(
            retry,
            Err(RexError::Unavailable(_) | RexError::Malformed(_))
        ) {
            if observe {
                conns.put_observe(fresh);
            } else {
                conns.put_session(fresh);
            }
        }
        return retry;
    }

    if !matches!(res, Err(RexError::Unavailable(_) | RexError::Malformed(_))) {
        if observe {
            conns.put_observe(conn);
        } else {
            conns.put_session(conn);
        }
    }
    res
}

fn run_bound_job(conn: &mut RexConnection, job: &RexJob) -> Result<RexJobResult, RexError> {
    match job {
        RexJob::Snapshot { .. } => unreachable!(),
        RexJob::SpawnTerminal { launch, .. } => {
            let block_id = conn.spawn_terminal(launch)?;
            Ok(RexJobResult::Spawned { block_id })
        }
        RexJob::SetBlockLabel {
            session_id,
            block_id,
            label,
            window_label,
            replaceable_window_labels,
            only_if_block_label,
            with_faults,
            ..
        } => {
            if let Some(expected_alias) = only_if_block_label {
                conn.set_block_label_if_matches(
                    session_id,
                    block_id,
                    label,
                    window_label.as_deref(),
                    replaceable_window_labels,
                    expected_alias,
                )?;
            } else {
                conn.set_block_label_with_faults(
                    session_id,
                    block_id,
                    label,
                    window_label.as_deref(),
                    replaceable_window_labels,
                    *with_faults,
                )?;
            }
            Ok(RexJobResult::Unit)
        }
        RexJob::CloseBlock {
            session_id,
            block_id,
            guard,
            ..
        } => {
            if let Some(guard) = guard {
                conn.check_retire_guard(session_id, block_id, guard)?;
            }
            conn.close_block(session_id, block_id)?;
            Ok(RexJobResult::Unit)
        }
        RexJob::CheckBlockStatus {
            session_id,
            block_id,
            expected_foreground_pid,
            allow_agy_passive_artifact,
            ..
        } => execute_check_block_status(
            conn,
            session_id,
            block_id,
            *expected_foreground_pid,
            *allow_agy_passive_artifact,
        ),
        RexJob::WaitReadyStep {
            session_id,
            block_id,
            ..
        } => execute_program_status(conn, session_id, block_id),
        RexJob::InjectPrompt {
            session_id,
            block_id,
            text,
            observe_timeout,
            expected_foreground_pid,
            allow_agy_passive_artifact,
            ..
        } => conn
            .inject_prompt(
                session_id,
                block_id,
                text,
                *observe_timeout,
                *expected_foreground_pid,
                *allow_agy_passive_artifact,
            )
            .map(RexJobResult::Prompt),
        RexJob::ClearBlock {
            session_id,
            block_id,
            command,
            expected_foreground_pid,
            ..
        } => conn
            .clear_block(session_id, block_id, command, *expected_foreground_pid)
            .map(RexJobResult::Prompt),
    }
}

fn execute_check_block_status(
    conn: &mut RexConnection,
    session_id: &str,
    block_id: &str,
    expected_foreground_pid: Option<i64>,
    allow_agy_passive_artifact: bool,
) -> Result<RexJobResult, RexError> {
    let (check, obs) = conn.check_delivery_block_status(
        session_id,
        block_id,
        expected_foreground_pid,
        allow_agy_passive_artifact,
    )?;
    match check {
        ForegroundProcessCheck::Active => Ok(RexJobResult::ProgramStatus(obs)),
        ForegroundProcessCheck::BusyChild => Ok(RexJobResult::ForegroundBusy),
        ForegroundProcessCheck::Exited => Ok(RexJobResult::TargetProcessExited {
            pid: expected_foreground_pid.unwrap_or(0),
        }),
    }
}

fn execute_program_status(
    conn: &mut crate::rex::RexConnection,
    session_id: &str,
    block_id: &str,
) -> Result<RexJobResult, RexError> {
    let val = conn.block_method(session_id, block_id, "program_status")?;
    if !val["records"].is_array() {
        return Err(RexError::Malformed("program_status missing records".into()));
    }
    Ok(RexJobResult::ProgramStatus(
        crate::rex::parse_root_program_status(&val),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Instant;
    use tungstenite::Message;

    fn start_counting_rex_server(
        socket_path: &std::path::Path,
        delay: Duration,
    ) -> (Arc<AtomicUsize>, Arc<AtomicBool>, JoinHandle<()>) {
        let listener = UnixListener::bind(socket_path).expect("bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let count = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let count_bg = Arc::clone(&count);
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut clients = Vec::new();
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(50)));
                        let c = Arc::clone(&count_bg);
                        let s = Arc::clone(&stop_bg);
                        clients.push(thread::spawn(move || {
                            #[allow(clippy::result_large_err, clippy::unnecessary_wraps)]
                            fn accept_cb(
                                _: &tungstenite::handshake::server::Request,
                                mut resp: tungstenite::handshake::server::Response,
                            ) -> Result<
                                tungstenite::handshake::server::Response,
                                tungstenite::handshake::server::ErrorResponse,
                            > {
                                resp.headers_mut().insert(
                                    "Sec-WebSocket-Protocol",
                                    "rex.control.v1".parse().expect("hdr"),
                                );
                                Ok(resp)
                            }
                            let mut ws = tungstenite::accept_hdr(stream, accept_cb).expect("ws");
                            let _ = ws.read(); // hello
                            let welcome = serde_json::json!({
                                "type": "welcome",
                                "protocol": "rex.control.v1",
                                "api_revision": 37,
                            });
                            let _ = ws.send(Message::Text(welcome.to_string().into()));
                            while !s.load(Ordering::Relaxed) {
                                match ws.read() {
                                    Ok(Message::Text(txt)) => {
                                        let req: serde_json::Value =
                                            serde_json::from_str(txt.as_ref()).expect("json");
                                        let id = req["id"].as_str().unwrap_or("1");
                                        let method = req["method"].as_str().unwrap_or("");
                                        if method == "session.bootstrap" || method == "session.list"
                                        {
                                            c.fetch_add(1, Ordering::SeqCst);
                                            if !delay.is_zero() {
                                                thread::sleep(delay);
                                            }
                                            let payload = if method == "session.bootstrap" {
                                                serde_json::json!({
                                                    "server_status": {"instance_id": "test"},
                                                    "attach_all": {"sessions": []}
                                                })
                                            } else {
                                                serde_json::json!({ "sessions": [] })
                                            };
                                            let resp = serde_json::json!({
                                                "type": "response",
                                                "id": id,
                                                "seq": 0,
                                                "payload": payload,
                                            });
                                            let _ = ws.send(Message::Text(resp.to_string().into()));
                                        }
                                    }
                                    Err(tungstenite::Error::Io(ref e))
                                        if matches!(
                                            e.kind(),
                                            std::io::ErrorKind::WouldBlock
                                                | std::io::ErrorKind::TimedOut
                                        ) => {}
                                    _ => break,
                                }
                            }
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for h in clients {
                let _ = h.join();
            }
        });
        (count, stop, handle)
    }

    fn drain_n(exec: &mut RexExec, n: usize, timeout: Duration) -> Vec<RexEvent> {
        let mut out = Vec::new();
        let deadline = Instant::now() + timeout;
        while out.len() < n && Instant::now() < deadline {
            if let Some(ev) = exec.try_recv() {
                out.push(ev);
            } else {
                thread::sleep(Duration::from_millis(5));
            }
        }
        out
    }

    #[test]
    fn queued_snapshots_coalesce_while_in_flight_snapshot_is_not_joined() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("rex.sock");
        let (count, stop, server_handle) =
            start_counting_rex_server(&sock, Duration::from_millis(70));

        let mut exec = RexExec::spawn_workers(RexClient::new(&sock, Duration::from_secs(2)), 1);
        // Job 1 starts immediately (in_flight).
        exec.submit_snapshot(1);
        thread::sleep(Duration::from_millis(15));
        // Jobs 2 and 3 arrive while job 1 is in_flight: job 2 queues, job 3 coalesces into job 2.
        exec.submit_snapshot(2);
        exec.submit_snapshot(3);

        let events = drain_n(&mut exec, 3, Duration::from_secs(3));
        assert_eq!(events.len(), 3);
        assert!(events.iter().all(|e| e.result.is_ok()));
        assert_eq!(
            count.load(Ordering::SeqCst),
            2,
            "in-flight snapshot must not be joined; queued snapshots coalesce"
        );
        drop(exec);
        stop.store(true, Ordering::Relaxed);
        let _ = server_handle.join();
    }

    #[test]
    fn worker_reuses_session_connection_and_rejects_mismatched_instance() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("rex.sock");
        let listener = UnixListener::bind(&sock).expect("bind");
        let bootstrap_count = Arc::new(AtomicUsize::new(0));
        let boot_bg = Arc::clone(&bootstrap_count);

        let server = thread::spawn(move || {
            #[allow(clippy::result_large_err, clippy::unnecessary_wraps)]
            fn accept_cb(
                _: &tungstenite::handshake::server::Request,
                mut resp: tungstenite::handshake::server::Response,
            ) -> Result<
                tungstenite::handshake::server::Response,
                tungstenite::handshake::server::ErrorResponse,
            > {
                resp.headers_mut().insert(
                    "Sec-WebSocket-Protocol",
                    "rex.control.v1".parse().expect("hdr"),
                );
                Ok(resp)
            }
            let Ok((stream, _)) = listener.accept() else {
                return;
            };
            let mut ws = tungstenite::accept_hdr(stream, accept_cb).expect("ws");
            let _ = ws.read(); // hello
            let welcome = serde_json::json!({
                "type": "welcome",
                "protocol": "rex.control.v1",
                "api_revision": 37,
            });
            let _ = ws.send(Message::Text(welcome.to_string().into()));
            while let Ok(Message::Text(txt)) = ws.read() {
                let req: serde_json::Value = serde_json::from_str(txt.as_ref()).expect("json");
                let id = req["id"].as_str().unwrap_or("1");
                let payload = match req["method"].as_str() {
                    Some("session.bootstrap") => {
                        boot_bg.fetch_add(1, Ordering::SeqCst);
                        serde_json::json!({
                            "server_status": { "instance_id": "inst-1" },
                            "attach_all": { "sessions": [] }
                        })
                    }
                    Some("session.list") => serde_json::json!({ "sessions": [] }),
                    Some("block.method") => serde_json::json!({ "records": [] }),
                    _ => serde_json::json!({}),
                };
                let resp = serde_json::json!({
                    "type": "response",
                    "id": id,
                    "seq": 1,
                    "payload": payload,
                });
                let _ = ws.send(Message::Text(resp.to_string().into()));
            }
        });

        let mut exec = RexExec::spawn_workers(RexClient::new(&sock, Duration::from_secs(2)), 1);
        exec.submit_snapshot(1);
        exec.submit_bound(
            RexJob::CheckBlockStatus {
                job_id: 2,
                session_id: "session:1".into(),
                block_id: "block:1".into(),
                expected_foreground_pid: None,
                allow_agy_passive_artifact: false,
            },
            Ok("inst-1".into()),
        );
        exec.submit_bound(
            RexJob::CheckBlockStatus {
                job_id: 3,
                session_id: "session:1".into(),
                block_id: "block:1".into(),
                expected_foreground_pid: None,
                allow_agy_passive_artifact: false,
            },
            Ok("inst-2".into()),
        );

        let events = drain_n(&mut exec, 3, Duration::from_secs(3));
        assert_eq!(events.len(), 3);
        assert_eq!(
            bootstrap_count.load(Ordering::SeqCst),
            1,
            "single worker should reuse one session connection across jobs"
        );
        assert!(events[0].result.is_ok());
        assert!(events[1].result.is_ok());
        assert!(matches!(
            &events[2].result,
            Err(RexError::Rejected { code, .. }) if code == "rex_restarted"
        ));
        drop(exec);
        let _ = server.join();
    }
}
