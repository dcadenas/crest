//! Peer transport: reaching another host's `crestd` without blocking the daemon loop.
//!
//! A peer is another host's Crest daemon. Requests are single NDJSON lines on that
//! daemon's Unix socket, the same protocol the `crest` CLI speaks. The socket is
//! reached either directly (`unix_socket`) or through a tunnel that Rex builds
//! with `rex forward` (`rex_forward`), so Rex supplies the network path, auth and
//! encryption (SSH, Tailscale, pairing, or any Rex network plugin).

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::domain::{PeerId, PeerTransportKind};
use crate::service::{RpcRequest, RpcResponse};
use crate::store_peer::PeerRecord;
use crate::test_fault;
use crate::wakeup::WakeupSender;

const WORKERS: usize = 4;
const TUNNEL_READY_TIMEOUT: Duration = Duration::from_secs(8);
const TUNNEL_POLL: Duration = Duration::from_millis(50);
const MAX_TUNNEL_STDERR_BYTES: usize = 4096;

/// Why a peer request did not produce a response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerCallError {
    /// No connection could be made. Nothing was sent.
    Unreachable(String),
    /// The request was sent but no complete response came back.
    Uncertain(String),
}

impl std::fmt::Display for PeerCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreachable(msg) | Self::Uncertain(msg) => f.write_str(msg),
        }
    }
}

/// One request to send to a peer.
#[derive(Debug)]
pub struct PeerJob {
    pub job_id: u64,
    pub peer: PeerRecord,
    pub rpc: RpcRequest,
    pub io_timeout: Duration,
}

/// Completion of a [`PeerJob`].
#[derive(Debug)]
pub struct PeerEvent {
    pub job_id: u64,
    pub result: Result<RpcResponse, PeerCallError>,
}

/// Remote Unix socket path that a `rex forward -R` tunnel exposes to the peer.
#[must_use]
pub fn reverse_socket_for(local_host_label: &str) -> String {
    format!("~/.local/state/crest/peers/{local_host_label}.sock")
}

/// Expand a leading `~/` against `$HOME`.
#[must_use]
pub fn expand_tilde(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(raw)
}

/// `rex forward` tunnels this daemon keeps open, one per rex-forward peer.
#[derive(Debug)]
pub struct PeerTunnels {
    dir: PathBuf,
    local_socket: PathBuf,
    local_host_label: String,
    rex_bin: String,
    children: HashMap<PeerId, Tunnel>,
}

#[derive(Debug)]
struct Tunnel {
    child: Child,
    local_socket: PathBuf,
    spec: String,
}

impl PeerTunnels {
    /// Keep tunnel sockets under `dir`. `CREST_REX_BIN` overrides the `rex` binary.
    #[must_use]
    pub fn new(dir: PathBuf, local_socket: PathBuf, local_host_label: String) -> Self {
        Self {
            dir,
            local_socket,
            local_host_label,
            rex_bin: std::env::var("CREST_REX_BIN").unwrap_or_else(|_| "rex".to_owned()),
            children: HashMap::new(),
        }
    }

    /// Return whether `peer_id`'s tunnel subprocess is currently alive, reaping dead entries.
    pub fn is_alive(&mut self, peer_id: PeerId) -> bool {
        let Some(tunnel) = self.children.get_mut(&peer_id) else {
            return false;
        };
        if matches!(tunnel.child.try_wait(), Ok(None)) {
            true
        } else {
            if let Some(mut dead) = self.children.remove(&peer_id) {
                let _ = dead.child.kill();
                let _ = dead.child.wait();
            }
            false
        }
    }

    /// Return the local socket that reaches `peer`, starting a tunnel when needed.
    fn socket_for(&mut self, peer: &PeerRecord) -> Result<PathBuf, PeerCallError> {
        if peer.transport == PeerTransportKind::UnixSocket {
            return Ok(expand_tilde(&peer.endpoint));
        }
        let local = self.dir.join(format!("peer-{}.sock", peer.peer_id));
        let fwd_spec = format!("{}:{}", local.display(), peer.remote_socket);
        let rev_remote = reverse_socket_for(&self.local_host_label);
        let rev_spec = format!("{rev_remote}:{}", self.local_socket.display());
        let spec = format!("{fwd_spec}|{rev_spec}");
        if let Some(tunnel) = self.children.get_mut(&peer.peer_id) {
            let alive = matches!(tunnel.child.try_wait(), Ok(None));
            if alive && tunnel.spec == spec && UnixStream::connect(&tunnel.local_socket).is_ok() {
                return Ok(tunnel.local_socket.clone());
            }
            let _ = tunnel.child.kill();
            let _ = tunnel.child.wait();
            self.children.remove(&peer.peer_id);
        }
        std::fs::create_dir_all(&self.dir).map_err(|e| {
            PeerCallError::Unreachable(format!("cannot create {}: {e}", self.dir.display()))
        })?;
        let _ = std::fs::remove_file(&local);
        let session_id = resolve_remote_session(&self.rex_bin, &peer.endpoint)?;
        let mut child = Command::new(&self.rex_bin)
            .args([
                "--autostart=false",
                "-S",
                &peer.endpoint,
                "forward",
                "new",
                "-s",
                &session_id,
                "-L",
                &fwd_spec,
                "-R",
                &rev_spec,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                PeerCallError::Unreachable(format!("cannot run `{} forward`: {e}", self.rex_bin))
            })?;
        let stderr_buf = spawn_stderr_drainer(child.stderr.take());
        self.children.insert(
            peer.peer_id,
            Tunnel {
                child,
                local_socket: local.clone(),
                spec,
            },
        );
        let deadline = Instant::now() + TUNNEL_READY_TIMEOUT;
        loop {
            if UnixStream::connect(&local).is_ok() {
                return Ok(local);
            }
            let exited = self
                .children
                .get_mut(&peer.peer_id)
                .is_some_and(|t| matches!(t.child.try_wait(), Ok(Some(_))));
            if exited || Instant::now() >= deadline {
                if let Some(mut t) = self.children.remove(&peer.peer_id) {
                    let _ = t.child.kill();
                    let _ = t.child.wait();
                }
                let detail = stderr_snippet(&stderr_buf);
                return Err(PeerCallError::Unreachable(format!(
                    "rex tunnel to `{}` ({}) did not come up{detail}",
                    peer.label, peer.endpoint
                )));
            }
            thread::sleep(TUNNEL_POLL);
        }
    }

    /// Drop a tunnel so the next call rebuilds it (after a failed call or removal).
    fn reset(&mut self, peer_id: PeerId) {
        if let Some(mut t) = self.children.remove(&peer_id) {
            let _ = t.child.kill();
            let _ = t.child.wait();
        }
    }
}

fn spawn_stderr_drainer(stderr: Option<ChildStderr>) -> Arc<Mutex<String>> {
    let buf = Arc::new(Mutex::new(String::new()));
    let Some(mut pipe) = stderr else {
        return buf;
    };
    let buf_clone = Arc::clone(&buf);
    thread::spawn(move || {
        let mut chunk = [0_u8; 1024];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if let Ok(mut guard) = buf_clone.lock()
                        && guard.len() < MAX_TUNNEL_STDERR_BYTES
                    {
                        let remaining = MAX_TUNNEL_STDERR_BYTES - guard.len();
                        let take = n.min(remaining);
                        guard.push_str(&String::from_utf8_lossy(&chunk[..take]));
                    }
                }
            }
        }
    });
    buf
}

fn stderr_snippet(buf: &Arc<Mutex<String>>) -> String {
    let Ok(guard) = buf.lock() else {
        return String::new();
    };
    let trimmed = guard.trim();
    if trimmed.is_empty() {
        String::new()
    } else {
        format!(": {trimmed}")
    }
}

impl Drop for PeerTunnels {
    fn drop(&mut self) {
        for (_, mut t) in self.children.drain() {
            let _ = t.child.kill();
            let _ = t.child.wait();
        }
    }
}

/// Send one NDJSON request on `socket` and read one response line.
///
/// # Errors
///
/// [`PeerCallError::Unreachable`] when the connection fails; [`PeerCallError::Uncertain`]
/// when it succeeds but no valid response arrives.
pub fn call_socket(
    socket: &Path,
    rpc: &RpcRequest,
    io_timeout: Duration,
) -> Result<RpcResponse, PeerCallError> {
    let mut stream = UnixStream::connect(socket)
        .map_err(|e| PeerCallError::Unreachable(format!("connect {}: {e}", socket.display())))?;
    let _ = stream.set_write_timeout(Some(io_timeout));
    let _ = stream.set_read_timeout(Some(io_timeout));
    let mut line = serde_json::to_vec(rpc)
        .map_err(|e| PeerCallError::Unreachable(format!("encode request: {e}")))?;
    line.push(b'\n');
    test_fault::pause("peer_deliver_before_write");
    stream
        .write_all(&line)
        .map_err(|e| PeerCallError::Uncertain(format!("write: {e}")))?;
    test_fault::pause("peer_deliver_after_write_before_response");
    let mut reader = BufReader::new(stream);
    let mut response = String::new();
    let read = reader
        .read_line(&mut response)
        .map_err(|e| PeerCallError::Uncertain(format!("read: {e}")))?;
    if read == 0 || !response.ends_with('\n') {
        return Err(PeerCallError::Uncertain(
            "peer closed the connection without a complete response".into(),
        ));
    }
    serde_json::from_str(response.trim_end())
        .map_err(|e| PeerCallError::Uncertain(format!("malformed response: {e}")))
}

/// Thread pool that performs peer requests off the daemon loop.
pub struct PeerExec {
    job_tx: Option<Sender<PeerJob>>,
    event_rx: Receiver<PeerEvent>,
    tunnels: Arc<Mutex<PeerTunnels>>,
    workers: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for PeerExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerExec")
            .field("workers", &self.workers.len())
            .finish_non_exhaustive()
    }
}

impl PeerExec {
    /// Start workers. Tunnel sockets live in `tunnel_dir`; reverse `-R` tunnels point back to `local_socket`.
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub(crate) fn spawn(
        tunnel_dir: PathBuf,
        local_socket: PathBuf,
        local_host_label: String,
        wakeup: Option<WakeupSender>,
    ) -> Self {
        let (job_tx, job_rx) = mpsc::channel::<PeerJob>();
        let (event_tx, event_rx) = mpsc::channel();
        let job_rx = Arc::new(Mutex::new(job_rx));
        let tunnels = Arc::new(Mutex::new(PeerTunnels::new(
            tunnel_dir,
            local_socket,
            local_host_label,
        )));
        let mut workers = Vec::with_capacity(WORKERS);
        for _ in 0..WORKERS {
            let job_rx = Arc::clone(&job_rx);
            let event_tx = event_tx.clone();
            let tunnels = Arc::clone(&tunnels);
            let wakeup = wakeup.clone();
            workers.push(thread::spawn(move || {
                loop {
                    let job = {
                        let Ok(guard) = job_rx.lock() else { return };
                        match guard.recv() {
                            Ok(job) => job,
                            Err(_) => return,
                        }
                    };
                    let result = run_job(&tunnels, &job);
                    let _ = event_tx.send(PeerEvent {
                        job_id: job.job_id,
                        result,
                    });
                    if let Some(wakeup) = &wakeup {
                        wakeup.wake();
                    }
                }
            }));
        }
        Self {
            job_tx: Some(job_tx),
            event_rx,
            tunnels,
            workers,
        }
    }

    /// Return whether `peer_id`'s tunnel subprocess is currently alive without blocking the loop.
    #[must_use]
    pub fn tunnel_is_alive(&self, peer_id: PeerId) -> bool {
        let Ok(mut guard) = self.tunnels.try_lock() else {
            return false;
        };
        guard.is_alive(peer_id)
    }

    /// Kill and drop any live tunnel for `peer_id`.
    pub fn drop_tunnel(&self, peer_id: PeerId) {
        if let Ok(mut guard) = self.tunnels.lock() {
            guard.reset(peer_id);
        }
    }

    /// Queue a request.
    pub fn submit(&self, job: PeerJob) {
        if let Some(tx) = &self.job_tx {
            let _ = tx.send(job);
        }
    }

    /// Next finished request, if any.
    #[must_use]
    pub fn try_recv(&self) -> Option<PeerEvent> {
        self.event_rx.try_recv().ok()
    }
}

impl Drop for PeerExec {
    fn drop(&mut self) {
        self.job_tx.take();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn resolve_remote_session(rex_bin: &str, endpoint: &str) -> Result<String, PeerCallError> {
    let output = Command::new(rex_bin)
        .args(["--autostart=false", "-S", endpoint, "ls", "--json"])
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| PeerCallError::Unreachable(format!("cannot run `{rex_bin} ls`: {e}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(PeerCallError::Unreachable(format!(
            "`{rex_bin} -S {endpoint} ls --json` failed: {}",
            stderr.trim()
        )));
    }
    first_session_id(&output.stdout).ok_or_else(|| {
        PeerCallError::Unreachable(format!("no Rex sessions available on `{endpoint}`"))
    })
}

fn first_session_id(raw: &[u8]) -> Option<String> {
    let parsed: serde_json::Value = serde_json::from_slice(raw).ok()?;
    parsed
        .get("sessions")?
        .as_array()?
        .first()?
        .get("session_id")?
        .as_str()
        .map(str::to_owned)
}

fn run_job(tunnels: &Arc<Mutex<PeerTunnels>>, job: &PeerJob) -> Result<RpcResponse, PeerCallError> {
    // Resolving the socket may start a tunnel, which can take seconds. Hold the
    // lock only for that step so calls to other peers proceed in parallel.
    let socket = {
        let mut guard = tunnels
            .lock()
            .map_err(|_| PeerCallError::Unreachable("tunnel state poisoned".into()))?;
        guard.socket_for(&job.peer)?
    };
    let result = call_socket(&socket, &job.rpc, job.io_timeout);
    if result.is_err()
        && job.peer.transport == PeerTransportKind::RexForward
        && let Ok(mut guard) = tunnels.lock()
    {
        guard.reset(job.peer.peer_id);
    }
    result
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use crate::domain::{PeerId, PeerTransportKind};
    use crate::store_peer::PeerRecord;

    use super::{PeerTunnels, first_session_id};

    #[test]
    fn picks_first_session_id_from_rex_ls_json() {
        let sample = br#"{"sessions":[{"session_id":"session:a","label":"one"},{"session_id":"session:b","label":"two"}]}"#;
        assert_eq!(first_session_id(sample).as_deref(), Some("session:a"));
        assert_eq!(first_session_id(br#"{"sessions":[]}"#), None);
        assert_eq!(first_session_id(b"not json"), None);
    }

    #[test]
    fn reverse_socket_and_tilde_expansion() {
        assert_eq!(
            super::reverse_socket_for("locota"),
            "~/.local/state/crest/peers/locota.sock"
        );
        let abs = super::expand_tilde("/tmp/a.sock");
        assert_eq!(abs, PathBuf::from("/tmp/a.sock"));
        if let Ok(home) = std::env::var("HOME")
            && !home.is_empty()
        {
            assert_eq!(
                super::expand_tilde("~/.local/state/crest/peers/locota.sock"),
                PathBuf::from(home).join(".local/state/crest/peers/locota.sock")
            );
        }
    }

    #[test]
    fn rex_forward_failure_surfaces_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let fake_rex = dir.path().join("fake-rex");
        std::fs::write(
            &fake_rex,
            "#!/bin/sh\nif [ \"$4\" = \"ls\" ]; then\n  echo '{\"sessions\":[{\"session_id\":\"session:s1\"}]}'\n  exit 0\nfi\necho 'permission denied (publickey)' >&2\nexit 1\n",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake_rex).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_rex, perms).unwrap();

        let mut tunnels = PeerTunnels::new(
            dir.path().join("peers"),
            dir.path().join("local.sock"),
            "linux".to_owned(),
        );
        tunnels.rex_bin = fake_rex.to_string_lossy().into_owned();
        let peer = PeerRecord {
            peer_id: PeerId::new(1).unwrap(),
            label: "mac".to_owned(),
            remote_host_id: None,
            transport: PeerTransportKind::RexForward,
            endpoint: "ssh://bad".to_owned(),
            remote_socket: "~/.local/state/crest/crest.sock".to_owned(),
            source: "manual".to_owned(),
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        let err = tunnels.socket_for(&peer).expect_err("should fail");
        let msg = err.to_string();
        assert!(
            msg.contains("permission denied (publickey)"),
            "expected stderr in error, got: {msg}"
        );
    }
}
