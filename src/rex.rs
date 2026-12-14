//! Typed synchronous client for Rex's `rex.control.v1` (API revision 37) WebSocket protocol.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tungstenite::http::Request;
use tungstenite::protocol::Message;
use tungstenite::{Error as WsError, WebSocket};

use crate::domain::{OscBlockedKind, OscState, SplitDirection, SplitSide, SubmissionEvidence};
use crate::name::is_default_rex_window_label;
use crate::test_fault;

pub(crate) mod watch;

/// Pause between pasting a slash command (`/clear`, `/new`) and pressing Enter.
///
/// TUIs such as `OpenCode` open a command autocomplete when a `/` command arrives;
/// an Enter that lands before it settles was observed live leaving `/clear` in
/// the input unexecuted, so the next prompt was appended to it.
const CLEAR_ENTER_DELAY: Duration = Duration::from_millis(300);

/// Rex placement configuration when spawning a new terminal block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum SpawnPlacement {
    Split {
        #[serde(default)]
        direction: SplitDirection,
        #[serde(default)]
        side: SplitSide,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ratio: Option<f64>,
        #[serde(default)]
        focus: bool,
    },
    Window {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_label: Option<String>,
        #[serde(default)]
        focus: bool,
    },
    Detached,
}

/// A launch request whose key was recorded with its Crest operation.
#[derive(Debug, Clone)]
pub struct TerminalLaunch {
    pub session_id: String,
    pub placement: SpawnPlacement,
    pub has_placed_blocks: bool,
    pub label: String,
    pub cwd: String,
    pub command: Vec<String>,
    pub environment: std::collections::BTreeMap<String, String>,
    pub key: uuid::Uuid,
}

/// The Rex contract Crest exercises. A newer server can negotiate this exact protocol.
pub const REX_API_REVISION: u32 = 37;

/// Subprotocol negotiated during the `/api/control` WebSocket upgrade.
pub const REX_CONTROL_SUBPROTOCOL: &str = "rex.control.v1";

/// Terminal block creator name in Rex.
pub const REX_TERMINAL_CREATOR: &str = "com.superlogical.terminal";

/// Terminal shell flavor in Rex.
pub const REX_TERMINAL_SHELL_FLAVOR: &str = "com.superlogical.terminal.shell";

/// Root OSC 7501 status observed on a Rex terminal block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OscStatusObservation {
    /// Current state (`idle`, `working`, `blocked`, `done`, `error`).
    pub state: OscState,
    /// Block kind when `state == OscState::Blocked`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<OscBlockedKind>,
    /// Reported app name if set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    /// Reported single-line status message if set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub msg: Option<String>,
}

/// A supervisor may narrow a close to an idle agent still in its own workspace.
#[derive(Debug, Clone)]
pub struct RetireGuard {
    pub name: String,
    pub cwd: String,
}

impl RetireGuard {
    // All guard reads precede the write. A failed read cannot retire a ready agent.
    pub(crate) fn refused(reason: &str) -> RexError {
        RexError::Rejected {
            method: "retire.guard".into(),
            code: "retire_guard_failed".into(),
            status: 409,
            message: reason.to_owned(),
        }
    }
}

/// Live Rex block observation assembled from `session.list_blocks` and `block.method`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockObservation {
    /// Owning Rex session ID.
    pub session_id: String,
    /// Immutable Rex block ID.
    pub block_id: String,
    /// Current block label in Rex.
    pub label: String,
    /// Block creator name (`com.superlogical.terminal`).
    pub creator_name: String,
    /// Placement (`placed` or `detached`).
    pub placement: String,
    /// Owning window ID when placed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_id: Option<String>,
    /// Current label of the owning Rex window when placed and known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_label: Option<String>,
    /// Number of blocks currently placed in the owning Rex window (0 if unknown or detached).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub window_block_count: usize,
    /// Normalized working directory reported by `process` or `pwd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// PID of the program Rex launched directly in this terminal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_pid: Option<i64>,
    /// Foreground process ID if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground_pid: Option<i64>,
    /// Foreground executable name if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground_name: Option<String>,
    /// Ancestor PIDs between the terminal child and the foreground process.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ancestor_pids: Vec<i64>,
    /// Whether Rex reported `last_exit` for the terminal's program.
    pub exited: bool,
    /// Latest root OSC 7501 record when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub osc_status: Option<OscStatusObservation>,
}

impl BlockObservation {
    /// Return whether a shell-hosted bound process `pid` is still alive in this block.
    #[must_use]
    pub fn bound_process_alive(&self, pid: i64) -> bool {
        (self.foreground_pid == Some(pid) && !is_shell_program(self.foreground_name.as_deref()))
            || self.ancestor_pids.contains(&pid)
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

/// Return whether `program` is absent, a system login/daemon stub, or a known shell.
#[must_use]
pub fn is_shell_program(raw: Option<&str>) -> bool {
    let Some(program) = raw
        .and_then(|name| Path::new(name).file_name())
        .and_then(|name| name.to_str())
    else {
        return true;
    };
    let name = program.trim_start_matches('-');
    matches!(name, "" | "login" | "crestd") || SHELLS.contains(name)
}

static SHELLS: LazyLock<HashSet<String>> = LazyLock::new(|| {
    let system = std::fs::read_to_string("/etc/shells").unwrap_or_default();
    let user = std::env::var("SHELL").unwrap_or_default();
    let common = "sh bash zsh fish ash dash csh tcsh ksh ksh93 mksh pdksh yash osh xonsh elvish nu pwsh powershell";
    common
        .split_whitespace()
        .chain(system.lines().map(str::trim).filter(|s| s.starts_with('/')))
        .chain([user.as_str()])
        .filter_map(|s| Path::new(s).file_name()?.to_str().map(str::to_owned))
        .collect()
});

/// Summary of one Rex session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummary {
    /// Rex session ID.
    pub session_id: String,
    /// Rex session label.
    pub label: String,
}

/// Authoritative live Rex runtime snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RexSnapshot {
    /// Changes on a Rex restart, even if all session and block IDs survive.
    pub instance_id: String,
    /// Active sessions on the Rex server.
    pub sessions: Vec<SessionSummary>,
    /// Active blocks across all sessions.
    pub blocks: Vec<BlockObservation>,
}

impl RexSnapshot {
    /// Look up one block by exact `(session_id, block_id)`.
    #[must_use]
    pub fn find_block(&self, session_id: &str, block_id: &str) -> Option<&BlockObservation> {
        self.blocks
            .iter()
            .find(|b| b.session_id == session_id && b.block_id == block_id)
    }
}

/// Result of checking a shell-hosted bound foreground process before writing terminal input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForegroundProcessCheck {
    /// Bound process directly owns the foreground terminal and is not a shell.
    Active,
    /// Bound process is an ancestor of a temporary foreground child (for example a tool subcommand).
    BusyChild,
    /// Bound process is no longer present; terminal exited or returned to its shell.
    Exited,
}

/// Result of attempting to inject a prompt into a live Rex block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptInjectionResult {
    /// Target block's OSC 7501 root status is `blocked`; no bytes were written.
    HeldInteractiveBlocked {
        /// Reason the human/TUI is blocked (`permission`, `question`, `auth`), if reported.
        kind: Option<OscBlockedKind>,
    },
    /// Target block's OSC 7501 root status is `working`; no bytes were written.
    HeldTurnActive,
    /// Bound shell-hosted agent currently has a child process in the foreground; no bytes written.
    HeldForegroundBusy,
    /// Bound shell-hosted agent process exited (for example back to a shell prompt); no bytes written.
    TargetProcessExited { pid: i64 },
    /// Paste + Enter were accepted by Rex; carries post-Enter observation evidence.
    Delivered {
        /// Whether Rex emitted `program_status_changed` (`working` or `blocked`) within window.
        evidence: SubmissionEvidence,
    },
}

/// Classified errors talking to the Rex control socket.
#[derive(Debug, Clone, Error)]
pub enum RexError {
    /// Could not open or write/read the Unix stream or WebSocket transport.
    #[error("rex transport unavailable: {0}")]
    Unavailable(String),
    /// Server failed `rex.control.v1` or API revision `37` handshake.
    #[error("rex handshake incompatible: {0}")]
    Incompatible(String),
    /// Rex returned a structured RPC error payload.
    #[error("rex rejected `{method}` ({code}, status {status}): {message}")]
    Rejected {
        /// Rex method invoked.
        method: String,
        /// Rex error code.
        code: String,
        /// HTTP-like status code from Rex error object.
        status: i64,
        /// Human-readable error message.
        message: String,
    },
    /// The launch returned a block, but its identity or working directory is unconfirmed.
    #[error(
        "could not verify launched Rex block {block_id}: {reason}. Inspect it before retrying."
    )]
    UnverifiedLaunch { block_id: String, reason: String },
    /// Unexpected or malformed frame received from Rex.
    #[error("malformed rex protocol frame: {0}")]
    Malformed(String),
}

/// Factory for connecting to a Rex `server.sock`.
#[derive(Debug, Clone)]
pub struct RexClient {
    socket_path: PathBuf,
    timeout: Duration,
}

/// Established `rex.control.v1` WebSocket connection.
#[derive(Debug)]
pub struct RexConnection {
    ws: WebSocket<UnixStream>,
    next_id: u64,
    events: VecDeque<RexEvent>,
    instance_id: String,
    bootstrap_listing: Option<Value>,
    response_seq: u64,
    default_timeout: Duration,
}

#[derive(Debug, Clone)]
struct RexEvent {
    seq: u64,
    event_type: String,
    payload: Value,
}

impl RexEvent {
    fn root_status(&self) -> Option<OscState> {
        let inner = &self.payload["event"];
        let change = &inner["payload"];
        let data = &change["payload"];
        if self.event_type != "session_event"
            || inner["type"] != "block_event"
            || change["name"] != "program_status_changed"
            || !has_root_id(data)
            || !has_root_id(&data["record"])
        {
            return None;
        }
        OscState::from_rex(data["record"]["state"].as_str()?)
    }

    fn topology_changed(&self) -> bool {
        matches!(
            self.event_type.as_str(),
            "session_created" | "session_destroyed"
        ) || (self.event_type == "session_event"
            && matches!(
                self.payload["event"]["type"].as_str(),
                Some("block_created" | "block_closed" | "session_view_changed")
            ))
    }
}

impl RexClient {
    /// Construct a client targeting `socket_path` with a per-request timeout.
    #[must_use]
    pub fn new(socket_path: impl AsRef<Path>, timeout: Duration) -> Self {
        Self {
            socket_path: socket_path.as_ref().to_path_buf(),
            timeout,
        }
    }

    /// Return the configured Rex socket path.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Connect to Rex and complete the `rex.control.v1` revision-37 handshake and subscribe to control events.
    ///
    /// # Errors
    ///
    /// Returns [`RexError::Unavailable`] if the socket cannot connect, or
    /// [`RexError::Incompatible`] if protocol/API revision negotiation fails.
    pub fn connect(&self) -> Result<RexConnection, RexError> {
        self.open("all")
    }

    fn open(&self, scope: &str) -> Result<RexConnection, RexError> {
        let stream = UnixStream::connect(&self.socket_path).map_err(|err| {
            RexError::Unavailable(format!("{}: {err}", self.socket_path.display()))
        })?;
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(|err| RexError::Unavailable(err.to_string()))?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(|err| RexError::Unavailable(err.to_string()))?;

        let key = tungstenite::handshake::client::generate_key();
        let request = Request::builder()
            .uri("ws://localhost/api/control")
            .header("Host", "localhost")
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", key)
            .header("Sec-WebSocket-Protocol", REX_CONTROL_SUBPROTOCOL)
            .body(())
            .map_err(|err| RexError::Unavailable(err.to_string()))?;

        let (mut ws, response) = tungstenite::client(request, stream).map_err(|err| match err {
            tungstenite::HandshakeError::Failure(ws_err) => {
                RexError::Unavailable(ws_err.to_string())
            }
            tungstenite::HandshakeError::Interrupted(_) => {
                RexError::Unavailable("websocket handshake interrupted".into())
            }
        })?;

        let proto = response
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok());
        if proto != Some(REX_CONTROL_SUBPROTOCOL) {
            return Err(RexError::Incompatible(format!(
                "expected {REX_CONTROL_SUBPROTOCOL}, received {proto:?}"
            )));
        }

        let hello = json!({
            "type": "hello",
            "api_revision": REX_API_REVISION,
            "api_min_revision": REX_API_REVISION,
            "client": {
                "kind": "agent",
                "name": "crestd",
                "version": env!("CARGO_PKG_VERSION"),
            }
        });
        ws.send(Message::Text(hello.to_string().into()))
            .map_err(|err| RexError::Unavailable(err.to_string()))?;

        let welcome_val = read_next_json(&mut ws).map_err(|error| {
            RexError::Incompatible(format!(
                "need Rex API {REX_API_REVISION}. Check the running server with 'rex api call server.version'. {error}"
            ))
        })?;
        let msg_type = welcome_val
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if msg_type != "welcome" {
            return Err(RexError::Incompatible(format!(
                "need Rex API {REX_API_REVISION} welcome, got `{msg_type}`"
            )));
        }
        let protocol = welcome_val
            .get("protocol")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if protocol != REX_CONTROL_SUBPROTOCOL {
            return Err(RexError::Incompatible(format!(
                "unsupported Rex control protocol `{protocol}`"
            )));
        }
        let rev = welcome_val
            .get("api_revision")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);
        if rev != REX_API_REVISION {
            return Err(RexError::Incompatible(format!(
                "need Rex API {REX_API_REVISION}, negotiated {rev}. Check 'rex api call server.version'."
            )));
        }
        RexConnection::bootstrap(ws, scope, self.timeout)
    }

    pub(crate) fn for_instance(
        &self,
        expected: &str,
        observe: bool,
    ) -> Result<RexConnection, RexError> {
        let conn = self.open(if observe { "all" } else { "session" })?;
        if expected != conn.instance_id {
            return Err(RexError::Rejected {
                method: "session.bootstrap".into(),
                code: "rex_restarted".into(),
                status: 409,
                message: "Rex restarted. Inspect 'crest who --refresh' and adopt the intended running program again.".into(),
            });
        }
        Ok(conn)
    }

    /// Take a complete live snapshot of Rex sessions, blocks, processes, `pwd`, and OSC 7501 status.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex is unavailable, incompatible, or returns invalid payloads.
    pub fn snapshot(&self) -> Result<RexSnapshot, RexError> {
        self.open("session")?.snapshot()
    }
}

impl RexConnection {
    fn bootstrap(
        ws: WebSocket<UnixStream>,
        scope: &str,
        default_timeout: Duration,
    ) -> Result<Self, RexError> {
        let mut conn = Self {
            ws,
            next_id: 1,
            events: VecDeque::new(),
            instance_id: String::new(),
            bootstrap_listing: None,
            response_seq: 0,
            default_timeout,
        };
        // Omitting attach_session_ids would join a selected session as a visible client.
        let mut boot = conn.request(
            "session.bootstrap",
            &json!({
                "event_scope": scope, "attach_session_ids": []
            }),
        )?;
        boot["server_status"]["instance_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| RexError::Malformed("bootstrap missing server instance ID".into()))?
            .clone_into(&mut conn.instance_id);
        conn.bootstrap_listing = Some(
            boot.get_mut("attach_all")
                .ok_or_else(|| RexError::Malformed("bootstrap missing session listing".into()))?
                .take(),
        );
        conn.events.retain(|e| e.seq > conn.response_seq);
        Ok(conn)
    }

    /// Take a live snapshot over this established connection.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex RPCs fail.
    pub fn snapshot(&mut self) -> Result<RexSnapshot, RexError> {
        // A transfer can cross two list_blocks calls in either order. Resample
        // once on the same connection. Never retry a write on this basis.
        let first = self.read_inventory();
        if !self.events.iter().any(RexEvent::topology_changed) {
            return first;
        }
        let second = self.read_inventory();
        if self.events.iter().any(RexEvent::topology_changed) {
            return Err(RexError::Unavailable(
                "Rex layout changed during both observations".into(),
            ));
        }
        second
    }

    fn read_inventory(&mut self) -> Result<RexSnapshot, RexError> {
        let sessions_val = if let Some(listing) = self.bootstrap_listing.take() {
            listing
        } else {
            let listing = self.request("session.list", &json!({}))?;
            self.events.retain(|e| e.seq > self.response_seq);
            listing
        };
        let mut seen = HashSet::new();
        let mut sessions = Vec::new();
        let mut blocks = Vec::new();

        if let Some(arr) = sessions_val.get("sessions").and_then(Value::as_array) {
            for item in arr {
                let session_id = item
                    .get("session_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| RexError::Malformed("session missing session_id".into()))?
                    .to_string();
                let label = item
                    .get("label")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                sessions.push(SessionSummary {
                    session_id: session_id.clone(),
                    label,
                });

                let list_blocks_val =
                    self.request("session.list_blocks", &json!({ "session_id": session_id }))?;
                let block_arr = list_blocks_val
                    .get("blocks")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        RexError::Malformed("session.list_blocks missing blocks".into())
                    })?;
                let window_meta = if block_arr.is_empty() {
                    HashMap::new()
                } else {
                    self.read_session_windows(&session_id)?
                };
                for block_val in block_arr {
                    let obs = self.read_block_observation(
                        &session_id,
                        block_val,
                        &window_meta,
                        &mut seen,
                    )?;
                    blocks.push(obs);
                }
            }
        } else {
            // An incomplete listing must not mark every durable incarnation lost.
            return Err(RexError::Malformed("session.list missing sessions".into()));
        }

        Ok(RexSnapshot {
            instance_id: self.instance_id.clone(),
            sessions,
            blocks,
        })
    }

    fn read_block_observation(
        &mut self,
        session_id: &str,
        block_val: &Value,
        window_meta: &HashMap<String, (String, usize)>,
        seen: &mut HashSet<String>,
    ) -> Result<BlockObservation, RexError> {
        let block_id = block_val
            .get("block_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| RexError::Malformed("block missing block_id".into()))?;
        if !seen.insert(block_id.to_string()) {
            return Err(RexError::Malformed(
                "Rex block appeared twice during snapshot".into(),
            ));
        }
        let creator_name = block_val
            .get("creator_name")
            .and_then(Value::as_str)
            .ok_or_else(|| RexError::Malformed("block missing creator".into()))?
            .to_string();
        let block_label = block_val
            .get("label")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let placement = block_val
            .get("placement")
            .and_then(Value::as_str)
            .unwrap_or("placed")
            .to_string();
        let window_id = block_val
            .get("window_id")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let (window_label, window_block_count) = window_id
            .as_deref()
            .and_then(|wid| window_meta.get(wid))
            .map_or((None, 0), |(lbl, cnt)| (Some(lbl.clone()), *cnt));

        let mut obs = BlockObservation {
            session_id: session_id.to_string(),
            block_id: block_id.to_string(),
            label: block_label,
            creator_name: creator_name.clone(),
            placement,
            window_id,
            window_label,
            window_block_count,
            cwd: None,
            child_pid: None,
            foreground_pid: None,
            foreground_name: None,
            ancestor_pids: Vec::new(),
            exited: false,
            osc_status: None,
        };

        if creator_name == REX_TERMINAL_CREATOR {
            self.populate_terminal_details(&mut obs)?;
        }
        Ok(obs)
    }

    fn populate_terminal_details(&mut self, obs: &mut BlockObservation) -> Result<(), RexError> {
        // A retained terminal can outlive its process. Never reconcile a partial snapshot.
        let proc_val = self.block_method(&obs.session_id, &obs.block_id, "process")?;
        obs.exited = terminal_exited(&proc_val)?;
        obs.child_pid = proc_val["child"]["pid"].as_i64();
        if let Some(fg) = proc_val.get("foreground").and_then(Value::as_object) {
            obs.foreground_pid = fg.get("pid").and_then(Value::as_i64);
            obs.foreground_name = fg
                .get("name")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            obs.cwd = fg.get("cwd").and_then(Value::as_str).map(normalize_cwd);
        }
        if let Some(ancestors) = proc_val.get("ancestors").and_then(Value::as_array) {
            obs.ancestor_pids = ancestors
                .iter()
                .filter_map(|item| item.get("pid").and_then(Value::as_i64))
                .collect();
        }
        if obs.cwd.is_none()
            && let Some(child) = proc_val.get("child").and_then(Value::as_object)
        {
            obs.cwd = child.get("cwd").and_then(Value::as_str).map(normalize_cwd);
        }
        if obs.cwd.is_none()
            && let Ok(pwd_val) = self.block_method(&obs.session_id, &obs.block_id, "pwd")
            && let Some(raw_pwd) = pwd_val.get("pwd").and_then(Value::as_str)
        {
            obs.cwd = Some(normalize_cwd(raw_pwd));
        }
        if let Ok(status_val) = self.block_method(&obs.session_id, &obs.block_id, "program_status")
        {
            obs.osc_status = parse_root_program_status(&status_val);
        }
        Ok(())
    }

    /// Invoke a `com.superlogical.terminal` block method with empty args.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if the RPC fails.
    pub fn block_method(
        &mut self,
        session_id: &str,
        block_id: &str,
        method: &str,
    ) -> Result<Value, RexError> {
        self.request(
            "block.method",
            &json!({
                "session_id": session_id,
                "block_id": block_id,
                "method": method,
                "args": {}
            }),
        )
    }

    /// Launch one terminal and verify the returned seat before enabling deliveries.
    ///
    /// # Errors
    ///
    /// A rejected creation had no effect. Any failure verifying a returned ID
    /// leaves an uncertain operation for the operator to inspect.
    pub fn spawn_terminal(&mut self, launch: &TerminalLaunch) -> Result<String, RexError> {
        let cwd = Path::new(&launch.cwd)
            .canonicalize()
            .ok()
            .filter(|path| path.join(".").is_dir())
            .ok_or_else(|| RexError::Rejected {
                method: "start".into(),
                code: "invalid_cwd".into(),
                status: 400,
                message: format!("launch directory {} is no longer accessible", launch.cwd),
            })?;
        let mut options = serde_json::Map::new();
        options.insert("cwd".into(), json!(cwd));
        options.insert("command".into(), json!(launch.command));
        options.insert("exit".into(), json!({ "on_completion": false }));
        if !launch.environment.is_empty() {
            options.insert("env".into(), json!(launch.environment));
        }
        // A pinned path needs no shell lookup. On macOS 'none' without
        // login=false can leave login as the terminal owner.
        if launch
            .command
            .first()
            .is_some_and(|p| Path::new(p).is_absolute())
        {
            options.insert("shell".into(), json!("none"));
            options.insert("login".into(), json!(false));
        }
        let (method, mut payload, is_detached) = build_spawn_request(
            &launch.session_id,
            &launch.placement,
            launch.has_placed_blocks,
            &launch.label,
            options,
        );
        payload["idempotency_key"] = json!(launch.key.to_string());

        test_fault::pause("start_before_write");
        let result =
            self.request_with_fault(method, &payload, Some("start_after_write_before_response"))?;
        let block_id = if is_detached {
            result
                .get("block_id")
                .and_then(Value::as_str)
                .ok_or_else(|| RexError::Malformed(format!("{method} response missing block_id")))?
                .to_string()
        } else {
            result
                .get("block_ids")
                .and_then(Value::as_array)
                .filter(|arr| arr.len() == 1)
                .and_then(|arr| arr.first())
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    RexError::Malformed(format!("{method} response missing block_ids[0]"))
                })?
                .to_string()
        };
        self.verify_launch(launch, &block_id, &cwd)
            .map_err(|error| RexError::UnverifiedLaunch {
                block_id: block_id.clone(),
                reason: error.to_string(),
            })?;
        Ok(block_id)
    }

    fn verify_launch(
        &mut self,
        launch: &TerminalLaunch,
        block_id: &str,
        cwd: &Path,
    ) -> Result<(), RexError> {
        // A replayed key can return a closed or moved block. Never accept a label
        // or a short ID match as proof that the returned block is live.
        let resolved = self.request(
            "target.resolve",
            &json!({"kinds":["block"],"queries":[block_id]}),
        )?;
        let row = &resolved["results"][0];
        let target = &row["target"];
        if block_id.is_empty()
            || row["status"] != "resolved"
            || target["kind"] != "block"
            || target["block_id"] != block_id
            || target["session_id"] != launch.session_id
            || target["label"] != launch.label
        {
            return Err(RexError::Malformed(
                "launch did not resolve to the requested terminal".into(),
            ));
        }
        // Rex falls back to HOME when cwd is inaccessible. Allow the initial
        // process observation to settle, then require a positive match.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let process = self.block_method(&launch.session_id, block_id, "process")?;
            if terminal_exited(&process)? {
                return Err(RexError::Unavailable("launched program exited".into()));
            }
            if let Some(raw) = process["foreground"]["cwd"]
                .as_str()
                .or_else(|| process["child"]["cwd"].as_str())
                && Path::new(&normalize_cwd(raw))
                    .canonicalize()
                    .is_ok_and(|actual| actual == cwd)
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(RexError::Unavailable(format!(
                    "could not confirm launch directory {}",
                    cwd.display()
                )));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Update a block's display label in Rex.
    ///
    /// When `with_faults` is true, pauses at `rename_before_write` and
    /// `rename_after_write_before_response` for deterministic `SIGKILL` tests.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex rejects the rename or disconnects.
    pub fn set_block_label(
        &mut self,
        session_id: &str,
        block_id: &str,
        label: &str,
    ) -> Result<(), RexError> {
        self.set_block_label_with_faults(session_id, block_id, label, Some(label), false)
    }

    /// Update a block's display label in Rex, optionally enabling rename fault points
    /// and syncing a single-pane default Rex window label.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex rejects the rename or disconnects.
    pub fn set_block_label_with_faults(
        &mut self,
        session_id: &str,
        block_id: &str,
        label: &str,
        window_label: Option<&str>,
        with_faults: bool,
    ) -> Result<(), RexError> {
        if with_faults {
            test_fault::pause("rename_before_write");
        }
        let after_fault = with_faults.then_some("rename_after_write_before_response");
        let _ = self.request_with_fault(
            "session.set_block_label",
            &json!({
                "session_id": session_id,
                "block_id": block_id,
                "label": label,
            }),
            after_fault,
        )?;
        if let Some(win_label) = window_label {
            self.sync_single_pane_default_window_label(session_id, block_id, win_label);
        }
        Ok(())
    }

    fn read_session_windows(
        &mut self,
        session_id: &str,
    ) -> Result<HashMap<String, (String, usize)>, RexError> {
        match self.request("session.view", &json!({ "session_id": session_id })) {
            Ok(view) => Ok(parse_session_windows(&view)),
            Err(RexError::Rejected { .. }) => Ok(HashMap::new()),
            Err(err) => Err(err),
        }
    }

    fn sync_single_pane_default_window_label(
        &mut self,
        session_id: &str,
        block_id: &str,
        label: &str,
    ) {
        let Ok(view) = self.request("session.view", &json!({ "session_id": session_id })) else {
            return;
        };
        let Some(windows) = view.get("windows").and_then(Value::as_array) else {
            return;
        };
        for win in windows {
            let Some((window_id, current_label, block_ids)) = parse_window_entry(win) else {
                continue;
            };
            if block_ids.len() == 1
                && block_ids[0] == block_id
                && current_label != label
                && is_default_rex_window_label(current_label)
            {
                let _ = self.request(
                    "session.set_window_label",
                    &json!({
                        "session_id": session_id,
                        "window_id": window_id,
                        "label": label,
                    }),
                );
                return;
            }
        }
    }

    /// Run in the same FIFO block lane as the close, immediately before the write.
    pub(crate) fn check_retire_guard(
        &mut self,
        session: &str,
        block: &str,
        guard: &RetireGuard,
    ) -> Result<(), RexError> {
        let read_failed = |e: RexError| RetireGuard::refused(&e.to_string());

        let listing = self
            .request("session.list_blocks", &json!({"session_id":session}))
            .map_err(read_failed)?;
        let mut matches = listing["blocks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|b| b["block_id"] == block);
        let Some(seat) = matches.next() else {
            return Err(RetireGuard::refused("the bound Rex block is missing"));
        };
        if matches.next().is_some()
            || seat["label"] != guard.name
            || seat["creator_name"] != REX_TERMINAL_CREATOR
        {
            return Err(RetireGuard::refused(
                "the bound Rex terminal or its label changed",
            ));
        }
        let process = self
            .block_method(session, block, "process")
            .map_err(read_failed)?;
        let cwd = process["foreground"]["cwd"]
            .as_str()
            .or_else(|| process["child"]["cwd"].as_str())
            .map(normalize_cwd);
        if terminal_exited(&process).map_err(read_failed)?
            || !cwd
                .is_some_and(|path| crate::paths::same_dir(Path::new(&path), Path::new(&guard.cwd)))
        {
            return Err(RetireGuard::refused(
                "the program exited or its working directory is unverified",
            ));
        }
        let status = self
            .block_method(session, block, "program_status")
            .map_err(read_failed)?;
        if !matches!(
            parse_root_program_status(&status).map(|s| s.state),
            Some(OscState::Idle | OscState::Done)
        ) {
            return Err(RetireGuard::refused(
                "a fresh OSC 7501 idle or done status is required",
            ));
        }
        Ok(())
    }

    /// Close a Rex block, ending the program running inside it.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex rejects the close or disconnects.
    pub fn close_block(&mut self, session_id: &str, block_id: &str) -> Result<(), RexError> {
        test_fault::pause("retire_before_write");
        let _ = self.request_with_fault(
            "block.close",
            &json!({
                "session_id": session_id,
                "block_id": block_id,
            }),
            Some("retire_after_write_before_response"),
        )?;
        Ok(())
    }

    /// Submit an envelope and Enter in one terminal input operation.
    ///
    /// Checks `program_status` first; if the root record is `blocked`, returns
    /// [`PromptInjectionResult::HeldInteractiveBlocked`] without writing any bytes.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if the connection drops or Rex rejects an RPC.
    pub fn inject_prompt(
        &mut self,
        session_id: &str,
        block_id: &str,
        text: &str,
        observe_timeout: Duration,
        expected_foreground_pid: Option<i64>,
    ) -> Result<PromptInjectionResult, RexError> {
        if let Some(held) = self.check_blocked_modal(session_id, block_id)? {
            return Ok(held);
        }
        if let Some(pid) = expected_foreground_pid {
            match self.check_foreground_process(session_id, block_id, pid)? {
                ForegroundProcessCheck::Active => {}
                ForegroundProcessCheck::BusyChild => {
                    return Ok(PromptInjectionResult::HeldForegroundBusy);
                }
                ForegroundProcessCheck::Exited => {
                    return Ok(PromptInjectionResult::TargetProcessExited { pid });
                }
            }
        }

        // A status event can race the response to input. Preserve events after the
        // preflight read, including ones received before the write response.
        self.events.clear();
        self.terminal_input(
            session_id,
            block_id,
            &json!([{"paste":text},{"key":"enter"}]),
            Some("deliver_after_write_before_response"),
        )?;
        test_fault::pause("deliver_after_write_before_commit");

        if observe_timeout.is_zero() {
            return Ok(PromptInjectionResult::Delivered {
                evidence: SubmissionEvidence::Unobserved,
            });
        }

        let evidence = self.observe_prompt_activity(session_id, block_id, observe_timeout)?;
        Ok(PromptInjectionResult::Delivered { evidence })
    }

    /// Submit a backend clear command (`/clear` or `/new`) to a Rex block after preflight checks.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if the connection drops or Rex rejects an RPC.
    pub fn clear_block(
        &mut self,
        session_id: &str,
        block_id: &str,
        command: &str,
        expected_foreground_pid: Option<i64>,
    ) -> Result<PromptInjectionResult, RexError> {
        if let Some(held) = self.check_clear_preflight(session_id, block_id)? {
            return Ok(held);
        }
        if let Some(pid) = expected_foreground_pid {
            match self.check_foreground_process(session_id, block_id, pid)? {
                ForegroundProcessCheck::Active => {}
                ForegroundProcessCheck::BusyChild => {
                    return Ok(PromptInjectionResult::HeldForegroundBusy);
                }
                ForegroundProcessCheck::Exited => {
                    return Ok(PromptInjectionResult::TargetProcessExited { pid });
                }
            }
        }
        test_fault::pause("clear_before_write");
        // Slash-command menus need time to settle on some TUIs.
        self.terminal_input(
            session_id,
            block_id,
            &json!([{"paste":command}]),
            Some("clear_after_paste_before_response"),
        )?;
        std::thread::sleep(CLEAR_ENTER_DELAY);
        // A modal or new turn can start while the TUI completes the slash command.
        // Once a paste has landed, a failure here is partial input, never a safe retry.
        let partial = |error: RexError| {
            RexError::Unavailable(format!("clear command pasted, Enter unconfirmed. {error}"))
        };
        match self
            .check_clear_preflight(session_id, block_id)
            .map_err(partial)?
        {
            Some(PromptInjectionResult::HeldInteractiveBlocked { .. }) => {
                return Err(RexError::Unavailable(
                    "clear command pasted, withheld Enter because a modal opened".into(),
                ));
            }
            Some(PromptInjectionResult::HeldTurnActive) => {
                return Err(RexError::Unavailable(
                    "clear command pasted, withheld Enter because a turn became active".into(),
                ));
            }
            Some(_) | None => {}
        }
        self.terminal_input(
            session_id,
            block_id,
            &json!([{"key":"enter"}]),
            Some("clear_after_write_before_response"),
        )
        .map_err(partial)?;
        Ok(PromptInjectionResult::Delivered {
            evidence: SubmissionEvidence::Unchecked,
        })
    }

    /// Verify that a shell-hosted bound agent `expected_pid` still owns `block_id`.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] on transport drop or malformed Rex `process` payload.
    pub fn check_foreground_process(
        &mut self,
        session_id: &str,
        block_id: &str,
        expected_pid: i64,
    ) -> Result<ForegroundProcessCheck, RexError> {
        let proc_val = self.block_method(session_id, block_id, "process")?;
        if terminal_exited(&proc_val)? {
            return Ok(ForegroundProcessCheck::Exited);
        }
        let fg_pid = proc_val
            .get("foreground")
            .and_then(|fg| fg.get("pid"))
            .and_then(Value::as_i64);
        let fg_name = proc_val
            .get("foreground")
            .and_then(|fg| fg.get("name"))
            .and_then(Value::as_str);
        if fg_pid == Some(expected_pid) && !is_shell_program(fg_name) {
            return Ok(ForegroundProcessCheck::Active);
        }
        let ancestor_has_pid = proc_val
            .get("ancestors")
            .and_then(Value::as_array)
            .is_some_and(|list| {
                list.iter()
                    .any(|item| item.get("pid").and_then(Value::as_i64) == Some(expected_pid))
            });
        if ancestor_has_pid {
            Ok(ForegroundProcessCheck::BusyChild)
        } else {
            Ok(ForegroundProcessCheck::Exited)
        }
    }

    fn check_blocked_modal(
        &mut self,
        session_id: &str,
        block_id: &str,
    ) -> Result<Option<PromptInjectionResult>, RexError> {
        // Even a conflicting second root cannot override an explicit modal.
        let status_val = self.block_method(session_id, block_id, "program_status")?;
        if !status_val["records"].is_array() {
            return Err(RexError::Malformed("program_status missing records".into()));
        }
        if let Some(blocked) = root_records(&status_val).find(|r| r["state"] == "blocked") {
            return Ok(Some(PromptInjectionResult::HeldInteractiveBlocked {
                kind: OscBlockedKind::from_rex(blocked["kind"].as_str()),
            }));
        }
        Ok(None)
    }

    fn check_clear_preflight(
        &mut self,
        session_id: &str,
        block_id: &str,
    ) -> Result<Option<PromptInjectionResult>, RexError> {
        let status_val = self.block_method(session_id, block_id, "program_status")?;
        if !status_val["records"].is_array() {
            return Err(RexError::Malformed("program_status missing records".into()));
        }
        if let Some(blocked) = root_records(&status_val).find(|r| r["state"] == "blocked") {
            return Ok(Some(PromptInjectionResult::HeldInteractiveBlocked {
                kind: OscBlockedKind::from_rex(blocked["kind"].as_str()),
            }));
        }
        if root_records(&status_val).any(|r| r["state"] == "working") {
            return Ok(Some(PromptInjectionResult::HeldTurnActive));
        }
        Ok(None)
    }

    fn terminal_input(
        &mut self,
        session_id: &str,
        block_id: &str,
        parts: &Value,
        after_write_fault: Option<&str>,
    ) -> Result<(), RexError> {
        let reply = self.request_with_fault(
            "block.method",
            &json!({"session_id":session_id, "block_id":block_id,
                    "method":"input", "args":{"parts":parts}}),
            after_write_fault,
        )?;
        if reply["bytes_written"].as_u64().is_none_or(|n| n == 0) {
            return Err(RexError::Malformed(
                "terminal input returned no positive byte count".into(),
            ));
        }
        Ok(())
    }

    fn observe_prompt_activity(
        &mut self,
        session_id: &str,
        block_id: &str,
        timeout: Duration,
    ) -> Result<SubmissionEvidence, RexError> {
        let deadline = Instant::now() + timeout;
        loop {
            while let Some(ev) = self.events.pop_front() {
                if event_proves_activity(&ev, session_id, block_id) {
                    self.ws
                        .get_mut()
                        .set_read_timeout(Some(self.default_timeout))
                        .map_err(|err| RexError::Unavailable(err.to_string()))?;
                    return Ok(SubmissionEvidence::Observed);
                }
            }
            let now = Instant::now();
            if now >= deadline {
                let _ = self
                    .ws
                    .get_mut()
                    .set_read_timeout(Some(self.default_timeout));
                return Ok(SubmissionEvidence::Stalled);
            }
            let remaining = deadline.saturating_duration_since(now);
            self.ws
                .get_mut()
                .set_read_timeout(Some(remaining))
                .map_err(|err| RexError::Unavailable(err.to_string()))?;

            match read_next_json_allow_timeout(&mut self.ws) {
                Ok(Some(val)) => {
                    if let Some(ev) = parse_event_frame(&val) {
                        self.events.push_back(ev);
                    }
                }
                Ok(None) => {
                    let _ = self
                        .ws
                        .get_mut()
                        .set_read_timeout(Some(self.default_timeout));
                    return Ok(SubmissionEvidence::Stalled);
                }
                Err(err) => {
                    let _ = self
                        .ws
                        .get_mut()
                        .set_read_timeout(Some(self.default_timeout));
                    return Err(err);
                }
            }
        }
    }

    fn request(&mut self, method: &str, payload: &Value) -> Result<Value, RexError> {
        self.request_with_fault(method, payload, None)
    }

    fn request_with_fault(
        &mut self,
        method: &str,
        payload: &Value,
        after_write_fault: Option<&str>,
    ) -> Result<Value, RexError> {
        let id = self.next_id.to_string();
        self.next_id += 1;
        let frame = json!({
            "type": "request",
            "id": id,
            "method": method,
            "payload": payload,
        });
        self.ws
            .send(Message::Text(frame.to_string().into()))
            .map_err(|err| RexError::Unavailable(err.to_string()))?;
        self.ws
            .flush()
            .map_err(|err| RexError::Unavailable(err.to_string()))?;
        if let Some(point) = after_write_fault {
            test_fault::pause(point);
        }

        loop {
            let val = read_next_json(&mut self.ws)?;
            let msg_type = val.get("type").and_then(Value::as_str).unwrap_or_default();
            if msg_type == "event" {
                if let Some(ev) = parse_event_frame(&val) {
                    self.events.push_back(ev);
                }
                continue;
            }
            if msg_type != "response" {
                continue;
            }
            let resp_id = val.get("id").and_then(Value::as_str).unwrap_or_default();
            if resp_id != id {
                continue;
            }
            self.response_seq = val["seq"]
                .as_u64()
                .ok_or_else(|| RexError::Malformed("response missing seq".into()))?;
            if let Some(err_obj) = val.get("error").filter(|v| !v.is_null()) {
                return Err(RexError::Rejected {
                    method: method.to_string(),
                    code: err_obj
                        .get("code")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string(),
                    status: err_obj.get("status").and_then(Value::as_i64).unwrap_or(500),
                    message: err_obj
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("rex rejected request")
                        .to_string(),
                });
            }
            return Ok(val.get("payload").cloned().unwrap_or(Value::Null));
        }
    }
}

fn build_spawn_request(
    session_id: &str,
    placement: &SpawnPlacement,
    has_placed_blocks: bool,
    label: &str,
    options: serde_json::Map<String, Value>,
) -> (&'static str, Value, bool) {
    let block_obj = json!({
        "flavor": REX_TERMINAL_SHELL_FLAVOR,
        "label": label,
        "options": Value::Object(options.clone()),
    });
    let layout = json!({ "block": block_obj });

    match placement {
        SpawnPlacement::Detached => (
            "session.new_block",
            json!({
                "session_id": session_id,
                "flavor": REX_TERMINAL_SHELL_FLAVOR,
                "label": label,
                "options": Value::Object(options),
            }),
            true,
        ),
        SpawnPlacement::Window {
            window_label,
            focus,
        } => {
            let mut body = serde_json::Map::new();
            body.insert("session_id".into(), Value::String(session_id.to_string()));
            if let Some(wlabel) = window_label {
                body.insert("window_label".into(), Value::String(wlabel.clone()));
            }
            body.insert("layout".into(), layout);
            body.insert("focus".into(), Value::Bool(*focus));
            ("session.new_window", Value::Object(body), false)
        }
        SpawnPlacement::Split {
            direction,
            side,
            anchor_id,
            window_id,
            ratio,
            focus,
        } => {
            if has_placed_blocks || anchor_id.is_some() || window_id.is_some() {
                let mut body = serde_json::Map::new();
                body.insert("session_id".into(), Value::String(session_id.to_string()));
                if let Some(anchor) = anchor_id {
                    body.insert("anchor_id".into(), Value::String(anchor.clone()));
                } else if let Some(win) = window_id {
                    body.insert("window_id".into(), Value::String(win.clone()));
                }
                body.insert(
                    "direction".into(),
                    Value::String(direction.as_str().to_string()),
                );
                body.insert("side".into(), Value::String(side.as_str().to_string()));
                if let Some(r) = ratio {
                    body.insert("ratio".into(), json!(r));
                }
                body.insert("layout".into(), layout);
                body.insert("focus".into(), Value::Bool(*focus));
                ("session.new_split", Value::Object(body), false)
            } else {
                (
                    "session.new_window",
                    json!({
                        "session_id": session_id,
                        "layout": layout,
                        "focus": focus,
                    }),
                    false,
                )
            }
        }
    }
}

fn parse_window_entry(win: &Value) -> Option<(&str, &str, Vec<&str>)> {
    let window_id = win.get("window_id").and_then(Value::as_str)?;
    let label = win.get("label").and_then(Value::as_str).unwrap_or("");
    let block_ids = win
        .get("layers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|layer| layer.get("blocks").and_then(Value::as_array))
        .flatten()
        .filter_map(|blk| blk.get("block_id").and_then(Value::as_str))
        .collect();
    Some((window_id, label, block_ids))
}

fn parse_session_windows(view: &Value) -> HashMap<String, (String, usize)> {
    let mut map = HashMap::new();
    let Some(windows) = view.get("windows").and_then(Value::as_array) else {
        return map;
    };
    for win in windows {
        if let Some((window_id, label, block_ids)) = parse_window_entry(win) {
            map.insert(window_id.to_string(), (label.to_string(), block_ids.len()));
        }
    }
    map
}

fn parse_event_frame(val: &Value) -> Option<RexEvent> {
    if val.get("type").and_then(Value::as_str) != Some("event") {
        return None;
    }
    let outer = val.get("payload")?;
    let event_type = outer.get("type")?.as_str()?.to_string();
    let payload = outer.get("payload").cloned().unwrap_or(Value::Null);
    Some(RexEvent {
        seq: val["seq"].as_u64()?,
        event_type,
        payload,
    })
}

fn event_proves_activity(ev: &RexEvent, session_id: &str, block_id: &str) -> bool {
    ev.payload["session_id"] == session_id
        && ev.payload["event"]["payload"]["block_id"] == block_id
        && matches!(
            ev.root_status(),
            Some(OscState::Working | OscState::Blocked)
        )
}

fn terminal_exited(process: &Value) -> Result<bool, RexError> {
    match process.get("last_exit") {
        Some(Value::Null) => Ok(false),
        Some(Value::Object(_)) => Ok(true),
        _ => Err(RexError::Malformed(
            "process missing or invalid last_exit".into(),
        )),
    }
}

// Rex omits the root ID or sends the empty string. A non-string ID is neither.
fn has_root_id(record: &Value) -> bool {
    record.is_object() && record.get("id").is_none_or(|id| id == "")
}

fn root_records(status: &Value) -> impl Iterator<Item = &Value> {
    status["records"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|r| has_root_id(r))
}

/// Extract the unique root OSC 7501 record from a `program_status` block method response.
#[must_use]
pub fn parse_root_program_status(val: &Value) -> Option<OscStatusObservation> {
    let mut records = root_records(val);
    let root = records.next()?;
    if records.next().is_some() {
        return None;
    }
    let state = OscState::from_rex(root.get("state").and_then(Value::as_str)?)?;
    let kind = if state == OscState::Blocked {
        OscBlockedKind::from_rex(root.get("kind").and_then(Value::as_str))
    } else {
        None
    };
    Some(OscStatusObservation {
        state,
        kind,
        app: root
            .get("app")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        msg: root
            .get("msg")
            .and_then(Value::as_str)
            .map(ToString::to_string),
    })
}

/// Normalize a `file://` URL or plain path reported by Rex `pwd` into a path string.
#[must_use]
pub fn normalize_cwd(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("file://")
        && let Some(idx) = rest.find('/')
    {
        return rest[idx..].to_string();
    }
    trimmed.to_string()
}

fn read_next_json(ws: &mut WebSocket<UnixStream>) -> Result<Value, RexError> {
    loop {
        match ws.read() {
            Ok(Message::Text(text)) => {
                return serde_json::from_str(text.as_ref())
                    .map_err(|err| RexError::Malformed(err.to_string()));
            }
            Ok(Message::Ping(payload)) => {
                let _ = ws.send(Message::Pong(payload));
            }
            Ok(Message::Pong(_)) => {}
            Ok(Message::Close(frame)) => {
                return Err(RexError::Unavailable(format!(
                    "rex closed connection: {frame:?}"
                )));
            }
            Ok(other) => {
                return Err(RexError::Malformed(format!(
                    "unexpected websocket frame: {other:?}"
                )));
            }
            Err(err) => return Err(RexError::Unavailable(err.to_string())),
        }
    }
}

fn read_next_json_allow_timeout(ws: &mut WebSocket<UnixStream>) -> Result<Option<Value>, RexError> {
    loop {
        match ws.read() {
            Ok(Message::Text(text)) => {
                let parsed = serde_json::from_str(text.as_ref())
                    .map_err(|err| RexError::Malformed(err.to_string()))?;
                return Ok(Some(parsed));
            }
            Ok(Message::Ping(payload)) => {
                let _ = ws.send(Message::Pong(payload));
            }
            Ok(Message::Pong(_)) => {}
            Ok(Message::Close(frame)) => {
                return Err(RexError::Unavailable(format!(
                    "rex closed connection: {frame:?}"
                )));
            }
            Ok(other) => {
                return Err(RexError::Malformed(format!(
                    "unexpected websocket frame: {other:?}"
                )));
            }
            Err(WsError::Io(io_err))
                if matches!(
                    io_err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                return Ok(None);
            }
            Err(err) => return Err(RexError::Unavailable(err.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_root_event_can_confirm_activity() {
        let proves_activity = |data: Value| {
            let event = RexEvent {
                seq: 1,
                event_type: "session_event".into(),
                payload: json!({"session_id":"s","event":{"type":"block_event","payload":{
                    "block_id":"b","name":"program_status_changed","payload":data
                }}}),
            };
            event_proves_activity(&event, "s", "b")
        };
        assert!(proves_activity(json!({"record":{"state":"working"}})));
        for id in [json!(7), json!(null), json!("child")] {
            assert!(!proves_activity(
                json!({"id":id,"record":{"state":"working"}})
            ));
            assert!(!proves_activity(
                json!({"id":"","record":{"id":id,"state":"blocked"}})
            ));
        }
    }

    #[test]
    fn normalizes_file_urls_and_parses_root_osc_status() {
        assert_eq!(
            normalize_cwd("file://localhost/home/daniel/code"),
            "/home/daniel/code"
        );
        assert_eq!(normalize_cwd("file:///tmp/work"), "/tmp/work");
        assert_eq!(normalize_cwd("/tmp/plain"), "/tmp/plain");

        let payload = json!({
            "records": [
                {
                    "state": "blocked",
                    "kind": "permission",
                    "app": "claude",
                    "msg": "Allow bash tool?",
                    "updated_at": "2026-11-29T17:00:00Z"
                },
                {
                    "id": "build/test",
                    "state": "working",
                    "updated_at": "2026-11-29T17:00:00Z"
                }
            ]
        });
        let status = parse_root_program_status(&payload).expect("root status");
        assert_eq!(status.state, OscState::Blocked);
        assert_eq!(status.kind, Some(OscBlockedKind::Permission));
        assert_eq!(status.app.as_deref(), Some("claude"));
    }
}
