//! Typed synchronous client for Rex's `rex.control.v1` (API revision 18) WebSocket protocol.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tungstenite::http::Request;
use tungstenite::protocol::Message;
use tungstenite::{Error as WsError, WebSocket};

use crate::domain::{OscBlockedKind, OscState, SplitDirection, SplitSide, SubmissionEvidence};
use crate::test_fault;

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

/// Minimum Rex API revision supported by Crest.
pub const MIN_REX_API_REVISION: u32 = 18;

/// Maximum Rex API revision supported by Crest (matches `rex 0.1.0-preview.25`).
pub const MAX_REX_API_REVISION: u32 = 24;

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
    /// Whether Rex reported `last_exit` for the terminal's program.
    pub exited: bool,
    /// Latest root OSC 7501 record when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub osc_status: Option<OscStatusObservation>,
}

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

/// Result of attempting to inject a prompt into a live Rex block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptInjectionResult {
    /// Target block's OSC 7501 root status is `blocked`; no bytes were written.
    HeldInteractiveBlocked {
        /// Reason the human/TUI is blocked (`permission`, `question`, `auth`), if reported.
        kind: Option<OscBlockedKind>,
    },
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
    /// Server failed `rex.control.v1` or API revision `18` handshake.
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
    attached: HashSet<String>,
    default_timeout: Duration,
}

#[derive(Debug, Clone)]
struct RexEvent {
    event_type: String,
    payload: Value,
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

    /// Connect to Rex and complete the `rex.control.v1` revision-18 handshake.
    ///
    /// # Errors
    ///
    /// Returns [`RexError::Unavailable`] if the socket cannot connect, or
    /// [`RexError::Incompatible`] if protocol/API revision negotiation fails.
    pub fn connect(&self) -> Result<RexConnection, RexError> {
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

        if let Some(proto) = response.headers().get("Sec-WebSocket-Protocol")
            && proto.to_str().ok() != Some(REX_CONTROL_SUBPROTOCOL)
        {
            return Err(RexError::Incompatible(format!(
                "unexpected Sec-WebSocket-Protocol: {proto:?}"
            )));
        }

        let hello = json!({
            "type": "hello",
            "api_revision": MAX_REX_API_REVISION,
            "api_min_revision": MIN_REX_API_REVISION,
            "client": {
                "kind": "agent",
                "name": "crestd",
                "version": env!("CARGO_PKG_VERSION"),
            }
        });
        ws.send(Message::Text(hello.to_string().into()))
            .map_err(|err| RexError::Unavailable(err.to_string()))?;

        let welcome_val = read_next_json(&mut ws)?;
        let msg_type = welcome_val
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if msg_type != "welcome" {
            return Err(RexError::Incompatible(format!(
                "expected `welcome`, got `{msg_type}`"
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
        if !(MIN_REX_API_REVISION..=MAX_REX_API_REVISION).contains(&rev) {
            return Err(RexError::Incompatible(format!(
                "server API revision {rev} outside supported range {MIN_REX_API_REVISION}..={MAX_REX_API_REVISION}"
            )));
        }

        Ok(RexConnection {
            ws,
            next_id: 1,
            events: VecDeque::new(),
            attached: HashSet::new(),
            default_timeout: self.timeout,
        })
    }

    /// Take a complete live snapshot of Rex sessions, blocks, processes, `pwd`, and OSC 7501 status.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex is unavailable, incompatible, or returns invalid payloads.
    pub fn snapshot(&self) -> Result<RexSnapshot, RexError> {
        let mut conn = self.connect()?;
        conn.snapshot()
    }
}

impl RexConnection {
    /// Ensure this control connection is attached to `session_id`.
    ///
    /// Rex requires `session.attach` before any session-scoped RPC (`session.list_blocks`,
    /// `session.new_split`, `session.set_block_label`, `block.close`, `block.method`,
    /// `block.event`) is accepted.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex rejects the attach or the transport drops.
    pub fn ensure_attached(&mut self, session_id: &str) -> Result<(), RexError> {
        if self.attached.contains(session_id) {
            return Ok(());
        }
        let _ = self.request("session.attach", &json!({ "session_id": session_id }))?;
        self.attached.insert(session_id.to_string());
        Ok(())
    }

    /// Take a live snapshot over this established connection.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex RPCs fail.
    pub fn snapshot(&mut self) -> Result<RexSnapshot, RexError> {
        let sessions_val = self.request("session.list", &json!({}))?;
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

                self.ensure_attached(&session_id)?;
                let list_blocks_val =
                    self.request("session.list_blocks", &json!({ "session_id": session_id }))?;
                let block_arr = list_blocks_val
                    .get("blocks")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        RexError::Malformed("session.list_blocks missing blocks".into())
                    })?;
                for block_val in block_arr {
                    let block_id = block_val
                        .get("block_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| RexError::Malformed("block missing block_id".into()))?;
                    let creator_name = block_val
                        .get("creator_name")
                        .and_then(Value::as_str)
                        .unwrap_or(REX_TERMINAL_CREATOR)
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

                    let mut obs = BlockObservation {
                        session_id: session_id.clone(),
                        block_id: block_id.to_string(),
                        label: block_label,
                        creator_name: creator_name.clone(),
                        placement,
                        window_id,
                        cwd: None,
                        child_pid: None,
                        foreground_pid: None,
                        foreground_name: None,
                        exited: false,
                        osc_status: None,
                    };

                    if creator_name == REX_TERMINAL_CREATOR {
                        self.populate_terminal_details(&mut obs)?;
                        // Older listings may omit the creator. They remain readable,
                        // but automatic binding needs positive terminal evidence.
                        if block_val["creator_name"] != REX_TERMINAL_CREATOR {
                            obs.child_pid = None;
                        }
                    }
                    blocks.push(obs);
                }
            }
        } else {
            // An incomplete listing must not mark every durable incarnation lost.
            return Err(RexError::Malformed("session.list missing sessions".into()));
        }

        Ok(RexSnapshot { sessions, blocks })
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
        self.ensure_attached(session_id)?;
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

    /// Spawn a new Rex terminal block running `command` in `working_directory`.
    ///
    /// Uses `session.new_split`, `session.new_window`, or `session.new_block`
    /// according to `placement` (falling back to `session.new_window` when `Split`
    /// is requested in a session with no placed blocks and no explicit anchor/window).
    /// Never emits an `"env"` key inside `options` (`additionalProperties: false` in
    /// Rex API rev 18).
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex rejects the spawn or the transport drops.
    pub fn spawn_terminal(
        &mut self,
        session_id: &str,
        placement: &SpawnPlacement,
        has_placed_blocks: bool,
        label: &str,
        working_directory: &str,
        command: &[String],
    ) -> Result<String, RexError> {
        let mut options = serde_json::Map::new();
        options.insert("cwd".into(), Value::String(working_directory.to_string()));
        if !command.is_empty() {
            options.insert(
                "command".into(),
                Value::Array(command.iter().cloned().map(Value::String).collect()),
            );
        }
        options.insert("exit".into(), json!({ "on_completion": false }));

        let (method, payload, is_detached) =
            build_spawn_request(session_id, placement, has_placed_blocks, label, options);

        self.ensure_attached(session_id)?;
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
                .and_then(|arr| arr.first())
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    RexError::Malformed(format!("{method} response missing block_ids[0]"))
                })?
                .to_string()
        };
        Ok(block_id)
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
        self.set_block_label_with_faults(session_id, block_id, label, false)
    }

    /// Update a block's display label in Rex, optionally enabling rename fault points.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if Rex rejects the rename or disconnects.
    pub fn set_block_label_with_faults(
        &mut self,
        session_id: &str,
        block_id: &str,
        label: &str,
        with_faults: bool,
    ) -> Result<(), RexError> {
        self.ensure_attached(session_id)?;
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
        Ok(())
    }

    /// Run in the same FIFO block lane as the close, immediately before the write.
    pub(crate) fn check_retire_guard(
        &mut self,
        session: &str,
        block: &str,
        guard: &RetireGuard,
    ) -> Result<(), RexError> {
        let read_failed = |e: RexError| RetireGuard::refused(&e.to_string());
        self.ensure_attached(session).map_err(read_failed)?;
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
        if terminal_exited(&process).map_err(read_failed)? || cwd.as_deref() != Some(&guard.cwd) {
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
        self.ensure_attached(session_id)?;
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

    /// Inject a prompt envelope into a Rex block using ordered `paste` + `key(enter)`.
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
    ) -> Result<PromptInjectionResult, RexError> {
        if let Some(held) = self.check_blocked_modal(session_id, block_id)? {
            return Ok(held);
        }

        // Clear pre-existing events before submitting the new prompt so post-Enter
        // observation reflects activity caused by this submission.
        self.events.clear();
        self.submit_paste_and_enter(
            session_id,
            block_id,
            text,
            Duration::ZERO,
            Some("deliver_after_paste_before_enter"),
            None,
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

    /// Submit a backend clear command (`/clear` or `/new`) to a Rex block after interactive-modal check.
    ///
    /// # Errors
    ///
    /// Returns [`RexError`] if the connection drops or Rex rejects an RPC.
    pub fn clear_block(
        &mut self,
        session_id: &str,
        block_id: &str,
        command: &str,
    ) -> Result<PromptInjectionResult, RexError> {
        if let Some(held) = self.check_blocked_modal(session_id, block_id)? {
            return Ok(held);
        }
        test_fault::pause("clear_before_write");
        self.submit_paste_and_enter(
            session_id,
            block_id,
            command,
            CLEAR_ENTER_DELAY,
            None,
            Some("clear_after_write_before_response"),
        )?;
        Ok(PromptInjectionResult::Delivered {
            evidence: SubmissionEvidence::Unchecked,
        })
    }

    fn check_blocked_modal(
        &mut self,
        session_id: &str,
        block_id: &str,
    ) -> Result<Option<PromptInjectionResult>, RexError> {
        self.ensure_attached(session_id)?;
        // Even a conflicting second root cannot override an explicit modal.
        if let Ok(status_val) = self.block_method(session_id, block_id, "program_status")
            && let Some(blocked) = root_records(&status_val).find(|r| r["state"] == "blocked")
        {
            return Ok(Some(PromptInjectionResult::HeldInteractiveBlocked {
                kind: OscBlockedKind::from_rex(blocked["kind"].as_str()),
            }));
        }
        Ok(None)
    }

    fn submit_paste_and_enter(
        &mut self,
        session_id: &str,
        block_id: &str,
        text: &str,
        enter_delay: Duration,
        after_paste_fault: Option<&str>,
        after_enter_write_fault: Option<&str>,
    ) -> Result<(), RexError> {
        let _ = self.request(
            "block.event",
            &json!({
                "session_id": session_id,
                "block_id": block_id,
                "event": {
                    "type": "paste",
                    "payload": { "text": text }
                }
            }),
        )?;

        if let Some(point) = after_paste_fault {
            test_fault::pause(point);
        }
        if !enter_delay.is_zero() {
            std::thread::sleep(enter_delay);
        }

        let _ = self.request_with_fault(
            "block.event",
            &json!({
                "session_id": session_id,
                "block_id": block_id,
                "event": {
                    "type": "key",
                    "payload": {
                        "key": "enter",
                        "mods": "",
                        "consumed_mods": "",
                        "text": "\r",
                        "unshifted_codepoint": 13,
                        "composing": false,
                        "action": "press"
                    }
                }
            }),
            after_enter_write_fault,
        )?;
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

fn parse_event_frame(val: &Value) -> Option<RexEvent> {
    if val.get("type").and_then(Value::as_str) != Some("event") {
        return None;
    }
    let outer = val.get("payload")?;
    let event_type = outer.get("type")?.as_str()?.to_string();
    let payload = outer.get("payload").cloned().unwrap_or(Value::Null);
    Some(RexEvent {
        event_type,
        payload,
    })
}

fn event_proves_activity(ev: &RexEvent, session_id: &str, block_id: &str) -> bool {
    if ev.event_type != "session_event" {
        return false;
    }
    if ev.payload.get("session_id").and_then(Value::as_str) != Some(session_id) {
        return false;
    }
    let Some(inner) = ev.payload.get("event") else {
        return false;
    };
    if inner.get("type").and_then(Value::as_str) != Some("block_event") {
        return false;
    }
    let Some(block_ev) = inner.get("payload") else {
        return false;
    };
    if block_ev.get("block_id").and_then(Value::as_str) != Some(block_id) {
        return false;
    }
    if block_ev.get("name").and_then(Value::as_str) != Some("program_status_changed") {
        return false;
    }
    let Some(data) = block_ev.get("payload") else {
        return false;
    };
    if !has_root_id(data) || !has_root_id(&data["record"]) {
        return false;
    }
    let state = data
        .get("record")
        .and_then(|r| r.get("state"))
        .and_then(Value::as_str)
        .and_then(OscState::from_rex);
    matches!(state, Some(OscState::Working | OscState::Blocked))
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
