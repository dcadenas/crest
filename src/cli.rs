//! Command-line client and receipt persistence for `crest`.

use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use thiserror::Error;

use crate::domain::{AgentId, MessageId};
use crate::paths::{AmbientRexSeat, CrestPaths};
use crate::service::{CallerContext, RpcRequest, RpcResponse};

/// Embedded agent skill printed verbatim by `crest --skill`.
pub const SKILL_MARKDOWN: &str = include_str!("../skills/crest/SKILL.md");

/// Errors parsing CLI arguments or talking to `crestd`.
#[derive(Debug, Error)]
pub enum CliError {
    #[error("{0}")]
    Usage(String),
    #[error("failed to read input: {0}")]
    Io(#[from] io::Error),
    #[error("failed to communicate with crestd at {path}: {source}")]
    Transport {
        path: String,
        #[source]
        source: io::Error,
    },
    #[error("crestd returned malformed JSON: {0}")]
    Malformed(#[from] serde_json::Error),
    #[error("crestd rejected request ({code}): {message}")]
    Rejected { code: String, message: String },
}

/// Top-level action selected by CLI flags/subcommands.
#[derive(Debug)]
pub enum CliAction {
    PrintSkill,
    PrintVersion,
    PrintHelp,
    Rpc {
        socket_path: PathBuf,
        receipt_path: PathBuf,
        request: Box<RpcRequest>,
        json_output: bool,
    },
}

/// Parse CLI arguments and environment into a [`CliAction`].
///
/// # Errors
///
/// Returns [`CliError::Usage`] on invalid flags or missing required parameters.
pub fn parse_args<I>(args: I) -> Result<CliAction, CliError>
where
    I: IntoIterator<Item = String>,
{
    let paths = CrestPaths::from_env();
    let ambient = AmbientRexSeat::from_env();

    let mut socket_path = paths.socket_path;
    let receipt_path = paths.receipt_path;
    let mut json_output = false;
    let mut idempotency_key: Option<String> = None;
    let mut caller = CallerContext {
        sender_id: None,
        native_session_id: None,
        rex_session_id: ambient.as_ref().map(|a| a.session_id.clone()),
        rex_block_id: ambient.map(|a| a.block_id),
    };

    let mut iter = args.into_iter().peekable();
    let _bin = iter.next();

    let mut rest = Vec::new();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--skill" => return Ok(CliAction::PrintSkill),
            "--version" | "-V" => return Ok(CliAction::PrintVersion),
            "--help" | "-h" if rest.is_empty() => return Ok(CliAction::PrintHelp),
            "--socket" => {
                socket_path = PathBuf::from(next_value(&mut iter, "--socket")?);
            }
            "--sender-id" => {
                let raw = next_value(&mut iter, "--sender-id")?;
                caller.sender_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--session" => {
                caller.native_session_id = Some(next_value(&mut iter, "--session")?);
            }
            "--rex-session" => {
                caller.rex_session_id = Some(next_value(&mut iter, "--rex-session")?);
            }
            "--rex-block" => {
                caller.rex_block_id = Some(next_value(&mut iter, "--rex-block")?);
            }
            "--idempotency-key" => {
                idempotency_key = Some(next_value(&mut iter, "--idempotency-key")?);
            }
            "--json" => json_output = true,
            _ => rest.push(arg),
        }
    }

    if rest.is_empty() {
        return Ok(CliAction::PrintHelp);
    }

    let sub = rest[0].as_str();
    let tail = &rest[1..];
    let (method, params) = match sub {
        "start" => ("start", parse_start(tail)?),
        "adopt" => ("adopt", parse_adopt(tail)?),
        "session-report" => ("session_report", parse_session_report(tail)?),
        "who" => ("who", parse_who(tail)?),
        "whoami" => ("whoami", json!({})),
        "tell" => ("tell", parse_tell(tail)?),
        "ask" => ("ask", parse_ask(tail)?),
        "reply" => ("reply", parse_reply(tail)?),
        "ask-info" => ("ask_info", parse_ask_id_only(tail, "ask-info")?),
        "pending" => ("pending", parse_pending(tail)?),
        "reminder-snooze" => ("reminder_snooze", parse_snooze(tail)?),
        "reminder-disable" => (
            "reminder_disable",
            parse_ask_id_only(tail, "reminder-disable")?,
        ),
        "cancel" => ("cancel", parse_cancel(tail)?),
        "retire" => ("retire", parse_retire(tail)?),
        "notices" => ("notices", parse_notices(tail)?),
        "recover" => ("recover", json!({})),
        "help" => return Ok(CliAction::PrintHelp),
        other => {
            return Err(CliError::Usage(format!(
                "unknown subcommand `{other}`; run `crest --help`"
            )));
        }
    };

    Ok(CliAction::Rpc {
        socket_path,
        receipt_path,
        json_output,
        request: Box::new(RpcRequest {
            method: method.into(),
            idempotency_key,
            caller,
            params,
        }),
    })
}

/// Execute a parsed [`CliAction`] and return formatted stdout text.
///
/// # Errors
///
/// Returns [`CliError`] on I/O, transport, or daemon rejection failure.
pub fn execute(action: CliAction) -> Result<String, CliError> {
    match action {
        CliAction::PrintSkill => Ok(SKILL_MARKDOWN.to_string()),
        CliAction::PrintVersion => Ok(format!("crest {}\n", env!("CARGO_PKG_VERSION"))),
        CliAction::PrintHelp => Ok(help_text().to_string()),
        CliAction::Rpc {
            socket_path,
            receipt_path,
            request,
            json_output,
        } => {
            let response = send_rpc(&socket_path, &request)?;
            persist_receipt(&receipt_path, &response)?;
            if !response.ok {
                let err = response.error.unwrap_or(crate::service::RpcErrorBody {
                    code: "unknown".into(),
                    message: "request failed".into(),
                });
                return Err(CliError::Rejected {
                    code: err.code,
                    message: err.message,
                });
            }
            let result = response.result.unwrap_or(Value::Null);
            if json_output {
                Ok(format!("{}\n", serde_json::to_string_pretty(&result)?))
            } else {
                Ok(format!("{}\n", serde_json::to_string(&result)?))
            }
        }
    }
}

fn send_rpc(socket_path: &Path, request: &RpcRequest) -> Result<RpcResponse, CliError> {
    let mut stream = UnixStream::connect(socket_path).map_err(|source| CliError::Transport {
        path: socket_path.display().to_string(),
        source,
    })?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|source| CliError::Transport {
            path: socket_path.display().to_string(),
            source,
        })?;
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .map_err(|source| CliError::Transport {
            path: socket_path.display().to_string(),
            source,
        })?;

    let mut payload = serde_json::to_vec(request)?;
    payload.push(b'\n');
    stream
        .write_all(&payload)
        .map_err(|source| CliError::Transport {
            path: socket_path.display().to_string(),
            source,
        })?;
    stream.flush().map_err(|source| CliError::Transport {
        path: socket_path.display().to_string(),
        source,
    })?;

    let mut line = String::new();
    BufReader::new(stream)
        .read_line(&mut line)
        .map_err(|source| CliError::Transport {
            path: socket_path.display().to_string(),
            source,
        })?;
    Ok(serde_json::from_str(&line)?)
}

fn persist_receipt(receipt_path: &Path, response: &RpcResponse) -> Result<(), CliError> {
    if let Some(parent) = receipt_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp = receipt_path.with_extension("tmp");
    let mut line = serde_json::to_vec(response)?;
    line.push(b'\n');
    fs::write(&tmp, &line)?;
    fs::rename(&tmp, receipt_path)?;
    Ok(())
}

fn next_value<I>(iter: &mut I, flag: &str) -> Result<String, CliError>
where
    I: Iterator<Item = String>,
{
    iter.next()
        .ok_or_else(|| CliError::Usage(format!("{flag} requires a value")))
}

fn parse_start(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut cwd: Option<String> = None;
    let mut backend = "codex".to_string();
    let mut rex_session_id: Option<String> = None;
    let mut wait_ready = false;
    let mut readiness_timeout_ms: u64 = 5_000;
    let mut backend_args = Vec::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--name" => {
                i += 1;
                name = Some(take_arg(args, i, "--name")?);
            }
            "--cwd" => {
                i += 1;
                cwd = Some(take_arg(args, i, "--cwd")?);
            }
            "--backend" => {
                i += 1;
                backend = take_arg(args, i, "--backend")?;
            }
            "--rex-session" => {
                i += 1;
                rex_session_id = Some(take_arg(args, i, "--rex-session")?);
            }
            "--wait-ready" => wait_ready = true,
            "--readiness-timeout-ms" => {
                i += 1;
                let raw = take_arg(args, i, "--readiness-timeout-ms")?;
                readiness_timeout_ms = raw
                    .parse::<u64>()
                    .map_err(|e| CliError::Usage(format!("invalid --readiness-timeout-ms: {e}")))?;
            }
            "--arg" => {
                i += 1;
                backend_args.push(take_arg(args, i, "--arg")?);
            }
            "--" => {
                backend_args.extend(args[i + 1..].iter().cloned());
                break;
            }
            other => {
                return Err(CliError::Usage(format!("unexpected `start` arg `{other}`")));
            }
        }
        i += 1;
    }

    let cwd = match cwd {
        Some(c) => c,
        None => env::current_dir()?.to_string_lossy().into_owned(),
    };

    Ok(json!({
        "name": name,
        "cwd": cwd,
        "backend": backend,
        "args": backend_args,
        "rex_session_id": rex_session_id,
        "wait_ready": wait_ready,
        "readiness_timeout_ms": readiness_timeout_ms,
    }))
}

fn parse_adopt(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut backend: Option<String> = None;
    let mut rex_session_id: Option<String> = None;
    let mut rex_block_id: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--name" => {
                i += 1;
                name = Some(take_arg(args, i, "--name")?);
            }
            "--backend" => {
                i += 1;
                backend = Some(take_arg(args, i, "--backend")?);
            }
            "--rex-session" => {
                i += 1;
                rex_session_id = Some(take_arg(args, i, "--rex-session")?);
            }
            "--rex-block" => {
                i += 1;
                rex_block_id = Some(take_arg(args, i, "--rex-block")?);
            }
            other => {
                return Err(CliError::Usage(format!("unexpected `adopt` arg `{other}`")));
            }
        }
        i += 1;
    }

    Ok(json!({
        "name": name,
        "backend": backend,
        "rex_session_id": rex_session_id,
        "rex_block_id": rex_block_id,
    }))
}

fn parse_session_report(args: &[String]) -> Result<Value, CliError> {
    let mut native_session_id: Option<String> = None;
    let mut backend = "unknown".to_string();
    let mut rex_session_id: Option<String> = None;
    let mut rex_block_id: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--session-id" => {
                i += 1;
                native_session_id = Some(take_arg(args, i, "--session-id")?);
            }
            "--backend" => {
                i += 1;
                backend = take_arg(args, i, "--backend")?;
            }
            "--rex-session" => {
                i += 1;
                rex_session_id = Some(take_arg(args, i, "--rex-session")?);
            }
            "--rex-block" => {
                i += 1;
                rex_block_id = Some(take_arg(args, i, "--rex-block")?);
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `session-report` arg `{other}`"
                )));
            }
        }
        i += 1;
    }

    let native_session_id = native_session_id
        .ok_or_else(|| CliError::Usage("session-report requires --session-id".into()))?;
    Ok(json!({
        "native_session_id": native_session_id,
        "backend": backend,
        "rex_session_id": rex_session_id,
        "rex_block_id": rex_block_id,
    }))
}

fn parse_who(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut all = false;
    for arg in args {
        if arg == "--all" {
            all = true;
        } else if arg.starts_with('-') {
            return Err(CliError::Usage(format!("unexpected `who` flag `{arg}`")));
        } else if name.is_none() {
            name = Some(arg.clone());
        } else {
            return Err(CliError::Usage("who accepts at most one alias".into()));
        }
    }
    Ok(json!({ "name": name, "all": all }))
}

fn parse_tell(args: &[String]) -> Result<Value, CliError> {
    let mut recipient: Option<String> = None;
    let mut recipient_id: Option<AgentId> = None;
    let mut body = BodySource::default();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--recipient-id" => {
                i += 1;
                let raw = take_arg(args, i, "--recipient-id")?;
                recipient_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--body" => {
                i += 1;
                body.set_inline(take_arg(args, i, "--body")?)?;
            }
            "--file" => {
                i += 1;
                body.set_file(take_arg(args, i, "--file")?)?;
            }
            "--stdin" => body.set_stdin()?,
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!("unexpected `tell` flag `{other}`")));
            }
            pos if recipient.is_none() => recipient = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!("unexpected `tell` arg `{other}`")));
            }
        }
        i += 1;
    }

    let body_text = body.read_text()?;
    Ok(json!({
        "recipient": recipient,
        "recipient_id": recipient_id,
        "body": body_text,
    }))
}

fn parse_ask(args: &[String]) -> Result<Value, CliError> {
    let mut recipient: Option<String> = None;
    let mut recipient_id: Option<AgentId> = None;
    let mut body = BodySource::default();
    let mut remind_after_ms: Option<i64> = None;
    let mut no_remind = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--recipient-id" => {
                i += 1;
                let raw = take_arg(args, i, "--recipient-id")?;
                recipient_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--remind-after-ms" => {
                i += 1;
                let raw = take_arg(args, i, "--remind-after-ms")?;
                remind_after_ms = Some(
                    raw.parse::<i64>()
                        .map_err(|e| CliError::Usage(format!("invalid --remind-after-ms: {e}")))?,
                );
            }
            "--no-remind" => no_remind = true,
            "--body" => {
                i += 1;
                body.set_inline(take_arg(args, i, "--body")?)?;
            }
            "--file" => {
                i += 1;
                body.set_file(take_arg(args, i, "--file")?)?;
            }
            "--stdin" => body.set_stdin()?,
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!("unexpected `ask` flag `{other}`")));
            }
            pos if recipient.is_none() => recipient = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!("unexpected `ask` arg `{other}`")));
            }
        }
        i += 1;
    }

    let body_text = body.read_text()?;
    Ok(json!({
        "recipient": recipient,
        "recipient_id": recipient_id,
        "body": body_text,
        "remind_after_ms": remind_after_ms,
        "no_remind": no_remind,
    }))
}

fn parse_reply(args: &[String]) -> Result<Value, CliError> {
    let mut ask_id: Option<MessageId> = None;
    let mut progress = false;
    let mut is_final = false;
    let mut body = BodySource::default();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--progress" => progress = true,
            "--final" => is_final = true,
            "--body" => {
                i += 1;
                body.set_inline(take_arg(args, i, "--body")?)?;
            }
            "--file" => {
                i += 1;
                body.set_file(take_arg(args, i, "--file")?)?;
            }
            "--stdin" => body.set_stdin()?,
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `reply` flag `{other}`"
                )));
            }
            pos if ask_id.is_none() => {
                ask_id = Some(
                    pos.parse::<MessageId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!("unexpected `reply` arg `{other}`")));
            }
        }
        i += 1;
    }

    let ask_id = ask_id.ok_or_else(|| CliError::Usage("reply requires <ask-id>".into()))?;
    let body_text = body.read_text()?;
    Ok(json!({
        "ask_id": ask_id,
        "progress": progress,
        "final": is_final,
        "body": body_text,
    }))
}

fn parse_ask_id_only(args: &[String], cmd: &str) -> Result<Value, CliError> {
    if args.len() != 1 {
        return Err(CliError::Usage(format!("{cmd} requires <ask-id>")));
    }
    let ask_id = args[0]
        .parse::<MessageId>()
        .map_err(|e| CliError::Usage(e.to_string()))?;
    Ok(json!({ "ask_id": ask_id }))
}

fn parse_pending(args: &[String]) -> Result<Value, CliError> {
    let mut agent: Option<String> = None;
    let mut mine = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--agent" => {
                i += 1;
                agent = Some(take_arg(args, i, "--agent")?);
            }
            "--mine" => mine = true,
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `pending` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    Ok(json!({ "agent": agent, "mine": mine }))
}

fn parse_snooze(args: &[String]) -> Result<Value, CliError> {
    let mut ask_id: Option<MessageId> = None;
    let mut duration_ms: Option<i64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--for" => {
                i += 1;
                let raw = take_arg(args, i, "--for")?;
                duration_ms = Some(parse_duration_ms(&raw)?);
            }
            "--ms" => {
                i += 1;
                let raw = take_arg(args, i, "--ms")?;
                duration_ms = Some(
                    raw.parse::<i64>()
                        .map_err(|e| CliError::Usage(format!("invalid --ms: {e}")))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `reminder-snooze` flag `{other}`"
                )));
            }
            pos if ask_id.is_none() => {
                ask_id = Some(
                    pos.parse::<MessageId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `reminder-snooze` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let ask_id =
        ask_id.ok_or_else(|| CliError::Usage("reminder-snooze requires <ask-id>".into()))?;
    let duration_ms = duration_ms
        .ok_or_else(|| CliError::Usage("reminder-snooze requires --for <dur> or --ms".into()))?;
    Ok(json!({ "ask_id": ask_id, "duration_ms": duration_ms }))
}

fn parse_cancel(args: &[String]) -> Result<Value, CliError> {
    let mut ask_id: Option<MessageId> = None;
    let mut reason: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--reason" => {
                i += 1;
                reason = Some(take_arg(args, i, "--reason")?);
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `cancel` flag `{other}`"
                )));
            }
            pos if ask_id.is_none() => {
                ask_id = Some(
                    pos.parse::<MessageId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `cancel` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let ask_id = ask_id.ok_or_else(|| CliError::Usage("cancel requires <ask-id>".into()))?;
    let reason = reason.ok_or_else(|| CliError::Usage("cancel requires --reason TEXT".into()))?;
    Ok(json!({ "ask_id": ask_id, "reason": reason }))
}

fn parse_retire(args: &[String]) -> Result<Value, CliError> {
    let mut target: Option<String> = None;
    let mut agent_id: Option<AgentId> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--agent-id" => {
                i += 1;
                let raw = take_arg(args, i, "--agent-id")?;
                agent_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `retire` flag `{other}`"
                )));
            }
            pos if target.is_none() => target = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `retire` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    Ok(json!({ "target": target, "agent_id": agent_id }))
}

fn parse_notices(args: &[String]) -> Result<Value, CliError> {
    let mut limit: usize = 50;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--limit" => {
                i += 1;
                let raw = take_arg(args, i, "--limit")?;
                limit = raw
                    .parse::<usize>()
                    .map_err(|e| CliError::Usage(format!("invalid --limit: {e}")))?;
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `notices` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    Ok(json!({ "limit": limit }))
}

fn take_arg(args: &[String], index: usize, flag: &str) -> Result<String, CliError> {
    args.get(index)
        .cloned()
        .ok_or_else(|| CliError::Usage(format!("{flag} requires a value")))
}

/// Parse compact durations such as `250ms`, `30s`, `5m`, `2h`.
///
/// # Errors
///
/// Returns [`CliError::Usage`] if the duration format is invalid or non-positive.
pub fn parse_duration_ms(raw: &str) -> Result<i64, CliError> {
    let trimmed = raw.trim();
    let (digits, scale) = if let Some(rest) = trimmed.strip_suffix("ms") {
        (rest, 1_i64)
    } else if let Some(rest) = trimmed.strip_suffix('s') {
        (rest, 1_000_i64)
    } else if let Some(rest) = trimmed.strip_suffix('m') {
        (rest, 60_000_i64)
    } else if let Some(rest) = trimmed.strip_suffix('h') {
        (rest, 3_600_000_i64)
    } else {
        (trimmed, 1_i64)
    };
    let n = digits
        .parse::<i64>()
        .map_err(|_| CliError::Usage(format!("invalid duration `{raw}`")))?;
    let total = n
        .checked_mul(scale)
        .filter(|v| *v > 0)
        .ok_or_else(|| CliError::Usage(format!("duration `{raw}` must be positive")))?;
    Ok(total)
}

#[derive(Default)]
enum BodySource {
    #[default]
    None,
    Inline(String),
    File(PathBuf),
    Stdin,
}

impl BodySource {
    fn set_inline(&mut self, text: String) -> Result<(), CliError> {
        if !matches!(self, Self::None) {
            return Err(CliError::Usage(
                "specify exactly one of --body, --file, or --stdin".into(),
            ));
        }
        *self = Self::Inline(text);
        Ok(())
    }

    fn set_file(&mut self, path: String) -> Result<(), CliError> {
        if !matches!(self, Self::None) {
            return Err(CliError::Usage(
                "specify exactly one of --body, --file, or --stdin".into(),
            ));
        }
        *self = Self::File(PathBuf::from(path));
        Ok(())
    }

    fn set_stdin(&mut self) -> Result<(), CliError> {
        if !matches!(self, Self::None) {
            return Err(CliError::Usage(
                "specify exactly one of --body, --file, or --stdin".into(),
            ));
        }
        *self = Self::Stdin;
        Ok(())
    }

    fn read_text(self) -> Result<String, CliError> {
        match self {
            Self::None => Err(CliError::Usage(
                "message body required (--body, --file, or --stdin)".into(),
            )),
            Self::Inline(text) => Ok(text),
            Self::File(path) => Ok(fs::read_to_string(path)?),
            Self::Stdin => {
                let mut buf = String::new();
                io::stdin().read_to_string(&mut buf)?;
                Ok(buf)
            }
        }
    }
}

fn help_text() -> &'static str {
    concat!(
        "crest — durable inter-agent coordination over Rex\n\n",
        "Global flags:\n",
        "  --socket PATH          Override crestd Unix socket\n",
        "  --sender-id ID         Explicit Crest AgentId\n",
        "  --session ID           Resolve caller by native harness session ID\n",
        "  --rex-session ID       Explicit Rex session ID (default: $REX_SESSION)\n",
        "  --rex-block ID         Explicit Rex block ID (default: $REX_BLOCK)\n",
        "  --idempotency-key KEY  Idempotency key for mutating requests\n",
        "  --json                 Pretty-print JSON output\n",
        "  --skill                Print embedded agent skill\n",
        "  --version              Print version\n\n",
        "Subcommands:\n",
        "  start [--name N] [--cwd DIR] [--backend B] [--wait-ready] [-- arg...]\n",
        "  adopt [--name N] [--backend B]\n",
        "  session-report --session-id ID [--backend B]\n",
        "  who [NAME] [--all]\n",
        "  whoami\n",
        "  tell <TARGET> (--body TEXT | --file PATH | --stdin)\n",
        "  ask <TARGET> (--body TEXT | --file PATH | --stdin) [--remind-after-ms MS | --no-remind]\n",
        "  reply <ASK_ID> (--progress | --final) (--body TEXT | --file PATH | --stdin)\n",
        "  ask-info <ASK_ID>\n",
        "  pending [--agent NAME | --mine]\n",
        "  reminder-snooze <ASK_ID> --for <DUR>\n",
        "  reminder-disable <ASK_ID>\n",
        "  cancel <ASK_ID> --reason TEXT\n",
        "  retire <TARGET>\n",
        "  notices [--limit N]\n",
        "  recover\n"
    )
}
