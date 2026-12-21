//! Command-line client and receipt persistence for `crest`.

use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use thiserror::Error;

use crate::domain::{AgentId, IncarnationId, MessageId};
use crate::paths::{AmbientRexSeat, CrestPaths};
use crate::service::{CallerContext, RpcRequest, RpcResponse};

/// Embedded agent skill printed verbatim by `crest --skill`.
pub const SKILL_MARKDOWN: &str = include_str!("../skills/crest/SKILL.md");

const SKILL_REFERENCES: &[(&str, &str)] = &[
    (
        "lifecycle",
        include_str!("../skills/crest/references/lifecycle.md"),
    ),
    (
        "messaging",
        include_str!("../skills/crest/references/messaging.md"),
    ),
    (
        "scheduling",
        include_str!("../skills/crest/references/scheduling.md"),
    ),
    (
        "pull-replies",
        include_str!("../skills/crest/references/pull-replies.md"),
    ),
    (
        "socket-waiters",
        include_str!("../skills/crest/references/socket-waiters.md"),
    ),
    (
        "context-reset",
        include_str!("../skills/crest/references/context-reset.md"),
    ),
];

/// Errors parsing CLI arguments or talking to `crestd`.
#[derive(Debug, Error)]
pub enum CliError {
    #[error("{0}")]
    Usage(String),
    #[error("{0}")]
    RpcResponse(String),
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
    #[error("crestd rejected request ({code}): {}", without_code_prefix(.code, .message))]
    Rejected { code: String, message: String },
}

/// Drop a leading `<code>: ` that the daemon's message repeats from its code field.
fn without_code_prefix<'a>(code: &str, message: &'a str) -> &'a str {
    message
        .strip_prefix(code)
        .and_then(|rest| rest.strip_prefix(": "))
        .unwrap_or(message)
}

/// Top-level action selected by CLI flags/subcommands.
#[derive(Debug)]
pub enum CliAction {
    PrintSkill,
    PrintSkillReference(String),
    PrintVersion,
    PrintHelp,
    /// Help for one subcommand (`crest <command> --help` or `crest help <command>`).
    PrintCommandHelp(String),
    AgyHook {
        socket_path: PathBuf,
        caller: CallerContext,
    },
    Rpc {
        socket_path: PathBuf,
        receipt_path: PathBuf,
        request: Box<RpcRequest>,
        json_output: bool,
        rpc_json: bool,
    },
    Source {
        socket_path: PathBuf,
        caller: CallerContext,
        args: Vec<String>,
        json_output: bool,
        rpc_json: bool,
    },
    Handoff {
        socket_path: PathBuf,
        receipt_path: PathBuf,
        replace_target: String,
        idempotency_key: Option<String>,
        caller: CallerContext,
        start_params: Value,
        json_output: bool,
        rpc_json: bool,
    },
    PeerSyncRex {
        socket_path: PathBuf,
        receipt_path: PathBuf,
        caller: CallerContext,
        remote_socket: Option<String>,
        json_output: bool,
        rpc_json: bool,
    },
}

fn ambient_caller() -> Result<CallerContext, CliError> {
    let ambient = AmbientRexSeat::from_env();
    Ok(CallerContext {
        expected_database: env::var_os("CREST_EXPECT_DATABASE")
            .map(|s| {
                s.into_string()
                    .map_err(|_| CliError::Usage("CREST_EXPECT_DATABASE needs a UTF-8 path".into()))
            })
            .transpose()?,
        sender_id: None,
        native_session_id: None,
        rex_session_id: ambient.as_ref().and_then(|a| a.session_id.clone()),
        rex_block_id: ambient.map(|a| a.block_id),
    })
}

fn skill_action(mut args: impl Iterator<Item = String>) -> Result<CliAction, CliError> {
    let Some(topic) = args.next() else {
        return Ok(CliAction::PrintSkill);
    };
    if args.next().is_some() {
        return Err(CliError::Usage("usage: crest --skill [TOPIC]".into()));
    }
    Ok(CliAction::PrintSkillReference(topic))
}

fn skill_reference(topic: &str) -> Result<String, CliError> {
    SKILL_REFERENCES
        .iter()
        .find(|(name, _)| *name == topic)
        .map(|(_, text)| (*text).to_owned())
        .ok_or_else(|| {
            let topics = SKILL_REFERENCES
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>()
                .join(", ");
            CliError::Usage(format!(
                "Unknown skill topic `{topic}`. Choose from {topics}."
            ))
        })
}

/// Parse CLI arguments and environment into a [`CliAction`].
///
/// # Errors
///
/// Returns [`CliError::Usage`] on invalid flags or missing required parameters.
#[allow(clippy::too_many_lines)]
pub fn parse_args<I>(args: I) -> Result<CliAction, CliError>
where
    I: IntoIterator<Item = String>,
{
    let paths = CrestPaths::from_env();

    let mut socket_path = paths.socket_path;
    let receipt_path = paths.receipt_path;
    let (mut json_output, mut rpc_json) = (false, false);
    let mut idempotency_key: Option<String> = None;
    let mut caller = ambient_caller()?;

    let mut iter = args.into_iter();
    let _bin = iter.next();

    let mut rest: Vec<String> = Vec::new();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            // The agent CLI owns everything after the separator and every --arg value.
            // In particular, OpenCode's --session must never change the Crest caller.
            "--" if matches!(rest.first().map(String::as_str), Some("start" | "handoff")) => {
                rest.push(arg);
                rest.extend(iter);
                break;
            }
            "--arg" | "--body" | "--file" | "--env" | "--executable" if !rest.is_empty() => {
                let value = next_value(&mut iter, &arg)?;
                rest.extend([arg, value]);
            }
            "--skill" => return skill_action(iter),
            "--version" | "-V" => return Ok(CliAction::PrintVersion),
            "--help" | "-h" => return Ok(help_for(&rest)),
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
            "--rex-session" if rest.is_empty() => {
                caller.rex_session_id = Some(next_value(&mut iter, "--rex-session")?);
            }
            "--rex-block" if rest.is_empty() => {
                caller.rex_block_id = Some(next_value(&mut iter, "--rex-block")?);
            }
            "--idempotency-key" => {
                idempotency_key = Some(next_value(&mut iter, "--idempotency-key")?);
            }
            "--json" => json_output = true,
            "--rpc-json" => rpc_json = true,
            _ => rest.push(arg),
        }
    }

    let Some((sub, tail)) = rest.split_first() else {
        return Ok(CliAction::PrintHelp);
    };
    if sub == "help" {
        return Ok(help_for(tail));
    }
    if sub == "session-report" && tail == ["--hook", "agy"] {
        return agy_hook_action(
            socket_path,
            caller,
            idempotency_key.is_some() || rpc_json || json_output,
        );
    }
    if sub == "source" {
        return source_action(
            socket_path,
            caller,
            tail,
            json_output,
            rpc_json,
            idempotency_key.is_some(),
        );
    }
    if sub == "handoff" {
        let (replace_target, start_params) = parse_handoff(tail)?;
        return Ok(CliAction::Handoff {
            socket_path,
            receipt_path,
            replace_target,
            idempotency_key,
            caller,
            start_params,
            json_output,
            rpc_json,
        });
    }
    if sub == "peer" && tail.first().map(String::as_str) == Some("sync-rex") {
        let remote_socket = parse_peer_sync_rex(&tail[1..])?;
        return Ok(CliAction::PeerSyncRex {
            socket_path,
            receipt_path,
            caller,
            remote_socket,
            json_output,
            rpc_json,
        });
    }

    let (method, params) = dispatch_subcommand(sub, tail)?;

    Ok(CliAction::Rpc {
        socket_path,
        receipt_path,
        json_output,
        rpc_json,
        request: Box::new(RpcRequest {
            method: method.into(),
            idempotency_key,
            caller,
            params,
        }),
    })
}

fn help_for(args: &[String]) -> CliAction {
    args.first()
        .cloned()
        .map_or(CliAction::PrintHelp, CliAction::PrintCommandHelp)
}

fn agy_hook_action(
    socket_path: PathBuf,
    caller: CallerContext,
    has_overrides: bool,
) -> Result<CliAction, CliError> {
    if caller != ambient_caller()? || has_overrides {
        return Err(CliError::Usage(
            "session-report --hook agy uses the current Rex block and the agy response format"
                .into(),
        ));
    }
    Ok(CliAction::AgyHook {
        socket_path,
        caller,
    })
}

fn source_action(
    socket_path: PathBuf,
    caller: CallerContext,
    tail: &[String],
    json_output: bool,
    rpc_json: bool,
    has_key: bool,
) -> Result<CliAction, CliError> {
    if caller != ambient_caller()? || has_key {
        return Err(CliError::Usage(
            "source uses the current Rex block and Codex session".into(),
        ));
    }
    Ok(CliAction::Source {
        socket_path,
        caller,
        args: tail.to_vec(),
        json_output,
        rpc_json,
    })
}

fn dispatch_subcommand(sub: &str, tail: &[String]) -> Result<(&'static str, Value), CliError> {
    match sub {
        "start" => Ok(("start", parse_start(tail)?)),
        "adopt" => Ok(("adopt", parse_adopt(tail)?)),
        "rename" => Ok(("rename", parse_rename(tail)?)),
        "session-report" => Ok(("session_report", parse_session_report(tail)?)),
        "who" => Ok(("who", parse_who(tail)?)),
        "whoami" if tail.is_empty() => Ok(("whoami", json!({}))),
        "whoami" => Err(CliError::Usage(
            "whoami takes no target. Use who <alias> --resolve".into(),
        )),
        "name-info" => Ok(("name_info", parse_name_info(tail)?)),
        "attribution" => Ok(("attribution", parse_attribution(tail)?)),
        "report" => Ok(("report", parse_report(tail)?)),
        "notice" => Ok(("notice", parse_notice(tail)?)),
        "tell" => Ok(("tell", parse_tell(tail)?)),
        "schedules" => Ok(("schedule_list", parse_schedule_list(tail)?)),
        "schedule-cancel" => Ok(("schedule_cancel", parse_schedule_cancel(tail)?)),
        "ask" => Ok(("ask", parse_ask(tail)?)),
        "reply" => Ok(("reply", parse_reply(tail)?)),
        "ask-info" => Ok(("ask_info", parse_ask_id_only(tail, "ask-info")?)),
        "pending" => Ok(("pending", parse_pending(tail)?)),
        "reminder-snooze" => Ok(("reminder_snooze", parse_snooze(tail)?)),
        "reminder-interval" => Ok(("reminder_interval", parse_reminder_interval(tail)?)),
        "reminder-disable" => Ok((
            "reminder_disable",
            parse_ask_id_only(tail, "reminder-disable")?,
        )),
        "cancel" => Ok(("cancel", parse_cancel(tail)?)),
        "retire" => Ok(("retire", parse_retire(tail)?)),
        "clear" => Ok(("clear", parse_clear(tail)?)),
        "renew" => Ok(("renew", parse_renew(tail)?)),
        "renew-cancel" => Ok(("renew_cancel", parse_renew_cancel(tail)?)),
        "waiter-register" => Ok(("waiter_register", parse_waiter_register(tail)?)),
        "waiter-retire" => Ok(("waiter_retire", parse_waiter_retire(tail)?)),
        "replies-claim" => Ok(("replies_claim", parse_replies_claim(tail)?)),
        "replies" => Ok(("replies_poll", parse_replies(tail)?)),
        "replies-ack" => Ok(("replies_ack", parse_replies_ack(tail)?)),
        "notices" => Ok(("notices", parse_notices(tail)?)),
        "recover" => Ok(("recover", json!({}))),
        "peer" => parse_peer(tail),
        other => Err(CliError::Usage(format!(
            "unknown subcommand `{other}`; run `crest --help`"
        ))),
    }
}

// Harness lookups and background reports must not overwrite an operator's receipt.
fn native_rpc<'a>(
    socket_path: &'a Path,
    caller: &'a CallerContext,
) -> impl FnMut(&str, Value) -> Result<Value, String> + 'a {
    move |method, params| {
        let request = RpcRequest {
            caller: caller.clone(),
            method: method.into(),
            params,
            idempotency_key: None,
        };
        let response = send_rpc(socket_path, &request).map_err(|e| e.to_string())?;
        if !response.ok {
            return Err(response
                .error
                .map_or_else(|| "Crest request failed".into(), |e| e.message));
        }
        response.result.ok_or_else(|| "No Crest record".into())
    }
}

/// Execute a parsed [`CliAction`] and return formatted stdout text.
///
/// # Errors
///
/// Returns [`CliError`] on I/O, transport, or daemon rejection failure.
pub fn execute(action: CliAction) -> Result<String, CliError> {
    match action {
        CliAction::PrintSkill => Ok(SKILL_MARKDOWN.to_string()),
        CliAction::PrintSkillReference(topic) => skill_reference(&topic),
        CliAction::PrintVersion => Ok(format!("crest {}\n", env!("CARGO_PKG_VERSION"))),
        CliAction::PrintHelp => Ok(crate::cli_help::overview()),
        CliAction::PrintCommandHelp(cmd) => crate::cli_help::command(&cmd).ok_or_else(|| {
            CliError::Usage(format!("unknown subcommand `{cmd}`; run `crest --help`"))
        }),
        CliAction::AgyHook {
            socket_path,
            caller,
        } => {
            // Registration is best effort. A global hook must also allow ordinary
            // sessions outside Rex and sessions without a running Crest daemon.
            let launch = env::var_os("CREST_INCARNATION_ID");
            let _ = crate::agy::report(
                io::stdin().lock(),
                &caller,
                launch.as_deref().map(|id| id.to_str().unwrap_or_default()),
                native_rpc(&socket_path, &caller),
            );
            Ok("{}\n".into())
        }
        CliAction::Source {
            socket_path,
            caller,
            args,
            json_output,
            rpc_json,
        } => {
            // A prompt belongs in the requesting terminal only. Keep the
            // transcript outside the daemon, SQLite, and command receipts.
            let response =
                match crate::codex::source(&args, &caller, native_rpc(&socket_path, &caller)) {
                    Ok(data) => RpcResponse::success(data),
                    Err(message) => RpcResponse::failure("source_unavailable", message),
                };
            format_response(response, json_output, rpc_json)
        }
        CliAction::Rpc {
            socket_path,
            receipt_path,
            request,
            json_output,
            rpc_json,
        } => execute_rpc(&socket_path, &receipt_path, &request, json_output, rpc_json),
        CliAction::Handoff {
            socket_path,
            receipt_path,
            replace_target,
            idempotency_key,
            caller,
            mut start_params,
            json_output,
            rpc_json,
        } => {
            let replace_inc_id =
                resolve_handoff_predecessor(&socket_path, &caller, &replace_target)?;
            if let Value::Object(ref mut map) = start_params {
                map.insert("replace_incarnation_id".into(), json!(replace_inc_id));
            }
            let req = RpcRequest {
                method: "handoff".into(),
                idempotency_key,
                caller,
                params: start_params,
            };
            execute_rpc(&socket_path, &receipt_path, &req, json_output, rpc_json)
        }
        CliAction::PeerSyncRex {
            socket_path,
            receipt_path,
            caller,
            remote_socket,
            json_output,
            rpc_json,
        } => execute_peer_sync_rex(
            &socket_path,
            &receipt_path,
            &caller,
            remote_socket.as_deref(),
            json_output,
            rpc_json,
        ),
    }
}

fn execute_rpc(
    socket_path: &Path,
    receipt_path: &Path,
    request: &RpcRequest,
    json_output: bool,
    rpc_json: bool,
) -> Result<String, CliError> {
    let response = send_rpc(socket_path, request)?;
    persist_receipt(receipt_path, &response)?;
    format_response(response, json_output, rpc_json)
}

fn format_response(
    response: RpcResponse,
    json_output: bool,
    rpc_json: bool,
) -> Result<String, CliError> {
    if rpc_json {
        let line = serde_json::to_string(&response)?;
        return if response.ok {
            Ok(format!("{line}\n"))
        } else {
            Err(CliError::RpcResponse(line))
        };
    }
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

fn resolve_handoff_predecessor(
    socket_path: &Path,
    caller: &CallerContext,
    replace_target: &str,
) -> Result<IncarnationId, CliError> {
    if let Ok(inc_id) = replace_target.parse::<IncarnationId>() {
        return Ok(inc_id);
    }
    let who_req = RpcRequest {
        method: "who".into(),
        idempotency_key: None,
        caller: caller.clone(),
        params: json!({ "name": replace_target, "refresh": true }),
    };
    let who_resp = send_rpc(socket_path, &who_req)?;
    if !who_resp.ok {
        let err = who_resp.error.unwrap_or(crate::service::RpcErrorBody {
            code: "unknown".into(),
            message: "who failed".into(),
        });
        return Err(CliError::Rejected {
            code: err.code,
            message: err.message,
        });
    }
    let agents = who_resp
        .result
        .as_ref()
        .and_then(|v| v.get("agents"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    match agents.as_slice() {
        [only] => {
            let state = only["incarnation_state"].as_str().unwrap_or("");
            if state != "ready" {
                return Err(CliError::Rejected {
                    code: "handoff_not_ready".into(),
                    message: format!("agent `{replace_target}` is not `ready` (state={state})"),
                });
            }
            let raw_id = only["incarnation_id"]
                .as_i64()
                .ok_or_else(|| CliError::Rejected {
                    code: "not_found".into(),
                    message: format!("agent `{replace_target}` has no incarnation_id"),
                })?;
            IncarnationId::new(raw_id).map_err(|e| CliError::Usage(e.to_string()))
        }
        [] => Err(CliError::Rejected {
            code: "not_found".into(),
            message: format!("no ready agent named `{replace_target}` for handoff"),
        }),
        _ => Err(CliError::Rejected {
            code: "ambiguous_alias".into(),
            message: format!("multiple agents match `{replace_target}`; pass incarnation ID"),
        }),
    }
}

fn send_rpc(socket_path: &Path, request: &RpcRequest) -> Result<RpcResponse, CliError> {
    let mut stream = UnixStream::connect(socket_path).map_err(|source| CliError::Transport {
        path: socket_path.display().to_string(),
        source,
    })?;
    let extra_wait_ms = request
        .params
        .get("timeout_ms")
        .and_then(Value::as_u64)
        .map_or(0, |ms| ms.min(60_000) + 10_000);
    let startup_ms = request.params["readiness_timeout_ms"]
        .as_u64()
        .unwrap_or(0)
        .min(300_000);
    let read_timeout = Duration::from_millis(extra_wait_ms.max(30_000).max(startup_ms + 15_000));
    stream
        .set_read_timeout(Some(read_timeout))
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
    use std::os::unix::fs::OpenOptionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    if let Some(parent) = receipt_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut tmp_os = receipt_path.as_os_str().to_os_string();
    tmp_os.push(format!(".tmp.{}.{seq}", std::process::id()));
    let tmp = PathBuf::from(tmp_os);
    let mut line = serde_json::to_vec(response)?;
    line.push(b'\n');
    // A reply or live report may contain private messages. Keep the staging
    // file private from its first byte, even under a permissive shell umask.
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    if let Err(e) = file
        .write_all(&line)
        .and_then(|()| fs::rename(&tmp, receipt_path))
    {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    Ok(())
}

fn next_value<I>(iter: &mut I, flag: &str) -> Result<String, CliError>
where
    I: Iterator<Item = String>,
{
    iter.next()
        .ok_or_else(|| CliError::Usage(format!("{flag} requires a value")))
}

fn parse_handoff(args: &[String]) -> Result<(String, Value), CliError> {
    let mut replace_target: Option<String> = None;
    let mut start_args = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if matches!(
            args[i].as_str(),
            "--arg" | "--body" | "--file" | "--env" | "--executable"
        ) {
            start_args.push(args[i].clone());
            start_args.push(take_arg(args, i + 1, &args[i])?);
            i += 2;
            continue;
        }
        if args[i] == "--replace" {
            i += 1;
            replace_target = Some(take_arg(args, i, "--replace")?);
            i += 1;
            continue;
        }
        if args[i] == "--" {
            start_args.extend(args[i..].iter().cloned());
            break;
        }
        start_args.push(args[i].clone());
        i += 1;
    }
    let replace_target = replace_target
        .ok_or_else(|| CliError::Usage("handoff requires --replace ID|ALIAS".into()))?;
    let start_params = parse_start(&start_args)?;
    Ok((replace_target, start_params))
}

#[allow(clippy::too_many_lines)]
fn parse_start(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut cwd: Option<String> = None;
    let mut host: Option<String> = None;
    let mut backend = "codex".to_string();
    let mut executable = None;
    let mut rex_session_id: Option<String> = None;
    let mut wait_ready = false;
    let mut readiness_timeout_ms: u64 = 5_000;
    let mut parentless = false;
    let mut parent_id: Option<AgentId> = None;
    let mut logical_id: Option<AgentId> = None;
    let mut requested_model: Option<String> = None;
    let mut requested_provider: Option<String> = None;
    let mut requested_effort: Option<String> = None;
    let mut placement = "split".to_string();
    let mut split_direction = "horizontal".to_string();
    let mut split_side = "after".to_string();
    let mut anchor_block: Option<String> = None;
    let mut window_id: Option<String> = None;
    let mut window_label: Option<String> = None;
    let mut ratio: Option<f64> = None;
    let mut focus = false;
    let mut initial_kind: Option<String> = None;
    let mut body = BodySource::default();
    let mut remind_after_ms: Option<i64> = None;
    let mut no_remind = false;
    let mut reply_delivery: Option<String> = None;
    let mut from_operator = false;
    let mut settle_ms: u64 = 500;
    let mut backend_args = Vec::new();
    let mut environment = Vec::new();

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
            "--host" => {
                i += 1;
                host = Some(take_arg(args, i, "--host")?);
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
            "--readiness-timeout-ms" | "--timeout-ms" => {
                i += 1;
                let raw = take_arg(args, i, args[i - 1].as_str())?;
                readiness_timeout_ms = raw
                    .parse::<u64>()
                    .map_err(|e| CliError::Usage(format!("invalid timeout ms: {e}")))?;
            }
            "--parentless" => parentless = true,
            "--parent-id" => {
                i += 1;
                parent_id = Some(
                    take_arg(args, i, "--parent-id")?
                        .parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--logical-id" => {
                i += 1;
                logical_id = Some(
                    take_arg(args, i, "--logical-id")?
                        .parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--requested-model" => {
                i += 1;
                requested_model = Some(take_arg(args, i, "--requested-model")?);
            }
            "--requested-provider" => {
                i += 1;
                requested_provider = Some(take_arg(args, i, "--requested-provider")?);
            }
            "--requested-effort" => {
                i += 1;
                requested_effort = Some(take_arg(args, i, "--requested-effort")?);
            }
            "--placement" => {
                i += 1;
                placement = take_arg(args, i, "--placement")?;
            }
            "--split-direction" => {
                i += 1;
                split_direction = take_arg(args, i, "--split-direction")?;
            }
            "--split-side" => {
                i += 1;
                split_side = take_arg(args, i, "--split-side")?;
            }
            "--anchor-block" => {
                i += 1;
                anchor_block = Some(take_arg(args, i, "--anchor-block")?);
            }
            "--window-id" => {
                i += 1;
                window_id = Some(take_arg(args, i, "--window-id")?);
            }
            "--window-label" => {
                i += 1;
                window_label = Some(take_arg(args, i, "--window-label")?);
            }
            "--ratio" => {
                i += 1;
                let raw = take_arg(args, i, "--ratio")?;
                ratio = Some(
                    raw.parse::<f64>()
                        .map_err(|e| CliError::Usage(format!("invalid --ratio: {e}")))?,
                );
            }
            "--focus" => focus = true,
            "--tell" => {
                if initial_kind.is_some() {
                    return Err(CliError::Usage(
                        "specify at most one of --tell or --ask".into(),
                    ));
                }
                initial_kind = Some("tell".into());
            }
            "--ask" => {
                if initial_kind.is_some() {
                    return Err(CliError::Usage(
                        "specify at most one of --tell or --ask".into(),
                    ));
                }
                initial_kind = Some("ask".into());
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
            "--remind-after-ms" => {
                i += 1;
                let raw = take_arg(args, i, "--remind-after-ms")?;
                remind_after_ms = Some(
                    raw.parse::<i64>()
                        .map_err(|e| CliError::Usage(format!("invalid --remind-after-ms: {e}")))?,
                );
            }
            "--no-remind" => no_remind = true,
            "--reply-delivery" => {
                i += 1;
                let val = take_arg(args, i, "--reply-delivery")?;
                if val != "inject" && val != "pull" {
                    return Err(CliError::Usage(format!(
                        "--reply-delivery must be inject or pull, not `{val}`"
                    )));
                }
                reply_delivery = Some(val);
            }
            "--from-operator" => from_operator = true,
            "--settle-ms" => {
                i += 1;
                let raw = take_arg(args, i, "--settle-ms")?;
                settle_ms = raw
                    .parse::<u64>()
                    .map_err(|e| CliError::Usage(format!("invalid --settle-ms: {e}")))?;
            }
            "--executable" => {
                i += 1;
                executable = Some(take_arg(args, i, "--executable")?);
            }
            "--env" => {
                i += 1;
                environment.push(take_arg(args, i, "--env")?);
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

    if parentless && parent_id.is_some() {
        return Err(CliError::Usage(
            "specify either --parentless or --parent-id, not both".into(),
        ));
    }

    if reply_delivery.is_some() && initial_kind.as_deref() != Some("ask") {
        return Err(CliError::Usage(
            "start --reply-delivery is only valid with --ask".into(),
        ));
    }
    if from_operator && initial_kind.as_deref() == Some("ask") {
        return Err(CliError::Usage(
            "start --ask cannot use --from-operator; asks require an agent sender".into(),
        ));
    }
    if from_operator && initial_kind.is_none() {
        return Err(CliError::Usage(
            "start --from-operator requires --tell".into(),
        ));
    }

    let initial_body = if initial_kind.is_some() {
        Some(body.read_text()?)
    } else if !matches!(body, BodySource::None) {
        return Err(CliError::Usage(
            "--body/--file/--stdin on `start` requires --tell or --ask".into(),
        ));
    } else {
        None
    };

    let cwd = match cwd {
        Some(c) if c.trim().is_empty() => {
            return Err(CliError::Usage("--cwd must not be empty".into()));
        }
        Some(c) if host.is_some() => c,
        Some(c) => std::path::absolute(c)?.to_string_lossy().into_owned(),
        None if host.is_some() => {
            return Err(CliError::Usage(
                "start --host requires an explicit --cwd on the remote host".into(),
            ));
        }
        None => env::current_dir()?.to_string_lossy().into_owned(),
    };

    // Older daemons accept only a string. They must reject a pinned launch
    // instead of ignoring a new optional field and searching PATH.
    let backend = match executable {
        Some(path) => json!({"kind": backend, "executable": path}),
        None => Value::String(backend),
    };
    Ok(json!({
        "name": name,
        "cwd": cwd,
        "host": host,
        "backend": backend,
        "args": backend_args,
        "environment": environment,
        "rex_session_id": rex_session_id,
        "wait_ready": wait_ready,
        "readiness_timeout_ms": readiness_timeout_ms,
        "parentless": parentless,
        "parent_id": parent_id,
        "logical_id": logical_id,
        "requested_model": requested_model,
        "requested_provider": requested_provider,
        "requested_effort": requested_effort,
        "placement": placement,
        "split_direction": split_direction,
        "split_side": split_side,
        "anchor_block": anchor_block,
        "window_id": window_id,
        "window_label": window_label,
        "ratio": ratio,
        "focus": focus,
        "initial_kind": initial_kind,
        "initial_body": initial_body,
        "remind_after_ms": remind_after_ms,
        "no_remind": no_remind,
        "reply_delivery": reply_delivery.unwrap_or_else(|| "inject".to_string()),
        "from_operator": from_operator,
        "settle_ms": settle_ms,
    }))
}

fn parse_adopt(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut backend: Option<String> = None;
    let mut rex_session_id: Option<String> = None;
    let mut rex_block_id: Option<String> = None;
    let mut logical_id: Option<AgentId> = None;
    let mut parentless = false;
    let mut parent_id: Option<AgentId> = None;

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
            "--logical-id" => {
                i += 1;
                logical_id = Some(
                    take_arg(args, i, "--logical-id")?
                        .parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--parentless" => parentless = true,
            "--parent-id" => {
                i += 1;
                parent_id = Some(
                    take_arg(args, i, "--parent-id")?
                        .parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!("unexpected `adopt` arg `{other}`")));
            }
        }
        i += 1;
    }

    if parentless && parent_id.is_some() {
        return Err(CliError::Usage(
            "specify either --parentless or --parent-id, not both".into(),
        ));
    }

    Ok(json!({
        "name": name,
        "backend": backend,
        "rex_session_id": rex_session_id,
        "rex_block_id": rex_block_id,
        "logical_id": logical_id,
        "parentless": parentless,
        "parent_id": parent_id,
    }))
}

fn parse_rename(args: &[String]) -> Result<Value, CliError> {
    let mut target: Option<String> = None;
    let mut new_name: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--name" => {
                i += 1;
                new_name = Some(take_arg(args, i, "--name")?);
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `rename` flag `{other}`"
                )));
            }
            pos if target.is_none() => target = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `rename` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let new_name =
        new_name.ok_or_else(|| CliError::Usage("rename requires --name NEW-NAME".into()))?;
    Ok(json!({ "target": target, "new_name": new_name }))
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
    let mut host: Option<String> = None;
    let mut rex_block_id: Option<String> = None;
    let mut agent_id: Option<AgentId> = None;
    let mut incarnation_id: Option<IncarnationId> = None;
    let mut all = false;
    let mut history = false;
    let mut resolve = false;
    let mut refresh = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--all" => all = true,
            "--history" => history = true,
            "--resolve" => resolve = true,
            "--refresh" => refresh = true,
            "--host" => {
                i += 1;
                host = Some(take_arg(args, i, "--host")?);
            }
            "--rex-block" => {
                i += 1;
                rex_block_id = Some(take_arg(args, i, "--rex-block")?);
            }
            "--agent-id" => {
                i += 1;
                agent_id = Some(
                    take_arg(args, i, "--agent-id")?
                        .parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--incarnation-id" => {
                i += 1;
                incarnation_id = Some(
                    take_arg(args, i, "--incarnation-id")?
                        .parse::<IncarnationId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!("unexpected `who` flag `{other}`")));
            }
            pos if name.is_none() => name = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!("unexpected `who` arg `{other}`")));
            }
        }
        i += 1;
    }
    if usize::from(history) + usize::from(resolve) + usize::from(refresh) > 1 {
        return Err(CliError::Usage(
            "--history, --resolve, and --refresh are mutually exclusive".into(),
        ));
    }
    Ok(json!({
        "name": name,
        "host": host,
        "rex_block_id": rex_block_id,
        "agent_id": agent_id,
        "incarnation_id": incarnation_id,
        "all": all,
        "history": history,
        "resolve": resolve,
        "refresh": refresh,
    }))
}

fn parse_name_info(args: &[String]) -> Result<Value, CliError> {
    if args.len() != 1 || args[0].starts_with('-') {
        return Err(CliError::Usage("name-info requires <alias>".into()));
    }
    Ok(json!({ "name": args[0] }))
}

fn parse_attribution(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut rex_block_id: Option<String> = None;
    let mut agent_id: Option<AgentId> = None;
    let mut incarnation_id: Option<IncarnationId> = None;
    let mut refresh = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--refresh" => refresh = true,
            "--rex-block" => {
                i += 1;
                rex_block_id = Some(take_arg(args, i, "--rex-block")?);
            }
            "--agent-id" => {
                i += 1;
                agent_id = Some(
                    take_arg(args, i, "--agent-id")?
                        .parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--incarnation-id" => {
                i += 1;
                incarnation_id = Some(
                    take_arg(args, i, "--incarnation-id")?
                        .parse::<IncarnationId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `attribution` flag `{other}`"
                )));
            }
            pos if name.is_none() => name = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `attribution` arg `{other}`"
                )));
            }
        }
        i += 1;
    }

    Ok(json!({
        "name": name,
        "rex_block_id": rex_block_id,
        "agent_id": agent_id,
        "incarnation_id": incarnation_id,
        "refresh": refresh,
    }))
}

fn parse_report(args: &[String]) -> Result<Value, CliError> {
    let mut live = false;
    let mut active = false;
    for arg in args {
        match arg.as_str() {
            "--live" => live = true,
            "--active" => active = true,
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `report` arg `{other}`"
                )));
            }
        }
    }
    Ok(json!({ "live": live, "active": active }))
}

fn parse_notice(args: &[String]) -> Result<Value, CliError> {
    let mut body = BodySource::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--body" => {
                i += 1;
                body.set_inline(take_arg(args, i, "--body")?)?;
            }
            "--file" => {
                i += 1;
                body.set_file(take_arg(args, i, "--file")?)?;
            }
            "--stdin" => body.set_stdin()?,
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `notice` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let text = body.read_text()?;
    Ok(json!({ "body": text }))
}

#[allow(clippy::too_many_lines)]
fn parse_tell(args: &[String]) -> Result<Value, CliError> {
    let mut recipient: Option<String> = None;
    let mut recipient_id: Option<AgentId> = None;
    let mut host: Option<String> = None;
    let mut body = BodySource::default();
    let mut from_operator = false;
    let mut due_in_ms: Option<i64> = None;
    let mut due_at_ms: Option<i64> = None;
    let mut every_ms: Option<i64> = None;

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
            "--from-operator" => from_operator = true,
            "--host" => {
                i += 1;
                host = Some(take_arg(args, i, "--host")?);
            }
            "--reply-delivery" => {
                return Err(CliError::Usage(
                    "tell does not accept --reply-delivery".into(),
                ));
            }
            "--due-in" => {
                if due_in_ms.is_some() || due_at_ms.is_some() {
                    return Err(CliError::Usage(
                        "tell allows at most one of --due-in, --due-at, or --due-at-ms".into(),
                    ));
                }
                i += 1;
                let raw = take_arg(args, i, "--due-in")?;
                due_in_ms = Some(parse_duration_ms(&raw)?);
            }
            "--due-at" => {
                if due_in_ms.is_some() || due_at_ms.is_some() {
                    return Err(CliError::Usage(
                        "tell allows at most one of --due-in, --due-at, or --due-at-ms".into(),
                    ));
                }
                i += 1;
                let raw = take_arg(args, i, "--due-at")?;
                due_at_ms = Some(crate::time::parse_rfc3339_ms(&raw).map_err(CliError::Usage)?);
            }
            "--due-at-ms" => {
                if due_in_ms.is_some() || due_at_ms.is_some() {
                    return Err(CliError::Usage(
                        "tell allows at most one of --due-in, --due-at, or --due-at-ms".into(),
                    ));
                }
                i += 1;
                let raw = take_arg(args, i, "--due-at-ms")?;
                let ms: i64 = raw
                    .parse()
                    .map_err(|_| CliError::Usage(format!("invalid --due-at-ms `{raw}`")))?;
                if ms < 0 {
                    return Err(CliError::Usage(
                        "--due-at-ms must be a non-negative integer".into(),
                    ));
                }
                due_at_ms = Some(ms);
            }
            "--every" => {
                i += 1;
                let raw = take_arg(args, i, "--every")?;
                every_ms = Some(parse_duration_ms(&raw)?);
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
        "host": host,
        "body": body_text,
        "from_operator": from_operator,
        "due_in_ms": due_in_ms,
        "due_at_ms": due_at_ms,
        "every_ms": every_ms,
    }))
}

fn parse_schedule_list(args: &[String]) -> Result<Value, CliError> {
    let mut agent: Option<String> = None;
    let mut agent_id: Option<AgentId> = None;
    let mut all = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--agent" => {
                i += 1;
                agent = Some(take_arg(args, i, "--agent")?);
            }
            "--agent-id" => {
                i += 1;
                let raw = take_arg(args, i, "--agent-id")?;
                agent_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--all" => all = true,
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `schedules` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    Ok(json!({
        "agent": agent,
        "agent_id": agent_id,
        "all": all,
    }))
}

fn parse_schedule_cancel(args: &[String]) -> Result<Value, CliError> {
    let mut schedule_id: Option<crate::domain::ScheduleId> = None;
    let mut delivery_id: Option<crate::domain::DeliveryId> = None;
    let mut reason: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--delivery-id" => {
                i += 1;
                let raw = take_arg(args, i, "--delivery-id")?;
                delivery_id = Some(
                    raw.parse()
                        .map_err(|e: crate::domain::DomainError| CliError::Usage(e.to_string()))?,
                );
            }
            "--reason" => {
                i += 1;
                reason = Some(take_arg(args, i, "--reason")?);
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `schedule-cancel` flag `{other}`"
                )));
            }
            pos if schedule_id.is_none() => {
                schedule_id = Some(
                    pos.parse()
                        .map_err(|e: crate::domain::DomainError| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `schedule-cancel` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let reason =
        reason.ok_or_else(|| CliError::Usage("schedule-cancel requires --reason TEXT".into()))?;
    if schedule_id.is_none() && delivery_id.is_none() {
        return Err(CliError::Usage(
            "schedule-cancel requires <SCHEDULE_ID> or --delivery-id ID".into(),
        ));
    }
    if schedule_id.is_some() && delivery_id.is_some() {
        return Err(CliError::Usage(
            "schedule-cancel accepts either <SCHEDULE_ID> or --delivery-id ID, not both".into(),
        ));
    }
    Ok(json!({
        "schedule_id": schedule_id,
        "delivery_id": delivery_id,
        "reason": reason,
    }))
}

fn parse_ask(args: &[String]) -> Result<Value, CliError> {
    let mut recipient: Option<String> = None;
    let mut recipient_id: Option<AgentId> = None;
    let mut host: Option<String> = None;
    let mut body = BodySource::default();
    let mut remind_after_ms: Option<i64> = None;
    let mut no_remind = false;
    let mut reply_delivery = "inject".to_string();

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
            "--host" => {
                i += 1;
                host = Some(take_arg(args, i, "--host")?);
            }
            "--reply-delivery" => {
                i += 1;
                let val = take_arg(args, i, "--reply-delivery")?;
                if val != "inject" && val != "pull" {
                    return Err(CliError::Usage(format!(
                        "--reply-delivery must be inject or pull, not `{val}`"
                    )));
                }
                reply_delivery = val;
            }
            "--from-operator" => {
                return Err(CliError::Usage(
                    "ask cannot use --from-operator; asks require an agent sender".into(),
                ));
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
        "host": host,
        "body": body_text,
        "remind_after_ms": remind_after_ms,
        "no_remind": no_remind,
        "reply_delivery": reply_delivery,
    }))
}

fn parse_peer_sync_rex(args: &[String]) -> Result<Option<String>, CliError> {
    let mut remote_socket: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--remote-socket" => {
                i += 1;
                remote_socket = Some(take_arg(args, i, "--remote-socket")?);
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `peer sync-rex` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    Ok(remote_socket)
}

fn parse_peer(args: &[String]) -> Result<(&'static str, Value), CliError> {
    let Some((sub, rest)) = args.split_first() else {
        return Err(CliError::Usage(
            "peer requires a subcommand: add, list, rename, remove, or sync-rex".into(),
        ));
    };
    match sub.as_str() {
        "list" if rest.is_empty() => Ok(("peer_list", json!({}))),
        "list" => Err(CliError::Usage("peer list takes no arguments".into())),
        "rename" => {
            if rest.len() != 2 || rest.iter().any(|arg| arg.starts_with('-')) {
                return Err(CliError::Usage("peer rename requires <OLD> <NEW>".into()));
            }
            Ok((
                "peer_rename",
                json!({ "label": rest[0], "new_label": rest[1] }),
            ))
        }
        "remove" => {
            if rest.len() != 1 || rest[0].starts_with('-') {
                return Err(CliError::Usage("peer remove requires <LABEL>".into()));
            }
            Ok(("peer_remove", json!({ "label": rest[0] })))
        }
        "add" => {
            let mut label: Option<String> = None;
            let mut endpoint: Option<String> = None;
            let mut transport = "rex_forward";
            let mut remote_socket: Option<String> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--unix-socket" => {
                        transport = "unix_socket";
                        i += 1;
                        endpoint = Some(take_arg(rest, i, "--unix-socket")?);
                    }
                    "--endpoint" => {
                        i += 1;
                        endpoint = Some(take_arg(rest, i, "--endpoint")?);
                    }
                    "--remote-socket" => {
                        i += 1;
                        remote_socket = Some(take_arg(rest, i, "--remote-socket")?);
                    }
                    other if other.starts_with('-') => {
                        return Err(CliError::Usage(format!(
                            "unexpected `peer add` flag `{other}`"
                        )));
                    }
                    pos if label.is_none() => label = Some(pos.to_string()),
                    pos if endpoint.is_none() => endpoint = Some(pos.to_string()),
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected `peer add` arg `{other}`"
                        )));
                    }
                }
                i += 1;
            }
            let label = label.ok_or_else(|| {
                CliError::Usage(
                    "peer add requires <LABEL> (<REX_ENDPOINT> | --unix-socket PATH)".into(),
                )
            })?;
            let endpoint = endpoint.ok_or_else(|| {
                CliError::Usage("peer add requires <REX_ENDPOINT> (or --unix-socket PATH)".into())
            })?;
            Ok((
                "peer_add",
                json!({
                    "label": label,
                    "transport": transport,
                    "endpoint": endpoint,
                    "remote_socket": remote_socket,
                    "source": "manual",
                }),
            ))
        }
        other => Err(CliError::Usage(format!(
            "unknown `peer` subcommand `{other}`; expected add, list, rename, remove, or sync-rex"
        ))),
    }
}

fn select_rex_host_endpoint(entry: &Value) -> Option<&str> {
    if let Some(first) = entry
        .get("endpoints")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .find(|s| !s.is_empty())
        })
    {
        return Some(first);
    }
    if let Some(id) = entry
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(id);
    }
    entry
        .get("label")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn execute_peer_sync_rex(
    socket_path: &Path,
    receipt_path: &Path,
    caller: &CallerContext,
    remote_socket: Option<&str>,
    json_output: bool,
    rpc_json: bool,
) -> Result<String, CliError> {
    let rex_bin = env::var("CREST_REX_BIN").unwrap_or_else(|_| "rex".to_owned());
    let output = std::process::Command::new(&rex_bin)
        .args(["--autostart=false", "hosts", "list", "--json"])
        .output()
        .map_err(|e| CliError::Usage(format!("failed running `{rex_bin} hosts list`: {e}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(CliError::Usage(format!(
            "`{rex_bin} hosts list --json` failed: {}",
            stderr.trim()
        )));
    }
    let parsed: Value = serde_json::from_slice(&output.stdout)?;
    let hosts = parsed
        .get("hosts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut synced = Vec::new();
    let mut skipped = Vec::new();
    for entry in hosts {
        let Some(raw_label) = entry.get("label").and_then(Value::as_str) else {
            continue;
        };
        let Some(label) = crate::name::sanitize_crest_name(raw_label) else {
            skipped.push(json!({ "label": raw_label, "reason": "invalid_crest_name" }));
            continue;
        };
        let Some(endpoint) = select_rex_host_endpoint(&entry) else {
            skipped.push(json!({ "label": label, "reason": "missing_endpoint" }));
            continue;
        };
        let req = RpcRequest {
            method: "peer_add".into(),
            idempotency_key: None,
            caller: caller.clone(),
            params: json!({
                "label": label,
                "transport": "rex_forward",
                "endpoint": endpoint,
                "remote_socket": remote_socket,
                "source": "rex_hosts",
            }),
        };
        let resp = send_rpc(socket_path, &req)?;
        if resp.ok {
            synced.push(resp.result.unwrap_or(Value::Null));
        } else {
            let reason = resp.error.map_or_else(
                || "rejected".to_owned(),
                |e| format!("{}: {}", e.code, e.message),
            );
            skipped.push(json!({ "label": label, "reason": reason }));
        }
    }
    let response = RpcResponse::success(json!({ "synced": synced, "skipped": skipped }));
    persist_receipt(receipt_path, &response)?;
    format_response(response, json_output, rpc_json)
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
    let mut until_ms: Option<i64> = None;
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
            "--until-ms" => {
                i += 1;
                let raw = take_arg(args, i, "--until-ms")?;
                until_ms = Some(
                    raw.parse::<i64>()
                        .map_err(|e| CliError::Usage(format!("invalid --until-ms: {e}")))?,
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
    if duration_ms.is_some() == until_ms.is_some() {
        return Err(CliError::Usage(
            "reminder-snooze requires exactly one of --for/--ms or --until-ms".into(),
        ));
    }
    Ok(json!({ "ask_id": ask_id, "duration_ms": duration_ms, "until_ms": until_ms }))
}

fn parse_reminder_interval(args: &[String]) -> Result<Value, CliError> {
    let mut ask_id: Option<MessageId> = None;
    let mut every_ms: Option<i64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--every" => {
                i += 1;
                every_ms = Some(parse_duration_ms(&take_arg(args, i, "--every")?)?);
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `reminder-interval` flag `{other}`"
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
                    "unexpected `reminder-interval` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let ask_id =
        ask_id.ok_or_else(|| CliError::Usage("reminder-interval requires <ask-id>".into()))?;
    let every_ms = every_ms
        .ok_or_else(|| CliError::Usage("reminder-interval requires --every <DUR>".into()))?;
    Ok(json!({ "ask_id": ask_id, "every_ms": every_ms }))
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
    let mut incarnation_id: Option<IncarnationId> = None;
    let mut close_block = false;
    let mut if_idle = false;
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
            "--incarnation" => {
                i += 1;
                let raw = take_arg(args, i, "--incarnation")?;
                incarnation_id = Some(
                    raw.parse::<IncarnationId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--close-block" => close_block = true,
            "--if-idle" => if_idle = true,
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
    Ok(json!({
        "target": target,
        "agent_id": agent_id,
        "incarnation_id": incarnation_id,
        "close_block": close_block,
        "if_idle": if_idle,
    }))
}

fn parse_clear(args: &[String]) -> Result<Value, CliError> {
    let mut target: Option<String> = None;
    let mut agent_id: Option<AgentId> = None;
    let mut incarnation_id: Option<IncarnationId> = None;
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
            "--incarnation-id" | "--incarnation" => {
                i += 1;
                let raw = take_arg(args, i, "--incarnation-id")?;
                incarnation_id = Some(
                    raw.parse::<IncarnationId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `clear` flag `{other}`"
                )));
            }
            pos if target.is_none() => target = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!("unexpected `clear` arg `{other}`")));
            }
        }
        i += 1;
    }
    Ok(json!({
        "target": target,
        "agent_id": agent_id,
        "incarnation_id": incarnation_id,
    }))
}

fn parse_renew(args: &[String]) -> Result<Value, CliError> {
    let mut agent_id: Option<AgentId> = None;
    let mut incarnation_id: Option<IncarnationId> = None;
    let mut prepare_prompt: Option<String> = None;
    let mut resume_prompt: Option<String> = None;
    let mut on_timeout: Option<crate::domain::TimeoutDisposition> = None;
    let mut prepare_timeout_ms: Option<i64> = None;
    let mut due_in_ms: Option<i64> = None;
    let mut due_at_ms: Option<i64> = None;
    let mut every_ms: Option<i64> = None;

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
            "--incarnation-id" | "--incarnation" => {
                i += 1;
                let raw = take_arg(args, i, "--incarnation-id")?;
                incarnation_id = Some(
                    raw.parse::<IncarnationId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            "--prepare-prompt" => {
                i += 1;
                prepare_prompt = Some(take_arg(args, i, "--prepare-prompt")?);
            }
            "--prompt" | "--resume-prompt" => {
                i += 1;
                resume_prompt = Some(take_arg(args, i, "--prompt")?);
            }
            "--on-timeout" => {
                i += 1;
                let raw = take_arg(args, i, "--on-timeout")?;
                on_timeout = Some(
                    raw.parse()
                        .map_err(|e: crate::domain::DomainError| CliError::Usage(e.to_string()))?,
                );
            }
            "--prepare-timeout" => {
                i += 1;
                let raw = take_arg(args, i, "--prepare-timeout")?;
                prepare_timeout_ms = Some(parse_duration_ms(&raw)?);
            }
            "--due-in" | "--due-at" | "--due-at-ms" => {
                parse_renew_due_flag(args, &mut i, &mut due_in_ms, &mut due_at_ms)?;
            }
            "--every" => {
                i += 1;
                every_ms = Some(parse_duration_ms(&take_arg(args, i, "--every")?)?);
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `renew` flag `{other}`"
                )));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "renew requires exact --agent-id and --incarnation-id (not alias `{other}`)"
                )));
            }
        }
        i += 1;
    }

    let prepare_prompt = prepare_prompt
        .ok_or_else(|| CliError::Usage("renew requires --prepare-prompt TEXT".into()))?;
    let resume_prompt =
        resume_prompt.ok_or_else(|| CliError::Usage("renew requires --prompt TEXT".into()))?;
    let on_timeout = on_timeout
        .ok_or_else(|| CliError::Usage("renew requires --on-timeout abort|proceed".into()))?;
    if agent_id.is_some() != incarnation_id.is_some() {
        return Err(CliError::Usage(
            "renew requires both --agent-id and --incarnation-id, or omit both to target self"
                .into(),
        ));
    }

    Ok(json!({
        "agent_id": agent_id,
        "incarnation_id": incarnation_id,
        "prepare_prompt": prepare_prompt,
        "resume_prompt": resume_prompt,
        "on_timeout": on_timeout,
        "prepare_timeout_ms": prepare_timeout_ms.unwrap_or(15 * 60 * 1000),
        "due_in_ms": due_in_ms,
        "due_at_ms": due_at_ms,
        "every_ms": every_ms,
    }))
}

fn parse_renew_due_flag(
    args: &[String],
    index: &mut usize,
    due_in_ms: &mut Option<i64>,
    due_at_ms: &mut Option<i64>,
) -> Result<(), CliError> {
    if due_in_ms.is_some() || due_at_ms.is_some() {
        return Err(CliError::Usage(
            "renew allows at most one of --due-in, --due-at, or --due-at-ms".into(),
        ));
    }
    let flag = args[*index].as_str();
    *index += 1;
    let raw = take_arg(args, *index, flag)?;
    match flag {
        "--due-in" => *due_in_ms = Some(parse_duration_ms(&raw)?),
        "--due-at" => {
            *due_at_ms = Some(crate::time::parse_rfc3339_ms(&raw).map_err(CliError::Usage)?);
        }
        "--due-at-ms" => {
            let ms: i64 = raw
                .parse()
                .map_err(|_| CliError::Usage(format!("invalid --due-at-ms `{raw}`")))?;
            if ms < 0 {
                return Err(CliError::Usage(
                    "--due-at-ms must be a non-negative integer".into(),
                ));
            }
            *due_at_ms = Some(ms);
        }
        _ => {}
    }
    Ok(())
}

fn parse_waiter_register(args: &[String]) -> Result<Value, CliError> {
    let mut name: Option<String> = None;
    let mut parentless = false;
    let mut persistent = false;
    let mut parent_id: Option<AgentId> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--name" => {
                i += 1;
                name = Some(take_arg(args, i, "--name")?);
            }
            "--persistent" => persistent = true,
            "--parentless" => parentless = true,
            "--parent-id" => {
                i += 1;
                let raw = take_arg(args, i, "--parent-id")?;
                parent_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `waiter-register` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let name = name.ok_or_else(|| CliError::Usage("waiter-register requires --name".into()))?;
    if parentless == parent_id.is_some() {
        return Err(CliError::Usage(
            "waiter-register requires exactly one of --parentless or --parent-id".into(),
        ));
    }
    Ok(json!({
        "name": name,
        "parentless": parentless,
        "persistent": persistent,
        "parent_id": parent_id,
    }))
}

fn parse_waiter_retire(args: &[String]) -> Result<Value, CliError> {
    let mut target: Option<String> = None;
    let mut logical_id: Option<AgentId> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--logical-id" => {
                i += 1;
                let raw = take_arg(args, i, "--logical-id")?;
                logical_id = Some(
                    raw.parse::<AgentId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `waiter-retire` flag `{other}`"
                )));
            }
            pos if target.is_none() => target = Some(pos.to_string()),
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `waiter-retire` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    if target.is_some() == logical_id.is_some() {
        return Err(CliError::Usage(
            "waiter-retire requires exactly one of <alias> or --logical-id".into(),
        ));
    }
    Ok(json!({
        "target": target,
        "logical_id": logical_id,
    }))
}

fn parse_replies_claim(args: &[String]) -> Result<Value, CliError> {
    let [ask_raw] = args else {
        return Err(CliError::Usage(
            "replies-claim requires exactly one <ASK_ID>".into(),
        ));
    };
    let ask_id = ask_raw
        .parse::<MessageId>()
        .map_err(|e| CliError::Usage(e.to_string()))?;
    Ok(json!({ "ask_id": ask_id }))
}

fn parse_replies(args: &[String]) -> Result<Value, CliError> {
    let mut ask_id: Option<MessageId> = None;
    let mut after: Option<i64> = None;
    let mut lease_id: Option<crate::domain::LeaseId> = None;
    let mut timeout_ms: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--after" => {
                i += 1;
                let raw = take_arg(args, i, "--after")?;
                let cursor: i64 = raw
                    .parse()
                    .map_err(|_| CliError::Usage(format!("invalid --after cursor `{raw}`")))?;
                if cursor < 0 {
                    return Err(CliError::Usage("--after cursor must be >= 0".into()));
                }
                after = Some(cursor);
            }
            "--lease" => {
                i += 1;
                let raw = take_arg(args, i, "--lease")?;
                lease_id = Some(
                    raw.parse()
                        .map_err(|e: crate::domain::DomainError| CliError::Usage(e.to_string()))?,
                );
            }
            "--timeout" => {
                i += 1;
                let raw = take_arg(args, i, "--timeout")?;
                let ms = if raw == "0" || raw == "0s" {
                    0
                } else {
                    let parsed = parse_duration_ms(&raw)?;
                    if parsed > 60_000 {
                        return Err(CliError::Usage(
                            "replies --timeout must be at most 60s".into(),
                        ));
                    }
                    u64::try_from(parsed).unwrap_or(60_000)
                };
                timeout_ms = Some(ms);
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `replies` flag `{other}`"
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
                    "unexpected `replies` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let ask_id = ask_id.ok_or_else(|| CliError::Usage("replies requires <ASK_ID>".into()))?;
    let after = after.ok_or_else(|| CliError::Usage("replies requires --after CURSOR".into()))?;
    Ok(json!({
        "ask_id": ask_id,
        "after": after,
        "lease_id": lease_id,
        "timeout_ms": timeout_ms,
    }))
}

fn parse_replies_ack(args: &[String]) -> Result<Value, CliError> {
    let mut ask_id: Option<MessageId> = None;
    let mut message_id: Option<MessageId> = None;
    let mut lease_id: Option<crate::domain::LeaseId> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--lease" => {
                i += 1;
                let raw = take_arg(args, i, "--lease")?;
                lease_id = Some(
                    raw.parse()
                        .map_err(|e: crate::domain::DomainError| CliError::Usage(e.to_string()))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(CliError::Usage(format!(
                    "unexpected `replies-ack` flag `{other}`"
                )));
            }
            pos if ask_id.is_none() => {
                ask_id = Some(
                    pos.parse::<MessageId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            pos if message_id.is_none() => {
                message_id = Some(
                    pos.parse::<MessageId>()
                        .map_err(|e| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `replies-ack` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let ask_id = ask_id.ok_or_else(|| CliError::Usage("replies-ack requires <ASK_ID>".into()))?;
    let message_id =
        message_id.ok_or_else(|| CliError::Usage("replies-ack requires <MESSAGE_ID>".into()))?;
    let lease_id =
        lease_id.ok_or_else(|| CliError::Usage("replies-ack requires --lease ID".into()))?;
    Ok(json!({
        "ask_id": ask_id,
        "message_id": message_id,
        "lease_id": lease_id,
    }))
}

fn parse_renew_cancel(args: &[String]) -> Result<Value, CliError> {
    let mut renew_id: Option<crate::domain::RenewId> = None;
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
                    "unexpected `renew-cancel` flag `{other}`"
                )));
            }
            pos if renew_id.is_none() => {
                renew_id = Some(
                    pos.parse()
                        .map_err(|e: crate::domain::DomainError| CliError::Usage(e.to_string()))?,
                );
            }
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected `renew-cancel` arg `{other}`"
                )));
            }
        }
        i += 1;
    }
    let renew_id =
        renew_id.ok_or_else(|| CliError::Usage("renew-cancel requires <RENEW_ID>".into()))?;
    let reason =
        reason.ok_or_else(|| CliError::Usage("renew-cancel requires --reason TEXT".into()))?;
    Ok(json!({
        "renew_id": renew_id,
        "reason": reason,
    }))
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

/// Parse compact durations such as `250ms`, `30s`, `5m`, `2h`, `1d`.
///
/// # Errors
///
/// Returns [`CliError::Usage`] if the duration format is invalid or non-positive.
pub fn parse_duration_ms(raw: &str) -> Result<i64, CliError> {
    crate::time::parse_duration_ms(raw).map_err(CliError::Usage)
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{parse_peer, select_rex_host_endpoint};

    #[test]
    fn select_rex_host_endpoint_prefers_endpoints_then_id_then_label() {
        assert_eq!(
            select_rex_host_endpoint(&json!({
                "label": "mac",
                "id": "host:123",
                "endpoints": ["  ", "ssh://loca", "backup.local"]
            })),
            Some("ssh://loca")
        );
        assert_eq!(
            select_rex_host_endpoint(&json!({
                "label": "mac",
                "id": "host:123",
                "endpoints": []
            })),
            Some("host:123")
        );
        assert_eq!(
            select_rex_host_endpoint(&json!({
                "label": "mac",
                "endpoints": null
            })),
            Some("mac")
        );
        assert_eq!(select_rex_host_endpoint(&json!({})), None);
    }

    #[test]
    fn parse_peer_supports_rename() {
        let args = ["rename", "mac", "studio"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let (method, params) = parse_peer(&args).expect("parse rename");
        assert_eq!(method, "peer_rename");
        assert_eq!(params["label"], "mac");
        assert_eq!(params["new_label"], "studio");
    }
}
