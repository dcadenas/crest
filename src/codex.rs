//! Local Codex adapter. Codex tools inherit the thread ID and Rex block.
//! Only the named thread is read. A completed `UserMessage` is distinct from
//! repository instructions and tool output, even when they have role=user.
//! The caller decides what a local instruction means.

use crate::domain::{IncarnationId, IncarnationState};
use crate::service::CallerContext;
use crate::store::AgentRecord;
use crate::time::parse_rfc3339_ms;
use jiff::Timestamp;
use serde_json::{Value, json};
use std::env;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq, Eq)]
enum Query<'a> {
    Latest {
        bind: bool,
    },
    Message {
        id: &'a str,
        previous: bool,
        find: Option<&'a str>,
    },
    Activity(IncarnationId),
}

fn parse(args: &[String]) -> Result<Query<'_>, String> {
    let parts: Vec<_> = args.iter().map(String::as_str).collect();
    let (id, previous, find) = match &parts[..] {
        [] => return Ok(Query::Latest { bind: false }),
        ["--bind"] => return Ok(Query::Latest { bind: true }),
        ["--activity", id] => {
            return id
                .parse()
                .map(Query::Activity)
                .map_err(|_| "source --activity needs an incarnation ID".into());
        }
        ["--id", id] => (*id, false, None),
        ["--id", id, "--previous"] => (*id, true, None),
        ["--id", id, "--find", token] if !token.trim().is_empty() => (*id, false, Some(*token)),
        _ => return Err("run crest source --help for the supported lookups".into()),
    };
    if id
        .strip_prefix("codex:")
        .is_none_or(|s| uuid::Uuid::try_parse(s).is_err())
    {
        return Err("use the codex:... source ID printed by crest source".into());
    }
    Ok(Query::Message { id, previous, find })
}

/// The `UUIDv7` timestamp bounds the lookup to the local start date. Codex
/// names its directories in local time, including on either side of midnight.
fn rollout(root: &Path, thread: &str) -> Result<PathBuf, String> {
    let id = uuid::Uuid::try_parse(thread)
        .ok()
        .filter(|v| v.get_version_num() == 7 && v.to_string() == thread)
        .ok_or("expected the current Codex UUIDv7 thread ID")?;
    let millis = i64::try_from(id.as_u128() >> 80).map_err(|e| e.to_string())?;
    let suffix = format!("-{thread}.jsonl");
    let mut found = None;
    for offset in [-86_400_000, 0, 86_400_000] {
        let stamp = Timestamp::from_millisecond(millis + offset).map_err(|e| e.to_string())?;
        let dir = root
            .join("sessions")
            .join(stamp.strftime("%Y/%m/%d").to_string());
        let entries = match fs::read_dir(dir) {
            Ok(dir) => dir,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.to_string()),
        };
        for file in entries {
            let file = file.map_err(|e| e.to_string())?;
            let name = file.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with("rollout-")
                && name.ends_with(&suffix)
                && file.file_type().map_err(|e| e.to_string())?.is_file()
                && found.replace(file.path()).is_some()
            {
                return Err("more than one local rollout for this Codex thread".into());
            }
        }
    }
    found.ok_or_else(|| {
        "no local Codex rollout for this thread. Check CODEX_HOME and session persistence".into()
    })
}

#[derive(Default, Debug)]
struct History {
    first: Option<i64>,
    latest: Option<i64>,
    prompt: Option<i64>,
    end: Option<Value>,
    turn: Option<String>,
    selected: Option<Value>,
    seen: std::collections::HashSet<uuid::Uuid>,
    shown: Vec<Value>,
}

fn text_item(item: &Value, kind: &str) -> Option<String> {
    let parts = item["content"].as_array()?;
    let mut text = String::new();
    for part in parts {
        if part["type"] != kind {
            return None;
        }
        text.push_str(part["text"].as_str()?);
    }
    (!text.trim().is_empty()).then_some(text)
}

impl History {
    fn message(&mut self, event: &Value, at: i64, query: &Query<'_>) -> Result<(), String> {
        let item = &event["item"];
        let at = event["completed_at_ms"].as_i64().unwrap_or(at);
        let id = item["id"].as_str().unwrap_or_default();
        match item["type"].as_str() {
            Some("UserMessage") => {
                self.prompt = Some(at);
                let key = format!("codex:{id}");
                let take = match query {
                    Query::Latest { .. } => true,
                    Query::Message { id, .. } => *id == key,
                    Query::Activity(_) => false,
                };
                if take {
                    // Remember unreadable inputs too. A duplicate cannot be
                    // disambiguated by discarding the one that failed to parse.
                    self.selected = None;
                    if let Ok(key_id) = uuid::Uuid::try_parse(id) {
                        if !self.seen.insert(key_id) {
                            return Err("ambiguous Codex message ID".into());
                        }
                        let Some(text) = text_item(item, "text") else {
                            self.shown.clear();
                            return Ok(());
                        };
                        let via = if text.trim_start().starts_with("<crest ") {
                            "crest"
                        } else {
                            "direct"
                        };
                        let mut record =
                            json!({"id": key, "at_ms": at, "via": via, "turn":event["turn_id"]});
                        if matches!(query, Query::Message { .. }) {
                            record["text"] = Value::String(text);
                            self.shown.reverse();
                            record["shown"] = Value::Array(std::mem::take(&mut self.shown));
                        }
                        self.selected = Some(record);
                    }
                }
                if matches!(query, Query::Message { previous: true, .. }) {
                    self.shown.clear();
                }
            }
            Some("AgentMessage") if self.selected.is_none() && item["phase"] == "final_answer" => {
                if let Query::Message { previous, find, .. } = query
                    && (*previous || find.is_some())
                    && !id.is_empty()
                    && let Some(text) = text_item(item, "Text")
                    && find.is_none_or(|token| {
                        text.to_ascii_lowercase()
                            .contains(&token.to_ascii_lowercase())
                    })
                {
                    self.shown.push(json!({"id":id,"text":text,"at_ms":at}));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn event(
        &mut self,
        event: &Value,
        at: i64,
        thread: &str,
        query: &Query<'_>,
    ) -> Result<(), String> {
        let id = event["turn_id"].as_str();
        match event["type"].as_str() {
            Some("task_started") => {
                self.turn = id.map(str::to_owned);
                self.end = None;
                if matches!(query, Query::Latest { .. }) {
                    self.selected = None;
                }
            }
            Some("item_completed")
                if self.end.is_none()
                    && event["thread_id"] == thread
                    && id.is_some()
                    && id == self.turn.as_deref() =>
            {
                self.message(event, at, query)?;
            }
            Some(kind @ ("task_complete" | "turn_aborted"))
                if self.end.is_none() && id.is_some() && id == self.turn.as_deref() =>
            {
                let outcome = if kind == "task_complete" {
                    "succeeded"
                } else {
                    "interrupted"
                };
                self.end = Some(json!({"turn":id, "outcome":outcome,"at_ms":at}));
            }
            _ => {}
        }
        Ok(())
    }
}

fn history(
    reader: impl BufRead,
    thread: &str,
    cwd: &Path,
    query: &Query<'_>,
) -> Result<History, String> {
    let mut lines = reader.lines();
    check_header(&mut lines, thread, cwd)?;
    read_events(lines, thread, query)
}

fn check_header(
    lines: &mut std::io::Lines<impl BufRead>,
    thread: &str,
    cwd: &Path,
) -> Result<(), String> {
    let meta = lines
        .next()
        .ok_or("empty Codex rollout")?
        .map_err(|e| e.to_string())?;
    let header: Value =
        serde_json::from_str(&meta).map_err(|_| "unreadable Codex session header")?;
    let info = &header["payload"];
    if header["type"] != "session_meta"
        || info["id"] != thread
        || info["source"] != "cli"
        || !info["cwd"]
            .as_str()
            .is_some_and(|v| same_dir(cwd, Path::new(v)))
    {
        return Err(
            "Codex session does not match the registered thread and working directory".into(),
        );
    }
    Ok(())
}

fn read_events(
    lines: impl Iterator<Item = std::io::Result<String>>,
    thread: &str,
    query: &Query<'_>,
) -> Result<History, String> {
    let mut read = History::default();
    for line in lines {
        let line = line.map_err(|e| e.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        let record: Value = serde_json::from_str(&line)
            .map_err(|_| "incomplete Codex record. Retry after the current write")?;
        let at = record["timestamp"]
            .as_str()
            .and_then(|v| parse_rfc3339_ms(v).ok())
            .ok_or("missing Codex event timestamp")?;
        read.first.get_or_insert(at);
        read.latest = Some(at);
        if record["type"] == "event_msg" {
            read.event(&record["payload"], at, thread, query)?;
        }
    }
    Ok(read)
}

// Read the first timestamp and a complete recent turn. A UserMessage only
// sets prompt after a matching task_started. Once we have both, nothing
// before that turn can change the latest prompt, turn outcome or activity.
// Each read stands alone, including after a file is replaced or truncated.
fn read_rollout(
    mut file: impl Read + Seek,
    thread: &str,
    cwd: &Path,
    query: &Query<'_>,
) -> Result<History, String> {
    let len = file.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
    file.rewind().map_err(|e| e.to_string())?;
    let mut window = 32 * 1024;
    if !matches!(query, Query::Activity(_)) || len <= window {
        return history(BufReader::new(file.take(len)), thread, cwd, query);
    }

    let mut head = BufReader::new(file.by_ref().take(len)).lines();
    check_header(&mut head, thread, cwd)?;
    let first = read_events(
        head.filter(|row| !row.as_ref().is_ok_and(|s| s.trim().is_empty()))
            .take(1),
        thread,
        query,
    )?
    .first;
    while window < len {
        let start = len - window;
        file.seek(SeekFrom::Start(start - 1))
            .map_err(|e| e.to_string())?;
        let mut tail = BufReader::new(file.by_ref().take(window + 1));
        tail.skip_until(b'\n').map_err(|e| e.to_string())?;
        let mut read = read_events(tail.lines(), thread, query)?;
        if read.prompt.is_some() {
            read.first = first;
            return Ok(read);
        }
        window = window.saturating_mul(2);
    }
    file.rewind().map_err(|e| e.to_string())?;
    history(BufReader::new(file.take(len)), thread, cwd, query)
}

fn same_dir(one: &Path, two: &Path) -> bool {
    one == two
        || one
            .canonicalize()
            .is_ok_and(|v| two.canonicalize().is_ok_and(|w| w == v))
}

fn codex_home() -> Result<PathBuf, String> {
    env::var_os("CODEX_HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|d| PathBuf::from(d).join(".codex")))
        .ok_or_else(|| "set HOME or CODEX_HOME for Codex".into())
}

pub(crate) fn source(
    args: &[String],
    caller: &CallerContext,
    mut rpc: impl FnMut(&str, Value) -> Result<Value, String>,
) -> Result<Value, String> {
    let query = parse(args)?;
    let selector = match query {
        Query::Activity(inc) => json!({"incarnation_id":inc}),
        _ => {
            json!({"rex_block_id":caller.rex_block_id.as_ref().ok_or("run crest source in your Rex terminal")?})
        }
    };
    let seat: AgentRecord =
        serde_json::from_value(rpc("who", selector)?).map_err(|e| e.to_string())?;
    let inc = seat.incarnation_id.ok_or("no current incarnation")?;
    if seat.backend_kind.as_deref() != Some("codex")
        || seat.incarnation_state != Some(IncarnationState::Ready)
    {
        return Err("source needs a ready native Codex agent".into());
    }
    let cwd = Path::new(&seat.home_cwd);
    let thread = if let Query::Activity(expected) = query {
        if inc != expected {
            return Err("Codex incarnation changed".into());
        }
        seat.native_session_id
            .clone()
            .ok_or("Codex thread not bound. Run crest source --bind in its terminal")?
    } else {
        if seat.rex_block_id != caller.rex_block_id
            || !same_dir(cwd, &env::current_dir().map_err(|e| e.to_string())?)
        {
            return Err("run crest source in the registered Codex working directory".into());
        }
        env::var("CODEX_THREAD_ID")
            .or_else(|_| env::var("CODEX_SESSION_ID"))
            .map_err(|_| "run crest source as a tool in the active Codex conversation")?
    };
    let path = rollout(&codex_home()?, &thread)?;
    let file = File::open(path).map_err(|e| e.to_string())?;
    let read = read_rollout(file, &thread, cwd, &query)?;
    let mut result = if matches!(query, Query::Activity(_)) {
        json!({"activity_ms":read.latest.ok_or("empty Codex session")?, "first_ms":read.first,"prompt_ms":read.prompt,"end":read.end})
    } else {
        read.selected
            .ok_or("no matching completed Codex user message in this thread")?
    };
    if seat.native_session_id.as_deref() != Some(thread.as_str()) {
        if !matches!(query, Query::Latest { bind: true }) {
            return Err("run crest source --bind in this Codex conversation first".into());
        }
        let bound = rpc(
            "session_report",
            json!({
                "backend":"codex", "native_session_id":thread,
                "rex_block_id":seat.rex_block_id, "rex_session_id":seat.rex_session_id,
                "expected":{"incarnation_id":inc,"native_session_id":seat.native_session_id}
            }),
        )?;
        if bound["incarnation_id"] != json!(inc) || bound["native_session_id"] != thread {
            return Err("Codex session changed during registration".into());
        }
    }
    result["session"] = json!(thread);
    result["backend"] = json!("codex");
    result["incarnation_id"] = json!(inc);
    result["cwd"] = json!(cwd);
    Ok(result)
}

#[cfg(test)]
mod tests;
