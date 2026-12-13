mod support;

use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};
use support::{DaemonProcess, FakeRexServer, run_crest};
use tempfile::tempdir;

const SCOPE: &str = "session:agents";
const OTHER: &str = "session:personal";

fn crest(daemon: &DaemonProcess, block: Option<&str>, args: &[&str]) -> Value {
    let env = block.map(|id| ("REX_BLOCK", id));
    let (ok, out, err) = run_crest(daemon, env.as_slice(), args);
    assert!(ok, "crest {args:?} failed: {err}");
    serde_json::from_str(&out).expect("json")
}

fn daemon(root: &Path) -> DaemonProcess {
    let process = DaemonProcess::spawn_with_args(
        root,
        &root.join("rex.sock"),
        50,
        150,
        None,
        None,
        &["--auto-adopt-session", SCOPE],
    );
    process.wait_socket_ready();
    process
}

fn direct(name: &str) -> Value {
    json!({
        "child": {"pid": 41, "name": name, "cwd": "/work"},
        "foreground": {"pid": 41, "name": name, "cwd": "/work"},
        "last_exit": null
    })
}

fn terminal(rex: &FakeRexServer, session: &str, id: &str, label: &str, process: Value) {
    rex.add_block(session, id, label, "/work");
    rex.set_reply(id, "program_status", None);
    rex.set_reply(id, "process", Some(process));
}

#[test]
fn only_fresh_named_agent_terminals_in_the_exact_session_are_enrolled() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session(SCOPE, "agents");
    // A session label that happens to match a selected ID is out of scope.
    rex.add_session(OTHER, SCOPE);
    terminal(&rex, OTHER, "block:outside", "outside", direct("client"));
    terminal(
        &rex,
        SCOPE,
        "block:peer",
        "review-3",
        direct("my-own-agent"),
    );
    for (id, label, process) in [
        ("block:default", "shell", direct("custom")),
        ("block:invalid", "A Terminal", direct("custom")),
        ("block:login", "not-agent", direct("-zsh")),
        ("block:dup-a", "duplicate", direct("a")),
        ("block:dup-b", "duplicate", direct("b")),
        ("block:self", "daemon", direct("crestd")),
    ] {
        terminal(&rex, SCOPE, id, label, process);
    }
    let mut exited = direct("client");
    exited["last_exit"] = json!({"exit_code": 0});
    terminal(&rex, SCOPE, "block:done", "done", exited);
    let mut nested = direct("editor");
    nested["child"] = json!({"name":"fish", "pid": 77});
    terminal(&rex, SCOPE, "block:nested", "editor", nested);
    let mut partial = direct("client");
    partial["child"] = Value::Null;
    terminal(&rex, SCOPE, "block:no-child", "unknown", partial);

    let plain = DaemonProcess::spawn(dir.path(), &socket, 50, 150, None, None);
    plain.wait_socket_ready();
    assert_eq!(crest(&plain, None, &["who"])["agents"], json!([]));
    drop(plain);
    let enabled = daemon(dir.path());
    let report = crest(&enabled, None, &["report", "--live"]);
    assert_eq!(report["auto_adopt_sessions"], json!([SCOPE]));
    assert_eq!(report["agents"].as_array().unwrap().len(), 1, "{report}");
    let peer = crest(&enabled, Some("block:peer"), &["whoami"]);
    assert_eq!(peer["public_name"], "review-3");
    assert_eq!(peer["backend_kind"], "my-own-agent");
    assert_eq!(rex.block_label("block:default").as_deref(), Some("shell"));
    assert_eq!(rex.spawn_count(), 0);
    assert_eq!(rex.pastes("block:peer").len(), 0);

    // Repeated snapshots and a daemon restart must preserve the identical binding.
    drop(enabled);
    let restarted = daemon(dir.path());
    let again = crest(&restarted, None, &["who"]);
    assert_eq!(again["agents"][0]["incarnation_id"], peer["incarnation_id"]);
    crest(&restarted, None, &["retire", "review-3"]);
    drop(restarted);
    let restarted = daemon(dir.path());
    assert_eq!(crest(&restarted, None, &["who"])["agents"], json!([]));
    // Neither a new label on a retired seat nor a fresh block with a historical
    // alias authorizes automatic continuation.
    rex.set_seat("block:peer", "new-name", "/work");
    terminal(&rex, SCOPE, "block:new", "review-3", direct("client"));
    assert_eq!(crest(&restarted, None, &["who"])["agents"], json!([]));
    let explicit = crest(&restarted, None, &["adopt", "--rex-block", "block:new"]);
    assert_eq!(explicit["agent_id"], peer["agent_id"]);
    assert_ne!(explicit["incarnation_id"], peer["incarnation_id"]);
}

#[test]
fn a_native_hook_and_an_agent_without_hooks_can_both_arrive_before_the_next_tick() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    let enabled = daemon(dir.path());
    assert_eq!(crest(&enabled, None, &["who"])["agents"], json!([]));
    terminal(&rex, SCOPE, "block:early", "observer", direct("custom"));
    let hook = crest(
        &enabled,
        Some("block:early"),
        &[
            "session-report",
            "--backend",
            "custom",
            "--session-id",
            "thread-77",
        ],
    );
    let by_id = crest(&enabled, None, &["whoami", "--session", "thread-77"]);
    assert_eq!(by_id["agent_id"], hook["agent_id"]);
    assert_eq!(by_id["public_name"], "observer");
    terminal(&rex, SCOPE, "block:later", "sender", direct("other-agent"));
    let sent = crest(
        &enabled,
        Some("block:later"),
        &["tell", "observer", "--body", "test"],
    );
    assert_eq!(sent["outcome"], "accepted");
    assert!(rex.pastes("block:early")[0].contains("<crest from=sender "));
    let late = crest(&enabled, Some("block:later"), &["whoami"]);
    assert_eq!(late["public_name"], "sender");
    assert_eq!(late["native_session_id"], Value::Null);
    assert_eq!(
        crest(&enabled, None, &["who"])["agents"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn startup_registers_an_existing_agent_without_an_incoming_rpc() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    terminal(&rex, SCOPE, "block:initial", "editor", direct("unlisted"));
    let enabled = daemon(dir.path());
    // Observe the database read-only. A who or report request could itself prompt a scan.
    let db = rusqlite::Connection::open_with_flags(
        &enabled.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let n: i64 = db.query_row("SELECT COUNT(*) FROM incarnations WHERE rex_block_id='block:initial' AND state='ready'", [], |r|r.get(0)).unwrap();
        if n == 1 {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("no registration at startup");
}
