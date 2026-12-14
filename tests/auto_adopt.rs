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
    rex.set_reply(id, "program_status", Some(json!({"records":[]})));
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

#[test]
fn existing_sender_can_reach_a_new_named_recipient_before_the_next_tick() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    terminal(&rex, SCOPE, "block:existing", "lead", direct("custom"));
    let enabled = daemon(dir.path());
    assert_eq!(
        crest(&enabled, Some("block:existing"), &["whoami"])["public_name"],
        "lead"
    );
    terminal(&rex, SCOPE, "block:new", "peer", direct("new-client"));
    let args = [
        "--idempotency-key",
        "one",
        "tell",
        "peer",
        "--body",
        "one update",
    ];
    let receipt = crest(&enabled, Some("block:existing"), &args);
    assert_eq!(receipt["outcome"], "accepted");
    assert_eq!(crest(&enabled, Some("block:existing"), &args), receipt);
    assert_eq!(rex.pastes("block:new").len(), 1);
    terminal(&rex, SCOPE, "block:lookup", "checker", direct("client"));
    let check = crest(&enabled, None, &["who", "--rex-block", "block:lookup"]);
    assert_eq!(check["public_name"], "checker");
}

#[test]
fn first_adoption_receipt_is_replayable_from_the_same_block() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session(SCOPE, "agents");
    terminal(&rex, SCOPE, "block:first", "dev", direct("client"));
    let plain = DaemonProcess::spawn(dir.path(), &socket, 50, 150, None, None);
    plain.wait_socket_ready();
    let args = ["--idempotency-key", "adopt-first", "adopt"];
    let first = crest(&plain, Some("block:first"), &args);
    let repeat = crest(&plain, Some("block:first"), &args);
    assert_eq!(first, repeat);
    let (ok, _, err) = run_crest(
        &plain,
        &[("REX_BLOCK", "block:first")],
        &[
            "--idempotency-key",
            "adopt-first",
            "adopt",
            "--rex-session",
            OTHER,
        ],
    );
    assert!(!ok && err.contains("idempotency_conflict"), "{err}");
}

#[test]
fn a_label_on_a_system_shell_does_not_make_it_an_agent() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    for (i, program) in [
        "mksh",
        "/opt/bin/elvish",
        "xonsh",
        "yash",
        "-ksh",
        "bash",
        "/bin/sh",
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("block:{program}");
        let label = format!("lead{i}");
        terminal(&rex, SCOPE, &id, &label, direct(program));
    }
    let enabled = daemon(dir.path());
    assert_eq!(crest(&enabled, None, &["who"])["agents"], json!([]));
    // A shell-like suffix alone says nothing about an agent.
    terminal(&rex, SCOPE, "block:agent", "writer", direct("crush"));
    assert_eq!(
        crest(&enabled, None, &["who", "writer", "--resolve"])["public_name"],
        "writer"
    );
}

#[test]
fn an_old_alias_is_reserved_even_after_rename() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    terminal(&rex, SCOPE, "block:old", "reader", direct("custom"));
    let enabled = daemon(dir.path());
    let first = crest(&enabled, Some("block:old"), &["whoami"]);
    crest(&enabled, None, &["rename", "reader", "--name", "reader-v2"]);
    terminal(&rex, SCOPE, "block:other", "reader", direct("custom"));
    let observed = crest(&enabled, None, &["who"]);
    assert_eq!(observed["agents"].as_array().unwrap().len(), 1);
    assert_eq!(observed["agents"][0]["agent_id"], first["agent_id"]);
    assert_eq!(observed["agents"][0]["public_name"], "reader-v2");
    let (ok, _, _) = run_crest(
        &enabled,
        &[],
        &["tell", "reader", "--from-operator", "--body", "test"],
    );
    assert!(!ok);
    assert_eq!(rex.pastes("block:other").len(), 0);
}

#[test]
fn older_receipts_with_an_inferred_session_replay_only_for_the_original_seat() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session(SCOPE, "agents");
    terminal(&rex, SCOPE, "block:lead", "lead", direct("client"));
    terminal(&rex, SCOPE, "block:peer", "review", direct("client"));
    let plain = DaemonProcess::spawn(dir.path(), &socket, 50, 150, None, None);
    plain.wait_socket_ready();
    crest(&plain, Some("block:lead"), &["adopt"]);
    let args = [
        "--idempotency-key",
        "peer",
        "adopt",
        "--rex-block",
        "block:peer",
    ];
    // Older daemons recorded the inferred session alongside the supplied block.
    let (ok, out, err) = run_crest(
        &plain,
        &[("REX_BLOCK", "block:lead"), ("REX_SESSION", SCOPE)],
        &args,
    );
    assert!(ok, "{err}");
    let receipt: Value = serde_json::from_str(&out).unwrap();
    drop(plain);
    let restarted = daemon(dir.path());
    assert_eq!(crest(&restarted, Some("block:lead"), &args), receipt);
    for other in [
        &[("REX_BLOCK", "block:lead"), ("REX_SESSION", OTHER)][..],
        &[("REX_BLOCK", "block:peer")],
    ] {
        let (ok, _, err) = run_crest(&restarted, other, &args);
        assert!(!ok && err.contains("idempotency_conflict"), "{err}");
    }
}

#[test]
fn operator_receipt_survives_later_registration_without_a_second_scheduled_message() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    terminal(&rex, SCOPE, "block:known", "known", direct("model"));
    let enabled = daemon(dir.path());
    crest(&enabled, Some("block:known"), &["whoami"]);
    terminal(&rex, SCOPE, "block:new", "new", direct("model"));
    let args = [
        "--idempotency-key",
        "one",
        "tell",
        "known",
        "--from-operator",
        "--due-in",
        "1h",
        "--body",
        "test",
    ];
    let receipt = crest(&enabled, Some("block:new"), &args);
    assert_eq!(
        crest(&enabled, Some("block:new"), &["whoami"])["public_name"],
        "new"
    );
    assert_eq!(crest(&enabled, Some("block:new"), &args), receipt);
    let (ok, _, err) = run_crest(
        &enabled,
        &[("REX_BLOCK", "block:new")],
        &[
            "--idempotency-key",
            "one",
            "tell",
            "known",
            "--from-operator",
            "--due-in",
            "1h",
            "--body",
            "changed",
        ],
    );
    assert!(!ok && err.contains("idempotency_conflict"), "{err}");
    assert_eq!(receipt["hold_reason"], "scheduled");
    let db = rusqlite::Connection::open_with_flags(
        &enabled.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let count: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE kind='tell' AND sender_agent_id IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(rex.pastes("block:known").len(), 0);
}

#[test]
fn failed_initial_lookup_does_not_consume_the_key_or_deliver() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "agents");
    let enabled = daemon(dir.path());
    assert_eq!(crest(&enabled, None, &["who"])["agents"], json!([]));
    terminal(&rex, SCOPE, "block:new", "peer", direct("client"));
    rex.set_reply("block:new", "process", None);
    let args = [
        "--idempotency-key",
        "notify",
        "tell",
        "peer",
        "--from-operator",
        "--body",
        "once",
    ];
    let (ok, _, err) = run_crest(&enabled, &[], &args);
    assert!(!ok && err.contains("registration_unavailable"), "{err}");
    assert_eq!(rex.pastes("block:new").len(), 0);
    rex.set_reply("block:new", "process", Some(direct("client")));
    let receipt = crest(&enabled, None, &args);
    assert_eq!(receipt["outcome"], "accepted");
    rex.set_reply("block:new", "process", None);
    assert_eq!(crest(&enabled, None, &args), receipt);
    assert_eq!(rex.pastes("block:new").len(), 1);
}
