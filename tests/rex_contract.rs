//! Cross the control-socket boundary so the instance check and write order
//! are exercised by the same code paths used for interactive requests.
mod support;

use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use serde_json::{Value, json};
use support::{DaemonProcess, FakeRexServer, run_crest};
use tempfile::{TempDir, tempdir};

fn setup() -> (TempDir, FakeRexServer, DaemonProcess) {
    setup_with_tick(60_000)
}

fn setup_with_tick(tick: u64) -> (TempDir, FakeRexServer, DaemonProcess) {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session("session:a", "first");
    let daemon = DaemonProcess::spawn(dir.path(), &socket, tick, 150, None, None);
    daemon.wait_socket_ready();
    (dir, rex, daemon)
}

fn call(daemon: &DaemonProcess, args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(daemon, &[], args);
    assert!(ok, "{args:?} failed {err}");
    serde_json::from_str(&out).unwrap()
}

fn bind(rex: &FakeRexServer, daemon: &DaemonProcess) -> Value {
    rex.add_block("session:a", "block:peer", "peer", "/tmp");
    call(
        daemon,
        &[
            "adopt",
            "--rex-block",
            "block:peer",
            "--rex-session",
            "session:a",
        ],
    )
}

#[test]
fn full_id_moves_with_the_original_incarnation_but_a_lookalike_doesnt() {
    let (_dir, rex, d) = setup();
    let old = bind(&rex, &d);
    rex.add_session("session:b", "second");
    rex.transfer("block:peer", "session:b");
    rex.add_block("session:a", "block:lookalike", "peer", "/tmp");
    let list = call(&d, &["who"]);
    let peer = &list["agents"][0];
    assert_eq!(peer["agent_id"], old["agent_id"]);
    assert_eq!(peer["incarnation_id"], old["incarnation_id"]);
    assert_eq!(peer["rex_session_id"], "session:b");
    let r = call(
        &d,
        &["tell", "peer", "--from-operator", "--body", "cross session"],
    );
    assert_eq!(r["outcome"], "accepted");
    assert_eq!(rex.pastes("block:peer").len(), 1);
    assert_eq!(rex.pastes("block:lookalike"), Vec::<String>::new());
}

#[test]
fn transfer_during_preflight_keeps_the_route_and_order_of_concurrent_messages() {
    let (_dir, rex, d) = setup();
    bind(&rex, &d);
    rex.add_session("session:b", "second");
    let (observed, release) = rex.pause_once("status");
    let send = |body: &str| call(&d, &["tell", "peer", "--from-operator", "--body", body]);
    thread::scope(|scope| {
        let first = scope.spawn(|| send("first in line"));
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        rex.transfer("block:peer", "session:b");
        let current = call(&d, &["who"]);
        assert_eq!(current["agents"][0]["rex_session_id"], "session:b");
        let second = scope.spawn(|| send("second in line"));
        let db = Connection::open(&d.db_path).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while db
            .query_row("SELECT COUNT(*) FROM deliveries", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
            < 2
        {
            assert!(Instant::now() < deadline, "second delivery did not arrive");
            thread::sleep(Duration::from_millis(10));
        }
        release.send(()).unwrap();
        assert_eq!(first.join().unwrap()["outcome"], "accepted");
        assert_eq!(second.join().unwrap()["outcome"], "accepted");
    });
    let text = rex.pastes("block:peer");
    assert_eq!(text.len(), 2);
    assert!(text[0].contains("first in line"));
    assert!(text[1].contains("second in line"));
}

#[test]
fn retirement_during_preflight_cannot_submit_to_a_former_holder() {
    let (_dir, rex, d) = setup();
    bind(&rex, &d);
    let (observed, release) = rex.pause_once("status");
    thread::scope(|scope| {
        let first = scope.spawn(|| {
            run_crest(
                &d,
                &[],
                &["tell", "peer", "--from-operator", "--body", "late"],
            )
        });
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(call(&d, &["retire", "peer"])["state"], "retired");
        release.send(()).unwrap();
        let (ok, _, err) = first.join().unwrap();
        assert!(!ok && err.contains("delivery_changed"), "{err}");
    });
    assert_eq!(rex.input_parts(), Vec::<Value>::new());
}

#[test]
fn same_ids_after_restart_cannot_receive_an_old_prompt_even_before_the_next_snapshot() {
    let (_dir, rex, d) = setup();
    let old = bind(&rex, &d);
    // Let the watcher finish its first snapshot. The simulated restart
    // emits no events, so the first connection is a targeted preflight.
    thread::sleep(Duration::from_millis(300));
    rex.restart();
    let r = call(
        &d,
        &[
            "tell",
            "peer",
            "--from-operator",
            "--body",
            "never send to restored shell",
        ],
    );
    assert_eq!(r["outcome"], "queued");
    assert_eq!(rex.input_parts(), Vec::<Value>::new());
    assert_eq!(call(&d, &["who"])["agents"], json!([]));
    let fresh = call(&d, &["adopt", "--rex-block", "block:peer"]);
    assert_eq!(fresh["agent_id"], old["agent_id"]);
    assert_ne!(fresh["incarnation_id"], old["incarnation_id"]);
    let sent = call(
        &d,
        &[
            "tell",
            "peer",
            "--from-operator",
            "--body",
            "fresh delivery",
        ],
    );
    assert_eq!(sent["outcome"], "accepted");
    assert_eq!(rex.pastes("block:peer").len(), 1);
    assert!(rex.pastes("block:peer")[0].contains("fresh delivery"));
}

#[test]
fn a_status_read_error_holds_input_and_an_empty_status_works() {
    let (_dir, rex, d) = setup_with_tick(50);
    bind(&rex, &d);
    rex.set_reply("block:peer", "program_status", None);
    let r = call(
        &d,
        &["tell", "peer", "--from-operator", "--body", "check first"],
    );
    assert_eq!(r["outcome"], "queued");
    assert_eq!(rex.input_parts(), Vec::<Value>::new());
    rex.set_reply("block:peer", "program_status", Some(json!({"records":[]})));
    // A healthy terminal need not have an OSC-reporting program.
    let deadline = Instant::now() + Duration::from_secs(3);
    while rex.input_parts().is_empty() {
        assert!(Instant::now() < deadline, "queued delivery did not drain");
        thread::sleep(Duration::from_millis(10));
    }
    let writes = rex.input_parts();
    assert_eq!(writes.len(), 1);
    assert!(
        writes[0][0]["paste"]
            .as_str()
            .unwrap()
            .contains("check first")
    );
    assert_eq!(writes[0][1], json!({"key":"enter"}));
}

#[test]
fn guarded_close_accepts_the_same_directory_through_a_symlink() {
    let (dir, rex, d) = setup();
    let alias = dir.path().join("link");
    std::os::unix::fs::symlink(dir.path(), &alias).unwrap();
    rex.add_block("session:a", "block:alias", "alias", alias.to_str().unwrap());
    let bound = call(&d, &["adopt", "--rex-block", "block:alias"]);
    rex.set_seat("block:alias", "alias", dir.path().to_str().unwrap());
    let close = call(
        &d,
        &[
            "retire",
            "--incarnation",
            &bound["incarnation_id"].to_string(),
            "--close-block",
            "--if-idle",
        ],
    );
    assert_eq!(close["closed_block"], true);
    assert!(!rex.block_exists("block:alias"));
}

#[test]
fn a_modal_opened_by_a_slash_command_withholds_enter_and_leaves_an_unknown_clear() {
    let (_dir, rex, d) = setup();
    rex.add_block("session:a", "block:menu", "menu", "/tmp");
    call(
        &d,
        &[
            "adopt",
            "--rex-block",
            "block:menu",
            "--backend",
            "opencode",
        ],
    );
    thread::scope(|scope| {
        let handle = scope.spawn(|| run_crest(&d, &[], &["clear", "menu"]));
        let deadline = Instant::now() + Duration::from_secs(3);
        while rex.pastes("block:menu").is_empty() {
            assert!(Instant::now() < deadline, "no slash command delivered");
            thread::sleep(Duration::from_millis(5));
        }
        rex.set_osc_status("block:menu", "blocked", Some("permission"), false);
        let (ok, _, err) = handle.join().unwrap();
        assert!(!ok && err.contains("withheld Enter"), "{err}");
    });
    let db = Connection::open(&d.db_path).unwrap();
    let state: String = db
        .query_row("SELECT state FROM clears", [], |r| r.get(0))
        .unwrap();
    assert_eq!(state, "unknown");
    assert_eq!(rex.pastes("block:menu"), ["/clear"]);
    assert_eq!(rex.keys("block:menu"), Vec::<String>::new());
}

#[test]
fn migration_preserves_the_logical_agent_without_trusting_an_unverified_seat() {
    let (dir, rex, d) = setup();
    let old = bind(&rex, &d);
    let path = d.db_path.clone();
    let socket = d.rex_socket_path.clone();
    drop(d);
    // Reconstruct the last schema without an instance column, retaining a
    // real ready incarnation and its completed adoption.
    {
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "ALTER TABLE incarnations DROP COLUMN rex_instance_id;
                          DELETE FROM schema_migrations WHERE version=8;",
        )
        .unwrap();
    }
    let d = DaemonProcess::spawn(dir.path(), &socket, 60_000, 150, None, None);
    d.wait_socket_ready();
    let report = call(&d, &["report", "--live"]);
    assert_eq!(report["rex_observed"], true);
    assert_eq!(report["agents"][0]["incarnations"][0]["state"], "lost");
    let new = call(
        &d,
        &[
            "adopt",
            "--rex-block",
            "block:peer",
            "--logical-id",
            &old["agent_id"].to_string(),
        ],
    );
    assert_eq!(new["agent_id"], old["agent_id"]);
    assert_ne!(new["incarnation_id"], old["incarnation_id"]);
    assert_eq!(rex.input_parts(), Vec::<Value>::new());
}

#[test]
fn launch_keys_are_unique_and_persisted_and_environment_is_native() {
    let (dir, rex, d) = setup();
    let db = Connection::open(&d.db_path).unwrap();
    let cwd = dir.path().to_str().unwrap();
    for (i, placement) in ["window", "split", "detached"].iter().enumerate() {
        let name = format!("child-{i}");
        let started = call(
            &d,
            &[
                "start",
                "--name",
                &name,
                "--placement",
                placement,
                "--backend",
                "custom",
                "--executable",
                "/tools/release=one/bin/client",
                "--cwd",
                cwd,
                "--env",
                "FOO=old",
                "--env",
                "FOO=literal $BAR=two words",
                "--env",
                "EMPTY=",
            ],
        );
        let launches = rex.launches();
        let body = &launches[i];
        let key = body["idempotency_key"].as_str().unwrap();
        assert!(
            launches[..i]
                .iter()
                .all(|other| other["idempotency_key"] != key)
        );
        let options = if *placement == "detached" {
            &body["options"]
        } else {
            &body["layout"]["block"]["options"]
        };
        assert_eq!(options["command"], json!(["/tools/release=one/bin/client"]));
        assert_eq!(
            options["env"],
            json!({"FOO":"literal $BAR=two words","EMPTY":""})
        );
        assert_eq!(options["shell"], "none");
        assert_eq!(options["login"], false);
        let intent: String = db
            .query_row(
                "SELECT intent_json FROM operations WHERE id=?1",
                [started["operation_id"].as_i64().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&intent).unwrap()["rex_key"],
            key
        );
        assert!(!intent.contains("literal"));
    }
}

#[test]
fn nonexistent_directory_never_creates_a_terminal() {
    let (dir, rex, d) = setup();
    let missing = dir.path().join("missing");
    let (ok, _, err) = run_crest(
        &d,
        &[],
        &[
            "start",
            "--name",
            "absent",
            "--cwd",
            missing.to_str().unwrap(),
        ],
    );
    assert!(!ok && err.contains("invalid_cwd"), "{err}");
    assert_eq!(rex.spawn_count(), 0);
}

#[test]
fn a_wrong_launch_result_never_gets_the_initial_message() {
    let (_dir, rex, d) = setup();
    rex.divert_launch();
    let (ok, _, err) = run_crest(
        &d,
        &[],
        &[
            "start",
            "--name",
            "diverted",
            "--from-operator",
            "--tell",
            "--body",
            "do not send",
        ],
    );
    assert!(!ok && err.contains("unverified_launch"), "{err}");
    assert_eq!(rex.spawn_count(), 1);
    assert_eq!(rex.input_parts(), Vec::<Value>::new());
    let db = Connection::open(&d.db_path).unwrap();
    let result: (String, String, String) = db
        .query_row(
            "SELECT i.state, i.rex_block_id, o.outcome FROM incarnations i
         JOIN operations o ON i.start_operation_id=o.id",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        result,
        ("unknown".into(), "block:spawned-1".into(), "unknown".into())
    );
}

#[test]
fn guarded_close_falls_back_to_pwd_and_rejects_mismatch() {
    let (dir, rex, d) = setup();
    let other_dir = dir.path().join("other");
    std::fs::create_dir_all(&other_dir).unwrap();
    let cwd = dir.path().to_str().unwrap();
    let other_cwd = other_dir.to_str().unwrap();

    // Case 1: process omits cwd, pwd matches -> succeeds.
    rex.add_block("session:a", "block:ok", "ok-peer", cwd);
    let ok_agent = call(
        &d,
        &[
            "adopt",
            "--rex-block",
            "block:ok",
            "--rex-session",
            "session:a",
            "--backend",
            "codex",
        ],
    );
    let ok_inc = ok_agent["incarnation_id"].to_string();
    rex.set_reply(
        "block:ok",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "zsh", "cwd": null},
            "foreground": {"pid": 123, "name": "codex", "cwd": null},
            "last_exit": null
        })),
    );
    rex.set_reply(
        "block:ok",
        "pwd",
        Some(json!({ "pwd": format!("file://localhost{cwd}") })),
    );
    rex.set_reply(
        "block:ok",
        "program_status",
        Some(json!({ "records": [{"state": "idle"}] })),
    );
    let closed = call(
        &d,
        &[
            "retire",
            "--incarnation",
            &ok_inc,
            "--close-block",
            "--if-idle",
        ],
    );
    assert_eq!(closed["closed_block"], true);

    // Case 2: process omits cwd, pwd mismatches (even for codex) -> rejected.
    rex.add_block("session:a", "block:bad", "bad-peer", cwd);
    let bad_agent = call(
        &d,
        &[
            "adopt",
            "--rex-block",
            "block:bad",
            "--rex-session",
            "session:a",
            "--backend",
            "codex",
        ],
    );
    let bad_inc = bad_agent["incarnation_id"].to_string();
    rex.set_reply(
        "block:bad",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "zsh", "cwd": null},
            "foreground": {"pid": 123, "name": "codex", "cwd": null},
            "last_exit": null
        })),
    );
    rex.set_reply(
        "block:bad",
        "pwd",
        Some(json!({ "pwd": format!("file://localhost{other_cwd}") })),
    );
    rex.set_reply(
        "block:bad",
        "program_status",
        Some(json!({ "records": [{"state": "idle"}] })),
    );
    let (ok, _, err) = run_crest(
        &d,
        &[],
        &[
            "retire",
            "--incarnation",
            &bad_inc,
            "--close-block",
            "--if-idle",
        ],
    );
    assert!(!ok && err.contains("retire_guard_failed"), "{err}");
    assert!(rex.block_exists("block:bad"));
}

#[test]
#[allow(clippy::too_many_lines)]
fn guarded_close_allows_linux_codex_absent_cwd_and_fails_closed_otherwise() {
    let (dir, rex, d) = setup();
    let cwd = dir.path().to_str().unwrap();

    // Allowed: codex backend, absent cwd in both process and pwd, live codex fg, idle OSC.
    rex.add_block("session:a", "block:cx-ok", "cx-ok", cwd);
    let ok_agent = call(
        &d,
        &[
            "adopt",
            "--rex-block",
            "block:cx-ok",
            "--rex-session",
            "session:a",
            "--backend",
            "codex",
        ],
    );
    let ok_inc = ok_agent["incarnation_id"].to_string();
    rex.set_reply(
        "block:cx-ok",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "zsh", "cwd": null},
            "foreground": {"pid": 123, "name": "codex", "cwd": null},
            "last_exit": null
        })),
    );
    rex.set_reply("block:cx-ok", "pwd", Some(json!({ "pwd": null })));
    rex.set_reply(
        "block:cx-ok",
        "program_status",
        Some(json!({ "records": [{"state": "idle"}] })),
    );
    let closed = call(
        &d,
        &[
            "retire",
            "--incarnation",
            &ok_inc,
            "--close-block",
            "--if-idle",
        ],
    );
    assert_eq!(closed["closed_block"], true);

    // Fail-closed matrix when both process and pwd omit cwd.
    let cases = [
        (
            "shell",
            "codex",
            json!({"child": {"pid": 100, "name": "zsh", "cwd": null}, "foreground": {"pid": 100, "name": "zsh", "cwd": null}, "last_exit": null}),
            json!({"records": [{"state": "idle"}]}),
        ),
        (
            "non-codex",
            "claude",
            json!({"child": {"pid": 100, "name": "zsh", "cwd": null}, "foreground": {"pid": 123, "name": "claude", "cwd": null}, "last_exit": null}),
            json!({"records": [{"state": "idle"}]}),
        ),
        (
            "zero-pid",
            "codex",
            json!({"child": {"pid": 100, "name": "zsh", "cwd": null}, "foreground": {"pid": 0, "name": "codex", "cwd": null}, "last_exit": null}),
            json!({"records": [{"state": "idle"}]}),
        ),
        (
            "exited",
            "codex",
            json!({"child": {"pid": 100, "name": "zsh", "cwd": null}, "foreground": {"pid": 123, "name": "codex", "cwd": null}, "last_exit": {"exit_code": 0}}),
            json!({"records": [{"state": "idle"}]}),
        ),
        (
            "working",
            "codex",
            json!({"child": {"pid": 100, "name": "zsh", "cwd": null}, "foreground": {"pid": 123, "name": "codex", "cwd": null}, "last_exit": null}),
            json!({"records": [{"state": "working"}]}),
        ),
    ];

    for (name, backend, proc_val, status_val) in cases {
        let bid = format!("block:{name}");
        rex.add_block("session:a", &bid, name, cwd);
        let agent = call(
            &d,
            &[
                "adopt",
                "--rex-block",
                &bid,
                "--rex-session",
                "session:a",
                "--backend",
                backend,
            ],
        );
        let inc = agent["incarnation_id"].to_string();
        rex.set_reply(&bid, "process", Some(proc_val));
        rex.set_reply(&bid, "pwd", Some(json!({ "pwd": null })));
        rex.set_reply(&bid, "program_status", Some(status_val));
        let (ok, _, err) = run_crest(
            &d,
            &[],
            &[
                "retire",
                "--incarnation",
                &inc,
                "--close-block",
                "--if-idle",
            ],
        );
        assert!(
            !ok && err.contains("retire_guard_failed"),
            "case `{name}` should fail closed, got ok={ok} err={err}"
        );
        assert!(
            rex.block_exists(&bid),
            "case `{name}` closed block unexpectedly"
        );
    }
}
