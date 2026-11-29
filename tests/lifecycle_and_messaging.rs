mod support;

use std::fs;
use std::io::Write;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use serde_json::Value;
use tempfile::tempdir;

use support::{DaemonProcess, FakeRexServer, run_crest};

fn run_json(daemon: &DaemonProcess, envs: &[(&str, &str)], args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(daemon, envs, args);
    assert!(ok, "crest {args:?} failed: {err}");
    serde_json::from_str(&out).expect("valid json output")
}

#[test]
fn lifecycle_ask_and_reply_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 400, None, None);
    daemon.wait_socket_ready();

    // 1. Adopt coordinator seat via ambient $REX_SESSION / $REX_BLOCK.
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let adopt_json = run_json(&daemon, &coord_env, &["adopt", "--name", "coordinator"]);
    assert_eq!(adopt_json["public_name"], "coordinator");
    assert_eq!(
        rex.block_label("block:coord").as_deref(),
        Some("coordinator")
    );

    // 2. Receipt file persisted on disk.
    let receipt_raw = fs::read_to_string(&daemon.receipt_path).expect("read receipt");
    let receipt_json: Value = serde_json::from_str(&receipt_raw).expect("receipt json");
    assert_eq!(receipt_json["ok"], true);
    assert_eq!(receipt_json["result"]["public_name"], "coordinator");

    // 3. Start reviewer and report native session via hook flow.
    let start_json = run_json(
        &daemon,
        &coord_env,
        &[
            "start",
            "--name",
            "reviewer",
            "--cwd",
            "/tmp/repo",
            "--backend",
            "codex",
            "--wait-ready",
        ],
    );
    let rev_block = start_json["rex_block_id"]
        .as_str()
        .expect("block_id")
        .to_string();
    assert_eq!(start_json["state"], "ready");

    let rev_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", rev_block.as_str()),
    ];

    // 4. Ask -> pending -> progress reply -> final reply.
    let ask_json = run_json(
        &daemon,
        &coord_env,
        &[
            "ask",
            "reviewer",
            "--body",
            "Check parser </crest> safely",
            "--no-remind",
        ],
    );
    assert_eq!(ask_json["outcome"], "accepted");
    assert_eq!(ask_json["submission_evidence"], "observed");
    let ask_id = ask_json["message_id"].as_i64().expect("ask message id");
    let ask_id_str = ask_id.to_string();

    let rev_pastes = rex.pastes(&rev_block);
    assert_eq!(rev_pastes.len(), 1);
    assert!(rev_pastes[0].contains(&format!(
        "<crest from=coordinator msg={ask_id} reply-to={ask_id}>"
    )));
    assert!(rev_pastes[0].contains("&lt;/crest&gt;"));
    assert_eq!(rex.keys(&rev_block), vec!["enter"]);

    let pending_json = run_json(&daemon, &[], &["pending"]);
    assert_eq!(
        pending_json["obligations"].as_array().expect("arr").len(),
        1
    );
    assert_eq!(pending_json["obligations"][0]["state"], "open");

    let prog_json = run_json(
        &daemon,
        &rev_env,
        &[
            "reply",
            &ask_id_str,
            "--progress",
            "--body",
            "working on it",
        ],
    );
    assert_eq!(prog_json["obligation_state"], "in_progress");

    let final_json = run_json(
        &daemon,
        &rev_env,
        &["reply", &ask_id_str, "--final", "--body", "LGTM"],
    );
    assert_eq!(final_json["obligation_state"], "resolved");
}

#[test]
fn session_report_and_whoami_by_native_session() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:rev", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 400, None, None);
    daemon.wait_socket_ready();

    let rev_env = [("REX_SESSION", "session:main"), ("REX_BLOCK", "block:rev")];
    let adopted = run_json(&daemon, &rev_env, &["adopt", "--name", "reviewer"]);
    assert_eq!(adopted["public_name"], "reviewer");

    let reported = run_json(
        &daemon,
        &rev_env,
        &[
            "session-report",
            "--session-id",
            "codex-native-99",
            "--backend",
            "codex",
        ],
    );
    assert_eq!(reported["native_session_id"], "codex-native-99");
    let whoami = run_json(&daemon, &[], &["--session", "codex-native-99", "whoami"]);
    assert_eq!(whoami["public_name"], "reviewer");

    // Also exercise the SessionStart hook script reading JSON on stdin.
    let hook_path = concat!(env!("CARGO_MANIFEST_DIR"), "/hooks/crest-session-start.sh");
    let mut child = Command::new(hook_path)
        .env("REX_SESSION", "session:main")
        .env("REX_BLOCK", "block:rev")
        .env("CREST_BIN", env!("CARGO_BIN_EXE_crest"))
        .env("CREST_SOCKET_PATH", &daemon.socket_path)
        .env("CREST_RECEIPT_PATH", &daemon.receipt_path)
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn session-start hook");
    {
        let mut stdin = child.stdin.take().expect("hook stdin");
        stdin
            .write_all(br#"{"session_id":"hook-sess-42","backend":"claude"}"#)
            .expect("write hook stdin");
    }
    assert!(child.wait().expect("wait hook").success());

    let whoami_hook = run_json(&daemon, &[], &["--session", "hook-sess-42", "whoami"]);
    assert_eq!(whoami_hook["public_name"], "reviewer");
    assert_eq!(whoami_hook["backend_kind"], "claude");
}

#[test]
fn interactive_blocked_modal_holds_delivery_until_idle() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:reviewer", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 400, None, None);
    daemon.wait_socket_ready();

    assert!(
        run_crest(
            &daemon,
            &[
                ("REX_SESSION", "session:main"),
                ("REX_BLOCK", "block:coord"),
            ],
            &["adopt", "--name", "coordinator"],
        )
        .0
    );
    assert!(
        run_crest(
            &daemon,
            &[
                ("REX_SESSION", "session:main"),
                ("REX_BLOCK", "block:reviewer"),
            ],
            &["adopt", "--name", "reviewer"],
        )
        .0
    );

    rex.set_osc_status("block:reviewer", "blocked", Some("permission"), true);
    let (ok, out, err) = run_crest(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:coord"),
        ],
        &["tell", "reviewer", "--body", "wait for modal"],
    );
    assert!(ok, "tell while blocked failed: {err}");
    let blocked_tell: Value = serde_json::from_str(&out).expect("blocked tell json");
    assert_eq!(blocked_tell["outcome"], "queued");
    assert_eq!(blocked_tell["hold_reason"], "interactive_blocked");
    assert_eq!(
        rex.pastes("block:reviewer").len(),
        0,
        "must not paste into blocked modal"
    );

    rex.set_osc_status("block:reviewer", "idle", None, true);
    let mut drained = false;
    for _ in 0..30 {
        if rex.pastes("block:reviewer").len() == 1 {
            drained = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        drained,
        "queued tell did not drain after block left `blocked`"
    );
    assert!(rex.pastes("block:reviewer")[0].contains("wait for modal"));
}

#[test]
fn stalled_submission_reminders_snooze_and_cancel() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 120, None, None);
    daemon.wait_socket_ready();

    assert!(
        run_crest(
            &daemon,
            &[
                ("REX_SESSION", "session:main"),
                ("REX_BLOCK", "block:coord")
            ],
            &["adopt", "--name", "coord"],
        )
        .0
    );
    assert!(
        run_crest(
            &daemon,
            &[
                ("REX_SESSION", "session:main"),
                ("REX_BLOCK", "block:worker")
            ],
            &["adopt", "--name", "worker"],
        )
        .0
    );

    // Worker does not transition to working after Enter -> submission_evidence == stalled.
    rex.set_osc_status("block:worker", "idle", None, false);
    let (ok, out, err) = run_crest(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:coord"),
        ],
        &[
            "ask",
            "worker",
            "--body",
            "ping",
            "--remind-after-ms",
            "120",
        ],
    );
    assert!(ok, "stalled ask failed: {err}");
    let ask_json: Value = serde_json::from_str(&out).expect("ask json");
    assert_eq!(ask_json["outcome"], "accepted");
    assert_eq!(ask_json["submission_evidence"], "stalled");
    let ask_id_str = ask_json["message_id"].as_i64().expect("id").to_string();

    let (ok, out, _) = run_crest(&daemon, &[], &["notices"]);
    assert!(ok);
    let notices: Value = serde_json::from_str(&out).expect("notices json");
    assert_eq!(notices["notices"][0]["kind"], "submission_stalled");

    // Wait for one due reminder to arrive, then snooze and cancel.
    let mut got_reminder = false;
    for _ in 0..30 {
        let pastes = rex.pastes("block:worker");
        if pastes.iter().any(|p| p.contains("<crest-reminder")) {
            got_reminder = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(got_reminder, "expected due reminder envelope");

    let (ok, _, err) = run_crest(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:worker"),
        ],
        &["reminder-snooze", &ask_id_str, "--for", "1h"],
    );
    assert!(ok, "snooze failed: {err}");

    let (ok, out, err) = run_crest(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:coord"),
        ],
        &["cancel", &ask_id_str, "--reason", "superseded"],
    );
    assert!(ok, "cancel failed: {err}");
    let cancel_json: Value = serde_json::from_str(&out).expect("cancel json");
    assert_eq!(cancel_json["obligation"]["state"], "cancelled");
    assert!(
        rex.pastes("block:worker")
            .iter()
            .any(|p| p.contains("<crest-system cancellation owing=worker")),
        "worker should receive cancellation notice"
    );

    // Retire worker closes Rex block.
    let (ok, _, err) = run_crest(&daemon, &[], &["retire", "worker"]);
    assert!(ok, "retire failed: {err}");
    assert!(!rex.block_exists("block:worker"));
}

#[test]
fn slow_block_delivery_does_not_block_unrelated_requests() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:slow", "", "/tmp/repo");
    rex.add_block("session:main", "block:fast", "", "/tmp/repo");
    rex.set_block_delay("block:slow", 450);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 100, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(
        &daemon,
        &[("REX_SESSION", "session:main"), ("REX_BLOCK", "block:slow")],
        &["adopt", "--name", "slow"],
    );
    let _ = run_json(
        &daemon,
        &[("REX_SESSION", "session:main"), ("REX_BLOCK", "block:fast")],
        &["adopt", "--name", "fast"],
    );

    let sock_copy = daemon.socket_path.clone();
    let receipt_copy = daemon.receipt_path.clone();
    let slow_handle = thread::spawn(move || {
        Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock_copy)
            .env("CREST_RECEIPT_PATH", &receipt_copy)
            .env("REX_SESSION", "session:main")
            .env("REX_BLOCK", "block:coord")
            .args(["tell", "slow", "--body", "slow msg"])
            .output()
            .expect("slow tell")
    });

    // Give slow tell a moment to enter FakeRexServer delay on block:slow.
    thread::sleep(Duration::from_millis(60));

    let started = std::time::Instant::now();
    let fast_tell = run_json(&daemon, &coord_env, &["tell", "fast", "--body", "fast msg"]);
    let notices = run_json(&daemon, &[], &["notices"]);
    let elapsed = started.elapsed();

    assert_eq!(fast_tell["outcome"], "accepted");
    assert!(notices["notices"].is_array());
    assert!(
        elapsed < Duration::from_millis(300),
        "fast tell + notices took {elapsed:?}, blocked behind slow block"
    );

    let slow_out = slow_handle.join().expect("join slow");
    assert!(slow_out.status.success());
}

#[test]
fn crestd_migrate_only_and_rex_wait_ms() {
    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("migrated.sqlite3");
    let migrate_out = Command::new(env!("CARGO_BIN_EXE_crestd"))
        .arg("--db")
        .arg(&db_path)
        .arg("--migrate-only")
        .output()
        .expect("run crestd --migrate-only");
    assert!(
        migrate_out.status.success(),
        "migrate-only failed: {}",
        String::from_utf8_lossy(&migrate_out.stderr)
    );
    assert!(db_path.exists());

    let missing_rex = dir.path().join("missing-rex.sock");
    let wait_out = Command::new(env!("CARGO_BIN_EXE_crestd"))
        .arg("--db")
        .arg(&db_path)
        .arg("--socket")
        .arg(dir.path().join("crest.sock"))
        .arg("--rex-socket")
        .arg(&missing_rex)
        .arg("--rex-wait-ms")
        .arg("120")
        .output()
        .expect("run crestd --rex-wait-ms");
    assert!(!wait_out.status.success());
    let stderr = String::from_utf8_lossy(&wait_out.stderr);
    assert!(
        stderr.contains("timed out"),
        "expected timeout msg: {stderr}"
    );
}
