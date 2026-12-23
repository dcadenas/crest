mod support;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::tempdir;

use support::{DaemonProcess, FakeRexServer, run_crest};

fn run_json(daemon: &DaemonProcess, envs: &[(&str, &str)], args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(daemon, envs, args);
    assert!(ok, "crest {args:?} failed: {err}");
    serde_json::from_str(&out).expect("valid json output")
}

fn check_supervisor_output(daemon: &DaemonProcess, coord_env: &[(&str, &str)], rev_block: &str) {
    use std::os::unix::fs::PermissionsExt;
    // A live report proves Rex was reached, even if a terminal has no OSC data.
    let live = run_json(daemon, &[], &["--rpc-json", "report", "--live"]);
    assert_eq!(live["ok"], true);
    assert_eq!(
        fs::metadata(&daemon.receipt_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o077,
        0
    );
    assert_eq!(live["result"]["rex_observed"], true);
    assert_eq!(live["result"]["rex_api_revision"], 37);
    assert_eq!(live["result"]["rex_instance_id"], "fake-0");
    assert!(live["result"].get("rex_error").is_none());
    assert_eq!(
        live["result"]["database_path"],
        daemon.db_path.to_str().unwrap()
    );
    assert!(
        live["result"]["rex_socket_path"]
            .as_str()
            .unwrap()
            .ends_with("/rex.sock")
    );
    assert!(
        live["result"]["rex_sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["session_id"] == "session:main")
    );
    let agent = live["result"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["public_name"] == "reviewer")
        .unwrap();
    let seat = &agent["incarnations"][0]["live_block"];
    assert_eq!(seat["block_id"], rev_block);
    assert_eq!(seat["session_id"], "session:main");
    let saved = run_json(daemon, &[], &["report"]);
    assert_eq!(saved["rex_observed"], false);
    assert!(saved.get("rex_api_revision").is_none());
    assert!(saved.get("rex_instance_id").is_none());
    assert!(saved.get("rex_error").is_none());
    let (ok, out, _) = run_crest(daemon, &[], &["--rpc-json", "whoami"]);
    assert!(!ok);
    let error: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(error["ok"], false);
    assert!(error["error"]["code"].is_string());
    let (ok, out, _) = run_crest(
        daemon,
        coord_env,
        &[
            "--rpc-json",
            "start",
            "--name",
            "bad",
            "--env",
            "REX_BLOCK=other",
        ],
    );
    assert!(!ok);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap()["error"]["code"],
        "invalid_environment"
    );
    for path in ["relative/client", ""] {
        let (ok, out, _) = run_crest(
            daemon,
            coord_env,
            &["--rpc-json", "start", "--name", "bad", "--executable", path],
        );
        assert!(!ok);
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap()["error"]["code"],
            "invalid_executable"
        );
    }
}

fn check_reply_ledger(daemon: &DaemonProcess, ask_id_str: &str, start_json: &Value) {
    let detail = run_json(daemon, &[], &["ask-info", ask_id_str]);
    assert_eq!(detail["replies"][0]["disposition"], "progress");
    assert_eq!(detail["replies"][1]["disposition"], "final");
    assert_eq!(detail["replies"][1]["delivery"]["outcome"], "accepted");
    assert_eq!(detail["replies"][1]["sender_public_name"], "reviewer");
    assert_eq!(
        detail["replies"][1]["sender_agent_id"],
        start_json["agent_id"]
    );
}

#[test]
#[allow(clippy::too_many_lines)]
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
            "/tmp",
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

    check_supervisor_output(&daemon, &coord_env, &rev_block);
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

    let info = run_json(&daemon, &[], &["name-info", "coordinator"]);
    assert_eq!(info["unresolved"][0]["owing_ready"], true);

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
    assert!(prog_json["message_id"].as_i64().is_some_and(|id| id > 0));
    assert!(prog_json["delivery_id"].as_i64().is_some_and(|id| id > 0));
    assert_eq!(prog_json["outcome"], "accepted");
    assert_eq!(prog_json["message_id"], prog_json["receipt"]["message_id"]);
    assert_eq!(
        prog_json["delivery_id"],
        prog_json["receipt"]["delivery_id"]
    );
    assert_eq!(prog_json["outcome"], prog_json["receipt"]["outcome"]);

    let final_json = run_json(
        &daemon,
        &rev_env,
        &["reply", &ask_id_str, "--final", "--body", "LGTM"],
    );
    assert_eq!(final_json["obligation_state"], "resolved");
    assert!(final_json["message_id"].as_i64().is_some_and(|id| id > 0));
    assert!(final_json["delivery_id"].as_i64().is_some_and(|id| id > 0));
    assert_eq!(final_json["outcome"], "accepted");
    assert_eq!(
        final_json["message_id"],
        final_json["receipt"]["message_id"]
    );
    assert_eq!(
        final_json["delivery_id"],
        final_json["receipt"]["delivery_id"]
    );
    assert_eq!(final_json["outcome"], final_json["receipt"]["outcome"]);
    check_reply_ledger(&daemon, &ask_id_str, &start_json);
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

    // Retire worker --close-block closes Rex block.
    let (ok, _, err) = run_crest(&daemon, &[], &["retire", "worker", "--close-block"]);
    assert!(ok, "retire failed: {err}");
    assert!(!rex.block_exists("block:worker"));
}

#[test]
fn start_initial_ask_attribution_handoff_rename_and_soft_retire() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(
        &daemon,
        &coord_env,
        &["adopt", "--name", "coord", "--parentless"],
    );

    // Start with --ask, --settle-ms, --requested-* attribution, and --placement detached.
    let started = run_json(
        &daemon,
        &coord_env,
        &[
            "start",
            "--name",
            "worker",
            "--cwd",
            "/tmp",
            "--backend",
            "codex",
            "--placement",
            "detached",
            "--requested-model",
            "gpt-5",
            "--requested-provider",
            "openai",
            "--requested-effort",
            "high",
            "--ask",
            "--body",
            "initial task",
            "--no-remind",
            "--settle-ms",
            "40",
            "--",
            "--model",
            "gpt-5",
        ],
    );
    assert_eq!(started["start_outcome"], "succeeded");
    assert_eq!(started["initial_message"]["outcome"], "accepted");
    let worker_blk = started["rex_block_id"].as_str().expect("blk").to_string();
    let worker_inc = started["incarnation_id"].as_i64().expect("inc");
    let worker_agent = started["agent_id"].as_i64().expect("agent");

    let attr = run_json(
        &daemon,
        &[],
        &["attribution", "--incarnation-id", &worker_inc.to_string()],
    );
    assert_eq!(attr["requested"]["model"], "gpt-5");
    assert_eq!(attr["requested"]["provider"], "openai");
    assert_eq!(attr["requested"]["effort"], "high");
    assert_eq!(
        attr["requested_backend_args"],
        serde_json::json!(["--model", "gpt-5"])
    );

    // Rename keeps incarnation_id unchanged and updates Rex block label.
    let renamed = run_json(&daemon, &[], &["rename", "worker", "--name", "worker-v2"]);
    assert_eq!(renamed["public_name"], "worker-v2");
    assert_eq!(renamed["incarnation_id"], worker_inc);
    assert_eq!(rex.block_label(&worker_blk).as_deref(), Some("worker-v2"));

    let by_blk = run_json(&daemon, &[], &["who", "--rex-block", &worker_blk]);
    assert_eq!(by_blk["public_name"], "worker-v2");
    let hist = run_json(&daemon, &[], &["who", "worker-v2", "--history"]);
    assert_eq!(hist["claimants"].as_array().expect("c").len(), 1);
    let resolved = run_json(&daemon, &[], &["who", "worker-v2", "--resolve"]);
    assert_eq!(resolved["selection_reason"], "unique_addressable");

    // Handoff replaces Ready incarnation by alias and supersedes the old one.
    let handed = run_json(
        &daemon,
        &coord_env,
        &[
            "handoff",
            "--replace",
            "worker-v2",
            "--cwd",
            "/tmp",
            "--backend",
            "claude",
        ],
    );
    assert_eq!(handed["agent_id"], worker_agent);
    assert_ne!(handed["incarnation_id"], worker_inc);

    let report = run_json(&daemon, &[], &["report", "--live", "--active"]);
    assert_eq!(report["agents"].as_array().expect("agents").len(), 2);

    // Soft retire ends incarnation without closing Rex block.
    let new_blk = handed["rex_block_id"].as_str().expect("blk").to_string();
    let soft = run_json(&daemon, &[], &["retire", "worker-v2"]);
    assert_eq!(soft["state"], "retired");
    assert_eq!(soft["closed_block"], false);
    assert!(rex.block_exists(&new_blk));

    // Notice creation + name-info.
    let note = run_json(&daemon, &coord_env, &["notice", "--body", "manual check"]);
    assert_eq!(note["kind"], "operator");
    let ni = run_json(&daemon, &[], &["name-info", "worker-v2"]);
    assert_eq!(ni["claimants"][0]["has_ready_incarnation"], false);
}

#[test]
fn idle_gated_reminder_interval_and_unseen_cancellation() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:old", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let old_env = [("REX_SESSION", "session:main"), ("REX_BLOCK", "block:old")];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(&daemon, &old_env, &["adopt", "--name", "reusable"]);

    let ask = run_json(
        &daemon,
        &coord_env,
        &[
            "ask",
            "reusable",
            "--body",
            "idle check",
            "--remind-after-ms",
            "80",
        ],
    );
    let ask_id = ask["message_id"].as_i64().expect("id").to_string();

    // Decrease interval must fail; increase must succeed.
    let (ok, _, err) = run_crest(
        &daemon,
        &old_env,
        &["reminder-interval", &ask_id, "--every", "40ms"],
    );
    assert!(!ok && err.contains("interval_decrease_refused"), "{err}");

    let (ok, _, err) = run_crest(
        &daemon,
        &old_env,
        &["reminder-interval", &ask_id, "--every", "120ms"],
    );
    assert!(ok, "increasing interval should succeed: {err}");

    // While block:old is working, reminder must NOT be injected!
    rex.set_osc_status("block:old", "working", None, true);
    thread::sleep(Duration::from_millis(220));
    assert!(
        !rex.pastes("block:old")
            .iter()
            .any(|p| p.contains("<crest-reminder")),
        "working block must not receive reminder"
    );

    // Return to idle -> reminder fires on tick!
    rex.set_osc_status("block:old", "idle", None, true);
    let mut reminded = false;
    for _ in 0..30 {
        if rex
            .pastes("block:old")
            .iter()
            .any(|p| p.contains("<crest-reminder"))
        {
            reminded = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(reminded, "idle block should receive due reminder");

    // Soft-retire reusable (orphans open ask) -> re-adopt -> unseen cancellation surfaces on pending!
    let _ = run_json(&daemon, &[], &["retire", "reusable"]);
    let _ = run_json(&daemon, &old_env, &["adopt", "--name", "reusable"]);
    let pending = run_json(&daemon, &old_env, &["pending", "--mine"]);
    assert_eq!(
        pending["unseen_cancellations"]
            .as_array()
            .expect("uc")
            .len(),
        1
    );
    let pending2 = run_json(&daemon, &old_env, &["pending", "--mine"]);
    assert_eq!(
        pending2["unseen_cancellations"]
            .as_array()
            .expect("uc2")
            .len(),
        0
    );
}

#[test]
fn ask_absence_orphans_after_grace() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let socket_path = dir.path().join("crest.sock");
    let db_path = dir.path().join("crest.sqlite3");
    let receipt_path = dir.path().join("last-response.ndjson");
    let child = Command::new(env!("CARGO_BIN_EXE_crestd"))
        .arg("--socket")
        .arg(&socket_path)
        .arg("--db")
        .arg(&db_path)
        .arg("--rex-socket")
        .arg(&rex_sock)
        .arg("--tick-ms")
        .arg("40")
        .arg("--observe-ms")
        .arg("100")
        .arg("--ask-orphan-grace-ms")
        .arg("120")
        .env("CREST_DISABLE_WORKSPACE_TRUST", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn crestd");
    let daemon = DaemonProcess {
        child,
        socket_path,
        db_path,
        rex_socket_path: rex_sock,
        receipt_path,
    };
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:worker"),
        ],
        &["adopt", "--name", "worker"],
    );
    let ask = run_json(
        &daemon,
        &coord_env,
        &["ask", "worker", "--body", "orphan me"],
    );
    let ask_id = ask["message_id"].as_i64().expect("id").to_string();

    // Soft-retire worker? Wait: soft-retire already orphans owed obligations immediately.
    // To test absence-grace orphaning, close coord (the waiting party!) or lose a block in Rex.
    let _ = run_json(&daemon, &[], &["retire", "coord"]);

    let mut orphaned = false;
    for _ in 0..30 {
        let info = run_json(&daemon, &[], &["ask-info", &ask_id]);
        if info["state"] == "orphaned" {
            orphaned = true;
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        orphaned,
        "ask with absent waiting party should orphan after grace"
    );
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

#[test]
fn delayed_tell_delivery_and_prewrite_cancel() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:worker"),
        ],
        &["adopt", "--name", "worker"],
    );

    let delayed = run_json(
        &daemon,
        &coord_env,
        &[
            "tell",
            "worker",
            "--due-in",
            "140ms",
            "--body",
            "later hello",
        ],
    );
    assert_eq!(delayed["outcome"], "queued");
    assert_eq!(delayed["hold_reason"], "scheduled");
    assert_eq!(rex.pastes("block:worker"), Vec::<String>::new());

    let to_cancel = run_json(
        &daemon,
        &coord_env,
        &[
            "tell",
            "worker",
            "--due-in",
            "250ms",
            "--body",
            "never sent",
        ],
    );
    let cancel_del_id = to_cancel["delivery_id"].as_i64().expect("del").to_string();
    let cancelled_del = run_json(
        &daemon,
        &coord_env,
        &[
            "schedule-cancel",
            "--delivery-id",
            &cancel_del_id,
            "--reason",
            "obsolete",
        ],
    );
    assert_eq!(cancelled_del["outcome"], "cancelled");

    let mut delivered = false;
    for _ in 0..30 {
        if rex
            .pastes("block:worker")
            .iter()
            .any(|p| p.contains("later hello"))
        {
            delivered = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(delivered, "delayed tell did not drain when due");
    thread::sleep(Duration::from_millis(260));
    assert!(
        !rex.pastes("block:worker")
            .iter()
            .any(|p| p.contains("never sent"))
    );
}

#[test]
fn repeating_tell_schedule_list_and_cancel_auth() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");
    rex.add_block("session:main", "block:bystander", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let bystander_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:bystander"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:worker"),
        ],
        &["adopt", "--name", "worker"],
    );
    let _ = run_json(&daemon, &bystander_env, &["adopt", "--name", "bystander"]);

    let sched = run_json(
        &daemon,
        &coord_env,
        &[
            "tell",
            "worker",
            "--every",
            "90ms",
            "--body",
            "heartbeat ping",
        ],
    );
    let sched_id = sched["schedule_id"].as_i64().expect("sched_id").to_string();
    let list = run_json(&daemon, &[], &["schedules"]);
    assert_eq!(list["schedules"].as_array().expect("arr").len(), 1);
    assert_eq!(list["schedules"][0]["body"], "heartbeat ping");

    let mut heartbeat_seen = false;
    for _ in 0..30 {
        if rex
            .pastes("block:worker")
            .iter()
            .any(|p| p.contains("heartbeat ping"))
        {
            heartbeat_seen = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(heartbeat_seen, "repeating schedule did not fire");

    let (ok, _, err) = run_crest(
        &daemon,
        &bystander_env,
        &["schedule-cancel", &sched_id, "--reason", "not mine"],
    );
    assert!(
        !ok && err.contains("forbidden"),
        "bystander must be refused: {err}"
    );

    let cancelled = run_json(
        &daemon,
        &coord_env,
        &["schedule-cancel", &sched_id, "--reason", "done checking"],
    );
    assert_eq!(cancelled["state"], "cancelled");
}

#[test]
fn missed_oneshot_schedule_marks_unknown_across_restart() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let mut daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:worker"),
        ],
        &["adopt", "--name", "worker"],
    );

    let delayed = run_json(
        &daemon,
        &coord_env,
        &[
            "tell",
            "worker",
            "--due-in",
            "120ms",
            "--body",
            "missed wake",
        ],
    );
    assert_eq!(delayed["outcome"], "queued");

    // Stop crestd across the due deadline, then restart and wait for recovery.
    let _ = daemon.child.kill();
    let _ = daemon.child.wait();
    let _ = fs::remove_file(&daemon.socket_path);
    thread::sleep(Duration::from_millis(180));

    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 150, None, None);
    daemon2.wait_socket_ready();
    thread::sleep(Duration::from_millis(120));

    assert!(
        rex.pastes("block:worker").is_empty(),
        "missed wake must not inject stale prompt"
    );
    let notices = run_json(&daemon2, &[], &["notices"]);
    assert!(
        notices["notices"]
            .as_array()
            .expect("notices")
            .iter()
            .any(|n| n["kind"] == "missed_scheduled_delivery")
    );
}

fn wait_until(mut pred: impl FnMut() -> bool, msg: &str) {
    for _ in 0..40 {
        if pred() {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(pred(), "{msg}");
}

fn adopt_claude_and_report(
    daemon: &DaemonProcess,
    env: &[(&str, &str)],
    name: &str,
    session_id: &str,
) -> Value {
    let rec = run_json(
        daemon,
        env,
        &["adopt", "--name", name, "--backend", "claude"],
    );
    let _ = run_json(
        daemon,
        env,
        &[
            "session-report",
            "--session-id",
            session_id,
            "--backend",
            "claude",
        ],
    );
    rec
}

fn spawn_clear_in_bg(
    daemon: &DaemonProcess,
    target: &str,
) -> thread::JoinHandle<std::process::Output> {
    let sock = daemon.socket_path.clone();
    let rec = daemon.receipt_path.clone();
    let name = target.to_string();
    thread::spawn(move || {
        Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock)
            .env("CREST_RECEIPT_PATH", &rec)
            .args(["clear", &name])
            .output()
            .expect("crest clear")
    })
}

#[test]
fn standalone_clear_protocols_parking_and_settle_gap() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:sh", "", "/tmp/repo");
    rex.add_block("session:main", "block:claude", "", "/tmp/repo");
    rex.add_block("session:main", "block:opencode", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "60"],
    );
    daemon.wait_socket_ready();

    let claude_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:claude"),
    ];
    let _ = run_json(
        &daemon,
        &[("REX_SESSION", "session:main"), ("REX_BLOCK", "block:sh")],
        &["adopt", "--name", "shworker", "--backend", "sh"],
    );
    let _ = adopt_claude_and_report(&daemon, &claude_env, "cworker", "claude-s1");
    let _ = run_json(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:opencode"),
        ],
        &["adopt", "--name", "oworker", "--backend", "opencode"],
    );

    let (ok, _, err) = run_crest(&daemon, &[], &["clear", "shworker"]);
    assert!(!ok && err.contains("incompatible_runtime"), "{err}");

    let oc = run_json(&daemon, &[], &["clear", "oworker"]);
    assert_eq!(oc["state"], "succeeded");
    assert_eq!(oc["command"], "/clear");

    let clear_handle = spawn_clear_in_bg(&daemon, "cworker");
    wait_until(
        || rex.pastes("block:claude").iter().any(|p| p == "/clear"),
        "/clear missing",
    );

    let _ = run_json(&daemon, &[], &["notices"]);
    let _ = run_json(
        &daemon,
        &claude_env,
        &[
            "session-report",
            "--session-id",
            "claude-s1",
            "--backend",
            "claude",
        ],
    );
    thread::sleep(Duration::from_millis(40));
    assert!(
        !clear_handle.is_finished(),
        "same session id must not complete OnClear"
    );

    let _ = run_json(
        &daemon,
        &claude_env,
        &[
            "session-report",
            "--session-id",
            "claude-s2",
            "--backend",
            "claude",
        ],
    );
    let out = clear_handle.join().expect("join clear");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cleared: Value = serde_json::from_slice(&out.stdout).expect("clear json");
    assert_eq!(cleared["state"], "succeeded");
    assert_eq!(cleared["post_clear_native_session_id"], "claude-s2");
}

fn setup_renew_coord_worker(dir: &tempfile::TempDir) -> (FakeRexServer, DaemonProcess, Value) {
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "40"],
    );
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let worker = adopt_claude_and_report(&daemon, &worker_env, "worker", "s1");
    (rex, daemon, worker)
}

fn wait_first_pending_ask_id(daemon: &DaemonProcess, env: &[(&str, &str)]) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    loop {
        let pending = run_json(daemon, env, &["pending", "--mine"]);
        if let Some(ask_id) = pending["obligations"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|ob| ob["ask_message_id"].as_i64())
        {
            return ask_id.to_string();
        }
        assert!(std::time::Instant::now() < deadline, "prepare ask created");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn renew_lifecycle_delivery_hold_and_report() {
    let dir = tempdir().expect("tempdir");
    let (rex, daemon, worker) = setup_renew_coord_worker(&dir);
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();
    let renew = run_json(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save state",
            "--prompt",
            "continue task verbatim",
            "--on-timeout",
            "abort",
            "--prepare-timeout",
            "30s",
        ],
    );
    let renew_id = renew["renew_id"].as_i64().expect("rid").to_string();

    let prep_ask_id = wait_first_pending_ask_id(&daemon, &worker_env);
    wait_until(
        || {
            rex.pastes("block:worker")
                .iter()
                .any(|p| p.contains("save state"))
        },
        "prepare pasted",
    );
    let rep = run_json(&daemon, &[], &["report", "--active"]);
    assert!(rep["agents"].as_array().expect("a").iter().any(|a| {
        a["incarnations"]
            .as_array()
            .is_some_and(|incs| incs.iter().any(|i| i["renew"]["renew_id"].is_i64()))
    }));

    let reply_out = run_json(
        &daemon,
        &worker_env,
        &["reply", &prep_ask_id, "--final", "--body", "ready"],
    );
    assert_eq!(reply_res_outcome(&reply_out), ("accepted", "resolved"));
    reply_wait_turn_gated_clear(&rex, "block:worker", &prep_ask_id, "idle", false);

    let _ = run_json(
        &daemon,
        &coord_env,
        &["tell", "worker", "--body", "held during clear"],
    );
    let (ok, _, err) = run_crest(
        &daemon,
        &coord_env,
        &["renew-cancel", &renew_id, "--reason", "stop"],
    );
    assert!(!ok && err.contains("renew_clearing_active"), "{err}");
    thread::sleep(Duration::from_millis(60));
    assert!(
        !rex.pastes("block:worker")
            .iter()
            .any(|p| p.contains("held during clear"))
    );

    report_session(&daemon, &worker_env, "claude", "s2");
    wait_until(
        || {
            let pastes = rex.pastes("block:worker");
            pastes.iter().any(|p| {
                p.contains("continue task verbatim")
                    && p.contains("<crest-system renew=")
                    && p.contains("Your backend-native context was rotated")
            }) && pastes.iter().any(|p| p.contains("held during clear"))
        },
        "resume continuation and held tell after rotation",
    );
}

#[test]
fn renew_prepare_guards_refuse_alias_and_plain_cancel() {
    let dir = tempdir().expect("tempdir");
    let (rex, daemon, worker) = setup_renew_coord_worker(&dir);
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];

    let (ok, _, err) = run_crest(
        &daemon,
        &coord_env,
        &[
            "renew",
            "worker",
            "--prepare-prompt",
            "save",
            "--prompt",
            "go",
            "--on-timeout",
            "abort",
        ],
    );
    assert!(!ok && err.contains("exact --agent-id"), "{err}");

    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();
    let renew = run_json(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save",
            "--prompt",
            "never inject",
            "--on-timeout",
            "abort",
            "--prepare-timeout",
            "30s",
        ],
    );
    let renew_id = renew["renew_id"].as_i64().expect("rid").to_string();
    let prep_id = wait_first_pending_ask_id(&daemon, &worker_env);
    let (ok, _, err) = run_crest(
        &daemon,
        &worker_env,
        &["cancel", &prep_id, "--reason", "bypass"],
    );
    assert!(!ok && err.contains("renew_prepare_ask"), "{err}");
    let cancelled = run_json(
        &daemon,
        &coord_env,
        &["renew-cancel", &renew_id, "--reason", "guard checked"],
    );
    assert_eq!(cancelled["phase"], "aborted");
    assert!(!rex.pastes("block:worker").iter().any(|p| p == "/clear"));
}

#[test]
fn renew_prepare_abort_timeout() {
    let dir = tempdir().expect("tempdir");
    let (rex, daemon, worker) = setup_renew_coord_worker(&dir);
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();

    let _ = run_json(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save",
            "--prompt",
            "never inject",
            "--on-timeout",
            "abort",
            "--prepare-timeout",
            "50ms",
        ],
    );
    wait_until(
        || {
            run_json(&daemon, &[], &["notices"])["notices"]
                .as_array()
                .expect("n")
                .iter()
                .any(|n| n["kind"] == "renew_prepare_timeout")
        },
        "abort timeout notice recorded",
    );
    assert!(!rex.pastes("block:worker").iter().any(|p| p == "/clear"));
}

#[test]
fn renew_prepare_proceed_timeout() {
    let dir = tempdir().expect("tempdir");
    let (rex, daemon, worker) = setup_renew_coord_worker(&dir);
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();

    let _ = run_json(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save 2",
            "--prompt",
            "proceed after timeout",
            "--on-timeout",
            "proceed",
            "--prepare-timeout",
            "50ms",
        ],
    );
    wait_until(
        || {
            rex.pastes("block:worker")
                .iter()
                .any(|p| p.contains("save 2"))
        },
        "prepare 2 pasted",
    );
    rex.set_osc_status("block:worker", "idle", None, false);
    wait_until(
        || rex.pastes("block:worker").iter().any(|p| p == "/clear"),
        "proceed timeout triggers clear",
    );
    let _ = run_json(
        &daemon,
        &worker_env,
        &[
            "session-report",
            "--session-id",
            "s2",
            "--backend",
            "claude",
        ],
    );
    wait_until(
        || {
            rex.pastes("block:worker")
                .iter()
                .any(|p| p.contains("proceed after timeout"))
        },
        "proceed timeout resumes",
    );
}

#[test]
fn renew_every_active_occupancy_only_advances_when_working() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "40"],
    );
    daemon.wait_socket_ready();

    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let worker = run_json(
        &daemon,
        &worker_env,
        &["adopt", "--name", "worker", "--backend", "claude"],
    );
    report_session(&daemon, &worker_env, "claude", "s1");
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();

    rex.set_osc_status("block:worker", "idle", None, true);
    let renew = run_json(
        &daemon,
        &worker_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "wrap up",
            "--prompt",
            "resume",
            "--on-timeout",
            "proceed",
            "--every",
            "140ms",
        ],
    );
    let renew_id = renew["renew_id"].as_i64().expect("rid").to_string();

    // Idle for 200ms: active-occupancy clock MUST NOT fire prepare ask!
    thread::sleep(Duration::from_millis(200));
    let pending = run_json(&daemon, &worker_env, &["pending", "--mine"]);
    assert_eq!(
        pending["obligations"].as_array().expect("obs"),
        &Vec::<Value>::new()
    );

    // Mark block working: active-occupancy drains 140ms and fires Preparing!
    rex.set_osc_status("block:worker", "working", None, true);
    let mut triggered = false;
    for _ in 0..40 {
        let pending = run_json(&daemon, &worker_env, &["pending", "--mine"]);
        if !pending["obligations"].as_array().expect("obs").is_empty() {
            triggered = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(triggered, "working occupancy should trigger --every renew");

    let aborted = run_json(
        &daemon,
        &worker_env,
        &["renew-cancel", &renew_id, "--reason", "test done"],
    );
    assert_eq!(aborted["phase"], "aborted");
}

fn reply_res_outcome(reply: &Value) -> (&str, &str) {
    (
        reply["receipt"]["outcome"].as_str().expect("outcome"),
        reply["obligation_state"]
            .as_str()
            .expect("obligation_state"),
    )
}

fn wait_paste_contains(rex: &FakeRexServer, block_id: &str, needle: &str, msg: &str) {
    wait_until(
        || rex.pastes(block_id).iter().any(|p| p.contains(needle)),
        msg,
    );
}

fn report_session(daemon: &DaemonProcess, env: &[(&str, &str)], backend: &str, session_id: &str) {
    let _ = run_json(
        daemon,
        env,
        &[
            "session-report",
            "--session-id",
            session_id,
            "--backend",
            backend,
        ],
    );
}

fn reply_wait_turn_gated_clear(
    rex: &FakeRexServer,
    worker_block: &str,
    prep_ask_id: &str,
    completion_osc_state: &str,
    emit_event: bool,
) {
    thread::sleep(Duration::from_millis(120));
    let during_turn = rex.pastes(worker_block);
    assert!(
        !during_turn
            .iter()
            .any(|p| p.contains(&format!("re={prep_ask_id}"))),
        "renew prepare reply must not inject into {worker_block}: {during_turn:?}"
    );
    assert!(
        !during_turn.iter().any(|p| p == "/clear"),
        "/clear must wait while {worker_block} turn is active: {during_turn:?}"
    );
    rex.set_osc_status(worker_block, completion_osc_state, None, emit_event);
    wait_until(
        || {
            rex.pastes(worker_block)
                .iter()
                .filter(|p| *p == "/clear")
                .count()
                == 1
        },
        "/clear sent after turn completion",
    );
}

fn verify_codex_resume_and_rotation(
    rex: &FakeRexServer,
    daemon: &DaemonProcess,
    worker_env: &[(&str, &str)],
    renew_id: i64,
    resume_needle: &str,
    ids: (&str, &str),
) {
    let worker_block = worker_env
        .iter()
        .find(|(k, _)| *k == "REX_BLOCK")
        .expect("REX_BLOCK")
        .1;
    let (same_id, next_id) = ids;
    wait_until(
        || {
            rex.pastes(worker_block)
                .iter()
                .any(|p| p.contains("<crest-system renew=") && p.contains(resume_needle))
        },
        "resume continuation pasted after /clear",
    );
    let pastes = rex.pastes(worker_block);
    assert_eq!(pastes.iter().filter(|p| *p == "/clear").count(), 1);
    let resume = pastes
        .iter()
        .find(|p| p.contains("<crest-system renew=") && p.contains(resume_needle))
        .expect("resume envelope");
    assert!(
        resume.contains("rotation is confirmed once a new native session ID is reported"),
        "expected unproved rotation phrasing: {resume}"
    );
    assert!(
        !resume.contains("Your backend-native context was rotated"),
        "OnNextPrompt resume must not claim rotation already occurred: {resume}"
    );

    let db = rusqlite::Connection::open(&daemon.db_path).expect("open db");
    let query_phase = || -> String {
        db.query_row("SELECT phase FROM renews WHERE id = ?1", [renew_id], |r| {
            r.get(0)
        })
        .expect("renew phase")
    };
    wait_until(
        || query_phase() == "injected",
        "renew transitions to injected once daemon commits inject result",
    );
    report_session(daemon, worker_env, "codex", same_id);
    assert_eq!(query_phase(), "injected");
    report_session(daemon, worker_env, "codex", next_id);
    assert_eq!(query_phase(), "done");
}

#[test]
fn self_renew_codex_waits_for_turn_completion_and_proves_rotation() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:codex", "", "/tmp/repo");
    rex.add_block("session:main", "block:busy", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "40"],
    );
    daemon.wait_socket_ready();

    let codex_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:codex"),
    ];
    let busy_env = [("REX_SESSION", "session:main"), ("REX_BLOCK", "block:busy")];
    let _ = run_json(
        &daemon,
        &codex_env,
        &["adopt", "--name", "codexworker", "--backend", "codex"],
    );
    report_session(&daemon, &codex_env, "codex", "codex-t1");
    let _ = run_json(
        &daemon,
        &busy_env,
        &["adopt", "--name", "busy", "--backend", "codex"],
    );
    rex.set_osc_status("block:busy", "working", None, false);
    let (ok, _, err) = run_crest(&daemon, &[], &["clear", "busy"]);
    assert!(!ok && err.contains("turn_active"), "{err}");
    assert_eq!(rex.pastes("block:busy"), Vec::<String>::new());

    let renew = run_json(
        &daemon,
        &codex_env,
        &[
            "renew",
            "--prepare-prompt",
            "save checkpoint",
            "--prompt",
            "resume from checkpoint",
            "--on-timeout",
            "abort",
            "--prepare-timeout",
            "30s",
        ],
    );
    let renew_id = renew["renew_id"].as_i64().expect("renew_id");
    let prep_id = wait_first_pending_ask_id(&daemon, &codex_env);
    wait_paste_contains(&rex, "block:codex", "save checkpoint", "self-renew prepare");

    let reply_out = run_json(
        &daemon,
        &codex_env,
        &["reply", &prep_id, "--final", "--body", "checkpoint saved"],
    );
    assert_eq!(reply_res_outcome(&reply_out), ("accepted", "resolved"));
    reply_wait_turn_gated_clear(&rex, "block:codex", &prep_id, "done", true);
    verify_codex_resume_and_rotation(
        &rex,
        &daemon,
        &codex_env,
        renew_id,
        "resume from checkpoint",
        ("codex-t1", "codex-t2"),
    );
}

#[test]
fn external_renew_codex_waits_for_turn_completion_and_proves_rotation() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "40"],
    );
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let worker = run_json(
        &daemon,
        &worker_env,
        &["adopt", "--name", "codexworker", "--backend", "codex"],
    );
    report_session(&daemon, &worker_env, "codex", "codex-e1");
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();

    let renew = run_json(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "checkpoint external",
            "--prompt",
            "continue external",
            "--on-timeout",
            "abort",
            "--prepare-timeout",
            "30s",
        ],
    );
    let renew_id = renew["renew_id"].as_i64().expect("renew_id");
    let prep_id = wait_first_pending_ask_id(&daemon, &worker_env);
    wait_paste_contains(
        &rex,
        "block:worker",
        "checkpoint external",
        "external prepare",
    );

    let reply_out = run_json(
        &daemon,
        &worker_env,
        &["reply", &prep_id, "--final", "--body", "ready external"],
    );
    assert_eq!(reply_res_outcome(&reply_out), ("accepted", "resolved"));
    reply_wait_turn_gated_clear(&rex, "block:worker", &prep_id, "done", true);
    assert!(
        !rex.pastes("block:coord")
            .iter()
            .any(|p| p.contains(&format!("re={prep_id}"))),
        "prepare reply must not inject into coordinator pane"
    );
    verify_codex_resume_and_rotation(
        &rex,
        &daemon,
        &worker_env,
        renew_id,
        "continue external",
        ("codex-e1", "codex-e2"),
    );
}

#[test]
fn on_clear_requires_native_session_before_clear_or_renew() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 100, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let worker = run_json(
        &daemon,
        &worker_env,
        &["adopt", "--name", "grokworker", "--backend", "grok"],
    );
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();

    let (ok_clear, _, err_clear) = run_crest(&daemon, &coord_env, &["clear", "grokworker"]);
    assert!(
        !ok_clear && err_clear.contains("missing_native_session"),
        "clear without native_session_id must refuse: {err_clear}"
    );
    let (ok_renew, _, err_renew) = run_crest(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save",
            "--prompt",
            "resume",
            "--on-timeout",
            "abort",
        ],
    );
    assert!(
        !ok_renew && err_renew.contains("missing_native_session"),
        "renew without native_session_id must refuse: {err_renew}"
    );
    assert!(
        rex.pastes("block:worker").is_empty(),
        "no prompt or clear bytes should reach Rex on missing_native_session"
    );

    report_session(&daemon, &worker_env, "grok", "g1");
    let clear_handle = spawn_clear_in_bg(&daemon, "grokworker");
    wait_paste_contains(&rex, "block:worker", "/new", "grok /new sent after report");
    report_session(&daemon, &worker_env, "grok", "g2");
    let clear_out = clear_handle.join().expect("join clear");
    assert!(
        clear_out.status.success(),
        "clear should succeed after rotation: {}",
        String::from_utf8_lossy(&clear_out.stderr)
    );
}

fn start_grok_renew_into_clearing(
    rex: &FakeRexServer,
    daemon: &DaemonProcess,
    resume_prompt: &str,
) -> (String, String, i64) {
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let _ = run_json(daemon, &coord_env, &["adopt", "--name", "coord"]);
    let worker = run_json(
        daemon,
        &worker_env,
        &["adopt", "--name", "grokworker", "--backend", "grok"],
    );
    report_session(daemon, &worker_env, "grok", "g1");
    let wid = worker["agent_id"].as_i64().expect("wid").to_string();
    let winc = worker["incarnation_id"].as_i64().expect("winc").to_string();

    let renew = run_json(
        daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save state",
            "--prompt",
            resume_prompt,
            "--on-timeout",
            "abort",
            "--prepare-timeout",
            "30s",
        ],
    );
    let renew_id = renew["renew_id"].as_i64().expect("rid");
    let prep_ask_id = wait_first_pending_ask_id(daemon, &worker_env);
    wait_paste_contains(rex, "block:worker", "save state", "prepare pasted");

    let reply_out = run_json(
        daemon,
        &worker_env,
        &["reply", &prep_ask_id, "--final", "--body", "ready"],
    );
    assert_eq!(reply_res_outcome(&reply_out), ("accepted", "resolved"));
    rex.set_osc_status("block:worker", "idle", None, false);
    wait_until(
        || rex.pastes("block:worker").iter().any(|p| p == "/new"),
        "/new sent after turn completed",
    );
    (wid, winc, renew_id)
}

#[test]
fn on_clear_renew_abandons_after_timeout_and_drains_held_deliveries() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &[
            "--clear-settle-ms",
            "20",
            "--renew-silence-ms",
            "500",
            "--renew-abandon-ms",
            "750",
        ],
    );
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let (wid, winc, renew_id) =
        start_grok_renew_into_clearing(&rex, &daemon, "never injected without rotation");

    let _ = run_json(
        &daemon,
        &coord_env,
        &["tell", "grokworker", "--body", "deliver after abandon"],
    );

    wait_until(
        || {
            let notices = run_json(&daemon, &[], &["notices"])["notices"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            notices.iter().any(|n| n["kind"] == "renew_clear_unproven")
                && notices
                    .iter()
                    .any(|n| n["kind"] == "renew_cycle_abandoned_unproven")
        },
        "silence and abandon notices recorded",
    );
    wait_paste_contains(
        &rex,
        "block:worker",
        "deliver after abandon",
        "held tell must drain after clearing renew abandons",
    );
    assert!(
        !rex.pastes("block:worker")
            .iter()
            .any(|p| p.contains("<crest-system renew=")),
        "resume prompt must not inject without rotation proof"
    );

    let db = rusqlite::Connection::open(&daemon.db_path).expect("open db");
    let phase: String = db
        .query_row("SELECT phase FROM renews WHERE id = ?1", [renew_id], |r| {
            r.get(0)
        })
        .expect("renew phase");
    assert_eq!(phase, "aborted");

    // Subsequent renew should not be blocked by the abandoned renew.
    let renew2 = run_json(
        &daemon,
        &coord_env,
        &[
            "renew",
            "--agent-id",
            &wid,
            "--incarnation-id",
            &winc,
            "--prepare-prompt",
            "save again",
            "--prompt",
            "resume again",
            "--on-timeout",
            "abort",
        ],
    );
    assert!(renew2["renew_id"].as_i64().is_some());
}

#[test]
fn on_clear_renew_cancel_allowed_once_unproven_and_drains_held_deliveries() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &[
            "--clear-settle-ms",
            "20",
            "--renew-silence-ms",
            "500",
            "--renew-abandon-ms",
            "60000",
        ],
    );
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let (_, _, renew_id) = start_grok_renew_into_clearing(&rex, &daemon, "resume canceled");
    let renew_id = renew_id.to_string();

    let _ = run_json(
        &daemon,
        &coord_env,
        &["tell", "grokworker", "--body", "held until unproven cancel"],
    );
    let (ok_early, _, err_early) = run_crest(
        &daemon,
        &coord_env,
        &["renew-cancel", &renew_id, "--reason", "too early"],
    );
    assert!(
        !ok_early && err_early.contains("renew_clearing_active"),
        "expected renew_clearing_active before silence threshold: {err_early}"
    );

    wait_until(
        || {
            run_json(&daemon, &[], &["notices"])["notices"]
                .as_array()
                .expect("n")
                .iter()
                .any(|n| n["kind"] == "renew_clear_unproven")
        },
        "renew_clear_unproven notice should fire after silence threshold",
    );

    let cancelled = run_json(
        &daemon,
        &coord_env,
        &["renew-cancel", &renew_id, "--reason", "hook missing"],
    );
    assert_eq!(cancelled["phase"], "aborted");
    wait_paste_contains(
        &rex,
        "block:worker",
        "held until unproven cancel",
        "held tell must drain after unproven renew-cancel",
    );
}

#[test]
fn start_reports_shared_cwd_agents_without_blocking() {
    let dir = tempdir().expect("tempdir");
    let alpha = dir.path().join("alpha");
    let beta = dir.path().join("beta");
    std::fs::create_dir_all(&alpha).expect("mkdir alpha");
    std::fs::create_dir_all(&beta).expect("mkdir beta");
    let alpha_str = alpha.to_str().expect("utf8 alpha");
    let beta_str = beta.to_str().expect("utf8 beta");

    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "coord", beta_str);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 100, None, None);
    daemon.wait_socket_ready();
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);

    let first = run_json(
        &daemon,
        &coord_env,
        &["start", "--name", "first", "--cwd", alpha_str],
    );
    assert!(
        first.get("shared_cwd_agents").is_none(),
        "first agent in empty dir should omit shared_cwd_agents: {first}"
    );

    let second = run_json(
        &daemon,
        &coord_env,
        &["start", "--name", "second", "--cwd", alpha_str],
    );
    let shared = second["shared_cwd_agents"]
        .as_array()
        .expect("second start in same dir should report shared_cwd_agents");
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0]["public_name"], "first");
    assert_eq!(shared[0]["agent_id"], first["agent_id"]);
    assert_eq!(shared[0]["incarnation_id"], first["incarnation_id"]);

    let third = run_json(
        &daemon,
        &coord_env,
        &["start", "--name", "third", "--cwd", beta_str],
    );
    let shared_beta = third["shared_cwd_agents"]
        .as_array()
        .expect("third start shares beta with coord");
    assert_eq!(shared_beta.len(), 1);
    assert_eq!(shared_beta[0]["public_name"], "coord");
}

fn start_agy_worker_block(
    daemon: &DaemonProcess,
    coord_env: &[(&str, &str)],
    name: &str,
    cwd: &str,
    extra_args: &[&str],
) -> String {
    let mut args = vec!["start", "--name", name, "--cwd", cwd, "--backend", "agy"];
    args.extend_from_slice(extra_args);
    run_json(daemon, coord_env, &args)["rex_block_id"]
        .as_str()
        .expect("rex_block_id")
        .to_string()
}

fn assert_tell_held_blocked(
    rex: &FakeRexServer,
    daemon: &DaemonProcess,
    coord_env: &[(&str, &str)],
    target: &str,
    block_id: &str,
    body: &str,
    expected_pastes: usize,
) {
    let held = run_json(daemon, coord_env, &["tell", target, "--body", body]);
    assert_eq!(held["outcome"], "queued");
    assert_eq!(held["hold_reason"], "interactive_blocked");
    thread::sleep(Duration::from_millis(80));
    assert_eq!(rex.pastes(block_id).len(), expected_pastes);
}

fn blocked_agy_status(msg: &str) -> Value {
    json!({ "records": [{ "state": "blocked", "kind": "permission", "app": "antigravity", "msg": msg }] })
}

#[test]
fn agy_passive_artifact_approve_plan_delivers_only_when_screen_shows_idle_composer() {
    let dir = tempdir().expect("tempdir");
    let work = dir.path().join("repo");
    std::fs::create_dir_all(&work).expect("mkdir work");
    let work_str = work.to_str().expect("utf8 work");

    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "coord", work_str);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 100, None, None);
    daemon.wait_socket_ready();
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);

    let auto_block = start_agy_worker_block(
        &daemon,
        &coord_env,
        "autoagy",
        work_str,
        &[
            "--",
            "--settings",
            r#"{"artifactReviewPolicy":"always-proceed"}"#,
        ],
    );
    let manual_block = start_agy_worker_block(&daemon, &coord_env, "manualagy", work_str, &[]);

    let rule = "─".repeat(40);
    let idle_screen =
        format!("Done\n1 artifact · /artifact to review\n{rule}\n>\n{rule}\nauto · Gemini 4 Neon");
    let overlay_screen =
        format!("Artifact Review\n> Proceed\nReject\n1 artifact · /artifact to review\n{rule}");
    let approve_plan_status = blocked_agy_status("Approve plan");

    // 1. Open /artifact overlay must still hold even with always-proceed.
    rex.set_reply(
        &auto_block,
        "program_status",
        Some(approve_plan_status.clone()),
    );
    rex.set_reply(
        &auto_block,
        "format",
        Some(json!({ "content": overlay_screen })),
    );
    assert_tell_held_blocked(
        &rex,
        &daemon,
        &coord_env,
        "autoagy",
        &auto_block,
        "deliver once idle composer",
        0,
    );

    // 2. Once screen shows passive footer + empty `>` composer, queued tell drains automatically.
    rex.set_reply(
        &auto_block,
        "format",
        Some(json!({ "content": idle_screen })),
    );
    wait_paste_contains(
        &rex,
        &auto_block,
        "deliver once idle composer",
        "passive Approve plan banner should unblock once idle composer is verified",
    );
    assert_eq!(rex.pastes(&auto_block).len(), 1);

    // 3. A real permission modal with a different msg still holds on autoagy.
    rex.set_reply(
        &auto_block,
        "program_status",
        Some(blocked_agy_status("Allow shell command")),
    );
    assert_tell_held_blocked(
        &rex,
        &daemon,
        &coord_env,
        "autoagy",
        &auto_block,
        "must stay held on real modal",
        1,
    );

    // 4. Without always-proceed or --dangerously-skip-permissions, Approve plan stays blocked.
    rex.set_reply(&manual_block, "program_status", Some(approve_plan_status));
    rex.set_reply(
        &manual_block,
        "format",
        Some(json!({ "content": idle_screen })),
    );
    assert_tell_held_blocked(
        &rex,
        &daemon,
        &coord_env,
        "manualagy",
        &manual_block,
        "interactive worker stays held",
        0,
    );
}

fn spawn_replies_in_bg(
    daemon: &DaemonProcess,
    sender_id: &str,
    ask_id: &str,
    lease_id: &str,
) -> thread::JoinHandle<std::process::Output> {
    let sock = daemon.socket_path.clone();
    let rec = daemon.receipt_path.clone();
    let sid = sender_id.to_string();
    let aid = ask_id.to_string();
    let lid = lease_id.to_string();
    thread::spawn(move || {
        Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock)
            .env("CREST_RECEIPT_PATH", &rec)
            .args([
                "--sender-id",
                &sid,
                "replies",
                &aid,
                "--after",
                "0",
                "--lease",
                &lid,
                "--timeout",
                "5s",
            ])
            .output()
            .expect("spawn crest replies")
    })
}

fn claim_inbox_stream(sock: &Path, agent_id: i64) -> (UnixStream, BufReader<UnixStream>, Value) {
    let mut writer = UnixStream::connect(sock).expect("connect daemon");
    writer
        .set_read_timeout(Some(Duration::from_secs(3)))
        .expect("read timeout");
    let reader_sock = writer.try_clone().expect("clone sock");
    let mut reader = BufReader::new(reader_sock);
    let line = format!("{{\"method\":\"inbox.claim\",\"params\":{{\"agent_id\":{agent_id}}}}}\n");
    writer.write_all(line.as_bytes()).expect("write claim");
    writer.flush().expect("flush claim");
    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).expect("read claim resp");
    let resp: Value = serde_json::from_str(&resp_line).expect("claim resp json");
    (writer, reader, resp)
}

fn read_ndjson_event(reader: &mut BufReader<UnixStream>) -> Value {
    let mut line = String::new();
    reader.read_line(&mut line).expect("read stream event");
    serde_json::from_str(&line).expect("stream event json")
}

fn ack_stream_delivery(
    writer: &mut UnixStream,
    reader: &mut BufReader<UnixStream>,
    delivery_id: i64,
) -> Value {
    let payload =
        format!("{{\"method\":\"inbox.ack\",\"params\":{{\"delivery_id\":{delivery_id}}}}}\n");
    writer.write_all(payload.as_bytes()).expect("write ack");
    writer.flush().expect("flush ack");
    read_ndjson_event(reader)
}

fn run_id_field(
    daemon: &DaemonProcess,
    envs: &[(&str, &str)],
    args: &[&str],
    field: &str,
) -> String {
    run_json(daemon, envs, args)[field]
        .as_i64()
        .expect("id field")
        .to_string()
}

#[test]
fn ask_pull_leases_and_long_poll() {
    let dir = tempdir().expect("tempdir");
    let (_rex, daemon, _worker) = setup_renew_coord_worker(&dir);
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let coord_id = run_id_field(&daemon, &coord_env, &["whoami"], "agent_id");
    let bot_id = run_id_field(
        &daemon,
        &[],
        &["waiter-register", "--name", "sockbot", "--parentless"],
        "agent_id",
    );
    let (ok, _, err) = run_crest(
        &daemon,
        &[],
        &[
            "--sender-id",
            &bot_id,
            "ask",
            "worker",
            "--reply-delivery",
            "pull",
            "--body",
            "nope",
        ],
    );
    assert!(!ok && err.contains("invalid_reply_delivery"), "{err}");

    let ask_id = run_id_field(
        &daemon,
        &coord_env,
        &[
            "ask",
            "worker",
            "--reply-delivery",
            "pull",
            "--body",
            "compute",
        ],
        "message_id",
    );
    let l1 = run_id_field(&daemon, &coord_env, &["replies-claim", &ask_id], "lease_id");
    let l2 = run_id_field(&daemon, &coord_env, &["replies-claim", &ask_id], "lease_id");
    assert_ne!(l1, l2);
    let (ok, _, err) = run_crest(
        &daemon,
        &coord_env,
        &["replies", &ask_id, "--after", "0", "--lease", &l1],
    );
    assert!(!ok && err.contains("stale_lease"), "{err}");

    let empty = run_json(
        &daemon,
        &coord_env,
        &[
            "replies",
            &ask_id,
            "--after",
            "0",
            "--lease",
            &l2,
            "--timeout",
            "60ms",
        ],
    );
    assert_eq!(empty["status"], "pending");
    assert_eq!(empty["next_cursor"], 0);

    let bg_poll = spawn_replies_in_bg(&daemon, &coord_id, &ask_id, &l2);
    thread::sleep(Duration::from_millis(40));
    let _ = run_json(
        &daemon,
        &worker_env,
        &["reply", &ask_id, "--progress", "--body", "step1"],
    );
    let poll_out = bg_poll.join().expect("join poll");
    assert!(poll_out.status.success());
    let poll_json: Value = serde_json::from_slice(&poll_out.stdout).expect("poll json");
    assert_eq!(poll_json["events"][0]["event_kind"], "reply_progress");
    assert_eq!(
        run_json(&daemon, &coord_env, &["replies", &ask_id, "--after", "0"])["events"]
            .as_array()
            .expect("evs")
            .len(),
        1
    );
}

#[test]
fn ask_pull_progress_final_ack_and_cancel() {
    let dir = tempdir().expect("tempdir");
    let (rex, daemon, _worker) = setup_renew_coord_worker(&dir);
    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let ask_id = run_json(
        &daemon,
        &coord_env,
        &[
            "ask",
            "worker",
            "--reply-delivery",
            "pull",
            "--body",
            "compute",
        ],
    )["message_id"]
        .as_i64()
        .expect("ask_id")
        .to_string();
    let l1 = run_json(&daemon, &coord_env, &["replies-claim", &ask_id])["lease_id"]
        .as_i64()
        .expect("l1")
        .to_string();
    let l2 = run_json(&daemon, &coord_env, &["replies-claim", &ask_id])["lease_id"]
        .as_i64()
        .expect("l2")
        .to_string();

    let prog_msg = run_json(
        &daemon,
        &worker_env,
        &["reply", &ask_id, "--progress", "--body", "step1"],
    )["receipt"]["message_id"]
        .as_i64()
        .expect("pmsg")
        .to_string();
    let (ok, _, err) = run_crest(
        &daemon,
        &coord_env,
        &["replies-ack", &ask_id, &prog_msg, "--lease", &l1],
    );
    assert!(!ok && err.contains("stale_lease"), "{err}");
    let ack_prog = run_json(
        &daemon,
        &coord_env,
        &["replies-ack", &ask_id, &prog_msg, "--lease", &l2],
    );
    assert_eq!(ack_prog["obligation_state"], "in_progress");

    let fin = run_json(
        &daemon,
        &worker_env,
        &["reply", &ask_id, "--final", "--body", "answer"],
    );
    assert_eq!(fin["obligation_state"], "in_progress");
    let fin_msg = fin["receipt"]["message_id"]
        .as_i64()
        .expect("fmsg")
        .to_string();
    let ack_fin = run_json(
        &daemon,
        &coord_env,
        &["replies-ack", &ask_id, &fin_msg, "--lease", &l2],
    );
    assert_eq!(ack_fin["obligation_state"], "resolved");
    let (ok, _, err) = run_crest(
        &daemon,
        &coord_env,
        &["replies-ack", &ask_id, &fin_msg, "--lease", &l2],
    );
    assert!(!ok && err.contains("already_acked"), "{err}");

    let ask2 = run_json(
        &daemon,
        &coord_env,
        &[
            "ask",
            "worker",
            "--reply-delivery",
            "pull",
            "--body",
            "abortme",
        ],
    )["message_id"]
        .as_i64()
        .expect("ask2")
        .to_string();
    let pastes_before = rex.pastes("block:coord").len();
    let _ = run_json(&daemon, &worker_env, &["cancel", &ask2, "--reason", "cant"]);
    assert_eq!(rex.pastes("block:coord").len(), pastes_before);
    assert_eq!(
        run_json(&daemon, &coord_env, &["replies", &ask2, "--after", "0"])["events"][0]["event_kind"],
        "cancelled"
    );
}

#[test]
fn socket_waiter_inbox_stream_and_reconnect() {
    let dir = tempdir().expect("tempdir");
    let (_rex, daemon, _worker) = setup_renew_coord_worker(&dir);
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];

    let bot = run_json(
        &daemon,
        &[],
        &["waiter-register", "--name", "bot", "--parentless"],
    );
    let bot_id = bot["agent_id"].as_i64().expect("bid");
    let bot_id_str = bot_id.to_string();
    assert_eq!(bot["delivery_transport"], "socket_inbox");
    assert!(
        run_json(&daemon, &[], &["report", "--active"])["agents"]
            .as_array()
            .expect("agents")
            .iter()
            .any(|a| a["public_name"] == "bot")
    );

    let _ = run_json(
        &daemon,
        &[],
        &["tell", "bot", "--from-operator", "--body", "hi op"],
    );
    let _ = run_json(
        &daemon,
        &[],
        &[
            "tell",
            "bot",
            "--from-operator",
            "--due-in",
            "70ms",
            "--body",
            "later",
        ],
    );
    let ask_id = run_json(
        &daemon,
        &[],
        &[
            "--sender-id",
            &bot_id_str,
            "ask",
            "worker",
            "--body",
            "do job",
        ],
    )["message_id"]
        .as_i64()
        .expect("ask")
        .to_string();
    let _ = run_json(
        &daemon,
        &worker_env,
        &["reply", &ask_id, "--final", "--body", "all done"],
    );

    {
        let (writer, mut reader, claim) = claim_inbox_stream(&daemon.socket_path, bot_id);
        assert_eq!(claim["ok"], true);
        let events = [
            read_ndjson_event(&mut reader),
            read_ndjson_event(&mut reader),
            read_ndjson_event(&mut reader),
        ];
        let bodies: Vec<&str> = events
            .iter()
            .filter_map(|e| e["delivery"]["body"].as_str())
            .collect();
        assert!(
            bodies.contains(&"hi op") && bodies.contains(&"all done") && bodies.contains(&"later")
        );
        drop(writer);
    }
    assert_eq!(
        run_json(&daemon, &[], &["ask-info", &ask_id])["state"],
        "open"
    );

    let (mut writer, mut reader, _) = claim_inbox_stream(&daemon.socket_path, bot_id);
    let mut delivery_ids = Vec::new();
    for _ in 0..3 {
        let ev = read_ndjson_event(&mut reader);
        delivery_ids.push(ev["delivery"]["delivery_id"].as_i64().expect("did"));
    }
    for did in delivery_ids {
        assert_eq!(
            ack_stream_delivery(&mut writer, &mut reader, did)["ok"],
            true
        );
    }
    assert_eq!(
        run_json(&daemon, &[], &["ask-info", &ask_id])["state"],
        "resolved"
    );
}

#[test]
fn socket_waiter_retire_cancels_asks_and_rejects_operator_ask() {
    let dir = tempdir().expect("tempdir");
    let (rex, daemon, _worker) = setup_renew_coord_worker(&dir);
    let bot_id = run_json(
        &daemon,
        &[],
        &["waiter-register", "--name", "bot", "--parentless"],
    )["agent_id"]
        .as_i64()
        .expect("bid");
    let bot_id_str = bot_id.to_string();

    let (ok, _, err) = run_crest(
        &daemon,
        &[],
        &["ask", "worker", "--from-operator", "--body", "bad"],
    );
    assert!(
        !ok && err.contains("ask cannot use --from-operator"),
        "{err}"
    );

    let ask2 = run_json(
        &daemon,
        &[],
        &[
            "--sender-id",
            &bot_id_str,
            "ask",
            "worker",
            "--body",
            "open2",
        ],
    )["message_id"]
        .as_i64()
        .expect("ask2")
        .to_string();
    let ret = run_json(&daemon, &[], &["waiter-retire", "bot"]);
    assert_eq!(ret["targeting_ended"], true);
    assert_eq!(ret["cancelled_asks"], 1);
    wait_until(
        || {
            rex.pastes("block:worker")
                .iter()
                .any(|p| p.contains(&format!("cancelled-ask={ask2}")))
        },
        "worker notified of waiter retire cancellation",
    );
    let (_, _, claim_err) = claim_inbox_stream(&daemon.socket_path, bot_id);
    assert_eq!(claim_err["ok"], false);
}

#[test]
fn socket_waiter_grace_expiry_retires_disconnected_waiter() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--waiter-grace-ms", "150"],
    );
    daemon.wait_socket_ready();

    let durable = run_json(
        &daemon,
        &[],
        &[
            "waiter-register",
            "--name",
            "service",
            "--parentless",
            "--persistent",
        ],
    );
    let bot = run_json(
        &daemon,
        &[],
        &["waiter-register", "--name", "ephemeral", "--parentless"],
    );
    let bot_id = bot["agent_id"].as_i64().expect("bid");
    assert!(
        run_json(&daemon, &[], &["who"])["agents"]
            .as_array()
            .expect("agents")
            .iter()
            .any(|a| a["public_name"] == "ephemeral")
    );

    wait_until(
        || {
            !run_json(&daemon, &[], &["who"])["agents"]
                .as_array()
                .expect("agents")
                .iter()
                .any(|a| a["public_name"] == "ephemeral")
        },
        "disconnected waiter auto-retired after grace",
    );
    let resolved = run_json(&daemon, &[], &["who", "service", "--resolve"]);
    assert_eq!(resolved["agent_id"], durable["agent_id"]);
    assert_eq!(resolved["addressable"], true);
    assert_eq!(resolved["persistent"], true);
    run_json(&daemon, &[], &["waiter-retire", "service"]);
    let retired = run_json(&daemon, &[], &["who", "service", "--resolve"]);
    assert_eq!(retired["addressable"], false);
    let (_, _, claim_err) = claim_inbox_stream(&daemon.socket_path, bot_id);
    assert_eq!(claim_err["ok"], false);
}

/// Rex exports only `$REX_BLOCK` into blocks; every caller path must resolve the session from it.
#[test]
fn block_only_rex_env_resolves_caller_session() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:other", "other");
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:rev", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 400, None, None);
    daemon.wait_socket_ready();

    let coord = [("REX_BLOCK", "block:coord")];
    let rev = [("REX_BLOCK", "block:rev")];
    let adopted = run_json(&daemon, &rev, &["adopt", "--name", "reviewer"]);
    assert_eq!(adopted["rex_session_id"], "session:main");
    run_json(&daemon, &coord, &["adopt", "--name", "coord"]);

    assert_eq!(
        run_json(&daemon, &rev, &["whoami"])["public_name"],
        "reviewer"
    );
    let reported = run_json(
        &daemon,
        &rev,
        &[
            "session-report",
            "--session-id",
            "native-1",
            "--backend",
            "claude",
        ],
    );
    assert_eq!(reported["native_session_id"], "native-1");

    run_json(
        &daemon,
        &coord,
        &["tell", "reviewer", "--body", "block-only hello"],
    );
    for _ in 0..40 {
        if !rex.pastes("block:rev").is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let pastes = rex.pastes("block:rev");
    assert!(pastes[0].contains("<crest from=coord"), "{pastes:?}");

    // The session-start hook needs only `$REX_BLOCK`.
    let hook_path = concat!(env!("CARGO_MANIFEST_DIR"), "/hooks/crest-session-start.sh");
    let mut child = Command::new(hook_path)
        .arg("claude")
        .env_remove("REX_SESSION")
        .env("REX_BLOCK", "block:rev")
        .env("CREST_BIN", env!("CARGO_BIN_EXE_crest"))
        .env("CREST_SOCKET_PATH", &daemon.socket_path)
        .env("CREST_RECEIPT_PATH", &daemon.receipt_path)
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn session-start hook");
    child
        .stdin
        .take()
        .expect("hook stdin")
        .write_all(br#"{"session_id":"native-2","hook_event_name":"SessionStart"}"#)
        .expect("write hook stdin");
    assert!(child.wait().expect("wait hook").success());
    assert_eq!(
        run_json(&daemon, &[], &["--session", "native-2", "whoami"])["public_name"],
        "reviewer"
    );
}

/// A harness reports its session at launch, while `start --wait-ready` is still `starting`.
#[test]
fn session_report_binds_during_start_readiness_wait() {
    start_waiting_for("unknown");
}

#[test]
fn initial_blocked_does_not_abandon_an_agent_or_paste_before_ready() {
    start_waiting_for("blocked");
}

fn start_waiting_for(initial: &str) {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.set_spawn_osc_state(initial);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 400, None, None);
    daemon.wait_socket_ready();

    let sock = daemon.socket_path.clone();
    let receipt = daemon.receipt_path.clone();
    let start = thread::spawn(move || {
        Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock)
            .env("CREST_RECEIPT_PATH", &receipt)
            .env_remove("REX_SESSION")
            .env("REX_BLOCK", "block:coord")
            .args([
                "start",
                "--name",
                "worker",
                "--cwd",
                "/tmp",
                "--backend",
                "claude",
                "--wait-ready",
                "--readiness-timeout-ms",
                "3000",
                "--tell",
                "--body",
                "one initial task",
            ])
            .output()
            .expect("crest start")
    });
    for _ in 0..80 {
        if rex.spawn_count() == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(rex.spawn_count(), 1);
    thread::sleep(Duration::from_millis(60));

    assert!(!start.is_finished());
    assert_eq!(rex.pastes("block:spawned-1"), Vec::<String>::new());
    let live = run_json(&daemon, &[], &["report", "--live", "--active"]);
    let inc = &live["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["public_name"] == "worker")
        .unwrap()["incarnations"][0];
    assert_eq!(inc["state"], "starting");
    assert_eq!(inc["live_block"]["block_id"], "block:spawned-1");
    if initial == "blocked" {
        assert_eq!(inc["live_osc_state"], "blocked");
    }
    let early = [("REX_BLOCK", "block:spawned-1")];
    let reported = run_json(
        &daemon,
        &early,
        &[
            "session-report",
            "--session-id",
            "early-1",
            "--backend",
            "claude",
        ],
    );
    assert_eq!(reported["native_session_id"], "early-1");

    rex.set_osc_status("block:spawned-1", "idle", None, true);
    let out = start.join().expect("join start");
    assert!(
        out.status.success(),
        "start failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(rex.pastes("block:spawned-1").len(), 1);
    let whoami = run_json(&daemon, &[], &["--session", "early-1", "whoami"]);
    assert_eq!(whoami["public_name"], "worker");
    assert_eq!(whoami["incarnation_state"], "ready");
}

/// Explicit cleanup: `retire --incarnation <superseded> --close-block` closes only the leftover block.
#[test]
fn retire_close_block_cleans_up_superseded_handoff_block() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:old", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 400, None, None);
    daemon.wait_socket_ready();
    let coord = [("REX_BLOCK", "block:coord")];
    run_json(&daemon, &coord, &["adopt", "--name", "coord"]);
    let old = run_json(
        &daemon,
        &[("REX_BLOCK", "block:old")],
        &["adopt", "--name", "worker", "--backend", "claude"],
    );
    let old_inc = old["incarnation_id"].as_i64().expect("inc").to_string();

    let handed = run_json(
        &daemon,
        &coord,
        &[
            "handoff",
            "--replace",
            "worker",
            "--cwd",
            "/tmp",
            "--backend",
            "claude",
        ],
    );
    let new_blk = handed["rex_block_id"].as_str().expect("block").to_string();
    assert!(
        rex.block_exists("block:old"),
        "handoff leaves the predecessor block"
    );

    let (ok, _, err) = run_crest(&daemon, &[], &["retire", "--incarnation", &old_inc]);
    assert!(
        !ok && err.contains("not ready"),
        "soft retire of superseded: {err}"
    );

    let closed = run_json(
        &daemon,
        &[],
        &["retire", "--incarnation", &old_inc, "--close-block"],
    );
    assert_eq!(closed["closed_block"], true);
    assert_eq!(closed["state"], "superseded");
    assert!(!rex.block_exists("block:old"));
    assert!(rex.block_exists(&new_blk));

    let who = run_json(&daemon, &[], &["who", "worker"]);
    let worker = &who["agents"][0];
    assert_eq!(worker["incarnation_id"], handed["incarnation_id"]);
    assert_eq!(worker["incarnation_state"], "ready");
}

#[test]
fn guarded_close_keeps_an_unverified_or_busy_incarnation_ready() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session("s", "main");
    rex.add_block("s", "b", "worker", "/tmp/work");
    let daemon = DaemonProcess::spawn(dir.path(), &socket, 40, 100, None, None);
    daemon.wait_socket_ready();
    let worker = run_json(
        &daemon,
        &[("REX_BLOCK", "b")],
        &["adopt", "--name", "worker"],
    );
    let id = worker["incarnation_id"].to_string();
    let close = [
        "--rpc-json",
        "retire",
        "--incarnation",
        &id,
        "--close-block",
        "--if-idle",
    ];
    let refuse = || {
        let (ok, out, _) = run_crest(&daemon, &[], &close);
        assert!(!ok, "{out}");
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap()["error"]["code"],
            "retire_guard_failed"
        );
        assert!(rex.block_exists("b"));
        assert_eq!(
            run_json(&daemon, &[], &["who", "--incarnation-id", &id])["incarnation_state"],
            "ready"
        );
    };
    for state in ["working", "blocked", "error", "unknown"] {
        rex.set_osc_status("b", state, None, false);
        refuse();
    }
    for records in [
        json!([{"id":7,"state":"idle"},{"state":"working"}]),
        json!([{"id":null,"state":"done"}]),
        json!([{"state":"done"},{"id":"","state":"blocked"}]),
    ] {
        rex.set_reply("b", "program_status", Some(json!({"records":records})));
        refuse();
    }
    rex.set_reply(
        "b",
        "program_status",
        Some(json!({"records":[{"id":"","state":"idle"}]})),
    );
    rex.set_seat("b", "other", "/tmp/work");
    refuse();
    rex.set_seat("b", "worker", "/tmp/elsewhere");
    refuse();
    rex.set_seat("b", "worker", "/tmp/work");
    let foreground = json!({"cwd":"/tmp/work"});
    rex.set_reply("b", "process", Some(json!({"foreground":foreground})));
    refuse();
    rex.set_reply(
        "b",
        "process",
        Some(json!({"last_exit":null,"foreground":foreground})),
    );
    assert_eq!(
        run_json(&daemon, &[], &close)["result"]["closed_block"],
        true
    );
    assert!(!rex.block_exists("b"));
}

#[test]
fn conflicting_roots_cannot_clear_a_modal_hold() {
    let dir = tempdir().unwrap();
    let (rex, daemon, _) = setup_renew_coord_worker(&dir);
    rex.set_reply(
        "block:worker",
        "program_status",
        Some(json!({"records":[
            {"state":"idle"}, {"id":"","state":"blocked","kind":"permission"}
        ]})),
    );
    let tell = run_json(
        &daemon,
        &[("REX_BLOCK", "block:coord")],
        &["tell", "worker", "--body", "wait"],
    );
    assert_eq!(tell["outcome"], "queued");
    assert_eq!(tell["hold_reason"], "interactive_blocked");
    assert_eq!(rex.pastes("block:worker"), Vec::<String>::new());
}

#[test]
fn unreadable_process_neither_proves_liveness_nor_loses_the_owner() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session("s", "main");
    rex.add_block("s", "b", "worker", "/tmp/work");
    let daemon = DaemonProcess::spawn(dir.path(), &socket, 40, 100, None, None);
    daemon.wait_socket_ready();
    let worker = run_json(
        &daemon,
        &[("REX_BLOCK", "b")],
        &["adopt", "--name", "worker"],
    );
    let report = || run_json(&daemon, &[], &["report", "--live"]);
    let live = json!({"cwd":"/tmp/work","pid":123});
    for reply in [
        None,
        Some(json!({"foreground":live})),
        Some(json!({"last_exit":false,"foreground":live})),
    ] {
        rex.set_reply("b", "process", reply);
        let unknown = report();
        assert_eq!(unknown["rex_observed"], false);
        assert!(unknown["rex_error"].is_string());
        assert!(unknown.get("rex_instance_id").is_none());
        let inc = &unknown["agents"][0]["incarnations"][0];
        assert_eq!(inc["state"], "ready");
        assert!(inc["live_block"].is_null());
    }
    rex.set_reply(
        "b",
        "process",
        Some(json!({"last_exit":null,"foreground":live})),
    );
    let restored = report();
    assert_eq!(restored["rex_observed"], true);
    let inc = &restored["agents"][0]["incarnations"][0];
    assert_eq!(inc["incarnation_id"], worker["incarnation_id"]);
    assert_eq!(inc["live_block"]["block_id"], "b");
}

#[test]
fn queued_final_keeps_its_original_author_across_rename_and_retry() {
    let dir = tempdir().unwrap();
    let (_rex, daemon, _) = setup_renew_coord_worker(&dir);
    let coord = [("REX_BLOCK", "block:coord")];
    let child = [("REX_BLOCK", "block:worker")];
    let worker = run_json(&daemon, &child, &["whoami"]);
    let ask = run_id_field(
        &daemon,
        &coord,
        &[
            "ask",
            "worker",
            "--reply-delivery",
            "pull",
            "--body",
            "review",
        ],
        "message_id",
    );
    let send = ["reply", &ask, "--final", "--body", "answer"];
    let id = worker["incarnation_id"].to_string();
    let (ok, _, err) = run_crest(
        &daemon,
        &[],
        &["retire", "--incarnation", &id, "--close-block", "--if-idle"],
    );
    assert!(!ok && err.contains("retire_guard_failed"), "{err}");
    let receipt = run_json(&daemon, &child, &send);
    let (ok, _, err) = run_crest(&daemon, &child, &send);
    assert!(!ok && err.contains("final_pending"), "{err}");
    run_json(&daemon, &child, &["rename", "--name", "renamed"]);
    let poll = run_json(&daemon, &coord, &["replies", &ask, "--after", "0"]);
    let events = poll["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["sender_agent_id"], worker["agent_id"]);
    assert_eq!(event["sender_incarnation_id"], worker["incarnation_id"]);
    assert_eq!(event["sender_public_name"], "worker");
    assert_eq!(event["sender_source"], "rex_block");
    assert_eq!(event["message_id"], receipt["receipt"]["message_id"]);
    let info = run_json(&daemon, &[], &["ask-info", &ask]);
    assert_eq!(
        info["delivery"]["target_incarnation_id"],
        worker["incarnation_id"]
    );
    assert_eq!(info["delivery"]["outcome"], "accepted");
    assert_eq!(info["replies"][0]["sender_public_name"], "worker");
    assert_eq!(
        info["waiting_agent_id"],
        receipt["receipt"]["recipient_agent_id"]
    );
    assert_eq!(info["replies"][0]["delivery"]["transport"], "ask_pull");
    assert_eq!(info["replies"][0]["delivery"]["outcome"], "queued");
}

#[test]
fn old_snapshot_cannot_lose_new_incarnation() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session("s", "main");
    let daemon = DaemonProcess::spawn(dir.path(), &socket, 50, 100, None, None);
    daemon.wait_socket_ready();
    let timeout = Duration::from_secs(3);
    thread::scope(|scope| {
        let (spawning, create) = rex.pause_once("spawn");
        let start = scope.spawn(|| {
            run_json(
                &daemon,
                &[],
                &[
                    "start",
                    "--name",
                    "worker",
                    "--parentless",
                    "--backend",
                    "claude",
                    "--cwd",
                    "/tmp",
                ],
            )
        });
        spawning.recv_timeout(timeout).expect("spawn requested");
        let (listing, publish) = rex.pause_once("list");
        let report = scope.spawn(|| run_json(&daemon, &[], &["report", "--live", "--active"]));
        listing
            .recv_timeout(timeout)
            .expect("empty snapshot collected");
        create.send(()).unwrap();
        let ready = start.join().unwrap();
        assert_eq!(ready["state"], "ready");
        publish.send(()).unwrap();
        let result = report.join().unwrap();
        assert_eq!(
            result["agents"][0]["incarnations"][0]["incarnation_id"],
            ready["incarnation_id"]
        );
        assert_eq!(
            run_json(&daemon, &[], &["who", "worker", "--resolve"])["addressable"],
            true
        );
    });
}

#[test]
fn wrong_database_refuses_before_mutation_or_claiming_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let _rex = FakeRexServer::start(&socket);
    let daemon = DaemonProcess::spawn(dir.path(), &socket, 40, 400, None, None);
    daemon.wait_socket_ready();
    let args = [
        "--rpc-json",
        "--idempotency-key",
        "per-profile",
        "waiter-register",
        "--name",
        "test-runner",
        "--parentless",
        "--persistent",
    ];
    let (ok, line, _) = run_crest(
        &daemon,
        &[("CREST_EXPECT_DATABASE", "/wrong/crest.sqlite3")],
        &args,
    );
    assert!(!ok, "misdirected request reached the wrong database");
    let error = serde_json::from_str::<Value>(&line).unwrap();
    assert_eq!(error["error"]["code"], "database_mismatch");
    let info = run_json(&daemon, &[], &["who", "test-runner", "--history"]);
    assert_eq!(info["claimants"], serde_json::json!([]));
    let good = run_json(
        &daemon,
        &[("CREST_EXPECT_DATABASE", daemon.db_path.to_str().unwrap())],
        &args,
    );
    assert_eq!(good["ok"], true);
}

#[test]
fn operator_can_adopt_a_named_peer_by_block_from_another_session() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    for id in ["session:a", "session:b"] {
        rex.add_session(id, id);
    }
    rex.add_block("session:a", "block:a", "lead", "/work");
    rex.add_block("session:b", "block:b", "qa-2", "/work");
    rex.add_block("session:b", "block:c", "shell", "/work/project");
    let daemon = DaemonProcess::spawn(dir.path(), &socket, 40, 100, None, None);
    daemon.wait_socket_ready();
    let lead = &[("REX_BLOCK", "block:a"), ("REX_SESSION", "session:a")];
    let actor = run_json(&daemon, lead, &["adopt", "--name", "lead"]);
    let (ok, _, err) = run_crest(&daemon, lead, &["tell", "qa-2", "--body", "test"]);
    assert!(!ok && err.contains("crest adopt --help"), "{err}");
    for args in [
        &[
            "adopt",
            "--rex-session",
            "session:a",
            "--rex-block",
            "block:b",
        ][..],
        &[
            "adopt",
            "--name",
            "other",
            "--rex-session",
            "session:b",
            "--rex-block",
            "block:b",
        ],
    ] {
        assert!(!run_crest(&daemon, lead, args).0);
    }
    let peer = run_json(&daemon, lead, &["adopt", "--rex-block", "block:b"]);
    assert_eq!(peer["public_name"], "qa-2");
    assert_eq!(
        run_json(&daemon, lead, &["whoami"])["agent_id"],
        actor["agent_id"]
    );
    assert_eq!(
        run_json(&daemon, &[("REX_BLOCK", "block:b")], &["whoami"])["agent_id"],
        peer["agent_id"]
    );
    run_json(
        &daemon,
        lead,
        &[
            "session-report",
            "--rex-block",
            "block:b",
            "--backend",
            "my-client",
            "--session-id",
            "peer-thread",
        ],
    );
    let native = run_json(&daemon, &[], &["whoami", "--session", "peer-thread"]);
    assert_eq!(native["agent_id"], peer["agent_id"]);
    assert_eq!(native["backend_kind"], "my-client");
    let sent = run_json(
        &daemon,
        lead,
        &[
            "tell",
            "--recipient-id",
            &peer["agent_id"].to_string(),
            "--body",
            "test",
        ],
    );
    assert_eq!(sent["outcome"], "accepted");
    assert!(rex.pastes("block:b")[0].contains("<crest from=lead "));
    let outside = run_json(&daemon, &[], &["adopt", "--rex-block", "block:c"]);
    assert_eq!(outside["public_name"], "project");
    assert_eq!(rex.spawn_count(), 0);
}

fn assert_generic_reply_not_found(
    daemon: &DaemonProcess,
    env: &[(&str, &str)],
    reply_target: &str,
    original_ask_id: &str,
    body: &str,
) {
    let (ok, _, err) = run_crest(
        daemon,
        env,
        &["reply", reply_target, "--final", "--body", body],
    );
    assert!(!ok);
    assert!(
        err.contains(&format!("ask {reply_target} not found")),
        "{err}"
    );
    assert!(!err.contains("progress reply"), "{err}");
    assert!(!err.contains(&format!("reply {original_ask_id}")), "{err}");
}

#[test]
fn reply_to_progress_id_hints_only_for_own_active_owed_ask() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");
    rex.add_block("session:main", "block:bystander", "", "/tmp/repo");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 100, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let bystander_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:bystander"),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coord"]);
    let _ = run_json(&daemon, &worker_env, &["adopt", "--name", "worker"]);
    let _ = run_json(&daemon, &bystander_env, &["adopt", "--name", "bystander"]);

    let ask = run_json(
        &daemon,
        &coord_env,
        &["ask", "worker", "--body", "investigate"],
    );
    let ask_id = ask["message_id"]
        .as_i64()
        .expect("ask message_id")
        .to_string();

    let prog = run_json(
        &daemon,
        &worker_env,
        &["reply", &ask_id, "--progress", "--body", "still checking"],
    );
    let prog_id = prog["receipt"]["message_id"]
        .as_i64()
        .expect("progress message_id")
        .to_string();
    assert_ne!(prog_id, ask_id);
    assert_eq!(prog["obligation_state"], "in_progress");

    // 1. Own progress reply while original ask is still owed: precise hint, no redirect.
    let (ok, _, err) = run_crest(
        &daemon,
        &worker_env,
        &["reply", &prog_id, "--final", "--body", "done"],
    );
    assert!(!ok, "replying to progress id must fail");
    assert!(
        err.contains(&format!("{prog_id} is a progress reply")),
        "missing progress reply hint: {err}"
    );
    assert!(
        err.contains(&format!("crest ask-info {ask_id}")),
        "missing ask-info hint: {err}"
    );
    assert!(
        err.contains(&format!("crest reply {ask_id}")),
        "missing original reply hint: {err}"
    );
    let info_mid = run_json(&daemon, &worker_env, &["ask-info", &ask_id]);
    assert_eq!(info_mid["state"], "in_progress");
    assert!(
        !rex.pastes("block:coord").iter().any(|p| p.contains("done")),
        "failed reply must not inject into coord pane"
    );

    // 2. Unrelated sender (and waiting sender): generic not-found, no leak of original ask hint.
    for env in [&bystander_env[..], &coord_env[..]] {
        assert_generic_reply_not_found(&daemon, env, &prog_id, &ask_id, "hijack");
    }

    // 3. Closed/terminal ask: resolving original ask stops the hint for that progress ID.
    let fin = run_json(
        &daemon,
        &worker_env,
        &["reply", &ask_id, "--final", "--body", "actual answer"],
    );
    assert_eq!(fin["obligation_state"], "resolved");
    let fin_msg_id = fin["receipt"]["message_id"]
        .as_i64()
        .expect("final message_id");
    assert_generic_reply_not_found(&daemon, &worker_env, &prog_id, &ask_id, "late");
    let info_done = run_json(&daemon, &worker_env, &["ask-info", &ask_id]);
    assert_eq!(info_done["state"], "resolved");
    assert_eq!(info_done["resolving_message_id"], fin_msg_id);

    // 4. Unknown ID: generic not-found with no progress-reply hint.
    assert_generic_reply_not_found(&daemon, &worker_env, "999999", &ask_id, "missing");
}

#[test]
fn handoff_relabels_superseded_predecessor_twice_and_prevents_auto_adoption() {
    let dir = tempdir().expect("tempdir");
    let repo = dir.path().to_str().expect("utf8 cwd").to_string();
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:w1", "", &repo);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    let w1 = run_json(
        &daemon,
        &[("REX_BLOCK", "block:w1")],
        &["adopt", "--name", "worker", "--backend", "codex"],
    );
    let inc1 = w1["incarnation_id"].as_i64().expect("inc1");
    assert_eq!(rex.block_label("block:w1").as_deref(), Some("worker"));
    assert_eq!(
        rex.window_label("window:block:w1").as_deref(),
        Some("worker")
    );

    let h1 = run_json(
        &daemon,
        &[("REX_BLOCK", "block:w1")],
        &[
            "handoff",
            "--replace",
            "worker",
            "--cwd",
            &repo,
            "--backend",
            "agy",
            "--placement",
            "window",
        ],
    );
    let inc2 = h1["incarnation_id"].as_i64().expect("inc2");
    let blk2 = h1["rex_block_id"].as_str().expect("blk2").to_string();
    assert_eq!(h1["superseded_incarnation_id"], inc1);
    assert_eq!(h1["superseded_rex_block_id"], "block:w1");

    let expected_old1 = format!("worker (old #{inc1})");
    wait_until(
        || {
            rex.block_label("block:w1").as_deref() == Some(expected_old1.as_str())
                && rex.window_label("window:block:w1").as_deref() == Some(expected_old1.as_str())
        },
        "first handoff relabels block:w1 and its single-pane window",
    );
    assert_eq!(rex.block_label(&blk2).as_deref(), Some("worker"));
    assert_eq!(
        rex.window_label(&format!("window:{blk2}")).as_deref(),
        Some("worker")
    );

    let h2 = run_json(
        &daemon,
        &[("REX_BLOCK", blk2.as_str())],
        &[
            "handoff",
            "--replace",
            "worker",
            "--cwd",
            &repo,
            "--backend",
            "claude",
            "--placement",
            "window",
        ],
    );
    let inc3 = h2["incarnation_id"].as_i64().expect("inc3");
    let blk3 = h2["rex_block_id"].as_str().expect("blk3").to_string();
    assert_eq!(h2["superseded_incarnation_id"], inc2);
    assert_eq!(h2["superseded_rex_block_id"], blk2);

    let expected_old2 = format!("worker (old #{inc2})");
    wait_until(
        || {
            rex.block_label(&blk2).as_deref() == Some(expected_old2.as_str())
                && rex.window_label(&format!("window:{blk2}")).as_deref()
                    == Some(expected_old2.as_str())
        },
        "second handoff relabels blk2 uniquely",
    );
    assert_eq!(
        rex.block_label("block:w1").as_deref(),
        Some(expected_old1.as_str())
    );

    // Snapshot refresh must not auto-adopt either superseded block; `worker` stays uniquely inc3.
    let who = run_json(&daemon, &[], &["who", "worker", "--refresh"]);
    let agents = who["agents"].as_array().expect("agents");
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["incarnation_id"], inc3);
    assert_eq!(agents[0]["rex_block_id"], blk3);
    let (old_ok, _, old_err) = run_crest(&daemon, &[("REX_BLOCK", "block:w1")], &["whoami"]);
    assert!(!old_ok && old_err.contains("caller_unknown"), "{old_err}");
}

#[test]
fn handoff_preserves_predecessor_label_on_failure_and_custom_labels() {
    let dir = tempdir().expect("tempdir");
    let repo = dir.path().to_str().expect("utf8 cwd").to_string();
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    for blk in ["block:alpha", "block:beta", "block:delta"] {
        rex.add_block("session:main", blk, "", &repo);
    }

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    // 1. Failed handoff leaves Ready predecessor untouched.
    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:alpha")],
        &["adopt", "--name", "alpha", "--backend", "codex"],
    );
    rex.set_spawn_osc_state("blocked");
    let (ok, _, err) = run_crest(
        &daemon,
        &[],
        &[
            "handoff",
            "--replace",
            "alpha",
            "--cwd",
            &repo,
            "--backend",
            "codex",
            "--wait-ready",
            "--readiness-timeout-ms",
            "50",
        ],
    );
    assert!(!ok && err.contains("agent_not_ready"), "{err}");
    assert_eq!(rex.block_label("block:alpha").as_deref(), Some("alpha"));
    assert_eq!(
        rex.window_label("window:block:alpha").as_deref(),
        Some("alpha")
    );
    rex.set_spawn_osc_state("idle");

    // 2. Custom window label stays preserved when single-pane predecessor block is relabeled.
    let beta = run_json(
        &daemon,
        &[("REX_BLOCK", "block:beta")],
        &["adopt", "--name", "beta", "--backend", "codex"],
    );
    let beta_inc = beta["incarnation_id"].as_i64().expect("beta_inc");
    rex.set_window_label("window:block:beta", "Keep Window");
    let _ = run_json(
        &daemon,
        &[],
        &[
            "handoff",
            "--replace",
            "beta",
            "--cwd",
            &repo,
            "--backend",
            "agy",
            "--placement",
            "window",
        ],
    );
    let beta_old = format!("beta (old #{beta_inc})");
    wait_until(
        || rex.block_label("block:beta").as_deref() == Some(beta_old.as_str()),
        "beta block relabeled",
    );
    assert_eq!(
        rex.window_label("window:block:beta").as_deref(),
        Some("Keep Window")
    );

    // 3. Custom operator block label is never overwritten on handoff.
    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:delta")],
        &["adopt", "--name", "delta", "--backend", "codex"],
    );
    rex.set_seat("block:delta", "Custom User Tab", &repo);
    let _ = run_json(
        &daemon,
        &[],
        &[
            "handoff",
            "--replace",
            "delta",
            "--cwd",
            &repo,
            "--backend",
            "agy",
            "--placement",
            "window",
        ],
    );
    let _ = run_json(&daemon, &[], &["who", "delta", "--refresh"]);
    assert_eq!(
        rex.block_label("block:delta").as_deref(),
        Some("Custom User Tab")
    );
}

#[test]
fn handoff_preserves_multipane_window_label_when_relabeling_predecessor() {
    let dir = tempdir().expect("tempdir");
    let repo = dir.path().to_str().expect("utf8 cwd").to_string();
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:gamma", "", &repo);
    rex.add_block("session:main", "block:side", "", &repo);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    let gamma = run_json(
        &daemon,
        &[("REX_BLOCK", "block:gamma")],
        &["adopt", "--name", "gamma", "--backend", "codex"],
    );
    let gamma_inc = gamma["incarnation_id"].as_i64().expect("gamma_inc");
    rex.set_block_window("block:side", "window:block:gamma");
    rex.set_window_label("window:block:gamma", "gamma");
    let _ = run_json(
        &daemon,
        &[],
        &[
            "handoff",
            "--replace",
            "gamma",
            "--cwd",
            &repo,
            "--backend",
            "agy",
            "--placement",
            "window",
        ],
    );
    let gamma_old = format!("gamma (old #{gamma_inc})");
    wait_until(
        || rex.block_label("block:gamma").as_deref() == Some(gamma_old.as_str()),
        "gamma block relabeled",
    );
    assert_eq!(
        rex.window_label("window:block:gamma").as_deref(),
        Some("gamma")
    );
}

#[test]
fn retire_if_idle_closes_superseded_predecessor_without_blocking_on_successor_asks() {
    let dir = tempdir().expect("tempdir");
    let repo = dir.path().to_str().expect("utf8 cwd").to_string();
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", &repo);
    rex.add_block("session:main", "block:w1", "", &repo);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    let coord = [("REX_BLOCK", "block:coord")];
    run_json(&daemon, &coord, &["adopt", "--name", "coord"]);
    let old = run_json(
        &daemon,
        &[("REX_BLOCK", "block:w1")],
        &["adopt", "--name", "worker", "--backend", "codex"],
    );
    let old_inc = old["incarnation_id"].as_i64().expect("old_inc").to_string();

    let handed = run_json(
        &daemon,
        &[("REX_BLOCK", "block:w1")],
        &[
            "handoff",
            "--replace",
            "worker",
            "--cwd",
            &repo,
            "--backend",
            "agy",
            "--placement",
            "window",
        ],
    );
    let new_blk = handed["rex_block_id"]
        .as_str()
        .expect("new_blk")
        .to_string();
    let expected_old = format!("worker (old #{old_inc})");
    wait_until(
        || rex.block_label("block:w1").as_deref() == Some(expected_old.as_str()),
        "old block relabeled to superseded marker",
    );

    // Give the live replacement incarnation an open ask.
    let ask = run_json(
        &daemon,
        &coord,
        &["ask", "worker", "--body", "keep working"],
    );
    let ask_id = ask["message_id"].as_i64().expect("ask_id").to_string();

    // While the superseded block itself is working, --if-idle refuses.
    rex.set_osc_status("block:w1", "working", None, false);
    let (busy_ok, _, busy_err) = run_crest(
        &daemon,
        &[],
        &[
            "retire",
            "--incarnation",
            &old_inc,
            "--close-block",
            "--if-idle",
        ],
    );
    assert!(
        !busy_ok && busy_err.contains("retire_guard_failed"),
        "{busy_err}"
    );
    assert!(rex.block_exists("block:w1"));

    // Once the superseded block is idle, --if-idle succeeds despite the successor's open ask.
    rex.set_osc_status("block:w1", "idle", None, false);
    let closed = run_json(
        &daemon,
        &[],
        &[
            "retire",
            "--incarnation",
            &old_inc,
            "--close-block",
            "--if-idle",
        ],
    );
    assert_eq!(closed["closed_block"], true);
    assert_eq!(closed["state"], "superseded");
    assert!(!rex.block_exists("block:w1"));
    assert!(rex.block_exists(&new_blk));

    let ask_info = run_json(&daemon, &coord, &["ask-info", &ask_id]);
    assert_eq!(ask_info["state"], "open");
}

#[test]
fn reconcile_preserves_conflicting_custom_block_label_under_default_window() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let repo = dir.path().join("repo").to_string_lossy().into_owned();
    std::fs::create_dir_all(&repo).expect("repo dir");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:w1", "", &repo);
    rex.set_window_label("window:block:w1", "Window 1");

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:w1")],
        &["adopt", "--name", "worker", "--backend", "codex"],
    );
    rex.set_seat("block:w1", "my-custom-label", &repo);
    rex.set_window_label("window:block:w1", "Window 1");

    let _ = run_json(&daemon, &[], &["who", "--refresh"]);
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(
        rex.block_label("block:w1").as_deref(),
        Some("my-custom-label")
    );
}

#[test]
fn keyed_start_does_not_respawn_after_readiness_timeout_or_blocked_deadline() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let repo = dir.path().join("repo").to_string_lossy().into_owned();
    std::fs::create_dir_all(&repo).expect("repo dir");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "coord", &repo);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    // Case 1: readiness_timeout on OSC `done` marks idempotency key unknown.
    rex.set_spawn_osc_state("done");
    let (ok1, _, err1) = run_crest(
        &daemon,
        &[("REX_BLOCK", "block:coord")],
        &[
            "start",
            "--name",
            "timeout-agent",
            "--cwd",
            &repo,
            "--backend",
            "codex",
            "--wait-ready",
            "--readiness-timeout-ms",
            "50",
            "--idempotency-key",
            "key-timeout-1",
        ],
    );
    assert!(!ok1 && err1.contains("readiness_timeout"), "{err1}");
    assert_eq!(rex.spawn_count(), 1);

    let (ok2, _, err2) = run_crest(
        &daemon,
        &[("REX_BLOCK", "block:coord")],
        &[
            "start",
            "--name",
            "timeout-agent",
            "--cwd",
            &repo,
            "--backend",
            "codex",
            "--wait-ready",
            "--readiness-timeout-ms",
            "50",
            "--idempotency-key",
            "key-timeout-1",
        ],
    );
    assert!(!ok2 && err2.contains("idempotency_unknown"), "{err2}");
    assert_eq!(rex.spawn_count(), 1);

    // Case 2: launch-time agent_not_ready (`blocked`) also blocks duplicate respawn.
    rex.set_spawn_osc_state("blocked");
    let (ok3, _, err3) = run_crest(
        &daemon,
        &[("REX_BLOCK", "block:coord")],
        &[
            "start",
            "--name",
            "blocked-agent",
            "--cwd",
            &repo,
            "--backend",
            "codex",
            "--wait-ready",
            "--readiness-timeout-ms",
            "50",
            "--idempotency-key",
            "key-blocked-1",
        ],
    );
    assert!(!ok3 && err3.contains("agent_not_ready"), "{err3}");
    assert_eq!(rex.spawn_count(), 2);

    let (ok4, _, err4) = run_crest(
        &daemon,
        &[("REX_BLOCK", "block:coord")],
        &[
            "start",
            "--name",
            "blocked-agent",
            "--cwd",
            &repo,
            "--backend",
            "codex",
            "--wait-ready",
            "--readiness-timeout-ms",
            "50",
            "--idempotency-key",
            "key-blocked-1",
        ],
    );
    assert!(!ok4 && err4.contains("idempotency_unknown"), "{err4}");
    assert_eq!(rex.spawn_count(), 2);
}

#[test]
fn adopt_rejects_non_terminal_and_remote_host_blocks_and_auto_adopt_skips_remote() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let repo = dir.path().join("repo").to_string_lossy().into_owned();
    std::fs::create_dir_all(&repo).expect("repo dir");
    let rex = FakeRexServer::start(&rex_sock);
    rex.set_server_host_id("host-local");
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:board", "", &repo);
    rex.set_block_creator("block:board", "dev.crest");
    rex.add_block("session:main", "block:remote", "remote-agent", &repo);
    rex.set_block_remote_host("block:remote", "host-remote", Some("host:remote-1"));
    rex.set_block_command("block:remote", &["claude"]);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    // Non-terminal plugin block cannot be explicitly adopted.
    let (ok_nt, _, err_nt) = run_crest(
        &daemon,
        &[],
        &[
            "adopt",
            "--rex-session",
            "session:main",
            "--rex-block",
            "block:board",
            "--name",
            "board",
            "--backend",
            "codex",
        ],
    );
    assert!(!ok_nt && err_nt.contains("non_terminal_block"), "{err_nt}");

    // Remote --host proxy block cannot be explicitly adopted.
    let (ok_rm, _, err_rm) = run_crest(
        &daemon,
        &[],
        &[
            "adopt",
            "--rex-session",
            "session:main",
            "--rex-block",
            "block:remote",
            "--name",
            "remote-agent",
            "--backend",
            "claude",
        ],
    );
    assert!(!ok_rm && err_rm.contains("remote_host_block"), "{err_rm}");

    // Auto-adopt via `who --refresh` must skip the remote block.
    let who = run_json(&daemon, &[], &["who", "--refresh"]);
    let agents = who["agents"].as_array().expect("agents array");
    assert!(agents.is_empty(), "remote block was auto-adopted: {who}");
}

#[test]
fn durable_report_includes_passive_observability_fields_and_cached_status() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let repo = dir.path().join("repo").to_string_lossy().into_owned();
    std::fs::create_dir_all(&repo).expect("repo dir");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:a", "", &repo);
    rex.add_block("session:main", "block:b", "", &repo);
    rex.set_osc_status("block:b", "idle", None, false);

    let daemon = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon.wait_socket_ready();

    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:a")],
        &["adopt", "--name", "alpha", "--backend", "codex"],
    );
    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:b")],
        &["adopt", "--name", "beta", "--backend", "codex"],
    );
    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:a")],
        &["tell", "beta", "--body", "ping"],
    );
    let _ = run_json(
        &daemon,
        &[("REX_BLOCK", "block:a")],
        &["tell", "beta", "--body", "daily", "--every", "1h"],
    );
    let _ = run_json(&daemon, &[], &["notice", "--body", "hello"]);
    // Prime cached background snapshot via `who --refresh`.
    let _ = run_json(&daemon, &[], &["who", "--refresh"]);

    let report = run_json(&daemon, &[], &["report"]);
    assert_eq!(report["rex_observed"], false);
    assert!(
        report["cached_live_at_ms"].as_i64().is_some(),
        "expected cached_live_at_ms: {report}"
    );
    assert!(
        report["operator_notices"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|n| n["summary"] == "hello")),
        "{report}"
    );
    assert!(
        report["schedules"]
            .as_array()
            .is_some_and(|arr| !arr.is_empty()),
        "{report}"
    );
    assert!(
        report["comm_edges"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|e| e["message_count"] == 1)),
        "{report}"
    );
    assert!(report["deliveries"].is_array(), "{report}");
}
