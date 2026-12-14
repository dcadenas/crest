mod support;

use std::os::unix::net::UnixListener;
use std::path::Path;
use std::thread;
use std::time::Duration;

use serde_json::Value;
use tempfile::tempdir;

use support::{DaemonProcess, FakeRexServer, accept_fault, release_fault, run_crest};

fn seed_two_agents(dir: &Path, rex_sock: &Path) {
    let daemon = DaemonProcess::spawn(dir, rex_sock, 40, 200, None, None);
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
}

#[test]
fn kill_before_write_delivers_queued_message_once_after_restart() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    seed_two_agents(dir.path(), &rex_sock);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");

    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some("daemon_bound,deliver_before_write"),
        Some(&fault_sock),
    );
    let stream = accept_fault(&fault_listener, "daemon_bound");
    release_fault(stream);

    let sock_copy = daemon.socket_path.clone();
    let receipt_copy = daemon.receipt_path.clone();
    let cli_thread = thread::spawn(move || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock_copy)
            .env("CREST_RECEIPT_PATH", &receipt_copy)
            .env("REX_SESSION", "session:main")
            .env("REX_BLOCK", "block:coord")
            .args(["tell", "worker", "--body", "safe before write"])
            .output()
            .expect("run crest");
        out.status.success()
    });

    let _paused = accept_fault(&fault_listener, "deliver_before_write");
    assert_eq!(rex.pastes("block:worker").len(), 0);
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli_thread.join().expect("join cli"));

    // Restart without faults; daemon recovers queued delivery and drains it once.
    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();

    let mut delivered = false;
    for _ in 0..30 {
        if rex.pastes("block:worker").len() == 1 {
            delivered = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        delivered,
        "queued message should deliver once after restart"
    );
    assert!(rex.pastes("block:worker")[0].contains("safe before write"));
}

#[test]
fn kill_after_atomic_input_before_response_marks_unknown_and_never_resends() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    seed_two_agents(dir.path(), &rex_sock);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");

    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some("daemon_bound,deliver_after_write_before_response"),
        Some(&fault_sock),
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));

    let sock_copy = daemon.socket_path.clone();
    let receipt_copy = daemon.receipt_path.clone();
    let cli_thread = thread::spawn(move || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock_copy)
            .env("CREST_RECEIPT_PATH", &receipt_copy)
            .env("REX_SESSION", "session:main")
            .env("REX_BLOCK", "block:coord")
            .args(["tell", "worker", "--body", "atomic submission"])
            .output()
            .expect("run crest");
        out.status.success()
    });

    let _paused = accept_fault(&fault_listener, "deliver_after_write_before_response");
    for _ in 0..100 {
        if !rex.input_parts().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(rex.pastes("block:worker").len(), 1);
    assert_eq!(rex.keys("block:worker"), ["enter"]);
    let inputs = rex.input_parts();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0][0]["paste"], rex.pastes("block:worker")[0]);
    assert_eq!(inputs[0][1]["key"], "enter");
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli_thread.join().expect("join cli"));

    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();
    thread::sleep(Duration::from_millis(120));

    // Must never resend!
    assert_eq!(rex.pastes("block:worker").len(), 1);

    let (ok, out, err) = run_crest(&daemon2, &[], &["notices"]);
    assert!(ok, "notices failed: {err}");
    let notices: Value = serde_json::from_str(&out).expect("notices json");
    let list = notices["notices"].as_array().expect("notices array");
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["kind"], "delivery_unknown");

    // Repeated recover is idempotent.
    let (ok, out, err) = run_crest(&daemon2, &[], &["recover"]);
    assert!(ok, "recover failed: {err}");
    let rec: Value = serde_json::from_str(&out).expect("recover json");
    assert_eq!(rec["recovery"]["notices_created"], 0);
    assert_eq!(rec["recovery"]["deliveries_marked_unknown"], 0);
}

#[test]
fn kill_after_start_write_marks_unknown_and_never_respawns() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");

    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some("daemon_bound,start_after_write_before_response"),
        Some(&fault_sock),
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));

    let sock_copy = daemon.socket_path.clone();
    let receipt_copy = daemon.receipt_path.clone();
    let cli_thread = thread::spawn(move || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock_copy)
            .env("CREST_RECEIPT_PATH", &receipt_copy)
            .env("REX_SESSION", "session:main")
            .env("REX_BLOCK", "block:coord")
            .args([
                "start",
                "--name",
                "worker",
                "--cwd",
                "/tmp",
                "--backend",
                "codex",
            ])
            .output()
            .expect("run crest");
        out.status.success()
    });

    let _paused = accept_fault(&fault_listener, "start_after_write_before_response");
    for _ in 0..50 {
        if rex.spawn_count() == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(rex.spawn_count(), 1);
    // A competing launch must not recover this live daemon's submitted start.
    let duplicate = std::process::Command::new(env!("CARGO_BIN_EXE_crestd"))
        .arg("--socket")
        .arg(&daemon.socket_path)
        .arg("--db")
        .arg(&daemon.db_path)
        .arg("--rex-socket")
        .arg(&rex_sock)
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    let state: String = rusqlite::Connection::open(&daemon.db_path)
        .unwrap()
        .query_row(
            "SELECT outcome FROM operations ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "submitted");
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli_thread.join().expect("join cli"));

    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();

    assert_eq!(rex.spawn_count(), 1, "must not respawn after unknown start");
    let (ok, out, _) = run_crest(&daemon2, &[], &["who"]);
    assert!(ok);
    let who: Value = serde_json::from_str(&out).expect("who json");
    assert_eq!(who["agents"].as_array().expect("agents").len(), 0);

    let (ok, out, _) = run_crest(&daemon2, &[], &["notices"]);
    assert!(ok);
    let notices: Value = serde_json::from_str(&out).expect("notices json");
    assert_eq!(notices["notices"][0]["kind"], "operation_unknown");
}

#[test]
fn kill_after_rename_write_recovers_and_commits_new_name_from_rex() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let init = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    init.wait_socket_ready();
    assert!(
        run_crest(
            &init,
            &[
                ("REX_SESSION", "session:main"),
                ("REX_BLOCK", "block:worker"),
            ],
            &["adopt", "--name", "worker"],
        )
        .0
    );
    drop(init);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some("daemon_bound,rename_after_write_before_response"),
        Some(&fault_sock),
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));

    let sock_copy = daemon.socket_path.clone();
    let receipt_copy = daemon.receipt_path.clone();
    let cli_thread = thread::spawn(move || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock_copy)
            .env("CREST_RECEIPT_PATH", &receipt_copy)
            .args(["rename", "worker", "--name", "worker-renamed"])
            .output()
            .expect("run crest rename");
        out.status.success()
    });

    let _paused = accept_fault(&fault_listener, "rename_after_write_before_response");
    for _ in 0..50 {
        if rex.block_label("block:worker").as_deref() == Some("worker-renamed") {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        rex.block_label("block:worker").as_deref(),
        Some("worker-renamed")
    );
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli_thread.join().expect("join cli"));

    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();

    // `who` reconciles against Rex and completes the pending rename cleanly without losing the agent.
    let (ok, out, err) = run_crest(&daemon2, &[], &["who"]);
    assert!(ok, "who failed: {err}");
    let who: Value = serde_json::from_str(&out).expect("who json");
    let agents = who["agents"].as_array().expect("agents");
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["public_name"], "worker-renamed");
    assert_eq!(agents[0]["incarnation_state"], "ready");
}

fn run_crest_ok(daemon: &DaemonProcess, env: &[(&str, &str)], args: &[&str]) {
    let (ok, _, err) = run_crest(daemon, env, args);
    assert!(ok, "crest {args:?} failed: {err}");
}

fn spawn_clear_bg(daemon: &DaemonProcess, target: &str) -> thread::JoinHandle<bool> {
    let sock = daemon.socket_path.clone();
    let rec = daemon.receipt_path.clone();
    let name = target.to_string();
    thread::spawn(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock)
            .env("CREST_RECEIPT_PATH", &rec)
            .args(["clear", &name])
            .output()
            .expect("crest clear")
            .status
            .success()
    })
}

fn wait_first_pending_ask(daemon: &DaemonProcess, env: &[(&str, &str)]) -> String {
    for _ in 0..35 {
        let (_, pending_out, _) = run_crest(daemon, env, &["pending", "--mine"]);
        let v: Value = serde_json::from_str(&pending_out).expect("pending json");
        if let Some(id) = v["obligations"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(|o| o["ask_message_id"].as_i64())
        {
            return id.to_string();
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for pending ask");
}

fn wait_until_fault(mut pred: impl FnMut() -> bool, msg: &str) {
    for _ in 0..35 {
        if pred() {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(pred(), "{msg}");
}

fn prepare_worker_for_clear_fault(
    rex: &FakeRexServer,
    daemon: &DaemonProcess,
    worker_env: &[(&str, &str)],
    backend: &str,
    initial_session_id: &str,
) {
    run_crest_ok(
        daemon,
        worker_env,
        &["adopt", "--name", "worker", "--backend", backend],
    );
    run_crest_ok(
        daemon,
        worker_env,
        &[
            "session-report",
            "--session-id",
            initial_session_id,
            "--backend",
            backend,
        ],
    );
    run_crest_ok(
        daemon,
        worker_env,
        &[
            "renew",
            "--prepare-prompt",
            "save",
            "--prompt",
            "resume once after kill",
            "--on-timeout",
            "abort",
        ],
    );
    wait_until_fault(
        || {
            rex.pastes("block:worker")
                .iter()
                .any(|p| p.contains("save"))
        },
        "prepare prompt should be pasted before reply",
    );
    let prep_id = wait_first_pending_ask(daemon, worker_env);
    run_crest_ok(
        daemon,
        worker_env,
        &["reply", &prep_id, "--final", "--body", "go"],
    );
    rex.set_osc_status("block:worker", "done", None, false);
}

#[test]
fn kill_after_renew_clear_write_finishes_resume_once_after_rotation() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        Some("daemon_bound,clear_after_write_before_response"),
        Some(&fault_sock),
        &["--clear-settle-ms", "30"],
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));
    daemon.wait_socket_ready();

    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    prepare_worker_for_clear_fault(&rex, &daemon, &worker_env, "claude", "s1");

    let _paused = accept_fault(&fault_listener, "clear_after_write_before_response");
    daemon.child.kill().expect("sigkill after clear write");
    let _ = daemon.child.wait();
    assert_eq!(
        rex.pastes("block:worker")
            .iter()
            .filter(|p| *p == "/clear")
            .count(),
        1
    );

    let daemon2 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "30"],
    );
    daemon2.wait_socket_ready();
    thread::sleep(Duration::from_millis(120));
    assert_eq!(
        rex.pastes("block:worker")
            .iter()
            .filter(|p| *p == "/clear")
            .count(),
        1
    );
    assert!(
        !rex.pastes("block:worker")
            .iter()
            .any(|p| p.contains("<crest-system renew=") && p.contains("resume once after kill"))
    );

    run_crest_ok(
        &daemon2,
        &worker_env,
        &[
            "session-report",
            "--session-id",
            "s2",
            "--backend",
            "claude",
        ],
    );
    wait_until_fault(
        || {
            rex.pastes("block:worker")
                .iter()
                .any(|p| p.contains("<crest-system renew=") && p.contains("resume once after kill"))
        },
        "recovered renew should inject resume prompt once after rotation",
    );
    assert_eq!(
        rex.pastes("block:worker")
            .iter()
            .filter(|p| p.contains("<crest-system renew="))
            .count(),
        1
    );
    assert_eq!(
        rex.pastes("block:worker")
            .iter()
            .filter(|p| *p == "/clear")
            .count(),
        1
    );
}

#[test]
fn kill_after_standalone_clear_refuses_until_rotation() {
    uncertain_clear("clear_after_write_before_response");
}

#[test]
fn kill_after_clear_paste_cannot_retry_the_partial_command() {
    uncertain_clear("clear_after_paste_before_response");
}

fn report_clear_session(d: &DaemonProcess, env: &[(&str, &str)], session: &str) {
    run_crest_ok(
        d,
        env,
        &[
            "session-report",
            "--session-id",
            session,
            "--backend",
            "claude",
        ],
    );
}

fn uncertain_clear(point: &str) {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let init = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 100, None, None);
    init.wait_socket_ready();
    run_crest_ok(
        &init,
        &worker_env,
        &["adopt", "--name", "worker", "--backend", "claude"],
    );
    report_clear_session(&init, &worker_env, "s1");
    drop(init);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        Some(&format!("daemon_bound,{point}")),
        Some(&fault_sock),
        &["--clear-settle-ms", "20"],
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));

    let first_clear = spawn_clear_bg(&daemon, "worker");
    let _paused = accept_fault(&fault_listener, point);
    wait_until_fault(
        || !rex.pastes("block:worker").is_empty(),
        "paste reached Rex",
    );
    if point == "clear_after_paste_before_response" {
        assert_eq!(rex.keys("block:worker"), Vec::<String>::new());
    }
    daemon.child.kill().expect("sigkill clear");
    let _ = daemon.child.wait();
    assert!(!first_clear.join().expect("join"));

    let daemon2 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "20"],
    );
    daemon2.wait_socket_ready();
    let (ok, _, err) = run_crest(&daemon2, &[], &["clear", "worker"]);
    assert!(
        !ok && err.contains("clear_unproven"),
        "expected clear_unproven refusal: {err}"
    );

    report_clear_session(&daemon2, &worker_env, "s2");
    let second_clear = spawn_clear_bg(&daemon2, "worker");
    wait_until_fault(
        || {
            rex.pastes("block:worker")
                .iter()
                .filter(|p| *p == "/clear")
                .count()
                >= 2
        },
        "second /clear should reach rex",
    );
    report_clear_session(&daemon2, &worker_env, "s3");
    assert!(
        second_clear.join().expect("join clear2"),
        "clear after rotation should succeed"
    );
}

fn spawn_crest_bg(
    daemon: &DaemonProcess,
    env: &[(&str, &str)],
    args: &[&str],
) -> thread::JoinHandle<bool> {
    let sock = daemon.socket_path.clone();
    let rec = daemon.receipt_path.clone();
    let env: Vec<(String, String)> = env
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let args: Vec<String> = args.iter().map(|a| (*a).to_string()).collect();
    thread::spawn(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&sock)
            .env("CREST_RECEIPT_PATH", &rec)
            .envs(env)
            .args(&args)
            .output()
            .expect("run crest")
            .status
            .success()
    })
}

fn json_of(daemon: &DaemonProcess, args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(daemon, &[], args);
    assert!(ok, "crest {args:?} failed: {err}");
    serde_json::from_str(&out).expect("json output")
}

fn kill_during_close_block_retire(
    point: &str,
) -> (tempfile::TempDir, FakeRexServer, DaemonProcess) {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");
    seed_two_agents(dir.path(), &rex_sock);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some(&format!("daemon_bound,{point}")),
        Some(&fault_sock),
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));

    let cli = spawn_crest_bg(&daemon, &[], &["retire", "worker", "--close-block"]);
    let _paused = accept_fault(&fault_listener, point);
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli.join().expect("join cli"));

    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();
    (dir, rex, daemon2)
}

fn agent_named<'a>(who: &'a Value, name: &str) -> &'a Value {
    who["agents"]
        .as_array()
        .expect("agents")
        .iter()
        .find(|a| a["public_name"] == name)
        .unwrap_or_else(|| panic!("agent `{name}` missing from {who}"))
}

fn assert_single_notice(daemon: &DaemonProcess, kind: &str) {
    let notices = json_of(daemon, &["notices"]);
    let list = notices["notices"].as_array().expect("notices array");
    assert_eq!(list.len(), 1, "notices: {notices}");
    assert_eq!(list[0]["kind"], kind);
}

#[test]
fn kill_after_retire_close_write_marks_unknown_and_never_recloses() {
    let (_dir, rex, daemon2) = kill_during_close_block_retire("retire_after_write_before_response");
    assert!(!rex.block_exists("block:worker"), "block.close reached rex");

    // Rex is the liveness authority: the closed block reconciles to `lost`, never `ready`.
    let who = json_of(&daemon2, &["who", "--all"]);
    let worker = agent_named(&who, "worker");
    assert_eq!(worker["incarnation_state"], "lost");
    assert_eq!(worker["addressable"], false);

    let notices = json_of(&daemon2, &["notices"]);
    let list = notices["notices"].as_array().expect("notices array");
    assert_eq!(list.len(), 2, "notices: {notices}");
    assert!(list.iter().any(|n| n["kind"] == "operation_unknown"));
    assert!(list.iter().any(|n| n["kind"] == "incarnation_lost"));

    let (ok, _, err) = run_crest(
        &daemon2,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:coord"),
        ],
        &["tell", "worker", "--body", "after retire"],
    );
    assert!(!ok && err.contains("not_found"), "tell must refuse: {err}");
}

#[test]
fn kill_before_retire_close_write_marks_unknown_without_closing() {
    let (_dir, rex, daemon2) = kill_during_close_block_retire("retire_before_write");
    assert!(
        rex.block_exists("block:worker"),
        "no block.close was written"
    );
    assert_single_notice(&daemon2, "operation_unknown");

    // The block is still live in Rex, so the incarnation stays `ready`; nothing is retried.
    let who = json_of(&daemon2, &["who", "--all"]);
    assert_eq!(agent_named(&who, "worker")["incarnation_state"], "ready");
    assert!(rex.block_exists("block:worker"));

    // The operator can retire explicitly after reading the notice.
    let out = json_of(&daemon2, &["retire", "worker", "--close-block"]);
    assert_eq!(out["closed_block"], true);
    assert!(!rex.block_exists("block:worker"));
}

#[test]
fn kill_after_deliver_enter_before_commit_marks_unknown_and_never_resends() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");
    seed_two_agents(dir.path(), &rex_sock);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some("daemon_bound,deliver_after_write_before_commit"),
        Some(&fault_sock),
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));

    let coord_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:coord"),
    ];
    let cli = spawn_crest_bg(
        &daemon,
        &coord_env,
        &["tell", "worker", "--body", "fully written"],
    );
    let _paused = accept_fault(&fault_listener, "deliver_after_write_before_commit");
    assert_eq!(rex.pastes("block:worker").len(), 1);
    assert_eq!(rex.keys("block:worker"), vec!["enter".to_string()]);
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli.join().expect("join cli"));

    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();
    thread::sleep(Duration::from_millis(150));
    assert_eq!(rex.pastes("block:worker").len(), 1, "must never resend");
    assert_eq!(rex.keys("block:worker").len(), 1);
    assert_single_notice(&daemon2, "delivery_unknown");
}

fn incarnation_rows(dir: &Path) -> Vec<(i64, String, String)> {
    let db = rusqlite::Connection::open(dir.join("crest.sqlite3")).expect("open db");
    let mut stmt = db
        .prepare("SELECT id, state, rex_block_id FROM incarnations ORDER BY id")
        .expect("prepare");
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .expect("query")
        .map(|row| row.expect("row"))
        .collect()
}

fn notice_kinds(daemon: &DaemonProcess) -> Vec<String> {
    let notices = json_of(daemon, &["notices"]);
    let mut kinds: Vec<String> = notices["notices"]
        .as_array()
        .expect("notices array")
        .iter()
        .map(|n| n["kind"].as_str().expect("kind").to_string())
        .collect();
    kinds.sort();
    kinds
}

fn kill_during_start(point: &str) -> (tempfile::TempDir, FakeRexServer, DaemonProcess) {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:coord", "", "/tmp/repo");
    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn(
        dir.path(),
        &rex_sock,
        40,
        200,
        Some(&format!("daemon_bound,{point}")),
        Some(&fault_sock),
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));
    let cli = spawn_crest_bg(
        &daemon,
        &[
            ("REX_SESSION", "session:main"),
            ("REX_BLOCK", "block:coord"),
        ],
        &[
            "start",
            "--name",
            "worker",
            "--cwd",
            "/tmp",
            "--backend",
            "codex",
        ],
    );
    let _paused = accept_fault(&fault_listener, point);
    daemon.child.kill().expect("sigkill crestd");
    let _ = daemon.child.wait();
    assert!(!cli.join().expect("join cli"));
    let daemon2 = DaemonProcess::spawn(dir.path(), &rex_sock, 40, 200, None, None);
    daemon2.wait_socket_ready();
    (dir, rex, daemon2)
}

#[test]
fn kill_after_start_response_before_commit_keeps_orphan_adoptable() {
    let (dir, rex, daemon2) = kill_during_start("start_after_response_before_commit");
    assert_eq!(rex.spawn_count(), 1);
    assert_eq!(
        rex.block_label("block:spawned-1").as_deref(),
        Some("worker")
    );

    // A live block carries the name, so the `unknown` start is left alone rather than `lost`.
    let _ = json_of(&daemon2, &["who", "--all"]);
    assert_eq!(notice_kinds(&daemon2), vec!["operation_unknown"]);
    let rows = incarnation_rows(dir.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "unknown");

    // The operator continues the same logical agent onto the orphan without spawning.
    let orphan = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:spawned-1"),
    ];
    let (ok, out, err) = run_crest(
        &daemon2,
        &orphan,
        &["adopt", "--name", "worker", "--backend", "codex"],
    );
    assert!(ok, "adopt failed: {err}");
    let adopted: Value = serde_json::from_str(&out).expect("adopt json");
    assert_eq!(adopted["agent_id"], 1);
    assert_eq!(adopted["state"], "ready");
    assert_eq!(rex.spawn_count(), 1, "adopt must not spawn");
}

#[test]
fn kill_before_start_write_settles_unknown_incarnation_to_lost() {
    let (dir, rex, daemon2) = kill_during_start("start_before_write");
    assert_eq!(rex.spawn_count(), 0);

    // Nothing in Rex carries the name, so the next snapshot settles the binding to `lost`.
    let _ = json_of(&daemon2, &["who", "--all"]);
    let rows = incarnation_rows(dir.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "lost");
    assert_eq!(
        notice_kinds(&daemon2),
        vec!["incarnation_lost", "operation_unknown"]
    );

    // Settling is idempotent and never respawns.
    let _ = json_of(&daemon2, &["who", "--all"]);
    assert_eq!(notice_kinds(&daemon2).len(), 2);
    assert_eq!(rex.spawn_count(), 0);
}

#[test]
fn kill_before_clear_write_stays_unproven_without_writing() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");
    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    let init = DaemonProcess::spawn(dir.path(), &rex_sock, 35, 100, None, None);
    init.wait_socket_ready();
    run_crest_ok(
        &init,
        &worker_env,
        &["adopt", "--name", "worker", "--backend", "claude"],
    );
    run_crest_ok(
        &init,
        &worker_env,
        &[
            "session-report",
            "--session-id",
            "s1",
            "--backend",
            "claude",
        ],
    );
    drop(init);

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        Some("daemon_bound,clear_before_write"),
        Some(&fault_sock),
        &["--clear-settle-ms", "20"],
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));
    let clear = spawn_clear_bg(&daemon, "worker");
    let _paused = accept_fault(&fault_listener, "clear_before_write");
    daemon.child.kill().expect("sigkill clear");
    let _ = daemon.child.wait();
    assert!(!clear.join().expect("join clear"));

    let daemon2 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "20"],
    );
    daemon2.wait_socket_ready();
    thread::sleep(Duration::from_millis(100));
    assert!(
        rex.pastes("block:worker").is_empty(),
        "never retried /clear"
    );
    assert!(notice_kinds(&daemon2).contains(&"clear_unknown".to_string()));

    // Crest cannot tell a pre-write kill from a post-write one, so SPEC's
    // `clear_unproven` gate holds until rotation is reported.
    let (ok, _, err) = run_crest(&daemon2, &[], &["clear", "worker"]);
    assert!(!ok && err.contains("clear_unproven"), "{err}");
    assert_eq!(rex.pastes("block:worker"), Vec::<String>::new());
}

#[test]
fn startup_locks_cover_shared_databases_and_preserve_unrelated_files() {
    use crest::daemon::{claim_path, prepare_socket_path};
    let temp = tempdir().unwrap();
    let db = temp.path().join("crest.sqlite3");
    let guard = claim_path(&db).unwrap();
    assert!(claim_path(&db).is_err());
    let migrate = std::process::Command::new(env!("CARGO_BIN_EXE_crestd"))
        .arg("--db")
        .arg(&db)
        .arg("--migrate-only")
        .output()
        .unwrap();
    assert!(!migrate.status.success());
    assert!(!db.exists());
    drop(guard);
    assert!(claim_path(&db).is_ok());
    let socket = temp.path().join("crest.sock");
    std::fs::write(&socket, b"keep").unwrap();
    assert!(prepare_socket_path(&socket).is_err());
    assert_eq!(std::fs::read(&socket).unwrap(), b"keep");
}

#[test]
fn kill_after_codex_renew_clear_write_keeps_uncertain_clear_unreplayed() {
    let dir = tempdir().expect("tempdir");
    let rex_sock = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&rex_sock);
    rex.add_session("session:main", "main");
    rex.add_block("session:main", "block:worker", "", "/tmp/repo");

    let fault_sock = dir.path().join("fault.sock");
    let fault_listener = UnixListener::bind(&fault_sock).expect("bind fault sock");
    let mut daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        Some("daemon_bound,clear_after_write_before_response"),
        Some(&fault_sock),
        &["--clear-settle-ms", "30"],
    );
    release_fault(accept_fault(&fault_listener, "daemon_bound"));
    daemon.wait_socket_ready();

    let worker_env = [
        ("REX_SESSION", "session:main"),
        ("REX_BLOCK", "block:worker"),
    ];
    prepare_worker_for_clear_fault(&rex, &daemon, &worker_env, "codex", "codex-t1");

    let _paused = accept_fault(&fault_listener, "clear_after_write_before_response");
    daemon.child.kill().expect("sigkill after clear write");
    let _ = daemon.child.wait();
    assert_eq!(
        rex.pastes("block:worker")
            .iter()
            .filter(|p| *p == "/clear")
            .count(),
        1
    );

    let daemon2 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex_sock,
        35,
        100,
        None,
        None,
        &["--clear-settle-ms", "30"],
    );
    daemon2.wait_socket_ready();
    run_crest_ok(
        &daemon2,
        &worker_env,
        &[
            "session-report",
            "--session-id",
            "codex-t1",
            "--backend",
            "codex",
        ],
    );
    thread::sleep(Duration::from_millis(120));

    assert_eq!(
        rex.pastes("block:worker")
            .iter()
            .filter(|p| *p == "/clear")
            .count(),
        1,
        "uncertain OnNextPrompt clear must never replay /clear"
    );
    assert!(
        !rex.pastes("block:worker")
            .iter()
            .any(|p| p.contains("<crest-system renew=")),
        "uncertain clear must not blindly inject resume continuation"
    );
    assert!(notice_kinds(&daemon2).contains(&"renew_attempt_unknown".to_string()));
    let db = rusqlite::Connection::open(&daemon2.db_path).expect("open db");
    let outcome: String = db
        .query_row(
            "SELECT outcome FROM renew_attempts WHERE step = 'clear' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .expect("clear attempt");
    assert_eq!(outcome, "unknown");
}
