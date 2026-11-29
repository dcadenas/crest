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
fn kill_after_paste_before_enter_marks_unknown_and_never_resends() {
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
        Some("daemon_bound,deliver_after_paste_before_enter"),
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
            .args(["tell", "worker", "--body", "partial injection"])
            .output()
            .expect("run crest");
        out.status.success()
    });

    let _paused = accept_fault(&fault_listener, "deliver_after_paste_before_enter");
    assert_eq!(rex.pastes("block:worker").len(), 1);
    assert_eq!(rex.keys("block:worker").len(), 0);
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
                "/tmp/repo",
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
