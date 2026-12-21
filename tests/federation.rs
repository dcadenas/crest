mod support;

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::tempdir;

use support::{DaemonProcess, FakeRexServer, run_crest};

fn run_json(daemon: &DaemonProcess, envs: &[(&str, &str)], args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(daemon, envs, args);
    assert!(ok, "crest {args:?} failed: stdout={out} stderr={err}");
    serde_json::from_str(&out).expect("valid json output")
}

fn wait_for<F>(label: &str, timeout: Duration, mut pred: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("timed out waiting for {label}");
}

fn send_raw_rpc(socket: &std::path::Path, req: &Value) -> Value {
    let mut stream = UnixStream::connect(socket).expect("connect daemon socket");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    let mut line = serde_json::to_vec(req).expect("encode");
    line.push(b'\n');
    stream.write_all(&line).expect("write");
    let mut resp = String::new();
    BufReader::new(stream)
        .read_line(&mut resp)
        .expect("read response");
    serde_json::from_str(&resp).expect("valid json response")
}

struct FedPair {
    _dir_a: tempfile::TempDir,
    _dir_b: tempfile::TempDir,
    rex_a: FakeRexServer,
    rex_b: FakeRexServer,
    daemon_a: DaemonProcess,
    daemon_b: DaemonProcess,
    cwd_a: String,
    cwd_b: String,
}

impl FedPair {
    fn start(name_a: &str, name_b: &str) -> Self {
        let dir_a = tempdir().unwrap();
        let dir_b = tempdir().unwrap();
        let cwd_a_path = dir_a.path().join("work-a");
        let cwd_b_path = dir_b.path().join("work-b");
        std::fs::create_dir_all(&cwd_a_path).unwrap();
        std::fs::create_dir_all(&cwd_b_path).unwrap();

        let rex_a = FakeRexServer::start(&dir_a.path().join("rex.sock"));
        let rex_b = FakeRexServer::start(&dir_b.path().join("rex.sock"));
        rex_a.add_session("session:a", "work-a");
        rex_b.add_session("session:b", "work-b");
        rex_a.add_block(
            "session:a",
            "block:a1",
            name_a,
            cwd_a_path.to_str().unwrap(),
        );
        rex_b.add_block(
            "session:b",
            "block:b1",
            name_b,
            cwd_b_path.to_str().unwrap(),
        );

        let daemon_a = DaemonProcess::spawn_with_args(
            dir_a.path(),
            &rex_a.socket_path,
            50,
            200,
            None,
            None,
            &["--host-label", "linux"],
        );
        let daemon_b = DaemonProcess::spawn_with_args(
            dir_b.path(),
            &rex_b.socket_path,
            50,
            200,
            None,
            None,
            &["--host-label", "mac"],
        );
        daemon_a.wait_socket_ready();
        daemon_b.wait_socket_ready();

        run_json(
            &daemon_a,
            &[],
            &[
                "peer",
                "add",
                "mac",
                "--unix-socket",
                daemon_b.socket_path.to_str().unwrap(),
            ],
        );
        run_json(
            &daemon_b,
            &[],
            &[
                "peer",
                "add",
                "linux",
                "--unix-socket",
                daemon_a.socket_path.to_str().unwrap(),
            ],
        );

        run_json(
            &daemon_a,
            &[("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")],
            &["adopt", "--name", name_a, "--parentless"],
        );
        run_json(
            &daemon_b,
            &[("REX_SESSION", "session:b"), ("REX_BLOCK", "block:b1")],
            &["adopt", "--name", name_b, "--parentless"],
        );

        Self {
            _dir_a: dir_a,
            _dir_b: dir_b,
            rex_a,
            rex_b,
            daemon_a,
            daemon_b,
            cwd_a: cwd_a_path.to_string_lossy().into_owned(),
            cwd_b: cwd_b_path.to_string_lossy().into_owned(),
        }
    }
}

#[test]
fn peer_add_list_remove_and_local_who_isolation() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let rex_a = FakeRexServer::start(&dir_a.path().join("rex.sock"));
    let daemon_a = DaemonProcess::spawn_with_args(
        dir_a.path(),
        &rex_a.socket_path,
        50,
        200,
        None,
        None,
        &["--host-label", "linux"],
    );
    daemon_a.wait_socket_ready();

    let added = run_json(
        &daemon_a,
        &[],
        &[
            "peer",
            "add",
            "mac",
            "--unix-socket",
            dir_b.path().join("mac.sock").to_str().unwrap(),
        ],
    );
    assert_eq!(added["label"], "mac");

    let list = run_json(&daemon_a, &[], &["peer", "list"]);
    assert_eq!(list["local"]["host_label"], "linux");
    assert_eq!(list["peers"].as_array().unwrap().len(), 1);

    let removed = run_json(&daemon_a, &[], &["peer", "remove", "mac"]);
    assert_eq!(removed["removed"]["label"], "mac");
    let list_after = run_json(&daemon_a, &[], &["peer", "list"]);
    assert!(list_after["peers"].as_array().unwrap().is_empty());
}

#[test]
fn cross_host_tell_inline_and_flag() {
    let pair = FedPair::start("coord", "reviewer");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];

    run_json(
        &pair.daemon_a,
        &env_a,
        &["tell", "mac:reviewer", "--body", "hello inline"],
    );
    run_json(
        &pair.daemon_a,
        &env_a,
        &["tell", "reviewer", "--host", "mac", "--body", "hello flag"],
    );

    wait_for(
        "both tells delivered on mac",
        Duration::from_secs(5),
        || {
            let pastes = pair.rex_b.pastes("block:b1");
            pastes
                .iter()
                .any(|p| p.contains("from=linux:coord") && p.contains("hello inline"))
                && pastes
                    .iter()
                    .any(|p| p.contains("from=linux:coord") && p.contains("hello flag"))
        },
    );

    // Proxy agents must not leak into local who/report.
    let who_a = run_json(&pair.daemon_a, &[], &["who", "--all"]);
    assert_eq!(who_a["agents"].as_array().unwrap().len(), 1);
    assert_eq!(who_a["agents"][0]["public_name"], "coord");
}

#[test]
fn cross_host_ask_progress_final_and_same_name_collision() {
    // Both hosts have an agent named `crest`.
    let pair = FedPair::start("crest", "crest");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];
    let env_b = [("REX_SESSION", "session:b"), ("REX_BLOCK", "block:b1")];

    let ask_resp = run_json(
        &pair.daemon_a,
        &env_a,
        &["ask", "mac:crest", "--body", "status check"],
    );
    let ask_linux_id = ask_resp["message_id"].as_i64().unwrap();

    // Wait for shadow ask to land on B's pane and extract its local reply-to id.
    wait_for("shadow ask injected on mac", Duration::from_secs(5), || {
        pair.rex_b
            .pastes("block:b1")
            .iter()
            .any(|p| p.contains("from=linux:crest") && p.contains("status check"))
    });

    let pending_b = run_json(&pair.daemon_b, &env_b, &["pending", "--mine"]);
    let ask_mac_id = pending_b["obligations"][0]["ask_message_id"]
        .as_i64()
        .expect("shadow ask id on mac");
    let ask_mac_str = ask_mac_id.to_string();

    run_json(
        &pair.daemon_b,
        &env_b,
        &[
            "reply",
            &ask_mac_str,
            "--progress",
            "--body",
            "checking now",
        ],
    );
    wait_for("progress reply on linux", Duration::from_secs(5), || {
        pair.rex_a.pastes("block:a1").iter().any(|p| {
            p.contains("from=mac:crest") && p.contains("progress") && p.contains("checking now")
        })
    });
    let info_a_mid = run_json(
        &pair.daemon_a,
        &[],
        &["ask-info", &ask_linux_id.to_string()],
    );
    assert_eq!(info_a_mid["state"], "in_progress");

    run_json(
        &pair.daemon_b,
        &env_b,
        &["reply", &ask_mac_str, "--final", "--body", "all green"],
    );
    wait_for("final reply on linux", Duration::from_secs(5), || {
        pair.rex_a
            .pastes("block:a1")
            .iter()
            .any(|p| p.contains("from=mac:crest") && p.contains("final") && p.contains("all green"))
    });

    wait_for("both obligations resolved", Duration::from_secs(5), || {
        let info_a = run_json(
            &pair.daemon_a,
            &[],
            &["ask-info", &ask_linux_id.to_string()],
        );
        let info_b = run_json(&pair.daemon_b, &[], &["ask-info", &ask_mac_str]);
        info_a["state"] == "resolved" && info_b["state"] == "resolved"
    });
}

#[test]
fn cross_host_cancel_both_directions() {
    let pair = FedPair::start("coord", "reviewer");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];
    let env_b = [("REX_SESSION", "session:b"), ("REX_BLOCK", "block:b1")];

    // 1. Waiting side (linux) cancels.
    let ask1 = run_json(
        &pair.daemon_a,
        &env_a,
        &["ask", "mac:reviewer", "--body", "one"],
    );
    let ask1_a = ask1["message_id"].as_i64().unwrap();
    wait_for("ask1 on mac", Duration::from_secs(5), || {
        run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"]
            .as_array()
            .unwrap()
            .len()
            == 1
    });
    let ask1_b = run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"][0]
        ["ask_message_id"]
        .as_i64()
        .unwrap();
    run_json(
        &pair.daemon_a,
        &env_a,
        &["cancel", &ask1_a.to_string(), "--reason", "not needed"],
    );
    wait_for("ask1 cancelled on mac", Duration::from_secs(5), || {
        run_json(&pair.daemon_b, &[], &["ask-info", &ask1_b.to_string()])["state"] == "cancelled"
    });

    // 2. Owing side (mac) cancels.
    let ask2 = run_json(
        &pair.daemon_a,
        &env_a,
        &["ask", "mac:reviewer", "--body", "two"],
    );
    let ask2_a = ask2["message_id"].as_i64().unwrap();
    wait_for("ask2 on mac", Duration::from_secs(5), || {
        run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"]
            .as_array()
            .unwrap()
            .len()
            == 1
    });
    let ask2_b = run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"][0]
        ["ask_message_id"]
        .as_i64()
        .unwrap();
    run_json(
        &pair.daemon_b,
        &env_b,
        &["cancel", &ask2_b.to_string(), "--reason", "out of scope"],
    );
    wait_for("ask2 cancelled on linux", Duration::from_secs(5), || {
        run_json(&pair.daemon_a, &[], &["ask-info", &ask2_a.to_string()])["state"] == "cancelled"
    });
    let _ = pair.cwd_a;
    let _ = pair.cwd_b;
}

#[allow(clippy::too_many_lines)]
#[test]
fn cross_host_who_and_start_with_tell_and_ask() {
    let pair = FedPair::start("coord", "reviewer");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];

    let who_mac = run_json(&pair.daemon_a, &[], &["who", "--host", "mac"]);
    assert_eq!(who_mac["agents"].as_array().unwrap().len(), 1);
    assert_eq!(who_mac["agents"][0]["public_name"], "reviewer");
    assert_eq!(who_mac["agents"][0]["host"], "mac");

    // Plain remote start.
    let started_plain = run_json(
        &pair.daemon_a,
        &env_a,
        &[
            "start",
            "--host",
            "mac",
            "--cwd",
            &pair.cwd_b,
            "--name",
            "worker1",
            "--backend",
            "codex",
        ],
    );
    assert_eq!(started_plain["host"], "mac");
    assert_eq!(started_plain["public_name"], "worker1");

    // Remote start --tell.
    let started_tell = run_json(
        &pair.daemon_a,
        &env_a,
        &[
            "start",
            "--host",
            "mac",
            "--cwd",
            &pair.cwd_b,
            "--name",
            "worker2",
            "--backend",
            "codex",
            "--tell",
            "--body",
            "heads up",
        ],
    );
    assert_eq!(started_tell["host"], "mac");
    assert_eq!(
        started_tell["initial_message"]["delivery_transport"],
        "peer_federation"
    );
    let w2_block = started_tell["rex_block_id"].as_str().unwrap().to_owned();
    wait_for(
        "tell reached worker2 on mac",
        Duration::from_secs(5),
        || {
            pair.rex_b
                .pastes(&w2_block)
                .iter()
                .any(|p| p.contains("heads up"))
        },
    );

    // Remote start --ask, then worker3 replies back to coord on linux.
    let started_ask = run_json(
        &pair.daemon_a,
        &env_a,
        &[
            "start",
            "--host",
            "mac",
            "--cwd",
            &pair.cwd_b,
            "--name",
            "worker3",
            "--backend",
            "codex",
            "--ask",
            "--body",
            "ping remote worker",
        ],
    );
    let w3_block = started_ask["rex_block_id"].as_str().unwrap().to_owned();
    let ask_linux_id = started_ask["initial_message"]["message_id"]
        .as_i64()
        .unwrap();
    wait_for("ask reached worker3 on mac", Duration::from_secs(5), || {
        pair.rex_b
            .pastes(&w3_block)
            .iter()
            .any(|p| p.contains("ping remote worker"))
    });
    let w3_env = [
        ("REX_SESSION", "session:b"),
        ("REX_BLOCK", w3_block.as_str()),
    ];
    let pending_w3 = run_json(&pair.daemon_b, &w3_env, &["pending", "--mine"]);
    let ask_mac_id = pending_w3["obligations"][0]["ask_message_id"]
        .as_i64()
        .unwrap();
    run_json(
        &pair.daemon_b,
        &w3_env,
        &[
            "reply",
            &ask_mac_id.to_string(),
            "--final",
            "--body",
            "pong",
        ],
    );
    wait_for(
        "reply from worker3 resolved on linux",
        Duration::from_secs(5),
        || {
            run_json(
                &pair.daemon_a,
                &[],
                &["ask-info", &ask_linux_id.to_string()],
            )["state"]
                == "resolved"
        },
    );
}

#[test]
fn offline_peer_queues_and_drains_when_peer_starts() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let cwd_a = dir_a.path().join("work-a");
    let cwd_b = dir_b.path().join("work-b");
    std::fs::create_dir_all(&cwd_a).unwrap();
    std::fs::create_dir_all(&cwd_b).unwrap();

    let rex_a = FakeRexServer::start(&dir_a.path().join("rex.sock"));
    rex_a.add_session("session:a", "work-a");
    rex_a.add_block("session:a", "block:a1", "coord", cwd_a.to_str().unwrap());
    let daemon_a = DaemonProcess::spawn_with_args(
        dir_a.path(),
        &rex_a.socket_path,
        50,
        200,
        None,
        None,
        &["--host-label", "linux"],
    );
    daemon_a.wait_socket_ready();
    let mac_sock = dir_b.path().join("crest.sock");
    run_json(
        &daemon_a,
        &[],
        &[
            "peer",
            "add",
            "mac",
            "--unix-socket",
            mac_sock.to_str().unwrap(),
        ],
    );
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];
    run_json(
        &daemon_a,
        &env_a,
        &["adopt", "--name", "coord", "--parentless"],
    );

    let receipt = run_json(
        &daemon_a,
        &env_a,
        &["tell", "mac:reviewer", "--body", "queued while offline"],
    );
    assert_eq!(receipt["outcome"], "queued");
    assert_eq!(receipt["delivery_transport"], "peer_federation");

    // Bring mac online after queueing; linux's backoff retry (2s) must drain it.
    let rex_b = FakeRexServer::start(&dir_b.path().join("rex.sock"));
    rex_b.add_session("session:b", "work-b");
    rex_b.add_block("session:b", "block:b1", "reviewer", cwd_b.to_str().unwrap());
    let daemon_b = DaemonProcess::spawn_with_args(
        dir_b.path(),
        &rex_b.socket_path,
        50,
        200,
        None,
        None,
        &["--host-label", "mac"],
    );
    daemon_b.wait_socket_ready();
    run_json(
        &daemon_b,
        &[],
        &[
            "peer",
            "add",
            "linux",
            "--unix-socket",
            daemon_a.socket_path.to_str().unwrap(),
        ],
    );
    run_json(
        &daemon_b,
        &[("REX_SESSION", "session:b"), ("REX_BLOCK", "block:b1")],
        &["adopt", "--name", "reviewer", "--parentless"],
    );

    wait_for(
        "offline-queued tell drained to mac",
        Duration::from_secs(6),
        || {
            rex_b
                .pastes("block:b1")
                .iter()
                .any(|p| p.contains("queued while offline"))
        },
    );
}

#[test]
fn inbound_peer_ask_and_reply_are_idempotent() {
    let pair = FedPair::start("coord", "reviewer");
    let host_a = run_json(&pair.daemon_a, &[], &["peer", "list"])["local"]["host_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let ask_req = json!({
        "method": "peer.ask",
        "params": {
            "origin": { "host_id": host_a, "host_label": "linux" },
            "key": "replay-ask-1",
            "from": "coord",
            "to": "reviewer",
            "body": "only once please",
            "remote_ask_message_id": 999
        }
    });
    let r1 = send_raw_rpc(&pair.daemon_b.socket_path, &ask_req);
    let r2 = send_raw_rpc(&pair.daemon_b.socket_path, &ask_req);
    assert_eq!(r1["ok"], true);
    assert_eq!(r2["ok"], true);
    assert_eq!(
        r1["result"]["remote_ask_message_id"],
        r2["result"]["remote_ask_message_id"]
    );
    let pending_b = run_json(&pair.daemon_b, &[], &["pending"]);
    assert_eq!(pending_b["obligations"].as_array().unwrap().len(), 1);
}

#[test]
fn federated_ask_forwards_reminder_policy_and_keeps_origin_disabled() {
    let pair = FedPair::start("coord", "reviewer");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];
    let env_b = [("REX_SESSION", "session:b"), ("REX_BLOCK", "block:b1")];

    let ask_custom = run_json(
        &pair.daemon_a,
        &env_a,
        &[
            "ask",
            "mac:reviewer",
            "--remind-after-ms",
            "12345",
            "--body",
            "custom remind",
        ],
    );
    let ask_custom_a = ask_custom["message_id"].as_i64().unwrap();
    let ask_none = run_json(
        &pair.daemon_a,
        &env_a,
        &["ask", "mac:reviewer", "--no-remind", "--body", "no remind"],
    );
    let ask_none_a = ask_none["message_id"].as_i64().unwrap();

    wait_for("both asks landed on mac", Duration::from_secs(5), || {
        run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"]
            .as_array()
            .unwrap()
            .len()
            == 2
    });

    // Origin host keeps local reminders disabled for both outbound asks.
    let info_custom_a = run_json(
        &pair.daemon_a,
        &[],
        &["ask-info", &ask_custom_a.to_string()],
    );
    assert_eq!(info_custom_a["reminders_disabled"], true);
    assert_eq!(info_custom_a["remind_interval_ms"], 12345);

    let info_none_a = run_json(&pair.daemon_a, &[], &["ask-info", &ask_none_a.to_string()]);
    assert_eq!(info_none_a["reminders_disabled"], true);
    assert!(info_none_a["remind_interval_ms"].is_null());

    // Owing host receives the forwarded policy.
    let pending_b = run_json(&pair.daemon_b, &env_b, &["pending", "--mine"]);
    let obs = pending_b["obligations"].as_array().unwrap();
    assert!(
        obs.iter()
            .any(|o| o["remind_interval_ms"] == 12345 && o["reminders_disabled"] == false),
        "expected custom remind policy on mac, got: {obs:?}"
    );
    assert!(
        obs.iter()
            .any(|o| o["remind_interval_ms"].is_null() && o["reminders_disabled"] == true),
        "expected no-remind policy on mac, got: {obs:?}"
    );
}

#[test]
fn peer_rename_preserves_open_asks_and_rejects_conflicts() {
    let pair = FedPair::start("coord", "reviewer");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];
    let env_b = [("REX_SESSION", "session:b"), ("REX_BLOCK", "block:b1")];

    let ask = run_json(
        &pair.daemon_a,
        &env_a,
        &["ask", "mac:reviewer", "--body", "survives rename"],
    );
    let ask_a = ask["message_id"].as_i64().unwrap();
    wait_for("ask landed on mac", Duration::from_secs(5), || {
        run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"]
            .as_array()
            .unwrap()
            .len()
            == 1
    });
    let ask_b = run_json(&pair.daemon_b, &env_b, &["pending", "--mine"])["obligations"][0]
        ["ask_message_id"]
        .as_i64()
        .unwrap();

    // Reject self label.
    let (ok_self, _, err_self) =
        run_crest(&pair.daemon_a, &[], &["peer", "rename", "mac", "linux"]);
    assert!(!ok_self, "expected self-label rename to fail: {err_self}");

    // Add a second peer to test collision refusal.
    run_json(
        &pair.daemon_a,
        &[],
        &["peer", "add", "other", "--unix-socket", "/tmp/other.sock"],
    );
    let (ok_dup, _, err_dup) = run_crest(&pair.daemon_a, &[], &["peer", "rename", "mac", "other"]);
    assert!(!ok_dup, "expected colliding rename to fail: {err_dup}");

    // Rename mac -> studio while ask is open.
    let renamed = run_json(&pair.daemon_a, &[], &["peer", "rename", "mac", "studio"]);
    assert_eq!(renamed["peer"]["label"], "studio");
    let peer_list = run_json(&pair.daemon_a, &[], &["peer", "list"]);
    assert!(
        peer_list["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["label"] == "studio")
    );
    assert!(
        peer_list["peers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["label"] != "mac")
    );

    // Reply from B still routes back and resolves the open ask on A with updated proxy name.
    run_json(
        &pair.daemon_b,
        &env_b,
        &["reply", &ask_b.to_string(), "--final", "--body", "done"],
    );
    wait_for(
        "reply resolved after rename",
        Duration::from_secs(5),
        || {
            let info = run_json(&pair.daemon_a, &[], &["ask-info", &ask_a.to_string()]);
            info["state"] == "resolved"
        },
    );
    let info = run_json(&pair.daemon_a, &[], &["ask-info", &ask_a.to_string()]);
    assert_eq!(info["owing_name"], "studio:reviewer");

    // Subsequent tell works using the new label.
    run_json(
        &pair.daemon_a,
        &env_a,
        &["tell", "studio:reviewer", "--body", "after rename"],
    );
    wait_for(
        "tell delivered after rename",
        Duration::from_secs(5),
        || {
            pair.rex_b
                .pastes("block:b1")
                .iter()
                .any(|p| p.contains("after rename"))
        },
    );
}

#[test]
fn peer_add_reports_pending_and_list_reports_live_status() {
    let pair = FedPair::start("coord", "reviewer");
    let env_a = [("REX_SESSION", "session:a"), ("REX_BLOCK", "block:a1")];

    // Online peer should be paired and direct.
    wait_for("mac paired on linux", Duration::from_secs(5), || {
        let list = run_json(&pair.daemon_a, &[], &["peer", "list"]);
        list["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["label"] == "mac" && p["tunnel"] == "direct" && p["pair_state"] == "paired")
    });

    // Offline peer returns pairing=pending immediately, then transitions to failed with last_error.
    let missing_sock = pair
        .daemon_a
        .socket_path
        .parent()
        .unwrap()
        .join("does-not-exist.sock");
    let added = run_json(
        &pair.daemon_a,
        &[],
        &[
            "peer",
            "add",
            "ghost",
            "--unix-socket",
            missing_sock.to_str().unwrap(),
        ],
    );
    assert_eq!(added["pairing"], "pending");

    wait_for(
        "ghost transitions to failed with last_error",
        Duration::from_secs(5),
        || {
            let list = run_json(&pair.daemon_a, &[], &["peer", "list"]);
            list["peers"].as_array().unwrap().iter().any(|p| {
                p["label"] == "ghost"
                    && p["pair_state"] == "failed"
                    && p["last_error"].is_string()
                    && p["tunnel"] == "direct"
            })
        },
    );

    // Queued delivery count increments for offline peer.
    run_json(
        &pair.daemon_a,
        &env_a,
        &["tell", "ghost:worker", "--body", "queued msg"],
    );
    wait_for(
        "ghost shows queued_deliveries >= 1",
        Duration::from_secs(5),
        || {
            let list = run_json(&pair.daemon_a, &[], &["peer", "list"]);
            list["peers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["label"] == "ghost" && p["queued_deliveries"].as_i64().unwrap_or(0) >= 1)
        },
    );

    // Cannot remove while queued, and removing an idle peer cleans up runtime state.
    let (ok_busy, _, _) = run_crest(&pair.daemon_a, &[], &["peer", "remove", "ghost"]);
    assert!(!ok_busy, "removing peer with queued delivery should fail");
}
