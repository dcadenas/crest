mod support;

use std::env;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::tempdir;

use support::{DaemonProcess, run_crest};

fn find_rex_binary() -> Option<PathBuf> {
    if env::var("CREST_SKIP_REAL_REX").ok().as_deref() == Some("1") {
        return None;
    }
    if let Ok(explicit) = env::var("REX_BIN") {
        let p = PathBuf::from(explicit);
        if p.exists() {
            return Some(p);
        }
    }
    if let Ok(path_var) = env::var("PATH") {
        for dir in env::split_paths(&path_var) {
            let candidate = dir.join("rex");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    if let Ok(home) = env::var("HOME") {
        let candidate = PathBuf::from(home).join(".local/bin/rex");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    panic!(
        "rex binary not found; install via `curl -fsSL https://pkgs.superlogical.com/rex/install.sh | sh -s -- --user` or set CREST_SKIP_REAL_REX=1"
    );
}

struct RealRexServer {
    rex_bin: PathBuf,
    socket_path: PathBuf,
    server_arg: String,
    child: Child,
}

impl RealRexServer {
    fn start(dir: &Path, rex_bin: PathBuf) -> Self {
        let socket_path = dir.join("real-rex.sock");
        let state_dir = dir.join("real-rex-state");
        let server_arg = format!("unix://{}", socket_path.display());

        let child = Command::new(&rex_bin)
            .args(["server", "run", "--listen", &server_arg, "--state-dir"])
            .arg(&state_dir)
            .args(["--restore=false", "--config", "/dev/null"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn isolated rex server");

        let server = Self {
            rex_bin,
            socket_path,
            server_arg,
            child,
        };
        server.wait_ready();
        server
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let ok = Command::new(&self.rex_bin)
                .args([
                    "-S",
                    &self.server_arg,
                    "--autostart=false",
                    "api",
                    "call",
                    "server.status",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if ok {
                return;
            }
            thread::sleep(Duration::from_millis(25));
        }
        panic!("isolated rex server did not become ready");
    }

    fn rex(&self, args: &[&str]) -> String {
        let out = Command::new(&self.rex_bin)
            .args(["-S", &self.server_arg, "--autostart=false"])
            .args(args)
            .output()
            .expect("run rex cli");
        assert!(
            out.status.success(),
            "rex {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn new_shell_session(&self, label: &str) -> (String, String) {
        self.new_session(label, &["/bin/sh", "-i"])
    }

    fn new_session(&self, label: &str, program: &[&str]) -> (String, String) {
        let raw = self.rex(&[&["new", label, "--json", "--"][..], program].concat());
        let v: Value = serde_json::from_str(&raw).expect("rex new json");
        let sess = v["session_id"].as_str().expect("session_id").to_string();
        let blk = v["initial_windows"][0]["block_ids"][0]
            .as_str()
            .expect("block_id")
            .to_string();
        (sess, blk)
    }

    fn list_blocks(&self, session_id: &str) -> Vec<Value> {
        let payload = json!({ "session_id": session_id }).to_string();
        let raw = self.rex(&["api", "call", "session.list_blocks", &payload]);
        let v: Value = serde_json::from_str(&raw).expect("list_blocks json");
        v["blocks"].as_array().cloned().unwrap_or_default()
    }

    fn program_status(&self, session_id: &str, block_id: &str) -> Value {
        let payload = json!({
            "session_id": session_id,
            "block_id": block_id,
            "method": "program_status",
            "args": {}
        })
        .to_string();
        let raw = self.rex(&["api", "call", "block.method", &payload]);
        serde_json::from_str(&raw).expect("program_status json")
    }

    fn capture(&self, session_id: &str, block_id: &str) -> String {
        self.rex(&["capture", "-s", session_id, "-b", block_id, "--trim"])
    }

    fn send_line(&self, session_id: &str, block_id: &str, line: &str) {
        let paste_payload = json!({
            "session_id": session_id,
            "block_id": block_id,
            "event": { "type": "paste", "payload": { "text": line } }
        })
        .to_string();
        let _ = self.rex(&["api", "call", "block.event", &paste_payload]);

        let key_payload = json!({
            "session_id": session_id,
            "block_id": block_id,
            "event": {
                "type": "key",
                "payload": {
                    "key": "enter",
                    "mods": "",
                    "consumed_mods": "",
                    "text": "\r",
                    "unshifted_codepoint": 13,
                    "composing": false,
                    "action": "press"
                }
            }
        })
        .to_string();
        let _ = self.rex(&["api", "call", "block.event", &key_payload]);
    }
}

impl Drop for RealRexServer {
    fn drop(&mut self) {
        let _ = Command::new(&self.rex_bin)
            .args([
                "-S",
                &self.server_arg,
                "--autostart=false",
                "server",
                "stop",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn run_json(daemon: &DaemonProcess, envs: &[(&str, &str)], args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(daemon, envs, args);
    assert!(ok, "crest {args:?} failed: {err}");
    serde_json::from_str(&out).expect("crest json")
}

#[test]
fn real_rex_operator_adopts_an_existing_block_without_becoming_its_sender() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().expect("tempdir");
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (sid, bid) = rex.new_session("review", &["/bin/cat"]);
    let daemon = DaemonProcess::spawn(dir.path(), &rex.socket_path, 40, 150, None, None);
    daemon.wait_socket_ready();
    let seat = ["--rex-session", &sid, "--rex-block", &bid];
    let adopted = run_json(
        &daemon,
        &[],
        &[
            "adopt",
            "--rex-session",
            &sid,
            "--rex-block",
            &bid,
            "--name",
            "review",
            "--backend",
            "custom",
            "--parentless",
        ],
    );
    let binding = run_json(&daemon, &[], &["who", "--rex-block", &bid]);
    assert_eq!(binding["agent_id"], adopted["agent_id"], "{binding}");
    assert_eq!(adopted["backend_kind"], "custom");
    let blocks = rex.list_blocks(&sid);
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["block_id"], bid);
    assert_eq!(blocks[0]["label"], "review");
    let inside = run_json(&daemon, &[("REX_BLOCK", &bid)], &["whoami"]);
    assert_eq!(inside["agent_id"], adopted["agent_id"]);
    assert_eq!(inside["public_name"], "review");
    let caller = run_json(&daemon, &[], &[&seat[..], &["whoami"]].concat());
    assert_eq!(caller["agent_id"], inside["agent_id"]);
    // The operator's own CLI still has no ambient sender.
    assert!(!run_crest(&daemon, &[], &["whoami"]).0);
    let receipt = run_json(
        &daemon,
        &[],
        &[
            "tell",
            "review",
            "--from-operator",
            "--body",
            "external adoption test",
        ],
    );
    assert_eq!(receipt["outcome"], "accepted");
    for _ in 0..40 {
        if rex.capture(&sid, &bid).contains("external adoption test") {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("operator message was not visible in the adopted block");
}

#[test]
fn real_rex_adopt_start_ask_reply_and_retire() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().expect("tempdir");
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (sess, coord_blk) = rex.new_shell_session("main");

    let daemon = DaemonProcess::spawn(dir.path(), &rex.socket_path, 40, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", sess.as_str()),
        ("REX_BLOCK", coord_blk.as_str()),
    ];
    let adopted = run_json(&daemon, &coord_env, &["adopt", "--name", "coordinator"]);
    assert_eq!(adopted["public_name"], "coordinator");

    let blocks = rex.list_blocks(&sess);
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["label"], "coordinator");

    let cwd_str = dir.path().to_string_lossy().into_owned();
    let started = run_json(
        &daemon,
        &coord_env,
        &[
            "start",
            "--name",
            "worker",
            "--cwd",
            &cwd_str,
            "--backend",
            "sh",
            "--arg",
            "-i",
        ],
    );
    let worker_blk = started["rex_block_id"]
        .as_str()
        .expect("worker block")
        .to_string();
    assert_eq!(rex.list_blocks(&sess).len(), 2);
    let who = run_json(&daemon, &[], &["who"]);
    assert_eq!(who["agents"].as_array().expect("arr").len(), 2);

    let ask = run_json(
        &daemon,
        &coord_env,
        &["ask", "worker", "--body", "hello real rex", "--no-remind"],
    );
    assert_eq!(ask["outcome"], "accepted");
    let ask_id_str = ask["message_id"].as_i64().expect("id").to_string();

    let mut worker_screen = String::new();
    for _ in 0..40 {
        worker_screen = rex.capture(&sess, &worker_blk);
        if worker_screen.contains("hello real rex") {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        worker_screen.contains("<crest from=coordinator")
            && worker_screen.contains("hello real rex"),
        "real rex capture did not show envelope: {worker_screen:?}"
    );

    let worker_env = [
        ("REX_SESSION", sess.as_str()),
        ("REX_BLOCK", worker_blk.as_str()),
    ];
    let replied = run_json(
        &daemon,
        &worker_env,
        &[
            "reply",
            &ask_id_str,
            "--final",
            "--body",
            "ack from real rex",
        ],
    );
    assert_eq!(replied["obligation_state"], "resolved");

    let mut coord_screen = String::new();
    for _ in 0..40 {
        coord_screen = rex.capture(&sess, &coord_blk);
        if coord_screen.contains("ack from real rex") {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        coord_screen.contains("<crest from=worker") && coord_screen.contains("ack from real rex"),
        "coordinator capture did not show reply: {coord_screen:?}"
    );

    let _retired = run_json(&daemon, &[], &["retire", "worker", "--close-block"]);
    let remaining = rex.list_blocks(&sess);
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["block_id"], coord_blk);
}

#[test]
fn real_rex_placement_and_soft_retire() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().expect("tempdir");
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (sess, coord_blk) = rex.new_shell_session("main");

    let daemon = DaemonProcess::spawn(dir.path(), &rex.socket_path, 40, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", sess.as_str()),
        ("REX_BLOCK", coord_blk.as_str()),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coordinator"]);

    let cwd_str = dir.path().to_string_lossy().into_owned();
    let vsplit = run_json(
        &daemon,
        &coord_env,
        &[
            "start",
            "--name",
            "vworker",
            "--cwd",
            &cwd_str,
            "--backend",
            "sh",
            "--placement",
            "split",
            "--split-direction",
            "vertical",
            "--arg",
            "-i",
        ],
    );
    let v_blk = vsplit["rex_block_id"].as_str().expect("v_blk").to_string();
    assert_eq!(rex.list_blocks(&sess).len(), 2);

    let soft_ret = run_json(&daemon, &[], &["retire", "vworker"]);
    assert_eq!(soft_ret["state"], "retired");
    assert_eq!(soft_ret["closed_block"], false);
    assert_eq!(rex.list_blocks(&sess).len(), 2);

    let win = run_json(
        &daemon,
        &coord_env,
        &[
            "start",
            "--name",
            "winworker",
            "--cwd",
            &cwd_str,
            "--backend",
            "sh",
            "--placement",
            "window",
            "--window-label",
            "extra",
            "--arg",
            "-i",
        ],
    );
    let w_blk = win["rex_block_id"].as_str().expect("w_blk").to_string();
    assert_eq!(rex.list_blocks(&sess).len(), 3);
    assert!(
        rex.list_blocks(&sess)
            .iter()
            .any(|b| b["block_id"] == v_blk)
    );
    assert!(
        rex.list_blocks(&sess)
            .iter()
            .any(|b| b["block_id"] == w_blk)
    );
    let _ = run_json(&daemon, &[], &["retire", "winworker", "--close-block"]);
    assert_eq!(rex.list_blocks(&sess).len(), 2);
}

#[test]
fn real_rex_osc_7501_blocked_modal_holds_and_drains() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().expect("tempdir");
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (sess, coord_blk) = rex.new_shell_session("main");

    let daemon = DaemonProcess::spawn(dir.path(), &rex.socket_path, 60_000, 150, None, None);
    daemon.wait_socket_ready();

    let coord_env = [
        ("REX_SESSION", sess.as_str()),
        ("REX_BLOCK", coord_blk.as_str()),
    ];
    let _ = run_json(&daemon, &coord_env, &["adopt", "--name", "coordinator"]);

    let cwd_str = dir.path().to_string_lossy().into_owned();
    let started = run_json(
        &daemon,
        &coord_env,
        &[
            "start",
            "--name",
            "worker",
            "--cwd",
            &cwd_str,
            "--backend",
            "sh",
            "--arg",
            "-i",
        ],
    );
    let worker_blk = started["rex_block_id"]
        .as_str()
        .expect("worker block")
        .to_string();

    // Wait for sh -i to print its initial prompt before typing OSC 7501 printf.
    for _ in 0..40 {
        if !rex.capture(&sess, &worker_blk).trim().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    rex.send_line(
        &sess,
        &worker_blk,
        r"printf '\033]7501;state=blocked:kind=permission:app=claude\033\\'",
    );

    let mut is_blocked = false;
    for _ in 0..40 {
        let status = rex.program_status(&sess, &worker_blk);
        if status["records"][0]["state"] == "blocked" {
            is_blocked = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(is_blocked, "real rex did not observe OSC 7501 blocked");
    // Let launch events settle. The 60s periodic timer cannot drain this
    // request before the test deadline.
    thread::sleep(Duration::from_millis(450));

    let tell = run_json(
        &daemon,
        &coord_env,
        &["tell", "worker", "--body", "MODAL_SAFE_PAYLOAD"],
    );
    assert_eq!(tell["outcome"], "queued");
    assert_eq!(tell["hold_reason"], "interactive_blocked");
    assert!(
        !rex.capture(&sess, &worker_blk)
            .contains("MODAL_SAFE_PAYLOAD"),
        "blocked real rex pane must not receive queued prompt"
    );

    rex.send_line(
        &sess,
        &worker_blk,
        r"printf '\033]7501;state=idle:app=claude\033\\'",
    );

    let mut drained = false;
    for _ in 0..60 {
        let screen = rex.capture(&sess, &worker_blk);
        if screen.contains("MODAL_SAFE_PAYLOAD") && screen.contains("<crest from=coordinator") {
            drained = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        drained,
        "queued prompt did not drain into real rex after returning to idle: {:?}",
        rex.capture(&sess, &worker_blk)
    );
}

#[test]
fn real_rex_passes_launch_variables_literally() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().unwrap();
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (sess, _) = rex.new_shell_session("main");
    let daemon = DaemonProcess::spawn(dir.path(), &rex.socket_path, 40, 150, None, None);
    daemon.wait_socket_ready();
    let started = run_json(
        &daemon,
        &[],
        &[
            "start",
            "--name",
            "worker",
            "--backend",
            "fixture-unavailable-on-path",
            "--executable",
            "/bin/sh",
            "--env",
            "CREST_TEST_MARKER=quoted value=$HOME",
            "--arg",
            "-i",
        ],
    );
    let worker_blk = started["rex_block_id"].as_str().unwrap();
    rex.send_line(
        &sess,
        worker_blk,
        r#"printf 'probe:<%s>\n' "$CREST_TEST_MARKER""#,
    );
    for _ in 0..40 {
        if rex
            .capture(&sess, worker_blk)
            .contains("probe:<quoted value=$HOME>")
        {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        rex.capture(&sess, worker_blk)
            .contains("probe:<quoted value=$HOME>")
    );
}

#[test]
fn real_rex_auto_registers_a_direct_program_or_shell_exec_without_native_hooks() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().unwrap();
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (sid, shell) = rex.new_shell_session("team");
    rex.rex(&[
        "api",
        "call",
        "session.set_block_label",
        &json!({
            "session_id": sid, "block_id": shell, "label": "reader"
        })
        .to_string(),
    ]);
    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex.socket_path,
        50,
        150,
        None,
        None,
        &["--auto-adopt-session", &sid],
    );
    daemon.wait_socket_ready();
    assert_eq!(run_json(&daemon, &[], &["who"])["agents"], json!([]));
    let out = rex.rex(&[
        "run",
        "--session",
        &sid,
        "--label",
        "peer",
        "--shell=none",
        "--focus=false",
        "--json",
        "--",
        "/bin/cat",
    ]);
    let peer = serde_json::from_str::<Value>(&out).unwrap()["block_ids"][0]
        .as_str()
        .unwrap()
        .to_string();

    // Replace the shell. A temporary child of an interactive shell must
    // never turn that shell into a permanent delivery target.
    rex.send_line(&sid, &shell, "exec /bin/cat");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let agents = run_json(&daemon, &[], &["who"]);
        if agents["agents"].as_array().unwrap().len() == 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "did not recognize both direct clients: {agents}"
        );
        thread::sleep(Duration::from_millis(50));
    }
    for (id, name) in [(&shell, "reader"), (&peer, "peer")] {
        let mine = run_json(&daemon, &[("REX_BLOCK", id)], &["whoami"]);
        assert_eq!(mine["public_name"], name);
        assert_eq!(mine["backend_kind"], "cat");
        assert_eq!(mine["native_session_id"], Value::Null);
    }
    let delivered = run_json(
        &daemon,
        &[("REX_BLOCK", &shell)],
        &["tell", "peer", "--body", "one update"],
    );
    assert_eq!(delivered["outcome"], "accepted");
    assert_eq!(rex.list_blocks(&sid).len(), 2);
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if rex.capture(&sid, &peer).contains("<crest from=reader ") {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("expected message from the automatically registered reader");
}

fn wait_for_binding(db: &rusqlite::Connection, block: &str, session: &str, state: &str) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let id: Option<i64> = db
            .query_row(
                "SELECT MAX(i.id) FROM incarnations i
             WHERE i.rex_session_id=?1 AND i.rex_block_id=?2 AND i.state=?3",
                [session, block, state],
                |r| r.get(0),
            )
            .unwrap();
        if let Some(id) = id {
            return id;
        }
        assert!(
            Instant::now() < deadline,
            "no event-driven {state} binding in {session}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// No Crest query during the wait. "who" would itself request a scan and hide
/// a broken subscription. The watchdog is deliberately much slower than this test.
#[test]
fn real_rex_events_register_relocate_and_retire_without_an_inspection_request() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().unwrap();
    let rex = RealRexServer::start(dir.path(), rex_bin);
    let (a, _) = rex.new_shell_session("team");
    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex.socket_path,
        60_000,
        100,
        None,
        None,
        &["--auto-adopt-session", &a],
    );
    daemon.wait_socket_ready();
    let db = rusqlite::Connection::open_with_flags(
        &daemon.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    // Keep an inventory whose bootstrap predates a new session. A transfer
    // into the new session cannot be reconciled using the original listing.
    let mut observer = crest::rex::RexClient::new(&rex.socket_path, Duration::from_secs(3))
        .connect()
        .unwrap();
    let (b, _) = rex.new_shell_session("elsewhere");
    let raw = rex.rex(&[
        "run",
        "--session",
        &a,
        "--shell=none",
        "--focus=false",
        "--json",
        "--",
        "/bin/cat",
    ]);
    let created: Value = serde_json::from_str(&raw).unwrap();
    let bid = created["block_ids"][0].as_str().unwrap();
    let window = created["window_id"].as_str().unwrap();
    // Allow startup and creation notifications to settle before the label changes.
    thread::sleep(Duration::from_millis(450));
    let wait = |session, state| wait_for_binding(&db, bid, session, state);
    rex.rex(&[
        "api",
        "call",
        "session.set_block_label",
        &json!({
            "session_id":a,"block_id":bid,"label":"direct"
        })
        .to_string(),
    ]);
    let inc = wait(&a, "ready");
    rex.rex(&[
        "api",
        "call",
        "session.transfer_window",
        &json!({
            "session_id":a,"to_session_id":b,"window_id":window,"focus":false
        })
        .to_string(),
    ]);
    assert_eq!(inc, wait(&b, "ready"));
    let inventory = observer.snapshot().unwrap();
    assert!(inventory.find_block(&b, bid).is_some());
    assert!(inventory.find_block(&a, bid).is_none());
    let receipt = run_json(
        &daemon,
        &[],
        &[
            "tell",
            "direct",
            "--from-operator",
            "--body",
            "after transfer",
        ],
    );
    assert_eq!(receipt["outcome"], "accepted");
    assert!(rex.capture(&b, bid).contains("after transfer"));
    rex.rex(&[
        "api",
        "call",
        "block.close",
        &json!({"session_id":b,"block_id":bid}).to_string(),
    ]);
    assert_eq!(inc, wait(&b, "lost"));
}

/// Restart only this test's server. No periodic snapshot or client query can
/// hide a watcher that permanently lost its subscription on disconnect.
#[test]
fn real_rex_reconnect_refreshes_a_quiet_server_after_restart() {
    let Some(rex_bin) = find_rex_binary() else {
        return;
    };
    let dir = tempdir().unwrap();
    let rex = RealRexServer::start(dir.path(), rex_bin.clone());
    let (sid, bid) = rex.new_session("before", &["/bin/cat"]);
    let daemon = DaemonProcess::spawn(dir.path(), &rex.socket_path, 60_000, 100, None, None);
    daemon.wait_socket_ready();
    let bound = run_json(
        &daemon,
        &[],
        &[
            "adopt",
            "--rex-session",
            &sid,
            "--rex-block",
            &bid,
            "--name",
            "previous",
        ],
    );
    let inc = bound["incarnation_id"].as_i64().unwrap();
    let before = run_json(&daemon, &[], &["report", "--live"]);
    assert_eq!(before["rex_api_revision"], 37);
    let db = rusqlite::Connection::open_with_flags(
        &daemon.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    thread::sleep(Duration::from_millis(350));
    assert_eq!(inc, wait_for_binding(&db, &bid, &sid, "ready"));
    drop(rex);
    let _replacement = RealRexServer::start(dir.path(), rex_bin);
    assert_eq!(inc, wait_for_binding(&db, &bid, &sid, "lost"));
    let after = run_json(&daemon, &[], &["report", "--live"]);
    assert_eq!(after["rex_observed"], true);
    assert_ne!(before["rex_instance_id"], after["rex_instance_id"]);
}
