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

fn shell_hosted_agent(fg_pid: i64, fg_name: &str, cwd: &str, app: Option<&str>) -> Value {
    let mut val = json!({
        "child": {"pid": 100, "name": "login"},
        "foreground": {"pid": fg_pid, "name": fg_name, "cwd": cwd},
        "ancestors": [
            {"pid": 101, "name": "fish", "cwd": cwd},
            {"pid": 100, "name": "login"}
        ],
        "last_exit": null
    });
    if let Some(app_name) = app {
        val["osc"] = json!(app_name);
    }
    val
}

#[test]
#[allow(clippy::too_many_lines)]
fn known_agents_auto_adopt_shell_hosted_harnesses_with_cwd_names_and_exclusions() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    let scratch = "session:scratch";
    let pilot = "session:pilot";
    rex.add_session(scratch, "scratch");
    rex.add_session(pilot, "pilot");

    // 1. Default-labeled `agy` inside login -> fish -> agy gets cwd-derived name + Rex label.
    rex.add_block(
        scratch,
        "block:agy1",
        "shell",
        "/Users/daniel/code/divine-agents",
    );
    rex.set_reply(
        "block:agy1",
        "process",
        Some(shell_hosted_agent(
            65391,
            "/Users/daniel/.local/bin/agy",
            "/Users/daniel/code/divine-agents",
            None,
        )),
    );
    rex.set_reply(
        "block:agy1",
        "program_status",
        Some(json!({"records":[{"app":"antigravity","state":"idle"}]})),
    );

    // 2. Second pane in same dir gets a single block-ID suffix.
    rex.add_block(
        scratch,
        "block:agy2",
        "shell",
        "/Users/daniel/code/divine-agents",
    );
    rex.set_window_label("window:block:agy2", "My Workspace");
    rex.set_reply(
        "block:agy2",
        "process",
        Some(shell_hosted_agent(
            65392,
            "agy",
            "/Users/daniel/code/divine-agents",
            None,
        )),
    );
    rex.set_reply("block:agy2", "program_status", Some(json!({"records":[]})));

    // 3. Plain interactive tool (`vim`) or bare `fish` on default label is NOT auto-adopted.
    rex.add_block(
        scratch,
        "block:vim",
        "shell",
        "/Users/daniel/code/divine-agents",
    );
    rex.set_reply(
        "block:vim",
        "process",
        Some(shell_hosted_agent(
            65400,
            "vim",
            "/Users/daniel/code/divine-agents",
            None,
        )),
    );
    rex.set_reply("block:vim", "program_status", Some(json!({"records":[]})));

    // 4. Excluded supervisor session (`pilot`) is NOT auto-adopted even if running `codex`.
    rex.add_block(
        pilot,
        "block:pilot",
        "shell",
        "/Users/daniel/code/work-pilot",
    );
    rex.set_reply(
        "block:pilot",
        "process",
        Some(shell_hosted_agent(
            65500,
            "codex",
            "/Users/daniel/code/work-pilot",
            None,
        )),
    );
    rex.set_reply("block:pilot", "program_status", Some(json!({"records":[]})));

    // 5. Subdirectory inside a git repo uses dir name for both Crest alias and single-pane Rex window label.
    let repo_sub = dir.path().join("cool-repo").join("packages").join("web");
    std::fs::create_dir_all(dir.path().join("cool-repo").join(".git")).unwrap();
    std::fs::create_dir_all(&repo_sub).unwrap();
    let repo_sub_str = repo_sub.to_str().unwrap();
    rex.add_block(scratch, "block:repo_sub", "shell", repo_sub_str);
    rex.set_reply(
        "block:repo_sub",
        "process",
        Some(shell_hosted_agent(65393, "agy", repo_sub_str, None)),
    );
    rex.set_reply(
        "block:repo_sub",
        "program_status",
        Some(json!({"records":[{"app":"antigravity","state":"idle"}]})),
    );

    let enabled = DaemonProcess::spawn_with_args(
        dir.path(),
        &dir.path().join("rex.sock"),
        50,
        150,
        None,
        None,
        &["--exclude-auto-adopt-session", pilot],
    );
    enabled.wait_socket_ready();

    let report = crest(&enabled, None, &["report", "--live"]);
    assert_eq!(report["auto_adopt_excluded_sessions"], json!([pilot]));
    assert_eq!(report["agents"].as_array().unwrap().len(), 3, "{report}");

    let first = crest(&enabled, Some("block:agy1"), &["whoami"]);
    assert_eq!(first["public_name"], "divine-agents");
    assert_eq!(first["backend_kind"], "agy");
    assert_eq!(first["bound_foreground_pid"], 65391);
    assert_eq!(
        rex.block_label("block:agy1").as_deref(),
        Some("divine-agents")
    );
    assert_eq!(
        rex.window_label("window:block:agy1").as_deref(),
        Some("divine-agents")
    );

    let second = crest(&enabled, Some("block:agy2"), &["whoami"]);
    assert_eq!(second["public_name"], "divine-agents-bagy2");
    assert_eq!(
        rex.block_label("block:agy2").as_deref(),
        Some("divine-agents-bagy2")
    );
    assert_eq!(
        rex.window_label("window:block:agy2").as_deref(),
        Some("My Workspace")
    );

    let third = crest(&enabled, Some("block:repo_sub"), &["whoami"]);
    assert_eq!(third["public_name"], "web");
    assert_eq!(rex.block_label("block:repo_sub").as_deref(), Some("web"));
    assert_eq!(
        rex.window_label("window:block:repo_sub").as_deref(),
        Some("web")
    );

    // Turn-1 agy PreInvocation hook binds native_session_id immediately.
    let uuid = "d5dfcc82-63fe-4c46-9c1f-8edd0e6ce50a";
    let payload = json!({
        "hookEventName": "PreInvocation",
        "invocationNum": 0,
        "conversationId": uuid,
        "rootConversationId": uuid,
    });
    let (ok, out, err) = {
        use std::io::Write;
        use std::process::{Command, Stdio};
        let mut child = Command::new(env!("CARGO_BIN_EXE_crest"))
            .arg("--socket")
            .arg(&enabled.socket_path)
            .env("CREST_RECEIPT_PATH", &enabled.receipt_path)
            .env_remove("CREST_EXPECT_DATABASE")
            .env_remove("CREST_INCARNATION_ID")
            .env_remove("CREST_AGENT_ID")
            .env_remove("REX_SESSION")
            .env("REX_BLOCK", "block:agy1")
            .args(["session-report", "--hook", "agy"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn hook");
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(payload.to_string().as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    assert!(ok, "agy hook failed: {err}");
    assert_eq!(out.trim(), "{}");
    let after_hook = crest(&enabled, Some("block:agy1"), &["whoami"]);
    assert_eq!(after_hook["native_session_id"], uuid);

    // Excluded session and plain vim were never touched.
    assert_eq!(rex.block_label("block:vim").as_deref(), Some("shell"));
    assert_eq!(rex.block_label("block:pilot").as_deref(), Some("shell"));
}

#[test]
#[allow(clippy::too_many_lines)]
fn shell_hosted_agent_holds_when_child_busy_and_blocks_input_on_shell_fallback() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "scratch");
    rex.add_block(SCOPE, "block:agent", "shell", "/work/app");
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(500, "agy", "/work/app", None)),
    );
    rex.set_reply(
        "block:agent",
        "program_status",
        Some(json!({"records":[{"app":"antigravity","state":"idle"}]})),
    );
    // Keep a second shell-hosted agent to verify `clear` also refuses after shell fallback.
    rex.add_block(SCOPE, "block:agent2", "shell", "/work/app2");
    rex.set_reply(
        "block:agent2",
        "process",
        Some(shell_hosted_agent(501, "agy", "/work/app2", None)),
    );
    rex.set_reply(
        "block:agent2",
        "program_status",
        Some(json!({"records":[{"app":"antigravity","state":"idle"}]})),
    );
    // Keep a second direct peer to verify clear/tell behavior from outside.
    terminal(&rex, SCOPE, "block:peer", "peer", direct("codex"));

    let enabled = DaemonProcess::spawn(
        dir.path(),
        &dir.path().join("rex.sock"),
        50,
        150,
        None,
        None,
    );
    enabled.wait_socket_ready();
    let agent = crest(&enabled, Some("block:agent"), &["whoami"]);
    assert_eq!(agent["public_name"], "app");
    assert_eq!(agent["bound_foreground_pid"], 500);

    // 1. Temporary foreground child (cargo under agy pid 500) holds delivery as foreground_busy.
    rex.set_reply(
        "block:agent",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "login"},
            "foreground": {"pid": 900, "name": "cargo", "cwd": "/work/app"},
            "ancestors": [
                {"pid": 500, "name": "agy", "cwd": "/work/app"},
                {"pid": 101, "name": "fish", "cwd": "/work/app"},
                {"pid": 100, "name": "login"}
            ],
            "last_exit": null
        })),
    );
    let held = crest(
        &enabled,
        Some("block:peer"),
        &["tell", "app", "--body", "wait for child"],
    );
    assert_eq!(held["outcome"], "queued");
    assert_eq!(held["hold_reason"], "foreground_busy");
    assert_eq!(rex.pastes("block:agent").len(), 0);

    // 2. When agy regains foreground, the held delivery drains automatically.
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(500, "agy", "/work/app", None)),
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline && rex.pastes("block:agent").is_empty() {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(rex.pastes("block:agent").len(), 1);

    // 3. Quit agy back to fish (even with stale OSC status!). Pre-delivery guard MUST fail closed
    //    and mark incarnation lost with ZERO bytes written into fish.
    rex.set_reply(
        "block:agent",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "login"},
            "foreground": {"pid": 101, "name": "fish", "cwd": "/work/app"},
            "ancestors": [{"pid": 100, "name": "login"}],
            "last_exit": null
        })),
    );
    let (ok_tell, out_tell, err_tell) = run_crest(
        &enabled,
        &[("REX_BLOCK", "block:peer")],
        &["tell", "app", "--body", "rm -rf /"],
    );
    if ok_tell {
        let receipt: Value = serde_json::from_str(&out_tell).unwrap();
        assert_eq!(receipt["outcome"], "failed", "{receipt}");
    } else {
        assert_ne!(err_tell, "");
    }
    assert_eq!(rex.pastes("block:agent").len(), 1);
    let after = crest(&enabled, None, &["who", "app", "--all"]);
    assert_eq!(after["agents"][0]["incarnation_state"], "lost");
    let (ok_followup, _, _) = run_crest(
        &enabled,
        &[("REX_BLOCK", "block:peer")],
        &["tell", "app", "--body", "rm -rf / again"],
    );
    assert!(!ok_followup, "subsequent tell must reject lost target");

    // 4. `crest clear` must also fail closed with zero pastes after shell fallback.
    rex.set_reply(
        "block:agent2",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "login"},
            "foreground": {"pid": 101, "name": "fish", "cwd": "/work/app2"},
            "ancestors": [{"pid": 100, "name": "login"}],
            "last_exit": null
        })),
    );
    let (ok_clear, _, err_clear) =
        run_crest(&enabled, &[("REX_BLOCK", "block:peer")], &["clear", "app2"]);
    assert!(!ok_clear, "must not clear into shell: {err_clear}");
    assert_eq!(rex.pastes("block:agent2").len(), 0);
    let after2 = crest(&enabled, None, &["who", "app2", "--all"]);
    assert_eq!(after2["agents"][0]["incarnation_state"], "lost");
}

#[test]
fn shell_hosted_agent_readopts_on_same_seat_and_dir_only() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    rex.add_session(SCOPE, "scratch");
    rex.add_block(SCOPE, "block:agent", "shell", "/work/app");
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(500, "agy", "/work/app", None)),
    );
    rex.set_reply(
        "block:agent",
        "program_status",
        Some(json!({"records":[{"app":"antigravity","state":"idle"}]})),
    );

    let enabled = DaemonProcess::spawn(
        dir.path(),
        &dir.path().join("rex.sock"),
        50,
        150,
        None,
        None,
    );
    enabled.wait_socket_ready();
    let first = crest(&enabled, Some("block:agent"), &["whoami"]);
    assert_eq!(first["public_name"], "app");
    assert_eq!(first["bound_foreground_pid"], 500);

    // 1. Quit back to fish -> incarnation becomes lost.
    rex.set_reply(
        "block:agent",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "login"},
            "foreground": {"pid": 101, "name": "fish", "cwd": "/work/app"},
            "ancestors": [{"pid": 100, "name": "login"}],
            "last_exit": null
        })),
    );
    let lost = crest(&enabled, None, &["who", "app", "--all"]);
    assert_eq!(lost["agents"][0]["incarnation_state"], "lost");

    // 2. Re-launch agy in the SAME seat and SAME directory -> automatically continues agent_id
    //    with a new incarnation_id and repairs a default window label.
    rex.set_window_label("window:block:agent", "Window 1");
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(600, "agy", "/work/app", None)),
    );
    let second = crest(&enabled, Some("block:agent"), &["whoami"]);
    assert_eq!(second["agent_id"], first["agent_id"]);
    assert_ne!(second["incarnation_id"], first["incarnation_id"]);
    assert_eq!(second["public_name"], "app");
    assert_eq!(second["bound_foreground_pid"], 600);
    let win_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < win_deadline
        && rex.window_label("window:block:agent").as_deref() != Some("app")
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        rex.window_label("window:block:agent").as_deref(),
        Some("app")
    );

    // 3. Exit again, cd to a DIFFERENT directory and launch agy -> must NOT auto-readopt.
    rex.set_reply(
        "block:agent",
        "process",
        Some(json!({
            "child": {"pid": 100, "name": "login"},
            "foreground": {"pid": 101, "name": "fish", "cwd": "/work/other"},
            "ancestors": [{"pid": 100, "name": "login"}],
            "last_exit": null
        })),
    );
    assert_eq!(
        crest(&enabled, None, &["who", "app", "--all"])["agents"][0]["incarnation_state"],
        "lost"
    );
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(700, "agy", "/work/other", None)),
    );
    assert!(!run_crest(&enabled, &[("REX_BLOCK", "block:agent")], &["whoami"]).0);
    assert_eq!(
        crest(&enabled, None, &["who", "app", "--all"])["agents"][0]["incarnation_state"],
        "lost"
    );

    // 4. Explicit `crest retire` must never be automatically reversed on relaunch.
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(800, "agy", "/work/app", None)),
    );
    let third = crest(&enabled, Some("block:agent"), &["whoami"]);
    assert_eq!(third["bound_foreground_pid"], 800);
    crest(&enabled, None, &["retire", "app"]);
    rex.set_reply(
        "block:agent",
        "process",
        Some(shell_hosted_agent(900, "agy", "/work/app", None)),
    );
    assert_eq!(crest(&enabled, None, &["who"])["agents"], json!([]));
}

#[test]
fn rename_syncs_crest_owned_or_legacy_single_pane_window_labels_only() {
    let dir = tempdir().unwrap();
    let rex = FakeRexServer::start(&dir.path().join("rex.sock"));
    let sess = "session:rename-win";
    rex.add_session(sess, "rename-win");
    let repo_dir = dir.path().join("demo-repo");
    std::fs::create_dir_all(repo_dir.join(".git")).unwrap();
    let cwd = repo_dir.to_str().unwrap();

    let agy_proc = json!({
        "child": {"pid": 41, "name": "agy", "cwd": cwd},
        "foreground": {"pid": 41, "name": "agy", "cwd": cwd},
        "last_exit": null
    });

    // 1. Window carrying the agent's current public alias.
    rex.add_block(sess, "block:alias_win", "alias-one", cwd);
    rex.set_window_label("window:block:alias_win", "alias-one");
    rex.set_reply(
        "block:alias_win",
        "program_status",
        Some(json!({"records":[]})),
    );
    rex.set_reply("block:alias_win", "process", Some(agy_proc.clone()));

    // 2. Window carrying a legacy repo/dir label from an older Crest version.
    rex.add_block(sess, "block:legacy_win", "alias-two", cwd);
    rex.set_window_label("window:block:legacy_win", "demo-repo");
    rex.set_reply(
        "block:legacy_win",
        "program_status",
        Some(json!({"records":[]})),
    );
    rex.set_reply("block:legacy_win", "process", Some(agy_proc.clone()));

    // 3. Window with an unrelated operator-customized title must stay untouched.
    rex.add_block(sess, "block:custom_win", "alias-three", cwd);
    rex.set_window_label("window:block:custom_win", "My Workspace");
    rex.set_reply(
        "block:custom_win",
        "program_status",
        Some(json!({"records":[]})),
    );
    rex.set_reply("block:custom_win", "process", Some(agy_proc));

    let daemon = DaemonProcess::spawn_with_args(
        dir.path(),
        &dir.path().join("rex.sock"),
        40,
        150,
        None,
        None,
        &["--exclude-auto-adopt-session", sess],
    );
    daemon.wait_socket_ready();

    for (blk, name) in [
        ("block:alias_win", "alias-one"),
        ("block:legacy_win", "alias-two"),
        ("block:custom_win", "alias-three"),
    ] {
        crest(
            &daemon,
            None,
            &[
                "adopt",
                "--rex-session",
                sess,
                "--rex-block",
                blk,
                "--name",
                name,
                "--backend",
                "agy",
                "--parentless",
            ],
        );
    }

    crest(
        &daemon,
        None,
        &["rename", "alias-one", "--name", "alias-one-v2"],
    );
    assert_eq!(
        rex.window_label("window:block:alias_win").as_deref(),
        Some("alias-one-v2")
    );

    crest(
        &daemon,
        None,
        &["rename", "alias-two", "--name", "alias-two-v2"],
    );
    assert_eq!(
        rex.window_label("window:block:legacy_win").as_deref(),
        Some("alias-two-v2")
    );

    crest(
        &daemon,
        None,
        &["rename", "alias-three", "--name", "alias-three-v2"],
    );
    assert_eq!(
        rex.window_label("window:block:custom_win").as_deref(),
        Some("My Workspace")
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn session_report_relinks_lost_identity_across_rex_restart() {
    let dir = tempdir().unwrap();
    let work_dir = dir.path().join("project");
    std::fs::create_dir_all(&work_dir).unwrap();
    let cwd = work_dir.to_str().unwrap();

    let rex1_sock = dir.path().join("rex1.sock");
    let rex1 = FakeRexServer::start(&rex1_sock);
    rex1.add_session("session:work", "work");
    let proc_claude = json!({
        "child": {"pid": 100, "name": "zsh", "cwd": cwd},
        "foreground": {"pid": 200, "name": "claude", "cwd": cwd},
        "last_exit": null
    });
    rex1.add_block("session:work", "block:orig1", "reviewer", cwd);
    rex1.set_reply("block:orig1", "program_status", Some(json!({"records":[]})));
    rex1.set_reply("block:orig1", "process", Some(proc_claude.clone()));
    rex1.add_block("session:work", "block:orig2", "worker", cwd);
    rex1.set_reply("block:orig2", "program_status", Some(json!({"records":[]})));
    rex1.set_reply("block:orig2", "process", Some(proc_claude.clone()));

    let d1 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex1_sock,
        50,
        150,
        None,
        None,
        &["--exclude-auto-adopt-session", "session:work"],
    );
    d1.wait_socket_ready();

    let a1 = crest(
        &d1,
        None,
        &[
            "adopt",
            "--rex-session",
            "session:work",
            "--rex-block",
            "block:orig1",
            "--name",
            "reviewer",
            "--backend",
            "claude",
            "--parentless",
        ],
    );
    let a2 = crest(
        &d1,
        None,
        &[
            "adopt",
            "--rex-session",
            "session:work",
            "--rex-block",
            "block:orig2",
            "--name",
            "worker",
            "--backend",
            "claude",
            "--parentless",
        ],
    );
    crest(
        &d1,
        Some("block:orig1"),
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-default-lbl",
        ],
    );
    crest(
        &d1,
        Some("block:orig2"),
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-custom-lbl",
        ],
    );
    drop(d1);
    drop(rex1);

    // Simulate a Rex restart (new server socket / instance id) with fresh unbound blocks:
    // one on a default "shell" label, one already bearing the matching custom label.
    let rex2_sock = dir.path().join("rex2.sock");
    let rex2 = FakeRexServer::start(&rex2_sock);
    rex2.add_session("session:new", "work");
    rex2.add_block("session:new", "block:revived1", "shell", cwd);
    rex2.set_reply(
        "block:revived1",
        "program_status",
        Some(json!({"records":[]})),
    );
    rex2.set_reply("block:revived1", "process", Some(proc_claude.clone()));
    rex2.add_block("session:new", "block:revived2", "worker", cwd);
    rex2.set_reply(
        "block:revived2",
        "program_status",
        Some(json!({"records":[]})),
    );
    rex2.set_reply("block:revived2", "process", Some(proc_claude));

    let d2 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex2_sock,
        50,
        150,
        None,
        None,
        &["--exclude-auto-adopt-session", "session:new"],
    );
    d2.wait_socket_ready();
    // Force snapshot reconciliation so old incarnations become `lost`.
    assert_eq!(crest(&d2, None, &["who"])["agents"], json!([]));

    // Case A: default "shell" label re-links and updates block label to `reviewer`.
    let relink1 = crest(
        &d2,
        Some("block:revived1"),
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-default-lbl",
        ],
    );
    assert_eq!(relink1["agent_id"], a1["agent_id"]);
    assert_eq!(relink1["public_name"], "reviewer");
    assert_ne!(relink1["incarnation_id"], a1["incarnation_id"]);
    assert_eq!(relink1["native_session_id"], "sess-default-lbl");
    assert_eq!(
        rex2.block_label("block:revived1").as_deref(),
        Some("reviewer")
    );
    assert_eq!(
        crest(&d2, None, &["whoami", "--session", "sess-default-lbl"])["agent_id"],
        a1["agent_id"]
    );

    // Case B: matching custom label re-links directly to `worker`.
    let relink2 = crest(
        &d2,
        Some("block:revived2"),
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-custom-lbl",
        ],
    );
    assert_eq!(relink2["agent_id"], a2["agent_id"]);
    assert_eq!(relink2["public_name"], "worker");
    assert_ne!(relink2["incarnation_id"], a2["incarnation_id"]);
    assert_eq!(relink2["native_session_id"], "sess-custom-lbl");
}

#[test]
#[allow(clippy::too_many_lines)]
fn session_report_relink_fails_closed_on_shell_mismatch_retired_and_conflict() {
    let dir = tempdir().unwrap();
    let work_dir = dir.path().join("project");
    let other_dir = dir.path().join("other");
    std::fs::create_dir_all(&work_dir).unwrap();
    std::fs::create_dir_all(&other_dir).unwrap();
    let cwd = work_dir.to_str().unwrap();
    let other_cwd = other_dir.to_str().unwrap();

    let rex1_sock = dir.path().join("rex1.sock");
    let rex1 = FakeRexServer::start(&rex1_sock);
    rex1.add_session("session:work", "work");
    let proc_claude = json!({
        "child": {"pid": 100, "name": "zsh", "cwd": cwd},
        "foreground": {"pid": 200, "name": "claude", "cwd": cwd},
        "last_exit": null
    });
    for (blk, lbl) in [("block:lost", "lost-one"), ("block:ret", "retired-one")] {
        rex1.add_block("session:work", blk, lbl, cwd);
        rex1.set_reply(blk, "program_status", Some(json!({"records":[]})));
        rex1.set_reply(blk, "process", Some(proc_claude.clone()));
    }

    let d1 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex1_sock,
        50,
        150,
        None,
        None,
        &["--exclude-auto-adopt-session", "session:work"],
    );
    d1.wait_socket_ready();
    crest(
        &d1,
        None,
        &[
            "adopt",
            "--rex-session",
            "session:work",
            "--rex-block",
            "block:lost",
            "--name",
            "lost-one",
            "--backend",
            "claude",
            "--parentless",
        ],
    );
    crest(
        &d1,
        Some("block:lost"),
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-lost",
        ],
    );
    crest(
        &d1,
        None,
        &[
            "adopt",
            "--rex-session",
            "session:work",
            "--rex-block",
            "block:ret",
            "--name",
            "retired-one",
            "--backend",
            "claude",
            "--parentless",
        ],
    );
    crest(
        &d1,
        Some("block:ret"),
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-retired",
        ],
    );
    crest(&d1, None, &["retire", "retired-one"]);
    drop(d1);
    drop(rex1);

    let rex2_sock = dir.path().join("rex2.sock");
    let rex2 = FakeRexServer::start(&rex2_sock);
    rex2.add_session("session:new", "work");
    let proc_shell = json!({
        "child": {"pid": 100, "name": "zsh", "cwd": cwd},
        "foreground": {"pid": 100, "name": "zsh", "cwd": cwd},
        "last_exit": null
    });
    let proc_other_cwd = json!({
        "child": {"pid": 100, "name": "zsh", "cwd": other_cwd},
        "foreground": {"pid": 200, "name": "claude", "cwd": other_cwd},
        "last_exit": null
    });
    for (blk, lbl, proc_val, blk_cwd) in [
        ("block:shell", "shell", proc_shell, cwd),
        ("block:cwd", "shell", proc_other_cwd, other_cwd),
        ("block:backend", "shell", proc_claude.clone(), cwd),
        ("block:retired", "shell", proc_claude.clone(), cwd),
        ("block:conflict", "wrong-name", proc_claude, cwd),
    ] {
        rex2.add_block("session:new", blk, lbl, blk_cwd);
        rex2.set_reply(blk, "program_status", Some(json!({"records":[]})));
        rex2.set_reply(blk, "process", Some(proc_val));
    }

    let d2 = DaemonProcess::spawn_with_args(
        dir.path(),
        &rex2_sock,
        50,
        150,
        None,
        None,
        &["--exclude-auto-adopt-session", "session:new"],
    );
    d2.wait_socket_ready();
    assert_eq!(crest(&d2, None, &["who"])["agents"], json!([]));

    // Bare shell must never be re-linked.
    let (ok, _, _) = run_crest(
        &d2,
        &[("REX_BLOCK", "block:shell")],
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-lost",
        ],
    );
    assert!(!ok, "bare shell must not relink");

    // Wrong cwd must not re-link.
    let (ok, _, _) = run_crest(
        &d2,
        &[("REX_BLOCK", "block:cwd")],
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-lost",
        ],
    );
    assert!(!ok, "mismatched cwd must not relink");

    // Mismatched backend must not re-link.
    let (ok, _, _) = run_crest(
        &d2,
        &[("REX_BLOCK", "block:backend")],
        &[
            "session-report",
            "--backend",
            "codex",
            "--session-id",
            "sess-lost",
        ],
    );
    assert!(!ok, "mismatched backend must not relink");

    // Retired agent must not auto-relink.
    let (ok, _, _) = run_crest(
        &d2,
        &[("REX_BLOCK", "block:retired")],
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-retired",
        ],
    );
    assert!(!ok, "retired agent must not relink");

    // Conflicting non-default custom label must fail closed with label_conflict.
    let (ok, _, err) = run_crest(
        &d2,
        &[("REX_BLOCK", "block:conflict")],
        &[
            "session-report",
            "--backend",
            "claude",
            "--session-id",
            "sess-lost",
        ],
    );
    assert!(
        !ok && err.contains("label_conflict"),
        "expected label_conflict, got: {err}"
    );
}
