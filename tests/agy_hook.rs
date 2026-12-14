//! Exercise agy hook input through the installed command and a real private daemon.
mod support;

use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Stdio};
use support::{DaemonProcess, FakeRexServer, run_crest};
use tempfile::{TempDir, tempdir};

const FIRST: &str = "64a96813-3b4e-4587-8a08-97ec29aded76";
const NEXT: &str = "b732dbf9-385b-46de-a10e-9fd52eb4b468";

fn setup() -> (TempDir, FakeRexServer, DaemonProcess) {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("rex.sock");
    let rex = FakeRexServer::start(&socket);
    rex.add_session("session:a", "agents");
    let d = DaemonProcess::spawn_with_args(
        dir.path(),
        &socket,
        25,
        100,
        None,
        None,
        &["--clear-settle-ms", "5"],
    );
    d.wait_socket_ready();
    (dir, rex, d)
}

fn call(d: &DaemonProcess, args: &[&str]) -> Value {
    let (ok, out, err) = run_crest(d, &[], args);
    assert!(ok, "{args:?} failed {err}");
    serde_json::from_str(&out).unwrap()
}

fn prompt(id: &str) -> Value {
    json!({"hookEventName":"PreInvocation","invocationNum":0,
        "conversationId":id,"rootConversationId":id,"lastUserInput":"private prompt"})
}

fn hook(d: &DaemonProcess, block: &str, inc: Option<&str>, payload: &Value) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crest"));
    cmd.args(["session-report", "--hook", "agy"]);
    run_hook(cmd, d, block, inc, payload);
}

fn run_hook(mut cmd: Command, d: &DaemonProcess, block: &str, inc: Option<&str>, payload: &Value) {
    let before = std::fs::read(&d.receipt_path).ok();
    cmd.env("CREST_SOCKET_PATH", &d.socket_path)
        .env("CREST_EXPECT_DATABASE", &d.db_path)
        .env("CREST_RECEIPT_PATH", &d.receipt_path)
        .env("REX_BLOCK", block)
        .env_remove("REX_SESSION")
        .env_remove("CREST_INCARNATION_ID");
    if let Some(inc) = inc {
        cmd.env("CREST_INCARNATION_ID", inc);
    }
    let mut p = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    p.stdin
        .take()
        .unwrap()
        .write_all(payload.to_string().as_bytes())
        .unwrap();
    let out = p.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.stdout, b"{}\n");
    assert_eq!(out.stderr, b"");
    assert_eq!(before, std::fs::read(&d.receipt_path).ok());
}

fn current(d: &DaemonProcess, block: &str) -> Value {
    call(d, &["who", "--rex-block", block])["native_session_id"].clone()
}

#[test]
fn agy_hooks_bind_two_workers_by_block_and_survive_clear_and_resume() {
    let (dir, rex, d) = setup();
    let start = |name| {
        call(
            &d,
            &[
                "start",
                "--name",
                name,
                "--backend",
                "agy",
                "--placement",
                "window",
                "--cwd",
                dir.path().to_str().unwrap(),
            ],
        )
    };
    let a = start("one");
    let b = start("two");
    let first = a["rex_block_id"].as_str().unwrap();
    let second = b["rex_block_id"].as_str().unwrap();
    let ia = a["incarnation_id"].to_string();
    let ib = b["incarnation_id"].to_string();
    assert_eq!(
        rex.launches()[0]["layout"]["block"]["options"]["env"]["CREST_INCARNATION_ID"],
        ia
    );
    hook(&d, first, Some(&ia), &prompt(FIRST));
    hook(&d, second, Some(&ib), &prompt(FIRST)); // Already bound elsewhere.
    assert!(current(&d, second).is_null());
    hook(&d, second, Some(&ib), &prompt(NEXT));
    assert_eq!(current(&d, first), FIRST);
    assert_eq!(current(&d, second), NEXT);
    call(&d, &["retire", "--incarnation", &ib]);
    hook(&d, second, Some(&ib), &prompt(NEXT));
    assert!(!run_crest(&d, &[], &["--session", NEXT, "whoami"]).0);

    let cleared = call(&d, &["clear", "one"]);
    assert_eq!(cleared["pre_clear_native_session_id"], FIRST);
    assert!(current(&d, first).is_null());
    assert!(!run_crest(&d, &[], &["--session", FIRST, "whoami"]).0);
    hook(&d, first, Some(&ia), &prompt(NEXT));
    assert_eq!(current(&d, first), NEXT);
    call(&d, &["retire", "--incarnation", &ia]);
    let c = start("resumed");
    let third = c["rex_block_id"].as_str().unwrap();
    hook(&d, third, Some(&ia), &prompt(NEXT));
    assert!(current(&d, third).is_null());
    hook(
        &d,
        third,
        Some(&c["incarnation_id"].to_string()),
        &prompt(NEXT),
    );
    assert_eq!(
        call(&d, &["--session", NEXT, "whoami"])["rex_block_id"],
        third
    );
}

#[test]
fn only_the_launched_incarnation_can_report_during_readiness_wait() {
    let (dir, rex, d) = setup();
    rex.set_spawn_osc_state("unknown");
    std::thread::scope(|scope| {
        let start = scope.spawn(|| {
            call(
                &d,
                &[
                    "start",
                    "--name",
                    "early",
                    "--backend",
                    "agy",
                    "--cwd",
                    dir.path().to_str().unwrap(),
                    "--placement",
                    "window",
                    "--wait-ready",
                    "--readiness-timeout-ms",
                    "5000",
                ],
            )
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
        let (block, inc) = loop {
            let launches = rex.launches();
            if let Some(launch) = launches.first() {
                let inc = launch["layout"]["block"]["options"]["env"]["CREST_INCARNATION_ID"]
                    .as_str()
                    .unwrap();
                let seat = call(&d, &["who", "--incarnation-id", inc]);
                let block = seat["rex_block_id"].as_str().unwrap();
                if block.starts_with("block:") {
                    assert_eq!(seat["incarnation_state"], "starting");
                    break (block.to_owned(), inc.to_owned());
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "launch never acquired a block"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        let observed = || call(&d, &["who", "--incarnation-id", &inc])["native_session_id"].clone();
        hook(&d, &block, None, &prompt(NEXT));
        assert!(observed().is_null());
        hook(&d, &block, Some(&inc), &prompt(FIRST));
        assert_eq!(observed(), FIRST);
        rex.set_osc_status(&block, "idle", None, true);
        assert_eq!(start.join().unwrap()["state"], "ready");
        assert_eq!(current(&d, &block), FIRST);
    });
}

#[test]
fn adopted_blocks_ignore_unrelated_events_and_child_conversations() {
    let (_dir, rex, d) = setup();
    for (block, kind) in [("block:a", "agy"), ("block:b", "codex")] {
        rex.add_block("session:a", block, kind, "/tmp");
        call(&d, &["adopt", "--rex-block", block, "--backend", kind]);
    }
    hook(&d, "", None, &prompt(FIRST));
    hook(&d, "block:b", None, &prompt(FIRST));
    assert!(current(&d, "block:b").is_null());
    hook(&d, "block:a", None, &prompt("invalid"));
    hook(&d, "block:a", Some("invalid"), &prompt(FIRST));
    assert!(current(&d, "block:a").is_null());
    hook(
        &d,
        "block:a",
        None,
        &json!({"hookEventName":"SessionStart","conversationId":FIRST,"rootConversationId":FIRST}),
    );
    assert_eq!(current(&d, "block:a"), FIRST);
    for (key, value) in [
        ("invocationNum", json!(1)),
        ("rootConversationId", json!(FIRST)),
        ("rootConversationId", Value::Null),
        ("hookEventName", json!("Stop")),
        ("conversationId", Value::Null),
    ] {
        let mut ignored = prompt(NEXT);
        ignored[key] = value;
        hook(&d, "block:a", None, &ignored);
        assert_eq!(current(&d, "block:a"), FIRST);
    }
}

#[test]
fn script_registrations_use_the_same_first_invocation_and_root_checks() {
    let (_dir, rex, d) = setup();
    rex.add_block("session:a", "block:a", "agent", "/tmp");
    call(&d, &["adopt", "--rex-block", "block:a", "--backend", "agy"]);
    let script = |args: &[&str], payload: &Value| {
        let mut cmd = Command::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/hooks/crest-session-start.sh"
        ));
        cmd.args(args)
            .env("CREST_BIN", env!("CARGO_BIN_EXE_crest"))
            .env_remove("CREST_NATIVE_SESSION_ID")
            .env_remove("CREST_BACKEND");
        run_hook(cmd, &d, "block:a", None, payload);
    };
    let mut child = prompt(NEXT);
    child["rootConversationId"] = json!(FIRST);
    script(&["agy"], &child);
    assert!(current(&d, "block:a").is_null());
    script(&["agy"], &prompt(FIRST));
    assert_eq!(current(&d, "block:a"), FIRST);
    script(&[], &child);
    assert_eq!(current(&d, "block:a"), FIRST);
    script(&[], &prompt(NEXT));
    assert_eq!(current(&d, "block:a"), NEXT);
}

#[test]
fn agy_renew_forgets_previous_thread_until_the_resume_prompt_reports() {
    let (_dir, rex, d) = setup();
    rex.add_block("session:a", "block:a", "worker", "/tmp");
    let worker = call(&d, &["adopt", "--rex-block", "block:a", "--backend", "agy"]);
    hook(&d, "block:a", None, &prompt(FIRST));
    call(
        &d,
        &[
            "renew",
            "--agent-id",
            &worker["agent_id"].to_string(),
            "--incarnation-id",
            &worker["incarnation_id"].to_string(),
            "--prepare-prompt",
            "save",
            "--prompt",
            "resume-test",
            "--on-timeout",
            "proceed",
            "--prepare-timeout",
            "50ms",
        ],
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !rex.pastes("block:a").iter().any(|p| p.contains("save")) {
        assert!(
            std::time::Instant::now() < deadline,
            "renew did not send its prepare prompt"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    rex.set_osc_status("block:a", "idle", None, false);
    while !rex
        .pastes("block:a")
        .iter()
        .any(|p| p.contains("resume-test") && p.contains("<crest-system renew="))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "renew did not send its continuation"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let resume_paste = rex
        .pastes("block:a")
        .into_iter()
        .find(|p| p.contains("resume-test") && p.contains("<crest-system renew="))
        .expect("resume paste");
    assert!(
        !resume_paste.contains("Your backend-native context was rotated"),
        "OnNextPrompt resume must not claim proved rotation prematurely: {resume_paste}"
    );
    assert!(current(&d, "block:a").is_null());
    hook(&d, "block:a", None, &prompt(NEXT));
    assert_eq!(current(&d, "block:a"), NEXT);
    assert!(!run_crest(&d, &[], &["--session", FIRST, "whoami"]).0);
}
