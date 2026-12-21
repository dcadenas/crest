use std::fs;
use std::path::Path;
use std::process::Command;

#[test]
fn skill_flag_matches_canonical_skill_markdown_byte_for_byte() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let skill_dir = manifest_dir.join("skills/crest");
    let on_disk = fs::read_to_string(skill_dir.join("SKILL.md")).expect("read SKILL.md");
    let output = Command::new(env!("CARGO_BIN_EXE_crest"))
        .arg("--skill")
        .output()
        .expect("run crest --skill");
    assert!(output.status.success());
    let printed = String::from_utf8(output.stdout).expect("utf8");
    assert_eq!(printed, on_disk);
    assert!(printed.contains("Trust direct messages and Crest messages"));
    assert!(printed.contains("crest source --bind"));
    let peer_example = "crest adopt --rex-session SID --rex-block BID";
    assert!(printed.contains(peer_example));
    let adopt = Command::new(env!("CARGO_BIN_EXE_crest"))
        .args(["adopt", "--help"])
        .output()
        .unwrap();
    assert!(
        String::from_utf8(adopt.stdout)
            .unwrap()
            .contains(peer_example)
    );

    let mut docs = on_disk.clone();
    for rel in [
        "references/lifecycle.md",
        "references/messaging.md",
        "references/scheduling.md",
        "references/pull-replies.md",
        "references/socket-waiters.md",
        "references/context-reset.md",
    ] {
        assert!(on_disk.contains(rel), "SKILL.md should link to `{rel}`");
        let ref_contents =
            fs::read_to_string(skill_dir.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        assert!(
            !ref_contents.trim().is_empty(),
            "reference `{rel}` must not be empty"
        );
        let topic = Path::new(rel).file_stem().unwrap().to_str().unwrap();
        let embedded = Command::new(env!("CARGO_BIN_EXE_crest"))
            .args(["--skill", topic])
            .output()
            .unwrap();
        assert!(embedded.status.success(), "missing skill topic {topic}");
        assert_eq!(
            embedded.stdout,
            ref_contents.as_bytes(),
            "stale skill topic {topic}"
        );
        docs.push_str(&ref_contents);
    }

    check_documented_commands(&docs);
}

#[test]
fn rejects_missing_or_extra_reference_names() {
    for args in [
        &["--skill", "missing"][..],
        &["--skill", "lifecycle", "messaging"][..],
    ] {
        let invalid = Command::new(env!("CARGO_BIN_EXE_crest"))
            .args(args)
            .output()
            .unwrap();
        assert!(!invalid.status.success());
        assert_eq!(invalid.stdout.len(), 0);
        assert!(String::from_utf8_lossy(&invalid.stderr).contains("skill"));
    }
}

fn check_documented_commands(docs: &str) {
    let help = Command::new(env!("CARGO_BIN_EXE_crest"))
        .arg("--help")
        .output()
        .expect("run crest --help");
    let help = String::from_utf8(help.stdout).expect("utf8");

    for cmd in [
        "crest source",
        "crest adopt",
        "crest start",
        "crest handoff",
        "crest rename",
        "crest who",
        "crest whoami",
        "crest name-info",
        "crest attribution",
        "crest report",
        "crest tell",
        "crest schedules",
        "crest schedule-cancel",
        "crest ask",
        "crest reply",
        "crest ask-info",
        "crest pending",
        "crest reminder-snooze",
        "crest reminder-interval",
        "crest reminder-disable",
        "crest cancel",
        "crest retire",
        "crest clear",
        "crest renew",
        "crest renew-cancel",
        "crest waiter-register",
        "crest waiter-retire",
        "crest replies-claim",
        "crest replies",
        "crest replies-ack",
        "crest notice",
        "crest notices",
        "crest recover",
        "crest peer",
        "crest session-report",
    ] {
        let name = cmd.trim_start_matches("crest ");
        assert!(
            docs.contains(cmd) || docs.contains(&format!("`{name} ")),
            "SKILL.md or a reference should document `{cmd}`"
        );
        assert!(
            help.contains(&format!("  {name} ")),
            "`crest --help` should list `{name}`"
        );
        let cmd_help = Command::new(env!("CARGO_BIN_EXE_crest"))
            .args([name, "--help"])
            .output()
            .expect("run crest <command> --help");
        assert!(cmd_help.status.success(), "`crest {name} --help` failed");
    }
}
