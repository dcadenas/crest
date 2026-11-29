use std::fs;
use std::process::Command;

#[test]
fn skill_flag_matches_canonical_skill_markdown_byte_for_byte() {
    let on_disk = fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/skills/crest/SKILL.md"
    ))
    .expect("read SKILL.md");
    let output = Command::new(env!("CARGO_BIN_EXE_crest"))
        .arg("--skill")
        .output()
        .expect("run crest --skill");
    assert!(output.status.success());
    let printed = String::from_utf8(output.stdout).expect("utf8");
    assert_eq!(printed, on_disk);

    for cmd in [
        "crest adopt",
        "crest start",
        "crest who",
        "crest whoami",
        "crest tell",
        "crest ask",
        "crest reply",
        "crest ask-info",
        "crest pending",
        "crest reminder-snooze",
        "crest reminder-disable",
        "crest cancel",
        "crest retire",
        "crest notices",
        "crest recover",
        "crest session-report",
    ] {
        assert!(on_disk.contains(cmd), "SKILL.md should document `{cmd}`");
    }
}
