use super::*;
use std::fmt::Write;

const THREAD: &str = "01a26c66-8d5c-7000-8000-000000000001";
const FIRST: &str = "00000000-0000-4000-8000-000000000001";
const SECOND: &str = "00000000-0000-4000-8000-000000000002";
const THIRD: &str = "00000000-0000-4000-8000-000000000003";
const ENVELOPE: &str = "<crest from=coordinator msg=1>\nreview &amp; reply\n</crest>";

fn header() -> Value {
    json!({"type":"session_meta","payload":{"source":"cli","id":THREAD,"cwd":"/work"}})
}

fn start(turn: &str) -> Value {
    json!({"type":"task_started","turn_id":turn})
}

fn user(turn: &str, id: &str, text: &str) -> Value {
    json!({"type":"item_completed","thread_id":THREAD,"turn_id":turn,
        "item":{"type":"UserMessage","id":id,"content":[{"type":"text","text":text}]}})
}

fn answer(turn: &str, id: &str, text: &str) -> Value {
    json!({"type":"item_completed","thread_id":THREAD,"turn_id":turn,
        "item":{"type":"AgentMessage","id":id,"phase":"final_answer",
            "content":[{"type":"Text","text":text}]}})
}

// One event per millisecond, starting at the Unix epoch.
fn scan(events: &[Value], args: &[&str]) -> Result<History, String> {
    let args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
    let mut input = format!("{}\n", header());
    for (ms, payload) in events.iter().enumerate() {
        let timestamp = format!("1970-01-01T00:00:00.{ms:03}Z");
        let record = json!({"timestamp":timestamp,"type":"event_msg","payload":payload});
        writeln!(input, "{record}").unwrap();
    }
    history(input.as_bytes(), THREAD, Path::new("/work"), &parse(&args)?)
}

#[test]
fn latest_reports_only_metadata_for_either_route() {
    for (body, via) in [("review this", "direct"), (ENVELOPE, "crest")] {
        let mut prompt = user("a", SECOND, body);
        prompt["completed_at_ms"] = json!(42);
        let events = [start("a"), user("a", FIRST, "old"), prompt];
        for args in [&[][..], &["--bind"][..]] {
            assert_eq!(
                scan(&events, args).unwrap().selected,
                Some(json!({
                    "id":format!("codex:{SECOND}"), "at_ms":42, "turn":"a", "via":via
                }))
            );
        }
    }
}

#[test]
fn previous_and_find_only_show_eligible_answers_before_the_selected_input() {
    let mut progress = answer("b", "progress", "review in progress");
    progress["item"]["phase"] = json!("commentary");
    let mut foreign = answer("b", "foreign", "review elsewhere");
    foreign["thread_id"] = json!("another-thread");
    let events = [
        start("a"),
        user("a", FIRST, "initial"),
        answer("a", "one", "review A"),
        start("b"),
        user("b", SECOND, "continue"),
        progress,
        foreign,
        answer("a", "late", "review stale"),
        answer("b", "two", "review B"),
        start("c"),
        user("c", THIRD, ENVELOPE),
        answer("c", "future", "review C"),
    ];
    let id = format!("codex:{THIRD}");
    let selected = scan(&events, &["--id", &id]).unwrap().selected.unwrap();
    assert_eq!(selected["text"], ENVELOPE);
    assert_eq!(selected["shown"], json!([]));
    let one = json!({"id":"one","text":"review A","at_ms":2});
    let two = json!({"id":"two","text":"review B","at_ms":8});
    for (flags, expected) in [
        (vec!["--id", &id, "--previous"], json!([two])),
        (vec!["--id", &id, "--find", "review"], json!([two, one])),
        (vec!["--id", &id, "--find", "REVIEW A"], json!([one])),
        (vec!["--id", &id, "--find", "missing"], json!([])),
    ] {
        assert_eq!(
            scan(&events, &flags).unwrap().selected.unwrap()["shown"],
            expected
        );
    }
}

#[test]
fn steering_without_an_intervening_answer_cannot_reuse_an_old_reply() {
    let events = [
        start("a"),
        user("a", FIRST, "initial"),
        answer("a", "one", "old reply"),
        start("b"),
        user("b", SECOND, "continue"),
        user("b", THIRD, "wait"),
    ];
    let id = format!("codex:{THIRD}");
    let selected = scan(&events, &["--id", &id, "--previous"])
        .unwrap()
        .selected
        .unwrap();
    assert_eq!(selected["shown"], json!([]));
    assert_eq!(selected["text"], "wait");
}

#[test]
fn pending_or_unreadable_input_never_falls_back_to_an_older_prompt() {
    let mut events = vec![start("a"), user("a", FIRST, "old"), start("b")];
    let mut foreign = user("b", SECOND, "wrong thread");
    foreign["thread_id"] = json!("another-thread");
    events.extend([foreign, user("a", SECOND, "wrong turn")]);
    assert!(scan(&events, &[]).unwrap().selected.is_none());
    events.push(user("b", SECOND, "valid"));
    let mut mixed = user("b", THIRD, "partial");
    mixed["item"]["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"image"}));
    for bad in [mixed, user("b", THIRD, " "), user("b", "broken", "new")] {
        events.push(bad);
        assert!(scan(&events, &[]).unwrap().selected.is_none());
        events.pop();
    }
}

#[test]
fn explicit_lookup_requires_a_unique_matching_id() {
    let events = [
        start("a"),
        user("a", FIRST, "first"),
        user("a", FIRST, "second"),
    ];
    assert!(scan(&events, &["--id", &format!("codex:{FIRST}")]).is_err());
    assert!(
        scan(&events, &["--id", &format!("codex:{SECOND}")])
            .unwrap()
            .selected
            .is_none()
    );
    let repeated = [start("a"), user("a", FIRST, ""), user("a", FIRST, "second")];
    assert!(scan(&repeated, &["--id", &format!("codex:{FIRST}")]).is_err());
    assert!(scan(&repeated, &[]).is_err());
    for args in [
        vec!["--id", FIRST],
        vec!["--id", "codex:bad"],
        vec!["--activity", "0"],
        vec!["--find", "text"],
        vec!["--id", &format!("codex:{FIRST}"), "--find", " "],
    ] {
        assert!(scan(&[], &args).is_err());
    }
}

#[test]
fn activity_tracks_current_turn_and_resets_its_outcome() {
    let args = ["--activity", "1"];
    let mut events = vec![
        start("a"),
        user("a", FIRST, "hello"),
        json!({"type":"task_complete","turn_id":"a"}),
    ];
    events.extend([
        user("a", SECOND, "late delivery"),
        json!({"type":"turn_aborted","turn_id":"a"}),
    ]);
    let done = scan(&events, &args).unwrap();
    assert_eq!(done.prompt, Some(1));
    assert_eq!(
        done.end,
        Some(json!({"turn":"a","outcome":"succeeded","at_ms":2}))
    );
    events.extend([
        start("b"),
        user("b", SECOND, "continue"),
        json!({"type":"task_complete","turn_id":"a"}),
    ]);
    let busy = scan(&events, &args).unwrap();
    assert!(busy.end.is_none());
    assert_eq!(
        (busy.first, busy.latest, busy.prompt),
        (Some(0), Some(7), Some(6))
    );
    assert!(busy.selected.is_none() && busy.shown.is_empty());
    events.push(json!({"type":"turn_aborted","turn_id":"b"}));
    assert_eq!(
        scan(&events, &args).unwrap().end,
        Some(json!({"turn":"b","outcome":"interrupted","at_ms":8}))
    );
}

#[test]
fn response_items_and_legacy_events_are_not_completed_prompts() {
    let instructions = json!({"timestamp":"2026-12-12T22:36:30Z","type":"response_item",
        "payload":{"role":"user","type":"message","content":[{"type":"input_text","text":"repo rules"}]}});
    let duplicate = json!({"timestamp":"2026-12-12T22:36:31Z","type":"event_msg",
        "payload":{"type":"user_message","message":"legacy echo"}});
    let input = format!("{}\n{instructions}\n{duplicate}\n", header());
    let read = history(
        input.as_bytes(),
        THREAD,
        Path::new("/work"),
        &Query::Latest { bind: false },
    )
    .unwrap();
    assert!(read.prompt.is_none() && read.selected.is_none());
}

#[test]
fn invalid_headers_and_partial_writes_fail_closed() {
    let read = |s: &str| {
        history(
            s.as_bytes(),
            THREAD,
            Path::new("/work"),
            &Query::Latest { bind: false },
        )
    };
    for (key, value) in [
        ("id", "another-thread"),
        ("cwd", "/other"),
        ("source", "exec"),
    ] {
        let mut meta = header();
        meta["payload"][key] = json!(value);
        assert!(read(&meta.to_string()).is_err());
    }
    assert!(read("").is_err());
    for tail in ["{", "{}", r#"{"timestamp":"bad"}"#] {
        assert!(read(&format!("{}\n{tail}", header())).is_err());
    }
}

#[test]
fn rollout_requires_one_matching_thread_across_midnight() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path();
    assert!(rollout(home, THREAD).is_err());
    assert!(rollout(home, FIRST).is_err());
    let dir = home.join("sessions/2026/12/13");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join(format!("rollout-2026-12-13T00-36-29-{THREAD}.jsonl"));
    fs::write(&file, "").unwrap();
    assert_eq!(rollout(home, THREAD).unwrap(), file);
    let other = home.join("sessions/2026/12/12");
    fs::create_dir_all(&other).unwrap();
    fs::write(
        other.join(format!("rollout-2026-12-12T22-36-29-{THREAD}.jsonl")),
        "",
    )
    .unwrap();
    assert!(rollout(home, THREAD).is_err());
}

#[test]
fn activity_skips_old_tool_output_and_reads_a_complete_recent_turn() {
    struct Counted<'a> {
        input: std::io::Cursor<&'a [u8]>,
        bytes: usize,
    }
    impl Read for Counted<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.input.read(buf)?;
            self.bytes += n;
            Ok(n)
        }
    }
    impl Seek for Counted<'_> {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            self.input.seek(pos)
        }
    }
    let event = |ms, payload| json!({"timestamp":format!("1970-01-01T00:00:00.{ms:03}Z"),"type":"event_msg","payload":payload});
    let tool = |size| json!({"timestamp":"1970-01-01T00:00:00.002Z","type":"response_item","payload":{"output":"壱".repeat(size)}});
    let mut log = format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n",
        header(),
        event(0, start("old")),
        event(1, user("old", FIRST, "first")),
        tool(500_000),
        event(3, start("current")),
        event(4, user("current", SECOND, "latest"))
    );
    let dir = Path::new("/work");
    let args = ["--activity".to_owned(), "1".to_owned()];
    let query = parse(&args).unwrap();
    let observe = |s: &str| {
        let mut reader = Counted {
            input: std::io::Cursor::new(s.as_bytes()),
            bytes: 0,
        };
        let read = read_rollout(&mut reader, THREAD, dir, &query)?;
        assert!(reader.bytes < 140_000, "{} bytes", reader.bytes);
        assert_eq!(read.first, Some(0));
        assert_eq!(read.prompt, Some(4));
        Ok::<_, String>(read)
    };
    assert!(observe(&log).unwrap().end.is_none());
    writeln!(log, "{}", tool(14_000)).unwrap();
    writeln!(
        log,
        "{}",
        event(7, json!({"type":"task_complete","turn_id":"current"}))
    )
    .unwrap();
    let read = observe(&log).unwrap();
    assert_eq!(read.latest, Some(7));
    assert_eq!(read.end.unwrap()["outcome"], "succeeded");
    writeln!(log, "{}", event(8, start("next"))).unwrap();
    assert!(observe(&log).unwrap().end.is_none());
    assert!(observe(&(log.clone() + "{")).is_err());
    assert!(
        read_rollout(
            std::io::Cursor::new(log.as_bytes()),
            THREAD,
            Path::new("/other"),
            &query
        )
        .is_err()
    );
}
