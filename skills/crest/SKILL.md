---
name: crest
description: "Inter-agent communication and coordination inside Rex terminal sessions ($REX_BLOCK / $REX_SESSION). Use for adopt, start, who, whoami, tell, ask, reply, pending, cancel, retire, and notices instead of raw rex send."
---

# Crest

Crest owns logical identities, `<crest …>` message envelopes, reply obligations, reminders, and crash recovery. Rex owns live sessions, windows, terminal blocks, labels, and OSC 7501 status.

## Send and Receive

Use Crest instead of raw `rex send` when coordinating between agents in Rex:

- Use `tell` for updates that need no durable reply.
- Use `ask` for work or decisions that require a final answer. Save the returned message ID.
- On a `<crest from=… msg=ID reply-to=ID>` ask, respond with `crest reply <ask-id> --final` when done.
- Use `crest reply <ask-id> --progress` only when a material status update is needed; it keeps the obligation open.
- Never sleep or poll waiting for a peer reply. End your turn when waiting; incoming replies wake your pane.
- If a target pane is `blocked` (e.g. awaiting human permission), Crest keeps your message `queued` (`interactive_blocked`) and delivers it automatically once the pane returns to `idle`.

Supply message bodies with `--body`, `--file`, or `--stdin`:

```sh
crest adopt --name coordinator
crest start --name reviewer --cwd /path/to/repo --backend codex
crest who
crest whoami
crest tell coordinator --file ./update.md
crest ask reviewer --file ./task.md
crest reply <ask-id> --progress --body "started"
crest reply <ask-id> --final --file ./answer.md
crest ask-info <ask-id>
crest pending
crest reminder-snooze <ask-id> --for 2h
crest reminder-disable <ask-id>
crest cancel <ask-id> --reason "no longer needed"
crest retire reviewer
crest notices
crest recover
crest session-report --session-id <native-id> --backend claude
```

## Identity & Receipts

- Crest IDs are positive decimal integers (`1`, `2`, …). UUIDs and `0` are never valid Crest IDs.
- Caller identity defaults to `$REX_SESSION` + `$REX_BLOCK`. Outside a Rex pane, pass `--sender-id ID`, `--session NATIVE_SESSION_ID`, or explicit `--rex-session` + `--rex-block`.
- If a delivery returns `outcome = "unknown"` or `submission_evidence = "stalled"`, **never resend** blindly. Inspect `crest ask-info`, `crest pending`, or `crest notices`, and inspect `$CREST_RECEIPT_PATH` (`last-response.ndjson`).
