# Message outcomes and reply obligations

Read when handling ambiguous deliveries, queued holds, reminders, or cancellations beyond the entry procedure.

Contents: [Method details](#method-details); [Delivery outcomes and holds](#delivery-outcomes-and-holds); [Reminders and cancellation](#reminders-and-cancellation).

## Method details

- `tell`: deliver one-way information to `<TARGET>` (alias or `--recipient-id ID`) with no reply obligation (optionally delayed or repeating):

  ```sh
  crest tell coordinator --file ./update.md
  crest tell --recipient-id 1 --stdin <<'EOF'
  Finished verifying the patch.
  EOF
  crest tell worker --due-in 15m --body "follow-up"
  crest tell worker --due-at 2026-12-01T12:00:00Z --body "release window"
  crest tell worker --every 30m --body "check queue"
  crest schedules [--agent worker] [--all]
  crest schedule-cancel <schedule-id> --reason "obsolete"
  crest schedule-cancel --delivery-id <del-id> --reason "not needed"
  ```

  One-shot delayed tells remain `queued` (`hold_reason = "scheduled"`) until their due timestamp (`now_ms >= scheduled_at_ms`), can be cancelled before first Rex write (`--delivery-id`), and transition to `unknown` (`missed_scheduled_delivery`) if `crestd` was down past their due time. Repeating `tell --every` schedules coalesce missed wall intervals on recovery, skip when a prior materialized delivery is still `queued`/`submitted` (never suppressing after `unknown`), emit at most one `schedule_target_unavailable` notice per unavailable streak, and are cancellable by the requester, target agent, or operator.

  Envelope written into the target Rex block:

  ```text
  <crest from=reviewer msg=4>
  Finished verifying the patch.
  </crest>
  ```

  Body `<`, `>`, and `&` characters are XML-escaped so untrusted text cannot forge closing or opening `<crest …>` tags.

- `ask`: send a durable question or task assignment to `<TARGET>` and open an active obligation:

  ```sh
  crest ask reviewer --file ./task.md
  crest ask reviewer --reply-delivery pull --file ./task.md
  crest ask reviewer --remind-after-ms 900000 --file ./urgent.md
  crest ask reviewer --no-remind --file ./whenever.md
  crest replies-claim <ask-id>
  crest replies <ask-id> --after 0 [--lease ID] [--timeout 30s]
  crest replies-ack <ask-id> <message-id> --lease ID
  ```

  Envelope written into the target Rex block:

  ```text
  <crest from=coord msg=5 reply-to=5>
  Review SPEC.md for consistency.
  </crest>
  ```

  Default reminder interval is `2700000` ms (45 minutes). Save the returned `message_id` (`5` above) for tracking, cancellation, or `crest ask-info 5`. Use `--reply-delivery pull` (`rex_prompt` callers only) to route replies and owing-side cancellations into an ask-scoped pull sink instead of injecting the waiting Rex block: claim/rotate an exclusive lease via `replies-claim`, non-destructively read/long-poll via `replies --after CURSOR` (up to `60s`), and resolve `final_reply` exact-once via `replies-ack --lease ID` (`stale_lease` on old leases).

  For one-way operator messages without a Rex block, pass `--from-operator` to `crest tell` or `crest start --tell` (`ask` requires an identified agent sender).

- `reply`: answer an active ask (`--final` or `--progress`, never both):

  ```sh
  crest reply 5 --progress --body "reading SPEC.md now"
  crest reply 5 --final --file ./review.md
  ```

  `--progress` sets the obligation state to `in_progress` and leaves it open. `--final` moves the obligation to `resolved` only when delivery outcome commits `accepted`.

- `ask-info`: inspect the obligation record (`waiting_agent_id`, `owing_agent_id`, `state`, original `body`, reminder timestamps, cancellation metadata):

  ```sh
  crest ask-info 5
  ```

- `pending`: list open and `in_progress` obligations in creation order (with `pending --mine` also surfacing and clearing any once-only `unseen_cancellations` that happened while you had no live seat):

  ```sh
  crest pending
  crest pending --mine
  crest pending --agent reviewer
  ```

## Delivery outcomes and holds

Every `tell`, `ask`, `reply`, and `cancel` returns a delivery receipt (and `crest` saves the last RPC JSON response to `$CREST_RECEIPT_PATH`, defaulting to `$XDG_RUNTIME_DIR/crest/last-response.ndjson`).

- `outcome = "accepted"`, `submission_evidence = "observed"`: Rex accepted the terminal write and OSC 7501 observed transition (`working`/`blocked`) within the observe window. This confirms delivery to the target pane, not task completion.
- `outcome = "accepted"`, `submission_evidence = "stalled"`: Rex accepted the terminal write, no prompt activity was observed within the observe window, and `crestd` emitted a `submission_stalled` operator notice (`crest notices`). **Never blindly resend** — the prompt may already be sitting in the agent's input or turn queue. Wait for the reply or check `crest pending` / `crest ask-info <id>`.
- `outcome = "queued"`, `hold_reason = "interactive_blocked"`: before writing anything to the terminal, Crest observed OSC 7501 `blocked` state (e.g., an interactive permission prompt). The delivery stays `queued` in SQLite and `crestd`'s tick loop delivers it automatically once the block returns to `idle`. Do not resend.
- `outcome = "queued"`, `hold_reason = "rex_unavailable"`: Rex socket was unreachable; `crestd` keeps the message queued and drains it on reconnect.
- `outcome = "unknown"`, `submission_evidence = "unobserved"`: transport failure happened after write-intent (`deliver_before_write` -> `submitted`). **Never blindly resend.** Inspect `$CREST_RECEIPT_PATH`, `crest ask-info <id>`, and `crest notices`.
- `outcome = "failed"`: Rex explicitly rejected the write before acceptance. Fix the underlying condition (for example, vanished or exited block) before retrying.

Keep one `--idempotency-key KEY` per logical mutating call (`start`, `adopt`, `tell`, `ask`, `reply`, `cancel`, `retire`, etc.). Replaying with the same `--idempotency-key` returns the cached receipt instead of creating a duplicate message or delivery. Never rotate the idempotency key to bypass a stalled, unknown, or duplicate check.

## Reminders and cancellation

Reminders only fire when a fresh Rex check observes that the owing block's root OSC 7501 status is `idle`, `done`, or unavailable (never interrupting `working` or `blocked`).

- `reminder-snooze <ask-id> (--for DUR | --until-ms MS)`: owing agent only. Pushes `next_reminder_at_ms` forward (compact durations like `30s`, `15m`, `2h`, or absolute epoch milliseconds) and re-enables reminders if previously disabled. Does not clear a reminder already dispatched.
- `reminder-interval <ask-id> --every DUR`: owing agent only. Strictly increases `remind_interval_ms` and schedules the next reminder no earlier than the new interval from now (decreasing is refused with `interval_decrease_refused`).
- `reminder-disable <ask-id>`: owing or waiting participant. Permanently stops scheduled reminders for that ask.
- `cancel <ask-id> --reason TEXT`: owing or waiting participant. Marks the obligation `cancelled`, stops reminders, and delivers `<crest-system cancellation …>` to the counterparty if that counterparty still has a `ready` binding (otherwise surfaces once in `pending --mine` → `unseen_cancellations`):
  - Waiting agent cancels -> owing agent receives `<crest-system cancellation owing=… cancelled-ask=ID>`. Stop working; no reply is owed.
  - Owing agent cancels -> waiting agent receives `<crest-system cancellation waiting=… cancelled-ask=ID>`. Stop waiting for an answer from that agent.
