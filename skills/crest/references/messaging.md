# Message outcomes and reply obligations

Read when handling ambiguous deliveries, queued holds, reminders, or cancellations beyond the entry procedure.

Contents: [Method details](#method-details); [Delivery outcomes and holds](#delivery-outcomes-and-holds); [Reminders and cancellation](#reminders-and-cancellation).

Read [scheduling](scheduling.md) for delayed and repeating tells, and [pull-replies](pull-replies.md) for `--reply-delivery pull`.

## Method details

- `tell`: deliver one-way information to `<TARGET>` (alias or `--recipient-id ID`) with no reply obligation:

  ```sh
  crest tell coordinator --file ./update.md
  crest tell --recipient-id 1 --stdin <<'EOF'
  Finished verifying the patch.
  EOF
  ```

  For delayed or repeating tells, read [scheduling](scheduling.md).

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
  crest ask reviewer --remind-after-ms 900000 --file ./urgent.md
  crest ask reviewer --no-remind --file ./whenever.md
  ```

  Envelope written into the target Rex block:

  ```text
  <crest from=coord msg=5 reply-to=5>
  Review SPEC.md for consistency.
  </crest>
  ```

  Default reminder interval is `2700000` ms (45 minutes). Save the returned `message_id` (`5` above) for tracking, cancellation, or `crest ask-info 5`. To read replies programmatically instead of having them injected, read [pull-replies](pull-replies.md).

  For one-way operator messages without a Rex block, pass `--from-operator` to `crest tell` or `crest start --tell` (`ask` requires an identified agent sender).

- `reply`: answer an active ask (`--final` or `--progress`, never both):

  ```sh
  crest reply 5 --progress --body "reading SPEC.md now"
  crest reply 5 --final --file ./review.md
  ```

  `--progress` sets the obligation state to `in_progress` and leaves it open. `--final` moves the obligation to `resolved` only when delivery outcome commits `accepted`. Always pass the original ask ID (`reply-to=ID` from the envelope or `crest pending --mine`), not the `message_id` returned by an earlier `--progress` reply.

- `ask-info`: inspect the obligation record (`waiting_agent_id`, `owing_agent_id`, `state`, original `body`, reminder timestamps, cancellation metadata):

  ```sh
  crest ask-info 5
  ```

- `pending` lists open and `in_progress` questions in creation order. The `waiting_name` asked the question. The `owing_name` owes the answer. Both `--mine` and `--agent NAME` include questions in either direction and mark the selected agent's `unseen_cancellations` as seen. Use the unfiltered list for an overview.

  ```sh
  crest pending
  crest pending --mine
  crest pending --agent reviewer
  ```

## Delivery outcomes and holds

Every `tell`, `ask`, `reply`, and `cancel` returns a delivery receipt (and `crest` saves the last RPC JSON response to `$CREST_RECEIPT_PATH`, defaulting to `$XDG_RUNTIME_DIR/crest/last-response.ndjson`). `reply` exposes top-level `message_id`, `delivery_id`, and `outcome` mirroring `receipt`, alongside `obligation_state` and `receipt`. If a receipt looks unexpected, inspect `crest ask-info <id>` first before retrying rather than sending a second reply in the same command.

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

## Cross-host peers (`peer`)

Each machine runs its own `crestd` and Rex server. Reach another host's agents via `host:alias` or `--host LABEL` on `tell`, `ask`, `who`, and `start` (after `start --host` includes an explicit `--cwd`):

```sh
crest peer add mac ssh://alice@mac.local
crest peer sync-rex
crest peer list
crest peer rename mac studio
crest peer remove studio

crest who --host studio
crest tell studio:reviewer --file ./update.md
crest ask studio:reviewer --file ./task.md
crest start --host studio --cwd /Users/alice/code/app --backend codex --ask --file ./task.md
```

- `peer add` defaults to `rex_forward`, which tunnels the remote daemon's Unix socket over `rex -S <endpoint> forward new` and returns `"pairing": "pending"` while the handshake runs. Pass `--unix-socket PATH` for a direct local socket path.
- `peer list` includes live `tunnel` (`up`/`down`/`direct`), `pair_state` (`pending`/`paired`/`failed`), `queued_deliveries`, and any `last_error`.
- `peer rename <OLD> <NEW>` changes only Crest's local label without editing Rex's host list or dropping the live tunnel.
- Incoming asks appear as ordinary local asks (`<crest from=linux:coord msg=17 reply-to=17>`); answer them with the normal `crest reply 17 --final`.
- Federated asks use `inject` replies only; delayed/repeating `tell`s to peers are not supported yet.
