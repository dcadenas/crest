---
name: crest-diagnose
description: "Read Crest's durable SQLite record and live Rex state to settle what happened to a launch, message, delivery, obligation, or operator notice with exact millisecond timestamps. Use when an agent claims it missed a prompt, a delivery returned accepted or stalled or unknown without arriving, an obligation remains open, or a notice needs explaining."
---

# Diagnosing crest from SQLite and Rex

Crest persists durable intent before every external Rex RPC and records the resulting outcome. Almost every question of the form "did X reach Y, and when" has an exact answer in SQLite.

Open the live database read-only (`sqlite3 -readonly <db>`) and never write to it behind `crestd`. Find `<db>` from the running unit rather than guessing:

```sh
systemctl --user cat crestd.service
```

## Schema facts

All timestamps in `migrations/001_*.sql`+ are Unix epoch **milliseconds**. Render locally with `datetime(<col>/1000, 'unixepoch', 'localtime')`.

- `agents`: `id`, `public_name`, `home_cwd`, `parent_agent_id`, `parentless`, `delivery_transport` (`rex_prompt`, `socket_inbox`), `waiter_last_contact_ms`, `waiter_retired_at_ms`, `archived_at_ms`, `created_at_ms`.
- `incarnations`: `id`, `agent_id`, `rex_instance_id` (migration 008), `bound_foreground_pid` (migration 009, for shell-hosted agents), `rex_session_id`, `rex_block_id`, `backend_kind`, `native_session_id`, `native_session_updated_at_ms`, `pending_rename_name`, `backend_args_json`, `requested_model`, `requested_provider`, `requested_effort`, `supersedes_incarnation_id`, `last_prompt_submitted_at_ms`, `state` (`starting`, `ready`, `retiring`, `retired`, `lost`, `superseded`, `failed`, `unknown`), `start_operation_id`, `started_at_ms`, `ended_at_ms`.
- `operations`: `id`, `kind` (`start`, `adopt`, `retire`, `rename`, `handoff`, `prompt`, `clear`, `renew`), `agent_id`, `incarnation_id`, `idempotency_key`, `outcome` (`declared`, `submitted`, `accepted`, `succeeded`, `rejected`, `failed`, `superseded`, `unknown`), `intent_json`, `detail_json`, `response_json`, `created_at_ms`, `updated_at_ms`.
- `messages`: `id`, `kind` (`tell`, `ask`, `progress_reply`, `final_reply`, `reminder`, `system_cancellation`), `sender_agent_id`, `recipient_agent_id`, `reply_to_message_id`, `body`, `envelope_text`, `idempotency_key`, `created_at_ms`.
- `obligations`: `id`, `ask_message_id`, `waiting_agent_id`, `owing_agent_id`, `state` (`open`, `in_progress`, `resolved`, `cancelled`, `orphaned`), `resolving_message_id`, `cancelled_by_agent_id`, `cancellation_reason`, `remind_interval_ms`, `next_reminder_at_ms`, `snooze_until_ms`, `reminders_disabled`, `absent_since_ms`, `cancelled_waiting_surfaced`, `cancelled_owing_surfaced`, `reply_delivery` (`inject`, `pull`), `renew_id`, `created_at_ms`, `last_activity_at_ms`.
- `ask_pull_leases`: `id`, `ask_message_id`, `waiting_agent_id`, `active`, `claimed_at_ms`, `superseded_at_ms`.
- `ask_pull_events`: `seq`, `ask_message_id`, `message_id`, `delivery_id`, `event_kind` (`reply_progress`, `reply_final`, `cancelled`), `body`, `created_at_ms`, and since migration 006, nullable `sender_incarnation_id`, `sender_public_name`, `sender_source`.
- `clears`: `id`, `operation_id`, `agent_id`, `incarnation_id`, `backend_kind`, `command`, `rotation_timing`, `pre_clear_native_session_id`, `post_clear_native_session_id`, `settle_gap_ms`, `state` (`declared`, `submitted`, `awaiting_rotation`, `succeeded`, `failed`, `unknown`), `error_code`, `error_message`, `created_at_ms`, `submitted_at_ms`, `resolved_at_ms`.
- `renews`: `id`, `schedule_id`, `agent_id`, `incarnation_id`, `requester_agent_id`, `ask_message_id`, `prepare_prompt`, `resume_prompt`, `on_timeout`, `prepare_timeout_ms`, `due_at_ms`, `every_ms`, `active_remaining_ms`, `occupancy_sampled_at_ms`, `cycle`, `phase`, `prepare_deadline_ms`, `pre_clear_native_session_id`, `clear_submitted_at_ms`, `inject_submitted_at_ms`, `silence_notified`, `settle_gap_ms`, `termination_reason`, `created_at_ms`, `resolved_at_ms`.
- `renew_attempts`: `id`, `renew_id`, `incarnation_id`, `step` (`clear`, `inject`), `outcome` (`submitted`, `accepted`, `rejected`, `unknown`), `evidence_json`, `started_at_ms`, `resolved_at_ms`.
- `deliveries`: `id`, `message_id`, `target_agent_id`, `target_incarnation_id`, `delivery_transport` (`rex_prompt`, `socket_inbox`, `ask_pull`), `schedule_id`, `scheduled_at_ms`, `outcome` (`queued`, `submitted`, `accepted`, `failed`, `unknown`, `cancelled`), `submission_evidence` (`unchecked`, `observed`, `stalled`, `unobserved`), `hold_reason`, `error_message`, `cancellation_requester_agent_id`, `cancellation_reason`, `cancelled_at_ms`, `created_at_ms`, `updated_at_ms`.
- `schedules`: `id`, `kind` (`tell`, `renew`), `agent_id`, `incarnation_id`, `requester_agent_id`, `body`, `interval_ms`, `clock` (`wall`, `active`), `next_fire_at_ms`, `active_remaining_ms`, `occupancy_sampled_at_ms`, `cycle`, `state` (`active`, `cancelled`, `terminated`), `unavailable_notified`, `idempotency_key`, `created_at_ms`, `resolved_at_ms`, `termination_reason`.
- `schedule_firings`: `schedule_id`, `cycle`, `due_at_ms`, `fired_at_ms`, `outcome` (`materialized`, `target_unavailable`, `skipped`), `message_id`, `renew_id`, `detail`.
- `idempotency_records`: `idempotency_key`, `method`, `response_json`, `outcome`, `fingerprint`, `created_at_ms`.
- `operator_notices`: `id`, `kind`, `agent_id`, `incarnation_id`, `message_id`, `delivery_id`, `operation_id`, `summary`, `created_at_ms`.

## Queries that settle most reports

Inspect deliveries, correlated messages, and obligations in chronological order:

```sql
SELECT d.id AS del_id, d.message_id, m.kind, a_rec.public_name AS recipient,
       d.target_incarnation_id AS inc_id, d.outcome, d.submission_evidence,
       d.hold_reason, d.created_at_ms, d.updated_at_ms,
       d.updated_at_ms - d.created_at_ms AS elapsed_ms
FROM deliveries d
JOIN messages m ON m.id = d.message_id
JOIN agents a_rec ON a_rec.id = d.target_agent_id
ORDER BY d.id DESC LIMIT 20;
```

Check operation history for one agent or incarnation:

```sql
SELECT o.id, o.kind, o.incarnation_id, o.outcome, o.created_at_ms, o.updated_at_ms
FROM operations o
JOIN agents a ON a.id = o.agent_id
WHERE a.public_name = '<alias>'
ORDER BY o.created_at_ms;
```

Inspect active obligations and reminders:

```sql
SELECT o.ask_message_id, w.public_name AS waiting, ow.public_name AS owing,
       o.state, o.reminders_disabled, o.created_at_ms, o.last_activity_at_ms,
       o.next_reminder_at_ms
FROM obligations o
JOIN agents w ON w.id = o.waiting_agent_id
JOIN agents ow ON ow.id = o.owing_agent_id
WHERE o.state IN ('open', 'in_progress')
ORDER BY o.created_at_ms;
```

Inspect recent operator notices:

```sql
SELECT id, kind, agent_id, message_id, delivery_id, operation_id, summary, created_at_ms
FROM operator_notices
ORDER BY id DESC LIMIT 15;
```

## Three-way cross-check

Compare Crest SQLite, live Rex block state, and client receipt output before concluding what happened:

```sh
# 1. Crest durable record
crest who --all
crest ask-info <ask-id>

# 2. Live Rex state and screen buffer
rex ls
rex block ls -s <session>
rex capture -s <session> -b <block-id>
rex api call block.method '{"session_id":"<sid>","block_id":"<bid>","method":"program_status","args":{}}'

# 3. Last client RPC receipt
cat "${CREST_RECEIPT_PATH:-${XDG_RUNTIME_DIR}/crest/last-response.ndjson}"
```

## Interpreting outcomes accurately

- `outcome = 'accepted'` with `submission_evidence = 'observed'` means Rex accepted one input request and Crest observed root activity on that block. Look for an explicit reply or acknowledgment to confirm receipt by the agent.
- `outcome = 'accepted'` with `submission_evidence = 'stalled'` means Rex accepted the write, no OSC 7501 transition occurred within the observe window, and `crestd` logged a `submission_stalled` notice. Never resend blindly.
- `outcome = 'queued'` with `hold_reason = 'interactive_blocked'` means pre-flight OSC 7501 saw `state = 'blocked'` (such as a permission or trust dialog) and withheld terminal input intentionally.
- An `incarnation_lost` notice whose summary says the launch was `unknown` means no live Rex block carried the agent's name (and the recorded seat, if any, was gone) at the next snapshot; the start operation itself stays `unknown`. If a block with that name is live, the `unknown` incarnation is deliberately left alone: `crest adopt` from that block continues the same agent. A summary saying the incarnation was `unknown` after an interrupted effect means a bound seat (for example, one whose `retire --close-block` lost its Rex transport) was gone at the next snapshot; the interrupted operation stays `unknown`.
- `outcome = 'unknown'` means crash recovery or a dropped Rex transport occurred after `submitted`; quote the exact `created_at_ms` and `updated_at_ms` deltas and inspect Rex capture before deciding the next step.
