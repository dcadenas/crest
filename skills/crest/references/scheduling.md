# Delayed and repeating tells

Read before you send a `tell` with `--due-in`, `--due-at`, `--due-at-ms`, or `--every`, or before you run `schedules` or `schedule-cancel`.

## Send

```sh
crest tell worker --due-in 15m --body "follow-up"
crest tell worker --due-at 2026-12-01T12:00:00Z --body "release window"
crest tell worker --every 30m --body "check queue"
crest tell worker --due-in 5m --every 30m --body "first in 5m, then every 30m"
```

Durations are compact: `30s`, `15m`, `2h`. `--due-at` takes RFC 3339.

## One-shot delayed tells

- The delivery stays `queued` with `hold_reason = "scheduled"` until its due time.
- Cancel it before Crest writes it with `crest schedule-cancel --delivery-id <id> --reason TEXT`.
- If `crestd` was down past the due time, the delivery becomes `unknown` with a `missed_scheduled_delivery` notice. Crest never fires it late. Resend it yourself only if it is still relevant.

## Repeating schedules (`--every`)

- Missed intervals during downtime collapse into one firing on recovery.
- A cycle is skipped while the previous cycle's delivery is still `queued` or `submitted`. An `unknown` previous delivery does not block later cycles.
- While the target has no live block, Crest emits one `schedule_target_unavailable` notice per outage, not one per cycle.
- The schedule survives the target's restarts and handoffs.

## Inspect and cancel

```sh
crest schedules [--agent worker | --agent-id ID] [--all]
crest schedule-cancel <schedule-id> --reason "obsolete"
crest schedule-cancel --delivery-id <delivery-id> --reason "not needed"
```

`--all` includes cancelled and finished schedules. Only the requester, the target agent, or the operator can cancel.
