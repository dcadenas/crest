# Start, adopt, recover, or retire an identity

Read before lifecycle operations beyond the entry procedure.

Contents: [Method details](#method-details); [Addressing recovery](#addressing-recovery).

## Method details

- `adopt`: bind an existing live Rex block without launching a new process:

  ```sh
  crest adopt --name coordinator
  crest adopt --name task-foo --backend claude   # seat from $REX_BLOCK; pass --rex-session/--rex-block only from outside the block
  crest adopt --name task-foo --logical-id 4 --parentless
  ```

  If `--name` is omitted, Crest derives an aligned name from the block's `cwd`. If `--backend` is omitted, Crest uses the block's observed `foreground_name` (or `unknown`). Crest sets the Rex block label when the live label is empty or a default Rex label (`shell`, etc.); if the block already holds a different non-default label, `adopt` fails closed with `label_conflict`. Adopting a retired name in the same `home_cwd` (and matching `--logical-id` if given) continues that logical identity; a live holder blocks the name. Use `--parentless` or `--parent-id ID` to set explicit parentage.

- `start`: split or open a new Rex terminal block and launch a backend inside it:

  ```sh
  crest start --name reviewer --cwd /path/to/repo --backend codex
  crest start --name verifier --cwd /path/to/repo --backend claude --wait-ready --readiness-timeout-ms 10000 -- --model sonnet
  crest start --name worker --cwd /path/to/repo --backend codex --placement split --split-direction vertical --ask --body "review PR"
  ```

  `--backend` defaults to `codex` and `--cwd` defaults to the caller's working directory. Pass extra command arguments after `--` (or repeated `--arg VALUE`). Placement supports `--placement split|window|detached`, `--split-direction horizontal|vertical`, `--split-side before|after`, `--anchor-block ID`, `--window-id ID`, `--window-label TEXT`, `--ratio FLOAT`, and `--focus`. Supports `--parentless` / `--parent-id`, `--logical-id`, `--requested-model` / `--requested-provider` / `--requested-effort`, workspace trust pre-authorization (`claude`, `codex`, `agy`, `pi`), and atomic initial messaging (`--tell` / `--ask` with optional `--settle-ms`). Add `--wait-ready` to wait for OSC 7501 `program_status` readiness (`idle`, `working`, or `blocked`) up to `--readiness-timeout-ms` (default `5000` ms).

  If a retired identity already holds `--name`, `start` continues that logical agent only when `--cwd` matches its recorded `home_cwd` (and `--logical-id` matches if supplied); starting under that name from a different directory is rejected. A live (`starting`/`ready`/`retiring`) holder blocks the name.

- `handoff`: launch a replacement incarnation for a `Ready` predecessor incarnation and atomically supersede it once the replacement becomes `ready`:

  ```sh
  crest handoff --replace reviewer --cwd /path/to/repo --backend codex
  crest handoff --replace 12 --cwd /path/to/repo --backend codex --tell --body "take over"
  ```

- `rename`: atomically update a `Ready` agent's public alias and Rex block label:

  ```sh
  crest rename reviewer --name reviewer-v2
  crest rename --name my-new-name
  ```

  Fails closed if `--name` is already held live. Persists `pending_rename_name` before mutating the Rex block label so `recover` reconciles cleanly across crashes.

- `session-report`: record the harness native session ID for an already bound seat so `crest --session NATIVE_ID` and `crest whoami --session NATIVE_ID` resolve even when `$REX_BLOCK` is absent:

  ```sh
  crest session-report --session-id <native-id> --backend claude
  ```

  Install `hooks/crest-session-start.sh` as a harness `SessionStart` hook to report native session IDs automatically inside Rex panes.

- `who`, `whoami`, `name-info`, `attribution`, and `report`: inspect bound identities and fleet state:

  ```sh
  crest who [NAME | --rex-block ID | --agent-id ID | --incarnation-id ID] [--all] [--history | --resolve | --refresh]
  crest whoami
  crest name-info reviewer
  crest attribution [ALIAS | --rex-block ID | --agent-id ID | --incarnation-id ID] [--refresh]
  crest report [--live] [--active]
  ```

  Bare `crest who` reconciles against a fresh Rex snapshot and lists active/ready agents; `--all` includes historical (`retired`, `lost`, `failed`, `superseded`, `unknown`) incarnations; `--history` lists claimants and unresolved obligations for an alias; `--resolve` selects continuation lineage; `--refresh` forces live attribution inspection. `crest report` summarizes agents, incarnations, open asks, queued/unknown deliveries, and recent notices (`--live` reconciles with Rex; `--active` filters to live seats/open work).

- `retire`: soft-retire a ready incarnation by default, or add `--close-block` to close the Rex block:

  ```sh
  crest retire reviewer
  crest retire --agent-id 2 --close-block
  crest retire --incarnation 5 --close-block
  ```

  Soft `retire` marks the incarnation `retired`, leaves the Rex block open (allowing later `adopt` or continuation), and transitions active obligations owed by that agent to `orphaned`. Passing `--close-block` declares retirement intent, calls Rex `block.close` on the exact `(rex_session_id, rex_block_id)`, and handles transport ambiguity via `unknown` + `recover`.

  `handoff` leaves the superseded predecessor's block running. To close it, run `crest retire --incarnation <superseded-id> --close-block`: only the block closes; the incarnation stays `superseded` and nothing is orphaned. Crest refuses (`seat_occupied`) if a live incarnation shares that block.

- `waiter-register` and `waiter-retire`: manage `socket_inbox` logical agents with no Rex terminal block:

  ```sh
  crest waiter-register --name bot --parentless
  crest waiter-retire bot
  crest waiter-retire --logical-id 9
  ```

  `waiter-register` allocates a `socket_inbox` logical agent (`addressable: true`, `incarnation_id: null`). Socket clients connect to `crestd.sock`, send `{"method":"inbox.claim","params":{"agent_id":ID}}`, receive due `queued` deliveries as `inbox.delivery` NDJSON events, and acknowledge them with `{"method":"inbox.ack","params":{"delivery_id":ID}}`. Disconnecting preserves queued deliveries and starts `--waiter-grace-ms` expiry; `waiter-retire` ends targeting, marks queued socket deliveries `target_unavailable`, cancels open waiter-waiting asks, and notifies owing Rex blocks.

- `clear`, `renew`, and `renew-cancel`: reset harness context or schedule prepare/clear/resume cycles:

  ```sh
  crest clear reviewer
  crest renew --agent-id 2 --incarnation-id 5 --prepare-prompt "Save state" --prompt "Resume work" --on-timeout abort
  crest renew --prepare-prompt "Checkpoint" --prompt "Continue" --on-timeout proceed --every 45m
  crest renew-cancel <renew-id> --reason "superseded"
  ```

  `clear` submits `/clear` (`claude`, `codex`, `agy`, `opencode`) or `/new` (`pi`, `grok`) and waits for rotation proof (`OnClear` backends `claude`, `codex`, `pi`, `grok` require `crest session-report` with a new `native_session_id`; `clear_unproven` blocks subsequent clears until rotation). `renew` requires exact `--agent-id` + `--incarnation-id` (or defaults to self), delivers a target-owed prepare ask, holds ordinary deliveries while clearing, injects `<crest-system renew=…>` once rotated, and enforces active-occupancy clocks (`--every` ticks only while OSC 7501 is `working`/`blocked`). Only `renew-cancel` by the requester or target cancels a non-clearing renew (`cancel` refuses `renew_prepare_ask`).

- `notice` and `notices`: record and inspect durable operator notices:

  ```sh
  crest notice --body "paused rollout to inspect logs"
  crest notices --limit 20
  ```

- `recover`: reconcile durable SQLite state after crashes or Rex restarts:

  ```sh
  crest recover
  ```

  `recover` is idempotent: it moves abandoned `declared`/`starting` launches and `submitted` deliveries to `unknown` (never blindly re-sending writes that may have hit Rex), then takes a fresh Rex snapshot. Live blocks with a cleared/default Rex label have their Crest `public_name` re-projected; missing or exited blocks end cleanly.

## Addressing recovery

When `crest` reports `caller_unknown` inside a Rex block that has not been named yet:

1. Check `crest who --all` to verify whether a binding already exists on your `$REX_BLOCK`.
2. If you know an existing `agent_id` or `native_session_id` already bound to your seat, pass `--sender-id ID` or `--session NATIVE_ID` instead of creating a new identity.
3. Only if the current Rex block has no active Crest identity, run `crest adopt --name <alias>` from inside that block (or pass `--rex-session SID --rex-block BID`).

When a recipient alias fails with `not found` or `no ready agent`:

1. Inspect `crest who --all` and `rex blocks --session <sid>` (or `rex ls`).
2. If the peer block is still running without a Crest `ready` row (for example after an interrupted launch), run `crest recover` first, then `crest adopt` on that exact live `(rex_session_id, rex_block_id)` under the same `--name` so the logical identity continues.
3. If the block truly exited and obligations were orphaned, spin up a fresh seat with `crest start --name <alias> --cwd <same-home-cwd> --backend <kind>`.
