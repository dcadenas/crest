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

  - Without `--name`, Crest derives a name from the block's working directory.
  - Without `--backend`, Crest uses the block's foreground program (or `unknown`).
  - Crest sets the Rex block label when it is empty or a Rex default such as `shell`.
  - If the block already carries a different label, `adopt` fails with `label_conflict`.
  - Adopting a retired name in the same `home_cwd` continues that identity and its asks. A live holder blocks the name.
  - Use `--parentless` or `--parent-id ID` to set parentage.

- `start`: split or open a new Rex terminal block and launch a backend inside it:

  ```sh
  crest start --name reviewer --cwd /path/to/repo --backend codex
  crest start --name verifier --cwd /path/to/repo --backend claude --wait-ready --readiness-timeout-ms 10000 -- --model sonnet
  crest start --name worker --cwd /path/to/repo --backend codex --placement split --split-direction vertical --ask --body "review PR"
  ```

  - `--backend` defaults to `codex`. `--cwd` defaults to the caller's working directory.
  - Pass extra harness arguments after `--`, or with repeated `--arg VALUE`.
  - Placement: `--placement split|window|detached`, `--split-direction`, `--split-side`, `--anchor-block`, `--window-id`, `--window-label`, `--ratio`, `--focus`. Run `crest start --help` for values.
  - `--tell` or `--ask` delivers a first message once the agent is ready; `--settle-ms` adds a delay before it.
  - `--wait-ready` waits up to `--readiness-timeout-ms` (default `5000`) for the agent to report `idle`, `working`, or `blocked`.
  - Crest pre-authorizes workspace trust for `claude`, `codex`, `agy`, and `pi` so the agent does not stop on a trust prompt.
  - If a retired identity holds `--name`, `start` continues it only when `--cwd` matches its recorded `home_cwd`. A different directory is rejected.
  - A live (`starting`, `ready`, or `retiring`) holder blocks the name.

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

  The harness hooks call this automatically: `hooks/crest-session-start.sh` for Claude Code, Codex, and agy, and `hooks/opencode-crest-session.js` as an OpenCode TUI plugin.

- `who`, `whoami`, `name-info`, `attribution`, and `report`: inspect bound identities and fleet state:

  ```sh
  crest who [NAME | --rex-block ID | --agent-id ID | --incarnation-id ID] [--all] [--history | --resolve | --refresh]
  crest whoami
  crest name-info reviewer
  crest attribution [ALIAS | --rex-block ID | --agent-id ID | --incarnation-id ID] [--refresh]
  crest report [--live] [--active]
  ```

  - Bare `crest who` checks Rex and lists ready agents.
  - `--all` adds `retired`, `lost`, `failed`, `superseded`, and `unknown` incarnations.
  - `--history` lists every claimant and unresolved ask for one alias. `--resolve` picks the claimant a continuation would use.
  - `crest report` summarizes agents, open asks, held or unknown deliveries, and recent notices. `--live` checks Rex first; `--active` keeps only live seats and open work.

- `retire`: soft-retire a ready incarnation by default, or add `--close-block` to close the Rex block:

  ```sh
  crest retire reviewer
  crest retire --agent-id 2 --close-block
  crest retire --incarnation 5 --close-block
  ```

  Soft `retire` marks the incarnation `retired`, leaves the Rex block open (allowing later `adopt` or continuation), and transitions active obligations owed by that agent to `orphaned`. Passing `--close-block` declares retirement intent, calls Rex `block.close` on the exact `(rex_session_id, rex_block_id)`, and handles transport ambiguity via `unknown` + `recover`.

  `handoff` leaves the superseded predecessor's block running. To close it, run `crest retire --incarnation <superseded-id> --close-block`: only the block closes; the incarnation stays `superseded` and nothing is orphaned. Crest refuses (`seat_occupied`) if a live incarnation shares that block.

- Socket waiters (`waiter-register`, `waiter-retire`): read [socket-waiters](socket-waiters.md).

- Context reset (`clear`, `renew`, `renew-cancel`): read [context-reset](context-reset.md).

- `notice` and `notices`: record and inspect durable operator notices:

  ```sh
  crest notice --body "paused rollout to inspect logs"
  crest notices --limit 20
  ```

- `recover`: reconcile durable SQLite state after crashes or Rex restarts:

  ```sh
  crest recover
  ```

  - `recover` is safe to repeat. It moves interrupted launches and `submitted` deliveries to `unknown` and never resends them.
  - It then checks Rex: live blocks with a cleared label get their Crest name back, and missing or exited blocks become `lost`.
  - `crestd` runs the same recovery at startup.

## Addressing recovery

When `crest` reports `caller_unknown` inside a Rex block that has not been named yet:

1. Check `crest who --all` to verify whether a binding already exists on your `$REX_BLOCK`.
2. If you know an existing `agent_id` or `native_session_id` already bound to your seat, pass `--sender-id ID` or `--session NATIVE_ID` instead of creating a new identity.
3. Only if the current Rex block has no active Crest identity, run `crest adopt --name <alias>` from inside that block (or pass `--rex-session SID --rex-block BID`).

When a recipient alias fails with `not found` or `no ready agent`:

1. Inspect `crest who --all` and `rex blocks --session <sid>` (or `rex ls`).
2. If the peer block is still running without a Crest `ready` row (for example after an interrupted launch), run `crest recover` first, then `crest adopt` on that exact live `(rex_session_id, rex_block_id)` under the same `--name` so the logical identity continues.
3. If the block truly exited and obligations were orphaned, spin up a fresh seat with `crest start --name <alias> --cwd <same-home-cwd> --backend <kind>`.
