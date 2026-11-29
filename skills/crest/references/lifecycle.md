# Start, adopt, recover, or retire an identity

Read before lifecycle operations beyond the entry procedure.

Contents: [Method details](#method-details); [Addressing recovery](#addressing-recovery).

## Method details

- `adopt`: bind an existing live Rex block without launching a new process:

  ```sh
  crest adopt --name coordinator
  crest adopt --rex-session "$REX_SESSION" --rex-block "$REX_BLOCK" --name task-foo --backend claude
  ```

  If `--name` is omitted, Crest derives an aligned name from the block's `cwd`. If `--backend` is omitted, Crest uses the block's observed `foreground_name` (or `unknown`). Crest sets the Rex block label when the live label is empty or a default Rex label (`shell`, etc.); if the block already holds a different non-default label, `adopt` fails closed with `label_conflict`. Adopting an ended name in the same `home_cwd` continues that logical identity; a live holder blocks the name.

- `start`: split or open a new Rex terminal block and launch a backend inside it:

  ```sh
  crest start --name reviewer --cwd /path/to/repo --backend codex
  crest start --name verifier --cwd /path/to/repo --backend claude --wait-ready --readiness-timeout-ms 10000 -- --model sonnet
  ```

  `--backend` defaults to `codex` and `--cwd` defaults to the caller's working directory. Pass extra command arguments after `--` (or repeated `--arg VALUE`). Crest anchors the split to the caller's live placed block when available, writes durable launch intent before calling Rex (`session.create_block`), and commits `ready` after the block opens. Add `--wait-ready` to wait for OSC 7501 `program_status` readiness (`idle`, `working`, or `blocked`) up to `--readiness-timeout-ms` (default `5000` ms).

  If an ended identity already holds `--name`, `start` continues that logical agent only when `--cwd` matches its recorded `home_cwd`; starting under that name from a different directory is rejected. A live (`declared`/`starting`/`ready`/`unknown`) holder blocks the name.

- `session-report`: record the harness native session ID for an already bound seat so `crest --session NATIVE_ID` and `crest whoami --session NATIVE_ID` resolve even when `$REX_SESSION` / `$REX_BLOCK` are absent:

  ```sh
  crest session-report --session-id <native-id> --backend claude
  ```

  Install `hooks/crest-session-start.sh` as a harness `SessionStart` hook to report native session IDs automatically inside Rex panes.

- `who` and `whoami`: inspect bound identities:

  ```sh
  crest who
  crest who reviewer
  crest who --all
  crest whoami
  ```

  Bare `crest who` reconciles against a fresh Rex snapshot and lists active/ready agents; `--all` includes historical (`ended`, `lost`, `failed`, `superseded`) incarnations. `crest whoami` resolves the caller from `--sender-id`, `--session`, or `$REX_SESSION` + `$REX_BLOCK`.

- `retire`: close the bound Rex block and end its ready incarnation:

  ```sh
  crest retire reviewer
  crest retire --agent-id 2
  ```

  Crest declares retirement, calls Rex `block.close` on the exact recorded `(rex_session_id, rex_block_id)`, marks the incarnation `ended`, and transitions active obligations involving that agent to `orphaned`. If `block.close` is rejected, retirement commits `rejected` and fails; if the transport fails mid-write, it commits `unknown` until `recover` reconciles live Rex state.

- `recover`: reconcile durable SQLite state after crashes or Rex restarts:

  ```sh
  crest recover
  ```

  `recover` is idempotent: it moves abandoned `declared`/`starting` launches and `submitted` deliveries to `unknown` (never blindly re-sending writes that may have hit Rex), then takes a fresh Rex snapshot. Live blocks with a cleared/default Rex label have their Crest `public_name` re-projected; missing or exited blocks end cleanly.

## Addressing recovery

When `crest` reports `caller_unknown` inside a Rex block that has not been named yet:

1. Check `crest who --all` to verify whether a binding already exists on your `$REX_SESSION` and `$REX_BLOCK`.
2. If you know an existing `agent_id` or `native_session_id` already bound to your seat, pass `--sender-id ID` or `--session NATIVE_ID` instead of creating a new identity.
3. Only if the current Rex block has no active Crest identity, run `crest adopt --name <alias>` from inside that block (or pass `--rex-session SID --rex-block BID`).

When a recipient alias fails with `not found` or `no ready agent`:

1. Inspect `crest who --all` and `rex blocks --session <sid>` (or `rex ls`).
2. If the peer block is still running without a Crest `ready` row (for example after an interrupted launch), run `crest recover` first, then `crest adopt` on that exact live `(rex_session_id, rex_block_id)` under the same `--name` so the logical identity continues.
3. If the block truly exited and obligations were orphaned, spin up a fresh seat with `crest start --name <alias> --cwd <same-home-cwd> --backend <kind>`.
