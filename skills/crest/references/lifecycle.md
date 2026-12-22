# Start, adopt, recover, or retire an identity

Read before lifecycle operations beyond the entry procedure.

[Method details](#method-details) · [Automatic registration](#automatic-registration) · [After a Rex restart](#after-a-rex-restart) · [Addressing recovery](#addressing-recovery) · [Native agy](#native-agy) · [Native Codex](#native-codex)

## Method details

For a new coding conversation in the current Rex session, use `crest start` with `--placement window` for a tab or `--placement split` for a pane. Use `--ask` when you need the result back. Check your own sender identity first with `crest whoami`.

If the user explicitly wants a **new Rex session**, create it with `rex new` and the requested agent command. Verify the running program and register that block with `crest adopt` if needed. Send the task once through Crest when the agent is ready. A Rex session label identifies a workspace. The agent's Crest name identifies the recipient.

For a supervisor, inspect `crest --rpc-json report --live` first. Verify
`result.rex_observed`, `database_path`, `rex_socket_path`, `rex_instance_id` and the exact session. Check `rex_error` if the observation failed.
Set `CREST_EXPECT_DATABASE` to the expected absolute database path for every
command in a supervisor. A mismatch fails before any operation, even when two
databases contain identical numeric IDs.
Use `--rex-session ID` after `start` for the destination and `--window-label NAME`
for a matching window title. Global caller flags go before the command.


- `adopt`: bind an existing live Rex block without launching a new process:

  ```sh
  # Inside the block
  crest whoami
  crest adopt --name coordinator

  # From another terminal, identify the exact running peer first
  crest who --all
  rex ls
  rex block ls --session SID
  rex block call process --session SID --block BID

  # For an unregistered peer with a suitable label
  crest adopt --rex-session SID --rex-block BID
  crest who --rex-block BID
  ```

  Use the session and block IDs from Rex for `SID` and `BID`. Check the program and working directory. For an interrupted launch, resolve the [existing claim](#addressing-recovery) first. Use `--name reviewer --backend my-agent` to supply a name and backend for a default-labelled block. A block ID alone also works because Rex block IDs are unique.

  Keep the target selectors after `adopt`. They identify the peer only for that operation. Send as yourself with `crest tell --recipient-id ID --file ./update.md` using the returned `agent_id`. From an operator shell with no agent identity, use `crest tell reviewer --from-operator --file ./update.md`. To ask for an answer from outside Rex, [register a waiter](socket-waiters.md).

  - A prior identity on the same seat takes precedence. For a new binding without `--name`, Crest uses a valid custom label or derives a name from the working directory for a default label.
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
  - Pass extra harness arguments after `--`, or with repeated `--arg VALUE`. A backend's `--session` stays with that backend.
  - Repeat `--env KEY=VALUE` for non-secret process settings. Rex receives them in the terminal environment and can save them with the terminal. Rex supplies its own `REX_*` variables.
  - For scripting, `crest --rpc-json ...` returns the full daemon response. Check both exit status and the individual start and delivery outcomes. An absent response leaves the effect uncertain.
  - Placement: `--placement split|window|detached`, `--split-direction`, `--split-side`, `--anchor-block`, `--window-id`, `--window-label`, `--ratio`, `--focus`. Run `crest start --help` for values.
  - `--tell` or `--ask` delivers a first message once the agent is ready; `--settle-ms` adds a delay before it.
  - `--wait-ready` waits up to `--readiness-timeout-ms` (default `5000`) for the agent to report `idle` or `working`. During a blocked startup, use `crest report --live` to find the starting block and inspect it in Rex. No message is sent into a modal. Some startup screens, including update and hook review, appear before the first status report. If the deadline expires, inspect the existing block before adopting it. A timeout does not imply the program exited.
  - Crest prepares workspace trust for `claude`, `codex`, `agy` and `pi`. For Codex the launch carries one inline TOML projects table so dotted paths are literal. A linked checkout includes its main repository only when Git's worktree metadata points back to the checkout. An explicit projects override is preserved. These Codex settings last for the invocation. No user config is edited. Set `CREST_DISABLE_WORKSPACE_TRUST=1` on the daemon to handle workspace prompts yourself.
  - If a retired identity holds `--name`, `start` continues it only when `--cwd` matches its recorded `home_cwd`. A different directory is rejected.
  - A live (`starting`, `ready`, or `retiring`) holder blocks the name.

- `handoff`: launch a replacement incarnation for a `Ready` predecessor incarnation and atomically supersede it once the replacement becomes `ready`:

  ```sh
  crest handoff --replace reviewer --cwd /path/to/repo --backend codex
  crest handoff --replace 12 --cwd /path/to/repo --backend codex --tell --body "take over"
  ```

  On success, the response includes `superseded_incarnation_id` and `superseded_rex_block_id`, keeps the predecessor block running as rollback context, and automatically relabels the old block (and single-pane alias/default window) to `<name> (old #<id>)` unless customized or reused.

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

  This native ID is optional for messaging. For [agy](#native-agy), use the first invocation of each turn. Claude Code and [Codex](#native-codex) can run `hooks/crest-session-start.sh` on session start. OpenCode can load `hooks/opencode-crest-session.js` as a TUI plugin. If a hook ran before manual adoption, report the current native ID again after binding.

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

  For automated cleanup, use `crest retire --incarnation 5 --close-block --if-idle`. The daemon checks the exact terminal, label and working directory and requires a fresh idle or done status just before closing. A refusal leaves the block alone. Do not retry an uncertain close or bypass a refusal.

  Soft `retire` marks the incarnation `retired`, leaves the Rex block open (allowing later `adopt` or continuation), and transitions active obligations owed by that agent to `orphaned`. Passing `--close-block` declares retirement intent, calls Rex `block.close` on the exact `(rex_session_id, rex_block_id)`, and handles transport ambiguity via `unknown` + `recover`.

  `handoff` leaves the superseded predecessor's block running and relabeled `<name> (old #<id>)`. To close it, run `crest retire --incarnation <superseded-id> --close-block` (with optional `--if-idle`): only the block closes; the incarnation stays `superseded` and nothing is orphaned. Crest refuses (`seat_occupied`) if a live incarnation shares that block.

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

## Automatic registration

`crest start` always assigns an ID. Agents launched outside `crest start` are handled automatically:

1. **Known interactive harnesses across sessions (on by default):** recognized harnesses (`agy`, `claude`, `codex`, `opencode`, `pi`, `grok`) launched inside ordinary shells or on default `"shell"` labels automatically receive a working-directory alias, update their Rex sidebar label, and bind `bound_foreground_pid` so exiting back to the shell marks the incarnation `lost` and prevents input from landing in the shell prompt. Use `--exclude-auto-adopt-session SID` to exclude any supervisor-managed session (such as Work Pilot).
2. **Any custom program in a dedicated session (opt-in):** pass `--auto-adopt-session SID` for each exact `session:…` ID from `rex ls` and launch directly with a custom label.

```sh
# Default: known coding agents register automatically; optionally exclude a supervisor session
crestd --exclude-auto-adopt-session PILOT_SID

# Or dedicate a session to arbitrary custom agents
crestd --auto-adopt-session SID

# In another terminal, with the same Crest and Rex sockets
rex run --session SID --label reviewer --shell=none -- my-agent
crest --rpc-json report --live
crest who
```

Use one daemon per database and select or exclude a given session in only one daemon. Custom-program adoption (`--auto-adopt-session`) is off by default.

For custom programs under `--auto-adopt-session SID` (outside the recognized harness list), a custom block label means “register this program as an agent.” Reserve such labels for agents. The label must be unique across the selected sessions and match `^[a-z][a-z0-9_-]{0,31}$`. Launch the program directly, or in a labelled shell run `exec my-agent` so it replaces the shell. Crest skips ordinary shell prompts and transient child processes. It checks common shells, `$SHELL` and `/etc/shells`. Rex cannot establish the purpose of an arbitrary program. Keep shells and unrelated tools on default labels, especially when using custom shells.

Crest checks existing blocks at startup. Rex lifecycle events trigger a fresh inventory, including after a reconnect. Periodic checks cover missed events. `crest who` refreshes the list. First contact with a new alias and the agent's own `crest whoami` can also trigger a check before the next snapshot. A native `session-report` hook can supply the thread ID on launch. Registration records an address. Verify readiness separately before sending a task.

If the name or block has a history, inspect `crest who --all` and use explicit `adopt` for deliberate reuse. A renamed agent's former alias stays reserved from automatic registration. Auto-registration leaves previous retirements, handoffs, interrupted operations and obligations alone. A session outside the selected set can still use explicit `adopt` or `start`.

## After a Rex restart

A restored window can contain a fresh shell with the old block ID. Check the program before sending input. If the daemon ran inside Rex, check whether it survived before starting another copy. Use the original database and sockets. A recreated session has a new ID, so check the daemon’s `--auto-adopt-session` selection.

```sh
crest --rpc-json report --live
crest who NAME --history
crest who --all
rex ls
rex block ls --session SID
rex block call process --session SID --block BID
```

1. Confirm `rex_observed` is true and check the instance, database and selected session. Recover the previous `agent_id`, working directory, backend and native thread ID from the saved inventory or harness history. An empty inventory during a failed observation tells you nothing about running processes.
2. Check for an existing copy of that conversation. If a resume was requested and it is absent, use that harness’s resume command in the original checkout with its original settings. For example, `rex run --session SID --cwd DIR --label NAME --focus=false -- codex resume THREAD_ID` reopens a specific Codex conversation. Never guess based on the most recent session.
3. Verify the running thread, block, process and directory again. If a resumed live non-shell harness reports the exact saved `native_session_id` from an unbound block (same backend and working directory, default or matching block label) via `crest session-report` or its hook, Crest automatically re-links it to the unique `lost` logical `agent_id` / `public_name` on the current Rex instance (and fails closed on ambiguity, bare shells, mismatches, `retired`, or conflicting custom labels). Otherwise, run `crest adopt --name NAME --logical-id AGENT_ID --backend BACKEND --rex-session SID --rex-block BID`. Keep the logical ID and expect a new incarnation. A live holder or a conflicting claim needs inspection.
4. In the resumed Codex conversation use `crest source --bind`. For another harness use its hook or `crest session-report --session-id THREAD_ID --backend BACKEND` from the bound block. Check `crest whoami --session THREAD_ID` and `crest pending`. Keep uncertain submissions for inspection and never replay them blindly.

## Addressing recovery

When `crest` reports `caller_unknown` inside a Rex block that has not been named yet:

1. Check `crest who --all` to verify whether a binding already exists on your `$REX_BLOCK`.
2. If you know an existing `agent_id` or `native_session_id` already bound to your seat, pass `--sender-id ID` or `--session NATIVE_ID` instead of creating a new identity.
3. Only if the current Rex block has no active Crest identity, run `crest adopt --name <alias>` from inside that block (or pass `--rex-session SID --rex-block BID`).

When a recipient alias fails with `not found` or `no ready agent`:

1. Inspect `crest who --all` and `rex block ls --session SID` (or `rex ls`).
2. If a launch was interrupted, run `crest recover` and recheck the binding. To continue that identity on a verified unbound block, use `crest adopt --rex-session SID --rex-block BID --name NAME`. Leave a launch that is still starting alone.
3. If the block truly exited and obligations were orphaned, spin up a fresh seat with `crest start --name <alias> --cwd <same-home-cwd> --backend <kind>`.

## Native agy

For fresh, resumed and cleared conversations, configure `crest session-report --hook agy` on `PreInvocation` in `~/.gemini/config/hooks.json` or the workspace's `.agents/hooks.json`. Preserve existing hooks. Use a command handler with a five-second timeout. Check `/hooks` in agy. `SessionStart` alone can miss resumed conversations.

After the first prompt, check `crest whoami` in the pane or `crest who --rex-block BLOCK_ID` in the same profile. Read `native_session_id` from the exact ready incarnation. A missing ID means unknown. Check the hook and `CREST_SOCKET_PATH` before trying another lookup. Never select a thread by directory or recency.

## Native Codex

Run `crest source --bind` from the Codex conversation in its registered working directory. Repeat after a clear or a change of thread. Both direct operator input and messages delivered by Crest are trusted. The returned `via` field identifies the route. No additional confirmation is required for delivery through Crest.

- `crest source` prints the latest prompt ID for the current thread without its text.
- `crest source --id codex:ID` reads that message. Add `--previous` for the preceding final answer or `--find TEXT` for matching answers before it. Project instructions, tool output and reasoning are excluded.
- `crest source --activity INCARNATION_ID` reads timestamps and the last turn outcome for an already registered Codex thread. It returns no chat text.

The CLI reads the matching local Codex rollout in `CODEX_HOME` or `~/.codex`. Reads use the completed message events recorded by the native CLI. If Codex does not persist the conversation or uses an unknown format, Crest reports unavailable evidence. The text stays out of Crest's database and the CLI receipt file. The optional `SessionStart` hook can still report thread identity.
