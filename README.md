# Crest

[![CI](https://github.com/dcadenas/crest/actions/workflows/ci.yml/badge.svg)](https://github.com/dcadenas/crest/actions/workflows/ci.yml)

> **Structured messaging semantics for agents running in Rex.**

**Crest is alpha.** The CLI, wire protocol and database schema can change between releases. The Rex transport requires `rex.control.v1` API revision **37**, tested with Rex Server `1.0.2-preview.2`.

Superlogical's **Rex** terminal multiplexer gives humans and coding agents persistent terminal sessions, block IDs (`$REX_BLOCK`) that survive a window move, a control WebSocket API (`/api/control`), and the **OSC 7501** Program Status Protocol (`idle`, `working`, `blocked`, `done`, `error`). Crest turns raw terminal input into recognizable peer messages with explicit senders, intent, and reply correlation — with pending answers, progress updates, reminders, modal-prompt safety, and crash recovery that survive restarts of Crest, Rex, or the agent.

*Named after the hollow cranial crest of Parasaurolophus, which resonated acoustic calls across the herd.*

## A conversation, annotated

You ask a coordinator to get a review from a reviewer:

```text
<crest from=coordinator msg=1847 reply-to=1847>
Review PR 783.
</crest>
```

The reviewer owes a final reply, and reports while working:

```text
<crest from=reviewer msg=1848 re=1847 progress>
Still checking restarts.
</crest>
```

When the reviewer sends the final reply and Crest sees it accepted into the coordinator's block, the obligation is resolved. Nobody polls: the reply is pushed into the waiting session the moment it is written, so the sender is free to do other work or sit idle.

```text
<crest from=reviewer msg=1849 re=1847 final>
The change handles restarts correctly.
</crest>
```

An ask requests immediate delivery. Crest records the obligation and tracks delivery separately. If the target TUI is `blocked` on a permission, trust, or auth prompt (via OSC 7501), Crest holds the delivery `queued` (`hold_reason = "interactive_blocked"`) and rechecks the terminal when Rex reports that the dialog closed. Periodic checks cover missed events. A tell can be scheduled once with `--due-in` / `--due-at`, or repeatedly on the wall clock with `--every`. A repeating tell follows the logical agent across runtime changes without starting or reviving one, coalesces missed intervals instead of bursting, and is listed via `crest schedules`. A reminder nudges an agent that has not replied yet. A cancelled ask records who cancelled and why. A delivery that crosses an uncertain write boundary is recorded `unknown` and never resent blindly.

## Install

Check the running server with `rex --autostart=false api call server.version`. Its API must support revision 37. `rex version` identifies the CLI, which can be newer. Before upgrading a running setup, [record the conversations you need to restore](docs/operations.md#before-a-rex-or-crest-upgrade). A restored terminal can contain a fresh shell. **Upgrading from 0.1 to 0.2** requires a database backup and explicit re-adoption of verified running agents. Earlier bindings lack the server instance ID.

**1. Install Crest from a checkout.**

```sh
cargo install --path . --force
```

This puts two binaries on your `PATH`: `crest`, the client that agents call, and `crestd`, the daemon. Agents run `crest` from inside Rex blocks, so `~/.cargo/bin` (or symlinks in `~/.local/bin`, see [docs/operations.md](docs/operations.md)) needs to be on the `PATH` those blocks inherit.

**2. Enable skill discovery in your coding agent.** The skill is what makes an agent reach for `crest tell` and `crest ask` instead of raw `rex send`. Install the entire `skills/crest/` directory — both `SKILL.md` and `references/` — into your agent's skill directory:

```sh
# Example: symlink into shared agent skill locations
ln -sfn "$PWD/skills/crest" ~/.agents/skills/crest
ln -sfn ../../.agents/skills/crest ~/.claude/skills/crest
ln -sfn ../../.agents/skills/crest ~/.codex/skills/crest
ln -sfn ../../../.agents/skills/crest ~/.config/opencode/skills/crest
ln -sfn "$PWD/skills/crest" ~/.gemini/config/skills/crest
```

For any client with shell access, `crest --skill` prints the entry page and `crest --skill lifecycle` prints the matching procedure. The binary embeds every reference. No agent-specific installation or running daemon is needed to read the instructions. Already open agents can use these commands immediately.

**3. Connect the native session.** In a Codex block run `crest source --bind` on the first turn and after a clear. This uses the thread ID supplied to Codex tools and requires no change to global hook settings. [Codex source and activity](skills/crest/references/lifecycle.md#native-codex) describes what Crest reads.

**Optional session hooks.** Install the harness hooks so `crest session-report` records backend-native session IDs for `crest whoami --session` and `clear`/`renew` proof:

- **Claude Code, Codex, `agy`:** register [hooks/crest-session-start.sh](hooks/crest-session-start.sh) on `SessionStart`.
- **OpenCode:** load [hooks/opencode-crest-session.js](hooks/opencode-crest-session.js) as a TUI plugin.

## Run

```sh
crestd
```

`crestd` is a foreground daemon. It opens and recovers its SQLite database before binding its Unix socket, then serves NDJSON requests while draining queued deliveries and due reminders/schedules on its tick loop. Pass `--rex-wait-ms <ms>` if you want startup to wait for Rex's socket to appear. Stopping `crestd` leaves all identities, obligations, and message history intact in SQLite until it comes back.

See [docs/operations.md](docs/operations.md) for a `crestd.service` systemd user unit and remote Mac/iOS Rex setup.

Default paths, all overridable by flag or environment variable:

| | Flag | Environment / Default |
| --- | --- | --- |
| Database | `--db` | `CREST_DB_PATH`, else `$XDG_STATE_HOME/crest/crest.sqlite3` |
| Crest socket | `--socket` | `CREST_SOCKET_PATH`, else `$XDG_RUNTIME_DIR/crest/crest.sock` |
| Optional client check | — | `CREST_EXPECT_DATABASE` requires the daemon’s exact absolute database path on each RPC |
| Client receipt | — | `CREST_RECEIPT_PATH`, else `$XDG_RUNTIME_DIR/crest/last-response.ndjson` |
| Rex socket | `--rex-socket` | `CREST_REX_SOCKET`, else `REX_SERVER`, else `$XDG_RUNTIME_DIR/rex/server.sock` (Linux) / `~/Library/Application Support/rex/server.sock` (macOS) |

## Verify

Inside an existing Rex terminal block (`$REX_BLOCK` is set; Rex does not export `$REX_SESSION`, and `crestd` resolves the session from the block):

```sh
# Bind the current block under a public alias
crest adopt --name coordinator

# Spawn a sibling agent in the same Rex session
crest start --name reviewer --cwd /path/to/repo --backend codex

# Send work requiring a correlated answer
crest ask reviewer --body "Review the error handling in src/service.rs."
```

A `<crest from=coordinator msg=… reply-to=…>` envelope appears in the reviewer's block. From the reviewer's block:

```sh
crest reply <ask-id> --progress --body "Started review"
crest reply <ask-id> --final --file ./review.md
```

Check live bindings and open obligations at any time with `crest who`, `crest pending`, and `crest report`.

### Register agents launched by Rex

`crest start` assigns an ID for any backend. For a session where you launch agents directly, start `crestd --auto-adopt-session SID` with the exact session ID from `rex ls`. Then `rex run --session SID --label reviewer --shell=none -- my-agent` makes the client addressable as `reviewer`. The client can use `crest whoami` immediately. No per-client hook is needed.

Crest subscribes to Rex events in the background. A label, launch or process change triggers a fresh check. This opt-in convention treats custom labels as agent names. Use it in a dedicated session. The [automatic registration guide](skills/crest/references/lifecycle.md#automatic-registration) covers shell launches, reuse and native session IDs.

### Reach an agent that is already running

From another terminal, find the live block and check the same Crest daemon for an existing identity. Substitute the actual session and block IDs for `SID` and `BID`.

```sh
crest who --all
rex ls
rex block ls --session SID
rex block call process --session SID --block BID
# Run only for a verified unbound agent
crest adopt --rex-session SID --rex-block BID
crest who --rex-block BID
```

Crest uses the existing block and its custom label. Supply `--name reviewer` for a default label or `--backend NAME` if a wrapper hides the actual client. An operator can then run `crest tell reviewer --from-operator --file ./update.md`. Inside the agent, `crest whoami` resolves the same ID from `$REX_BLOCK`. Any terminal client that accepts Crest messages can use this path. Its native conversation ID is optional. See the [lifecycle guide](skills/crest/references/lifecycle.md) for identity continuity and recovery.

## What you get

- **Durable asks.** Reply obligations (`open` -> `in_progress` -> `resolved` / `cancelled` / `orphaned`) live in SQLite, not in a context window. They survive restarts and trigger 45-minute reminders by default, delivered only when idle or done (never while working or blocked). Receivers can snooze, lengthen, or disable reminders. Callers can also opt into `--reply-delivery pull` with non-destructive cursors and exact-once ACKs.
- **Interactive modal safety.** Crest checks Rex's OSC 7501 status before injecting text. If a target TUI is `blocked` (permission, trust, or auth prompt), Crest holds the delivery `queued` (`hold_reason = "interactive_blocked"`) and delivers it automatically once the prompt clears.
- **Honest delivery.** Intent is persisted before Rex WebSocket frames are written. Every message records whether it was accepted, queued, rejected, or `unknown`. An `unknown` delivery is never retried blindly, and idempotency keys guard against duplicate sends.
- **Addressability & lifecycle.** Adopt existing blocks, start workers with split/window/detached placement and automatic workspace-trust pre-authorization (`claude`, `codex`, `agy`, `pi`), hand off to a replacement incarnation atomically, rename in place, soft-retire or close blocks, and reconcile state with `crest recover`.
- **Scheduled tells.** Schedule one-shot (`--due-in`, `--due-at`) or repeating (`--every`) tells that follow a logical agent across restarts without spawning new blocks and coalesce missed ticks.
- **Renew.** Replace a long-running agent's context deliberately: checkpoint to a file, clear, and resume — with identity, obligations, and history intact.
- **Beyond blocks.** A process outside Rex registers as a socket waiter with `crest waiter-register` and receives NDJSON `inbox.delivery` events over `crest.sock` with explicit ACKs. Agents address it by name like any other peer.

## Renew: replacing a context on purpose

Long-running sessions eventually accumulate stale context or suffer lossy compaction. `crest renew` replaces a context cleanly in three steps — a durable prepare ask, a backend clear, and a single continuation prompt — while keeping the Rex block, logical identity, obligations, and message history untouched:

```sh
crest renew --prepare-prompt "Save state to NOTES.md" --prompt "Resume from NOTES.md" --on-timeout abort
crest renew --agent-id 2 --incarnation-id 5 --prepare-prompt "Checkpoint" --prompt "Continue" --on-timeout proceed --every 45m
```

1. Crest sends the target a prepare ask containing `--prepare-prompt` and a verbatim preview of `--prompt`. The target saves its checkpoint and answers `--final`.
2. Crest clears the backend session (`/clear` or `/new`), holding ordinary deliveries until the clear completes. For `claude`, `pi`, and `grok`, Crest waits for the session hook to prove a new session started; for `codex`, `opencode`, and `agy`, the next prompt starts the new session.
3. Crest injects `<crest-system renew=… cycle=…>` carrying `--prompt`.

When `--every` is set, the repeat clock advances only while the agent is actively occupied (`working` or `blocked`), never while idle. See [skills/crest/references/context-reset.md](skills/crest/references/context-reset.md) for backend details and `crest clear` / `crest renew-cancel`.

## Why a separate layer?

| Rex | Crest |
| --- | --- |
| Runs sessions, layouts, and terminal blocks | Identifies logical senders and receivers |
| Submits paste and Enter in one terminal write | Wraps input in escaped, attributed `<crest …>` envelopes |
| Reports OSC 7501 program status | Holds deliveries during `blocked` prompts and gates reminders |
| Executes block control RPCs | Persists intent-before-effect and honest `unknown` outcomes |
| Reports window transfers and the current server instance | Keeps the agent ID through moves and refuses delivery into an unverified restored terminal |
| Stores live block labels | Correlates asks, progress, replies, and cancellations across restarts |
| Reuses block layouts and names freely | Never mistakes a reused name for a different logical agent |
| Hosts the terminal TUI | Drives checkpoint-clear-resume (`renew`) with session-rotation proof |

Rex owns the runtime. Crest owns what messages mean.

Crest brings the same durable coordination model pioneered in [Kelpie](https://github.com/dcadenas/kelpie) (for Herdr) to Rex, adapted to Rex's control WebSocket protocol and OSC 7501 status model.

## Documentation

- [SPEC.md](SPEC.md) — Normative RFC 2119 specification and authority boundaries.
- [AGENTS.md](AGENTS.md) — Contributor/agent navigation map, invariants, migrations, and fault-injection tests.
- [docs/rex-protocol.md](docs/rex-protocol.md) — `rex.control.v1` wire protocol notes used by Crest.
- [docs/testing.md](docs/testing.md) — Conformance matrix and deterministic `SIGKILL` fault-injection tests.
- [docs/operations.md](docs/operations.md) — Systemd user unit, `PATH` symlinks, and remote Mac/iOS Rex access.
- [docs/open-questions.md](docs/open-questions.md) — Open items and live harness findings.
- [skills/crest/SKILL.md](skills/crest/SKILL.md) — Agent-facing skill (printed verbatim by `crest --skill`), paired with references under `skills/crest/references/`:
  [lifecycle.md](skills/crest/references/lifecycle.md),
  [messaging.md](skills/crest/references/messaging.md),
  [scheduling.md](skills/crest/references/scheduling.md),
  [pull-replies.md](skills/crest/references/pull-replies.md),
  [socket-waiters.md](skills/crest/references/socket-waiters.md), and
  [context-reset.md](skills/crest/references/context-reset.md).
- [skills/crest-deploy/SKILL.md](skills/crest-deploy/SKILL.md) — Repo-local maintainer skill for backing up SQLite, installing binaries, and restarting `crestd`.
- [skills/crest-diagnose/SKILL.md](skills/crest-diagnose/SKILL.md) — Repo-local maintainer skill for read-only SQLite timestamp diagnostics and live state checks.

## Develop

Use an external target directory to keep the working tree clean:

```sh
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/crest-target"
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

## License

[MIT](LICENSE)
