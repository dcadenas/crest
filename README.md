# Crest

**Crest** (`crest` / `crestd`) is a durable inter-agent coordination layer built for interactive coding-agent sessions running inside Superlogical's **Rex** terminal multiplexer (`rex.control.v1`, API revision 18).

> *Named after the hollow cranial crest of Parasaurolophus, which resonated acoustic calls across the herd.*

## Why Crest Exists

Rex gives humans and coding agents persistent terminal sessions, immutable block seats (`$REX_BLOCK`), a control WebSocket API (`/api/control`), and the **OSC 7501** Program Status Protocol (`idle`, `working`, `blocked`, `done`, `error`). What Rex intentionally leaves out is durable coordination:

- Stable logical agent identities (`AgentId`) and public names across pane restarts.
- Attributed `<crest …>` message envelopes and `tell` vs. `ask` semantics.
- Durable reply obligations (`open` → `in_progress` → `resolved` / `cancelled` / `orphaned`) with reminders and snoozes.
- Interactive modal safety: holding deliveries `queued` when a target TUI is `blocked` (waiting on a human permission, question, or auth prompt) instead of dumping text into a live prompt.
- Intent-before-effect persistence, idempotency, honest `unknown` outcome preservation, and crash recovery.

## Quickstart

Start the daemon (point `--rex-socket` or `REX_SERVER` at Rex's `server.sock`):

```sh
crestd --rex-socket /run/user/$(id -u)/rex/server.sock
```

Adopt an existing interactive Rex pane, start a sibling worker, and exchange correlated messages:

```sh
# Inside an existing Rex pane ($REX_SESSION and $REX_BLOCK set)
crest adopt --name coordinator

# Spawn a worker in the same Rex session
crest start --name reviewer --cwd /path/to/repo --backend codex

# Send work requiring an answer
crest ask reviewer --body "Review commit abc123 and report findings."

# On the reviewer side
crest reply <ask-id> --progress --body "Started review"
crest reply <ask-id> --final --file ./review.md
```

Install the `SessionStart` hook (`hooks/crest-session-start.sh`) in your agent harness so `crest session-report` tracks backend-native session IDs for `crest whoami --session`.

## Documentation

- [SPEC.md](SPEC.md) — Normative RFC 2119 specification and authority boundaries.
- [AGENTS.md](AGENTS.md) — Contributor/agent navigation map, build commands, and module ownership.
- [docs/rex-protocol.md](docs/rex-protocol.md) — `rex.control.v1` (API revision 18) wire protocol used by Crest.
- [docs/testing.md](docs/testing.md) — Conformance matrix and deterministic `SIGKILL` fault-injection tests.
- [docs/open-questions.md](docs/open-questions.md) — Deferred Phase 2 scope (`renew`, pull-inbox, repeating schedules, live Rex smoke tests).
- [skills/crest/SKILL.md](skills/crest/SKILL.md) — Agent-facing skill (printed verbatim by `crest --skill`).
