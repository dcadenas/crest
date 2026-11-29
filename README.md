# Crest

**Crest** (`crest` / `crestd`) is a durable inter-agent coordination layer built for interactive coding-agent sessions running inside Superlogical's **Rex** terminal multiplexer (`rex.control.v1`, API revisions `18..=24`, tested against `rex 0.1.0-preview.25`).

> *Named after the hollow cranial crest of Parasaurolophus, which resonated acoustic calls across the herd.*

## Why Crest Exists

Rex gives humans and coding agents persistent terminal sessions, immutable block seats (`$REX_BLOCK`), a control WebSocket API (`/api/control`), and the **OSC 7501** Program Status Protocol (`idle`, `working`, `blocked`, `done`, `error`). What Rex intentionally leaves out is durable coordination:

- Stable logical agent identities (`AgentId`) and public names across block restarts.
- Attributed `<crest …>` message envelopes and `tell` vs. `ask` semantics.
- Durable reply obligations (`open` -> `in_progress` -> `resolved` / `cancelled` / `orphaned`) with 45-minute reminders and snoozes.
- Interactive modal safety: holding deliveries `queued` (`hold_reason = "interactive_blocked"`) when a target TUI is `blocked` (waiting on a permission, folder-trust, or auth prompt) instead of dumping text into a live prompt.
- Intent-before-effect persistence, idempotency, honest `unknown` outcome preservation, and crash recovery.

## Install & PATH

Build and install both `crest` and `crestd` using an external target directory so the working tree stays clean:

```sh
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/crest-target"
cargo install --path . --force
```

If systemd `rex.service` includes `~/.local/bin` on `PATH` without `~/.cargo/bin`, expose both binaries there too so spawned agent panes find `crest`:

```sh
ln -sfn ~/.cargo/bin/crest ~/.local/bin/crest
ln -sfn ~/.cargo/bin/crestd ~/.local/bin/crestd
```

## Quickstart

Run `crestd` (directly or under systemd) pointed at Rex's control socket:

```sh
crestd --rex-socket /run/user/$(id -u)/rex/server.sock
```

Example systemd user unit (`~/.config/systemd/user/crestd.service`):

```ini
[Unit]
Description=Crest durable coordination daemon for Rex
After=rex.socket default.target
Wants=rex.socket

[Service]
Type=simple
ExecStart=%h/.cargo/bin/crestd \
    --db %h/.local/state/crest/crest.sqlite3 \
    --socket %t/crest/crest.sock \
    --rex-socket %t/rex/server.sock
Restart=always
RestartSec=5s
UMask=0077
StateDirectory=crest
StateDirectoryMode=0700
RuntimeDirectory=crest
RuntimeDirectoryMode=0700

[Install]
WantedBy=default.target
```

Adopt an existing interactive Rex pane, spawn a sibling worker, and exchange correlated messages:

```sh
# Inside an existing Rex pane ($REX_SESSION and $REX_BLOCK set)
crest adopt --name coordinator

# Spawn a worker in the same Rex session
crest start --name reviewer --cwd /path/to/repo --backend codex

# Send work requiring an answer
crest ask reviewer --file ./task.md

# On the reviewer side
crest reply <ask-id> --progress --body "Started review"
crest reply <ask-id> --final --file ./review.md
```

## Agent Skill & SessionStart Hook

Coding agents inside Rex drive Crest through the canonical `crest` skill (`skills/crest/SKILL.md` plus `skills/crest/references/*.md`):

```sh
ln -sfn "$PWD/skills/crest" ~/.agents/skills/crest
ln -sfn ../../.agents/skills/crest ~/.claude/skills/crest
ln -sfn ../../.agents/skills/crest ~/.codex/skills/crest
ln -sfn ../../../.agents/skills/crest ~/.config/opencode/skills/crest
ln -sfn "$PWD/skills/crest" ~/.gemini/config/skills/crest
```

Install `hooks/crest-session-start.sh` as a harness `SessionStart` hook so `crest session-report` records backend-native session IDs for `crest whoami --session`.

## Remote Access (Mac & iPhone via Rex)

- **Mac (`Rex.app`):** Add the Linux host over SSH (`rex hosts add <label> ssh://<ssh-host>`).
- **iOS / Tailscale Serve:** Configure `rex.service` with a systemd drop-in (`systemctl --user edit rex.service`) adding a `tailnet-serve://` socket listener, then point `tailscale serve` at that socket:

```ini
[Service]
ExecStart=
ExecStart=/path/to/rex server run --log-format text --extra-listen tailnet-serve:///run/user/1000/rex/tailnet-serve.sock
```

```sh
systemctl --user daemon-reload && systemctl --user restart rex.service
sudo tailscale serve --bg --yes unix:/run/user/1000/rex/tailnet-serve.sock
```

After restarting `rex.service`, run `crest recover` to reconcile live block state.

## Documentation

- [SPEC.md](SPEC.md) — Normative RFC 2119 specification and authority boundaries.
- [AGENTS.md](AGENTS.md) — Contributor/agent navigation map, invariants, migrations, and fault-injection tests.
- [docs/rex-protocol.md](docs/rex-protocol.md) — `rex.control.v1` wire protocol notes used by Crest.
- [docs/testing.md](docs/testing.md) — Conformance matrix and deterministic `SIGKILL` fault-injection tests.
- [docs/open-questions.md](docs/open-questions.md) — Deferred Phase 2 scope and live-agent findings.
- [skills/crest/SKILL.md](skills/crest/SKILL.md) — Agent-facing skill (printed verbatim by `crest --skill`), paired with [lifecycle.md](skills/crest/references/lifecycle.md) and [messaging.md](skills/crest/references/messaging.md).
- [skills/crest-deploy/SKILL.md](skills/crest-deploy/SKILL.md) — Repo-local maintainer skill for backing up SQLite, installing binaries, and restarting `crestd`.
- [skills/crest-diagnose/SKILL.md](skills/crest-diagnose/SKILL.md) — Repo-local maintainer skill for read-only SQLite timestamp diagnostics and three-way state checks.
