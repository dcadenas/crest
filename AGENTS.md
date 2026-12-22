# AGENTS.md

Guidance for coding agents and contributors working in this repository. [CLAUDE.md](CLAUDE.md) imports this file.

## Commands

Use an external target directory to keep the working tree clean:

```sh
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/crest-target"
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

Lints are strict workspace-wide: `clippy::pedantic`, `missing_debug_implementations`, and `unsafe_op_in_unsafe_fn`. Subprocess integration tests spawn real `crest` and `crestd` binaries via `env!("CARGO_BIN_EXE_...")`, so use `--all-targets`.

Targeted test runs:

```sh
cargo test --test federation
cargo test --test lifecycle_and_messaging
cargo test --test process_kill_faults
cargo test --test real_rex
cargo test --test skill_package
cargo test --lib store::tests::
```

`tests/real_rex.rs` runs automatically against a local `rex` binary when available on `PATH` and isolates its own temporary Rex server and sockets with control API 37. Set `CREST_SKIP_REAL_REX=1` only in environments without Rex.

## Architecture & Module Map

Crest enforces a strict **authority split**: **Rex** is the sole authority for live runtime facts (sessions, blocks, processes, `pwd`, block labels, OSC 7501 status); **Crest** is the sole authority for logical identities, `<crest …>` message envelopes, obligations, reminders, and crash recovery. Never cache live block liveness in Crest as ground truth; re-snapshot Rex.

- `src/domain.rs` — Positive `i64` newtype IDs (`AgentId`, `IncarnationId`, `OperationId`, `MessageId`, `DeliveryId`, `NoticeId`, `PeerId`) and state enums.
- `src/name.rs` — Crest public alias grammar (`^[a-z][a-z0-9_-]{0,31}$`), working-directory alias derivation, and default Rex block label detection (`""`, `"terminal"`, `"shell"`, `"untitled"`, etc.).
- `src/paths.rs` — XDG/platform paths (`crest.sock`, `crest.sqlite3`, `last-response.ndjson`, Rex `server.sock`) and ambient `$REX_BLOCK` (Rex exports no `$REX_SESSION`; `crestd` resolves it from the block binding or a fresh snapshot).
- `src/envelope.rs` — Escaped `<crest …>`, `<crest-reminder …>`, and `<crest-system …>` terminal envelopes (`<`, `>`, `&` XML-escaped).
- `src/rex.rs` and `src/rex/watch.rs` — `rex.control.v1` revision 37. Bootstrap without joining a session. A background watcher prompts fresh observations. Use native terminal environment options, per-operation launch keys and atomic prompt input. Verify the running Rex instance for targeted jobs.
- `src/rex_exec.rs` — Off-thread bounded Rex RPC executor with `Snapshot` (coalesced), `Session`, and `Block` lanes so `crestd` never stalls its accept/tick loop on slow Rex RPCs.
- `src/workspace_trust.rs` — Per-backend workspace trust pre-authorization (`claude`, `codex`, `agy`, `pi`).
- `src/store.rs` & `migrations/001_*.sql`..`011_*.sql` — SQLite WAL durable state, idempotency, obligations, schedules, recovery, and operator notices.
- `src/store_peer.rs` — Cross-host federation storage: local host identity, peers, `peer_remote` proxy agents, paired obligations, and inbound replay ledger.
- `src/store_renew.rs` — Context `clear` & `renew` durable state machines, active-occupancy sampling, silence/abandon sweeps, and crash recovery.
- `src/store_waiter.rs` — Socket-inbox waiter registration/retirement/streams, `ask_pull` leases, non-destructive cursors, and exact-once ACKs.
- `src/peer.rs` — Off-loop `PeerExec` worker pool and `PeerId`-keyed `rex forward` tunnel supervisor (eager keepalive, captured stderr, direct `unix_socket` transport).
- `src/time.rs` — Zero-dependency RFC 3339 timestamp and compact duration parser.
- `src/service.rs` — `CrestService` coordinating intent-before-effect ordering across `Store` and `RexClient`.
- `src/service/federation.rs` — Host-scoped routing (`host:alias` / `--host`), outbound/inbound peer RPCs, `peer rename`, remote `who`/`start`, and reminder forwarding.
- `src/daemon.rs` & `src/bin/crestd.rs` — Foreground NDJSON daemon: opens and recovers the store *before* binding the Unix socket, then serves a non-blocking accept loop with `tick()` delivery draining and reminder sweeps.
- `src/cli.rs` & `src/bin/crest.rs` — CLI client, atomic receipt persistence (`last-response.ndjson`), and `crest --skill`.
- `src/test_fault.rs` — Allowlisted deterministic fault-injection rendezvous points (`CREST_TEST_FAULT_POINTS` / `CREST_TEST_FAULT_SOCKET`) for `SIGKILL` tests.

## Non-Negotiable Invariants

1. **Normative contract:** [SPEC.md](SPEC.md) outranks convenience. Update [SPEC.md](SPEC.md) when changing contract behavior.
2. **Intent before effect:** Persist `submitted` in SQLite *before* writing Rex WebSocket frames (`deliver_before_write`, `start_before_write`, `retire_before_write`).
3. **Never coerce `unknown`:** Crash recovery moves stranded `submitted` attempts/deliveries to `unknown`, emits an operator notice, and never blindly resends prompts or re-spawns blocks.
4. **Interactive modal safety:** Never inject into a Rex block whose OSC 7501 root status is `blocked`; keep the delivery `queued` (`hold_reason = "interactive_blocked"`) until `crestd` tick sees it leave `blocked`.
5. **Exact seat & incarnation binding:** The Rex server instance and full block ID identify a live seat across session transfers. A restored or unverified instance requires fresh adoption (except a verified live non-shell harness reporting a unique `lost` `native_session_id` via `session-report`, which may auto-relink on the current Rex instance; bare restored shells never auto-relink). On that seat, default/empty Rex labels are repaired to `public_name`, while conflicting non-default labels fail closed.

## Migrations

`migrations/NNN_*.sql` files are embedded via `include_str!` and applied in version order inside `src/store.rs`, recorded in `schema_migrations`, and listed in `Cargo.toml`'s `include`. When adding a migration:

- Add the numbered SQL file under `migrations/`.
- Apply it at the next schema step in `src/store.rs`.
- Never rewrite prior external operation/delivery outcomes in SQLite; record superseding evidence instead.
- Check `skills/crest-diagnose/SKILL.md` for any schema facts affected.

## Fault-Injection & Live Tests

`tests/process_kill_faults.rs` spawns real `crestd` subprocesses, pauses deterministically over `CREST_TEST_FAULT_SOCKET` against a `FakeRexServer`, and sends `SIGKILL`. Registered fault points live in `src/daemon.rs` (`daemon_bound`), `src/service.rs` (`start_after_response_before_commit`, `deliver_before_write`), `src/peer.rs` (`peer_deliver_before_write`, `peer_deliver_after_write_before_response`), and `src/rex.rs` (`start_before_write`, `start_after_write_before_response`, `retire_before_write`, `retire_after_write_before_response`, `rename_before_write`, `rename_after_write_before_response`, `deliver_after_write_before_response`, `deliver_after_write_before_commit`, `clear_before_write`, `clear_after_paste_before_response`, `clear_after_write_before_response`). When adding a mutating Rex RPC, add matching fault points and kill tests. See [docs/testing.md](docs/testing.md).

## Skills

- **`skills/crest/`** — Agent-facing coordination skill: a short `SKILL.md` with trigger lines into one reference per procedure under `references/`. `SKILL.md` is embedded in `crest` via `include_str!`. `tests/skill_package.rs` checks it byte-for-byte against `crest --skill`, checks that every command is documented in `SKILL.md` or a reference, and checks that every command appears in `crest --help` with a working `crest <command> --help` (`src/cli_help.rs`). When you add a command, add its entry to `src/cli_help.rs` and document it in the matching reference. `Cargo.toml` packages both `SKILL.md` and `skills/crest/references/*.md`.
- **`skills/crest-deploy/` & `skills/crest-diagnose/`** — Maintainer skills for working *on* Crest itself (kept outside the crate `include` list). Symlinked locally under git-ignored `.agents/skills/` and `.claude/skills/`.

## Further Reading

- [SPEC.md](SPEC.md)
- [docs/rex-protocol.md](docs/rex-protocol.md)
- [docs/testing.md](docs/testing.md)
- [docs/open-questions.md](docs/open-questions.md)
- [skills/crest/SKILL.md](skills/crest/SKILL.md)
