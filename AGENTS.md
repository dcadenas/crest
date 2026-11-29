# AGENTS.md

Short navigation map for agents working in `/home/daniel/code/crest`.

## Commands

Use an external target directory to keep the working tree clean:

```sh
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/crest-target"
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

Lints are strict workspace-wide: `clippy::pedantic`, `missing_debug_implementations`, and `unsafe_op_in_unsafe_fn`. Subprocess integration tests invoke real `crest` and `crestd` binaries via `env!("CARGO_BIN_EXE_...")`.

## Architecture & Module Map

Crest enforces a strict authority split between **Rex** (live runtime) and **Crest** (durable coordination):

- `src/domain.rs` — Positive `i64` newtype IDs (`AgentId`, `IncarnationId`, `OperationId`, `MessageId`, `DeliveryId`, `NoticeId`) and state enums.
- `src/name.rs` — Crest public alias grammar (`^[a-z][a-z0-9_-]{0,31}$`) and working-directory alias derivation.
- `src/paths.rs` — XDG/platform paths (`crest.sock`, `crest.sqlite3`, `last-response.ndjson`, Rex `server.sock`) and ambient `$REX_SESSION` / `$REX_BLOCK`.
- `src/envelope.rs` — Escaped `<crest …>`, `<crest-reminder …>`, and `<crest-system …>` terminal envelopes.
- `src/rex.rs` — Typed synchronous WebSocket-over-Unix-socket client for `rex.control.v1` (API revision 18).
- `src/store.rs` & `migrations/001_initial.sql` — SQLite WAL durable state, idempotency, obligations, recovery, and operator notices.
- `src/service.rs` — `CrestService` coordinating intent-before-effect ordering across `Store` and `RexClient`.
- `src/daemon.rs` & `src/bin/crestd.rs` — Foreground NDJSON daemon with non-blocking accept loop, tick delivery draining, and reminder sweeps.
- `src/cli.rs` & `src/bin/crest.rs` — CLI client, atomic receipt persistence (`last-response.ndjson`), and `crest --skill`.
- `src/test_fault.rs` — Allowlisted deterministic rendezvous points (`CREST_TEST_FAULT_POINTS` / `CREST_TEST_FAULT_SOCKET`) for `SIGKILL` tests.

## Non-Negotiable Invariants

1. **Normative contract:** [SPEC.md](SPEC.md) outranks convenience. Update it when changing contract behavior.
2. **Intent before effect:** Persist `submitted` in SQLite *before* writing Rex WebSocket frames.
3. **Never coerce `unknown`:** Crash recovery turns stranded `submitted` attempts into `unknown` + an operator notice and never blindly resends or re-spawns.
4. **Interactive modal safety:** Never inject into a Rex block whose OSC 7501 root status is `blocked`; keep the delivery `queued` (`hold_reason = "interactive_blocked"`).
5. **Exact seat & incarnation binding:** `(rex_session_id, rex_block_id)` anchors a seat; missing/default labels are repaired, while conflicting labels fail closed.

## Further Reading

- [SPEC.md](SPEC.md)
- [docs/rex-protocol.md](docs/rex-protocol.md)
- [docs/testing.md](docs/testing.md)
- [docs/open-questions.md](docs/open-questions.md)
- [skills/crest/SKILL.md](skills/crest/SKILL.md)
