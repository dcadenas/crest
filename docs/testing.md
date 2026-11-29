# Testing & Conformance Matrix

All checks run with:

```sh
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/crest-target"
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

## Conformance Matrix

| Invariant / Feature | Test Location | Proof Mechanism |
| --- | --- | --- |
| Positive `i64` IDs reject `0`, negatives, UUIDs | `src/domain.rs` unit tests | Deserialization & `FromStr` failure assertions |
| Alias grammar & collision suffixing | `src/name.rs` unit tests | Sanitization, max-32 bounds, single suffixing |
| Envelope tag escaping (`&`, `<`, `>`) | `src/envelope.rs` unit tests | Forged `</crest>` body stays escaped |
| Path precedence & Rex `unix://` stripping | `src/paths.rs` unit tests | Env resolution unit checks |
| Idempotent `recover()` on stranded `submitted` rows | `src/store.rs` unit tests | Repeated `recover()` yields `0` changes on second call |
| `rex.control.v1` rev-18 handshake & RPCs | `tests/lifecycle_and_messaging.rs` | `FakeRexServer` enforcing WebSocket subprotocol & schemas |
| Seat adopt, start, `session-report`, `whoami --session` | `tests/lifecycle_and_messaging.rs` | Real `crestd` + `crest` subprocesses |
| `ask` → `pending` → `progress` → `final` | `tests/lifecycle_and_messaging.rs` | Obligation state transitions & envelope receipts |
| Interactive `blocked` modal holds delivery `queued` | `tests/lifecycle_and_messaging.rs` | `BlockedModal` -> `0` pastes -> flip `idle` -> drains on tick |
| `stalled` prompt creates notice without resend | `tests/lifecycle_and_messaging.rs` | `Stall` mode -> `submission_evidence == "stalled"` & `1` paste |
| Due reminders, snooze, and cancellation | `tests/lifecycle_and_messaging.rs` | Short reminder interval + `reminder-snooze` + `cancel` |
| Receipt persistence at `CREST_RECEIPT_PATH` | `tests/lifecycle_and_messaging.rs` | File contents match CLI JSON output |
| Kill at `deliver_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` at rendezvous -> restart delivers once (`1` paste) |
| Kill at `deliver_after_paste_before_enter` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` + notice, **never resent**, idempotent recover |
| Kill at `start_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` + notice, no duplicate block spawned |
| Embedded skill parity | `tests/skill_package.rs` | `crest --skill` byte-identical to `skills/crest/SKILL.md` |
| Live `rex 0.1.0-preview.25` adopt/start/ask/reply/retire | `tests/real_rex.rs` | Isolated `rex server run` + `rex capture` screen verification |
| Live `rex` OSC 7501 `blocked` modal gating & drain | `tests/real_rex.rs` | Real PTY `ESC ] 7501` -> `interactive_blocked` -> `idle` -> drains |
