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
| External adoption and opt-in session registration | `tests/auto_adopt.rs`, `tests/real_rex.rs` | Direct launch, shell `exec`, native hook before the next tick, no hook, retired and duplicate labels, startup without an RPC |
| Seat adopt, start, `session-report`, `whoami --session` | `tests/lifecycle_and_messaging.rs` | Real `crestd` + `crest` subprocesses |
| `ask` → `pending` → `progress` → `final` | `tests/lifecycle_and_messaging.rs` | Obligation state transitions & envelope receipts |
| Interactive `blocked` modal holds delivery `queued` | `tests/lifecycle_and_messaging.rs` | `BlockedModal` -> `0` pastes -> flip `idle` -> drains on tick |
| `stalled` prompt creates notice without resend | `tests/lifecycle_and_messaging.rs` | `Stall` mode -> `submission_evidence == "stalled"` & `1` paste |
| Due reminders, snooze, and cancellation | `tests/lifecycle_and_messaging.rs` | Short reminder interval + `reminder-snooze` + `cancel` |
| Receipt persistence at `CREST_RECEIPT_PATH` | `tests/lifecycle_and_messaging.rs` | File contents match CLI JSON output |
| Kill at `deliver_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` at rendezvous -> restart delivers once (`1` paste) |
| Kill at `deliver_after_paste_before_enter` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` + notice, **never resent**, idempotent recover |
| Kill at `start_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` + notice, no duplicate block spawned |
| Kill at `start_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` -> nothing spawned; next snapshot settles the `unknown` incarnation to `lost` once, never respawns |
| Kill at `start_after_response_before_commit` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` left alone while the orphan block carries the name; `adopt` continues the same agent without spawning |
| Kill at `deliver_after_write_before_commit` | `tests/process_kill_faults.rs` | `SIGKILL` after Enter -> `delivery_unknown`, **never resent** |
| Kill at `rename_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `who` commits the new name from the live Rex label |
| Kill at `retire_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` -> `operation_unknown`, block stays live and `ready`; explicit retire succeeds |
| Kill at `retire_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `operation_unknown`, never re-closed; closed block reconciles to `lost` |
| Kill at `clear_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` -> `clear_unknown`, no `/clear` written or retried, `clear_unproven` until rotation |
| Kill at `clear_after_write_before_response` (standalone and renew) | `tests/process_kill_faults.rs` | One `/clear` only; renew resume injects once after reported rotation |
| Embedded skill parity | `tests/skill_package.rs` | `crest --skill` and each `crest --skill TOPIC` byte-identical to the packaged Markdown |
| Live `rex 0.1.0-preview.25` adopt/start/ask/reply/retire | `tests/real_rex.rs` | Isolated `rex server run` + `rex capture` screen verification |
| Live `rex` OSC 7501 `blocked` modal gating & drain | `tests/real_rex.rs` | Real PTY `ESC ] 7501` -> `interactive_blocked` -> `idle` -> drains |
