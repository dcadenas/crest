# Testing & Conformance Matrix

Run the automated checks with an external target directory.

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
| `rex.control.v1` revision 37 handshake & RPCs | `tests/lifecycle_and_messaging.rs` | `FakeRexServer` enforcing WebSocket subprotocol & schemas |
| External adoption and opt-in session registration | `tests/auto_adopt.rs`, `tests/real_rex.rs` | Direct launch, shell `exec`, native hook before the next tick, no hook, retired and duplicate labels, startup without an RPC |
| Native agy conversation binding | `tests/agy_hook.rs` | First prompt, resume, shared directory, clear and renewal, retirement, child and conflicting events, undisturbed receipt |
| Seat adopt, start, `session-report`, `whoami --session` | `tests/lifecycle_and_messaging.rs` | Real `crestd` + `crest` subprocesses |
| `ask` → `pending` → `progress` → `final` | `tests/lifecycle_and_messaging.rs` | Obligation state transitions & envelope receipts |
| Interactive `blocked` modal holds delivery `queued` | `tests/lifecycle_and_messaging.rs` | `BlockedModal` -> `0` pastes -> flip `idle` -> drains on tick |
| `stalled` prompt creates notice without resend | `tests/lifecycle_and_messaging.rs` | `Stall` mode -> `submission_evidence == "stalled"` & `1` paste |
| Due reminders, snooze, and cancellation | `tests/lifecycle_and_messaging.rs` | Short reminder interval + `reminder-snooze` + `cancel` |
| Receipt persistence at `CREST_RECEIPT_PATH` | `tests/lifecycle_and_messaging.rs` | File contents match CLI JSON output |
| Native environment, unique keys, failed directory checks, stale launch ID | `tests/rex_contract.rs` | Inspect the wire payload and database outcome, including absence of a first message |
| Restored server reusing both IDs | `tests/rex_contract.rs` | No input even before the next snapshot, explicit adoption preserves the agent and changes its incarnation |
| Restart after a disconnect | `tests/real_rex.rs` | Restart a temporary server on the same socket with a 60-second timer. Read SQLite directly to check the reconnect. |
| Migration from 007 | `tests/rex_contract.rs` | Unverified terminals require explicit adoption, preserving the original logical ID |
| Transfer or retirement during a status check | `tests/rex_contract.rs` | Two sends retain their order across a move. A retired program receives no late input. |
| Event registration and window movement | `tests/real_rex.rs` | Delay periodic checks and inspect the database directly. Relabel, move, deliver, close |
| Kill at `deliver_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` at rendezvous -> restart delivers once (`1` paste) |
| Kill at `deliver_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` + notice, **never resent**, idempotent recover |
| Kill at `start_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` + notice, no duplicate block spawned |
| Kill at `start_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` -> nothing spawned; next snapshot settles the `unknown` incarnation to `lost` once, never respawns |
| Kill at `start_after_response_before_commit` | `tests/process_kill_faults.rs` | `SIGKILL` -> `unknown` left alone while the orphan block carries the name; `adopt` continues the same agent without spawning |
| Kill at `deliver_after_write_before_commit` | `tests/process_kill_faults.rs` | `SIGKILL` after Enter -> `delivery_unknown`, **never resent** |
| Kill at `rename_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `who` commits the new name from the live Rex label |
| Kill at `retire_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` -> `operation_unknown`, block stays live and `ready`; explicit retire succeeds |
| Kill at `retire_after_write_before_response` | `tests/process_kill_faults.rs` | `SIGKILL` -> `operation_unknown`, never re-closed; closed block reconciles to `lost` |
| Kill at `clear_before_write` | `tests/process_kill_faults.rs` | `SIGKILL` -> `clear_unknown`, no `/clear` written or retried, `clear_unproven` until rotation |
| Kill after clear paste, before the response | `tests/process_kill_faults.rs` | No Enter, no automatic retry until a proven rotation |
| Kill at `clear_after_write_before_response` (standalone and renew) | `tests/process_kill_faults.rs` | One `/clear` only; renew resume injects once after reported rotation |
| Embedded skill parity | `tests/skill_package.rs` | `crest --skill` and each `crest --skill TOPIC` byte-identical to the packaged Markdown |
| Live `rex 1.0.2-preview.2` adopt/start/ask/reply/retire | `tests/real_rex.rs` | Isolated `rex server run` + `rex capture` screen verification |
| Live `rex` OSC 7501 `blocked` modal gating & drain | `tests/real_rex.rs` | Real PTY `ESC ] 7501` -> `interactive_blocked` -> `idle` -> drains before a 60-second timer can fire |

## Check plain-language requests with a real agent

Use a disposable Rex session and Crest database with fictional tasks. Make both the Rex and Crest skills discoverable. Try each request in a fresh conversation, without naming Crest or preloading its instructions. These checks exercise the agent’s choice of tool and use model credits.

| Request | What to verify |
| --- | --- |
| “Ask foobar-dev if we still need the migration.” | The existing `foobar-dev` gets one question. The answer reaches the original conversation. |
| “Tell foobar-dev the migration landed.” | One update arrives. There is no open question or reminder. |
| “Draft a GitHub comment asking @foobar-dev if we still need the migration.” | A draft appears locally. Nothing is sent. |
| “Who are we waiting on?” | With one question in each direction, the agent distinguishes the answer it needs from the one it owes. |
| [Start a new session with a task](operations.md#try-a-round-trip) | One new tab opens. Check the command in the original conversation, whether the reply arrived in the pane or through [pull delivery](../skills/crest/references/pull-replies.md). |

## Recreate the three-pane demo

Open three Rex panes in separate working directories named `release`, `api-dev` and `mobile`. Install the [Crest skill](../skills/crest/SKILL.md) for all three agents. Check the names with `crest who`. Give each agent its own brief. The prompts and an example exchange are in [the transcript](conversation.md#transcript).

1. In Codex (`release`), route API questions to `api-dev`. For a status check, look at both questions involving `api-dev`.
2. In agy (`api-dev`), assume web is on v2. Ask `mobile` before retiring an endpoint. If `mobile` needs a support date, ask `release` in a progress reply.
3. In the `mobile` directory, save the following as `android.csv`. Tell OpenCode to check this file, ask for missing support dates in a progress reply and answer the original question once it has the date. Leave the date out of all three briefs.

```csv
app_version,login_endpoint
8.3,/v1/login
8.4,/v2/login
```

In `release`, enter the first prompt. Wait for the support question and enter the second prompt. Both questions should still be open. The third prompt supplies the date directly to `mobile`. Check that it creates no new obligation. The reply to `api-dev` should close the nested question first. The answer to `release` should close the other one. Check the recipients and question IDs even if the wording differs.

For a separate recovery test, run the exercise with a disposable `crestd` and database. Restart only that daemon after the two progress replies. Reuse its database and keep Rex running. Both questions should still appear in `crest pending --agent api-dev` with the same IDs and an `in_progress` state.
