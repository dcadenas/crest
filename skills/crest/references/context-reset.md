# Clear and renew an agent's context

Read before you run `clear`, `renew`, or `renew-cancel`.

## Clear

```sh
crest clear reviewer
crest clear --agent-id 2
```

Crest types the backend's clear command into the agent's block, then waits for proof that a new harness session started:

| Backend | Command | Proof |
| --- | --- | --- |
| `claude` | `/clear` | the harness hook reports a new session before `clear` returns |
| `pi`, `grok` | `/new` | same as `claude` |
| `codex`, `opencode`, `agy` | `/clear` | none; the next prompt starts the new session |

- For a backend that starts its next conversation on the next prompt, the old ID stops resolving after a successful or uncertain clear. Wait for a new report before reading that conversation. See [agy hook setup](lifecycle.md#native-agy) and [Codex thread binding](lifecycle.md#native-codex).
- Ordinary deliveries to the agent are held while a clear waits for proof.
- `clear` checks live OSC 7501 status before typing: if the block is in a modal (`blocked`) or active turn (`working`), it refuses without writing (`interactive_blocked` or `turn_active`).
- For `claude`, `pi`, and `grok` (`OnClear`), `clear` and `renew` refuse with `missing_native_session` if no `native_session_id` has been reported yet; install the hook or run `crest session-report` first.
- If proof never arrives, the clear ends `unknown`. Later clears then fail with `clear_unproven` until a `session-report` shows a new session.
- Proof depends on the harness hook (`hooks/crest-session-start.sh`) calling `crest session-report`. Without the hook, `claude`, `pi`, and `grok` clears cannot succeed.
- Other backends fail with `incompatible_runtime`.

## Renew

`renew` runs three steps: a prepare ask, a clear, then a resume prompt.

```sh
crest renew --prepare-prompt "Save state to NOTES.md" --prompt "Resume from NOTES.md" --on-timeout abort
crest renew --agent-id 2 --incarnation-id 5 --prepare-prompt "Checkpoint" --prompt "Continue" --on-timeout proceed --every 45m
crest renew-cancel <renew-id> --reason "superseded"
```

1. Crest sends the target an ask with `--prepare-prompt`. The target replies `--final` when its state is saved (resolved internally without echoing back into the pane).
2. Crest waits until any active turn completes (`idle` or `done`), then clears the context, holding ordinary deliveries until the clear completes.
3. Crest injects `<crest-system renew=…>` carrying `--prompt`, once. For `OnNextPrompt` backends (`codex`, `opencode`, `agy`), the envelope notes that rotation is confirmed once a new native session ID is reported, and the renew remains `injected` until that different ID arrives.

- Without `--agent-id` and `--incarnation-id`, renew acts on the calling agent. A target needs both ids; aliases are refused.
- `--on-timeout abort` stops the cycle if the prepare ask gets no final reply within `--prepare-timeout`. `--on-timeout proceed` clears anyway.
- `--every DUR` repeats the cycle. Its clock advances only while the agent is `working` or `blocked`, never while idle.
- If expected rotation does not arrive in `clearing` or `injected`, Crest emits `renew_clear_unproven` after the silence threshold and abandons the cycle (`aborted` on one-shot, next cycle on `--every`) after the abandon deadline, releasing held deliveries.
- Cancel with `crest renew-cancel`; plain `crest cancel` refuses the prepare ask. Only the requester, the target, or the operator can cancel, and not while the cycle is actively clearing unless it has already gone unproven (`renew_clear_unproven`).
