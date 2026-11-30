# Open Questions

Phase 2 (2.1–2.5) shipped the Kelpie parity surface: off-thread Rex executor, lifecycle/inspection/reminder commands, workspace-trust pre-authorization, block placement controls, delayed and repeating tells, `clear`/`renew`, and pull delivery with socket waiters. What remains open:

1. **Harness hooks for rotation proof:**
   - `clear` and `renew` on `OnClear` backends require `crest session-report` with a changed `native_session_id`. `hooks/crest-session-start.sh` provides it, but it is not yet wired into the local Claude Code, Codex, OpenCode, or `agy` configs, so live clears stay `clear_unproven` until it is.
2. **Live coding-agent harness soak tests:**
   - `tests/real_rex.rs` covers adopt/start/ask/reply/retire, placement with soft retire, and OSC 7501 `blocked` gating against a real `rex` server. Long-running multi-turn soak runs and live `clear`/`renew` across every harness are not yet verified.
3. **`unknown` incarnations left by a failed `retire --close-block` transport:**
   - When Rex drops mid-`block.close` while `crestd` is running, the incarnation moves `ready -> unknown` with an accepted start operation, so the snapshot settle rule (SPEC Crash Recovery 2) does not apply to it. It stays `unknown` until the operator acts.
4. **Optional `crestd` secondary listener:**
   - `crestd` listens on one Unix socket. Rex's own `--extra-listen` (tailnet) is configured on `rex.service`; whether `crestd` needs an equivalent is undecided.
5. **Optional A2A external gateway:**
   - Exposing Crest `ask` obligations as external A2A Tasks over HTTP when remote non-Rex services need to call into a local interactive Rex session.
