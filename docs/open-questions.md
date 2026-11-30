# Open Questions

Phase 2 (2.1–2.5) shipped the Kelpie parity surface: off-thread Rex executor, lifecycle/inspection/reminder commands, workspace-trust pre-authorization, block placement controls, delayed and repeating tells, `clear`/`renew`, and pull delivery with socket waiters. What remains open:

1. **Live coding-agent harness soak tests:**
   - Verified live on 2026-11-30 for Claude Code (session reported at launch; `crest clear` proved `on_clear` rotation), OpenCode 2.4.3 (session reported via the TUI plugin; the next prompt after `crest clear` rotated the session), and Codex 0.172 (its `SessionStart` hook fires only when a turn begins, so Codex now uses `on_next_prompt`; the next prompt after `crest clear` rotated the session). `agy` is deferred (no tokens; its wiring mirrors the verified harnesses), and long multi-turn soak runs are not yet verified. One early OpenCode prompt was accepted as `stalled` and never reached the input; it coincided with the since-fixed plugin load failure, and four later starts (including a tell sent immediately after `start --wait-ready`) all delivered `observed`. `tests/real_rex.rs` covers adopt/start/ask/reply/retire, placement with soft retire, and OSC 7501 `blocked` gating against a real `rex` server.
2. **Optional `crestd` secondary listener:**
   - `crestd` listens on one Unix socket. Rex's own `--extra-listen` (tailnet) is configured on `rex.service`; whether `crestd` needs an equivalent is undecided.
3. **Optional A2A external gateway:**
   - Exposing Crest `ask` obligations as external A2A Tasks over HTTP when remote non-Rex services need to call into a local interactive Rex session.
