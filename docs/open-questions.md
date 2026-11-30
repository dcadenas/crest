# Open Questions

Phase 2 (2.1–2.5) shipped the Kelpie parity surface: off-thread Rex executor, lifecycle/inspection/reminder commands, workspace-trust pre-authorization, block placement controls, delayed and repeating tells, `clear`/`renew`, and pull delivery with socket waiters. What remains open:

1. **Codex hook trust:**
   - `hooks/crest-session-start.sh` is wired into Claude Code (`SessionStart`), Codex (`SessionStart`), and agy (`SessionStart` + `PreInvocation`), and `hooks/opencode-crest-session.js` is linked into OpenCode's plugins. Codex trusts hooks by hash, so its new entry stays inactive until approved inside Codex. Harnesses already running when the hooks were added do not report until restarted.
2. **Live coding-agent harness soak tests:**
   - Verified live on 2026-11-30 for Claude Code: a fresh `crest start --wait-ready` agent reported its native session at launch through the hook, and `crest clear` succeeded with proven rotation. Codex (pending hook trust), OpenCode, and `agy` live clears, plus long multi-turn soak runs, are not yet verified. `tests/real_rex.rs` covers adopt/start/ask/reply/retire, placement with soft retire, and OSC 7501 `blocked` gating against a real `rex` server.
3. **`unknown` incarnations left by a failed `retire --close-block` transport:**
   - When Rex drops mid-`block.close` while `crestd` is running, the incarnation moves `ready -> unknown` with an accepted start operation, so the snapshot settle rule (SPEC Crash Recovery 2) does not apply to it. It stays `unknown` until the operator acts.
4. **Optional `crestd` secondary listener:**
   - `crestd` listens on one Unix socket. Rex's own `--extra-listen` (tailnet) is configured on `rex.service`; whether `crestd` needs an equivalent is undecided.
5. **Optional A2A external gateway:**
   - Exposing Crest `ask` obligations as external A2A Tasks over HTTP when remote non-Rex services need to call into a local interactive Rex session.
