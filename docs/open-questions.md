# Open Questions

Phase 2 (2.1–2.5) shipped the Kelpie parity surface: off-thread Rex executor, lifecycle/inspection/reminder commands, workspace-trust pre-authorization, block placement controls, delayed and repeating tells, `clear`/`renew`, and pull delivery with socket waiters. What remains open:

1. **Codex hook trust:**
   - `hooks/crest-session-start.sh` is wired into Claude Code (`SessionStart`), Codex (`SessionStart`), and agy (`SessionStart` + `PreInvocation`), and `hooks/opencode-crest-session.js` is registered as an OpenCode TUI plugin (`cli.json` for V2, `tui.jsonc` for V1; a server plugin cannot know which pane owns a session). Codex trusts hooks by hash, so its new entry stays inactive until approved inside Codex. Harnesses already running when the hooks were added do not report until restarted.
2. **Live coding-agent harness soak tests:**
   - Verified live on 2026-11-30 for Claude Code (session reported at launch; `crest clear` proved `on_clear` rotation) and OpenCode 2.4.3 (session reported via the TUI plugin; `crest clear` then the next prompt rotated the session). Codex (pending hook trust) and `agy` (out of quota) live clears, plus long multi-turn soak runs, are not yet verified. One early OpenCode prompt was accepted as `stalled` and never reached the input; it coincided with the since-fixed plugin load failure, and four later starts (including a tell sent immediately after `start --wait-ready`) all delivered `observed`. `tests/real_rex.rs` covers adopt/start/ask/reply/retire, placement with soft retire, and OSC 7501 `blocked` gating against a real `rex` server.
3. **Superseded handoff blocks stay open:**
   - `handoff` marks the predecessor `superseded` but leaves its Rex block and harness running, and `retire --close-block` only acts on `ready` incarnations, so Crest has no command to close a superseded block. This matches Kelpie, whose SPEC keeps `handoff` exact-ID and Ready-only and makes destructive cleanup "a separate explicit operation"; adding such an operation (for example `retire --close-block` accepting a superseded incarnation) is a new feature, not a parity gap.
4. **Optional `crestd` secondary listener:**
   - `crestd` listens on one Unix socket. Rex's own `--extra-listen` (tailnet) is configured on `rex.service`; whether `crestd` needs an equivalent is undecided.
5. **Optional A2A external gateway:**
   - Exposing Crest `ask` obligations as external A2A Tasks over HTTP when remote non-Rex services need to call into a local interactive Rex session.
