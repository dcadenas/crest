# Open Questions & Phase 2 Scope

Items intentionally deferred past Phase 1 so the core Rex coordination slice stays clean and verifiable:

1. **`renew` (context clearing + re-seeding):**
   - Requires pairing `hooks/crest-session-start.sh` (`session-report`) with backend-specific clear commands (`/clear`, `/new`) and proving `native_session_id` rotation before injecting the resume prompt.
2. **Pull delivery (`inbox.claim` / `replies-claim`):**
   - Streaming NDJSON inbox connections and pull-based ask replies (`--reply-delivery pull`), useful for non-terminal orchestrators.
3. **Repeating schedules:**
   - Durable recurring `tell` policies and active-occupancy clocks.
4. **Live coding-agent harness soak tests:**
   - Core live `rex` server verification (`tests/real_rex.rs`) passes against `rex 0.1.0-preview.25` (API rev 24), and live 4-harness roundtrips (Claude Code <-> Codex CLI, OpenCode <-> `agy`) have been verified via the `crest` skill with OSC 7501 `observed` submissions. Remaining verification covers long-running multi-turn soak runs and `hooks/crest-session-start.sh` across every harness.
5. **Workspace-trust pre-authorization in `crest start`:**
   - Pre-authorizing trusted `home_cwd` folders for `claude`, `codex`, and `agy` so fresh panes do not pause on first-time folder-trust prompts before reaching `idle`.
6. **Layout / split controls in `crest start`:**
   - Supporting split direction or grid placement instead of always calling `session.new_split` horizontally from the caller's block.
7. **Optional A2A external gateway:**
   - Exposing Crest `ask` obligations as external A2A Tasks over HTTP when remote non-Rex services need to call into a local interactive Rex session.
