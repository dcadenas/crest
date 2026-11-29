# Open Questions & Phase 2 Scope

Items intentionally deferred past Phase 1 so the core Rex coordination slice stays clean and verifiable:

1. **`renew` (context clearing + re-seeding):**
   - Requires pairing `hooks/crest-session-start.sh` (`session-report`) with backend-specific clear commands (`/clear`, `/new`) and proving `native_session_id` rotation before injecting the resume prompt.
2. **Pull delivery (`inbox.claim` / `replies-claim`):**
   - Streaming NDJSON inbox connections and pull-based ask replies (`--reply-delivery pull`), useful for non-terminal orchestrators.
3. **Repeating schedules:**
   - Durable recurring `tell` policies and active-occupancy clocks.
4. **Live coding-agent harness soak tests (Claude Code / Codex / OpenCode inside Rex):**
   - Core live `rex` server verification (`tests/real_rex.rs`) is now implemented and passing against `rex 0.1.0-preview.25` (API rev 24) using isolated `/bin/sh -i` blocks. Remaining verification covers long-running interactive Claude Code / Codex / OpenCode panes with `hooks/crest-session-start.sh`.
5. **Optional A2A external gateway:**
   - Exposing Crest `ask` obligations as external A2A Tasks over HTTP when remote non-Rex services need to call into a local interactive Rex session.
