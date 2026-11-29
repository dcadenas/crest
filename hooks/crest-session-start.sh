#!/usr/bin/env bash
# Portable SessionStart hook for Claude Code / Codex / OpenCode running inside Rex.
# Reads hook JSON on stdin if present (falling back to CLI/env args) and reports
# ($REX_SESSION, $REX_BLOCK, backend, native_session_id) to crestd.
set -euo pipefail

if [ -z "${REX_SESSION:-}" ] || [ -z "${REX_BLOCK:-}" ]; then
    exit 0
fi

BACKEND="${1:-${CREST_BACKEND:-unknown}}"
SESSION_ID="${2:-${CREST_NATIVE_SESSION_ID:-}}"

if [ -z "$SESSION_ID" ] && [ ! -t 0 ]; then
    PAYLOAD="$(cat || true)"
    if [ -n "$PAYLOAD" ] && command -v jq >/dev/null 2>&1; then
        SESSION_ID="$(printf '%s' "$PAYLOAD" | jq -r '.session_id // .sessionId // empty')"
        HOOK_BACKEND="$(printf '%s' "$PAYLOAD" | jq -r '.backend // empty')"
        if [ -n "$HOOK_BACKEND" ] && [ "$BACKEND" = "unknown" ]; then
            BACKEND="$HOOK_BACKEND"
        fi
    fi
fi

if [ -z "$SESSION_ID" ]; then
    exit 0
fi

"${CREST_BIN:-crest}" session-report --session-id "$SESSION_ID" --backend "$BACKEND" >/dev/null 2>&1 || true
