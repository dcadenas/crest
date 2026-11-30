#!/usr/bin/env bash
# Portable session hook for Claude Code / Codex / agy running inside Rex.
# Reads hook JSON on stdin if present (falling back to CLI/env args) and reports
# ($REX_BLOCK, backend, native_session_id) to crestd. Rex exports only $REX_BLOCK
# into blocks; crestd resolves the session from the block.
# agy hooks (camelCase payloads with `hookEventName`) must print a JSON object.
set -euo pipefail

AGY_STYLE=0
finish() {
    if [ "$AGY_STYLE" = 1 ]; then
        printf '{}\n'
    fi
    exit 0
}

if [ -z "${REX_BLOCK:-}" ]; then
    [ "${1:-}" = agy ] && AGY_STYLE=1
    finish
fi

BACKEND="${1:-${CREST_BACKEND:-unknown}}"
SESSION_ID="${2:-${CREST_NATIVE_SESSION_ID:-}}"
[ "$BACKEND" = agy ] && AGY_STYLE=1

if [ -z "$SESSION_ID" ] && [ ! -t 0 ]; then
    PAYLOAD="$(cat || true)"
    if [ -n "$PAYLOAD" ] && command -v jq >/dev/null 2>&1; then
        SESSION_ID="$(printf '%s' "$PAYLOAD" | jq -r '.session_id // .sessionId // .conversationId // empty' 2>/dev/null || true)"
        if [ -n "$(printf '%s' "$PAYLOAD" | jq -r '.hookEventName // empty' 2>/dev/null || true)" ]; then
            AGY_STYLE=1
        fi
        HOOK_BACKEND="$(printf '%s' "$PAYLOAD" | jq -r '.backend // empty' 2>/dev/null || true)"
        if [ -n "$HOOK_BACKEND" ] && [ "$BACKEND" = "unknown" ]; then
            BACKEND="$HOOK_BACKEND"
        fi
    fi
fi

if [ -n "$SESSION_ID" ]; then
    "${CREST_BIN:-crest}" session-report --session-id "$SESSION_ID" --backend "$BACKEND" >/dev/null 2>&1 || true
fi
finish
