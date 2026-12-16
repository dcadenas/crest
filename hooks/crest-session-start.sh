#!/usr/bin/env bash
# Portable session hook for Claude Code / Codex / agy / Grok running inside Rex.
# Reads hook JSON on stdin if present (falling back to CLI/env args) and reports
# ($REX_BLOCK, backend, native_session_id) to crestd. Rex exports only $REX_BLOCK
# into blocks; crestd resolves the session from the block.
# For agy use `crest session-report --hook agy` on PreInvocation. Delegate
# existing script registrations to the same parser and incarnation checks.
set -euo pipefail

CREST="${CREST_BIN:-}"
if [ -z "$CREST" ]; then
    if command -v crest >/dev/null 2>&1; then
        CREST=crest
    elif [ -n "${HOME:-}" ] && [ -x "$HOME/.local/bin/crest" ]; then
        CREST="$HOME/.local/bin/crest"
    else
        CREST=crest
    fi
fi

AGY_STYLE=0
finish() {
    if [ "$AGY_STYLE" = 1 ]; then
        printf '{}\n'
    fi
    exit 0
}

report_agy() {
    "$CREST" session-report --hook agy 2>/dev/null || printf '{}\n'
    exit 0
}

if [ -z "${REX_BLOCK:-}" ]; then
    [ "${1:-}" = agy ] && AGY_STYLE=1
    finish
fi

BACKEND="${1:-${CREST_BACKEND:-unknown}}"
SESSION_ID="${2:-${CREST_NATIVE_SESSION_ID:-}}"
if [ "$BACKEND" = agy ]; then
    AGY_STYLE=1
    if [ -z "${2:-}" ] && [ ! -t 0 ]; then
        report_agy
    fi
fi

if [ -z "$SESSION_ID" ] && [ ! -t 0 ]; then
    PAYLOAD="$(cat || true)"
    if [ -n "$PAYLOAD" ] && command -v jq >/dev/null 2>&1; then
        if printf '%s' "$PAYLOAD" | jq -e 'has("conversationId")' >/dev/null 2>&1; then
            report_agy <<< "$PAYLOAD"
        fi
        SESSION_ID="$(printf '%s' "$PAYLOAD" | jq -r '.session_id // .sessionId // empty' 2>/dev/null || true)"
        HOOK_BACKEND="$(printf '%s' "$PAYLOAD" | jq -r '.backend // empty' 2>/dev/null || true)"
        if [ -n "$HOOK_BACKEND" ] && [ "$BACKEND" = "unknown" ]; then
            BACKEND="$HOOK_BACKEND"
        fi
    fi
fi

if [ -z "$SESSION_ID" ] && [ -n "${GROK_SESSION_ID:-}" ]; then
    SESSION_ID="$GROK_SESSION_ID"
fi

if [ -n "$SESSION_ID" ]; then
    "$CREST" session-report --session-id "$SESSION_ID" --backend "$BACKEND" >/dev/null 2>&1 || true
fi
finish
