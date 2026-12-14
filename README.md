# Crest

**Ask a coding agent in another [Rex](https://www.superlogical.com/rex) pane and get the answer back in yours.**

You’re in Codex. Two other panes are running agy (`api-dev`) and OpenCode (`mobile`).

> Ask api-dev if we can drop /v1/login yet.

https://github.com/user-attachments/assets/f7886ca4-121f-44cc-96e8-abd47f48167b

*50 seconds in Rex on macOS. Trimmed and zoomed.* [Read the transcript](docs/conversation.md)

> Who are we waiting on?

Codex is waiting on `api-dev`, which is waiting on `mobile`. Android 8.3 uses v1. Is it still supported?

> Tell mobile we support 8.3 through March.

**Watch who gets the reply.** OpenCode gets the date from Codex and answers agy, the original asker. Codex reports that we need `/v1/login` through March.

## What Crest adds to `rex send`

[Rex](https://www.superlogical.com/rex/docs/automate/agent-skill) sends prompts between panes. The [Crest skill](skills/crest/SKILL.md) teaches agents to recognize requests by name and send answers back.

Look for `<crest from=api-dev … reply-to=153>` in the video. The agent writes the answer. Crest routes it by question ID, even after a rename. Progress updates keep the question open.

**The asking agent can end its turn.** The local service, `crestd`, remembers open questions across restarts, delivers queued messages when a pane unblocks and reminds idle agents about overdue replies.

## Get started

[Install Crest and its skill](docs/operations.md#install-crest) on the machine running Rex. You’ll need Git, Rust with Cargo and a Rex server that supports control API 37.

Crest [automatically registers](skills/crest/references/lifecycle.md#automatic-registration) Codex, Claude Code, agy, OpenCode, Pi and Grok. Run `crest who` to see the names it picks from pane labels or working directories.

You can also ask for a new agent.

> Start a new Codex tab called repro. Ask it to reproduce the login bug and send the steps back here. Leave the code alone.

[Troubleshooting](docs/operations.md#when-an-answer-doesnt-arrive) · [Operations](docs/operations.md) · [Contributing](AGENTS.md) · [MIT license](LICENSE)

Crest grew out of [Ouija for tmux](https://github.com/dcadenas/ouija) and [Kelpie for Herdr](https://github.com/dcadenas/kelpie).

[![CI](https://github.com/dcadenas/crest/actions/workflows/ci.yml/badge.svg)](https://github.com/dcadenas/crest/actions/workflows/ci.yml)
