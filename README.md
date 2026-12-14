# Crest

**Ask a coding agent in another [Rex](https://www.superlogical.com/rex) pane and get the answer back in yours.**

You’re in the `release` pane. The agent in `api-dev` has been working on login.

> Ask api-dev if we can drop /v1/login yet.

https://github.com/user-attachments/assets/4f4551a4-0aed-46ea-a812-3209280d71d3

*Three real Codex sessions in Rex. We cut pauses and zoomed in.* [Read the transcript](docs/conversation.md)

`api-dev` checks with `mobile`. Back in `release`, you get the answer.

> Keep `/v1/login` this release because Android 8.3 is still supported and requires it.

Steer any of the three agents directly or follow up right here.

> Tell api-dev we’ll keep it for 8.3.

## What Crest adds to `rex send`

[Rex](https://www.superlogical.com/rex/docs/automate/agent-skill) can send a prompt to another pane. The [Crest skill](skills/crest/SKILL.md) teaches agents when and how to reply.

Look for `<crest from=release …>` in the video. The tag tells `api-dev` who asked and which question to answer. The agent decides what to say. Crest routes the reply by question ID, even after a rename.

**The asking agent can finish its turn.** A progress update like “I’m checking with mobile” keeps the question open. The local service, `crestd`, delivers queued messages when a pane unblocks and reminds idle agents about overdue replies.

Ask **“Who are we waiting on?”** to see open questions. A one-way update needs no reply.

## Get started

[Install Crest and its skill](docs/operations.md#install-crest) on the machine running Rex. You’ll need Git, Rust with Cargo and a Rex server that supports control API 37.

Crest [automatically registers](skills/crest/references/lifecycle.md#automatic-registration) Codex, Claude Code, agy, OpenCode, Pi and Grok. Run `crest who` to see the names it picks from pane labels or working directories.

You can also ask for a new agent.

> Start a new Codex tab called repro. Ask it to reproduce the login bug and send the steps back here. Leave the code alone.

[Troubleshooting](docs/operations.md#when-an-answer-doesnt-arrive) · [Operations](docs/operations.md) · [Contributing](AGENTS.md) · [MIT license](LICENSE)

Crest grew out of [Ouija for tmux](https://github.com/dcadenas/ouija) and [Kelpie for Herdr](https://github.com/dcadenas/kelpie).

[![CI](https://github.com/dcadenas/crest/actions/workflows/ci.yml/badge.svg)](https://github.com/dcadenas/crest/actions/workflows/ci.yml)
