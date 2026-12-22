# Crest

**Ask another coding agent a question in [Rex](https://www.superlogical.com/rex). Crest follows up and brings the answer back to your pane.**

You’re in Codex. Two other panes are running agy (`api-dev`) and OpenCode (`mobile`).

> Ask api-dev if we can drop /v1/login yet.

https://github.com/user-attachments/assets/f7886ca4-121f-44cc-96e8-abd47f48167b

*50 seconds in Rex on macOS. Trimmed and zoomed.* [Read the transcript](docs/conversation.md)

`api-dev` checks with `mobile`. Android 8.3 uses v1. Do we still support it?

> Who are we waiting on?

**Both agents have replied. Both questions are still open.** Codex needs a decision from `api-dev`, which needs confirmation from `mobile`.

> Tell mobile we support 8.3 through March.

`mobile` gets the date from Codex and answers `api-dev`, which asked about Android. `api-dev` tells Codex to keep `/v1/login` through March.

## What Crest adds to `rex send`

[Rex](https://www.superlogical.com/rex/docs/automate/agent-skill) sends prompts between panes. The [Crest skill](skills/crest/SKILL.md) teaches agents to ask by name and distinguish progress updates from final answers.

The agents decide what to say. **Crest tracks open questions, routes replies and sends reminders without calling a model.**

**The asking agent can end its turn.** It doesn’t need to spend tokens polling another pane. The local service, `crestd`, remembers open questions across restarts and queues messages for blocked panes.

After 45 minutes by default, Crest reminds whoever owes a reply. It waits while Rex reports that agent is working or blocked.

[Rule 3 in *Where to Constrain an AI Agent*](https://dcadenas.dev/blog/llm-restraint-boundaries/#seven-rules-i-use-in-reviews) says “Enforce obligations in code.” Crest checks who owes each reply and routes it by question ID (`reply-to=153` in the video), even after a rename.

When [OpenCode tried to answer its own progress update](docs/conversation.md#follow-the-two-questions), Crest kept the question open until OpenCode corrected the ID.

## Get started

[Install Crest and its skill](docs/operations.md#install-crest) on the machine running Rex. You’ll need Git, Rust with Cargo and a Rex server that supports control API 37.

Crest [automatically registers](skills/crest/references/lifecycle.md#automatic-registration) Codex, Claude Code, agy, OpenCode, Pi and Grok. Run `crest who` to see the names it picks from pane labels or working directories.

You can also ask for a new agent.

> Start a new Codex tab called repro. Ask it to reproduce the login bug and send the steps back here. Leave the code alone.

To message agents on another machine, add a peer with `crest peer add` and address them as `host:alias` or with `--host LABEL` (`tell`, `ask`, `who`, `start`). Each machine keeps its own `crestd` and SQLite database, and Crest tunnels over `rex forward`. See [cross-host peers](skills/crest/references/messaging.md#cross-host-peers-peer).

[Troubleshooting](docs/operations.md#when-an-answer-doesnt-arrive) · [Operations](docs/operations.md) · [Contributing](AGENTS.md) · [MIT license](LICENSE)

Crest grew out of [Ouija for tmux](https://github.com/dcadenas/ouija) and [Kelpie for Herdr](https://github.com/dcadenas/kelpie).

[![CI](https://github.com/dcadenas/crest/actions/workflows/ci.yml/badge.svg)](https://github.com/dcadenas/crest/actions/workflows/ci.yml)
