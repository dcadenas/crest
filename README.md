# Crest

**Let your coding agents talk to each other across [Rex](https://www.superlogical.com/rex) panes.**

You’re preparing a release. The agent in `api-dev` has been working on login all morning. In your release pane, you type one line.

> Ask api-dev if we can drop /v1/login yet.

https://github.com/user-attachments/assets/377cebd3-8b46-4bf2-8b4e-e909e6ccb5a0

*26-second illustrated replay of a real exchange in three Rex panes. The app is fictional. We shortened the messages and pauses.* [Read the exchange](docs/conversation.md)

`api-dev` asks `mobile` which releases of the Android app still use the old route. The answer comes back to your release pane.

> **Your agent** — Keep `/v1/login` for this release. Version 8.3 still uses it. Version 8.4 uses `/v2/login`.

You can follow up right there.

> Tell api-dev we’ll keep it for 8.3.

All three conversations were already running. Each agent keeps its own context. You can jump into `mobile` to check the evidence, change the plan in `api-dev`, or keep working where you are.

## Why use Crest if Rex can already send text?

[Rex](https://www.superlogical.com/rex/docs/automate/agent-skill) can open a terminal and send it a prompt. What matters next is **who needs the answer**.

If you ask a question in the `mobile` pane, you can read the answer there. When `api-dev` asks the same question, printing the answer in `mobile` leaves `api-dev` waiting. Crest gives each question a sender and a return address. The [Crest skill](skills/crest/SKILL.md) teaches the agent to send the answer back, even if the agent that asked has finished its turn.

You can also ask **“Who are we waiting on?”** Crest remembers open questions across daemon restarts. A progress update keeps a question open. A final reply closes it once Rex accepts delivery. A one-way update like “Tell api-dev we’ll keep it” leaves nothing to chase.

## Start a new conversation

If nobody has investigated a problem yet, you can give a new agent the job from the same pane.

> Start a new Codex session in a Rex tab called repro. Ask it to find the shortest way to reproduce the login bug and send the steps back here. Leave the code alone.

The new agent gets its own terminal. You can steer it directly while your original agent keeps working. Include the issue, file or test it should start with.

## Get started

Crest is alpha. It runs locally on the machine with your Rex server and coding agents. You’ll need Git, Rust with Cargo and a running Rex server with **control API 37**. [Upgrading from 0.1? Back up first.](docs/operations.md#before-a-rex-or-crest-upgrade)

1. [Install Crest and start its daemon](docs/operations.md#install-crest).
2. [Install the skill](docs/operations.md#agent-skills-and-session-hooks) where both agents can discover it. Each needs shell access to the same Crest daemon.
3. In a Rex conversation, name a running agent or ask for a new one. With the skill loaded, you can just say **“Ask foobar-dev if we still need the migration.”**

Running agents can [join in place](skills/crest/references/lifecycle.md#method-details). If an agent misses the skill, say “Use Crest to ask…” or have it read `crest --skill`.

## More

- [See the commands behind the demo](docs/conversation.md#follow-the-two-questions) · [Troubleshoot delivery](docs/operations.md#when-an-answer-doesnt-arrive)
- [Register named agents automatically](docs/operations.md#automatically-register-named-terminals) · [Track native conversation IDs](docs/operations.md#agent-skills-and-session-hooks) · [Hand off work](skills/crest/references/lifecycle.md)
- [Schedule a message](skills/crest/references/scheduling.md) · [Renew a conversation](skills/crest/references/context-reset.md) · [Receive replies in code](skills/crest/references/socket-waiters.md)
- [Operations](docs/operations.md) · [Rex API details](docs/rex-protocol.md) · [Specification](SPEC.md) · [Tests](docs/testing.md) · [Contributing](AGENTS.md) · [MIT license](LICENSE)

Crest grew out of [Ouija for tmux](https://github.com/dcadenas/ouija) and [Kelpie for Herdr](https://github.com/dcadenas/kelpie).

[![CI](https://github.com/dcadenas/crest/actions/workflows/ci.yml/badge.svg)](https://github.com/dcadenas/crest/actions/workflows/ci.yml)
