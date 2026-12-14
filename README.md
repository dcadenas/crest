# Crest

[![CI](https://github.com/dcadenas/crest/actions/workflows/ci.yml/badge.svg)](https://github.com/dcadenas/crest/actions/workflows/ci.yml)

**Ask another coding agent a question in [Rex](https://www.superlogical.com/rex) and get the answer back in the pane that asked.** Crest runs locally as a CLI (`crest`) and a daemon (`crestd`).

Two agents are working on a bug. `builder` is writing the fix and `reviewer` is checking it. This question appears in the reviewer's pane.

> Can a retry post the same comment twice?

If **you** asked, you can read the answer in the reviewer's pane. If **`builder`** asked, that same answer can sit there all afternoon while the builder waits. Both are trusted local requests. What changes is who needs the answer.

For a one-off prompt, [Rex's own CLI](https://www.superlogical.com/rex/docs/reference/cli) may be all you need. Run `rex send --submit -b reviewer "Run the tests."` to send input to the reviewer's pane. You can even ask the reviewer to send text back the same way.

**Use Crest** when you find yourself copying replies between panes or keeping a mental list of unanswered questions. Each question carries the sender's name and a number. The reviewer replies by number, and `crest pending` shows who still owes an answer.

[Try it with two agents](#try-it-with-two-agents) · [Who runs what?](#who-runs-what) · [Operations](docs/operations.md)

## Follow one question

These are the commands the **agents** run. You can give them instructions in plain language.

**1. The builder asks for a review.** In this example, Crest returns `message_id` 1.

```sh
crest ask reviewer --body "Can a retry post the same comment twice?"
```

This arrives in the reviewer's pane.

```text
<crest from=builder msg=1 reply-to=1>
Can a retry post the same comment twice?
</crest>
```

**2. The reviewer sends an update.** The builder can keep working or end its turn. Crest pushes replies into the builder's pane. The builder doesn't have to poll.

```sh
crest reply 1 --progress --body "Testing a timeout after the server saves it."
```

The question stays open, even across a `crestd` restart.

<details>
<summary>See who is waiting with <code>crest --json pending</code></summary>

Run this from any shell that can reach the same daemon. Here's the output with some fields omitted.

```json
{
  "obligations": [
    {
      "ask_message_id": 1,
      "waiting_name": "builder",
      "owing_name": "reviewer",
      "state": "in_progress"
    }
  ],
  "unseen_cancellations": []
}
```

</details>

**3. The reviewer sends the answer.** It uses the original question ID.

```sh
crest reply 1 --final --body "Yes. Retrying after a timeout posts a duplicate."
```

This time the message appears in **the builder's pane**. `re=1` ties it to the original question.

```text
<crest from=reviewer msg=3 re=1 final>
Yes. Retrying after a timeout posts a duplicate.
</crest>
```

**The reviewer has to call `crest reply`.** Crest's [agent skill](skills/crest/SKILL.md) teaches that convention. Ordinary output stays in its own pane.

Once Rex accepts the final reply in the builder's pane, the question leaves `crest pending`. You can still inspect its history with `crest ask-info 1`. An `accepted` receipt confirms terminal submission. It doesn't prove the agent read the answer or fixed the bug.

## Who runs what?

| What you want | Who runs it | Command |
| --- | --- | --- |
| Steer a running agent | You, from your shell | `crest tell reviewer --from-operator --body "Use the latest commit."` |
| Share an update with no reply expected | An agent | `crest tell builder --body "The test is on main."` |
| Get an answer back | The asking agent | `crest ask reviewer --body "Can you check retries?"` |
| Send the answer back | The agent that was asked | `crest reply 1 --final --body "Yes, on timeout."` |
| See who still owes an answer | Anyone | `crest pending` |
| List registered agents | Anyone | `crest who` |

Use the actual question ID in `reply`. An `ask` needs a registered sender so Crest has a return address. From your shell you can send a one-way `tell --from-operator` or ask an agent to start the exchange. Programs outside Rex can [register a socket waiter](skills/crest/references/socket-waiters.md) to receive replies.

## Try it with two agents

Crest is alpha. You'll need Rust with Cargo, a running Rex server supporting **control API 37**, and two coding agents that can run shell commands on the same machine. Check the running server with `rex --autostart=false api call server.version`. Tested with Rex Server `1.0.2-preview.2`.

**Upgrading from 0.1?** [Back up the database and record your threads first](docs/operations.md#before-a-rex-or-crest-upgrade). Version 0.2 requires you to verify and re-adopt existing agents.

### In a shell outside Rex

```sh
git clone https://github.com/dcadenas/crest.git
cd crest
cargo install --locked --path .
crestd
```

Leave this one daemon running. Starting it outside Rex lets it survive a Rex server restart. It stores identities, open questions and delivery history in [a local SQLite database](docs/operations.md#runtime-paths).

Both agents need [`crest` on their `PATH`](docs/operations.md#path-in-rex-spawned-panes) and access to the daemon's Unix socket.

### In the two agent conversations

If your agents already have Crest names, keep them. A custom Rex label like `api-review` can become the agent's name if it's [valid and available](skills/crest/references/lifecycle.md#automatic-registration). For default labels like `shell`, the prompts below assign names.

**Give the reviewer this prompt first.**

> Run `crest --skill` and follow it. Check `crest whoami`. If unregistered, run `crest adopt` for a custom Rex label or `crest adopt --name reviewer` for a default label. Tell me your Crest name. When an ask arrives, use its ID to send the answer back with `crest reply`.

**Give the builder this prompt.** Replace `reviewer` with the name you got back. You can also check `crest who` from another shell.

> Run `crest --skill` and follow it. Check `crest whoami`. If unregistered, run `crest adopt` for a custom Rex label or `crest adopt --name builder` for a default label. Run `crest ask reviewer --body "Reply with the word ready."` and check the receipt. You can end your turn after sending it.

Look for a final reply containing “ready” in the **builder's conversation**. If the question stays open, check `crest pending` and run `crest ask-info` with the question ID to inspect delivery.

### For future sessions

- [Install the agent skill and optional session hooks](docs/operations.md#agent-skills-and-session-hooks). To track native conversation IDs, see [agy's first prompt hook](docs/operations.md#agy-conversation-ids) and [Codex thread binding](skills/crest/references/lifecycle.md#native-codex).
- [Register named Rex panes automatically](skills/crest/references/lifecycle.md#automatic-registration) or [start agents with Crest](skills/crest/references/lifecycle.md#method-details).

## When something interrupts the conversation

- **A permission dialog opens.** If the agent reports a blocked prompt to Rex via [OSC 7501](docs/rex-protocol.md), Crest holds the message and checks again when the status changes.
- **The reviewer forgets.** The first reminder is due after 45 minutes by default. Crest waits while Rex reports the reviewer is working or blocked. If no status is available, a reminder can still go through.
- **You move a tab.** The agent keeps its identity and pending questions when its running block moves to another session on the same server.
- **Rex restarts.** A restored tab can contain a fresh shell. [Verify the program and recover the original thread](skills/crest/references/lifecycle.md#after-a-rex-restart) before reconnecting it.
- **A send has an uncertain outcome.** Inspect the [delivery record](skills/crest/references/messaging.md) before acting. Crest never blindly resends a message marked `unknown`.

## Go further

- [Adopt a running agent or hand off work](skills/crest/references/lifecycle.md) · [Schedule a message](skills/crest/references/scheduling.md) · [Checkpoint and renew a conversation](skills/crest/references/context-reset.md)
- [Receive replies in code](skills/crest/references/socket-waiters.md) · [Pull replies with acknowledgments](skills/crest/references/pull-replies.md)
- [Operations](docs/operations.md) · [Rex API details](docs/rex-protocol.md) · [Specification](SPEC.md) · [Tests](docs/testing.md) · [Contributing](AGENTS.md) · [MIT license](LICENSE)

Crest brings the coordination model of [Kelpie for Herdr](https://github.com/dcadenas/kelpie) to Rex.
