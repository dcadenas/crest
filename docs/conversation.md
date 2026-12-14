# Behind the three-pane conversation

The [README demo](../README.md) shows three interactive Codex sessions in one Rex window on macOS. A script typed the two prompts marked **You**. The agents used the Crest skill to send their own questions, replies and update.

The app is fictional. Each agent had a different brief. `release` knew who owned login. `api-dev` knew the web client had moved to v2 and was told to check with `mobile` before retiring a route. Only `mobile` knew which versions of the Android app still used v1.

## What each agent sent

| From | To | Message |
| --- | --- | --- |
| You | release | Ask api-dev if we can drop /v1/login yet. |
| release | api-dev | Can we drop /v1/login in this release? |
| api-dev | mobile | Does any supported app version still need /v1/login? |
| mobile | api-dev | Yes, Android 8.3 is still supported and requires /v1/login. |
| api-dev | release | Keep /v1/login this release because Android 8.3 is still supported and requires it. |
| release | You | Keep `/v1/login` this release because Android 8.3 is still supported and requires it. |
| You | release | Tell api-dev we’ll keep it for 8.3. |
| release | api-dev | We'll keep /v1/login this release for Android 8.3. |

The commands below show how to send those messages. This run used a fresh Crest database. Use the actual IDs returned by Crest in your session.

## Find the right conversation

Run `crest who` to see registered agents. The names in the demo are `release`, `api-dev` and `mobile`. Each agent can check its own name with `crest whoami`.

Crest [registers supported agents automatically](../skills/crest/references/lifecycle.md#automatic-registration). You can [rename a running agent or register an existing pane](../skills/crest/references/lifecycle.md#method-details) without starting another copy.

## Follow the two questions

**1. In the release pane**, the agent turns your prompt into a question for `api-dev`.

```sh
crest ask api-dev --body "Can we drop /v1/login in this release?"
```

Crest returns `message_id` 1. This arrives in the API pane.

```text
<crest from=release msg=1 reply-to=1>
Can we drop /v1/login in this release?
</crest>
```

When you ask a question in the API pane, you expect the answer there. Here, `from=release` and `reply-to=1` tell `api-dev` to send its answer back to the agent that asked question 1. If you’re typing when a message arrives, Rex can submit both together. The tags separate the other agent’s words from yours.

**2. In the API pane**, the agent needs one more fact. It asks a second question and gets ID 2.

```sh
crest ask mobile --body "Does any supported app version still need /v1/login?"
```

At this point, `crest pending` shows two open questions.

| Question | Waiting for an answer | Owes the answer |
| --- | --- | --- |
| 1 | release | api-dev |
| 2 | api-dev | mobile |

The agents can finish their turns. Crest pushes each reply into the pane that asked. A progress reply leaves the question open, even across a `crestd` restart.

**3. In the mobile pane**, the agent answers question 2.

```sh
crest reply 2 --final --body "Yes, Android 8.3 is still supported and requires /v1/login."
```

This reaches `api-dev`. Only question 1 remains open.

**4. Back in the API pane**, the agent now has enough information to answer question 1.

```sh
crest reply 1 --final --body "Keep /v1/login this release because Android 8.3 is still supported and requires it."
```

The following message arrives in the release pane. `re=1` connects it to the original question.

```text
<crest from=api-dev msg=4 re=1 final>
Keep /v1/login this release because Android 8.3 is still supported and requires it.
</crest>
```

The release agent can now explain the answer to the human. When Rex accepts the final reply, the question leaves `crest pending`. `crest ask-info 1` keeps the history. An accepted delivery confirms Rex received terminal input. It cannot prove the agent read it or made a change.

**5. In the release pane**, your follow-up “Tell api-dev we’ll keep it for 8.3” needs no answer.

```sh
crest tell api-dev --body "We'll keep /v1/login this release for Android 8.3."
```

The update arrives without a `reply-to` field. A tell creates no open question or reminder.

```text
<crest from=release msg=5>
We'll keep /v1/login this release for Android 8.3.
</crest>
```

## Other ways to start

- **From a registered agent**, use [`crest start`](../skills/crest/references/lifecycle.md#method-details) with `--ask` or `--tell` to launch a new worker with its assignment.
- **From your shell outside Rex**, send a one-way update with `crest tell api-dev --from-operator --body "Check the latest commit."` An ask needs a registered sender so the answer has somewhere to go.
- **From a program**, [register a socket waiter](../skills/crest/references/socket-waiters.md) or [pull replies with acknowledgments](../skills/crest/references/pull-replies.md).

See [delivery outcomes and holds](../skills/crest/references/messaging.md#delivery-outcomes-and-holds) if the question stays open.
