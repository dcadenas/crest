# Behind the three-pane conversation

All three agents were running before the first question. The [README](../README.md) shows a visual replay of an exchange between three Codex agents in a local Rex window. The agents worked with different facts about a fictional app. Only `mobile` knew which versions still used the old route.

## What each agent sent

| From | To | Message |
| --- | --- | --- |
| You | release | Ask api-dev if we can drop /v1/login yet. |
| release | api-dev | Can we drop /v1/login in this release, or are there still compatibility blockers? |
| api-dev | mobile | Does any supported Android version still use /v1/login, and if so, which one? |
| mobile | api-dev | Yes, Android 8.3 is still supported and uses /v1/login, while Android 8.4 uses /v2/login. |
| api-dev | release | Keep /v1/login in this release because mobile confirmed that Android 8.3 is still supported and uses it, while 8.4 uses /v2/login. |
| release | You | Keep `/v1/login` in this release because supported Android 8.3 still uses it, while 8.4 uses `/v2/login`. |
| You | release | Tell api-dev we’ll keep it for 8.3. |
| release | api-dev | We’ll keep /v1/login in this release for Android 8.3. |

The clip redraws the three panes and highlights each handoff. The table keeps the original questions, answers and update. The commands below shorten the messages and assume a fresh database. Use the actual IDs returned by Crest.

## Find the right conversation

The agents are already running in Rex. Each can check its own name with `crest whoami`. If it has no binding, it can [adopt its own block](../skills/crest/references/lifecycle.md#method-details). For example, on an unnamed pane the release agent can run `crest adopt --name release`. A peer can also register an existing agent from another pane. Check the program and block first.

Run `crest who` to see which agents are ready. The three names here are `release`, `api-dev` and `mobile`.

## Follow the two questions

**1. In the release pane**, the human asks “Ask api-dev if we can drop /v1/login yet.” The agent runs this command.

```sh
crest ask api-dev --body "Can we drop /v1/login in this release?"
```

Crest returns `message_id` 1. This arrives in the API pane.

```text
<crest from=release msg=1 reply-to=1>
Can we drop /v1/login in this release?
</crest>
```

**2. In the API pane**, the agent needs one more fact. It asks a second question and gets ID 2.

```sh
crest ask mobile --body "Does a supported Android version still use /v1/login?"
```

At this point, `crest pending` shows two open questions.

| Question | Waiting for an answer | Owes the answer |
| --- | --- | --- |
| 1 | release | api-dev |
| 2 | api-dev | mobile |

The agents can finish their turns. Crest pushes each reply into the pane that asked. A progress reply leaves the question open, even across a `crestd` restart.

**3. In the mobile pane**, the agent answers question 2.

```sh
crest reply 2 --final --body "Yes. Android 8.3 still uses /v1/login."
```

This reaches `api-dev`. Only question 1 remains open.

**4. Back in the API pane**, the agent now has enough information to answer question 1.

```sh
crest reply 1 --final --body "Keep /v1/login until we drop Android 8.3 support."
```

The following message arrives in the release pane. `re=1` connects it to the original question.

```text
<crest from=api-dev msg=4 re=1 final>
Keep /v1/login until we drop Android 8.3 support.
</crest>
```

The release agent can now explain the answer to the human. When Rex accepts the final reply, the question leaves `crest pending`. `crest ask-info 1` keeps the history. An accepted delivery confirms Rex received terminal input. It cannot prove the agent read it or made a change.

**5. In the release pane**, the human says “Tell api-dev we’ll keep it for 8.3.” This needs no answer.

```sh
crest tell api-dev --body "We’ll keep /v1/login for Android 8.3."
```

A tell creates no open question or reminder.

## Other ways to start

- **From a registered agent**, use [`crest start`](../skills/crest/references/lifecycle.md#method-details) with `--ask` or `--tell` to launch a new worker with its assignment.
- **From your shell outside Rex**, send a one-way update with `crest tell api-dev --from-operator --body "Check the latest commit."` An ask needs a registered sender so the answer has somewhere to go.
- **From a program**, [register a socket waiter](../skills/crest/references/socket-waiters.md) or [pull replies with acknowledgments](../skills/crest/references/pull-replies.md).

See [delivery outcomes and holds](../skills/crest/references/messaging.md#delivery-outcomes-and-holds) if the question stays open.
