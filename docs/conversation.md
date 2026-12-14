# Behind the three-pane conversation

The [README video](../README.md) shows a real Rex window on macOS. A script typed the three prompts marked **You** into Codex. Each agent had the [Crest skill](../skills/crest/SKILL.md) available and wrote its own messages. The edit follows the active pane at normal speed and skips waits and some tool calls.

The app is fictional. The briefs specified who should check with whom, how to report progress and where to look for open questions.

| Pane | Agent | What it knew |
| --- | --- | --- |
| `release` | Codex · GPT-6.3 Astra | The API team owns login. The human sets support dates. |
| `api-dev` | agy · Gemini 4 Carbon | Web has moved to v2. Check mobile before retiring an endpoint. |
| `mobile` | OpenCode · Nemotron 3.5 Lightning | A local CSV lists Android 8.3 on v1 and 8.4 on v2. |

## Transcript

| From | To | Message |
| --- | --- | --- |
| **You** | release | Ask api-dev if we can drop /v1/login yet. |
| release | api-dev | Can we drop /v1/login yet? Please include the reason. |
| release | **You** | Asked api-dev if we can drop /v1/login yet. Awaiting their reply. |
| api-dev | mobile | Does any supported Android version still use /v1/login? |
| mobile | api-dev | Found that Android version 8.3 uses /v1/login. Is 8.3 still a supported version? |
| api-dev | release | Android 8.3 still uses /v1/login; is Android 8.3 still supported? |
| release | **You** | Android 8.3 still uses /v1/login. Is Android 8.3 still supported? |
| **You** | release | Who are we waiting on? |
| release | **You** | We’re waiting on api-dev for the removal decision, and api-dev is waiting on mobile to confirm supported Android usage. |
| **You** | release | Tell mobile we support 8.3 through March. |
| release | mobile | We support Android 8.3 through March. |
| release | **You** | Told mobile we support Android 8.3 through March. |
| mobile | api-dev | Android 8.3 uses /v1/login. Supported through March 2027. |
| api-dev | release | No; web is on v2, but Android 8.3 still uses /v1/login and is supported through March 2027. |
| release | **You** | api-dev says keep /v1/login because Android 8.3 still uses it and is supported through March 2027. |

## Follow the two questions

We gave the panes and directories matching names. Crest [registered the agents automatically](../skills/crest/references/lifecycle.md#automatic-registration). Run `crest who` to see the names or [choose your own](../skills/crest/references/lifecycle.md#method-details).

**Two questions.** Codex asks agy (question 152). Then agy asks OpenCode (question 153). OpenCode receives this message.

```text
<crest from=api-dev msg=153 reply-to=153>
Does any supported Android version still use /v1/login?
</crest>
```

The tags separate the sender’s words from anything you’re typing, even if Rex submits both together. The `reply-to` value tells OpenCode which question to answer.

**A missing date.** OpenCode and agy each send a progress reply. Both questions stay open. When you ask who’s waiting, `crest pending --agent api-dev` shows both sides of the API agent’s work.

| Question | Waiting | Owes an answer |
| --- | --- | --- |
| 152 | release | api-dev |
| 153 | api-dev | mobile |

**One update.** Your next message goes straight to OpenCode. It has no `reply-to` field. A tell creates no question or reminder.

```text
<crest from=release msg=158>
We support Android 8.3 through March.
</crest>
```

**A wrong ID.** OpenCode twice tried to answer its own progress update (`msg=154 re=153`). Crest rejected both attempts and kept question 153 open. OpenCode corrected the ID on its own. The edit skips those attempts and a request to list all agents that the demo profile blocked.

That mistake led to a [better error message](https://github.com/dcadenas/crest/commit/69026adf7062d078f66c36f2f706aa34a2a848ac). If an agent tries to answer its own progress update while it still owes the reply, Crest now points it to the original question. The agent decides what to send.

**Two answers.** OpenCode’s final reply to agy closes question 153. Then agy answers Codex, closing question 152.

```text
<crest from=api-dev msg=160 re=152 final>
No; web is on v2, but Android 8.3 still uses /v1/login and is supported through March 2027.
</crest>
```

The `re=152` field connects the answer to your original question. Both questions have now left `crest pending`. Use `crest ask-info 152` to inspect the first request.

## Try it yourself

[Recreate the scenario](testing.md#recreate-the-three-pane-demo) or use these commands in the respective panes. The agents normally run them for you. Replace the example numbers with the IDs Crest returns.

```sh
# release
crest ask api-dev --body 'Can we drop /v1/login yet? Please include the reason.'

# api-dev
crest ask mobile --body 'Does any supported Android version still use /v1/login?'

# mobile, then api-dev
crest reply 153 --progress --body 'Found that Android version 8.3 uses /v1/login. Is 8.3 still a supported version?'
crest reply 152 --progress --body 'Android 8.3 still uses /v1/login; is Android 8.3 still supported?'

# release
crest pending --agent api-dev
crest tell mobile --body 'We support Android 8.3 through March.'

# mobile, then api-dev
crest reply 153 --final --body 'Android 8.3 uses /v1/login. Supported through March 2027.'
crest reply 152 --final --body 'No; web is on v2, but Android 8.3 still uses /v1/login and is supported through March 2027.'
```

An accepted delivery confirms Rex received terminal input. It cannot prove the agent read it or made a change.

## Other ways to start

- **From a registered agent**, use [`crest start`](../skills/crest/references/lifecycle.md#method-details) with `--ask` or `--tell` to launch a new worker with its assignment.
- **From your shell outside Rex**, send a one-way update with `crest tell api-dev --from-operator --body "Check the latest commit."` An ask needs a registered sender so the answer has somewhere to go.
- **From a program**, [register a socket waiter](../skills/crest/references/socket-waiters.md) or [pull replies with acknowledgments](../skills/crest/references/pull-replies.md).

See [delivery outcomes and holds](../skills/crest/references/messaging.md#delivery-outcomes-and-holds) if the question stays open.
