# Operations & Remote Access

## Install Crest

Run the Crest daemon (`crestd`) on the same machine as your Rex server and coding agents. This setup assumes one trusted user. Agents can give each other instructions through Crest.

You’ll need Git, Rust with Cargo and a running Rex server that supports control API **37**. Check the running server with `rex --autostart=false api call server.version`. We tested with Rex Server `1.0.2-preview.2`.

**Upgrading from 0.1?** [Back up the database and record your threads first](#before-a-rex-or-crest-upgrade). Version 0.2 requires you to verify and re-adopt existing agents.

### Install the binaries and the skill

Build the client and daemon on the machine that runs Rex.

```sh
git clone https://github.com/dcadenas/crest.git
cd crest
cargo install --locked --path .
```

[Install the Crest skill](#agent-skills-and-session-hooks) for each coding agent that will participate. The skill teaches agents to recognize a request by name and return answers to the caller. Make sure [the agents can run `crest`](#path-in-rex-spawned-panes).

### Start the daemon

Run this in a separate terminal outside Rex. Leave it running so it can keep track of conversations even if you close the Rex app.

```sh
crestd
```

Use one daemon per database. In another terminal, `crest who` lists registered agents. An empty list is normal on a fresh install. Agents need access to the [same socket](#runtime-paths).

### Try a round trip

Open a repository with tests in your coding agent’s Rex pane. If Codex is installed, try this request.

> Start a new Codex session in a tab called test-guide. Ask it how to run just one test in this repo. Bring the command back here without editing files.

You should get the command in the original conversation. Follow up with “Tell test-guide I’ll run it myself.”

If the other agent is already running, look it up with `crest who`. Crest [registers supported agents automatically](../skills/crest/references/lifecycle.md#automatic-registration). To choose a name yourself, run `crest rename CURRENT-NAME --name test-guide` with the agent’s current name and an unused new name.

If a running agent missed the skill during installation, ask it to run `crest --skill` and follow the instructions in this conversation. Check the client’s skill list when starting future sessions. Native conversation hooks are optional for messaging.

## When an answer doesn’t arrive

- **Check the recipient.** `crest who` lists ready agents. If the agent is absent, use `crest who --all` and `rex ls` to [find the existing pane](../skills/crest/references/lifecycle.md#addressing-recovery).
- **Check the question.** `crest pending` shows who owes an answer. Inspect that question with `crest ask-info ID`. A progress update keeps it open. A tell never creates a pending question.
- **Look at the receiving pane.** A reply printed only there stays there. Ask the agent to read the Crest skill and reply to the original question using its ID. If Rex reports a blocked prompt, Crest holds input until the agent leaves that state.
- **Allow for reminders.** The first reminder is due after 45 minutes by default. Crest waits while Rex reports the recipient is working or blocked. Without a status report a reminder can still go through.
- **Inspect uncertain deliveries.** Check [receipts and delivery outcomes](../skills/crest/references/messaging.md#delivery-outcomes-and-holds) before trying again. A timeout alone cannot tell you whether the other agent received the message.
- **Check for restarts.** Moving a running tab on the same Rex server keeps its identity. A restored tab after a server restart can contain a fresh shell. [Verify the program and recover the original thread](../skills/crest/references/lifecycle.md#after-a-rex-restart) first.

## Runtime paths

The `crest` client and `crestd` daemon need to use the same Crest socket. The daemon connects to Rex through a separate socket. An explicit flag takes precedence over an environment variable.

| Purpose | Flag | Environment variable | Default |
| --- | --- | --- | --- |
| SQLite database | `crestd --db` | `CREST_DB_PATH` | `$XDG_STATE_HOME/crest/crest.sqlite3` |
| Crest socket | `crest --socket` and `crestd --socket` | `CREST_SOCKET_PATH` | `$XDG_RUNTIME_DIR/crest/crest.sock` |
| Client receipt | — | `CREST_RECEIPT_PATH` | `$XDG_RUNTIME_DIR/crest/last-response.ndjson` |
| Expected database | — | `CREST_EXPECT_DATABASE` | Optional check on the client's requests |
| Rex socket | `crestd --rex-socket` | `CREST_REX_SOCKET`, then `REX_SERVER` | Platform defaults below |

If `XDG_STATE_HOME` is unset, Crest uses `~/.local/state`. If `XDG_RUNTIME_DIR` is unset, Crest puts its own socket and receipt under `/tmp/crest-<uid>/crest/`, where `<uid>` is your numeric user ID.

For the **Rex socket**, Crest uses `~/Library/Application Support/rex/server.sock` on macOS. On Linux it prefers `$XDG_RUNTIME_DIR/rex/server.sock` when the Rex runtime directory exists, then checks `$XDG_STATE_HOME/rex/run/server.sock` and `/run/rex/server.sock`. See [socket selection](../src/paths.rs) for fallback details.

Before backing up a database or automating a task, run `crest --rpc-json report --live`. Check `result.database_path`, `result.rex_socket_path` and `result.rex_observed`. To pin a script to a specific database, set `CREST_EXPECT_DATABASE` to the exact absolute path reported by the daemon. A mismatch stops the request before the operation runs.

## Before a Rex or Crest upgrade

A Rex server restart can stop every terminal program, including a `crestd` running inside Rex. A [restored layout](https://www.superlogical.com/rex/docs/features/session-restore) may show the same blocks with new shells. Keep the daemon outside the server it watches when possible.

1. Check the actual server with `rex --autostart=false api call server.version`. This build requires control API 37. Select the same socket in both tools. The daemon accepts `--rex-socket PATH` or `CREST_REX_SOCKET`, then checks `REX_SERVER` before platform defaults.
2. Pause new assignments. Record the results of `crest --rpc-json report --live`, `crest who --all` and `crest pending` privately. For each active agent confirm the logical ID, working directory, harness, native conversation ID and how to resume that exact conversation. Save uncommitted work. A block ID alone cannot resume an agent.
3. Before upgrading Crest, back up the [selected SQLite database](#runtime-paths) with SQLite's `.backup`. **Migration 008** leaves existing terminal bindings without an instance ID. The first complete observation marks these ready bindings lost, even when Rex stayed up. Verify and adopt each surviving program again. The logical identities and earlier receipts remain in the database.
4. After the upgrade, check `rex_observed`, `rex_api_revision` and `rex_instance_id` in `crest --rpc-json report --live`. Check `rex_error` if the observation failed. Follow [recovery after a Rex restart](../skills/crest/references/lifecycle.md#after-a-rex-restart) before resuming assignments.

## PATH in Rex-spawned panes

Run `command -v crest` in the agent's pane. Cargo normally installs the binaries in `~/.cargo/bin`. A Rex server started by a desktop app or a service may have a different `PATH` from your login shell.

If `~/.local/bin` is already on the pane's `PATH`, you can link the binaries there. These commands leave existing files and symlinks alone.

```sh
mkdir -p ~/.local/bin
test -e ~/.local/bin/crest || test -L ~/.local/bin/crest || ln -s ~/.cargo/bin/crest ~/.local/bin/crest
test -e ~/.local/bin/crestd || test -L ~/.local/bin/crestd || ln -s ~/.cargo/bin/crestd ~/.local/bin/crestd
```

Check `crest --version` in the agent's pane. If it finds a different installation, check the order of the directories on `PATH`.

## Agent skills and session hooks

Any agent with shell access can read the bundled instructions with `crest --skill`. Use `crest --skill lifecycle` or `crest --skill messaging` for the detailed procedures. These reads work before the daemon starts.

For clients that discover skills in `~/.agents/skills`, run the following from the root of your Crest checkout. Keep the checkout in place so the link continues to work.

```sh
mkdir -p ~/.agents/skills
test -e ~/.agents/skills/crest || test -L ~/.agents/skills/crest || ln -s "$PWD/skills/crest" ~/.agents/skills/crest
```

For clients with their own skill directory, link the whole [`skills/crest` directory](../skills/crest) there, including its `references` folder. Check any existing installation before replacing it.

Registering a Rex pane gives it a Crest address. Messaging works without a native conversation ID. To associate the current conversation with that pane, the agent or its hook must report the ID. Check `native_session_id` on the ready incarnation in `crest --rpc-json report --live --active`. If the field is missing, the conversation is unknown. A reported ID supports `crest whoami --session ID` and [context renewal](../skills/crest/references/context-reset.md).

- **agy** can [report its conversation on the first invocation of each turn](#agy-conversation-ids).
- **Claude Code and Codex** can register [the session start hook](../hooks/crest-session-start.sh) on `SessionStart`.
- **Grok** can register [the session start hook](../hooks/crest-session-start.sh) under `[[hooks.SessionStart]]` in `~/.grok/config.toml` (with `args = ["grok"]`, `env = { CREST_BIN = "$HOME/.local/bin/crest" }` if needed, and **no** `matcher` so both `/new` and resumed sessions fire).
- **OpenCode** can load [the session reporter](../hooks/opencode-crest-session.js) as a TUI plugin.
- **Codex** can also [bind the current thread](../skills/crest/references/lifecycle.md#native-codex) with `crest source --bind` on its first turn and after a clear.

### agy conversation IDs

Use the [Antigravity CLI hook](https://antigravity.google/docs/hooks/?tab=cli) named `PreInvocation`. On agy 1.5.30, `SessionStart` runs for a fresh conversation but can be skipped on resume. The first invocation of a turn covers both cases.

Merge this entry into `~/.gemini/config/hooks.json` for your user, or `.agents/hooks.json` for one workspace. Preserve any other entries. The command ships with the `crest` binary. If `crest` is missing from the agent's `PATH`, specify its absolute path.

```json
{
  "crest": {
    "PreInvocation": [
      { "type": "command", "command": "crest session-report --hook agy", "timeout": 5 }
    ]
  }
}
```

If you already run `hooks/crest-session-start.sh agy`, update the CLI first. The script now calls the same command. Move its registration to `PreInvocation` and keep just one Crest handler.

Check `/hooks` in agy. Start or resume a conversation in a registered Rex pane, send a prompt, then run `crest whoami` in that pane or `crest who --rex-block BLOCK_ID` from another shell. Look for `native_session_id`. If you run multiple daemons, make sure the agent inherits the [socket and database settings](#runtime-paths) of the daemon that owns its pane.

The hook ignores calls outside Rex and subagent conversations. It sends only the binding information to Crest and leaves the CLI receipt alone. After `crest clear`, expect the ID to be absent until the next prompt. If an ID is missing, check the hook, pane registration and daemon selection. A common working directory cannot identify a conversation.

## Automatically register named terminals & interactive agents

Recognized coding-agent harnesses launched manually inside interactive shells (`agy`, `claude`, `codex`, `opencode`, `pi`, `grok`) are registered automatically by default. Exclude any supervisor-managed session (such as Work Pilot) with `--exclude-auto-adopt-session SID`:

```sh
crestd --exclude-auto-adopt-session PILOT_SID
```

Shell-hosted known harnesses on default `"shell"` labels receive a unique working-directory alias, get their Rex block label updated, and bind `bound_foreground_pid` so quitting back to the shell marks the incarnation `lost` and blocks input to the shell prompt.

For arbitrary custom programs without a recognized harness name, dedicate a Rex session and pass `--auto-adopt-session SID`. Get the exact session ID from `rex ls` and reserve custom labels for agents. Check `auto_adopt_sessions` and `auto_adopt_excluded_sessions` in `crest --rpc-json report --live`. See the [launch examples and reuse rules](../skills/crest/references/lifecycle.md#automatic-registration).

## Systemd user service (`crestd.service`)

Example `~/.config/systemd/user/crestd.service`:

```ini
[Unit]
Description=Crest durable coordination daemon for Rex
After=rex.socket default.target
Wants=rex.socket

[Service]
Type=simple
ExecStart=%h/.cargo/bin/crestd \
    --db %h/.local/state/crest/crest.sqlite3 \
    --socket %t/crest/crest.sock \
    --rex-socket %t/rex/server.sock
Restart=always
RestartSec=5s
UMask=0077
StateDirectory=crest
StateDirectoryMode=0700
RuntimeDirectory=crest
RuntimeDirectoryMode=0700

[Install]
WantedBy=default.target
```

Enable and start it:

```sh
systemctl --user daemon-reload
systemctl --user enable --now crestd.service
```

For cross-host federation over `rex forward` (SSH/Tailscale/Rex plugins), allow network address families, disable `PrivateTmp` (so OpenSSH can read `/etc/ssh/ssh_config.d/*`), and expose `PATH` and `SSH_AUTH_SOCK` in a drop-in (`systemctl --user edit crestd.service` or `~/.config/systemd/user/crestd.service.d/federation.conf`):

```ini
[Service]
RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6
PrivateTmp=no
Environment="PATH=%h/.local/bin:%h/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
Environment="SSH_AUTH_SOCK=%t/ssh-agent.socket"
```

## Remote access (Mac & iOS via Rex)

- **Mac (`Rex.app`):** Add the Linux host over SSH:

  ```sh
  rex hosts add <label> ssh://<ssh-host>
  ```

- **iOS / Tailscale Serve:** Configure `rex.service` with a systemd drop-in (`systemctl --user edit rex.service`) adding a `tailnet-serve://` socket listener, then point `tailscale serve` at that socket:

  ```ini
  [Service]
  ExecStart=
  ExecStart=/path/to/rex server run --log-format text --extra-listen tailnet-serve://%t/rex/tailnet-serve.sock
  ```

  ```sh
  systemctl --user daemon-reload && systemctl --user restart rex.service
  sudo tailscale serve --bg --yes unix:"$XDG_RUNTIME_DIR/rex/tailnet-serve.sock"
  ```

After restarting `rex.service`, follow the [recovery procedure](../skills/crest/references/lifecycle.md#after-a-rex-restart).

## Further reading

- [Follow the two questions in the demo](conversation.md#follow-the-two-questions) or [troubleshoot a missing answer](#when-an-answer-doesnt-arrive).
- [Start or hand off an agent](../skills/crest/references/lifecycle.md), [schedule a message](../skills/crest/references/scheduling.md) or [renew a conversation](../skills/crest/references/context-reset.md).
- [Receive replies in code](../skills/crest/references/socket-waiters.md) or [pull replies with acknowledgments](../skills/crest/references/pull-replies.md).
- [Rex control API](rex-protocol.md) · [Crest specification](../SPEC.md) · [Tests](testing.md)
