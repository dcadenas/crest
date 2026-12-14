# Crest and the Rex control API

Crest requests `rex.control.v1` revision **37**. The contract below was exercised on Rex Server `1.0.2-preview.2` on macOS. A newer server must negotiate revision 37. The installed CLI and running server can differ.

```sh
rex version
rex --autostart=false api call server.version
rex --autostart=false api list --json
rex --autostart=false api call block_creator.list
rex skill status
```

The revision in `welcome.api_revision` governs a connection. `api_server_revision` reports the server's maximum. In a disposable test, a client negotiating 24 against the newer server could see `input` in the method catalog, but the call returned `revision_too_low`. Launch keys were silently ineffective at 24. Crest uses one tested revision and has no fallback that might repeat an effect. Check the [server API](https://www.superlogical.com/rex/docs/automate/server-api) and [method reference](https://www.superlogical.com/rex/docs/reference/api) when raising the revision.

## Connect without joining a session

1. Open the local Unix socket. Linux normally uses `$XDG_RUNTIME_DIR/rex/server.sock` and macOS uses `~/Library/Application Support/rex/server.sock`. See [operations](operations.md) for overrides.
2. Upgrade to WebSocket at `ws://localhost/api/control` with `Sec-WebSocket-Protocol: rex.control.v1`. Send `hello` with both revision fields set to 37 and check the server's subprotocol and `welcome`.
3. Make `session.bootstrap` the first request. Use `event_scope: "session"` for inventories and targeted jobs. The watcher and prompt observations need `"all"` to receive terminal events. Pass `attach_session_ids: []` explicitly. Omitting it joins a selected session and changes the visible client list.

```json
{"type":"request","id":"1","method":"session.bootstrap","payload":{"event_scope":"all","attach_session_ids":[]}}
```

Use `server_status.instance_id` for this connection and `attach_all.sessions` for the initial inventory. Apply the result first, then events with a higher `seq`, including those received before the response. Rex may disconnect a slow subscriber. Reconnect with a new bootstrap and request a full observation. There is no durable event cursor.

## Which signals count

| Evidence from Rex | Crest action |
| --- | --- |
| Session creation or destruction, block creation or closure, `session_view_changed` | Coalesce events and refresh. Changing a block label produced only a view change in tests. |
| `process_changed` or `pwd_changed` in a selected session | Recheck candidates. A shell may have used `exec` to become an agent. |
| `child_exited` | Refresh even if an exited terminal is retained. |
| `session.list_blocks`, `process`, `pwd`, `program_status` | Verify terminal identity and lifecycle. Include detached blocks. Discard incomplete or inconsistent inventories before any reconciliation. |
| Root `program_status_changed` | An `idle`, `working` or `done` update wakes the delivery queue. Recheck status on each due target before writing. |
| During prompt observation | Count a root `working` or `blocked` event only on the exact target. Named jobs, other blocks and prior activity do not count. |
| Client, clipboard, selection, title and port events | Ignore for registration. The watcher's own connection must not trigger another scan. |

The watcher requests a check. Only a fresh inventory can establish a binding. When the layout changes mid-read, discard the partial result and read it again once. On-demand checks and periodic snapshots also work when the event stream is unavailable. Auto-registration requires an exact session selection and a fresh named agent terminal. It works without harness hooks. See [registration and recovery](../skills/crest/references/lifecycle.md#automatic-registration).

The [event catalog](https://www.superlogical.com/rex/docs/reference/events) has no typing, Enter or message-received event. In an isolated receiver, a typed key, paste and Enter produced no such notifications. `client.perform` and `client.reply` concern actions performed by a Rex client. Neither is an agent inbox. Crest supplies addressed envelopes, correlation, durable asks and [explicit acknowledgments](../skills/crest/references/socket-waiters.md). A [Rex agent hook](https://www.superlogical.com/rex/docs/automate/agent-skill) can give a harness terminal context. Crest's native session report binds a conversation separately.

## Launch once

Crest records a fresh key in the SQLite operation intent before `session.new_window`, `session.new_split` or detached `session.new_block`. The top-level `idempotency_key` belongs to that operation. Rex deduplicates successful requests briefly by principal and method. Replaying a key on a new connection, with a different label, against a different session or after closing the block returned the original ID in tests. After a server restart the same key created a new block. Never infer liveness from a successful replay or retry an uncertain launch.

Use `com.superlogical.terminal.shell` with `options.command` as an argument vector, `options.cwd` and `exit.on_completion: false`. Pass non-secret variables as strings through `options.env`. Rex can save those with the terminal. Absolute executables use `shell: "none"` and `login: false`. Named executables retain shell environment lookup.

Rex silently fell back to the home directory for a missing working directory. Check it before creation and verify the resulting process directory. `target.resolve` may match a label or ID suffix. Require an exact full block ID, session and label. Keep an unverified response for inspection and withhold the first message. `initial_input` cannot provide the post-launch checks.

## Input and receipts

Read [OSC 7501 program status](https://www.superlogical.com/rex/docs/build/program-status) on the intended terminal. A blocked root holds the delivery. Record submission before writing, then submit the envelope and Enter together.

```json
{"type":"request","id":"3","method":"block.method","payload":{"session_id":"session:…","block_id":"block:…","method":"input","args":{"parts":[{"paste":"<crest …>\nmessage\n</crest>"},{"key":"enter"}]}}}
```

The parts are one terminal write. A test with two clients demonstrated interleaving between separate paste and key calls. `bytes_written` confirms transport only. With bracketed paste disabled, inner newlines can become carriage returns. Terminal modes cannot establish model readiness or that an agent read the message. Slash commands keep a short autocomplete delay and recheck the modal before Enter. Partial input requires inspection.

## Movement, restart and undo

A transfer emits a closure on the old session and a creation on the new one. The process and block ID stay the same. Resolve the block in a complete snapshot of the same server instance, then change the route without changing the incarnation or its asks.

A [server restore](https://www.superlogical.com/rex/docs/features/session-restore) can reuse every ID while launching a shell in place of a program. Every targeted job checks the instance saved with that incarnation against its new connection. A mismatch prevents the write. A ready binding with an absent or different instance becomes lost on reconciliation. A program resume record is a restart recipe, so confirm the actual thread before adopting it.

An undoable close hides the still-running process from listings and lookup until undo. Crest retirements request a normal close. If an operator restores a block after Crest marked it lost, inspect the program and use explicit adoption.

## Repeat the checks

Run `cargo test --test real_rex --test rex_contract --test process_kill_faults` with the candidate `rex` on `PATH` or in `REX_BIN`. Use an isolated server for experiments. The event test delays periodic scans, checks the database without a refreshing command, moves the window, sends a message and closes the block. The fault tests interrupt writes on both sides of their responses. See the [test matrix](testing.md).
