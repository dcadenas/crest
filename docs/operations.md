# Operations & Remote Access

Operational recipes for running `crestd` under systemd and connecting remote Rex clients.

## Before a Rex or Crest upgrade

A Rex server restart can stop every terminal program, including a `crestd` running inside Rex. A [restored layout](https://www.superlogical.com/rex/docs/features/session-restore) may show the same blocks with new shells. Keep the daemon outside the server it watches when possible.

1. Check the actual server with `rex --autostart=false api call server.version`. This build requires control API 37. Select the same socket in both tools. The daemon accepts `--rex-socket PATH` or `CREST_REX_SOCKET`, then checks `REX_SERVER` before platform defaults.
2. Pause new assignments. Record the results of `crest --rpc-json report --live`, `crest who --all` and `crest pending` privately. For each active agent confirm the logical ID, working directory, harness, native conversation ID and how to resume that exact conversation. Save uncommitted work. A block ID alone cannot resume an agent.
3. Before upgrading Crest, back up the selected SQLite database with SQLite's `.backup`. **Migration 008** leaves existing terminal bindings without an instance ID. The first complete observation marks these ready bindings lost, even when Rex stayed up. Verify and adopt each surviving program again. The logical identities and earlier receipts remain in the database.
4. After the upgrade, check `rex_observed`, `rex_api_revision` and `rex_instance_id` in `crest --rpc-json report --live`. Check `rex_error` if the observation failed. Follow [recovery after a Rex restart](../skills/crest/references/lifecycle.md#after-a-rex-restart) before resuming assignments.

## PATH in Rex-spawned panes

If your `rex.service` unit puts `~/.local/bin` on `PATH` without `~/.cargo/bin`, symlink both binaries there so coding agents spawned inside Rex panes can invoke `crest`:

```sh
ln -sfn ~/.cargo/bin/crest ~/.local/bin/crest
ln -sfn ~/.cargo/bin/crestd ~/.local/bin/crestd
```

## Automatically register named terminals

For a Rex session dedicated to agents, add `--auto-adopt-session SID` to the daemon command. Get the exact session ID from `rex ls` and reserve custom labels for agents. Check `auto_adopt_sessions` in `crest --rpc-json report --live`. See the [launch examples and reuse rules](../skills/crest/references/lifecycle.md#automatic-registration).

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
