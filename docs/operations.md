# Operations & Remote Access

Operational recipes for running `crestd` under systemd and connecting remote Rex clients.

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

After restarting `rex.service`, run `crest recover` to reconcile live block state.
