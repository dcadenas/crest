---
name: crest-deploy
description: "Put a new crest/crestd build in front of a running Rex coordination daemon: discover the systemd unit and paths, back up SQLite safely, install every binary on PATH, restart crestd, and prove it came back. Use when asked to deploy, ship, roll out, install, or restart crest or crestd, after adding a SQLite migration, when a committed fix is not live yet, or before concluding a change is running."
---

# Deploying crest and crestd

A committed fix changes nothing until the installed `crest` binary and running `crestd` daemon use it. Because `crestd` opens and migrates SQLite WAL state at startup, back up the database before replacing binaries or restarting the service.

Restarting `crestd.service` is an external effect. Confirm before restarting unless the user already requested that deploy or restart.

Before crossing migration 008 on any platform, check `rex --autostart=false api call server.version` for control API 37. Save `crest who --all`, `crest pending` and the native conversation IDs privately. Existing terminal bindings have no Rex instance ID and will become lost at the first successful observation. Plan to verify and re-adopt surviving programs using [the recovery guide](../crest/references/lifecycle.md#after-a-rex-restart).

## Match the running setup

Use `crest --rpc-json report --live` to find the database, sockets and selected sessions. Compare them with the running `crestd` process and check `which -a crest crestd`. Upgrade the matching installation only. Preserve separate application bundles and daemons.

For a foreground daemon on macOS, check the exact process, block and launch arguments. Back up the binaries and database privately. Test `crestd --migrate-only --db COPY` on a separate SQLite backup. Stop only the verified daemon with `SIGTERM`, wait for its exit and take a final backup. Replace binaries by atomic rename on the same filesystem. Start one daemon with the original sockets, database and session selection. Leave the Rex server and agent processes running. Verify the migration, rebind verified programs as needed and compare the logical IDs, native threads and pending work.

## Discover a systemd user service

Read the unit file instead of guessing paths:

```sh
systemctl --user cat crestd.service
```

Note `--db`, `--socket`, and `--rex-socket` from `ExecStart`. Check the binary and schema gap:

```sh
systemctl --user status crestd.service | rg "Active|ExecStart|Main PID"
crest --version
which -a crest crestd
sqlite3 -readonly <db> "SELECT COALESCE(MAX(version), 0) FROM schema_migrations;"
ls /home/daniel/code/crest/migrations/ | tail -n 1
git -C /home/daniel/code/crest log --oneline origin/main..HEAD
```

A live `schema_migrations` version below the newest file under `migrations/` means a deploy and one-way migration are pending.

## Back up SQLite before upgrading

```sh
sqlite3 <db> ".backup '<db>.bak-v<N>-$(date +%Y%m%d-%H%M%S)'"
```

Use `.backup`, never `cp`. The database runs in SQLite WAL mode, so plain file copies can miss committed transactions in `-wal`. Keep the migration version `<N>` in the backup filename; down-migrations do not exist.

## Install all binaries on PATH

Build and install using Crest's external target directory so `/home/daniel/code/crest/target` stays absent:

```sh
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/crest-target"
cargo install --path /home/daniel/code/crest --force
```

Ensure `~/.local/bin/crest` and `~/.local/bin/crestd` (or whichever path appears in `rex.service` and `which -a crest crestd`) resolve to the newly installed `~/.cargo/bin/{crest,crestd}` binaries:

```sh
ln -sfn ~/.cargo/bin/crest ~/.local/bin/crest
ln -sfn ~/.cargo/bin/crestd ~/.local/bin/crestd
```

If `~/.cargo/bin` and `~/.local/bin` diverge, interactive shells and Rex-spawned agent blocks run different versions silently.

## Restart and verify

```sh
systemctl --user restart crestd.service
```

`crestd` opens and recovers SQLite *before* binding `crest.sock`. If startup recovery or migration fails, `crest.sock` never binds and CLI calls fail with transport errors; inspect `journalctl --user -u crestd.service -n 50 --no-pager`.

Verify all checks before reporting success:

```sh
systemctl --user status crestd.service | rg "Active|Main PID"
sqlite3 -readonly <db> "SELECT MAX(version) FROM schema_migrations;"
crest who
crest pending
diff -u /home/daniel/code/crest/skills/crest/SKILL.md <(crest --skill)
```

Compare `crest who` and `crest pending` counts before and after restart. Recovery is idempotent, so unexpected lost incarnations indicate a Rex or snapshot mismatch to investigate with `crest-diagnose`.
