# Upgrade and Removal

## Upgrade

**This release does not read earlier databases.** 0.3.0 cannot open databases,
backups or archives written by 0.2.5 or any earlier build, and provides no
upgrade: it refuses them at startup with `RDB-FORMAT-0101 unsupported_format`
and changes nothing. Keep the earlier binary to read old data, and create a
new database for 0.3.0. Until 1.0.0, any release that changes the durable
format does the same.

Every release binds each database file to a SemVer-decoupled marker pair: the
`.riffdb-format-v2` marker recording `(storage_epoch, physical_layout_version,
min_reader_version, active_writer_version)`, and the `.riffdb-format-v1` fence
marker written first beside it. 0.3.0 writes epoch 2, layout 1, minimum reader
4, writer 4. A daemon opens a store only when both markers equal its own
exactly and the store's catalog is V3 with a `FreshV3` origin; no marker is
advanced at open.

- **Same-format restarts:** a release that changes no durable encoding keeps
  its identity, so patch releases and same-format rolling restarts, including
  `riffdb follower switchover`, open their stores as before.
- **Any other store** (an earlier release's markers, no marker over an
  existing file, a newer release's markers, or this release's markers over a
  store of another catalog or origin) is refused with `RDB-FORMAT-0101`,
  reason `unsupported_format`, the retained and binary identities, and the
  action `create_new_database`. The process exits non-zero, and no option
  forces, resets or converts. A refusal decided from the markers comes before
  any engine open and changes nothing. A refusal of this release's markers
  over another catalog or origin comes after the ordinary open, which may
  repair the engine's allocator state; it changes no row and no marker.
  Restore refuses an earlier backup before replacing its target, and archive
  extension refuses an earlier archive destination.
- **This release's partial marker pair** (its fence marker beside a store
  without the v2 marker, as a restore interrupted before its last step leaves
  it, or its v2 marker without the fence) is not another release's store. It
  is refused with `RDB-FORMAT-0101` as an ambiguous marker inventory, with
  no retained identity and the action to rerun the interrupted restore or
  initialization with this release, or to have an operator review the
  database's marker files; nothing is changed. A completed rerun publishes
  the pair and the daemon starts. Never copy a marker from another database
  or remove one.
- **Replication:** `StreamChangelog` binds catalog V3 as a constant of each
  binary. A peer offering another catalog receives the typed
  `UNSUPPORTED_CATALOG` refusal; no catalog version is negotiated, and a
  mixed-version cluster across a durable-format change is unsupported before
  1.0.

To move to 0.3.0 from an earlier release:

1. Keep the earlier binary, with its data directory, to keep or export the
   old data (application export is supported on every release).
2. Stop the service, and move the data directory and the backup root aside.
3. Start 0.3.0; it creates a new database.
4. Redeploy the application.

`cargo riffdb upgrade` does not carry a store across this change: the new
daemon refuses the earlier store, fails readiness, and the upgrade rolls back
to the previous binaries as described below.

The sections below describe tools of earlier releases that remain in this
build until their removal. None of them lets 0.3.0 open an earlier store.
### Pre-Upgrade Preflight (`riffdb server upgrade-check`)

Before replacing binaries, inspect the candidate release's exact upgrade strategy against
the configured `.redb` paths and live server health:

```bash
riffdb --config ~/.config/riffdb/client.toml server upgrade-check \
  --candidate-cli ./target/release/riffdb \
  --database-path /absolute/path/to/riffdb.redb
```

Use `--offline` when `riffdbd` is already stopped. `server upgrade-check` reports one of:

- `already_current` or `compatible_restart`: safe for immediate binary replacement and
  sub-second in-place restart.
- `online_epoch_upgrade`: stage the new format epoch online with `riffdb storage upgrade --online`
  or automatically through `cargo riffdb upgrade`.
- `offline_in_place` or `export_reimport_only`: follow the explicit stopped-service
  backup or export/reimport procedure below.

### One-Command Source Convenience Upgrade (`cargo riffdb upgrade`)

For `--user`, `--system`, or `--config-root` installations, `cargo riffdb upgrade` runs
`server upgrade-check` with the candidate CLI, executes `storage upgrade --online` automatically
when an online epoch transition is required, atomically installs `riffdbd`, `riffdb`, and
`riffdb-mcp`, restarts the daemon, and verifies post-start authenticated `server health`:

```bash
verified_bin_dir="$PWD/target/release"

# User scope
cargo riffdb upgrade --user --from-binaries "$verified_bin_dir"

# System scope
cargo riffdb upgrade --system --from-binaries "$verified_bin_dir"
```

Close any client-spawned `riffdb-mcp` stdio bridges so newly spawned bridges pick up the
upgraded binary. In `--config-root` mode, `scripts/release-source-upgrade` stages candidate
binaries before stopping the live daemon and waits up to `RIFFDB_UPGRADE_STOP_TIMEOUT_SECS`
(default `60` seconds) for clean shutdown; if the predecessor does not stop in time or the
restarted daemon fails readiness, the script rolls back the previous binaries automatically.

After a rollback the script exits non-zero and leaves at most one `riffdbd` running, from the
restored binaries. The predecessor is only ever sent `SIGTERM`. If it misses the stop timeout,
the script waits one more stop timeout: a predecessor that exits in that window is restarted,
and one that is still alive is reported as still running (it has received `SIGTERM`, so check
it before retrying). If the PID in `riffdbd.pid` stops being `riffdbd` for this `server.toml`
during the upgrade, that process is not signalled and the predecessor is restarted. An upgraded
daemon that does not report readiness within `RIFFDB_UPGRADE_READY_TIMEOUT_SECS` (default `30`
seconds) is stopped, with `SIGKILL` if it ignores `SIGTERM`, before the predecessor is
restarted; a restarted predecessor that is slow to report readiness is left running. If the
predecessor cannot be restarted, the script removes `riffdbd.pid` and reports that `riffdbd` is
not running. Both timeout variables must be whole seconds from `1` to `99999` without leading
zeros; any other set value, including an empty one, is rejected before anything is changed.

### Single-Node Online Epoch Upgrade (`riffdb storage upgrade --online`)

When moving across a physical storage epoch on a single node without `cargo riffdb upgrade`,
stage the successor store online against the live primary:

```bash
riffdb --config /etc/riffdb/client.toml storage upgrade --online \
  --database-path /var/lib/riffdb/data/default.redb \
  --candidate-binary /path/to/candidate/riffdbd \
  --server-config /etc/riffdb/server.toml \
  --predecessor-pid "$(pidof riffdbd)"
```

`storage upgrade --online` mints a short-lived replication capability, registers a loopback
candidate follower, streams `Changelog V3` bootstrap and live delta catch-up into a private
sibling directory while foreground writes continue, fences the predecessor at cutover,
drains the final delta sequence (`RPO = 0`), promotes the successor store, stops the
predecessor cleanly when `--predecessor-pid` is provided, retains predecessor artifacts in
`predecessor-retained/`, and swaps the promoted store into `--database-path`.
The swap uses storage's checked file inventory for both stores, including
sealed journal generations and spare or interrupted journal workspaces. If a
rerun follows a crash mid-swap or after promotion, `storage upgrade --online`
verifies the predecessor is stopped (failing closed if the database ownership
lock is still contended), resumes the persisted swap journal or `promoted_stopped`
stage, and restores the original file UID/GID on Unix.

`--predecessor-pid` is signalled only after the CLI proves the PID is a
`riffdbd` process whose configuration file is the same file as
`--server-config`. On Linux the CLI reads `/proc/<pid>/cmdline` for `--config`
and, when the daemon was started without `--config`, `/proc/<pid>/environ` for
`RIFFDB_CONFIG`. Any other live process is left untouched and the command
fails with `predecessor_identity_unverified`; so does a daemon whose
environment the CLI is not permitted to read (for example when it runs as
another user). On `predecessor_identity_unverified`, nothing was signalled and
no file was moved: stop the daemon yourself (or run the CLI as a user allowed
to inspect it), then rerun the same command. Outside Linux the CLI
reads the command line from `ps`, so the daemon is verified only when it was
started with an absolute `--config` path containing no whitespace, and a
`RIFFDB_BACKUP_ROOT` override in its environment cannot be seen: pass the same
`RIFFDB_BACKUP_ROOT` to the CLI yourself. A PID that has already exited counts as stopped. Stopping the named PID or unit is never taken as proof that
the database is free: immediately before every swap, first run or resumed, the
CLI probes the database file, the retained predecessor file, and the backup
root's `.maintenance/owner.lock`. If a live process still holds one of them (for
example a supervisor restarted `riffdbd`, or the PID file was stale) the command
fails with `predecessor_still_running` and moves no file. Stop the running
daemon, or pass its current PID, and rerun the same command.

The backup root is resolved the way `riffdbd` resolves it: `RIFFDB_BACKUP_ROOT`
(absolute) in the command's environment overrides the backup root in
`--server-config`. If the daemon was started with `RIFFDB_BACKUP_ROOT` or
`--backup-root`, run `storage upgrade --online` with the same
`RIFFDB_BACKUP_ROOT`; when the CLI can see that the daemon named by
`--predecessor-pid` uses a different root it fails with
`predecessor_backup_root_mismatch` before staging, fencing, or signalling
anything. `--predecessor-systemd` applies the same identity and backup-root
checks to the unit's main PID before stopping the unit. On Linux, if the
daemon's environment cannot be read, an override cannot be ruled out and the
command fails with `predecessor_identity_unverified` without signalling it;
stop the daemon yourself and rerun. The CLI holds that root's `.maintenance/owner.lock` until the last
file of the swap has been moved, so a daemon started during the swap refuses to
open the store. If neither an `owner.lock` nor the database file can be found to
probe, the command fails with `predecessor_lock_probe_failed` instead of
swapping; check `--database-path` and the backup root.

#### Recovering from `corrupt_swap_journal`

The swap records its progress in `swap-journal.json` inside the stage directory
`.riffdb-online-upgrade-<database-file>-<id>/` beside the database. If that
journal is unreadable, a rerun fails with `corrupt_swap_journal`, prints the
journal path, and moves nothing. Only a journal in a stage directory of the
database being upgraded blocks it; other databases in the same directory are
unaffected. The swap never deletes a store file: it first moves every
predecessor file (the database file, then its sidecars) into
`<stage>/predecessor-retained/`, and only then moves the successor files from
`<stage>/data/` to the database directory. To finish by hand:

1. Keep `riffdbd` stopped for this database and copy the database directory,
   including the stage directory, somewhere safe.
2. Find how far the swap got, using the database file name (for example
   `default.redb`):
   - `predecessor-retained/default.redb` is absent: nothing moved. Go to step 4,
     then rerun `storage upgrade --online` with the same arguments.
   - `predecessor-retained/default.redb` and `data/default.redb` both exist: the
     database directory holds only predecessor files. Move the remaining
     `default.redb.*` sidecars into `predecessor-retained/`, then move every
     `default.redb*` file from `data/` into the database directory.
   - `predecessor-retained/default.redb` exists and `data/default.redb` does
     not: the database directory holds only successor files. Move the remaining
     `default.redb.*` files from `data/` into the database directory.
3. Restore the daemon user's ownership on the moved files.
4. Rename the unreadable journal out of the way (for example to
   `swap-journal.json.corrupt`), then start the candidate `riffdbd`, or rerun
   the upgrade if step 2 said so.

### Multi-Node HA Same-Format Rolling Restart (`riffdb follower switchover`)

For replicated deployments, a release that keeps the durable format (the same
marker pair) is rolled out followers first with a coordinated lossless
switchover (`RPO = 0`) so client traffic, event stream cursors, and query
continuation tokens remain uninterrupted. A release that changes the durable
format refuses every earlier store, so it cannot be rolled through a running
cluster; create new databases as described above.

1. Run `riffdb server upgrade-check` against each node's `.redb` path with the candidate CLI.
2. Restart each follower pod or daemon on the new binary one at a time. Each
   follower opens its unchanged store, its markers untouched, and streams
   catalog V3 from the existing primary.
3. Verify the target follower has caught up (`riffdb follower status`) and run a coordinated
   lossless switchover:

   ```bash
   riffdb --config /etc/riffdb/operator.toml follower switchover \
     --primary https://riffdb-0.example.com:7443 \
     --target https://riffdb-1.example.com:7443 \
     --database-id 018f22a1-7b3c-7def-8123-456789abcdef \
     --history-incarnation 1 \
     --leadership-epoch 1 \
     --hold-id 71717171717171717171717171717171 \
     --registration-generation 2 \
     --reattach-hold-id 70707070707070707070707070707070 \
     --reattach-trust-root-path /run/riffdb-protected/riffdb-ca.pem \
     --reattach-credential-path /run/riffdb-protected/replication-source.credential
   ```

   `follower switchover` drains in-flight commits on `--primary` behind `CutoverHoldGate`
   to `S_handoff`, promotes `--target` at `leadership_epoch + 1` while preserving
   `history_incarnation`, registers `--reattach-hold-id` on the promoted primary, and
   converts `--primary` in place into an attached follower streaming delta frames from
   `S_handoff + 1` without disk wipe or re-bootstrap. Both nodes persist CRC32C-verified
   `<data_dir>/replication-role-state-v1.json` so subsequent restarts preserve their
   runtime roles regardless of static bootstrap `ConfigMap` settings.
4. Restart the former primary on the new binary; it opens its unchanged store
   as an attached follower and catches up any delta commits.

### Stopped-Node Storage Conversion (`riffdbd --convert-storage`)

`riffdbd --convert-storage` is not an upgrade path to 0.3.0, and no release
before 1.0.0 provides one (`ADR-0399`). The flag remains in this build only
until its removal. A store it has converted carries this release's marker
pair over a catalog whose origin is `V2ToV3`, and 0.3.0 refuses that store
after its ordinary open with `RDB-FORMAT-0101 unsupported_format` and the
action `create_new_database`, changing no row. Do not run it; keep the
earlier binary for the old data and create a new database as described
above.

**Saga rows on catalog V3 stores.** A catalog V3 store holds saga rows only in
the `riffdb.saga.instance/v2` encoding, which records the capability that
authorised each step (`ADR-0381`). On a catalog V3 store, a V1 saga row or
saga journal frame, or a `.sagalog` file beside the database, is a typed
`IncompatibleFormat` storage error naming this offline conversion; it is never
treated as "not a saga". A `.sagalog` stops the daemon at start-up. A V1 row
stops it at start-up when the start validates every table (after an unclean
stop whose validation checkpoint it cannot use); otherwise the row, like a V1
journal frame, is refused when a saga is first read. The error carries the
closed remedy `convert_storage`, and the daemon's failure event reads:

```text
RDB-LOG-0004 [server] server lifecycle failed {"cause":"startup","class":"IncompatibleFormat","diagnostic":"stop the node and rerun the offline storage conversion: riffdbd --convert-storage <ALIAS>","fix":"stop_the_node_and_rerun_riffdbd_convert_storage","remedy":"convert_storage"}
```

When operational logging cannot start, the same refusal is the plain line
`riffdbd startup validation refused the database class=IncompatibleFormat
remedy=convert_storage: stop the node and rerun the offline storage conversion:
riffdbd --convert-storage <ALIAS>`. Neither names a path, alias or stored value.
0.3.0 creates only catalog V3 stores, which hold no V1 saga row or
`.sagalog`; a store that does was not created by this release. Do not run the
conversion it names: keep the earlier binary for the old data and create a
new database as described above.

### Offline Backup-Bound Upgrade Procedure

When `riffdb storage preflight` or `riffdb server upgrade-check` reports `offline_in_place`:

1. Read `release/RELEASE_NOTES.md` and `docs/compatibility.md`.
2. Run `./scripts/ci-all`, `./scripts/demo --assert`, and
   `./scripts/release-poc --verify` at the exact source revision.
3. Quiesce application writes, close client-spawned MCP bridges, and stop the
   optional MCP socket and instances when installed. Keep only the
   administrative path needed for backup available.
4. Create an offline backup and poll its caller-stable operation ID to a
   terminal success. Do not readmit application traffic after the backup.
5. Stop `riffdbd` with SIGTERM and confirm a clean unit exit.
6. Preserve the old binaries, key documents, release bundle, SBOM, and
   checksums outside the database and backup roots.
7. Install all three binaries from one verified bundle.
8. With `riffdbd` still stopped, inspect the new binary's source-free decision:

   ```bash
   riffdb storage preflight --database-path /absolute/path/to/riffdb.redb
   ```

   If it reports `upgrade_required`, run only the printed action with the exact
   verified backup from step 4:

   ```bash
   riffdb storage upgrade \
     --database-path /absolute/path/to/riffdb.redb \
     --backup /absolute/path/to/verified-backup
   ```

   Keep the database closed throughout. A backup mismatch refuses before an
   upgrade receipt or format marker is created. Interrupted admitted upgrades
   are retried with the same database and backup; do not delete or edit the
   sibling `.riffdb-format-upgrade-v1` receipt.
9. Start `riffdbd` and require the complete startup validation and authenticated
   health result before admitting application traffic.
10. Re-run the budget smoke, inspect projection/outbox derived health, and only
    then restart MCP bridges and application clients.

For the optional system bridge, stop activation before draining instances:

```bash
sudo systemctl stop riffdb-mcp.socket
sudo systemctl stop 'riffdb-mcp@*.service'
```

Restart the socket only after authenticated database health succeeds.

Do not rotate digest keys in the same maintenance window as a binary or storage
upgrade. A retired key must remain in the readable list until no authoritative
or idempotency record needs it.

Downgrade is unsupported. Restoring a pre-upgrade backup is a destructive
history rewind, not a downgrade mechanism. It invalidates the destroyed suffix
even though `DatabaseId` is preserved.

## Removal

`cargo riffdb uninstall (--user|--system) [--no-stop]` removes only the
installed binaries and systemd unit files while preserving databases, backups,
digest keys, configuration, and credentials. Before deleting
any state, configuration, digest key, or credential, decide whether a retained
backup is intended to be restorable and verify it. Capability revocation is
part of the authoritative snapshot: revoking a capability after a backup does
not revoke the record inside that backup.

### Source Convenience Capability Revocation

The convenience bootstrap retains the operator and MCP capability IDs in the
operator's private XDG state root. Treat the owner and MCP capabilities as
independent: owner bootstrap can succeed before a deterministic capability
request or health failure prevents MCP creation. Resolve each identity whose
retained state shows that submission may have begun. Rerun the same
`cargo riffdb bootstrap` invocation when it can resolve that uncertainty;
correct a deterministic pre-MCP failure before retrying. Do not delete
`bootstrap.credential`, `mcp-capability.pending-id`, credential candidates, or
related recovery state while a server-side outcome is uncertain.

When `mcp-capability.id` exists and bootstrap is terminal, revoke that
generic MCP developer capability while the server is running and the operator
credential is still valid:

```bash
config_home="${XDG_CONFIG_HOME:-$HOME/.config}"
state_home="${XDG_STATE_HOME:-$HOME/.local/state}"
riffdb_bin="$HOME/.local/bin/riffdb" # Use /usr/local/bin/riffdb for --system.
"$riffdb_bin" \
  --config "$config_home/riffdb/client.toml" \
  capability revoke \
  "$(<"$state_home/riffdb/mcp-capability.id")" \
  --reason requested
```

If both `mcp-capability.id` and `mcp-capability.pending-id` are absent in
intact bootstrap state, and it is certain MCP creation was never submitted,
skip only MCP revocation. Continue to preserve or revoke the independently
created owner capability as described below. If an expected identity file was
lost or its submission outcome is uncertain, stop; local credential deletion
is not server-side revocation.

Revocation is a durable database operation. Removing a Codex entry, bearer
file, or service unit is not a substitute. Quiesce application writes after
unwanted capabilities are revoked, then create and verify the final retained
backup while one deliberately retained administrative capability and its
bearer are still usable. Keep application writes quiesced from that snapshot
through shutdown.

If the database state may be used again, retain that operator capability or
create and verify another administrative capability before removing local
files. For permanent retirement only, revoke the operator capability after
the final backup and immediately before shutdown:

```bash
config_home="${XDG_CONFIG_HOME:-$HOME/.config}"
state_home="${XDG_STATE_HOME:-$HOME/.local/state}"
riffdb_bin="$HOME/.local/bin/riffdb" # Use /usr/local/bin/riffdb for --system.
"$riffdb_bin" \
  --config "$config_home/riffdb/client.toml" \
  capability revoke \
  "$(<"$state_home/riffdb/operator-capability.id")" \
  --reason requested
```

Restoring the final backup restores its retained operator authority even when
the live database revoked that operator after the snapshot. Protect the
retained bearer as active and revoke or replace it immediately after any
restore.

### Source Convenience User Scope

If bootstrap registered the MCP server with Codex, remove that client entry
after server-side revocation and before deleting local files:

```bash
codex mcp remove riffdb
```

Close the active Codex session and any other client-spawned `riffdb-mcp`
process. Removing the client entry prevents future launches but does not
terminate an already-running stdio bridge.

Stop and disable the user service and remove only the installed binaries and
unit (pass `--no-stop` if the service was installed with `--no-start` and no
user manager is running after confirming no `riffdbd` process is using the
database):

```bash
cargo riffdb uninstall --user
```

The uninstaller deliberately leaves the database, backups, keys, server/client
configuration, credentials, and recovery state. Archive and verify these roots
before any explicit deletion:

- `${XDG_DATA_HOME:-$HOME/.local/share}/riffdb`
- `${XDG_CONFIG_HOME:-$HOME/.config}/riffdb`
- `${XDG_STATE_HOME:-$HOME/.local/state}/riffdb`

After the irreversible decision to destroy them:

```bash
config_home="${XDG_CONFIG_HOME:-$HOME/.config}"
data_home="${XDG_DATA_HOME:-$HOME/.local/share}"
state_home="${XDG_STATE_HOME:-$HOME/.local/state}"
rm -rf -- "$data_home/riffdb"
rm -rf -- "$config_home/riffdb"
rm -rf -- "$state_home/riffdb"
```

### Source Convenience System Scope

If used, remove the user-owned Codex entry as the operator after server-side
revocation:

```bash
codex mcp remove riffdb
```

Close that Codex session and every other client-spawned `riffdb-mcp` process
before deleting binaries; removing the entry does not terminate an existing
stdio bridge. Then stop the system service and remove the source convenience
binaries, unit, sysusers, and tmpfiles definitions:

```bash
cargo riffdb uninstall --system
```

The database, backups, digest keys, server configuration, `riffdb` and
`riffdb-mcp` accounts, and both accounts' tmpfiles-managed roots remain. The
operator's `client.toml`, `operator.credential`, `mcp.toml`, `mcp.credential`,
capability IDs, and recovery files also remain under that operator's XDG
config/state roots. Archive and verify all of them before deletion. Only after
that explicit decision:

```bash
sudo rm -rf -- /var/lib/riffdb /var/lib/riffdb-mcp
sudo rm -rf -- /etc/riffdb /etc/riffdb-mcp
sudo userdel riffdb-mcp
sudo userdel riffdb
```

Remove the operator's XDG files separately after confirming they are not also
used for a user-scope database.

### Verified Bundle or Manual System Scope

The convenience capability-ID filenames and `/usr/local/bin` command do not
apply to this scope. Revoke capabilities before shutdown with
`/usr/bin/riffdb` and the IDs deliberately retained when those capabilities
were issued. If an ID was not retained, inspect the offline database with
`riffdb capability list --database-path /var/lib/riffdb/data/riffdb.redb` before
starting the server to revoke it; deleting its bearer presentation still does not
revoke the server-side record.

Before shutdown, quiesce application writes and client-spawned MCP bridges,
revoke unwanted capabilities, and create and verify the final retained backup
while one deliberately retained administrator remains active in that
snapshot. Keep writes quiesced through shutdown. For permanent retirement
only, the live database's last operator may be revoked after the backup; the
backup still contains that operator authority, so protect its retained bearer
as active and revoke or replace it immediately after any restore.

Stop and disable the optional bridge first, then the database:

```bash
sudo systemctl disable --now riffdb-mcp.socket
sudo systemctl stop 'riffdb-mcp@*.service'
sudo systemctl disable --now riffdbd.service
```

Archive or intentionally destroy the following before removing packages:

- `/var/lib/riffdb/data`
- `/var/lib/riffdb/backups`
- `/etc/riffdb`
- `/var/lib/riffdb-mcp`
- `/etc/riffdb-mcp`
- operator and agent credential files
- release checksums, SBOM, configuration, and accepted ADR revision

Remove binaries and unit files:

```bash
sudo rm -f /usr/bin/riffdbd /usr/bin/riffdb /usr/bin/riffdb-mcp
sudo rm -f /usr/lib/systemd/system/riffdbd.service
sudo rm -f /usr/lib/systemd/system/riffdb-mcp.socket
sudo rm -f /usr/lib/systemd/system/riffdb-mcp@.service
sudo rm -f /usr/lib/sysusers.d/riffdb.conf
sudo rm -f /usr/lib/tmpfiles.d/riffdb.conf
sudo rm -rf /usr/share/doc/riffdb
sudo systemctl daemon-reload
```

State, configuration, and the two service accounts are deliberately not
deleted by unit removal. After independent backup verification and explicit
authorization, remove `/var/lib/riffdb`, `/var/lib/riffdb-mcp`, `/etc/riffdb`,
and `/etc/riffdb-mcp` separately, then remove the `riffdb-mcp` and `riffdb`
accounts. Destruction of digest keys can make retained databases and
idempotency records unreadable; destruction of capability presentations does
not revoke their server-side records.

Only after that irreversible decision, remove retained data, configuration,
and accounts:

```bash
sudo rm -rf -- /var/lib/riffdb /var/lib/riffdb-mcp
sudo rm -rf -- /etc/riffdb /etc/riffdb-mcp
sudo userdel riffdb-mcp
sudo userdel riffdb
```
