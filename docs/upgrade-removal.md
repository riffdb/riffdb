# Upgrade and Removal

## Upgrade

### Releases Before 1.0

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
10, writer 10. Writer 10 (`ADR-0392`) binds the derived projection sidecar
(`<db>.derived`) to `(database_id, history_incarnation)` via `sidecar_binding/v1`
and moves follower history-projection generations and controls into the sidecar.
Writer 9 (`ADR-0422`) adds `ReceivedReceipts` journal frame
version 8 for Standard follower durability journals and lazy in-place
checkpoint materialization. Writer 8 (`ADR-0429`) records capability rotation
lineage in capabilities, pending reservations, and command outcomes. Writer 7
(`ADR-0039` Amendments 2 and 3) enforces the 4 MiB
per-command write cap, pre-sequence journal-frame admission, and bounded vector
observation rows, writer 6 (`ADR-0420`) stores command locators as durable rows
written with their command, and writer 5 (`ADR-0418`) journals outbox and
event-consumer transitions in journal frame version 7. Use a new database for
0.3.0 if the existing store was written by writer 9 or earlier, including a
development build of this release line. A daemon opens a store only when both markers equal its own
exactly and the store's catalog is V3 with a `FreshV3` origin; no marker is
advanced at open.

- **Derived sidecars (`<db>.derived`):** `<db>.derived` is a rebuildable cache
  bound to its store's `(database_id, history_incarnation)` (`ADR-0392`). It
  does **not** need to move with the database on backup, restore, copy, or host
  replacement. On open, any sidecar whose binding differs, whose controls are
  ahead of the store, or whose generations lack base-plus-tail closure against
  retained history is automatically discarded (whole or per identity) and
  rebuilt from authoritative projection sources and the retained tail.

- **Same-format restarts:** a release that changes no durable encoding keeps
  its identity, so patch releases and same-format rolling restarts, including
  `riffdb follower switchover`, open their stores as before.
- **Any other store** (an earlier release's markers, no marker over an
  existing file, or this release's markers over a store of another catalog
  or origin) is refused with `RDB-FORMAT-0101`,
  reason `unsupported_format`, the retained and binary identities, and the
  action `create_new_database`. The process exits non-zero, and no option
  forces, resets or converts. A refusal decided from the markers comes before
  any engine open and changes nothing. A refusal of this release's markers
  over another catalog or origin comes after the ordinary open, which may
  repair the engine's allocator state; it changes no row and no marker.
  Restore refuses an earlier backup before replacing its target, and archive
  extension refuses an earlier archive destination.
- **A legacy (pre-extent) durability journal** beside a store with this
  release's markers, empty or not, is another release's format. It is
  refused before any engine open with `RDB-FORMAT-0101`, reason
  `unsupported_format` (`reason=earlier_journal_encoding`), the binary
  identity, and the action `create_new_database`. It is never migrated, and
  the refusal names no path.
- **A store written by a newer release** (its v2 marker names a greater
  storage epoch, or the same epoch and a greater writer, as a binary rollback
  leaves it) is refused at the same point with the same code and reason, on
  a primary or a follower start alike, but with the action
  `use_newer_release`: `RDB-FORMAT-0101 ... unsupported_format:
  this database was written by a newer RiffDB release; run that release or a
  later one; this release changed nothing; retained=alpha-<epoch>.<writer>
  binary=alpha-<epoch>.<writer>; action=use_newer_release;
  fix=run_the_newer_release_that_wrote_this_database`. The database is
  current: reinstall the release that wrote it (the retained identity names
  its format), or a later one. Do not move the data aside or create a new
  database. Restore refuses a newer backup before it stages a copy or
  replaces the database. Its terminal receipt records `unsupported_format`
  with both identities and `action=use_newer_release`, which
  `riffdb backup operation` (and `riffdb backup restore`, when its answer is
  already terminal) prints before exiting 1 (see
  [Backup and Restore](backup-restore.md)). A newer release's archive
  destination carries no decoded identity and is refused with
  `create_new_database`. `cargo riffdb upgrade` restores the previous
  binaries after a refused start; it never downgrades a store.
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

No command converts or upgrades a store before 1.0.0, and the conversion and
upgrade commands of earlier builds do not exist in this release.
`riffdb storage preflight` reports, without
opening the database, whether this binary would initialize or open a path,
or names the refusal it would give.

### Binary Replacement (`cargo riffdb upgrade`)

For `--user`, `--system`, or `--config-root` installations, `cargo riffdb upgrade`
replaces `riffdbd`, `riffdb`, and `riffdb-mcp` and verifies the new daemon's
post-start authenticated `server health` with the installation's `client.toml`.
It has no storage step. When the new daemon refuses the store (a store written
by another release fails readiness with `RDB-FORMAT-0101 unsupported_format`)
or does not pass authenticated health, the script restores the previous
binaries, restarts the previous daemon when one was running, exits non-zero,
and reports the refusal:

```bash
verified_bin_dir="$PWD/target/release"

# User scope
cargo riffdb upgrade --user --from-binaries "$verified_bin_dir"

# System scope
cargo riffdb upgrade --system --from-binaries "$verified_bin_dir"
```

Without `--no-restart` the command requires `client.toml` and refuses before
changing anything when it is missing, since it cannot verify health without
it. Close any client-spawned `riffdb-mcp` stdio bridges so newly spawned
bridges pick up the new binary. In `--config-root` mode,
`scripts/release-source-upgrade` stages candidate binaries before stopping the
live daemon and waits up to `RIFFDB_UPGRADE_STOP_TIMEOUT_SECS` (default `60`
seconds) for clean shutdown; if the predecessor does not stop in time, or the
new daemon fails readiness or authenticated health, the script rolls back the
previous binaries automatically.

After a rollback the script exits non-zero and leaves at most one `riffdbd` running, from the
restored binaries. The predecessor is only ever sent `SIGTERM`. If it misses the stop timeout,
the script waits one more stop timeout: a predecessor that exits in that window is restarted,
and one that is still alive is reported as still running (it has received `SIGTERM`, so check
it before retrying). If the PID in `riffdbd.pid` stops being `riffdbd` for this `server.toml`
during the upgrade, that process is not signalled and the predecessor is restarted. A new
daemon that does not report readiness within `RIFFDB_UPGRADE_READY_TIMEOUT_SECS` (default `30`
seconds) is stopped, with `SIGKILL` if it ignores `SIGTERM`, before the predecessor is
restarted; a restarted predecessor that is slow to report readiness is left running. If the
predecessor cannot be restarted, the script removes `riffdbd.pid` and reports that `riffdbd` is
not running. Both timeout variables must be whole seconds from `1` to `99999` without leading
zeros; any other set value, including an empty one, is rejected before anything is changed.

### Multi-Node HA Same-Format Rolling Restart (`riffdb follower switchover`)

For replicated deployments, a release that keeps the durable format (the same
marker pair) is rolled out followers first with a coordinated lossless
switchover (`RPO = 0`) so client traffic, event stream cursors, and query
continuation tokens remain uninterrupted. A release that changes the durable
format refuses every earlier store, so it cannot be rolled through a running
cluster; create new databases as described above.

1. Run `riffdb storage preflight` with the candidate CLI against each stopped
   node's `.redb` path, or rely on the daemon's own refusal at start.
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

### Saga Rows on Catalog V3 Stores

A catalog V3 store holds saga rows only in the `riffdb.saga.instance/v2`
encoding, which records the capability that authorised each step
(`ADR-0381`). On a catalog V3 store, a V1 saga row or saga journal frame, or a
`.sagalog` file beside the database, is a typed `IncompatibleFormat` storage
error; it is never treated as "not a saga". Every case carries the closed
remedy `create_new_database` and changes no row and no marker:

- A `.sagalog` stops the daemon at start-up, and its failure event reads:

  ```text
  RDB-LOG-0004 [server] server lifecycle failed {"cause":"startup","class":"IncompatibleFormat","diagnostic":"unsupported_format: this release does not open data written by another release; keep the earlier binary to read it and create a new database","fix":"create_a_new_database_with_this_release","remedy":"create_new_database"}
  ```

- A V1 saga row or frame stops the daemon at start-up only when the start
  validates every table (a store whose first complete validation never
  finished, or whose validation evidence the start cannot use). The failure
  event is the typed refusal `RDB-FORMAT-0101: unsupported_format: the store
  holds a saga row encoding this release does not read;
  reason=earlier_saga_encoding ... action=create_new_database`.
- Otherwise the start validates only bounded roots and reads no saga row, so
  the daemon serves. The V1 row is refused when a saga is first read: that
  saga request fails, and the saga worker's claim pass fails the same way on
  every pass, so no saga advances.

When operational logging cannot start, the `.sagalog` refusal is the plain line
`riffdbd startup validation refused the database class=IncompatibleFormat
remedy=create_new_database: unsupported_format: this release does not open
data written by another release; keep the earlier binary to read it and create
a new database`. Neither names a path, alias or stored value. 0.3.0 creates
only catalog V3 stores, which hold no V1 saga row or `.sagalog`; a store that
does was not created by this release. Keep the earlier binary for the old data
and create a new database as described above.

### Binary Replacement Hygiene

For the optional system bridge, stop activation before draining instances:

```bash
sudo systemctl stop riffdb-mcp.socket
sudo systemctl stop 'riffdb-mcp@*.service'
```

Restart the socket only after authenticated database health succeeds.

Do not rotate digest keys in the same maintenance window as a binary
replacement. A retired key must remain in the readable list until no authoritative
or idempotency record needs it.

Downgrade is unsupported. Restoring an earlier backup of the same release is a
destructive history rewind, not a downgrade mechanism. It invalidates the destroyed suffix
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
