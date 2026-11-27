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

`riffdbd --convert-storage <ALIAS> [start arguments]` is the daemon binary's
host for in-place storage conversions of a stopped node. `<ALIAS>` names a
database of the server configuration (`default` for a single-database
configuration); the start arguments that follow are the ones `riffdbd` would
start with, resolved the same way (flags, then `RIFFDB_*` environment, then
the configuration document), so the host reaches exactly the database, backup
root and digest key files a start of that database would use:

```bash
riffdbd --convert-storage default --config /etc/riffdb/server.toml
```

Before it takes any custody the host checks, read-only, that the configured
database exists. It then takes the database's exclusive maintenance owner,
which a running `riffdbd` holds for its whole life, so it refuses a live store,
and a daemon started while the host runs is refused in turn. Taking the owner
creates the backup root's `.maintenance` directory if no daemon has created it
yet, as a start does. Under the owner the host reads the durable-format marker
inventory without opening the engine, lets the registered conversions classify
it (an interrupted conversion leaves intermediate inventories that only they
recognise), and decides every refusal before it changes any byte. A conversion
prepares under the markers as found, the marker changes only after every
registered conversion has prepared, and conversions commit only under the
changed marker. Until the first conversion commit lands (a commit that fails
before any of its work is durable has not landed), a rerun prepares again and
completes a marker change that an interruption left half done, and a refusal
or failure restores the original marker, so the previous binary opens the
store again. After that, every step is idempotent and the same command
completes the conversion.

**This build registers the catalog conversion up to and including its
post-cut steps.** It runs the intake, preparation, predecessor validation,
the marker change, the catalog cut, the saga-row conversion, validation of
the converted store and the promotion retirement. It does not yet delete the
history below the cut or write the completion fact. It accepts a store
written by v0.2.5 (epoch 1, writer 5) or by a main build (epoch 2, writer 1
or 2). It refuses every other inventory, including epoch 2 writer 3, as
`foreign_format` before opening the engine. Under the owner it then:

1. decides eligibility from reads only, refusing with the reasons below. It
   reads the store's authoritative catalog first and refuses any catalog
   other than V2 as `foreign_format` at the `intake` step; no released binary
   writes a catalog V1 store. It also refuses as `foreign_format` a record
   registry the store's writer never wrote: an epoch-1 store must carry
   v0.2.5's registry, and an epoch-2 store one of the registries main builds
   wrote, listed in `fixtures/compatibility/main-record-registries-v1.txt`;
2. prepares the store under its unchanged markers:
   - recovers the journal to the tail;
   - hydrates every `COMMITS` and `HISTORY` stub and verifies none
     remains;
   - removes the sealed journal extents, then the locator snapshot, then the
     active and working journal files (the `.sagalog` stays);
   - syncs the directory;
3. completely validates the predecessor;
4. saves the original marker bytes to `<db>.riffdb-format-original`, written
   atomically. It then writes the v1 fence marker (epoch 2, writer 4),
   followed by the v2 marker (epoch 2, writer 4, minimum reader 4);
5. commits the catalog cut in one transaction. The cut records the
   `V2ToV3` fact, installs the catalog V3 roots and removes the validated
   `Retired` follower registrations. It then deletes the saved original
   marker file;
6. rewrites every saga row in the V2 layout, pinning each committed step to
   the capability that ran it, or listing it as underivable when no evidence
   names one. Rows are read, converted and committed in batches of at most
   64, each batch its own transaction. It then deletes any `.sagalog`;
7. validates the converted store at and above the cut. A promoted store's
   promotion is then retired, with its receipt joined, or recorded as absent
   under `--accept-missing-promotion-receipt`. A promotion retired as absent
   also gets the receipt-loss acknowledgement in the backup root; a rerun
   writes it if a crash came between the two.

Each state up to step 3 is one the binary that wrote the store still opens
and serves. From step 4 on, no earlier binary serves the store, and neither
does this release's daemon. A main build refuses it at its format preflight
before opening the database. v0.2.5 first opens the database file to prove
no other process holds it, which may repair the engine's allocator state,
and then refuses at its format preflight; it changes no row. The run then prints:

```text
{"schema":"riffdbd-storage-conversion/v1","database_alias":"default","marker":"raised","conversions":[{"name":"catalog-v3","outcome":"converted"}]}
```

A failure or rerun refusal before the cut restores the saved original
markers in reverse order and deletes the saved file. After a crash before
the cut, a rerun first restores the saved markers the same way, then runs
the conversion again from step 1. After the cut, a rerun repairs the
engine if the crash left it to repair, then repeats steps 6 and 7, skipping
rows already converted, and never allocates twice. After the cut, a promotion receipt that has vanished or contradicts
the store is refused as `promotion_receipt_missing` or
`promotion_receipt_contradicts`. The refusal states that the cut has
committed and that the backup taken with the old binary is the only way
back. A store created under catalog V3 has nothing to convert and gets
`"conversions":[]`.

Two host flags may follow the alias, before the start arguments:

- `--accept-missing-promotion-receipt` accepts a promoted store whose backup
  root holds no promotion receipt.
- `--dry-run <SCRATCH_DIR>` runs the same steps on a copy, prints a
  `riffdbd-storage-conversion-dry-run/v1` line and deletes the copy:
  - It holds the original's owner throughout and never opens the original's
    engine.
  - It runs every step, the cut included, on the copy. It writes nothing to
    the backup root.
  - The line reports the outcome and the catalog. It also reports the
    copied and final bytes, the legacy-control, retired-registration and
    saga-row counts, and the promotion receipt join. It ends with the
    predicted cut receipt and retirement record as hex (`null` when the
    store has no promotion to retire). A real run on the same store writes
    the same records, byte for byte.
  - It refuses a scratch directory that is missing, inside the data
    directory or not empty.
  - It refuses a filesystem with less than the copied bytes plus one more
    journal-file length of free space. That refusal prints
    `reason=insufficient_scratch_space required_bytes=<n>`. A filesystem
    that runs short later, during recovery, hydration or any later step on
    the copy, gives the same refusal with the same count; the copy is
    deleted either way.

Any other store is refused. A refusal prints one line to standard error and
exits with status 1:

```text
riffdbd storage conversion refused database_alias=<alias> step=<step> reason=<reason> [current=<identity> binary=<identity>]: <remedy>; <state>
```

Format refusals name the store's current format identity (or `unknown`) and
the binary's. `<state>` is `the store was not changed`; or, when an earlier
interrupted run had raised the conversion marker and nothing had committed,
that the original marker was restored; or, when an earlier run had already
committed part of a conversion, that this run changed nothing and only a rerun
of the same binary completes it. Whether a commit has landed is read from each
conversion's own record, separately from the checks that refused; only when
that record cannot be read is a raised marker left raised, and the refusal
says so. Resolve the refusal and run the same command again.

| `reason` | Meaning |
| --- | --- |
| `invalid_database_alias`, `unknown_database_alias` | The alias is not a valid alias of the configuration. |
| `digest_keys`, `digest_key_inventory`, `clock` | The start-up validation inputs could not be built as a start builds them. |
| `store_in_use` | A running `riffdbd` or another maintenance owner holds the database, or its backup root is unavailable. |
| `no_store` | The configured database does not exist. |
| `foreign_format`, `format_unavailable` | The format marker inventory, or at the `intake` step the store's authoritative catalog, is unknown, ambiguous, corrupt or unreadable. |
| `no_conversion` | The store is not of this binary's format and no registered conversion accepts it. |
| `attached_follower`, `fenced_store` | The store is not converted: empty its data directory and bootstrap it from the converted primary. |
| `live_registrations` (`registrations=<n>`), `legacy_holds` (`holds=<n>`) | Retire every follower with `riffdb follower retire` on the old primary first. |
| `archive_behind` (`unshipped=<n>`), `projection_behind` (`projections=<n>`), `derived_provider_behind` (`providers=<n>`) | Start the old binary until the archive, projection or provider catches up, then stop it; start it with the provider configured, since only a configured provider catches up. A projection may instead be detached with the old binary's `riffdb retention projection-detach`: the conversion skips a detached projection, as retention does. An archive's count is the application commits and administration transactions it has not shipped; before its first frame the archive has shipped its base backup. |
| `online_migration_in_flight`, `open_maintenance_receipt`, `unresolved_promotion` | Complete or abort the operation with the old binary first. A completed online migration does not refuse; a promotion attempt left open by an interruption does not refuse once a retry of the same operation succeeded or failed closed. |
| `promotion_receipt_contradicts`, `promotion_receipt_missing` | The backup root does not belong to the store, or lacks the promotion receipt (`--accept-missing-promotion-receipt`). |
| `store_unreadable` | The store could not be read under the owner. |
| `scratch_unavailable`, `scratch_inside_data_directory`, `scratch_not_empty`, `insufficient_scratch_space`, `copy_failed` | The dry run's scratch directory cannot hold the copy. |

A failure after the run has changed the store prints
`riffdbd storage conversion stopped ... phase=<phase> conversion=<name> class=<class>`
and names the rerun. Every refusal above is decided again, at `step=validation`, on the
store recovered to its tail; such a refusal says the store was recovered and
made journal-free under its unchanged markers and is still served by the
binary that wrote it, and nothing was converted. Configuration errors print the usual `RDB-CONFIG-0001`
line. An invalid invocation (`--convert-storage` without an alias, a host flag
given twice or after the start arguments, or `--dry-run` without a
directory) exits with status 2. A stop during preparation or validation reads
`... phase=prepare|validate conversion=catalog-v3 class=<class>; no marker was
changed ...`, and the same command completes it. A stop from the marker
change on, including a rerun that cannot yet read the cut store, reads
`... the store is partly converted: run the same command again to complete
it`, and names its phase, for example `marker`, `marker_restore` or
`validate_converted`.

Run the host only while every daemon of the node is stopped. A daemon that
is starting reconciles a pending follower attachment intent (reading the
replication role state file and possibly removing the intent file) before it
takes the exclusive owner, so those files are outside the host's custody
until the daemon has been refused.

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
Rerun the conversion above for that database alias. A catalog V2
store keeps its V1 saga rows until the conversion's cut has committed. The
conversion's step 6 then rewrites them and deletes the `.sagalog`.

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
