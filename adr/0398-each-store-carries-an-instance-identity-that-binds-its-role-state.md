---
adr: "0398"
title: Each Store Carries an Instance Identity That Binds Its Role State
status: accepted
tier: guarantee
date: 2026-11-26
accepted: 2026-11-26
acceptance: 'maintainer, in session, 2026-11-26: exact text accepted as it stands at f78e791c0'
requires: [ADR-0186, ADR-0353, ADR-0359]
amends:
  - ADR-0353 decision 4 by moving the persisted role state to schema `riffdb.replication.role-state/v2`, which records the instance identity of the store it was written for (decision 3).
supersedes: []
requirements: []
packages: [WP-997]
obligations:
  - id: role-state-copied-between-followers-is-refused
    description: A role state copied between two followers of the same database is refused at startup and nothing changes.
    package: WP-997
    proof: role_state_copied_between_followers_of_one_database_is_refused_and_changes_nothing
review_triggers:
  - Any path other than create, follower bootstrap, restore or conversion assigns a store instance identity, or any path changes the identity of an existing store.
  - A backup, bootstrap transfer, replication frame or online migration stage carries one store's instance identity into a different store.
  - A role state is applied beside a store whose instance identity differs from the one the role state records.
  - The startup identity probe writes, repairs or truncates any file.
---
# ADR-0398: Each Store Carries an Instance Identity That Binds Its Role State

## Context

ADR-0353 decision 4 persists a node's runtime replication role beside its
store, and WP-997 binds that role state to its store at startup. The only
identity the store and the role state share is the database id. Every replica
of one database has the same database id, so WP-997 cannot tell two followers
of one database apart. A role state copied from follower A to follower B passes
the check. B then runs with A's source hold, attachment and demotion evidence,
which can release or double-claim a retention hold on the source. WP-997
records this as a known limitation. The maintainer ruled on 2026-11-26 to close
it with a per-store instance identity, following industry practice. etcd writes
a member ID once into each member's data directory, gives a replacement member
a new ID, and gives a snapshot restore a new ID.

Each store already holds one per-store control record that no transfer copies:
`replication_follower_state/v3`. It is a META singleton in the
`ReplicationControl(FollowerLocal)` class (ADR-0186). Each store writes its own:
followers write an attached state, and primaries, restored stores and freshly
created stores write a detached one. Replication requires the V3 changelog, so
every store that can have a role state holds this record.

## Decision

1. **Identity.** A store instance identity is 16 bytes, generated the same
   way as a `DatabaseId`, from the creation time and OS randomness. It is
   never zero and has its own type. It names one physical store: the database
   file and its journal, if any. It is distinct from the database id, which
   every replica shares.
2. **Where it lives.** The identity is a field of the existing
   `replication_follower_state/v3` record. Its catalog namespace, class and
   key are unchanged. The record's type takes the identity at construction,
   and every rewrite (apply, acknowledge, promotion, fence, demotion,
   activation) carries the identity forward. No writer can drop or change it.
   Writing the field for the first time raises `min_reader_version` under
   ADR-0353 decision 1, so an older binary stops at format preflight with
   `UseMatchingBinary` and never rewrites the record without the field.
3. **When it is minted.** The identity is assigned once, in the transaction
   that first makes the store:
   - creating a database mints a new identity;
   - follower bootstrap mints a new identity when it publishes the follower
     store. The exception is a re-bootstrap under an existing follower role
     state with no store, which adopts that role state's identity (decision 5);
   - restore always mints a new identity. A restored copy is a different
     store, so two restores of one backup are two stores;
   - conversion mints a new identity when it admits the converted store.

   Promotion, demotion, switchover, attachment of a demoted primary,
   compatible format advance, online format upgrade and follower online
   migration stages keep the store's identity. They change the role or the
   physical format of the same store, not the store. No backup, bootstrap
   transfer or replication frame carries an identity into another store.
4. **Role state.** The role state envelope moves to schema
   `riffdb.replication.role-state/v2`. It adds a top-level
   `store_instance_id` field, covered by the existing CRC32C, for every role
   variant. The file name stays `replication-role-state-v1.json` (with its
   alias prefix). Every writer of a role state is a running daemon with the
   store open, so it reads the identity from the open store. An older binary
   refuses a v2 file as an invalid role state rather than ignoring it, and
   never reverts silently to the configured `server.mode`.
5. **The check.** Under the WP-997 directory lock, before anything is written
   or applied, the read-only probe reads the store's database id as today. It
   then reads the instance identity from the storage engine's META table:
   - from a clean engine, through a read-only open;
   - from an unclean engine, through WP-997's in-memory copy-on-write view.

   The probe never writes, repairs or truncates a file. The outcomes are:

   | Store | Role state | Outcome |
   | --- | --- | --- |
   | Has identity X | v2 recording X | Applied. |
   | Has identity X | v2 recording another identity, or v1 | Refused: `RoleStateOfAnotherStore`. |
   | No identity (written before this decision) | v1 or v2, database ids equal | Upgraded in place (decision 6). |
   | No identity (written before this decision) | Database ids differ | Refused: `RoleStateOfAnotherStore`. |
   | None | Follower role state | Applied. The bootstrap adopts the recorded identity. A v1 file is first rewritten as v2 with a new identity. |
   | None | Primary or demoted-standby role state | Refused: `RoleStateWithoutStore`. |

   A role state whose identity field is missing or malformed fails its schema
   or CRC check and is refused as an invalid role state. There is no new error
   code. Refusals keep the WP-997 texts, reload reasons and fail-closed effect:
   nothing in the data directory changes.
6. **Upgrade of existing stores.** A store written before this decision gets
   its identity at the first start under a binary that implements this ADR,
   without an offline copy and without losing data. The daemon accepts the
   pair on the WP-997 database-id binding. It then makes two crash-safe
   writes, in order:
   1. If the role state is v1, the daemon atomically rewrites it as v2 with a
      newly minted identity.
   2. The store's first writable open records the identity of the v2 role
      state beside it. With no role state, the open mints a new identity.

   A crash after step 1 leaves a v2 role state beside a store with no
   identity, and the next start completes step 2. Stopping the daemon,
   installing the binary and starting it is the offline upgrade. No command
   is added.

## Options considered

1. **Per-store instance identity in the existing follower-state record:**
   chosen. It is etcd's member ID, written once per store, and it rides a
   record that every store already writes for itself and no transfer copies.
   It needs no catalog, journal or file-layout change.
2. **Lineage-only comparison** (`history_incarnation`, `leadership_epoch`):
   partial. Followers of one source at one lineage share both values, so the
   copy this decision targets still passes. The lineage also advances under a
   running follower without a role-state rewrite, so the comparison refuses
   valid role states after a failover. Rejected.
3. **The control-store `node_id`:** it names a node, not a store. It exists
   only where the Raft control plane is configured. It is the same for every
   database one daemon serves. It lives in a separate control store that can
   be restored or replaced independently of the data. Rejected.
4. **A new META key in the authoritative catalog:** it is cleaner to read, but
   adding a namespace changes the catalog digest that every lineage carries.
   That forces a catalog cut for one 16-byte value. Rejected.
5. **The `.riffdb-format-v2` sibling marker or a new sibling file:** backups
   copy the marker, every compatible advance rewrites it, and either file can
   be separated from the database file it describes. Rejected.

## Consequences

- A role state copied between any two stores, including two followers of one
  database, is refused at startup and nothing changes. Together with WP-997,
  every role state is bound to the one store that wrote it.
- A restored store never inherits a role state written for the store it was
  restored from. The operator removes the old role state, as the WP-997
  recovery text already directs.
- Limit: a follower role state with no store has nothing to compare against.
  A role state copied into an empty data directory still bootstraps, as under
  WP-997. Copying a whole data directory clones its identity, as copying an
  etcd member directory clones its member ID. The directory lock excludes
  that only on one host. The handbook says to never clone a data directory.
- Limit: until a store has had its first start under this binary, it has no
  identity and is bound by database id alone. The window closes at that start.
- A binary older than this decision cannot open an upgraded store or read a
  v2 role state; downgrade is not supported before 1.0.
- WP-997 implements this decision before it closes. Its known-limitation entry
  for peer replicas is replaced by the two limits above.

## Standing design tests

- **Interface safety:** no flag, setting, environment variable, API, CLI or
  MCP surface reads, sets, reuses or skips the instance identity or its check.
  Refusals use the existing typed configuration errors and reload reasons.
  No new public surface or error code is added.
- **Scale:** 16 bytes per store and one META read per configured database at
  startup or reload, bounded by WP-997's overlay cap. Commits, replication
  frames and reads do no extra I/O. The follower-state rewrite grows by the
  field alone.

## Checks

- WP-997 real-daemon boundary tests in `tests/replication_follower/`, RED then
  GREEN on both catalog legs:
  - a role state copied between two followers of one database is refused and
    every byte of both data directories is unchanged;
  - a restored store refuses the role state of its source;
  - a pre-decision store and v1 role state upgrade in place, including a
    process cut between the role-state rewrite and the store's first open;
  - a wiped follower re-bootstraps with its role state's identity.
- WP-997 storage tests: each minting path assigns a new identity, and every
  follower-state rewrite and online migration stage preserves it.
- `./scripts/check-adr-form`, `./scripts/check-adr-obligations`.
