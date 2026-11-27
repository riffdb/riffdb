---
adr: "0401"
title: A Store Written By A Newer Release Names The Newer Release
status: proposed
tier: guarantee
date: 2026-11-27
accepted: null
acceptance: null
requires: [ADR-0399]
amends:
  - ADR-0399 decisions 3 and 4, by giving a store, backup or archive written by a newer release its own remedy, `use_newer_release`, in place of `create_new_database`. Decisions 1, 2 and 5 to 13 stand.
supersedes: []
requirements: [AFC-009, AFC-013]
packages: [WP-999]
obligations:
  - id: newer-release-store-names-the-newer-release
    package: WP-999
    proof: real_riffdbd_refuses_a_store_written_by_a_newer_release_naming_the_newer_release
    says: A daemon whose marker pair is older than the retained one exits with RDB-FORMAT-0101 unsupported_format and action use_newer_release, names both identities, never advises creating a new database, and changes no file in the data directory or backup root; restore of a newer backup refuses the same way before replacing the target.
review_triggers:
  - A newer-release refusal advises creating, resetting, moving or deleting a database, or offers any force, convert or downgrade option.
  - The newer-than ordering is applied to a corrupt, ambiguous or undecodable marker, or a remedy guesses an identity it did not decode.
---
# ADR-0401: A Store Written By A Newer Release Names The Newer Release

## Context

ADR-0399 decision 3 refuses every store, backup and archive whose marker pair
differs from the binary's with `RDB-FORMAT-0101`, reason `unsupported_format`,
action `create_new_database`, and decision 4's handbook remedy tells the
operator to move the data aside and start a new database. That advice is right
for an earlier store and wrong for a newer one. The common way to meet a newer
store is a binary rollback: an operator upgrades, then restores the previous
binary, or `cargo riffdb upgrade` restores it after a failed health check. That
operator's database is current and valuable, and "create a new database" tells
them to set it aside. PostgreSQL names the version that initialized a data
directory, and SQLite and etcd refuse a newer file format by naming the newer
version; none advises re-initializing.

## Decision

1. **Newer than the binary.** A decoded retained identity is newer when its
   storage epoch is greater than the binary's, or its epoch is equal and its
   active writer version is greater than the binary's. The comparison uses
   only an identity the marker preflight decoded. Corrupt, ambiguous or
   undecodable markers keep their AFC-003 refusals, and a store with no marker
   or only an earlier fence keeps `create_new_database`.
2. **The refusal.** Wherever ADR-0399 decision 3 refuses, a newer identity is
   refused at the same point, with the same code and reason, before any engine
   open or target replacement, and changing nothing. Its action is
   `use_newer_release`, and it carries the retained and binary identities and
   no path or stored value. Its structured failure event (`RDB-LOG-0004`)
   carries remedy `use_newer_release`, fix token
   `run_the_newer_release_that_wrote_this_database`, and the diagnostic "this
   database was written by a newer RiffDB release; run that release or a later
   one; this release changed nothing". The plain startup refusal line carries
   the same. The storage API gains `FormatRemedy::UseNewerRelease` and
   `SafeFormatCommand::UseNewerRelease`.
3. **Everything else is unchanged.** An earlier identity, a matching pair over
   a wrong catalog or origin, and an encoding refusal under current markers
   keep `create_new_database` and their texts. No option forces, converts or
   downgrades. `cargo riffdb upgrade`'s rollback is unchanged.
4. **Handbook.** `docs/upgrade-removal.md`, `TROUBLESHOOTING.md` and
   `docs/reference/ERRORS.md` gain the newer-release row: reinstall the
   release that wrote the database (the retained identity names its format),
   or a later one; do not move the data aside.

## Options considered

1. **Keep one remedy for every foreign store:** simplest, but misdirects the
   most common case, a binary rollback, toward setting current data aside.
   Rejected.
2. **Reuse `UseMatchingBinary`:** its text names a format manifest the store
   does not carry, and it already serves unreadable-marker failures. Rejected.
3. **A distinct newer-release remedy:** chosen. One comparison over an
   already decoded identity.

## Consequences

- An operator who rolls back a binary is told to roll forward, not to start
  over. No durable byte, marker, SPEC text or public error kind changes; the
  action and remedy are new values in the existing closed sets.
- The handbook and the error reference change in the same package.

## Standing design tests

- **Interface safety:** no surface gains a force, downgrade or convert
  option; the refusal stays fail-closed and changes nothing.
- **Scale:** one comparison of two decoded identities per open.

## Checks

- WP-999's boundary test `real_riffdbd_refuses_a_store_written_by_a_newer_release_naming_the_newer_release`
  (daemon start and offline restore of a newer backup), plus a preflight unit
  matrix over equal, earlier, newer-epoch and newer-writer identities.
- `./scripts/check-adr-form`, `./scripts/check-adr-obligations`.
