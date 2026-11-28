---
adr: "0407"
title: Library Crates Report Through Typed Outlets Not Direct Prints
status: accepted
tier: guarantee
date: 2026-11-28
accepted: 2026-11-28
acceptance: 'maintainer, in session, 2026-11-28: exact text accepted as it stands at 54f4949ac'
requires: [ADR-0341, ADR-0399]
amends:
  - ADR-0341 decision 8, by moving the remaining storage evidence lines and driver-host socket rejections from direct prints onto the server's typed diagnostics and the binaries' own output.
  - ADR-0399 decision 3, by refusing a legacy durability journal as another release's format instead of migrating an empty one.
supersedes: []
requirements: []
packages: [WP-1000]
obligations:
  - id: ADR-0407-O1
    statement: No production-compiled library source under crates/*/src prints directly; the pending ledger is empty.
    proof: scripts/check-production-prints
    owner: WP-1000
    package: WP-1000
review_triggers:
  - A production library crate writes to stdout or stderr directly, or the print guard's pending ledger gains an entry.
  - A storage evidence line changes its versioned text or field order.
  - A legacy or foreign durability journal is migrated, rewritten or opened instead of refused.
---
# ADR-0407: Library Crates Report Through Typed Outlets Not Direct Prints

## Context

ADR-0341 put the daemon's output on one redacted, bounded logging pipeline
owned by the server, and decision 8 migrated the server's messages onto it.
Fifteen direct prints remain in library crates, now frozen by
`scripts/check-production-prints`. Ten are versioned `riffdb-*-v1/v2`
evidence lines in `riffdb-storage-redb` that the END-007, END-008 and END-010
qualification scripts parse; they bypass JSON mode and the bounded sinks,
although the server already emits its own census and retention samples through
the typed `operational_logging::diagnostics::Diagnostic` registry. Three are
`riffdb-driver-host` peer-uid and handshake rejections inside the public
`DriverSocket::serve_until`, so any embedder, the native Python client
included, gets stray stderr. Two are the legacy-journal refusal in `store.rs`,
which prints a filesystem path, against the redaction rules, and advises a
checkpoint "before upgrading". The same code migrates an empty legacy journal
(`journal.rs`, `migrate_empty_legacy_journal_with_media_and_capacity`): an
upgrade path ADR-0399 forbids before 1.0.

## Decision

1. **No direct prints in libraries.** Production-compiled library code never
   writes to stdout or stderr. Binary entry points and `riffdb-cli` output stay
   on the guard's allowlist with reasons. The pending ledger ends empty and the
   guard joins the `crates/**` path-triggered checks in `governance/tiers.yaml`.
2. **Storage evidence through diagnostics.** `riffdb-storage-redb` records each
   evidence sample in a bounded, typed outlet (fixed-size numeric arrays, no
   string, no path) owned by the store and drained by the server's existing
   workers. The server emits each as a new `Diagnostic` variant, exactly as
   `RetentionReclamation` does today. The line text and field order are
   unchanged in text mode; JSON mode carries the same line as the diagnostic
   message. The qualification scripts accept both. An outlet that is full
   drops the newest sample and counts the drop; it never blocks a writer.
3. **Driver-host rejections through an observer.** `DriverSocket::serve_until`
   reports each rejection to a caller-supplied typed observer (closed reason,
   peer uid where known, no path). The driver-host binaries print from the
   observer; library embedders choose their own handling. The default observer
   does nothing.
4. **Legacy journal refused, never migrated.** A legacy durability journal,
   empty or not, is another release's format: opening it returns
   `IncompatibleFormat` and the daemon reports `RDB-FORMAT-0101`
   `unsupported_format` with the binary's identity and the
   `create_new_database` action, as ADR-0399 decision 3 does for any foreign
   store. The empty-journal migration, its media and capacity helpers and the
   path-carrying error variant are deleted. Nothing prints a path.

## Options considered

1. **Allowlist the remaining prints:** leaves unbounded, unredacted output in
   libraries and an upgrade path in storage. Rejected.
2. **Give `riffdb-storage-redb` a tracing dependency:** breaks ADR-0341
   decision 2, which keeps logging dependencies server-only. Rejected.
3. **Typed outlets drained by the server, an observer for driver-host, and
   refusal for legacy journals:** chosen; it reuses the existing diagnostics
   registry and ADR-0399's refusal.

## Consequences

- Every production byte on stderr passes through the bounded, redacted
  pipeline or a binary's own reviewed output.
- Qualification scripts change how they read evidence once.
- A store with a legacy journal is refused instead of opened; before 1.0 no
  supported store has one.
- `DriverSocket::serve_until` gains an observer parameter, a breaking change
  allowed before 1.0; the Python native client passes the no-op observer.

## Standing design tests

- **Interface safety:** the observer is read-only and cannot change the
  rejection; no application surface changes.
- **Scale:** each outlet and the observer queue are fixed-size; a full outlet
  drops and counts rather than blocks.

## Checks

- `scripts/check-production-prints` with an empty pending ledger, wired into
  `governance/tiers.yaml`.
- A storage test that a saturated outlet drops and counts without blocking a
  commit; a server test that each evidence sample renders the unchanged line in
  text mode and as the message in JSON mode; the END-007/008/010 parsers pass
  against a real daemon.
- A driver-host test that a rejected peer reaches the observer and nothing
  reaches stdout or stderr.
- A boundary test that a daemon over a store with an empty and with a
  non-empty legacy journal refuses with `RDB-FORMAT-0101` and no path in its
  output, and `scripts/check-no-upgrade-path` finds no migration.
