---
adr: "0354"
title: Journaled Standard Saga Transitions
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-18
acceptance: 'maintainer, in session, 2026-11-18: "yes, approved", in response to the exact-text acceptance request for ADR-0354'
requires: [ADR-0101, ADR-0186, ADR-0263, ADR-0278, ADR-0334, ADR-0353]
amends: [ADR-0101]
supersedes: []
requirements: [WF-002, WF-005, REC-001, AFC-002]
packages: []
obligations: []
review_triggers:
  - A predecessor binary can open a store that may contain a saga journal frame.
  - A saga invocation can run before its prepared record is durable or advance while its command outcome is unknown.
  - A saga frame admits an installation campaign or advances an application or administration sequence.
  - Replication, backup, or restore loses an acknowledged saga row or its V3 receipt.
---
# ADR-0354: Journaled Standard Saga Transitions

## Context

Compiled saga admissions, claims, and fenced updates commit the saga row and
its V3 receipt in an immediate redb transaction, including under Standard.
Each such write drains any acknowledged journal suffix before committing. A
sequential saga pays these costs between ordinary command invocations.

ADR-0334 requires durable preparation before command submission and durable
advancement after a known outcome. The closed durability journal has no frame
that can carry a saga transition. Changing local journal bytes requires a
reader fence under ADR-0353. The saga envelope and V3 receipt already encode
everything a follower needs.

## Decision

1. Under Standard, commit each bounded saga write batch through the ordered
   group journal. Use the published composite view, including earlier saga rows
   still in the journal, for current-state checks and subsequent reads. Preserve
   batching order and the existing admission, compare-and-swap, and lease
   predicates. A batch without mutations emits no frame. Hardened continues to
   use immediate redb durability.
2. Add journal frame version 6 with closed kind `SagaTransition = 5`. A saga
   frame carries only checked saga puts in the existing
   `application_installation_campaigns` namespace and the V3 transaction
   allocator update. Validate saga envelopes and their keys, require the exact
   prior value hash or absence, and reject installation campaigns, deletes,
   unrelated mutations, and malformed or contradictory data. Enforce existing
   journal transition and byte budgets. Keep version 2–5 readers and preceding
   frame kinds. Keep existing frame encodings for other kinds.
3. Keep the existing application and administration frontiers. Publish the
   saga rows and their one exact `ApplicationInstallationCampaign` V3 receipt
   together after known journal durability. Capture the exact preimage and
   final value per key for the canonical receipt. Apply the row and identical
   receipt atomically in checkpoint and recovery. Crash recovery must be able to
   do so from the journal and checkpoint without process-local state. Preserve
   ADR-0334's preparation, ordinary command execution, and advancement order.
4. Keep storage epoch 2 and the existing physical layout. Register writer 2
   and binary reader 2. Keep reader floor 1 until the first Standard saga
   frame. Before emitting that frame, under the existing exclusive writer
   order, atomically replace and durably sync the format marker with reader
   floor 2. A crash may leave the higher floor before any saga frame exists.
   Predecessor binaries must refuse before opening or replaying a store with
   floor 2. An open with no saga journal activation remains eligible for
   ADR-0353 compatible advance. Preserve the reader floor over physical backup
   and restore.
5. Keep the V3 stream and saga row encodings. An eligible predecessor follower
   can apply those receipts through its existing replication lane. It has its
   own local format marker and applies the V3 receipt directly to redb.
   Verify supported backup, restore, and application export behavior using
   active and terminal sagas.

## Options considered

1. **Keep immediate redb saga writes.** The current path makes every sequential
   checkpoint pay an engine commit and can force materialization of earlier
   journal writes.
2. **Combine preparation with command execution.** This changes the ADR-0334
   recovery boundary and crosses the saga and command authority owners.
3. **Use a closed saga journal frame.** The existing group journal provides
   durable acknowledgement and ordered replay while each saga phase retains
   its current boundary.

## Consequences

- Standard saga writes can share journal flushes and checkpoint work with the
  existing Standard writer.
- After local activation, a pre-reader-2 binary refuses to reopen those same
  physical files. The supported V3 replication stream retains its existing
  local-format independence.

## Standing design tests

- **Interface safety.** Applications use the same compiled saga operations and
  cannot select a weaker durability mode, bypass fencing, or submit raw writes.
- **Scale.** Normal transition work stays proportional to the bounded batch.
  Frame count, bytes, and retained suffix use the existing group-journal
  budgets. Materialization uses the existing checkpoint path.

## Checks

- `standard_saga_admit_and_cas_publish_through_journal` proves journal-backed
  acknowledgement with an exact V3 receipt for each transition and unchanged
  application and administration frontiers.
- Kill a Standard process after acknowledged saga admission and fenced updates,
  before redb materialization and during materialization. Verify exact durable
  revisions and V3 receipts after repeated reopen. Verify idempotent admission
  and stale-fence refusal under interleaved writers.
- Check frame compatibility and marker refusal before engine open, including
  a crash between reader-floor activation and the first append.
- Verify V3 apply, physical backup and restore, and application export with
  active and terminal saga rows. Compare the existing three-step saga benchmark
  under identical Standard settings before and after the change.
