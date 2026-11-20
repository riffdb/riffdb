---
adr: "0364"
title: Journal Recovery After a Discarded Tail
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Delegated human approval in cumulative review decisions (Wave 3, 2026-11-19)"
requires: []
amends: []
supersedes: []
requirements: [REC-001, REC-002, STO-001, STO-002]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0364: Journal Recovery After a Discarded Tail

## Context

One journal sync can cover several physical frames. A power loss can leave a
missing footer in the first incomplete frame and a complete same-generation
successor farther along the extent. Recovery can retain its accepted prefix
and reuse the discarded position. A second power loss can persist a
replacement frame but leave the outgoing end marker unwritten.

A current footer and a failed payload checksum admit two indistinguishable
histories. The payload may never have reached stable storage, or it may have
been damaged after acknowledgement. The current extent has a checkpoint
anchor and per-frame checksums, plus an in-memory publication cursor.

## Decision

1. When the existing reader proves an incomplete tail, clear the discarded
   bytes before clearing and syncing the first incomplete header. Write and
   sync in bounded chunks. A crash during cleanup leaves the prior incomplete
   header as the stopping point. Preserve the validated prefix and its frame
   addresses.
2. Continue to fail closed on checksum failures with current header and
   footer. A terminal location alone cannot justify losing a frame. A future
   format could add an independently durable, monotonic group witness that
   binds the extent generation, exact terminal boundary, and frame-chain hash.
   It would publish success only after the payload and its witness were
   durable. The decision to replace today's recovery rules would require a
   separate format record with process-level cut tests and a legacy reader.
3. Keep the frame format and ordinary commit path intact. The additional
   writes are bounded by one extent and confined to incomplete-tail recovery.

## Standing design tests

- **Interface safety.** Applications cannot discard or accept a damaged frame.
  Exact startup validation remains authoritative. The recovered tail carries
  no new command outcome or replication authority.
- **Scale.** The cleanup uses one bounded write buffer and retains the existing
  durable anchors, locator bindings, and process crash uncertainty semantics.

## Checks

`a_second_crash_does_not_readmit_a_discarded_same_generation_frame` writes real
journal frames and injects the two media cuts. It checks the acknowledged
command and replacement survive, with the discarded successor absent.
`a_terminal_checksum_failure_with_a_current_footer_fails_closed` preserves a
real footer while damaging the payload of the final frame and asserts refusal.
