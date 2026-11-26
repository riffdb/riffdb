---
adr: "0397"
title: A Retained Chain Holds At Most One Primary Fence Of Its Own Lineage
status: accepted
tier: guarantee
date: 2026-11-25
accepted: 2026-11-26
acceptance: 'maintainer, in session, 2026-11-26: exact text accepted as it stands at 4bfffe601; Amendment 1 accepted in session, 2026-11-26, exact text as it stands at 65916160b'
requires: [ADR-0260, ADR-0325, ADR-0379]
amends: []
supersedes: []
requirements: []
packages: [WP-996]
obligations:
  - id: one-fence-of-the-chains-own-lineage
    description: Source open on the complete startup path (on the bounded path, the background scrub; Amendment 1), write validation, the offline scrub and both forms of the paged retained-history walk refuse as corrupt a retained chain holding a second PrimaryFence receipt, or one whose fence record names a lineage other than the chain's, and accept the fenced former primary's single own-lineage fence.
    package: WP-996
    proof: a_second_or_foreign_lineage_fence_in_the_retained_chain_is_refused
review_triggers:
  - A valid writer path commits a PrimaryFence receipt into a retained chain whose lineage differs from the fence's, or a second one into the same chain.
  - A lineage change (promotion, demotion, restore, conversion) keeps the retained chain instead of re-anchoring it.
  - The fence rule and the retirement rule are merged into one ordering, or the walk's per-receipt cost stops being constant.
---
# ADR-0397: A Retained Chain Holds At Most One Primary Fence Of Its Own Lineage

## Context

SPEC 13.5 closes the `PrimaryFence` attribution (34) to one writer, and
ADR-0260 decision 2 with Amendment 1 requires its receipt to equal its exact
reconstruction. WP-996 enforces that shape on every retained receipt, but a
canonical receipt for any lineage at or below the chain's still passes, so a
duplicated or transplanted genuine fence is accepted. ADR-0379 gives retirement
receipts (attribution 36) a per-chain lineage rule; no accepted text gives fences
one. The maintainer ruled on 2026-11-25 that fences get such a rule.

WP-996 established the facts this rule rests on. From the code: one
constructor builds fence receipts, a fenced admission refuses a second fence or
replays the first, followers keep `HISTORY` empty, and promotion, demotion and
restore each delete `HISTORY` and re-anchor at the new lineage. A real-daemon
probe on the catalog V3 leg (switchover, switchover back, then failover)
confirmed it: no store's retained chain held more than one fence, and the only
fence seen was the fenced former primary's, at its chain's own lineage. The
same chain also held that lineage's retirement receipt.

## Decision

1. **The rule.** A retained chain holds at most one `PrimaryFence` receipt, and
   its fence record's database, history incarnation and leadership epoch equal
   the chain's. A second fence receipt, or a fence of any other lineage, earlier
   or later, is `CorruptData`.
2. **Where it is checked.** It is checked by the same walker that checks
   attributions 34 and 36 inline: source open, write validation, the offline
   scrub and both forms of the paged retained-history walk. The walker keeps one
   flag recording whether a fence has been seen; the per-receipt cost stays
   constant.
3. **Separate from retirement.** The fence rule is independent of the
   retirement rule. A chain may validly hold its lineage's retirement receipt
   followed by its fence receipt, so the two are never combined into one
   ordering. The retirement rule is unchanged.
4. **Shape unchanged.** WP-996's canonical byte-equality check stays. Only its
   lineage condition narrows, from "no later than the chain's" to "equal to the
   chain's".

### Amendment 1: source open on the bounded startup path (accepted 2026-11-26)

Decision 2 and the obligation name source open among the checks. Source open
runs the walker only on the complete startup path. On the bounded dirty startup
path (ADR-0182), as a restarted fenced former primary takes, it walks no
retained history before readiness. ADR-0325 decision 6 places the exhaustive
retained-history checks in the scrubs, and the existing attribution 34 and 36
checks already behave this way.

1. **Source open.** Where source open runs the complete startup validation, it
   refuses a chain that breaks decision 1 before readiness. On the bounded
   startup path, the background scrub's walk refuses it as `CorruptData`, which
   withdraws source authority (ADR-0260 decision 4). The offline scrub refuses
   it on every store.
2. **Checks.** The boundary test asserts, for each plant, either a refusal
   before readiness or a bounded open followed by the background scrub's
   `CorruptData` refusal, together with the offline scrub's refusal.
3. **Unchanged.** Decisions 1, 3 and 4, the obligation's id, package and proof,
   and the bounded startup path itself are unchanged.

## Options considered

1. **Strictly increasing fence lineages per chain, mirroring retirements:**
   safe, but holds only trivially because no valid chain holds two fences, and
   it admits a transplanted earlier-lineage fence. Rejected as weaker than the
   facts allow.
2. **One fence of the chain's own lineage:** chosen. It is the strongest rule
   every valid writer satisfies, and needs no new state.
3. **Shape only, no lineage rule:** leaves a duplicated or transplanted genuine
   receipt undetected. Rejected by the maintainer's ruling.

## Consequences

- A retained chain cannot carry a genuine fence receipt copied from another
  lineage or repeated within its own.
- WP-996 implements the rule and proves it at the public boundary. Its planned
  boundary plant of an altered earlier-epoch fence is dropped: under this rule
  any earlier-epoch fence is already refused by lineage.
- No durable format, record, attribution, public surface or error code changes.
  Stores written by any valid writer stay valid, because no valid writer
  produces a refused chain.

## Standing design tests

- **Interface safety:** no surface writes, selects or skips a fence receipt; the
  rule applies only to validation.
- **Scale:** one flag per walk and constant work per receipt; no extra reads.

## Checks

- WP-996 boundary tests in `crates/riffdb-storage-redb/tests/`, RED then GREEN on
  both catalog legs, covering three plants: a second canonical own-lineage fence,
  a canonical fence of an earlier epoch in the same incarnation, and one from an
  earlier incarnation. Each is refused at source open and in the offline scrub.
  A control store, a real fenced former primary, stays valid.
- WP-996 unit tests: the paged walk, in both its checkpoint and composite forms,
  refuses the same plants.
- `./scripts/check-adr-form`, `./scripts/check-adr-obligations`.
