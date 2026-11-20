---
adr: "0372"
title: Migration forward-shim preservation, paginated vector evidence, null placement, regex semantics, and decision-arm IR derivation
status: accepted
date: 2026-11-19
acceptance: "Delegated human approval in cumulative review decisions (Wave 4, 2026-11-19)"
tier: guarantee
requirements: []
packages: []
obligations: []
---

## Context

Cumulative review Wave 4 identified five semantic correctness bugs across
migrations, vector search, query ordering, long-pattern regex, and contract IR
plan derivation, plus operational scale ceilings to document:

1. **D-15 / F-151 (Forward shim `set` overwrite on `mutate`):**
   `ForwardEntityShimV1::apply_to_fields` evaluated `.riffm set` expressions
   whenever `enforce_requirements` was true, overwriting existing `v_active`
   values on `mutate` from predecessor clients despite ADR-0351's preservation
   rule.
2. **F-153 (Vector `nearest` 500-row cap and lag rejection):**
   `columnar_vector_view::execute` issued one 500-row `inspect_vector_evidence`
   call and rejected `evidence.frontier() != Some(epoch)`, blocking declared
   ANN tiers above 500 rows and rejecting non-zero `max_lag_commits`/`max_lag_ms`.
3. **F-156 (`nulls first`/`nulls last` on plain `Index`):**
   `QueryAccessKind::Index` dropped `term.null_placement`, so `asc nulls last`
   and `desc nulls first` on `Presence`-encoded indexes returned the inverted
   physical null order.
4. **F-161 (Long-pattern regex anchors and Unicode folding):**
   Stripping top-level `^`/`$` before alternation turned `^a|b` into `^(a|b)`
   and broke `foo\\$`; per-char folding broke NFKC combining sequences,
   multi-char fold trigrams, and cross-case character class ranges.
5. **F-170 (`decide` arm unique/relationship derivation):**
   Flattening all decision arms into a single `BTreeMap` in
   `derive_relationship_checks` and `derive_unique_conflicts` silently dropped
   earlier arms' unique conflicts and relationship proofs and allowed phantom
   cross-arm pairs.

## Decision

1. **Forward shim preservation (D-15 / F-151):** Evaluate `.riffm set` fields
   only when `!fields.contains_key(field_id)` so existing `v_active` values on
   mutated rows are preserved while creations still populate defaults.
2. **Paginated vector evidence and lag bounds (F-153):** Paginate
   `inspect_vector_evidence` in 500-row pages up to
   `production_vector_candidate_ceiling` under one exact `evidence_frontier`
   (failing closed on concurrent frontier advance), verify per-page row-policy
   coverage, and honor `max_lag_commits` / `max_lag_ms` via
   `VectorStalenessThresholdsV1::is_satisfied`.
3. **Null placement enforcement (F-156):** Route queries whose explicit null
   placement opposes the physical `Presence` scan direction (`asc nulls last`,
   `desc nulls first`) through `QueryAccessKind::PartitionSetIndex` carrying
   exact `QueryRootOrderTermV1::nulls_first`, and regenerate conformance locks
   and client fixtures in lockstep.
4. **Long-pattern regex (F-161, clarifying ADR-0339):** Represent `^` and `$`
   as zero-width Thompson NFA assertions (`AssertStart` / `AssertEnd`) inside
   sequence branches, fold contiguous unquantified literal runs via whole-string
   `profile.matched_form`, and fold bounded character class ranges per scalar
   under `UnicodeFoldV1`.
5. **Per-path decision derivation (F-170):** Derive `RelationshipCheckPlan` and
   `UniqueConflictPlan` per `Apply` effect path across all `decisions`,
   excluding other arms' branch-local bindings from dominating target search,
   deduplicating canonically, and scaling constructor memory budgets by
   path multiplicity.
6. **Scale ceilings (F-88, F-128, F-133, F-138):** Document current v0.2.x
   follower bootstrap and complete-walk ceilings in the operations handbook.

## Interface-Safety Design Test

All five fixes tighten semantic exactness without weakening fail-closed
guarantees: vector evidence refuses mixed snapshots across pages, regex stays
strictly linear-time Thompson NFA, null placement matches declared RiffQL
semantics, and decision-arm derivation rejects any arm lacking a dominating
relationship target or input-computable unique key.

## Consequences

- `inventory_by_observed_asc_nulls_last` and `inventory_by_observed_desc_nulls_first`
  plans now lower to `PartitionSetIndex`, updating locked conformance fixtures.
- Existing non-decision contract bundles and checked-in decision fixtures keep
  identical plan hashes.

## Checks

- `crates/riffdb-types/src/long_pattern.rs::regex_anchor_alternation_precedence_and_whole_string_unicode_fold_f161`
- `crates/riffdb-catalog/src/forward_shim.rs` tests
- `crates/riffdb-server/src/columnar_vector_view.rs` & `crates/riffdb-server/tests/architecture.rs`
- `crates/riffdb-query-compiler` & `crates/riffdb-contract-ir` test suites
- `./scripts/check-generated`, `./scripts/downstream-adapter-check`, `./scripts/handbook check`
