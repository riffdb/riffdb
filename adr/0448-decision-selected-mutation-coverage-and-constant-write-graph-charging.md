---
adr: "0448"
title: Decision-selected mutation coverage and constant write-graph charging
status: accepted
tier: guarantee
date: 2026-12-31
accepted: "2026-12-31"
acceptance: 'maintainer, in session, 2026-12-31: "accept", exact text as proposed in session'
requires: [ADR-0039, ADR-0177, ADR-0424]
amends: [ADR-0039]
supersedes: []
requirements: []
packages: [WP-1068, WP-1069]
obligations:
  - id: OBL-0448-1
    package: WP-1068
    proof: bulk_decision_conditional_init_or_mutate_commits_and_preserves_duplicate_refusal
    says: 'Commit validation evaluates compiler-sealed decision predicates to determine the exact selected conditional binding slots per ordinal, permitting unselected bulk decision slots to share targets without Integrity/AuditUnavailable faults while still enforcing uniqueness across all executed mutations and evaluating commit checks against the exact winning ordinal.'
  - id: OBL-0448-2
    package: WP-1069
    proof: bulk_command_constant_literal_assignment_charges_encoded_constant_bytes
    says: 'Static command write-graph accounting (ADR-0039 Amendment 2 decision 6) charges unconditionally assigned constant literal expressions at their exact canonical encoded byte length instead of field type maximum, while retaining type-maximum charges for unoverwritten InitOrMutate initializers and rejecting commands whose actual write graph exceeds 4 MiB.'
review_triggers:
  - Commit validation allows two executed mutations in one command to target the same entity row, or drops a commit check on an active binding.
  - A decision predicate evaluation diverges from deterministic runtime selection.
  - Static write-graph accounting undercharges an existing row field on Mutate or InitOrMutate, or raises MAX_COMMAND_WRITE_GRAPH_BYTES_V1 above 4 MiB.
---
# ADR-0448: Decision-selected mutation coverage and constant write-graph charging

## Context

Downstream adapter qualification surfaced two defects in command validation and static write-graph accounting:

1. **Conditional `init_or_mutate` inside bulk `decide` arms (`riffdb-langgraph`):** When a bulk command declares a branch-local `init_or_mutate` (such as `Transcript(org_id, thread_id)`) in one `decide` arm and omits it in `else`, `CommandTargetFacts` expands that binding target for every batch ordinal. When a 2-item batch takes `else` on item 0 and `when` on item 1, deterministic runtime execution produces distinct mutations and succeeds, but `prove_mutation_coverage` in `crates/riffdb-commit/src/command_validation.rs` unconditionally rejects duplicate `EntityTarget`s across all non-`Read` binding slots, raising `CommandValidationError::Integrity`, stopping the coordinator, and triggering `AuditUnavailable` server shutdown. In addition, `assemble_transaction_current_values` fails with `Integrity` whenever any unselected conditional binding has `coverage[slot] == None` during per-ordinal `commit_checks`.
2. **Constant literal overcharging in `RDB-C020` (`riffdb-mlflow`):** In `crates/riffdb-contract-ir/src/plan.rs`, `command_binding_write_graph_bytes` and `command_event_write_graph_bytes` charge `maximum_typed_value_bytes(field.value_type())` for every non-element expression, including constant literals such as `""` assigned to `string<8000>` (`8,000 × 1,000 × 2 = 16 MiB` in `LogBatch`), falsely exceeding the 4 MiB write-graph cap even though the written value is 6 bytes.

## Decision

1. **Decision-selected mutation coverage (`WP-1068`):**
   - `prove_mutation_coverage` separates unconditional mutable slots from `decide`-owned conditional slots.
   - For plans with `plan.decisions()`, commit validation independently evaluates each decision's `when_arms` predicates in plan order (shared decisions first, then each collection ordinal) using `riffdb_invariant::ExpressionEvaluator` over `current` observations, initialized `ObserveOrInitialize` records, `normalized_input`, `logical_time`, and prior decision post-images from `evaluated.mutations()`. This is exact because `validate_command_decisions` proves at compile time that no decision predicate depends on any branch-local binding.
   - Target uniqueness and required mutation coverage are enforced strictly across all unconditional mutable slots plus all decision-selected conditional slots. Unselected conditional slots remain `coverage[slot] = None`, are excluded from `mutable_targets`, and cannot claim or mask mutations. Any extra mutation in `evaluated.mutations()` or duplicate target among executed mutations remains an integrity/duplicate-target failure.
   - `TransactionCurrentValues.bindings` in `assemble_transaction_current_values` stores `Option<PositionedBindingRecord>` so unselected conditional bindings remain `None` without failing commit checks on active bindings, while any check attempting to read an unselected binding still fails closed with `Integrity`.
2. **Exact constant byte charging in `command_write_graph_bytes` (`WP-1069`):**
   - Add `direct_constant_bytes(expressions, expr)` returning `riffdb_types::canonical_value_encoded_len(value)` for `ExpressionKind::Constant(value)`.
   - Charge `direct_constant_bytes` in `command_event_write_graph_bytes` for constant event payload fields, and in `command_binding_write_graph_bytes` only for **unconditionally assigned** fields (`primary_key_fields`, `SetField`, or `initializer()` on `BindingMode::Create`).
   - Keep `maximum_typed_value_bytes` for fields on `Mutate`, `InitOrMutate`, or `ObserveOrInitialize` that are not unconditionally overwritten by `SetField`, so pre-existing stored rows can never be undercharged. `MAX_COMMAND_WRITE_GRAPH_BYTES_V1` remains 4 MiB.

## Standing design tests

- **Interface safety:** No public option weakens duplicate-target rejection, commit-check enforcement, or the 4 MiB write-graph ceiling. Unselected conditional bindings cannot smuggle mutations, and existing rows on `Mutate`/`InitOrMutate` are never undercharged.
- **Scale:** Decision predicate verification in commit validation is O(ordinals × decisions × arms), bounded by existing collection and decision-arm limits (`MAX_COMMAND_DECISION_ARMS_V1`). Constant byte sizing is O(1) at compile/validation time with zero runtime overhead.

## Checks

- Public-boundary RED-then-GREEN proofs `OBL-0448-1` (service/gRPC bulk `decide` conditional `init_or_mutate`: `else`+`when`, `else`+`else`, `when`+`when` `DuplicateTarget`, and `checked_by` commit check) and `OBL-0448-2` (bulk 1,000-row `string<8000>` literal `""` compiles & executes, while >4 MiB graphs still fail `RDB-C020`).
- `./scripts/acceptance` across `crates/riffdb-commit`, `crates/riffdb-contract-ir`, and reverse dependents, plus `./scripts/check-adr-form`, `./scripts/check-adr-obligations`, and `./scripts/check-generated`.
