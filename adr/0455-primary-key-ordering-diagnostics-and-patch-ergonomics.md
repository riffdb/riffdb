---
adr: "0455"
title: Primary-Key Ordering Diagnostics and Cross-SDK Patch Ergonomics
status: accepted
tier: surface
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "approved", exact text as proposed in session'
requires: [ADR-0452, ADR-0453, ADR-0411]
amends: [ADR-0452, ADR-0453]
supersedes: []
requirements: []
packages: [WP-1077]
obligations:
  - id: OBL-0455-1
    package: WP-1077
    proof: pk_ordering_diagnostics_and_redundant_index_lint_guide_authors_precisely
    says: 'RDB-QP003 explains length-prefixed string/bytes primary-key ordering refusals with a concrete text_key index suggestion, and riffdb check emits a non-blocking warning for redundant non-covering secondary indexes that duplicate a fixed-width primary-key prefix.'
  - id: OBL-0455-2
    package: WP-1077
    proof: scripts/check-sdk-runtimes
    says: 'Generated binding feature matrix compiles a patch_inputs application across Rust, TypeScript (strict and non-strict), Go, and Python, and all four SDK runtimes expose and test HTTP/JSON Patch<T> ergonomics without weakening closed wire validation.'
review_triggers:
  - Redundant-index lint turns into a hard error that breaks existing valid V1..V28 contracts.
  - SDK Patch<T> JSON/nullable helpers weaken ADR-0453 closed wire encoding or silently omit required patch fields on the wire.
---
# ADR-0455: Primary-Key Ordering Diagnostics and Cross-SDK Patch Ergonomics

## Context

ADR-0452 shipped direct primary-key-prefix ordered range scans (`PrimaryKeyRange`) for fixed-width byte-ordered primary-key suffixes while fail-closing on length-prefixed `string`/`bytes` primary-key ordering, and ADR-0453 shipped first-class three-state `patch<T>` command inputs across all four SDKs. Two follow-up DX gaps remain:

1. Authors migrating existing contracts or ordering on a `string`/`bytes` primary-key column receive a generic `RDB-QP003` without explanation of why automatic PK ordering was declined or which legacy secondary indexes are now redundant.
2. HTTP handlers in TypeScript, Go, and Python commonly receive JSON merge-patch bodies (`undefined` vs `null` vs value) or JSON-encoded closed patch objects, and the generated-binding feature matrix (`ADR-0411`) does not yet compile a `patch_inputs` application across all four target languages.

## Options considered

1. **Leave diagnostics generic and require handwritten HTTP-to-Patch mapping in every app.** Rejected: increases migration friction and leaves `patch_inputs` outside the automated cross-language binding matrix.
2. **Additive diagnostics, SDK JSON/nullable helpers, and binding-matrix coverage (`chosen`).** Improves authoring feedback and HTTP ergonomics with zero protocol, IR, or wire-format changes.

## Decision

1. **Primary-key ordering diagnostics and redundant-index lint (`WP-1077`):**
   - Enhance `RDB-QP003` in `crates/riffdb-query-compiler`: when a `many` binding fails indexing solely because an ordered or range-filtered primary-key suffix component has type `string` or `bytes`, report a specific summary noting that length-prefixed `string`/`bytes` primary-key components are not lexicographically ordered and emit a concrete secondary index suggestion with `text_key(<field>, binary_utf8_v1)` (for `string`).
   - Add a non-blocking authoring warning in `riffdb check` when an entity declares an ordinary non-covering secondary index (no `cover`, `presence`, or `text_key`) whose ordered columns are a prefix of `key(...)` and whose non-partition suffix columns are all fixed-width byte-ordered scalars already satisfied by `PrimaryKeyRange`. Existing contracts continue compiling and deploying without error.
2. **Cross-SDK `Patch<T>` HTTP/JSON ergonomics and feature-matrix proof (`WP-1077`):**
   - **TypeScript (`@riffdb/client`):** Export `patchFromNullableInput<T>(value: T | null | undefined): Patch<T>` mapping `undefined -> patchKeep()`, `null -> patchClear()`, and present `value -> patchSet(value)`.
   - **Go (`clients/go/runtime`):** Implement `MarshalJSON` and `UnmarshalJSON` on `Patch[T]` enforcing the exact closed wire shape (`{"op":"keep"}`, `{"op":"clear"}`, `{"op":"set","value":<T>}` — rejecting unknown fields, extra `"value"` on `keep`/`clear`, or missing/`null` `"value"` on `set`).
   - **Python (`clients/python/runtime`):** Add `Patch.from_json(raw, decode)` and `Patch.from_nullable(value, missing=...)` helpers, and emit `field(default_factory=Patch.keep)` on generated Python dataclass `Patch[...]` command input fields so omitted Python kwargs serialize explicitly as `{"op":"keep"}` on the wire (matching Rust `Default` and Go zero-value `Patch[T]`).
   - **Generated binding matrix (`ADR-0411`):** Add a `patch_inputs` feature-matrix application to `fixtures/generated-binding-matrix/` so `./scripts/check-generated-binding-matrix` (`./scripts/check-sdk-runtimes`) generates and compiles a `patch<T>` contract across Rust (`#![deny(warnings)]`), TypeScript (`strict: true` and `strict: false`), Go (`go build`), and Python (`mypy --strict`).

## Consequences

- Authors get immediate, actionable feedback when migrating away from redundant PK-prefix indexes or adding `text_key` for `string` PK ordering.
- Web frameworks in TypeScript, Go, and Python map HTTP `PATCH` payloads cleanly into closed `Patch<T>` inputs while keeping wire semantics 100% explicit and fail-closed.

## Standing design tests

- **Interface safety:** Redundant-index lint is strictly informational (never weakens or relaxes planner proofs); every SDK `Patch<T>` helper produces an explicit closed `keep`/`clear`/`set` wire object and rejects malformed JSON fail-closed.
- **Scale:** O(1) lint pass over entity index declarations; zero runtime overhead in `riffdbd`.

## Checks

- `OBL-0455-1` (`pk_ordering_diagnostics_and_redundant_index_lint_guide_authors_precisely`), `OBL-0455-2` (`./scripts/check-sdk-runtimes`), `./scripts/check-generated`, `./scripts/handbook check`, and `./scripts/acceptance --wp WP-1077`.
