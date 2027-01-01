---
adr: "0453"
title: First-Class Three-State Patch Command Inputs
status: accepted
tier: guarantee
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "approved", exact text as proposed in session'
requires: [ADR-0002, ADR-0011, ADR-0031, ADR-0262]
amends: []
supersedes: []
requirements: []
packages: [WP-1075]
obligations:
  - id: OBL-0453-1
    package: WP-1075
    proof: patch_command_preserves_replaces_clears_atomically_with_revision_fence_and_idempotency
    says: 'Commands declaring patch<T> inputs and apply_patch(patch, entity.field) atomically preserve, replace, and clear nullable entity fields under CallerVersionFence and idempotency checks (including IdempotencyPayloadMismatch across distinct patch states), emit closed MCP JSON Schema unions, and fail closed on malformed patch inputs or invalid type placements.'
  - id: OBL-0453-2
    package: WP-1075
    proof: scripts/check-sdk-runtimes
    says: 'First-party Rust, TypeScript (strict and non-strict), Go, and Python SDK runtimes and generated facades expose typed 3-state Patch<T> values that encode and decode cleanly against the closed patch wire format.'
review_triggers:
  - patch<T> is accepted outside command input fields (e.g., on entity fields, event payloads, outcomes, projections, keys) or nested inside optional<...>, list<...>, or patch<...>.
  - Wire materialization or canonical validation silently defaults omitted patch fields, accepts extra fields (such as value alongside keep or clear), or accepts null as the inner value of set.
  - apply_patch weakens CallerVersionFence, checked_by, overwrite write-evidence proofs, read-dependency tracking, commit-check coverage, or static write-graph byte accounting.
  - Existing V1..V27 contract bundles change format version or canonical bytes when patch<T> is not used.
---
# ADR-0453: First-Class Three-State Patch Command Inputs

## Context

In RiffDB contracts, nullable entity fields (`optional<T>`) are commonly updated via `optional<T>` command inputs paired with `input_field ?? entity.field`. Because `optional<T>` has only two states (`null` vs present `T`), a single `optional<T>` input cannot distinguish "preserve existing value" from "clear to `null`". Authors currently either pair each nullable field with a separate boolean `clear_<field>` flag (plus `decide` arms or `observe_or_initialize` boilerplate) or split clearing into a second command, introducing an avoidable partial-update window.

## Options considered

1. **Add a new `CanonicalValue::Patch` variant and Protobuf `ApplicationValue` oneof arm.** Rejected: requires coordinated wire-format, durable-codec, and storage-layer changes across every transport and durable envelope even though patches never persist in entities, events, or projections.
2. **First-class `patch<T>` command-input type backed by a closed canonical record (`chosen`).** Gives full compile-time typing in `.riff`, executable IR, MCP JSON Schema, and all four generated SDKs while keeping `CanonicalValue` and Protobuf `ApplicationValue` wire formats unchanged.

## Decision

1. **Contract syntax, IR, and least-sufficient versioning (`GRAMMAR_VERSION_V28`, `EXECUTABLE_IR_VERSION_V28`, `BUNDLE_FORMAT_VERSION_V28`, `WP-1075`):**
   - Add `patch<T>` as a type expression permitted strictly on `command ... input { ... }` fields. Reject `patch<T>` on entities, events, outcomes, projections, keys, and nested inside `optional<...>`, `list<...>`, or `patch<...>`. Reject `patch<optional<T>>`, `patch<patch<T>>`, and `patch<record>`.
   - Add `ValueTypeTag::Patch` (`0x10`) in `riffdb-contract-ir::format_registry::value_type` and `BinaryOperator::ApplyPatch` (`0x0e`) in `format_registry::binary_operator`, surfaced in command expressions as `apply_patch(patch_expr, current_expr)`.
   - Type rule: `apply_patch(left, right)` requires `left: patch<T>` and `right: optional<T>` with identical `T`, returning `optional<T>`. Implicit coercion between `patch<T>`, `optional<T>`, and `T` is forbidden.
   - Emit `GRAMMAR_VERSION_V28` / `EXECUTABLE_IR_VERSION_V28` / `BUNDLE_FORMAT_VERSION_V28` only when a contract uses `patch<T>` or `apply_patch`, preserving byte-identical `V1..V27` bundles. Update `release/version-topology-v1.json`.
2. **Closed wire encoding, canonical validation, deterministic evaluation, and write evidence (`WP-1075`):**
   - Public wire representation across gRPC, MCP, CLI, and `riffdb-driver-host` is a closed discriminated object with required `"op"`:
     - `{"op": "keep"}`
     - `{"op": "clear"}`
     - `{"op": "set", "value": <T>}`
   - Command input fields of type `patch<T>` remain strictly required (no silent omission-as-keep). Missing `"op"`, unknown `"op"`, extra keys (including `"value"` on `"keep"`/`"clear"`), missing `"value"` on `"set"`, or `null` `"value"` on `"set"` fail closed at materialization.
   - Materialized `CanonicalValue` representation is a closed `CanonicalValue::Record` using fixed field IDs: `FieldId(1)` = `CanonicalValue::U64(0 | 1 | 2)` (`keep | clear | set`), and `FieldId(2)` = validated canonical `<T>` present iff `op == 2`. `ValueType::validate_value` enforces this exact shape; idempotency hashing hashes these canonical bytes directly so changing patch state on retry triggers `IdempotencyPayloadMismatch`.
   - `riffdb-invariant::ExpressionEvaluator` evaluates `BinaryOperator::ApplyPatch(patch, current)` in O(1) without I/O or panics: `keep -> current`, `clear -> Null`, `set(v) -> v`, failing closed with `EvaluationError::TypeMismatch` on any malformed shape.
   - `command_lowering.rs` and `write_evidence.rs` lower `set entity.field = apply_patch(input_patch, entity.field)` as a standard `SetField` instruction, recording `entity.field` in `read_dependencies`, preserving `CallerVersionFence` / `checked_by` / `overwrite` write proofs and commit-check coverage, and charging `maximum_typed_value_bytes(T)` in static write-graph accounting.
3. **MCP JSON Schema and first-party generated SDK facades (`WP-1075`):**
   - `GeneratedSchemaArtifact` renders `patch<T>` as a closed JSON Schema draft 2020-12 `oneOf` of the three object variants (`additionalProperties: false`) annotated with `"x-riffdb-patch": true`.
   - Expose typed 3-state `Patch<T>` surfaces in Rust (`Patch::Keep | Patch::Clear | Patch::Set(T)` in `riffdb-client-rust`), TypeScript (`Patch<T>` + `patchKeep` / `patchClear` / `patchSet` in `@riffdb/client`), Go (`Patch[T]` + `PatchKeep` / `PatchClear` / `PatchSet` in `clients/go/riffdb`), and Python (`Patch[T]` + `Patch.keep` / `Patch.clear` / `Patch.set` in `clients/python/riffdb`), plus generator support across all four languages.

## Consequences

- Callers and AI agents can atomically preserve, replace, and clear multiple nullable fields in a single revision-fenced `mutate` command without boolean clear flags or multi-command partial-update windows.
- Zero changes to `CanonicalValue`, Protobuf `ApplicationValue`, or durable storage table schemas; all existing V1..V27 contracts and wire messages remain untouched.

## Standing design tests

- **Interface safety:** Every `patch<T>` command input is explicitly required and closed over `keep | clear | set(T)`; neither human callers nor AI agents can confuse an omitted key or `null` with an unintended clear or silent keep. Write-evidence proofs (`CallerVersionFence` / `checked_by` / `overwrite`), idempotency payload hashing, and write-graph limits remain strictly enforced.
- **Scale:** `ApplyPatch` is O(1) deterministic evaluation over a 1–2 field bounded record; nesting depth and inner type size limits (`MAX_NESTING_DEPTH`, `MAX_STRING_BYTES`, `MAX_ATOMIC_COMMAND_REQUEST_BYTES_V2`, `MAX_COMMAND_WRITE_GRAPH_BYTES_V1`) apply unchanged to `T`.

## Checks

- Public-boundary RED-then-GREEN proofs `OBL-0453-1` (live gRPC + MCP schema atomic keep/replace/clear, revision fence, idempotency replay/mismatch, malformed payload & invalid contract refusal) and `OBL-0453-2` (`./scripts/check-sdk-runtimes` across Rust, TypeScript strict/non-strict, Go, Python).
- Regenerate editor grammars and generated artifacts (`./scripts/generate-editor-grammars`, `./scripts/check-generated`, `./scripts/check-version-topology`) and update `docs/contracts/AUTHORING.md`, `docs/contracts/COMMAND-INVARIANT-COOKBOOK.md`, and SDK handbook pages (`./scripts/handbook check`).
- `./scripts/acceptance --wp WP-1075` and `./scripts/downstream-adapter-check`.
