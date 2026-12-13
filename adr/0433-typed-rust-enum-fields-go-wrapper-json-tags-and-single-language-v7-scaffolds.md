---
adr: "0433"
title: Typed Rust enum fields, Go wrapper JSON tags, and single-language v7 scaffolds
status: accepted
tier: surface
date: 2026-12-13
accepted: "2026-12-13"
acceptance: 'maintainer, in session, 2026-12-13: "approved", exact text as proposed in session'
requires: [ADR-0432]
amends: []
supersedes: []
requirements: []
packages: [WP-1039]
obligations:
  - id: OBL-0433-1
    package: WP-1039
    proof: generated_rust_client_types_contract_enum_fields_with_generated_enums
    says: 'Generated Rust entity, query parameter, query result, compact row, command input, and command outcome structs type contract enum fields as the generated Rust enum type rather than String, encoding via as_str() and validating decoded wire/application values via from_name().'
  - id: OBL-0433-2
    package: WP-1039
    proof: generated_go_client_tags_outer_result_wrappers_with_snake_case_json
    says: 'Generated Go outer wrapper structs (QueryIdentity, QueryResult, CommandResult, WorkflowSuccessorRevision, BatchItem, BatchResult, QuerySecretOutput, InputBudgetPath) carry canonical snake_case json struct tags.'
  - id: OBL-0433-3
    package: WP-1039
    proof: riffdb_new_emits_pretty_v7_single_language_scaffold
    says: 'riffdb new <app> --language <rust|go|typescript|python> emits pretty-printed riffdb.application-source/v7 targeting only the selected language, writes a v8 sparse lock, and omits unrelated language files (such as src/<app>/generated.py in Rust scaffolds).'
  - id: OBL-0433-4
    package: WP-1039
    proof: capability_create_and_retire_before_emit_actionable_diagnostics_and_identity
    says: 'riffdb capability create --request reports the specific invalid permission or structural field without echoing secret values, and riffdb contract retire-before reports command identity contract.retire_before.'
review_triggers:
  - Generated Rust enum fields fall back to String or decode unknown wire variants without returning InvalidOutcomeShape/InvalidResponse.
  - riffdb new writes generated files for unselected languages or emits minified v5 manifests.
  - Capability create diagnostics echo credential values or arbitrary caller strings.
---
# ADR-0433: Typed Rust enum fields, Go wrapper JSON tags, and single-language v7 scaffolds

## Context

Fresh-context sealed agent evaluations (9.1–9.4 / 10 across all five tracks) identified a final set
of public-surface ergonomics gaps across Rust, Go, scaffolds, and operator CLI workflows:

1. Generated Rust clients declared `pub enum <Name>` with `as_str()` / `from_name()` helpers, yet
   typed entity, query, and command struct fields as `String`, preventing exhaustive `match`.
   Generated Go inner structs carried snake_case `json` tags while outer wrappers (`QueryResult`,
   `CommandResult`, `QueryIdentity`) still marshaled as PascalCase.
2. `riffdb new --language <lang>` emitted minified `riffdb.application-source/v5` manifests that
   generated all four languages (including `src/<app>/generated.py` inside Rust projects), `riffdb
   dev` leaked a `projections/` directory into the application workspace and rejected
   `tenant_scope: "tenant"` roles despite accepting `--tenant`, `riffdb capability create` gave
   opaque `input_invalid` errors on bad permission types, `riffdb command run` printed numeric
   `field_id`s in human output, and `riffdb contract retire-before` printed `contract.deploy`.

## Decision

1. Generated Rust clients type every contract `enum` field across entities, query parameters, query
   results, compact decoders, command inputs, and command outcomes with the generated Rust `enum`
   type (deriving `Clone, Copy, Debug, Eq, PartialEq, Hash, PartialOrd, Ord`). Encoding converts
   via `as_str()`; decoding validates via `from_name()` and fails closed on unknown variants.
   Existing `with_<field>` and `<field>_enum` helpers remain available for caller ergonomics.
2. Generated Go outer wrapper structs (`QuerySecretOutput`, `QueryIdentity`, `QueryResult`,
   `WorkflowSuccessorRevision`, `CommandResult`, `BatchItem`, `BatchResult`, `InputBudgetPath`)
   emit canonical snake_case `json:"..."` struct tags.
3. `riffdb new <app> --language <lang>` emits pretty-printed `riffdb.application-source/v7` with
   `generation` restricted to the selected language target and `ApplicationLock` v8 (`compile_v8`),
   writing only the selected language's generated binding.
4. `scripts/riffdb-dev-installed` runs `riffdbd` from `$work_root` (preventing `projections/`
   clutter in the app directory), stores the Rust build cache at `.riffdb/cargo-target` so
   `--reset` preserves compiled dependencies, and honors `--tenant <TENANT_ID>` for
   `tenant_scope: "tenant"` roles.
5. `riffdb capability create --request` reports closed, value-free structural/permission-type
   diagnostics on malformed JSON requests; `riffdb command run` annotates symbolic outcome field
   names when the workspace contract is available; `riffdb contract retire-before` emits command
   identity `contract.retire_before`; and [docs/installation.md](../docs/installation.md) and
   [docs/contracts/COMMAND-INVARIANT-COOKBOOK.md](../docs/contracts/COMMAND-INVARIANT-COOKBOOK.md)
   document capability permissions, standalone `--operator` bootstrap, and `RDB-INPUT-0101` codes.

## Standing design tests

- **Interface safety:** Typing Rust enum fields as closed enums makes invalid variants
  unexpressible at compile time and validates wire responses fail-closed via `from_name()`.
  Restricting `riffdb new` to `v7` sparse locks keeps every scaffold exact and locked without
  unreviewed cross-language artifacts. Capability request diagnostics report only closed schema
  field/permission names and never echo secret or caller values.
- **Scale:** O(1) compile-time type resolution per declared enum field and O(1) JSON tag metadata
  with zero additional runtime allocations or scans.

## Checks

- Public-boundary proofs in `crates/riffdb-query-module/tests/dx_ergonomics.rs` (`OBL-0433-1..2`)
  and `crates/riffdb-cli/tests/dx_polish.rs` (`OBL-0433-3..4`).
- `./scripts/check-generated`, `./scripts/check-sdk-runtimes`, `./scripts/handbook check`, and
  `./scripts/check-adr-obligations`.
