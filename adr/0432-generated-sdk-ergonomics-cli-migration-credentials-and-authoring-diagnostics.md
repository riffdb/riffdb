---
adr: "0432"
title: Generated SDK ergonomics, CLI migration credentials, and authoring diagnostics
status: accepted
tier: surface
date: 2026-12-13
accepted: "2026-12-13"
acceptance: 'maintainer, in session, 2026-12-13: "i approve", exact text as proposed in session'
requires: []
amends: []
supersedes: []
requirements: []
packages: [WP-1038]
obligations:
  - id: OBL-0432-1
    package: WP-1038
    proof: generated_typescript_client_emits_enum_union_types_for_queries_and_commands
    says: 'Generated TypeScript clients export string-literal union types for every contract enum and reference those union types in query parameters, query results, command inputs, and command outcomes.'
  - id: OBL-0432-2
    package: WP-1038
    proof: generated_go_client_emits_snake_case_json_struct_tags
    says: 'Generated Go entity, query parameter, query result, inline record, compact row, command input, and command outcome structs carry exact snake_case `json:"<wire_name>"` struct tags.'
  - id: OBL-0432-3
    package: WP-1038
    proof: generated_rust_client_uses_clippy_clean_uuid_decoding
    says: 'Generated Rust clients decode UUID strings with `as_chunks::<2>()` so generated code builds cleanly under `cargo clippy --all-targets -- -D warnings` on the workspace Rust toolchain.'
  - id: OBL-0432-4
    package: WP-1038
    proof: push_migrate_with_separate_migration_credential_file_separates_authority
    says: 'Through a real riffdbd, `riffdb push --migrate --migration-credential-file <path>` uses the migration credential exclusively for migration check/apply/status and the primary credential for contract, module, and role deployment, while refusing malformed or missing migration credentials fail-closed.'
review_triggers:
  - Generated TypeScript enum fields fall back to plain `string` instead of the exported string-literal union type.
  - Generated Go compact row structs omit `json` tags or diverge from `go_named_type` inline struct tags.
  - "`--migration-credential-file` is used for non-migration RPCs (contract deploy, module deploy, role binding) or accepted without `--migrate`."
---
# ADR-0432: Generated SDK ergonomics, CLI migration credentials, and authoring diagnostics

## Context

Fresh-context agent evaluations against the 0.3.0 release candidate surfaced four recurring
public-surface ergonomics gaps across the generated SDKs, the CLI migration workflow, and
scaffolded application templates:

1. Generated TypeScript clients typed contract `enum` fields as plain `string` in query and
   command shapes (even though reactive payloads already used string-literal unions), generated Go
   structs lacked `json:"<snake_case>"` tags for HTTP/JSON responses, and generated Rust
   `wire_uuid` triggered `clippy::chunks_exact_to_as_chunks` under `-D warnings`.
2. `riffdb push --migrate` and `riffdb application deploy --migrate` required a single credential
   holding both migration and deployment permissions, conflicting with RiffDB's separation of
   least-authority `migration.credential` and `operator.credential` files. In addition,
   `RDB-AL008` cited a stale `.riffdb/contract.bundle.bin` path, `RDB-C009` always blamed
   partition routing even for duplicate/overlapping bindings, and the TypeScript scaffold omitted
   `readAfterCommit` on its sample read-after-write query.

## Decision

1. Generated TypeScript clients export one named string-literal union type per contract `enum`
   (`export type <EnumName> = "<VariantA>" | ...;`) and use it in query parameters, query
   results, command inputs, command outcomes, and entity record shapes.
2. Generated Go entity, query parameter, query result, inline record, compact row, command input,
   facade input, and command outcome structs emit `json:"<wire_name>"` tags matching each field's
   canonical snake_case wire name (and `json:"outcome"` on tagged outcome fields).
3. Generated Rust `wire_uuid` uses `as_chunks::<2>()` instead of `chunks_exact(2)` so generated
   clients pass `cargo clippy --all-targets -- -D warnings` on Rust 1.99.1 without suppression.
4. `riffdb push --migrate` and `riffdb application deploy --migrate` accept an optional
   `--migration-credential-file <PATH>` (requiring `--migrate`). When supplied, that protected
   bearer credential file is used exclusively for inline migration preflight/apply/wait RPCs;
   the primary credential (`--credential-file` / `RIFFDB_CAPABILITY_TOKEN`) continues to govern
   contract activation, module deployment, and role binding. When omitted and inline migration
   returns `authorization_denied`, the CLI directs the operator to `--migration-credential-file`
   or the two-step `riffdb migrate up` + `riffdb push` path.
5. `RDB-AL008` names the locked contract bundle path (`generated/riffdb.contract.bundle`) instead
   of `.riffdb/contract.bundle.bin`; `RDB-C009` help text covers both duplicate/overlapping
   entity bindings and partition-route derivation; the TypeScript scaffold passes
   `{ readAfterCommit: command.commitSequence }` to its sample query; and the scaffolded
   `AUTHORING.md` and `docs/contracts/MIGRATIONS.md` document exact Python/Go/TypeScript values,
   read-after-commit helpers, contract arithmetic bounds, and `--migration-credential-file`.

## Standing design tests

- **Interface safety:** Narrowing TypeScript enum types from `string` to closed string-literal
  unions strictly strengthens compile-time safety without weakening runtime validation. Adding
  `--migration-credential-file` preserves separation of migration and deployment authority; the
  flag requires `--migrate`, applies the same protected bearer-file checks as `--credential-file`,
  and never elevates the primary credential or logs secrets.
- **Scale:** Generated Go tags, TypeScript union aliases, and `as_chunks::<2>()` add O(1)
  compile-time metadata per declared field/variant and zero extra runtime scans, memory growth,
  or network round trips.

## Checks

- Public-boundary tests in `crates/riffdb-query-module/tests/dx_ergonomics.rs` and
  `crates/riffdb-cli/tests/online_migration_workflow.rs`.
- `./scripts/check-generated`, `./scripts/check-sdk-runtimes`, `./scripts/handbook check`, and
  `./scripts/acceptance`.
