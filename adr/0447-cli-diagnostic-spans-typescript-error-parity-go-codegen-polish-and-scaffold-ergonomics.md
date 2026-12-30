---
adr: "0447"
title: CLI diagnostic spans, TypeScript error parity, Go codegen polish, and scaffold ergonomics
status: accepted
tier: surface
date: 2026-12-30
accepted: "2026-12-30"
acceptance: 'maintainer, in session, 2026-12-30: "approved, i accept", exact text as proposed in session'
requires: [ADR-0433]
amends: []
supersedes: []
requirements: []
packages: [WP-1064, WP-1065, WP-1066, WP-1067]
obligations:
  - id: OBL-0447-1
    package: WP-1064
    proof: cli_syntax_deployment_and_capability_diagnostics_report_actionable_causes
    says: 'Human output for riffdb contract validate and successor riffdb application lock --write prints syntax/semantic codes, line:column spans, expected tokens, and help without changing output/v1 JSON bytes; deployment_state_unsafe keeps output/v1 bytes frozen while reporting exact cause and remedy (including octal mode vs 0700) in human and json-v2; and capability create identifies the offending grant.permissions index and sanitized permission token.'
  - id: OBL-0447-2
    package: WP-1065
    proof: typescript_driver_errors_match_generated_riffdb_application_error_instanceof
    says: 'Errors thrown by DriverGeneratedApplicationTransport match both instanceof generated RiffDbApplicationError and instanceof DriverApplicationError while keeping generated client.ts zero-import and strict-TS clean.'
  - id: OBL-0447-3
    package: WP-1066
    proof: generated_go_client_emits_named_projection_rows_gofmt_and_error_details_json_tags
    says: 'riffdb.ErrorDetails marshals every field with canonical snake_case json tags, and generated Go clients emit named projection row structs and gofmt-clean multi-line formatting.'
  - id: OBL-0447-4
    package: WP-1067
    proof: scaffolds_and_dev_loop_emit_toolchain_ruff_exclude_clean_permissions_and_single_status
    says: 'riffdb new --language rust emits rust-toolchain.toml (1.99.1), clean 0.3.0 Cargo.toml, and language-specific README; Python scaffolds exclude generated bindings from Ruff; riffdb dev avoids duplicate status output and writes workspace lock/generated files at mode 0644 while keeping .riffdb private state at 0700/0600.'
review_triggers:
  - output/v1 JSON bytes for invalid_syntax or deployment_state_unsafe drift from the frozen v1 contract.
  - capability create or deployment_state_unsafe diagnostics echo bearer secrets or leak host paths into json-v2.
  - Generated TypeScript client.ts introduces runtime imports or breaks DriverApplicationError compatibility.
  - Workspace lock or generated files remain mode 0600 after riffdb dev, or .riffdb private state widens past 0700/0600.
---
# ADR-0447: CLI diagnostic spans, TypeScript error parity, Go codegen polish, and scaffold ergonomics

## Context

Fresh-context sealed agent evaluations on `c661f5d6a` (5/5 PASS, mean 9.28/10, zero runtime or
correctness defects) surfaced seven remaining developer-experience rough edges across CLI
diagnostics, TypeScript error handling, Go code generation, and language scaffolds:

1. Human output from `riffdb contract validate` and successor `riffdb application lock --write`
   discarded `line:column` syntax/semantic spans; `deployment_state_unsafe` lacked concrete octal
   mode and parent-directory detail in human/v2 output; and `capability create` did not echo the
   offending `grant.permissions[i]` index and permission token.
2. TypeScript's `DriverGeneratedApplicationTransport` threw `DriverApplicationError` while
   generated `client.ts` exported a separate `RiffDbApplicationError` class, causing
   `instanceof RiffDbApplicationError` to fail at runtime. Go's `ErrorDetails` lacked `snake_case`
   `json` tags and generated Go projection rows used single-line anonymous `struct { ... }` types.
   Rust scaffolds lacked `rust-toolchain.toml` and carried template/cross-language notes plus
   `0.1.0` versions; Python scaffolds failed `ruff check` on `generated.py`; `riffdb dev` printed
   its exact-lock status twice and left `riffdb.application.lock.json` mode `0600`; and two docs
   had minor path/ABI wording mismatches.

## Decision

1. **CLI diagnostics (`WP-1064`):** `render_compilation_diagnostics_with_source` renders bounded
   `code --> <path>:<line>:<col>: <summary>` lines (plus `expected` and `help`) in human output
   for `contract validate`, `contract deploy`, and server-preview `application lock --write` /
   `push`, preserving `riffdb.cli.output/v1` JSON bytes verbatim. `deployment_state_unsafe` keeps
   `output/v1` bytes frozen per `fixtures/diagnostics/cli-output-v2/interface.json` while expanding
   human and `json-v2` diagnostics with concrete missing-parent, symlink, and octal-mode (`0700`)
   remedies. `capability create` reports the bounded, sanitized offending `grant.permissions[i]`
   token without echoing secret values.
2. **TypeScript error parity (`WP-1065`):** `DriverApplicationError` and generated
   `RiffDbApplicationError` share a cross-module symbol marker (`Symbol.for("riffdb.application.error")`)
   and `[Symbol.hasInstance]` check, `@riffdb/application` re-exports
   `DriverApplicationError as RiffDbApplicationError`, and `ApplicationErrorDetails` /
   `DriverErrorDetails` align their shared fields so `instanceof` succeeds for both classes under
   strict TypeScript while keeping generated `client.ts` zero-import.
3. **Go codegen & runtime JSON tags (`WP-1066`):** `riffdb.ErrorDetails` in
   `clients/go/runtime/runtime.go` carries canonical `snake_case` `json:"..."` tags on all fields.
   Generated Go clients emit named exported structs for projected query row records instead of
   inline anonymous `struct { ... }` types and format generated declarations as multi-line
   `gofmt`-clean Go.
4. **Scaffolds, `riffdb dev`, and docs (`WP-1067`):** `riffdb new --language rust` emits
   `rust-toolchain.toml` (`channel = "1.99.1"`), strips internal template comments from `Cargo.toml`,
   pins `riffdb-client-rust` to the synchronized release version (`0.3.0`), and renders
   language-specific `README.md` guidance with natural JSON scalar seed examples. Python scaffolds
   exclude generated bindings in `[tool.ruff]` and mark generated Python `# ruff: noqa`.
   `scripts/riffdb-dev` and `scripts/riffdb-dev-installed` print the exact-lock status once, and
   workspace lock/generated writes explicitly set mode `0o644` while `.riffdb/` private state stays
   `0o700`/`0o600`. `AGENT-APPLICATION-QUICKSTART.md` and `docs/python-driver.md` document both
   boundary-check paths and the `cp311-abi3` vs release-tested CPython 3.13/3.14 distinction.

## Standing design tests

- **Interface safety:** Preserves frozen `output/v1` JSON envelopes and path-free `json-v2`
  diagnostics; capability errors sanitize and bound echoed permission names (alphanumeric/underscore
  only) and never echo credentials; `.riffdb/` private state and credentials remain strictly
  `0o700`/`0o600`; TypeScript error unification keeps runtime trust and error decoding in Rust.
- **Scale:** Diagnostic rendering is bounded by existing CLI output limits (`MAX_OUTPUT_BYTES` and
  diagnostic list caps); symbol-based `instanceof` and Go struct tags are O(1) with zero extra
  allocations or scans.

## Checks

- Public-boundary proofs `OBL-0447-1..4` in `crates/riffdb-cli/tests/dx_polish.rs`,
  `clients/typescript/runtime/src/driver.test.ts`, `crates/riffdb-query-module/tests/dx_ergonomics.rs`,
  and `clients/go/runtime/runtime_test.go`.
- `./scripts/check-generated`, `./scripts/check-sdk-runtimes`, `./scripts/bump-version --check`,
  `./scripts/handbook check`, `./scripts/check-adr-form`, and `./scripts/check-adr-obligations`.
