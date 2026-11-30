---
adr: "0411"
title: Generated Bindings Emit Every Helper They Use and Share One UUID Rule
status: accepted
tier: surface
date: 2026-11-30
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text accepted as it stands at 985a42dfd'
requires: [ADR-0409, ADR-0018, ADR-0022]
amends: []
supersedes: []
requirements: [GEN-004, GEN-005, DRV-007, DRV-008]
packages: [WP-1003]
# No deferred obligation: no proof exists before building. Each planned proof
# named under Checks is tagged with the requirement it proves when WP-1003
# lands.
obligations: []
review_triggers:
  - A generation-model feature flag is added without a row in the binding feature matrix, or check-sdk-runtimes stops running the matrix.
  - A generated helper is emitted under a condition narrower than the union of its users.
  - Any binding, MCP, the CLI or the server checks the version or variant of an application uuid value, or accepts text other than the canonical form.
---
# ADR-0411: Generated Bindings Emit Every Helper They Use and Share One UUID Rule

## Context

WP-973 found that a Go client generated for an application with a vector
inspection facade but no event stream or live query does not compile:
`undefined: requiredU64`. The vector decoders in
`templates/generators/go/client.go.j2` (inside `features.vector_inspection`)
call `requiredString` and `requiredU64`, which are emitted only inside
`features.reactive`. No checked-in application has that combination, so
nothing ever built it. ADR-0409 found the same class of defect for sagas.
The generators branch on seven model flags (`reactive`, `vector`,
`vector_inspection`, `compact_result`, `aggregate_collection_budget`,
`query_secret_outputs`, sagas), but only the combinations present in fixture
applications are compiled. The same Rust client builds with 34 `dead_code`
warnings, because `runtime.rs.j2` emits every value helper unconditionally
with no allowance.

The application `uuid` type is a 128-bit identifier (SPEC 6.2), carried as
exactly 16 bytes (`uuid_value`) and as lowercase hyphenated text in MCP and
CLI JSON (SPEC 12.4, 16.6). Only RiffDB's own
UUIDv7 identifiers carry version and variant checks (ADR-0018, ADR-0022
item 5, ADR-0024). The Rust client, the driver host used by Go and Python,
MCP, the CLI and the server accept any 128-bit value, but the TypeScript
runtime (`clients/typescript/runtime/src/index.ts` and `driver.ts`, the
`UUID` pattern) also requires variant bits `10`. TypeScript therefore refuses
the nil UUID as input and fails to decode a stored value another binding
wrote, which breaks GEN-005's identical error class.

## Decision

1. **Helpers.** A helper used under more than one feature condition is
   emitted unconditionally in its language's prelude. A helper used under
   one condition stays inside it. Each Rust prelude item a feature may leave
   unused carries `#[allow(dead_code, reason = "...")]`, so an application
   crate that denies warnings builds. The Go `requiredString`, `requiredU64`
   and `requiredU32` move out of the reactive block into the prelude.
2. **Feature matrix.** A binding feature-matrix corpus of small applications
   covers no optional feature, each feature alone (with only the features
   it implies), and all features together. A check generates all four
   bindings for each and builds or type-checks them: `go build`,
   `tsc --noEmit --strict`, `mypy --strict`, and one `cargo check` under
   `-D warnings` of a crate holding every Rust variant as a module.
   It fails when the generation model's `features` keys differ from the
   corpus rows, so a new flag cannot land without a row.
   `./scripts/check-sdk-runtimes` runs it.
3. **UUID rule.** An application `uuid` value is any 128 bits. Its only text
   form, in and out, is 36 characters of lowercase hexadecimal in the
   8-4-4-4-12 grouping. No binding, MCP, the CLI or the server checks its
   version or variant; uppercase, braces, URNs and unhyphenated text are
   refused as invalid input. The TypeScript runtime drops the variant check
   on input and on decode. RiffDB's own UUIDv7 identifiers keep their
   version and variant checks unchanged.
4. **Compatibility.** No wire, durable or schema byte changes. TypeScript
   now accepts and decodes values it refused before; nothing it accepted is
   refused.

## Standing design tests

- **Interface safety:** a generated binding that cannot be built is not a
  safe surface; decision 2 makes every flag combination a build gate. The
  UUID rule widens no authority, since a uuid value is data, not an
  identity RiffDB issues, and organization scoping is unchanged. No new
  option lets an application skip validation.
- **Scale:** a few small prelude functions per binding; nine small matrix
  applications, compiled in one pass per language.

## Checks

- `scripts/check-generated-binding-matrix` over
  `fixtures/generated-binding-matrix/`, run by `check-sdk-runtimes`; its
  `--self-test` proves it rejects a binding that does not compile.
- `scripts/driver-conformance` in all four languages: the nil UUID,
  `ffffffff-ffff-ffff-ffff-ffffffffffff` and a variant-`0` value round-trip
  through a command and a query; uppercase, braced and unhyphenated text
  return the same invalid-input error class.
- A TypeScript runtime unit test decoding a variant-`0` uuid response;
  `./scripts/check-generated`; `./scripts/handbook check`.
