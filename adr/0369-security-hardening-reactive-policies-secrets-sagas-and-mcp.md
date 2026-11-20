---
adr: "0369"
title: Security Hardening for Reactive Row Policies, Secret Non-Disclosure, Saga Least Privilege, In-Transaction Deploy Auth, and MCP Namespace Reservation
status: accepted
tier: guarantee
date: 2026-11-19
accepted: 2026-11-19
acceptance: Maintainer explicitly approved all Wave 1 security decisions in the cumulative review session (2026-11-19); exact text remains available for pre-merge review.
requires: [ADR-0009, ADR-0118, ADR-0128, ADR-0334]
amends: [ADR-0118, ADR-0334]
supersedes: []
requirements: [SEC-001, AAA-003]
packages: []
obligations: []
review_triggers:
  - A reactive role or saga role widens access to unprotected delivery or direct step-command invocation.
  - A secret field leaves through an aggregate, range predicate, successor downgrade, or unannotated migration.
---
# ADR-0369: Security Hardening for Reactive Row Policies, Secret Non-Disclosure, Saga Least Privilege, In-Transaction Deploy Auth, and MCP Namespace Reservation

## Context

The 2026-11-17 review identified six authorization and information-disclosure gaps across reactive roles (`F-164`), secret aggregates and range predicates (`F-155`, `D-08`), secret declassification across contract evolution (`D-14`, `F-172`), saga role least privilege (`D-13`), control-plane deploy revocation TOCTOU (`D-10`), and MCP tool namespace collisions (`F-166`).

## Decision

1. **Reactive row-policy coverage (`F-164`).** Role compilation validates `RowPolicyOperationV1::Read` coverage for every policy-anchored event in an event stream, every entity or anchored projection accessed by a watched query, and every stream/hydration in a contextual subscription. Uncovered roles fail closed with `PolicyCoverage`, ensuring bound reactive grants carry `CapabilityRowPolicyGrantV1` and run on protected delivery.
2. **Secret non-disclosure in aggregates and range predicates (`F-155`, `D-08`).** RiffQL forbids `secret` fields in aggregate group keys, field-taking aggregate measures, and ordering range predicates (`<`, `<=`, `>`, `>=`) in measure filters. Ad-hoc `ExecuteProjectedQuery` likewise forbids range predicates and unrevealed aggregates/group-by keys over secret columns while keeping equality predicates permitted per ADR-0118.
3. **Explicit secret declassification (`D-14`, `F-172`).** Dropping `secret` from an existing field in a successor contract is classified `Incompatible` (`RDB-K103`). Copying or replacing a `secret` field into a non-secret field in `.riffm` requires an explicit `reveals` annotation (`set <field> reveals = <expr>` or `replace <old> with <new> using <conv> reveals`); copying a secret into a primary key via `rekey` is always rejected (`RDB-C046`).
4. **Saga least privilege (`D-13`, amending ADR-0334).** Adds `CapabilityPermissionKindV1::ExecuteSaga` (tag `0x23` / proto `35`) and `CapabilityPermissionV1::ExecuteSaga(ContractLineage, SagaName)`. Naming a saga in an application role still checks row-policy coverage across its execution-role step commands, but grants only `ExecuteSaga`—never direct `InvokeCommand` on those internal commands. Direct `ExecuteCommand` without authoritative `SagaExecutionDelegation` is denied; delegated saga step execution verifies `ExecuteSaga` plus `delegation.allowed_commands()`.
5. **In-transaction deploy capability verification (`D-10`).** Coordinator-driven `activate_catalog`, `activate_query_module`, and `publish_reactive_module` enable `with_authorizing_capability_check()` so storage re-verifies the authorizing capability's active lifecycle, exact revision, principal, actor kind, and expiry inside the redb write transaction before committing or returning idempotent success.
6. **MCP tool namespace reservation (`F-166`).** Reserves `riffdb_` exclusively for fixed tools and `riffdb_cmd_*` command tools. Query and reactive module compilation, scaffold catalog rendering, `NamedQueryToolDescriptor::new`, and MCP handler validation reject `riffdb_` prefixes, oversized names (>128 bytes), and post-snake-case tool name collisions before activation.
7. **Sparse `ScanIndex` metadata (`F-159`).** Accepted as a bounded-work trade-off (500 physical entries per page) and documented in `docs/concepts/CONSISTENCY.md`.

## Standing design tests

- **Interface safety.** Every public surface fails closed without letting callers or agents opt out of row policies, secret redaction, saga step encapsulation, or capability revocation checks.
- **Scale.** All added checks operate on bounded compile-time/per-transaction metadata with O(1) capability lookup inside existing write transactions.

## Checks

Proven by public-boundary tests in `crates/riffdb-query-ir/tests/secret_output_resolution.rs`, `crates/riffdb-contract-compiler/tests/secret_contract.rs`, `crates/riffdb-query-module/tests/application_role.rs`, `crates/riffdb-storage-redb/tests/maintenance.rs`, `crates/riffdb-service/src/projected_query.rs`, `crates/riffdb-policy/src/authorizer.rs`, and `crates/riffdb-server/src/saga_worker_tests.rs`.
