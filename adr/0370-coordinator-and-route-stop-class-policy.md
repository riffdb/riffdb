---
adr: "0370"
title: Coordinator and route stop-class policy for request-shaped and transient failures
status: accepted
date: 2026-11-19
acceptance: "Delegated human approval in cumulative review decisions (Wave 2, 2026-11-19)"
tier: guarantee
requirements: []
packages: []
obligations: []
---

## Context

Review findings F-109, F-110, F-111, and F-115 showed four reachable paths where
an ordinary client request, large state read, duplicate target key, or cancelled
control-plane call permanently stopped the commit coordinator or a `Ready`
database route until process restart:

1. **F-109 (Audit `PhaseConflict` and transient `Unavailable`):** Reusing a
   client `request_id` on an audit append (including fused pairs against an
   existing lifecycle) or observing transient `StorageErrorKind::Unavailable` on
   a standalone/fused audit append called `lifecycle.stop()` and tripped
   authoritative readiness.
2. **F-110 (Read-side `StorageErrorKind::LimitExceeded`):** Exceeding the 16 MiB
   read-snapshot or 4 MiB scan-page cap mapped to `InternalDefect` and called
   `lifecycle.stop()` instead of returning a per-command `ResourceLimit`
   rejection, and failed healthy peers in the same snapshot group.
3. **F-111 (Duplicate mutable write targets):** Two mutable bindings or
   collection elements targeting the same entity row (e.g.,
   `SwapMemberRoles(u, u)` or duplicate bulk create keys) returned
   `ExecutionFault::Integrity`, which stopped the coordinator instead of
   rejecting the command as invalid input.
4. **F-115 (`Ready` route bootstrap and deploy transitions):** Allowing
   `Bootstrap` on an already-`Ready` route let unauthenticated loopback calls
   suspend traffic and stop the route on failure or cancellation, and abandoning
   (Ctrl-C / timeout) a `DeployContract` call permanently stopped a `Ready`
   route.

## Decision

Reserve `lifecycle.stop()` for storage corruption, structural invariant
violations, and unrecoverable internal defects, and reserve `lifecycle.fence()`
for `CommitStatusUnknown`:

1. **Audit append stop-class (F-109):**
   - `append_service_audit_fused_pair` returns `Result<ServiceAuditAppendResult, StorageError>`
     and classifies an existing lifecycle for `started.request_id()` as
     `ServiceAuditAppendResult::PhaseConflict` without writing.
   - `execute_audit`, `execute_audit_group` (fused pairs), and
     `finish_audit_group_with` keep the coordinator `Accepting` on
     `AdministrationAuditExecutionError::PhaseConflict` and transient
     `StorageErrorKind::Unavailable`.
   - Service audit failure accounting treats `PhaseConflict` as
     `AuditFailureCause::RequestConflict` (never tripping readiness) and
     transient `Storage(Unavailable)` as `AuditFailureCause::RequestScoped`.
2. **Read-side resource limits (F-110):**
   - `CommandExecutionErrorKind::ResourceLimit` maps `StorageErrorKind::LimitExceeded`
     in both `proven_storage_failure` and `storage_error` without stopping the
     coordinator, surfacing `PublicError::command_execution_failed(ExecutionFailureCode::ResourceLimit)`.
   - Read-only execution maps snapshot `LimitExceeded` to
     `ReadOnlyExecutionResult::ExecutionFailed(ExecutionFailureCode::ResourceLimit)`.
   - Grouped snapshot reads encountering `LimitExceeded` across multiple
     attempts fall back to per-attempt reads so healthy peers succeed.
3. **Duplicate mutable write targets (F-111):**
   - `ExecutionFault::DuplicateTarget` -> `CommandAttemptError::DuplicateTarget`
     -> `CommandExecutionErrorKind::DuplicateTarget` -> typed
     `ValidationCode::InvalidValue` rejection without stopping the coordinator.
4. **`Ready` route bootstrap and deploy transitions (F-115):**
   - `LifecycleModel::bootstrap_available` returns `false` once in `Ready`.
   - `LifecycleModel::finish_deployment` preserves `Ready` and
     `DeploymentRequired` on `GrpcDeploymentCompletion::Abandoned` (stopping
     only on `OutcomeUnknown` or invalid stage transitions).

## Interface-Safety Design Test

No public surface weakens fail-closed durability, authorization, or fencing:
`CommitStatusUnknown` still fences authoritative writes, `OutcomeUnknown` still
stops the route, and storage corruption or invariant violations still stop the
coordinator. Only request-shaped errors, bounded resource refusals, and
cancellations are isolated to the calling request.

## Consequences

- Ordinary client mistakes (reused `request_id`, duplicate targets, oversized
  snapshots) and cancelled deploys can no longer DoS a live `Ready` node.
- Pinned tests asserting stop-on-`PhaseConflict`, stop-on-`LimitExceeded`, and
  `Ready` bootstrap replay are updated to prove the coordinator and route remain
  live while integrity and `OutcomeUnknown` failures still stop.

## Checks

- `crates/riffdb-commit/src/audit_executor/actor_tests.rs::transient_unavailable_audit_append_keeps_coordinator_accepting`
- `crates/riffdb-commit/src/audit_executor/actor_tests.rs::invalid_audit_stops_readiness_while_phase_conflict_keeps_coordinator_accepting`
- `crates/riffdb-commit/src/command_execution.rs::only_proven_storage_unavailability_and_resource_limits_keep_the_coordinator_live`
- `crates/riffdb-server/src/lifecycle.rs::deployment_results_never_demote_or_stop_an_observed_active_catalog_unless_unknown`
- `crates/riffdb-runtime/tests/runtime.rs::duplicate_mutable_write_targets_fail_as_duplicate_target_not_integrity`
