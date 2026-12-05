# ADR-0062: Generic Deployment-Required Capability Administration

- **Status:** Accepted
- **Date:** 2026-07-30
- **Decision owners:** RiffDB maintainers
- **Related requirements:** `MCP-010`, `MCP-011`, `MCP-030`, `MCP-041`,
  `MCP-046`, `SEC-001`, `SEC-002`, `SEC-003`
- **Related work packages:** `WP-130`, `WP-140`, `WP-150`, `WP-185`
- **Amends:** ADR-0007, ADR-0009, ADR-0032, ADR-0034, ADR-0043, ADR-0044

## Context

A newly initialized generic RiffDB database has an authenticated bootstrap owner
but no active application contract. ADR-0007 therefore places it in
`DeploymentRequired` and admits authenticated health and contract-management
operations while withholding application commands, entity access, and other
ready-only operations.

The source installation helper must not select or deploy an example application
on the operator's behalf. It must be possible to leave the database in this
empty-catalog state and create a distinct, attributable agent identity that can
validate, inspect, and deploy the agent's first application contract. Reusing
the bootstrap owner's credential would collapse operator and agent provenance.
Deploying LegalSpend, TicketDesk, or any other bundled example merely to unlock
normal capability administration would make generic installation depend on an
unrelated application.

The existing capability-administration path already authenticates through the
normal credential entry point, authorizes against current capability facts,
records durable service audit, and applies transitions only through the commit
coordinator. The missing behavior is the server lifecycle admission of that
path before the first active contract.

The human maintainer explicitly accepted this decision in the current Codex
session on 2026-07-30.

## Decision

`DeploymentRequired` admits authenticated normal `CreateCapability`,
`RevokeCapability`, `DiscoverCommandTools`, and `DiscoverResources` operations in
addition to the authenticated operations already accepted by ADR-0007:

- `Health`;
- contract validation;
- command explanation;
- contract deployment; and
- active-contract discovery.

This is an additive lifecycle admission decision only. Capability creation and
revocation continue to use the same API-neutral application service, current
deny-by-default policy evaluation, transaction-current capability verification,
ordered durable administration audit, idempotency and uncertainty behavior, and
commit-coordinator transition used in `Ready`.

Command and resource discovery continue to use the shared, authenticated,
policy-filtered application-service operations. With no active contract, their
catalog fence is `NoActiveContract`: fixed control-plane tools and resources may
be returned according to current capability policy, while the dynamic
application-command collection is empty. MCP must use these operations for
`tools/list`, `resources/list`, and `resources/templates/list`; it does not
synthesize an unfiltered pre-deployment registry.

The exception does not admit command execution, query execution, entity reads,
commit or provenance reads, projections, outbox operations, statistics, offline
maintenance, or any storage access. MCP, gRPC, CLI, and SDK callers receive no
alternate path and no transport gains direct policy, coordinator, or storage
authority.

Bootstrap remains the sole principal-less mutation and the sole operation that
may create durable service-audit records without a principal. Normal capability
administration in `DeploymentRequired` requires an authenticated current
capability carrying the exact authority required by existing policy:

- ordinary `CreateCapability` and `RevokeCapability` remain constrained by the
  complete subset rules;
- `AdministerCapabilities` retains its existing same-database and
  same-environment administrative semantics; and
- revocation, expiry, audience, database, environment, tenant, partition,
  approval, and output obligations continue to fail closed.

Before an active catalog exists, a requested explicit partition scope cannot be
proved against contract metadata and therefore continues to fail closed. A
generic pre-deployment agent capability uses global tenant scope, all
partitions, and only the contract and health permissions needed to author and
deploy the first application. Application-specific authority is created or
bound only after that application contract is active.

### Amendment 1: maintenance before deployment is refused for its cause (accepted 2026-12-04; exact text accepted in session at 53e64dcd3)

This record withholds offline maintenance in `DeploymentRequired` but names no
answer, and the route answers the absent admission as the retryable
`StorageUnavailable`. `riffdb backup create` on a database that was just
bootstrapped and has no contract therefore tells the operator to retry, and no
retry succeeds until a contract is deployed. The same answer reaches
`backup restore`, `backup retire`, `storage scrub` and `backup operation`.

1. **Typed refusal.** In `DeploymentRequired` every offline-maintenance RPC
   (create, restore, archive restore, retire, scrub, and operation status) is
   refused before any receipt, read or authorization with the non-retryable
   `ContractMismatch` (`FailedPrecondition`): the database has no active
   contract. Deploy one, then repeat the request. Nothing is written.
2. **Unchanged.** The `DeploymentRequired` allowlist above is unchanged:
   offline maintenance stays withheld. Maintenance contention, drain, cutover
   and storage failures on a `Ready` database keep `StorageUnavailable`. An
   empty or corrupt target keeps the recovery restore path of ADR-0050.
3. **Restore into a bootstrapped database.** An operator who bootstrapped a
   fresh server and wants a backup restored into it deploys any contract first,
   or restores into an empty target through recovery mode. The documentation
   says so.
4. **Proof.** A process test against a just-bootstrapped daemon: each
   maintenance RPC answers `ContractMismatch`, writes no receipt, and the same
   create succeeds after the first contract deploys.

Options considered: admitting backup create before deployment (a backup of
only the bootstrap capability) reverses the rejected alternative below that
keeps maintenance out of the closed pre-deployment lifecycle; a new public
error kind or operator remedy reaches every SDK for one lifecycle state.

### Amendment 2: a contract mismatch with no active contract (accepted 2026-12-05; exact text accepted in session at eb105875a)

Amendment 1 refuses maintenance in `DeploymentRequired` with `ContractMismatch`,
but that error requires the active contract version the caller must refresh
to: `ContractMismatchDetails.active_contract_version` is a `uint64` that every
decoder refuses as zero, and the domain detail is a nonzero `ContractVersion`.
A database with no active contract has no version to name, and inventing one
would mislead the caller.

1. **Optional version.** `ContractMismatchDetails.active_contract_version`
   becomes `optional uint64`, and the domain detail an
   `Option<ContractVersion>`. Absent means the database has no active contract;
   present keeps today's meaning. A present zero is still refused on decode.
2. **Use.** Only Amendment 1's refusal sends it absent. Every existing
   `ContractMismatch` keeps its version.
3. **Clients.** The Rust, TypeScript and Python SDKs, MCP and the CLI decode
   the absent version and render "no active contract; deploy one". Pre-1.0
   this is a wire break for an old decoder that receives the new refusal,
   named in the release notes.
4. **Proof.** Amendment 1 decision 4's process test asserts the absent version;
   wire round-trip tests cover present, absent and refused zero.

Options considered: a sentinel version invents a value; a new error kind or
operator remedy reaches every SDK as well and leaves `ContractMismatch`
meaning only a stale caller.

### Amendment 3: the no-contract answer follows authentication (accepted 2026-12-05; exact text accepted in session at f8baf9f61)

Amendment 1 places its refusal before any receipt, read or authorization but
not relative to authentication, and the route answers before authenticating:
a request with no credential, or with one the database never issued, learns
that the database has no active contract.

1. **Authenticate first.** An offline-maintenance RPC in `DeploymentRequired`
   authenticates its caller first. A request with no credential, or with a
   credential the database cannot authenticate, receives `UNAUTHENTICATED` as
   any other request does and learns nothing about the contract. Only an
   authenticated caller receives Amendment 1's `ContractMismatch` with no
   active contract version, still before any receipt, read or authorization.
2. **Unchanged.** Amendment 1's other decisions and Amendment 2 are
   unchanged. Neither answer writes anything.
3. **Proof.** Amendment 1 decision 4's process test,
   `create_backup_of_a_bootstrapped_database_without_a_contract_is_never_retryable`,
   sends `CreateOfflineBackup` with no credential and with a credential the
   database never issued and requires `UNAUTHENTICATED` for both, requires the
   bootstrap operator's `ContractMismatch` with no active contract version,
   and finds no receipt for any of them.

Options considered: answering before authentication tells an anonymous caller
the database's lifecycle state, which no other pre-deployment answer reveals.

## Consequences

- Source installation can leave the database generic and empty while producing
  separate operator and application-author identities.
- The database correctly reports `NotReady` until an application contract is
  active even though its authenticated control plane is usable.
- Agent provenance no longer needs to reuse the bootstrap owner identity.
- The exact `DeploymentRequired` allowlist grows by four operations and must
  remain exhaustively tested.
- Installation does not grant wildcard command, entity, or query access to an
  undeclared future application.

## Rejected Alternatives

- **Auto-deploy a bundled example.** This makes generic installation
  application-specific and misrepresents the empty-database lifecycle.
- **Reuse the bootstrap owner token for an agent.** This loses distinct actor
  attribution and gives the agent broad administrative authority.
- **Permit all authenticated administration or discovery-adjacent operations.** Statistics,
  maintenance, application reads, and other ready-only surfaces are unnecessary
  and would weaken the closed lifecycle.
- **Add a second bootstrap mutation.** This would violate the singleton
  principal-less bootstrap and audit exception.
- **Give MCP direct capability or storage access.** This violates the shared
  application-service and policy boundary.

## Compatibility

This decision adds no public RPC, MCP method, protocol field, source-language
construct, IR encoding, durable record, storage key, or migration. Existing
credentials and databases are compatible. It changes only authenticated server
lifecycle routing for four existing operations.

## Security

Every newly admitted request is authenticated and reauthorized against current
policy. Existing subset or administrator checks, transaction-current
verification, durable auditing, redaction, bounds, and coordinator ownership
remain mandatory. The server keeps an exhaustive closed allowlist so unknown or
new operations remain denied in `DeploymentRequired`.

## Testing

- Exhaustively compare every `ServiceOperationV1` against the exact
  `DeploymentRequired` allowlist.
- Prove the allowlist remains closed both after startup into
  `DeploymentRequired` and immediately after successful bootstrap.
- Run the source-bootstrap smoke test against a database with no active
  contract; create a distinct generic MCP developer capability through gRPC and
  confirm the server remains `NotReady`.
- Confirm generated MCP visibility for that capability contains only health and
  contract authoring/deployment tools, with no dynamic application command.
- Preserve capability create/revoke authorization, idempotency, uncertainty,
  audit, and coordinator tests at the shared service boundary.

## Requirements and Work Packages

- **Requirements:** `MCP-010`, `MCP-011`, `MCP-030`, `MCP-041`, `MCP-046`,
  `SEC-001`, `SEC-002`, `SEC-003`
- **Defines or amends:** `WP-130`, `WP-140`, `WP-150`, `WP-185`
- **Final evidence:** generic source-bootstrap smoke and MCP authorization
  conformance
