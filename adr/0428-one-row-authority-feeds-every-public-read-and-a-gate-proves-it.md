---
adr: "0428"
title: One Row Authority Feeds Every Public Read And A Gate Proves It
status: accepted
tier: guarantee
date: 2026-12-05
accepted: "2026-12-05"
acceptance: 'maintainer, in session, 2026-12-05: exact text accepted as it stands at 74b94d8ac, including its amendment of ADR-0040'
# Its packages depend on WP-1026 (ADR-0427), WP-1022, WP-1023, rowpolicy-followups and
# auth-before-readiness landing; it cites their accepted text as accepted.
requires: [ADR-0427, ADR-0429, ADR-0111, ADR-0116, ADR-0424, ADR-0425, ADR-0174, ADR-0418, ADR-0040, ADR-0080, ADR-0062, ADR-0391]
amends:
  - ADR-0040, by refusing SubscribeCommits, ListPendingOutboxDeliveries and Stats to a capability carrying a row-policy grant on gRPC and MCP alike, a pre-1.0 breaking change named in the release notes (decision 4).
supersedes: []
requirements: [RAP-006, RAP-007, RAP-008, RAP-011]
packages: [WP-1027, WP-1028]
obligations:
  - id: OBL-0428-1
    package: WP-1027
    proof: public_surface_crates_cannot_reach_raw_storage_readers
    says: 'The architecture test refuses a public-surface crate that depends on or names a raw reader, and enumerates every raw-reader and view-constructor call site exactly.'
  - id: OBL-0428-2
    package: WP-1027
    proof: every_application_read_port_takes_a_policy_scoped_view
    says: 'The architecture test refuses a service or riffdb-server read, delivery or command-observation port whose data parameter is not a policy-scoped view.'
  - id: OBL-0428-3
    package: WP-1027
    proof: the_row_policy_decision_has_one_definition
    says: 'The architecture test finds one row-decision function and none of allows_policy_record or policy_allows_row.'
  - id: OBL-0428-4
    package: WP-1027
    proof: every_service_operation_has_one_row_policy_class
    says: 'The authorizer''s exhaustive classification has no default arm and equals decision 4''s table.'
  - id: OBL-0428-5
    package: WP-1027
    proof: a_row_policy_defect_answers_its_request_and_keeps_the_database_ready
    says: 'Through a real riffdbd, an injected policy integrity fault, plan defect and request defect on a query, projected read, replay, consumer pull, contextual hydration, export page and command each answer InternalDefect with an incident ID; health stays Ready and the next request succeeds.'
  - id: OBL-0428-6
    package: WP-1027
    proof: only_authoritative_storage_corruption_fails_readiness
    says: 'Through a real riffdbd restarted over a record corrupted on disk, readiness fails with a typed corruption cause; an invalid continuation answers InvalidArgument and every other decision 5 class leaves health Ready.'
  - id: OBL-0428-7
    package: WP-1027
    proof: a_missing_optional_field_reads_as_null_on_every_surface
    says: 'Through a real riffdbd, a row stored before an optional field was added reads it as null through a query, projected read, policy rule, event payload, export page and command binding.'
# WP-1028 declares its obligations below when its proofs land, as ADR-0424 and ADR-0425 do; the accepted text is unchanged.
# OBL-0428-8 (owner WP-1028, proof scripts/check-row-noninterference): The gate of decision 7, run by ./scripts/ci-all and ./scripts/release-poc, passes on fixed seeds within its runtime bound.
# OBL-0428-9 (owner WP-1028, proof every_public_operation_is_registered_with_the_noninterference_harness): Every gRPC method, MCP tool, resource and notification, CLI command, SDK call and stream kind is a template or a closed-reason exemption.
# OBL-0428-10 (owner WP-1028, proof the_noninterference_harness_detects_every_recorded_leak_class): scripts/check-row-noninterference --self-test fails the gate against each committed leak class in turn.
# OBL-0428-11 (owner WP-1028, proof the_threat_model_page_lists_exactly_the_registered_inferences): docs/security/ROW-SECURITY.md's hidden classes, channels and inferences equal the harness registries.
review_triggers:
  - A public read, delivery or command-observation path, riffdb-server adapters included, receives entity, event or index data other than through a policy-scoped view, or a raw reader trait becomes public.
  - A service operation changes row-policy class, or the classification gains a default arm.
  - A policy, plan or request defect can change database readiness, or readiness fails for an error outside decision 5's corruption list.
  - A missing optional field is read other than through the shared normaliser.
  - A canonicalisation, exemption or leak class is added, removed or widened; the gate leaves ci-all or release-poc; its seeds become nondeterministic; or a public operation lacks a template or exemption.
---
# ADR-0428: One Row Authority Feeds Every Public Read And A Gate Proves It

## Context

ADR-0427 states the property; nothing in the code makes it structural. Every resolver in
`riffdb-policy/src/row_policy.rs` returns `Option`, and `None` reaches public unfiltered ports
(`execute_query_page`, `QueryReadView` methods taking `Option` policy, `query_snapshot`,
`AuthoritativeEventReplayRequest::unrestricted`, the unprotected consumer lease); two
`riffdb-service` architecture tests assert those fallbacks. The row decision is copied three times
(`allows_policy_record` in `riffdb-query-executor/src/storage_executor.rs` and
`riffdb-storage-redb/src/query.rs`, `policy_allows_row` in
`riffdb-server/src/application_export_adapter.rs`); `filter_authorized_rows` has no production
caller. Queries, live, projected, text and vector reads, replay, consumers, contextual hydration and
export each filter on their own. `map_authoritative`, export resolver errors, outcome recovery and
`port_driver.rs::fail_integrity` fail readiness for defects of one request, and two
`normalized_policy_record` copies null-fill only point and scan paths. The only inference test
(`tests/row_policy_inference.rs`) exercises the unused helper, not a public surface.

## Decision

1. **One authority per entity.** `riffdb-policy` resolves, for every entity a request's plan reads,
   one non-optional `RowAuthorityV1` from the capability and the active bundle: `Policy(context)`;
   `Unprotected(proof)`, which the resolver alone builds where the bundle declares no policy for
   that entity; or a typed refusal (`MissingReadBinding` is `AuthorizationDenied`). No resolver
   returns `Option`. Administrative whole-database reads keep a separate authority type that no
   application principal's operation can obtain.
2. **Policy-scoped views.** Every public read, delivery or command-observation port, in
   `riffdb-service` and in `riffdb-server`'s adapters, takes a `PolicyScopedView` (or the command
   snapshot's decider) whose only constructor takes the plan's authorities and a
   `ViewConstructionToken`, a zero-sized type whose constructor is `pub(crate)` in `riffdb-policy`
   and which the resolver alone returns. The `Option` resolvers, unfiltered port methods,
   `unrestricted` replay and `None =>` fallbacks are removed; raw reader traits become `pub(crate)`
   or sealed in the crates that build views, and each raw reader method takes a
   `&ViewConstructionToken`, so neither a view nor a raw read can be built without one. Projected
   admission and ADR-0424 Amendment 1's command decider already have this shape.
3. **One decision.** The row decision (lookups, evidence, three-way verdict) is one `riffdb-policy`
   function, passed to storage as a decider; storage reads evidence and evaluates no expression of
   its own. The three copies are deleted.
4. **Exhaustive operation classes.** The authorizer classifies every `ServiceOperationV1` variant
   by name in one match with no default arm:
   - *Policy-scoped* (decisions 1 to 3): `ExecuteCommand`, `ResolveCommandOutcome` and
     `RecoverCommandOutcome` (lineage-scoped, ADR-0429), `ExecuteQuery`, `ExecuteProjectedQuery`,
     `WatchNamedQuery`, `InspectVectorState`, `ReplayEvents`, `TailEvents`, `ConsumeEventStream`,
     `AcknowledgeEventStream`, `NegativeAcknowledgeEventStream`, `SeekEventStreamConsumer`,
     `RetireEventStreamConsumer`, `GetEventStreamConsumerStatus`, `ConsumeContextualSubscription`,
     `AcknowledgeContextualSubscription`, `NegativeAcknowledgeContextualSubscription`,
     `GetContextualSubscriptionStatus`, `ExecuteContextualReaction`, `AbandonSaga`,
     `StartApplicationReimport`, `ApplyApplicationReimportPage`, `GetApplicationReimport`,
     `CancelApplicationReimport`, and `GetProjectionStatus` (ADR-0427 decision 5(d)).
   - *By bound scope:* `StartApplicationExport`, `GetApplicationExportPage`, `GetApplicationExport`
     and `CancelApplicationExport` are policy-scoped for a principal-filtered export and
     administrative for a V5 whole-application export, by the scope its receipt binds (RAP-015).
   - *Refused to a capability carrying a row-policy grant:* `GetEntity`, `ScanIndex`,
     `QueryProjection`, `GetCommit`, `ScanCommits`, `TraceProvenance`, `GetReactiveWakeup` (as
     today), and `SubscribeToCommits`, `ListPendingOutboxDeliveries` and `GetStatistics`, whose
     answers count or name every commit and delivery. The last three are new refusals on gRPC
     (`SubscribeCommits`, `ListPendingOutboxDeliveries`, `Stats`) and MCP alike, amending ADR-0040:
     a pre-1.0 breaking change for such callers, named in the release notes.
   - *Administrative* (whole-database authority, outside ADR-0427): `DeployContract`,
     `DeployQueryModule`, `DeployReactiveModule`, `ApplyContractMigration`, `CreateCapability`,
     `RevokeCapability`, `StartApplicationInstallation`, `GetApplicationInstallation`,
     `RegisterFollower`, `RetireFollower`, `FenceReplicationPrimary`, `StreamChangelog`,
     `PromoteFollower`, `AcknowledgePromotionReceiptLoss`, `GetClusterStatus`, `ChangeCluster`.
   - *No application rows:* `ValidateContract`, `ExplainCommand`, `GetActiveContract`,
     `GetContractVersion`, `GetHealth`, `DiscoverCommandTools`, `DiscoverResources`,
     `DescribeContract`, `CheckQuery`, `ExplainQuery`, `DescribeEvent` (by event name).

   The offline maintenance routes outside the enum (backup create, restore, archive restore,
   retire, scrub and operation status) are administrative, as are contract-migration controls.
5. **Integrity is separate from availability.** A policy `Integrity` verdict, a plan or
   relationship-plan defect, a server-built request bound out of range (`RequestDefect`) and any
   resolver error answer that one request `InternalDefect` with an incident ID, close only its
   stream, and never call `fail_authoritative_readiness`. A caller-supplied invalid continuation
   answers `InvalidArgument`. Transient I/O is not corruption: it answers the retryable
   `StorageUnavailable`. An absent anchor row is ordinary absence (ADR-0427 decision 2). A consumer
   whose next event's policy yields `Integrity` answers `InternalDefect` on each attempt and does
   not advance; failing closed on that event, rather than skipping it, is intended. Readiness's
   `Integrity` cause is raised only for authoritative storage corruption:
   - a stored authoritative record (entity, index entry, chain head, commit record or capsule,
     journal frame, checkpoint, capability or outcome record) failing its checksum, envelope or
     canonical decode at a version the binary reads; bytes from a request, cursor, cache or derived
     projection that fail to decode are not corruption;
   - a hash-chain or before-image mismatch (ADR-0418);
   - a dangling authoritative reference: an index entry, route, locator or chain head whose record
     is absent in the same view;
   - a corruption the storage engine reports on the authoritative file;
   - the existing emergency when no incident ID can be minted.

   When one request meets both, corruption takes precedence: readiness fails and the request
   answers `InternalDefect`. The `AuditUnavailable` and `CoordinatorFenced` causes are unchanged.
   Each `Integrity` readiness call site carries a typed `StorageCorruption` cause, enumerated by a
   test; readiness causes accepted elsewhere (ADR-0009, ADR-0033) are unchanged.
6. **One absent-field normaliser.** A field absent because the writer's schema predates it reads as
   null everywhere through one function beside `null_fill_for_writer` (`riffdb-query-ir`): query,
   projection, policy, event payload, export, commit transition, exact text and the runtime. Both
   `normalized_policy_record` copies and the catalog masks delegate to it. A field absent after
   normalisation is a plan defect (decision 5).
7. **The noninterference gate.** `scripts/check-row-noninterference` runs the public-boundary
   differential harness `tests/row_noninterference/`, from `./scripts/ci-all` and so from
   `./scripts/release-poc`, the release gate.
   1. *Contracts.* A bounded generator emits contracts covering every rule form, indexes (aligned
      and not), selectors, cascades, anchored and unanchored events, projections, text and vector
      productions and live queries, beside the `DocumentAccess`, Better Auth and MLflow fixtures.
   2. *Pairs.* Per seed, two databases on real riffdbd processes under group durability, each
      with a test-fixtures clock and UUIDv7 source seeded identically and advanced only by the
      harness, written only through public commands by other principals and by sibling
      capabilities of C's principal, with keys disjoint from and equal to C's. They differ in
      hidden rows by count (0, 1, many, near each ceiling), size (1 byte to the row maximum),
      values (equal, adjacent, colliding sort keys), position, and interleaving with visible
      commits, during an open live query, tail or lease included; pairs where both sides hold
      different hidden rows are generated too. Sibling-capability writes are identical in both
      databases. Explicit quiescence hooks settle projections, outbox and consumers before
      comparison; no sleeps.
   3. *Operations.* Every public operation has a template generating valid requests for C. Each
      runs over gRPC, MCP (tools, resources and notifications), the CLI and the SDK driver at least
      once per CI run; gRPC runs every case.
   4. *Oracle.* Canonicalised answers on every ADR-0427 channel are equal, both databases stay
      ready, and neither answers `InternalDefect`. Ceiling cases compare populations that, for the
      requests the case issues, place every ceiling-th hidden candidate counted from each resume
      point between the same pair of visible rows, and require equal answers; other pairs are not
      compared (ADR-0427 decision 5(c)). Lag and staleness are compared after quiescence, where the
      harness clock makes time lag zero and positions compare by rank. Conflict retries and
      backpressure (ADR-0427 decision 5(f)) are not compared.
   5. *Canonicalisation (closed, each justified).* Request, operation and incident IDs are minted
      per request; times come from the deterministic clock; IDs that differ between the databases
      map by a bijection built from the setup log, and any unmapped ID fails the case; a token
      registry decodes `CommitToken` and `ProjectionFrontier`, whose commit positions, like event
      sequences, become their rank among released positions (ADR-0427 decision 5(d)), event ranks
      exact; an opaque cursor compares by length and by the answers of resuming it to exhaustion.
   6. *Ceilings and cost.* CI runs with test-fixtures ceilings lowered so populations reach them
      cheaply; `release-poc` also runs the real ceilings. The workspace's existing `proptest`
      runs on fixed seeds without failure persistence; a minimised counterexample's seed is
      committed as a regression case. CI takes at most 15 minutes at `--test-threads 4`.
   7. *Registration.* `every_public_operation_is_registered_with_the_noninterference_harness`
      enumerates gRPC methods (proto inventory), MCP tools, resources and notifications (operation
      registry), CLI commands (clap tree), SDK calls and stream kinds; each is a template or an
      exemption naming decision 4's administrative or no-rows class.
   8. *Teeth.* `tests/row_noninterference/leak_classes.toml` records each leak class found, the
      eight of WP-1022 first. `scripts/check-row-noninterference --self-test`, run by `ci-all`
      after the gate, starts a daemon whose leak injectors exist only under `test-fixtures`,
      reintroduces each class in turn, and must see the gate fail within its fixed seeds;
      `./scripts/check-shipped-binary-features` proves no release build contains an injector.
8. **SPEC.** At acceptance a new RAP-017 reads: "A capability carrying a row-policy grant MUST be
   refused every operation ADR-0428 decision 4 lists as refused; a row-policy defect for one
   request MUST answer that request as an internal defect and MUST NOT change database readiness;
   only authoritative storage corruption fails readiness." A new RAP-018 reads: "A CI-wired,
   public-boundary differential noninterference gate MUST cover every public operation and MUST
   pass before release."

## Options considered

1. **Per-surface review (status quo):** found eight leaks by hand in one package. Rejected.
2. **Formal verification:** the property is two-safety over the whole server, transports and
   storage bounds included; no tool proves that here at proportionate cost, and a model proof
   misses the encoders that leaked. Rejected: types give the structure, the gate the evidence.
3. **Dynamic taint tracking:** catches value flows, not the implicit flows found here (bounds,
   counts, positions, readiness), and adds hot-path machinery. Rejected.
4. **A source walk alone for the chokepoint:** a renamed reader escapes a string check. Rejected
   in favour of visibility (`pub(crate)`, sealed traits) with the walk as a second line.

## Consequences

- One authority per entity read and one view per request; unprotected contracts pay a resolver call.
- Leaks become failing CI cases; a new public operation cannot ship without a template.
- CI gains up to 15 minutes; the contract generator must track the grammar.
- A consumer can stall on a defective event until an operator repairs it; that is the fail-closed
  answer.

## Standing design tests

- **Interface safety:** no request field, flag, MCP argument, SDK option, configuration or contract
  construct is added. Expressibility is removed: no internal caller obtains rows without an
  authority and no `None` path remains. No caller chooses canonicalisation, exemptions or ceilings.
- **Scale:** the view adds no per-row work beyond today's decisions; the gate is CI-only and bounded
  by fixed seeds and ceilings. No state outside a partition, no principal cache.

## Checks

WP-1027 writes OBL-0428-5 to 7 first and runs them RED through a real riffdbd under group
durability; OBL-0428-1 to 4 are architecture tests in `crates/riffdb-service/tests/` and
`crates/riffdb-policy/tests/`. WP-1028 adds the gate, its registration and self-test, and the page
test, and wires `scripts/check-row-noninterference` into `ci-all`.
