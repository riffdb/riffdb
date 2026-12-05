---
adr: "0427"
title: Hidden Rows Change No Observable Answer
status: proposed
tier: guarantee
date: 2026-12-05
accepted: null
acceptance: null
requires: [ADR-0111, ADR-0424, ADR-0425, ADR-0080, ADR-0174, ADR-0062, ADR-0418]
amends:
  - ADR-0111 "Security", by replacing "Timing and cardinality inference remain subject to the existing stated policy boundary" with the closed property, channels and inferences of decisions 1 to 4, which also become RAP-007's "explicitly accepted bounded-filtering inference contract" (decision 11).
supersedes: []
requirements: [RAP-006, RAP-007, RAP-008, RAP-011, RAP-013]
packages: [WP-1025, WP-1026, WP-1027]
obligations: []
# Each obligation below is declared by its package when its proof lands, as ADR-0424 and ADR-0425 do; the accepted text is unchanged.
# OBL-0427-1 (owner WP-1025, proof a_row_policy_defect_answers_its_request_and_keeps_the_database_ready): Through a real riffdbd, an injected policy integrity fault, plan defect and request defect on a query, a projected read, a replay, a consumer pull, a contextual hydration, an export page and a command each answer InternalDefect with an incident ID, health stays Ready, and the next request succeeds.
# OBL-0427-2 (owner WP-1025, proof only_authoritative_storage_corruption_fails_readiness): A stored record corrupted under test fixtures fails readiness with a typed corruption cause; every other error class of decision 7 leaves health Ready.
# OBL-0427-3 (owner WP-1025, proof a_missing_optional_field_reads_as_null_on_every_surface): A row stored before an optional field was added reads that field as null through a query, a projected read, a policy rule over it, an event payload, an export page and a command binding, with no error and no readiness change.
# OBL-0427-4 (owner WP-1026, proof public_surface_crates_cannot_reach_raw_storage_readers): The architecture test refuses any public-surface crate that depends on or names a raw storage reader.
# OBL-0427-5 (owner WP-1026, proof every_application_read_port_takes_a_policy_scoped_view): The architecture test refuses a service read, delivery or command-observation port whose data parameter is not a policy-scoped view.
# OBL-0427-6 (owner WP-1027, proof scripts/check-row-noninterference): The differential gate of decision 9, run by ./scripts/ci-all and ./scripts/release-poc, passes on fixed seeds within its runtime bound.
# OBL-0427-7 (owner WP-1027, proof every_public_operation_is_registered_with_the_noninterference_harness): Every gRPC method, MCP tool and CLI command appears in the harness inventory as a template or a closed-reason exemption.
# OBL-0427-8 (owner WP-1027, proof the_noninterference_harness_detects_every_recorded_leak): Against a test-fixtures daemon that reintroduces each recorded leak class one at a time, the gate fails within its fixed seeds.
# OBL-0427-9 (owner WP-1027, proof the_threat_model_page_lists_exactly_the_registered_inferences): The handbook page's channel and inference lists equal the harness registries.
review_triggers:
  - A channel, accepted inference, canonicalisation or harness exemption is added, removed or widened.
  - A public read, delivery or command-observation path receives entity, event or index data other than through a policy-scoped view.
  - A policy, plan or request defect can change database readiness, or readiness fails for an error outside decision 7's corruption list.
  - A missing optional field is read other than through the shared normaliser.
  - The noninterference gate leaves ./scripts/ci-all or ./scripts/release-poc, its seeds become nondeterministic, or a public operation is added without a template or exemption.
---
# ADR-0427: Hidden Rows Change No Observable Answer

## Context

RAP-007 forbids a hidden row from affecting any released answer, and ADR-0111, ADR-0424 and
ADR-0425 apply that surface by surface. Each surface resolves an optional policy context and
filters on its own: every resolver in `riffdb-policy/src/row_policy.rs` returns `Option`, and
`None` reaches public unfiltered ports (`execute_query_page`, `QueryReadView` methods taking
`Option` policy, `query_snapshot`, `AuthoritativeEventReplayRequest::unrestricted`, the unprotected
consumer lease). The row decision is copied three times (`allows_policy_record` in
`riffdb-query-executor/src/storage_executor.rs` and `riffdb-storage-redb/src/query.rs`,
`policy_allows_row` in `riffdb-server/src/application_export_adapter.rs`); the shared
`filter_authorized_rows` has no production caller. Two service architecture tests assert the
fallback exists. In WP-1022 alone reviewers found eight leaks of one class, each by hand: the
read-state byte budget, the count bounds, the write-set bound and vector evidence, delete-denied,
partition width, a protected replay's `observed_upper` naming a hidden event, and a missing read
binding or missing optional field failing readiness for the whole database. The only inference test
(`tests/row_policy_inference.rs`) exercises the unused helper, not a public surface.

SQL row-level security is off by default, skipped by owners and `BYPASSRLS`, keyed on session
variables, and leaks through non-`LEAKPROOF` functions, key checks and `LIMIT`/`COUNT`, on tables
only. RiffDB avoids most of that by construction; it lacks a stated property, one enforcement point,
and a gate that finds the next leak before a reviewer does. This record decides all three.

## Decision

1. **Property.** For a caller C (one capability at one revision), two reachable database states are
   *C-equivalent* when C's visible rows, events and their contents are identical and they differ
   only in rows hidden from C: rows C's selected policy denies for the operation class in use
   (ADR-0424 decision 1, ADR-0425 decision 1), rows of a protected entity C's grant does not name,
   and events whose anchor row is hidden or absent (ADR-0111 Amendment 1). A hidden relationship
   row that changes a policy decision changes the visible set, so its states are not equivalent;
   one that changes no decision is hidden. Hidden rows may differ in presence, count, size, field
   values, key and index position (first, middle, last) and commit interleaving. **Every public
   operation by C against C-equivalent states gives identical observable answers** on every
   channel of decision 2, except as decision 4 lists. Anything else is a leak and a bug.
2. **Channels in scope.** (a) Result bytes: rows, fields, aggregates, counts, ranks, scores,
   snippets, statistics, explain and catalog output. (b) Error class, code, retryability,
   diagnostic, resource identity and every detail field. (c) Bound and limit answers:
   `ResourceLimit`, `bounded_progress`, truncation and has-more bits, reported work. (d) Positions
   and watermarks: event IDs and ordinals, `causing_event_id`, `observed_upper`, frontiers,
   staleness, history incarnation. (e) Cursors and tokens: query and replay cursors, leases,
   causation tokens; each is byte-identical or opaque and unlinkable (decision 9 item 5).
   (f) Command outcomes, persisted outcomes, idempotent replays, outcome lookups, and provenance,
   audit and commit summaries C may read. (g) Deliveries: replay and tail items, consumer leases,
   acknowledgements and status, contextual items and hydration, reactions, live-query snapshots,
   diffs, resets and closures, and their count and order. (h) Export pages and receipts.
   (i) Availability: C's own stream or connection closure and database readiness (decision 7).
   (j) The rendering of each through gRPC, MCP text and structured content, CLI stdout, stderr and
   exit status, and SDK values.
3. **Out of scope.** Wall-clock timing of any answer or delivery; resources visible only outside
   the API; surfaces held only under whole-database administrative authority (backup, operator
   metrics, whole-application export under Capability V5, RAP-015); the contract itself, whose
   symbolic names RAP-013 already governs.
4. **Accepted inferences (closed list).** (a) Command occupancy (ADR-0424 decision 7). (b) A
   cascade's hidden child count up to its declared maximum (ADR-0424 Amendment 5 item 3).
   (c) The indexed-selection inspection ceiling of 256 (ADR-0425 decision 3). (d) Fixed
   physical-work ceilings, each answering a closed disposition with no count, position or key, and
   identical for every hidden population at or beyond the ceiling: protected replay and tail
   `bounded_progress` at 1,024 candidates (ADR-0111), projected candidate admission at 100,000
   (ADR-0111 Amendment 1), and the query scan ceiling `MAX_QUERY_SCANNED_ROWS` (ADR-0174
   decision 5). (e) Commit cadence: a released commit sequence, in a visible event's ID or C's own
   outcome, shows how many commits the database assigned before it; no page releases any other
   position, so `observed_upper` is the last released position (the rowpolicy-followups ruling).
   (f) Lifecycle state that precedes authentication, `DeploymentRequired` included (ADR-0062
   Amendments 1 and 2): it is database-wide and derives from no row. (g) Timing (decision 3).
5. **One chokepoint in the types.** `riffdb-policy` resolves one non-optional `RowAuthorityV1`
   per request from the capability and the active bundle: `Policy(context)` for protected
   entities, `Unprotected(proof)` only where the bundle declares no policy for the entity (the
   proof is built by the resolver from the bundle, never by a caller), or a typed refusal
   (`MissingReadBinding` is `AuthorizationDenied`). Every public read, delivery or
   command-observation port takes a `PolicyScopedView` (or the existing command snapshot's
   decider) whose only constructor takes a `RowAuthorityV1`; the `Option` resolvers, the
   unfiltered port methods, `unrestricted` replay, and `None =>` fallbacks are removed or become
   private to the crate that builds the view. The decision itself is one function in
   `riffdb-policy` (lookups, evidence, three-way verdict) passed to storage as a decider, as
   ADR-0424 Amendment 1 item 4 does for commands; the three copies above call it or are deleted.
   Administrative whole-database reads keep their own authority type and are not reachable from an
   application principal's operation. Nothing new is invented: the projected admission proof
   (`AuthorizedProjectedRowAdmissionV1`) and command decider already have this shape.
6. **Enforced by architecture tests.** Following
   `secret_reveal_call_sites_are_exactly_enumerated_across_the_workspace` (a workspace source walk
   with exact per-file counts) and the manifest checks in `riffdb-api-grpc`, `riffdb-service` and
   `riffdb-cli`: public-surface crates (`riffdb-api-grpc`, `riffdb-api-mcp`, `riffdb-mcp-stdio`,
   `riffdb-cli` outside offline retention, `riffdb-driver-host`, `riffdb-client-*`,
   `riffdb-service`) name no raw storage reader, and each raw reader type and the view constructor
   are called at an exactly enumerated set of sites. The two tests that assert a `None =>` fallback
   are inverted.
7. **Integrity is separate from availability.** A policy verdict of `Integrity`, a plan or
   relationship-plan defect, a request bound the server built out of range (`RequestDefect`), an
   invalid continuation, and any resolver error answer that one request `InternalDefect` with an
   incident ID, close only that request's stream, and never call `fail_authoritative_readiness`.
   Readiness's `Integrity` cause is raised only for authoritative storage corruption: a stored
   authoritative record (entity, index entry, chain head, commit record or capsule, journal frame,
   checkpoint, capability or outcome record) that fails its checksum, envelope or canonical decode
   at a known version; a hash-chain or before-image mismatch (ADR-0418); a dangling authoritative
   reference (an index entry, route, locator or chain head whose record is absent in the same
   view); a corruption or I/O failure the storage engine reports on the authoritative file; and the
   existing emergency when no incident ID can be minted. `AuditUnavailable` and `CoordinatorFenced`
   are unchanged. Each readiness call site carries a typed `StorageCorruption` cause and the
   architecture test enumerates the sites.
8. **One absent-field normaliser.** A field absent from a stored row because the writer's schema
   predates it reads as null everywhere through one function beside `null_fill_for_writer`
   (`riffdb-query-ir`): query, projection, policy evaluation, event payload, export, commit
   transition, exact text and the runtime. The two `normalized_policy_record` copies and the
   catalog masks delegate to it. A field absent after normalisation is a plan defect (decision 7).
9. **The noninterference gate.** `scripts/check-row-noninterference` runs a public-boundary
   differential harness, `tests/row_noninterference/`, wired into `./scripts/ci-all` (and so into
   `./scripts/release-poc`, the release gate):
   1. *Contracts.* A bounded generator emits contracts with row policies covering every rule form
      (field equality, fact membership, null checks, boolean constants, one relationship probe),
      indexes, selectors, cascades with maxima, anchored events, projections, text and vector
      productions and live queries, beside the fixed `DocumentAccess`, Better Auth and MLflow
      fixtures.
   2. *Pairs.* For caller C, one seed builds a base of visible rows and two databases on real
      riffdbd processes under group durability, written only through public commands by other
      principals: one adds hidden rows, varying count (0, 1, many, below each decision 4(d)
      ceiling), size (1 byte to the row maximum), values (equal, adjacent and colliding sort
      keys), position and interleaving with visible commits, during an open live query, tail or
      lease included.
   3. *Operations.* An inventory maps every public operation to a template that generates
      valid requests for C (queries, live queries, projected, text and vector reads, replay, tail,
      consumers, contextual delivery and reactions, export, commands and idempotent retries,
      outcome lookup, catalog and explain). Each runs over gRPC on every case and over MCP and the
      CLI on a fixed per-seed subset.
   4. *Oracle.* Canonicalised answers on every channel of decision 2 must be equal, both databases
      must stay ready, and neither may answer `InternalDefect`. Ceiling cases place hidden
      populations at, just past and far past each decision 4(c) and 4(d) ceiling and require equal
      answers across them.
   5. *Canonicalisation (closed, each justified).* Request and operation IDs and incident IDs are
      minted per request, not from rows; timestamps are clock (decision 3); database ID, history
      incarnation and capability IDs differ per database and are mapped by a pair-consistent
      bijection; commit sequences become their rank among released sequences (decision 4(e)),
      ordinals kept exact; an opaque cursor or token is compared by length and by the canonical
      answers of resuming it to exhaustion. Adding an entry needs this record's review.
   6. *Determinism and cost.* `proptest` (1.11, already in five crates) runs on fixed seeds without
      failure persistence; a minimised counterexample's seed is committed as a regression case. CI
      takes at most 15 minutes at `--test-threads 4`; `release-poc` runs a larger fixed seed set.
   7. *Registration.* `every_public_operation_is_registered_with_the_noninterference_harness`
      enumerates gRPC methods from the proto inventory, MCP tools from the operation registry and
      CLI commands from the clap tree, and requires each to be a template or an exemption with a
      closed reason (no application rows; administrative authority), as
      `unanchored_event_policy_surface_inventory_is_exact` does for `ServiceOperationV1::ALL`.
   8. *Teeth.* A self-test runs the gate against a test-fixtures daemon that reintroduces each
      recorded leak class one at a time; the gate must fail each within its fixed seeds.
10. **Threat-model page.** `docs/security/ROW-SECURITY.md`, linked from `docs/SUMMARY.md` beside
    Compiled Row Policies, states the property, the channels, the accepted inferences and a short
    factual comparison with SQL row-level security. It lands with WP-1027; a test keeps its lists
    equal to the harness registries.
11. **SPEC.** At acceptance, RAP-007 gains: "Hidden rows MUST NOT change any observable answer for
    a caller, as defined and enumerated in ADR-0427; the accepted inferences are exactly ADR-0427
    decision 4." A new RAP-017 reads: "A row-policy defect for one request MUST answer that
    request as an internal defect and MUST NOT change database readiness; only authoritative
    storage corruption fails readiness." A new RAP-018 reads: "A CI-wired, public-boundary
    differential noninterference gate MUST cover every public operation and MUST pass before
    release."

## Options considered

1. **Per-surface review only (status quo):** eight leaks in one package, none found by a
   systematic check, and every new surface starts unprotected. Rejected.
2. **Formal verification of the service:** the property is two-safety over the whole server,
   including storage bounds and transports; no tool proves that for this codebase at a cost
   proportional to the benefit, and a proof of a model would not cover the encoders that leaked.
   Rejected; the type chokepoint gives the structural half, the gate the empirical half.
3. **Dynamic taint tracking of hidden values:** catches value flows but not the leaks found here,
   which are implicit flows through bounds, counts, positions and readiness; it also adds runtime
   machinery to the hot path. Rejected.
4. **Opaque per-caller positions instead of accepting commit cadence:** hides cadence but breaks
   the shared `after` position of ADR-0080, tail and consumers, and C's own outcome still carries a
   sequence. Rejected; cadence is accepted in decision 4(e) and is a human decision in review.
5. **Charge hidden rows against no physical-work ceiling:** removes decision 4(d) but makes work
   scale with hidden population (ADR-0425 option 3). Rejected.

## Consequences

- One resolver and one view per request; unprotected contracts pay a resolver call and nothing else.
- Leaks become failing CI cases instead of review findings; new public operations cannot ship
  without a template.
- CI gains up to 15 minutes; the harness owns a contract generator that must track the grammar.
- Candidate leaks for WP-1027 to confirm RED first, from reading main: an event ordinal or
  `causing_event_id` exposing a hidden event of the same or causing commit; `SubscribeToCommits`,
  `ListPendingOutboxDeliveries`, `GetProjectionStatus` and `DescribeEvent`, which the V4 deny list
  omits; live-query deliveries triggered by hidden commits; reported scanned-row work; and
  `map_authoritative` failing readiness on `InvalidContinuation`.
- Deferred: timing and whole-database administrative surfaces (decision 3).

## Standing design tests

- **Interface safety:** no request field, flag, MCP argument, SDK option, configuration or contract
  construct is added. The change removes expressibility: no internal caller can obtain rows without
  an authority, and no `None` path remains to forget. No caller can choose canonicalisation,
  exemptions or ceilings.
- **Scale:** the view adds no per-row work beyond today's decisions; the gate is CI-only and
  bounded by fixed seeds and existing ceilings. No state outside a partition, no principal cache.

## Checks

WP-1025 proves decisions 7 and 8 through a real riffdbd under group durability, RED first; WP-1026
adds decision 6's architecture tests; WP-1027 adds the gate, registration, self-test and page test.
