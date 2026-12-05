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
  - ADR-0111 "Security", by replacing "Timing and cardinality inference remain subject to the existing stated policy boundary" with the closed property, channels and inferences of decisions 1 to 4, which also become RAP-007's "explicitly accepted bounded-filtering inference contract" (decision 12).
  - ADR-0111's protected replay sentence, by reading "disclose its cardinality" as the count, content or identity of hidden events, never the database's commit volume (decision 4(e)), and by charging its 1,024 ceiling with hidden candidates only (decision 5).
  - ADR-0174 decision 5, by charging a protected caller's hidden candidates to a separate hidden-work ceiling of MAX_QUERY_SCANNED_ROWS whose answer is decision 5's, in place of refusing the whole query.
supersedes: []
requirements: [RAP-006, RAP-007, RAP-008, RAP-011, RAP-013]
packages: [WP-1025, WP-1026, WP-1027]
obligations: []
# Each obligation below is declared by its package when its proof lands, as ADR-0424 and ADR-0425 do; the accepted text is unchanged.
# OBL-0427-1 (owner WP-1025, proof a_row_policy_defect_answers_its_request_and_keeps_the_database_ready): Through a real riffdbd, an injected policy integrity fault, plan defect and request defect on a query, a projected read, a replay, a consumer pull, a contextual hydration, an export page and a command each answer InternalDefect with an incident ID, health stays Ready, and the next request succeeds.
# OBL-0427-2 (owner WP-1025, proof only_authoritative_storage_corruption_fails_readiness): A stored record corrupted under test fixtures fails readiness with a typed corruption cause; every other error class of decision 8 leaves health Ready.
# OBL-0427-3 (owner WP-1025, proof a_missing_optional_field_reads_as_null_on_every_surface): A row stored before an optional field was added reads that field as null through a query, a projected read, a policy rule over it, an event payload, an export page and a command binding, with no error and no readiness change.
# OBL-0427-4 (owner WP-1026, proof public_surface_crates_cannot_reach_raw_storage_readers): The architecture test refuses any public-surface crate that depends on or names a raw storage reader.
# OBL-0427-5 (owner WP-1026, proof every_application_read_port_takes_a_policy_scoped_view): The architecture test refuses a service read, delivery or command-observation port whose data parameter is not a policy-scoped view.
# OBL-0427-6 (owner WP-1027, proof scripts/check-row-noninterference): The differential gate of decision 10, run by ./scripts/ci-all and ./scripts/release-poc, passes on fixed seeds within its runtime bound.
# OBL-0427-7 (owner WP-1027, proof every_public_operation_is_registered_with_the_noninterference_harness): Every gRPC method, MCP tool and CLI command appears in the harness inventory as a template or a closed-reason exemption.
# OBL-0427-8 (owner WP-1027, proof the_noninterference_harness_detects_every_recorded_leak): Against a test-fixtures daemon that reintroduces each recorded leak class one at a time, the gate fails within its fixed seeds.
# OBL-0427-10 (owner WP-1025, proof a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress): Through a real riffdbd, an index-order page, an aggregate, a live query and an unprotected caller over a scan with the hidden-work ceiling of hidden rows, and with ten times that, give decision 5's answers, identical across both populations.
# OBL-0427-9 (owner WP-1027, proof the_threat_model_page_lists_exactly_the_registered_inferences): The handbook page's channel and inference lists equal the harness registries.
review_triggers:
  - A hidden-work ceiling counts a visible candidate, or its answer carries rows found past the ceiling, a count, position or key.
  - A channel, accepted inference, canonicalisation or harness exemption is added, removed or widened.
  - A public read, delivery or command-observation path receives entity, event or index data other than through a policy-scoped view.
  - A policy, plan or request defect can change database readiness, or readiness fails for an error outside decision 8's corruption list.
  - A missing optional field is read other than through the shared normaliser.
  - The noninterference gate leaves ./scripts/ci-all or ./scripts/release-poc, its seeds become nondeterministic, or a public operation is added without a template or exemption.
---
# ADR-0427: Hidden Rows Change No Observable Answer

## Context

RAP-007 forbids a hidden row from affecting a released answer; ADR-0111, ADR-0424 and ADR-0425
apply it surface by surface. Every resolver in `riffdb-policy/src/row_policy.rs` returns `Option`,
and `None` reaches public unfiltered ports (`execute_query_page`, `QueryReadView`, `query_snapshot`,
`unrestricted` replay, the unprotected consumer lease), as two service architecture tests assert.
The row decision is copied three times (`allows_policy_record` in `storage_executor.rs` and
`riffdb-storage-redb/src/query.rs`, `policy_allows_row` in `application_export_adapter.rs`); the
shared `filter_authorized_rows` has no production caller. WP-1022's reviewers found eight leaks of
one class by hand: read-state bytes, count bounds, write-set bound and vector evidence,
delete-denied, partition width, a replay `observed_upper` naming a hidden event, and a missing read
binding or optional field failing readiness for the whole database.

SQL row-level security is off by default, skipped by owners and `BYPASSRLS`, keyed on session
variables, and leaks through non-`LEAKPROOF` functions, key checks and `LIMIT`/`COUNT`, on tables
only. RiffDB avoids most of that by construction; it lacks a stated property, one enforcement point,
and a gate that finds the next leak before a reviewer does. This record decides all three.

## Decision

1. **Property.** For a caller C (one capability at one revision), two reachable states are
   *C-equivalent* when C's visible rows, events and their contents are identical and they differ
   only in rows hidden from C: rows C's policy denies for the operation class in use (ADR-0424
   decision 1, ADR-0425 decision 1), rows of a protected entity C's grant does not name, and events
   whose anchor row is hidden or absent. A hidden relationship row that changes a policy decision
   changes the visible set, so those states are not equivalent. Hidden rows may differ in presence,
   count, size, values, key and index position (first, middle, last) and commit interleaving.
   **Every public operation by C against C-equivalent states gives identical observable answers**
   on every channel of decision 2, except as decision 4 lists. Anything else is a leak and a bug.
2. **Channels in scope.** (a) Result bytes: rows, fields, aggregates, counts, ranks, scores,
   snippets, statistics, explain and catalog output. (b) Error class, code, retryability,
   diagnostic, resource identity and every detail. (c) Bound answers: `ResourceLimit`,
   `bounded_progress`, has-more bits, reported work. (d) Positions and watermarks: event IDs and
   ordinals, `causing_event_id`, `observed_upper`, frontiers, staleness, history incarnation.
   (e) Cursors and tokens (queries, replay, leases, causation), byte-identical or opaque and
   unlinkable (decision 10 item 5). (f) Outcomes, persisted outcomes, idempotent replays, outcome
   lookups, and provenance, audit and commit summaries C may read. (g) Deliveries: replay and tail
   items, consumer leases, acknowledgements and status, contextual items, hydration and reactions,
   live snapshots, diffs, resets and closures, with their count and order. (h) Export pages and
   receipts. (i) Availability: C's stream closure and database readiness (decision 8). (j) Each
   one's rendering through gRPC, MCP text and structured content, CLI output and exit status, SDKs.
3. **Out of scope.** Wall-clock timing; resources visible only outside the API; surfaces held only
   under whole-database administrative authority (backup, operator metrics, V5 whole-application
   export, RAP-015); the contract itself, whose symbolic names RAP-013 governs.
4. **Accepted inferences (closed list).** (a) Command occupancy (ADR-0424 decision 7). (b) A
   cascade's hidden child count up to its declared maximum (ADR-0424 Amendment 5 item 3). (c) The
   selection inspection ceiling of 256 (ADR-0425 decision 3). (d) Hidden-work ceilings (decision
   5): replay and tail at 1,024 hidden candidates, projected admission at 100,000 candidates
   (ADR-0111 Amendment 1), and queries at `MAX_QUERY_SCANNED_ROWS` hidden candidates; each shows
   only "more hidden work than the ceiling here". (e) Commit volume: a released commit sequence, in
   a visible event's ID or C's own outcome, shows how many commits the database assigned before it.
   That is volume only, never content, entity or which rows; ADR-0111's "disclose its cardinality"
   means the count, content or identity of hidden events, not this. No page releases any other
   position, so `observed_upper` is the last released position. (f) Lifecycle state answered
   before authentication, `DeploymentRequired` included (ADR-0062 Amendments 1 and 2), which is
   database-wide and derived from no row. (g) Timing (decision 3).
5. **Hidden-work ceilings.** For a protected caller a scan charges candidates hidden from C to a
   hidden-work ceiling and nothing else; visible candidates keep today's bounds, which depend only
   on visible state. Reaching the hidden-work ceiling answers as follows, whatever the hidden
   population beyond it:
   - *Index-order pages* (named and ad hoc, replay, tail): a `bounded_progress` page holding the
     visible rows found before the ceiling and an opaque, capability-bound cursor resuming after
     it, as protected replay does today. ADR-0174's sort-complete pipelines cannot release a
     partial order, so they answer as aggregates do.
   - *Aggregates, counts and sort-complete pipelines:* no partial value can be released, so the
     query is refused with `ResourceLimit` naming the closed resource identity "hidden work
     ceiling", with no count, position or key.
   - *Live queries:* establishment is refused as for an aggregate; on re-evaluation the watch
     closes with that refusal before any further delivery (RAP-008).
   - *Projected queries* keep ADR-0111 Amendment 1's 100,000-candidate admission refusal; the scan
     ceiling does not apply to them.
   - *Unprotected callers* have no hidden rows; they keep ADR-0174 decision 5's whole-query
     `ResourceLimit` at `MAX_QUERY_SCANNED_ROWS`, unchanged.

   Protected replay today counts every examined route (`riffdb-storage-redb/src/consumer.rs`), so
   a `bounded_progress` page's visible count reveals the hidden count in its window; it moves to
   this rule. Physical work stays bounded by the ceiling plus the visible bounds.
6. **One chokepoint in the types.** `riffdb-policy` resolves one non-optional `RowAuthorityV1` per
   request from the capability and active bundle: `Policy(context)`, `Unprotected(proof)` built by
   the resolver only where the bundle declares no policy for the entity, or a typed refusal
   (`MissingReadBinding` is `AuthorizationDenied`). Every public read, delivery or
   command-observation port takes a `PolicyScopedView` (or the command snapshot's decider) whose
   only constructor takes a `RowAuthorityV1`; the `Option` resolvers, unfiltered port methods,
   `unrestricted` replay and `None =>` fallbacks are removed or made private to the crate that
   builds the view. The decision is one `riffdb-policy` function (lookups, evidence, three-way
   verdict) passed to storage as a decider, as ADR-0424 Amendment 1 item 4 does for commands; the
   three copies call it or go. Administrative reads keep their own authority type, unreachable from
   an application principal. Projected admission and the command decider already have this shape.
7. **Enforced by architecture tests.** Following
   `secret_reveal_call_sites_are_exactly_enumerated_across_the_workspace` (a workspace source walk
   with exact per-file counts) and the manifest checks in `riffdb-api-grpc`, `riffdb-service` and
   `riffdb-cli`: public-surface crates (`riffdb-api-grpc`, `riffdb-api-mcp`, `riffdb-mcp-stdio`,
   `riffdb-cli` outside offline retention, `riffdb-driver-host`, `riffdb-client-*`,
   `riffdb-service`) name no raw storage reader, raw reader types and the view constructor are
   called at exactly enumerated sites, and the two tests asserting a `None =>` fallback invert.
8. **Integrity is separate from availability.** A policy `Integrity` verdict, a plan or
   relationship-plan defect, a server-built request bound out of range (`RequestDefect`), an
   invalid continuation and any resolver error answer that one request `InternalDefect` with an
   incident ID, close only its stream, and never call `fail_authoritative_readiness`. Readiness's
   `Integrity` cause is raised only for authoritative storage corruption: a stored authoritative
   record (entity, index entry, chain head, commit record or capsule, journal frame, checkpoint,
   capability or outcome record) failing its checksum, envelope or canonical decode at a known
   version; a hash-chain or before-image mismatch (ADR-0418); a dangling authoritative reference
   (an index entry, route, locator or chain head whose record is absent in the same view); an
   engine-reported corruption or I/O failure on the authoritative file; and the existing emergency
   when no incident ID can be minted. `AuditUnavailable` and `CoordinatorFenced` are unchanged.
   Each readiness call site carries a typed `StorageCorruption` cause, enumerated by a test.
9. **One absent-field normaliser.** A field absent because the writer's schema predates it reads as
   null everywhere through one function beside `null_fill_for_writer` (`riffdb-query-ir`): query,
   projection, policy, event payload, export, commit transition, exact text and the runtime. Both
   `normalized_policy_record` copies and the catalog masks delegate to it. A field absent after
   normalisation is a plan defect (decision 8).
10. **The noninterference gate.** `scripts/check-row-noninterference` runs a public-boundary
    differential harness, `tests/row_noninterference/`, wired into `./scripts/ci-all` and so into
    `./scripts/release-poc`, the release gate:
    1. *Contracts.* A bounded generator emits contracts covering every rule form (field equality,
       fact membership, null checks, boolean constants, one relationship probe), indexes,
       selectors, cascades, anchored events, projections, text and vector productions and live
       queries, beside the `DocumentAccess`, Better Auth and MLflow fixtures.
    2. *Pairs.* Per seed, a base of visible rows and two databases on real riffdbd processes under
       group durability, written only through public commands by other principals; one adds
       hidden rows varying in count (0, 1, many, below each ceiling), size (1 byte to the row
       maximum), values (equal, adjacent, colliding sort keys), position, and interleaving with
       visible commits, during an open live query, tail or lease included.
    3. *Operations.* An inventory maps every public operation to a template generating valid
       requests for C: queries, live, projected, text and vector reads, replay, tail, consumers,
       contextual delivery and reactions, export, commands and idempotent retries, outcome lookup,
       catalog and explain. gRPC runs every case; MCP and CLI a fixed per-seed subset.
    4. *Oracle.* Canonicalised answers on every channel are equal, both databases stay ready, and
       neither answers `InternalDefect`. Ceiling cases place hidden populations at, just past and
       far past each decision 4 ceiling and require equal answers across them.
    5. *Canonicalisation (closed, each justified).* Request, operation and incident IDs are minted
       per request; timestamps are clock (decision 3); database ID, history incarnation and
       capability IDs differ per database and map by a pair-consistent bijection; commit sequences
       become their rank among released sequences (decision 4(e)), ordinals exact; an opaque
       cursor or token compares by length and by the answers of resuming it to exhaustion.
    6. *Determinism and cost.* `proptest` (1.11, already in five crates) on fixed seeds without
       failure persistence; a minimised counterexample's seed is committed as a regression case.
       At most 15 minutes in CI at `--test-threads 4`; `release-poc` runs a larger fixed seed set.
    7. *Registration.* `every_public_operation_is_registered_with_the_noninterference_harness`
       enumerates gRPC methods (proto inventory), MCP tools (operation registry) and CLI commands
       (clap tree); each is a template or a closed-reason exemption (no application rows;
       administrative authority), as `unanchored_event_policy_surface_inventory_is_exact` does.
    8. *Teeth.* A self-test runs the gate against a test-fixtures daemon reintroducing each
       recorded leak class in turn; the gate must fail each within its fixed seeds.
11. **Threat-model page.** `docs/security/ROW-SECURITY.md`, linked from `docs/SUMMARY.md` beside
    Compiled Row Policies, states the property, channels, accepted inferences and a short factual
    comparison with SQL row-level security. It lands with WP-1027; a test keeps its lists equal to
    the harness registries.
12. **SPEC.** At acceptance RAP-007 gains: "Hidden rows MUST NOT change any observable answer for a
    caller, as defined and enumerated in ADR-0427; the accepted inferences are exactly ADR-0427
    decision 4. A released commit sequence discloses database commit volume only, never hidden
    content or identity." New RAP-017: "A row-policy defect for one request MUST answer that
    request as an internal defect and MUST NOT change database readiness; only authoritative
    storage corruption fails readiness." New RAP-018: "A CI-wired, public-boundary differential
    noninterference gate MUST cover every public operation and MUST pass before release."

## Options considered

1. **Per-surface review (status quo):** eight leaks in one package, none found systematically, and
   every new surface starts unprotected. Rejected.
2. **Formal verification:** the property is two-safety over the whole server, transports and
   storage bounds included; no tool proves that here at proportionate cost, and a model proof
   misses the encoders that leaked. Rejected: types give the structure, the gate the evidence.
3. **Dynamic taint tracking:** catches value flows, not the implicit flows found here (bounds,
   counts, positions, readiness), and adds hot-path machinery. Rejected.
4. **Opaque per-caller positions:** hides commit volume but breaks ADR-0080's shared `after`
   position for tail and consumers, and C's own outcome still carries a sequence. Rejected.
5. **No ceiling on hidden work:** removes decision 4(d) but makes work scale with hidden
   population (ADR-0425 option 3). Rejected.

## Consequences

- One resolver and one view per request; leaks become failing CI cases, not review findings.
- A protected index-order query past the hidden-work ceiling now pages instead of failing.
- CI gains up to 15 minutes; the contract generator must track the grammar.
- Candidate leaks for WP-1027 to confirm RED first: an event ordinal or `causing_event_id`
  exposing a hidden event; `SubscribeToCommits`, `ListPendingOutboxDeliveries`,
  `GetProjectionStatus` and `DescribeEvent`, absent from the V4 deny list; live deliveries
  triggered by hidden commits; reported scanned-row work; replay's visible count at
  `bounded_progress`; and `map_authoritative` failing readiness on `InvalidContinuation`, already
  under test on rowpolicy-followups.
- Builds on WP-1022, WP-1023 and rowpolicy-followups (three-way verdict, read-binding refusals,
  replay and export readiness, the `observed_upper` ruling). Deferred: timing (decision 3).

## Standing design tests

- **Interface safety:** no request field, flag, MCP argument, SDK option, configuration or contract
  construct is added. Expressibility is removed: no internal caller obtains rows without an
  authority, and no `None` path remains. No caller chooses canonicalisation, exemptions or ceilings.
- **Scale:** the view adds no per-row work; hidden work per request is capped by fixed ceilings;
  the gate is CI-only on fixed seeds. No state outside a partition, no principal cache.

## Checks

WP-1025 proves decisions 5, 8 and 9 through a real riffdbd under group durability, RED first;
WP-1026 adds decision 7's tests; WP-1027 adds the gate, registration, self-test and page test.
