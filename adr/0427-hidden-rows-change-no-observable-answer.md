---
adr: "0427"
title: Hidden Rows Change No Observable Answer
status: proposed
tier: guarantee
date: 2026-12-05
accepted: null
acceptance: null
# Cites accepted text that may sit on unmerged branches: ADR-0424 Amendments 3 to 7 (WP-1022),
# the ADR-0116 and ADR-0080 amendments (rowpolicy-followups), ADR-0391 Amendment 1
# (auth-before-readiness). Its packages depend on WP-1022, WP-1023 and those branches landing.
requires: [ADR-0111, ADR-0116, ADR-0424, ADR-0425, ADR-0080, ADR-0174, ADR-0062, ADR-0391]
amends:
  - ADR-0111 "Security", by replacing "Timing and cardinality inference remain subject to the existing stated policy boundary" with decisions 1 to 6.
  - ADR-0116 "Hidden-event checkpoint and replay semantics", by reading "never receives a hidden event ID, sequence, or gap" as no hidden ID or sequence and no gap beyond commit volume (decision 5(d)), and by charging its candidate ceiling with hidden candidates only (decision 6).
  - ADR-0174 decision 1, decision 5 and "Security", by charging a protected caller's hidden candidates and their provider work to the hidden-work ceiling, answered by decision 6, in place of refusing the whole query, and by excepting decision 6's answer from "Unauthorized rows affect no count, overflow detail".
  - ADR-0425 decisions 3 and 8, by charging inspected hidden candidates as hidden work (decision 6), not to the 4,096 read targets or other command budgets.
  - ADR-0424 decision 8 and the ADR-0080 causation-token amendment item 3, by releasing a stored outcome only to the capability that committed it (decision 8).
supersedes: []
requirements: [RAP-006, RAP-007, RAP-008, RAP-011, RAP-013]
packages: [WP-1025]
obligations: []
# Each obligation below is declared by WP-1025 when its proof lands, as ADR-0424 and ADR-0425 do; the accepted text is unchanged.
# OBL-0427-1 (owner WP-1025, proof a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress): Through a real riffdbd, a cursor-paged query, an aggregate, a sort-complete pipeline, a live query and an unprotected caller over a range holding the ceiling of hidden rows, and ten times it, give decision 6's answers, identical across both populations.
# OBL-0427-2 (owner WP-1025, proof hidden_candidates_charge_no_visible_bound): Through a real riffdbd, a selection, replay, tail, vector inspection and a query under a grant's max_scan_rows give the same answer with 0 and with ceiling minus 1 hidden candidates.
# OBL-0427-3 (owner WP-1025, proof a_protected_scan_over_an_unaligned_index_warns_with_a_span): Compiler snapshot plus semantic assertion: a protected range, ordered query or selector over an index not led by a discriminating key warns at the binding's span naming the policy and the leaf; an aligned one does not.
# OBL-0427-4 (owner WP-1025, proof a_sibling_capability_cannot_obtain_another_capabilitys_outcome): Through a real riffdbd, the committing capability replays its outcome; a sibling capability of the same principal retrying the key gets IdempotencyKeyReuse with nothing committed, and its outcome lookup and recovery find nothing.
# OBL-0427-5 (owner WP-1025, proof a_released_position_names_no_hidden_event): Through a real riffdbd, event ordinals, causing_event_id, observed_upper, CommitToken and ProjectionFrontier values released to C are equal, up to commit-sequence rank, with and without hidden events in the same and neighbouring commits.
review_triggers:
  - A channel, hidden class or accepted inference is added, removed or widened, or a hidden-work ceiling answer carries rows past the ceiling, a count, position or key.
  - A hidden candidate is charged to a bound a visible answer depends on, or bounded_progress is answered by a query whose public result carries no resumable cursor.
  - The alignment lint is removed, made an error or silenced by a contract construct, or the discriminating-key definition changes.
  - A stored outcome is released to any capability but the one that committed it.
---
# ADR-0427: Hidden Rows Change No Observable Answer

## Context

RAP-007 forbids a hidden row from affecting a released answer, and ADR-0111, ADR-0424 and
ADR-0425 apply it surface by surface. WP-1022's reviewers found eight leaks of one class, each by
hand: read-state bytes, count bounds, write-set bound and vector evidence, delete-denied, partition
width, a replay `observed_upper` naming a hidden event, and a missing read binding or optional field
failing readiness. No record states which observations are in scope, which inferences are accepted,
or how bounded work over hidden rows may answer, so each fix argued its own boundary. SQL row-level
security is off by default, skipped by owners and `BYPASSRLS`, keyed on session variables, and leaks
through non-`LEAKPROOF` functions, key checks, `LIMIT` and `COUNT`, on tables only; RiffDB avoids
most of that by construction but has no stated property. This record states it, and ADR-0428 makes
it structural and tested.

## Decision

1. **Property.** For a caller C (one capability at one revision), two reachable states are
   *C-equivalent* when everything C may observe is identical and they differ only in what is
   hidden from C (decision 2). For **every sequence of public operations** by C, C-equivalent
   states give observable answers on every channel of decision 3 that are identical except for the
   commit sequences they carry, which keep their relative order (decision 5(d)), and except as
   decision 5 lists. Anything else is a leak and a bug.
2. **Hidden from C.** Rows outside C's tenant and partition scope; rows of an entity C has no
   permission for; rows of a protected entity C's grant does not name; rows C's policy denies for
   the operation class in use (ADR-0424 decision 1, ADR-0425 decision 1); fields of visible rows
   outside the fields C may read; events whose anchor row is hidden or absent, and unanchored
   events for a protected consumer (ADR-0116). Data derived from hidden rows (aggregates,
   projections, index, corpus and provider statistics, vector evidence) is hidden to the extent it
   depends on them. A hidden relationship row that changes a policy decision changes what C may
   observe, so those states are not equivalent. Hidden rows may differ in presence, count, size,
   values, key and index position (first, middle, last) and commit interleaving.
3. **Channels in scope.** (a) Result bytes: rows, fields, aggregates, counts, ranks, scores,
   snippets, statistics, explain and catalog output. (b) Error class, code, retryability,
   diagnostic, resource identity and every detail. (c) Bound answers: `ResourceLimit`,
   `bounded_progress`, has-more bits, reported work. (d) Positions and watermarks: event IDs and
   ordinals, `causing_event_id`, `observed_upper`, frontiers, heads, lag, `CommitToken`,
   `ProjectionFrontier`, staleness, history incarnation. (e) Cursors and tokens, byte-identical or
   opaque and unlinkable. (f) Outcomes, persisted outcomes, idempotent replays, outcome lookups,
   and provenance, audit and commit summaries C may read. (g) Deliveries: replay and tail items,
   consumer leases, acknowledgements and status, contextual items, hydration and reactions, live
   snapshots, diffs, resets and closures, with their count and order. (h) Export pages and receipts.
   (i) Availability: C's stream closure and database readiness. (j) Each one's rendering through
   gRPC, MCP text, structured content, resources and notifications, CLI output and exit status, and
   SDK values.
4. **Out of scope.** Surfaces held only under whole-database administrative authority (backup,
   operator metrics, V5 whole-application export, RAP-015; ADR-0428 names each RPC) and the contract
   itself, whose symbolic names RAP-013 governs. Lifecycle state is answered only after
   authentication (ADR-0062 Amendment 3, ADR-0391 Amendment 1) and derives from no row.
5. **Accepted inferences (closed list).**
   - (a) Command occupancy (ADR-0424 decision 7).
   - (b) A cascade's hidden child count up to its declared maximum (ADR-0424 Amendment 5 item 3).
   - (c) Hidden-work ceilings (decision 6): whether a scanned range holds at least the ceiling of
     hidden candidates between visible ones. Where the caller chooses range bounds, it learns that
     threshold and the hidden candidates' position relative to visible rows, and can bisect toward
     the index keys of hidden rows in ranges holding at least the ceiling of them; never a field,
     an exact count, or a key in a sparser range.
   - (d) Commit volume: a released commit position (an event ID, C's own outcome, a frontier, head,
     lag figure, `CommitToken` or `ProjectionFrontier`) shows how many commits the database
     assigned before it. Volume only, never content, entity or which rows; ADR-0116's "gap" and the
     handbook's "disclose its cardinality" mean the count, content or identity of hidden events,
     not this. No page releases any other position: `observed_upper` is the last released position
     (ADR-0116 amendment). Projection rebuild progress counts and
     `PROJECTED_DEGRADED_REASON_MAINTENANCE_BACKLOG` detail are withheld from protected callers.
   - (e) Timing: latency, wakeup timing and throughput.
   - (f) Concurrency: read-set conflict retries and their typed exhaustion, and load backpressure
     answers, which hidden writers can provoke. ADR-0428's gate checks quiescent states and
     deterministic interleavings and does not compare these outcomes.
6. **Hidden-work ceilings.** A protected caller's scan charges each candidate hidden from C, and
   the provider and inspection work it causes, to a fixed server-owned hidden-work ceiling and to
   nothing else; visible candidates keep today's bounds, which depend only on what C may observe.
   The ceilings are 1,024 for replay and tail, 256 for selection (ADR-0425), 100,000 for projected
   admission (ADR-0111 Amendment 1), vector inspection's existing inspected-target bound, and
   `MAX_QUERY_SCANNED_ROWS` for queries, including ADR-0174 candidate sources. A grant's
   `max_scan_rows` counts visible candidates only. Reaching a ceiling answers, identically however
   many hidden candidates lie beyond it:
   - *A query whose public result carries a resumable cursor* (named or ad hoc cursor pages,
     replay, tail): a distinct typed `bounded_progress` result holding the visible rows found before
     the ceiling and an opaque capability-bound cursor resuming after it.
   - *Anything else* (aggregates, counts, ADR-0174 sort-complete pipelines, unpaged queries,
     selection, vector inspection): no partial answer exists, so the request is refused with
     `ResourceLimit` naming the closed resource "hidden work ceiling", with no count, position or
     key. Projected admission keeps its existing refusal.
   - *Live queries:* establishment is refused as for an aggregate; a re-evaluation closes the
     watch with that refusal before further delivery (RAP-008).
   - *Unprotected callers* have no hidden rows and keep today's answers, including ADR-0174
     decision 5's whole-query `ResourceLimit`.
7. **Policy-aligned index lint.** For a policy P on entity E and the rule of an operation class, a
   field f of E is a *discriminating key* when every disjunctive leaf of that rule able to allow a
   row requires f to equal `principal.id`, or to equal or be a member of one `principal.fact`. A
   leaf that is `true`, a constant comparison or a relationship probe constrains no field this way,
   so a rule containing one has no discriminating key. An index is *aligned* with P when its key,
   directly after E's partition fields, begins with a discriminating key. The compiler warns, with a
   source-span diagnostic naming the policy and the leaf that prevents alignment, when a protected
   range or ordered query, or a selector, uses an index not aligned with its rule. An aligned scan's
   candidates share the one discriminator value its request names: naming C's own value scans no
   other principal's rows, and naming another's scans only rows hidden from C, to which 5(c)
   applies. The lint is a warning, never an error, and no construct silences it.
8. **Outcome scope.** A stored outcome is released, by replay, `GetOutcome` or `RecoverOutcome`,
   only to the capability ID that committed it, as the ADR-0080 amendment binds causation tokens. A
   sibling capability of the same principal presenting the same key is answered
   `IdempotencyKeyReuse`, commits nothing and learns nothing; ADR-0080 amendment item 3's re-pulled
   reaction gets that answer instead of a replay, and still never commits twice. Other principals
   execute fresh under their own policy, as today.
9. **Threat-model page.** `docs/security/ROW-SECURITY.md`, linked from `docs/SUMMARY.md` beside
   Compiled Row Policies, states the property, the hidden classes, the channels, the accepted
   inferences including the bisection of 5(c) and the alignment advice of decision 7, and a short
   factual comparison with SQL row-level security. It lands with WP-1025; ADR-0428's gate keeps its
   lists equal to the harness registries.
10. **SPEC.** At acceptance RAP-007's command clause "no command discloses a hidden row's field
    values, version, or count" becomes "no command discloses a hidden row's field values or
    version, or a count of hidden rows beyond a cascade's declared maximum", and RAP-007 gains:
    "Hidden rows MUST NOT change any observable answer for a caller, as defined in ADR-0427; the
    accepted inferences are exactly ADR-0427 decision 5. A released commit position discloses
    database commit volume only, never hidden content or identity." RAP-006 gains: "Hidden work is
    charged only to the fixed hidden-work ceilings of ADR-0427 decision 6."

## Options considered

1. **Per-surface review (status quo):** eight leaks in one package, each arguing its own boundary.
   Rejected.
2. **Opaque per-caller positions:** hides commit volume but breaks ADR-0080's shared `after`
   position for tail and consumers, and C's own outcome still carries a sequence. Rejected.
3. **No ceiling on hidden work:** removes 5(c) but makes work scale with hidden population
   (ADR-0425 option 3). Rejected.
4. **Refuse past the ceiling for every query:** keeps ADR-0174's refusal but turns a protected
   caller's cursor page into a dead end wherever other principals' rows are dense. Rejected for
   cursor-paged results; kept where no partial answer exists.
5. **Make the alignment lint an error:** would forbid public-visibility and grant-based policies,
   which have no discriminating key. Rejected; the inference is documented instead.
6. **Principal-scoped outcomes (ADR-0424 decision 8 as accepted):** lets a sibling capability read
   an outcome its own grant might not cover. Rejected for capability scope (decision 8).

## Consequences

- A protected cursor-paged query past the ceiling now pages instead of failing; SDKs, MCP and the
  CLI render the new typed result.
- A sibling capability, or a reissued capability after revocation, cannot recover an uncertain
  outcome of another capability; it gets `IdempotencyKeyReuse`. The outcome record gains the
  committing capability ID, a durable format change made with no upgrade path before 1.0.
- Candidate leaks, owned by WP-1025, each confirmed RED or refuted first: an event ordinal or
  `causing_event_id` exposing a hidden event; `SubscribeCommits`, `ListPendingOutboxDeliveries`,
  `GetProjectionStatus` and `Stats`, which today's row-policy deny list omits (ADR-0428 classifies
  them);
  consumer status counting hidden events; a visible cascade delete's outcome, provenance, events
  or changelog naming hidden children; live deliveries triggered by hidden commits; reported
  scanned-row work; replay counting visible routes toward its ceiling, so a `bounded_progress`
  page's visible count reveals a hidden count; and `map_authoritative` failing readiness on
  `InvalidContinuation`, already under test on rowpolicy-followups.
- Deferred: a RiffQL binding of a query's discriminating prefix to the principal, which would remove
  5(c) for aligned queries.

## Standing design tests

- **Interface safety:** the public change is one typed `bounded_progress` query result and one
  compiler warning; neither lets a caller or author choose a ceiling, skip policy, or silence the
  lint. Outcome scope narrows what a capability can obtain. No request field, flag, MCP argument,
  SDK option or configuration is added.
- **Scale:** hidden work per request is capped by fixed ceilings and never grows with hidden
  population; no state outside a partition, no principal-specific cache.

## Checks

WP-1025 writes each proof first and runs it RED on main under production durability
(`CoordinatorDurability::Group`): OBL-0427-1, 2, 4 and 5 through a real riffdbd in `tests/grpc/`,
OBL-0427-3 in `crates/riffdb-contract-compiler/tests/` with a source-span snapshot. ADR-0428's gate
then checks the whole property.
