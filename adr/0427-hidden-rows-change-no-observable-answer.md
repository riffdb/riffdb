---
adr: "0427"
title: Hidden Rows Change No Observable Answer
status: accepted
tier: guarantee
date: 2026-12-05
accepted: "2026-12-05"
acceptance: 'maintainer, in session, 2026-12-05: exact text accepted as it stands at 74b94d8ac; Amendments 1 and 2 accepted in session, 2026-12-07 ("Approve exact amendment"); Amendment 3 accepted in session, 2026-12-09 ("yes") and its revised text accepted in session, 2026-12-09 ("i accept"); its exceptions sentence accepted in session, 2026-12-09 ("yes")'
# Cites accepted text that may sit on unmerged branches: ADR-0424 Amendments 3 to 7 (WP-1022),
# the ADR-0116 and ADR-0080 amendments (rowpolicy-followups), ADR-0391 Amendment 1
# (auth-before-readiness). WP-1026 depends on WP-1022, WP-1023 and those branches landing.
requires: [ADR-0111, ADR-0116, ADR-0424, ADR-0425, ADR-0080, ADR-0086, ADR-0174, ADR-0062, ADR-0391, ADR-0004, ADR-0339, ADR-0217]
amends:
  - ADR-0111 "Security", by replacing "Timing and cardinality inference remain subject to the existing stated policy boundary" with decisions 1 to 7.
  - ADR-0116 "Hidden-event checkpoint and replay semantics", by reading "never receives a hidden event ID, sequence, or gap" as no hidden event position and no gap beyond commit volume (decisions 5(d) and 6), by charging its candidate ceiling with hidden candidates only, and by letting a bounded-progress result carry the visible items found before the ceiling in place of "with no visible item" (decision 7).
  - ADR-0174 decision 1, decision 5 and "Security", by charging a protected caller's hidden candidates and their provider work to the hidden-work ceiling, answered by decision 7, and by excepting decision 7's answer from "Unauthorized rows affect no count, overflow detail".
  - ADR-0425 decisions 3 and 8, by counting only hidden candidates toward the 256 inspection ceiling and charging them as hidden work, not to the 4,096 read targets or other command budgets (decision 7).
  - ADR-0425 decisions 4 and 5 and ADR-0427 decision 7, as stated in Amendment 2 for protected indexed selection.
  - ADR-0086 decision 7, by withholding ProjectionBuilding and ProjectionRebuilding progress from a protected caller and answering its ProjectionDegraded reason MAINTENANCE_BACKLOG as APPLY_LAG_SLO (decision 5(d)).
  - ADR-0217, as stated in Amendment 1 for principal-filtered exports governed by row policy.
supersedes: []
requirements: [RAP-004, RAP-006, RAP-007, RAP-008, RAP-011, RAP-013]
packages: [WP-1026]
obligations:
  - id: OBL-0427-1
    package: WP-1026
    proof: a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress
    says: 'Through a real riffdbd, a cursor-paged query, an aggregate, a sort-complete pipeline, a live query and an unprotected caller over populations that place every ceiling-th hidden candidate, counted from each resume point, between the same pair of visible rows give decision 7''s answers, identical across both populations, including a mapping that reaches the ceiling inside one commit.'
  - id: OBL-0427-2
    package: WP-1026
    proof: hidden_candidates_charge_no_visible_bound
    says: 'Through a real riffdbd, a selection, replay, tail, consumer and contextual pull, export page, text search, vector inspection and a query under a grant''s max_scan_rows give the same answer with 0 and with ceiling - 1 hidden candidates.'
  - id: OBL-0427-3
    package: WP-1026
    proof: bounded_progress_renders_on_every_transport
    says: 'The bounded_progress query result renders, resumes and ends identically through gRPC, MCP, the CLI and each SDK.'
  - id: OBL-0427-4
    package: WP-1026
    proof: a_protected_scan_over_an_unaligned_index_warns_with_a_span
    says: 'Compiler snapshot plus semantic assertion: an unaligned protected range, ordered query or selector warns at the binding''s span naming the policy and disjunct, compilation succeeds, the bundle bytes and identity equal those without the warning, and the CLI exits 0.'
  - id: OBL-0427-5
    package: WP-1026
    proof: a_released_position_names_no_hidden_event
    says: 'Through a real riffdbd, event positions, causing_event_id, cursors, observed_upper, CommitToken and ProjectionFrontier released to C are equal, up to commit-sequence rank, with and without hidden events in the same and neighbouring commits, and an after position resumes at the same visible event.'
  - id: OBL-0427-6
    package: WP-1026
    proof: projection_progress_and_backlog_are_withheld_from_a_protected_caller
    says: 'Through a real riffdbd, a protected caller sees no rebuild or build progress counts and APPLY_LAG_SLO for a maintenance backlog; an unprotected caller sees both unchanged.'
  - id: OBL-0427-7
    package: WP-1026
    proof: a_cursor_page_cut_by_dependent_hidden_work_resumes_at_its_root_row
    says: 'Through a real riffdbd, a cursor-paged query whose dependent point step or expansion reaches the hidden-work ceiling answers bounded_progress holding the root rows before the first incomplete one, resumes at that root row and completes, gives identical answers for hidden populations that place the ceiling-th candidate in the same root row''s reads, and refuses with ResourceLimit when one root row''s dependent reads alone reach the ceiling (Amendment 3).'
review_triggers:
  - A channel, hidden class or accepted inference is added, removed or widened, or a hidden-work ceiling answer carries rows past the ceiling, a count, position or key.
  - A hidden candidate is charged to a bound a visible answer depends on, or bounded_progress is answered by a query whose public result carries no resumable cursor.
  - A released event position, causing_event_id or cursor names a stored ordinal instead of C's rank.
  - The alignment lint is removed, made an error, silenced by a contract construct, or changes bundle bytes, identity or exit status; or the discriminating-key definition changes.
---
# ADR-0427: Hidden Rows Change No Observable Answer

## Context

RAP-007 forbids a hidden row from affecting a released answer, and ADR-0111, ADR-0424 and
ADR-0425 apply it surface by surface. WP-1022's reviewers found eight leaks of one class, each by
hand: read-state bytes, count bounds, write-set bound and vector evidence, delete-denied, partition
width, a replay `observed_upper` naming a hidden event, and a missing read binding or optional field
failing readiness. No record states which observations are in scope, which inferences are accepted,
or how bounded work over hidden rows may answer. SQL row-level security is off by default, skipped
by owners and `BYPASSRLS`, keyed on session variables, and leaks through non-`LEAKPROOF` functions,
key checks, `LIMIT` and `COUNT`, on tables only; RiffDB avoids most of that by construction but has
no stated property. This record states it; ADR-0428 makes it structural and tested, and ADR-0429
scopes stored outcomes.

## Decision

1. **Property.** For a caller C (one capability at one revision), two *C-equivalent executions*
   run the same sequence of public operations by C, interleaved the same way with commits by
   others, from initial states that differ only in what is hidden from C (decision 2), with
   commits by others that differ only in hidden rows. For **every sequence of public operations**,
   C-equivalent executions give C answers on every channel of decision 3 that are identical except
   for the commit sequences they carry, which keep their relative order (decision 5(d)), and
   except as decision 5 lists. Anything else is a leak and a bug.
2. **Hidden from C.** Rows outside C's tenant and partition scope; rows of an entity C has no
   permission for; rows of a protected entity C's grant does not name; rows C's policy denies for
   the operation class in use (ADR-0424 decision 1, ADR-0425 decision 1); fields of visible rows
   outside the fields C may read; events whose anchor row is hidden or absent, and unanchored
   events for a protected consumer (ADR-0116). Data derived from hidden rows (aggregates,
   projections, index, corpus and provider statistics, vector evidence) is hidden to the extent it
   depends on them. A hidden relationship row that changes a policy decision changes what C may
   observe, so those executions are not equivalent. Hidden rows may differ in presence, count,
   size, values, key and index position (first, middle, last) and commit interleaving.
3. **Channels in scope.** (a) Result bytes: rows, fields, aggregates, counts, ranks, scores,
   snippets, statistics, explain and catalog output. (b) Error class, code, retryability,
   diagnostic, resource identity and every detail. (c) Bound answers: `ResourceLimit`,
   `bounded_progress`, has-more bits, reported work. (d) Positions and watermarks: event positions,
   `causing_event_id`, `observed_upper`, frontiers, heads, lag, `CommitToken`,
   `ProjectionFrontier`, staleness, build and rebuild progress, history incarnation. (e) Cursors and
   tokens, byte-identical or opaque and unlinkable. (f) Outcomes, persisted outcomes, idempotent
   replays, outcome lookups, and provenance, audit and commit summaries C may read. (g) Deliveries:
   replay and tail items, consumer leases, acknowledgements and status, contextual items,
   hydration and reactions, live snapshots, diffs, resets and closures, with their count and
   order. (h) Export pages and receipts. (i) Availability: C's stream closure and database
   readiness. (j) Each one's rendering through gRPC, MCP text, structured content, resources and
   notifications, CLI output and exit status, and SDK values.
4. **Out of scope.** Surfaces held only under whole-database administrative authority (backup,
   operator metrics, V5 whole-application export, RAP-015; ADR-0428 decision 4 classifies each
   operation) and the contract itself, whose symbolic names RAP-013 governs. Lifecycle state is
   answered only after authentication (ADR-0062 Amendment 3, ADR-0391 Amendment 1).
5. **Accepted inferences (closed list).**
   - (a) Command occupancy (ADR-0424 decision 7).
   - (b) A cascade's hidden child count up to its declared maximum (ADR-0424 Amendment 5 item 3).
   - (c) Hidden-work ceilings (decision 7): counting hidden candidates from each request's resume
     point, summed across gaps, C learns between which visible rows each ceiling-th one falls, and
     so, by resuming, the hidden count between visible rows in units of the ceiling. Where C chooses
     range bounds, C can bisect toward the index keys of hidden rows in ranges holding at least the
     ceiling of them; never a field, a count finer than the ceiling, or a key in a sparser range.
   - (d) Commit volume: a released commit position (an event position, C's own outcome, a
     frontier, head, lag figure, `CommitToken` or `ProjectionFrontier`) shows how many commits the
     database assigned before it. Volume only, never content, entity or which rows; ADR-0116's
     "gap" and the handbook's "disclose its cardinality" mean the count, content or identity of
     hidden events, not this. No page releases any other position (decision 6). A protected
     caller receives no build or rebuild progress counts, and a maintenance-backlog degradation
     reads as `PROJECTED_DEGRADED_REASON_APPLY_LAG_SLO` (amending ADR-0086 decision 7).
   - (e) Timing: latency, wakeup timing and throughput.
   - (f) Concurrency: read-set conflict retries and their typed exhaustion, and load backpressure
     answers, which hidden writers can provoke. ADR-0428's gate checks quiescent states and
     deterministic interleavings and does not compare these outcomes.
   - (g) Key occupancy within a principal: a capability presenting an idempotency key another
     capability lineage of its principal holds learns that it is held (ADR-0429 decision 3).
6. **Per-caller event positions.** An event position released to C names its commit sequence and its
   rank among that commit's events visible to C, never its stored ordinal; `causing_event_id`,
   `after` positions, `observed_upper` and cursors use the same mapping, and a causing event hidden
   from C is released as absent. The server maps a rank back to the stored ordinal by evaluating, in
   the request's read view and in ordinal order, the visibility of that one commit's events up to
   the rank, sharing decisions the scan already made. Each commit sequence names one command, whose
   events ADR-0004 caps at 4,096 (`MAX_EVENT_INTENTS`), so a mapping evaluates at most 4,096 events
   of one commit. Its hidden events are charged to the surface's hidden-work ceiling together with
   the scan's, and a mapping that reaches the ceiling answers as decision 7 does for its surface:
   `bounded_progress` with a cursor resuming inside that commit where the result carries a cursor,
   otherwise `ResourceLimit`. A persisted outcome stores the `causing_event_id` rank released to its
   committing lineage at commit, and replays it unchanged. Server-held cursors and consumer
   checkpoints keep the stored ordinal. Only a caller-supplied `after` or seek position is mapped at
   request time; a visibility change within that one commit between requests may redeliver or skip
   that commit's events, as ADR-0116 already allows for a policy change. An unprotected stream's
   rank equals its ordinal.
7. **Hidden-work ceilings.** A protected request charges each candidate hidden from C, with its
   row read and the evidence probes RAP-004 bounds, to one fixed, server-owned hidden-work ceiling
   for its surface, summed across every scan of the request. Evaluating a hidden candidate decodes
   only the policy's field union (RAP-004). Visible candidates keep today's bounds, which depend
   only on what C may observe; a grant's `max_scan_rows` counts visible candidates only. The
   ceilings are 1,024 for replay, tail and consumer and contextual pulls; 256 for selection
   (ADR-0425); 100,000 for projected admission (ADR-0111 Amendment 1), which counts hidden and
   visible candidates separately, each against 100,000; `MAX_VECTOR_INSPECTION_HIDDEN_CANDIDATES_V1
   = 1,024` for vector inspection; and `MAX_QUERY_SCANNED_ROWS` for named and ad hoc queries, text
   search, ADR-0174 candidate sources and export pages. Every other protected scan, contextual
   hydration and dependent reads included, is charged to `MAX_QUERY_SCANNED_ROWS`. Reaching a
   ceiling answers identically for every hidden population that places each ceiling-th hidden
   candidate, counted from the request's resume point, between the same visible rows (5(c)):
   - *A request whose public result carries a resumable cursor* (cursor-paged queries, replay,
     tail, pulls, export pages): a distinct typed `bounded_progress` result holding the visible
     items found before the ceiling and the existing server-held cursor (ADR-0339, ADR-0116
     amendment), whose bytes encode no position, resuming after it.
   - *Anything else* (aggregates, counts, ADR-0174 sort-complete pipelines, unpaged queries,
     selection, vector inspection): no partial answer exists, so the request is refused with
     `ResourceLimit` naming the closed resource "hidden work ceiling", with no count, position or
     key. Projected admission keeps its existing refusal.
   - *Live queries:* establishment is refused as for an aggregate; a re-evaluation closes the
     watch with that refusal before further delivery (RAP-008).
   - *Unprotected callers* have no hidden rows and keep today's answers, including ADR-0174
     decision 5's whole-query `ResourceLimit`.
8. **Policy-aligned index lint.** Take the rule a scan's binding needs, Read for queries and Update
   for selectors, in normalised disjunctive normal form. A field f is a *discriminating key* when
   every disjunct (one conjunction of the normalised rule) contains an equality binding f to
   `principal.id` or to a scalar `principal.fact`; a disjunct without one (`true`, a constant
   comparison, a relationship probe, a membership test) means the rule has none. An index is
   *aligned* when its key, directly after the partition fields, begins with a discriminating key
   bound by equality in the scan. The compiler emits a source-span diagnostic naming the policy and
   the disjunct that prevents alignment when a protected range or ordered query, or a selector,
   scans an index not aligned with its rule. It has a new severity, *warning*: a warning never fails
   compilation, changes no bundle bytes or identity, leaves the CLI exit status unchanged, and no
   construct silences it. An aligned scan naming one of C's own values reads only rows with that
   value, among which only the disjunct's other atoms can hide rows; one naming another value reads
   only rows hidden from C, to which 5(c) applies.
9. **Threat-model page.** `docs/security/ROW-SECURITY.md`, linked from `docs/SUMMARY.md` beside
   Compiled Row Policies, states the property, hidden classes, channels and accepted inferences,
   including 5(c)'s bisection and decision 8's alignment advice, and a short factual comparison
   with SQL row-level security. It lands with WP-1026; ADR-0428's gate keeps its lists equal to
   the harness registries.
10. **SPEC.** At acceptance RAP-007's "no command discloses a hidden row's field values, version, or
    count" becomes "no command discloses a hidden row's field values or version, or any count of
    hidden rows other than a cascade's child count up to its declared maximum", and RAP-007
    gains: "Hidden rows MUST NOT change any observable answer for a caller, as defined in ADR-0427;
    the accepted inferences are exactly ADR-0427 decision 5. A released commit position discloses
    database commit volume only, and an event position names its rank among the commit's events
    visible to the caller."
    RAP-006 gains: "Hidden work is charged only to the fixed hidden-work ceilings of ADR-0427
    decision 7."

### Amendment 1 — Protected application exports

For principal-filtered exports governed by row policy, ADR-0427 decision 7 replaces ADR-0217’s
combined public-page work ceiling. A protected event page may use the captured snapshot’s ordered
event locators, verifying each locator against the same snapshot’s authoritative event. Its private
continuation may retain the last verified event key. ADR-0217’s per-source-call bounds, provenance
order, and opaque public cursor continue to apply. Whole-application export continues to use
ADR-0217.

### Amendment 2 — Protected indexed selection

An indexed selection may reuse a complete empty-window decision under its input-derived lease when
it proves the same authoritative application view and index epoch. The writer still rechecks the
hidden versions and current policy evidence under ADR-0425 decision 4. A changed view requires a
fresh walk. Hidden work is cumulative across discovery and verification in one evaluation. A
writer-rejected evaluation with a changed read or policy dependency receives a fresh ceiling on
reevaluation within the existing three-evaluation budget.

### Amendment 3 — Hidden work after a cursor page's root scan

In a cursor-paged query, the steps that read from the page's rows after its root scan (dependent
point reads, expansions and binding-dependent index scans) are charged to the request's hidden-work
ceiling after the root scan's candidates, step by step and, within a step, in root-row order. When
one of them reaches the ceiling, the page is evaluated again with the hidden work counted from the
request's resume point, its root scan ending at the last root row kept so far without looking past
it, until every kept root row's dependent reads complete. The request answers `bounded_progress`
holding those root rows with their complete dependent results; its server-held cursor resumes at
the first root row not kept, and its bytes encode no position. When no root row is kept, the cursor
resumes past the hidden root candidates counted before the first root row; when there are none,
the ceiling is reached within that one root row's reads and the request is refused with
`ResourceLimit`, as for an aggregate. Accepted inference 5(c) extends to the root row whose
dependent reads hold the ceiling-th hidden candidate under this counting. Aggregates, unpaged
queries and contextual hydration keep their refusal. A dependent read whose source is another
dependent read, and a page whose root is a partition-set or candidate-root scan, are not evaluated
again: when their reads reach the ceiling, the request is refused with `ResourceLimit`.

## Options considered

1. **Per-surface review (status quo):** eight leaks in one package. Rejected.
2. **Opaque per-caller positions:** hides commit volume but breaks ADR-0080's shared `after`
   position, and C's own outcome still carries a sequence. Rejected; only ordinals are per-caller.
3. **No ceiling on hidden work:** removes 5(c) but makes work scale with hidden population
   (ADR-0425 option 3). Rejected.
4. **Refuse past the ceiling for every query:** a cursor page becomes a dead end wherever other
   principals' rows are dense. Rejected for cursor-carrying results; kept where no partial exists.
5. **Make the alignment lint an error:** forbids public-visibility and grant-based policies, which
   have no discriminating key. Rejected; the inference is documented instead.

## Consequences

- A protected cursor-paged query past the ceiling now pages instead of failing; SDKs, MCP and the
  CLI render the new typed result.
- Another principal sharing C's partition can, by writing rows hidden from C densely, make C's
  aggregates over unaligned indexes refuse and its pages advance slowly: a denial of service within
  a tenant, bounded by the ceilings and removed by aligned indexes.
- Compiler diagnostic fixtures gain warning snapshots, and downstream adapter repositories checked
  by `./scripts/downstream-adapter-check` and `riffdb application check` may print new warnings
  without failing.
- Candidate leaks, owned by WP-1026, each confirmed RED or refuted first: consumer status counting
  hidden events; a visible cascade delete's outcome, provenance, events or changelog naming hidden
  children; live deliveries triggered by hidden commits; reported scanned-row work; replay counting
  visible routes toward its ceiling; and `map_authoritative` failing readiness on
  `InvalidContinuation`, already under test on rowpolicy-followups.
- Deferred: a RiffQL binding of a query's discriminating key to the principal, which would remove
  5(c) for aligned queries.

## Standing design tests

- **Interface safety:** the public change is one typed `bounded_progress` query result, one
  warning severity, per-caller event ranks and withheld progress; none lets a caller or author
  choose a ceiling, skip policy or silence the lint. No request field, flag, MCP argument, SDK
  option or configuration is added.
- **Scale:** hidden work per request is capped by fixed ceilings, and rank mapping by one commit's
  at most 4,096 events (ADR-0004); no state outside a partition, no principal-specific cache.

## Checks

WP-1026 writes each proof first and runs it RED on main under production durability
(`CoordinatorDurability::Group`): OBL-0427-1, 2, 5 and 6 through a real riffdbd in `tests/grpc/`,
OBL-0427-3 in `tests/public_guarantees/`, OBL-0427-4 in `crates/riffdb-contract-compiler/tests/`
with a source-span snapshot. ADR-0428's gate then checks the whole property.
