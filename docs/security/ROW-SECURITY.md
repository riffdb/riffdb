# Row Security Threat Model

A caller is one capability at one revision. Consider two executions that start
with the same data visible to that caller and run the same sequence of public
operations. Other callers' interleaved commits may differ in hidden data. The
two executions must give the caller the same observable answers, subject to
the inferences below. Commit sequences may differ while preserving their
relative order. A relationship row that changes a policy decision changes
which data is visible.

## Hidden data

- Rows outside the caller's tenant or partition scope.
- Rows of entities the caller lacks permission to access, including protected
  entities the caller's grant does not name.
- Rows denied by the policy for the requested operation.
- Fields on visible rows outside the caller's field grant.
- Events with absent or hidden anchors, and unanchored events for protected
  consumers.
- Data derived from hidden rows, including aggregate, projection, index,
  corpus, and provider statistics and vector evidence that depend on them.

Hidden rows may differ in presence, count, size, values, key, and index
position. The commits that change them may differ in interleaving.

## Observable answers

- Result bytes, including rows, fields, aggregates, counts, ranks, scores,
  snippets, statistics, and explain and catalog output.
- Errors, including class, code, retryability, diagnostics, resource identity,
  and details.
- Bound answers, including `ResourceLimit`, `bounded_progress`, continuation
  indicators, and reported work.
- Positions and watermarks, including event IDs, `causing_event_id`,
  `observed_upper`, frontiers, heads, lag, `CommitToken`, `ProjectionFrontier`,
  staleness, build and rebuild progress, and history incarnation.
- Cursors and tokens, which must be byte-identical or opaque and unlinkable.
- Outcomes, stored outcomes, replays, lookups, provenance, audit records, and
  commit summaries the caller can read.
- Deliveries and their count and order, including event replay and tail,
  consumer leases, acknowledgements and status, contextual work, hydration and
  reactions, and live snapshots, diffs, resets and closures.
- Export pages and receipts.
- Availability, including stream closure and database readiness.
- Rendering of these answers in gRPC, MCP text, structured content,
  resources, notifications, CLI output and exit status, and SDK values.

Whole-database administration, including backups, operator metrics, server
statistics (`Stats`), commit subscriptions (`SubscribeCommits`), pending outbox
inspection (`ListPendingOutboxDeliveries`), unfiltered kernel reads, and
whole-application export, uses separate authority without a row-policy grant;
capabilities carrying a row-policy grant are refused those operations on gRPC
and MCP alike. Contract visibility follows
the rules for symbolic names. Lifecycle answers require authentication when
the database has a security context.

## Accepted inferences

1. **Command occupancy.** Create, initialize, unique, delete-restrict, and
   cascade checks can disclose that a row occupies a position.
2. **Cascade child count.** A cascade can disclose its hidden child count up to
   its declared maximum.
3. **Hidden work.** A fixed ceiling reveals between which visible rows the
   ceiling-th hidden candidate falls. Counting starts at the request's resume
   point and sums across gaps. Resuming can reveal counts in units of the
   ceiling. When a caller chooses range bounds, they can bisect toward the
   index keys in ranges that contain at least the ceiling of hidden rows.
   This inference gives no field values, finer counts, or keys in sparser
   ranges.
4. **Commit volume.** Released commit positions show database commit volume.
   A released event position is its rank among events visible to the caller
   in that commit. A hidden causing event is absent. Protected callers see
   no projection build or rebuild counts. Maintenance backlog appears as
   `PROJECTED_DEGRADED_REASON_APPLY_LAG_SLO`.
5. **Timing.** Latency, wakeup timing, and throughput may vary with hidden data.
6. **Concurrency.** Hidden writers can cause read-set conflict retries, typed
   retry exhaustion, and load backpressure.
7. **Idempotency key occupancy.** A capability presenting a key held by another
   lineage of the same principal learns that the key is held.

## Hidden-work ceilings

Hidden work has its own ceiling. Visible candidates count toward the caller's
normal scan limits. The fixed hidden ceilings are 1,024 for replay, tail, and
consumer or contextual pulls, 256 for indexed selection, 100,000 for projected
admission, and 1,024 for vector inspection. Other protected scans, including
queries, text search, export and dependent reads, use `MAX_QUERY_SCANNED_ROWS`.
Projected admission also has a separate 100,000 visible-candidate bound.

At the ceiling, a cursor-paged response returns `bounded_progress` with the
visible items already found and an opaque continuation. Requests without a
continuation return `ResourceLimit` for the `hidden work ceiling` resource.
Projected admission keeps its existing refusal. A live query refuses at
establishment or closes on reevaluation if the scan hits the ceiling.

Reads that depend on a cursor page's rows, such as dependent key lookups and
`for each` expansions, share the same ceiling. Their hidden reads are counted
after the page's own scan, in page-row order. If they reach the ceiling, the
response is `bounded_progress` holding the page rows whose dependent results
are complete, and the continuation resumes at the first row left out. A
response may hold no rows yet still advance past hidden page rows. When a
single page row's dependent reads alone reach the ceiling, the request
returns `ResourceLimit` because no partial answer exists. These shapes still
return `ResourceLimit` at the ceiling: a dependent read whose source is
another dependent read, and a partition-set or candidate-root page. For these
shapes a continuation positioned before a full ceiling of hidden page rows
cannot advance: retrying it returns `ResourceLimit` each time, so the caller
must restart from a different position or use an index aligned with the row
policy.

Indexed selection counts hidden candidates across discovery and verification
within one evaluation. A writer rejection for changed read or policy evidence
starts a new evaluation within the existing three-evaluation retry budget.

An index aligned with a row policy can reduce hidden work. Put a field that
every disjunct binds by equality to `principal.id` or a scalar `principal.fact`
immediately after the partition fields, and bind it by equality in the scan.
Compilation warns about an unaligned protected range, ordered query, or
selector while keeping the same bundle and exit status.

## Comparison with SQL row-level security

SQL row-level security depends on the engine and its configuration. In
PostgreSQL, table owners normally bypass row-level policies unless forced to
apply them, and superusers and roles with `BYPASSRLS` always bypass them.
PostgreSQL also exempts referential-integrity checks from row security. RiffDB
enforces compiled policies across its application data operations and
explicitly documents the occupancy and work inferences those operations allow.

See [Compiled Row Policies](ROW-POLICIES.md) for policy syntax and grant
requirements.
