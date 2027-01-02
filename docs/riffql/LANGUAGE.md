# RiffQL language versions

RiffQL is RiffDB's formal, symbolic, read-only application language. It is an
inspectable compiler input, not natural-language execution and not SQL.

A named query declares typed `$parameters`, then ordered `one`, `maybe`, or
`many` bindings. Every binding has a `where` predicate. `one` declares an
absence outcome; every `many` has an explicit positive `take` bound. Ordering
is explicit and cursors are optional typed parameters.

For application pages, start with a fixed bound such as `take 25` or `take 50`.
Use `Limit<MAX>` when callers need to choose a smaller page at runtime while
the compiler must prove a reviewed maximum. `MAX` may be as large as 65,534;
the compiler still refuses a query whose independently bounded result bytes,
cost, authority, provider work, or transport envelope cannot support it.

`one` and `maybe` are partition-local point or unique-key reads: their
predicates must constrain either the target entity's complete primary key or
every field of a declared same-partition `unique` key index with `==` (and no
`order by`). When a covering index on those same fields is also declared, the
compiler prefers it automatically. For a singular lookup across partitions,
declare a small route entity keyed by that identifier, point-read the route,
and then point-read the target entity through its stored key.

Two bounded collection dependencies are available for operational reads. First,
an earlier bounded `many` field in canonical ascending key order may be consumed
directly by `in` for junction reads:

```riffql
many ticket_labels from TicketLabel
    where organization_id == $organization_id
      && ticket_id == ticket.ticket_id
    order by label_id asc
    take 50

many labels from Label
    where organization_id == $organization_id
      && label_id in ticket_labels.label_id
    order by label_id asc
    take 50
    else IntegrityFailure
```

Second, when hydrating parent or foreign-key records from an earlier bounded
`many` binding whose `order by` is chosen for display (such as `updated_at desc`)
or whose foreign-key field may contain duplicates or `null` values, wrap the
source path in `distinct(...)`:

```riffql
many tickets from Ticket
    where organization_id == $organization_id
    order by updated_at desc, ticket_id desc
    take 50

many assignees from User
    where organization_id == $organization_id
      && user_id in distinct(tickets.assignee_id)
    take 50
```

In both forms, the target bound cannot exceed the source bound and both accesses
must remain in one partition. Direct `in binding.field` requires the source
collection to be ordered by the consumed field ascending and requires every
target to exist (selecting the declared `else` outcome if missing).
`in distinct(binding.field)` skips `null` values on optional foreign keys,
sorts and deduplicates present keys in canonical ascending target-key order
before executing the bounded point batch, and makes `else` and target `order by`
optional. Collection-as-scalar use, non-key fan-out, nested per-row
collections, and Cartesian products are rejected.

```riffql
query OpenTickets($tenant: TenantId, $limit: Limit<499> = 25) {
    many tickets from Ticket
        where tenant_id == $tenant && status == TicketStatus.Open
        order by updated_at desc, ticket_id desc
        take $limit

    return Found {
        tickets: tickets {
            ticket_id
            title
            priority
        }
    }

    outcomes Found
}
```

Multiple declared outcomes use `|`, never commas or whitespace alone:

```riffql
outcomes Found | NotFound | IntegrityFailure
```

Every `many` binding must be proved by either a declared contract index whose
equality prefix and ordering match the query, or directly by the entity's
primary key (`PrimaryKeyRange`, `ADR-0452`) when all of the following hold:

- the `where` clause constrains a leading primary-key prefix that includes the
  entity's partition field using `==` (with optional terminal range/complement
  bounds on the first ordered suffix column and no unindexed residual filters);
- `order by` matches the **entire** remaining primary-key suffix in a single
  uniform direction (`asc` or `desc`); and
- every ordered suffix component uses a fixed-width byte-ordered scalar
  (`bool`, `i64`, `u64`, `timestamp`, `date`, `uuid`, or `enum`).

Length-prefixed `string`/`bytes` primary-key suffix components, shorter
primary-key prefixes, mixed sort directions, and residual filters still require
an explicit declared secondary index (using `text_key(<field>, binary_utf8_v1)`
for lexicographic `string` ordering). When no compatible index or
primary-key-range proof exists, add the compiler-suggested bounded index to the
contract rather than filtering or sorting in application code.

The ordinary operational expression set is `==`, `!=`, `<`, `<=`, `>`, `>=`,
bounded `in`, and `&&` (comparisons must place the field path on the left-hand
side; disjunction `||` is rejected by the compiler rather than silently dropped).
Exact-result language V6 additionally recognizes
bounded `not_in`, `starts_with`, `ends_with`, and `contains` while compiling a
provider-independent semantic family. See
[Exact Predicate and Order Families](EXACT-PREDICATES.md) for its stricter
shape and current activation status. Tokenized-text language V10 adds four
compiler-sealed `matching` shapes and the optional fixed `riff_bm25_v1` order;
see [Tokenized Text Search](TOKENIZED-TEXT.md). Candidate language V11 adds
complete-before-order set sources, including declared long-value exact pattern
providers; see [Long-Value Pattern Search](LONG-PATTERN.md). RiffQL has no
mutation, SQL escape, arbitrary function call, recursion,
loop, callback, clock, randomness, network, filesystem, unrestricted
scan, or arbitrary join.

The parser accepts at most 1 MiB of UTF-8 source, 131,072 tokens/AST nodes,
32 nesting levels, 4,096 bindings, and 1,024 items in any local collection.
One expression is at most 32 levels deep: a parameter, path, or literal is one
level, each operator, `is null`, `exists`, or `when` guard adds one, and
parentheses add none. A `where` clause of 31 comparisons joined by `&&` is
exactly 32 levels; a longer `&&`/`||` chain is refused with `RDB-QS006`
spanning the expression, so compare one field with a `Set<...>` parameter using
`in`, or split the query. Contract expressions use the same rule and limit.
Module compilation also reparses each query's canonical form and requires it to
plan and reformat identically. A mismatch is a compiler defect, not an
authoring error: locally it is `RDB-QM011` (contact the operator) with no
source span, and a server deploying the module answers with an internal error
and an incident ID instead of the invalid-query error.
Diagnostics are value-free and use stable `RDB-QS001` through `RDB-QS009`
codes.

## Exact secret outputs (language V3)

A newly compiled named query may return a stored `secret` field only when the
result leaf declares the exact source once:

```riffql
return Found {
    session: session {
        token_hash reveals session.token_hash
    }
}
```

`reveals` is contextual; contracts, bindings, aliases, and fields may still be
named `reveals`. The declaration is legal only on a direct stored scalar leaf,
must match the projected binding and field exactly, and must name a
secret-classified field. Missing, duplicate, ordinary-field, mismatched,
record, aggregate, and excess declarations fail compilation with `RDB-QR007`.
There is no wildcard, whole-record, expression, cursor, or parameter form, and
one query is limited to 1,024 declared secret leaves.

When a result field itself is the bare contextual identifier `reveals`, keep
its comma delimiter before a following field. The canonical formatter emits
that delimiter automatically so parse-format-parse cannot reinterpret the
field as another secret-output clause.

The declaration records review intent in RiffQL language V3 and query IR V4;
it is not caller-supplied authority. Selecting the immutable query in an
application role derives only its exact dedicated secret-field visibility.
Without that current role authority, execution returns `RDB-AUTH-0214` before
releasing any result. Secret-bearing named queries remain available through
typed SDK and gRPC execution, but are omitted from MCP tool generation and
cannot be referenced by reactive watches, live queries, hydrations, or
contextual subscriptions.

## Compiler-declared bounded runtime limits (language V9 and V11)

`Limit<MAX>` is a query-only page-size refinement with an implicit minimum of
one and an inclusive maximum from 1 through 65,534:

```riffql
query OpenTickets(
    $tenant: TenantId,
    $limit: Limit<100> = 25,
    $after: Cursor?,
) {
    many tickets from Ticket
        where tenant_id == $tenant && status == TicketStatus.Open
        order by updated_at desc, ticket_id desc
        take $limit after $after
    return Found { tickets: tickets { ticket_id title priority } }
    outcomes Found
}
```

`MAX` is a canonical unsigned decimal literal. Zero, leading zeros, a maximum
above 65,534, optional or set wrappers, and defaults outside 1..=`MAX` are
compile-time errors. At runtime, an omitted parameter uses its compiled default;
otherwise zero, a wrong type, or a value above `MAX` is rejected before any
provider or storage work. Generated clients accept every value in 1..=`MAX`
(1 through 65,534 for a bare `Limit`) and apply no smaller fixed bound.

The compiler charges every binding at its declared `MAX`, never its default or
submitted value. Charges remain cumulative when a query has several bindings.
Bounds through 499 retain language V9, query IR V12, and module V12. Bounds
from 500 through 65,534 use the additive language V11, query IR V14, and module
V14 identities. The maximum is also part of generated input schemas, roles,
plans, locks, and cursor-bound operation identity, so changing it requires the
normal immutable query deployment rotation.

Fixed `take` literals retain their exact bound. `Limit<MAX>` is also accepted
as an existing `nearest` K parameter, but it narrows only returned page work;
a projection provider's separately declared candidate or full-population work
remains unchanged. This is not a general integer refinement and cannot be used
for offsets, byte budgets, or contract fields.

For an ordinary ordered `take $limit after $cursor` page, including the final
root page after a complete candidate pipeline, the submitted limit controls
only that invocation's cardinality. A continuation may be resumed with another
valid value in the same `Limit` or `Limit<MAX>` domain. The cursor still binds
the immutable plan—including the declared maximum—and every invariant
parameter, predicate, order, authority, snapshot, physical profile, and
provider epoch. A limit used by `nearest`, by an unpaged binding, by a candidate
source, or by any mixed semantic shape remains cursor-identity-bearing. There
is no source annotation for this distinction; the compiler derives it from the
closed plan.

For an explicit finite set of aggregate partitions, use
`Set<Entity.partition_field, MAX>` and route the binding with
`partition_field in $parameter`. `MAX` is 1 through 65,535; the empty submitted
set is valid. The database executes one sealed local plan at one snapshot and
applies global order, limit, and cursor selection after merging the selected
partitions. See [Bounded partition-set queries](PARTITION-SET-QUERIES.md) for
the complete locality, scale, authorization, candidate, and cursor rules.

A RiffQL type can nest at most 32 `Set<…>` wrappers. The parser reports
`NestingTooDeep` at the opening angle bracket of the first excess wrapper.

For same-partition batch lookups (`field in $ids`), `Set<Entity.field>` defaults
to a `200`-item bound and `Set<Entity.field, MAX>` (`1..=65535`) declares an
explicit single-snapshot bound matched by `take`. When all primary-key fields
are constrained by `==` except one non-partition primary-key field constrained
by `in $ids` and ordered ascending by that key field (for example,
`workspace_id == $workspace && todo_id in $ids order by todo_id asc`), the
compiler selects bounded primary-key point reads within one snapshot without
requiring a redundant secondary index; if the entity also declares a matching
covering index, the planner prefers the covering index to avoid entity reads.

When a single-step query orders directly by its `in $ids` key or index prefix,
generated TypeScript, Go, and Python SDKs export the compiled bound constant
(`<QUERY>_<PARAM>_MAX_ITEMS` in TypeScript and Python, `<Query><Param>MaxItems`
in Go) and a `<query>All` helper (`todosByIdsAll`, `TodosByIdsAll`,
`todos_by_ids_all`) with explicit batching semantics:

- **Total work bound**: validates `items.length <= maxPages * MAX_ITEMS`
  (`maxPages` defaults to `64`, capped at `1..=1024`) before issuing any RPC,
  and bounds total page RPCs by `maxPages`.
- **Deduplication and global ordering**: deduplicates the input set and sorts it
  in the query's canonical `order by` comparator (`asc` or `desc`, and canonical
  length-prefixed vs `binary_utf8_v1` string key order) before slicing into
  chunks, so concatenating chunk results preserves global `order by`.
- **Snapshot vs freshness floor**: a single-chunk call executes in one server
  snapshot; multi-chunk calls thread `readAfterCommit` from the highest observed
  `applicationHead` as a monotonic freshness floor across chunks (`readAfterCommit`
  establishes a minimum commit sequence rather than freezing a cross-RPC server
  snapshot). Callers that require a single server snapshot over more than `200`
  keys should declare `Set<Entity.field, MAX>` with a matching `take`.

## Complete candidate sets before root ordering (language V11)

A query may declare one compiler-owned, non-output candidate binding before its
ordinary root binding. The binding projects one type-exact root-key component
from up to eight declared, same-partition indexes and applies exactly one of
single-source deduplication, intersection, union, or authorized difference:

```riffql
candidates matching: Experiment.experiment_id
    from intersect {
        ExperimentTag.experiment_id using by_tag_digest
            where scope == $scope && tag_key == $first_key && value_digest == $first_digest,
        ExperimentTag.experiment_id using by_tag_digest
            where scope == $scope && tag_key == $second_key && value_digest == $second_digest,
    }
    within 65535
    else IntegrityFailure

many experiments from Experiment
    where scope == $scope && experiment_id in matching
    order by last_update_time desc, experiment_id asc
    take $limit after $after
    else IntegrityFailure
```

Every source completes and deduplicates independently, then the set operation
completes, before any root entity is hydrated, policy-checked, ordered, paged,
or assigned a cursor. Exceeding a source, distinct-key, key-byte, hydration,
sort, work, or output bound returns only the declared refusal; no partial set,
row, hidden count, or cursor is observable. A difference expression must name
the complete policy-filtered root-key universe first, followed by its negative
sources separated by `;`, so denied rows cannot be inferred through complement.

Authorization retains each compiler-declared candidate source as an
independent scan ceiling. A role must cover every source individually, and the
authorizer checks their bounded sum against the sealed plan cost; one source
cannot borrow unused authority from another. Ordinary non-candidate queries
continue to use one whole-request scan ceiling.

The compiler proves the relationship mapping, common partition parameter,
declared source index, exact key type, finite source count, and exactly one root
`in` consumer. Ordinary index-backed candidate sources accept exact equality as
well as the closed operational predicate set (`!=`, `<`, `<=`, `>`, `>=`,
bounded `in`, `prefix` over `text_key(...)`, and `is null`, `is not null`, or
`exists` over `presence(...)`) when the declared source index prefix proves the
predicate before projecting the root key. Candidate names, sources, operators,
indexes, and budgets do not appear in SDK or MCP schemas. They are immutable
module/plan/role identity, not request data. This is bounded same-partition
existence filtering, not a general join, recursive query, caller-selected plan,
or runtime optimizer.

## Bounded one-to-many expansion (language V14)

A later `many` binding may declare one earlier bounded `many` binding as its
driver and one per-driver target bound:

```riffql
many comments from Comment
    for each ticket in tickets
    where organization_id == $organization_id
        && ticket_id == ticket.ticket_id
    order by created_at asc, comment_id asc
    take 8 per ticket
```

The target must use one declared same-partition index whose prefix is bound by
the common partition route and driver key. The compiler rejects an absent or
later driver, a driver that is itself expanded, a mismatched `per` name, an
independent target cursor or offset, a non-prefix index shape, a cross-partition
shape, or a driver-maximum times per-driver-maximum product above 65,535. The
return block must nest the target binding directly below its driver binding.

Expansion structure is immutable compiler identity. Generated clients, MCP
tools, and application callers still submit only the declared business
parameters. Memory and redb execute every target access inside the driver's
one authorized snapshot and release a result only after every driver's bounded
target set is complete. Row and field policy run before a target can affect
membership, order, count, or nesting. Generated Rust, Go, TypeScript, and
Python clients expose the nested list as a typed field; gRPC, MCP, and CLI use
the same name-addressed list-of-record carriage. A target has no independent
cursor: paging remains on the driver binding.

## Root relationship existence (language V14)

A bounded root collection may filter through one declared same-partition
junction relationship without exposing a join plan:

```riffql
many experiments from Experiment
    where scope == $scope
    exists ExperimentTag using by_tag_digest
        where scope == $scope && tag_key == $key && value_digest == $digest
    order by last_update_time desc, experiment_id asc
    take $limit
    else IntegrityFailure
```

Write `not exists ExperimentTag using ...` for the authorized complement. The
positive form lowers to an intersection of the route-complete authorized root
universe and the junction's projected root keys. The negated form lowers to
the same root universe minus those keys. Both use the existing candidate
algebra, its 65,535-key completion ceiling, the root binding's refusal outcome,
and its policy-before-observation behavior; they add no executor step, provider,
cursor family, request field, or authority surface.

The junction must declare exactly one relationship to the root's complete
scalar key, preserve the root partition, and name an ordinary index that
carries the projected key after a complete predicate prefix. The root must be
the first bounded `many` binding, carry an exact partition parameter, select a
route-complete ordered index, and declare `else`. Unknown or ambiguous
relationships, cross-partition mappings, incomplete index prefixes, a missing
root-key projection, generated-name collisions, and existence on a dependent
binding are source-spanned compilation refusals. The equivalent explicit
`candidates` spelling compiles to identical V18 plan bytes.

A candidate source may instead name a compatible contract `pattern_index` and
one compiled exact pattern predicate. That source is supplied by one ready,
policy-aligned provider epoch and is completed under the same participant proof
as ordinary sources before root work. Pattern postings only choose candidates;
the provider verifies complete retained matched values. See
[Long-Value Pattern Search](LONG-PATTERN.md) for declaration, matching, bounds,
freshness, and negation rules.

### Finite root-order families (language V12)

When one public operation needs several caller-selected orders, the query may
bind a contract enum to a finite family of complete immutable orders:

```riffql
$order: ExperimentOrder,

many experiments from Experiment
    where scope == $scope && experiment_id in matching
    order by $order {
        NameAsc: name asc, experiment_id asc;
        NameDesc: name desc, experiment_id asc;
        CreatedDesc: creation_time desc, experiment_id asc;
        UpdatedDesc: last_update_time desc, experiment_id asc;
    }
    take $limit after $after
    else IntegrityFailure
```

The family must declare every variant of its contract enum exactly once and is
limited to 32 total compiled members (`2^k * |variants| <= 32`). Order families
may compose with up to eight `when $param { ... }` optional predicates; the
compiler expands every `(presence_mask, order_variant)` combination before
deployment and checks its fields, directions, null placement, unique
tie-breaker, authority, cost, and candidate/root semantics independently. The
service resolves the submitted presence bits and enum variant to one compiled
member before storage work. Generated Rust, Go, Python, TypeScript, MCP, CLI,
gRPC, local, and remote paths carry only the declared optional parameters and
closed enum; there is no public field list, expression, index hint, collation,
direction, or tie-breaker input.

Order families use additive RiffQL V12, query-family IR V15, and module V15.
A successful result reports the complete finite family's compiler identity,
which is the identity pinned by generated clients and application catalogs.
The selected member plan and the enum parameter are additionally cursor-bound,
so a cursor cannot be resumed under another order. Candidate families always
capture one admission head; all sources complete at the resulting snapshot
before root policy, total sorting, paging, and cursor formation.

## Nearest-neighbor bindings

A `many` binding over an entity that declares a contract `vector_field` may
replace its ordering and bound with a `nearest` clause:

```riffql
query SimilarDocuments(
    $org_id: Document.org_id,
    $query_vec: Document.embedding,
    $k: Limit<499>,
) {
    source projected Document.embedding
    freshness causal inherit_session_commit true max_wait_ms 500

    many results from Document
        where org_id == $org_id
        nearest(embedding, $query_vec, $k)
    return Found { results: results { title } }
    outcomes Found
}
```

- `nearest` is valid only on `many` bindings. It replaces `order by` (rows
  come back in ascending distance order) and `take` (K is the binding's
  checked page bound).
- K is either a positive integer literal, `Limit`, or `Limit<MAX>` parameter.
  All share the 65,534-row structural page-take ceiling; `Limit<MAX>` also
  enforces its declared maximum. A provider's smaller compiled candidate or
  partition ceiling remains authoritative. Invalid values are rejected before
  nearest provider or storage work begins.
- The binding still requires the exact partition (organization) equality
  predicate that routes all query access; a nearest query without it does
  not compile (`RDB-QP002`).
- The static plan cost charges the provider's complete compiled partition-scan
  ceiling, not K: exact nearest search examines the whole admitted partition.
- Production execution requires the exact compiler-owned
  `source projected Entity.vector_field` declaration. The source must match
  the nearest binding and a production-capable contract vector field; it is
  never selected from a request or inferred from whichever projection happens
  to exist.
- `freshness available` serves the currently published generation and reports
  its frontier. `freshness causal inherit_session_commit true max_wait_ms N`
  waits for the generated client's scoped commit fence for at most the
  compiler-bounded duration. `freshness bounded max_lag_ms N` compares trusted
  logical timestamps at the authoritative head and projection frontier; it
  never estimates elapsed time from sequence distance or process wall time.
- A vector source is queryable only while its durable generation is `Ready`
  and exactly matches the compiler-owned definition. Initial build, successor
  rebuild, replay-budget detachment, and restart recovery return typed
  building/rebuilding failures; they never silently serve the previous or a
  partially rebuilt generation. A successful result's frontier is the exact
  durable checkpoint frontier of that generation.
- Use typed equality and half-open range predicates (`>=`, `<`) to narrow
  candidates before ranking. After `nearest`, a bounded `for each` expansion
  can join related rows through a same-organization index. Put the expanded
  rows inside the ranked binding's return selection. Each ranked row must
  have an authorized match in every expansion to appear in the result.
  The page can be short or empty. Follow its cursor while one is present.
  Independent sources, aggregates and a second nearest binding are refused.
- The related rows must be readable at the vector frontier. A different
  storage epoch fails the first read with `FreshnessUnsatisfied` and
  invalidates a continuation. A changed join index generation also
  invalidates the cursor.
- Joined queries share a scan budget across ranking and index lookups.
  The planner budgets 500 scanned rows for the vector step. A large ANN
  partition can exceed the combined budget even when the page is small.
- Current row policy filters the complete bounded candidate set before scalar
  predicates, distance calculation, ranking, K, counts, or output. The same
  capability and policy identity is revalidated before release.
- `nearest` is a contextual word, not reserved — a contract field named
  `nearest` remains fully queryable.

The production path uses the automatically registered `Entity.field` columnar
projection and the shared 500-row default admission ceiling (or up to 1,048,576
rows per organization when `ann_threshold` is declared). If the contract declares
`ann_threshold` and `recall_target_bps`, the server uses exact search at or
below that per-organization threshold. Above it, an exactly matched warm HNSW
graph may serve the query; cold or unavailable graphs use exact execution.
A query that can continue on a cursor, which is every continuation page and
every first page whose K is below its declared maximum, always uses exact
search, so warming or evicting a graph never changes a paged result.
Current organization, model and policy admission still run on every query.
The choice and recall floor are compiler-owned; neither is a request option.
See [Vector Search](../getting-started/VECTOR-SEARCH.md).

## Event and scalar columnar projected queries

`source projected <Target>` also compiles named queries over contract-declared
event projections (`projection <Name>`) and scalar columnar projections
(`columnar_projection <Name>`):

1. **Event-driven projections (`source projected <ProjectionName>`)**:
   - Requires `freshness available` or `freshness causal inherit_session_commit true max_wait_ms N`.
   - Binds `one`, `maybe`, or `many` over `<ProjectionName>`, requiring an exact
     equality predicate on the leading organization-scope key component, optional
     leading key equalities, and an optional trailing key range bound (`>=`, `>`,
     `<=`, `<`).
   - Group-key components and declared measures (`count`, `sum`, `min`, `max`,
     `mean`) are projected as ordinary typed RiffQL fields.
   - Materialized event projections fail closed with `AuthorizationDenied`
     for every row-policy-bound caller until a policy-safe event-projection
     provider exists, whether or not the source event declares a
     `policy_anchor`. An aggregate cannot exclude events that no current row
     governs, so RiffDB refuses the read instead of returning a filtered or
     partial aggregate. The raw `QueryProjection` RPC refuses every
     row-policy-bound caller as well.
     Callers without row policy read event projections unchanged.
2. **Scalar columnar projections (`source projected <ColumnarProjectionName>`)**:
   - Requires `freshness available`, `freshness bounded max_lag_ms N`, or
     `freshness causal inherit_session_commit true max_wait_ms N`.
   - Binds over the backing `<Entity>` narrowed to its organization-scope field,
     primary-key fields, and the fields listed in `columnar_projection <Name>`,
     supporting equality/range predicates, `order by`, `take`, and `aggregate` /
     `group by` blocks (including UTC temporal bucket keys, quantiles, `stddev`,
     and measure-ordered `group by`).

On either source, `take $limit` over a runtime `Limit` or `Limit<MAX>`
parameter bounds each page, not the result. While ordered matches remain, the
response carries an opaque continuation cursor, and every later page reads the
snapshot the first page observed: rows written or checkpointed after it never
appear, and no row is repeated or skipped. On a columnar projection the cursor
holds that pinned snapshot and a position, not the matching rows:

- When every predicate and the order are answered exactly by the projection,
  each page returns one page plus a probe row after the cursor's position,
  and the cursor never retains matched rows. The number of matching rows is
  not limited by the page ceiling. Every page still scans the organization's
  partition of the projection, within its 100,000-row per-query scan budget:
  an organization holding more rows than that fails every page as
  `QueryUnavailable`.
- When a predicate is only narrowed by the projection and re-checked by the
  executor (for example a strict `>` bound), each page re-reads the narrowed
  candidates and pages them in order. The 65,534-row ceiling bounds those
  candidates before the executor's re-check, so a query whose narrowed
  candidates exceed it fails closed as `ResponseTooLarge`, even when fewer
  rows would finally match.

Every cursor over one publication of an organization's projection shares one
pinned view of it. The rows that view keeps alive, including segments a later
checkpoint has replaced, count once against the server's 64 MiB live-cursor
budget however many cursors share them. When newer cursors need room, the
oldest cursors are evicted and answer `CursorInvalid`; resubmit the query
without its cursor to start again from the current publication. A cursor that
replaces your own earlier cursor for the same query (a first page requested
again) takes that cursor's place and is not charged on top of it. Concurrent
requests for the same query never evict one another or your earlier cursor,
and if they all fail, your earlier cursor still continues. Each is charged,
though, so one that cannot fit beside the others fails with `ResourceLimit`
and evicts nothing.

A pinned view larger than the whole 64 MiB budget cannot be held at all, so a
page that would need a cursor over it fails with the deterministic,
non-retryable `ResourceLimit` execution failure. The page is never truncated
and no other cursor is evicted for it. As a rough guide to a view's size:

- each row costs its primary key plus 64 bytes, plus each projected cell's
  encoded size plus 32 bytes;
- each row masked by a newer version costs its primary key plus 32 bytes more;
- each segment costs its file name and the organization key plus 144 bytes.

A row of a few short fields and a 120-character title costs about 520 bytes,
so the limit is reached near 130,000 such rows. That is past the 100,000-row
scan budget, so in practice wide rows or many masked rows reach it first.
Rows deleted or updated since the organization's last checkpoint still count
in the segment that holds their masked version until a checkpoint compacts
them, and an updated row's new version counts again in the unflushed delta.
A query whose whole result fits in one page (its limit covers every matching
row) carries no cursor and is unaffected. The view is the whole organization
partition whatever the predicates select, so the remedies are to narrow the
query until its result fits one page, or to checkpoint the projection so
masked rows stop counting.

Under a row policy, every page re-admits the pinned view's rows and must reach
the decision its first page reached for every row of the organization, not
only the rows it returns. A grant or revocation that changes whether any of
those rows is readable ends the cursor with `CursorInvalid`; the next first
page reads under the new authority.

On an event projection the cursor pages the single projection result its first
request observed. A literal `take N` and a binding that feeds an `aggregate`
return their single declared result and carry no cursor.

## Accepted application-profile target

The following boundary defines the safe application query profile:

- Stable applications execute exact named deployed queries with typed
  parameters. They do not submit source text.
- Scoped agents may check, explain, or execute ad-hoc RiffQL only through
  separately granted permissions.
- Raw `GetEntity` and `ScanIndex` remain kernel/administrative operations. Their
  permissions do not authorize RiffQL, and RiffQL permissions do not authorize
  them.
- Generated stable-application clients expose neither raw field/index IDs nor
  constructors for source text, field masks, encoded keys, or kernel requests.

Required same-partition relationships and same-partition unique keys are
contract declarations rather than RiffQL predicates. RiffQL may navigate a
declared relationship only when it still lowers to the bounded complete-key
accesses described above. A query never creates a missing integrity guarantee
by convention or inference.

The symbolic catalog exposes each relationship by source name, ordered source
fields, target entity, and complete ordered target key. That metadata grants no
new join operator. Current RiffQL must still spell an accepted point read or
bounded dependent batch; future navigation syntax must compile to those same
plans.

Declared uniqueness is not implemented as a RiffQL `exists` or `count`
preflight. Commands that establish or change a unique tuple carry
compiler-derived conflict and transaction-current occupancy plans; a read
query cannot acquire write authority or make a later write safe.

## Application-safety product rule

An application operation is accepted only when RiffDB can prove its complete
typed access program before any data access. The proof must identify the exact
contract and operation, authorize every returned field and access path, route
every access to one partition, select declared indexes or complete keys, bound
all work and output, establish cardinality, and execute the read against one
engine-owned snapshot. If any proof is missing, the operation is rejected with
a source-spanned symbolic diagnostic.

There is no application fallback to an unrestricted scan, client-side join or
sort, partial field redaction, N+1 public requests, cross-partition access,
string-built predicate, or optimizer-dependent plan. This is the key
difference from treating RiffQL as a smaller SQL dialect: the rejected forms
are product safety properties, not optimizer preferences.

Independent Blog/CMS and Orders/Inventory corpora exercise this rule.
Both completed without a new grammar, IR node, hash input, access
operator, cursor, or result semantic. The positive corpus proves:

- primary-key page and slug-route reads;
- declared-index feeds, moderation queues, histories, and dashboards;
- singular foreign-key reads from prior singular bindings;
- bounded junction-to-entity and line-to-product batches;
- numeric inventory invariants and command-only reservation transitions; and
- identical generated Rust, Go, TypeScript, Python, and MCP operation schemas.

The retained negative corpus rejects an unindexed title ordering
(`RDB-QP003`), a cross-partition author scan (`RDB-QP002`), collection-as-scalar
fan-out (`RDB-QP007`), and a collection without `take` (`RDB-QS009`). Exact
spans, classifications, and smallest remedies are generated in
`fixtures/agent-alpha/gap-report-v1.json`.

The original application evidence did not justify computed-field, fragment,
or general-join syntax. Those constructs remain outside the
language. Operational evidence has since justified the closed version-2
predicate and aggregate declarations below; this does not introduce a general
query-expression or optimizer surface.

## Operational optional predicates (language version 2)

Named deployed queries may declare up to eight optional predicate parameters
and guard a top-level conjunct with the matching parameter:

```riffql
query SearchTickets(
    $organization_id: Ticket.organization_id,
    $status: Ticket.status?
) {
    many tickets from Ticket
        where organization_id == $organization_id
          && when $status { status == $status }
        order by updated_at asc, ticket_id asc
        take 25

    return Found { tickets: tickets { ticket_id status updated_at } }
    outcomes Found
}
```

The compiler enumerates the complete presence family at deployment: at most
eight parameters and 256 ordinary bounded plans. Every member must independently
prove the same partition route, result schema, locality, declared access path,
and ordinary RiffQL safety properties. One missing index or unsafe member
rejects the whole query with source-spanned diagnostics—collecting and
deduplicating missing-index suggestions across the entire bounded plan family
so you can add every required index in one pass. There is no runtime planner,
scan fallback, predicate object, or caller-selected field/operator.

For example, consider a tenant-scoped task list with an optional `$status`
filter:

```riff
entity Todo {
  key (tenant_id: string<64>, todo_id: string<64>)
  field owner_id: string<64>
  field status: string<32>
  field created_at: timestamp

  index by_owner_created (tenant_id, owner_id, created_at, todo_id)
  index by_owner_status_created (tenant_id, owner_id, status, created_at, todo_id)
}
```

```riffql
query ListTodos(
    $tenant_id: Todo.tenant_id,
    $owner_id: Todo.owner_id,
    $status: Todo.status?
) {
    many todos from Todo
        where tenant_id == $tenant_id
          && owner_id == $owner_id
          && when $status { status == $status }
        order by created_at asc, todo_id asc
        take 25

    return Found { todos: todos { todo_id status created_at } }
    outcomes Found
}
```

- When `$status` is **absent** (omitted or `null`), the predicate prefix is
  `(tenant_id, owner_id)` followed by `order by created_at asc, todo_id asc`,
  which is proved by `by_owner_created (tenant_id, owner_id, created_at, todo_id)`.
- When `$status` is **present**, the predicate prefix is
  `(tenant_id, owner_id, status)` followed by `order by created_at asc, todo_id asc`,
  which is proved by `by_owner_status_created (tenant_id, owner_id, status, created_at, todo_id)`.

Every presence combination does **not** necessarily require a distinct physical
index: multiple combinations may share one access path when their equality
prefix and order align (for instance, an index whose leading equality fields
cover one combination and whose range or post-filter bounds satisfy another).

At invocation, a value selects the present member; omission or explicit null
selects the absent member. Generated bindings expose the parameter as an
optional language value. Authorization covers the union of every family member
and policy charges the component-wise maximum cost before execution. The query
service then selects the exact compiler-owned member by presence and executes
it against one snapshot. Values never influence plan selection.

An operational source has a version-2 language and query-module identity.
Ordinary version-1 sources retain their original canonical bytes and identities.
The ad-hoc source path and version-1 reactive/live-query modules reject
operational families until those surfaces receive their own versioned
presence-selection contracts.

Version 2 executes `is null`, `is not null`, `exists`, and binary UTF-8
`prefix` predicates only through explicitly declared operational indexes. For
example:

```riffql
query SearchDocuments(
    $organization_id: Document.organization_id,
    $title_prefix: Document.title,
) {
    many documents from Document
        where organization_id == $organization_id
          && title prefix $title_prefix
        order by title asc, document_id asc
        take 25
    return Found { documents: documents { document_id title } }
    outcomes Found
}
```

`is null` matches only an explicitly stored null. `is not null` matches only a
present non-null value. `exists` matches both explicit null and present
non-null values; it does not match a field missing from an older compatible
record. The compiler requires `presence(field)` on the selected index so these
three states cannot collapse during planning or execution.

Binary prefix lookup compares the exact UTF-8 bytes of the original string and
requires `text_key(field, binary_utf8_v1)`. It performs no case folding,
normalization, locale collation, tokenization, or relevance scoring.
`text_key(field, unicode_fold_v1)` instead applies the frozen Unicode 17.0.0
NFKC plus full non-Turkic case fold to stored and submitted strings through one
shared implementation. Equality, membership, range, complement, prefix, and
order compare folded bytes, while returned fields retain the original
authorized string. Neither profile uses a runtime locale or caller-supplied
normalizer.

That declared text-key component may also provide ordinary bounded ordering
without a prefix predicate. For example, an index
`(organization_id, title, document_id) text_key(title, binary_utf8_v1)` proves
`order by title asc, document_id asc` after the partition equality, and proves
the wholly reversed descending order as well. Ordering is by the original
canonical UTF-8 bytes: `doc-3` sorts before `doc6`. A plain string index retains
RiffDB's canonical length-first value order and is not reinterpreted as a text
key. With `unicode_fold_v1`, ordering uses the frozen folded bytes instead. The
compiler still requires the complete index suffix and deterministic key
tie-breaker, and an opaque continuation remains bound to the exact plan,
direction, text profile, index epoch, authorization, and snapshot.

Exact equality consumes one complete declared text-key component as an index
prefix. This permits progressively narrower compiled queries to reuse one
declared index: `(organization_id, relation, user, document_id)` with text keys
on `relation` and `user` proves both `order by relation, user, document_id` and,
after `relation == $relation`, `order by user, document_id`. Binary equality
compares exact UTF-8; Unicode-fold equality compares the frozen folded bytes.

Bounded `in` may consume one declared index component either when that component
is the first remaining order term or when it is a non-partition prefix component
followed by the remaining index `order by` suffix (for example,
`status in $statuses` followed by `order by updated_at desc, ticket_id desc` on
`(organization_id, status, updated_at, ticket_id)`). When `in` precedes trailing
order columns, the executor performs a bounded k-way merge across the distinct
canonical set values with one shared page limit, scan budget, and opaque cursor.
Single-partition bindings may also declare mixed `asc`/`desc` directions across
the ordered index suffix, executing a bounded in-memory group merge within the
Whole-request scan ceiling. Submitted sets are sorted and deduplicated once, and
an empty set returns an exact empty page without storage work. Multiple
non-partition `in` dimensions in one binding and an `in` predicate followed by
another filtered index component remain rejected rather than forming a Cartesian
prefix product or a residual filter.

The ordinary executable component matrix is closed: canonical components
support exact equality, bounded membership at the first remaining order term,
canonical order, and typed intervals for order-preserving `i64`, `u64`,
`timestamp`, `date`, `uuid`, and enum components; presence components support
state selection and explicit state placement; `binary_utf8_v1` supports
equality, bounded membership, leading-byte prefix, bytewise interval and
complement predicates, and bytewise order; `unicode_fold_v1` supports the same
roles over its frozen folded bytes. A lower and upper comparison form one
half-open physical interval. `!=` forms at most two disjoint complement
intervals. Inclusive source bounds are normalized around the complete encoded
component before storage traversal, and the interval component must be the
first remaining total-order term.

All intervals in one query share a single page limit, continuation probe, scan
budget, cursor, and output budget. Reverse traversal reverses both interval
order and the rows inside each interval. Contradictory submitted bounds return
an exact empty page without scanning. Canonical length-prefixed strings do not
preserve logical text comparison and therefore cannot prove a range; declare
`text_key(field, binary_utf8_v1)` for exact valid UTF-8 bytewise interval
semantics, or `text_key(field, unicode_fold_v1)` for folded-byte interval
semantics. Physical ordered bytes never replace the returned logical string,
and the database performs no token parsing, normalization, or collation.
Multiple interval dimensions, overlapping unions, intersections, skip scans,
and post-page residual predicates remain unavailable.

## Exact indexed result sets (language version 4)

An application that needs an exact whole-population total and numeric offset
may declare the closed exact-result shape. It is available only for a bounded
`binary_utf8_v1` text index, partition-aligned or bounded-row-policy admission,
and one compiler-proved total order with the entity key as the unique tie-breaker:

```riffql
query SearchUsers(
    $organization_id: User.organization_id,
    $needle: User.name,
    $active: User.active?,
    $limit: Limit<499> = 50,
    $offset: u64 = 0
) {
    many users from User
        where organization_id == $organization_id
          && when $active { active == $active }
          && name contains $needle
        order by name asc, user_id asc
        take $limit offset $offset

    aggregate total from users { exact_count() as value }

    return Found {
        users: users { user_id name }
        total: total { value }
    }
    outcomes Found
}
```

The same provider epoch supplies `users` and `total`. `exact_count()` counts
the complete authorized matching population, not the returned page or a
candidate cap. `offset` is a direct indexed ordinal: zero selects the first
row, exact-end and beyond-end return an empty page with the unchanged exact
total, and no earlier row or cursor page is read or discarded. Offset stability
is scoped to the selected snapshot; a later current-snapshot request may see
intervening writes.

When the selected role carries a row predicate, the background provider first
evaluates one bounded authoritative candidate set under the current capability
revision. Only admitted rows enter its count, order, and ordinal structures.
This is not request-time filtering: each capability revision selects separate
derived state, and a revision change requires fresh activation before release.

Healthy binary-text and exact-predicate providers replay retained V3 receipt
post-images in bounded passes of at most 64 application commits and one source
byte page. Missing receipt history, oversized indivisible groups, and changes to
indexed policy dependencies can require a complete snapshot rebuild. Attached
followers currently use that rebuild path because they retain applied progress
without the primary's receipt history. Provider checkpoints keep their existing
complete encoding and validation.

Background rebuilds read rows, catalog evidence, and row-policy evidence from
one captured authoritative view. A healthy prior provider stays selected while
its replacement is prepared, and the replacement checkpoint is reopened and
validated before selection. The provider reports its actual captured frontier;
Latest requests still require that frontier to equal their captured application
head and may receive a typed freshness refusal while it lags.

The closed predicates are `==`, `starts_with`, `ends_with`, and `contains`.
They compare exact UTF-8 bytes; missing and null values do not match, and an
empty needle is rejected. The compiler refuses absent indexes, unsupported
policy shapes, non-total orders, excessive bounds, and any combination the
provider cannot prove. There is no scan, page-walk, client-filter, approximate
count, or fallback execution path.

The current public source shape admits the complete partition equality, one
exact-text predicate, and at most one top-level optional typed equality guard.
The guard must use the same optional parameter on both sides, target a distinct
entity field, and compile in every presence member against declared indexes.
When absent, the V3 provider uses its complete admitted posting family; when
present, it selects the disjoint canonical-value posting family before count
and ordinal selection. Additional, required, disjunctive, or otherwise
unimplemented predicates are rejected at their source span and are never
retained only as metadata or silently omitted by execution.

Ascending and descending text orders are separate compiler-fixed named plan
members; callers pass no field name or sort expression. Both append the
complete ascending entity-key tie breaker. Applications that need several
operator/order choices declare several named queries, preserving a finite
generated surface rather than accepting an arbitrary query structure.

Exact-result requests currently start a fresh one-page result and therefore do
not accept an ordinary query cursor. A causal minimum may be supplied through
the normal generated read-after-commit option. Rebuild and capacity return
temporary query unavailability; divergence, retired snapshots, and an
unsatisfied freshness floor return the typed `RDB-PROJECTION-0101` through
`RDB-PROJECTION-0103` application errors.

## Bounded exact aggregates (language versions 2 and 8)

Version 2 also reserves a closed aggregate declaration over one earlier,
bounded collection binding:

```riffql
query TicketSummary($organization_id: Ticket.organization_id) {
    many tickets from Ticket
        where organization_id == $organization_id
        order by ticket_id asc
        take 50

    aggregate summary from tickets {
        group by status, priority
        count() as ticket_count
        sum(story_points) as total_points
        min(created_at) as earliest
        max(updated_at) as latest
    }

    return Found {
        summary: summary {
            status
            priority
            ticket_count
            total_points
            earliest
            latest
        }
    }
    outcomes Found
}
```

The grammar is deliberately closed: a query may declare at most 16 aggregate
results, each with at most eight grouping keys and 16 measures. Version 2
provides `count()`, `sum(field)`, `min(field)`, and `max(field)`. Additive
language version 8 is selected when a query uses any of:

- `count_present(field)`, which excludes canonical `NoValue`;
- `count_distinct(field)`, which includes `NoValue` as one exact typed value;
- `count_distinct_present(field)`, which excludes `NoValue`;
- `mean(field)`, which returns `ExactMeanV1 { total, count }` without division,
  rounding, or floating point;
- `any(field)` and `all(field)` over required or optional Boolean fields (`bool`
  and `bool?`, skipping `NoValue`);
- `sum(field)` and `mean(field)` over optional numeric fields (`i64?`, `u64?`,
  `decimal<P,S>?`) and fixed-currency `money<C>` / `money<C>?` fields (widened
  to `decimal<39,2>` at fixed scale 2, skipping `NoValue`);
- conditional per-measure `where <predicate>` filters (`count() where status ==
  TicketStatus.Open as open_count`, `sum(amount) where ... as ...`);
- deterministic UTC temporal grouping buckets `hour(ts)`, `day(ts)`, `week(ts)`
  (ISO Monday 00:00:00 UTC), `month(ts)`, and `year(ts)` in `group by` with
  optional `as <alias>`, plus `as <alias>` on plain group keys and aggregate
  `return` field selections;
- post-aggregation `having <predicate>` filters over group keys and measures,
  `order by <key_or_measure> asc|desc [nulls first|last]` sorting, and top-N
  `take <N>` truncation when `order by` is declared;
- exact nearest-rank order statistics `median(field)` (or `p50(field)`),
  `p90(field)`, `p95(field)`, and `p99(field)` over non-null ordered scalars;
- source-order positional selectors `first(field)` and `last(field)` over
  non-null scalars;
- exact fixed-scale population standard deviation `stddev(field)` (or parser
  alias `variance(field)`) over numeric and `money<C>` fields via checked
  integer square root (`u128::isqrt`) without floating point;
- bounded scalar collections `collect(field)` and `collect_distinct(field)`
  returning `List<T>` capped by the 256-element per-measure budget; or
- per-parent nested rollups `aggregate <name> from <child_binding> per <parent>`
  folding a `for each <item> in <parent>` expanded binding per parent row and
  nesting the rollup inside `<parent> { ... }` in `return`.

Function names, input fields, aliases, grouping keys, and the source binding
are source declarations; callers cannot submit any of them at runtime.

This syntax and its version-3/version-11 query-module representations are
executable for named queries. Finite-family compilation resolves every grouping,
filter, `having`, `order by`, and measure field, derives result types, includes
all source fields in the authorization union, clamps grouped output to the
source row limit, and seals the descriptors and cost ceiling into module
identity. The ordinary version-1 compiler still rejects aggregate declarations
with `RDB-QP008`.

The selected source access and every aggregate fold run inside the same
authoritative read snapshot. `count` and `sum` return zero for an empty whole
set (or an empty per-parent rollup); `min`, `max`, `median`/`p50`..`p99`,
`first`, and `last` return absence; `collect` and `collect_distinct` return an
empty list. Integer, fixed-decimal, and `money<C>` sums and `stddev` use
checked 128-bit integer arithmetic and cross the public boundary as an exact
decimal with the source scale (`2` for `money<C>`) and no floating-point
approximation. Overflow, group-bound exhaustion, fuel exhaustion, or a
malformed backend row withholds the complete query result—there is no partial
aggregate response.

The exact aggregate core independently bounds admitted rows, groups, distinct
values per measure/group, partial-state bytes, checked arithmetic operations,
scans, result cells, and encoded output. Empty distinct and present counts are
zero; empty `mean` is `{ total: 0, count: 0 }`; empty `any` is `false`; and
empty `all` is `true`. A bound or arithmetic failure refuses the whole query.

Grouped rows are ordered by the declared `order by` clause (with canonical
group-key tie-breaking) or by the canonical encoded group key when `order by` is
omitted. Their count is clamped by the source `take` value (including a
submitted `Limit`), by the product of the grouping keys' finite
`enum`/`bool`/`optional` domains when the source `take` exceeds 256, or by an
explicit `group by ... take <N>` cap. When `group by` is paired with `order by`,
`take <N>` truncates the sorted groups (after `having`) to the top `N`; without
`order by`, exceeding an explicit `group by ... take <N>` cap at runtime
withholds the complete aggregate result rather than silently truncating
unordered groups. Aggregate live watches remain a separate future surface:
current reactive compilation accepts only an ordinary single access program and
cannot substitute one operational-family member.

## Symbolic catalog schema

The versioned application-catalog response model is frozen as
`riffdb.application-catalog/v1` with at most 100 authorized symbols per page.
It can represent contracts, enums, entities, fields, relationships, indexes,
commands and outcomes, events, query modules and queries, roles, generated
operations, and a closed feature-preflight registry. Paths contain names only;
types and source-relative spans are bounded.

The type deliberately has no hidden or total count, per-symbol visibility bit,
numeric compiler ID, capability record, raw IR, storage key, source text, or
filesystem path. Unauthorized and nonexistent symbols therefore have the same
representation: absence from the authorized page. The exact registry and its
forbidden-field ledger are frozen in
`fixtures/riffql/application-catalog-schema-v1.json`.

The catalog is available through the public
`ApplicationQueryService.GetApplicationCatalog` RPC, the Rust client's
`get_application_catalog` method, and the `riffdb_application_catalog` MCP
tool. Each request selects an active or exact contract, requests between 1 and
100 visible symbols, and may carry the preceding opaque cursor. MCP uses the
same canonical 32-character lowercase cursor spelling as its other bounded
discovery tools.

Catalog access requires contract-read authority. Command and named-query
symbols are then filtered by the caller's exact operation grants before the
page is formed. A continuation is bound to the principal, exact contract,
active query-module identity, requested limit, and prior visibility. A later
authorization change may only narrow subsequent pages. Invalid, expired,
cross-principal, or identity-stale cursors fail as invalid input; RiffDB never
falls back to a first page or discloses which hidden symbol changed.

The feature list is a closed preflight view of the selected application
surface. `available` means the exact compiler/runtime path implements the
feature; `unavailable` is an explicit result and must not be interpreted as
permission to emulate the feature with kernel reads or client-side scans.
