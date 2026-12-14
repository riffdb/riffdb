# Long-value pattern search

`long_pattern_v1` is RiffDB's exact, bounded pattern facility for strings that
are too large for ordinary operational text keys. It participates in a named
RiffQL candidate binding before final root authorization, ordering, limit, and
cursor selection. It is not tokenized search, SQL, a backtracking regular-expression
engine, or a request-time fallback scan.

## Declare the provider

A contract attaches one provider to one bounded string field and freezes every
operator, matching profile, lifecycle setting, and resource ceiling:

```riff
pattern_index by_name_pattern(
  name,
  profile unicode_fold_v1,
  operators (equals, starts_with, ends_with, contains, like, ilike,
    not_like, not_ilike, matches_regex),
  max_source_bytes 8000,
  max_matched_bytes 144000,
  max_rows 4096,
  max_total_matched_bytes 16777216,
  max_grams_per_row 8000,
  max_distinct_grams 32768,
  max_postings 65536,
  max_postings_bytes 8388608,
  max_pattern_bytes 8000,
  max_pattern_atoms 8000,
  max_candidates 4096,
  max_verification_bytes 16777216,
  max_results 4096,
  staleness_slo 60,
  replay_age_seconds 86400,
  replay_bytes 1073741824,
  replay_backlog 100000,
  retained_generations 8
)
```

All values are checked compiler input and provider identity, not caller cost
controls. Source strings may be at most 8,000 UTF-8 bytes. Unicode folding can
expand the retained matched form, so its independent maximum may be as high as
144,000 bytes. The provider does not widen RiffDB's 4,096-byte storage-key
ceiling and does not copy quadratic substring keys.

## Use it before root ordering

The provider is named only in compiled query source. Generated clients submit
the typed pattern, ordinary invariant parameters, page limit, and opaque cursor;
they cannot choose a provider, gram, matcher, scan, sort field, or budget.

Declare the pattern parameter with the provider field's type, for example
`$name_pattern: Experiment.name`. An explicit bounded string with the same
bound, such as `$name_pattern: string<500>`, is equivalent. RiffDB resolves
both forms to the exact contract value type and rejects an unknown field or a
mismatched bound at the parameter or predicate source span.

```riffql
candidates matching_experiments: Experiment.experiment_id
    from intersect {
        ExperimentTag.experiment_id using by_tag_digest
            where scope == $scope
                && tag_key == $tag_key
                && value_digest == $tag_digest,
        Experiment.experiment_id using by_name_pattern
            where scope == $scope
                && name ilike $name_pattern,
    }
    within 4096
    else IntegrityFailure

many experiments from Experiment
    where scope == $scope
        && experiment_id in matching_experiments
    order by last_update_time desc, experiment_id asc
    take $limit after $after
    else IntegrityFailure
```

Every source completes and deduplicates before the set intersection. RiffDB
then hydrates the complete root candidate population in one authoritative
snapshot, reapplies root policy, derives every total-order key, and sorts before
selecting the page or minting a cursor. It never filters a pre-paginated root
page or stops when it has found enough rows for the requested limit.

## Exact matching semantics

`binary_utf8_v1` compares canonical UTF-8 bytes. `unicode_fold_v1` applies the
pinned Unicode fold before matching. Equality and literal `starts_with`,
`ends_with`, and `contains` do not interpret wildcard characters.

For `like` and `ilike`, `%` matches zero or more matched-form Unicode scalar
values and `_` matches exactly one. Backslash escapes only `%`, `_`, and
backslash; an incomplete or different escape is refused. Matching uses bounded
linear-space state.

For `matches_regex`, RiffDB compiles the pattern into a backtracking-free
Thompson NFA. The compiler admits up to 1,024 pattern bytes, 64 nested groups
and 256 states, subject to the index's declared limits. Backreferences and
lookaround are unsupported. Required literal runs supply three-byte grams for
the postings prefilter. For example, `a{3,5}` requires `aaa`, while `a{2,5}`
can match without it. If no gram is mandatory, the provider uses its bounded
scan. The NFA verifies candidates in linear time.

```riffql
candidates matching_experiments: Experiment.experiment_id
    from Experiment.experiment_id using by_name_pattern
        where scope == $scope
            && name matches_regex $name_pattern
    within 4096
    else IntegrityFailure
```

Matched rows can also project bounded, valid UTF-8 codepoint-window snippets
(`extract_pattern_snippet_v1`, up to 64 codepoints and 512 bytes) with `<<...>>`
match markers.

Digests and mandatory three-byte literal grams are candidate filters only.
Every candidate's complete retained matched value is verified before membership,
so hash collisions and gram false positives cannot alter results. A short or
wildcard-only pattern with no mandatory gram performs a compiler-bounded scan
of retained provider values, never an authoritative entity scan.

Negated membership is expressed as candidate `difference` from a complete,
policy-authorized positive universe. A direct `not_like` or `not_ilike`
provider source is refused because complementing only provider-visible rows
could reveal hidden membership.

## Lifecycle and bounds

Background workers build policy-aligned provider state from one exact
authoritative snapshot and atomically activate a checksummed generation. A
request uses only a ready generation whose descriptor, schema, policy shape,
plan, history incarnation, frontier, and work observation match the compiled
query. On first use or catch-up, RiffDB registers every compiler-bounded
provider participant together and waits within the request deadline and its
finite server-owned readiness ceiling for the background worker to publish a
sufficient generation. Current authority is revalidated after every wait.
Callers cannot select the worker, cadence, ceiling, provider, or fallback, and
the request path never performs the rebuild itself.

The worker serves partitions that a request is waiting on first: a newly
registered partition, or one whose reader needs a frontier the provider has not
reached yet. It serves them before, and again between, the rebuilds of
partitions that nobody is waiting on. The wait for a partition's first query is
therefore bounded by that partition's own build, plus at most one rebuild
already in progress. It does not grow with the number of registered partitions
or with writes to other partitions. The same scheduling applies to the
exact-text, exact-predicate, and tokenized-text (`text_index`) providers, which
share the worker.

If building, rebuilding, or freshness work does not finish inside that bound,
or if capacity exhaustion, corruption, stale state, or generation retirement
is observed, the query returns the corresponding typed refusal. A build or
rebuild that outlasts the readiness window returns the freshness refusal
`RDB-PROJECTION-0103` with `retry` / `retry_later` guidance, as the other exact
providers do, and first-party clients retry it within the query's
`maximum_attempts` and deadline. It never reports provider activation as
generic storage unavailability or as a contract problem, and never serves a
lower frontier or partial candidate population.

The provider and ordinary candidate sources share one admission-head-fenced
participant proof. For a finite partition set, that proof binds every
constituent generation even when partitions rebuild independently. A cursor
binds that participant set and the complete root order. If its authoritative
snapshot or provider generation can no longer be
served, continuation fails typed instead of switching to current state.

A live continuation retains the actual immutable provider values for each
compiled step and selected partition, independently of the discovery ring.
Resolved requests retain their own references. Expiry, successful replacement,
and cancellation release only their respective ownership; they preserve an
already captured request or the prior cursor when replacement fails. This does
not relax authoritative-snapshot availability or freshness checks.

Candidate, verification, result, replay, checkpoint, retention, root hydration,
policy, sort, and output work are independent. The structural page maximum is
65,534 rows with one reserved continuation probe, but the compiled query's own
maximum and the unchanged 4 MiB encoded-result and transport ceilings can make
the practical page smaller for wide rows.
