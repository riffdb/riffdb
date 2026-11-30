---
adr: "0412"
title: Causal Vector Reads Wait for the Token, Not the Head
status: accepted
tier: guarantee
date: 2026-11-30
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text accepted as it stands at 92db28b3f'
requires: [ADR-0086, ADR-0091, ADR-0372]
amends: []
supersedes: []
requirements: [VEC-005, VEC-010, VEC-011]
packages: [WP-1004]
# No deferred obligation: no proof exists before building. Each planned proof
# named under Checks is tagged with the requirement it proves when WP-1004
# lands.
obligations: []
review_triggers:
  - A vector read under Causal, AdmissionHead or Available is refused because the projection epoch is behind the storage head while it satisfies its own class.
  - A candidate is ranked with a vector or model version other than the one reflected at the reported frontier.
  - The vector freshness wait is bounded by anything other than the declared wait and the request deadline, or a size-bound refusal is reported as FreshnessUnsatisfied.
---
# ADR-0412: Causal Vector Reads Wait for the Token, Not the Head

## Context

ADR-0086 decision 3, which VEC-005 makes binding on vector projections, says
`Causal(commit_token, max_wait)` serves "only once the projection contains at
least the supplied commit token" and `Available` serves current projection
state "with no staleness guarantee". The primary instead serves a vector read
only when the published projection epoch E equals the storage head H at the
moment the admission evidence is read
(`crates/riffdb-server/src/columnar_vector_view.rs`,
`!allows_lag && evidence_head != epoch`). Only `Bounded` sets a lag bound, so
`Causal`, `AdmissionHead` and `Available` all require E == H. The service wait
(`execute_vector_projection_with_freshness` in
`crates/riffdb-service/src/symbolic_query.rs`) re-runs the read on each
projection publish, so under any concurrent write it chases a moving head.
With one writer in another organization at about 30 writes per second, every
causal read of the caller's own committed write was refused after the full
5 s `max_wait_ms` (60 of 60). With no other writer, 60 of 60 were served in
about 126 ms. WP-973's endurance campaign saw 40 to 70% refusals at the
primary and none at followers. Ordinary projected reads (`fetch_columnar_projection_candidate_rows`) already
wait only for the token.

E == H exists because the current-model and presence set used for
admission is read from storage at H, while vectors come from the projection
at E. A candidate re-embedded after E would be ranked with its vector at E
but admitted on its model at H. Removing the check needs a rule for that
case, which is why this is a record and not a bug fix. The evidence read at
H already carries what the rule needs: each candidate's current embedding
write is a `StoredVectorEmbeddingWriteV1` holding the commit that wrote the
vector and its model (`crates/riffdb-storage-api/src/vector_evidence.rs`),
assigned that commit's sequence when the embedding changes. It reaches the
admission step as `VectorInspectionCandidateV1::embedding_write`, which
today reads only the model and ignores the sequence.

## Decision

1. **Serve condition.** `Causal` serves once E is at or after the token,
   `AdmissionHead` once E is at or after the captured admission head,
   `Bounded` when its declared lag holds, and `Available` without a lag
   refusal. No class requires E to equal H.
2. **One frontier.** The response reports frontier E. A candidate is ranked
   with its vector at E. It is admitted only when, in the evidence read at H,
   it is present, passes row policy, has the current model, and the commit
   of its current embedding write is at or before E. Its vector and model at
   E are then the ones checked at H. A candidate whose embedding write is
   after E is left out of that answer. It is never ranked with a vector
   whose model was not checked. No durable format changes.
3. **Wait.** The read waits only for its own class's condition. The bound is
   the query's declared `max_wait_ms`, or the existing 250 ms exact-provider
   wait for `AdmissionHead`, clamped by the request deadline. Projection
   publishes that do not advance E do not shorten the wait. On expiry the
   read returns the typed `FreshnessUnsatisfied` (`RDB-PROJECTION-0103`).
4. **Error class.** A partition whose admission candidates exceed the
   candidate ceiling is refused at once as `QueryUnavailable`
   (`RDB-QUERY-0102`), the code a vector source that cannot serve already
   returns. It is not reported as `FreshnessUnsatisfied` and is not retried
   by the wait.

## Options considered

1. **Keep E == H:** rejected. It contradicts ADR-0086 decision 3, and under
   continuous writes it refuses every read.
2. **Admit on model at H without the write bound:** rejected. It can rank a
   candidate with an old-model vector, breaking VEC-010's same-frontier
   comparison.
3. **Admit at E without storage at H:** rejected. Storage opens only its
   current committed state; `open_owned_snapshot` takes no commit position,
   and redb savepoints are unused. A projection row holds only the entity
   version and projected cells, and the model appears only in the
   projection definition, so the projection cannot show a row's model or
   embedding commit at E. Either route is a durable-format change.

## Consequences

- Read-your-writes holds on the primary for vector reads at any write rate
  the projection keeps up with, as it already does on followers.
- A candidate re-embedded after E is missing from that one answer until the
  projection reaches its write. Callers needing it pass that commit's token.

## Standing design tests

- **Interface safety:** no option is added. A caller cannot opt out of the
  token wait, the row-policy check at H, or organization scope.
- **Scale:** the wait is bounded by the declared wait and the deadline. The
  admission evidence keeps ADR-0372's 500-row pages and candidate ceiling.

## Checks

- A public-boundary test in `tests/replication_follower/`: with a writer in
  another organization, a causal nearest read of the caller's own write is
  served with frontier at or after its token; a token above the head is
  refused `FreshnessUnsatisfied` after the declared wait.
- A server test: a candidate re-embedded after E is excluded, and one
  embedded at or before E is ranked.
- `tests/replication_follower/columnar_reads.rs` `nearest()` drops its 20 s
  `FreshnessUnsatisfied` retry loop.
