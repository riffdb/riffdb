# Projection sources on catalog V3: SPEC text

> **Status: Superseded by `SPEC.md`.** ADR-0392 was accepted and its verbatim
> normative passages from section 1 below were installed into `SPEC.md` in the
> acceptance commit. `SPEC.md` is authoritative; this page is retained only as
> historical reference.

Annex to accepted ADR-0392. The text of this page at the revision the
maintainer accepted is part of that record. It held the exact `SPEC.md` text
that the record's acceptance commit installed; no package applies SPEC wording
for this record later.

## Acceptance-commit mechanics

ADR-0384, ADR-0387 and ADR-0380 are accepted before ADR-0392, which requires
them. The ADR-0392 acceptance commit touches only `adr/**`,
`work_packages.yaml` and `SPEC.md`, and does all of the following together:

1. Sets ADR-0392 `status: accepted`, `accepted:` and `acceptance:`, and
   regenerates the index.
2. Applies section 1 verbatim, after the earlier records' SPEC edits are in
   `SPEC.md`, in this order: (a) the append to `PRJ-004`; (b) the paragraph
   after `PRJ-004`, replaced whole. Existing `req:` tags on the replaced
   paragraph stay; WP-993, which moves follower projection state to the
   sidecar, re-checks them.

A later commit marks this page superseded by `SPEC.md`.

## 1. SPEC text

**(a) `PRJ-004`.** Append, after "Derived state MUST NOT establish or repair
that source's authority.":

A source MUST be evaluated from every commit when all are retained, and
otherwise from the identity's selected published source plus every retained
commit after it; a retention-pruned range whose authoritative tombstone records
zero events counts as read. A projection whose pruned input no exact source
covers MUST be reported `SourceUnavailable` in status and queries with its
retained point and in health, and one whose source would exceed the database's
source charge budget MUST report a typed finding naming that budget; retention
MUST stay held for either, and either MUST NOT be served from an origin later
than the first commit.

**(b) The paragraph after `PRJ-004`.** Replace the paragraph beginning "The
follower-only columnar-view amendment in section 4.10" with:

The follower-only columnar-view amendment in section 4.10 explicitly qualifies
PRJ-005 through PRJ-009 for disposable, independently validated follower V2
views. It permits no locally originated follower columnar control or columnar
generation write. A follower's history-projection generations and their
controls are local derived state in its own sidecar, seeded from replicated
sources (ADR-0324 decision 19); no follower writes projection state to its
authoritative store, and a follower's acknowledgement of a durable frame MUST
NOT wait for projection replay, except where ADR-0380 decision 10's generation
swap requires it. The primary requirements below remain unchanged.
