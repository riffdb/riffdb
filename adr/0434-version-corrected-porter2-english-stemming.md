---
adr: "0434"
title: Version Corrected Porter2 English Stemming
status: accepted
tier: guarantee
date: 2026-12-13
accepted: 2026-12-13
acceptance: 'maintainer, in session, 2026-12-13: Accept ADR-0434 as written and update FTS-002 (file hash 2683280976)'
requires: [ADR-0173, ADR-0339]
amends: [ADR-0173, ADR-0339]
supersedes: []
requirements: [FTS-002, FTS-004]
packages: [WP-911]
obligations:
  - id: OBL-0434-1
    package: WP-911
    proof: porter2_handles_consonantal_y_and_conditional_suffixes
    description: The corrected analyzer handles consonantal y and conditional suffixes while preserving positions.
  - id: OBL-0434-2
    package: WP-911
    proof: english_stem_versions_have_distinct_index_identities
    description: Changing only the analyzer version changes the compiled index identity.
review_triggers:
  - A prior analyzer changes output or accepts a checkpoint from another analyzer.
---
# ADR-0434: Version Corrected Porter2 English Stemming

## Context

The shipped English stemmer omits conditional suffix rules and recomputes
word regions during stripping. Correcting those rules changes posted terms.
FTS-002 and ADR-0173 require a new identity and a rebuild.

## Decision

1. Extend the closed FTS-002 set with `english_stem_v2` (tag 4). Keep
   `english_stem_v1` (tag 3), its output, and all existing identities frozen.
2. V2 applies the same Unicode 17 segmentation and fold, then pure Rust
   Porter2 with consonantal y, fixed regions, longest suffix selection and
   conditional li and ogi rules. Preserve positions and non-ASCII words.
3. Selecting V2 requires a new contract declaration and a rebuilt index.
   Bind the analyzer in bundle, plan and provider identity. Reject reuse
   of another version's checkpoints and cursors.

## Options considered

An in-place correction would let old postings answer queries with different terms.

## Consequences

Existing contracts keep their results. Applications opting into corrected
stemming pay for a rebuild.

## Standing design tests

- **Interface safety** keeps analyzer choice in the compiled contract. No
  request can change the analyzer or waive the rebuild.
- **Scale** keeps stemming linear in the admitted word length and preserves
  the existing term, posting and result ceilings.

## Checks

- Test both versions on the same words and compare compiled index identities.
- Round-trip both declarations and refuse mismatched provider checkpoints.
