---
adr: "0426"
title: Language Front Ends Refuse Malformed Source With Located Diagnostics
status: accepted
tier: surface
date: 2026-12-04
accepted: "2026-12-04"
acceptance: "maintainer, in session, 2026-12-04: exact text accepted as it stands at 06ea08651"
requires: [ADR-0002, ADR-0051]
amends: []
supersedes: []
requirements: [RQL-001, RQL-005, CMP-010, CMP-011, CMP-012]
packages: [WP-1024]
obligations:
  - id: OBL-0426-1
    package: WP-1024
    proof: index_option_after_unknown_field_is_a_diagnostic_not_a_panic
    says: An index option naming a field after an unknown index field is refused with RDB-C004 on the unknown field only; the compiler does not panic.
  - id: OBL-0426-2
    package: WP-1024
    proof: contract_explain_reports_unknown_index_field_instead_of_aborting
    says: riffdb contract explain on that source exits 2 with RDB-C004, never 101.
  - id: OBL-0426-3
    package: WP-1024
    proof: reference_arity_mismatch_is_a_diagnostic_not_a_panic
    says: A reference whose source and target field lists differ in length is refused with RDB-C018 on the reference name.
  - id: OBL-0426-4
    package: WP-1024
    proof: expression_at_the_parser_nesting_limit_is_not_an_internal_invariant
    says: A contract expression past the shared depth rule is refused at the parser with RDB-S006, never RDB-C023.
  - id: OBL-0426-5
    package: WP-1024
    proof: string_literal_control_escapes_survive_canonical_formatting
    says: A RiffQL string with \b or \f compiles into a module, and its canonical spelling reparses.
  - id: OBL-0426-6
    package: WP-1024
    proof: literal_type_mismatch_points_at_the_literal
    says: RDB-QP001 for a mistyped literal spans the literal, frozen by fixtures/riffql/literal-type-mismatch.snapshot.
  - id: OBL-0426-7
    package: WP-1024
    proof: long_predicate_operator_chain_is_refused_not_a_stack_overflow
    says: An 8,000-term && chain is refused as an invalid query on a 2 MiB thread instead of aborting the process.
  - id: OBL-0426-8
    package: WP-1024
    proof: riffdbd_refuses_an_over_deep_riffql_expression_and_stays_up
    says: A real riffdbd refuses that chain with RDB-QS006 on query check and with the invalid-query error RDB-QUERY-0101 on query module deploy, stays up, and then checks a query at the bound.
review_triggers:
  - A contract, RiffQL or reactive expression bound differs from checked expression IR's MAX_EXPRESSION_NESTING, or one counts levels differently.
  - A recursive walker over a parsed expression receives a tree the parser did not bound.
  - A diagnostic produced from compiler-generated text (a canonical form, a lowering) is reported with spans or as the author's error.
  - A local authoring command renders a diagnostic without the source path and line and column when it holds the source text.
---
# ADR-0426: Language Front Ends Refuse Malformed Source With Located Diagnostics

## Context

A language-defect hunt found six ways malformed or merely large source escapes
the front ends' diagnostics (RED tests in
`crates/riffdb-cli/tests/language_front_end_regressions.rs`). Two contract
shapes panic the compiler, so `riffdb contract explain` exits 101 and the LSP
crashes: an index option after an unknown index field, and a `reference` whose
field lists differ in length. A contract expression the parser accepts is
refused by IR construction as internal `RDB-C023`, because the parser counts a
leaf as depth 0 and IR counts it as 1. The RiffQL formatter writes `\b` and
`\f` as `\u0008`/`\u000c`, which the lexer refuses, so module compilation
refuses a valid query with spans into its own canonical text. `RDB-QP001` for a
mistyped literal is reported at `0..0`. Finally, RiffQL bounds only delimiter
nesting: precedence climbing builds an `&&` chain iteratively, so a 160 KiB
8,000-term chain, inside every source and token bound, becomes an 8,000-level
tree that the planner, formatter and drop recurse over until a 2 MiB async
worker overflows and `riffdbd` aborts. Reactive predicates are bounded only by
4,096 nodes, about 1,000 levels. Separately, `riffdb contract explain` locates
diagnostics as `<contract>:<byte span>`, while every other local authoring
command shows the source path and `line:column`.

CMP-012 makes a panic on user input a defect, CMP-010 and RQL-005 require
actionable located diagnostics, and RQL-001 forbids unbounded recursion.

## Decision

1. **Index options.** An index option's field is resolved to its field id and
   located among the index's resolved fields. An unknown index field yields
   only `RDB-C004` on that field; an option naming a field outside the index
   yields `RDB-C004` on the option's field, as before.
2. **Reference arity.** Partition routes are compared only when a reference's
   source and target lists have equal length, and the comparison never indexes
   past either list. A mismatch yields only `RDB-C018` on the reference name.
3. **One expression depth rule.** Contract, RiffQL and reactive expressions
   count depth as checked contract IR does: a leaf (literal, path, parameter,
   operand) is one level, each unary or binary operator, `is null`, `exists`
   and `when` guard adds one, and parentheses add none (the lexers bound their
   nesting separately). The limit is 32 in all three, equal to
   `MAX_EXPRESSION_NESTING`. The contract parser keeps `MAX_NESTING_DEPTH = 32`
   under this rule, so exactly what IR accepts parses; deeper is `RDB-S006`.
   An IR depth rejection is `RDB-C020` with the new closed resource
   `expression_nesting` at the expression's span, never `RDB-C023`.
4. **The RiffQL chain bound is 32.** `MAX_EXPRESSION_DEPTH = 32` is enforced
   while precedence climbing combines each operator, refusing with `RDB-QS006`
   ("RiffQL expression depth limit exceeded") spanning the expression that
   crossed it. 32 matches the contract parser's existing `RDB-S006` bound and
   the IR limit, so an expression has one limit wherever it is written: 31
   comparisons joined by `&&`. A long equality list belongs in `field in $set`.
   A 32-level recursion fits easily in a 384 KiB release thread stack, so
   every walker (planner, resolver, formatter, LSP, drop) is bounded by the
   parse; lowering adds at most two levels for an existence clause. Reactive
   predicates take `MAX_PREDICATE_DEPTH = 32` and refuse with `RDB-RS001`.
5. **Canonical round trip.** The formatter spells U+0008 and U+000C as `\b` and
   `\f`; with that, every string the lexer admits has an accepted spelling.
   Module compilation already parsed and planned the author's source, so a
   canonical form that fails to reparse, replan or reformat to itself is a
   compiler defect: it is refused as the new `QueryModuleErrorKind::
   CanonicalFormMismatch`, `RDB-QM011` (`internal_invariant`,
   `contact_operator`), with no diagnostics and therefore no span into text the
   author never wrote.
6. **Literal spans.** Each collected predicate comparison carries its value's
   span; `RDB-QP001` for a mistyped literal spans that literal.
7. **Explain location.** The code is wrong, not the handbook. `riffdb contract
   explain` builds diagnostics as `application check` does: the path, then
   `line:column` from the exact text compiled, with JSON keeping the byte
   `span` and `json-v2` adding `location`. A path under the working directory
   is shown relative to it, any other by its file name, so no absolute local
   path is echoed; standard input is `<contract>`. The handbook example, which
   showed a byte range where the CLI prints `line:column`, is corrected.
8. **List bounds.** In `list<T, a..b>` the minimum and maximum each span their
   own digits.
9. **Compatibility.** No wire, durable, IR or hash byte changes. A contract that
   compiled before still compiles; one IR already refused now fails at parse.
   A RiffQL query or reactive predicate deeper than 32 levels, previously
   accepted, is refused; a deployed module containing one fails recompilation
   on upgrade, which pre-1.0 policy accepts. `CompilerBoundResource` and
   `QueryModuleErrorKind` each gain one variant.

## Standing design tests

- **Interface safety:** no option, flag or request field raises or skips the
  depth bound, and no source can reach a panic or abort in the front ends.
  Diagnostics stay value-free; the new path rule removes, not adds, local path
  disclosure.
- **Scale:** expression trees and every recursion over them are bounded by a
  constant 32 levels; the depth is tracked in O(1) per operator during parsing.

## Checks

- The seven un-ignored RED tests, plus parser-limit, formatter-totality and
  worker-stack tests, all deep-input tests on a 2 MiB thread or a re-executed
  child; the depth tests in `crates/riffdb-riffql-syntax/tests/bounds.rs` and
  `crates/riffdb-reactive-syntax/tests/reactive_syntax.rs`.
- `riffdbd_refuses_an_over_deep_riffql_expression_and_stays_up` against a real
  daemon; `contract_explain_locates_a_diagnostic_at_its_path_line_and_column`.
- `fixtures/riffql/literal-type-mismatch.snapshot`; `./scripts/check-generated`.
