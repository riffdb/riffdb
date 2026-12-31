# Contributing and governance

RiffDB's safety lives in machine checks: architecture tests, byte-exact
fixtures, crash matrices, and human review of public and durable surfaces.
Its cost used to live somewhere else — four hand-written copies of the same
intent, in `SPEC.md`, `work_packages.yaml`, an ADR, and an obligations ledger,
reconciled by hand. Process v2, in force from 2026-09-02, keeps every machine
check and every human review trigger and makes the paper trail generated,
tiered, and derived from code: the ceremony a change owes follows the surface
it touches, and each fact is written once, in ADR front matter and
`governance/tiers.yaml`, where the tooling reads it.

## Tiers

`./scripts/classify-change` assigns a tier to every change from the paths it
touches, using the rules in `governance/tiers.yaml`. The first matching rule
wins for one file, and the tier of the change is the maximum over its files.
The commit message names the result in a `Governance-Tier: <tier>` trailer,
which may raise the computed tier but never lower it.

| Tier | When it applies | What it requires | Who reviews |
|---|---|---|---|
| internal | Everything not matched by a higher rule: implementation, tests, benchmarks, tooling, internal crates | Tests and acceptance only. No decision record; the commit message names the tier | The implementing agent |
| surface | Public and generated surfaces: `proto/**`, the syntax, IR, and compiler crates, the gRPC, MCP, and client crates, the CLI surface, `clients/**`, `templates/**`, `fixtures/**`, `release/**`, `SPEC.md`, `adr/**`, and the redb layout, key, codec, and format-upgrade modules | A short-form record (ADR v2, `tier: surface`, body at most 120 lines) and a passing acceptance run | A human reviews the fixture and generated diffs |
| guarantee | The guarantees themselves: the commit, conflict, idempotency, auth, policy, runtime, and invariant crates, the durable redb and storage-api boundaries, the MCP handler and observer, and `AGENTS.md` | A full record (ADR v2, `tier: guarantee`, body at most 200 lines) whose exact text a human accepts before merge, and a passing acceptance run | A human accepts the record text and reviews the change |

A package carries its own `tier`. `./scripts/acceptance --wp WP-NNN` warns when
the package tier and the computed tier disagree and fails when the package tier
is the lower of the two.

## Decision records

A v2 record opens with YAML front matter whose `adr:` key makes it a v2 file.
The front matter is the single source: index rows, package skeletons,
obligation tracking, and requirement links are derived from it, so a fact
belongs there once rather than in prose.

```yaml
---
adr: 0185
title: Short Title In Title Case
status: proposed            # proposed | accepted | rejected | superseded
tier: surface               # surface | guarantee
date: 2026-09-02
accepted: null              # the date a human accepted it
requires: [ADR-0093]        # records this one depends on
amends: []
supersedes: []
requirements: [REP-002, REP-003]
packages: [WP-746, WP-747]
obligations:
  - id: OBL-0185-1
    package: WP-746
    proof: follower_applies_exact_prefix_byte_faithfully
    says: A follower driven by the app-baseline workload holds a byte-faithful
      prefix.
review_triggers:
  - Any change to acknowledgement semantics or the write hot path.
---
```

The body has four sections: `## Context` (at most two paragraphs), `## Decision`
(numbered, one testable statement each), `## Standing design tests` (interface
safety and scale, both answered), and `## Checks` (the fixtures, tests, scripts,
and architecture checks that freeze the decision). A surface-tier body is at
most 120 lines. A guarantee-tier body may add `## Options considered` and
`## Consequences` and is capped at 200 lines. `adr/0000-template.md` is the
form; `./scripts/adr-new` writes it.

Acceptance is a human act, and it must be visible as one. A human sets
`status: accepted`, the `accepted:` date, and, for any record accepted on or
after 2026-09-12, an `acceptance:` reference naming who accepted it and how
(for example `maintainer, in session, 2026-09-14`). The decision is the
maintainer's; the mechanics need not be. An agent never sets `status: accepted`
on its own initiative, but once the maintainer has said a record is accepted
the agent makes the acceptance commit itself, quoting where and when in
`acceptance:`, rather than asking the maintainer to edit files. The commit
that accepts a record touches only `adr/**`, `work_packages.yaml`, and
`SPEC.md`, so acceptance never rides along with code.
`./scripts/check-acceptance-commits` enforces both rules on every commit in the
range and on the working tree; `governance/tiers.yaml` holds the date and the
allowed paths under `acceptance:`. Exact-text acceptance before merge is
required at guarantee tier. Direction approval is given once per program, not
per record.

Standing maintainer directives live under `directives:` in
`governance/tiers.yaml`, and `./scripts/brief` prints them at the top of every
package brief. Add one there rather than in a record when the instruction is
about how to work rather than what to build.

D-001 restricts new functionality records while WP-757, WP-760, and WP-772
remain open. It permits records needed for discovered high or critical issues.
Investigation and repair can proceed under existing accepted decisions;
changing an accepted decision or a SPEC MUST still requires exact-text human
acceptance. D-003 continues to govern implementation choices within those decisions.

`adr/README.md` holds the index between the `<!-- adr-index:start -->` and
`<!-- adr-index:end -->` markers. It is generated by `./scripts/adr-index
--write` and verified by `./scripts/adr-index --check`; do not hand-edit it.

## Work packages

A package still names the scope one agent may change and the gate it must
pass. New packages take this shape:

```yaml
- id: WP-800
  name: Short imperative name
  tier: surface                     # internal | surface | guarantee
  depends_on: [WP-746]
  objective: What this package makes true, in two or three sentences.
  requirements: [REP-002, REP-003]  # SPEC requirement IDs it proves
  required_adrs: [ADR-0185]
  allowed_paths: [crates/riffdb-storage-api/**, tests/**]
  deliverables:
  - One deliverable per line, each observable in the tree.
  exit_gate: The single observable condition that closes the package.
  standing_design_tests:
  - Interface safety: ...
  - Scale: ...
  acceptance_commands:
  - ./scripts/acceptance --wp WP-800
  - ./scripts/ci-all
```

`allowed_paths` names the crates a package may change; it is scope, not an
inventory of every file the change will touch. `./scripts/check-allowed-paths
--wp WP-NNN` always permits the consequence paths listed under
`scope.always_allowed_paths` in `governance/tiers.yaml` (the manifest, SPEC,
`Cargo.lock`, generated code, fixtures, tests, docs, release evidence,
templates, clients, examples, evaluations, scripts) and the package's own
records, so none of those need listing. A touched file outside scope fails the
check only when it sits on a surface- or guarantee-tier path; an internal-tier
file outside scope is reported as a warning. Paths are read at the base commit,
so entering another crate is a separate widening commit that precedes the
package change; it needs no approval, only that commit. On an unmerged branch
that rule has a known cost — the widening cannot serve as the branch's own
merge base, so sessions cherry-pick widenings to main and back-merge; the
recorded finding and the repair it proposes are in
[check-allowed-paths and the merge base](reviews/2026-09-23-allowed-paths-merge-base.md).
`./scripts/wp-new ADR-NNNN` prints one skeleton per
entry in the record's `packages:` list, with the tier taken from the record.

### Decision authority

An accepted record delegates every choice inside its Decision section to the
package that implements it. The implementer decides those choices and does not
ask. The test is: would the change alter the text of an accepted record's
Decision section or a SPEC MUST, or add a durable identity, public surface, or
guarantee that no accepted record names? If no, it is an implementation choice.
If yes, it is an architectural change: propose a record and stop.

Implementation choices are recorded, not approved. A commit that makes a
non-obvious choice lists it under `Decisions:` in the commit message, and the
closure block carries them all:

```yaml
  closure:
    status: complete
    completed_at: "2026-09-14"
    decisions_taken:
    - Activation installs the registry and V3 roots in one Immediate
      transaction; an erased root reopens fail-closed rather than as legacy.
```

The maintainer reviews `decisions_taken` once, when the package closes, which
is the only planned conversation per package. Only three conditions stop work
before then: the change would contradict an accepted decision or a SPEC MUST;
a SPEC 19.6 review trigger fires and no accepted record covers the change; or
two readings of an acceptance criterion would produce materially different
work. Every other question is batched into the closure report.

A closed set fixed by a record (attribution tags, enum variants, namespace
classes, error codes) is almost always incomplete on first contact with the
code. Until the format's first durable write outside the test tree, the
implementing package may complete such a set without asking: it records the
completion as an amendment in the record's own commit, touching only `adr/**`,
in the form `Amendment N (completed by WP-NNN on <date>): <what was added and
why>`, and lists it in `decisions_taken`. Removing or reinterpreting a member,
or completing a set after its first durable write, is a record change and
stops.

A patch-level or security-advisory bump of a dependency that an accepted
record already admits is likewise an implementation choice. Keep the exact
pin, run `cargo deny check` and `cargo audit`, and record the version, the
advisory or reason, and both results in `Decisions:` and `decisions_taken`.
If the pinning record names the exact version, update that one token in the
record's own commit with the same line. A new dependency, a minor or major
change to a pinned critical dependency, a feature-set change, or any bump
that alters a public or durable behavior still stops under AGENTS.md.

## Obligations and requirement tags

A new deferred obligation has exactly one form: an `OBL-NNNN-n` declaration
in the ADR header naming its package, a test function or `scripts/<name>`
proof, and the behavior it proves. The proof exists in code at acceptance,
not in prose. If it cannot exist yet, register the package first and accept
the record when the proof lands, or register the obligation as a requirement
ID owned by that package. Declarations accepted before the 2026-09-21 cutover remain visible
in the report while their packages are open and fail at package closure.
Records accepted from that date fail immediately if their proof is missing.

`./scripts/check-adr-obligations` searches for code definitions outside
`adr/`, `docs/`, `work_packages.yaml`, `SPEC.md`, and `governance/`; script
proofs must also be wired into CI. A prose imperative naming a package is
bound to its declaration using the SHA-256 of its whitespace-normalized
sentence in `obligations[].sources` or `obligation_sources`. Adding another
imperative beside an existing declaration does not discharge it. A reviewed
strike records the exact source fingerprint and a one-line reason in
`struck_obligations`. Historical records retain equivalent header entries.
The outstanding ledger is removed; recreating it, even empty, fails.

The check proves that a definition of the named proof exists; it cannot
prove that the proof exercises what its record says or that it reaches
production wires. Those two gaps are characterised with reproduced instances
in [What check-adr-obligations establishes](reviews/2026-09-23-named-proof-characterisation.md);
the control for both is review of the proof against the `says` text the
check prints at package closure. A record whose front matter opens with
`---` but does not parse fails every tool that reads records.

`./scripts/check-adr-form` checks the template's required and optional
sections, warns above 260 lines, and rejects document-control table rows
containing multiple paragraphs. Historical section inventories are frozen
in `adr/form-sections-v1.yaml` to preserve existing records; this permits no
new or deleted headings. Use the [shared glossary](../adr/GLOSSARY.md)
instead of redefining its sealed vocabulary.

A requirement is proven by a tag on the test that establishes it: a comment
line `// req: REP-002, REP-003` in Rust, Go, and TypeScript, or
`# req: REP-002` in Python, Ruby, bash, and YAML. The tag sits immediately
above the test function, or at the top of the file to cover every test in it.
Tags are scanned under `crates/**`, `tests/**`, `clients/**`, `examples/**`,
`evaluations/**`, and `scripts/**`. An unknown ID is an error, and every
requirement listed by a package completed on or after the cutover must carry
one. `./scripts/check-requirement-coverage --report` lists what is still
unproven.

## Commands

| Command | Use |
|---|---|
| `./scripts/brief WP-NNN [--adr-lines N]` | Render the package as a prompt: objective, tier, dependencies, allowed paths, deliverables, exit gate, requirement text, ADR decisions, obligations, acceptance plan, review triggers |
| `./scripts/classify-change [--base <ref>] [--range a..b] [--json] [--require <tier>] [<path>...]` | Compute the tier of a change, the file that decided it, and the triggered checks |
| `./scripts/acceptance [--wp WP-NNN] [--base <ref>] [--range a..b] [--dry-run] [--full] [--with-dependents] [--no-tests]` | Run the plan for one change: format, clippy and tests for the touched crates, and every path-triggered check |
| `./scripts/check-allowed-paths --wp WP-NNN` | Prove the change stayed inside the package's `allowed_paths` |
| `./scripts/adr-new --title "..." --tier surface\|guarantee [--requires ADR-..] [--requirements ID..] [--packages WP-..]` | Allocate the next number and write the v2 skeleton |
| `./scripts/wp-new ADR-NNNN` | Print the package skeletons the record's front matter implies |
| `./scripts/adr-index --write` / `--check` | Regenerate or verify the index in `adr/README.md` |
| `./scripts/check-adr-obligations [--report] [--json] [--self-test]` | Check source-bound obligation proofs and reject any ledger |
| `./scripts/check-adr-form [--json] [--self-test]` | Check record sections and document-control rows; warn on length |
| `./scripts/check-requirement-coverage [--report] [--json]` | Check that every requirement is claimed by a package or proven by a tag |
| `./scripts/governance-cost [--since <date>] [--range a..b] [--json]` | Measure governance lines against all other changed lines |
| `./scripts/ci-all` | The full battery, required at merge |
| `./scripts/check-three-places --base <ref>` | Reject handwritten adapter edits outside `src/generated/` when Protobuf or the public operation registry changes |
| `./scripts/generate-operation-adapters --check` | Verify generated public adapters and the registry-derived driver drift corpus |
| `./scripts/generate-query-clients --check` | Verify the canonical generation model, checked-in templates, and generated application clients |
| `./scripts/check-test-partition-coverage` | Prove every Cargo test target belongs to exactly one whole-target SHA-256 partition |
| `./scripts/run-test-partition --mode whole-target --partition N` | Run CI partition `N`, from 1 through 8, through its exact nextest binary filterset |
| `./scripts/bump-version [--check \| --to X.Y.Z [--sync] \| --self-test]` | Synchronize or verify the release version across all manifests, dependency pins, lockfiles, and generated artifacts |
| `./scripts/check-version-topology [--release-tag vX.Y.Z]` | Validate version topology, durable reader/writer windows, and manifest version synchronization |

`./scripts/acceptance` runs the path-triggered checks itself.
`./scripts/handbook check` verifies generated references, links, snippets,
and the published Rust API surface. `./scripts/check-container-startup`
starts the release container, because rendering checks alone cannot detect
startup failures. `./scripts/downstream-adapter-check` compiles this
repository's adapter fixture contracts and application manifests, since
a language change reaches an adapter contract before it reaches anything else.
`./scripts/check-named-artifacts` verifies that a script or path named in
`AGENTS.md`, in `SPEC.md`, or in an accepted record's decision actually exists,
or is still owed by an open package.

`./scripts/check-ticketdesk-lifecycle --self-test` supplies the repository's
`scripts` import root to its discovery subprocess. It runs the complete checker
test collection without depending on an ambient `PYTHONPATH` or the order in
which test modules are imported. These synthetic tests do not qualify a real
database rehearsal.

The concurrent promotion regression reports its static profile and lagging
case when an unexpected client failure occurs. A failed primary-fence request
also consumes the existing bounded, closed daemon failure record for diagnosis.
After stdout disconnects, it observes natural exit status and output counts
using the remainder of the same 100-ms diagnostic budget, without lifecycle
input. It retains the original fencing assertions and deadlines; an isolated pass does
not dismiss a failure from the complete CI run.

The complete command-segment decoder has a process-isolated 160-KiB stack
regression that checks semantic equality, canonical re-encoding and corruption
refusal. This reserves space for journal replay, operational admission and
allocation within production workers' existing 384-KiB stack. An overflow in
the child fails the test; increasing production stack reservations or omitting
semantic validation does not repair the regression.

### External adapter compatibility

RiffDB builds, tests, releases, and merges independently of sample adapter
repositories. Its first-party Rust runtime, language fixtures, SDK conformance,
and package tests remain core responsibilities. A sample adapter's availability
or compatibility cannot block those checks.

Each adapter repository owns a **RiffDB compatibility** workflow. Its
`.github/riffdb-revision` file selects an immutable RiffDB commit for normal
pull-request checks. A scheduled run checks RiffDB `main` and reports drift in
the adapter repository. Manual dispatch can test a proposed RiffDB revision.
These checks compile the adapter's application sources, exact locks, and
existing generated artifacts with the selected Rust CLI; framework-runtime
conformance remains the adapter's separate responsibility.

When upgrading an adapter, select the new RiffDB commit in the adapter
repository, migrate its sources, review regenerated artifacts, and run
`riffdb application check`. Commit the pin and migration together in the
adapter's pull request. Intentional language changes are governed by RiffDB's
own specification, accepted ADRs, and compatibility tests; sample adapters
update on their own schedule.

CI runs the required unit and integration battery as four whole-target
cargo-nextest jobs. The SHA-256 assignment is stable from each canonical
nextest binary ID, so every test within one target stays in the same job; the
coverage check compares Cargo metadata with all four filtersets before those
jobs run. `./scripts/ci-all` runs the same battery unpartitioned under the
nextest `ci` profile, one process per test with its per-test limits and RAM
scratch, followed by `cargo test --workspace --all-features --doc` for the
doctests nextest does not run (ADR-0298). A separate scheduled workflow
(`.github/workflows/nightly-disk.yml`, with its own non-cancelling concurrency
group) runs the storage recovery, maintenance, and online-migration stage
recovery suites on real ext4 disk scratch without triggering or cancelling
main/PR CI jobs. `cargo test --workspace --all-features`
remains a valid local command.

Catalog V3 is the only catalog (ADR-0384 decision 6 as ADR-0399 amends it,
WP-970): `initialize_database` and a first daemon start create only catalog V3
stores, and there is no separate leg build, configuration or pending list.
After the default `ci` profile run, `./scripts/check-catalog-v3-leg` reads its
report (`target/nextest/ci/junit.xml`) and fails unless the creation witness
tests, which create stores through `initialize_database` and a first daemon
start and assert each is catalog V3, ran and passed; it also fails if any
source names the deleted leg configuration or the deleted pending list
returns. `./scripts/check-workspace-policy` still fails if default-feature
`riffdb-server` or `riffdb-cli` enables a first-party `test-fixtures`
feature.

CI builds no earlier release binary and keeps no allow-list of earlier
registries (ADR-0399 decision 8). Before 1.0 a release refuses every store of
another durable format, so compatibility evidence is the current release's
frozen vectors, and a refusal test writes the frozen marker bytes of each
earlier identity beside a current store (`fixtures/compatibility/earlier-formats-v1.hex`)
instead of running an older binary. Do not add a pinned earlier binary,
conversion, import, dual-format reader or mixed-version test path; each is a
review trigger of ADR-0399.

The seeded crash corpus (`crates/riffdb-sim/tests/seeded_campaign/corpus.rs`)
keeps its catalog V2 coordinates as receipts. Catalog V3 creation runs a
different physical operation stream, so some crash windows moved to different
seeds: every coordinate that catalog V2 holds active must still reach its
territory on catalog V3, either at its own seed or through its
`CATALOG_V3_ROTATION` witness. A witness is the first seed the corpus's
territory-witness rule selects, and the replay derives that selection again.
When a change moves a V3 territory, run the ignored
`catalog_v3_scout_rotation` test and record the seed it selects.

## Legacy records and packages

- ADR-0001 through ADR-0177 keep the legacy header, a `# ADR-NNNN: Title` line
  followed by a `- **Status:**` list. They are not rewritten, they are read
  exactly as they were accepted, and the index renders their tier as `legacy`.
- Legacy obligation dispositions remain beside their source records; there is
  no outstanding ledger or ledger-pruning command.
- Packages whose `closure.completed_at` is earlier than 2026-09-02 are exempt
  from the requirement-tag rule. Their requirements stay claimed rather than
  proven, and nothing reopens them.

## Governance cost

`./scripts/governance-cost` measures what the process costs in lines. The
baseline recorded at the top of `governance/tiers.yaml`, for
`--since 2026-06-01`, is 101,477 governance lines against 1,771,277 other lines
over 1,273 commits: a governance share of 5.4% of all changed lines, with 519
of those commits touching a governance path. Re-run it after a program to see
whether the share moved, and treat a rise without a matching rise in reviewed
surface as a process defect rather than as diligence.

## Performance measurements

Run PostgreSQL **natively on the benchmark host** for performance comparisons.
Use the shared launcher in `benchmarks/lib/native-postgres.sh` for new
comparators. It starts an isolated PostgreSQL 19 cluster over TCP loopback,
checks durability and removes its own data directory at shutdown. Set
`PG_BIN_DIR` to the absolute server bin directory if needed. A private build
can supply `PG_LIB_DIR` for its runtime libraries. Budget publication requires
PostgreSQL 19, while historical WP-674 unary qualification preserves its
PostgreSQL 18.4 pin. Use an unprivileged
account and place both engines on the same persistent device.

Keep Docker and external-server results separate from native baselines.
Rerun the same workload on both engines before making a new comparison.
Historical receipts retain their original method. Pinned correctness
services can still use containers. See the [benchmark report guide](../benchmarks/reports/README.md)
for the publication format and verification commands.

ADR-0245 requires hardware SHA-2 and the
other named accelerators; N1 results are historical and testing there has stopped.
WP-797 owns profile validation and N1's replacement. Coordinate
exclusive use and compare matching toolchains and build profiles. Keep P99 as a
hard selection gate. The [writer-census defects](performance/wp749-writer-census-defects.md)
require independent wall-time reconciliation with an explicit remainder;
`busy + idle` does not cover the writer's full interval.

## Build hygiene

- A session running several package worktrees should export one shared
  `CARGO_TARGET_DIR` and reuse it across that session's worktrees, and never
  share one across concurrent sessions: cargo's target lock serializes builds.
- Dependency debuginfo is disabled workspace-wide
  (`[profile.dev.package."*"] debug = false`) while workspace crates keep line
  tables. Do not re-enable it in a package without maintainer approval.
- The existing `sha2` dependency uses optimization level 3 in dev and test
  builds. Full artifact checksum scans run inside bounded recovery tests;
  unoptimized hashing can consume the recovery deadline before publication.
  Workspace code keeps its normal debug settings, every integrity check remains
  enabled, and the shipping release profile is unchanged.
- Prefer targeted cleanup (`rm -rf <target>/*/incremental`, age-based sweeps)
  over `cargo clean`; a machine-wide `sccache` wrapper caches dependency
  compilation, so cold rebuilds are cheap but still wasteful.

## Handbook maintenance

`docs/SUMMARY.md` is the public handbook inventory. Public behavior must be
documented from the same pull request that changes it.

### Source of truth

| Subject | Authoritative source | Handbook responsibility |
|---|---|---|
| Normative semantics | `SPEC.md` and accepted ADRs | Explain implemented behavior without weakening it |
| Work sequencing | `work_packages.yaml` | Keep historical package status out of primary user guidance |
| CLI | Clap definitions in `riffdb-cli` | Regenerate `docs/reference/CLI.md` |
| Architecture visuals | `diagrams/*.dot` | Regenerate checked SVGs |
| Public Rust API | `riffdb-client-rust` | Build Rustdoc into the site artifact |
| Contract and query syntax | Grammar, compiler, fixtures | Update language pages and runnable examples together |
| Installation and configuration | Installer scripts and config parsers | Keep commands, paths, defaults, and security notes exact |

Do not hand-edit `docs/reference/CLI.md` or `docs/assets/*.svg`. Regenerate with:

```bash
./scripts/generate-cli-reference --write
./scripts/generate-handbook-diagrams --write
```

### Local checks

`./scripts/recovery_full` runs the real-daemon crash and restart matrix in the
release profile. Its online-retention case uses bounded public commands until
an actual background checkpoint seals history, then verifies pruning, a process
kill, original-outcome replay and resumed writes. Release optimization matches
the shipping recovery path; readiness and RPC deadlines are unchanged.
`./scripts/recovery_all` uses the same release matrix alongside the ordinary
testkit and offline-maintenance checks. These checks are separate from the
24-hour TicketDesk rehearsal.

On Linux, `riffdb_testkit::scratch::ScratchDir` binds each scratch name to the
kernel PID namespace as well as the process ID. Construction sweeps dead
same-prefix peers only in that namespace; legacy names with unknown namespace
ownership and other namespaces remain untouched. This prevents one sandbox
from deleting another sandbox's live fixtures when they share temporary
storage. Kept evidence remains outside sweep scope. Allow for the namespace
component when choosing short roots for local-socket tests.

Under `cargo nextest`, ordinary tests keep their scratch databases in RAM, not
on disk. Its `test-scratch` setup script (`scripts/test-scratch-env`) exports
`RIFFDB_TEST_DATA_ROOT=/dev/shm/riffdb-tests` and a `TMPDIR` below it when
`/dev/shm` is tmpfs with at least 8 GiB free. Test code resolves its roots
through `riffdb_bench_root::test_data_root` (re-exported as
`riffdb_testkit::scratch::test_data_root`), and `ScratchDir::new` uses it too.
Set `RIFFDB_TEST_DATA_ROOT` to a disk path to force disk. A plain `cargo test`
keeps the on-disk defaults: it runs a crate's tests as threads of one process,
and a test that spawns a crash child briefly shares every open descriptor, so a
concurrent test reopening its database or archive can find the lock still
held. On tmpfs that collision is routine; on disk it is a rare flake.
`./scripts/ci-all` runs its battery under nextest and is not affected.
Benchmarks are unaffected: they place databases through `riffdb-bench-root`,
which refuses tmpfs. A full `riffdb-storage-redb` and `riffdb-server` nextest
run peaked near 1 GiB of RAM-backed scratch on the development workstation.

Install and verify the pinned local tools before running the handbook check:

```bash
export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"
./scripts/developer-tools install
./scripts/developer-tools check
```

The check also verifies that `cargo +1.99.1` resolves through rustup. A
configured `rustc-wrapper` such as `sccache` is optional, but if a Cargo config
names one it must be installed or that stale setting must be removed. RiffDB
does not silently change user Cargo configuration.

`install` also installs the pinned TypeScript checker into
`clients/typescript/runtime/node_modules` with
`npm ci --prefix clients/typescript/runtime --ignore-scripts`, as the CI
workflows do, and `check` reports whether it is present. `./scripts/ci-all`'s
binding, generated-artifact, lifecycle-preparation and operator-acceptance
steps fail without it. Each worktree needs its own install.

Then run:

```bash
./scripts/handbook check
```

The check validates source inventory, generated freshness, snippets, internal
links and fragments, external runtime assets, the Astro Starlight build (including
`llms.txt`, raw Markdown twins, installable agent skills, and legacy redirects),
and public Rustdoc. Use `./scripts/handbook serve` for a local preview.

### Writing rules

- State current release boundaries clearly when describing operational scope and
  supported limits.
- Use current public commands and symbolic names; do not teach internal IDs or
  storage access.
- Give images meaningful alternative text and keep tables usable on narrow
  screens.
- Link to one detailed source rather than copying long instructions into
  several pages.
- Mark non-executable illustrative code explicitly. Tested snippets must remain
  deterministic and require no external service unless the page says so.
- Put internal histories and work-package evidence in an excluded directory,
  not in the public learning path.

The PR note names the pages a change updated under `Behavior added or changed`,
or gives a concrete reason the change cannot affect users, operators,
application authors, public interfaces, or compatibility.
