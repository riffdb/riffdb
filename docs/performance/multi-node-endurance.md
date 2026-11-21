# Multi-node endurance campaign (design)

This page is the scenario matrix and oracle definition for the 24-hour
multi-node endurance campaign that proposed ADR-0385 makes a gate for release
0.3.0. It is a design: no harness, workload, or receipt described here exists
yet, and nothing on this page is available behavior. The single-node
[alpha endurance harness](alpha-endurance.md) and the TicketDesk lifecycle
rehearsal (ADR-0265) remain what they are; this campaign reuses their
conventions and replaces neither.

Why it exists: the 72-hour alpha run drove one daemon with no follower at four
operations per second, and the 24-hour TicketDesk rehearsal drove one primary
and records itself as not qualifying. The only replication evidence is a short
drill. No long run has included a follower, a failover, an online contract
migration, a format upgrade, a saga, or hosted MCP traffic, and the defects
found by real-daemon tests in November 2026 were all in those combinations.

Names introduced here (`multi-node-endurance`, the schema strings, scenario
identifiers, the `orderdesk` example) are proposals for the implementing
packages WP-971 to WP-975.

## Conventions kept from the existing campaigns

- A checked workload manifest with fixed clients, seeds, tenants, weights, and
  growth bounds; a separate action schedule of exact argument arrays executed
  without a shell; drift between them is rejected before setup.
- Fault controls belong to the external orchestrator and are never added to the
  application protocol. Clients use public named operations only, through the
  generated facades, with least-authority roles.
- Every action prints one bounded action result carrying an evidence digest and
  numeric before/after frontiers; exit status alone is never evidence.
- The controller writes an untrusted raw receipt; an outer harness adds
  preflight and postflight host validity, binds manifests and release identity
  by digest, and validates before publishing.
- Workload, schedule, thresholds, resource model, and hardware inventory are
  frozen before qualification. Failed runs are preserved and never relabelled.
- `transport_attempts == logical_operations + declared_retries`, exactly.

## Topology

**Profile A, main (24 hours).** Five node slots on separate machines:

| Slot | Role at start | Notes |
|---|---|---|
| a1 | primary | `commit_acknowledgement = "quorum"`, `quorum_ack_followers = 2`, `auto_failover = true`, lease 3000 ms, election timeout 6000 ms (product defaults) |
| a2, a3, a4 | voter followers | all three listed in `voters` with endpoints, so each is switchover-eligible |
| a5 | rotating slot | fresh bootstrap target, restore target, and between those a registered non-voter read follower |

Three voters, not two: with two voters an election needs both, so any follower
fault that overlaps a primary fault is declared unavailability rather than a
failover, and the combinations this campaign exists for could not occur. With
`N = 3`, `K = 2` satisfies ADR-0366 (`ceil(N/2) <= K <= N`), an election needs
two votes, and one follower may be down while the primary is killed or a
cutover is proposed. Roles move during the run; the slot table names starting
roles only.

Profile A serves three named databases, each replicated:

- `desk`: the TicketDesk campaign application (commands, events, outbox,
  consumers, projections, columnar view, hosted MCP);
- `orders`: the saga application (see Workload);
- `wide`: one projection above the 65,536-group source bound, used to prove
  the typed outcome for a projection that cannot be closed over a prune. It is
  the only database whose expected retention result is a typed hold.

Commit profile: `standard` (group commit), the production default.

**Profile B, secondary (24 hours, concurrent, own machines).** Two nodes,
primary and one follower, `commit_acknowledgement = "local"`, no voters, no
automatic failover, commit profile `hardened`. It is needed because three code
paths are unreachable in profile A: direct-fence promotion without voters
(ADR-0380 decision 13), accepted-loss promotion with a non-zero recorded RPO,
and follower retirement without a lease tracker (ADR-0377 decision 9). It also
carries the `hardened` profile for a full 24 hours.

**Hardened under quorum.** Profile A additionally runs its complete shake-down
schedule once under `hardened` on the release candidate. That short receipt is
bound into the qualifying receipt. A second 24-hour quorum run under
`hardened` is an open question, not a default.

**TLS.** Every listener and every replication link uses `direct_tls` with
`auto_issue = true` and `validity_days = 1`, the product minimum. Renewal is
due at two thirds of the lifetime, about hour 16, so every node renews once
inside the run with no time compression. Clients pin the CA.

**Machines, by specification only.** Seven database machines (five for A, two
for B) of 8 vCPU, 32 GiB memory, and at least 500 GiB of durable SSD each, in
one availability zone on a private network, and one load machine of 16 vCPU and
32 GiB that hosts the four driver-host pools, the workers, the relays, the
history recorder, and the controller. One clock, the load machine's monotonic
clock, timestamps every recorded client operation. Evidence records CPU model,
vCPU count, memory, storage class, and operating-system version, and never a
hostname, address, account, project, zone name, or home path. Host validity is
the existing whole-window rule applied per machine: more than 1.00 percent CPU
steal, a reboot, hardware or counter drift, or an interfering process
invalidates the run.

## Workload

Rates are offered (open-loop) rates with a closed in-flight ceiling, as in
ADR-0265, so a stalled node shows up as latency and backlog rather than as a
quietly lower rate.

| Profile | Steady commands/s | Burst commands/s | Reads/s | In flight |
|---|---:|---:|---:|---:|
| A (`standard`, quorum) | 200 | 600 for 10 minutes each hour | 800 | 64 |
| B (`hardened`, local) | 50 | 150 for 10 minutes each hour | 200 | 16 |

Reasons. Four operations per second never queued anything behind the single
writer, and replication, quorum waits, and follower apply were therefore never
under pressure. ADR-0265 already holds 100 commands and 400 reads per second
on one node. Profile A doubles that, which is about 23 million commands in 24
hours: enough to recycle journal generations continuously, to cross every
retention threshold several times, and to give each follower a real apply
backlog after a restart. The hourly burst is what makes followers lag in
sequences and exercises hold budgets and quorum timeouts. Both figures stay
well under the single-writer ceiling so that a fault, not saturation, explains
every slow window. A calibration rule keeps that honest across hosts: the
shake-down measures closed-loop quorum-acknowledged capacity on the campaign
machines, and the manifest may be frozen only if the steady rate is at most 25
percent and the burst at most 75 percent of it. If not, the rates are revised
before the freeze, never after. This campaign makes no `PERF-*` claim.

Composition of profile A commands: `desk` 140/s, `orders` 15 saga starts/s
(about 45 step commits/s), hosted MCP tool calls 5/s, consumer and reaction
acknowledgements 10/s. Half of the reads go to followers.

- **Four languages.** Rust drives the sustained rate. Go, TypeScript, and
  Python each hold a fixed 10 commands/s and 20 reads/s through the driver
  host with `standby_endpoints` and `read_replica_endpoints` configured, and
  each records a full history. A stalled language frontier fails the run.
- **History model.** `desk` gains an append-only per-key log entity: each
  command appends one globally unique element to one of 16 hot or 4,096 cold
  keys under a caller-chosen idempotency key. Unique elements make the history
  check linear in its size.
- **Sagas.** TicketDesk has none and no example application declares one; the
  only DSL saga is a test fixture. The campaign adds a second example
  application, `orderdesk`, grown from that fixture: reserve stock, write the
  order, capture payment, with declared compensations, one step that can end
  `no_effect`, and one saga with an uncompensated terminal arm. Stock and
  ledger totals obey a conservation law the oracle checks.
- **Events, outbox, consumers.** The TicketDesk reactive module, two durable
  consumers (one contextual), and the `durable_local` outbox destination, on
  whichever node is primary.
- **Projections.** A grouped count and sum keyed by organization, day, and
  assignee, sized to about 50,000 groups, below the source bound; the over-bound
  projection in `wide`; one columnar view served on followers. A vector index
  is in scope only as one small deterministic index, gated on the package that
  proves vector followers across a prune.
- **Hosted MCP.** Eight concurrent hosted sessions per capability across three
  capabilities, reconnecting at the 900-second session lifetime.
- **Follower reads.** `Causal` reads with tokens from the writing client,
  `Bounded`, and `Available`, on voters and on the non-voter.

## Schedule

The 24 hours are four six-hour laps. Each lap runs every family below; the
variant rotates per lap so that every scenario runs at least twice, except the
upgrade (once, lap 1) and certificate renewal (once per node, lap 3). Three
things run across everything else and are what produce combinations: the
saga, client, and MCP track never pauses; a seeded random process kill lands
on some node on average every 30 minutes; and each family's variants are
defined as sequences, not single actions. The last 90 minutes of lap 4 are
fault-free. A quiescent checkpoint closes each lap.

| Minute of lap | Family |
|---|---|
| 0 to 60 | Retention (lap 1: upgrade first, then retention) |
| 60 to 150 | Contract migration |
| 150 to 195 | Promotion, switchover, retirement |
| 195 to 240 | Backup and restore |
| 240 to 300 | Network, disk, clock |
| 300 to 330 | Certificates (lap 3), otherwise repeat of the lap's failed-over state checks |
| 330 to 360 | Quiescent checkpoint and digests |
| whole lap | Sagas, clients, MCP, random kills |

"Requires" names what must have landed before a scenario can pass. "now" means
it can be built and pass on the current tree. ADR-0383 is being rewritten on
the catalog foundation of proposed ADR-0384; "projection successor" means
whichever accepted record and packages replace it (today WP-961 to WP-964).

### Retention

| Id | Scenario | Requires |
|---|---|---|
| R1 | Online prune replicates, then the primary is killed and a voter is elected; the promoted node serves, prunes again, and restarts | projection successor, WP-952 |
| R2 | Online prune replicates, then a voter is restarted and must validate and rejoin | projection successor |
| R3 | Online prune, then a5 bootstraps empty from the pruned primary and serves follower reads | projection successor |
| R4 | A follower is held behind its hold budget during a burst; prune never passes its acknowledged frontier and health degrades typed first | now |
| R5 | `wide`: prune is held with a typed reason naming the projection; nothing is pruned | projection successor |

### Contract migration

| Id | Scenario | Requires |
|---|---|---|
| M1 | Two-phase cutover of `desk` and `orders` started together; activation only after `K + 1` members are prepared | WP-953, WP-958, WP-959 |
| M2 | Primary killed while `Proposed`, and in another lap after `Activating` is durable | WP-953, WP-958, WP-959 |
| M3 | A voter killed at each prepare edge: before the marker is synced, after the marker and before its acknowledgement, after the held notice and before its swap | WP-959 |
| M4 | Two voters partitioned during the proposal; the proposal is withdrawn at its deadline, writes resume on the predecessor, the retry succeeds | WP-958 |
| M5 | Migration on a node that was promoted earlier in the run, live and again after its restart | WP-952 |
| M6 | A successor changing a role and a row policy with `acknowledge`; the same successor without acknowledgement is refused | WP-950 |
| M7 | Automatic failover onto a voter holding a prepared cutover; a target that has not prepared it is refused without the explicit loss acceptance | WP-959 |
| M8 | Pause, resume, and abort of a running migration under load, each racing a restart | WP-950 |
| M9 | Offline contract apply: no request is admitted until `K` members hold the cutover | WP-955 |

### Promotion, switchover, retirement

| Id | Scenario | Requires |
|---|---|---|
| P1 | Lossless switchover under load; the former primary reattaches by delta | now |
| P2 | Profile B: fence, then accepted-loss promotion with writes in flight; the receipt's RPO equals the oracle's count of lost unacknowledged-by-follower sequences | now |
| P3 | Retire a live voter under write load, then register a replacement | WP-950 |
| P4 | Kill a voter, wait three lease periods, retire it | WP-950 |
| P5 | Failover of a node that was itself promoted earlier, then restart; no promotion validation walk on the second start | WP-952 |
| P6 | The fenced former primary is re-bootstrapped and rejoins as a voter | now |

### Sagas

| Id | Scenario | Requires |
|---|---|---|
| S1 | Cancel a saga parked on a revoked capability; the pending forward step is dropped or its stored outcome is compensated | WP-951 |
| S2 | Resume with a narrowed capability succeeds; with a wider one is denied | WP-950 |
| S3 | Compensation runs after the starting capability expired | WP-954 |
| S4 | A compensation that cannot proceed parks; operator abandon records the uncompensated steps | WP-954 |
| S5 | The executor is superseded mid-step by a failover; the step commits once | WP-951 |
| S6 | A capability named in the reserved saga namespace is refused | WP-951 |

### Clients and consumers

| Id | Scenario | Requires |
|---|---|---|
| C1 | The TLS relay severs a connection after the commit; all four languages recover the stored outcome | WP-957 |
| C2 | Same idempotency key with different input is refused typed; no second effect | now |
| C3 | Sever, then kill the primary before the lookup; recovery completes on the promoted node or reports `OutcomeUnknown`, and the oracle resolves it | WP-957 |
| C4 | A causal token or cursor from a previous incarnation is refused after a failover and still honoured after a switchover | now |
| C5 | A consumer is killed after its command and before its acknowledgement while the primary fails over; redelivery replays the stored outcome | now |

### Hosted MCP

| Id | Scenario | Requires |
|---|---|---|
| H1 | A session exceeds its rate bucket and receives the typed limit; others are unaffected | now |
| H2 | Five wrong credentials terminate one session; authenticated activity resets the count | WP-950 |
| H3 | Idle expiry, lifetime expiry, and explicit delete each end a session | now |
| H4 | Sessions on a killed primary fail typed and are re-established on the promoted node | now |

### Backup and restore

| Id | Scenario | Requires |
|---|---|---|
| B1 | Online backup of the primary, restore into empty a5, reconcile against the backup frontier | now |
| B2 | The same after an online prune | projection successor |
| B3 | A fresh follower bootstraps from the restored node | projection successor |
| B4 | Corrupt, incomplete, and foreign backups are refused before target replacement | now |
| B5 | Backup retirement holds the retained-artifact bound through the receipted operation | now |

### Upgrade and format

| Id | Scenario | Requires |
|---|---|---|
| U1 | The cluster starts on the previous release under load, then every node is stopped, converted offline, and started on the candidate, in the documented order; the write outage is measured | WP-956 |
| U2 | A converted node and an unconverted node refuse each other typed until both are upgraded | WP-960 |
| U3 | The converted stores include saga rows in flight and one store promoted under the previous release | WP-954, WP-956 |

The previous-release binary is the published 0.2.5 artifact, fetched once
outside the run and pinned by SHA-256 in the manifest. The release-pairs
fixture is the authority for which upgrade edges exist; every edge it declares
into the candidate runs once.

### Certificates

| Id | Scenario | Requires |
|---|---|---|
| T1 | Every node renews its auto-issued leaf without a restart; clients see a new leaf under the same CA | now |
| T2 | A node is restarted after renewal and serves the renewed leaf | now |
| T3 | On a5, a leaf with its CA file missing fails closed at start | WP-950 |

### Network, disk, clock

| Id | Scenario | Requires |
|---|---|---|
| N1 | Primary isolated from every voter: it self-fences at lease expiry, a voter is elected, the partition heals | now |
| N2 | One voter isolated and healed; it resumes from its acknowledged sequence | now |
| N3 | Asymmetric: the primary's frames arrive and acknowledgements do not; writes end `OutcomeUnknown` and resolve after healing | now |
| N4 | Storage writes on the primary stalled for 20 seconds | now |
| N5 | Storage writes on one voter stalled for 20 seconds | now |
| N6 | The wall clock of one node is stepped forward and back by ten minutes; leases, which are monotonic, are unaffected, and capability expiry and certificate validity answer typed | now |
| N7 | 200 ms of added delay on one replication link during a burst | now |

### Process kills

| Id | Scenario | Requires |
|---|---|---|
| K1 | Seeded random `SIGKILL` of any node, about every 30 minutes | now |
| K2 | `SIGKILL` at edges observed through public status: checkpoint, journal recycle, bootstrap stage, migration phase | now |
| K3 | Graceful rolling restart of every node | now |

Fifty-six scenarios; 25 are marked "now". Failpoints are compiled only into `test-fixtures` builds,
so the qualifying run, which uses the release artifact, places kills by
observing public status and files. Exact crash tables stay in the repository's
process-cut tests.

## Oracle

The recorder writes, for every client operation, the invoke and return times
on the load machine's monotonic clock, the worker, language, node, database,
key, idempotency key, input digest, result class, and whatever the response
carried: commit sequence, history incarnation, leadership epoch, contract
version, and causal token. A result is `ok`, `failed` (a typed error that
guarantees no commit), or `unknown`.

1. **No acknowledged write lost.** Every `ok` append is present in the final
   log of its key on every node, and in every read invoked after its return
   that is linearizable or carries its causal token. In profile A this has no
   exception. In profile B the only exception is the exact sequence range a
   promotion receipt records as its RPO.
2. **No unacknowledged write visible.** A `failed` append is never read. An
   `unknown` append is absent or present; once read it is present in every
   later read of that lineage, and its outcome lookup agrees.
3. **Per-key order.** All reads of one key are prefixes of one sequence
   (linearizability for primary and causal reads, checked against real-time
   order; sequential consistency for `Bounded` and `Available` follower reads,
   which must be monotonic per session). Commit sequences within an
   incarnation are unique and agree with real-time order of acknowledged
   writes.
4. **Exactly once per idempotency key.** Each key has at most one effect;
   every retry and recovery of the same key and input returns the identical
   stored outcome on any node and incarnation; a different input is refused.
5. **One primary.** No write invoked after the first acknowledgement under a
   higher epoch or incarnation has returned is acknowledged under a lower
   one, and a probe writer addressed to every node each second is accepted by
   at most one node per round.
6. **Contract version.** Per database, observed contract versions never go
   backwards on any node, across any failover, and the first observation of a
   successor is not earlier than the durable migration status showing the
   required members prepared.
7. **Projections.** At each quiescent checkpoint, every projection on every
   node equals an independent recomputation from that node's exported
   authoritative state.
8. **Replica equality.** At each quiescent checkpoint, all nodes at the same
   applied sequence produce the same content digest of authoritative state.
9. **Sagas.** Every saga is in a declared terminal state at the end, or
   abandoned with its uncompensated steps recorded; the conservation law
   holds, so no compensation ran twice or was skipped.
10. **Retention.** No registered follower inside its hold budget receives
    `history_pruned`; no projection becomes invalid because of a prune.
11. **RPO and RTO.** RPO is zero for every quorum-acknowledged write. RTO is
    measured per event from fault injection to the first acknowledged write:
    at most 30 seconds for automatic failover, 15 seconds of write pause for a
    switchover, 60 seconds for a restart, 240 seconds for a restore into an
    empty replacement. The upgrade outage is recorded with a frozen bound.
12. **Latency and throughput.** Five-minute windows report p50, p95, p99,
    p99.9, and the exact maximum from a histogram that covers 1 microsecond to
    120 seconds; a sample outside it fails the window instead of landing in an
    overflow bucket. Fault windows are reported, not dropped. Fault-free
    windows sustain the offered rates with p95 under 100 ms and p99 under
    250 ms.
13. **Retries.** At most three outer retries per logical operation, each
    inside a scheduled fault window plus 60 seconds. A retry outside one is an
    unexplained error.
14. **Resources.** Memory, database, journal, backup, queue, and backlog
    growth stay inside the declared fixed-plus-retained model on every node;
    no backlog rises through the final fault-free period.
15. **Errors.** Every error is typed, and the manifest's closed table says in
    which scenarios each kind is expected. Anything else fails the run.

Items 1 to 6 and 13 are also checked continuously over a sliding window so a
violation stops the run within minutes.

## Evidence

Proposed schemas: `riffdb.multi-node-endurance-manifest/v1`,
`-schedule/v1`, `-action-result/v1`, `-history-summary/v1`, and
`-receipt/v1`. The receipt binds the 40-hex source revision of a clean tree,
the `Cargo.lock` digest, the digests of the installed release artifact and of
each binary, the previous-release artifact digest, the manifest and schedule
digests, per-machine host-validity records, the observation and action-result
digests, the history digest and operation counts, the checker's own identity,
and the bound `hardened` shake-down receipt.

`classification` is one of `qualifying`, `shake_down`, `partial`, `failed`,
`interrupted`; `qualifies_release` is true only for `qualifying`. A run with
any scenario skipped because its prerequisite has not landed is `partial` and
lists each skip with the package it waits for. A failed or interrupted run
keeps its receipt, with the first violated invariant and a bounded minimal
history excerpt, under the same directory. Nothing is rerun under the same
identity.

Evidence lives under `release/evidence/multi-node-endurance/`. Raw histories
and logs are too large and too raw to commit: they stay outside the
repository and only digests and bounded summaries are committed. Committed
evidence never contains hostnames, addresses, DNS names, account or project
names, home paths, credentials or their digests, private keys, process
arguments, raw logs, or tool output.

Verification: a `--self-test` that proves the validator rejects each failure
class (short duration, host interference, skipped scenario, missing node,
lost acknowledged write, duplicate effect, stale read, two primaries, version
regression, overflowed latency, unexplained retry), run by the full battery;
and a release-receipt verification that the 0.3.0 release procedure requires
for the exact artifact being tagged.

## Proposed requirement wording

Wording only; the first implementing package edits `SPEC.md` and takes the
next free END identifiers, shown here as END-012 to END-018.

- *END-012:* A release from 0.3.0 MUST retain one uninterrupted valid 24-hour
  multi-node endurance receipt bound to its exact release artifact;
  shake-down, partial, failed, and interrupted receipts MUST NOT qualify.
- *END-013:* The campaign MUST run a quorum-acknowledged cluster with automatic
  failover and at least three voters, and a local-acknowledgement pair, under
  both commit profiles, with auto-issued TLS, under a closed manifest.
- *END-014:* The schedule MUST combine retention, contract migration,
  promotion, retirement, restore, upgrade, saga, client-recovery, hosted MCP,
  network, storage, and clock scenarios, and a skipped scenario MUST make the
  receipt non-qualifying.
- *END-015:* A recorded client history MUST prove that no acknowledged write is
  lost, no failed write is visible, primary and causal reads are linearizable
  per key, and each idempotency key has exactly one effect and one outcome.
- *END-016:* Evidence MUST prove at most one writable primary at any instant,
  contract versions that never regress, equal replica digests, and projections
  equal to recomputation from authoritative state at quiescent points.
- *END-017:* RPO MUST be zero for quorum-acknowledged writes, every failover
  MUST record an RTO within its frozen bound, and latency MUST be reported
  with exact maxima and no overflow bucket.
- *END-018:* Committed campaign evidence MUST describe machines by
  specification only and MUST NOT contain addresses, names of machines or
  accounts, credentials, or raw logs.

## Shake-down profile

Forty-five minutes, every scenario once, both profiles, on one developer
machine: all nodes as local processes on loopback, every link through the
relay, storage stalls by process stop instead of an I/O throttle, the clock
scenario skipped and listed. Rates are a tenth of the campaign's. Its receipt
is always `shake_down`. It is what a developer runs before asking for the
24-hour run, and a seeded ten-minute subset is small enough for the full
battery.

## What exists and what must be built

Reusable: the manifest, schedule, action-result, receipt, and binding
conventions and much of the validator structure of the alpha harness; the
per-machine host-validity script; the TicketDesk lifecycle load probe, window
accounting, and successor-contract generator; the real-daemon process
controller in the server testkit; the replication relay used by the follower
tests and the TLS-severing relay used by driver conformance; the process-cut
conventions of the storage recovery tests.

Not reusable as is: the simulator models storage only, with no network or
replication, so it contributes seeded schedules and nothing else here. The
existing fault script is single-node and its "network interrupt" is a process
stop.

To build: multi-machine orchestration and role tracking; a per-link relay
that can drop one direction and add delay; an I/O throttle and a clock step;
the history recorder in four languages and the checker, with injected-defect
tests; the `orderdesk` application and the TicketDesk additions; the scenario
set; the receipt and its validator.
