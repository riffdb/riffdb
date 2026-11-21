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

This page is maintainer evidence, not handbook content. `docs/performance/**`
is listed in `docs/handbook-exclusions.txt`, so it is deliberately outside
`docs/SUMMARY.md`. That is correct for it: the campaign adds no product
behavior, interface, or operator procedure. What users need to know about the
qualification is a handbook disclosure owned by WP-975.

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

This is the only topology. The maintainer chose it on 2026-11-21 (the "lean
separated" option) because machine cost is controlled as a standing rule.
What the invariants need is that no two replicas share a machine or a disk, so that a partition is a real
network event and a storage stall or loss is independent per replica. They do
not need large machines: the purpose is correctness under combined faults, not
throughput.

**Profile A, main (24 hours).**

| Slot | Role at start | Placement |
|---|---|---|
| a1 | primary: `commit_acknowledgement = "quorum"`, `quorum_ack_followers = 2`, `auto_failover = true`, lease 3000 ms, election timeout 6000 ms (product defaults) | replica machine 1 |
| a2, a3, a4 | voter followers, all listed in `voters` with endpoints | replica machines 2 to 4 |
| a5 | rotating slot: fresh bootstrap target, restore target, and between those a registered non-voter read follower | load machine, own disk |

Three voters, not two: with two voters an election needs both, so any follower
fault that overlaps a primary fault is declared unavailability rather than a
failover, and the combinations this campaign exists for could not occur. With
`N = 3`, `K = 2` satisfies ADR-0366 (`ceil(N/2) <= K <= N`), an election needs
two votes, and one follower may be down while the primary is killed or a
cutover is proposed. Roles move during the run. The rotating slot never votes
and never counts toward the quorum, so sharing the load machine costs it
latency fidelity only.

Profile A serves three named databases, each replicated:

- `desk`: the TicketDesk campaign application (commands, events, outbox,
  consumers, projections, columnar view, hosted MCP);
- `orders`: the saga application (see Workload);
- `wide`: one projection above the 65,536-group source bound, used to prove
  the typed outcome for a projection that cannot be closed over a prune. It is
  the only database whose expected retention result is a typed hold.

Commit profile: `standard` (group commit), the production default.

**Profile B, secondary (6 hours, after profile A, same machines).** Profile A
is torn down, the other two replica machines are deleted, and two of the
replica machines are reused with fresh stores beside the load machine:
primary and one follower, `commit_acknowledgement = "local"`, no voters, no
automatic failover, commit profile `hardened`, one lap. It is needed because
three code paths are unreachable in profile A: direct-fence promotion without
voters (ADR-0380 decision 13), accepted-loss promotion with a non-zero
recorded RPO, and follower retirement without a lease tracker (ADR-0377
decision 9). It also carries the `hardened` profile on real disks.

**Hardened under quorum.** Covered by the shake-down, which runs the profile A
schedule under both commit profiles. There is no 24-hour quorum run under
`hardened` (maintainer, 2026-11-21).

**TLS.** Every listener and every replication link uses `direct_tls` with
`auto_issue = true` and `validity_days = 1`, the product minimum. Renewal is
due at two thirds of the lifetime, about hour 16, so every node renews once
inside the run with no time compression. Clients pin the CA. One natural
renewal per node and about eight retention cycles per run are accepted as
sufficient (maintainer, 2026-11-21); no setting is time-compressed to get
more.

**Machines, by specification only.**

| Role | Count | Shape | Why this much |
|---|---:|---|---|
| Replica | 4 | 4 vCPU, 16 GiB, 250 GiB durable SSD | One core for the single writer or applier, one for storage sync and the journal, two for the request runtime, projections, columnar maintenance, and backup. Below this, CPU starvation expires the 3-second lease and elections become harness noise. Memory covers three databases and a restore; the disk covers the retained-history model at the rates below with headroom. |
| Load | 1 | 8 vCPU, 32 GiB, system disk plus one independent 250 GiB durable SSD | Four driver-host pools, workers, relays, recorder, continuous checker, controller, and the rotating slot on the second disk. |

Same zone, private network. The load machine's monotonic clock timestamps
every recorded client operation, and the clock scenario never targets it.
Machines are created for an attempt from a prepared image and deleted, with
their disks, once digests and summaries are copied out; nothing is left
running between attempts. Preemptible capacity is not used for a qualifying
run on any role: a preempted replica is a machine loss the schedule did not
inject and the oracle cannot explain, and a preempted load machine ends the
run. It is acceptable for cloud shake-downs and calibration, whose receipts
never qualify. Evidence records CPU model, vCPU count, memory, storage class,
and operating-system version, and never a hostname, address, account, project,
zone name, or home path.

Cloud resources get discreet, generic names: instances `test1` to `test5`,
their extra disks `test1-data` and so on, and the prepared image a similarly
generic name. No instance, disk, image, network, or other resource name
contains `riffdb` or any product or project name. The topology file maps slot
names (a1 to a5) to these resource names; only slot names appear in evidence.

Host validity is the existing whole-window rule
applied per machine: more than 1.00 percent CPU steal, a reboot, hardware or
counter drift, or an interfering process invalidates the run.

### Machine-hours per attempt and teardown

Machine-hours are machine count times wall-clock hours, with vCPU-hours beside
them because the shapes differ. No prices are recorded here.

| Phase | Machines | Hours | Machine-hours | vCPU-hours |
|---|---|---:|---:|---:|
| Profile A | 4 replicas (4 vCPU) and the load machine (8 vCPU) | 26 | 130 | 624 |
| Profile B | 2 replicas (4 vCPU) and the load machine (8 vCPU) | 6 | 18 | 96 |
| **Attempt** | | | **148** | **720** |

Profile A's 26 hours are the 24-hour run plus two hours for creation from the
prepared image, preflight and postflight host validity, and copying digests
and bounded summaries out. Profile B's one lap runs only the families that
apply to it, so its setup fits inside its six hours. Calibration is not part
of an attempt: it runs once before the freeze on the same five shapes, about
one hour (5 machine-hours), and is repeated only if the shapes change or the
rates fail its rule. A failed attempt ends at the first violated invariant, so
148 is a ceiling per attempt, not an average.

Calibration is also the harness's first run on separate machines. WP-971 is
built and gated without any cloud time; the separate-machines half of its exit
gate (a five-node quorum cluster and a two-node pair from one topology
description each, surviving a relayed partition and a kill) is proven by the
calibration run, which therefore precedes the freeze.

Two validator rules make the cost bound enforceable rather than advisory. The
receipt records each machine's creation and deletion times and the
machine-hours of each phase, and the validator rejects as non-qualifying:

- an attempt whose recorded machine-hours exceed 148;
- an attempt in which any created machine lacks a deletion record.

Repeats. A run invalidated by host interference (steal, a reboot, hardware
drift, an interfering process), not by a product failure, may be repeated
without a product change at most twice per release candidate. A third repeat
needs explicit maintainer approval, recorded with the attempt. A run that
fails on a product invariant is repeated only after a product change. Every
receipt records its attempt number for the release candidate and the
classification of each earlier attempt.

Teardown is part of the procedure, not a courtesy:

- The two replica machines profile B does not use are deleted, with their
  disks, as soon as profile A's evidence is copied out.
- The remaining three are deleted, with their disks, when profile B ends or
  fails.
- Nothing runs, and no disk or image beyond the prepared base image is kept,
  between attempts. Every attempt starts on freshly created machines, so no
  state, warmed cache, or leftover process can carry from one attempt into
  the next, and host validity starts from a known boot.
- A repeat attempt is a new attempt at the full ceiling, on newly created
  machines; there is no partial resume of a failed run.

Rejected alternatives, recorded with their machine-hours for the decision
record: eight 8-vCPU machines running both profiles for 24 hours (208), profile
B as extra processes on two of profile A's machines (130; A and B would share
CPU, kernel, and machine-wide faults, so a red verdict could not be
attributed), and three 2-vCPU replicas with two voters and a 4-vCPU load
machine (122; a follower fault during a primary fault becomes unavailability,
and CPU starvation makes elections and every timing bound unreliable).

What these machine sizes change in the claims:

- Correctness invariants (oracle items 1 to 10, 13, and 15) are unchanged at
  any size.
- RTO is still measured and gated for every event, but the gates are ceilings
  for this machine shape and are not product service levels.
- Latency and throughput become records, not claims. The only latency gate is
  a liveness guard in fault-free windows.
- The workstation shake-down claims no timing at all, and its storage-stall
  scenarios are weak because containers share one device.

## Workload

Rates are offered (open-loop) rates with a closed in-flight ceiling, as in
ADR-0265, so a stalled node shows up as latency and backlog rather than as a
quietly lower rate.

| Profile | Steady commands/s | Burst commands/s | Reads/s | In flight |
|---|---:|---:|---:|---:|
| A (`standard`, quorum) | 100 | 300 for 10 minutes each hour | 400 | 32 |
| B (`hardened`, local) | 25 | 75 for 10 minutes each hour | 100 | 8 |

Reasons. Four operations per second never queued anything behind the single
writer, and replication, quorum waits, and follower apply were therefore never
under pressure. Profile A matches the rates ADR-0265 already holds on one
node, which is about 11 million commands in 24 hours: enough to recycle
journal generations continuously, to cross every retention threshold several
times, and to give each follower a real apply backlog after a restart. The
first draft offered twice this; the rates were halved to fit 4-vCPU replicas,
because a fault, not saturation, must explain every slow window. Follower lag
is produced by the delay, stall, and restart scenarios rather than by raw
rate. A calibration rule keeps that honest: calibration measures closed-loop
quorum-acknowledged capacity on the campaign machines, and the manifest may
be frozen only if the steady rate is at most 25 percent and the burst at most
75 percent of it. If not, the rates are revised before the freeze, never
after. This campaign makes no `PERF-*` claim.

Composition of profile A commands: `desk` 65/s, `orders` 8 saga starts/s
(about 24 step commits/s), hosted MCP tool calls 3/s, consumer and reaction
acknowledgements 8/s. Half of the reads go to followers.

- **Four languages.** Rust drives the sustained rate. Go, TypeScript, and
  Python each hold a fixed 5 commands/s and 10 reads/s through the driver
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
  projection in `wide`; one columnar view served on followers.
- **Vectors.** Vector index writes and ANN (`nearest`) queries are in scope
  and owned by WP-973: a projected vector field with a declared
  `ann_threshold` and `recall_target_bps`, populated above the threshold in
  some organizations so both the exact and the graph tier serve, written at
  a fixed share of `desk` commands and queried on the primary and on
  followers. Correctness: at each quiescent checkpoint, sampled ANN results
  are recomputed exactly from exported vectors; results never leave the
  caller's organization or policy, and recall over the sample meets the
  declared target. The ANN graph cache has a fixed memory limit, but the
  release binary exposes no gauge for its occupancy (the per-graph
  accounting is compiled only into `test-fixtures` builds), and the campaign
  adds no hook. The cache budget is therefore observed indirectly: its limit
  is a declared term of each node's fixed-plus-retained memory model, and
  oracle item 14 checks process memory against that model on every node,
  including after restarts, when graphs reopen cold. If a public cache gauge
  is later added under its own package, the campaign reads it instead.
  Vector follower state across a prune rides on R1 to R3 and is gated with
  them on the projection successor.
- **Hosted MCP.** Eight concurrent hosted sessions per capability across three
  capabilities, reconnecting at the 900-second session lifetime.
- **Follower reads.** `Causal` reads with tokens from the writing client,
  `Bounded`, and `Available`, on voters and on the non-voter.

## Schedule

Profile A's 24 hours are four six-hour laps; profile B runs one lap of the
families that apply to it. Each lap runs every family below; the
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
the catalog foundation of proposed ADR-0384 (WP-965 to WP-970); "projection
successor" means that foundation plus whichever accepted record and packages
replace ADR-0383 (today WP-961 to WP-964).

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
| C1 | The TLS relay severs a connection after the commit; all four languages recover the stored outcome | WP-957 and the `RecoverOutcome` call |
| C2 | Same idempotency key with different input is refused typed; no second effect | now |
| C3 | Sever, then kill the primary before the lookup; recovery completes on the promoted node or reports `OutcomeUnknown`, and the oracle resolves it | WP-957 and the `RecoverOutcome` call |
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
| U1 | The cluster starts on the published 0.2.5 release under load and is taken to the candidate by the documented 0.2.5 to 0.3.0 procedure, whatever it finally is; the write outage is measured against a frozen bound | WP-956, WP-965 to WP-970 |
| U2 | A node that has taken the procedure and one that has not refuse each other typed | WP-960 |
| U3 | The stores carried through the procedure include saga rows in flight and one store promoted under 0.2.5 | WP-954, WP-956, WP-965 to WP-970 |

The procedure is still moving. As of this revision it involves an offline
conversion run as a daemon mode, `riffdbd --convert-storage <ALIAS>` with the
node's normal start arguments, and proposed ADR-0384 would add an offline
catalog cut for every existing store and a re-bootstrap of followers. The
scenario is written against the handbook's upgrade page as shipped with the
candidate, not against any one of those drafts.

The source is the published 0.2.5 artifact and nothing else; it is never built
from the tag. Setup obtains it once, before the run, with the shipped signed
installer, which verifies the publisher's signature and checksum. The frozen
manifest pins the artifact's SHA-256 and each binary's SHA-256; setup refuses
on any mismatch, and the receipt records the same digests. Client applications
start on the bindings generated by 0.2.5 and are regenerated as the procedure
requires. The release-pairs fixture is the authority for which upgrade edges
exist; every edge it declares into the candidate runs once.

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
    measured per event from fault injection to the first acknowledged write
    and gated at ceilings for the chosen machine shape: 60 seconds for
    automatic failover, including promotion validation on the long-running
    campaign store and not only on a fresh one, 30 seconds of write pause for a switchover, 120
    seconds for a restart, 480 seconds for a restore into an empty
    replacement. These are not product service levels. The upgrade outage is
    recorded with a frozen bound.
12. **Latency and throughput.** Five-minute windows report p50, p95, p99,
    p99.9, and the exact maximum from a histogram that covers 1 microsecond to
    120 seconds; a sample outside it fails the window instead of landing in an
    overflow bucket. Fault windows are reported, not dropped. Latency and
    throughput are records, not claims: the gate is that fault-free windows
    sustain the offered rates with p99 under one second.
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
and the shake-down receipt that covers quorum under `hardened`.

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

Forty-five minutes, every scenario once, profile A under both commit profiles
and profile B, on one workstation. The orchestration takes a topology
description as data (slots, placement, disks, links), so the shake-down and
the qualifying run execute the same code with a different description: here
every node is a container, every link passes through the relay, and
partitions, one-way drops, and delay are injected there. Rates are a tenth of
the campaign's. This is sound for logic and ordering and weak for storage:
the containers share one device, so stall scenarios use a process stop and
prove little about sync behavior, and no latency or RTO figure means
anything. The clock scenario runs only where the container runtime can give
a node its own wall clock; otherwise it is skipped and listed. Its receipt is
always `shake_down`. It is what a developer runs before asking for machines,
and a seeded ten-minute subset is small enough for the full battery.

The one-hour calibration on the campaign shapes (see Machine-hours per
attempt) also serves as the only cloud shake-down and as the
separate-machines half of WP-971's exit gate. Preemptible capacity is allowed
for it, because its receipt never qualifies. No other cloud time is spent
while the harness is being built.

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
