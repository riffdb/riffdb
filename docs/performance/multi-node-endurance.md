# Multi-node endurance campaign (design)

This page holds the scenario catalog, oracle detail, and budget for the 24-hour
multi-node endurance campaign that proposed ADR-0385 makes a gate for release
0.3.0. Proposed ADR-0386 fixes the machines, budget, fault mechanisms, and
operating rules. It is a design: no harness, workload, or receipt described
here exists yet, and nothing on this page is available behavior. The
single-node [alpha endurance harness](alpha-endurance.md) and the TicketDesk
lifecycle rehearsal (ADR-0265) remain what they are; this campaign reuses their
conventions and replaces neither.

Superseded in part: accepted ADR-0399 removed every storage conversion and
upgrade before 1.0 (WP-998), so the upgrade pre-phase below, its conversion
oracle and the scenarios that depend on a converted store cannot run as
written. The proposed records must replace them before the campaign is built;
nothing below describes a supported upgrade.

Why it exists: the 72-hour alpha run drove one daemon with no follower at four
operations per second, and the 24-hour TicketDesk rehearsal drove one primary
and records itself as not qualifying. The only replication evidence is a short
drill. No long run has included a follower, a failover, an online contract
migration, an upgrade, a saga, or hosted MCP traffic, and the defects found by
real-daemon tests in November 2026 were all in those combinations.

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
- Workload, catalog, schedule, thresholds, resource model, and hardware
  inventory are frozen before qualification. Failed runs are preserved and
  never relabelled.
- `transport_attempts == logical_operations + declared_retries`, exactly.

## Phases of an attempt

1. **Upgrade pre-phase.** A 0.2.5 cluster accumulates real history and is
   converted offline to the candidate (see Upgrade pre-phase).
2. **Profile A**, 24 measured hours on the converted store with the
   candidate's clients.
3. **Profile B**, 3 measured hours on two of the replica machines.

The upgrade is a distinct phase so that the conversion runs on a store with a
real history (a prune, a journal recycle, a promotion, a retired follower)
rather than on an almost empty one, and so that the 24-hour workload, its
contracts, and its four-language recorders need only the candidate.

## Topology

This is the only topology (ADR-0386). The maintainer chose it on 2026-11-21
(the "lean separated" option) because machine cost is controlled as a
standing rule. What the invariants need is that no two replicas share a
machine or a disk, so that a partition is a real network event and a storage
stall or loss is independent per replica. They do not need large machines:
the purpose is correctness under combined faults, not throughput.

**Profile A, main (24 hours).**

| Slot | Role at start | Placement |
|---|---|---|
| a1 | primary and voter: `[server.replication.control_plane]` (ADR-0387), `commit_acknowledgement = "quorum"`, `quorum_ack_followers = 1`, `auto_failover = true`, lease and election timeout at the product defaults | replica machine 1 |
| a2, a3 | voters, added by `riffdb cluster member add` and `promote` after `riffdb cluster init` on a1 | replica machines 2 and 3 |
| a4 | non-voting learner: registered, bootstrapped, and added by `riffdb cluster member add`; receives every frame and serves follower reads | replica machine 4 |
| a5 | rotating slot: fresh bootstrap target, restore target, and between those a registered learner read follower | load machine, own disk |

Three voters plus one learner (maintainer, 2026-11-21). Under ADR-0387 the
voters include the primary, asynchronous followers are learners, automatic
failover needs a control plane and quorum acknowledgement, and membership
changes only by `riffdb cluster member` commands: there is no static `voters`
setting, and a configured one is refused. With `N = 3` voters, `K = 1` is
inside ADR-0387 decision 8's range (`ceil(N/2) - 1` to `N - 1`): a write needs
the primary and one voter, an election needs two of three votes, and one voter
may be down while writes continue. A voter fault that overlaps a primary
fault is unavailability until a voter returns, which the oracle accepts only
as typed unavailability, never as loss. Four voters would tolerate no more
faults (a majority of four is three) and would leave the learner path
untested; the learner is the standing replacement in the membership
scenarios (P3, P4). Roles move during the run. Learners never vote and are
never counted toward the quorum, so sharing the load machine costs a5
latency fidelity only.

Profile A serves three named databases, each replicated:

- `desk`: the converted TicketDesk store, migrated online after conversion to
  the campaign contract (commands, events, outbox, consumers, projections,
  columnar view, vectors, hosted MCP);
- `orders`: the saga application (see Workload), created after conversion;
- `wide`: one projection above whatever per-source bound replaces today's
  65,536-row bound under ADR-0384 decision 19(a), sized at the freeze, used to
  prove the typed outcome for a projection that cannot be closed over a
  prune. It is the only database whose expected retention result is a typed
  hold.

Commit profile: `standard` (group commit), the production default.

**Profile B, secondary (3 measured hours, after profile A).** Two replica
machines are deleted when profile A ends; the other two are reused with fresh
stores beside the load machine: primary and one follower,
`commit_acknowledgement = "local"`, no control plane, no automatic failover,
commit profile `hardened`. It is needed because three code paths are
unreachable in profile A: direct-fence promotion without a control plane
(ADR-0380 decision 13, kept for non-control deployments by ADR-0387 decision
12), accepted-loss promotion with a non-zero recorded RPO, and follower
retirement outside a control plane (ADR-0377 decision 9). It also carries the `hardened`
profile on real disks.

**Hardened under quorum.** Covered by the shake-down, which runs the profile A
schedule under both commit profiles. There is no 24-hour quorum run under
`hardened` (maintainer, 2026-11-21).

**TLS.** Every listener and every replication link uses `direct_tls` with
`auto_issue = true` and `validity_days = 1`, the product minimum. Renewal is
due at two thirds of a leaf's lifetime, fixed by its issuance time. Every
node whose leaf was issued at least 16 hours before the end of profile A
renews inside the run; that always includes a1 to a4, which are bootstrapped
in the pre-phase. a5 is recreated several times and is covered only when one
of its incarnations lives long enough. Clients pin the CA. One natural
renewal per covered node and about eight retention cycles per run are
accepted as sufficient (maintainer, 2026-11-21); nothing is time-compressed.

**Machines, by specification only.**

| Role | Count | Shape | Why this much |
|---|---:|---|---|
| Replica | 4 | 4 vCPU, 16 GiB, system disk plus one separate 250 GiB durable SSD data disk mapped through device-mapper | One core for the single writer or applier, one for storage sync and the journal, two for the request runtime, projections, columnar maintenance, and backup. Below this, CPU starvation expires the 3-second lease and elections become harness noise. Memory covers three databases and a restore; the data disk covers the retained-history model at the rates below with headroom, and is the only device the storage stall suspends, so the orchestrator's agent and logs on the system disk keep running. |
| Load | 1 | 8 vCPU, 32 GiB, system disk plus one independent 250 GiB durable SSD | Four driver-host pools, workers, relays, recorder, continuous checker, controller, and the rotating slot on the second disk. |

Same zone, private network. The load machine's monotonic clock timestamps
every recorded client operation, and the clock scenario never targets it.
Preemptible capacity is not used for a qualifying attempt on any role: a
preempted replica is a machine loss the schedule did not inject and the oracle
cannot explain, and a preempted load machine ends the run. It is acceptable
for calibration, whose receipt never qualifies. Evidence records CPU model,
vCPU count, memory, storage class, and operating-system version, and never a
hostname, address, account, project, zone name, cloud resource name, or home
path. Host validity is the existing whole-window rule applied per machine:
more than 1.00 percent CPU steal, a reboot, hardware or counter drift, or an
interfering process invalidates the run.

**Names and the topology file.** Cloud instances and disks get discreet,
generic names made of a short neutral word and a sequence number, with disks
named after their instance. No instance, disk, image, network, or other
resource name contains `riffdb` or any product or project name. Resource
names are never committed, because on most platforms an instance name is
also its hostname: evidence uses slot names (a1 to a5) only. The cloud
topology file, which maps slots to resources and carries the zone and
addresses, is operator-local and is never committed. The local container
topology, `fixtures/endurance/multi-node-topology-local-v1.json`, is the only
topology description committed as a fixture. The operator-local file is named
`multi-node-topology-cloud-v<N>.json` and kept in the harness's operator-local
state directory outside the repository; the root `.gitignore` carries the
pattern `multi-node-topology-cloud*.json` (no leading slash, so it matches at
any depth) as a second guard. WP-971's validator check, run in the full
battery, rejects any committed topology of the cloud kind or one carrying a
zone, address, or resource name, whatever its file name.

### Budget and teardown

The ceiling is 148 machine-hours per attempt (ADR-0386). Machine-hours are
machine count times wall-clock hours; no prices are recorded here.

| Phase | Machines | Hours | Machine-hours |
|---|---|---:|---:|
| Pre-measurement, one cumulative deadline (planning split: create and preflight 0.5 h, 0.2.5 history 1.25 h, upgrade procedure and conversion oracle 0.75 h, capacity probe, contract deployment, and seeding 0.5 h) | 5 | 3.0 | 15.0 |
| Profile A, measured | 5 | 24.0 | 120.0 |
| Replicas a3 and a4: postflight, copy-out, delete | 2 | 0.25 | 0.5 |
| Profile A close-out, profile B setup and hardened capacity probe on a1, a2, load | 3 | 0.5 | 1.5 |
| Profile B, measured | 3 | 3.0 | 9.0 |
| Profile B close-out, delete | 3 | 0.25 | 0.75 |
| **Attempt** | | | **146.75** |

The 1.25 machine-hours left are reserve for deletion latency. The complete
history check of about 46 million operations runs off the machines after
copy-out; only the continuous checker runs on the load machine. The data
disks add disk cost for about 31 hours per attempt, not machine-hours.

The pre-measurement work has one cumulative 3.0-hour deadline rather than one
deadline per step, so a slow conversion can borrow from a fast history phase.
The manifest fixes the 0.2.5 history size as a pre-phase operation count. The
full-catalog shake-down (WP-975) runs the pre-phase on a workstation at
campaign rates and that operation count, and the freeze is refused unless
1.5 (maintainer, 2026-11-21) times its measured history, upgrade, oracle,
contract deployment, and seeding time, plus 0.5 hours for machine creation and
preflight and the 10-minute capacity probe, which a workstation cannot
measure, is at most 3.0 hours.

Enforcement:

- Each deadline in the table is enforced; a phase that misses it ends the attempt as
  `over_budget`; teardown starts no later than the point where projected
  machine-hours plus deletion time reach the ceiling, so the ceiling is never
  crossed by a slow phase.
- Machines are deleted with their disks as their last phase ends. Nothing
  exists between attempts except the prepared base image; every attempt starts
  on newly created machines, so no state, warmed cache, or leftover process
  carries over, and host validity starts from a known boot.
- Creation, deletion, shape, and provisioning model come from the provider's
  own operation records, exported after teardown and bound by digest. The raw
  export stays operator-local; the committed summary is keyed by slot.
- The validator rejects as non-qualifying an attempt whose recorded
  machine-hours exceed 148 or in which any created machine lacks a deletion
  record.
- Every attempt is registered in the evidence ledger, with its number for the
  release candidate, before its machines are created.

**Calibration.** Once before the freeze: at most 5 machine-hours on the five
campaign shapes (about one hour), plus at most 1 machine-hour to prepare the
base image. Calibration is the harness's first run on separate machines and
is where WP-971's separate-machines gate is proven (a five-node quorum
cluster and a two-node pair, each from one topology description, surviving a
relayed partition and a kill); no other cloud time is spent while the harness
is built. It is bound to its binary digest, may use preemptible capacity,
and blocks the freeze until it passes; a failed calibration is repeated at
most once without maintainer approval. Because calibration runs before the
release candidate exists, the rate rule is checked again on the candidate by
a ten-minute closed-loop capacity probe inside every attempt, after
conversion and before profile A starts; a failing probe ends the attempt as
`interrupted` and the rates are revised before the next freeze.

Rejected alternatives, with their machine-hours: eight 8-vCPU machines running
both profiles for 24 hours (208); profile B as extra processes on two of
profile A's machines (130; A and B would share CPU, kernel, and machine-wide
faults, so a red verdict could not be attributed); three 2-vCPU replicas with
a 4-vCPU load machine (122; no learner remains for the membership scenarios,
and CPU starvation makes elections and every timing bound unreliable).

What these machine sizes change in the claims:

- Correctness invariants are unchanged at any size.
- RTO is still measured and gated for every event, but the gates are ceilings
  for this machine shape and are not product service levels.
- Latency and throughput are records, not claims. The only latency gate is a
  liveness guard in fault-free windows.
- The workstation shake-down claims no timing, except the pre-phase duration
  the freeze-fit check uses, and its storage-stall scenarios are weak because
  containers share one device.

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
node, which is about 11 million commands in 24 hours: enough to recycle journal
generations continuously, to cross every retention threshold several times,
and to give each follower a real apply backlog after a restart. A fault, not
saturation, must explain every slow window, so follower lag is produced by
the delay, stall, and restart scenarios rather than by raw rate. The steady
rate must be at most 25 percent and the burst at most 75 percent of the
closed-loop quorum-acknowledged capacity measured on the candidate by the
in-attempt probe. This campaign makes no `PERF-*` claim.

Composition of profile A commands: `desk` 65/s, `orders` 8 saga starts/s
(about 24 step commits/s), hosted MCP tool calls 3/s, consumer and reaction
acknowledgements 8/s. Half of the reads go to followers.

- **Four languages.** Profile A clients use the candidate's generated
  bindings. Rust drives the sustained rate. Go, TypeScript, and Python each
  hold a fixed 5 commands/s and 10 reads/s through the driver host with
  `standby_endpoints` and `read_replica_endpoints` configured, and each
  records a full history. A stalled language frontier fails the run.
- **History model.** The campaign contract gives `desk` an append-only
  per-key log: each command appends one globally unique element to one of 16
  hot or 4,096 cold keys under a caller-chosen idempotency key. A per-key read
  returns the log's length and a bounded tail window (at most 256 elements) at
  one snapshot sequence, so it stays a bounded read however long the log
  grows; whole logs are compared from exports at quiescent checkpoints.
  Unique elements make the history check linear in its size.
- **Sagas.** TicketDesk has none and no example application declares one. The
  campaign adds a second example application, `orderdesk`, on the candidate:
  reserve stock, write the order, capture payment, with declared
  compensations, one step that can end `no_effect`, and one saga with an
  uncompensated terminal arm. Stock and ledger totals obey a conservation law
  the oracle checks.
- **Events, outbox, consumers.** The TicketDesk reactive module, two durable
  consumers (one contextual), and the `durable_local` outbox destination, on
  whichever node is primary. Each consumer applies its effect idempotently,
  keyed by event, so the oracle can count effects.
- **Projections.** A grouped count and sum keyed by organization, day, and
  assignee, sized to about 50,000 groups, below the source bound; the
  over-bound projection in `wide`; one columnar view served on followers.
- **Vectors.** Vector index writes and ANN (`nearest`) queries are in scope
  and owned by WP-973: a projected vector field with a declared
  `ann_threshold` and `recall_target_bps`, populated above the threshold in
  some organizations so both the exact and the graph tier serve, written at a
  fixed share of `desk` commands and queried on the primary and on followers.
  At each quiescent checkpoint, sampled ANN results are recomputed exactly
  from exported vectors; results never leave the caller's organization or
  policy, and recall over the sample meets the declared target. The ANN graph
  cache has a fixed memory limit, but the release binary exposes no gauge for
  its occupancy (the per-graph accounting is compiled only into
  `test-fixtures` builds), and the campaign adds no hook. The cache budget is
  therefore observed indirectly: its limit is a declared term of each node's
  fixed-plus-retained memory model, and the resource check compares process
  memory against that model on every node, including after restarts, when
  graphs reopen cold. If a public cache gauge is added under its own package,
  the campaign reads it instead. Vector follower state across a prune rides
  on R1 to R3 and is gated with them.
- **Hosted MCP.** Eight concurrent hosted sessions per capability across three
  capabilities, reconnecting at the 900-second session lifetime.
- **Follower reads.** `Causal` reads with tokens from the writing client,
  `Bounded`, and `Available`, on voters and on the learners.

## Upgrade pre-phase

The upgrade follows the procedure of the accepted record governing 0.2.5 to
0.3.0, today proposed ADR-0384 decision 18, and the scenarios are rewritten if
the accepted text differs. No other upgrade path is exercised: the
release-pairs fixture's `online_epoch_upgrade` edge is removed by WP-978
before the freeze, and the campaign does not run "every declared edge".

1. **Source artifact.** `riffdbd` 0.2.5 comes from the published, verified
   0.2.5 release bundle, never built from the tag. The 0.2.5 signed installer
   installs only the `riffdb` CLI, so it cannot supply the server. The frozen
   manifest pins the bundle's SHA-256 and each binary's SHA-256, `riffdbd`
   included; setup checks them and the checksums published with the bundle,
   and refuses on any mismatch. The receipt records the digests and how the
   bundle was verified.
2. **0.2.5 history, in a fixed order.** a1 to a4 run 0.2.5 under local
   acknowledgement and manual promotion, driven by a Rust client and the
   TicketDesk contract built from the v0.2.5 tag (a client, not the server
   artifact). The manifest fixes the order: (a) seed and run the workload;
   (b) a promotion (fence, then promote); (c) re-bootstrap the fenced node;
   (d) retire one follower; (e) last, the online retention prune and a
   journal recycle; no follower restart, promotion, or bootstrap follows the
   prune. The order is forced by a known defect: ADR-0383's probe found that
   after a replicated prune, follower restart, promotion, and fresh bootstrap
   all fail, and the same checkpoint code exists at the v0.2.5 tag, so any
   other order would fail the pre-phase for a 0.2.5 defect the campaign
   cannot fix. The receipt records each step as pre-phase evidence.
3. **Upgrade procedure.** (a) Retire every follower registration on the
   running primary. (b) Pause every 0.2.5 writer, the TicketDesk reactive
   module and both consumers included (the outage starts here); writes stop
   before the backup because a write acknowledged after it would be lost if
   the conversion failed. (c) Take a verified backup of the primary with the
   0.2.5 binary, the only recovery if a conversion fails after its marker
   floor, then the before snapshot through the export surfaces of step 5; its
   frontier is recorded and must equal the frontier the cut receipt names, so
   no commit may land between the before export and the stop. (d) Stop every
   node and install the candidate everywhere. (e) Run the conversion's dry
   run, then the conversion, on the primary. (f) Start the primary and take a new base
   backup, then run `riffdb cluster init` on it. (g) Empty every follower's
   and every fenced node's data directory, bootstrap it, and add a2 and a3 as
   voters (learner, then voter once caught up) and a4 as a learner by
   `riffdb cluster member` commands (ADR-0387 decision 14). The flag `--accept-missing-promotion-receipt` is
   forbidden; its use fails the attempt. If the accepted projection-successor
   record requires an operator acceptance on the converted store (for a
   projection over a pruned range), it is a declared manifest step executed
   by the documented command and witnessed, never an override flag; if it
   requires none, none occurs.
4. **Outage.** From the writer pause in step 3(b) to the first
   quorum-acknowledged candidate write, under a numeric ceiling of 45
   minutes; it includes the conversion and the follower bootstraps.
5. **Conversion oracle.** Every pre-conversion row is present and unchanged
   after conversion, except the declared deltas: the added `V2ToV3`,
   completion, and promotion-retirement facts, the removed `Retired`
   registrations, the converted saga rows (none at 0.2.5, which has no
   sagas), and the deleted below-anchor history. The comparison uses public
   surfaces only:
   - entities, events, and public audit: `riffdb export` pages, with
     `--events` and `--public-audit` (both exist at v0.2.5), compared by page
     hash after normalising only the manifest fields the export format
     declares as run-specific (operation identity, frontier, timestamps);
     conditional on WP-976's probe that export works on a converted store;
   - consumer checkpoints: `riffdb event status` for every consumer;
   - outcomes and idempotency: for every operation the pre-phase client
     recorded, the candidate SDK's same-key outcome lookup, run after the
     outage ends, must return the stored outcome equal to the response the
     0.2.5 client recorded. No per-operation lookup runs inside the outage,
     and the manifest's operation count keeps the lookups inside the
     pre-measurement deadline.
   Outbox rows and audit facts outside the public audit export have no public
   read surface and are not read privately. ADR-0384's pending requirement
   CVT-009, the test-level proof once planned for them, was withdrawn with the
   conversion (ADR-0399), so no proof covers them.
6. **Hand-over.** The capacity probe runs, the `desk` contract migrates online
   to the campaign contract, `orders` and `wide` are created and seeded, and
   profile A starts with the candidate's clients.

U1, U3, and every profile A scenario also require the projection successor
(the ADR-0384 decision 19(a) packages): after conversion the followers
bootstrap from a store that has pruned, which is the capability R3 and B3
wait for.

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| U1 | The pre-phase procedure on the historied store, within its outage bound | the cut completion reported by the conversion and the first quorum-acknowledged write | WP-956, WP-965 to WP-970, WP-976 to WP-979, WP-983, WP-984, projection successor |
| U2 | A 0.2.5 node pointed at the converted primary is refused typed; no corruption on either side and no service to the 0.2.5 node | the typed refusal recorded on the candidate | WP-970 |
| U3 | The converted store includes the 0.2.5 promotion and retired follower and passes the conversion oracle without the override flag | the conversion oracle with only declared deltas | WP-956, WP-965 to WP-970, WP-976 to WP-979, projection successor |

## Schedule

Profile A's 24 hours are four six-hour laps; profile B runs one shortened lap
of the families that apply to it. Each lap runs every family below; the
variant rotates per lap so that every scenario runs at least twice, except
those the catalog marks once-only (U1 to U3 in the pre-phase, P2 and the
profile B variants, T1 to T3). Three things run across everything else and
produce combinations: the saga, client, and MCP scenarios at the slots in
their tables; a seeded random process kill on some node about every 30
minutes; and family variants defined as sequences, not single actions. A
quiescent checkpoint closes each lap. Lap 4 compresses its families into
minutes 0 to 270 (second table); minutes 270 to 360 are fault-free, with the
random-kill track paused, and end in the final checkpoint.

| Minute of lap | Family |
|---|---|
| 0 to 60 | Retention |
| 60 to 150 | Contract migration |
| 150 to 195 | Promotion, switchover, retirement |
| 195 to 240 | Backup and restore |
| 240 to 300 | Network, disk, clock |
| 300 to 330 | Certificates (lap 3), otherwise repeat of the lap's failed-over state checks |
| 330 to 360 | Quiescent checkpoint and digests |

| Minute of lap 4 | Family |
|---|---|
| 0 to 45 | Retention |
| 45 to 120 | Contract migration |
| 120 to 160 | Promotion, switchover, retirement |
| 160 to 195 | Backup and restore |
| 195 to 245 | Network, disk, clock |
| 245 to 270 | Failed-over state checks |
| 270 to 330 | Fault-free, no kills |
| 330 to 360 | Final quiescent checkpoint and digests |

## Scenario catalog

The catalog is frozen as a fixture with each scenario's ID, family, slot,
prerequisite packages, and witness. A witness is a recorded observation
proving the fault reached its path; it comes from public status, typed
responses, client histories, or action results. A catalog ID absent from the
run, run without its witness, or skipped because a prerequisite package is not
closed in `work_packages.yaml` at the receipt's source revision makes the
receipt `partial`. The freeze is refused while any catalog prerequisite is
not a registered package ID; WP-975 adds each projection-successor package to
its `depends_on` when it is registered.

"Requires" names what must have landed before a scenario can pass. "now" means
it can be built and pass on the current tree. "Projection successor" means the
ADR-0384 decision 19(a) projection packages, once registered, which replace
WP-961 to WP-964. "Control plane" means WP-983 to WP-985 (ADR-0387): every
scenario that fails over, partitions, kills or restarts the primary, switches
over, or changes membership needs it, and a receipt run before they close is
`partial`.

### Retention

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| R1 | Online prune replicates, then the primary is killed and a voter is elected; the promoted node serves, prunes again, and restarts | retention watermark advanced on every node before the kill; new incarnation | projection successor, WP-952, control plane |
| R2 | Online prune replicates, then a voter is restarted and must validate and rejoin | the voter's applied frontier resumes past the watermark | projection successor, control plane |
| R3 | Online prune, then a5 bootstraps empty from the pruned primary and serves follower reads | a5 bootstrap completion; a follower read served | projection successor, control plane |
| R4 | A follower is held behind its hold budget during a burst; prune never passes its acknowledged frontier and health degrades typed first | typed hold health on the primary | now |
| R5 | `wide`: prune is held with a typed reason naming the projection; nothing is pruned | the typed hold naming the projection | projection successor |

### Contract migration

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| M1 | Two-phase cutover of `desk` and `orders` started together; activation only after `K + 1` members are prepared | migration status showing prepared members before activation | WP-953, WP-958, WP-959 |
| M2 | Primary killed while `Proposed`, and in another lap after `Activating` is durable | migration status phase observed before the kill | WP-953, WP-958, WP-959, control plane |
| M3 | A voter killed during the prepare phases; recovery invariants only, with the phase observed at each kill recorded as an edge-hit count (exact prepare edges stay in ADR-0380's process-cut tests) | the recorded phase per kill | WP-959, control plane |
| M4 | Both voters partitioned from the primary during the proposal; the primary self-fences at lease expiry, a voter is elected, the proposal is withdrawn at its deadline, writes resume on the predecessor contract, and the retry succeeds after the heal | the withdrawal status and the successful retry | WP-958, control plane |
| M5 | Migration on a node that was promoted earlier in the run, live and again after its restart | the node's promotion incarnation at the migration's start | WP-952, control plane |
| M6 | A successor changing a role and a row policy with `acknowledge`; the same successor without acknowledgement is refused | the typed refusal | WP-950 |
| M7 | Automatic failover onto a voter holding a prepared cutover; an operator promotion of a target that has not prepared it is refused typed (no loss acceptance exists under quorum acknowledgement, ADR-0387 decision 12) | the prepared marker reported before the failover; the typed refusal | WP-959, control plane |
| M8 | Pause, resume, and abort of a running migration under load, each racing a restart | migration status after each restart | WP-950 |
| M9 | Offline contract apply: no request is admitted until `K` members hold the cutover | refused requests until the status shows `K` members | WP-955 |

### Promotion, switchover, retirement

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| P1 | Lossless switchover under load; the former primary reattaches by delta | switchover receipt; reattached frontier | WP-983, WP-984, WP-985 |
| P2 | Profile B: lag induced on the link, then fence and accepted-loss promotion with writes in flight; the oracle derives the lost range from the follower frontier observed before the fence, it is non-zero, and the receipt's RPO equals it | the pre-fence follower frontier and the promotion receipt | now |
| P3 | Replace a live voter with the learner under write load by one joint membership change, then retire the removed member's registration and re-add it as the learner | the membership change and the retirement receipt | WP-950, WP-983, WP-984, WP-985 |
| P4 | Kill a voter; writes continue on the remaining majority; the operator replaces it with the learner by one joint change and retires the dead member's registration after its removal | the membership change and the retirement receipt | WP-950, WP-983, WP-984, WP-985 |
| P5 | Failover of a node that was itself promoted earlier, then restart; no promotion validation walk on the second start | startup reports no validation walk | WP-952, WP-983, WP-984, WP-985 |
| P6 | The deposed former primary, beyond the designation anchor, is refused as `history_diverged`, keeps its data, and rejoins by `riffdb follower rebootstrap` as a learner, then a voter | the typed refusal, the rebootstrap receipt, and the membership change | WP-983, WP-984, WP-985 |

### Sagas

Each saga scenario has a fixed slot inside another family, so it overlaps a
fault rather than running alone.

| Id | Scenario | Slot | Witness | Requires |
|---|---|---|---|---|
| S1 | Cancel a saga parked on a revoked capability; the pending forward step is dropped or its stored outcome is compensated | migration family, minute 70 | the parked state before cancel | WP-951 |
| S2 | Resume with a narrowed capability succeeds; with a wider one is denied | migration family, minute 100 | the typed denial | WP-950 |
| S3 | Compensation runs after the starting capability expired | network family, during N6 | the capability's expiry observed | WP-954 |
| S4 | A compensation that cannot proceed parks; operator abandon records the uncompensated steps | backup family, minute 200 | the abandon record | WP-954 |
| S5 | The executor is superseded mid-step by a failover; the step commits once | promotion family, during the automatic failover | the step's single commit across incarnations | WP-951, control plane |
| S6 | A capability named in the reserved saga namespace is refused | retention family, minute 10 | the typed refusal | WP-951 |

### Clients and consumers

| Id | Scenario | Slot | Witness | Requires |
|---|---|---|---|---|
| C1 | The TLS-severing relay cuts a dedicated client connection after the request has passed and the response is drained; each of the four languages recovers the stored outcome by the same-key lookup | migration family, minute 120 | at least one recovered stored outcome per language | WP-957 (ADR-0382 shared same-key lookup) |
| C2 | Same idempotency key with different input is refused typed; no second effect | retention family, minute 30 | the typed refusal | now |
| C3 | Sever as in C1, then kill the primary before the lookup; recovery completes on the promoted node or reports `OutcomeUnknown`, and the oracle resolves it | promotion family, with the automatic failover | the lookup result on the promoted node | WP-957 (ADR-0382 shared same-key lookup), control plane |
| C4 | A causal token or cursor from a previous incarnation is refused after a failover and still honoured after a switchover | promotion family, after P1 and the failover | the typed refusal and the honoured read | control plane |
| C5 | A consumer is killed after its command and before its acknowledgement while the primary fails over; redelivery replays the stored outcome | promotion family, with the automatic failover | the redelivery and its replayed outcome | control plane |

### Hosted MCP

| Id | Scenario | Slot | Witness | Requires |
|---|---|---|---|---|
| H1 | A session exceeds its rate bucket and receives the typed limit; others are unaffected | network family, minute 250 | the typed limit | now |
| H2 | Five wrong credentials terminate one session; authenticated activity resets the count | backup family, minute 210 | the termination | WP-950 |
| H3 | Idle expiry, lifetime expiry, and explicit delete each end a session | whole lap, lifetime-driven | each end observed | now |
| H4 | Sessions on a killed primary fail typed and are re-established on the promoted node | promotion family, with the automatic failover | re-established sessions | control plane |

### Backup and restore

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| B1 | Online backup of the primary, restore into empty a5, reconcile against the backup frontier | the restore frontier equal to the backup's | now |
| B2 | The same after an online prune | the watermark inside the restored store | projection successor |
| B3 | A fresh follower bootstraps from the restored node | its bootstrap completion | projection successor |
| B4 | Corrupt, incomplete, and foreign backups are refused before target replacement | the typed refusals | now |
| B5 | Backup retirement holds the retained-artifact bound through the receipted operation | the retirement receipt | now |

### Certificates

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| T1 | Every node whose leaf reaches two thirds of its lifetime inside the run (a1 to a4 always) renews without a restart; clients see a new leaf under the same CA | a new leaf serial observed by a client | now |
| T2 | A node is restarted after renewal and serves the renewed leaf | the renewed serial after restart | now |
| T3 | On a5, a leaf with its CA file missing fails closed at start | the typed start failure | WP-950 |

### Network, disk, clock

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| N1 | Primary isolated from every voter: it self-fences at lease expiry, a voter is elected, the partition heals | the old primary's fenced status; a new incarnation | WP-983, WP-984, WP-985 |
| N2 | One voter isolated and healed; it resumes from its acknowledged sequence | its frontier stall and resume | WP-983, WP-984, WP-985 |
| N3 | Non-transitive partition: the primary loses one voter while that voter still reaches the other voter; writes continue on the remaining quorum, the cut voter's election attempts are refused, and no incarnation changes | no new incarnation; the voter's lag and resume | WP-983, WP-984, WP-985 |
| N4 | The primary's data device is suspended for 20 seconds | a client-observed write stall of at least 15 seconds on the primary | now |
| N5 | One voter's data device is suspended for 20 seconds | that voter's applied frontier stalls at least 15 seconds | now |
| N6 | Time synchronisation is disabled on one node, its wall clock is stepped forward and back by ten minutes, then synchronisation is restored; leases, which are monotonic, are unaffected, and a capability built to expire inside the step answers typed expiry | no election during the step; the typed expiry | now |
| N7 | 200 ms of added delay on one replication link during a burst | the link's lag rising and draining | now |
| N8 | The primary's process is stopped for twice the lease, then resumed: a voter is elected, the resumed node admits no write and releases no result after its lease ended, and it re-attaches or is refused `history_diverged` | the new designation before the resume; no acknowledged write from the old primary after its lease | WP-983, WP-984, WP-985 |

**Measured pause-clock behaviour (`U4` with `N8`, recorded by WP-985).** The control-plane catalog fixture `fixtures/endurance/control-plane-catalog-v1.json` carries the machine-checked `P1`, `P3`, `P4`, `N1`, `N3`, and `N8` entries with their `WP-983`, `WP-984`, and `WP-985` prerequisites. Under a real Linux `SIGSTOP`/`SIGCONT` process pause beyond the 1,500 ms fixture lease (`fault_matrix::leader_pause_beyond_lease_with_boottime_advancing_resumes_with_admission_closed`), `CLOCK_BOOTTIME` advanced `5,233 ms` tracking wall-clock `5,233 ms` (1:1); on resume while network-isolated from the surviving voters, the former primary's admission gate was already closed by its expired `CLOCK_BOOTTIME` lease and refused writes immediately with no stale admission. Under a hypervisor/VM pause where guest `CLOCK_BOOTTIME` freezes completely (modeled via the `test-fixtures` lease-clock freeze seam in `fault_matrix::frozen_clock_pause_under_quorum_never_answers_stale_linearizable_reads`, `fault_matrix::frozen_clock_pause_under_local_never_answers_stale_reads_or_unreceipted_writes`, and explored schedules in `crates/riffdb-sim/tests/control_plane_schedule.rs`), the resumed primary may briefly keep admission open until it hears the higher term (availability cost only, bounded by one peer contact or lease duration after unfreeze), while clock-free `ReadIndex` confirmation prevents any stale linearizable read or un-receipted local-acknowledgement write release (ADR-0387 decision 7, annex 4.9). During WP-985 testing, `N8` also uncovered and fixed a follower stream-retargeting defect: on a `SIGSTOP` pause where TCP sockets stay half-open, surviving followers now check applied designee identity every 100 ms (`DESIGNEE_CHECK_INTERVAL`) instead of waiting up to the 15-minute stream lifetime before switching to the new designee.

A one-direction drop on a single TLS connection is not used: replication
acknowledgements and flow control share the connection with the frames, so an
L4 relay dropping one direction stalls both, and with `K = 1` of two follower
voters one follower's missing acknowledgements would not produce
`OutcomeUnknown` anyway. Certificate behavior under the clock step is recorded, not claimed.

### Process kills

| Id | Scenario | Witness | Requires |
|---|---|---|---|
| K1 | Seeded random `SIGKILL` of any node, about every 30 minutes | the kill and the node's readiness after restart | control plane |
| K2 | `SIGKILL` at edges observed through public status: checkpoint, journal recycle, bootstrap stage, migration phase | the status observed at the kill | control plane |
| K3 | Graceful rolling restart of every node | each node's readiness | control plane |

Fifty-seven scenarios; 14 are marked "now". Failpoints are compiled only into
`test-fixtures` builds, so the qualifying run, which uses the release
artifact, places kills by observing public status and files. Exact crash
tables stay in the repository's process-cut tests.

## Oracle

The recorder writes, for every client operation, the invoke and return times
on the load machine's monotonic clock, the worker, language, node, database,
key, idempotency key, input digest, result class, and whatever the response
carried: commit sequence, history incarnation, contract version, and causal
token. Leadership epoch is not in any public command response and is not
recorded. A result is `ok`, `failed` (a typed error that guarantees no
commit), or `unknown`; the table that maps typed errors to `failed` or
`unknown` is derived from SPEC's commit-state semantics, not written by the
harness, and a misclassified error is an injected-defect test.

1. **No acknowledged write lost.** Every `ok` append is present in the final
   log of its key on every node, in every default primary read invoked after
   its return, and in every read whose token covers its sequence. In profile A
   this has no exception. In profile B the only exception is the range the
   oracle derives from the follower frontier observed before the fence.
2. **No unacknowledged write visible.** A `failed` append is never read. An
   `unknown` append is absent or present; once read it is present in every
   later read of that lineage, and its outcome lookup agrees.
3. **Per-key order.** Every read's length and tail window is consistent with
   one sequence per key. Default primary reads are linearizable against
   real-time order. A `Causal` read contains every write up to its token and
   is a prefix of the order; it is not required to be linearizable. `Bounded`
   and `Available` reads are prefixes only; no per-session monotonicity is
   required, because the product does not promise it across replicas.
   Commit sequences within an incarnation are unique and agree with the
   real-time order of acknowledged writes.
4. **Exactly once per idempotency key.** Each key has at most one effect;
   every retry and recovery of the same key and input returns the identical
   stored outcome on any node and incarnation; a different input is refused.
5. **One primary.** No write is acknowledged under an incarnation after a
   write under a higher incarnation has returned, and a probe writer
   addressed to every node each second is accepted by at most one node per
   round. The probe covers switchovers, which keep the incarnation.
6. **Contract version.** Per database, observed contract versions never go
   backwards on any node, across any failover, and the first observation of a
   successor is not earlier than the durable migration status showing the
   required members prepared.
7. **Quiescent checkpoints.** Each lap's checkpoint pauses every writer,
   including sagas and MCP, and drains consumers. Every live node must reach
   one common applied sequence within a frozen bound, or the attempt fails.
   There, every projection on every node equals an independent recomputation
   from that node's export, and all nodes produce the same content digest of
   authoritative state.
8. **Events, outbox, consumers.** Every event intent of a committed command
   reaches each consumer and its effect is applied exactly once; no intent of
   a command that did not commit is delivered; outbox rows equal committed
   intents at checkpoints; consumer checkpoints never regress.
9. **Sagas.** Every saga is in a declared terminal state at the end, or
   abandoned with its uncompensated steps recorded; the conservation law
   holds, so no compensation ran twice or was skipped.
10. **Retention.** No registered follower inside its hold budget receives
    `history_pruned`; no projection becomes invalid because of a prune.
11. **Conversion.** Every pre-conversion row read through the public surfaces
    of the pre-phase is present and unchanged after conversion, except the
    declared deltas (see Upgrade pre-phase, step 5).
12. **RPO and RTO.** RPO is zero for every quorum-acknowledged write. RTO is
    measured per event from fault injection to the first acknowledged write
    and gated at ceilings for the chosen machine shape: 60 seconds for
    automatic failover, including promotion validation on the long-running
    campaign store and not only on a fresh one, 30 seconds of write pause for
    a switchover, 120 seconds for a restart, 480 seconds for a restore into an
    empty replacement. These are not product service levels. The upgrade
    outage has a ceiling of 45 minutes from the writer pause.
13. **Latency and throughput.** Five-minute windows report p50, p95, p99,
    p99.9, and the exact maximum from a histogram that covers 1 microsecond to
    120 seconds; a sample outside it fails the window instead of landing in an
    overflow bucket. Fault windows are reported, not dropped. The gate is that
    fault-free windows sustain the offered rates with p99 under one second.
14. **Retries.** At most three outer retries per logical operation, each
    inside an observed fault window plus 60 seconds. A fault window runs from
    the action's injection to its observed recovery and closes only on that
    observation: a fault whose recovery is never observed fails a complete
    history, and its window shrinks to the injection, so it excuses nothing
    after it. A retry outside a window is an unexplained error.
15. **Resources.** Memory, database, journal, backup, queue, and backlog
    growth stay inside the declared fixed-plus-retained model on every node,
    including the ANN cache term; no backlog rises through the final
    fault-free period.
16. **Errors.** Every error is typed and in the closed table, which says in
    which scenarios each kind is expected. Anything else fails the run.

Items 1 to 6, 8, and 14 are also checked continuously over a sliding window so
a violation stops the run within minutes.

### History format and checker

The recorder and checker live in `riffdb_testkit_server::history`. Each
worker writes one JSON-lines file: a header naming the schema
`riffdb.multi-node-endurance-history/v1`, the worker, its language, the
clock `linux-clock-monotonic-ns`, and a clock anchor (one `CLOCK_MONOTONIC`
reading paired with one Unix wall-clock reading, taken as the file opens, so
history times can be compared with action windows), then one record per line
in order time
(return time for an operation). Record kinds are `write` and `read` (per-key
appends and reads), `lookup` (a same-key outcome lookup), `probe`, `fault`
and `recovered`, `checkpoint` with its `log` chunks, `profile` (each
database's profile, A or B), `consumers`, `event_intent`, `effect`,
`consumer_position`, `outbox`, `saga`, `conservation`, `ann`,
`replication_refusal`, `projection_status`, `fence`, `promotion`, and
`migration`. Every field is bounded: a line is at most 1 MiB, a name 128
bytes, a read's tail window 256 entries, a log chunk 4,096 elements, and an
unknown field is malformed. A checkpoint records each node's applied
frontier and a digest of its authoritative content taken from that node,
independently of the logs it pages.

The Rust recorder is `history::recorder::Recorder`; the Go, TypeScript, and
Python recorders are in `tests/endurance_history/recorders/`. All four read
`CLOCK_MONOTONIC`, take the return time under the lock that orders the file,
and refuse a record out of order. The `endurance_history` test runs each
language's self-test and checks its times lie between two Rust clock reads
and its anchor agrees with a Rust anchor to within one second.

A fault that never records its recovery is not a malformed history (ADR-0385
decision 9): its window ends at its injection, so nothing after the injection
is excused by it, and the campaign validator reports its scenario as
unwitnessed (a `partial` attempt). A violation outside the shrunken window
still fails the attempt.

The append model makes the check linear. Elements are unique, a write's
acknowledged outcome names its position, and a read returns its key's length
and the window of positions ending there at one snapshot sequence. The final
quiescent checkpoint's logs, which every live node must export identically,
are the one order per key, and every element must sit in the key its write
named. A read must hold every acknowledged write of its key at or below its
snapshot, and a causal read every one at or below its token. A response's
replay flag must agree with the attempts before it (SPEC `OUT-001`): a replay
needs an earlier attempt that could have stored the outcome, and a repeated
outcome must be a replay. The canonical input of an idempotency key is the
one that committed, else the first submitted. A lookup must return the
acknowledged outcome, find nothing for a failed write, and, for an unknown
write, agree with whether it is in the final log.

Each database's profile comes from the checker's caller, which passes the
frozen run manifest's binding (`Config::profiles`), never from the history.
A history's `profile` record is only a cross-check: one that disagrees with
the binding, or names a database the binding omits, is a profile mismatch,
and a database with operations but no binding is malformed. A fence excuses
nothing by itself. Only a promotion receipt in a database bound to profile B
accepts the loss of its fence's range, keyed by profile, database, and fenced
incarnation; a fence without a promotion, a fence or promotion outside
profile B, and a profile A receipt with a non-zero RPO are violations. An
unknown write read and then absent is excused only if every read that saw it
ran on the fenced primary above the follower frontier; one seen at or below
the frontier must survive. Each accepted promotion starts a new lineage:
real-time and snapshot order are checked within a lineage, and every
surviving write, and the longest read at a snapshot at or below the
follower frontier, carries into the next.

`check_complete` streams the files in order time once, then joins facts by
external sort over scratch files: by idempotency key, by key and position, by
element, by key and time, by key and commit sequence, by commit sequence, and
by event. Each sort holds at most `Config::sort_bytes` (32 MiB by default) of
estimated fact size, counting each heap allocation rounded to the
allocator's 16-byte granule plus a 16-byte header, before spilling a run; runs merge in a tree of fan-in
64, so each fact is rewritten once per level. Each join folds its group into
a fixed summary instead of collecting it, so memory is bounded by the seven
sort budgets, one key's 256-entry ring, the real-time floor of one latency
window, and the fault, checkpoint, fence, and promotion metadata, never by
history length or by one key's or element's share of it. The
`endurance_history` test checks two hot-key histories in a child process:
appends, and full-window reads, the largest fact a sort holds. The peak
resident set at 200,000 appends stays within 16 MiB of that at 50,000, and
at 8,000 reads of that at 2,000 (debug builds); in release, 1,000,000
appends against 250,000, and 32,000 reads against 8,000. Run
files are removed as they are merged and when a check ends, on failure too.

`check_continuous` keeps only what a sliding window (600 seconds by default)
holds per key, element, idempotency key, and consumer effect, and checks
there the per-key order, real-time order of primary reads, failed and
misplaced elements, causal tokens and snapshots against the acknowledged
writes it holds, idempotency and replay flags, lookups, and checkpoint logs
shorter than a position it saw. An accepted profile B promotion forgets only
each key's positions after its last acknowledged write, or its longest read,
at or below the follower frontier, and what survives floors the new
lineage's linearizable reads. Anything the window cannot decide, such as a lost write it
no longer holds or a replica difference, is left to the complete check.

The result-class table is computed from the public error registry: a code
whose recovery action is to resolve with the same idempotency key is
`unknown`, every other registered code is `failed`, and a code outside the
registry is an untyped error. The recorders add one code of their own,
`client.not_submitted`, `failed`, for a client failure that provably
happened before any request byte was sent (TLS configuration or handshake,
request identity generation); any other transport failure leaves the commit
`unknown`.

The table also says in which scenario each code is expected, and an error
anywhere else is unexpected:

| Expected | Codes |
| --- | --- |
| Nowhere, inside a fault window too | internal defect, protocol violation, command execution failure, every other code whose recovery is to contact an operator, invalid request, invalid query, response too large, projected source required |
| On a write | invalid input, idempotency key reuse |
| On a write or probe sent to a node other than the current primary | follower mode |
| On a write or probe after its database was fenced | primary fenced |
| On a causal or bounded read at a node other than the primary, during a fault window plus 60 seconds | freshness unsatisfied |
| On a read after the first retention prune | history pruned, snapshot retired |
| Once a contract migration of its database is prepared | contract mismatch, cursor invalid, query unavailable, module unavailable |
| After a restore or an accepted promotion | history incarnation mismatch |
| During a fault window plus 60 seconds | storage unavailable, outcome unknown, cancelled, deadline exceeded, overloaded, projection diverged, authorization denied, capability revoked, `client.not_submitted` |

The current primary is the node of the database's latest acknowledged write
or accepted probe. The latency histogram is log-linear with 128 sub-buckets
per octave from 1 microsecond to 120 seconds (relative error below 1/128),
keeps the exact maximum, and refuses a sample outside that range. Every
attempt is a sample, whatever its result. One-primary probe rounds are kept
per database for one window. Each report lists the first 64 violations,
counts every one, and quotes up to eight lines of the first violation's
records as its counterexample.

Items 11 and 15 are judged by the campaign validator from conversion and
resource observations, not from the client history.

## Classification and evidence

Proposed schemas: `riffdb.multi-node-endurance-manifest/v1`, `-catalog/v1`,
`-schedule/v1`, `-action-result/v1`, `-history-summary/v1`, `-ledger/v1`, and
`-receipt/v1`. The receipt binds the 40-hex source revision of a clean tree,
the `Cargo.lock` digest, the digests of the installed candidate and 0.2.5
artifacts and of each binary, the manifest, catalog, and schedule digests,
per-machine host-validity records, the provider-record digest and slot-keyed
summary, the observation, action-result, history, and conversion digests,
operation counts, the checker's own identity, the attempt number, and the
shake-down receipt that covers quorum under `hardened`.

`classification` is derived by the validator only:

| Class | Meaning | Repeat rule |
|---|---|---|
| `qualifying` | every rule met | none needed |
| `shake_down` | local or calibration profile | never qualifies |
| `partial` | a catalog ID skipped because a prerequisite is not closed | rerun when the prerequisite lands |
| `partial` | a catalog ID missing or unwitnessed for any other reason | shared limit |
| `failed` | any oracle violation, whatever the host validity | only after a product change or a maintainer decision |
| `invalid_host` | host validity broken and no oracle violation | shared limit |
| `interrupted` | harness or infrastructure stop, or a failing capacity probe | shared limit |
| `over_budget` | a phase missed its deadline, or the ceiling or teardown rule broken | shared limit |

The shared limit: `invalid_host`, `interrupted`, `over_budget`, and
`partial` attempts not caused by an unclosed prerequisite may be repeated without a product change at most twice per release candidate
in total; a third repeat needs explicit maintainer approval, recorded in the
ledger. Every attempt is registered in the ledger before its machines are
created and counts. A failed or interrupted run keeps its receipt, with the
first violated invariant or stop reason and a bounded minimal history
excerpt. Nothing is rerun under the same attempt number.

Evidence lives under `release/evidence/multi-node-endurance/`. Raw histories,
logs, and provider exports stay outside the repository; only digests and
bounded summaries are committed. Committed evidence never contains
hostnames, addresses, DNS names, cloud resource names, zone, account or
project names, home paths, credentials or their digests, private keys,
process arguments, raw logs, or tool output.

Verification: a `--self-test` that proves the validator rejects each failure
class (short duration, host interference, an oracle violation inside a
host-invalid window, a skipped, missing, or unwitnessed scenario, a missing
node, an unregistered attempt, an attempt over budget, a machine without a
deletion record, a committed resource name, lost acknowledged write,
duplicate effect, stale read, two primaries, version regression, overflowed
latency, unexplained retry), run by the full battery; and a release-tag
check that refuses 0.3.0 without a qualifying receipt for the exact artifact.

## Requirements

Both records are accepted before any building, so no code merges ahead of
acceptance, and neither keeps a deferred obligation: every proof that lands
in a later package is registered as a requirement owned by that package
(docs/CONTRIBUTING.md, "Obligations and requirement tags"), and the package
cannot close without a `req:` tag, on the named proof, in a public-boundary
test or a CI-run script, for each identifier it owns. END-012 to END-026 are
pending: none is in `SPEC.md` while the records are proposed.

ADR-0386 is accepted first or in the same commit as ADR-0385, which lists it
in `requires`. The acceptance commit of ADR-0385 does these things together:
it adds END-012 to END-024 to SPEC section 24.5.10, after END-011, with the
wording below as it stands at the accepted revision; it adds them to
ADR-0385's `requirements`; it adds each to its owning package's
`requirements`, so requirement coverage holds in that same commit; and it
bumps the SPEC version, adds the revision-history row, and sets
`spec_version` in `work_packages.yaml` to match. The acceptance commit of
ADR-0386 does the same for END-025 and END-026 and WP-971. An acceptance
commit touches only `adr/**`, `work_packages.yaml`, and `SPEC.md`, so a
follow-up commit then rewrites this section to point at the SPEC entries.

| Pending ID | Owner | Origin |
|---|---|---|
| END-012 | WP-975 | release gate |
| END-013 | WP-971 | topology and phases |
| END-014 | WP-974 | catalog and witnesses |
| END-015, END-016 | WP-972 | client history, cluster invariants |
| END-017 | WP-972, WP-975 | recovery and measurement |
| END-018 | WP-971 | evidence redaction and slot-only naming (absorbs ADR-0386's former slot-naming obligation) |
| END-019 | WP-971 | former ADR-0385 obligation: validator rejects every failure class |
| END-020, END-021 | WP-972 | former ADR-0385 obligations: oracle defects, clean real history |
| END-022 | none | withdrawn by ADR-0399 with the conversion; never reused |
| END-023 | WP-974 | former ADR-0385 obligation: shake-down subset in the battery |
| END-024 | WP-975 | former ADR-0385 obligation: release-tag check |
| END-025, END-026 | WP-971 | former ADR-0386 obligations: budget and teardown, committed cloud topology |

END-010's single-node receipt is not claimed by this campaign. The outbox
rows and audit facts of the conversion were to rest on ADR-0384's pending
requirement CVT-009, withdrawn with the conversion by ADR-0399; no evidence
covers them.

Wording added to SPEC in the acceptance commit:

- `END-012`: Release 0.3.0 MUST retain one uninterrupted multi-node endurance
  receipt that the validator classifies `qualifying`, bound to the exact
  release artifact, and the release-tag check MUST verify it. Any oracle
  violation MUST classify an attempt `failed` whatever its host validity.
  Acceptance: the release-tag check refuses a missing receipt, one bound to
  another artifact, and every non-qualifying class.
- `END-013`: The campaign MUST convert a historied 0.2.5 cluster by the one
  supported offline procedure, then run the converted store for 24 hours as a
  quorum-acknowledged primary with three voters and one learner under an
  ADR-0387 control plane and automatic failover, then
  a local-acknowledgement pair under the hardened profile, every replica on
  its own machine and disk, under a closed manifest and inside its declared
  machine budget. Acceptance: the validator rejects a different topology,
  duration, placement, missing pre-phase history, or an attempt over budget.
- `END-014`: The schedule MUST run every scenario of a frozen catalog that
  combines retention, contract migration, promotion, retirement, restore,
  saga, client-recovery, hosted MCP, network, storage, clock, and certificate
  faults, and each scenario MUST record its declared witness. Acceptance: a
  skipped, missing, or unwitnessed scenario makes the receipt `partial`.
- `END-015`: A recorded client history MUST prove that no acknowledged write is
  lost, no failed write is visible, primary reads are linearizable per key,
  causal reads include every write up to their token, every read is a prefix
  of one per-key order, and each idempotency key has exactly one effect and
  one stored outcome. Acceptance: every injected defect class is detected and
  a clean history from real daemons passes.
- `END-016`: Evidence MUST prove at most one writable primary, contract
  versions that never regress, equal replica digests and projections equal to
  recomputation at quiescent checkpoints every live node reaches, conservation
  of committed events through the outbox and consumers, and an offline
  conversion after which every pre-conversion row read through public
  surfaces is present and unchanged except declared deltas. Acceptance: every
  injected defect class is detected.
- `END-017`: RPO MUST be zero for quorum-acknowledged writes; a
  local-acknowledgement promotion's loss MUST be non-zero and equal to the
  range derived from the follower frontier observed before the fence; every
  failover, switchover pause, restart, restore, and the upgrade outage MUST
  stay within the ceilings of ADR-0385 decision 15; latency MUST be reported with exact maxima and no overflow bucket.
  Acceptance: the validator rejects each of those violations.
- `END-018`: Committed campaign evidence MUST describe machines by
  specification and slot only and MUST NOT contain addresses, hostnames,
  cloud resource names, zones, projects, accounts, credentials or their
  digests, process arguments, or raw logs. Acceptance: the validator rejects
  each disclosure class and accepts slot names and specifications. Proof:
  `multi_node_endurance_evidence_names_slots_only`.
- `END-019`: The multi-node endurance validator self-test MUST reject every
  failure class ADR-0385 decisions 9, 17, and 18 name, including a missing
  catalog ID, an unwitnessed scenario, an oracle violation inside a
  host-invalid window, and an unregistered attempt. Proof:
  `multi_node_endurance_validator_rejects_every_failure_class`.
- `END-020`: The history oracle MUST detect every injected defect class of
  ADR-0385 decisions 12 and 13 from a recorded history, including a
  misclassified error, a non-conserved consumer effect, a saga conservation
  break, an ANN result out of scope or below recall, `history_pruned` sent to
  a follower inside its hold budget, and a projection invalidated by a
  prune. Proof:
  `history_oracle_detects_every_injected_defect_class`.
- `END-021`: A clean history recorded from real daemons MUST pass the oracle
  in its continuous and complete modes. Proof:
  `history_oracle_accepts_a_clean_two_node_history`.
- `END-022`: The pre-phase MUST convert a historied 0.2.5 store by the
  supported procedure and pass the public-surface comparison of ADR-0385
  decision 14 with only the declared deltas; a dropped entity, a moved
  consumer checkpoint, or a changed stored outcome MUST fail it. Proof:
  `upgrade_pre_phase_conversion_preserves_authoritative_state`.
- `END-023`: A seeded ten-minute shake-down subset MUST run every scenario
  family on local containers in the full battery, starting from a fresh
  candidate store until every U1 prerequisite closes, the projection
  successor included. Proof:
  `multi_node_shake_down_subset_passes_on_local_containers`.
- `END-024`: The release-tag check MUST refuse 0.3.0 without a qualifying
  multi-node endurance receipt bound to the exact release artifact. Proof:
  `release_tag_requires_a_qualifying_multi_node_endurance_receipt`.
- `END-025`: The validator MUST reject as non-qualifying an attempt whose
  provider-recorded machine-hours exceed 148, a created machine without a
  deletion record, an unregistered attempt, and a phase past its deadline.
  Proof: `multi_node_endurance_validator_enforces_attempt_budget_and_teardown`.
- `END-026`: A committed topology description of the cloud kind, or one
  carrying a zone, address, or resource name, MUST fail the full battery.
  Proof: `multi_node_endurance_rejects_a_committed_cloud_topology`.

## Shake-down profile

Forty-five minutes, every scenario once, profile A under both commit profiles
and profile B, on one workstation, with no cloud time. The orchestration takes
a topology description as data (slots, placement, disks, links), so the
shake-down and the qualifying run execute the same code with a different
description: here every node is a container, every link passes through the
relay, and partitions and delay are injected there. Until every U1
prerequisite closes (WP-956, WP-965 to WP-970, WP-976 to WP-979, WP-983,
WP-984, and the projection successor), the shake-down skips the pre-phase
and starts on a fresh candidate store, listing U1 to U3 as skipped; afterwards it runs the
pre-phase on a small 0.2.5 history. Rates are a tenth of the campaign's,
except in WP-975's full-catalog run, whose pre-phase runs at campaign rates
and the manifest's operation count for the freeze-fit check. This is sound
for logic and ordering and weak for storage: the containers share one
device, so stall scenarios use a process stop and prove little about sync
behavior, and no latency or RTO figure means anything except that pre-phase
duration. The clock scenario is skipped and
listed, because containers cannot have their own wall clock. Its receipt is
always `shake_down`. It is what a developer runs before asking for machines,
and a seeded ten-minute subset is small enough for the full battery.

## What exists and what must be built

Reusable: the manifest, schedule, action-result, receipt, and binding
conventions and much of the validator structure of the alpha harness; the
per-machine host-validity script; the TicketDesk lifecycle load probe, window
accounting, and successor-contract generator; the real-daemon process
controller in the server testkit; the replication relay used by the follower
tests and the TLS-severing relay used by driver conformance; the process-cut
conventions of the storage recovery tests; the history recorders in four
languages and the checker, with injected-defect tests and a clean recorded
two-node history (`riffdb_testkit_server::history`).

Not reusable as is: the simulator models storage only, with no network or
replication, so it contributes seeded schedules and nothing else here. The
existing fault script is single-node and its "network interrupt" is a process
stop.

Built by WP-971 (`riffdb_testkit_server::endurance`, driven by
`./scripts/multi-node-endurance`): the topology, manifest, catalog,
schedule, action-result, observation, ledger, provider-summary, host-validity,
and receipt documents; attempt registration before any machine, phase and
cumulative deadlines with automatic teardown, and role tracking; the per-link
relay that severs, delays, and forms non-transitive partitions; signals, and
on separate machines the device-mapper stall of the data disk and the clock
step with time synchronisation disabled; provider-record binding from a
Compute Engine export; and the validator, which derives the class itself and
checks the history through the checker under the manifest's
database-to-profile binding (`Manifest::checker_config`).

The validator trusts no summary the receipt carries. It derives each
profile's measured duration and the history phase (its steps, in order, and
its operation count) from the history's own records and times, and rejects a
receipt whose summaries differ. Every manifest database needs operations and
a final checkpoint at the manifest's bound. The workload must run
throughout, counting only `ok` operations, and commands (writes) and reads
separately, so a workload whose writes hang or fail while its reads keep
polling is caught: outside a fault window and its 60-second grace, no
database may go longer than the profile's `max_operation_gap_seconds`
without an `ok` command returning, nor without an `ok` read returning, and
every measured hour must hold at least the profile's `min_commands_per_hour`
`ok` commands and `min_reads_per_hour` `ok` reads; any of these broken is
`interrupted`. These are liveness floors; the workload rates themselves are
WP-974's. Every
scheduled action needs a result, unless a recorded stop precedes its due
time. A campaign runs each
scenario at least twice unless the catalog marks it once-only, counting runs,
not actions. A witness lies inside its action's window and phase, and no
witness or evidence digest repeats. The history's faults are exactly the
injecting actions that ran. Through the history files' clock anchors, which
must agree with each other and lie inside the attempt, each fault's
injection lies inside its injecting action's window, and its recovery inside
the window of the first action after it that heals the fault's last target,
both within `FAULT_TIME_TOLERANCE_MS` (one second). The validator replays
the action results in order: an injection holds its targets (its links, or
its slot), each healing action closes its targets' part of the one fault
holding them, and a partition closes only when every one of its links is
healed. A recovery in a later heal's window, a recovery with no healing
action, and an injection on a target another fault still holds are each
refused. The local gate closes a fault at its healing action whether or not
recovery was observed, and records the recovery only when it was. Each slot takes its manifest role, and each kill
or restart changes its slot's role inside the action. The manifest, catalog,
and schedule are the ones the ledger froze at registration, and seal refuses
anything else. The source tree is clean. A campaign's `shake-down/`
directory must hold a shake-down of the same candidate that validates.
Closed packages are read with `git show <revision>:work_packages.yaml` at the
receipt's revision, never from a file the caller names. The revision must be
an ancestor of the repository's HEAD. Git runs with every inherited `GIT_*`
variable removed, with `--no-replace-objects`, no graft file, and no system
configuration, so neither a replace ref nor the caller's environment can
redirect the read.

Host validity is the harness's own raw counters, re-derived but not
cross-checked: no independent host record exists on a workstation, and the
cloud executor that would bind one is not built. A campaign must therefore
bind an independent host record in the receipt's `host_record` (its digest
and each machine's boot identity, as a party other than the harness records
it); without one it is `invalid_host`, so no campaign can qualify until
WP-975 supplies the record. A bound record must name every machine once,
with the boot identity the harness reported. On a cloud topology each
machine's boot identity must differ from every other's, or the attempt is
`invalid_host`. The receipt's build revision is attested by whoever builds:
the daemons report `RIFFDB_GIT_REVISION` as set at build time.

The self-test plants one counterexample per case: the decision-17 classes,
each rejection above, the budget and teardown rules, and each disclosure
class. `./scripts/check-multi-node-endurance` (in the full battery) runs it.
It also checks every tracked file within the size bound, whatever its
extension or its case, for a cloud topology description found by content.
It decodes gzip and zlib, base64 (as a whole file and as any JSON string
value), UTF-16 (by its byte-order mark or its null bytes), and a JSON
document held in a string, each step bounded: at most four encodings deep
and 64 MiB decoded per file, failing past either. It finds a JSON document,
JSON lines, an object embedded in other text, YAML, or TOML, and a fragment
by its distinctive fields (a machine's data disk, a cloud placement), not
only by a `slots` key. A topology split across files whose pieces carry no
distinctive field is not found: a residual hazard. An unreadable,
oversized, or linked file fails. Committed evidence passes two layers: every
string must have its field's allowed shape, and a string under any other key
is refused. The shapes are closed: an enumerated value; a digest under one
of the listed evidence digest keys (any other `*_sha256` or `*_digest` key
is refused); a slot or link name; an error code of the result-class table;
an element of the workload's grammar; a `gate-<database>-<index>`
idempotency key; a witness from the closed vocabulary; a maintainer
approval of the form `maintainer, in session, YYYY-MM-DD`, optionally with
`: ` and a reason; and prose (`detail`, `timing`, a catalog `witness`) in a
closed grammar whose every word is in the vocabulary
`./scripts/endurance-vocabulary` generates from the sources that write it.
Then the pattern scanner refuses addresses, hostnames, resource
names, zones, projects, credentials (including `sk-ant-` and `hvs.` tokens),
process arguments, raw logs, and home paths. It re-validates the committed
exit-gate attempt with a hostile `GIT_*` environment set.
`multi-node-topology-cloud*.json` is ignored.

`./scripts/check-multi-node-endurance-local` is the local exit gate: from
`fixtures/endurance/multi-node-topology-local-v1.json`, a five-node profile A
cluster (quorum acknowledgement, one follower) and a two-node hardened
profile B pair start from the candidate's release image in workstation
containers, every peer and client connection through its link's relay. A
relayed partition and a kill run in each profile under a sequential recorded
workload paced at one step per 100 ms (a rate, not synchronisation; it keeps
the committed history well inside its 4 MiB bound), the final checkpoint
pages every log from every node, and the
receipt must classify `shake_down`. It needs podman and a clean tree. The
release binaries must be built from that tree with
`RIFFDB_GIT_REVISION=$(git rev-parse HEAD)`, and the gate refuses a daemon
that reports another revision. It creates no cloud resource. Its whole
attempt directory and ledger are committed under
`release/evidence/multi-node-endurance/exit-gate/`, and
`multi-node-endurance validate --attempt <that> --ledger <that>/ledger.json
--repository .` reproduces its verdict.

Cloud execution is plan-only, with no executor: `multi-node-endurance plan`
prints the provisioning, fault, and teardown steps for an operator-local
cloud topology (generic `test<N>` resource names only), and nothing runs
them. A clock step disables time synchronisation, steps the clock, and turns
synchronisation back on. Running those steps on separate machines is the
first job of WP-975's calibration.

The local gate has no control plane: until ADR-0387's control plane lands,
profile A runs without voters or automatic failover, its followers are
registered followers, and the kill targets a follower in profile A and the
primary in profile B (a restart, not a failover).

Built by WP-973 (`examples/ticketdesk/{campaign,campaign-v2,campaign-v3,wide}`,
`examples/orderdesk`, `examples/orderdesk/v2`,
`fixtures/endurance/campaign-workload-v1.json`,
`scripts/generate-multi-node-campaign-apps`,
`examples/ticketdesk/src/campaign_workload/`, and
`tests/endurance_history/campaign_workload.rs`): the TicketDesk campaign
application (append-log entity `TicketLogEntry`, grouped event projection
`TicketActivitySummary`, columnar projection `ticket_board`, 384-dimension
vector field `Ticket.embedding`, successor chain `campaign` → `campaign-v2` →
`campaign-v3` including `AuditNoteAccess` role and `Note` row-policy
narrowing), the isolated over-bound projection application `wide`, and the
`orderdesk` saga application (v1 and v2 additive successor with five saga
execution paths, inventory/ledger conservation law, and independent
conservation verifier), all with locked four-language bindings verified by
`scripts/check-generated`. Open-loop workers in Rust, Go, TypeScript, and
Python drive both databases through `riffdb-driverd` (`standby_endpoints` and
`read_replica_endpoints`) under fixed seeds, bounded in-flight ceilings, hourly
bursts, and per-language progress frontiers, alongside the hosted MCP session
driver, durable event consumer and contextual subscription probes, columnar and
ANN (`causal`, `available`, `bounded`) primary/follower reads, quiescent
checkpoint + sampled exact-cosine ANN recall and org-scope verification, and
the WP-972 continuous and complete history oracle. Per ADR-0399, pre-1.0
campaigns start from a fresh candidate store with no v0.2.5 upgrade driver.

Built by WP-974 (`scripts/generate-multi-node-endurance-fixtures`,
`fixtures/endurance/campaign-{catalog,manifest,schedule}-v1.json`,
`fixtures/endurance/shake-down-{manifest,hardened-manifest,schedule}-v1.json`,
`fixtures/endurance/shake-down-subset-{catalog,manifest,hardened-manifest,schedule}-v1.json`,
`crates/riffdb-testkit-server/src/endurance/{catalog,schedule,action,manifest,fault,validate,gate,gate_scenarios,container}.rs`,
`crates/riffdb-testkit-server/src/bin/multi-node-endurance.rs`, and
`tests/multi_node_endurance_harness.rs`): the frozen 57-scenario catalog across
all 11 families (14 marked `"now"` and 43 gated on registered prerequisite work
packages), the four-lap 24-hour campaign manifest and schedule (rotating
targets across two runs per non-once-only scenario, continuous saga/client/MCP
slots, seeded random `SIGKILL`s, ADR-0399 five-step history pre-phase, and the
fault-free final 90 minutes of lap 4), the 45-minute single-machine shake-down
manifests (`Standard` and `Hardened` Profile A plus `Hardened` Profile B) and
schedule, schedule validation rejecting overlapping faults on any target and
unhealed faults within a phase, the `multi-node-endurance shake-down`
subcommand, and the local container shake-down subset proof
(`multi_node_shake_down_subset_passes_on_local_containers`) wired into the full
battery covering all 11 scenario families under `Standard` and `Hardened`
profiles with prerequisite-gated partial accounting (`Partial(PrerequisiteOpen)`
while the projection-successor packages `WP-991`–`WP-994` remain open) and clean
WP-972 history oracle verification.

Still to build: the remote campaign executor, calibration, full-catalog
shake-down with zero skipped scenarios once `WP-991`–`WP-994` close, and the
24-hour qualification run (WP-975).
