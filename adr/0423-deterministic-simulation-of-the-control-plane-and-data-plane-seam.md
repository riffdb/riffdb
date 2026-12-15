---
adr: "0423"
title: Deterministic Simulation Of The Control Plane And Data Plane Seam
status: accepted
tier: guarantee
date: 2026-12-04
accepted: "2026-12-04"
acceptance: 'maintainer, in session, 2026-12-04: exact text accepted as it stands at 58648050c; cited WP-984 commit hashes updated to their merged equivalents on 2026-12-05'
requires: [ADR-0113, ADR-0387, ADR-0403, ADR-0405, ADR-0408, ADR-0410, ADR-0413]
amends:
  - SPEC section 17.10, by adding SIM-010 (decision 9).
supersedes: []
requirements: [CPC-004, SIM-001, SIM-002, SIM-004, SIM-007, SIM-010]
packages: [WP-1020, WP-1021]
obligations:
  - id: OBL-0423-1
    package: WP-1020
    proof: seam_simulation_reproduces_a_seed_byte_for_byte
    says: "Decision 1 and SIM-001 trace digest identity across repeated runs of the same seed and divergence on a different seed or changed fault decision."
  - id: OBL-0423-2
    package: WP-1020
    proof: seam_simulation_checks_every_invariant_after_every_step
    says: "Decisions 4 and 5: all six invariants pass on clean production code and each fails with its expected invariant under its test-fixtures negative control."
  - id: OBL-0423-3
    package: WP-1020
    proof: seam_sim_teeth_receipt_replays_all_four_wp984_fixes
    says: "Checks teeth verification via scripts/seam-sim-teeth reverting and re-finding c21aca4e0, d0ebe107e, 3bc494e31, and b8add1e54, with every caught seed recorded in fixtures/seam-sim/teeth-receipt.json and replayed cleanly on the fixed tree."
  - id: OBL-0423-4
    package: WP-1020
    proof: seam_ports_have_no_ambient_effects
    says: "Decision 3 architecture test forbidding ambient clocks, timers, spawns, threads, and OS entropy outside the seam port implementation modules."
  - id: OBL-0423-5
    package: WP-1021
    proof: scripts/seam-sim-sweep
    says: "Decision 7 and SIM-010: path-triggered per-change corpus + 2,000-seed sweep in <=10m via governance/tiers.yaml, single-seed --replay with pinned corpus digest enforcement, and 200,000-seed nightly workflow."
review_triggers:
  - Code on the seam (decision 2) reaches a clock, timer, spawn, thread, socket, file or entropy source other than through a decision 3 port.
  - The simulator runs a re-implementation of seam logic where the production function exists, or a production port gains behaviour only the simulator uses.
  - An invariant in decision 4 is weakened, sampled instead of checked after every step, or loses its negative control.
  - The per-change sweep's budget or seed count shrinks, a failing seed is dropped from the corpus, or a seam path leaves the trigger list.
  - riffdb-sim or any simulation port implementation enters a production dependency graph (SIM-007).
---
# ADR-0423: Deterministic Simulation Of The Control Plane And Data Plane Seam

## Context

OpenRaft runs only for leadership, membership and fencing (ADR-0387). Data moves through a
separate protocol: Changelog V3 frames, epochs, incarnations, `Fork` and `Continue` designations,
frontier reports and accepted-loss permissions (ADR-0403, ADR-0405, ADR-0410, ADR-0413). WP-984
has taken 37 builder rounds. Nearly every defect sat where Raft's view meets the data path's
view. Most were found late, and only by real-daemon tests under load. At branch `wp984-c29`:

- `fdf8a2156`: a switchover's former primary was refused `STALE_EPOCH` and never deposed,
  because the crossing assumed a new incarnation.
- `b534ac8af`: a pending attachment tailed across an epoch step, and its reopen refused the store
  as corrupt. It failed 4 of 6 runs under load.
- `b8add1e54`: a member crossing a `Fork` with a retained bootstrap manifest was quarantined, so
  the cluster could lose its majority.
- `3bc494e31`: a restarted deposed primary answered as designee from a designation older than its
  vote.
- `c21aca4e0`: a killed former primary appended a lifecycle receipt past `S_handoff`.
- `d0ebe107e`: a failed transfer left the hand-off in place, and accepted-loss permissions
  survived a switchover.

`crates/riffdb-sim` already holds three explored-schedule models of the control plane
(`control_plane_model.rs`, `control_plane_schedule.rs`, `control_plane_report_lock.rs`). All three
are hand-written re-implementations: `control_plane_schedule.rs:472` re-implements
`automatic_fork_permitted`, and none runs `riffdb-replication` or `riffdb-server`. The seam code
calls tokio time, `tokio::spawn`, OS threads (`raft/worker.rs:89-95`), tonic TLS, OS entropy and
process globals (`control_plane_host.rs:111, 612`) directly. CPC-004 requires its safety properties
"under explored schedules" of partitions, pauses, kills, transfers, membership changes and
truncations. Today those schedules explore models, not the code that shipped.

## Decision

1. **One deterministic simulation of the seam.** `riffdb-sim` gains a seam simulator in the style
   of FoundationDB and TigerBeetle. It runs N simulated nodes (3 to 5, with learners) in one
   thread on a seeded single-threaded executor. Each node runs the production control plane, the
   production data store and the production replication paths. The scheduler picks every task
   poll, message delivery, timer firing and fault from a `SplitMix64` seed. Each decision feeds
   the versioned trace digest (SIM-001), so one seed replays one run exactly.
2. **What runs unmodified.** The following run as production code:
   - The designation driver (`raft/driver.rs`), state machine, authority and log and control store.
   - OpenRaft itself, through its `AsyncRuntime` type parameter.
   - `designation.rs` ranking and fork rules, and `control_plane_host` designation verification,
     `promotion_epoch` and registrations.
   - Hand-off and its revert (`daemon_demotion.rs`), `Fork` promotion
     (`daemon_promotion_designated.rs`) and `Continue` epoch steps.
   - Crossing, deposed conversion, quarantine, bootstrap and rebootstrap, and receiver retirement.
   - The follower receiver and applier, and the ADR-0413 acknowledgement and release counting.

   Data stores run on `SimBackend` and `SimJournalMedia` with real redb. Application traffic is a
   seeded write and read workload through the application service. The gRPC and TLS transport, the
   CLI and the process supervisor are outside the simulation. The existing
   `ControlPeerTransport`, replication source port and in-process ingress stand in for them.
3. **What becomes injectable.** Seam code reaches effects only through ports. Each port's
   production implementation is the code that runs today.
   - **Clock:** `ControlLeaseClock` (exists) plus a monotonic `SeamClock` for timeouts and
     backoff. Production uses `CLOCK_BOOTTIME`. The simulator runs per-node clocks with a seeded
     rate error within ADR-0387 decision 7's bound.
   - **Timers and tasks:** a `SeamRuntime` port with sleep, timeout and spawn, which replaces direct
     `tokio::time` and `tokio::spawn` calls in the seam crates. Production uses tokio. The
     control-store `StoreWorker` thread becomes a task under this port, and production keeps
     its OS thread. `tokio::select!` on the seam is `biased`.
   - **Network:** `ControlPeerTransport` and the replication stream port. The simulator delivers,
     delays, drops, duplicates or reorders each message, partitions links, and closes streams.
   - **Disk:** `SimBackend`, `SimJournalMedia` and a simulated control-store backend, with SIM-002
     faults (crash at any sync, torn unsynced writes, transient errors, capacity exhaustion) and
     seeded per-node sync latency for slow disks.
   - **Entropy:** node identity and every other random draw go through a `SeamEntropy` port.
     Production uses OS entropy.
   - **Process globals:** `SETTINGS` and `OPENED` in `control_plane_host` become per-node
     instance state, so several nodes share one process.

   AGENTS.md rule 4 is kept and extended. The command runtime is untouched. The seam crates gain
   an architecture test, like `riffdb-runtime/tests/architecture.rs`, that forbids
   `Instant::now`, `SystemTime`, `tokio::time`, `tokio::spawn`, `std::thread::spawn` and
   `getrandom` outside the port implementation modules. SIM-008's rule that a port's release
   implementation is the unchanged wall clock applies to every port.
4. **Invariants, checked after every step.** The checker reads every node's durable state and the
   control log, never a node's own claim:
   - **No acknowledged loss:** every write released under quorum is held (durable) by every later
     designee, and remains in the cluster's history after any truncation.
   - **One writer per epoch:** at most one node admits writes, or appends a non-hold receipt, at
     any epoch. No two nodes admit at overlapping simulated real times.
   - **No crossing over acknowledged data:** no member crosses or truncates past an anchor while
     it holds a frame past that anchor that it acknowledged or that counted toward a release.
     Nothing is written past `S_handoff` at the handed-off epoch.
   - **Permissions:** every accepted-loss and hand-off permission is consumed at most once, and
     none outlives the switchover or designation that scoped it.
   - **Ranking:** every designee ranks at or above every report its designation used, by (epoch,
     sequence) (CPC-004).
   - **Liveness:** once faults stop, with a majority of voters connected and clocks within the
     bound, a designation commits and its primary admits a write within `L` simulated seconds.
     `L` is two maximum election timeouts plus one data lease plus one designation round. A
     quarantine or refused bootstrap that leaves fewer than a majority serving is a violation.
5. **Teeth.** Each invariant has a negative control: a test-fixtures mutation of the production
   code, for example releasing before the quorum count, that the simulator must catch within its
   bounded budget. On a failure the run prints the seed, the trace digest and a minimized event
   log, with no keys, values or principals.
6. **Faults.** The seed chooses process crashes at every durable boundary of either plane
   (SIM-002), including inside recovery. It also chooses restarts, partitions (symmetric,
   asymmetric, and isolating the leader or the designee), message loss, duplication and reorder,
   stream closes, slow disks, clock-rate error, leadership transfers, switchovers and their
   failures, membership changes with voter removal, `Fork` and `Continue` designations,
   accepted-loss operations, and bootstraps and rebootstraps.
7. **CI.** Three runs:
   - **Per change:** `scripts/seam-sim-sweep --budget change` is a path-triggered check in
     `governance/tiers.yaml` for `crates/riffdb-replication/**`, the seam files of
     `riffdb-server` and `riffdb-storage-redb` (follower, journal, changelog source and control
     store), and `crates/riffdb-sim/**`. It runs every corpus seed and then 2,000 fresh seeds in at
     most 10 minutes, and `./scripts/acceptance` runs it.
   - **Nightly:** a workflow beside `nightly-disk.yml` runs at least 200,000 seeds within a
     4-hour budget.
   - **Reproduction:** `scripts/seam-sim-sweep --replay <seed>` reruns one seed and checks its
     digest. Each failing seed joins a checked corpus under `fixtures/seam-sim/` and is replayed on
     every change (SIM-004). Seeds are never dropped. A fix that changes the trace re-pins the
     digest with a reason.
8. **Existing models stay until replaced.** The three control-plane models keep running. Each is
   retired only when the seam simulator covers its scenarios and catches its negative controls,
   recorded in the retiring package.
9. **Text.** The acceptance commit adds to SPEC section 17.10: "`SIM-010`: The production
   designation, hand-off, crossing, promotion, bootstrap and follower code MUST run under a seeded
   deterministic simulation of nodes, network, disks and clocks that checks, after every step, that
   no quorum-acknowledged write is lost, that at most one node admits writes per epoch, that no
   member crosses an anchor holding acknowledged data past it, that every permission is consumed at
   most once, and that a majority-connected cluster designates within a bound. Seam code MUST
   reach clocks, timers, tasks, network, disk and entropy only through ports whose release
   implementations are unchanged, a bounded sweep MUST run on every change to the seam, and failing
   seeds MUST be replayed per `SIM-004`." CPC-004's "explored schedules" is then met by SIM-010
   for the code that ships.

## Options considered

1. **More real-daemon tests:** these found WP-984's bugs, but late, under load, and flakily.
   They stay as evidence and do not explore. Rejected as the sole means.
2. **A TLA+ (or Quint) specification of designation first:** it is cheaper to start, at about one
   to two weeks, and checks the protocol exhaustively at small N. It does not check the code: of
   the six bugs above, only `3bc494e31`'s stale designee answer and `d0ebe107e`'s surviving
   permission are protocol-level, and the rest are implementation seams (store reopen, retained
   manifests, lifecycle receipts). Deferred. It is a worthwhile follow-up for decision 4's
   invariants at the protocol level, not a substitute.
3. **madsim or turmoil:** madsim swaps tokio crate-wide behind a cfg, and turmoil simulates
   tokio's network. Either is a critical dependency touching every async crate, and neither
   covers redb or the journal media. Ports plus an owned executor keep the dependency surface
   unchanged. Rejected, revisitable.
4. **Extend the hand-written models:** they would drift from the code. That is how the
   `NotAnchored` crossing shipped unmodeled. Rejected.

## Consequences

- Seam bugs of WP-984's kind are found per change, in seconds and reproducibly, rather than in
  late real-daemon runs.
- Refactor cost: seam crates move effects behind ports, and two process globals become instance
  state. The production behaviour is unchanged, and the architecture test proves it.
- CI cost: up to 10 minutes on seam changes, and one nightly job.
- A simulated run uses real redb on simulated media, so it is slower than a model. The budgets
  above reflect that.
- Deferred: option 2, simulated gRPC and TLS framing, and the CLI and supervisor.

## Standing design tests

- **Interface safety:** no application, CLI, MCP, SDK or configuration surface changes. Ports are
  crate-internal with exactly one production implementation each, and riffdb-sim stays
  dev-only (SIM-007). Nothing can select a simulated clock, network or disk in a release build.
- **Scale:** each run is bounded by N at most 5, a step budget, and per-node simulated disk
  capacity. The corpus and the sweeps have fixed seed and time budgets. Ports add no allocation
  or wait to the production path beyond a call through a trait.

## Checks

- OBL-0423-1: the same seed gives a byte-identical digest twice, and a different seed or a changed
  fault decision gives a different one (SIM-001).
- OBL-0423-2: each decision 4 invariant fails under its decision 5 negative control within the
  per-change budget, and passes over that budget on main.
- OBL-0423-4: the decision 3 architecture test, RED on main for the listed call sites.
- **Teeth: re-find four WP-984 seam bugs** (OBL-0423-3). `scripts/seam-sim-teeth` builds a
  scratch tree for each fix with that fix reverted, on the merged WP-984 head, runs the
  per-change budget, and requires a violation. For each it records the seed, the invariant and
  the trace digest:
  - `c21aca4e0`, a lifecycle receipt past `S_handoff`. The expected catch is one writer per epoch
    and no writes past `S_handoff`.
  - `d0ebe107e`, a failed transfer that leaves the hand-off and permissions surviving a
    switchover. The expected catch is the permissions invariant.
  - `3bc494e31`, a designee that answers from a designation older than its vote. The expected
    catch is one writer per epoch, or no crossing over acknowledged data.
  - `b8add1e54`, quarantine after a `Fork` crossing with a retained manifest. The expected catch
    is liveness.

  Each fix must stop its own violation. If any of the four is not re-found, WP-1020 does not
  close, and the missing fault or port is added first.
- OBL-0423-5: the sweep script and its `tiers.yaml` trigger. Each failing seed is replayed by
  `--replay`, and the nightly workflow is wired.
