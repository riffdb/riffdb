# Multi-Node Release Qualification

Starting with release `0.3.0`, tagging a release requires a `qualifying`
multi-node endurance receipt bound to the exact release artifact. This page
discloses what that qualification campaign exercises, what invariants it
establishes, and what it does **not** establish.

## What the campaign runs

A qualifying attempt runs the exact shipped release binaries (`riffdbd`,
`riffdb`, `riffdb-driverd`) with no `test-fixtures` build flags, no in-product
fault hooks, and only public gRPC, CLI, Hosted MCP, and generated four-language
SDK interfaces (Rust, Go, TypeScript, and Python through `riffdb-driverd`).

1. **Candidate history pre-phase:** Before measurement starts, the
   cluster builds real operational history on the candidate binary in a fixed
   five-step order — seed and run, promotion, re-bootstrap, follower retirement,
   and online retention prune with journal recycle — followed by
   `riffdb cluster init`, member joins, and a public-surface export and
   same-key outcome verification (`U1`–`U3`).
2. **Profile A (24 uninterrupted measured hours):** Five separate Linux
   machines in one private-network zone (four replica machines of 4 vCPU and
   16 GiB RAM with dedicated 250 GiB durable SSD data disks mapped through
   device-mapper, plus one 8-vCPU / 32-GiB load machine with its own 250 GiB
   SSD). Three voters (`a1`–`a3`), one non-voting learner (`a4`), and one
   rotating learner/restore/bootstrap slot (`a5`) run under the Raft
   control plane with `commit_acknowledgement = "quorum"`,
   `quorum_ack_followers = 1`, `auto_failover = true`, `standard` commit
   profile, and one-day auto-issued `direct_tls` leaf certificates. Four
   six-hour laps rotate all 57 catalog scenarios (retention, online/offline
   contract migration, switchover, voter replacement, diverged-primary
   rebootstrap, sagas, client and consumer recovery, Hosted MCP, backup and
   restore, TLS leaf renewal, symmetric and non-transitive partitions,
   device-mapper storage stalls, clock steps, and seeded random `SIGKILL`s),
   closing each lap with a quiescent checkpoint and ending lap 4 with 90
   fault-free minutes.
3. **Profile B (3 uninterrupted measured hours):** Two replica machines and the
   load machine run a primary and one follower with no control plane,
   `commit_acknowledgement = "local"`, and commit profile `hardened`,
   exercising direct-fence accepted-loss promotion (`P2`) and retirement on real
   SSDs.
4. **Hardened under quorum:** Covered by a full-catalog local container
   shake-down under `hardened` commit profile and quorum acknowledgement, bound
   by digest inside the campaign receipt.
5. **Budget and teardown discipline:** Every attempt is registered in the
   evidence ledger before machines are created, uses non-preemptible capacity
   only, enforces per-phase deadlines inside a 148 machine-hour ceiling, deletes
   every VM and disk as its final phase ends, and binds the provider's own
   creation/deletion records and independent host boot records by digest.

## What the campaign establishes

When the validator classifies a receipt `qualifying` and the complete offline
history oracle passes, the release has demonstrated on the campaign hardware:

- **Zero lost quorum-acknowledged writes (`RPO = 0`):** Every acknowledged
  write in Profile A survives failovers, switchovers, partitions, restarts,
  retentions, migrations, and restores, and is present on every live node at
  every quiescent checkpoint.
- **Exact accepted-loss accounting in Profile B:** Under local acknowledgement,
  induced lag before fencing produces a non-zero lost range equal to the exact
  delta derived from the pre-fence follower frontier and the promotion receipt.
- **Read, idempotency, and single-primary safety:** Default primary reads are
  linearizable per key; `Causal` reads contain every write up to their token
  and refuse stale incarnations after failover while honouring them after
  lossless switchover; `Bounded` and `Available` reads remain prefixes of one
  per-key order; each idempotency key has at most one effect and one stored
  outcome across retries and failovers; and at most one writable primary
  exists per round.
- **Lifecycle and derived-state integrity:** Contract versions never regress;
  quiescent checkpoints converge every live node to one sequence and identical
  authoritative content digests; projections equal independent recomputation
  from exports; event intents, outbox rows, and consumer effects are conserved;
  saga conservation laws hold; held followers are never answered
  `history_pruned`; and resource growth stays within the declared model.
- **Recovery within hardware-shape ceilings:** Automatic failover stays within
  60 s, lossless switchover write pauses within 30 s, daemon restarts within
  120 s, and restores into empty replacements within 480 s, with latency
  reported using exact maxima from a 1 µs to 120 s histogram with no overflow
  bucket and fault-free p99 under 1 s.

## What the campaign does not establish

Operators and evaluators should keep these explicit limits in mind:

- **Not a throughput or latency SLA:** The 4-vCPU replica shape and offered
  load (100 commands/s and 400 reads/s steady with 300 commands/s ten-minute
  hourly bursts in Profile A; one quarter of each in Profile B) qualify
  correctness under combined faults, not peak cluster throughput. Recovery
  ceilings are gates for that machine shape, not product service-level
  guarantees.
- **Not a multi-region or WAN qualification:** All five machines run in a
  single cloud zone on a private network; partitions and 200 ms delays are
  injected externally through per-link TCP relays.
- **Not an in-place upgrade from earlier pre-1.0 releases:** Pre-1.0 releases
  that change the durable format refuse older stores with
  `RDB-FORMAT-0101 unsupported_format` without modifying them. The pre-phase
  builds history on the candidate release itself rather than converting a
  `0.2.5` store.
- **Not a 24-hour `hardened` quorum soak:** Quorum acknowledgement under
  `hardened` is qualified by the local full-catalog shake-down bound to the
  release receipt; the 3-hour Profile B run exercises `hardened` with local
  acknowledgement on dedicated cloud SSDs.
- **Not a proof against unmodeled faults:** Byzantine nodes, simultaneous
  multi-replica storage corruption, unscheduled cloud preemptions, or load-host
  clock corruption are outside the campaign fault model.
- **Bounded committed evidence only:** Raw multi-gigabyte operation histories,
  daemon logs, and raw cloud provider exports stay outside the public
  repository. Committed evidence under `release/evidence/multi-node-endurance/`
  contains slot-keyed summaries, hardware specifications, and SHA-256 digests
  only, never hostnames, IP addresses, cloud zones, projects, resource names,
  or credentials.

## Release `0.3.0` qualification record

The committed `v0.3.0` qualification evidence under
`release/evidence/multi-node-endurance/v0.3.0/` records the uninterrupted 27-hour
C4D campaign executed on clean ancestor commit `3620bd61c18cf777551130973b5bb8e79a9a917e`:

- **Classification:** `qualifying` (`0` findings, `0` skipped scenarios).
- **Offline history oracle (`riffdb-history-oracle/v2`):** `19,674,674`
  operations verified (`passed: true`, `0` violations across `RPO = 0`,
  linearizability, causal reads, idempotency, and conservation invariants).
- **Catalog coverage:** `57/57` scenarios witnessed (`218` scenario runs, `344/344`
  scheduled actions `ok`), plus `10,026` pre-measurement history-phase
  operations (`seed_and_run`, `promotion`, `rebootstrap`, `retirement`,
  `prune_and_recycle`).
- **Measured phases:** Profile A `86,402 s` (`24 h` uninterrupted, `1,226,872`
  commits and `4,886,052` reads on `a1`–`a5`; peak replica RSS `1,531 MiB`);
  Profile B `10,802 s` (`3 h` uninterrupted under `hardened` local
  acknowledgement, `59,664` commits and `238,625` reads on `b1`–`b2`).
- **Budget & capacity:** `129.431 / 148.000` machine-hours across five
  non-preemptible C4D machines (`4 × 4 vCPU / 16 GiB` replicas +
  `1 × 8 vCPU / 32 GiB` load host), with all five machines deleted at close-out
  and bound by provider creation/deletion summary and independent host boot
  digests.
- **Hardened under quorum:** Bound alongside the campaign evidence in
  `release/evidence/multi-node-endurance/v0.3.0/hardened-shake-down/`
  (`classification: "shake_down"`, `0` findings).
- **Post-qualification `0.3.0` additions:** Release `0.3.0` also includes
  subsequent multi-database operational and high-density changes (`ADR-0445`,
  `ADR-0446`, `WP-1054`–`WP-1063`) merged on top of the qualified ancestor
  commit `3620bd61c18cf777551130973b5bb8e79a9a917e`.

## Verifying release qualification

The full verification battery and the release-tag gate validate committed
evidence and enforce the `0.3.0` qualifying-receipt requirement:

```bash
./scripts/check-multi-node-endurance --self-test
./scripts/check-multi-node-endurance
./scripts/check-version-topology --release-tag v0.3.0
```

`scripts/check-version-topology --release-tag` refuses any release tag at or
above `v0.3.0` if the qualifying receipt is missing, bound to a commit that is
not a clean ancestor of `HEAD` (or mismatched when `--endurance-artifact-sha256`
/ `--endurance-binaries-dir` or `--require-clean-product-diff true` are
supplied), or classified as anything other than `qualifying` (`shake_down`,
`partial`, `failed`, `invalid_host`, `interrupted`, `over_budget`, or rejected).
Operators holding the offline raw history archive can also re-verify it against
the committed receipt with `multi-node-endurance check-release --history-dir`.
