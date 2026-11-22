---
adr: "0386"
title: Multi Node Endurance Machines Budget And Operations
status: accepted
tier: surface
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840'
requires: [ADR-0146, ADR-0265]
amends: []
supersedes: []
requirements: [END-025, END-026]
packages: [WP-971, WP-975]
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers:
  - The topology, a machine shape, the 148 machine-hour ceiling, or a phase budget changes.
  - Preemptible capacity serves a qualifying attempt, or machines survive between attempts.
  - A cloud topology file, resource name, or provider export is committed.
---
# ADR-0386: Multi Node Endurance Machines Budget And Operations

## Context

Proposed ADR-0385 defines a multi-node endurance campaign gating release
0.3.0. Machine cost is controlled as a standing rule. On 2026-11-21 the
maintainer chose the lean separated topology and a ceiling of 148
machine-hours per attempt, with teardown between attempts. This record fixes
the machines, the budget and how it is enforced, the fault mechanisms, and
the operating rules, so that ADR-0385 can stay a record of claims and oracle.
It keeps no deferred obligation: its proofs land in WP-971 and are pending
END-025 and END-026. It is accepted before or together with ADR-0385, which
requires it. Its acceptance commit adds them, worded on the design page, to
SPEC, to its `requirements`, and to WP-971's `requirements`, bumps the SPEC
version with a revision-history row, and sets `spec_version` to match;
END-013 and END-018 join through ADR-0385's. A package cannot close without
a `req:` tag, on the named proof, in a public-boundary test or a CI-run
script, for each identifier it owns.

## Decision

1. **Machines, the only topology.** Four replica machines of 4 vCPU and 16
   GiB, one replica each, and one load machine of 8 vCPU and 32 GiB; same
   zone, private network. Every machine has a system disk plus a separate
   250 GiB durable SSD data disk, mapped through device-mapper at
   provisioning on replicas and holding the rotating slot on the load
   machine; data directories live only on the data disk. The load machine's monotonic clock
   timestamps every operation and no clock fault targets it. Preemptible
   capacity never serves a qualifying attempt. ADR-0146 host validity applies
   per machine.
2. **Budget.** An attempt's ceiling is 148 machine-hours. Deadlines:

   | Phase | Machines | Hours | Machine-hours |
   |---|---:|---:|---:|
   | Pre-measurement, one cumulative deadline: create, preflight, 0.2.5 history, writer pause (consumers included), 0.2.5 verified backup, before export, conversion, base backup, bootstraps, conversion oracle, capacity probe, contract deployment, seeding | 5 | 3.0 | 15.0 |
   | Profile A, measured | 5 | 24.0 | 120.0 |
   | Two replicas: postflight, copy-out, delete | 2 | 0.25 | 0.5 |
   | Profile A close-out, profile B setup and hardened capacity probe | 3 | 0.5 | 1.5 |
   | Profile B, measured | 3 | 3.0 | 9.0 |
   | Profile B close-out, delete | 3 | 0.25 | 0.75 |
   | **Attempt** | | | **146.75** |

   The 1.25 machine-hours left are reserve for deletion latency. The complete
   history check runs off the machines after copy-out. Data disks add disk
   cost, not machine-hours.
3. **Automatic teardown.** The harness enforces each phase deadline. A phase
   that misses it ends the attempt as `over_budget`, and teardown starts no
   later than the point where projected machine-hours plus deletion time
   reach the ceiling. Machines are deleted with their disks as their last
   phase ends; between attempts nothing exists but the prepared base image.
   The validator rejects as non-qualifying an attempt over 148 machine-hours
   or with any created machine lacking a deletion record.
4. **Provider records.** Creation, deletion, shape, and provisioning model
   come from the provider's own operation records, exported after teardown
   and bound by digest; the raw export stays operator-local and the committed
   summary is keyed by slot. Each attempt is registered in the evidence
   ledger before its machines are created.
5. **Calibration.** Once before the freeze, at most 5 machine-hours on the
   five shapes, plus at most 1 machine-hour to prepare the base image. It is
   the harness's first run on separate machines and proves WP-971's
   separate-machines gate; no other cloud time is spent while the harness is
   built. It is bound to its binary digest, may use preemptible capacity, and
   blocks the freeze until it passes; a failed calibration is repeated at
   most once without maintainer approval. The rate rule itself is rechecked
   on the candidate by the capacity probe inside every attempt.
6. **Names.** Instances and disks get discreet generic names with a sequence
   number; no resource name contains `riffdb` or any product or project name.
   Resource names are never committed: evidence uses slot names. The cloud
   topology file, which maps slots to resources and carries zone and
   addresses, is operator-local and never committed; only the local
   container topology is a committed fixture
   (`multi-node-topology-local-v1.json`). The operator-local file is named
   `multi-node-topology-cloud-v<N>.json`, and the root `.gitignore` carries
   the pattern `multi-node-topology-cloud*.json`; WP-971's validator check,
   run in the full battery, rejects any committed topology of the cloud kind
   whatever its name.
7. **Fault mechanisms, orchestrator-only.**
   - A per-link TCP relay severs links and adds delay. A one-direction drop
     on one TLS connection stalls both directions, so the asymmetric scenario
     is a non-transitive partition: the primary loses one voter while that
     voter still reaches the other voter.
   - A storage stall suspends the replica's data device through device-mapper
     for 20 s, which stalls fsync; a cgroup throttle is not used.
   - A clock step disables time synchronisation on the target first and
     restores it after.
   - The TLS-severing relay of driver conformance serves client-recovery
     scenarios on a dedicated client connection.
   - Signals for kills and restarts. Replica machines grant the orchestrator
     root for these; no product code changes.
8. **Topology as data.** One orchestration reads a topology description
   (slots, placement, disks, links). The local shake-down runs every node as
   a container with every link through the relay; storage stalls there are a
   process stop and prove little, clock steps are skipped and listed, and no
   timing figure counts except the pre-phase duration used by ADR-0385
   decision 19's freeze-fit check.

## Standing design tests

- **Interface safety:** no fault control, probe, or hook enters a product
  protocol or a release binary; the harness holds only the operator and
  application credentials a deployment would.
- **Scale:** budgets, deadlines, receipts, relay buffers, and waits are
  bounded; nothing grows with run length except digested external artifacts.

## Checks

- Validator self-tests for the budget, teardown, ledger, and naming rules in
  the full battery; the calibration receipt bound by digest before the freeze.
