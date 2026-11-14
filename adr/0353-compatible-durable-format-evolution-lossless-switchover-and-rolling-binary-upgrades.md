---
adr: "0353"
title: Compatible Durable Format Evolution Lossless Switchover And Rolling Binary Upgrades
status: accepted
tier: guarantee
date: 2026-11-14
accepted: 2026-11-14
acceptance: 'maintainer, in session, 2026-11-14: "i accept, yes, begin implementing right away"'
requires: [ADR-0112, ADR-0124, ADR-0178, ADR-0181, ADR-0310, ADR-0325, ADR-0326, ADR-0335, ADR-0336, ADR-0337, ADR-0350, ADR-0351, ADR-0352]
amends: [ADR-0112, ADR-0124, ADR-0178, ADR-0310, ADR-0325]
supersedes: []
requirements: [AFC-013, AFC-014, REP-010, REP-011]
packages: [WP-941, WP-942]
obligations: []
review_triggers:
  - A SemVer version bump or unactivated additive record schema forces an offline `2x`-disk `storage upgrade` instead of opening via `OnlineCompatibleAdvance`.
  - "`OnlineCompatibleAdvance` admits a database whose `storage_epoch` or `physical_layout_version` differs or whose `min_reader_version` exceeds `binary_reader_version`."
  - Uncoordinated primary crash or quorum failover skips `history_incarnation` advancement (`REP-005`), or `DemotePrimaryToFollower` acknowledges handoff before draining all in-flight commits to `S_handoff`.
  - A promoted or demoted StatefulSet pod reverts its replication role from static `ConfigMap` defaults on container restart.
---
# ADR-0353: Compatible Durable Format Evolution Lossless Switchover And Rolling Binary Upgrades

## Context

Binary upgrades currently require a 10-step stopped-service procedure (`docs/upgrade-removal.md`). In `riffdb-storage-api`, `preflight_durable_format_marker` requires byte-exact equality of `(epoch, writer, registry_digest, compatibility_fixture_digest)` for `OpenCurrent`. Because `scripts/bump-version` updates `fixtures/compatibility/release-pairs-v1.json` (hashed into `compatibility_fixture_digest`) and any additive schema registration changes `registry_digest`, every SemVer release refuses in-place startup (`RDB-FORMAT-0101`), while `RELEASE_EDGES` offers only `OfflineInPlace` (`2x`-disk copy) and writer `4 -> 5` currently fails closed.

In replicated clusters, `RedbFollowerStore::open` rejects anything other than `OpenCurrent`, `ReplicateChangelog` lacks mixed-version catalog/encoding negotiation, `fence_replication_primary` permanently bricks the old primary (`PrimaryFenced`) while `promote_follower` always forks `history_incarnation` (invalidating event/query cursors and requiring a full disk wipe and re-bootstrap to re-attach the old primary as a follower), and the Helm chart (`release/helm/riffdb`) hardcodes `server.mode` in `ConfigMap` without persisting runtime role changes or exposing `[server.replication]` settings. With zero external production deployments today, RiffDB can reset its pre-release format baseline cleanly and deliver seamless single-node and zero-downtime HA rolling binary upgrades.

## Decision

1. **Clean format baseline reset, `.riffdb-format-v2`, and `<1s` `OnlineCompatibleAdvance` (`AFC-013`):**
   - Reset the pre-production durable format baseline to `StorageFormatEpoch(2)` / `FormatWriter(1)`, retiring pre-release `writer 0..=4` shims and the writer `4 -> 5` dead-end while preserving `version-topology-v1.json` domain tracking (`VER-001`..`VER-005`).
   - Replace `.riffdb-format-v1` with `.riffdb-format-v2` binding `(storage_epoch, physical_layout_version, min_reader_version, active_writer_version)`—decoupled from SemVer release-pair strings in `release-pairs-v1.json`. Registering optional Protobuf fields or append-only record schemas does not raise `min_reader_version` until a feature emitting that schema is activated.
   - Add `DurableFormatAction::OnlineCompatibleAdvance`: both primaries (`store_open.rs`) and attached followers (`store_follower.rs`) open any store with matching `(storage_epoch, physical_layout_version)` and `min_reader_version <= binary_reader_version` directly in place, atomically advancing `active_writer_version` and recovering in `<1s` via the `ADR-0335` two-phase checkpoint + `locator.riffsnapshot` fast path without offline backup or `2x`-disk copy.

2. **Single-node online physical epoch upgrade and one-command upgrade CLI (`AFC-014`):**
   - Add `riffdb server upgrade-check` and extend `cargo riffdb upgrade` to preflight the candidate binary against target data directories, execute `<1s` `OnlineCompatibleAdvance` restarts automatically for compatible releases, and verify post-start authenticated health.
   - Add `riffdb storage upgrade --online --candidate-binary <path>` for rare physical `StorageFormatEpoch` transitions: spawn the candidate `v(N+1)` binary as a loopback stage follower attached to the live `v(N)` `riffdbd`, stream logical `Changelog V3` bootstrap + delta catch-up into a sibling `v(N+1)` `.redb` while `v(N)` serves traffic, and coordinate a sub-second `CutoverHoldGate` + socket/process handoff.

3. **Mixed-version V3 replication and lossless `riffdb follower switchover` (`REP-010`, `REP-011`):**
   - Extend `ReplicateChangelog` handshake across adjacent compatible releases (`v(N)` <-> `v(N+1)`) to negotiate `effective_catalog_version = min(source, follower)` and pin emitted `Changelog V3` record encodings to the minimum registered cluster version until all voters/followers upgrade.
   - Add administrative `DemotePrimaryToFollower` and CLI `riffdb follower switchover --primary <url> --target <follower-url>`:
     1. Primary activates `CutoverHoldGate` (`ADR-0352`), drains in-flight commits to `S_handoff`, ships final frame `S_handoff` to the target follower, durably records `DemotedStandby(S_handoff)`, and stops write admission without irreversible `PrimaryFenced` bricking.
     2. Target `v(N+1)` follower verifies `applied_seq == S_handoff` and promotes in-process at `leadership_epoch + 1` with a continuous `Changelog V3` handoff anchor at `S_handoff` (preserving `history_incarnation` across coordinated lossless switchover so event/live-query cursors remain valid; uncoordinated crash or quorum failover under `REP-005` / `ADR-0337` continues to fork `history_incarnation`!).
     3. The former primary upgrades its binary in place (`OnlineCompatibleAdvance`) and re-attaches directly to the new primary at `S_handoff + 1` via delta catch-up with zero disk wipe or re-bootstrap.

4. **Dynamic replication role persistence and Helm rolling upgrade support (`REP-011`):**
   - Persist runtime role transitions (`Primary`, `AttachedFollower { source_endpoint }`, `DemotedStandby`) in `<data_dir>/replication-role-state-v1.json` (CRC32C-verified, overriding static bootstrap `server.mode` on restart) and update `release/helm/riffdb` to expose `[server.replication]` (`quorum`, `auto_failover`, `voters`), avoid unnecessary `ConfigMap`-checksum pod rolls on role transitions, and support rolling `StatefulSet` upgrades + `follower switchover`.

## Options considered

1. **Keep SemVer release-pair digests inside the on-disk format marker:** Rejected because coupling physical storage markers to release-tag metadata forces artificial offline upgrade ceremonies on every patch or minor binary release even when zero on-disk bytes changed.
2. **Require `FenceReplicationPrimary` + disk wipe + full re-bootstrap for planned rolling upgrades:** Rejected because planned switchover has live coordination with both nodes; draining to `S_handoff` and preserving a continuous V3 anchor eliminates multi-GB re-bootstraps and cursor resets while keeping `PrimaryFenced` + `history_incarnation + 1` intact for uncoordinated crash failover.

## Consequences

- Compatible `riffdbd` binary upgrades complete via `<1s` in-place restart on single nodes and zero-downtime follower-first rolling upgrades + lossless `follower switchover` on HA clusters.
- `docs/upgrade-removal.md` replaces the 10-step stopped-service procedure with one-command single-node and rolling HA workflows.

## Standing design tests

- **Interface safety:** Unknown epochs or `min_reader_version > binary_reader_version` still refuse before changing any target byte (`AFC-002`, `AFC-003`, `AFC-012`); `DemotePrimaryToFollower` requires dedicated administrative replication authority and never exposes an unauthenticated or application-callable role toggle; crash failovers still fork `history_incarnation`.
- **Scale:** `OnlineCompatibleAdvance` performs $O(1)$ marker preflight + bounded `ADR-0335` suffix recovery; lossless switchover re-attaches the former primary in $O(\text{delta commits since } S_{\text{handoff}})$ rather than $O(\text{DB size})$.

## Checks

- `crates/riffdb-cli/tests/online_format_upgrade.rs` proving `<1s` in-place `OnlineCompatibleAdvance` across simulated SemVer/additive releases on primaries and followers, fail-closed rejection on incompatible `min_reader_version`, and `riffdb storage upgrade --online` loopback epoch staging under live load.
- `tests/zero_downtime_evolution/` and `scripts/rehearse-rolling-upgrade` proving zero failed requests across continuous 4-SDK + Hosted MCP traffic during online Gate A/B migration, `v1`->`v2` app rollout, and 3-node HA rolling binary upgrade + lossless `follower switchover` + delta re-attach, plus `scripts/check-helm-render` and `scripts/check-version-topology`.
