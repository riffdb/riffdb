---
adr: "0373"
title: SDK response bounds, CLI domain exit codes, server availability, scrub index reconciliation, and performance hardening
status: accepted
date: 2026-11-19
accepted: 2026-11-20
acceptance: 'maintainer, in session, 2026-11-20: "i approve"'
tier: guarantee
requirements: []
packages: []
obligations: []
---

## Context

Cumulative review Wave 5 identified sixteen improvements spanning SDK/driver
bounds, generated reactive client ergonomics, MCP tool lookup, CLI domain
failure exit codes, server availability and TLS reloading, complete scrub
reconciliation, and algorithmic performance:

1. **F-176 (Driver response-row ceiling):** `riffdb-driver-host`, the
   TypeScript runtime, and the Go runtime reused the 4,096-item input
   collection bound for query response row counts, rejecting valid query pages
   above 4,096 rows.
2. **F-106 (`seek*` default checkpoint):** Generated TypeScript and Python
   reactive clients defaulted `checkpoint = "before-first"`, inviting
   accidental full-stream replays when a caller omitted the checkpoint.
3. **F-167 (MCP dynamic tool discovery):** `PublicGrpcMcpBackend::resolve_dynamic`
   continued fetching remaining discovery pages even after finding an exact tool
   match.
4. **D-11 (CLI domain failure exit codes):** CLI domain failure branches
   (`contract validate` / `deploy`, `projection query`, `capability bootstrap`
   / `create` / `revoke`, `query check` / `explain` / `projected`) emitted
   `ok: true` with exit code `0`, defeating shell/CI failure detection.
5. **F-194 (Long-pattern & tokenized freshness):** Unrelated global commits
   triggered full partition scans and `Rebuilding` outages on long-pattern and
   tokenized slots, and `LongPatternProjectionPort::execute_retained` rejected
   pinned snapshots whenever `head` moved.
6. **F-143 (Maintenance observation blocking):** `observe_receipt` blocked
   `BlockingPortDriver` on `controller.storage.lock()` while backup, scrub, or
   restore held the mutex.
7. **F-192 (Blocking projection waits):** `ServerProjectionQueryPort` parked
   `BlockingPortDriver` worker threads on synchronous `Condvar` waits during
   `after_sequence` projection queries and did not abort on caller cancellation.
8. **F-144 & F-147 (Supervisor offload & graph teardown):** Single-DB
   supervision awaited long online backup/scrub/restore-stage tasks inline inside
   `tokio::select!`; multi-DB supervision called blocking `storage.lock()` on
   every tick; early error returns in `ProductionGraphBuilder::build_inner` and
   `supervise_ready_process` could drop running workers without draining.
9. **F-148 (Reloadable TLS for HTTP/1.1 listeners):** Hosted MCP and REST HTTP
   Direct-TLS listeners loaded certificates once at startup instead of picking
   up rotated TLS material like gRPC.
10. **F-149 (Registration worker resilience):** `RunningRegistrationMaintenance`
    exited permanently on a single observation error.
11. **F-137 (Complete scrub secondary index reconciliation):** Historical
    validation reconciled unique indexes bidirectionally but left non-unique
    secondary index rows unchecked for missing or dangling entries.
12. **P-12, P-16, P-17, P-18, P-19 (Algorithmic performance):** Eliminated
    redundant clones/over-fetching on projected-table queries, added raw key
    length pre-filtering before value decoding in historical group cursors,
    removed O(N^2) lineage edge recomputation, added empty-delta fast paths and
    removed 4x inspection loops in exact-text/predicate admission, and removed
    quadratic/cubic passes in contract IR and compiler analysis.

## Decision

1. **Driver input vs response bounds (F-176):** Keep `MAX_COLLECTION_ITEMS = 4_096`
   on all request inputs (`host-collection-bound` unchanged) and introduce
   `MAX_RESPONSE_ROWS = 65_534` for `CompactQueryResult`, `PackedQueryResult`,
   and `Result` response lists in `riffdb-driver-host`, TypeScript (`ExactJsonParser`
   array cap raised to `MAX_RESPONSE_ROWS + 1` for packed offsets), and Go.
2. **Explicit reactive `seek*` checkpoints (F-106):** Remove the `= "before-first"`
   default parameter from generated TypeScript and Python `seek*` methods.
3. **Early-exit MCP dynamic resolution (F-167):** Return immediately from
   `PublicGrpcMcpBackend::resolve_dynamic` once the matching tool is verified on
   the current page.
4. **CLI domain failure envelopes and exit codes (D-11):** Render domain failure
   branches via `domain_failure` (`ok: false`, `error.type = "domain"`, exit
   code `1`, structured payload under `error.details`) and update the CLI
   interface checkpoint (`verify-checkpoint`, golden fixtures, `manifest.tsv`,
   and `checkpoint-inventory-v1.tsv`).
5. **Exact-text freshness without unrelated rebuilds (F-194):** Retain V3
   derived-source pins on long-pattern and tokenized slots; when no receipt
   between the prior pin and `head` touches the slot's partition prefix or
   row-policy relationship entities, advance observed freshness in place without
   entering `Rebuilding` or rescanning storage, and allow pinned long-pattern
   reads to serve from retained epochs.
6. **Non-blocking maintenance observations (F-143):** Cache maintenance
   observations in a bounded `RwLock<BTreeMap<...>>` on `MaintenanceController`
   and use `try_lock()` in `observe_receipt`, serving cached observations (or
   returning `Unavailable` on miss) rather than blocking `BlockingPortDriver`.
7. **Async cancellable projection waits (F-192):** Add a std-only wake hook and
   non-blocking `epoch_changed()` check to `ProjectionNotifier` /
   `ProjectionWaitRegistration`, add receiver-drop notification to
   `PortCompletionSender`/`PortReceipt`, and execute projection waits
   asynchronously on Tokio so `BlockingPortDriver` threads are released
   immediately and dropped receipts cancel waits at once.
8. **Responsive supervision and fail-safe teardown (F-144, F-147):** Spawn
   online backup/scrub/restore-stage blocking work off the `select!` loop, use
   `try_lock()` in multi-DB supervisor ticks, clean up started workers on every
   error return in `ProductionGraphBuilder::build_inner`, and add a fail-safe
   `Drop` impl to `RunningProductionGraph`.
9. **Reloadable TLS for HTTP/1.1 listeners (F-148):** Generalize
   `ReloadableTlsIdentity` with ALPN/TLS profiles and wire
   `ReloadableHttp1TlsIdentity` into `DirectTlsMcpListener` and
   `DirectTlsHttpListener`.
10. **Registration worker backoff (F-149):** Retry observation/submission errors
    with bounded exponential backoff (1s to 60s, cancellable) instead of
    permanently terminating the worker thread.
11. **Bidirectional non-unique secondary index reconciliation (F-137):** Add
    `read_integrity_secondary_index_entry` to `StartupValidationSession` and
    `ReadOnlyCatalogHistoryEvidenceV1`, verify every secondary index row against
    its authoritative entity and derived `IndexEntryKey`, and verify every
    entity's derived non-unique secondary index keys exist in `SECONDARY_INDEXES`.
12. **Algorithmic performance fixes (P-12, P-16, P-17, P-18, P-19):** Borrow
    `&[QueryRow]` and defer snapshot retention in projected-table execution;
    pre-filter historical group cursors on raw key length before decoding; pass
    verified migration flags into `derive_field_introductions` and extend lineage
    incrementally; fast-path empty deltas and remove 4x admission loops; hoist
    invariant computations and traverse reachable DAG nodes directly in contract
    IR and compiler analysis.

## Standing Design Tests

- All request-side collection bounds (`4,096`), frame ceilings (`8 MiB`),
  fail-closed verification, authorization checks, and redaction boundaries are
  preserved.
- Removing the `"before-first"` default on `seek*` and making CLI domain
  failures exit non-zero (`1`) with `ok: false` eliminate silent footguns.
- Bidirectional secondary index scrub reconciliation strengthens integrity
  detection without relaxing any corruption refusal.

## Consequences

- Callers of generated TypeScript and Python `seek*` methods must pass an
  explicit checkpoint string.
- CLI scripts checking domain failures now observe standard non-zero exit code
  `1` and `ok: false` with `error.type == "domain"` and full structured details
  preserved under `error.details`.
- Background supervision, maintenance polling, projection waits, TLS rotation,
  exact-text queries, complete scrub, and contract compilation operate without
  avoidable stalls or quadratic overhead.

## Checks

- `crates/riffdb-server/src/daemon_idle_tests.rs`
- `crates/riffdb-server/src/maintenance_adapter.rs`
- `crates/riffdb-storage-redb/tests/storage_recovery_matrix.rs`
- `crates/riffdb-projection/src/exact_text_successor_admission.rs`
- `crates/riffdb-cli/tests/online_format_upgrade.rs`
