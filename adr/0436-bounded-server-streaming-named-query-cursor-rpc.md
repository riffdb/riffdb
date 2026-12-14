---
adr: "0436"
title: Bounded Server-Streaming Named Query Cursor RPC
status: accepted
tier: surface
date: 2026-12-14
accepted: 2026-12-14
acceptance: 'maintainer, in session, 2026-12-14: "i accept, looks good"'
requires: [ADR-0040, ADR-0339, ADR-0428]
amends:
  - ADR-0339 Decision 1, by adding a bounded server-streaming cursor RPC (`StreamQuery`) on `ApplicationQueryService` alongside unary `ExecuteQuery` so multi-page cursor streams pay one RPC round-trip instead of one per page.
supersedes: []
requirements: [QRY-001, QRY-002, QRY-004]
packages: [WP-1041]
obligations:
  - id: OBL-0436-1
    statement: ApplicationQueryService::StreamQuery enforces 1..=256 max_pages fail closed before storage open, matches sequential unary ExecuteQuery pages under ADR-0428 row policies and capability authorization, supports unary cursor resumption, and releases resources on mid-stream cancellation.
    package: WP-1041
    proof: stream_query_rpc_matches_unary_cursor_pages_and_enforces_bounds
review_triggers:
  - A StreamQuery request executes without an explicit nonzero max_pages bound <= MAX_STREAMED_QUERY_PAGES (256), or emits more than max_pages responses.
  - StreamQuery bypasses ApplicationService authorization, row-policy admission (ADR-0428), or per-page 65,534-row / 4 MiB bounds.
  - A cancelled or dropped StreamQuery retains its storage snapshot or concurrency permit past cancellation.
  - Any page emitted by StreamQuery differs in rows, order, identity, application_head, next_cursor, or disposition from sequential unary ExecuteQuery calls pinned to the same snapshot.
---
# ADR-0436: Bounded Server-Streaming Named Query Cursor RPC

## Context

`ADR-0339` (`WP-909`) added snapshot-pinned multi-page `CursorToken` pagination (`NamedQueryPageStream` / `GeneratedQueryPageStream`) over unary `ApplicationQueryService::ExecuteQuery`. On the native-PostgreSQL C3D benchmark (`fa66270b2`, 2026-12-14), a 4-page cursor scan (`multi_page_cursor_scan`) executes in `62 µs` inside the compiled query engine but takes `1,230 µs` over public gRPC (`4 × ~307 µs` sequential unary round-trips) compared to `292 µs` for native PostgreSQL `safe-app`. Adding a bounded server-streaming RPC removes the N-round-trip multiplier without weakening any query, policy, or resource bound.

## Decision

1. **Additive `StreamQuery` RPC (`proto/riffdb/app/v1/application.proto`).**
   - Add `message StreamQueryRequest { ExecuteQueryRequest query = 1; uint32 max_pages = 2; }` and `rpc StreamQuery(StreamQueryRequest) returns (stream ExecuteQueryResponse)` to `ApplicationQueryService`.
   - `ExecuteQuery` remains unchanged for single-page calls and individual cursor resumes; `ApplicationOperation::APPLICATION_OPERATION_EXECUTE_QUERY` covers both unary and streamed execution under the same capability permission.
2. **Mandatory fail-closed page bound.**
   - `max_pages` MUST satisfy `1 <= max_pages <= MAX_STREAMED_QUERY_PAGES` (`256`). Zero, absent, or out-of-range `max_pages` is refused immediately with `APPLICATION_ERROR_CODE_INVALID_REQUEST` before opening storage or evaluating the query.
3. **Unified service, policy, and single-snapshot pin.**
   - `StreamQuery` executes through the same `ApplicationService`, capability authorization, row-policy authority (`ADR-0428`), and symbolic query executor as `ExecuteQuery` (Boundary 3).
   - Page 1 captures one pinned snapshot and `application_head`; subsequent pages up to `max_pages` advance deterministically over that exact pinned snapshot using each page's minted `CursorToken` until `next_cursor` is absent or `max_pages` is reached.
   - Each emitted `ExecuteQueryResponse` enforces the existing per-page bounds (`65,534` rows, `4 MiB`) and yields the exact same sequence of pages as sequential unary `ExecuteQuery` calls pinned to that snapshot.
4. **Bounded duration and cancellation release.**
   - The stream enforces the gRPC request duration limit and existing concurrency/connection limits. Dropping or cancelling the gRPC stream immediately drops the pinned snapshot and releases all non-durable capabilities.
5. **Client and driver-host integration.**
   - `NamedQueryPageStream` and `GeneratedQueryPageStream` in `crates/riffdb-client-rust` (and `riffdb-driverd` for Go/TypeScript/Python) use `StreamQuery` when `max_pages` is bounded, falling back cleanly to unary `ExecuteQuery` only if a server answers `UNIMPLEMENTED`.

## Standing design tests

- **Interface safety:** Callers cannot request an unbounded page stream (`max_pages == 0` and `> 256` fail closed), cannot bypass capability or row-policy enforcement, and cannot mix pages across snapshot epochs.
- **Scale:** Each stream holds at most one pinned snapshot for at most `GRPC_REQUEST_DURATION_LIMIT`, bounded by `max_pages <= 256`, `65,534` rows/page, and `4 MiB`/page.

## Checks

- Regenerated protobuf descriptors, fixtures, and `check-generated` (`proto/riffdb/app/v1/application.proto`).
- Public-boundary gRPC integration tests proving `OBL-0436-1` (parity with unary pagination, `max_pages` bound refusals, row-policy/auth parity, and cancellation snapshot release) plus C3D `multi_page_cursor_scan` benchmark verification.
