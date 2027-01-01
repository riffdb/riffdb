---
adr: "0454"
title: In-Process Rust N-API Transport for TypeScript and Node 24+ Minimum
status: accepted
tier: guarantee
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "approved", exact text as proposed in session'
requires: [ADR-0074, ADR-0105, ADR-0106, ADR-0148, ADR-0344]
amends: [ADR-0106, ADR-0148]
supersedes: []
requirements: []
packages: [WP-1076]
obligations:
  - id: OBL-0454-1
    package: WP-1076
    proof: native_node_transport_executes_commands_queries_reactive_and_matches_driverd_errors
    says: 'Through a real TLS riffdbd, the in-process Rust N-API TypeScript transport executes compiled commands, named queries, batches, causal read-after-commit, abort cancellation, and reactive streams with byte-equivalent value/error semantics to riffdb-driverd while keeping credentials redacted and non-serializable.'
  - id: OBL-0454-2
    package: WP-1076
    proof: scripts/check-sdk-runtimes
    says: 'TypeScript runtime checks, generated binding feature matrix, and driver conformance corpus prove parity between the Unix-socket driver transport and the in-process N-API transport under Node 24+.'
review_triggers:
  - Any TLS verification, bearer credential loading, gRPC status trust, retry loop, or uncertainty recovery moves from Rust into JavaScript/TypeScript.
  - Hand-written unsafe Rust appears in crates/riffdb-client-node-native outside #[napi] macro-generated FFI glue.
  - Existing riffdb-driverd Unix-socket transport behavior or wire protocol v4 breaks or loses parity with the in-process N-API transport.
  - Node.js minimum engine floor drops below >=24 in @riffdb/client, @riffdb/cli, scaffolded templates, or CI/distribution manifests.
---
# ADR-0454: In-Process Rust N-API Transport for TypeScript and Node 24+ Minimum

## Context

Under ADR-0106 and ADR-0148, Python applications ship a self-contained wheel (`riffdb-client-python-native` via PyO3) that invokes `riffdb-driver-host`'s in-process Rust protocol core directly, whereas TypeScript applications must deploy a separate `riffdb-driverd` sidecar container, mount a shared Unix-domain socket volume, maintain `driverd.toml`, and align container UIDs (`allowed_peer_uids`). That operational overhead is the primary friction point for containerized and serverless TypeScript deployments.

At the same time, RiffDB's non-negotiable architecture boundary requires all TLS verification, credential handling, gRPC status trust, retries, idempotency uncertainty recovery, and protocol validation to remain in first-party Rust.

## Options considered

1. **Pure-JavaScript gRPC/TLS transport.** Rejected: violates the first-party Rust semantics boundary (`AGENTS.md` Rule #1, ADR-0106) and duplicates security-critical trust and recovery logic in JS.
2. **Auto-managed bundled `riffdb-driverd` child process.** Rejected as primary path: adds process-spawning overhead, orphan-process management, and an extra Unix-socket hop on every RPC.
3. **In-process Rust N-API native addon (`chosen`).** Mirrors Python's accepted PyO3 architecture (`crates/riffdb-client-python-native`) using `napi-rs` over `riffdb_driver_host::in_process` and the shared ADR-0148 protocol core, eliminating sidecar containers while keeping `riffdb-driverd` fully supported.

## Decision

1. **New first-party N-API bridge crate (`crates/riffdb-client-node-native`, `WP-1076`):**
   - Add `crates/riffdb-client-node-native` (`crate-type = ["cdylib", "rlib"]`) depending on pinned `napi = "=3.18.0"`, `napi-derive = "=3.9.0"`, `napi-build = "=2.8.0"` (MIT/Apache-2.0, `cargo deny` clean), `riffdb-config`, and `riffdb-driver-host`.
   - Grant a narrow `#![forbid(unsafe_code)]` exception strictly for `crates/riffdb-client-node-native`: the crate MUST use `#![deny(unsafe_code)]` with zero hand-written `unsafe` blocks; `#[allow(unsafe_code)]` is permitted solely on `#[napi]`-annotated FFI entry items whose macro expansion emits Node-API C-ABI glue.
   - All value admission, depth/collection/byte bounds, TLS verification, protected credential loading, connection pooling, retries, uncertainty recovery, cancellation, and error classification delegate exclusively to `riffdb-driver-host` (`in_process` + `protocol_core`) with no parallel protocol logic.
   - Expose opaque, non-serializable Rust-held handles (`NativeTransport`, `NativeBearerCredential` whose `toString`/`toJSON`/`inspect` always redact) over N-API async tasks backed by a bounded Tokio runtime, matching Python's `AsyncApplicationTransport` security posture.
2. **TypeScript runtime transport selection and backwards compatibility (`WP-1076`):**
   - Amend ADR-0106 and ADR-0148 so the shared `riffdb-driver-host` protocol core is carried over three transports: local Unix socket (`riffdb-driverd`, unchanged for Go and TypeScript), Python in-process PyO3, and Node.js in-process N-API.
   - `DriverApplicationTransport.connectFromEnv(options?)` selects:
     - Unix-socket `riffdb-driverd` when `<PREFIX>RIFFDB_DRIVER_SOCKET` is set (preserving 100% compatibility with existing sidecar deployments), or
     - In-process Rust N-API transport when `<PREFIX>RIFFDB_ENDPOINT` is set (reading `<PREFIX>RIFFDB_CREDENTIAL_FILE` or `<PREFIX>RIFFDB_CREDENTIAL`, `<PREFIX>RIFFDB_TLS_TRUST_ROOT`, `<PREFIX>RIFFDB_TLS_SERVER_NAME`, `<PREFIX>RIFFDB_DATABASE`, `<PREFIX>RIFFDB_ROLE`, and `<PREFIX>RIFFDB_TENANT`).
   - Add explicit `DriverApplicationTransport.connectDirect(options)` for programmatic direct TLS/loopback connections without `riffdb-driverd`.
   - Generated TypeScript clients remain unchanged at the call site and continue targeting `DriverApplicationTransport`.
3. **Node 24+ minimum floor and platform npm distribution (`WP-1076`):**
   - Raise the minimum supported Node.js version to **Node 24 (`"engines": { "node": ">=24" }`)** across `@riffdb/client`, `@riffdb/cli`, `clients/typescript/runtime`, scaffolded TypeScript templates, distribution manifests, and handbook documentation.
   - Publish prebuilt `.node` N-API binaries via platform `optionalDependencies` on `@riffdb/client` matching the existing distribution platform matrix (`@riffdb/client-darwin-arm64`, `@riffdb/client-linux-arm64`, `@riffdb/client-linux-x64`) in `scripts/build-driver-distributions` and `release/distribution/manifest-v1.json`. When a platform addon is absent and `RIFFDB_DRIVER_SOCKET` is configured, `@riffdb/client` continues working over `riffdb-driverd` without requiring the native addon; requesting direct in-process mode without a matching native addon fails closed with a typed configuration error.

## Consequences

- Single-container TypeScript deployments connect directly to `riffdbd` over verified TLS with zero sidecar container, zero shared socket volume, and zero `allowed_peer_uids` configuration.
- Existing `riffdb-driverd` sidecar deployments remain fully supported and byte-equivalent.
- Release builds produce one additional `.node` cdylib per supported target platform alongside existing CLI/driverd/Python wheel artifacts.

## Standing design tests

- **Interface safety:** Credentials never enter JS serialization or error prose; TLS verification, protected-file permission checks, contract/module/plan identity verification, abort cancellation, and `RDB-UNCERTAIN-0101` uncertainty semantics are enforced identically in Rust across both socket and in-process transports.
- **Scale:** Bounded `MAX_BRIDGE_BYTES` (4 MiB), bounded Tokio worker pool, bounded connection/stream pool (`1..=16` connections, `1..=256` streams/connection), and exact ADR-0148 collection/depth limits apply before allocating JS values.

## Checks

- Public-boundary proof `OBL-0454-1` (`native_node_transport_executes_commands_queries_reactive_and_matches_driverd_errors`) exercising live TLS `riffdbd` over the compiled `.node` addon.
- `OBL-0454-2` (`./scripts/check-sdk-runtimes`), `cargo deny check`, `./scripts/check-generated`, `./scripts/handbook check`, and `./scripts/acceptance --wp WP-1076`.
