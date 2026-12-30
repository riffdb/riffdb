# RiffDB

**The contract-first operational database in Rust for multi-tenant SaaS and AI-agent backends.**

RiffDB unifies ACID transactions, online schema migrations, bounded analytics, full-text + vector hybrid search, live reactive queries, durable events, compensating sagas, and native MCP exposure inside one single-binary engine — with one total order, one freshness model, and one backup unit.

[Handbook](docs/README.md) · [60-Second Quickstart](#60-second-quickstart) · [Why RiffDB](#why-riffdb) · [Benchmarks](#verified-performance-v030-vs-native-postgresql-187) · [Kubernetes & HA](#architecture--production-deployment) · [Security](docs/security.md)

> **Current release:** `0.3.0` (`MIT OR Apache-2.0`) · Linux (`x86_64`, `aarch64`) and Apple Silicon macOS (`aarch64-apple-darwin`) · First-party SDKs for **Rust, TypeScript, Python, and Go** + native **MCP**.

---

## Why RiffDB

Modern SaaS and agent-built backends routinely stitch together five separate systems — an OLTP database, a full-text index, a vector store, a message broker, and an outbox worker — and rely on application glue to keep them consistent. AI coding agents make assembling that glue cheap, but they cannot make the **seams** correct: dual-write races, stale search indexes, lost updates under concurrency, replay storms, and five separate backup and security surfaces remain.

RiffDB removes the seams by construction: **committed means indexed means deliverable**, inside one total order, behind one typed freshness vocabulary, in one backup unit.

Two boundaries keep the design honest (see [Why RiffDB Exists](docs/VISION.md)):

- **Opinions live only in the data layer.** RiffDB's capability model governs data authority — what an application principal may read and write. It does not own end-user identity, sessions, sign-in flows, or OAuth. Bring your own framework, language, and auth provider.
- **Everything is à la carte, and no one is trapped.** Use compiled transactions without search; use events without analytics. When a workload outgrows an opinionated pillar, the changelog and [symbolic export](docs/operations/APPLICATION-EXPORT.md) remain first-party supported surfaces.

---

## What's Built In

| Capability | What You Get Out of the Box |
|---|---|
| **Compiled ACID Commands** | Mutations run only through compiled `.riff` contracts. The engine enforces partition-scoped conflict keys, invariants (`checked_by`), idempotent retries, durable outcomes, events, provenance, and outbox intent in one atomic commit. |
| **Bounded RiffQL & Analytics** | Formal, read-only `.riffq` query modules compiled and locked ahead of time. Explicit page bounds (`take` / `Limit<MAX>`), cursor pagination, causal read-after-commit sessions, conditional aggregates, quantiles, and columnar projections. |
| **Native Full-Text & Vector Hybrid Search** | Built-in stemmed fuzzy BM25 with snippets, trigram regex search, HNSW vector similarity, and Reciprocal Rank Fusion (RRF) hybrid ranking — updated in the same commit order as authoritative state. |
| **Reactive Streams, Live Queries & Sagas** | Durable domain events, outbox delivery, [live named queries](docs/reactive/LIVE-QUERIES.md), [contextual agent subscriptions](docs/reactive/CONTEXTUAL-SUBSCRIPTIONS.md), [fenced workflow leases](docs/contracts/WORKFLOWS.md), and compensating sagas. |
| **Safety by Construction** | Server-side expiring capability records, [compiled row policies](docs/security/ROW-POLICIES.md), [secret field classification](docs/security/SECRET-FIELDS.md) with redaction before logs/metrics/MCP/errors, loopback-or-TLS-only listeners, and `#![forbid(unsafe_code)]` across first-party crates. |
| **4 First-Party SDKs + Native MCP** | Offline codegen from one locked contract into typed **Rust**, **TypeScript**, **Python**, and **Go** clients (backed by a shared Rust driver boundary — never reimplementing TLS, retries, or causal semantics) plus policy-filtered **MCP** tools and VS Code / LSP / Tree-sitter [editor tooling](docs/getting-started/EDITOR-TOOLING.md). |
| **Zero-Downtime Online Migrations** | Versioned [contract migrations](docs/contracts/MIGRATIONS.md) with separation-of-duties `push --migrate`, dual-version forward shims, batched backfill gates, and explicit revision retirement fencing. |
| **HA Clustering, Operator & Multi-DB** | Single-primary async or quorum follower replication, 3- or 5-voter Raft HA clusters with automatic failover, a first-party Rust [Kubernetes Operator](docs/operations/KUBERNETES-OPERATOR.md), standalone [Helm chart](docs/operations/HELM-OPERATIONS.md), S3-compatible backups/PITR, and up to **512 isolated databases** per daemon or HA cluster with idle storage hibernation. |

---

## Show, Don't Tell

In a typical backend, reserving from a shared budget requires coordinating transaction isolation, `SELECT ... FOR UPDATE` lock ordering, idempotency tables, outbox rows, and query pagination across handwritten code. In RiffDB, you declare the rules once in a contract and a named query module.

### 1. Declare the write contract (`.riff`)

```riff
command ReserveBudget {
  input request_id: string<128>
  input org_id: uuid
  input envelope_id: uuid
  input amount: u64
  idempotency_key request_id

  mutate BudgetEnvelope(org_id, envelope_id) as env else EnvelopeMissing {}
  require SufficientFunds: env.remaining >= amount else InsufficientFunds {
    remaining: env.remaining
  }

  set env.remaining = env.remaining - amount checked_by SufficientFunds
  return Reserved { remaining: env.remaining }
}
```

### 2. Declare the bounded read (`.riffq`)

```riffql
query ActiveEnvelopes($org_id: uuid, $min_remaining: u64) {
  many envelopes from BudgetEnvelope
    where org_id == $org_id && remaining >= $min_remaining
    order by envelope_id asc
    take 50
}
```

### 3. Call the generated typed client (TypeScript, Python, Go, Rust, or MCP)

When two callers race for the last `100` units on `(org_id, envelope_id)` and one caller retries after a dropped connection, the storage boundary enforces both conflict serialization and idempotent replay identically across every SDK and MCP tool:

```ts
import { DriverGeneratedApplicationTransport } from "@riffdb/client";
import { BudgetClient } from "./generated/typescript/client.js";

const db = await BudgetClient.connectFromEnv(DriverGeneratedApplicationTransport);
const session = db.causalSession();

// Caller A and Caller B race concurrently for the last 100 units:
const [a, b] = await Promise.all([
  session.reserveBudget({ request_id: "req-a-001", org_id: orgId, envelope_id: envelopeId, amount: 100n }),
  session.reserveBudget({ request_id: "req-b-001", org_id: orgId, envelope_id: envelopeId, amount: 100n }),
]);
// Exactly one succeeds: { outcome: "Reserved", remaining: 0n } (commitSequence: 42n, replayed: false)
// The other gets a typed refusal: { outcome: "InsufficientFunds", remaining: 0n }

// Caller A retries after a network timeout with the same request_id:
const retry = await session.reserveBudget({
  request_id: "req-a-001",
  org_id: orgId,
  envelope_id: envelopeId,
  amount: 100n,
});
// retry.replayed === true && retry.commitSequence === a.commitSequence (same commit 42n, zero double-spend)

// Read back the updated projection with automatic read-after-commit freshness:
const page = await session.activeEnvelopes({ org_id: orgId, min_remaining: 0n });
await db.close();
```

The [PostgreSQL budget comparison](examples/budget-comparison/README.md) keeps a correct PostgreSQL implementation alongside RiffDB and tests four deliberately unsafe PostgreSQL variants ([safety report](examples/budget-comparison/fixtures/safety/report-v1.json)). A pattern described as impossible in RiffDB is absent from RiffDB's **supported application mutation surface** — not a claim about malicious administrators, filesystem compromise, defects, or features outside the documented scope. Unsafe PostgreSQL variants are correctness evidence only and are excluded from all benchmarks.

---

## 60-Second Quickstart

### Install the CLI & SDK runtime

| Ecosystem | CLI | Application Runtime |
|---|---|---|
| **TypeScript** (Node 20+) | `npm install --save-dev @riffdb/cli@0.3.0` | `npm install @riffdb/client@0.3.0` |
| **Python** (CPython 3.11+ `abi3`) | `pip install riffdb-cli==0.3.0` | `pip install riffdb==0.3.0` |
| **Rust** (Rust 1.99.1) | `cargo install riffdb-cli --version 0.3.0` | `cargo add riffdb-client-rust@0.3.0` |
| **Go** (Go 1.24+) | Prebuilt archive ([Installation](docs/installation.md)) | `go get riffdb.dev/application@v0.3.0` |
| **Container / Kubernetes** | `ghcr.io/riffdb/riffdb:0.3.0` | Helm (`oci://ghcr.io/riffdb/riffdb/charts/riffdb`) & Operator (`oci://ghcr.io/riffdb/riffdb/charts/riffdb-operator`) |

See [Driver and CLI Packages](docs/getting-started/PACKAGE-INSTALLATION.md) and [Installation](docs/installation.md) for checksum verification, Docker pilots, and systemd services.

### Scaffold and run a live local app

```bash
# Create a runnable standalone project (supports: typescript, python, rust, go)
riffdb new order-desk --language typescript
cd order-desk
riffdb dev --seed --run
```

Or initialize inside an existing repository:

```bash
mkdir task-tracker && cd task-tracker
riffdb init task-tracker --generator typescript --starter
riffdb generate
riffdb dev
```

`riffdb dev` compiles your `.riff` contract and `.riffq` queries, locks their cryptographic identities, generates typed client bindings offline, and boots an isolated ephemeral `riffdbd` server with seeded data and scoped credentials — without exposing raw schema IDs, field masks, encoded keys, or kernel RPCs to application code.

Next steps: [Your First Application](docs/getting-started/FIRST-APPLICATION.md) · [Database-Shaped Project Workflow](docs/getting-started/DATABASE-WORKFLOW.md) · [Agent Application Quickstart](docs/getting-started/AGENT-APPLICATION-QUICKSTART.md) · [Contract Reference](docs/contracts/README.md) · [RiffQL Reference](docs/riffql/LANGUAGE.md)

---

## Verified Performance (`v0.3.0` vs Native PostgreSQL 18.7)

Measured on an 8-vCPU `AMD EPYC 9B45` host (30 GiB RAM, balanced durable SSD, `same_device: true`) with both RiffDB `0.3.0` (clean release binaries over public gRPC) and native PostgreSQL `18.7` (`fsync = on`, `synchronous_commit = on`) running on host loopback. PostgreSQL `safe-app` adds the same application-level safety checks, tenant scoping, and structured read paths; `minimal` is bare SQL. Full tables and methodology live in [v0.3.0 vs Native PostgreSQL 18.7 on C4D](docs/performance/v0.3.0-native-postgresql-c4d-2026-12.md).

| Workload | RiffDB `0.3.0` (public gRPC) | Native PG `safe-app` | Native PG `minimal` | Takeaway |
|---|---:|---:|---:|---|
| **Stemmed fuzzy BM25 + snippets** (`c = 1`) | **8,301 QPS** (`116 µs` p50) | 3,678 QPS (`271 µs`) | 3,948 QPS (`251 µs`) | **2.10×–2.26× faster** than PG |
| **Hybrid vector (HNSW) + BM25 RRF** (`c = 1`) | **7,132 QPS** (`132 µs` p50) | 3,220 QPS (`308 µs`) | 3,454 QPS (`288 µs`) | **2.06×–2.21× faster** than PG |
| **SLA quantiles + dispersion + tags** (`c = 8`) | **30,004 QPS** (`527 µs` p99) | 22,669 QPS (`495 µs`) | 23,233 QPS (`480 µs`) | **+29%–32% QPS** over PG |
| **7-read advanced SaaS mix** (`c = 32`) | **21,694 QPS** (`3,287 µs` p99) | 18,857 QPS (`6,036 µs` p99) | 21,696 QPS (`6,005 µs` p99) | **+15% QPS vs safe-app**, **45% lower p99** |
| **SaaS analytics mix** (`c = 32`) | **27,338 QPS** (`2,523 µs` p99) | 24,916 QPS (`4,508 µs` p99) | 28,988 QPS (`4,837 µs` p99) | **+9.7% QPS vs safe-app**, **44–48% lower p99** |
| **OLTP interactive baseline** (85R/15W, `c = 8`) | 12,872 ops/s (`246 µs` p50) | — | **51,302 ops/s** (`26 µs` p50) | Bare PG leads on raw single-row OLTP |
| **OLTP write-only baseline** (100% writes, `c = 8`) | 2,430 ops/s (`2,097 µs` p50) | — | **8,205 ops/s** (`950 µs` p50) | PG leads on unguarded write-only throughput |

> **Honest scope:** RiffDB is engineered for multi-tenant SaaS workloads where transactions, invariants, search, vectors, analytics, and events live in one boundary. On bare single-row interactive or write-only OLTP without RiffDB's compiled command, idempotency, provenance, and projection envelope, native PostgreSQL is faster. Multi-node partitioned write placement and distributed cross-partition consensus remain outside the `0.3.x` series (see [Compatibility](docs/compatibility.md) and [Multi-Node Release Qualification](docs/operations/MULTI-NODE-QUALIFICATION.md)).

---

## Architecture & Production Deployment

```text
  Rust SDK    TypeScript / Go SDK    Python SDK    CLI / riffdb-mcp    Hosted MCP
     |                 |                 |                |                |
     |           riffdb-driverd      PyO3 Rust            |                |
     \_________________|_________________|________________/                |
                       |                                                   |
                public gRPC adapter                                MCP HTTP adapter
                       \___________________________________________________/
                                                 |
                                          authentication
                                                 |
                                  API-neutral application service
                                                 |
                                           authorization
                                  (capabilities + compiled row policies)
                                                 |
                             deterministic runtime + conflict manager
                                                 |
                                         commit coordinator
                                                 |
                             authoritative redb storage + journal
                              /                  |                  \
                   projections & search    outbox & reactive     Raft HA / replication
                  (BM25, HNSW, columnar)   (events, live, saga)   (3/5 voters, failover)
```

- **Single enforcement path:** Every SDK, CLI, and MCP call traverses the exact same application service, authorization layer, deterministic command runtime, conflict manager, and commit coordinator. MCP is a policy-filtered transport, never a storage bypass.
- **Deterministic core:** The command runtime performs no network I/O, filesystem I/O, OS clock reads, process-global mutation, or untracked randomness.
- **Authoritative log, rebuildable derivations:** Entity state and the commit journal are authoritative; search, vector, columnar, and query projections are derived and rebuildable.
- **Multi-database density:** One `riffdbd` daemon or 3-/5-voter Raft HA cluster can host up to **512 isolated named databases** (each with independent contracts, credentials, sequences, storage, and Raft elections, sharing bounded worker pools and optional idle storage hibernation).

### Deploying on Kubernetes

Choose the packaging path that matches your operational footprint:

- **Single-replica standalone (no CRDs):** `release/helm/riffdb/` ([Helm Operations](docs/operations/HELM-OPERATIONS.md))
- **Multi-database pools & 3-/5-voter HA Raft clusters:** first-party Rust [Kubernetes Operator](docs/operations/KUBERNETES-OPERATOR.md) (`release/helm/riffdb-operator/`), managing `RiffDBCluster`, `RiffDBDatabase`, `RiffDBBackup`, `RiffDBScheduledBackup`, and `RiffDBRestore` with automated TLS & digest-key rotation, lossless rolling switchover upgrades, primary balancing, and S3-compatible off-cluster backups/PITR.

```bash
helm install riffdb-operator oci://ghcr.io/riffdb/riffdb/charts/riffdb-operator \
  --version 0.3.0 \
  --namespace riffdb-system \
  --create-namespace
```

### Documentation & Operations Directory

- **Language SDKs & MCP:** [Rust](docs/sdks/RUST.md) · [TypeScript](docs/getting-started/TYPESCRIPT-APPLICATIONS.md) · [Python](docs/python-driver.md) · [Go](docs/sdks/GO.md) · [MCP Agent Cookbook](docs/mcp/agent-cookbook.md)
- **Operations:** [Installation](docs/installation.md) · [Configuration](docs/configuration.md) · [Production Systemd](docs/operations/PRODUCTION-DEPLOYMENT.md) · [Kubernetes Operator](docs/operations/KUBERNETES-OPERATOR.md) · [Helm Operations](docs/operations/HELM-OPERATIONS.md) · [Cluster Administration](docs/operations/CLUSTER-ADMINISTRATION.md) · [Multiple Databases](docs/operations/MULTIPLE-DATABASES.md)
- **Reliability & Security:** [Backup & Restore](docs/backup-restore.md) · [Upgrade & Removal](docs/upgrade-removal.md) · [Security Posture](docs/security.md) · [Compatibility](docs/compatibility.md) · [Release Verification](docs/release.md)

> **Operational note on destructive restore:** Offline destructive restore preserves `DatabaseId`, rotates the durable `history_incarnation` fence, and rewinds sequence allocators. Sequences from the destroyed suffix can later be reused; every locator, cursor, idempotency assumption, and authorization fact from that suffix must be discarded. Read [Backup and Restore](docs/backup-restore.md) before operating it.

---

## Building from Source & Verification

The workspace pins **Rust `1.99.1`**. On Linux (`x86_64` / `aarch64`) or Apple Silicon macOS (`aarch64-apple-darwin`) with `rustup`:

```bash
cargo build --locked --release \
  -p riffdb-server --bin riffdbd \
  -p riffdb-cli --bin riffdb \
  -p riffdb-driverd --bin riffdb-driverd \
  -p riffdb-mcp-stdio --bin riffdb-mcp
```

Shipped binaries:

- **`riffdbd`** — database server, Raft HA control plane, and optional hosted loopback MCP endpoint.
- **`riffdb`** — project scaffolding, contract/RiffQL compiler, offline SDK generator, local `riffdb dev` supervisor, and admin CLI.
- **`riffdb-driverd`** — local first-party Rust driver host backing the TypeScript and Go SDKs.
- **`riffdb-mcp`** — stdio Model Context Protocol bridge over the public gRPC client.
- **`riffdb-operator`** (`crates/riffdb-operator`) — first-party Rust Kubernetes Operator (`ghcr.io/riffdb/riffdb-operator:0.3.0`).

For a quick source-tree systemd install on Linux:

```bash
cargo riffdb install --user
cargo riffdb bootstrap --user
```

Or try the bundled disposable TicketDesk symbolic app directly from source:

```bash
cargo run -p riffdb-cli -- dev --seed
```

### Verification & Release Gates

Release verification requires all three commands to pass from a clean checkout (see [Release Verification](docs/release.md)):

```bash
./scripts/ci-all
./scripts/demo --assert
./scripts/release-poc --verify
```

`./scripts/demo --assert` runs the end-to-end competing-budget, crash-recovery, and PostgreSQL comparison suite (using either `RIFFDB_BUDGET_POSTGRES_URL` or Docker for an ephemeral digest-pinned PostgreSQL container) and fails closed on any missing or mismatched evidence. Contributors checking docs or generated artifacts can install auxiliary tools with `./scripts/developer-tools install && ./scripts/developer-tools check`.

---

## License

Copyright © 2026 Kevin O'Shea and O'Shea & Sons, LLC.

RiffDB is an open-source project of
[O'Shea & Sons, LLC](https://osheaandsons.com/).

RiffDB is licensed under either the MIT License or the Apache License, Version
2.0, at your option. See `COPYRIGHT`, `LICENSE-MIT`, and `LICENSE-APACHE`.
