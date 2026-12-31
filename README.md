# RiffDB

**The contract-first operational database in Rust for multi-tenant SaaS and AI-agent backends.**

RiffDB unifies ACID transactions, online schema migrations, bounded analytics, full-text + vector hybrid search, live reactive queries, durable events, compensating sagas, and native MCP exposure inside one single-binary engine — with one total order, one freshness model, and one backup unit.

[Handbook](https://docs.riffdb.com/) · [Learn in Six Stages](https://docs.riffdb.com/getting-started/CONCEPTS-BY-STAGE.html) · [60-Second Quickstart](#60-second-quickstart) · [Why RiffDB](#why-riffdb) · [Benchmarks](#verified-performance-v030-vs-native-postgresql-187) · [Kubernetes & HA](#architecture--production-deployment) · [Security](https://docs.riffdb.com/security.html)

> **Current release:** `0.3.1` (`MIT OR Apache-2.0`) · Linux (`x86_64`, `aarch64`) and Apple Silicon macOS (`aarch64-apple-darwin`) · First-party SDKs for **Rust, TypeScript, Python, and Go** + native **MCP**.

---

## Why RiffDB

Modern SaaS and agent-built backends routinely stitch together five separate systems — an OLTP database, a full-text index, a vector store, a message broker, and an outbox worker — and rely on application glue to keep them consistent. AI coding agents make assembling that glue cheap, but they cannot make the **seams** correct: dual-write races, stale search indexes, lost updates under concurrency, replay storms, and five separate backup and security surfaces remain.

RiffDB removes the seams by construction: **committed means indexed means deliverable**, inside one total order, behind one typed freshness vocabulary, in one backup unit.

Two boundaries keep the design honest (see [Why RiffDB Exists](https://docs.riffdb.com/VISION.html)):

- **Opinions live only in the data layer.** RiffDB's capability model governs data authority — what an application principal may read and write. It does not own end-user identity, sessions, sign-in flows, or OAuth. Bring your own framework, language, and auth provider.
- **Everything is à la carte, and no one is trapped.** Use compiled transactions without search; use events without analytics. When a workload outgrows an opinionated pillar, the changelog and [symbolic export](https://docs.riffdb.com/operations/APPLICATION-EXPORT.html) remain first-party supported surfaces.

---

## What's Built In

| Capability | What You Get Out of the Box |
|---|---|
| **Compiled ACID Commands** | Mutations run only through compiled `.riff` contracts. The engine enforces partition-scoped conflict keys, invariants (`checked_by`), idempotent retries, durable outcomes, events, provenance, and outbox intent in one atomic commit. |
| **Bounded RiffQL & Analytics** | Formal, read-only `.riffq` query modules compiled and locked ahead of time. Explicit page bounds (`take` / `Limit<MAX>`), cursor pagination, causal read-after-commit sessions, conditional aggregates, quantiles, and columnar projections. |
| **Native Full-Text & Vector Hybrid Search** | Built-in stemmed fuzzy BM25 with snippets, trigram regex search, HNSW vector similarity, and Reciprocal Rank Fusion (RRF) hybrid ranking — updated in the same commit order as authoritative state. |
| **Reactive Streams, Live Queries & Sagas** | Durable domain events, outbox delivery, [live named queries](https://docs.riffdb.com/reactive/LIVE-QUERIES.html), [contextual agent subscriptions](https://docs.riffdb.com/reactive/CONTEXTUAL-SUBSCRIPTIONS.html), [fenced workflow leases](https://docs.riffdb.com/contracts/WORKFLOWS.html), and compensating sagas. |
| **Safety by Construction** | Server-side expiring capability records, [compiled row policies](https://docs.riffdb.com/security/ROW-POLICIES.html), [secret field classification](https://docs.riffdb.com/security/SECRET-FIELDS.html) with redaction before logs/metrics/MCP/errors, loopback-or-TLS-only listeners, and `#![forbid(unsafe_code)]` across first-party crates. |
| **4 First-Party SDKs + Native MCP** | Offline codegen from one locked contract into typed **Rust**, **TypeScript**, **Python**, and **Go** clients (backed by a shared Rust driver boundary — never reimplementing TLS, retries, or causal semantics) plus policy-filtered **MCP** tools and VS Code / LSP / Tree-sitter [editor tooling](https://docs.riffdb.com/getting-started/EDITOR-TOOLING.html). |
| **Zero-Downtime Online Migrations** | Versioned [contract migrations](https://docs.riffdb.com/contracts/MIGRATIONS.html) with separation-of-duties `push --migrate`, dual-version forward shims, batched backfill gates, and explicit revision retirement fencing. |
| **HA Clustering, Operator & Multi-DB** | Single-primary async or quorum follower replication, 3- or 5-voter Raft HA clusters with automatic failover, a first-party Rust [Kubernetes Operator](https://docs.riffdb.com/operations/KUBERNETES-OPERATOR.html), standalone [Helm chart](https://docs.riffdb.com/operations/HELM-OPERATIONS.html), S3-compatible backups/PITR, and up to **512 isolated databases** per daemon or HA cluster with idle storage hibernation. |

---

## Show, Don't Tell: Metering AI Usage Credits Without Races or Double-Charges

Every AI SaaS app meters workspace credits across concurrent agent tool calls and API requests. In a typical stack, preventing negative balances and double-charges on retries means coordinating `SELECT ... FOR UPDATE`, an idempotency table, a transactional outbox for billing webhooks, and cache invalidation in application code. In RiffDB, you declare the contract and bounded query once:

### 1. Declare the write contract (`.riff`)

```riff
command SpendCredits {
  input request_id: string<128>
  input org_id: uuid
  input wallet_id: uuid
  input amount: u64
  idempotency_key request_id

  mutate WorkspaceWallet(org_id, wallet_id) as wallet else WalletMissing {}
  require SufficientCredits: wallet.balance >= amount else InsufficientCredits {
    balance: wallet.balance
  }

  set wallet.balance = wallet.balance - amount checked_by SufficientCredits
  emit CreditsSpent {
    org_id: org_id,
    wallet_id: wallet_id,
    amount: amount,
    remaining: wallet.balance
  }
  return Debited { remaining: wallet.balance }
}
```

### 2. Declare the bounded read (`.riffq`)

```riffql
query WorkspaceWallets($org_id: uuid, $min_balance: u64) {
  many wallets from WorkspaceWallet
    where org_id == $org_id && balance >= $min_balance
    order by wallet_id asc
    take 50
}
```

### 3. Call the generated typed client (TypeScript, Python, Go, Rust, or MCP)

When two parallel agent runs race for a workspace's last `100` credits and one retries after a dropped connection, the storage boundary enforces conflict serialization, atomic event emission, and idempotent replay identically across every SDK and MCP tool:

```ts
import { DriverGeneratedApplicationTransport } from "@riffdb/client";
import { UsageClient } from "./generated/typescript/client.js";

const db = await UsageClient.connectFromEnv(DriverGeneratedApplicationTransport);
const session = db.causalSession();

// Two parallel agent tool calls race for the workspace's last 100 credits:
const [runA, runB] = await Promise.all([
  session.spendCredits({ request_id: "call-a-001", org_id: orgId, wallet_id: walletId, amount: 100n }),
  session.spendCredits({ request_id: "call-b-001", org_id: orgId, wallet_id: walletId, amount: 100n }),
]);
// Exactly one succeeds: { outcome: "Debited", remaining: 0n } (commitSequence: 42n, replayed: false)
// The other gets a typed refusal: { outcome: "InsufficientCredits", balance: 0n }

// Agent A retries after a network timeout with the same request_id:
const retry = await session.spendCredits({
  request_id: "call-a-001",
  org_id: orgId,
  wallet_id: walletId,
  amount: 100n,
});
// retry.replayed === true && retry.commitSequence === runA.commitSequence (same commit 42n, zero double-charge)

// Read back the updated projection with automatic read-after-commit freshness:
const page = await session.workspaceWallets({ org_id: orgId, min_balance: 0n });
await db.close();
```

For a runnable head-to-head crash-recovery and safety suite comparing RiffDB against PostgreSQL — including four deliberately unsafe PostgreSQL variants — see the [PostgreSQL comparison workspace](examples/budget-comparison/README.md) and its checked [safety report](examples/budget-comparison/fixtures/safety/report-v1.json). A pattern described as impossible in RiffDB is absent from RiffDB's **supported application mutation surface** — not a claim about malicious administrators, filesystem compromise, defects, or features outside the documented scope. Unsafe PostgreSQL variants are correctness evidence only and are excluded from all benchmarks.

---

## 60-Second Quickstart

### Install the CLI, local server, & SDK runtime

| Ecosystem | CLI + Local Server (`riffdb`, `riffdbd`, `riffdb-driverd`) | Application Runtime |
|---|---|---|
| **TypeScript** (Node 20+) | `npm install -g @riffdb/cli@0.3.1` *(or `--save-dev` + `npx riffdb`)* | `npm install @riffdb/client@0.3.1` |
| **Python** (CPython 3.11+ `abi3`) | `pip install riffdb-cli==0.3.1` | `pip install riffdb==0.3.1` |
| **Rust** (Rust 1.99.1) | Prebuilt archive or `cargo install --git https://github.com/riffdb/riffdb --tag v0.3.1 --locked riffdb-cli riffdb-server` | `cargo add riffdb-client-rust@0.3.1` |
| **Go** (Go 1.24+) | Prebuilt archive / driver installer ([Installation](https://docs.riffdb.com/installation.html)) | Vendored by `riffdb new --language go` or distribution `go-proxy/` ([Packages](https://docs.riffdb.com/getting-started/PACKAGE-INSTALLATION.html)) |
| **Server & Kubernetes** | Prebuilt archive (`riffdb`, `riffdbd`, `riffdb-driverd`, `riffdb-mcp`) or `ghcr.io/riffdb/riffdb:0.3.1` | Helm (`oci://ghcr.io/riffdb/riffdb/charts/riffdb`) & Operator (`oci://ghcr.io/riffdb/riffdb/charts/riffdb-operator`) |

> `@riffdb/cli` (npm), `riffdb-cli` (PyPI), and the signed driver installer (`riffdb-install`) bundle `riffdb`, `riffdbd`, and `riffdb-driverd` together so `riffdb dev --seed --run` works without a separate server download. (`riffdb-cli` and `riffdb-server` are not published on crates.io yet while upstream `redb` integrates RiffDB's storage patch; install them via the prebuilt archive or `cargo install --git ... --locked`.)

See [Driver and CLI Packages](https://docs.riffdb.com/getting-started/PACKAGE-INSTALLATION.html) and [Installation](https://docs.riffdb.com/installation.html) for checksum verification, Docker/Podman pilots, and systemd services.

### Scaffold and run a live local app

```bash
# Create a standalone project (supports: typescript, python, rust, go)
riffdb new order-desk --language typescript
cd order-desk
npm ci
riffdb dev --seed --run
```

Or initialize inside an existing repository:

```bash
mkdir task-tracker && cd task-tracker
riffdb init task-tracker --generator typescript --starter
riffdb check
riffdb dev
```

Day-to-day development centers on three commands — `riffdb check` (compile, lock, and generate bindings offline), `riffdb dev` (run a live local database and app; inspect with `riffdb dev status` / `riffdb dev inspect`), and `riffdb push` (deploy to a persistent server).

`riffdb dev --seed --run` compiles your `.riff` contract and `.riffq` queries, locks their cryptographic identities, generates typed client bindings offline, boots an isolated ephemeral `riffdbd` server (and `riffdb-driverd` for TypeScript/Go) with seeded data and scoped credentials, and runs your starter — without exposing raw schema IDs, field masks, encoded keys, or kernel RPCs to application code. (If you installed `@riffdb/cli` locally with `--save-dev`, prefix commands with `npx riffdb`. For `riffdb new --language python`, both `pip install riffdb-cli==0.3.1` and the signed driver installer `riffdb-install` bundle the Python wheel automatically; from the standalone server archive, set `RIFFDB_APPLICATION_WHEEL`.)

New to RiffDB? Start with [Learn RiffDB in Six Stages](https://docs.riffdb.com/getting-started/CONCEPTS-BY-STAGE.html) (introducing concepts only as you need them), then explore [Your First Application](https://docs.riffdb.com/getting-started/FIRST-APPLICATION.html), [How to Design Your First Data Model](https://docs.riffdb.com/getting-started/DATA-MODEL-DESIGN.html), [Build a Dynamic Table](https://docs.riffdb.com/riffql/DYNAMIC-TABLES.html), [Evolving a Populated Application](https://docs.riffdb.com/contracts/EVOLUTION-WALKTHROUGH.html), and [Agent Application Quickstart](https://docs.riffdb.com/getting-started/AGENT-APPLICATION-QUICKSTART.html).

---

## Verified Performance (`v0.3.1` vs Native PostgreSQL 19.0)

Measured on an 8-vCPU `AMD EPYC 9B45` host (30 GiB RAM, balanced durable SSD, `same_device: true`) with both RiffDB `0.3.1` (clean release binaries over public gRPC) and native PostgreSQL `19.0` (`fsync = on`, `synchronous_commit = on`) running on host loopback. PostgreSQL `safe-app` adds the same application-level safety checks, tenant scoping, and structured read paths; `minimal` is bare SQL. Full tables and methodology live in [v0.3.1 vs Native PostgreSQL 19.0 on C4D](docs/performance/v0.3.1-native-postgresql-19-c4d-2026-12.md).

| Workload | RiffDB `0.3.1` (public gRPC) | Native PG `safe-app` | Native PG `minimal` | Takeaway |
|---|---:|---:|---:|---|
| **Stemmed fuzzy BM25 + snippets** (`c = 1`) | **7,953 QPS** (`119 µs` p50) | 3,611 QPS (`275 µs`) | 3,862 QPS (`256 µs`) | **2.06×–2.20× faster** than PG 19 |
| **Hybrid vector (HNSW) + BM25 RRF** (`c = 1`) | **7,615 QPS** (`121 µs` p50) | 3,214 QPS (`308 µs`) | 3,456 QPS (`287 µs`) | **2.20×–2.37× faster** than PG 19 |
| **SLA quantiles + dispersion + tags** (`c = 8`) | **29,566 QPS** (`544 µs` p99) | 22,997 QPS (`506 µs`) | 23,090 QPS (`517 µs`) | **+28%–29% QPS** over PG 19 |
| **7-read advanced SaaS mix** (`c = 32`) | **21,106 QPS** (`3,472 µs` p99) | 19,441 QPS (`6,453 µs` p99) | 21,235 QPS (`5,988 µs` p99) | **+8.6% QPS vs safe-app**, **42–46% lower p99** |
| **SaaS analytics mix** (`c = 32`) | **26,377 QPS** (`2,441 µs` p99) | 24,936 QPS (`4,621 µs` p99) | 28,904 QPS (`4,339 µs` p99) | **+5.8% QPS vs safe-app**, **44–47% lower p99** |
| **OLTP interactive baseline** (85R/15W, `c = 8`) | 12,631 ops/s (`246 µs` p50) | — | **53,436 ops/s** (`26 µs` p50) | Bare PG leads on raw single-row OLTP |
| **OLTP write-only baseline** (100% writes, `c = 8`) | 2,384 ops/s (`2,228 µs` p50) | — | **8,518 ops/s** (`918 µs` p50) | PG leads on unguarded write-only throughput |

> **Honest scope:** RiffDB is engineered for multi-tenant SaaS workloads where transactions, invariants, search, vectors, analytics, and events live in one boundary. On bare single-row interactive or write-only OLTP without RiffDB's compiled command, idempotency, provenance, and projection envelope, native PostgreSQL is faster. Multi-node partitioned write placement and distributed cross-partition consensus remain outside the `0.3.x` series (see [Compatibility](https://docs.riffdb.com/compatibility.html) and [Multi-Node Release Qualification](https://docs.riffdb.com/operations/MULTI-NODE-QUALIFICATION.html)).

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

- **Single-replica standalone (no CRDs):** `release/helm/riffdb/` ([Helm Operations](https://docs.riffdb.com/operations/HELM-OPERATIONS.html))
- **Multi-database pools & 3-/5-voter HA Raft clusters:** first-party Rust [Kubernetes Operator](https://docs.riffdb.com/operations/KUBERNETES-OPERATOR.html) (`release/helm/riffdb-operator/`), managing `RiffDBCluster`, `RiffDBDatabase`, `RiffDBBackup`, `RiffDBScheduledBackup`, and `RiffDBRestore` with automated TLS & digest-key rotation, lossless rolling switchover upgrades, primary balancing, and S3-compatible off-cluster backups/PITR.

```bash
helm install riffdb-operator oci://ghcr.io/riffdb/riffdb/charts/riffdb-operator \
  --version 0.3.1 \
  --namespace riffdb-system \
  --create-namespace
```

### Documentation & Operations Directory

- **Language SDKs & MCP:** [Rust](https://docs.riffdb.com/sdks/RUST.html) · [TypeScript](https://docs.riffdb.com/getting-started/TYPESCRIPT-APPLICATIONS.html) · [Python](https://docs.riffdb.com/python-driver.html) · [Go](https://docs.riffdb.com/sdks/GO.html) · [MCP Agent Cookbook](https://docs.riffdb.com/mcp/agent-cookbook.html)
- **Operations:** [Installation](https://docs.riffdb.com/installation.html) · [Configuration](https://docs.riffdb.com/configuration.html) · [Production Systemd](https://docs.riffdb.com/operations/PRODUCTION-DEPLOYMENT.html) · [Kubernetes Operator](https://docs.riffdb.com/operations/KUBERNETES-OPERATOR.html) · [Helm Operations](https://docs.riffdb.com/operations/HELM-OPERATIONS.html) · [Cluster Administration](https://docs.riffdb.com/operations/CLUSTER-ADMINISTRATION.html) · [Multiple Databases](https://docs.riffdb.com/operations/MULTIPLE-DATABASES.html)
- **Reliability & Security:** [Backup & Restore](https://docs.riffdb.com/backup-restore.html) · [Upgrade & Removal](https://docs.riffdb.com/upgrade-removal.html) · [Security Posture](https://docs.riffdb.com/security.html) · [Compatibility](https://docs.riffdb.com/compatibility.html) · [Release Verification](https://docs.riffdb.com/release.html)

> **Operational note on destructive restore:** Offline destructive restore preserves `DatabaseId`, rotates the durable `history_incarnation` fence, and rewinds sequence allocators. Sequences from the destroyed suffix can later be reused; every locator, cursor, idempotency assumption, and authorization fact from that suffix must be discarded. Read [Backup and Restore](https://docs.riffdb.com/backup-restore.html) before operating it.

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
- **`riffdb-operator`** (`crates/riffdb-operator`) — first-party Rust Kubernetes Operator (`ghcr.io/riffdb/riffdb-operator:0.3.1`).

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

Release verification requires all three commands to pass from a clean checkout (see [Release Verification](https://docs.riffdb.com/release.html)):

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
