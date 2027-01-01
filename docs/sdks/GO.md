# Go applications

RiffDB Go applications use a generated, typed facade over one retained local
session to `riffdb-driverd`:

```text
generated Go operations
        |
        v
riffdb.dev/application
        |
        v
private Unix socket
        |
        v
riffdb-driverd -> verified remote RiffDB
```

The Go process never receives the remote endpoint, TLS configuration, or
capability credential. The Rust host owns connection pooling, authentication,
retries, uncertainty resolution, read-after-commit behavior, reactive cursor
resumption, and overload. The Go runtime owns only bounded local framing,
language values, context cancellation, and typed facade assembly.

Create an offline-buildable starter with:

```bash
riffdb new orders --language go
cd orders
GOPROXY=off go test ./...
```

The generated repository contains:

```text
go.mod
main.go
generated/go/client.go
third_party/riffdb-application/
riffdb.application.json
riffdb.application.lock.json
```

`generated/go/client.go` contains exact operation and schema identities,
typed query parameters/results, closed command outcomes, per-item batch
results, exact decimals/money, reactive iterators, lease operations, and live
query cursors. It builds for every combination of contract features: for
example, an application with vector inspection and no event stream or live
query compiles, because the shared decoding helpers are always emitted. `context.Context` cancellation propagates to the Rust host; a
cancelled command is never reported as failed when its outcome is uncertain.
After sending cancellation, the Go runtime gives the local driver up to one
second to return the operation's result. If the driver stays silent, the call
releases its pending slot and returns `RDB-UNCERTAIN-0101` with same-key recovery.

Eligible covering named queries use the negotiated driver V2 compact result.
The generated method validates its exact compiler-owned positional layout and
constructs the same typed result directly, without a per-row map or exposed
ordinal. The runtime retains legacy named-record decoding for compatible
servers and rejects malformed or mixed response shapes.

For a named query with `Cursor?`, pass the returned cursor through the same
generated parameter on the next call; leaving it nil requests the first page.
An exact `Cursor` remains a required `string`. The generated method moves that
opaque value into `QueryOptions.Cursor` and never includes it in the symbolic
input. Do not also set the low-level option: the generated method rejects the
collision locally. It makes one bounded request and does not walk pages to
implement count, offset, filtering, or sorting.

The starter connects with the driver socket plus the host's public handshake
identity. Those hashes are substitution checks, not authority. Do not put a
credential, remote endpoint, raw method name, numeric compiler ID, field mask,
or Protobuf value in Go application code. Generated clients bake in
`ContractLineage`, `ContractVersion`, and `ContractBundleHash` and provide
one-line `Connect(ctx, socketPath, role, database...)` and
`ConnectFromEnv(ctx, prefix...)` constructors (reading `<PREFIX>RIFFDB_DRIVER_SOCKET`
and optional `<PREFIX>RIFFDB_ROLE` and `<PREFIX>RIFFDB_DATABASE`), automatically
reconnect and verify the handshake before sending requests if `riffdb-driverd`
restarts on the Unix socket,
automatically generate an `IdempotencyKey` per command invocation when omitted
from the input struct, track causal read-your-writes watermarks by default on
each client handle (`CausalSession()`), expose `riffdb.Patch[T]`
(`PatchKeep[T]()`, `PatchClear[T]()`, `PatchSet(v)`, with the zero value acting
as `keep` and fail-closed `json.Marshal` / `json.Unmarshal` support) for
three-state `patch<T>` command inputs (`ADR-0453`, `ADR-0455`), and expose
`riffdb.Instant.Time()`, `riffdb.InstantFromTime(t)`, and `json.Marshal` /
`json.Unmarshal` support on `riffdb.Instant`, `riffdb.ExactDecimal`, and
`riffdb.ExactMoney`.

A compiled saga generates `Start<Saga>(ctx, input, wait *time.Duration)`,
returning `riffdb.SagaStartResult`, and `Get<Saga>`, `Await<Saga>(ctx, sagaID,
wait)`, `Cancel<Saga>` and `Resume<Saga>`, returning `*riffdb.SagaInstanceView`.
A nil view means no visible instance has the identity. A wait above
`riffdb.MaxSagaWait` (30 seconds) is refused before anything is sent, cancel
takes only the saga identity, and `Status` and `Disposition` are closed
`riffdb.SagaStatus` and `riffdb.SagaDisposition` values. `ContractVersion` and
`PlanHash` report the version and saga plan the instance was started under,
which can be older than the facade's own after a newer version is activated.
`Start<Saga>` returns an error when the view names another version or saga
plan than the client's `ContractVersion` and `<Saga>SagaPlanHash`. See
[Invoking, awaiting, cancelling, and resuming sagas](../contracts/WORKFLOWS.md#invoking-awaiting-cancelling-and-resuming-sagas).

For a repository created with `riffdb init --generator go`, author `main.go`
against the generated client and `riffdb.dev/application`, then run the whole
local stack with:

```bash
riffdb dev --seed --run
```

The development workflow starts `riffdb-driverd` and passes the private socket
plus the exact compiler-owned handshake identity as the program's ten positional
arguments. Their order is a closed development-runner ABI:

```text
SOCKET MANIFEST_HASH CATALOG_HASH DATABASE ROLE ROLE_HASH REMOTE_HASH LINEAGE VERSION BUNDLE_HASH
```

`VERSION` is the ninth value after the program name. The generated
`riffdb new --language go` starter demonstrates the complete checked decoding;
copy that connection prelude when authoring an application from `riffdb init`.
Do not guess or reorder the values, and do not derive, persist, or replace them.
They are substitution evidence used only to open the generated application
session. The workflow supports `go.mod` as a first-class runner manifest and
runs with the caller's selected offline module source.

A V7 Go-only application does not declare or retain an MCP artifact. Before
starting the driver, the development workflow derives its operation catalog
once from the exact application source and V8 lock in a private temporary
directory. The catalog remains compiler-checked and role-bounded; it is not a
hidden generated application surface and disappears when the workflow exits.

A Go library module can keep its executable in one dedicated package:

```bash
riffdb dev --seed --run --go-runner-package cmd/server
```

For a detected Go repository, the default remains `.`; omitting the option does
not classify a TypeScript, Rust, or Python repository as Go. The option accepts only one canonical,
repository-relative directory inside the root module and requires that package
to declare `package main`. Absolute paths, parent traversal, symlink escapes,
nested modules, non-main packages, and flag-like executable selection fail
before the driver starts or credentials exist. RiffDB invokes `go run` directly
with the checked package and prints it in the bounded runner summary. This is
development process configuration only: it changes no contract, query module,
role, application lock, plan, or production identity.

Current limitation: the Go/driver-host path is Linux and Apple Silicon macOS in 0.3.x. The Go
runtime has no pure-Go remote fallback.
