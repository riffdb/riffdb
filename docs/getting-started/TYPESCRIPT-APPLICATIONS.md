# TypeScript applications

RiffDB TypeScript applications require **Node.js 24+** (`"engines": { "node": ">=24" }`), generate strip-only-compatible TypeScript (no parameter properties, namespaces, or runtime enums — generated `client.ts` files run directly under stock `node` type stripping without `tsx` or a separate `tsc` emit step), and support two first-party Rust transport paths beneath the same generated client API (`ADR-0454`):

1. **In-process Rust N-API transport (recommended for single-container / serverless deployments):** `@riffdb/client` ships prebuilt platform N-API addons (`@riffdb/client-darwin-arm64`, `@riffdb/client-linux-arm64`, `@riffdb/client-linux-x64`) built directly over `riffdb-driver-host`. Set `RIFFDB_ENDPOINT`, `RIFFDB_CREDENTIAL_FILE` (or `RIFFDB_CREDENTIAL`), and `RIFFDB_TLS_TRUST_ROOT` (or call `DriverApplicationTransport.connectDirect(...)` with an opaque `BearerCredential`) — no `riffdb-driverd` sidecar container, shared socket volume, or `allowed_peer_uids` is required.
2. **Local `riffdb-driverd` Unix-socket transport (shared sidecar / privilege separation):** Set `RIFFDB_DRIVER_SOCKET` so the TypeScript process never holds remote credentials or TLS configuration and delegates over a local Unix socket:

```text
generated named operations
        |
        v
@riffdb/client (or vendored @riffdb/application in offline scaffolds)
        |
        +--> In-process Rust N-API addon (RIFFDB_ENDPOINT) -> verified TLS riffdbd
        |
        +--> Local Unix socket (RIFFDB_DRIVER_SOCKET) -> riffdb-driverd -> verified TLS riffdbd
```

Server-side application code can connect in one line using
`connectFromEnv` or `connect` on the generated contract client (which bakes in
`CONTRACT_LINEAGE`, `CONTRACT_VERSION`, and `CONTRACT_BUNDLE_HASH`), passing
either `DriverGeneratedApplicationTransport` or `DriverApplicationTransport`
directly. `connectFromEnv` automatically selects `riffdb-driverd` when
`<PREFIX>RIFFDB_DRIVER_SOCKET` is set, or the in-process Rust N-API transport
when `<PREFIX>RIFFDB_ENDPOINT` is set (and in socket mode automatically resolves
omitted identity hashes from `riffdb-driverd` when unambiguous and reconnects if
`riffdb-driverd` restarts):

```ts
import { DriverGeneratedApplicationTransport } from "@riffdb/client";
import { AgentAlphaClient } from "../generated/typescript/client.js";

const db = await AgentAlphaClient.connectFromEnv(
  DriverGeneratedApplicationTransport,
  { prefix: "AGENT_ALPHA_" }, // reads AGENT_ALPHA_RIFFDB_DRIVER_SOCKET (and optional ROLE/DATABASE)
);

const { created, page } = await (async () => {
  try {
    const created = await db.createItem({
      item_id: itemId,
      title,
    });
    const page = await db.itemPage({ item_id: itemId });
    return { created, page };
  } finally {
    await db.close();
  }
})();
```

Call `close()` when the transport is no longer needed. With the driver
transport, this releases the underlying Unix socket connections. If a contract
operation already owns the name `close`, use the generated `closeTransport`
method. The generator appends underscores if that name is also taken.

Decoded query rows and command outcomes include non-enumerable `toJSON()`
methods so `JSON.stringify(page.value)` works out of the box: timestamps
serialize as ISO-8601 strings (and provide `.toISOString()` and `.toDate()`),
`revision` fields (`bigint`) serialize as decimal strings, exact decimals
serialize as decimal strings, and `u64`/`i64` fields within safe integer range
serialize as JSON numbers (or decimal strings outside `Number.MAX_SAFE_INTEGER`).
Timestamp inputs accept `Date`, ISO-8601 `string`, or `{ seconds, nanos }`, and
generated `u64`/`i64` fields are typed as `bigint` (with the runtime also
normalizing safe integer `number` or decimal `string` values where accepted).
A `uuid` input or result is any 128-bit value as lowercase 8-4-4-4-12 text,
including the nil UUID; uppercase, braced, and unhyphenated text is refused
before sending (see [Values and Identifiers](../reference/VALUES.md)).

The generated request carries the exact contract/module/plan identities and
compiler-owned schemas. The runtime rejects a response before returning it if
its identity, cardinality, outcome, symbolic fields, wire field identities, or
value types differ.

For a named page fully proven by an explicit covering index, the generated
request negotiates driver V2 compact carriage. Its operation-specific decoder
checks the exact compiler-owned entity and field order, then constructs typed
rows directly from bounded positional values. Application code cannot select
the index, schema, or ordinal and receives the same result type when a legacy
named-record response is used.

Exact decimals and money never pass through a JavaScript `number`. Use the
first-party constructors instead of manually encoding coefficient bytes:

```ts
import { exactDecimal, exactMoney } from "@riffdb/client";

const unitPrice = exactMoney("USD", "25.00");       // money<USD>
const taxRate = exactDecimal("0.0825", 8, 4);       // decimal<8,4>
```

## Connecting multiple applications in one process

When one Node.js process talks to **multiple RiffDB applications** (for
example, sharing one `riffdb-driverd` Unix socket across two database aliases,
or connecting two distinct applications with separate credentials), pass an
explicit `env` map to `connectFromEnv` instead of mutating `process.env`. Each
generated client still injects its own compiled `CONTRACT_DRIVER_IDENTITY`
automatically:

```ts
const todos = await TodoAppClient.connectFromEnv(
  DriverGeneratedApplicationTransport,
  { env: todosEnv },
);
const billing = await BillingAppClient.connectFromEnv(
  DriverGeneratedApplicationTransport,
  { env: billingEnv },
);
```

The constructors reject exponents, excess scale or precision, invalid
currencies, and floating-point inputs. The current CLI preserves the compiled
precision in tagged results. Generated decoding also restores it from the
exact result schema when a compatible older tagged value omits the redundant
field, while still rejecting a conflicting precision, scale, or currency.

For commands declaring three-state `patch<T>` inputs (`ADR-0453`, `ADR-0455`), `@riffdb/client`
exports the closed `Patch<T>` union along with `patchKeep()`, `patchClear()`,
`patchSet(value)`, and `patchFromNullableInput(value)` (`undefined -> keep`,
`null -> clear`, present value `-> set`) so preserving, clearing, and replacing
a nullable field are distinct compile-time states that map cleanly from HTTP
`PATCH` payloads (see
[Preserve, replace, and clear nullable fields in one atomic command](../contracts/COMMAND-INVARIANT-COOKBOOK.md#preserve-replace-and-clear-nullable-fields-in-one-atomic-command)):

```ts
import { patchFromNullableInput } from "@riffdb/client";

// HTTP PATCH /todos/:id body: { title?: string, dueAt?: string | null, expectedRevision: number }
// - omitted dueAt (undefined) -> patchKeep()  (preserve stored due_at)
// - explicit dueAt: null      -> patchClear() (clear due_at to null atomically)
// - explicit dueAt: ISO text  -> patchSet(..) (replace due_at atomically)
const updated = await todos.updateTodo({
  org_id: orgId,
  todo_id: todoId,
  expected_revision: BigInt(body.expectedRevision),
  title: body.title,
  due_at: patchFromNullableInput(body.dueAt),
});
```

Generated clients are valid under standard strict TypeScript projects with
both `noUnusedLocals` and `noUnusedParameters` enabled. Compact-carriage decoder
helpers are emitted by reachability from the compiled result layouts: a client
contains only the string, integer, timestamp, and shared payload helpers its
generated decoders actually call. Do not copy unused decoder support into the
generated file or disable an unused-symbol check to accommodate generated
output.

Generated command batch methods accept `concurrency` from 1 through 384 and at
most 4,096 inputs. They use a bounded worker pool over ordinary generated
commands; every item keeps its own identity and result, and the collection is
not atomic.

In Unix-socket mode, the protected application-role credential belongs only to
`riffdb-driverd`, and the TypeScript process receives only a private socket path
and public exact-handshake identity. In direct in-process N-API mode
(`DriverApplicationTransport.connectDirect` or `RIFFDB_ENDPOINT`), credentials
are held inside opaque Rust-owned `BearerCredential` handles whose `toString()`,
`toJSON()`, and `util.inspect()` always redact to `BearerCredential([REDACTED])`,
while TLS verification, retries, and uncertainty recovery still execute
exclusively in first-party Rust (`riffdb-driver-host`). Direct connections verify
`database`, `contractLineage`, `contractVersion`, `contractBundleHash`, and
`remoteIdentityHash` against authoritative server metadata returned by `riffdbd`;
lock- and role-pinned identity assertions — `role` (`RIFFDB_ROLE`),
`roleDefinitionHash` (`RIFFDB_ROLE_HASH`), `applicationManifestHash`
(`RIFFDB_MANIFEST_HASH`), and `operationCatalogHash` (`RIFFDB_CATALOG_HASH`) —
require `riffdb-driverd` and fail closed with `RDB-DRIVER-0002` on direct
connections even when `RIFFDB_ROLE` names the credential's actual role. When
migrating an existing deployment from `riffdb-driverd` to direct TLS, unset
`RIFFDB_ROLE` and those lock-hash environment variables (or stay on
`riffdb-driverd` when role/lock identity pinning is required). Do not expose a
driver socket, bearer credential, or generated server client to browser
JavaScript. `CliApplicationTransport` remains a compatibility/debug adapter; new
generated repositories use the retained host or in-process N-API path.

`AbortSignal` is accepted by generated reactive client methods — event streams
via `ReactiveConsumerOptions` (`{ signal }`), contextual subscriptions via the
positional `signal` parameter on `next<Subscription>(parameters, consumerName,
maximumWaitMs?, signal?)`, and live-query watches via the positional `signal`
parameter on `watch<Query>(parameters, cursor?, signal?)` — as well as
lower-level transport methods (`DriverApplicationTransport.invoke`,
`DriverApplicationTransport.batch`,
`DriverGeneratedApplicationTransport.executeNamedQuery`, and
`DriverGeneratedApplicationTransport.executeCommand`). Ordinary generated
contract client query (`QueryOptions`: `cursor`, `readAfterCommit`,
`consistency`, `maximumAttempts`), command (`client.putEvent(input)`), and batch
(`CommandBatchOptions`: `concurrency`, `checkpoint`, `onProgress`) convenience
methods do not take an `AbortSignal`; cancel in-flight work on those methods via
`client.close()` or `transport.shutdown()`, which stops queued batch admission,
cancels active items on both the native N-API and `riffdb-driverd` Unix-socket
transports, and preserves `RDB-UNCERTAIN-0101` uncertainty for already-dispatched
writes. Stream batch, in-flight, lease, wait, and negative-acknowledgement delay
bounds are transmitted exactly rather than being advisory client values. Async
iterators retain cursors and stop on typed terminal results. Call `shutdown()`
during server drain.

## JSON serialization and web framework responses

Both decoded payloads (`result.value`, `result.outcome`, and individual decoded
rows) and complete result envelopes (`result` returned by `executeNamedQuery`
and `executeCommand`) carry non-enumerable `toJSON()` methods attached by
`@riffdb/client`:

| Expression | Behavior |
|---|---|
| `JSON.stringify(result.value)` | Works directly (timestamps -> ISO-8601, `revision` -> decimal string, exact decimals -> decimal string, safe `i64`/`u64` -> number) |
| `JSON.stringify(result.outcome)` | Works directly for command outcomes |
| `JSON.stringify(result.value.todo)` | Works directly for individual decoded records |
| `JSON.stringify(result)` | Works directly; envelope `applicationHead` and `commitSequence` (`bigint`) serialize as decimal strings |
| `JSON.stringify({ ...result.value.todo })` | **Throws `TypeError`** if the record contains any `bigint` field (`revision`, `i64`, `u64`) |

> [!IMPORTANT]
> **Why object spreading breaks `JSON.stringify`:**
> JavaScript object spread (`{ ...todo }`) copies only **own enumerable
> properties** and drops the non-enumerable `toJSON()` method. If you need to
> merge extra fields into a decoded record before serializing, convert it first
> with `toJsonValue` from `@riffdb/client` rather than spreading raw
> `bigint` fields directly.

```ts
import { toJsonValue } from "@riffdb/client";

// Next.js App Router (NextResponse.json) or Express (res.json):
// 1. Pass decoded payloads or complete envelopes directly:
//    return NextResponse.json(page.value);           // or res.json(page.value)
//    return NextResponse.json(page);                 // includes applicationHead as decimal string
//
// 2. When adding extra fields to a decoded record, normalize via toJsonValue
//    instead of spreading raw bigint fields:
//    const payload = { ...(toJsonValue(todo) as Record<string, unknown>), source: "api" };
//    return NextResponse.json(payload);              // or res.json(payload)
```

## Generated offline web repository

`riffdb new my-app --language typescript` emits a complete server-side HTTP
starter:

```text
package.json
package-lock.json
tsconfig.json
vendor/riffdb-application/
node_modules/              # materialized by the sealed installation
generated/typescript/client.ts
src/main.ts
```

The sealed installation copies its exact TypeScript 7 compiler, Node type
definitions, and vendored `@riffdb/application` product runtime into
`vendor/riffdb-application/` (offline scaffolds import `@riffdb/application`
rather than `@riffdb/client` so no registry access or manual package edit is
required):

```text
npm_config_offline=true npm run check
npm_config_offline=true npm run build
npm start -- <socket> <manifest-hash> <catalog-hash> <database> <role> \
  <role-hash> <remote-identity-hash> <lineage> <version> <bundle-hash>
```

The starter serves `/item`, executes one generated idempotent command, performs
one generated page-shaped read with the returned read-after-commit fence, and
returns only the typed observation. Browser code never receives the credential.

For the canonical local loop, run `riffdb dev --seed --run`. RiffDB starts a
verified loopback-TLS daemon and the first-party `riffdb-driverd`, provisions
the exact application role, and supplies the starter only the protected socket
plus its public handshake identity. The sealed release bundle carries a static
development-only loopback certificate and key for this workflow; they are not
production credentials and the daemon never binds them to a non-loopback
address. Remote and production deployments must supply their own TLS identity
through the documented driver-host configuration.

The command stays in the foreground for a web application. Once it prints
`riffdb-app-ready-v1<TAB>PORT`, leave that terminal running and exercise the
generated route from another terminal:

```text
curl http://127.0.0.1:PORT/item
```

The ready marker is an invitation to send requests, not command completion.
Interrupting the foreground command closes the application, scoped driver, and
development daemon together.

Application Source V4 additionally generates typed event async iterators, live
query update unions, a framework-neutral live store, and an application-server
SSE relay. The relay retains the RiffDB credential server-side and requires an
application-owned authorization callback. See [Reactive Application
Clients](../reactive/CLIENTS.md).
