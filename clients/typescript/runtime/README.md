# RiffDB Typescript application package

RiffDB is a contract-first operational database. Application writes remain
compiled commands; this package never exposes SQL, raw transactions, numeric
compiler IDs, storage keys, or an authorization bypass.

## Install

```bash
npm install -g @riffdb/cli@0.3.1
npm install @riffdb/client@0.3.1
```

## Direct in-process TLS connection (`ADR-0454`, Node.js 24+)

On Node.js 24+, connect directly to `riffdbd` over verified TLS using the
in-process Rust N-API transport without deploying a `riffdb-driverd` sidecar
container:

```ts
import { BearerCredential, DriverApplicationTransport } from "@riffdb/client";
import { InventoryClient } from "./generated/typescript/client.js";

const transport = await DriverApplicationTransport.connectDirect({
  endpoint: "https://riffdbd.internal:7443",
  credential: BearerCredential.fromProtectedFile("/run/secrets/app.credential"),
  tlsTrustRoot: "/run/secrets/ca.pem",
  database: "default",
});

const db = new InventoryClient(transport);
try {
  // Invoke compiled commands and named queries directly over verified TLS.
} finally {
  await db.close();
}
```

Or select between `riffdb-driverd` (`RIFFDB_DRIVER_SOCKET`) and direct TLS
(`RIFFDB_ENDPOINT` + `RIFFDB_CREDENTIAL_FILE` + `RIFFDB_TLS_TRUST_ROOT`)
automatically from environment variables via
`DriverApplicationTransport.connectFromEnv()`. Role and lock-hash assertions
(`RIFFDB_ROLE`, `RIFFDB_ROLE_HASH`, `RIFFDB_MANIFEST_HASH`,
`RIFFDB_CATALOG_HASH`) require `riffdb-driverd` and fail closed with
`RDB-DRIVER-0002` on direct connections.

## Four-step application story

1. **schema** — Declare the selected generated client and author the symbolic schema and bounded named operations.

   ```bash
   riffdb init inventory --generator typescript
   ```
2. **install** — Compile, lock, and install through the exact change-review ceremony only when compiler-owned identity changes.

   ```bash
   riffdb push
   ```
3. **generate** — Materialize the selected typed client from the exact lock.

   ```bash
   riffdb generate
   ```
4. **query** — Invoke only generated named operations through the first-party runtime.

   ```bash
   npm start
   ```

The CLI requires an already running RiffDB service and an ordinary protected
application credential. Acknowledged commands are durable; an uncertain
response must be resolved with the same idempotency key.

## Version compatibility

This is a 0.3.x pre-1.0 package. It carries the exact durable-format statement
from `release/durable-format-manifest-v1.json`; downgrade is unsupported and a
breaking epoch requires symbolic export/reimport. Sealed and explicitly offline bundles retain vendored @riffdb/application, riffdb-application, riffdb.dev/application, and the source-contained Rust SDK.
