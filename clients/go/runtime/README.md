# RiffDB Go application package

RiffDB is a contract-first operational database. Application writes remain
compiled commands; this package never exposes SQL, raw transactions, numeric
compiler IDs, storage keys, or an authorization bypass.

## Install

```bash
verified RiffDB binary installer
GONOSUMDB=riffdb.dev/application GOPROXY=file:///path/to/dist/go-proxy,off go get riffdb.dev/application@v0.3.1
```

## Four-step application story

1. **schema** — Declare the selected generated client and author the symbolic schema and bounded named operations.

   ```bash
   riffdb init inventory --generator go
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
   go run .
   ```

The CLI requires an already running RiffDB service and an ordinary protected
application credential. Acknowledged commands are durable; an uncertain
response must be resolved with the same idempotency key.

## Version compatibility

This is a 0.3.x pre-1.0 package. It carries the exact durable-format statement
from `release/durable-format-manifest-v1.json`; downgrade is unsupported and a
breaking epoch requires symbolic export/reimport. Sealed and explicitly offline bundles retain vendored @riffdb/application, riffdb-application, riffdb.dev/application, and the source-contained Rust SDK.
