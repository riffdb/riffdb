# Database-Shaped Project Workflow

Use the project verbs when RiffDB is one data dependency inside an existing
Rust, Go, TypeScript, or Python project. These commands do not create or own the
application's source tree, package manifest, web framework, identity system, or
process lifecycle.

The older `riffdb application ...` interface remains available for
self-contained application packages. Project verbs are an additive orchestration
layer over the same compiler, lock, authorization, deployment, and migration
paths. For choosing which workflow to move first from an existing PostgreSQL
application—without dual writes or rewriting your identity layer—see
[Brownfield Incremental Adoption in the PostgreSQL Comparison](../tutorials/POSTGRESQL-COMPARISON.md#brownfield-incremental-adoption-running-riffdb-beside-an-existing-postgresql-saas).

## Which deployment command should I use?

For everyday local development, converge around three top-level commands:

| Workflow | Command | When to use |
|---|---|---|
| **Check & regenerate** | `riffdb check` (or `riffdb check --locked` in CI) | Compiles contract, queries, reactive modules, and roles; refreshes `riffdb.application.lock.json` and generated SDK bindings in one step (pass `--source-only` to check without writing files, or `--locked` to enforce exact lock parity in CI). |
| **Local development** | `riffdb dev` (or `riffdb dev --seed --run`) | Zero-setup local development. Boots an ephemeral `riffdbd` and `riffdb-driverd` on loopback, deploys your contract and queries, provisions your application role, and exports connection variables. Inspect a running session with `riffdb dev status` or `riffdb dev inspect`. |
| **Project schema push** | `riffdb push` (or `riffdb push --generate`) | Interactive or CI schema updates from a project directory containing `riffdb.toml` against a running database using an operator credential. Compiles, checks lock compatibility, and deploys contracts and query modules without minting a new role credential. |
| **Turnkey deployment & role provisioning** | `riffdb application deploy <manifest> --provision-role <ROLE>` | Production, Docker Compose, or multi-service environments where you want to deploy a locked application, bind its least-privilege role, mint or rotate its role credential (`--replace-role-credential`), and emit ready-to-run `driverd.toml` and `driver.env` files into an external runtime directory (`--deployment-dir`). |

### Externalizing deployment state and driver-host configuration

By default, `riffdb application deploy` records deployment state and minted role
credentials under `<app>/.riffdb/deployments/<database>/`. When deploying shared
or read-only application checkouts (or mounting credentials into containers),
pass `--deployment-dir` (or set `RIFFDB_DEPLOYMENT_DIR`) so no credentials or
state files are written inside your source checkout:

```bash
riffdb \
  --config /path/to/operator-client.toml \
  --database my-app \
  application deploy /path/to/app/riffdb.application.json \
  --lock /path/to/app/riffdb.application.lock.json \
  --deployment-dir /path/to/runtime/deployments \
  --provision-role MyAppRole \
  --lifetime-seconds 2592000 \
  --replace-role-credential \
  --credential-output /path/to/runtime/creds/my-app.credential \
  --driver-config-output /path/to/runtime/driver/my-app-driverd.toml \
  --driver-env-output /path/to/runtime/driver/my-app-driver.env \
  --driver-socket /path/to/runtime/driver/my-app.sock
```

- `--deployment-dir <DIR>` specifies the base deployments directory and stores
  `deployment-state.json`, `client.toml`, `mcp.toml`, `operation-catalog.json`,
  `driverd.toml`, and `driver.env` under `<DIR>/<database>/` (mode `0700`
  directories, mode `0600` files) instead of
  `<app>/.riffdb/deployments/<database>/`. The parent directory of `<DIR>` must
  already exist as a non-symlink directory; the CLI creates `<DIR>` and
  `<DIR>/<database>` automatically (do not append `/<database>` to
  `--deployment-dir`).
- `--replace-role-credential` (alias `--replace-expired-credential`) mints a
  fresh capability token on rerun even when the existing credential has not yet
  expired, and atomically replaces the credential file on disk. Running
  `riffdb-driverd` instances automatically detect the rotated file and reload
  the bearer token live without restarting or dropping active socket sessions.
- `--driver-config-output` and `--driver-env-output` write the complete
  `riffdb-driverd` TOML configuration and `RIFFDB_*` handshake environment
  variables directly to your chosen runtime paths.

## Initialize an existing project

From the project root:

```bash
riffdb init inventory --generator rust --generator typescript
```

To also scaffold a ready-to-compile starter `Item` entity, `CreateItem`
command, `ItemPage` query, and `<PascalName>Application` role so `riffdb generate`
and `riffdb dev` work immediately without manual authoring:

```bash
riffdb init inventory --generator rust --generator typescript --starter
```

Without `--starter`, initialization creates only:

- `riffdb.toml`, containing client selection and project settings;
- `riffdb.application.json`, the symbolic application source; and
- `riffdb/contract.riff`, a domain-empty version-1 contract.

It creates no application code, package manifest, credential, lock, generated
binding, entity, command, query, or role. The application source retains one
zero-query structural module so subsequent generation has a stable exact module
identity; it grants no authority and exposes no operation. Passing `--starter`
adds `riffdb/queries/item_page.riffq` and populates `riffdb/contract.riff` and
`riffdb.application.json` with the starter `Item` schema and role while still
never touching application source files or package manifests.

Initialization is idempotent when every target byte is already exact. It
preflights the complete bounded file set and refuses before writing if any
existing target differs or is unsafe.

The generated configuration has this closed shape:

```toml
[client]
endpoint = "http://127.0.0.1:7443"
database = "default"

[project]
schema = "riffdb.application.json"
generators = ["rust", "typescript"]
```

`schema` is relative to the configuration file's directory. Generator names
are limited to `rust`, `go`, `typescript`, `python`, and `mcp`; the list must contain
one through five unique values. `riffdb init` writes Application Source V7 and
declares exactly this selected set, so a Go-only initialization has only a Go
generation path and an MCP-only initialization has only an MCP catalog path.
Project commands discover `riffdb.toml` in the
current directory unless `--config` or `RIFFDB_CONFIG` selects another file.
General client flags and environment values retain their documented fieldwise
precedence.

## Author and push

Edit the contract and application source using the [Contract Authoring
Reference](../contracts/AUTHORING.md), [Application Source and Exact
Lock](APPLICATION-MANIFEST.md), and [RiffQL Language](../riffql/LANGUAGE.md).
Add an explicit application role before expecting application credentials or
MCP tools; an empty project deliberately has none.

With the intended database running and an ordinary authorized capability
credential selected:

```bash
riffdb push
```

`push` composes symbolic checking, parent-aware lock compilation, exact local
publication, and the existing resumable application deployment path.

- A fresh project needs no acceptance because there is no previous identity to
  compare.
- A no-op exact push needs no acceptance and safely resumes deployment.
- A changed compiler-owned lock stops before any local or remote mutation and
  reports the proposed lower-hex lock hash. After review, accept exactly that
  proposal:

```bash
riffdb push --accept-lock <proposed-lock-hash>
riffdb push --generate
```

A different or malformed value fails closed. Passing `--generate` refreshes the
configured generated SDK bindings in the same step after deployment. Contract
changes classified as requiring migration are never applied implicitly by bare
`push`; pass `--migrate` (`riffdb push --migrate --accept-lock <proposed-lock-hash>`)
to execute the online catch-up migration through cutover and deploy updated
query modules, reactive modules, and role bindings in a single command, or run
`riffdb migrate plan` first to inspect the staged steps.

## Generate configured SDKs

```bash
riffdb generate
```

`riffdb generate` works completely offline after `riffdb init` or local
`.riff`/`.riffq` edits: when `riffdb.application.lock.json` is absent or stale,
`riffdb generate` compiles and refreshes the local lock and materializes the
configured SDK bindings without requiring a running server. During local
prototyping, `riffdb dev --reset` safely wipes `<project_root>/.riffdb/dev` and
regenerates all declared SDK surfaces in a polyglot repository.

For Application Source V7, the exact lock binds deterministic artifacts for
exactly the declared SDK and MCP surfaces. `riffdb.toml` selects which of those
declared artifacts are materialized in this checkout; selecting an undeclared
target fails with a typed identity/configuration refusal. The exact manifest,
contract bundle, reactive modules, and migration artifacts remain mandatory
under their owning formats and are not optional SDK surfaces. An already-present
unselected declared surface must remain exact, so local selection cannot hide
stale generated code.

`generate` writes only selected declared targets and never deletes an
unselected or undeclared file. Changing only `generators` within the declared
set neither changes database state nor requires push acceptance. Adding or
removing a source declaration changes exact identity and follows the normal
review and push-acceptance ceremony.

## Observe local and installed identity

```bash
riffdb status
riffdb diff
```

Both commands are read-only locally and remotely. They verify the selected
local materialization and compare its exact contract and structural query-module
identity with one authenticated catalog observation from the configured
database. Results distinguish `not_installed`, `exact`, and `different` and
contain bounded symbolic names and lower-hex identities, never schema source or
credentials.

## Run and control an online migration

Project wrappers execute online catch-up migrations by default while live reads
and writes remain open:

```bash
riffdb migrate plan
riffdb migrate check --operation-id <uuid-v7>
riffdb migrate up
riffdb migrate status
```

`plan` is local and read-only. `check` is a read-only server preflight. `up`
runs the online four-phase migration through cutover by default (`--detach`
starts in the background; `--offline` explicitly selects the drained offline
path). Before cutover, operators with `MigrateContract` authority may run
`riffdb migrate pause`, `riffdb migrate resume`, or `riffdb migrate abort`, and
`riffdb migrate status` (`migration operation`) observes bounded progress and
terminal receipts across restarts. A cutover holds writes for at most 3 s
before it commits to the swap; an attempt that cannot reach that point in
time ends without failing a write and is retried after a backoff. If ten
attempts in a row end this way, the migration pauses by itself: `status`
shows `PAUSED` with `proposal_attempts` and the last cause in
`last_withdrawal`, and `riffdb migrate resume` tries again with a new count.
See [Contract Migrations](../contracts/MIGRATIONS.md) for the online catch-up,
cutover holds, multi-version serving window, and compatibility model.

## Operational requirements

Remote project verbs expect a running RiffDB service and an already provisioned
ordinary capability credential for authenticated project operations. Run
`riffdb agent init` to install the generated repository skill, managed AGENTS
section, and project MCP entry; the command deliberately does not provision or
embed that credential. Public ecosystem package placement is documented in
[Package Installation](PACKAGE-INSTALLATION.md).
