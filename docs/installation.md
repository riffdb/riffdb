# Installation

RiffDB ships four self-contained binaries in its prebuilt server release
archives for Linux x86-64 (`x86_64-unknown-linux-gnu`) and Apple Silicon macOS
(`aarch64-apple-darwin`):

- **`riffdb`** — project initialization, contract compiler, SDK code generator,
  local `riffdb dev` supervisor, and administrative CLI.
- **`riffdbd`** — the authoritative database server and optional hosted MCP
  endpoint.
- **`riffdb-driverd`** — local first-party Rust driver host backing the
  TypeScript and Go SDKs.
- **`riffdb-mcp`** — the stdio Model Context Protocol bridge for AI agents.

Linux ARM64 (`aarch64-unknown-linux-gnu`) servers are distributed via the
multi-arch container image (`ghcr.io/riffdb/riffdb:0.3.1`, **Option 2**) or
built from source, while Linux ARM64 CLI and driver packages ship in
`riffdb-driver-distribution-0.3.1-aarch64-unknown-linux-gnu.tar.gz` and through
the language package registries.

For application-language driver packages (`@riffdb/client`,
`riffdb-application`, `riffdb.dev/application`, `riffdb-client-rust`), see
[Driver and CLI Packages](getting-started/PACKAGE-INSTALLATION.md). For
machine-wide systemd deployments, multi-database administration, and manual key
provisioning, see
[Production Systemd Deployment and Administration](operations/PRODUCTION-DEPLOYMENT.md).

## Option 1: Install From a Prebuilt Release Archive (Fastest)

Download the release archive for your platform (`x86_64-unknown-linux-gnu` or
`aarch64-apple-darwin`) together with the combined `SHA256SUMS` file (and
optionally `SHA256SUMS.sig` and `riffdb-release-allowed-signers` for signature
verification; see [Release Verification](release.md)). Verify the archive
checksum against `SHA256SUMS`, verify the inner bundle checksums, and place the
binaries on your `PATH`:

```bash
# Linux: replace `shasum -a 256` with `sha256sum` if preferred
grep "riffdb-0.3.1-<target>.tar.gz$" SHA256SUMS | shasum -a 256 -c -
tar -xzf riffdb-0.3.1-<target>.tar.gz
cd riffdb-0.3.1-<target>
shasum -a 256 -c SHA256SUMS

mkdir -p "$HOME/.local/bin"
install -m 0755 bin/riffdb bin/riffdbd bin/riffdb-driverd bin/riffdb-mcp "$HOME/.local/bin/"
export PATH="$HOME/.local/bin:$PATH"
```

Verify the installed binaries:

```bash
riffdb --version
```

With `riffdb` and `riffdbd` in `$HOME/.local/bin`, you can immediately run
`riffdb init --starter`, `riffdb generate`, and `riffdb dev` in any project
without configuring systemd or provisioning digest keys manually. Note that the
server release archive does not bundle the offline `riffdb-application` Python
wheel used by `riffdb new --language python`; for Python `riffdb new` scaffolds,
either install via `riffdb-driver-distribution-0.3.1-<target>.tar.gz`
(`install/riffdb-install`), set `RIFFDB_APPLICATION_WHEEL`, or use
`riffdb init <name> --generator python --starter` with `pip install riffdb==0.3.1`.

## Option 2: Run With Docker (Persistent Container Pilot)

> [!TIP]
> **First time evaluating RiffDB locally?** Use the native `riffdb` + `riffdbd`
> binaries from **Option 1** and run `riffdb dev`. It automatically provisions
> an isolated ephemeral database, digest keys, and role credentials in
> `.riffdb/dev/` with zero container volume setup.

The release container image (`ghcr.io/riffdb/riffdb:0.3.1`, defined in
`release/container/Dockerfile`) runs as non-root user `65532:65532` and packages
`/usr/local/bin/riffdb`, `/usr/local/bin/riffdbd`,
`/usr/local/bin/riffdb-driverd`, and `/usr/local/bin/copy-protected`
(intentionally omitting `openssl` and `curl`).
By default it executes `riffdbd --config /etc/riffdb/riffdbd.toml`. Because
`riffdbd` fails closed when configuration, mode-`0600` digest keys, or TLS
certificates are absent, mounting an empty `/etc/riffdb` directory will exit
immediately.

To start a persistent local container pilot with verified direct TLS,
auto-provisioned X.509 certificates (`riffdb tls issue`), and durable host
directories (commands below run on the host shell using the installed `riffdb`
CLI and POSIX `od /dev/urandom`, or inside a `ghcr.io/riffdb/riffdb:0.3.1`
init container):

```bash
export RIFFDB_PILOT_DIR="$HOME/.local/share/riffdb-container-pilot"
mkdir -p "$RIFFDB_PILOT_DIR"/{cfg,secrets,data,backups}

# 1. Generate mode-0600 capability and idempotency HMAC digest keys (no openssl required)
hex32() { od -An -tx1 -N32 /dev/urandom | tr -d ' \n'; }
printf 'riffdb-capability-digest-keys-v1\n1:%s\n' "$(hex32)" \
  > "$RIFFDB_PILOT_DIR/secrets/capability.keys"
printf 'riffdb-idempotency-digest-keys-v1\n1:%s\n' "$(hex32)" \
  > "$RIFFDB_PILOT_DIR/secrets/idempotency.keys"
chmod 0600 "$RIFFDB_PILOT_DIR/secrets/capability.keys" \
  "$RIFFDB_PILOT_DIR/secrets/idempotency.keys"

# 2. Issue a local Root CA and server TLS certificate for 127.0.0.1 / localhost / riffdbd
riffdb tls issue \
  --out-dir "$RIFFDB_PILOT_DIR/secrets/tls" \
  --san-dns localhost \
  --san-dns riffdbd \
  --san-ip 127.0.0.1

# 3. Write /etc/riffdb/riffdbd.toml
cat > "$RIFFDB_PILOT_DIR/cfg/riffdbd.toml" <<'EOF'
[server]
database = "/var/lib/riffdb/data/riffdb.redb"
environment = "container-pilot"
audience = "riffdb-container-application"
capability_keys = "/run/secrets/capability.keys"
idempotency_keys = "/run/secrets/idempotency.keys"

[server.application_listener]
mode = "direct_tls"
listen = "0.0.0.0:7443"
public_endpoint = "https://127.0.0.1:7443"
certificate_chain = "/run/secrets/tls/server.pem"
private_key = "/run/secrets/tls/server.key"

[maintenance]
backup_root = "/var/lib/riffdb/backups"
projections_root = "/var/lib/riffdb/data/projections"
EOF

# 4. Start the container with read-only config/secrets and writable data/backups.
# The image runs as UID/GID 65532:65532, so the container user must be able to
# read the mode-0600 digest keys and write to data/ and backups/:
#
#   Rootless Podman (maps your host UID/GID to 65532:65532 inside the container):
podman run -d --name riffdb-pilot \
  --userns=keep-id:uid=65532,gid=65532 \
  -p 127.0.0.1:7443:7443 \
  -v "$RIFFDB_PILOT_DIR/cfg/riffdbd.toml:/etc/riffdb/riffdbd.toml:ro" \
  -v "$RIFFDB_PILOT_DIR/secrets:/run/secrets:ro" \
  -v "$RIFFDB_PILOT_DIR/data:/var/lib/riffdb/data" \
  -v "$RIFFDB_PILOT_DIR/backups:/var/lib/riffdb/backups" \
  ghcr.io/riffdb/riffdb:0.3.1

#   Docker (either run as your host UID/GID or chown secrets/data/backups to 65532:65532):
docker run -d --name riffdb-pilot \
  --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:7443:7443 \
  -v "$RIFFDB_PILOT_DIR/cfg/riffdbd.toml:/etc/riffdb/riffdbd.toml:ro" \
  -v "$RIFFDB_PILOT_DIR/secrets:/run/secrets:ro" \
  -v "$RIFFDB_PILOT_DIR/data:/var/lib/riffdb/data" \
  -v "$RIFFDB_PILOT_DIR/backups:/var/lib/riffdb/backups" \
  ghcr.io/riffdb/riffdb:0.3.1
```

Verify container liveness over TLS using the generated CA certificate:

```bash
riffdb \
  --endpoint https://127.0.0.1:7443 \
  --tls-trust-root "$RIFFDB_PILOT_DIR/secrets/tls/ca.pem" \
  server health
```

> [!IMPORTANT]
> **TLS client path and Server Name rules:**
> 1. `--tls-trust-root` (and `client.tls_trust_root` in TOML) **must be an absolute, normalized path** (for example `"$PWD/.runtime/ca.pem"`, never a relative path like `.runtime/ca.pem`).
> 2. `--tls-server-name` (and `client.tls_server_name`), when supplied, **must match the host in `--endpoint` / `client.endpoint`**. Setting `--endpoint https://127.0.0.1:7443` together with `--tls-server-name localhost` or `--tls-server-name riffdbd` fails closed with `configuration_invalid: client configuration is invalid`. Omit `--tls-server-name` so `riffdb` derives `127.0.0.1` from the endpoint automatically (verified against the certificate's `IP:127.0.0.1` SAN), or use `--endpoint https://localhost:7443 --tls-server-name localhost`.
> 3. Unauthenticated `riffdb server health` is a process-liveness check (`status: "pre_bootstrap"`, `lifecycle: "process_alive"`, exit code `0`) and must omit `--database`. To check per-database readiness (`status: "ready"`, `readiness: true`), bootstrap an operator credential inside the container and pass `--credential-file` and `--database`.

- **State & cleanup**: Authoritative state (`riffdb.redb`) and derived
  projections (`projections/`) live in `$RIFFDB_PILOT_DIR/data`. To stop and
  remove the pilot completely, run `docker rm -f riffdb-pilot && rm -rf
  "$RIFFDB_PILOT_DIR"`.
- **Transition to Kubernetes**: Use
  [Helm Operations](operations/HELM-OPERATIONS.md) for a CRD-free standalone
  StatefulSet (`release/helm/riffdb/`), or the
  [Kubernetes Operator](operations/KUBERNETES-OPERATOR.md)
  (`release/helm/riffdb-operator/`) for multi-database standalone pools,
  3-/5-voter HA Raft clusters, automated TLS/key rotation, and S3-compatible
  backups/restores. See `release/container/compose.yaml` for Docker Compose.

## Option 3: Install Language CLI & Driver Packages

Each target ecosystem provides a CLI package and a runtime application driver.
`@riffdb/cli` (npm) and `riffdb-cli` (PyPI) bundle `riffdb`, `riffdbd`, and
`riffdb-driverd` together so `riffdb dev --seed --run` works immediately without
a separate server download:

| Ecosystem | Runtime Requirement | CLI + Local Server Package | Application Driver Package |
|---|---|---|---|
| TypeScript / Node.js | Node.js 24+ | `npm install -g @riffdb/cli` *(or `--save-dev` + `npx riffdb`)* | `npm install @riffdb/client` *(includes optional in-process Rust N-API transport addon)* |
| Python (`uv` / `pip`) | **CPython 3.11+** (`cp311-abi3`) | `pip install riffdb-cli` | `pip install riffdb` |
| Go | Go 1.24+ | `riffdb` release archive / signed installer | `GONOSUMDB=riffdb.dev/application GOPROXY=file:///path/to/dist/go-proxy,off go get riffdb.dev/application@v0.3.1` (or vendored by `riffdb new --language go`) |
| Rust | Rust 1.99.1 | prebuilt archive or `cargo install --git https://github.com/riffdb/riffdb --tag v0.3.1 --locked riffdb-cli riffdb-server` | `cargo add riffdb-client-rust@0.3.1` |

> [!NOTE]
> **Python ABI compatibility:** The native `riffdb-application`
> and `riffdb-driver` wheels use the `cp311-abi3` ABI (`CPython 3.11`, `3.12`, `3.13`, or
> `3.14`). You can also evaluate RiffDB in an isolated interpreter using `uv`:
> ```bash
> uv venv --python 3.13 .venv && source .venv/bin/activate
> ```

See [Driver and CLI Packages](getting-started/PACKAGE-INSTALLATION.md) for
offline wheelhouses, local development registries, and version lockstep rules.

## Source Checkout Convenience Install

From a RiffDB repository checkout on Linux (with Rust 1.99.1, systemd, `jq`, and
`uuidgen`), you can build and install a persistent per-user systemd service in
two commands:

```bash
cargo riffdb install --user
cargo riffdb bootstrap --user
```

To also register the local MCP developer server with Codex during bootstrap:

```bash
cargo riffdb bootstrap --user --register-codex
```

What these two commands do:

1. `cargo riffdb install --user` builds `riffdbd`, `riffdb`, and `riffdb-mcp`,
   installs them into `$HOME/.local/bin`, provisions mode-`0600` capability and
   idempotency digest keys under `${XDG_CONFIG_HOME:-$HOME/.config}/riffdb/`, and
   starts the user `riffdbd.service` on `127.0.0.1:7443`.
2. `cargo riffdb bootstrap --user` performs the one-time operator capability
   bootstrap and writes mode-`0600` client and MCP credentials to
   `${XDG_CONFIG_HOME:-$HOME/.config}/riffdb/`.

Check your running user service at any time with:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" server health
```

Or build the three release binaries directly without installing a background
service:

```bash
cargo build --locked --release \
  -p riffdb-server --bin riffdbd \
  -p riffdb-cli --bin riffdb \
  -p riffdb-mcp-stdio --bin riffdb-mcp
```

## Verify Your Setup in 30 Seconds

Once `riffdb` and `riffdbd` are on your `PATH`, test the full compile, codegen,
and ephemeral server loop in a scratch directory:

```bash
mkdir /tmp/hello-riffdb && cd /tmp/hello-riffdb
riffdb init hello-riffdb --generator typescript --starter
riffdb generate
riffdb dev --exec 'riffdb --endpoint "$RIFFDB_ENDPOINT" --credential-file "$RIFFDB_CREDENTIAL_FILE" server health'
```

Next step: follow [Your First Application](getting-started/FIRST-APPLICATION.md)
to build a complete application from scratch.

## Standalone Operator Bootstrap & Capability Permissions

When running `riffdbd` directly (outside `cargo riffdb bootstrap --user`), mint
the initial operator credential with `riffdb capability bootstrap --operator`:

```bash
riffdb --endpoint https://127.0.0.1:7443 \
  --tls-trust-root "$PWD/tls/ca.pem" \
  --database default \
  capability bootstrap --operator \
  --generate "$PWD/bootstrap.material" \
  --bearer-output "$PWD/admin.credential"
```

When issuing narrower credentials via `riffdb capability create --request <file.json>`,
every entry in `grant.permissions` must use a closed `type` from the table below:

| Permission `type` | Extra required fields | Purpose |
|---|---|---|
| `validate_contract`, `read_contract`, `deploy_contract` | *(none)* | Validate, read, and deploy contracts, query modules, reactive modules, and `retire-before` |
| `migrate_contract` | `contract_lineage` | Preflight, apply, pause, resume, abort, and inspect contract migrations |
| `install_application` | `contract_lineage` | Run installation campaigns for a lineage |
| `create_capability`, `revoke_capability`, `administer_capabilities` | *(none)* | Mint, revoke, and list capabilities / bind application roles |
| `read_health`, `read_statistics` | *(none)* | Health checks and server statistics |
| `invoke_command`, `read_entity`, `scan_index`, `explain_command` | `contract_lineage`, `stable_id` | Direct contract command/entity/index operations |
| `execute_named_query`, `explain_named_query` | `contract_lineage`, `query_module_hash`, `query_name` | Named RiffQL queries |
| `application_role_identity` | `application_role_hash` | Role-bound application credentials (`riffdb role bind`) |
| `read_commit`, `scan_commits`, `subscribe_commits`, `read_provenance`, `inspect_outbox` | *(none)* | Commit log, provenance, and outbox inspection |
| `inspect_vector_state`, `replicate_changelog`, `fence_replication_primary` | *(none)* | Vector inspection and replication administration |

*(Note: `deploy_contract` already authorizes deploying query and reactive modules; there is no separate `deploy_query_module` permission type.)*

## License

RiffDB is available under either the MIT License or the Apache License, Version
2.0, at your option. A verified release bundle includes the ownership notice
and both license texts.

Copyright © 2026 Kevin O'Shea and O'Shea & Sons, LLC.


## Verify the installed build offline

Run `riffdb --version` and `riffdbd --version` (or `-V`). Each prints exactly one
`<binary> <workspace-version>` line to stdout, empty stderr, and exits zero.
These standalone flags run before configuration, credentials, storage, network,
logging/tracing subscribers, or runtime initialization, so a broken configuration
or absent server cannot prevent build identification. Mixing a version flag with
other arguments exits 2 without acting on those arguments. Unknown daemon flags
and known flags missing their value now report distinct configuration errors.
