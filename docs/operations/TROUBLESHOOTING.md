# Troubleshooting

Start with the process boundary, selected database, credential audience, and
active application identity. Do not work around a failure by widening a role or
editing a redb file.

## Service does not start

```bash
systemctl --user status riffdbd.service
journalctl --user -u riffdbd.service --since today
```

Common causes are a missing protected digest-key file, incorrect permissions,
duplicate database aliases, a redb path that is not writable by the service
user, or startup integrity validation rejecting incomplete durable evidence.
Correct configuration or restore from a verified backup; do not delete records
inside the database.

Startup automatically selects verified clean validation, bounded dirty recovery
or complete validation from its checked evidence. An abrupt stop can also require
storage-engine repair proportional to file size. Command locators are durable
rows, so readiness never waits on locator construction. Do not remove or modify private metadata to select a different path.
See [Startup Integrity and Clean Restarts](STARTUP-INTEGRITY.md).

If stderr reports `RDB-CONFIG-0001` saying the data directory is owned by
another `riffdbd`, or that the replication role state was not written for the
store, two nodes share one data directory, a role state was copied from
another node or another replica, or the store was restored in place under the
role state of the store it replaced. Set `server.mode` to the node's intended
role, then remove that role state, or create a new database. A role state of
an earlier build, which records no store instance identity, is refused as
`follower source configuration is invalid or incomplete`. If it says the role state records a primary store that is not
there, the store was moved or deleted under its role state. Give each daemon
its own data directory; see
[One store per data directory](STARTUP-INTEGRITY.md#one-store-per-data-directory).
If it says a control store is beside the database but no control plane is
configured, the database is a control-plane cluster member, which this release
can neither configure nor remove from its cluster: start it with the release
that created its control store, and do not delete the control store (see
[Follower Administration](FOLLOWER-ADMINISTRATION.md)). With operational
logging on, a configuration refused after logging starts, such as this one,
appears as the `refusal` attribute of the `RDB-LOG-0004` start failure record,
with the same `RDB-CONFIG-0001` text.

If stderr reports `RDB-FORMAT-0101 ... unsupported_format` with
`action=use_newer_release`, the database was written by a newer RiffDB
release, usually because the binary was rolled back after an upgrade. The
database is current and this release changed nothing. Reinstall the release
that wrote it (the `retained=` identity names its format), or a later one, and
start that. Do not move the data aside or create a new database. With
operational logging on, the `RDB-LOG-0004` start failure record carries
`remedy` `use_newer_release`, `fix`
`run_the_newer_release_that_wrote_this_database` and the diagnostic "this
database was written by a newer RiffDB release; run that release or a later
one; this release changed nothing". A follower start prints the same line
and record as a primary start. Restore refuses a newer backup before changing
its target: `riffdb backup operation` exits 1 with `RDB-FORMAT-0101
unsupported_format`, the `retained=` and `binary=` identities,
`action=use_newer_release` and the fix (see
[Backup and Restore](../backup-restore.md)). An inventory reload that adds a
database over a newer store is rejected the same way: the `RDB-LOG-0101`
record carries `cause` `unsupported_format`, the refusal text and the
`use_newer_release` remedy, and the previous inventory keeps serving.

If stderr reports `RDB-FORMAT-0101 ... unsupported_format` with
`action=create_new_database`, the database was written by another release (an
earlier one, or another build of this one): this release does not read
earlier databases, and it changed nothing. The refusal names the retained and binary identities and the action
`create_new_database`. With operational logging on, the same refusal text
appears as the `refusal` attribute of the `RDB-LOG-0004` start failure record.
Restore and archive replay refuse an earlier backup the same way, before
changing the target, in normal and in recovery mode: `riffdb backup operation`
(or, in recovery mode, the restore itself) exits 1 naming both identities,
`action=create_new_database` and `fix=create_a_new_database_with_this_release`.
In recovery mode that answer requires a credential the live store, or else
the backup, authorizes. Any other caller gets the `AuthorizationDenied` a
missing backup name gets; the refusal is then only in the one `RDB-LOG-0004`
record naming the backup, both identities, the action and the fix. If a
recovery restore is denied for a backup you know exists, look for that record
and restore with an authorized credential or a backup this release wrote.
A recovery-mode archive restore with no readable live store also answers
`AuthorizationDenied` for every failure before its staged authorization (an
unknown name, an unreadable or corrupt archive, a transient I/O error or a
replay failure); one `RDB-LOG-0308` record names the backup, the archive and
the fault class. Fix the archive, or restore the backup without it.
An archive worker over an earlier backup stops extending its archive and
leaves it unchanged; its one `RDB-LOG-0004` record names the archive, both identities, the action and the fix, and authenticated health reports the `archive` component `degraded`. A follower refuses a replication
frame that names an earlier release's storage catalog before applying any of
it: the follower stream fails with `unsupported replication format` and the
follower's store is unchanged. That refusal does not name the identities; the
source runs another release, so replicate only between servers of the same
release.

Keep the earlier binary to keep or export the old data. To run this release,
stop the service, move the data directory and the backup root aside, start
this release to create a new database, and redeploy the application (see
[Upgrade and Removal](../upgrade-removal.md)). Never remove a marker, copy a
marker from another database, or look for a force, reset or convert flag;
none exists. `cargo riffdb upgrade` only replaces binaries: when the new
daemon refuses the store, it restores the previous binaries, exits non-zero
and reports the refusal.

If stderr reports `RDB-FORMAT-0101` with a durable format marker inventory
that is ambiguous, the store carries this release's markers but not the full
pair: a restore or initialization was interrupted before its last step. It is
not another release's database, and nothing was changed. Rerun the interrupted
restore or initialization with this release; a completed rerun publishes the
pair and the daemon starts. If no such operation was running, have an operator
review the database's marker files before any change.

If a restart reports corruption only when a particular record is used, that is
the documented accessed-row integrity boundary, not evidence that validation was
disabled. Keep the service stopped if the error affects required authority or
active application state, retain the incident ID, and restore from a verified
backup when directed. To check the whole database, run `riffdb storage scrub`
and observe the printed operation with `riffdb backup operation`; it takes the
database offline for the pass. Do not edit lifecycle metadata or invoke
internal storage APIs as a substitute.

## Health reports `degraded` with `projection_source_findings`

When authenticated health includes one or more `projection_source_findings`
entries, the primary source worker could not publish or cover an authoritative
projection source for the named projection identity (`contract_lineage`,
`projection_id`, `projection_plan_hash`):

- `selected_source_budget_exceeded` / `total_source_table_budget_exceeded`: the
  projection's authoritative source exceeded the database's fixed 256 MiB
  selected-source or 512 MiB total source-table charge budget
  (`budget_limit_bytes`). Authoritative readiness is kept, and retention stays
  held at `ProjectionSourceClosure` until the projection's cardinality is
  reduced or replaced via a contract deployment.
- `source_unavailable`: the projection's pruned input has no exact covering
  source; retention stays held until a contract deployment removes or replaces
  the projection.

## Health reports `degraded` with a failed storage scrub

The background scrub found a row that fails validation. The `storage_scrub`
member is `failed` with an incident ID, and `authoritative_storage` is
degraded. Service continues, and any request that touches the damaged row fails
closed. Retain the incident ID, avoid the affected data where possible, and
restore from a verified backup when directed. A restart does not clear the
defect: the next background scrub starts at `pending` and finds it again. A
failure in retained history instead withdraws authoritative readiness: every
database this release opens is catalog V3, whose primary admission makes its
source authority depend on that history, so the server reports `not_ready`
rather than `degraded`. See [Startup Integrity](STARTUP-INTEGRITY.md#background-and-offline-scrubs).

## CLI reports `configuration_invalid: client configuration is invalid`

`riffdb` validates all client flags, environment variables, and `--config`
TOML fields before opening a network connection. Check these three rules:

1. **`--tls-trust-root` (and `client.tls_trust_root`, `--tls-client-cert`, `--tls-client-key`) must be an absolute, normalized path.**
   Passing a relative path such as `--tls-trust-root .runtime/secrets/ca.pem` fails closed; use `"$PWD/.runtime/secrets/ca.pem"`.
2. **`--tls-server-name` (`client.tls_server_name`) must match the host in `--endpoint` (`client.endpoint`).**
   RiffDB rejects any configuration where the endpoint authority host and `tls_server_name` differ (for example, `--endpoint https://127.0.0.1:7443 --tls-server-name riffdbd` or `--tls-server-name localhost`). Simply omit `--tls-server-name` / `tls_server_name` so `riffdb` derives the expected identity from the endpoint host automatically (make sure your server certificate includes `IP:127.0.0.1` in `subjectAltName` when connecting to `https://127.0.0.1:<port>`, and `DNS:riffdbd` when container peers connect to `https://riffdbd:<port>`).
3. **Unauthenticated `riffdb server health` must omit `--database` when probing liveness.**
   Without `--credential-file`, `riffdb server health` performs a process-liveness check (`status: "pre_bootstrap"`, `lifecycle: "process_alive"`, exit code `0`). Passing both `--credential-file` and `--database <alias>` performs an authenticated database-readiness check (`status: "ready"`, `readiness: true`).

## `authentication_failed` or `credential_invalid` after bootstrap or database reset

If calls fail with `authentication_failed` or `credential_invalid`, check these
three causes:

1. **Custom `[server] audience` vs. capability audiences:**
   Every capability lists the exact `[server] audience` values it is valid for.
   `riffdb capability bootstrap --operator` automatically includes the server's
   configured `audience` alongside `riffdb-cli` and `riffdb-mcp`, or you can
   pass `--audience <AUDIENCE>` explicitly. If you bootstrap from a hand-written
   JSON request file, ensure its `"audiences"` array contains your `riffdbd.toml`
   `[server] audience` value.
2. **Deleting only `<db>.redb` without removing companion files:**
   Bootstrap is strictly one-shot per database. Each `<db>.redb` owns sibling
   companion files in the same directory (`<db>.redb.journal*`,
   `<db>.redb.format`, `<db>.redb.derived`, `<db>.redb.riffoutbox`) plus its
   `projections_root` directory. Deleting only `<db>.redb` leaves companion
   files from the previous `DatabaseId` behind and causes startup recovery or
   `credential_invalid` failures. While `riffdbd` is stopped, remove
   `<db>.redb*`, its outbox directory, and its projections directory together.
   When redeploying an application against a recreated database from the same
   working tree, pass `--replace-role-credential` (or remove stale local state
   under `<app>/.riffdb/deployments/`).
3. **Expired role or operator credential:**
   Both `capability bootstrap --operator` and `application deploy --provision-role`
   default `--lifetime-seconds` to `2592000` (30 days, the maximum capability
   lifetime; earlier releases defaulted `application deploy` to `28800` / 8
   hours). To rotate an expiring or expired application role credential in
   place without re-bootstrapping the database, rerun `application deploy` with
   `--replace-role-credential`:
   ```bash
   riffdb --database <alias> application deploy \
     --provision-role <RoleName> \
     --replace-role-credential \
     --lifetime-seconds 2592000 \
     --credential-output /absolute/path/to/role.credential
   ```

## CLI connects to the wrong database

Inspect the client configuration and its `database` alias. Authenticated health
and active-contract responses include the selected alias and audience. An
unknown alias or a credential issued for another database fails closed.

See [Configuration](../configuration.md) and [Multiple
Databases](MULTIPLE-DATABASES.md).

## `application deploy` reports `database_readiness_unavailable` or `config reload rejected`

The CLI preserves `database_readiness_unavailable` and now lists every blocking
component/status reported by that same authenticated health response. Select
`--output json-v2` for structured sibling `diagnostics`; `--output json` retains
the v1 response. For example, projection `degraded` and outbox `unavailable`
appear together, with supported checks for both. Health does not report a root
cause for every component, so a suggested configuration check is not a claim
that a particular callback or destination is missing.

An alias mismatch or absent audience reports only the identity problem, without
revealing the mismatched database's components or identity values. Pre-bootstrap
health and absent/malformed evidence are distinct refusals. An authorization
failure remains the original typed authentication/authorization error. No extra
health RPC, role-binding workaround, or relaxed readiness gate is introduced.

When deploying to a containerized or multi-database `riffdbd` instance:

1. **Set `projections_root` and `[databases.<alias>.outbox]` per database.**
   In the container image, the working directory `/var/lib/riffdb` is read-only unless mounted; set `projections_root = "/var/lib/riffdb/data/projections/<alias>"` on each `[databases.<alias>]` block so projection workers can persist state inside the writable data volume. Whenever `riffdb application deploy` deploys a contract whose commands `emit` domain events, the deploy output includes an `outbox_requirement` notice naming the target `<alias>` and the exact `[databases.<alias>.outbox]` block required (`kind = "durable_local"`, `directory = "/var/lib/riffdb/data/outbox/<alias>"`, `quota_encoded_bytes = 268435456`). Without an outbox destination, retained undelivered event intents degrade the `outbox` health component after the first emitted event and block subsequent `application deploy --provision-role` runs (whose `outbox` readiness diagnostic also names `[databases.<alias>.outbox]`).
2. **Restart `riffdbd` after changing an existing database's configuration.**
   Online config reload only admits adding or removing `[databases.<alias>]` entries. Editing an already-open database's settings logs `config reload rejected` (`kind=retained_database_changed`), and `docker compose up -d` does not restart a running container when only a bind-mounted config file changes. Run `docker compose restart riffdbd` after modifying an existing `[databases.<alias>]` block.
3. **Ensure the operator credential includes `read_health` (`Health`).**
   `riffdb application deploy --provision-role <Role>` queries authenticated database health to verify the active contract and authentication audience before binding the application role.

## `application deploy` reports `locked_contract_invalid`

`riffdb application check` compiles the contract in isolation against the local
workspace, whereas `riffdb application deploy` compiles the locked contract on
the target `riffdbd` database against that database's **active catalog history**
before checking application identity. A contract that passes `application check`
locally can therefore be rejected on the server with `locked_contract_invalid`
(for example, `RDB-C022` when deploying a different contract lineage or an
unrelated version `1` contract into a database that already has an active
contract).

The CLI preserves the server's compilation diagnostics (`code`, source span,
`summary`, and `help`) alongside the target `database`, `candidate` identity,
and `active_contract` identity in both human output and `--output json`
(`error.type == "domain"`). A rejected `InvalidSource` deployment never mutates
or corrupts the active catalog.

To resolve it:

1. **Confirm the target database alias.** Compare `database`, `candidate`, and
   `active` in the CLI output. If you intended to deploy a separate application
   onto a multi-database server, pass `--database <alias>` targeting its own
   configured database alias instead of an alias owned by another contract
   lineage.
2. **Evolve the active lineage instead of replacing it.** If you are upgrading
   the same application, bump the contract version against the active lineage,
   run `riffdb application lock --write`, and redeploy (using `--migrate` when a
   migration is required).
3. **Inspect server logs when diagnosing unexpected rejections.** `riffdbd`
   emits a bounded, redacted `RDB-LOG-0102` warning containing `database_alias`,
   `request_id`, `outcome`, and compiler `diagnostic_codes` (without logging
   source text or credentials).

## MCP starts but tools are missing

```bash
riffdb-mcp doctor --config ~/.config/riffdb/mcp-myapp.toml
```

Then check:

1. The MCP host restarted or reloaded after configuration changed.
2. Tool names contain only lowercase letters, digits, and underscores.
3. The bridge selects the intended database alias.
4. The credential is the bound application role, not a bootstrap credential.
5. The active contract and query module match the generated application lock.

`tools/list` is capability-filtered. A missing operation can be absent, stale,
or unauthorized; the server deliberately does not disclose which to an
untrusted caller.

A query module deployed before query tool names were checked can hold a query
whose generated tool name is invalid, reserved, or the same as another query's
in `snake_case`. Discovery leaves out such a tool for every caller (of two
queries sharing a name, each caller sees the one it is authorized for) and keeps
listing everything else. The server counts this once per module per process in
`riffdb_service_events_total{kind="legacy_query_tools_skipped"}`. Recompile and
redeploy the module to restore the tool; current compilation rejects those
names. A query tool that cannot be generated for any other reason is not left
out: discovery fails with an internal error and the server reports an integrity
failure.

## Application check reports stale artifacts

Run the explicit sequence from the application repository:

```bash
riffdb application check
riffdb application lock --write
riffdb application generate --locked
riffdb application lock --check
```

Review the lock and generated diff. Do not edit generated files. A successor
must compile against the exact active parent; all local role and query preflight
must succeed before deployment performs its first remote mutation.

## A command response was interrupted

Do not invent a new idempotency key. Retry the identical command with its
original key or use the client facade's outcome resolution. A changed input
under the same key is rejected; a new key denotes a new logical command.

## Contract deployment fails

Read the structured source-spanned diagnostic. Additive evolution is bounded:
renames, removals, type changes, and key/ownership changes require a checked
`.riffm` contract migration (or the documented local reset path for disposable
development data). Back up the database before reset and stop the service
throughout the operation.

## Projection is behind

Inspect health and the reported projection frontier. A read-after-commit query
may wait only to its bounded deadline. Projection state is rebuildable; never
patch it to make a frontier appear current.

## Report a defect

Capture the RiffDB version, public error code, incident ID, database alias,
operation name, relevant configuration with secrets removed, and a minimal
reproduction. Never attach credential files, digest keys, raw protected logs,
or production database files.

## Find a configuration reload failure in server logs

Use `RDB-LOG-0101` (`configuration`) to find rejected inventory reloads. Its
`cause` identifies the refusal, `retained_previous` confirms that the active
configuration remains in use, and `fix` names the supported repair. A
`retained_database_changed` or `process_global_changed` refusal requires a
restart to apply the change. Repeated unchanged rejected files are deduplicated;
a successful reconciliation emits `RDB-LOG-0102`.

## A promoted primary serves the previous contract

`RDB-LOG-0306` (`replication`, warning, `"promotion abandoned an unfinished
contract migration; this primary serves the previous contract"`) is logged when
a follower is promoted, by an accepted-loss promotion (including
`--accept-cutover-loss <operation-id>` without a control plane) or an automatic
failover, while it had not applied or prepared the former primary's cutover, so
the new primary serves the previous contract. `operations` is the number of
abandoned migration operations, `follower_stages_discarded` reports whether
their partial stages beside the database were removed (a failed removal is
retried at the next start), and when a held cutover was explicitly dropped, the
promotion receipt and event also record the dropped cutover operation ID and
candidate hash. The migration is not carried over. Applying it again on the
new primary is the repair where the running release can complete a contract
migration on a promoted primary; where it cannot, the new operation ends failed
closed and the previous contract keeps serving. See
[follower administration](FOLLOWER-ADMINISTRATION.md) for when a cutover counts
as acknowledged under quorum commit durability.

## A follower refused or abandoned a proposed contract cutover

- `RDB-LOG-0315` (`replication`, warning, `"follower refused to prepare a
  proposed contract cutover; divergent stage discarded"`) is logged when a
  follower's trial apply of a proposed cutover fails (for example because the
  stage diverged or its vote superseded the stream epoch). The follower reports
  `prepare_refused` so the primary withdraws the attempt, discards any
  divergent stage, and re-stages on the next open.
- `RDB-LOG-0316` (`replication`, warning, `"unheld contract cutover abandoned
  after primary lineage diverged"`) is logged when a node whose store held an
  unheld cutover `C` (with its prepared marker still present, serving no
  application reads or writes) attaches to a designated primary whose lineage
  lacks `C`. Under a control plane, the follower truncates its suffix from `P`
  through the sibling-store path and removes the abandoned marker before
  resuming on the primary's contract; without a control plane, re-bootstrap the
  follower from the primary.

## A control-plane follower keeps being refused as behind an epoch step

Under a control plane, a follower whose source refuses its stream as behind
the source's epoch step reconnects at the bounded replication backoff (250 ms
doubling to 30 s), as a Raft follower behind a term does. After eight
consecutive refusals, about a minute, it reports the stall: `RDB-LOG-0308`
(`replication`, warning, `"the replication source keeps refusing this follower
as behind its epoch step; the follower keeps retrying"`, reason
`source_refuses_follower_behind_epoch_step`) is logged once for the stall,
and the follower's `replication` health component reads `degraded` with its
source head unknown. The follower keeps retrying; the first frame it applies
clears the report. A stall that persists usually means the configured source
is not the current designated primary or cannot be reached; check the
cluster's control-plane status and the follower's `[server.replication_source]`
source.

## A follower's source keeps refusing it

A follower retries a source that refuses it for a passing reason (a source
that cannot be reached, or one that answers it cannot serve replication yet)
at the bounded replication backoff (250 ms doubling to 30 s; 100 ms doubling
to 2 s before the follower's first bootstrap). Once the refusals have lasted
20 seconds it reports them: `RDB-LOG-0309` (`replication`, warning, `"the
replication source keeps refusing this follower"`) with attributes `reason`, `refusing_for_ms`, `retry` (`true`) and
`fix`. The record repeats at most once a minute for each reason while the
refusals last, and carries no endpoint, address or credential. A bootstrapped
follower's `replication` health component reads `degraded` meanwhile (a
follower serves nothing, health included, before its first bootstrap). The
first attempt the source accepts logs one `RDB-LOG-0310` (`replication`,
information, `"the replication source accepts this follower again"`, with
`reason` and `refused_for_ms`) and clears the degradation. A shorter
interruption, such as a source restart, logs neither.

| `reason` | Meaning | Check |
| --- | --- | --- |
| `transport_unavailable` | The source could not be reached or did not answer. | That the source runs and its `[server.replication_source]` endpoint and trust root are reachable from the follower. |
| `unavailable` | The source answered that it cannot serve replication yet, as before its first contract deploy. | That the source has a deployed contract and is ready. |
| `authorization_denied` | The source refused the follower's credential, for example because its capability was revoked or lacks `replicate_changelog`. Not retried. | Grant the follower credential `replicate_changelog` on the source, then restart the follower. |
| `unsupported_format` | The follower and source speak different replication protocol revisions (or incompatible stream encodings). Not retried: the follower logs `RDB-LOG-0309` once with `retry` `false` and fuses (stops serving reads and healthy status; during bootstrap, exits without writing a store or transfer stage). | Run the same RiffDB release on the follower and its source, then restart the follower. |
| `unsupported_catalog` | The follower and source bind different authoritative catalog versions. Not retried: the follower logs `RDB-LOG-0309` once with `retry` `false` and fuses. | Run the same RiffDB release on the follower and its source, then restart the follower. |
| `not_member` | A control-plane node's source does not record this node's hold in its applied membership, as for a learner before the primary applies the entry that adds it; or it records the node but has not yet registered its hold. The primary registers a recorded member's hold within a fraction of a second and writes nothing for the member's stream until then. A registration it cannot make is logged on the primary as `RDB-LOG-0312` (see below), and the member keeps being refused meanwhile. | `riffdb cluster status`: that this node is a member or learner of the cluster. If it is and the refusals last, the primary's log for `RDB-LOG-0312` and its `fix`. |
| `not_designee` | A control-plane node streamed from a member that is not the designated primary; each retry streams from the member the applied designation names. | `riffdb cluster status`: that the cluster has a designated primary. |
| `behind_fork_anchor` | After a failover that started a new history, a control-plane member's store ends before the point the new primary's history forked from. Not retried: the follower logs `RDB-LOG-0309` once with `retry` `false`, then rebuilds itself from the new primary with no operator step, and logs `RDB-LOG-0310` once it re-attaches. | `riffdb cluster status`: that the rebuild from the designated primary completes. |
| `bootstrap_not_permitted` | A control-plane member asked to bootstrap although its registration already acknowledged writes past the designated primary's anchor: its store was lost, replaced or rewound. Not retried: the follower logs `RDB-LOG-0309` at once with `retry` `false` and its start ends. A member that has made progress is never bootstrapped again, because its earlier acknowledgements may have released commits. | Remove the member and add it again (`riffdb cluster member remove`, then `riffdb cluster member add`); it gets a new registration. |
| `control_plane_rollback_detected` | A control-plane member's control store or data directory was rolled back out of band (directory restore caught by `<backup_root>/.maintenance/control-rollback.v1`, or whole-node/VM snapshot caught by peer high-water marks and persisted in `control-rollback-quarantine.v1`). Start is refused before the member votes, acknowledges, or serves; there is no override. | Replace the rolled-back member onto an empty data directory and backup root (`riffdb cluster member add`, then `riffdb cluster member replace --voter <old> --learner <new>`). See [out-of-band rollback detection](CLUSTER-ADMINISTRATION.md#out-of-band-rollback-detection). |
| `truncate_suffix` | After a failover that started a new history, a control-plane member's store, such as the deposed primary's, holds writes past the point the new primary's history forked from that no quorum acknowledged. The new primary first records one audited suffix receipt naming the member, the fork point and the range, then answers. Not retried: the member logs `RDB-LOG-0309` once with `retry` `false`, discards exactly that range (in place when it holds no write, otherwise by rebuilding from the new primary), and logs `RDB-LOG-0310` once it re-attaches. A start interrupted at any step resumes under the same receipt. | `riffdb cluster status`: that the rebuild from the designated primary completes. |
| `history_diverged` | A control-plane member's store holds writes past the fork point that the new primary cannot prove were never released, as when the deposed primary's epoch was designated under local acknowledgement. Nothing is written and the store is kept; the member reopens at the bounded replication backoff. | To keep the member, accept the loss of those writes: run `riffdb follower rebootstrap <node-id>` on the designated primary. Its next open discards the range under an audited receipt marked accepted loss and rebuilds it whole (see [cluster administration](CLUSTER-ADMINISTRATION.md#rejoining-a-diverged-member)). Otherwise remove the member and add it again (`riffdb cluster member remove`, then `riffdb cluster member add`). |

When the designated primary cannot register a member's or learner's hold,
it logs `RDB-LOG-0312` (`replication`, warning, `"the primary could not
register a member's hold; the member is refused as not a member until it is
registered"`) with attributes `node_id`, `reason`, `retry` (`true`) and
`fix`. It keeps retrying every registration round and repeats the record at
most once a minute for each member and reason, so every stalled member is
named; the member's streams are refused as
`not_member` meanwhile, with nothing written for them.

| `reason` | Meaning | Fix |
| --- | --- | --- |
| `capacity_exhausted` | The primary's bounded set of follower holds is full. | Remove departed members (`riffdb cluster member remove`) or retire unused follower registrations. |
| `conflict` | The hold id names a retired registration, a frozen legacy hold, or a registration of another history. | Remove the member and add it again; it gets a new registration. |
| `not_authorized` | The control plane did not authorize the registration at the store's epoch, as while leadership moves. | `riffdb cluster status`: that the cluster has a designated primary; the next round retries. |
| `not_permitted`, `in_progress`, `request_reused` | Not expected for a registration. | Remove the member and add it again. |

### Member stream records

A control-plane member's replication stream writes no service audit record.
The designated primary logs its establishment as `RDB-LOG-0313`
(`replication`, info, `"a member stream was established"`) and its end as
`RDB-LOG-0314` (`replication`, info, `"a member stream ended"`). Each carries
`node_id`, `phase` (`follower`, `bootstrap`, `attach` or `tail`) and
`suppressed`; `RDB-LOG-0314` also carries `reason`. Each member, code and
reason is logged at most once a minute, and `suppressed` counts the records
left out since the last one, so a member that reconnects in a loop shows as a
growing count rather than a flood. No record names a position, hold,
address, certificate or credential.

| `reason` | Meaning |
| --- | --- |
| `source_ended` | The primary ended the stream, as at the 30-second idle limit. |
| `lifetime` | The stream reached its lifetime. |
| `source_closed` | The primary closed the stream itself. |
| `transport` | The connection ended or the member cancelled. |
| `unavailable` | The primary could not serve the stream, as while it is not ready. |
| a typed refusal | One of the replication refusals above, such as `not_member` or `stale_epoch`. |

These are expected in normal operation; a member that keeps ending with
`transport` or a typed refusal is the one to check with `riffdb cluster
status` and its own `RDB-LOG-0309` lines.

An authorization refusal after the follower's bootstrap is not retried: the
follower stops replicating, logs one `RDB-LOG-0309` at once with `reason`
`authorization_denied` and `retry` `false`, and stops serving, health
included, until it is restarted with a granted credential; no `RDB-LOG-0310`
follows. At first start the same
refusal ends the start instead, with `RDB-LOG-0004`. Likewise, a node
joining into an empty directory whose join file names a member that is not
the designee is refused at start with `RDB-CONFIG-0001`, not retried: its
join file is stale.

`reason` takes one value for each typed refusal of the replication protocol
(`foreign_lineage`, `stale_epoch`, `history_pruned`, `unsupported_format`,
`unsupported_catalog`, `unsupported_bounds`, `invalid_position`,
`corrupt_history`) besides the nine above. Of these, only
`foreign_lineage` is reported, and only by a control-plane member: a new
primary's answer that the member's store is of another history of the
database. It is not retried:
the member keeps its store, stops replicating and logs `RDB-LOG-0309` at once
with `retry` `false` and fix
`check_the_follower_source_configuration_or_bootstrap_the_follower_again`;
remove it and add it again. The others end the follower's stream as described
in [follower administration](FOLLOWER-ADMINISTRATION.md). Being refused as
behind an epoch step is reported separately, as `RDB-LOG-0308` above.

## Writes are refused for storage capacity

A database that refuses writes for storage capacity logs `RDB-LOG-0311`
(`storage`, warning, `"writes refused for storage capacity"`) with
attributes `database_alias` and `reason`. It is written at most once a
minute for each reason and database however many writes are refused, and
carries no key, value, path or principal. Applications receive the typed
codes in [Errors and Outcomes](../reference/ERRORS.md), never
`StorageUnavailable`; readiness is unaffected, reads keep working, and
every acknowledged write is kept. Event-stream consumes and
acknowledgements are writes and are refused the same way. The outbox
cannot record deliveries meanwhile; it backs off and retries until storage
is freed, and its health component may report degraded.

| `reason` | Application code | Meaning | Fix |
| --- | --- | --- | --- |
| `overlay_ceiling` | `RDB-CAPACITY-0101` | A write waited, until just before its own request deadline (ten seconds for work with no request deadline), for the in-flight checkpoint to drain the journal overlay or to install so a full journal extent can rotate, and it had not; or it was queued, until its own request deadline, behind a write waiting so. The checkpoint is slower than the write rate, usually because the device is saturated. | Transient: writes are admitted again once the checkpoint completes. If it persists, reduce the write rate or move the database to faster storage. |
| `storage_exhausted` | `RDB-CAPACITY-0102` | The device was full, or a disk quota was used up, when a checkpoint, a commit or a journal write was made. | Free space on the database's device, or retain less history, then restart `riffdbd`. A write that failed for space refuses every later write, administration writes included, until the restart; the write that hit the full device itself may report `RDB-UNCERTAIN-0101`, and recovery replays every acknowledged write. |

If a journal extent's footer exceeds the available space in the extent, the
database refuses the command that needs the rotation with a resource-limit
error before accepting the write. The extent stays at its sealing name and
every acknowledged write remains durable.

## `cluster switchover` is refused `cluster_target_behind`

The target voter was not attached, did not catch up with the primary's tail
within the lease duration L, or had not acknowledged the primary's drained
position within L. Attached means the primary holds an established member
stream from it (an `RDB-LOG-0313` line with no later `RDB-LOG-0314` for its
`node_id`); a target that is not attached, or that does not catch up, is
refused before writes and reads close. Within L of a switchover that closed
and reverted, every switchover is refused the same way, before anything
closes. Nothing was written: the primary reopened writes and reads at its
own designation and serves as before. Check that the target streams from the
primary (`riffdb cluster status`, the primary's `RDB-LOG-0313` and
`RDB-LOG-0314` lines, and the target's replication health and `RDB-LOG-0309`
lines), and that no write load keeps it more than L behind, then retry after
L. See [cluster
administration](CLUSTER-ADMINISTRATION.md#handing-the-primary-role-to-another-voter).

## A `replication-conversion-pending-v1` file in the data directory

A deposed primary that converts its store into a follower first writes an
empty `replication-conversion-pending-v1` file beside the database (prefixed
`<alias>-` for a database other than `default`), synced before the conversion
commits. After the commit it retires the old primary's journal sidecars,
sealed extents and receipts, and then removes the file. A start that finds the
file beside an attached follower finishes that retirement before any follower
open. The file carries no content, and its presence alone is the evidence. Do
not remove it by hand: the start removes it once the retirement is done.

## A promoted primary reports a missing promotion receipt

`RDB-LOG-0307` (`replication`, warning, `"the external receipt of this
primary's retired promotion is missing; the primary stays ready"`, reason
`promotion_receipt_missing`) is logged at each start of a catalog V3 primary
whose promotion is retired but whose receipt file is absent from
`maintenance/replication_promotion/`. Authenticated health reports overall
status `degraded` with a `promotion_receipt` component whose finding is
`promotion_receipt_missing`. The primary serves normally and stays ready: its
lineage holds the promotion's retirement record, so readiness no longer
depends on the receipt.

Restore the exact receipt file, with its owner-only permissions, from a backup
of the maintenance directory; the next start matches it, stops logging, and
reports no `promotion_receipt` component. On a running primary,
`riffdb follower acknowledge-receipt-loss` after the restore reports
`receipt_present` and clears the finding without a restart. If the command
fails with `receipt_ledger_conflict`, the ledger holds a contradictory or
unresolved receipt or is not an owner-only directory; nothing was written and
readiness is unchanged. If no backup holds it, run
`riffdb follower acknowledge-receipt-loss` with a capability-administration
credential. The audited command records the loss for this promotion only, and
health then reports the component as `healthy` with finding `acknowledged`.
A receipt that contradicts the retirement is not a lost receipt: it refuses
the start, and the acknowledgement never lifts that refusal. See
[follower administration](FOLLOWER-ADMINISTRATION.md#promotion-retirement-and-a-lost-promotion-receipt).

When the `outbox` health component reports `degraded`, check `RDB-LOG-0305`
(`outbox`, `"durable local outbox archive unavailable"`) in `riffdbd` logs. If
`directory` does not exist yet on startup, `riffdbd` creates it automatically
with mode `0700`. If the directory was pre-created on the host with broader
permissions (such as `0755`) or a mismatched owner UID (for example under
rootless Podman without `--userns=keep-id:uid=65532,gid=65532`), `RDB-LOG-0305`
reports `cause = "unsafe_directory_custody"` and
`fix = "require_owned_0700_directory_and_0600_archive_files"`. Fix the directory
mode (`chmod 0700 <dir>`) and ownership (`chown 65532:65532 <dir>` or use
`keep-id` user namespace mapping), or delete the empty pre-created directory and
let `riffdbd` create it with `0700`.

Use `[server.logging] format = "json"` for structured collection. Regular
provider accounting is debug-level; explicitly set the `projection` component
to `debug` when collecting endurance evidence. Accounting unavailability stays
visible as a warning. Raising verbosity cannot enable sensitive dependency logs.
See [server operational logging](../configuration.md#server-operational-logging).
