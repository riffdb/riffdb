# Rust Applications

Rust applications use the public `riffdb-client-rust` facade plus a generated
module for the exact application lock. They do not depend on server, storage,
policy, compiler, Tonic, Prost, or raw Protobuf crates.

For `riffdb dev --run`, the runner supplies the protected local values as both
`RIFFDB_ENDPOINT`, `RIFFDB_CREDENTIAL_FILE`, and `RIFFDB_DATABASE` and the
legacy positional arguments `ENDPOINT CREDENTIAL_FILE DATABASE`. Generated
starters accept either form and fail closed if both are present but disagree.
Ambient values cannot redirect the runner-owned child process.

For a remote daemon, construct the closed `riffdb_config::TlsClientConfig` and
call `RiffDbClient::connect_verified_tls`. The client loads either an explicit
protected CA root (`TlsClientConfig::new`) or the platform system CA bundle
(`TlsClientConfig::system_trust` / `from_pem_or_system`), verifies the exact
DNS/IP identity, and has no trust-all, cleartext-fallback, client-certificate,
cipher-suite, or provider selector.
Long-lived hosts can retain `VerifiedTlsConnector`; it atomically adopts only a
complete valid trust-root replacement for new connections and retains the last
valid snapshot otherwise.
See [Remote and Local Application Ingress](../operations/REMOTE-INGRESS.md).

`StableApplicationClient::connect_verified_tls` constructs the
application-only facade directly from the same closed TLS configuration. The
first-party [Driver Host](DRIVER-HOST.md) uses that path to centralize trust,
pooling, retry, cancellation, uncertainty, and reactive resumption for target
languages without exposing the kernel client.

## Generated boundary

Generate from the reviewed lock:

```bash
riffdb application generate --locked
```

The generated module contains exact contract, query-module, command-plan, and
artifact identities; checked input and result types; declared outcomes; and the
operation-specific client methods. The stable facade owns transport validation,
retry classification, fresh request IDs, and uncertain-outcome recovery.

The generated module builds under `#![deny(warnings)]` for every combination of
contract features. Shared value helpers that a given application may leave
unused carry a reasoned `#[allow(dead_code, reason = "...")]`, so a crate that
denies warnings does not need to wrap the generated file in its own allowance.

When the compiler proves that a named page is fully served by an explicit
covering index, the generated Rust operation accepts a compact positional wire
result and decodes it directly into the same public result type. The field
layout is compiled into the operation and is never a caller option. Any
identity, field-order, cardinality, width, enum, bound, or value mismatch fails
closed; the same decoder still accepts the legacy named-record response from
an older compatible server.

A compiler-typed `Cursor?` generated parameter is `Option<String>`; `None`
requests the first page and a present opaque cursor resumes that exact method.
An exact `Cursor` remains a required `String`. Generated code routes the value
through `QueryOptions` without encoding it as symbolic input and rejects a
simultaneous low-level cursor option. Each method performs one bounded request;
no generated helper walks pages for count, offset, filtering, or sorting.

Every named or generated query sends its deadline to the server as the
standard gRPC deadline (`grpc-timeout`): the client's request timeout, 30
seconds by default or the value given to
`connect_verified_tls_with_request_timeout`. A follower waiting for a
`read_after_commit` floor stops at that deadline. With
`with_read_replica_clients`, a `read_after_commit` query spends at most a
quarter of its remaining deadline, capped at 250 milliseconds, at the replicas,
then falls back to the primary with the rest.

```rust,ignore
let outcome = client
    .create_item(CreateItemInput {
        item_id,
        title: "Review contract".to_owned(),
    })
    .await?;

match outcome {
    CreateItemOutcome::Created(value) => println!("{}", value.item_id),
    CreateItemOutcome::AlreadyExists(_) => {}
}
```

The exact generated names come from your contract and lock. Treat a changed
generated diff like an API change: review the source change and new lock before
accepting it.

Generated role clients also embed their compiled role and lock identity
constants, provide `connect_env` for one-line environment-backed setup with a
default `AttemptBudget::new(3)`, generate a fresh `IdempotencyKey` per command
invocation when omitted, track causal read-your-writes watermarks by default on
each client handle (`causal()` / `with_default_read_after_commit`), expose
direct `.outcome_tag()`, `.unwrap_found()`, `.or_none()`, and `.items()` result
helpers, emit contract enum types in query parameter and row structs, and
provide bounded `<query>_pages` / `<query>_items` pagination helpers.

### Streaming named queries

On `StableApplicationClient`, use `stream_named_query` for a `NamedQuery` or
`stream_generated_query` for a generated query. On `RiffDbClient` the
corresponding methods are `stream_named_application_query` and
`stream_generated_query`. Each `next_page().await?` fetches one bounded page
and returns `None` after the last one. Drop the stream to stop early.

```rust,ignore
let pages = client
    .stream_generated_query(query, QueryOptions::new(), &metadata)
    .with_max_pages(8)
    .collect_pages()
    .await?;
```

Both `NamedQueryPageStream` and `GeneratedQueryPageStream` require an explicit
`with_max_pages(n)` before `collect_pages()`. The budget counts pages already
read and must be in `1..=MAX_STREAMED_QUERY_PAGES` (1,024). An invalid or
missing collection budget returns `ApplicationClientError::InvalidInput`
before fetching. If the last allowed page has a continuation, collection
returns the same error without fetching another page or returning a partial
collection. Manual iteration defaults to the hard limit. Each page retains
the query's own bounds and the 65,534-row and 4 MiB wire ceilings.

The first page pins the endpoint, query identity and application head.
Streams use the bounded server-streaming `ApplicationQueryService.StreamQuery`
RPC (up to 256 pages per RPC, falling back transparently to unary
`ExecuteQuery` if a server returns `UNIMPLEMENTED`). A typed starting cursor
applies only to the initial request, and any emitted `next_cursor` remains
resumable through unary `ExecuteQuery`. If the server can no longer serve the
pinned snapshot or the response identity or head changes, the stream fails.
Start a new query to read a newer snapshot. Each page still requires current
authorization and row-policy enforcement.

### Optional bounded application session

Rust generated clients expose `open_bounded_session` as an explicit multiplexed
transport option. Unary application RPCs remain the default. The call takes
the SHA-256 identity of the exact canonical `riffdb.application.lock.json` that
produced the generated client; the generated module supplies its compiled
contract and query-module identities itself.

```rust,ignore
let application_lock_hash = load_reviewed_application_lock_hash()?;
client.open_bounded_session(application_lock_hash).await?;
assert!(client.bounded_session_enabled());
// Before a controlled colocated-server shutdown:
client.close_bounded_session();
```

The session is transport multiplexing only. Every command and query is still
independently authenticated, authorized, bounded, and executed through the
ordinary application service. Stream order grants no transaction, snapshot,
freshness, or command ordering: use generated `*_after_commit` methods for
causal reads exactly as on unary transport. Command retries retain the original
idempotency input, and stream loss retains the existing `OutcomeUnknown`
classification when the durable result cannot be resolved.

One session is bound to one database, credential presentation, exact contract,
and finite set of query modules. Metadata or application-identity drift fails
closed. Each session permits up to 128 in-flight operations. Active session
operations also share the server-wide concurrency limit with unary requests.
Response state, cancellation state, total lifetime work, and output stalls are bounded.
There is no automatic fallback after a session has opened. If establishment is
unavailable, the application may deliberately keep the unchanged unary client;
diagnostics and benchmarks must report which transport was selected.
`close_bounded_session` explicitly ends the request stream, releases pending
operations under the ordinary uncertainty rules, and returns the facade to
unary transport. Drop the client or call it before waiting for a colocated
server's graceful shutdown.

Operational applications can preflight the exact authorized server feature
registry with `StableApplicationClient::preflight_application_features` before
constructing the generated facade. An unavailable feature never authorizes a
client-side scan or filter. See [Generated Operational
Queries](../getting-started/OPERATIONAL-QUERIES.md).

Generated entity and outcome decoders consume every wire field exactly once.
An `optional<T>` field maps a wire null to `None` and a present value to
`Some(T)` through the same typed decoder used for required fields. This applies
to command outcomes as well as query results; application code never probes or
removes a field by its compiler ID. For commands declaring a three-state
`patch<T>` input (`ADR-0453`), generated input structs expose
`riffdb_client_rust::Patch<T>` (`Patch::Keep`, `Patch::Clear`, `Patch::Set(value)`,
defaulting to `Patch::Keep`).

Application Source V4 also generates typed durable event consumers and live
named queries. Event deliveries retain exact lease evidence for generated
acknowledge and negative-acknowledge methods. Live updates use a closed union;
persist each applied cursor and clear retained results on `Terminal`. See
[Reactive Application Clients](../reactive/CLIENTS.md).

Generated command batch methods accept `GeneratedBatchOptions` concurrency
from 1 through 384 and at most 4,096 inputs. The setting bounds independent
in-flight items; each public `ExecuteBatch` request still carries at most 16
ordinary commands, with separate identities, outcomes, and recovery. At the
maximum, Rust opens at most 24 bounded transport exchanges; it does not create
one 384-command RPC or application transaction.

## Retry rule

Use one caller-owned idempotency key for one logical command and retain it until
the outcome is known. The stable client may retry only according to its bounded
attempt policy. `OutcomeUnknown` means the server result could not be resolved;
it does not mean the command failed.

When a command's submissions end in uncertainty, the client offers the exact
request it submitted, input included, once to the server's `RecoverOutcome`
call before it reports `OutcomeUnknown`. The server derives the idempotency key
and the canonical input hash from that request with its own admission code, and
answers only for it: a stored outcome of the same input is returned as the
command's result, and a record the same key holds for different input is the
ordinary idempotency-key-reuse error, never the other request's outcome. A
pending or absent record leaves the outcome unknown. The call never admits,
reserves, or executes, and it is authorized as executing the command would be.

Generated commands, symbolic commands, batch items that re-enter one at a time,
and the generated CLI recover through the same routine, and so do the Go,
TypeScript, and Python bindings through the driver host. A caller states
nothing about recovery: `ApplicationCommand::new(name,
expected_contract_version, input)` has no recovery argument. Kernel saga
operations store no command outcome; an uncertain saga operation reports
`OutcomeUnknown` and is resolved by reading the saga by its identity.

A generated Rust saga facade calls the `StableApplicationClient` saga methods
directly. `start_<saga>(&input, wait)` returns a `ClientStartSagaResult`;
`get_<saga>`, `await_<saga>(saga_id, wait)`, `cancel_<saga>` and
`resume_<saga>` return `Option<ClientSagaInstanceView>`, where `None` means no
visible instance has the identity. A wait above 30 seconds is refused with
`InvalidInput` before anything is sent, and cancel takes only the saga
identity. Only `start_saga` takes an expected contract version; `get_saga`,
`await_saga`, `cancel_saga` and `resume_saga` take none, and the view's
`contract_version` and `plan_hash` report the version and saga plan the
instance was started under. A generated `start_<saga>` returns
`ApplicationClientError::InvalidResponse` when the view names another version
or saga plan than its `CONTRACT_VERSION` and `<SAGA>_SAGA_PLAN_HASH`, through
`ClientStartSagaResult::ensure_identity`. See
[Invoking, awaiting, cancelling, and resuming sagas](../contracts/WORKFLOWS.md#invoking-awaiting-cancelling-and-resuming-sagas).

Contextual reactions are resolved differently, because the server, not the
caller, binds a reaction command's idempotency value from its causation token.
When `execute_contextual_reaction` or `execute_generated_contextual_reaction`
ends in uncertainty, the client re-executes the same reaction, with the same
causation token, selection, and command, under a fresh request ID. The server
derives the same key and returns the outcome it stored, with `replayed` set and
the original commit sequence, so the command commits once; a reaction that was
never admitted executes once. Only an uncertain result is re-executed, at most
three dispatches in all within one request deadline, and a reaction still
uncertain reports `OutcomeUnknown`. A re-execution's answer is returned as
itself only when it is a replayed outcome, `CommandExecutionFailed`, or
`IdempotencyKeyReuse`; any other answer, such as `FollowerMode` from a node
demoted after the commit or `AuthorizationDenied`, reports `OutcomeUnknown`,
because it says nothing about the first dispatch. Reactions are never offered to
`RecoverOutcome`. The Go, TypeScript, and Python bindings reach this path
through the driver host. The server runs a reaction whose lease has expired or
was redelivered replay-only: an outcome already stored for that reaction,
principal, and command is returned, a reaction whose admission is still
pending reports `OutcomeUnknown` and is never resumed, and a reaction with no
stored outcome is refused as unauthorized. A redelivered event with a live
lease completes a pending reaction once. Another principal presenting the token receives no
outcome.

The lost submission usually leaves a closed connection behind. A recovery call
that this connection refuses locally never reached a server, so the client
issues it again on a fresh connection, at most three dispatches in all. A call
that was sent is not repeated, whatever its result. The whole recovery is
bounded by one request deadline of the channel, and the command itself is never
resubmitted by recovery. A server that predates `RecoverOutcome` answers
`Unimplemented`; the client reports that as `ProtocolFailureKind::
OutcomeRecoveryUnsupported` ("the server does not support outcome recovery;
upgrade the server") with the outcome still uncertain, and tries nothing else
in its place.

## Migration administration

Contract migration is a kernel administration surface, not generated
application API. The stable facade exposes `CheckContractMigration`,
`ApplyContractMigration`, `generate_contract_migration_operation_id`, and the
three migration client methods. Construct one immutable submission and reuse it
across bounded retries; only the outer request ID changes.

```rust,ignore
let check_id = generate_contract_migration_operation_id()?;
let check = CheckContractMigration::new(
    check_id,
    candidate_bundle.clone(),
    migration_bundle.clone(),
)?;
let checked = client
    .check_contract_migration_with_retry(&check, attempts, &metadata)
    .await?;

let apply_id = generate_contract_migration_operation_id()?;
let apply = ApplyContractMigration::new(
    apply_id,
    candidate_bundle,
    migration_bundle,
    reviewed_migration_hash,
)?;
let accepted = client
    .apply_contract_migration_with_retry(&apply, attempts, &metadata)
    .await?;
```

Check and apply require different operation IDs because their canonical input
identities differ. After an uncertain apply, retain the apply ID and call
`get_contract_migration_operation` after the selected database reopens. The
current Go, TypeScript, and Python facades intentionally do not expose this
administrative surface.

## Public API

The built handbook publishes Rustdoc only for `riffdb-client-rust`. See the
[Rust API reference](../reference/RUST-API.md). Internal workspace crates are
implementation boundaries, not supported application APIs.


For local credential diagnostics,
`load_protected_bearer_credential_diagnosed(path)` returns the original
protected-open failure with a closed `BearerCredentialFileCause`. Its `kind()`
preserves the classification returned by `load_protected_bearer_credential`;
existing callers retain that API and behavior. `cause()` distinguishes missing
or unreadable files, nonregular targets, wrong ownership, group/other access,
replacement during open, invalid length/presentation, and unavailable effective
user evidence. Diagnostics contain no path, file metadata values, or token.
Use the typed cause instead of re-reading filesystem state after rejection.
The same ownership, permission, identity, bounded-read and presentation checks
remain mandatory.

## Optional trace correlation

`CallMetadata::with_trace_parent(TraceParent::new(value)?)` propagates a caller's
W3C trace identity through the existing transport metadata. Bootstrap metadata
supports the same optional field. Values must be exact version-00 W3C headers:
55 lowercase ASCII characters, nonzero trace and parent span IDs, and a two-digit
flags byte. Values and parse failures never echo the header. Invalid values fail
locally; the server ignores duplicate or malformed wire context. Baggage and
tracestate are not propagated. Trace identity grants no authority and cannot
force server sampling; configure server exports as described in
[Configuration](../configuration.md#optional-otlp-logs-and-request-traces).
