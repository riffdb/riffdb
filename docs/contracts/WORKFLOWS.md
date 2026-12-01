# Workflow Transitions and Fenced Leases

RiffDB workflow operations are compiled commands, not a lock API. They use the
same authorization, idempotency, provenance, commit, and recovery path as every
other application mutation. There is no generic compare-and-swap, entity
editor, caller clock, or scheduler bypass.

For the bounded worker protocol that safely composes these commands with named
queries or durable events, see [Bounded Workflow Schedulers](SCHEDULERS.md).

## Declare the workflow state

```riff
enum WorkState { Queued, Running, Complete }

entity WorkItem {
  key (organization_id: uuid, work_id: uuid)
  field state: WorkState
  field lease_owner: optional<uuid>
  field lease_expires_at: optional<timestamp>
  field lease_fence: u64
  field lease_attempts: u64
}

workflow WorkLifecycle {
  entity WorkItem
  state state
  initial Queued
  transition Start from (Queued) to Running
  transition Finish from (Running) to Complete
  lease execution {
    owner lease_owner
    expires_at lease_expires_at
    fencing_token lease_fence
    attempts lease_attempts
    duration_seconds (5, 900)
  }
}
```

`initial` is the only ordinary-create path for a workflow state. The compiler
injects the named enum value into every ordinary or bounded-collection create;
the command has no input or `set` operation that can choose a different state.
Without `initial`, an ordinary create cannot construct the required workflow
state field. Portable restoration is a separate, operator-authorized operation
and does not widen normal application commands.

A declared transition may return to the same state. This is useful for
revision-checked operations such as rotating a session token while the session
remains `Active`. A self-transition still requires the exact observed revision,
checks the declared source state, returns the declared stale/illegal outcomes,
and advances the entity revision only with the atomic mutation.

The owner and expiry fields must be `optional<uuid>` and
`optional<timestamp>`. The fence is `u64`; the optional attempt field is also
`u64`. Lease fields must be distinct non-key fields. Duration bounds are
inclusive, nonzero seconds and cannot exceed 86,400 seconds.

New rows receive their workflow state from `initial`. They initialize the
optional owner and expiry to null and must explicitly initialize the fence and
attempt counters. The first successful claim advances the fence from zero to
one.

## Claim work

```riff
command ClaimWork {
  input request_key: string<128>
  input organization_id: uuid
  input work_id: uuid
  input owner_id: uuid
  input duration: u64
  input expected_revision: u64
  idempotency_key request_key

  mutate WorkItem(organization_id, work_id) as work else Missing {}
  lease claim execution on work owner owner_id duration_seconds duration revision expected_revision
    stale StaleRevision {}
    unavailable AlreadyClaimed {}
    invalid InvalidDuration {}
    exhausted LeaseCounterExhausted {}

  return Claimed { work: work }
}
```

Claim requires an exact observed entity revision. It succeeds only for an
unowned lease or one whose expiry is at or before the admitted transaction
time. Success increments the nonzero fence and, when declared, the attempt
counter. Counter or timestamp overflow returns the declared `exhausted`
outcome without mutation.

The owner, duration, revision, and fencing-token expressions used by lease
operations must be direct, typed command inputs. RiffDB rejects computed or
implicitly substituted values. Generated application bindings therefore make
the exact concurrency evidence required method parameters.

On the declared success outcome, generated clients also return a bounded
`workflow_revisions` collection. Each item names the source binding and its
exact successor entity revision. Callers feed that revision into the next
transition, renewal, release, expiration, or fenced business command; they do
not re-read the entity or guess from a commit sequence. Non-success outcomes
return an empty collection. Same-key replay returns the identical successor
revision because the accepted input and persisted outcome are identical.

For example, a successful `ClaimWork` called with `expected_revision = 7`
returns `{ binding: "work", revision: 8 }` alongside `Claimed`. Revision
overflow fails closed as an invalid generated response and never wraps.

> [!NOTE]
> **Entity `revision` vs. selectable RiffQL fields:** The workflow/entity `revision` checked by `transition` and `lease` statements (and returned in `workflow_revisions` on transition and lease command outcomes) is authoritative storage metadata, not an implicit RiffQL column on `entity`. RiffQL `return` projections can select only explicitly declared `field` members of an entity (`RDB-Q0006` rejects undeclared field names such as `revision` unless the entity itself declares `field revision: u64`). Every newly created entity starts at initial revision `1` by protocol (`expected_revision = 1` for the first `transition` or `lease` operation after `create`; ordinary `create` commands do not emit `workflow_revisions` entries), and each subsequent `transition` or `lease` command returns its updated successor revision in `workflow_revisions` (or via bounded scheduler handoff) rather than through an undeclared `revision` column in RiffQL.

## Renew, release, expire, and protect work

The remaining operations form a closed family:

```riff
lease renew execution on work owner owner_id fencing_token token duration_seconds duration revision expected_revision
  stale RenewStale {} invalid WrongHolder {} expired LeaseExpired {} exhausted LeaseCounterExhausted {}

lease release execution on work owner owner_id fencing_token token revision expected_revision
  stale ReleaseStale {} invalid WrongHolder {}

lease expire execution on work revision expected_revision
  stale ExpireStale {} active LeaseStillActive {}

lease fence execution on work owner owner_id fencing_token token revision expected_revision
  stale WorkStale {} invalid WrongHolder {} expired LeaseExpired {}
```

- `renew` requires the current owner, fence, revision, and an unexpired lease;
  it computes a new expiry from transaction time and the checked duration.
- `release` requires the current owner, fence, and revision; it clears owner and
  expiry but never rolls the fence backward.
- `expire` requires the exact revision and succeeds only after the recorded
  expiry. Time passing alone never mutates authoritative state.
- `fence` performs no lease-field mutation. It proves that ordinary protected
  work is still held by the exact owner, fence, and revision before the other
  command effects can commit.

Every command that mutates an entity with a declared lease must execute a lease
operation for that binding, either once at the top level or once inside every
`apply` arm of a `decide` statement on that binding. Omitting the fence is a
compiler error. This prevents a generated caller from accidentally writing
around the lease. Creation remains possible so the initially unowned row can be
established.

## Time, retries, and authority

Lease expiry uses only the service-observed transaction time sealed at command
admission. The deterministic runtime never reads the operating-system clock or
randomness. Retry and recovery reuse the persisted observation, so the same
idempotency identity cannot acquire a different expiry or service-owned value.

A lease is state, not authority. Possessing an owner ID or fencing token never
grants command permission. Every claim, renewal, release, expiration, and
protected action is authenticated and authorized under current capability
facts. Avoid placing lease evidence in logs or public diagnostics.

Aggregate lease fences are also distinct from database-history incarnation and
future replication leadership epochs. They are never interchangeable and a
future promoted leader must validate both routing/leadership evidence and the
aggregate's current fence.

## Failure model

All business failures are declared outcomes and commit with zero mutations.
Concurrent changes are transaction-current dependencies: RiffDB either commits
the exact checked operation, reevaluates within its bounded retry policy, or
returns the declared stale outcome. It never silently substitutes a newer
revision or token for the caller.

## Compiled multi-step durable sagas

When a workflow must coordinate independent compiled commands across multiple
aggregates or partitions without distributed two-phase locks, declare a
contract-level `saga`. Its `execution_role` names a contract `role` that must
grant every forward and compensating command the saga references; the
compiler refuses the saga otherwise. The step commands themselves
(`ReserveInventory`, `ChargeWallet`, and so on) are ordinary contract
commands, omitted here:

```riff
role CheckoutOrchestrator {
  commands (
    ReserveInventory,
    ReleaseInventory,
    ChargeWallet,
    RefundWallet,
    ConfirmOrder
  )
}

saga CheckoutOrder {
  partition_by order_id
  input idempotency_key: string<128>
  input saga_id: uuid
  input order_id: u64
  input sku: u64
  input user_id: u64
  input quantity: u64
  input amount: u64
  input reject_order: bool
  idempotency_key idempotency_key
  execution_role CheckoutOrchestrator

  step reserve {
    command ReserveInventory(idempotency_key, sku, quantity)
    compensate ReleaseInventory(idempotency_key, sku, reserve.reserved_qty)
    on Reserved (effectful) => next charge
    on OutOfStock (no_effect) => abort OrderOutOfStock { order_id: order_id }
    on MissingInventory (no_effect) => abort OrderOutOfStock { order_id: order_id }
  }

  step charge {
    command ChargeWallet(idempotency_key, user_id, amount)
    compensate RefundWallet(idempotency_key, user_id, charge.charged_amount)
    on Charged (effectful) => next confirm
    on InsufficientFunds (no_effect) => compensate OrderRolledBack { order_id: order_id }
    on MissingWallet (no_effect) => compensate OrderRolledBack { order_id: order_id }
  }

  step confirm {
    command ConfirmOrder(
      idempotency_key,
      order_id,
      sku,
      user_id,
      quantity,
      amount,
      reject_order
    )
    on Confirmed (effectful) => complete OrderCompleted {
      order_id: confirm.order_id,
      charged_amount: charge.charged_amount
    }
    on OrderRejected (no_effect) => compensate OrderRolledBack {
      order_id: order_id
    }
    on OrderAlreadyExists (no_effect) => compensate OrderRolledBack {
      order_id: order_id
    }
  }
}
```

Generated Go, Python, and TypeScript saga starts require a caller-owned
idempotency key. Retain it with the start input so a retry after an uncertain
outcome can recover the same saga. A saga identifier reserved by a different
admission returns the same key-reuse refusal as conflicting start input.

### Static safety and compensation rules

- **Finite acyclic step graph**: A saga declares between 1 and 16 steps in
  strict topological order with no loops, recursion, or wall-clock sleeps.
- **Exhaustive outcome routing**: Every `step` must match every outcome variant
  of its forward command, classify the branch as `effectful` or `no_effect`,
  and choose an explicit transition (`next <step>`, `complete`, `compensate`,
  `abort`, or `abort_uncompensated`).
- **Compiler-verified disposition**: A branch that mutates entities, emits
  domain events, or enqueues outbox messages cannot be marked `no_effect`, and
  a pure zero-mutation rejection outcome cannot be marked `effectful`.
- **Reverse LIFO compensation**: Every step that has an `(effectful) => next <step>`
  branch must declare a `compensate <Command>` block whenever any subsequent
  step can trigger `compensate`. Compensation runs in strict reverse order over
  previously committed `effectful` steps only.
- **Fenced two-phase step invocation**: Before invoking a forward or
  compensating command, the coordinator persists a fenced pending step record
  carrying a deterministic step idempotency key and request digest. After crash
  or lease takeover, the recovering worker resolves that exact idempotency
  identity before re-executing any command, preventing duplicate step commits.
- **Fenced step commit**: A step command commits only while the saga still
  carries the fencing token and the pending step its executor held. A command
  from an executor that lost the saga, to a lease takeover, a resume, or a
  cancel, is refused inside the commit transaction and writes nothing: no
  outcome, no audit record, no events. The executor that now holds the saga
  runs the step under the same idempotency identity.

Under Standard durability, saga admission, lease claims, and fenced state
updates use the group durability journal. Each acknowledged update carries
its Changelog V3 receipt and can be recovered before the next redb checkpoint.
Hardened durability commits those updates directly to redb.

The daemon reports `saga_worker` if the recovery worker cannot start. During
operation, the worker logs the stage of a failed pass and retries on its normal
polling schedule. Worker diagnostics carry no saga identities or payloads.

### Invoking, awaiting, cancelling, and resuming sagas

Applications interact with compiled sagas through generated SDK facades
(`start_<saga>`, `get_<saga>`, `await_<saga>`, `cancel_<saga>`,
`resume_<saga>`), MCP tools, or the `riffdb saga` CLI:

```bash
riffdb saga start --name CheckoutOrder \
  --input '{"idempotency_key":"checkout-901","order_id":901,"sku":701,"user_id":802,"quantity":2,"amount":100}' \
  --await-millis 5000

riffdb saga get --saga-id 018f0000-0000-7000-8000-010203040506
riffdb saga await --saga-id 018f0000-0000-7000-8000-010203040506 --await-millis 5000
riffdb saga cancel --saga-id 018f0000-0000-7000-8000-010203040506
riffdb saga resume --saga-id 018f0000-0000-7000-8000-010203040506
```

Every generated binding (Rust, Go, TypeScript, Python) exposes the same five
operations and sends the request the Rust client sends:

| Operation | Takes | Returns |
| --- | --- | --- |
| `start` | the saga input, an optional wait | disposition and instance view |
| `get` | the saga identity | the instance view, or absent |
| `await` | the saga identity, a required wait | the instance view, or absent |
| `cancel` | the saga identity only | the instance view, or absent |
| `resume` | the saga identity | the instance view, or absent |

- **Wire shape.** The command name is the compiled saga name. The operation is
  `__saga_op`, the identity is `saga_id`, and the wait is `__await_millis`.
  Each hint has only this spelling: `await_millis` is an ordinary saga input
  name, and a named `__saga_<op>__<Name>` command is refused as invalid input.
  The by-identity `__saga_<op>__` form with an empty suffix is the operator
  CLI's path.
- **Contract versions.** Only `start` binds a contract version: it is checked
  against the serving window and pins the instance to that version and its
  saga plan. `get`, `await`, `cancel`, and `resume` act on an instance that is
  already pinned. They carry no expected contract version and get no
  serving-window check, so a facade generated for an older version that is
  still served reads, cancels, and resumes its sagas after a newer version is
  activated. Each answers with the instance's own identity, never the active
  version's.
- **Saga name.** A `get`, `await`, `cancel`, or `resume` sent under a compiled
  saga name must name the instance's saga. Another saga's name is refused as
  invalid input before anything is written.
- **Waits.** A wait is a Rust `Duration`, a Go `time.Duration`, a Python
  `timedelta`, or TypeScript `bigint` milliseconds. A wait above 30 seconds is
  refused before anything is sent.
- **Cancel.** Cancel carries no idempotency key. Repeating it under the same
  saga identity is its recovery and returns the same terminal view.
- **Absent view.** The absent value (Rust `None`, Go `nil`, TypeScript `null`,
  Python `None`) means no visible instance has the identity, and nothing else.
- **View.** `status` is one of `running_forward`, `compensating`, `completed`,
  `aborted_clean`, `aborted_uncompensated`, `compensated`, `blocked_retryable`,
  `blocked_authority`, and `compensation_failed`. `disposition` is one of
  `admitted`, `replayed`, and `observed`. Any other value is an invalid
  response error. `contract_version` and `plan_hash` (64 lowercase hex digits)
  name the version and saga plan the instance was started under. A `start`
  facade checks them in every binding: a start view that names another version
  or saga plan than the facade's generated constants is an invalid response
  error, the same on every transport. For `get`, `await`, `cancel`, and
  `resume` they are data about the instance: no binding checks them against
  its generated constants, so they may differ from the facade's own version.
  An uncertain `cancel` or `resume` is still reported as outcome unknown.

A saga with a known failed compensation remains in `CompensationFailed` when
cancelled or resumed. Both operations return the same retained failure and
step ledger. The compensating command has a fixed idempotency identity, which
resolves to its recorded outcome.

**Resume.** `resume_saga` restarts a parked saga (`BlockedAuthority` or
`BlockedRetryable`). On a saga that is running it is authorised, returns the
current state, and changes nothing: it does not interrupt the worker executing
the saga. Which capability the saga runs under afterwards follows one rule:

- The capability the saga already retains may always resume it.
- A different capability may resume it only if its grant is no wider than the
  retained one in every dimension (scopes, permissions, field visibility, row
  policy, export, re-import and vector-inspection grants, scan bound, approval
  requirements) and it has the same actor kind and audience. A wider
  capability is denied with `AuthorizationDenied`, whatever the saga's state.
  Sharing a principal id with the saga's owner grants nothing.
- A different, no-wider capability becomes the saga's retained authority only
  when the saga is `BlockedAuthority`. Expiry is not compared, so a renewed
  capability can take over from an expired one; every step still checks that
  the retained capability is currently valid.

**Cancel.** `cancel_saga` records a durable cancel request and starts reverse
compensation as soon as no step is pending. A saga with committed effectful
steps ends `Compensated`, not `AbortedClean`, once each has been compensated;
`AbortedClean` means no effectful step had committed.

When the saga is `BlockedAuthority` with a forward step pending, one cancel
call settles that step. In a single storage transaction, ordered with every
command commit, cancel checks whether the step has a durable outcome:

- If the step committed, or failed terminally, nothing is dropped. The saga
  moves to `Compensating`, the step is recorded, and it is compensated with
  the others.
- If the step has no outcome, cancel drops it. The drop is final: a command
  for that step that is still queued, or that an executor which lost the saga
  submits later, is refused when it tries to commit and changes nothing. The
  saga moves to `Compensating` if an earlier step had an effect, and otherwise
  ends `AbortedClean` in the same call.
- If the transaction cannot be completed, cancel changes nothing and returns a
  retryable error (`StorageUnavailable`, or the request's own deadline or
  cancellation). Retry it.

Cancel never drops a compensating step, and never drops the pending step of a
saga that is not `BlockedAuthority`.

**Whose authority compensation runs under.** Every cancel that is accepted
also decides the capability the saga runs under afterwards, by the rule
`resume_saga` uses:

- If the caller's capability is the one the saga retains, or a different one
  whose grant is no wider in every dimension and that has the same actor kind
  and audience, it becomes the saga's retained capability. Compensation then
  runs under the canceller's capability, so a saga whose own capability was
  revoked or has expired terminates through that one cancel call.
- If the caller's capability is wider, which is the usual case for an unscoped
  orchestrator cancelling another principal's saga, the cancel is still
  recorded and the blocked step is still dropped, but the retained capability
  is left as it was. Authority never widens. If the retained capability can no
  longer be authorised, the saga parks `BlockedAuthority` on the compensating
  step until a no-wider capability resumes or cancels it.

Each compensating command still passes ordinary command authorization under
the saga's capability. A canceller whose capability is no wider but cannot
execute a compensating command, for example because it does not cover that
step's partition, leaves the saga parked `BlockedAuthority` with
`diagnostic_reason` naming the denial. Because authority only narrows, a
capability that could execute the command is then wider than the saga's and
cannot take it over: cancel with a capability that covers every step the saga
has committed. A saga blocked before any step had an effect needs no
compensation and ends with the cancel call whoever cancels it. A revoked or
expired capability never authorises another step.

While a saga is not terminal, `riffdb contract retire-before` refuses the
versions it is pinned to. Cancelling a blocked saga is how an operator
releases them.

**Cancelling a running saga.** Cancel supersedes the executor that is driving
the saga. A step that executor has in flight is refused at commit: it applies
nothing and stores no outcome. When the superseded executor's lease expires
(up to 30 seconds), the saga is claimed again, the step runs under the same
idempotency identity, and the saga then compensates it. A cancelled running
saga can therefore show no progress for one lease period, and its pending step
still commits once before it is compensated.

### Compensation authority on catalog V3 stores

The rules above, from **Whose authority compensation runs under** on, describe
a catalog V2 store. On a catalog V3 store (`ADR-0381`) each committed step
records the capability and revision that authorised it, and compensation runs
under that record instead of the saga's current capability. The record is the
capability the step's own commit was audited under. A step whose commit is
found again after a restart or a resume is recorded with that capability, even
when a resume has since given the saga a renewed one:

- A compensating step is authorised against the stored grant and principal
  facts of the capability pinned on the step it undoes. That capability may
  since have been revoked or have expired: the step is still undone, with row
  policy evaluated on the facts the capability carried when it authorised the
  step. The pin authorises only the compensation the saga plan declares for
  that step, with the input derived from the saga's own record. It never
  authorises a forward step: a revoked or expired capability still stops all
  forward work.
- Cancel never changes the saga's authority, whoever cancels. An unscoped
  orchestrator that cancels another principal's saga therefore terminates it
  in one call when every committed step can be undone.
- Resume of a `Compensating` saga makes no authority comparison and changes no
  authority.

A compensation that cannot proceed parks the saga `CompensationFailed` with one
of four reasons. `diagnostic_reason` names it by its symbolic name, for
example `compensation of step 0 cannot proceed: no_handler`. Compensation stops at the first
such step; earlier steps are not undone out of order.

| Reason | Meaning | Exit |
|---|---|---|
| `OutcomeNotSuccess` (`outcome_not_success`) | The compensating command returned a non-success outcome. | Abandon. Resume changes nothing. |
| `DeniedUnderPin` (`denied_under_pin`) | The pinned capability's stored grant does not cover the compensation. Nothing committed. | Resume re-drives the same step under the same idempotency identity, or abandon. |
| `NoHandler` (`no_handler`) | The step has an effect but declares no compensation. | Abandon. |
| `AuthorityUnderivable` (`authority_underivable`) | No capability could be pinned on the step. Before 1.0 no release writes this reason (it was set only by the removed offline conversion); a store holding it is read as recorded. | Abandon. |

**Abandon.** An operator ends a `CompensationFailed` saga with the
administration RPC `AdminService/AbandonSaga` or the CLI:

```bash
riffdb saga abandon --saga-id 018f0000-0000-7000-8000-010203040506 \
  --reason "refund issued manually by finance"
```

Abandon is not available over MCP or the application SDKs. The caller must be
an unscoped orchestrator of the saga's role in the saga's tenant, which means
partition scope `all` and no row policy. A scoped principal, even the saga's
owner, is refused with `AuthorizationDenied`. Abandon is refused with a
validation error for any saga that is not `CompensationFailed`, because its
compensation can still run. The reason must be 1 to 1,024 bytes.

Abandon, the four reasons above and compensation under the pinned capability
exist on every store this release opens, because it creates and opens only
catalog V3 stores. A catalog V2 store is another release's store: it is refused
at start-up and never converted (see the saga rows note in
[upgrade and removal](../upgrade-removal.md)).

Abandon runs no command. In one fenced transition it ends the saga as
`AbortedUncompensated` and records:

- the operator's principal and capability id;
- the reason;
- the time;
- the committed effectful steps left uncompensated.

Service-audit rows record the same before and after the transition. Repeating
the call returns the recorded abandon and writes nothing. An abandoned saga is
terminal and no longer holds back `riffdb contract retire-before`.

Wait windows are bounded (`<= 30,000 ms`). If a saga is still running when the
wait window elapses—or if a client disconnects—the saga continues executing
durably in the background and returns its current status handle (`RunningForward`
or `Compensating`). Explicit cancellation is always an authenticated operation
(`cancel_saga`), never an implicit side effect of a dropped connection.
