# Reliable Cross-System Authorization Writes

When an application stores domain entities in RiffDB and stores fine-grained
relationship tuples in an external authorization engine such as OpenFGA,
creating an entity and granting its initial ownership tuple are **two
independent writes across two systems**:

1. Commit the entity in RiffDB (`CreateTodo`).
2. Write the ownership tuple `(user:<creator>, owner, todo:<todo_id>)` in
   OpenFGA.

Performing those writes sequentially inside an HTTP handler creates a classic
dual-write hazard: if the process crashes, restarts, or encounters a network
timeout between step 1 and step 2, the `Todo` exists in RiffDB with no OpenFGA
ownership tuple—leaving an inaccessible orphan record. Reversing the order
inverts the failure mode: crashing after OpenFGA leaves a dangling authorization
tuple pointing at a nonexistent entity.

RiffDB's **atomic domain events (durable outbox)** and **compiled workflow
leases** eliminate this gap without distributed two-phase commit.

## Architecture overview

1. **Authoritative commit + durable outbox intent**: `CreateTodo` creates the
   `Todo` entity in state `AuthzSyncState.Pending` and emits `TodoAuthzIntent`
   **in the same atomic RiffDB commit**. Either both commit or neither commits.
2. **At-least-once durable delivery**: A `.riffr` durable event consumer tails
   `TodoAuthzIntent`, writes the OpenFGA tuple **idempotently**, confirms sync
   in RiffDB via `ConfirmTodoAuthzSynced`, and acknowledges the event lease only
   after both succeed.
3. **Automatic crash recovery**: If the worker crashes at any point before
   acknowledgement, the lease expires and RiffDB redelivers `TodoAuthzIntent`
   from the retained checkpoint.
4. **Bounded reconciliation**: A periodic sweeper queries rows still in
   `Pending` past a staleness window, claims a fenced workflow lease, and
   repairs missing tuples even if a consumer was reset or outbox retention
   elapsed.
5. **Explicit TOCTOU protection**: Mutations check authorization and defend
   against concurrent revocation between check and commit via revision fencing
   and authorization epochs.

## 1. Contract with atomic outbox intent and workflow lease

Declare an explicit `AuthzSyncState` workflow on the entity and emit a
partitioned `TodoAuthzIntent` event inside `CreateTodo`:

```riff
contract TodoAuthzOutbox version 1 {
  enum AuthzSyncState { Pending, Synced, Revoked }
  enum SyncJobState { Pending, Completed }

  entity Todo {
    key (org_id: uuid, todo_id: uuid)
    field owner_id: uuid
    field title: string<128>
    field due_date: optional<date>
    field revision: u64
    field authz_epoch: u64
    field authz_state: AuthzSyncState

    index by_authz_state (org_id, authz_state, todo_id)
  }

  entity TodoAuthzSyncJob {
    key (org_id: uuid, todo_id: uuid)
    field job_state: SyncJobState
    field sync_lease_owner: optional<uuid>
    field sync_lease_expires_at: optional<timestamp>
    field sync_lease_fence: u64
    field sync_lease_attempts: u64
  }

  workflow TodoAuthzLifecycle {
    entity Todo
    state authz_state
    initial Pending
    transition ConfirmSynced from (Pending) to Synced
    transition MarkRevoked from (Pending, Synced) to Revoked
  }

  workflow TodoAuthzSyncLease {
    entity TodoAuthzSyncJob
    state job_state
    initial Pending
    transition CompleteSyncJob from (Pending) to Completed
    lease authz_sync {
      owner sync_lease_owner
      expires_at sync_lease_expires_at
      fencing_token sync_lease_fence
      attempts sync_lease_attempts
      duration_seconds (5, 300)
    }
  }

  aggregate Todos {
    root Todo
    child TodoAuthzSyncJob
    partition_by org_id
    conflict_key (org_id, todo_id)
  }

  event TodoAuthzIntent {
    partition_by (org_id)
    org_id: uuid
    todo_id: uuid
    owner_id: uuid
    authz_epoch: u64
  }

  event TodoAuthzRevoked {
    partition_by (org_id)
    org_id: uuid
    todo_id: uuid
    owner_id: uuid
    authz_epoch: u64
  }

  command CreateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input owner_id: uuid
    input title: string<128>
    input due_date: optional<date>
    idempotency_key idempotency_key

    create Todo(org_id, todo_id) as todo
      else AlreadyExists { todo_id: todo_id }
    create TodoAuthzSyncJob(org_id, todo_id) as job
      else AlreadyExists { todo_id: todo_id }
    set todo.owner_id = owner_id
    set todo.title = title
    set todo.due_date = due_date
    set todo.revision = 1
    set todo.authz_epoch = 1
    set job.sync_lease_fence = 0
    set job.sync_lease_attempts = 0

    emit TodoAuthzIntent {
      org_id: org_id,
      todo_id: todo_id,
      owner_id: owner_id,
      authz_epoch: 1
    }

    return Created {
      todo_id: todo_id,
      revision: todo.revision,
      authz_epoch: todo.authz_epoch
    }
  }

  command ClaimPendingAuthzSync {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input worker_id: uuid
    input lease_seconds: u64
    input expected_revision: u64
    idempotency_key idempotency_key

    mutate TodoAuthzSyncJob(org_id, todo_id) as job
      else NotFound { todo_id: todo_id }
    lease claim authz_sync on job
      owner worker_id
      duration_seconds lease_seconds
      revision expected_revision
      stale StaleRevision {}
      unavailable AlreadyClaimed {}
      invalid InvalidDuration {}
      exhausted LeaseCounterExhausted {}
    return Claimed {
      todo_id: todo_id,
      fence: job.sync_lease_fence
    }
  }

  command ConfirmTodoAuthzSynced {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input expected_revision: u64
    idempotency_key idempotency_key

    mutate Todo(org_id, todo_id) as todo
      else NotFound { todo_id: todo_id }
    transition ConfirmSynced on todo
      revision expected_revision
      stale StaleRevision { current_revision: todo.revision }
      illegal AlreadyResolved { state: todo.authz_state }
    set todo.revision = todo.revision + 1
    return Synced { todo_id: todo_id, revision: todo.revision }
  }

  command RevokeTodoAccess {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input expected_revision: u64
    idempotency_key idempotency_key

    mutate Todo(org_id, todo_id) as todo
      else NotFound { todo_id: todo_id }
    transition MarkRevoked on todo
      revision expected_revision
      stale StaleRevision { current_revision: todo.revision }
      illegal AlreadyRevoked {}
    set todo.authz_epoch = todo.authz_epoch + 1
    set todo.revision = todo.revision + 1
    emit TodoAuthzRevoked {
      org_id: org_id,
      todo_id: todo_id,
      owner_id: todo.owner_id,
      authz_epoch: todo.authz_epoch
    }
    return Revoked {
      todo_id: todo_id,
      revision: todo.revision,
      authz_epoch: todo.authz_epoch
    }
  }

  command UpdateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input expected_revision: u64
    input expected_authz_epoch: u64
    input title: optional<string<128>>
    input due_date: patch<date>
    idempotency_key idempotency_key

    mutate Todo(org_id, todo_id) as todo
      else NotFound { todo_id: todo_id }
    require authz_active: todo.authz_state != AuthzSyncState.Revoked
      else AccessRevoked { todo_id: todo_id }
    require authz_current: todo.authz_epoch == expected_authz_epoch
      else AuthorizationStale { current_authz_epoch: todo.authz_epoch }
    require revision_matches: todo.revision == expected_revision
      else StaleRevision { current_revision: todo.revision }

    set todo.title = title ?? todo.title
    set todo.due_date = apply_patch(due_date, todo.due_date)
    set todo.revision = todo.revision + 1
    return Updated { todo_id: todo_id, revision: todo.revision }
  }
}
```

Add a bounded query to discover stuck `Pending` rows for reconciliation:

```riffql
query ListPendingAuthzTodos(
  $org_id: Todo.org_id,
  $after: Cursor?,
) {
  many todos from Todo
    where org_id == $org_id && authz_state == AuthzSyncState.Pending
    order by todo_id asc
    take 100 after $after

  return Found {
    todos: todos {
      todo_id
      owner_id
      revision
      authz_epoch
    }
  }
  outcomes Found
}
```

And declare a durable event stream in a `.riffr` reactive module:

```riffr
reactive TodoAuthzSync version 1 {
  stream TodoAuthzEvents($org_id: Todo.org_id) {
    partition (org_id = $org_id);
    event TodoAuthzIntent select (org_id, todo_id, owner_id, authz_epoch);
  }
}
```

## 2. Idempotent OpenFGA delivery and crash recovery

The outbox worker reads from the durable consumer `openfga-tuple-writer`,
writes the ownership tuple **idempotently**, marks the entity `Synced`, and
only then acknowledges the delivery lease:

```ts
import type { OpenFgaClient } from "@openfga/sdk";
import type { TodoAuthzOutboxClient } from "./generated/client.js";

async function writeOwnerTupleIdempotent(
  fga: OpenFgaClient,
  orgId: string,
  todoId: string,
  ownerId: string,
): Promise<void> {
  try {
    await fga.write(
      {
        writes: [
          {
            user: `user:${ownerId}`,
            relation: "owner",
            object: `todo:${orgId}/${todoId}`,
          },
        ],
      },
      {
        // OpenFGA >= 1.8 supports conflictOptions.onDuplicate = "ignore"
        conflict: { onDuplicateWrites: "ignore" },
      },
    );
  } catch (err: unknown) {
    // Fallback for OpenFGA versions without onDuplicateWrites: treat an
    // already-present identical tuple as a successful idempotent replay.
    const apiCode = (err as { apiErrorCode?: string })?.apiErrorCode;
    if (apiCode !== "write_failed_due_to_invalid_input") {
      throw err;
    }
    const existing = await fga.check({
      user: `user:${ownerId}`,
      relation: "owner",
      object: `todo:${orgId}/${todoId}`,
    });
    if (!existing.allowed) {
      throw err;
    }
  }
}

export async function runAuthzOutboxWorker(
  riff: TodoAuthzOutboxClient,
  fga: OpenFgaClient,
  orgId: string,
  signal: AbortSignal,
): Promise<void> {
  for await (const batch of riff.consumeTodoAuthzEvents(
    { org_id: orgId },
    "openfga-tuple-writer",
    { batchLimit: 32, leaseSeconds: 30, maximumWaitMs: 5_000, signal },
  )) {
    const ackReady = [];
    for (const delivery of batch.events) {
      const { org_id, todo_id, owner_id } = delivery.event;
      try {
        // 1. Idempotent external side effect in OpenFGA.
        await writeOwnerTupleIdempotent(fga, org_id, todo_id, owner_id);

        // 2. Record sync completion in RiffDB using an event-scoped idempotency key.
        const current = await riff.getTodo({ org_id, todo_id });
        if (current.value.outcome === "Found" && current.value.todo.authz_state === "Pending") {
          await riff.confirmTodoAuthzSynced({
            idempotency_key: `authz-sync:${delivery.eventId}`,
            org_id,
            todo_id,
            expected_revision: current.value.todo.revision,
          });
        }
        ackReady.push(delivery);
      } catch {
        // Negative-acknowledge with bounded backoff so other events can make progress.
        await riff.nackTodoAuthzEvents(
          { org_id: orgId },
          "openfga-tuple-writer",
          delivery,
          5_000,
        );
      }
    }

    // 3. Acknowledge only after OpenFGA write and state transition are durable.
    if (ackReady.length > 0) {
      await riff.ackTodoAuthzEventsBatch(
        { org_id: orgId },
        "openfga-tuple-writer",
        ackReady,
      );
    }
  }
}
```

### What happens on crash or interruption?

| Interruption point | State on restart | Recovery |
|---|---|---|
| Crash before `CreateTodo` commits | Neither `Todo` nor tuple exists | Client retries `CreateTodo` with the same `idempotency_key` |
| Crash after `CreateTodo`, before OpenFGA `write` | `Todo` is `Pending`; `TodoAuthzIntent` is unacknowledged | Consumer resumes at checkpoint (or after lease expiry), writes OpenFGA tuple, transitions to `Synced`, and acks |
| Crash after OpenFGA `write`, before `ConfirmTodoAuthzSynced` | Tuple exists in OpenFGA; `Todo` is still `Pending` | Redelivered `TodoAuthzIntent` replays `writeOwnerTupleIdempotent` (no-op), commits `ConfirmTodoAuthzSynced`, and acks |
| Crash after `ConfirmTodoAuthzSynced`, before `ack` | Tuple exists; `Todo` is `Synced`; event unacknowledged | Redelivered event replays idempotent OpenFGA write, sees `authz_state === "Synced"`, and acks cleanly |

## 3. Reconciling missing authorization tuples

Even with a durable outbox consumer, run a bounded reconciliation loop per
active organization to recover from misconfigured workers, expired event
retention, or accidental tuple deletion in OpenFGA:

1. Page through `ListPendingAuthzTodos` (`take 100 after $after`) with an
   explicit per-run page budget.
2. For each `Pending` todo, call `ClaimPendingAuthzSync` against its
   companion `TodoAuthzSyncJob` with a unique `worker_id` and bounded lease
   (`30` seconds). Fenced leases ensure only one reconciler repairs a given row
   at a time without requiring user-facing `UpdateTodo` commands to hold a
   background reconciliation lease.
3. Call `writeOwnerTupleIdempotent(fga, org_id, todo_id, owner_id)` and then
   `ConfirmTodoAuthzSynced` with the post-claim revision.
4. For periodic full drift audits (detecting tuples externally deleted from
   OpenFGA for `Synced` todos), walk a bounded primary-key or `by_owner` page
   in RiffDB and batch-check OpenFGA with `BatchCheck`, re-writing any missing
   owner tuple idempotently and logging an operator alert on unexpected drift.

## 4. Handling authorization changes between check and mutation (TOCTOU)

Checking OpenFGA (`fga.check(...)`) and executing a RiffDB command
(`riff.updateTodo(...)`) cannot share a cross-system lock. If another actor
revokes access between the `check` and the command commit, a naive handler will
still apply the edit.

Defend against this time-of-check-to-time-of-use (TOCTOU) window with three
explicit controls:

1. **Carry `expected_revision` and `expected_authz_epoch` into the command**:
   When revoking access, commit `RevokeTodoAccess` (incrementing `authz_epoch`
   and marking `authz_state = Revoked`) **before or alongside** deleting the
   OpenFGA tuple via a `TodoAuthzRevoked` outbox consumer. Any in-flight
   `UpdateTodo` holding the pre-revocation `expected_authz_epoch` or
   `expected_revision` is rejected atomically inside RiffDB with
   `AccessRevoked`, `AuthorizationStale`, or `StaleRevision`—zero mutation
   occurs.
2. **Use `CallerVersionFence` on every replacement edit**: Never use blind
   `overwrite` for user-initiated mutations. Requiring `todo.revision ==
   expected_revision` forces every concurrent revocation or ownership transfer
   to fence out stale writers.
3. **Move high-assurance checks inside RiffDB when zero-TOCTOU is required**:
   When a security invariant forbids even a narrow cross-system window (for
   example, tenant isolation or row ownership), mirror the authoritative grant
   into a RiffDB `principal fact` and enforce it with a compiled
   [Row Policy](../security/ROW-POLICIES.md). RiffDB evaluates compiled row
   policies inside the same atomic commit and read snapshot as the data itself.

## Related guides

- [Scalable Permission-Filtered Listing](PERMISSION-FILTERED-LISTING.md)
- [Domain Events](../contracts/DOMAIN-EVENTS.md)
- [Workflow Transitions and Fenced Leases](../contracts/WORKFLOWS.md)
- [Reactive Application Clients](../reactive/CLIENTS.md)
- [Application Errors and HTTP Mapping](../getting-started/APPLICATION-ERRORS.md)
