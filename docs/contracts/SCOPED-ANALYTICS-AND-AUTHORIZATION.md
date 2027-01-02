# Scoped Authorization and Analytical Aggregation

Applications that enforce workspace- or department-level access control often
combine an external authorization service with operational lists and executive
dashboards. Naive designs hit two compounding bottlenecks:

1. **Per-record authorization round trips (N+1 checks):** fetching a page of
   rows and checking each row individually against an external policy engine
   turns every list or summary request into dozens of RPCs and breaks
   pagination counts.
2. **Client-side aggregation over truncated lists:** computing totals, spend
   summaries, or status breakdowns in application code over a capped list page
   silently under-counts once a workspace grows past the interactive page
   limit.

This cookbook shows how to combine **scope-level authorization with epoch
fencing**, **index-backed filtering and cursor pagination before retrieval**,
**database-side analytical aggregation via `columnar_projection`**, and
**honest projection freshness with cold-projection fallback**.

## Architecture overview

| Concern | Where it lives | Freshness / authority model |
|---|---|---|
| Can principal access `(workspace_id, department_id)`? | External authorization service (checked **once** per request) + `WorkspacePolicy.authz_epoch` fenced inside commands | Authoritative at command commit time |
| Live mutable balances (`DepartmentBudget.spent_cents`) | Authoritative entity state (`one` lookup / command mutation) | Causal / linearizable |
| Interactive filtered table (`ListExpenses`) | Operational RiffQL query with optional predicates + keyset cursor | Authoritative snapshot |
| Cross-department totals & counts beyond list caps (`ExpenseSummaryByDepartment`) | `columnar_projection` + RiffQL `source projected` `aggregate ... group by` | Bounded-lag projection (`freshness bounded max_lag_ms 5000`) with explicit `RDB-PROJECTION-0103` fallback |

## 1. Contract: live balances, epoch-fenced writes, and columnar projection

Keep **authoritative mutable balances** (`DepartmentBudget`) separate from
**derived analytical summaries** (`ExpenseAnalytics`), and store a
`WorkspacePolicy.authz_epoch` counter so a permission revocation or membership
change invalidates in-flight mutations immediately.

```riff
contract ScopedWorkAnalytics version 1 {
  entity WorkspacePolicy {
    key (workspace_id: string<64>)
    field authz_epoch: u64
    field updated_at: timestamp
  }

  entity DepartmentBudget {
    key (workspace_id: string<64>, department_id: string<64>)
    field budget_cents: i64
    field spent_cents: i64
    field updated_at: timestamp
  }

  entity ExpenseItem {
    key (workspace_id: string<64>, expense_id: string<64>)
    field department_id: string<64>
    field status: string<32>
    field amount_cents: i64
    field created_at: timestamp

    index by_workspace_created (workspace_id, created_at, expense_id)
    index by_workspace_dept_created (workspace_id, department_id, created_at, expense_id)
    index by_workspace_status_created (workspace_id, status, created_at, expense_id)
    index by_workspace_dept_status_created (workspace_id, department_id, status, created_at, expense_id)
  }

  aggregate WorkspacePolicyRoot {
    root WorkspacePolicy
    partition_by workspace_id
    conflict_key (workspace_id)
  }

  aggregate DepartmentBudgetRoot {
    root DepartmentBudget
    partition_by workspace_id
    conflict_key (workspace_id, department_id)
  }

  aggregate ExpenseItemRoot {
    root ExpenseItem
    partition_by workspace_id
    conflict_key (workspace_id, expense_id)
  }

  columnar_projection ExpenseAnalytics {
    source entity ExpenseItem
    fields (department_id, status, amount_cents, created_at)
  }

  command InitWorkspacePolicy {
    input idempotency_key: string<128>
    input workspace_id: string<64>
    idempotency_key idempotency_key
    create WorkspacePolicy(workspace_id) as policy
      else AlreadyInitialized { workspace_id: workspace_id }
    set policy.authz_epoch = 1
    set policy.updated_at = tx.time
    return Initialized { policy: policy }
  }

  command BumpWorkspaceAuthzEpoch {
    input idempotency_key: string<128>
    input workspace_id: string<64>
    input expected_epoch: u64
    idempotency_key idempotency_key
    mutate WorkspacePolicy(workspace_id) as policy
      else PolicyNotFound { workspace_id: workspace_id }
    require EpochMatches: policy.authz_epoch == expected_epoch
      else StaleAuthzEpoch { current_epoch: policy.authz_epoch }
    set policy.authz_epoch = policy.authz_epoch + 1 checked_by EpochMatches
    set policy.updated_at = tx.time checked_by EpochMatches
    return Bumped { policy: policy }
  }

  command SetDepartmentBudget {
    input idempotency_key: string<128>
    input workspace_id: string<64>
    input department_id: string<64>
    input budget_cents: i64
    idempotency_key idempotency_key
    create DepartmentBudget(workspace_id, department_id) as budget
      else BudgetExists { department_id: department_id }
    require NonNegativeBudget: budget_cents >= 0
      else InvalidBudget { budget_cents: budget_cents }
    set budget.budget_cents = budget_cents
    set budget.spent_cents = 0
    set budget.updated_at = tx.time
    return Created { budget: budget }
  }

  command RecordExpense {
    input idempotency_key: string<128>
    input workspace_id: string<64>
    input department_id: string<64>
    input expense_id: string<64>
    input status: string<32>
    input amount_cents: i64
    input expected_authz_epoch: u64
    idempotency_key idempotency_key
    read WorkspacePolicy(workspace_id) as policy
      else PolicyNotFound { workspace_id: workspace_id }
    mutate DepartmentBudget(workspace_id, department_id) as budget
      else BudgetNotFound { department_id: department_id }
    create ExpenseItem(workspace_id, expense_id) as expense
      else ExpenseExists { expense_id: expense_id }
    require PositiveAmount: amount_cents > 0
      else InvalidAmount { amount_cents: amount_cents }
    require EpochMatches: policy.authz_epoch == expected_authz_epoch
      else AccessEpochChanged { current_epoch: policy.authz_epoch }
    require WithinBudget: budget.spent_cents + amount_cents <= budget.budget_cents
      else BudgetExceeded {
        remaining_cents: budget.budget_cents - budget.spent_cents
      }
    set expense.department_id = department_id
    set expense.status = status
    set expense.amount_cents = amount_cents
    set expense.created_at = tx.time
    set budget.spent_cents = budget.spent_cents + amount_cents checked_by WithinBudget
    set budget.updated_at = tx.time checked_by WithinBudget
    return Recorded { expense: expense, budget: budget }
  }
}
```

Why this works without N+1 authorization checks:

- The application checks **once** whether the caller is authorized for
  `(workspace_id, department_id)` (or the workspace's admin scope) and reads
  `WorkspacePolicy.authz_epoch`.
- Every write passes `expected_authz_epoch` into `RecordExpense`. If the
  caller's department membership or role was revoked between the external check
  and the commit, `BumpWorkspaceAuthzEpoch` has already advanced `authz_epoch`
  and the write fails closed with `AccessEpochChanged`.
- `DepartmentBudget.spent_cents` is updated atomically in the same command as
  `ExpenseItem`, so budget enforcement never depends on an eventually
  consistent projection.

## 2. Operational queries: filter and paginate before retrieval

When a user is scoped to one department, bind `$department_id` directly so
RiffDB filters inside the index before admitting any row to the page. When a
workspace administrator views all departments, omit `$department_id` and let
the optional-predicate plan family pick `by_workspace_created` or
`by_workspace_status_created`.

```riffql
query GetWorkspacePolicy($workspace_id: WorkspacePolicy.workspace_id) {
  one policy from WorkspacePolicy
    where workspace_id == $workspace_id
    else NotFound
  return Found {
    policy: policy {
      workspace_id
      authz_epoch
      updated_at
    }
  }
  outcomes Found | NotFound
}
```

```riffql
query GetDepartmentBudget(
  $workspace_id: DepartmentBudget.workspace_id,
  $department_id: DepartmentBudget.department_id
) {
  one budget from DepartmentBudget
    where workspace_id == $workspace_id && department_id == $department_id
    else NotFound
  return Found {
    budget: budget {
      department_id
      budget_cents
      spent_cents
      updated_at
    }
  }
  outcomes Found | NotFound
}
```

```riffql
query ListExpenses(
  $workspace_id: ExpenseItem.workspace_id,
  $department_id: ExpenseItem.department_id?,
  $status: ExpenseItem.status?,
  $after: Cursor?,
  $limit: Limit<100> = 25
) {
  many expenses from ExpenseItem
    where workspace_id == $workspace_id
      && when $department_id { department_id == $department_id }
      && when $status { status == $status }
    order by created_at desc, expense_id desc
    take $limit after $after
  return Found {
    expenses: expenses {
      expense_id
      department_id
      status
      amount_cents
      created_at
    }
  }
  outcomes Found
}
```

Each presence combination of `($department_id, $status)` maps to one physical
index:

| `$department_id` | `$status` | Index selected by planner |
|---|---|---|
| absent | absent | `by_workspace_created` |
| present | absent | `by_workspace_dept_created` |
| absent | present | `by_workspace_status_created` |
| present | present | `by_workspace_dept_status_created` |

When a caller has access to a small set of departments (for example, 3 of 12
departments in a workspace), use a bounded partition-set or scoped query
(`department_id in $department_ids` where supported, or bounded per-department
pages) instead of scanning the entire workspace and filtering in application
memory. See [Scalable Permission-Filtered Listing](../integrations/PERMISSION-FILTERED-LISTING.md)
and [Bounded Partition-Set Queries](../riffql/PARTITION-SET-QUERIES.md).

## 3. Database-side aggregation beyond interactive list limits

Interactive tables cap each page (for example `Limit<100>`). Never compute
workspace totals or per-status counts by summing those paginated rows in
application code. Instead, query the contract's `columnar_projection` with
`source projected` and `aggregate ... group by`:

```riffql
query ExpenseSummaryByDepartment(
  $workspace_id: ExpenseItem.workspace_id,
  $start_at: ExpenseItem.created_at,
  $end_at: ExpenseItem.created_at
) {
  source projected ExpenseAnalytics
  freshness bounded max_lag_ms 5000

  many expenses from ExpenseItem
    where workspace_id == $workspace_id
      && created_at >= $start_at
      && created_at < $end_at
    take 1000

  aggregate by_dept_status from expenses {
    group by department_id, status
    count() as item_count
    sum(amount_cents) as total_cents
    order by total_cents desc, department_id asc, status asc
    take 100
  }

  return Found {
    by_dept_status: by_dept_status {
      department_id
      status
      item_count
      total_cents
    }
  }
  outcomes Found
}
```

Key properties of this split:

- **Exact totals across large workspaces:** `ExpenseSummaryByDepartment`
  aggregates inside the columnar projection rather than over a 25-row UI page,
  returning deterministic `item_count` and `total_cents` grouped by
  `(department_id, status)`.
- **Explicit freshness contract:** `freshness bounded max_lag_ms 5000` tells
  RiffDB to serve the summary only when the projection is within 5 seconds of
  the authoritative commit log (or wait briefly within the request deadline),
  rather than silently returning arbitrarily stale numbers.
- **No analytical queries on the write path:** `RecordExpense` enforces
  `spent_cents <= budget_cents` against authoritative `DepartmentBudget`, never
  against `ExpenseAnalytics`.

## 4. Projection freshness and cold-projection operational fallback

Right after a fresh deployment or during a projection rebuild, a `source
projected` query with `freshness bounded` can return typed error
`RDB-PROJECTION-0103` (projection not yet caught up within the requested lag
bound). Treat analytics unavailability as a **graceful degradation** on the
dashboard without taking down operational list or write endpoints:

```ts
import { DriverApplicationError } from "@riffdb/client";
import type { ScopedWorkAnalyticsClient } from "./generated/typescript/client.js";

export interface DashboardPayload {
  readonly expenses: ReadonlyArray<unknown>;
  readonly nextCursor?: string;
  readonly departmentBudget?: {
    readonly budgetCents: bigint;
    readonly spentCents: bigint;
  };
  readonly analytics:
    | {
        readonly status: "ready";
        readonly asOfCommit: string;
        readonly groups: ReadonlyArray<unknown>;
      }
    | {
        readonly status: "warming";
        readonly retryAfterMs: number;
      };
}

function toTimestamp(date: Date): { readonly seconds: bigint; readonly nanos: number } {
  const ms = date.getTime();
  const seconds = Math.floor(ms / 1000);
  const nanos = (ms - seconds * 1000) * 1_000_000;
  return { seconds: BigInt(seconds), nanos };
}

export async function loadScopedDashboard(
  client: ScopedWorkAnalyticsClient,
  scope: {
    readonly workspaceId: string;
    readonly authorizedDepartmentId?: string;
    readonly startAt: Date;
    readonly endAt: Date;
    readonly after?: string;
  },
): Promise<DashboardPayload> {
  // 1. Operational list + authoritative live budget always stay available.
  const listResult = await client.listExpenses({
    workspace_id: scope.workspaceId,
    ...(scope.authorizedDepartmentId === undefined
      ? {}
      : { department_id: scope.authorizedDepartmentId }),
    ...(scope.after === undefined ? {} : { after: scope.after }),
    limit: 25,
  });

  const budgetResult =
    scope.authorizedDepartmentId === undefined
      ? undefined
      : await client.getDepartmentBudget({
          workspace_id: scope.workspaceId,
          department_id: scope.authorizedDepartmentId,
        });

  // 2. Projected analytics degrade explicitly if the projection is still warming.
  let analytics: DashboardPayload["analytics"];
  try {
    const summary = await client.expenseSummaryByDepartment({
      workspace_id: scope.workspaceId,
      start_at: toTimestamp(scope.startAt),
      end_at: toTimestamp(scope.endAt),
    });
    const groups =
      scope.authorizedDepartmentId === undefined
        ? summary.value.by_dept_status
        : summary.value.by_dept_status.filter(
            (row) => row.department_id === scope.authorizedDepartmentId,
          );
    analytics = {
      status: "ready",
      asOfCommit: summary.applicationHead.toString(),
      groups,
    };
  } catch (err) {
    if (
      err instanceof DriverApplicationError &&
      err.details.code === "RDB-PROJECTION-0103"
    ) {
      analytics = { status: "warming", retryAfterMs: 2000 };
    } else {
      throw err;
    }
  }

  return {
    expenses: listResult.value.expenses,
    ...(listResult.nextCursor === undefined
      ? {}
      : { nextCursor: listResult.nextCursor }),
    ...(budgetResult?.value.outcome === "Found"
      ? {
          departmentBudget: {
            budgetCents: budgetResult.value.budget.budget_cents,
            spentCents: budgetResult.value.budget.spent_cents,
          },
        }
      : {}),
    analytics,
  };
}
```

## Operational limits and trade-offs

- **Bounded group cardinality:** `aggregate` requires an explicit `take` bound
  (such as `take 100`) and a deterministic `order by`. If a workspace can have
  more distinct `(department_id, status)` buckets than the `take` ceiling,
  narrow the time window or scope the query by department.
- **Projected vs. authoritative reads:** `ExpenseAnalytics` updates
  asynchronously after commit. Never gate financial invariants or balance
  checks on projected rows; keep authoritative counters (`DepartmentBudget`) in
  the command's aggregate scope and surface `asOfCommit` / `warming` status in
  the UI.
- **Scope revocation latency:** Calling `BumpWorkspaceAuthzEpoch` atomically
  invalidates every in-flight write carrying an older `expected_authz_epoch`.
  Pair it with an external authorization revocation workflow (see
  [Reliable Cross-System Authorization Writes](../integrations/RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md))
  when revocations must survive crashes between systems.
