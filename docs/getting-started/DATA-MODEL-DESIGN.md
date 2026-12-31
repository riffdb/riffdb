# How to design your first RiffDB data model

Aggregate and key design is the most consequential early decision in a RiffDB
application. Unlike an untyped SQL database that lets you join or lock any two
tables later, RiffDB checks transaction boundaries and contention statically at
compile time.

This guide works through four concrete alternatives on a realistic taskboard
domain (**Workspaces**, **Sprints**, **Members**, and **Tasks**) so you can see
the exact transaction boundaries, contention tradeoffs, and evolution cost of
each design.

## The two rules that govern everything

1. **Atomicity follows `partition_by`.** One command can atomically read and
   mutate any set of entities whose aggregates share the exact same
   `partition_by` route value (for example, the same `workspace_id`).
2. **Contention follows `conflict_key`.** Two concurrent commands serialize
   only when their derived `conflict_key` sets overlap. Putting entities in the
   same partition does **not** serialize unrelated writes if they have finer
   conflict keys.

Read those two rules again: **`partition_by` determines what can be atomic;
`conflict_key` determines what contends.**

## Alternative 1: One coarse workspace aggregate (simplest start)

Put every entity in one aggregate rooted at `Workspace` with a workspace-wide
conflict key:

```riff
contract Taskboard version 1 {
  entity Workspace {
    key (workspace_id: uuid)
    field name: string<80>
  }
  entity Sprint {
    key (workspace_id: uuid, sprint_id: uuid)
    field capacity: u64
    field assigned_count: u64
  }
  entity Member {
    key (workspace_id: uuid, member_id: uuid)
    field nickname: string<64>
    field active_tasks: u64
    unique by_nickname (workspace_id, nickname)
  }
  entity Task {
    key (workspace_id: uuid, task_id: uuid)
    field sprint_id: optional<uuid>
    field assignee_id: optional<uuid>
    field title: string<120>
    index by_sprint (workspace_id, sprint_id, task_id) presence(sprint_id)
  }

  aggregate Work {
    root Workspace
    child Sprint
    child Member
    child Task
    partition_by workspace_id
    conflict_key (workspace_id)
  }
}
```

- **What can be atomic?** Any command touching any combination of `Workspace`,
  `Sprint`, `Member`, and `Task` in the same `workspace_id`.
- **Contention:** Every write inside one workspace serializes behind
  `conflict_key (workspace_id)`. Writes in *different* workspaces still run in
  parallel.
- **When to choose this:** Early prototypes, small-to-medium workspaces, or
  domains where most mutations enforce workspace-wide invariants.

## Alternative 2: Separate roots sharing `partition_by workspace_id` (recommended default)

Give each major entity its own aggregate with its own fine-grained
`conflict_key`, while keeping `partition_by workspace_id` identical across all
of them:

```riff
  aggregate Workspaces {
    root Workspace
    partition_by workspace_id
    conflict_key (workspace_id)
  }
  aggregate Sprints {
    root Sprint
    partition_by workspace_id
    conflict_key (workspace_id, sprint_id)
  }
  aggregate Members {
    root Member
    partition_by workspace_id
    conflict_key (workspace_id, member_id)
  }
  aggregate Tasks {
    root Task
    partition_by workspace_id
    conflict_key (workspace_id, task_id)
  }
```

- **Can `AssignTask` atomically update a `Task`, a `Sprint`'s `assigned_count`,
  and a `Member`'s `active_tasks`?** **Yes.** All three aggregates share
  `partition_by workspace_id`, so a single compiled command mutates all three
  atomically.
- **Contention:**
  - Editing `Task A` and editing `Task B` in the same workspace run **concurrently**
    because `(workspace_id, task_A)` and `(workspace_id, task_B)` do not overlap.
  - Assigning two tasks into the **same** sprint serializes on
    `(workspace_id, sprint_id)`, enforcing the sprint capacity limit safely
    without blocking edits to tasks in other sprints.
  - Assigning a task to `Member X` only contends on `(workspace_id, member_X)`
    and `(workspace_id, task_id)`.
- **When to choose this:** Most real multi-entity applications. You get both
  atomic cross-entity commands inside a workspace and fine-grained concurrency.

## Alternative 3: Entity-level vs container-level `conflict_key`

Suppose tasks have comments (`entity Comment { key (workspace_id, task_id, comment_id) }`).
Should `Comments` use `conflict_key (workspace_id, task_id)` or
`conflict_key (workspace_id, task_id, comment_id)`?

| Conflict key | Behavior | Choose when |
|---|---|---|
| `(workspace_id, task_id)` | Adding two comments to the same task serializes; different tasks run concurrently | Comments update a counter or invariant on the parent task |
| `(workspace_id, task_id, comment_id)` | Adding two comments to the same task runs concurrently | Comments are append-only and do not mutate a shared counter on the task |

Even with `conflict_key (workspace_id, task_id, comment_id)`, if a command
mutates both `Task(workspace_id, task_id)` (incrementing `comment_count`) and
creates `Comment(...)`, RiffDB acquires the conflict keys of **both** touched
aggregates automatically.

## Alternative 4: Cross-partition boundaries (workflows and sagas)

If two entities live under **different** `partition_by` values — for example,
moving a task from `Workspace A` to `Workspace B`, or charging a billing account
in a separate partition — a single command cannot mutate both atomically.

Use one of two supported patterns:

1. **Separate idempotent commands + domain events:** emit a `TaskExported`
   event from `Workspace A` and consume it with an idempotent reaction command
   in `Workspace B`.
2. **Compiled saga (`saga`):** orchestrate multi-partition steps with explicit
   compensation commands and durable recovery.

## How hard is it to change these decisions later?

| Change | Difficulty | What it requires |
|---|---|---|
| Add a new entity or aggregate on an existing `partition_by` route | **Easy** | Additive contract version bump; no migration needed |
| Add optional fields or new indexes | **Easy** | Additive bump (or index backfill); existing clients keep working |
| Split a coarse `child` entity out into its own root with the same `partition_by` | **Moderate** | Requires a migration acknowledging aggregate ownership / conflict-key changes |
| Change an entity's primary key or `partition_by` route | **High** | Requires a migration rekey step and coordinated client cutover |

**Rule of thumb:** Pick your `partition_by` route (`workspace_id`, `org_id`,
`store_id`) carefully on day one, put it first in every entity's `key (...)`,
and prefer **Alternative 2** (separate aggregates on the same `partition_by`
route with entity-scoped `conflict_key`s) whenever entities need both atomic
cross-entity commands and high concurrency.
