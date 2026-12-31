# Build a sortable, filterable, paginated table

A common UI requirement is a single data table with:

- user-selectable sort columns (for example, priority, due date, or title),
- optional filter dropdowns (status, minimum priority, assignee),
- a text search box,
- offset pagination (`limit` + `offset`), and
- an exact total row count matching the active filters.

RiffDB supports this without dynamic SQL or runtime table scans by compiling
finite filter and order families ahead of time.

## 1. Declare partition-leading indexes in the contract

Every filter and sort field used by the table needs a partition-leading index
in `riffdb/contract.riff`:

```riff
contract Taskboard version 1 {
  enum TaskStatus { Open, InProgress, Done }
  enum TaskSort { PriorityDesc, NewestFirst, TitleAsc }

  entity Task {
    key (workspace_id: uuid, task_id: uuid)
    field title: string<120>
    field status: TaskStatus
    field priority: u64
    field created_at: timestamp
    field due_at: optional<timestamp>

    index by_status (workspace_id, status, task_id)
    index by_priority (workspace_id, priority, task_id)
    index by_created (workspace_id, created_at, task_id)
    index by_due (workspace_id, due_at, task_id) presence(due_at)
    index by_title (workspace_id, title, task_id) text_key(title, binary_utf8_v1)
    index by_status_priority (workspace_id, status, priority, task_id)
    index by_status_created (workspace_id, status, created_at, task_id)
    index by_status_title (workspace_id, status, title, task_id) text_key(title, binary_utf8_v1)
  }

  aggregate Tasks {
    root Task
    partition_by workspace_id
    conflict_key (workspace_id, task_id)
  }
}
```

Notes:

- Optional fields used in sorting or filtering (`due_at`) declare
  `presence(due_at)` on their index so missing/null values are ordered
  deterministically without scanning.
- Exact text substring/prefix filtering (`title contains $search`) and text
  ordering use `text_key(title, binary_utf8_v1)`.
- When combining an optional equality filter (`when $status { status == $status }`)
  with dynamic sorting (`order by $sort { ... }`), declare both the unfiltered
  sort indexes (`by_priority`, `by_created`, `by_title`) and the matching
  `status`-leading composite indexes (`by_status_priority`, `by_status_created`,
  `by_status_title`).

## 2. Combine optional filters, search, pagination, and exact total in one query

Use top-level `when $param { ... }` guards for optional filters,
`order by ...` ending with the ascending entity key (`task_id asc`),
`take $limit offset $offset`, and `aggregate total from tasks { exact_count() as value }`:

```riffql
query TaskTableByPriority(
  $workspace_id: Task.workspace_id,
  $status: Task.status?,
  $min_priority: Task.priority?,
  $search: Task.title?,
  $limit: Limit<100> = 25,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $status { status == $status }
      && when $min_priority { priority >= $min_priority }
      && when $search { title contains $search }
    order by priority desc, task_id asc
    take $limit offset $offset

  aggregate total from tasks { exact_count() as value }

  return Found {
    tasks: tasks {
      task_id
      title
      status
      priority
      created_at
      due_at
    }
    total: total { value }
  }
  outcomes Found
}
```

When sorting by an optional column (like `due_at`), declare explicit null
placement (`nulls first` or `nulls last`) on the optional field while keeping
the primary key tie-breaker ascending with no null placement:

```riffql
query TaskTableByDueDate(
  $workspace_id: Task.workspace_id,
  $status: Task.status?,
  $search: Task.title?,
  $limit: Limit<100> = 25,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $status { status == $status }
      && when $search { title contains $search }
    order by due_at asc nulls last, task_id asc
    take $limit offset $offset

  aggregate total from tasks { exact_count() as value }

  return Found {
    tasks: tasks { task_id title status priority created_at due_at }
    total: total { value }
  }
  outcomes Found
}
```

## 3. Dynamic sort selection without duplicating queries (`order by $sort`)

When you want **one** named query that accepts a closed enum of sort columns
from a UI table header click, declare a contract enum (`enum TaskSort { ... }`)
and use a compiled `order by $sort { ... }` family. Notice that every branch
uses consistent index-scan directions (`desc, desc` for reverse scans and
`asc, asc` for forward scans):

```riffql
query TaskBoardPage(
  $workspace_id: Task.workspace_id,
  $status: Task.status?,
  $sort: TaskSort,
  $limit: Limit<100> = 25,
  $cursor: Cursor?
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $status { status == $status }
    order by $sort {
      PriorityDesc: priority desc, task_id desc;
      NewestFirst: created_at desc, task_id desc;
      TitleAsc: title asc, task_id asc;
    }
    take $limit after $cursor

  return Found {
    tasks: tasks { task_id title status priority created_at due_at }
  }
  outcomes Found
}
```

Each branch of `order by $sort { ... }` is compiled and index-verified at lock
time. Generated Rust, Go, TypeScript, and Python clients expose `$sort` as a
typed enum — callers cannot inject arbitrary sort columns or trigger a runtime
sort.

## 4. Choosing between cursor and offset+exact-total tables

| UI pattern | Query shape | Why |
|---|---|---|
| **Admin / filterable table with page numbers & exact total** | `when $param { ... }` + `take $limit offset $offset` + `exact_count()` (see [Exact Predicate and Order Families](EXACT-PREDICATES.md)) | Returns the exact filtered total and arbitrary page offset in one bounded read |
| **Infinite scroll / sortable feed with multiple sort headers** | `when $param { ... }` + `order by $sort { ... }` + `take $limit after $cursor` | One named query covers every sort column with stable cursor pagination |
| **Full-text BM25 ranked search** | `matching(search, conjunction, $query, riff_bm25_v1)` (see [Tokenized Text Search](TOKENIZED-TEXT.md)) | Tokenized stemming and BM25 relevance ordering over indexed fields |

## 5. Call the generated client (TypeScript example)

```ts
const page = await client.taskTableByPriority({
  workspace_id: workspaceId,
  status: "Open",
  min_priority: 3n,
  search: "invoice",
  limit: 25,
  offset: 0n,
});

if (page.value.outcome === "Found") {
  console.log("matching rows:", page.value.total.value);
  for (const task of page.value.tasks) {
    console.log(task.title, task.priority);
  }
}
```

Run `riffdb check` after editing any `.riffq` file to verify every filter/order
combination and regenerate typed SDK bindings in one step.
