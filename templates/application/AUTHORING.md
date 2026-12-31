# RiffDB authoring patterns

Keep this page beside the application while replacing the sample domain. It
collects the rules most often needed together; the installed handbook remains
the complete reference.

## Design transaction routes before writing entities

RiffDB proves safety from the model; it cannot infer a transaction boundary
after independently owned entities have been declared. Before writing contract
syntax, make this short worksheet:

1. List every command and the complete set of records it must change atomically.
2. Give each atomic mutation set one shared `partition_by` route parameter —
   either as a single aggregate (`root` + `child` entities) or as separate
   aggregates whose `partition_by` expressions share the exact same route.
3. List every page or dashboard and the exact route parameter it will receive.
4. Only then define entity keys and indexes, with the route first.

For example, if `ReserveInventory` must atomically change both a purchase order
and stock, both entities must share the same `store_id` partition route. You
can start with a single store-routed aggregate:

```riff
enum OrderStatus { Open, Reserved, Fulfilled, Cancelled }

entity Store {
  key (store_id: uuid)
  field name: string<64>
}

entity PurchaseOrder {
  key (store_id: uuid, order_id: uuid)
  field status: OrderStatus
  index by_status (store_id, status, order_id)
}

entity Inventory {
  key (store_id: uuid, product_id: uuid)
  field available: i64
  invariant available_non_negative: available >= 0
  index by_store (store_id, product_id)
}

entity OrderLine {
  key (store_id: uuid, order_id: uuid, product_id: uuid)
  field quantity: i64
  index by_order (store_id, order_id, product_id)
}

aggregate StoreRoot {
  root Store
  child PurchaseOrder
  child Inventory
  child OrderLine
  partition_by store_id
  conflict_key (store_id)
}
```

Now `ReserveInventory` may mutate the order and inventory in one safe command,
and `InventoryDashboard($store_id)` has an exact route and bounded leading
index. The tradeoff is intentionally visible: a single `conflict_key (store_id)`
serializes all writes within one store. To reduce write contention while keeping
atomic cross-entity commands inside the same partition, split entities into
separate aggregates with the same `partition_by store_id` route and finer
`conflict_key`s (for example `conflict_key (store_id, order_id)` and
`conflict_key (store_id, product_id)`): partition-local cross-aggregate
commands remain atomic across both roots while non-overlapping entities commit
concurrently. Only when records live in different partitions should you use
separate idempotent commands or a saga workflow rather than one atomic command.

## Everyday authoring loop (`check`, `dev`, `push`)

During ordinary local development, run:

```text
riffdb check
```

This compiles the complete symbolic application, updates
`riffdb.application.lock.json`, and regenerates typed bindings in one step (use
`riffdb check --sync-manifest` after adding new commands or `.riffq` files, and
`riffdb check --locked` in CI to assert zero drift). While iterating on source
files without rewriting locks, run `riffdb check --source-only`. The explicit
pipeline (`riffdb application check --source-only`,
`riffdb application lock --write`, `riffdb application check`) remains available
for explicit review gates. Do not edit `riffdb.application.lock.json` or
`generated/` by hand.

## Choose unambiguous symbolic names

Grammar words cannot be identifiers. In particular, use `origin` or
`source_label` instead of `source`, and use `PurchaseOrder` with a binding such
as `purchase` instead of an `order` binding. The complete reserved-word list is
in the installed contract authoring reference. Names are scoped: enum variants
belong to their enum and references must use `OrderStatus.Open` rather than
bare `Open`; outcomes belong to their command, and indexes to their entity.
When a name is genuinely duplicated, the diagnostic identifies both source
spans. Contract and query source support `//` line comments, not block comments.

## Encode the selected routed aggregate

Put the tenant, store, or organization route first in every entity key in that
partition. An aggregate has one root; every child key begins with the complete
root key. Every `create` and `mutate` binding in one command must derive the
same partition route — but they may belong to **different aggregates** within
that route. A checkout may decrement `Product` stock and create an `Order` in
one atomic command, as long as both derive the same tenant.

The command's conflict ownership is then the union of the conflict keys its
bindings derive, so each aggregate keeps its own fine key. You do not have to
choose between one atomic write and a fine conflict key, and you do not need a
compensating action for a write that stays inside one partition.

`RDB-C017` therefore means one thing: two bindings derive different route
values. Its corrective-action code is `supply_partition_route`. A write that
genuinely crosses partitions must still be split into one idempotent command
per partition — RiffDB does not turn a cross-partition write into an implicit
distributed transaction.

A command may also freely `read` another aggregate, and may write many rows of
one aggregate under many distinct conflict keys.

## Prove relationships inside commands

Before creating or changing fields that form a declared relationship, bind the
complete target key and declare its missing-target outcome. Put this exact read
before the mutable binding:

```riff
read Product(organization_id, product_id) as product
  else ProductMissing { product_id: product_id }
create OrderLine(organization_id, order_id, product_id) as line
  else LineExists { product_id: product_id }
```

A separate query followed by a command is not a relationship proof and would
reintroduce a check-then-write race.

The relationship source fields must reuse the same key input expressions as
that exact read. For example:

```riff
read Author(site_id, author_id) as author
  else AuthorMissing { author_id: author_id }
create Post(site_id, post_id) as post
  else PostExists { post_id: post_id }
set post.author_id = author_id
```

In grammar v1, `set post.author_id = author.author_id` does not preserve that
structural proof even though the two values are equal after the read. Use the
same `author_id` expression in both the target key and relationship source.
`RDB-C024` and `prove_relationship_target` mean to check all three facts:

1. the complete target-key read dominates the `create` or `mutate` binding;
2. the read declares the missing-target outcome; and
3. every stored relationship component reuses the corresponding target-key
   input expression.

## Preserve numeric invariants transaction-current

Read and mutate the entity in the same compiled command, state the precondition
with `require`, and retain the entity invariant:

```riff
require EnoughStock: inventory.available >= quantity
  else InsufficientStock { product_id: product_id }
set inventory.available = inventory.available - quantity
```

```riff
invariant available_non_negative: available >= 0
```

Use one caller-stable idempotency input for the command. Reuse it after an
uncertain response; generated clients recover the original outcome.

## Construct exact values without wire encoding

Application code must not use floating-point numbers for money/decimals or
hand-build two's-complement coefficient bytes. The bundled application runtimes
own exact decimal parsing and generated-schema validation:

- **TypeScript:**
  ```ts
  import { exactDecimal, exactMoney } from "@riffdb/application";

  const unitPrice = exactMoney("USD", "25.00"); // money<USD>
  const taxRate = exactDecimal("0.0825", 8, 4); // decimal<8,4>
  ```
- **Python:**
  ```python
  from decimal import Decimal
  from riffdb_application import Money

  unit_price = Money("USD", Decimal("25.00"))  # money<USD>
  tax_rate = Decimal("0.0825")                 # decimal<8,4>
  ```
- **Go:** pass `riffdb.ExactMoney` / `riffdb.ExactDecimal` (both implement
  `String()` and `json.Marshaler` directly for HTTP/JSON responses).
- **Seed JSONL:** pass natural JSON for scalars (`"item_id":"018f0f8b-..."`),
  and tagged exact values for money/decimals when needed
  (`{"$money":{"currency":"USD","amount":"25.00"}}`,
  `{"$decimal":"0.0825"}`).

Pass those values directly to generated command methods. The generated client
owns the wire representation and rejects currency, precision, or scale drift.
Query results return the same exact shape with `precision`, `scale`, and
`coefficientTwosComplement`; application code never decodes transport JSON.

Contract expressions support `+` and `-` on `i64`/`u64`, `decimal<P,S>`, and
same-currency `money<C>`, not mixed `money<C> * i64` multiplication. Compute
exact line or order totals in application code with exact `Money`/`Decimal`
types, pass them as explicit command inputs, and enforce invariants in the
contract.

## Model singular routes as primary-key entities

`one` and `maybe` are point reads. Their predicates must constrain the target
entity's complete primary key; adding a secondary index does not turn a
singular binding into an index lookup. This keeps cardinality and work
independent of data distribution.

When a page uses an external route such as a slug, email address, or vendor
reference that is not the entity's primary key, model the route explicitly:

```riff
entity PostSlug {
    key (site_id: uuid, slug: string<96>)
    field post_id: uuid
}
```

Resolve the route and then the entity with two singular bindings in the same
named query:

```riffql
one route from PostSlug
    where site_id == $site_id && slug == $slug
    else NotFound

one post from Post
    where site_id == $site_id && post_id == route.post_id
    else IntegrityFailure
```

Create or replace the route through a symbolic command. Do not fall back to a
scan or a client-side lookup. Use a bounded `many` binding when the intended
result is genuinely a collection selected through a declared secondary index.

## Make every page indexed, ordered, and bounded

For `many` reads, predicates must supply the leading index fields and `order
by` must match the remaining index key in forward or reverse order. Use fixed
`take` values first; `Limit<MAX>` is charged at its complete declared maximum,
which may be at most 65,534 rows and remains subject to independent byte, cost,
authority, provider, and transport ceilings.

For junction-to-entity or line-to-product hydration, the first collection must
be a bounded, ascending, duplicate-free set of complete target key components.
The second collection uses exactly one `in` field, has an equal-or-smaller
bound, orders by that same field ascending, and declares a missing-target
outcome:

```riffql
many lines from OrderLine
    where organization_id == $organization_id
      && order_id == purchase.order_id
    order by product_id asc
    take 50

many products from Product
    where organization_id == $organization_id
      && product_id in lines.product_id
    order by product_id asc
    take 50
    else IntegrityFailure
```

If the first collection can contain the same `product_id` more than once, it
is not a key set. Model one line per product, copy the small immutable display
field onto the line, or declare a projection; RiffDB will not silently
deduplicate it.

## Replace the sample seed plan

Use one JSONL file per symbolic command and list the files in dependency order
under `seed_inputs` in `riffdb.application.json`:

```json
"seed_inputs": [
  "riffdb/seed/01-CreateStore.jsonl",
  "riffdb/seed/02-CreateCustomer.jsonl",
  "riffdb/seed/03-CreateProduct.jsonl"
]
```

The command name is the filename after its numeric prefix. Replace or remove
the sample `CreateItem` file when replacing the sample domain. Successful
application checks print the configured seed count and the exact next command:
use `riffdb dev --seed --run` when the list is nonempty, or `riffdb dev --run`
for an intentionally seedless application. Requesting `--seed` with an empty
list fails before application startup and names any unreferenced JSONL files.
Each JSONL row must include the command's declared symbolic idempotency input.
The development runner reads that name from the compiled command; it does not
require the field to be spelled `idempotency_key`.

## Use generated read-after-write helpers

Generated clients expose direct causal-read helpers in every language:

- **Rust:** `app.order_detail_after_commit(params, command.commit_sequence).await?`
- **TypeScript:** `await app.orderDetail(params, { readAfterCommit: command.commitSequence })` or `await app.orderDetailAfterCommit(params, command.commitSequence)`
- **Go:** `app.OrderDetailAfterCommit(ctx, params, *command.CommitSequence)`
- **Python:** `app.order_detail_after_commit(params, command.commit_sequence)`

Generated clients track the highest observed `commit_sequence` per client
instance by default (`track_causal_writes = true`); for multi-request web
servers sharing one transport, construct a per-request `causal_session()` or
pass explicit `read_after_commit` sequences. The generated facade owns
parameter serialization, exact operation identity, result decoding, and cursor
handling.

## Schema evolution and `observe_or_initialize`

- Inside a command using `observe_or_initialize ... decide { ... }`, do not
  re-bind the same entity key with a second `mutate` or `delete` statement
  (each entity key may be bound for mutation at most once per command).
- When migrating with separate least-authority credentials, run one command
  with `--migration-credential-file`:
  `riffdb --credential-file operator.credential push --accept-lock <hash> --migrate --migration-credential-file migration.credential`
  (or run `riffdb --credential-file migration.credential migrate up` followed
  by `riffdb --credential-file operator.credential push`).
