---
name: riffdb
description: Safely author and operate the RiffDB project in this repository.
---

# RiffDB project agent guide

## Safety rails

- Treat riffdb.toml and symbolic RiffDB source as the author-owned database interface.
- Use generated application operations; never hand-author protocol identities, storage access, or transaction machinery.
- Resolve uncertain mutations with the same idempotency key before taking another action.
- Use MCP discovery and riffdb://application/guide for the deployed, authorization-filtered application surface.

## Working loop

1. Edit the symbolic schema and bounded named queries.
2. Run riffdb push and review an exact proposed lock identity when one is reported.
3. Run riffdb generate to materialize the selected typed SDKs from that exact lock.
4. Call only generated operations and use explicit freshness or staleness surfaces.
5. Run riffdb status or riffdb diff to compare local and installed identities.

## Commands

```text
riffdb init <application> --generator <language>
riffdb agent init
riffdb push
riffdb generate
riffdb status
riffdb diff
```

## Contract syntax (`.riff`)

```riff
contract SafeApp version 1 {
  entity Item {
    key (tenant_id: uuid, item_id: uuid)
    field title: string<120>
    field created_at: timestamp
    index by_tenant (tenant_id, item_id)
  }
  aggregate ItemRoot {
    root Item
    partition_by tenant_id
    conflict_key (tenant_id, item_id)
  }
  command CreateItem {
    input idempotency_key: string<128>
    input tenant_id: uuid
    input item_id: uuid
    input title: string<120>
    idempotency_key idempotency_key
    create Item(tenant_id, item_id) as item
      else ItemExists { item_id: item_id }
    set item.title = title
    set item.created_at = tx.time
    return Created { item: item }
  }
}
```

## Bounded query syntax (`.riffq`)

```riffq
query ItemPage(
  $tenant_id: Item.tenant_id,
  $after: Cursor?,
  $limit: Limit<100> = 25
) {
  many items from Item
    where tenant_id == $tenant_id
    order by item_id asc
    take $limit after $after
  return Found { items: items { item_id title created_at } }
  outcomes Found
}
```

## Role grants (`riffdb.application.json`)

Use `"schema": "riffdb.application-source/v7"` with a sparse `generation` object declaring at least one target (for example `"generation": { "typescript": "generated/typescript/client.ts" }`). Every compiled command and named query that an application or MCP client calls MUST be listed in `roles[].commands` or `roles[].queries` inside `riffdb.application.json` (`RDB-AR011` reports any unreferenced operation).

## Authoring and operations checklist

- Statement order in commands: declare `input` and `idempotency_key` first, then `read`/`mutate`/`create` bindings, then named `require CheckName: <expr> else Outcome { ... }` checks, `set` assignments (with `checked_by CheckName` on guarded mutations), `emit` statements, and finally `return`.
- Static binding keys: every `read`/`mutate`/`create` key expression must derive directly from command inputs (never `read Parent(child.parent_id)`). Pass the parent key explicitly as an input and assert `require ParentMatches: child.parent_id == parent_id else InvalidParent {}`.
- Deleting referenced entities: declare an explicit delete policy (for example `delete_policy no_inbound`) on relationships targeting entities that commands delete.
- Exact money and numeric types: use integer minor units (`i64`) or fixed-point `decimal<P, S>` / `money<CURRENCY>` for financial values; never use floating point.
- RiffQL outcomes and optional predicates: separate multiple outcomes with pipes (`outcomes Found | NotFound`), omit braces after `one ... else NotFound`, and declare physical indexes covering every presence combination of `when $param { ... }` optional filters.
- Database-side analytical totals: declare a `columnar_projection` in `.riff` and query it with `source projected <Name>` + `aggregate ... { group by ... count() sum(...) order by ... take N }` so totals stay exact beyond interactive page limits. Keep mutable balances in authoritative entities and handle `RDB-PROJECTION-0103` gracefully when a projection is warming.
- Event-emitting contracts require outbox configuration: whenever any command uses `emit`, configure `[databases.<alias>.outbox]` (`kind = "durable_local"`, `directory`, `quota_encoded_bytes`) in `riffdbd.toml` so undelivered event intents are drained and database readiness stays healthy across restarts.
- Multi-database deployment and multi-app clients: deploy each locked application against its own `--database <alias>` with `--deployment-dir`, `--credential-output`, and `--driver-env-output`; in Node.js 24+, generated TypeScript clients run natively under strip-only type stripping without `tsx`, and `connectFromEnv(transport, { env })` isolates multiple databases in one process without mutating `process.env`.

## Safe-by-default generated SDKs

- TypeScript: `const client = SafeAppClient.connect(transport); await client.createItem({ tenantId, itemId, title }); for await (const page of client.itemPagePages({ tenantId })) { ... }` (pass `{ env: appEnv }` to `connectFromEnv` when connecting multiple applications in one process; generated `.ts` runs directly under Node 24+ strip-only mode).
- Python: `client = SafeAppClient.connect(endpoint, credential_token=token); client.create_item(tenant_id=..., item_id=..., title=...); list(client.item_page_pages(tenant_id=...))`
- Rust: `let mut client = SafeAppClient::connect(&config).await?; client.create_item(&mut session, &input).await?;`
- Go: `client, err := ConnectSafeApp(ctx, config); res, err := client.CreateItem(ctx, session, input)`
- Nullable field partial updates: declare `input field: patch<T>` and `set rec.field = apply_patch(field, rec.field)` (instead of `optional<T>` with `??`) whenever callers must preserve, replace, or clear a nullable field to `null` in one atomic command (`patchFromNullableInput(v)` in TypeScript, `Patch::Keep|Clear|Set` in Rust, `Patch.from_nullable(...)` in Python, `Patch[T]` in Go).
- Safety owned by RiffDB by default: omitted `idempotencyKey` / `idempotency_key` is auto-generated and held stable across retries; `read_after_commit` causal watermarks are tracked automatically on every client handle; pagination iterators enforce a bounded `max_pages` ceiling (`64` by default, capped at `1024`).

Remote project commands require an already running RiffDB service and an ordinary authorized capability credential supplied through protected environment or configuration. Agent initialization never creates or embeds a credential.
