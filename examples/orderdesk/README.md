# OrderDesk Example Application

`OrderDesk` is a compiled-saga example application used by the multi-node
endurance campaign (`ADR-0385`, `WP-973`).

## What it demonstrates

- **Three independent aggregates** (`Inventory`, `Wallet`, `Order`) coordinated
  by compiled DSL sagas without distributed locks.
- **`PlaceOrder` saga** (`reserve` -> `charge` -> `confirm`):
  - Declared compensations (`ReleaseInventory` and `RefundWallet`).
  - `no_effect` terminal abort (`OutOfStock` / `MissingInventory`).
  - `no_effect` triggered compensation (`InsufficientFunds` / `OrderRejected`).
  - `SetInventoryFrozen` to deterministically park compensation for operator
    abandon testing (`S4`, `ADR-0378`).
- **`AuditPlaceOrder` saga**:
  - Demonstrates an explicit `abort_uncompensated` terminal arm
    (`OrderLeftReserved`) with the uncompensated quantity recorded in its
    outcome.
- **Exact conservation laws** verified independently from public queries /
  exports at quiescent checkpoints:
  - `stock_conservation`: `sum(Inventory.available) + sum(Order.quantity) + uncompensated_reserved_qty == seeded_total_stock`
  - `wallet_conservation`: `sum(Wallet.balance) + sum(Order.amount) == seeded_total_balance`
- **Online successor (`v2/`)**:
  - Adds `Order.note` via `v1-to-v2.riffm` while preserving saga plan hashes for
    simultaneous multi-database cutover (`M1`).
- **Four-language generated facades**: Rust, Go, TypeScript, and Python plus
  generated MCP tool schemas, locked and verified by
  `./scripts/generate-multi-node-campaign-apps --check`.
