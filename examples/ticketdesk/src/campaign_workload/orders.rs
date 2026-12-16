//! OrderDesk saga workload driver and independent conservation-law verifier
//! (`ADR-0385` decisions 7 and 13, `WP-973`).

use super::history::{HistoryWriter, monotonic_ns};
use super::{SplitMix64, deterministic_uuid};
use crate::campaign_orderdesk::{
    AuditPlaceOrderInput, ListInventoryParams, ListOrdersParams, ListWalletsParams,
    OrderDeskClient, PlaceOrderInput, SeedInventoryInput, SeedWalletInput,
};
use riffdb_client_rust::{ClientSagaStatus, QueryOptions};
use serde_json::json;
use std::io;
use std::time::Duration;

/// Seed parameters for one `OrderDesk` organization.
#[derive(Clone, Copy, Debug)]
pub struct OrderDeskSeed {
    /// Number of SKUs to seed (`1..=skus`).
    pub skus: u64,
    /// Initial available units per SKU.
    pub initial_stock_per_sku: u64,
    /// Number of wallets to seed (`1..=wallets`).
    pub wallets: u64,
    /// Initial balance per wallet.
    pub initial_balance_per_wallet: u64,
}

/// Summary of seeded totals and saga activity for independent conservation checks.
#[derive(Clone, Debug, Default)]
pub struct OrderDeskLedger {
    /// Total stock seeded across all SKUs.
    pub seeded_total_stock: i64,
    /// Total wallet balance seeded across all accounts.
    pub seeded_total_balance: i64,
    /// Stock intentionally left reserved by `AuditPlaceOrder` `abort_uncompensated` arms.
    pub uncompensated_reserved_qty: i64,
    /// Count of completed sagas.
    pub completed: u64,
    /// Count of compensated sagas.
    pub compensated: u64,
    /// Count of clean `no_effect` aborts.
    pub aborted_clean: u64,
    /// Count of uncompensated terminal / abandoned sagas.
    pub aborted_uncompensated: u64,
}

/// Seeds deterministic `Inventory` and `Wallet` rows for `organization_id`.
///
/// # Errors
///
/// Returns an error if any seeding command fails.
pub async fn seed_orderdesk(
    client: &mut OrderDeskClient,
    organization_id: &str,
    seed: OrderDeskSeed,
) -> io::Result<OrderDeskLedger> {
    let mut ledger = OrderDeskLedger::default();
    for sku in 1..=seed.skus {
        client
            .seed_inventory(SeedInventoryInput {
                idempotency_key: format!("orderdesk-seed-inv-{organization_id}-{sku}"),
                organization_id: organization_id.to_owned(),
                sku,
                available: seed.initial_stock_per_sku,
            })
            .await
            .map_err(|e| io::Error::other(format!("seed_inventory sku={sku}: {e}")))?;
        ledger.seeded_total_stock += i64::try_from(seed.initial_stock_per_sku).unwrap_or(0);
    }
    for account_id in 1..=seed.wallets {
        // Reserve one wallet (`account_id == wallets`) with balance 0 so
        // `InsufficientFunds` compensation and `AuditPlaceOrder` uncompensated
        // arms can be triggered deterministically.
        let balance = if account_id == seed.wallets && seed.wallets > 1 {
            0
        } else {
            seed.initial_balance_per_wallet
        };
        client
            .seed_wallet(SeedWalletInput {
                idempotency_key: format!("orderdesk-seed-wallet-{organization_id}-{account_id}"),
                organization_id: organization_id.to_owned(),
                account_id,
                balance,
            })
            .await
            .map_err(|e| io::Error::other(format!("seed_wallet account={account_id}: {e}")))?;
        ledger.seeded_total_balance += i64::try_from(balance).unwrap_or(0);
    }
    Ok(ledger)
}

/// Mode for one deterministic `OrderDesk` saga step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaMode {
    /// Happy path (`reserve` -> `charge` -> `confirm` -> `completed`).
    Complete,
    /// `OutOfStock` on step 1 (`no_effect` -> `aborted_clean`).
    AbortNoEffect,
    /// `OrderRejected` on step 3 (`compensate` -> `compensated`).
    CompensateRejected,
    /// `InsufficientFunds` on step 2 (`compensate` -> `compensated`).
    CompensateFunds,
    /// `AuditPlaceOrder` hitting `InsufficientFunds` (`abort_uncompensated`).
    AuditUncompensated,
}

/// Runs one `OrderDesk` saga to completion and appends its `saga` record to `history`.
///
/// # Errors
///
/// Returns an error if the saga RPC fails or fails to settle within `wait`.
#[allow(clippy::too_many_arguments)]
pub async fn run_one_saga(
    client: &mut OrderDeskClient,
    history: &HistoryWriter,
    database: &str,
    organization_id: &str,
    seed: OrderDeskSeed,
    order_id: u64,
    mode: SagaMode,
    rng: &mut SplitMix64,
    ledger: &mut OrderDeskLedger,
    wait: Duration,
) -> io::Result<()> {
    let saga_id = deterministic_uuid(0x0d, order_id, rng.next_u64());
    let sku = (rng.next_u64() % seed.skus.max(1)) + 1;
    let funded_wallets = seed.wallets.saturating_sub(1).max(1);
    let funded_account = (rng.next_u64() % funded_wallets) + 1;
    let empty_account = seed.wallets.max(1);

    let (quantity, amount, account_id, reject_order, audit) = match mode {
        SagaMode::Complete => (2, 20, funded_account, false, false),
        SagaMode::AbortNoEffect => (
            seed.initial_stock_per_sku + 10,
            20,
            funded_account,
            false,
            false,
        ),
        SagaMode::CompensateRejected => (2, 20, funded_account, true, false),
        SagaMode::CompensateFunds => (2, 20, empty_account, false, false),
        SagaMode::AuditUncompensated => (1, 20, empty_account, false, true),
    };

    let view = if audit {
        let input = AuditPlaceOrderInput {
            idempotency_key: format!("orderdesk-audit-{order_id}"),
            saga_id: saga_id.clone(),
            organization_id: organization_id.to_owned(),
            order_id,
            sku,
            account_id,
            quantity,
            amount,
        };
        let started = client
            .start_audit_place_order(&input, Some(wait))
            .await
            .map_err(|e| io::Error::other(format!("start_audit_place_order: {e}")))?;
        if started.instance.status.is_terminal() {
            started.instance
        } else {
            client
                .await_audit_place_order(&saga_id, wait)
                .await
                .map_err(|e| io::Error::other(format!("await_audit_place_order: {e}")))?
                .ok_or_else(|| io::Error::other("audit saga missing on await"))?
        }
    } else {
        let input = PlaceOrderInput {
            idempotency_key: format!("orderdesk-place-{order_id}"),
            saga_id: saga_id.clone(),
            organization_id: organization_id.to_owned(),
            order_id,
            sku,
            account_id,
            quantity,
            amount,
            reject_order,
        };
        let started = client
            .start_place_order(&input, Some(wait))
            .await
            .map_err(|e| io::Error::other(format!("start_place_order: {e}")))?;
        if started.instance.status.is_terminal() {
            started.instance
        } else {
            client
                .await_place_order(&saga_id, wait)
                .await
                .map_err(|e| io::Error::other(format!("await_place_order: {e}")))?
                .ok_or_else(|| io::Error::other("place_order saga missing on await"))?
        }
    };

    let (state, uncompensated_steps): (&str, Option<Vec<&str>>) = match view.status {
        ClientSagaStatus::Completed => {
            ledger.completed += 1;
            ("completed", None)
        }
        ClientSagaStatus::Compensated => {
            ledger.compensated += 1;
            ("compensated", None)
        }
        ClientSagaStatus::AbortedClean => {
            ledger.aborted_clean += 1;
            ("no_effect", None)
        }
        ClientSagaStatus::AbortedUncompensated => {
            ledger.aborted_uncompensated += 1;
            ledger.uncompensated_reserved_qty += i64::try_from(quantity).unwrap_or(0);
            ("abandoned", Some(vec!["reserve"]))
        }
        other => {
            return Err(io::Error::other(format!(
                "saga {saga_id} did not settle to terminal state: {other:?}"
            )));
        }
    };

    let at_ns = monotonic_ns();
    history.write_record(
        &json!({
            "kind": "saga",
            "database": database,
            "saga_id": saga_id,
            "state": state,
            "uncompensated_steps": uncompensated_steps,
            "at_ns": at_ns
        }),
        Some(at_ns),
    )?;
    Ok(())
}

/// Independently verifies `stock_conservation` and `wallet_conservation` from
/// public named queries on `client`, and emits `conservation` history records.
///
/// # Errors
///
/// Returns an error if querying fails or either conservation law is broken.
pub async fn verify_conservation(
    client: &mut OrderDeskClient,
    history: &HistoryWriter,
    database: &str,
    organization_id: &str,
    checkpoint: &str,
    ledger: &OrderDeskLedger,
) -> io::Result<(i64, i64)> {
    let inv_pages = client
        .list_inventory_pages(
            ListInventoryParams {
                organization_id: organization_id.to_owned(),
                after: None,
            },
            256,
            QueryOptions::default(),
        )
        .await
        .map_err(|e| io::Error::other(format!("list_inventory_pages: {e}")))?;
    let mut stock_available: i64 = 0;
    for page in &inv_pages {
        if let Some(found) = page.value.as_found() {
            for item in &found.items {
                stock_available += i64::try_from(item.available).unwrap_or(0);
            }
        }
    }

    let wallet_pages = client
        .list_wallets_pages(
            ListWalletsParams {
                organization_id: organization_id.to_owned(),
                after: None,
            },
            256,
            QueryOptions::default(),
        )
        .await
        .map_err(|e| io::Error::other(format!("list_wallets_pages: {e}")))?;
    let mut wallet_balance: i64 = 0;
    for page in &wallet_pages {
        if let Some(found) = page.value.as_found() {
            for wallet in &found.wallets {
                wallet_balance += i64::try_from(wallet.balance).unwrap_or(0);
            }
        }
    }

    let order_pages = client
        .list_orders_pages(
            ListOrdersParams {
                organization_id: organization_id.to_owned(),
                after: None,
            },
            256,
            QueryOptions::default(),
        )
        .await
        .map_err(|e| io::Error::other(format!("list_orders_pages: {e}")))?;
    let mut confirmed_qty: i64 = 0;
    let mut confirmed_amount: i64 = 0;
    for page in &order_pages {
        if let Some(found) = page.value.as_found() {
            for order in &found.orders {
                if order.status == "CONFIRMED" {
                    confirmed_qty += i64::try_from(order.quantity).unwrap_or(0);
                    confirmed_amount += i64::try_from(order.amount).unwrap_or(0);
                }
            }
        }
    }

    let observed_stock = stock_available + confirmed_qty + ledger.uncompensated_reserved_qty;
    let observed_balance = wallet_balance + confirmed_amount;

    history.write_record(
        &json!({
            "kind": "conservation",
            "database": database,
            "law": "stock_conservation",
            "checkpoint": checkpoint,
            "expected": ledger.seeded_total_stock,
            "observed": observed_stock
        }),
        None,
    )?;
    history.write_record(
        &json!({
            "kind": "conservation",
            "database": database,
            "law": "wallet_conservation",
            "checkpoint": checkpoint,
            "expected": ledger.seeded_total_balance,
            "observed": observed_balance
        }),
        None,
    )?;

    if observed_stock != ledger.seeded_total_stock {
        return Err(io::Error::other(format!(
            "stock conservation broken: expected {}, observed {observed_stock}",
            ledger.seeded_total_stock
        )));
    }
    if observed_balance != ledger.seeded_total_balance {
        return Err(io::Error::other(format!(
            "wallet conservation broken: expected {}, observed {observed_balance}",
            ledger.seeded_total_balance
        )));
    }
    Ok((observed_stock, observed_balance))
}
