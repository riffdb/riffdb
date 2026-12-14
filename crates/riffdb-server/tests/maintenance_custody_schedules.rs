#![forbid(unsafe_code)]

//! Shuttle-explored schedules of the production `MaintenanceCustody` claim
//! (`ADR-0389` decisions 6 and 7, `MSC-009`).
//!
//! Each schedule drives the real `MaintenanceCustody` alongside a slot `RwLock`
//! from several Shuttle threads. Custody is acquired for the entire backup
//! span and released only after the terminal receipt transition, while the
//! slot write lock is taken only for short receipt transitions and never held
//! across the backup's artifact phase.

#![cfg(feature = "shuttle")]

// req: MSC-009

use std::sync::{Arc as StdArc, RwLock};

use riffdb_server::maintenance_custody::MaintenanceCustody;
use riffdb_service::MaintenanceBusyV1;
use riffdb_types::{OfflineMaintenanceOperationId, ReplicationPromotionOperationId};
use shuttle::sync::Arc;
use shuttle::sync::atomic::{AtomicBool, Ordering};
use shuttle::thread;

const ITERATIONS: usize = 400;

fn backup_op(seed: u8) -> OfflineMaintenanceOperationId {
    OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [seed; 10])
        .expect("backup operation ID")
}

fn promotion_op(seed: u8) -> ReplicationPromotionOperationId {
    ReplicationPromotionOperationId::from_unix_milliseconds_and_random(2, [seed; 10])
        .expect("promotion operation ID")
}

// Under every explored schedule of an online backup holding custody against a
// promotion acquiring custody, the promotion's cutover begins only after the
// backup finishes its final receipt transition and releases custody, and no
// slot write is held across the backup's artifact phase.
// req: MSC-009
#[test]
fn promotion_cutover_waits_for_custody_held_by_an_online_backup() {
    shuttle::check_random(
        || {
            let custody = MaintenanceCustody::new();
            let slot = StdArc::new(RwLock::new(0_u64));

            let backup_holder = MaintenanceBusyV1::online_backup(backup_op(0x11));
            let promotion_holder = MaintenanceBusyV1::promotion(promotion_op(0x22));

            // The backup acquires custody at start admission before the
            // promotion begins waiting.
            let backup_guard = custody
                .try_acquire(backup_holder)
                .expect("backup acquires free custody");

            let backup_in_artifact = Arc::new(AtomicBool::new(false));
            let backup_finished_receipts = Arc::new(AtomicBool::new(false));
            let promotion_cutover_started = Arc::new(AtomicBool::new(false));
            let observer_checked_artifact = Arc::new(AtomicBool::new(false));

            let backup_thread = {
                let custody = StdArc::clone(&custody);
                let slot = StdArc::clone(&slot);
                let backup_in_artifact = Arc::clone(&backup_in_artifact);
                let backup_finished_receipts = Arc::clone(&backup_finished_receipts);
                let promotion_cutover_started = Arc::clone(&promotion_cutover_started);
                thread::spawn(move || {
                    // Phase 1 (short slot write): advance receipt to Offline.
                    {
                        let mut guard = slot
                            .try_write()
                            .expect("backup phase 1 slot write is uncontended under custody");
                        assert!(
                            !promotion_cutover_started.load(Ordering::SeqCst),
                            "promotion cutover must not start while backup holds custody"
                        );
                        *guard = 1;
                    }
                    thread::yield_now();

                    // Phase 2 (artifact build): NO slot write held.
                    backup_in_artifact.store(true, Ordering::SeqCst);
                    assert!(
                        slot.try_read().is_ok(),
                        "slot write must not be held during backup artifact build"
                    );
                    thread::yield_now();
                    assert!(
                        !promotion_cutover_started.load(Ordering::SeqCst),
                        "promotion cutover must not overlap backup artifact build"
                    );
                    assert!(
                        slot.try_read().is_ok(),
                        "slot write must remain unheld throughout backup artifact build"
                    );
                    thread::yield_now();
                    backup_in_artifact.store(false, Ordering::SeqCst);

                    // Phase 3 (short slot write): publish terminal receipt.
                    {
                        let mut guard = slot
                            .try_write()
                            .expect("backup phase 3 slot write is uncontended under custody");
                        assert!(
                            !promotion_cutover_started.load(Ordering::SeqCst),
                            "promotion cutover must not start before backup terminal receipt"
                        );
                        *guard = 2;
                    }
                    assert_eq!(custody.current(), Some(backup_holder));
                    backup_finished_receipts.store(true, Ordering::SeqCst);
                    drop(backup_guard);
                })
            };

            let promotion_thread = {
                let custody = StdArc::clone(&custody);
                let slot = StdArc::clone(&slot);
                let backup_in_artifact = Arc::clone(&backup_in_artifact);
                let backup_finished_receipts = Arc::clone(&backup_finished_receipts);
                let promotion_cutover_started = Arc::clone(&promotion_cutover_started);
                thread::spawn(move || {
                    let promo_guard =
                        custody.acquire_with_yield(promotion_holder, thread::yield_now);
                    assert!(
                        backup_finished_receipts.load(Ordering::SeqCst),
                        "promotion acquired custody before backup finished its final receipt"
                    );
                    assert!(
                        !backup_in_artifact.load(Ordering::SeqCst),
                        "promotion acquired custody during backup artifact phase"
                    );
                    assert_eq!(custody.current(), Some(promotion_holder));
                    promotion_cutover_started.store(true, Ordering::SeqCst);
                    {
                        let mut guard = slot
                            .try_write()
                            .expect("promotion cutover slot write is uncontended under custody");
                        assert_eq!(
                            *guard, 2,
                            "promotion cutover must observe the backup's terminal receipt write"
                        );
                        *guard = 3;
                    }
                    thread::yield_now();
                    drop(promo_guard);
                })
            };

            // Concurrent control / slot reader probing while backup runs.
            let observer_thread = {
                let custody = StdArc::clone(&custody);
                let slot = StdArc::clone(&slot);
                let backup_in_artifact = Arc::clone(&backup_in_artifact);
                let observer_checked_artifact = Arc::clone(&observer_checked_artifact);
                thread::spawn(move || {
                    for _ in 0..4 {
                        if backup_in_artifact.load(Ordering::SeqCst) {
                            let current = custody.current();
                            let read_ok = slot.try_read().is_ok();
                            // `backup_in_artifact` transitions false -> true -> false once;
                            // if still true after both reads, both observed the artifact phase.
                            if backup_in_artifact.load(Ordering::SeqCst) {
                                assert_eq!(
                                    current,
                                    Some(backup_holder),
                                    "custody must still name the backup during its artifact phase"
                                );
                                assert!(
                                    !MaintenanceCustody::holder_conflicts_with_control(
                                        backup_holder
                                    ),
                                    "online backup custody must not block migration controls"
                                );
                                assert!(
                                    read_ok,
                                    "slot write must never be held during backup artifact build"
                                );
                                observer_checked_artifact.store(true, Ordering::SeqCst);
                            }
                        }
                        thread::yield_now();
                    }
                })
            };

            backup_thread.join().expect("backup thread");
            promotion_thread.join().expect("promotion thread");
            observer_thread.join().expect("observer thread");

            assert!(promotion_cutover_started.load(Ordering::SeqCst));
            assert_eq!(*slot.read().expect("final slot"), 3);
            assert_eq!(custody.current(), None);
            let _ = observer_checked_artifact.load(Ordering::SeqCst);
        },
        ITERATIONS,
    );
}

// When a backup start and a promotion race to acquire custody, they never
// overlap: if the promotion acquires custody first, the backup's non-waiting
// start attempt is refused as MaintenanceBusy naming the promotion; if the
// backup acquires custody first, the promotion waits until the backup releases
// custody.
// req: MSC-009
#[test]
fn racing_backup_start_and_promotion_never_interleave_and_refuse_busy_when_promotion_wins() {
    shuttle::check_random(
        || {
            let custody = MaintenanceCustody::new();
            let slot = StdArc::new(RwLock::new(0_u64));

            let backup_holder = MaintenanceBusyV1::online_backup(backup_op(0x33));
            let promotion_holder = MaintenanceBusyV1::promotion(promotion_op(0x44));

            let active_in_critical = Arc::new(AtomicBool::new(false));

            let backup_thread = {
                let custody = StdArc::clone(&custody);
                let slot = StdArc::clone(&slot);
                let active_in_critical = Arc::clone(&active_in_critical);
                thread::spawn(move || {
                    match custody.try_acquire(backup_holder) {
                        Ok(guard) => {
                            assert!(
                                !active_in_critical.swap(true, Ordering::SeqCst),
                                "backup overlapped promotion under custody"
                            );
                            // Artifact phase runs with no slot write held.
                            assert!(slot.try_read().is_ok());
                            thread::yield_now();
                            assert!(slot.try_read().is_ok());
                            assert!(active_in_critical.swap(false, Ordering::SeqCst));
                            drop(guard);
                        }
                        Err(holder) => {
                            assert_eq!(
                                holder, promotion_holder,
                                "refused backup start must name the promotion holder"
                            );
                        }
                    }
                })
            };

            let promotion_thread = {
                let custody = StdArc::clone(&custody);
                let slot = StdArc::clone(&slot);
                let active_in_critical = Arc::clone(&active_in_critical);
                thread::spawn(move || {
                    let guard = custody.acquire_with_yield(promotion_holder, thread::yield_now);
                    assert!(
                        !active_in_critical.swap(true, Ordering::SeqCst),
                        "promotion overlapped backup under custody"
                    );
                    {
                        let mut slot_guard = slot
                            .try_write()
                            .expect("promotion slot write is uncontended under custody");
                        *slot_guard += 1;
                    }
                    thread::yield_now();
                    assert!(active_in_critical.swap(false, Ordering::SeqCst));
                    drop(guard);
                })
            };

            backup_thread.join().expect("backup thread");
            promotion_thread.join().expect("promotion thread");
            assert!(!active_in_critical.load(Ordering::SeqCst));
            assert_eq!(custody.current(), None);
        },
        ITERATIONS,
    );
}
