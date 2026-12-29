#![forbid(unsafe_code)]
//! Real daemon with deterministic barrier hooks at online migration cutover points.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use riffdb_api_grpc::CutoverPermitAttempt;
use riffdb_server::cutover_hold_gate::CutoverHoldGate;
use riffdb_server::test_fixtures::{
    FollowerBackfillTestPoint, MaintenanceStatusTestPoint, OnlineCutoverTestPoint as Point,
    credit_cutover_park, install_follower_backfill_probe, install_maintenance_status_probe,
    install_online_cutover_probe, set_terminal_release_wait,
};

fn write_marker(dir: &Path, name: &str) {
    write_marker_with(dir, name, b"1");
}

fn write_marker_with(dir: &Path, name: &str, contents: &[u8]) {
    let pending = dir.join(format!("{name}.pending"));
    let target = dir.join(name);
    fs::write(&pending, contents).expect("write pending marker");
    fs::rename(pending, target).expect("publish marker");
}

/// What a held online task did after its terminal hold returned: the
/// fixture points it reached in order, and when the hold returned.
struct AfterTerminal {
    name: &'static str,
    since: Instant,
    points: Vec<&'static str>,
}

fn wait_for_marker(dir: &Path, name: &str, timeout: Duration) {
    let target = dir.join(name);
    let deadline = Instant::now() + timeout;
    while !target.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for barrier marker {}",
            target.display()
        );
        thread::yield_now();
    }
}

/// Waits for `release.<entry>` while an edge is parked. With a captured gate
/// it publishes `gate-parked.<n>` whenever the number of parked callers
/// changes, so a test knows a write has parked before it acts.
fn wait_for_release_reporting(
    dir: &Path,
    name: &str,
    timeout: Duration,
    gate: Option<&Arc<CutoverHoldGate>>,
) {
    let target = dir.join(name);
    let deadline = Instant::now() + timeout;
    let mut reported = None;
    while !target.exists() {
        if let Some(gate) = gate {
            let parked = gate.parked_waiter_count();
            if reported != Some(parked) {
                write_marker(dir, &format!("gate-parked.{parked}"));
                reported = Some(parked);
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for barrier marker {}",
            target.display()
        );
        thread::yield_now();
    }
}

fn main() -> std::process::ExitCode {
    let barrier_dir = std::env::var_os("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR").map(PathBuf::from);
    let pause_after_tail = std::env::var_os("RIFFDB_CUTOVER_PAUSE_AFTER_TAIL").is_some();
    let hold_slow_permit_once = std::env::var_os("RIFFDB_CUTOVER_HOLD_SLOW_PERMIT").is_some();
    let pause_in_snapshot = std::env::var_os("RIFFDB_CUTOVER_PAUSE_IN_SNAPSHOT").is_some();
    let park_after_backup_publication =
        std::env::var_os("RIFFDB_CUTOVER_PARK_AFTER_BACKUP_PUBLICATION").is_some();
    let park_startup_reconcile =
        std::env::var_os("RIFFDB_CUTOVER_PARK_STARTUP_RECONCILE").is_some();
    // An adversarial schedule for the withdrawal's ordering (`ADR-0380`
    // decision 12): when the driver is about to commit a withdrawal and the
    // gate has already released its parked callers, they are let finish
    // first, so a release before the withdrawal shows in the changelog.
    let finish_released_before_withdrawal =
        std::env::var_os("RIFFDB_CUTOVER_FINISH_RELEASED_BEFORE_WITHDRAWAL").is_some();

    if let Some(dir) = barrier_dir {
        let slow_permit_taken = Arc::new(AtomicBool::new(false));
        let tail_paused_once = Arc::new(AtomicBool::new(false));
        let snapshot_paused_once = Arc::new(AtomicBool::new(false));
        let held_guard = Arc::new(Mutex::new(None));
        // The database's gate, captured when the hold begins.
        let captured_gate: Mutex<Option<Arc<CutoverHoldGate>>> = Mutex::new(None);
        // A comma-separated list of proposal edges. `Edge` parks the edge's
        // first occurrence and `Edge@n` its n-th; each is released by
        // `release.<entry>`.
        let park_at: Vec<String> = std::env::var("RIFFDB_CUTOVER_PARK_AT")
            .map(|points| {
                points
                    .split(',')
                    .filter(|point| !point.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let occurrences = Mutex::new(std::collections::BTreeMap::<String, u32>::new());
        // Induced slowness at one or more schedule points (`ADR-0380` Amendment 3):
        // `RIFFDB_CUTOVER_DELAY_AT=<Point>[@<count>][,...]` holds each named
        // point's thread for `RIFFDB_CUTOVER_DELAY_MS`, for `@<count>` occurrences
        // (falling back to `RIFFDB_CUTOVER_DELAY_TIMES` when no `@<count>` is
        // given, or every occurrence until `lift.Delay` exists when neither is
        // set). Each delayed occurrence `n` of `<Point>` publishes
        // `delaying.<Point>@<n>` before it waits and `delayed.<Point>@<n>`
        // after. The delay simulates a step slowed by a loaded host; it
        // synchronizes nothing, and the deadline counts it.
        let delay_for = Duration::from_millis(
            std::env::var("RIFFDB_CUTOVER_DELAY_MS")
                .ok()
                .map_or(0, |ms| ms.parse().expect("delay milliseconds")),
        );
        let delay_times: Option<u32> = std::env::var("RIFFDB_CUTOVER_DELAY_TIMES")
            .ok()
            .map(|times| times.parse().expect("delay count"));
        let delay_specs: Vec<(String, Option<u32>)> = std::env::var("RIFFDB_CUTOVER_DELAY_AT")
            .ok()
            .map(|raw| {
                raw.split(',')
                    .filter(|entry| !entry.is_empty())
                    .map(|entry| match entry.split_once('@') {
                        Some((point, count)) => (
                            point.to_owned(),
                            Some(count.parse::<u32>().expect("delay point count")),
                        ),
                        None => (entry.to_owned(), delay_times),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let delay_counts = Mutex::new(std::collections::BTreeMap::<String, u32>::new());
        // With `RIFFDB_CUTOVER_EDGE_LOG=<file>`, every point is appended as
        // `<point> <unix micros>` for the write-park measurement (`CQA-009`),
        // with the readiness lag's sequences and bytes after it.
        let edge_log = std::env::var_os("RIFFDB_CUTOVER_EDGE_LOG").map(|path| {
            Mutex::new(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .expect("open the edge log"),
            )
        });

        assert!(install_online_cutover_probe(move |point, gate| {
            if let Some(log) = &edge_log {
                use std::io::Write as _;
                let micros = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("clock after the epoch")
                    .as_micros();
                let line = match point {
                    Point::ReadinessLag { sequences, bytes } => {
                        format!("ReadinessLag {micros} {sequences} {bytes}\n")
                    }
                    // The variant name alone: a point with fields (the
                    // backstops) would otherwise put them before the time.
                    other => {
                        let name = format!("{other:?}");
                        let name = name.split([' ', '{']).next().unwrap_or_default();
                        format!("{name} {micros}\n")
                    }
                };
                let mut file = log.lock().expect("edge log lock");
                file.write_all(line.as_bytes())
                    .expect("append the edge log");
                file.flush().expect("flush the edge log");
            }
            let point_name = format!("{point:?}");
            if let Some((at, limit)) = delay_specs
                .iter()
                .find(|(name, _)| *name == point_name)
                .filter(|_| !dir.join("lift.Delay").exists())
            {
                let occurrence = {
                    let mut counts = delay_counts.lock().expect("delay counts lock");
                    let count = counts.entry(at.clone()).or_insert(0);
                    *count += 1;
                    *count
                };
                if limit.is_none_or(|times| occurrence <= times) {
                    write_marker(&dir, &format!("delaying.{at}@{occurrence}"));
                    // The delay reports the gate's parked callers as a
                    // barrier park does (`gate-parked.<n>`), so a test can
                    // show what parked while the step was slowed.
                    let gate = captured_gate.lock().expect("captured gate lock").clone();
                    let until = Instant::now() + delay_for;
                    let mut reported = None;
                    loop {
                        if let Some(gate) = &gate {
                            let parked = gate.parked_waiter_count();
                            if reported != Some(parked) {
                                write_marker(&dir, &format!("gate-parked.{parked}"));
                                reported = Some(parked);
                            }
                        }
                        let left = until.saturating_duration_since(Instant::now());
                        if left.is_zero() {
                            break;
                        }
                        thread::sleep(left.min(Duration::from_millis(1)));
                    }
                    write_marker(&dir, &format!("delayed.{at}@{occurrence}"));
                }
            }
            if let (Point::BeforeHoldBegin, Some(gate)) = (point, gate) {
                *captured_gate.lock().expect("captured gate lock") = Some(Arc::clone(gate));
            }
            if point == Point::WithdrawalCommitting && finish_released_before_withdrawal {
                let gate = captured_gate.lock().expect("captured gate lock").clone();
                if let Some(gate) = gate.filter(|gate| !gate.is_holding()) {
                    let deadline = Instant::now() + Duration::from_secs(30);
                    while gate.parked_waiter_count() > 0 || gate.in_flight_count() > 0 {
                        assert!(Instant::now() < deadline, "released callers never finished");
                        thread::yield_now();
                    }
                }
            }
            match point {
                Point::BeforeHoldBegin => {
                    if hold_slow_permit_once
                        && !slow_permit_taken.swap(true, Ordering::AcqRel)
                        && let Some(gate) = gate
                        && let CutoverPermitAttempt::Immediate(guard) =
                            gate.try_acquire(riffdb_types::CutoverHoldClassV1::Write)
                    {
                        *held_guard.lock().expect("held guard lock") = Some(guard);
                        write_marker(&dir, "reached.SlowPermitAcquired");
                        let dir_for_release = dir.clone();
                        let slot = Arc::clone(&held_guard);
                        thread::spawn(move || {
                            wait_for_marker(
                                &dir_for_release,
                                "release.SlowPermit",
                                Duration::from_secs(30),
                            );
                            let _ = slot.lock().expect("held guard release").take();
                            write_marker(&dir_for_release, "reached.SlowPermitReleased");
                        });
                    }
                }
                Point::HoldBegunBeforeDrain => {
                    write_marker(&dir, "reached.HoldBegunBeforeDrain");
                }
                Point::AfterFinalTailCapture => {
                    write_marker(&dir, "reached.AfterFinalTailCapture");
                    if pause_after_tail && !tail_paused_once.swap(true, Ordering::AcqRel) {
                        let parked = Instant::now();
                        wait_for_marker(
                            &dir,
                            "release.AfterFinalTailCapture",
                            Duration::from_secs(30),
                        );
                        credit_cutover_park(parked.elapsed());
                    }
                }
                Point::DeferredBackToCatchingUp => {
                    write_marker(&dir, "reached.DeferredBackToCatchingUp");
                }
                // ADR-0380 proposal edges: each is reported, and the one
                // `RIFFDB_CUTOVER_PARK_AT` names parks until released or
                // until the test kills the process there.
                Point::ComposedBeforeProposal
                | Point::ProposalDurable
                | Point::ProposalWaitEnded
                | Point::ActivationDeadlineCheck
                | Point::SealedBeforeActivating
                | Point::ActivatingDurable
                | Point::CutoverCommittedBeforeRename
                | Point::RenamedBeforeSuccessorOpen
                | Point::WithdrawalRequested
                | Point::WithdrawalCommitting
                | Point::WithdrawalBeforeIntents
                | Point::WithdrawalCommitted
                | Point::AcknowledgementAdmitted
                | Point::FreezeDrainingAcknowledgements => {
                    let name = format!("{point:?}");
                    let occurrence = {
                        let mut seen = occurrences.lock().expect("edge occurrences lock");
                        let count = seen.entry(name.clone()).or_insert(0);
                        *count += 1;
                        *count
                    };
                    write_marker(&dir, &format!("reached.{name}"));
                    let numbered = format!("{name}@{occurrence}");
                    let entry = if park_at.contains(&numbered) {
                        Some(numbered)
                    } else if occurrence == 1 && park_at.contains(&name) {
                        Some(name)
                    } else {
                        None
                    };
                    if let Some(entry) = entry {
                        write_marker(&dir, &format!("parked.{entry}"));
                        let gate = captured_gate.lock().expect("captured gate lock").clone();
                        // A barrier park is the test's, not the cutover's:
                        // its time is not counted against the hold deadline.
                        let parked = Instant::now();
                        wait_for_release_reporting(
                            &dir,
                            &format!("release.{entry}"),
                            Duration::from_secs(120),
                            gate.as_ref(),
                        );
                        credit_cutover_park(parked.elapsed());
                    }
                }
                // Parks until the test kills the process: the backup is
                // published and the receipt does not name it yet.
                Point::AfterSnapshotBackupPublished => {
                    if park_after_backup_publication {
                        write_marker(&dir, "reached.AfterSnapshotBackupPublished");
                        wait_for_marker(
                            &dir,
                            "release.AfterSnapshotBackupPublished",
                            Duration::from_secs(120),
                        );
                    }
                }
                // Logged above, never held.
                Point::ReadinessLag { .. } => {}
                // Reported, never held: the proposal's backstops.
                Point::ProposalBackstops { store, coordinator } => write_marker_with(
                    &dir,
                    "backstops.proposed",
                    format!("store={store} coordinator={coordinator}").as_bytes(),
                ),
                Point::WithdrawalBackstops { store, coordinator } => write_marker_with(
                    &dir,
                    "backstops.withdrawn",
                    format!("store={store} coordinator={coordinator}").as_bytes(),
                ),
                Point::SuccessorReleased => {
                    write_marker(&dir, "reached.SuccessorReleased");
                }
                Point::BeforeStartupReconcile => {
                    if park_startup_reconcile {
                        write_marker(&dir, "reached.BeforeStartupReconcile");
                        wait_for_marker(
                            &dir,
                            "release.BeforeStartupReconcile",
                            Duration::from_secs(120),
                        );
                    }
                }
                Point::SnapshotStageCopy => {
                    if pause_in_snapshot && !snapshot_paused_once.swap(true, Ordering::AcqRel) {
                        write_marker(&dir, "reached.SnapshotStageCopy");
                        wait_for_marker(
                            &dir,
                            "release.SnapshotStageCopy",
                            Duration::from_secs(120),
                        );
                    }
                }
            }
        }));
    }

    // A follower whose migration backfill makes no progress until released, so
    // a cutover frame stays pending behind it for as long as a test needs. With
    // `RIFFDB_FOLLOWER_BACKFILL_SLICE_BUSY=<percent>` every held slice also
    // occupies that share of its time budget, as a slice applying real batches
    // does.
    if let Some(dir) = std::env::var_os("RIFFDB_FOLLOWER_BACKFILL_HOLD_DIR").map(PathBuf::from) {
        let busy_percent: Option<u32> = std::env::var("RIFFDB_FOLLOWER_BACKFILL_SLICE_BUSY")
            .ok()
            .map(|percent| percent.parse().expect("busy slice percentage"));
        let hold_snapshot = std::env::var_os("RIFFDB_FOLLOWER_HOLD_SNAPSHOT").is_some();
        let held_once = AtomicBool::new(false);
        let pending_once = AtomicBool::new(false);
        let snapshot_held_once = AtomicBool::new(false);
        assert!(install_follower_backfill_probe(move |point| match point {
            FollowerBackfillTestPoint::BackfillSlice { budget } => {
                if hold_snapshot || dir.join("release.FollowerBackfill").exists() {
                    return false;
                }
                if !held_once.swap(true, Ordering::AcqRel) {
                    write_marker(&dir, "reached.FollowerBackfillHeld");
                }
                if let Some(percent) = busy_percent {
                    thread::sleep(budget * percent / 100);
                }
                true
            }
            FollowerBackfillTestPoint::CutoverPendingBackfill => {
                if !pending_once.swap(true, Ordering::AcqRel) {
                    write_marker(&dir, "reached.FollowerCutoverPending");
                }
                false
            }
            FollowerBackfillTestPoint::SnapshotMaterialize => {
                if hold_snapshot && !snapshot_held_once.swap(true, Ordering::AcqRel) {
                    write_marker(&dir, "reached.FollowerSnapshotMaterialize");
                    wait_for_marker(
                        &dir,
                        "release.FollowerSnapshotMaterialize",
                        Duration::from_secs(120),
                    );
                }
                false
            }
        }));
    }

    // Holds an online backup inside its artifact build, a promotion inside its
    // cutover, or an online backup or scrub just after its terminal receipt,
    // the first time each is reached, until released (ADR-0389).
    if let Some(dir) = std::env::var_os("RIFFDB_MAINTENANCE_STATUS_HOLD_DIR").map(PathBuf::from) {
        let backup_held = AtomicBool::new(false);
        let promotion_held = AtomicBool::new(false);
        // The terminal-receipt holds are armed only on request, so a test
        // that holds nothing after the terminal rename lets the task finish.
        let terminal_holds = std::env::var_os("RIFFDB_MAINTENANCE_TERMINAL_HOLDS").is_some();
        let backup_terminal_held = AtomicBool::new(!terminal_holds);
        let scrub_terminal_held = AtomicBool::new(!terminal_holds);
        if terminal_holds {
            // A long wait, so a start's admission never depends on load and a
            // lost wakeup shows as a wait to this bound.
            assert!(set_terminal_release_wait(Duration::from_secs(30)));
        }
        let after_terminal: Mutex<Option<AfterTerminal>> = Mutex::new(None);
        assert!(install_maintenance_status_probe(move |point| {
            let (held, name) = match point {
                MaintenanceStatusTestPoint::OnlineBackupArtifactBuild => {
                    (&backup_held, "OnlineBackupArtifactBuild")
                }
                MaintenanceStatusTestPoint::PromotionCutover => {
                    (&promotion_held, "PromotionCutover")
                }
                MaintenanceStatusTestPoint::OnlineBackupTerminalReceipt => {
                    (&backup_terminal_held, "OnlineBackupTerminalReceipt")
                }
                MaintenanceStatusTestPoint::OnlineScrubTerminalReceipt => {
                    (&scrub_terminal_held, "OnlineScrubTerminalReceipt")
                }
                // Reported every time, never held: the start is waiting.
                MaintenanceStatusTestPoint::StartAwaitingTerminalRelease => {
                    write_marker(&dir, "reached.StartAwaitingTerminalRelease");
                    return;
                }
                // Reported every time, never held: demotion is waiting on custody.
                MaintenanceStatusTestPoint::DemotionWaitingForCustody => {
                    write_marker(&dir, "reached.DemotionWaitingForCustody");
                    return;
                }
                // Recorded after a held terminal receipt, never held.
                MaintenanceStatusTestPoint::OnlineTaskReady => {
                    if let Some(after) = after_terminal.lock().expect("after terminal").as_mut() {
                        after.points.push("OnlineTaskReady");
                    }
                    return;
                }
                // Publishes what happened between the held terminal receipt
                // and the release, and how long it took.
                MaintenanceStatusTestPoint::OnlineTaskReleased => {
                    let finished = after_terminal.lock().expect("after terminal").take();
                    if let Some(mut after) = finished {
                        let elapsed = after.since.elapsed().as_micros();
                        after.points.push("OnlineTaskReleased");
                        write_marker_with(
                            &dir,
                            &format!("released.{}", after.name),
                            format!("{elapsed}\n{}", after.points.join(",")).as_bytes(),
                        );
                    }
                    return;
                }
            };
            if !held.swap(true, Ordering::AcqRel) {
                write_marker(&dir, &format!("reached.{name}"));
                wait_for_marker(&dir, &format!("release.{name}"), Duration::from_secs(120));
                if matches!(
                    point,
                    MaintenanceStatusTestPoint::OnlineBackupTerminalReceipt
                        | MaintenanceStatusTestPoint::OnlineScrubTerminalReceipt
                ) {
                    *after_terminal.lock().expect("after terminal") = Some(AfterTerminal {
                        name,
                        since: Instant::now(),
                        points: Vec::new(),
                    });
                }
            }
        }));
    }

    riffdb_server::riffdbd_main()
}
