#![forbid(unsafe_code)]
//! Production daemon composition plus the control plane of ADR-0387,
//! configured from the environment, with one redacted line per observation.
//! `RIFFDB_PROMOTION_ABORT` names one promotion edge at which the process
//! aborts, as a crash at that phase. `RIFFDB_TEST_STEP_ABORT` names a file:
//! while it exists, the process removes it and aborts before its next epoch
//! step, so a restart over the same environment steps normally.
//! `RIFFDB_TEST_EDGE_HOLD` is `<edge>:<file>`: while the file exists, the
//! promotion holds at that edge, reporting `edge-held` once with the epoch
//! its persisted vote maps to, until the test
//! removes it (at most two minutes), so the test can move the vote meanwhile.

use std::time::{Duration, Instant};

/// The control-plane fixture's observation prefix.
const OBSERVED: &str = "riffdb-control-plane-fixture-v1";

/// Holds the promotion at `point` while the configured hold file exists.
fn hold_at(point: &str) {
    let Some(hold) = std::env::var("RIFFDB_TEST_EDGE_HOLD").ok() else {
        return;
    };
    let Some((edge, file)) = hold.split_once(':') else {
        return;
    };
    let file = std::path::Path::new(file);
    if edge != point || !file.exists() {
        return;
    }
    // The vote cell at the hold: the epoch the second check will require,
    // unless the vote moves before the hold is released.
    let voted = riffdb_server::test_fixtures::control_vote_epoch().unwrap_or_default();
    println!("{OBSERVED}\tedge-held\t{point}\t{voted}");
    // The promotion owner runs on the daemon's main thread, apart from the
    // runtime's workers, so the control plane keeps running meanwhile.
    let deadline = Instant::now() + Duration::from_secs(120);
    while file.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    println!("{OBSERVED}\tedge-released\t{point}");
}

fn install_cutover_barriers_if_configured() {
    use riffdb_server::test_fixtures::{
        OnlineCutoverTestPoint as Point, credit_cutover_park, install_online_cutover_probe,
    };
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Mutex;

    let Some(dir) = std::env::var_os("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR").map(PathBuf::from) else {
        return;
    };
    let park_at: Vec<String> = std::env::var("RIFFDB_CUTOVER_PARK_AT")
        .map(|points| {
            points
                .split(',')
                .filter(|point| !point.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let occurrences = Mutex::new(BTreeMap::<String, u32>::new());
    let _ = install_online_cutover_probe(move |point, _| {
        let label = match point {
            Point::BeforeHoldBegin => "BeforeHoldBegin",
            Point::HoldBegunBeforeDrain => "HoldBegunBeforeDrain",
            Point::AfterFinalTailCapture => "AfterFinalTailCapture",
            Point::ComposedBeforeProposal => "ComposedBeforeProposal",
            Point::ProposalDurable => "ProposalDurable",
            Point::ProposalWaitEnded => "ProposalWaitEnded",
            Point::ActivationDeadlineCheck => "ActivationDeadlineCheck",
            Point::SealedBeforeActivating => "SealedBeforeActivating",
            Point::ActivatingDurable => "ActivatingDurable",
            Point::CutoverCommittedBeforeRename => "CutoverCommittedBeforeRename",
            Point::RenamedBeforeSuccessorOpen => "RenamedBeforeSuccessorOpen",
            Point::WithdrawalRequested => "WithdrawalRequested",
            Point::WithdrawalCommitting => "WithdrawalCommitting",
            Point::WithdrawalBeforeIntents => "WithdrawalBeforeIntents",
            Point::WithdrawalCommitted => "WithdrawalCommitted",
            Point::SuccessorReleased => "SuccessorReleased",
            _ => return,
        };
        let count = {
            let mut counts = occurrences.lock().expect("occurrences");
            let entry = counts.entry(label.to_owned()).or_insert(0);
            *entry += 1;
            *entry
        };
        let reached_pending = dir.join(format!("reached.{label}.pending"));
        let reached_target = dir.join(format!("reached.{label}"));
        let _ = std::fs::write(&reached_pending, b"1");
        let _ = std::fs::rename(reached_pending, reached_target);
        let keyed = format!("{label}@{count}");
        let matched = if park_at.iter().any(|entry| entry == &keyed) {
            Some(keyed)
        } else if count == 1 && park_at.iter().any(|entry| entry == label) {
            Some(label.to_owned())
        } else {
            None
        };
        if let Some(entry) = matched {
            let pending = dir.join(format!("parked.{entry}.pending"));
            let target = dir.join(format!("parked.{entry}"));
            let _ = std::fs::write(&pending, b"1");
            let _ = std::fs::rename(pending, target);
            let release = dir.join(format!("release.{entry}"));
            let started = Instant::now();
            let deadline = started + Duration::from_secs(120);
            while !release.exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            credit_cutover_park(started.elapsed());
        }
    });
}

fn main() -> std::process::ExitCode {
    install_cutover_barriers_if_configured();
    if !riffdb_server::test_fixtures::install_control_plane_from_environment(|line| {
        println!("{line}");
    }) {
        return std::process::ExitCode::FAILURE;
    }
    if !riffdb_server::test_fixtures::install_promotion_recovery_probe(|point| {
        let step_abort = point == "epoch-step-before"
            && std::env::var_os("RIFFDB_TEST_STEP_ABORT")
                .is_some_and(|path| std::fs::remove_file(path).is_ok());
        if step_abort || std::env::var("RIFFDB_PROMOTION_ABORT").ok().as_deref() == Some(point) {
            // The test checks that the exit it sees is this abort, at this
            // edge, and not another failure.
            use std::io::Write as _;
            let mut stdout = std::io::stdout().lock();
            let _ = writeln!(stdout, "riffdbd-test-abort-v1\t{point}");
            let _ = stdout.flush();
            std::process::abort();
        }
        hold_at(point);
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}
