#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0420 decision 2: a command's `COMMAND_LOCATORS`
//! rows become durable in the redb transaction that writes its `COMMITS`
//! row, so a kill around a checkpoint's commit or its header leaves exactly
//! the rows of every acknowledged command, and none without one, across two
//! reopens. Under ADR-0420 Amendments 5 and 7 a direct commit's rows and a
//! Standard checkpoint's locator rows above the fold watermark wait in the
//! deferred-rows map, so a killed store owes rows only through the watermark.
// req: TXN-042, REC-001, REC-005
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use riffdb_proto::v1;
use std::collections::{BTreeMap, BTreeSet};
use support::*;

/// Ordered commands per round of the killed load.
const ORDERED_PER_ROUND: u64 = 320;
/// The scheduled checkpoint trigger the killed daemon runs with, so a
/// checkpoint starts within a few rounds.
const LOWERED_SCHEDULED_TRANSITIONS: u64 = 512;
const COMMITS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("commits");
const COMMAND_LOCATORS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("command_locators");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
/// ADR-0420 Amendment 5: the last sequence whose deferred rows redb holds.
const FOLD_WATERMARK: &str = "command_row_fold_watermark/v1";
/// Allocations, each emitting one event no destination delivers.
const ALLOCATIONS: u64 = 64;
/// Rounds the Standard watermark proof writes: enough transitions for several
/// lowered scheduled checkpoints, far below the fold's start bound.
const STANDARD_FOLD_ROUNDS: usize = 6;
/// Kind byte of a provenance row: exactly one per command.
const PROVENANCE_KIND: u8 = 2;

// req: TXN-042, REC-001, REC-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn locator_rows_commit_with_their_command_at_every_crash_point() -> TestResult<()> {
    for point in [
        "abort_before_commit",
        "abort_before_header",
        "abort_during_header",
        "abort_after_header",
    ] {
        crash_at(point)
            .await
            .map_err(|error| failure(format!("{point}: {error}")))?;
    }
    Ok(())
}

async fn crash_at(point: &str) -> TestResult<()> {
    let armed = format!("{point}:scheduled");
    let mut database = Database::new("locator-crash", Profile::Standard)?;
    let mut daemon =
        database.spawn_killing_scheduled_anchor(&armed, LOWERED_SCHEDULED_TRANSITIONS)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    let mut unresolved = Vec::new();
    let mut written = 0;
    while !daemon.exited() {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure("no checkpoint reached the kill point"));
        }
        let start = database.next_command;
        database.next_command += ORDERED_PER_ROUND;
        let submitted = database
            .submit(
                address,
                Workload::Create,
                start,
                ORDERED_PER_ROUND,
                Refusals::EndWriter,
            )
            .await?;
        acknowledged.extend(submitted.acknowledged);
        unresolved.extend(submitted.unresolved);
        written += ORDERED_PER_ROUND;
    }
    daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    let marker = std::fs::read_to_string(database.kill_marker()).unwrap_or_default();
    if marker != armed {
        return Err(failure(format!(
            "the daemon died with marker {marker:?}, not at {armed}"
        )));
    }
    // The killed store holds rows only beside their commands, and every
    // segment at or below the fold watermark has its rows; a Standard
    // checkpoint's later rows wait in the deferred-rows map (ADR-0420
    // Amendment 7) and the reopen re-derives them.
    let (watermark, _) = fold_state(&database.database)?;
    locators_match_commits_through(&database.database, "after the kill", watermark)?;
    for reopen in 1..=2 {
        let daemon = database.spawn(None)?;
        let address = daemon.address()?;
        // Every acknowledged command answers its retry from its own
        // idempotency locator, with its original sequence.
        database.verify_recovered(address, &acknowledged).await?;
        if reopen == 1 {
            // An in-flight command is either durable (and replays) or
            // commits now; both leave rows exactly as acknowledged ones do.
            let metadata = database.authenticated()?;
            let mut client = database.connect(address).await?;
            for (workload, index) in std::mem::take(&mut unresolved) {
                let (_, commit_sequence) = rpc(
                    "in-flight command resolution",
                    execute(&mut client, workload, index, retries(), &metadata),
                )
                .await?;
                acknowledged.push(Acknowledged {
                    workload,
                    index,
                    commit_sequence,
                });
            }
        }
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
        database.verify_recovered(address, &acknowledged).await?;
        daemon.shutdown()?;
        let materialized = locators_match_commits(&database.database, "after a clean close")?;
        if acknowledged
            .iter()
            .any(|entry| entry.commit_sequence > materialized)
        {
            return Err(failure(format!(
                "reopen {reopen}: a clean close left acknowledged commands past the \
                 materialized tail {materialized}"
            )));
        }
    }
    Ok(())
}

/// The segments the database's checkpoints wrote with the rows their writer
/// derived, per the derivation evidence.
fn writer_row_segments(database: &Database) -> TestResult<u64> {
    Ok(database
        .derivation_evidence()?
        .iter()
        .filter_map(|line| line.strip_prefix("checkpoint_segments writer_rows="))
        .filter_map(|rest| rest.split(' ').next()?.parse::<u64>().ok())
        .sum())
}

// req: TXN-042, REC-001
/// ADR-0420 Amendment 3: a same-process checkpoint writes the locator rows
/// its writer derived from each segment's manifest, and they are exactly the
/// rows of the segment: one provenance row per command tiling the sequence
/// space, every row naming a present segment, and every acknowledged
/// command's retry resolving from its own idempotency row after a reopen
/// that re-derives nothing for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_writes_exactly_the_rows_its_writer_derived() -> TestResult<()> {
    let mut database = Database::new("locator-writer-rows", Profile::Standard)?;
    let transitions = LOWERED_SCHEDULED_TRANSITIONS.to_string();
    let daemon = Daemon::spawn(
        &database,
        &[
            (SCHEDULED_CHECKPOINT_TRANSITIONS, transitions.as_str()),
            ("RIFFDB_TEST_STANDARD_FOLD_START_ENTRIES", "1024"),
        ],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    while writer_row_segments(&database)? == 0 {
        if database.next_command >= MAX_LOAD_COMMANDS {
            return Err(failure(
                "no checkpoint folded the rows its writer derived into redb",
            ));
        }
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
    }
    // Killed without graceful close so the redb rows proven below come from
    // the checkpoint's own fold transaction rather than the shutdown barrier.
    drop(daemon);
    let (Some(folded), _) = fold_state(&database.database)? else {
        return Err(failure("the checkpoint wrote no fold watermark"));
    };
    let checkpointed_tail =
        locators_match_commits_through(&database.database, "at the checkpoint fold", Some(folded))?;
    if checkpointed_tail == 0 || checkpointed_tail < folded {
        return Err(failure(format!(
            "the checkpoint materialized rows only through {checkpointed_tail}, watermark {folded}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    let materialized = locators_match_commits(&database.database, "after clean close")?;
    if materialized < folded {
        return Err(failure("clean close regressed materialized rows"));
    }
    Ok(())
}

// req: TXN-042, REC-001, REC-005
/// ADR-0420 Amendment 5 item 5 (OBL-0420-12): a Hardened daemon's direct
/// commits defer their locator and pending-outbox rows, so a kill after
/// acknowledged commits and before their fold leaves them above the `META`
/// fold watermark with no rows in redb. The reopen re-derives them: every
/// acknowledged command's retry replays, the commands' provenance resolves,
/// and every pending outbox entry is counted. After the next fold, at the
/// clean close, the table holds exactly one provenance row per command.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hardened_reopen_derives_the_rows_past_the_fold_watermark() -> TestResult<()> {
    let mut database = Database::hardened("locator-hardened-fold-watermark")?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, ORDERED_PER_ROUND, false).await?;
    acknowledged.extend(database.allocate(address, ALLOCATIONS).await?);
    // Killed, not closed: nothing folds the rows these commands deferred.
    drop(daemon);
    let lowest = acknowledged
        .iter()
        .map(|entry| entry.commit_sequence)
        .min()
        .ok_or_else(|| failure("no command was acknowledged"))?;
    let (watermark, provenance) = fold_state(&database.database)?;
    let Some(watermark) = watermark else {
        return Err(failure(
            "the killed Hardened store has no fold watermark: its commits wrote their rows",
        ));
    };
    if watermark >= lowest {
        return Err(failure(format!(
            "the fold watermark {watermark} covers acknowledged sequence {lowest}"
        )));
    }
    if let Some(row) = provenance.iter().find(|first| **first > watermark) {
        return Err(failure(format!(
            "segment {row} above the watermark {watermark} has a provenance row before its fold"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    let metadata = database.authenticated()?;
    let mut client = database.connect(address).await?;
    for entry in &acknowledged {
        let traced = rpc(
            "provenance of an acknowledged command",
            client.trace_provenance(
                v1::TraceProvenanceRequest {
                    request_id: request_id()?,
                    selector: Some(v1::ProvenanceSelection {
                        selection: Some(v1::provenance_selection::Selection::CommitSequence(
                            entry.commit_sequence,
                        )),
                    }),
                },
                &metadata,
            ),
        )
        .await?;
        match traced.result {
            Some(v1::trace_provenance_response::Result::Found(provenance))
                if provenance.commit_sequence == entry.commit_sequence => {}
            other => {
                return Err(failure(format!(
                    "the provenance of command {} at {} did not resolve: {other:?}",
                    entry.index, entry.commit_sequence
                )));
            }
        }
    }
    let stats = database.stats(address).await?;
    if stats.pending_outbox_deliveries != Some(ALLOCATIONS) {
        return Err(failure(format!(
            "the reopened store counts {:?} pending outbox deliveries, not {ALLOCATIONS}",
            stats.pending_outbox_deliveries
        )));
    }
    daemon.shutdown()?;
    let materialized = locators_match_commits(&database.database, "after the fold")?;
    let highest = acknowledged
        .iter()
        .map(|entry| entry.commit_sequence)
        .max()
        .unwrap_or(0);
    if materialized < highest {
        return Err(failure(format!(
            "the fold left acknowledged sequence {highest} past the rows' tail {materialized}"
        )));
    }
    if fold_state(&database.database)?.0 != Some(materialized) {
        return Err(failure("the clean close left rows unfolded"));
    }
    Ok(())
}

// req: TXN-042, REC-001, REC-005
/// ADR-0420 Amendment 7 (OBL-0420-13): a Standard checkpoint stages its
/// locator rows in the deferred-rows map. A daemon killed after checkpoints
/// and before their fold leaves checkpointed segments above the fold
/// watermark with no rows in redb. The reopen re-derives them: every
/// acknowledged command's retry replays and its provenance resolves, and
/// after the fold at the clean close the table holds exactly one provenance
/// row per command.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_standard_reopen_derives_the_rows_past_the_fold_watermark() -> TestResult<()> {
    let mut database = Database::new("locator-standard-fold-watermark", Profile::Standard)?;
    let daemon = database.spawn_with_scheduled_transitions(LOWERED_SCHEDULED_TRANSITIONS)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    for _ in 0..STANDARD_FOLD_ROUNDS {
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
    }
    // Killed, not closed: nothing folds the rows the checkpoints deferred.
    drop(daemon);
    let (watermark, provenance) = fold_state(&database.database)?;
    let Some(watermark) = watermark else {
        return Err(failure(
            "the killed Standard store has no fold watermark: its checkpoints wrote their rows",
        ));
    };
    let checkpointed = checkpointed_segments(&database.database)?;
    let deferred = checkpointed.range(watermark + 1..).count();
    if deferred == 0 {
        return Err(failure(format!(
            "no checkpointed segment lies above the fold watermark {watermark}"
        )));
    }
    if let Some(row) = provenance.iter().find(|first| **first > watermark) {
        return Err(failure(format!(
            "segment {row} above the watermark {watermark} has a provenance row before its fold"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    let metadata = database.authenticated()?;
    let mut client = database.connect(address).await?;
    for entry in &acknowledged {
        let traced = rpc(
            "provenance of an acknowledged command",
            client.trace_provenance(
                v1::TraceProvenanceRequest {
                    request_id: request_id()?,
                    selector: Some(v1::ProvenanceSelection {
                        selection: Some(v1::provenance_selection::Selection::CommitSequence(
                            entry.commit_sequence,
                        )),
                    }),
                },
                &metadata,
            ),
        )
        .await?;
        match traced.result {
            Some(v1::trace_provenance_response::Result::Found(provenance))
                if provenance.commit_sequence == entry.commit_sequence => {}
            other => {
                return Err(failure(format!(
                    "the provenance of command {} at {} did not resolve: {other:?}",
                    entry.index, entry.commit_sequence
                )));
            }
        }
    }
    daemon.shutdown()?;
    let materialized = locators_match_commits(&database.database, "after the fold")?;
    let highest = acknowledged
        .iter()
        .map(|entry| entry.commit_sequence)
        .max()
        .unwrap_or(0);
    if materialized < highest {
        return Err(failure(format!(
            "the fold left acknowledged sequence {highest} past the rows' tail {materialized}"
        )));
    }
    let (folded, _) = fold_state(&database.database)?;
    if folded.is_none_or(|folded| folded < materialized) {
        return Err(failure(format!(
            "the clean close left rows unfolded: watermark {folded:?}, rows through {materialized}"
        )));
    }
    Ok(())
}

/// The first sequences of the segments the closed store's `COMMITS` holds.
fn checkpointed_segments(path: &std::path::Path) -> TestResult<BTreeSet<u64>> {
    let engine = redb::Database::open(path)?;
    let read = engine.begin_read()?;
    let commits = read.open_table(COMMITS)?;
    let mut firsts = BTreeSet::new();
    for entry in commits.iter()? {
        let (key, _) = entry?;
        if let Ok(bytes) = <[u8; 8]>::try_from(key.value()) {
            firsts.insert(u64::from_be_bytes(bytes));
        }
    }
    Ok(firsts)
}

/// The closed store's fold watermark and the first sequences of the
/// segments that have a provenance row.
fn fold_state(path: &std::path::Path) -> TestResult<(Option<u64>, BTreeSet<u64>)> {
    let engine = redb::Database::open(path)?;
    let read = engine.begin_read()?;
    let meta = read.open_table(META)?;
    let watermark = match meta.get(FOLD_WATERMARK)? {
        None => None,
        Some(value) => match value.value() {
            [1, sequence @ ..] if sequence.len() == 8 => {
                Some(u64::from_be_bytes(sequence.try_into()?))
            }
            _ => return Err(failure("the fold watermark is malformed")),
        },
    };
    let locators = read.open_table(COMMAND_LOCATORS)?;
    let mut provenance = BTreeSet::new();
    for entry in locators.iter()? {
        let (key, value) = entry?;
        if key.value().first() == Some(&PROVENANCE_KIND) {
            provenance.insert(u64::from_be_bytes(value.value()[2..10].try_into()?));
        }
    }
    Ok((watermark, provenance))
}

/// Lines of the database's derivation evidence that began a count of the
/// whole undelivered outbox backlog.
fn backlog_counts(database: &Database) -> TestResult<usize> {
    Ok(database
        .derivation_evidence()?
        .iter()
        .filter(|line| line.as_str() == "outbox_backlog_count")
        .count())
}

// req: REC-005
/// ADR-0420 Amendment 1 item 6: startup does no history-proportional outbox
/// work. With no outbox destination every event stays undelivered, so the
/// backlog grows with history; a restart reaches readiness, and closes,
/// without counting it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_after_a_restart_walks_no_outbox_backlog() -> TestResult<()> {
    let mut database = Database::new("outbox-backlog-readiness", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    database.write(address, WRITERS as u64, false).await?;
    let allocated = database.allocate(address, ALLOCATIONS).await?;
    if allocated.len() != usize::try_from(ALLOCATIONS)? {
        return Err(failure("every allocation must commit an undelivered event"));
    }
    daemon.shutdown()?;
    let before = backlog_counts(&database)?;
    for restart in 1..=2 {
        let daemon = database.spawn(None)?;
        daemon.address()?;
        daemon.shutdown()?;
        let after = backlog_counts(&database)?;
        if after != before {
            return Err(failure(format!(
                "restart {restart}: {} outbox backlog count(s) between start and close",
                after - before
            )));
        }
    }
    Ok(())
}

/// Checks that the closed store's `COMMAND_LOCATORS` rows are exactly the
/// rows of its materialized `COMMITS` segments: every row names a segment
/// present, and each segment has one provenance row per command, with
/// contiguous ordinals that tile the sequence space. Returns the last
/// materialized sequence.
fn locators_match_commits(path: &std::path::Path, moment: &str) -> TestResult<u64> {
    locators_match_commits_through(path, moment, None)
}

/// As [`locators_match_commits`], requiring rows only of the segments at or
/// below `watermark` when one is given: the rows of a later segment may
/// still be deferred (ADR-0420 Amendments 5 and 7).
fn locators_match_commits_through(
    path: &std::path::Path,
    moment: &str,
    watermark: Option<u64>,
) -> TestResult<u64> {
    let engine = redb::Database::open(path)?;
    let read = engine.begin_read()?;
    let commits = read.open_table(COMMITS)?;
    let mut segments = BTreeSet::new();
    for entry in commits.iter()? {
        let (key, _) = entry?;
        let key: [u8; 8] = key
            .value()
            .try_into()
            .map_err(|_| failure("a COMMITS key is a sequence"))?;
        segments.insert(u64::from_be_bytes(key));
    }
    let locators = read.open_table(COMMAND_LOCATORS).map_err(|error| {
        failure(format!(
            "{moment}: the store has no COMMAND_LOCATORS table: {error}"
        ))
    })?;
    let mut provenance: BTreeMap<u64, BTreeSet<u16>> = BTreeMap::new();
    for entry in locators.iter()? {
        let (key, value) = entry?;
        let value = value.value();
        if value.len() != 15 {
            return Err(failure(format!(
                "{moment}: a locator value is not 15 bytes"
            )));
        }
        let first = u64::from_be_bytes(value[2..10].try_into()?);
        if !segments.contains(&first) {
            return Err(failure(format!(
                "{moment}: a locator row names segment {first}, which COMMITS lacks"
            )));
        }
        if key.value().first() == Some(&PROVENANCE_KIND) {
            let ordinal = u16::from_be_bytes([value[10], value[11]]);
            if !provenance.entry(first).or_default().insert(ordinal) {
                return Err(failure(format!("{moment}: a duplicate provenance row")));
            }
        }
    }
    let mut next = None;
    let mut tail = 0;
    let required = segments
        .iter()
        .filter(|first| watermark.is_none_or(|watermark| **first <= watermark));
    for first in required {
        if next.is_some_and(|next| next != *first) {
            return Err(failure(format!(
                "{moment}: segment {first} does not follow the previous segment's rows"
            )));
        }
        let ordinals = provenance
            .get(first)
            .ok_or_else(|| failure(format!("{moment}: segment {first} has no locator rows")))?;
        let count = u64::try_from(ordinals.len())?;
        if ordinals.iter().copied().map(u64::from).ne(0..count) {
            return Err(failure(format!(
                "{moment}: segment {first} has non-contiguous command rows"
            )));
        }
        tail = first + count - 1;
        next = Some(first + count);
    }
    Ok(tail)
}
