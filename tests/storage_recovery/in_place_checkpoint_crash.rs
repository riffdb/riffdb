#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0417 decisions 3, 5 and 7: an in-place
//! checkpoint's anchored header follows its durable redb commit, and a crash
//! on either side of that header, or one that tears it, recovers every
//! acknowledged command exactly once. The journal rotates only when its
//! extent is full.
// req: STO-032, REC-001, REC-002
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use riffdb_proto::v1;
use support::*;

/// Ordered commands of one round: past the 256-transition source bound, so
/// a delta-switchover attach after one round finds an oversized suffix.
const ORDERED_PER_ROUND: u64 = 320;
/// Allocations per round; each emits one event the outbox delivers.
const ALLOCATIONS_PER_ROUND: u64 = 64;
/// Bound on the rounds of one load phase.
const MAX_ROUNDS: usize = 200;
/// The scheduled trigger a killed daemon runs with: at real workloads a
/// standard extent fills long before 32,768 suffix transitions, so the
/// `test-fixtures` build lowers the trigger to reach a scheduled cut within
/// a few rounds. The trigger is the only thing it changes.
const LOWERED_SCHEDULED_TRANSITIONS: u64 = 512;
/// The scheduled trigger of the fullness test: above the promoted primary's
/// suffix when its demoted primary attaches, so the attach's on-demand cut
/// keeps its place, and below the extra ordered writes of every fourth
/// round, so those start a scheduled cut.
const FULLNESS_SCHEDULED_TRANSITIONS: u64 = 600;

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_checkpoint_crash_recovers_every_acknowledged_command() -> TestResult<()> {
    // A scheduled cut is started by ordered writes alone, at a lowered
    // trigger; an on-demand one by a follower's delta-switchover attach to
    // a primary promoted under load that finds an oversized suffix (ADR-0417
    // Amendment 2).
    for trigger in ["scheduled", "on_demand"] {
        for point in [
            "abort_before_commit",
            "abort_before_header",
            "abort_during_header",
            "abort_torn_header",
            "abort_after_header",
        ] {
            crash_at(point, trigger)
                .await
                .map_err(|error| failure(format!("{point} ({trigger}): {error}")))?;
        }
    }
    Ok(())
}

/// A primary serving at its address, with the commands it acknowledged and
/// the demoted primary of its switchover, if it was promoted by one.
type Loaded = (
    Database,
    Daemon,
    std::net::SocketAddr,
    Vec<Acknowledged>,
    Option<(Daemon, Database)>,
);

/// A follower spawned with `armed` and promoted by a lossless switchover,
/// then loaded past the 256-transition source bound before its demoted
/// primary attaches by delta: that attach's first acknowledgement finds the
/// oversized suffix and starts the promoted node's first on-demand in-place
/// checkpoint (ADR-0417 Amendment 2), which the kill point aborts.
async fn switched_over_killing_on_demand(armed: &str) -> TestResult<Loaded> {
    let mut primary = Database::replicated("in-place-crash-primary", Profile::Standard, false)?;
    let primary_daemon = primary.spawn(None)?;
    let primary_address = primary_daemon.address()?;
    primary.bootstrap_and_deploy(primary_address).await?;
    let mut acknowledged = primary
        .write(primary_address, WRITERS as u64, false)
        .await?;
    let replication = primary.replication(primary_address).await?;
    let mut database = Database::follower_of(&primary, &replication)?;
    // The promoted node delivers its pending events once it reopens as a
    // primary; in follower mode it runs no outbox.
    database.outbox = true;
    let mut daemon = database.spawn_killing_in_place_anchor(armed)?;
    let address = daemon.address()?;
    let switchover = primary
        .switchover_to(primary_address, &mut database, address, &replication)
        .await?;
    acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
    acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
    // The kill may land before the attach reports, ending its call.
    if let Err(error) = switchover.attach(&primary, primary_address).await
        && !daemon.exited()
    {
        return Err(error);
    }
    Ok((
        database,
        daemon,
        address,
        acknowledged,
        Some((primary_daemon, primary)),
    ))
}

/// Kills the first in-place checkpoint with `trigger` at `point`. An
/// on-demand checkpoint is started by a delta-switchover attach to a
/// primary promoted under load; a scheduled one by ordered writes alone
/// reaching the lowered transition trigger.
async fn crash_at(point: &str, trigger: &str) -> TestResult<()> {
    let armed = format!("{point}:{trigger}");
    let (mut database, mut daemon, address, mut acknowledged, demoted) = if trigger == "scheduled" {
        let mut database = Database::with_outbox("in-place-crash", Profile::Standard)?;
        let daemon =
            database.spawn_killing_scheduled_anchor(&armed, LOWERED_SCHEDULED_TRANSITIONS)?;
        let address = daemon.address()?;
        database.bootstrap_and_deploy(address).await?;
        let acknowledged = database.write(address, WRITERS as u64, false).await?;
        (database, daemon, address, acknowledged, None)
    } else {
        switched_over_killing_on_demand(&armed).await?
    };
    // Commands in flight when the daemon died: their outcome is unknown
    // until a reopen resolves it.
    let mut unresolved = Vec::new();
    let mut written = 0;
    while !daemon.exited() {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure("no in-place checkpoint reached the kill point"));
        }
        let mut submissions = vec![(Workload::Create, ORDERED_PER_ROUND)];
        if trigger == "on_demand" {
            submissions.push((Workload::Allocate, ALLOCATIONS_PER_ROUND));
        }
        for (workload, count) in submissions {
            let first = match workload {
                Workload::Create => &mut database.next_command,
                Workload::Allocate => &mut database.next_allocation,
            };
            let start = *first;
            *first += count;
            let submitted = database
                .submit(address, workload, start, count, Refusals::EndWriter)
                .await?;
            acknowledged.extend(submitted.acknowledged);
            unresolved.extend(submitted.unresolved);
            written += count;
        }
    }
    // The daemon died at its armed kill point and nowhere else: the point
    // named itself in the marker just before it aborted.
    let status = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    let marker = std::fs::read_to_string(database.kill_marker()).unwrap_or_default();
    {
        use std::os::unix::process::ExitStatusExt;
        if status.signal() != Some(6) || marker != armed {
            return Err(failure(format!(
                "the daemon exited {status} with marker {marker:?}, not by abort at {armed}: {}",
                daemon.tail()
            )));
        }
    }
    // The checkpoint was in place: nothing rotated or sealed.
    if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
        return Err(failure("the killed checkpoint rotated the journal"));
    }
    // The demoted primary has lost its source; only the killed node reopens.
    drop(demoted);
    // Recovery creates no commit, event or outcome: on each reopen the
    // commit tail before any new write is exactly the last durable command
    // (on the first reopen, the last acknowledged or durable in-flight one),
    // replays leave it there, and the archive holds exactly the events of
    // the allocations committed.
    let mut previous: Option<(u64, u64)> = None;
    for reopen in 1..=2 {
        let daemon = database.spawn(None)?;
        let address = daemon.address()?;
        let opened = database
            .stats(address)
            .await?
            .last_commit_sequence
            .ok_or_else(|| failure("a recovered database has no commit tail"))?;
        // Every acknowledged command replays its original result: none is
        // lost, and none replays twice under a new sequence.
        database.verify_recovered(address, &acknowledged).await?;
        // Each in-flight command either replays, made durable before the
        // kill, or commits now for the first time.
        let mut resolved_commits = 0;
        let mut durable_in_flight = Vec::new();
        let mut committed_now = Vec::new();
        if reopen == 1 {
            let metadata = database.authenticated()?;
            let mut client = database.connect(address).await?;
            for (workload, index) in std::mem::take(&mut unresolved) {
                let (status, commit_sequence) = rpc(
                    "in-flight command resolution",
                    execute(&mut client, workload, index, retries(), &metadata),
                )
                .await?;
                let entry = Acknowledged {
                    workload,
                    index,
                    commit_sequence,
                };
                if status == v1::execute_command_response::CompletionStatus::Replayed as i32 {
                    durable_in_flight.push(entry);
                } else if status == v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    committed_now.push(entry);
                } else {
                    return Err(failure(format!(
                        "in-flight {workload:?} command {index} resolved as {status}"
                    )));
                }
            }
        }
        let durable_tail = acknowledged
            .iter()
            .chain(&durable_in_flight)
            .map(|entry| entry.commit_sequence)
            .max()
            .unwrap_or(0);
        let expected = previous.map_or(durable_tail, |(tail, _)| tail);
        if opened != expected
            || committed_now
                .iter()
                .any(|entry| entry.commit_sequence <= opened)
        {
            return Err(failure(format!(
                "reopen {reopen} opened at tail {opened}, not {expected}: acknowledged and \
                 durable in-flight through {durable_tail}, last process ended at \
                 {previous:?}, in-flight commands committed now at {committed_now:?}"
            )));
        }
        resolved_commits += u64::try_from(committed_now.len())?;
        acknowledged.extend(durable_in_flight);
        acknowledged.extend(committed_now);
        // The outbox delivers what the crash left pending.
        database.wait_for_outbox_idle(address).await?;
        if database.stats(address).await?.last_commit_sequence != Some(opened + resolved_commits) {
            return Err(failure(format!(
                "reopen {reopen}: replays and delivery moved the tail past {opened} and \
                 {resolved_commits} resolved commands"
            )));
        }
        // With the outbox idle, no drain runs while the ordered writes grow
        // the suffix past the source bound.
        let written = database.write(address, ORDERED_PER_ROUND, false).await?;
        let allocated = database.allocate(address, ALLOCATIONS_PER_ROUND).await?;
        let new_commits = resolved_commits + u64::try_from(written.len() + allocated.len())?;
        let mut round_entries = Vec::with_capacity(written.len() + allocated.len());
        round_entries.extend(written.iter().cloned());
        round_entries.extend(allocated.iter().cloned());
        acknowledged.extend(written);
        acknowledged.extend(allocated);
        // Verify the newly-written commands on this reopen without appending a
        // second full-history replay audit burst before the non-rotation check;
        // every previously acknowledged command was already replayed on open.
        database.verify_recovered(address, &round_entries).await?;
        database.wait_for_outbox_idle(address).await?;
        let tail = database
            .stats(address)
            .await?
            .last_commit_sequence
            .ok_or_else(|| failure("the commit tail vanished"))?;
        if tail != opened + new_commits {
            return Err(failure(format!(
                "reopen {reopen}: {new_commits} new commands moved the tail from {opened} \
                 to {tail}"
            )));
        }
        let (_, stderr) = daemon.shutdown()?;
        let census = SpareCensus::parse(&stderr)?;
        if census.rotations()? != 0 {
            return Err(failure(format!(
                "reopen {reopen} rotated a journal that was not full: {census:?}"
            )));
        }
        // Each committed allocation emitted one event, delivered once.
        let events = database.archived_events()?;
        let allocations = u64::try_from(
            acknowledged
                .iter()
                .filter(|entry| entry.workload == Workload::Allocate)
                .count(),
        )?;
        if events != allocations
            || previous.is_some_and(|(_, previous_events)| {
                events != previous_events + ALLOCATIONS_PER_ROUND
            })
        {
            return Err(failure(format!(
                "reopen {reopen}: the archive holds {events} events for {allocations} committed \
                 allocations (previously {previous:?})"
            )));
        }
        previous = Some((tail, events));
    }
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_rotates_only_when_the_extent_is_full() -> TestResult<()> {
    // Under Standard the one on-demand trigger is a follower's
    // delta-switchover attach (ADR-0417 Amendment 2). Switch over early and
    // load the promoted primary past the source bound, so its demoted
    // primary's attach finds an oversized suffix; then keep loading it with
    // that follower attached. Compact extents fill in a few thousand frames.
    // The scheduled transition trigger is lowered so it falls inside a
    // compact extent; the byte and overlay triggers, at 128 MiB, never can,
    // and start the same in-place checkpoint.
    let mut primary = Database::replicated("in-place-fullness-primary", Profile::Compact, false)?;
    let primary_daemon = primary.spawn(None)?;
    let primary_address = primary_daemon.address()?;
    primary.bootstrap_and_deploy(primary_address).await?;
    let mut acknowledged = primary
        .write(primary_address, WRITERS as u64, false)
        .await?;
    let replication = primary.replication(primary_address).await?;
    let mut database = Database::follower_of(&primary, &replication)?;
    let daemon = database.spawn_with_scheduled_transitions(FULLNESS_SCHEDULED_TRANSITIONS)?;
    let address = daemon.address()?;
    let switchover = primary
        .switchover_to(primary_address, &mut database, address, &replication)
        .await?;
    // The promoted node journals in its configured compact extents from
    // the promotion on, and again once it restarts as a primary, whose
    // shutdown reports the writer's checkpoint starts.
    acknowledged.extend(database.write(address, WRITERS as u64, false).await?);
    compact_active_extent(&database, "after the promotion")?;
    daemon.shutdown()?;
    let daemon = database.spawn_with_scheduled_transitions(FULLNESS_SCHEDULED_TRANSITIONS)?;
    let address = daemon.address()?;
    compact_active_extent(&database, "after the promoted node restarted")?;
    // One round passes the source bound but not the scheduled trigger, and
    // is a small fraction of a compact extent: the attach that follows
    // checkpoints it in place and nothing rotates.
    acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
    switchover.attach(&primary, primary_address).await?;
    if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
        return Err(failure(
            "an on-demand checkpoint rotated an extent that was not full",
        ));
    }
    let mut rounds = 1;
    let mut sealed = std::collections::BTreeSet::new();
    while {
        sealed.extend(database.sealed_extent_names()?);
        sealed.len() < 2
    } {
        if rounds >= MAX_ROUNDS {
            return Err(failure("two fullness rotations never came"));
        }
        // Every fourth round, ordered writes alone pass the lowered
        // scheduled trigger before the round's own writes.
        if rounds % 4 == 0 {
            acknowledged.extend(
                database
                    .write(address, 2 * ORDERED_PER_ROUND, false)
                    .await?,
            );
        }
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
        rounds += 1;
    }
    // Every frame landed whole: each sealed extent is its whole frames and
    // the footer indexing them, within the extent file, so a frame that
    // would have crossed capacity began the next extent instead.
    sealed_extents_whole(&database)?;
    let retained = acknowledged
        .len()
        .saturating_sub(usize::try_from(RETAINED_SEQUENCES / 2)?);
    let recent = acknowledged.split_off(retained);
    database.verify_recovered(address, &recent).await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    let rotations = census.get("rotations_fullness")?;
    let in_place = census.get("in_place_on_demand")?;
    let scheduled = census.get("in_place_scheduled")?;
    // Every rotation was by fullness, and the attach's checkpoint request was
    // served in place: at least one on-demand cut (ADR-0417 Amendment 2
    // item 4).
    if rotations < 2
        || census.get("rotations_reanchor")? != 0
        || in_place == 0
        || census.get("rotation_waits")? != 0
    {
        return Err(failure(format!(
            "the journal rotated other than at fullness: {census:?}"
        )));
    }
    // Writes past the scheduled trigger started in-place checkpoints, not
    // rotations, and every asynchronous checkpoint the writer started is
    // one of a scheduled in-place cut, an on-demand in-place cut or a
    // fullness rotation.
    let starts = checkpoint_starts(&stdout)?;
    eprintln!(
        "in-place-fullness: {starts} checkpoint starts - {scheduled} scheduled and {in_place} \
         on-demand in place, {rotations} fullness rotations"
    );
    if scheduled == 0 || starts != scheduled + in_place + rotations {
        return Err(failure(format!(
            "{starts} checkpoint starts are not {scheduled} scheduled and {in_place} on-demand \
             in-place cuts and {rotations} rotations: {census:?}"
        )));
    }
    // The promoted node reopens as a primary and recovers the same commands.
    drop(primary_daemon);
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &recent).await?;
    daemon.shutdown()?;
    Ok(())
}

/// Writes rounds of budgets, retrying each refused command under its own
/// key, until `done` holds; returns the acknowledged commands and every
/// refusal seen.
async fn write_until(
    database: &mut Database,
    address: std::net::SocketAddr,
    mut done: impl FnMut(&Database) -> TestResult<bool>,
) -> TestResult<(Vec<Acknowledged>, Vec<Refusal>)> {
    let (mut acknowledged, mut refusals) = (Vec::new(), Vec::new());
    let mut written = 0;
    while !done(database)? {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(format!(
                "condition not reached after {written} commands: {refusals:?}"
            )));
        }
        let submitted = database
            .write_retrying_refusals(address, ROUND_COMMANDS)
            .await?;
        acknowledged.extend(submitted.acknowledged);
        refusals.extend(submitted.refusals);
        written += ROUND_COMMANDS;
    }
    Ok((acknowledged, refusals))
}

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_seal_refuses_the_next_rotations_typed_and_never_fences() -> TestResult<()> {
    // ADR-0417 Amendment 1 item 3. The `refuse_first_seals` fixture makes a
    // process's first three independent seals refuse as a seal past the
    // extent file does. Terminal audit retries see the same refusal without
    // spending a separate fixture attempt. The first rotation's background
    // seal is refused and leaves its extent at the sealing name. The next two
    // command admissions refuse with a typed limit. The fourth independent
    // seal succeeds and the rotation proceeds.
    let mut database = Database::new("refused-seal", Profile::Compact)?;
    let sealing = database.sibling(".riffjournal.sealing");
    let daemon = database.spawn(Some("refuse_first_seals"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let (mut acknowledged, refusals) = write_until(&mut database, address, |database| {
        Ok(database.sealed_extents()? >= 2)
    })
    .await?;
    eprintln!("refused-seal: refusals {refusals:?}");
    // Exactly the two rotations after the refused seal were refused, each
    // with the typed resource-limit refusal of a command never accepted: no
    // outcome uncertainty and no fence, since the same daemon then committed
    // every retried command and rotated again.
    if refusals != [Refusal::ResourceLimit, Refusal::ResourceLimit] {
        return Err(failure(format!(
            "the rotations after a refused seal were not refused typed exactly twice: \
             {refusals:?}"
        )));
    }
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("rotations_fullness")? < 2
        || census.get("rotations_reanchor")? != 0
        || census.get("fill_refusals")? != 0
    {
        return Err(failure(format!(
            "the refused seal changed the rotations: {census:?}"
        )));
    }

    // Reopen. A process whose first seal is again refused leaves the next
    // rotation's extent at the sealing name and closes cleanly over it.
    let daemon = database.spawn(Some("refuse_first_seals"))?;
    let address = daemon.address()?;
    let (more, _) = write_until(&mut database, address, |_| Ok(sealing.is_file())).await?;
    acknowledged.extend(more);
    daemon.shutdown()?;
    if !sealing.is_file() {
        return Err(failure(
            "the refused seal left no extent at the sealing name",
        ));
    }
    // The journal extents are compared byte for byte. redb's own open
    // protocol writes its file before recovery reaches the seal, so the
    // database file is checked by the next open recovering every command.
    let files = [sealing.clone(), database.active_extent()];
    let before = files
        .iter()
        .map(std::fs::read)
        .collect::<Result<Vec<_>, _>>()?;
    // An open whose seal is refused fails typed before serving, and leaves
    // every extent as it was.
    let mut refused = database.spawn(Some("refuse_first_seals"))?;
    if refused.address().is_ok() {
        return Err(failure("an open whose seal was refused served"));
    }
    let status = refused.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    let tail = refused.tail();
    eprintln!("refused-seal: refused open exited {status}: {tail}");
    // An operator sees the daemon exit 1 after logging
    // `RDB-LOG-0004 ... server lifecycle failed {"cause":"startup","class":"LimitExceeded"}`.
    if status.code() != Some(1) || !tail.contains(r#"{"cause":"startup","class":"LimitExceeded"}"#)
    {
        return Err(failure(format!(
            "an open whose seal was refused did not fail typed ({status}): {tail}"
        )));
    }
    let after = files
        .iter()
        .map(std::fs::read)
        .collect::<Result<Vec<_>, _>>()?;
    for ((path, before), after) in files.iter().zip(&before).zip(&after) {
        if before != after {
            return Err(failure(format!(
                "a refused open changed {}",
                path.display()
            )));
        }
    }
    // Once the seal can succeed, the next open seals the extent and every
    // acknowledged command recovers.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    if sealing.exists() {
        return Err(failure("the open left the extent at the sealing name"));
    }
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

/// Fails unless the active journal extent is a compact extent file.
fn compact_active_extent(database: &Database, moment: &str) -> TestResult<()> {
    let length = file_length(&database.active_extent())?;
    if length != Some(COMPACT_EXTENT_FILE_BYTES) {
        return Err(failure(format!(
            "{moment}, the active extent is {length:?} bytes, not a compact extent file of \
             {COMPACT_EXTENT_FILE_BYTES}"
        )));
    }
    Ok(())
}

/// Fails unless every sealed extent is exactly its whole frames and the
/// padded footer indexing them, within the compact extent file.
fn sealed_extents_whole(database: &Database) -> TestResult<()> {
    let directory = database
        .database
        .parent()
        .ok_or_else(|| failure("database parent"))?;
    for name in database.sealed_extent_names()? {
        let path = directory.join(&name);
        // Retention may retire it meanwhile; a retired extent has no file.
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let length = bytes.len();
        let (used, frames, _) = frames_of(&bytes)?;
        let expected = EXTENT_DATA_OFFSET + used + footer_bytes(frames);
        if length != expected || u64::try_from(length)? > COMPACT_EXTENT_FILE_BYTES {
            return Err(failure(format!(
                "sealed extent {name} is {length} bytes, not its {frames} whole frames in \
                 {used} bytes and their footer ({expected} bytes) within the extent file"
            )));
        }
    }
    Ok(())
}

/// The identity of the active journal extent file, or `None` while a
/// rotation has renamed it away and not yet renamed its successor in: a
/// fullness rotation renames a fresh extent into the active path, and an
/// in-place checkpoint keeps the file.
fn active_extent_identity(database: &Database) -> TestResult<Option<(u64, u64)>> {
    use std::os::unix::fs::MetadataExt as _;
    match std::fs::metadata(database.active_extent()) {
        Ok(metadata) => Ok(Some((metadata.dev(), metadata.ino()))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Sequences the retention lane of the retirement test keeps below the
/// head: more than one round, so every command of the last round stays
/// resolvable, and far fewer than a compact extent holds.
const RETAINED_SEQUENCES: u64 = 512;
/// Commands written between the polls of the small-then-large test, to keep
/// checkpoints waking the retention lane without outrunning it.
const IDLE_ROUND: u64 = 8;
/// The idle interval the retirement test leaves the retention lane after
/// each round: load shaping, not synchronization.
const RETENTION_IDLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);
/// Bound on the wait for retention to retire the first sealed extent.
const RETIREMENT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_extent_retires_and_a_mid_extent_backup_restores() -> TestResult<()> {
    // Beside `journal_rotates_only_when_the_extent_is_full`: the same
    // compact, outbox-delivering load, with the online retention lane on.
    let mut database = Database::with_outbox_and_retention(
        "in-place-retire",
        Profile::Compact,
        RETAINED_SEQUENCES,
    )?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    database.write(address, WRITERS as u64, false).await?;
    // Fill extents until two have sealed by fullness, so the first is wholly
    // behind the head.
    let mut rounds = 0;
    while database.sealed_extent_names()?.len() < 2 {
        if rounds >= MAX_ROUNDS {
            return Err(failure("two fullness rotations never came"));
        }
        database.wait_for_outbox_idle(address).await?;
        database.write(address, ORDERED_PER_ROUND, false).await?;
        database.allocate(address, ALLOCATIONS_PER_ROUND).await?;
        rounds += 1;
    }
    // Then let retention catch up. Physical reclamation retires whole sealed
    // extents only (ADR-0417 decision 10), and the source history below an
    // extent is reclaimed only under a license from two successive installed
    // checkpoints. With outbox transitions journaled (ADR-0418) and no
    // follower, this Compact node installs its checkpoints at fullness
    // rotations only (no scheduled or on-demand cut runs here), so each step
    // writes an ordinary round, filling the active extent toward the next
    // rotation, and waits for its deliveries. Under unbroken writes the lane
    // keeps up with only a fraction of the write rate (WP-761) and never
    // passes the first extent (it retired nothing in 300 s with no idle
    // interval), so each step also leaves the node idle for an interval. The
    // interval shapes the load; the loop synchronizes on the sealed extent
    // files, the retirement itself, under the unchanged deadline.
    let seen = database.sealed_extent_names()?;
    let deadline = std::time::Instant::now() + RETIREMENT_TIMEOUT;
    let retired = loop {
        if let Some(retired) = seen
            .difference(&database.sealed_extent_names()?)
            .next()
            .cloned()
        {
            break retired;
        }
        if std::time::Instant::now() > deadline {
            let (stdout, stderr) = daemon.shutdown()?;
            let retention = stdout
                .iter()
                .chain(&stderr)
                .filter(|line| line.contains("retention") || line.contains("census"))
                .cloned()
                .collect::<Vec<_>>();
            return Err(failure(format!(
                "retention never retired one of {} sealed extents: {retention:?}",
                seen.len()
            )));
        }
        database.write(address, ORDERED_PER_ROUND, false).await?;
        database.wait_for_outbox_idle(address).await?;
        tokio::time::sleep(RETENTION_IDLE_INTERVAL).await;
    };
    // One more round lands in the active extent, which stays part full: no
    // extent seals while it is written, so the round is checkpointed in
    // place and the backup copies a live extent anchored mid-file. The
    // rounds above leave the active extent anywhere up to full, so first
    // write until the next fullness rotation starts a fresh one. A rotation
    // renames a fresh extent into the active path at once, while its
    // predecessor's sealed file appears only after the checkpoint installs,
    // which can lag rounds behind under load; so the rotation is observed
    // by the active extent file's identity, never by the sealed names.
    let filling = active_extent_identity(&database)?;
    let mut rounds = 0;
    loop {
        if rounds >= MAX_ROUNDS {
            return Err(failure("no fullness rotation after the retirement"));
        }
        database.write(address, ORDERED_PER_ROUND, false).await?;
        rounds += 1;
        if active_extent_identity(&database)? != filling {
            break;
        }
    }
    database.wait_for_outbox_idle(address).await?;
    let mid_extent = active_extent_identity(&database)?
        .ok_or_else(|| failure("the active extent is mid-rotation after the deliveries"))?;
    let mut tail = database.write(address, ORDERED_PER_ROUND, false).await?;
    tail.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
    database.wait_for_outbox_idle(address).await?;
    let backup = database.backup(address, "mid-extent").await?;
    if active_extent_identity(&database)? != Some(mid_extent) {
        let used = std::fs::read(database.active_extent())
            .ok()
            .and_then(|bytes| frames_of(&bytes).ok())
            .map(|(used, _, _)| used);
        return Err(failure(format!(
            "the extent filled during the mid-extent round; the backup is not mid-extent \
             (the fresh extent now holds {used:?} bytes)"
        )));
    }
    // The retired extent is gone from the live store, and the backup holds
    // no copy of it.
    let generation = retired
        .rsplit_once(".sealed.")
        .map_or(retired.as_str(), |(_, generation)| generation)
        .to_owned();
    let in_backup = std::fs::read_dir(&backup)?
        .filter_map(Result::ok)
        .any(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            name.contains(".sealed.") && name.ends_with(&generation)
        });
    if database.sealed_extent_names()?.contains(&retired) || in_backup {
        return Err(failure(format!("the retired extent {retired} came back")));
    }
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    // Its rotation checks stand; it runs no follower, so no on-demand cut is
    // required (ADR-0417 Amendment 2 item 5).
    if census.get("rotations_fullness")? == 0
        || census.get("rotations_reanchor")? != 0
        || census.get("rotation_waits")? != 0
    {
        return Err(failure(format!(
            "the journal rotated other than at fullness: {census:?}"
        )));
    }

    // The mid-extent backup restores into a fresh directory, recovers every
    // command of the last round with its original result, and serves new
    // writes and deliveries.
    let mut restored = database.restored_from(&backup, "in-place-restored")?;
    let daemon = restored.spawn(None)?;
    let address = daemon.address()?;
    restored.verify_recovered(address, &tail).await?;
    let more = restored.write(address, ORDERED_PER_ROUND, false).await?;
    restored.verify_recovered(address, &more).await?;
    restored.wait_for_outbox_idle(address).await?;
    daemon.shutdown()?;

    // The source still serves the same commands after its backup.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &tail).await?;
    daemon.shutdown()?;
    Ok(())
}

/// A contract whose commands store notes of caller-chosen size, so a test
/// can write many small frames and then one close to the compact profile's
/// 4 MiB frame bound: one request is bounded to 1 MiB, so the wide command
/// writes its text into four notes on one shelf, the text once as input and
/// four times as after-images. It takes the budget contract's lineage name,
/// which the harness's bootstrap capability is scoped to, in a database of
/// its own.
const NOTE_CONTRACT: &str = r#"contract LegalSpend version 1 {
  entity Note {
    key (shelf: string<64>, slot: i64)
    field text: string<1048576>
    field blob: bytes<1048576>
  }

  aggregate Notes {
    root Note
    partition_by shelf
    conflict_key (shelf, slot)
  }

  command PutNote {
    input req_key: string<128>
    input shelf: string<64>
    input slot: i64
    input text: string<1048576>
    input blob: bytes<1048576>
    idempotency_key req_key
    create Note(shelf, slot) as note
      else NoteExists {}
    set note.text = text
    set note.blob = blob
    return NoteStored {}
  }

  command PutWideNotes {
    input req_key: string<128>
    input shelf: string<64>
    input first: i64
    input second: i64
    input text: string<1048576>
    input tag: bytes<1048576>
    idempotency_key req_key
    create Note(shelf, first) as one
      else NoteExists {}
    create Note(shelf, second) as two
      else NoteExists {}
    set one.text = text
    set two.text = text
    set one.blob = tag
    set two.blob = tag
    return NoteStored {}
  }
}
"#;
/// The compact extent's data capacity.
const COMPACT_DATA_BYTES: usize = 8 * 1024 * 1024;
/// The compact profile's largest padded frame: 4 MiB of frame bytes plus its
/// physical header and footer, aligned.
const COMPACT_MAX_PADDED_FRAME: usize = 4 * 1024 * 1024 + FRAME_ALIGNMENT;
/// Each post-image is written twice in the frame, so one command creating two
/// notes writes its text four times in the frame while fitting the 4 MiB
/// command write graph. Two probe sizes fit the text size to the target frame.
const WIDE_PROBE_BYTES: [usize; 2] = [200_000, 400_000];
const WIDE_TEXT_LIMIT: usize = 1_000_000;
/// The large frame aimed for: two pages under the compact maximum.
const WIDE_FRAME_TARGET: usize = COMPACT_MAX_PADDED_FRAME - 2 * FRAME_ALIGNMENT;
/// How far below the profile's former threshold (capacity less one maximum
/// frame) the small notes fill before the large frame.
const FILL_MARGIN: usize = 2 * FRAME_ALIGNMENT;
/// Notes replayed after load: fewer than the retained sequences.
const RECENT_NOTES: usize = 256;
/// Bound on the small notes one phase writes.
const MAX_SMALL_NOTES: u64 = 4_000;

/// The data bytes, frame count and largest frame's padded length of the
/// extent at `path`, read from the physical frame headers of its
/// generation (a test reads the file; the daemon is the only writer).
fn extent_frames(path: &std::path::Path) -> TestResult<(usize, usize, usize)> {
    frames_of(&std::fs::read(path)?)
}

/// A note command written through the public application client: its
/// index, whether it is a four-note wide command, its text size, and the
/// commit it made.
type Written = (u64, bool, usize, u64);

/// Notes written through the public application client, replayed later.
struct Notes {
    client: riffdb_client_rust::StableApplicationClient,
    metadata: riffdb_client_rust::CallMetadata,
    written: Vec<Written>,
}

/// Deterministic incompressible ASCII text of `size` bytes so ADR-0435 V4 LZ4
/// compression does not collapse synthetic near-limit frames to tiny payloads.
fn incompressible_ascii(seed: u64, size: usize) -> String {
    let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut out = String::with_capacity(size);
    for _ in 0..size {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        out.push(char::from(0x21 + (z % 94) as u8));
    }
    out
}

/// Deterministic incompressible byte payload of `size` bytes.
fn incompressible_bytes(seed: u64, size: usize) -> Vec<u8> {
    let mut state = seed.wrapping_add(0x6a09_e667_f3bc_c909);
    let mut out = Vec::with_capacity(size);
    for _ in 0..size {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        out.push(z as u8);
    }
    out
}

impl Notes {
    fn command(
        index: u64,
        wide: bool,
        size: usize,
    ) -> TestResult<riffdb_client_rust::ApplicationCommand> {
        use riffdb_client_rust::ApplicationValue;
        let size = size.max(1);
        let key = format!("note-{index:08}");
        let mut inputs = std::collections::BTreeMap::from([
            ("req_key".to_owned(), ApplicationValue::String(key.clone())),
            (
                "text".to_owned(),
                ApplicationValue::String(incompressible_ascii(
                    index.wrapping_mul(2).wrapping_add(u64::from(wide)),
                    size,
                )),
            ),
        ]);
        inputs.insert("shelf".to_owned(), ApplicationValue::String(key));
        if wide {
            for (slot, name) in (0_i64..).zip(["first", "second"]) {
                inputs.insert(name.to_owned(), ApplicationValue::I64(slot));
            }
            inputs.insert(
                "tag".to_owned(),
                ApplicationValue::Bytes(vec![u8::try_from(index % 251)?]),
            );
        } else {
            inputs.insert("slot".to_owned(), ApplicationValue::I64(0));
            inputs.insert(
                "blob".to_owned(),
                ApplicationValue::Bytes(incompressible_bytes(index.wrapping_mul(3) + 7, size)),
            );
        }
        let name = if wide { "PutWideNotes" } else { "PutNote" };
        Ok(riffdb_client_rust::ApplicationCommand::new(
            name,
            Some(1),
            inputs,
        )?)
    }

    async fn connect(database: &Database, address: std::net::SocketAddr) -> TestResult<Self> {
        let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(RPC_TIMEOUT);
        Ok(Self {
            client: rpc(
                "application connection",
                riffdb_client_rust::StableApplicationClient::connect(endpoint),
            )
            .await?,
            metadata: database.authenticated()?,
            written: Vec::new(),
        })
    }

    async fn write(&mut self, wide: bool, size: usize) -> TestResult<()> {
        let index = u64::try_from(self.written.len())?;
        let result = rpc(
            "note command",
            self.client.execute_command(
                Self::command(index, wide, size)?,
                one_attempt(),
                &self.metadata,
            ),
        )
        .await?;
        let sequence = result
            .commit_sequence
            .ok_or_else(|| failure("a stored note has no commit sequence"))?;
        self.written.push((index, wide, size, sequence));
        Ok(())
    }

    /// Writes one note of `size` text and `size` blob bytes.
    async fn put(&mut self, size: usize) -> TestResult<()> {
        self.write(false, size).await
    }

    /// Writes four notes of `size` text bytes in one command.
    async fn put_wide(&mut self, size: usize) -> TestResult<()> {
        self.write(true, size).await
    }

    /// Every command in `written` replays its original commit.
    async fn verify(&mut self, written: &[Written]) -> TestResult<()> {
        for &(index, wide, size, sequence) in written {
            let result = rpc(
                "note replay",
                self.client.execute_command(
                    Self::command(index, wide, size)?,
                    retries(),
                    &self.metadata,
                ),
            )
            .await?;
            if !result.replayed || result.commit_sequence != Some(sequence) {
                return Err(failure(format!(
                    "note {index} at sequence {sequence} replayed as {:?} (replayed {})",
                    result.commit_sequence, result.replayed
                )));
            }
        }
        Ok(())
    }
}

/// The newest notes, well inside the retained history.
fn recent(written: &[Written]) -> Vec<Written> {
    written[written.len().saturating_sub(RECENT_NOTES)..].to_vec()
}

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_commands_then_a_large_one_fill_seal_retire_and_back_up() -> TestResult<()> {
    // ADR-0417 Amendment 1: each footer entry costs 192 bytes, so an extent
    // of many small frames that then admits one frame near the maximum must
    // rotate before frames plus footer outgrow the extent file.
    let mut database = Database::with_outbox_and_retention(
        "footer-reserve",
        Profile::Compact,
        RETAINED_SEQUENCES,
    )?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, NOTE_CONTRACT)
        .await?;
    let mut notes = Notes::connect(&database, address).await?;
    let active = database.active_extent();
    // Fit the wide command's text size to a frame just under the maximum:
    // its frame grows linearly with the text.
    let mut probes = [0; 2];
    for (probe, size) in probes.iter_mut().zip(WIDE_PROBE_BYTES) {
        notes.put_wide(size).await?;
        *probe = extent_frames(&active)?.2;
    }
    let slope = probes[1]
        .checked_sub(probes[0])
        .filter(|slope| *slope != 0)
        .ok_or_else(|| failure("a larger wide command did not make a larger frame"))?;
    let wide_size = (WIDE_PROBE_BYTES[1]
        + (WIDE_FRAME_TARGET - probes[1]) * (WIDE_PROBE_BYTES[1] - WIDE_PROBE_BYTES[0]) / slope)
        .min(WIDE_TEXT_LIMIT);
    // Small notes until the extent holding the probes rotates, so the fill
    // starts in a fresh extent.
    let mut small = 0;
    let mut previous = extent_frames(&active)?.0;
    loop {
        notes.put(1).await?;
        small += 1;
        let used = extent_frames(&active)?.0;
        if used < previous {
            previous = used;
            break;
        }
        previous = used;
        if small >= MAX_SMALL_NOTES {
            return Err(failure("the probe extent never rotated"));
        }
    }
    // Many small notes, until the extent is a page or two below where it
    // was full before ADR-0417 Amendment 1 (capacity less one maximum
    // frame), or until it rotates first: with the footer reserved it is
    // full, and rotates, before that.
    let mut filled = (previous, 0);
    let rotated = loop {
        let (used, frames, _) = extent_frames(&active)?;
        if used < previous {
            break true;
        }
        previous = used;
        filled = (used, frames);
        if used + COMPACT_MAX_PADDED_FRAME + FILL_MARGIN >= COMPACT_DATA_BYTES {
            break false;
        }
        if small >= 2 * MAX_SMALL_NOTES {
            return Err(failure("the small notes never filled the extent"));
        }
        notes.put(1).await?;
        small += 1;
    };
    let (used, frames) = filled;
    // Then the large frame. After the filled extent's frames and beside a
    // footer indexing them all it would cross the extent file, so it must
    // land whole in a fresh extent: the full extent rotated before it.
    let sealed_before = database.sealed_extent_names()?.len();
    let before = extent_frames(&active)?;
    notes.put_wide(wide_size).await?;
    let (after, after_frames, wide_frame) = extent_frames(&active)?;
    eprintln!(
        "footer-reserve: {small} small notes filled {used} bytes in {frames} frames \
         (footer {}, rotated {rotated}); a {wide_size}-byte wide command made a \
         {wide_frame}-byte frame, leaving the active extent at {after} bytes in \
         {after_frames} frames",
        footer_bytes(frames + 1),
    );
    // Without the rotation, the frame after the filled extent's frames and
    // beside their footer must cross the extent file, or the test proves
    // nothing.
    if !rotated && used + wide_frame + footer_bytes(frames + 1) <= COMPACT_DATA_BYTES {
        return Err(failure(format!(
            "the {wide_frame}-byte frame after {used} bytes in {frames} frames fits \
             beside its footer, so the scenario proves nothing"
        )));
    }
    // Background maintenance may add a frame of its own beside it.
    let landed_whole_in_a_fresh_extent = after >= wide_frame && after < used + wide_frame;
    if !landed_whole_in_a_fresh_extent {
        return Err(failure(format!(
            "the {wide_frame}-byte frame did not land whole in a fresh extent: the \
             active extent went from {before:?} to ({after}, {after_frames})"
        )));
    }
    // More small notes until the extent holding the large frame seals too.
    while database.sealed_extent_names()?.len() < sealed_before + 2 {
        if small >= 2 * MAX_SMALL_NOTES {
            return Err(failure("the extent holding the large note never sealed"));
        }
        notes.put(1).await?;
        small += 1;
    }
    sealed_extents_whole(&database)?;
    // The newest notes replay; retention keeps only the recent history.
    let written = recent(&notes.written);
    if let Err(error) = notes.verify(&written).await {
        eprintln!("footer-reserve: replay failed: {}", daemon.tail());
        return Err(error);
    }
    // The backup copies and validates every sealed extent.
    let backup = database.backup(address, "footer-reserve").await?;
    // Retention retires the sealed extents holding the small notes and the
    // large one.
    let targets = database.sealed_extent_names()?;
    let deadline = std::time::Instant::now() + RETIREMENT_TIMEOUT;
    while database
        .sealed_extent_names()?
        .intersection(&targets)
        .next()
        .is_some()
    {
        if std::time::Instant::now() > deadline {
            let (_, stderr) = daemon.shutdown()?;
            return Err(failure(format!(
                "retention never retired {targets:?}: {:?}",
                SpareCensus::parse(&stderr)?
            )));
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        for _ in 0..IDLE_ROUND {
            notes.put(1).await?;
        }
    }
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("rotations_fullness")? == 0 || census.get("rotations_reanchor")? != 0 {
        return Err(failure(format!(
            "the journal rotated other than at fullness: {census:?}"
        )));
    }
    // The backup restores and replays every note written before it.
    let restored = database.restored_from(&backup, "footer-reserve-restored")?;
    let daemon = restored.spawn(None)?;
    let address = daemon.address()?;
    if let Err(error) = Notes::connect(&restored, address)
        .await?
        .verify(&written)
        .await
    {
        eprintln!("footer-reserve: restored replay failed: {}", daemon.tail());
        return Err(error);
    }
    daemon.shutdown()?;
    // The source, its sealed extents retired, still replays its newest notes.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    let latest = recent(&notes.written);
    if let Err(error) = Notes::connect(&database, address)
        .await?
        .verify(&latest)
        .await
    {
        eprintln!("footer-reserve: reopened replay failed: {}", daemon.tail());
        return Err(error);
    }
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, REC-002, TXN-041
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn near_limit_journal_frame_recovers_after_kill_and_restart() -> TestResult<()> {
    // ADR-0039 Amendment 2: one command near the 4 MiB per-command write cap
    // writes an uncheckpointed ~4 MiB journal frame into the active extent;
    // killing riffdbd with SIGKILL and restarting replays that frame through
    // admit_native_layout and recovers the committed command intact.
    let mut database = Database::with_outbox("near-limit-frame-crash", Profile::Standard)?;
    let mut daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, NOTE_CONTRACT)
        .await?;
    let mut notes = Notes::connect(&database, address).await?;
    let active = database.active_extent();
    let mut probes = [0; 2];
    for (probe, size) in probes.iter_mut().zip(WIDE_PROBE_BYTES) {
        notes.put_wide(size).await?;
        *probe = extent_frames(&active)?.2;
    }
    let slope = probes[1]
        .checked_sub(probes[0])
        .filter(|slope| *slope != 0)
        .ok_or_else(|| failure("a larger wide command did not make a larger frame"))?;
    let wide_size = (WIDE_PROBE_BYTES[1]
        + (WIDE_FRAME_TARGET - probes[1]) * (WIDE_PROBE_BYTES[1] - WIDE_PROBE_BYTES[0]) / slope)
        .min(1_030_000);
    notes.put_wide(wide_size).await?;
    let (_, _, largest_frame) = extent_frames(&active)?;
    if largest_frame < 4_000_000 {
        return Err(failure(format!(
            "expected a journal frame near the 4 MiB cap, got {largest_frame} bytes"
        )));
    }
    if database.sealed_extents()? != 0 {
        return Err(failure(
            "the near-limit frame rotated or sealed before kill",
        ));
    }

    let _ = daemon.commands.send(ReaperCommand::Kill);
    let status = daemon.wait_for_exit(PROCESS_KILL_TIMEOUT)?;
    if status.success() {
        return Err(failure("SIGKILL must not exit cleanly"));
    }

    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    let mut recovered = Notes::connect(&database, address).await?;
    recovered.written = notes.written.clone();
    recovered.verify(&notes.written).await?;
    recovered.put(32).await?;
    let all_written = recovered.written.clone();
    recovered.verify(&all_written).await?;
    daemon.shutdown()?;
    Ok(())
}
