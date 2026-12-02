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

use support::*;

/// Ordered commands written before each round's allocations: past the
/// 256-transition source bound, so the outbox admission that follows
/// checkpoints the suffix in place.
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

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_checkpoint_crash_recovers_every_acknowledged_command() -> TestResult<()> {
    // A scheduled cut is started by ordered writes alone, at a lowered
    // trigger; an on-demand one by an outbox admission that finds an
    // oversized suffix.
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

/// Kills the first in-place checkpoint with `trigger` at `point`. An
/// on-demand checkpoint is started by an outbox admission that finds an
/// oversized suffix; a scheduled one by ordered writes alone reaching the
/// lowered transition trigger.
async fn crash_at(point: &str, trigger: &str) -> TestResult<()> {
    let mut database = Database::with_outbox("in-place-crash", Profile::Standard)?;
    let armed = format!("{point}:{trigger}");
    let mut daemon = if trigger == "scheduled" {
        database.spawn_killing_scheduled_anchor(&armed, LOWERED_SCHEDULED_TRANSITIONS)?
    } else {
        database.spawn_killing_in_place_anchor(&armed)?
    };
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    let mut written = 0;
    while !daemon.exited() {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure("no in-place checkpoint reached the kill point"));
        }
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, true).await?);
        written += ORDERED_PER_ROUND;
        if trigger == "on_demand" {
            acknowledged.extend(
                database
                    .allocate_until_failure(address, ALLOCATIONS_PER_ROUND)
                    .await?,
            );
            written += ALLOCATIONS_PER_ROUND;
        }
    }
    let status = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    if status.success() {
        return Err(failure(
            "the daemon exited cleanly instead of at its kill point",
        ));
    }
    // The checkpoint was in place: nothing rotated or sealed.
    if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
        return Err(failure("the killed checkpoint rotated the journal"));
    }
    // Recovery creates no commit, event or outcome: on each reopen the
    // commit tail before any new write is where the last process left it,
    // replays leave it there, and the archive gains exactly the events of
    // the allocations written since.
    let mut previous: Option<(u64, u64)> = None;
    for reopen in 1..=2 {
        let daemon = database.spawn(None)?;
        let address = daemon.address()?;
        let opened = database
            .stats(address)
            .await?
            .last_commit_sequence
            .ok_or_else(|| failure("a recovered database has no commit tail"))?;
        let acknowledged_tail = acknowledged
            .iter()
            .map(|entry| entry.commit_sequence)
            .max()
            .unwrap_or(0);
        if opened < acknowledged_tail || previous.is_some_and(|(tail, _)| tail != opened) {
            return Err(failure(format!(
                "reopen {reopen} opened at tail {opened}: acknowledged through \
                 {acknowledged_tail}, last process ended at {previous:?}"
            )));
        }
        // Every acknowledged command replays its original result: none is
        // lost, and none replays twice under a new sequence.
        database.verify_recovered(address, &acknowledged).await?;
        // The outbox delivers what the crash left pending.
        database.wait_for_outbox_idle(address).await?;
        if database.stats(address).await?.last_commit_sequence != Some(opened) {
            return Err(failure(format!(
                "reopen {reopen}: replays and delivery moved the tail past {opened}"
            )));
        }
        // With the outbox idle, no drain runs while the ordered writes grow
        // the suffix past the source bound.
        let written = database.write(address, ORDERED_PER_ROUND, false).await?;
        let allocated = database.allocate(address, ALLOCATIONS_PER_ROUND).await?;
        let new_commits = u64::try_from(written.len() + allocated.len())?;
        acknowledged.extend(written);
        acknowledged.extend(allocated);
        database.verify_recovered(address, &acknowledged).await?;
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
        let events = database.archived_events()?;
        if let Some((_, previous_events)) = previous
            && events != previous_events + ALLOCATIONS_PER_ROUND
        {
            return Err(failure(format!(
                "reopen {reopen}: the archive went from {previous_events} to {events} events \
                 for {ALLOCATIONS_PER_ROUND} allocations"
            )));
        }
        previous = Some((tail, events));
    }
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_rotates_only_when_the_extent_is_full() -> TestResult<()> {
    // Compact extents fill in a few thousand frames, so load with on-demand
    // checkpoints between rotations reaches several of each. The retention
    // lane runs throughout, so its source checkpoint requests are served
    // beside the outbox's.
    let mut database = Database::with_outbox_and_retention(
        "in-place-fullness",
        Profile::Compact,
        RETAINED_SEQUENCES,
    )?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    // One round is a small fraction of a compact extent: it checkpoints in
    // place and never rotates.
    acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
    acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
    if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
        return Err(failure(
            "an on-demand checkpoint rotated an extent that was not full",
        ));
    }
    let mut rounds = 1;
    // Retention may retire a sealed extent, so count every one ever seen.
    let mut sealed = std::collections::BTreeSet::new();
    while {
        sealed.extend(database.sealed_extent_names()?);
        sealed.len() < 2
    } {
        if rounds >= MAX_ROUNDS {
            return Err(failure("two fullness rotations never came"));
        }
        // With the outbox idle, no drain runs while the ordered writes grow
        // the suffix past the source bound.
        database.wait_for_outbox_idle(address).await?;
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
        acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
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
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    let rotations = census.get("rotations_fullness")?;
    let in_place = census.get("in_place_on_demand")?;
    // Every rotation was by fullness, and several in-place checkpoints ran
    // within each extent before it filled.
    if rotations < 2
        || census.get("rotations_reanchor")? != 0
        || in_place < 2 * rotations
        || census.get("rotation_waits")? != 0
    {
        return Err(failure(format!(
            "the journal rotated other than at fullness: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &recent).await?;
    daemon.shutdown()?;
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

/// Sequences the retention lane of the retirement test keeps below the
/// head: more than one round, so every command of the last round stays
/// resolvable, and far fewer than a compact extent holds.
const RETAINED_SEQUENCES: u64 = 512;
/// Commands written between retirement polls, to keep checkpoints waking
/// the retention lane without outrunning it.
const IDLE_ROUND: u64 = 8;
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
    // Then let retention catch up: under saturating writes the lane keeps
    // up with only a fraction of the write rate (WP-761), so its watermark
    // would never pass the first extent. A small round every few seconds
    // keeps checkpoints waking the lane. Physical reclamation retires whole
    // sealed extents only (ADR-0417 decision 10).
    let seen = database.sealed_extent_names()?;
    let deadline = std::time::Instant::now() + RETIREMENT_TIMEOUT;
    let retired = loop {
        let now = database.sealed_extent_names()?;
        if let Some(retired) = seen.difference(&now).next().cloned() {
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
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        database.write(address, IDLE_ROUND, false).await?;
    };
    // One more round lands in the active extent, which stays part full: no
    // extent seals while it is written, so the round is checkpointed in
    // place and the backup copies a live extent anchored mid-file.
    database.wait_for_outbox_idle(address).await?;
    let sealed_before = database.sealed_extent_names()?;
    let mut tail = database.write(address, ORDERED_PER_ROUND, false).await?;
    tail.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
    database.wait_for_outbox_idle(address).await?;
    let backup = database.backup(address, "mid-extent").await?;
    if database
        .sealed_extent_names()?
        .difference(&sealed_before)
        .next()
        .is_some()
    {
        return Err(failure(
            "the extent filled during the mid-extent round; the backup is not mid-extent",
        ));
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
    if census.get("rotations_fullness")? == 0
        || census.get("rotations_reanchor")? != 0
        || census.get("rotation_waits")? != 0
        || census.get("in_place_on_demand")? == 0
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
    input third: i64
    input fourth: i64
    input text: string<1048576>
    input tag: bytes<1048576>
    idempotency_key req_key
    create Note(shelf, first) as one
      else NoteExists {}
    create Note(shelf, second) as two
      else NoteExists {}
    create Note(shelf, third) as three
      else NoteExists {}
    create Note(shelf, fourth) as four
      else NoteExists {}
    set one.text = text
    set two.text = text
    set three.text = text
    set four.text = text
    set one.blob = tag
    set two.blob = tag
    set three.blob = tag
    set four.blob = tag
    return NoteStored {}
  }
}
"#;
/// The compact extent's data capacity and its header slots before the data.
const COMPACT_DATA_BYTES: usize = 8 * 1024 * 1024;
const EXTENT_DATA_OFFSET: usize = 8 * 1024;
const FRAME_ALIGNMENT: usize = 4 * 1024;
/// A sealed footer's fixed bytes and per-frame entry (ADR-0263 decision 3).
const FOOTER_FIXED_BYTES: usize = 112;
const FOOTER_ENTRY_BYTES: usize = 192;
/// The compact profile's largest padded frame: 4 MiB of frame bytes plus its
/// physical header and footer, aligned.
const COMPACT_MAX_PADDED_FRAME: usize = 4 * 1024 * 1024 + FRAME_ALIGNMENT;
/// One request is bounded to 1 MiB, so the large frame is one command that
/// writes its text into four notes: the text once as input and four times
/// as after-images. Two probe sizes fit the text size to the target frame.
const WIDE_PROBE_BYTES: [usize; 2] = [100_000, 200_000];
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

/// The padded bytes of a sealed footer indexing `entries` frames.
fn footer_bytes(entries: usize) -> usize {
    (FOOTER_FIXED_BYTES + FOOTER_ENTRY_BYTES * entries).div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT
}

/// The data bytes, frame count and largest frame's padded length of the
/// extent at `path`, read from the physical frame headers of its
/// generation (a test reads the file; the daemon is the only writer).
fn extent_frames(path: &std::path::Path) -> TestResult<(usize, usize, usize)> {
    frames_of(&std::fs::read(path)?)
}

/// As [`extent_frames`], for an extent file's bytes.
fn frames_of(bytes: &[u8]) -> TestResult<(usize, usize, usize)> {
    let mut position = EXTENT_DATA_OFFSET;
    let (mut frames, mut largest, mut generation) = (0, 0, None);
    while let Some(header) = bytes.get(position..position + 36) {
        if &header[..8] != b"RDBJPF03" {
            break;
        }
        let frame_generation = u64::from_be_bytes(header[12..20].try_into()?);
        if *generation.get_or_insert(frame_generation) != frame_generation {
            break;
        }
        let padded = usize::try_from(u32::from_be_bytes(header[32..36].try_into()?))?;
        if padded == 0 || padded % FRAME_ALIGNMENT != 0 {
            return Err(failure(format!("frame at {position} pads to {padded}")));
        }
        frames += 1;
        largest = largest.max(padded);
        position += padded;
    }
    Ok((position - EXTENT_DATA_OFFSET, frames, largest))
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
                ApplicationValue::String("n".repeat(size)),
            ),
        ]);
        inputs.insert("shelf".to_owned(), ApplicationValue::String(key));
        if wide {
            for (slot, name) in (0_i64..).zip(["first", "second", "third", "fourth"]) {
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
                ApplicationValue::Bytes(vec![u8::try_from(index % 251)?; size]),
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
