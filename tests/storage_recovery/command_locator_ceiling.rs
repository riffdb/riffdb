#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0420's capacity claim: with production
//! durability, 32 clients write past the former in-memory locator ceiling
//! (lowered by a `test-fixtures` hook so a short run crosses it), every
//! retry returns its original outcome, every provenance read resolves, no
//! write is refused, and the locator memory census stays within the
//! (lowered) cache bound whatever the history.
// req: TXN-042, STO-031, REC-001
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use riffdb_proto::v1;
use support::*;

/// The former pool's ordinary ceiling, lowered: a few thousand commands of
/// locator ownership at the former per-command charge. Only the RED run on
/// main honoured it; no locator ceiling remains to lower.
const FORMER_CEILING_ENV: &str = "RIFFDB_TEST_LOCATOR_ORDINARY_BYTES";
const LOWERED_FORMER_CEILING: &str = "67108864";
/// The positive cache bound, lowered so the run evicts.
const CACHE_BYTES_ENV: &str = "RIFFDB_TEST_LOCATOR_CACHE_BYTES";
const LOWERED_CACHE_BYTES: u64 = 262_144;
/// The shutdown locator census line.
const LOCATOR_CENSUS_PREFIX: &str = "riffdb-locator-census-v1\t";
/// Concurrent clients: four submissions of `WRITERS` writers each.
const SUBMISSIONS: u64 = 4;
/// Commands per submission; together well past the lowered ceiling.
const PER_SUBMISSION: u64 = 5_000;
/// The scheduled checkpoint trigger, lowered so rows reach redb repeatedly.
const LOWERED_SCHEDULED_TRANSITIONS: &str = "512";

// req: TXN-042, STO-031, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writes_past_the_former_locator_ceiling_keep_memory_flat() -> TestResult<()> {
    let mut database = Database::new("locator-ceiling", Profile::Standard)?;
    let cache_bytes = LOWERED_CACHE_BYTES.to_string();
    let environment = [
        (FORMER_CEILING_ENV, LOWERED_FORMER_CEILING),
        (CACHE_BYTES_ENV, cache_bytes.as_str()),
        (
            SCHEDULED_CHECKPOINT_TRANSITIONS,
            LOWERED_SCHEDULED_TRANSITIONS,
        ),
    ];
    let mut daemon = Daemon::spawn(&database, &environment)?;
    let address = match daemon.address() {
        Ok(address) => address,
        Err(error) => {
            let _ = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT);
            return Err(failure(format!(
                "riffdbd did not start: {error}: {}",
                daemon.tail()
            )));
        }
    };
    database.bootstrap_and_deploy(address).await?;
    let first = database.next_command;
    database.next_command += SUBMISSIONS * PER_SUBMISSION;
    let mut submissions = Vec::new();
    for submission in 0..SUBMISSIONS {
        submissions.push(database.submit(
            address,
            Workload::Create,
            first + submission * PER_SUBMISSION,
            PER_SUBMISSION,
            Refusals::Fail,
        ));
    }
    let mut acknowledged = Vec::new();
    for submitted in futures_util::future::join_all(submissions).await {
        let submitted = submitted?;
        if !submitted.refusals.is_empty() {
            return Err(failure(format!(
                "writes past the former ceiling were refused: {:?}",
                submitted.refusals
            )));
        }
        acknowledged.extend(submitted.acknowledged);
    }
    if u64::try_from(acknowledged.len())? != SUBMISSIONS * PER_SUBMISSION {
        return Err(failure(format!(
            "{} of {} writes were acknowledged",
            acknowledged.len(),
            SUBMISSIONS * PER_SUBMISSION
        )));
    }
    // Every retry answers from its idempotency locator with its original
    // sequence, and every provenance resolves.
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
    let (stdout, stderr) = daemon.shutdown()?;
    let census = stdout
        .iter()
        .chain(stderr.iter())
        .rev()
        .find_map(|line| line.strip_prefix(LOCATOR_CENSUS_PREFIX))
        .ok_or_else(|| failure("shutdown emitted no locator census"))?;
    let field = |name: &str| -> TestResult<u64> {
        census
            .split('\t')
            .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))
            .ok_or_else(|| failure(format!("the locator census has no {name}: {census}")))?
            .parse()
            .map_err(Into::into)
    };
    if field("cache_bound_bytes")? != LOWERED_CACHE_BYTES
        || field("cache_bytes")? > LOWERED_CACHE_BYTES
    {
        return Err(failure(format!(
            "locator memory left its bound after {} commands: {census}",
            acknowledged.len()
        )));
    }
    Ok(())
}
