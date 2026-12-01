//! A follower's bootstrap from a primary reports the primary's held-artifact
//! custody proof work (`riffdb-bootstrap-custody-work-v1`) without
//! overflowing the primary's 64-sample storage evidence outlet: a release
//! that the current source pin proves without native proof rows is not proof
//! work and is not sampled, so a bootstrap writes no
//! `riffdb-storage-evidence-dropped-v1` loss report.
// req: REP-003
use super::source_refusal_stall::{assert_ready, spawn_logged};
use super::support::*;
use serde_json::Value;

const CUSTODY_WORK: &str = "riffdb-bootstrap-custody-work-v1\t";
const DROPPED: &str = "riffdb-storage-evidence-dropped-v1\t";

/// Node `name`'s storage evidence lines starting with `prefix`.
fn evidence(fixture: &Fixture, name: &str, prefix: &str) -> Vec<String> {
    std::fs::read_to_string(fixture.root().join(format!("{name}-logs/riffdb.log")))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let record: Value = serde_json::from_str(line).ok()?;
            let line = record["attributes"]["evidence"].as_str()?;
            line.starts_with(prefix).then(|| line.to_owned())
        })
        .collect()
}

/// The numeric field `name` of a custody-work line.
fn field(line: &str, name: &str) -> u64 {
    line.split('\t')
        .find_map(|part| part.strip_prefix(name)?.strip_prefix('='))
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("{line} has no {name}"))
}

// req: REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_bootstrap_reports_custody_proof_work_without_dropping_evidence() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = spawn_logged(&fixture, "primary", None);
    assert_ready(&primary);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    super::workload::deploy(&mut client, &admin).await;
    drop(client);
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    // The final drain at shutdown emits every sample still queued and
    // reports any loss, so the primary's log is complete once it stops.
    stop(&mut primary);

    let work = evidence(&fixture, "primary", CUSTODY_WORK);
    assert!(
        !work.is_empty(),
        "the bootstrap's custody proof is reported"
    );
    for line in &work {
        assert!(
            field(line, "initial_rows") + field(line, "continued_rows") > 0
                || field(line, "result") != 0,
            "a sample reports native proof work, a yield or a refusal: {line}"
        );
    }
    assert_eq!(
        evidence(&fixture, "primary", DROPPED),
        Vec::<String>::new(),
        "one bootstrap overflowed the primary's evidence outlet ({} custody samples kept)",
        work.len()
    );
}
