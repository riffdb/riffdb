//! The vote and durability fences over real daemons (ADR-0387 decision 6a,
//! annex 4.1; ADR-0405 decision 6): a frame delivered after a member's vote
//! moved above its epoch is refused and acknowledged by no one; a role change
//! rebinds the plane's frontier source and epoch stepper to the new graph;
//! a follower's reports and acknowledgements read its durable received
//! frontier while its read publication trails; and a designee completed by
//! restart recovery restarts as the primary. Each hold is a file the test
//! creates and removes, and each daemon reports when the hold takes effect.

use super::failover::{
    Seen, Voters, application_head, assert_promoted_once, await_designee, name, released_on,
    retained_receipts, seen,
};
use super::*;

/// Whether the role state at `path` records the `Primary` role.
fn records_primary(path: &std::path::Path) -> Option<String> {
    let recorded: String = std::fs::read_to_string(path)
        .ok()?
        .split_whitespace()
        .collect();
    recorded
        .contains("\"role\":\"primary\"")
        .then_some(recorded)
}

/// The path of the hold file `file` under the fixture root, as text.
fn hold_path(voters: &Voters, file: &str) -> (PathBuf, String) {
    let path = voters.fixture.root().join(file);
    let text = path.to_str().unwrap().to_owned();
    (path, text)
}

/// The number after the last tab of an observation `line`.
fn last_number(line: &str) -> u64 {
    line.rsplit('\t').next().unwrap().parse().unwrap()
}

/// Node `id`'s application frontier as its own Stats report it: what its
/// published reads have applied. A follower whose generation is still
/// starting, or restarting its receiver, answers `StorageUnavailable` and is
/// asked again, within the group timeout.
pub(super) async fn applied_on(voters: &Voters, id: u64) -> Option<u64> {
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut client = voters.fixture.client(name(id)).await;
    let stats = loop {
        match client
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id(),
                },
                &voters.admin,
            )
            .await
        {
            Ok(stats) => break stats,
            Err(riffdb_client_rust::ClientError::Public(refused))
                if refused.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable
                    && Instant::now() < deadline =>
            {
                tokio::task::yield_now().await;
            }
            Err(error) => panic!("node {id} stats: {error:?}"),
        }
    };
    match stats
        .replication
        .and_then(|replication| replication.applied_frontier)
        .and_then(|frontier| frontier.application)
        .and_then(|position| position.position)
    {
        Some(v1::frontier_position::Position::AppliedThrough(through)) => Some(through),
        _ => None,
    }
}

/// Node `id`'s frontier report, asked by member 1 under its own leaf and
/// the replication credential; retried while the node does not answer one.
async fn report_of(
    voters: &Voters,
    id: u64,
    deadline: Instant,
) -> riffdb_proto::control::v1::ControlFrontierReportV1 {
    report_by(voters, 1, id, deadline).await
}

/// Node `id`'s frontier report, asked by member `sender` under its own leaf
/// and the replication credential; retried while the node does not answer
/// one.
pub(super) async fn report_by(
    voters: &Voters,
    sender: u64,
    id: u64,
    deadline: Instant,
) -> riffdb_proto::control::v1::ControlFrontierReportV1 {
    let token = std::fs::read_to_string(voters.fixture.root().join("replication.token")).unwrap();
    let leaf = &voters.certificates.nodes[usize::try_from(sender - 1).unwrap()];
    loop {
        assert!(Instant::now() < deadline, "node {id} never reported");
        if let Outcome::Answered(control_frontier_report_response_v1::Result::Report(report)) =
            frontier_report(
                &voters.certificates,
                id,
                voters.cluster(id),
                Some(leaf),
                Some(token.trim()),
                sender,
                id,
            )
            .await
        {
            return report;
        }
        // Each request is one bounded round trip; a refusal is asked again.
        tokio::task::yield_now().await;
    }
}

/// A frontier report's durable head: its epoch, sequence and history hash.
pub(super) fn head_of(
    report: &riffdb_proto::control::v1::ControlFrontierReportV1,
) -> (u64, u64, Vec<u8>) {
    (
        report.leadership_epoch,
        report.transaction_sequence,
        report.history_hash.clone(),
    )
}

/// Waits until nodes 2 and 3 both report primary node 1's own durable head,
/// read from node 1 itself before and after theirs, so the followers hold
/// exactly the primary's tail at that moment and neither is behind the
/// other. Returns that head. The reports are read, not slept on.
pub(super) async fn followers_hold_primary_tail(
    voters: &Voters,
    deadline: Instant,
) -> (u64, u64, Vec<u8>) {
    loop {
        assert!(
            Instant::now() < deadline,
            "the followers never held the primary's tail"
        );
        let primary = head_of(&report_by(voters, 2, 1, deadline).await);
        let held = [
            head_of(&report_of(voters, 2, deadline).await),
            head_of(&report_of(voters, 3, deadline).await),
        ];
        let after = head_of(&report_by(voters, 2, 1, deadline).await);
        if held.iter().all(|head| *head == primary) && after == primary {
            return primary;
        }
        tokio::task::yield_now().await;
    }
}

/// The file node 1 records its counted acknowledged points in when it is
/// started with [`acknowledged_points_environment`].
fn acknowledged_points(voters: &Voters) -> PathBuf {
    voters.fixture.root().join("acknowledged-points.tsv")
}

/// The environment that makes node 1 record each follower's counted
/// acknowledged point (`RIFFDB_TEST_ACKNOWLEDGED_POINTS`), which
/// [`followers_acknowledge_primary_tail`] reads.
pub(super) fn acknowledged_points_environment(voters: &Voters) -> (&'static str, String) {
    (
        "RIFFDB_TEST_ACKNOWLEDGED_POINTS",
        acknowledged_points(voters).to_str().unwrap().to_owned(),
    )
}

/// Waits until node 1, started with [`acknowledged_points_environment`],
/// has counted both followers' acknowledgements of its own durable head,
/// read before and after the points. Returns that head.
///
/// Holding the tail is not enough for a primary that must stop with nothing
/// but source-only frames past it: a follower that applied a frame on a
/// stream that cannot carry its acknowledgement ends that stream and opens
/// another to acknowledge (ADR-0413 decision 3), and the new stream's
/// audited establishment appends `JournaledServiceAudit` frames on the
/// primary after both followers already held its tail. Once both followers'
/// acknowledgements are counted at the head, neither owes an
/// acknowledgement, so neither reopens and nothing appends another frame
/// until the next write. The points file is replaced under the points lock,
/// so it never goes backwards.
pub(super) async fn followers_acknowledge_primary_tail(
    voters: &Voters,
    deadline: Instant,
) -> (u64, u64, Vec<u8>) {
    let points = acknowledged_points(voters);
    let mut backoff = PollBackoff::new();
    loop {
        assert!(
            Instant::now() < deadline,
            "the followers never acknowledged the primary's tail"
        );
        let primary = head_of(&report_by(voters, 2, 1, deadline).await);
        let counted: Vec<u64> = std::fs::read_to_string(&points)
            .unwrap_or_default()
            .lines()
            .map(|line| line.rsplit('\t').next().unwrap().parse().unwrap())
            .collect();
        let after = head_of(&report_by(voters, 2, 1, deadline).await);
        if counted.len() == 2 && counted.iter().all(|point| *point == primary.1) && after == primary
        {
            return primary;
        }
        backoff.pause_async().await;
    }
}

/// Reads `process`'s lines until one starts with `wanted`, returning it.
pub(super) fn line_of(process: &ChildProcessController, wanted: &str, deadline: Instant) -> String {
    expect_line(process, &format!("{OBSERVED}\t{wanted}"), deadline)
}

/// ADR-0387 decision 6a and annex 4.1 (CPC-006, REP-003): node 2's stream
/// from the primary is held with a frame of epoch e in hand, not yet
/// durable, while the primary's control traffic is cut both ways. The
/// survivors elect a new leader and node 2's vote moves above e; node 3,
/// which acknowledged the frame, is designated. Released only then, the
/// late frame is refused by node 2: it applies nothing of it, and the
/// primary records no acknowledgement of it from node 2.
// req: CPC-006, REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_refuses_a_frame_delivered_after_its_vote_and_acknowledges_none() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(50).await;
    let (stream, stream_text) = hold_path(&voters, "stream.hold");
    let (cut, cut_text) = hold_path(&voters, "control.cut");
    voters
        .form_each(
            &[("RIFFDB_TEST_CONTROL_CUT", cut_text.as_str())],
            [&[("RIFFDB_TEST_STREAM_HOLD", stream_text.as_str())], &[]],
            deadline,
        )
        .await;

    // Node 2 holds the next frame it receives; node 3 acknowledges it, so
    // the write is released under the quorum of one.
    std::fs::write(&stream, b"").unwrap();
    let late = released_on(&voters, 1, 0x7c, deadline).await;
    assert!(!late.replayed);
    let written = late.commit_sequence.expect("a committed write");
    let held = last_number(&line_of(voters.node(2), "stream-held\t", deadline));
    assert!(
        applied_on(&voters, 2).await < Some(written),
        "node 2 holds the frame unapplied"
    );

    // The primary is cut off; node 2 votes above the held frame's epoch.
    std::fs::write(&cut, b"").unwrap();
    line_of(voters.node(1), "control-cut", deadline);
    let voted = loop {
        let voted = last_number(&line_of(voters.node(2), "voted\t", deadline));
        if voted > held {
            break voted;
        }
    };
    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(
        designee, 3,
        "the holder of the released write is designated"
    );

    // The late frame reaches node 2's vote check only now.
    std::fs::remove_file(&stream).unwrap();
    line_of(voters.node(2), "stream-released", deadline);
    loop {
        assert!(Instant::now() < deadline, "node 2 never refused the frame");
        match seen(voters.node(2), Duration::from_millis(100)) {
            Seen::Line(line) if line.starts_with(&format!("{OBSERVED}\tframe-refused\t")) => {
                assert_eq!(last_number(&line), held, "the held frame's epoch");
                break;
            }
            Seen::Line(line) => assert!(
                !line.starts_with("riffdbd-test-failure-v1") && !line.ends_with("\tfailed"),
                "node 2: {line}"
            ),
            Seen::Exited => panic!("node 2 exited"),
            Seen::Quiet => {}
        }
        assert!(
            applied_on(&voters, 2).await < Some(written),
            "node 2 applied a frame of epoch {held} received after its vote at {voted}"
        );
    }
    assert!(applied_on(&voters, 2).await < Some(written));

    for id in [2, 3, 1] {
        voters.stop(id);
    }
    // Node 2's store never held the frame, and the primary recorded no
    // acknowledgement of it from node 2: of its two followers only one,
    // node 3, acknowledged the write.
    let follower = super::oracle::follower(&voters.fixture.database(name(2)))
        .journal_tail_history()
        .unwrap();
    assert!(follower.tail().frontier().application().map(|s| s.get()) < Some(written));
    let progress = open_primary(&voters.fixture.database(name(1)))
        .shared_ports()
        .observe_replication_source_progress_v3()
        .unwrap();
    let acknowledged = |k: u32| {
        progress
            .kth_follower_acknowledged(std::num::NonZeroU32::new(k).unwrap())
            .and_then(|point| point.frontier().application())
            .map(|sequence| sequence.get())
    };
    assert!(acknowledged(1) >= Some(written), "node 3 acknowledged it");
    assert!(
        acknowledged(2) < Some(written),
        "node 2 acknowledged nothing of the late frame"
    );
}

/// ADR-0405 decision 6 and ADR-0403 over real daemons: the primary dies and
/// a survivor is designated by `Fork`. Its promotion replaces its follower
/// graph by a primary graph, and the plane's frontier source and epoch
/// stepper follow: its frontier reports carry the new incarnation at the
/// designated epoch, and once leadership moves away and back it is continued
/// by an epoch step written through the new graph's stepper, after which it
/// reports the stepped epoch and admits a new write. Both writes are
/// released once the other survivor crosses the designee's anchor and
/// acknowledges under each epoch (ADR-0410 decision 2).
// req: CPC-028, CPC-027
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_designees_promotion_rebinds_the_plane_to_its_primary_graph() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(51).await;
    let transfers = [
        hold_path(&voters, "transfer-2"),
        hold_path(&voters, "transfer-3"),
    ];
    voters
        .form_each(
            &[],
            [
                &[("RIFFDB_TEST_TRANSFER", transfers[0].1.as_str())],
                &[("RIFFDB_TEST_TRANSFER", transfers[1].1.as_str())],
            ],
            deadline,
        )
        .await;
    let acknowledged = released_on(&voters, 1, 0x7d, deadline).await;
    assert!(!acknowledged.replayed);
    // Under K = 1 the write is released on one follower's acknowledgement,
    // so the other can still be behind it. The test is about crossing the
    // designee's anchor in place (ADR-0410 decision 2), which only a store at
    // the anchor's predecessor tail does; one behind it is a rebuild
    // (decision 3), which `a_member_behind_minimum_resume_bootstraps_under_its_anchor_registration`
    // covers. So the kill waits until both followers report the same durable
    // head at or past the write: whichever is designated, the other then
    // holds exactly its predecessor tail. The reports are read, not slept on.
    let written = acknowledged.commit_sequence.expect("a committed write");
    let before = loop {
        assert!(Instant::now() < deadline, "the followers never converged");
        let before = [
            report_of(&voters, 2, deadline).await,
            report_of(&voters, 3, deadline).await,
        ];
        let head = |report: &riffdb_proto::control::v1::ControlFrontierReportV1| {
            (
                report.leadership_epoch,
                report.transaction_sequence,
                report.history_hash.clone(),
            )
        };
        if head(&before[0]) == head(&before[1])
            && applied_on(&voters, 2).await >= Some(written)
            && applied_on(&voters, 3).await >= Some(written)
        {
            break before;
        }
    };
    let old = voters.lineage.history_incarnation();
    for report in &before {
        assert_eq!(report.history_incarnation, old);
    }
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    let index = usize::try_from(designee - 2).unwrap();

    // The plane reads the promoted primary graph: the new incarnation at
    // the designated epoch, above the follower graph's.
    let promoted = loop {
        let report = report_of(&voters, designee, deadline).await;
        if report.history_incarnation != old {
            break report;
        }
    };
    assert_eq!(
        promoted.history_incarnation,
        old + 1,
        "the Fork's incarnation"
    );
    assert!(promoted.leadership_epoch > before[index].leadership_epoch);
    // A write at the designated epoch.
    assert!(
        !released_on(&voters, designee, 0x7e, deadline)
            .await
            .replayed
    );
    // The reports follow the new graph's head as it writes.
    let written = loop {
        let report = report_of(&voters, designee, deadline).await;
        if report.transaction_sequence > promoted.transaction_sequence {
            break report;
        }
    };
    assert_eq!(
        (written.history_incarnation, written.leadership_epoch),
        (promoted.history_incarnation, promoted.leadership_epoch)
    );

    // Leadership moves to the other survivor and back: the designee is
    // continued, stepping its epoch through the new graph's stepper.
    std::fs::write(&transfers[index].0, other.to_string()).unwrap();
    line_of(
        voters.node(designee),
        &format!("transferred\t{other}"),
        deadline,
    );
    loop {
        let line = line_of(voters.node(designee), "designation\t", deadline);
        assert!(
            !line.ends_with("\tOperator") && !line.ends_with("\tFailed"),
            "{line}"
        );
        if line.ends_with("\tDesignated") {
            break;
        }
    }
    std::fs::remove_file(&transfers[index].0).unwrap();
    let continued = loop {
        let report = report_of(&voters, designee, deadline).await;
        if report.leadership_epoch > promoted.leadership_epoch {
            break report;
        }
    };
    assert_eq!(
        continued.history_incarnation, promoted.history_incarnation,
        "Continue keeps the incarnation"
    );
    assert!(
        !released_on(&voters, designee, 0x7f, deadline)
            .await
            .replayed
    );
    let after = loop {
        let report = report_of(&voters, designee, deadline).await;
        if report.transaction_sequence > written.transaction_sequence {
            break report;
        }
    };
    assert_eq!(after.leadership_epoch, continued.leadership_epoch);
    voters.stop(other);
    voters.stop(designee);

    // The designee's store holds that step, from the designated epoch to
    // the continued one, and its lineage is the continued epoch. The
    // promotion is read first, before the store is opened in this process,
    // so its read-only inspection never races that store's release.
    let lineage = assert_promoted_once(&voters, designee);
    assert_eq!(lineage.leadership_epoch().get(), continued.leadership_epoch);
    let path = voters.fixture.database(name(designee));
    let steps = retained_receipts(&path)
        .into_iter()
        .filter_map(|(_, _, step)| step)
        .collect::<Vec<_>>();
    assert!(
        steps.contains(&(promoted.leadership_epoch, continued.leadership_epoch)),
        "a step from the designated epoch to the continued one: {steps:?}"
    );
}

/// ADR-0387 annex 4.1 (CPC-006): with node 3 stopped, node 2 is the only
/// follower that can acknowledge, and its read publication is held after
/// durability. The primary still releases a write on its first attempt,
/// so node 2's acknowledgement carried its durable received frontier; its
/// published reads trail that write, while its frontier report names its
/// durable received frame exactly; and the released write lies within that
/// durable frontier.
// req: CPC-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_followers_report_and_acknowledgement_use_its_durable_frontier_while_publication_trails()
{
    use riffdb_ticketdesk::*;
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(52).await;
    let (hold, hold_text) = hold_path(&voters, "publication.hold");
    voters
        .form_each(
            &[],
            [&[("RIFFDB_TEST_PUBLICATION_HOLD", hold_text.as_str())], &[]],
            deadline,
        )
        .await;
    voters.stop(3);
    std::fs::write(&hold, b"").unwrap();
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(1)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    let released = client
        .create_organization(CreateOrganizationInput {
            name: "trailing publication".into(),
            organization_id: riffdb_app_baseline_core::format_uuid([0x7c; 16]),
            idempotency_key: "trailing-publication-probe".into(),
        })
        .await
        .unwrap_or_else(|error| {
            panic!("released only on node 2's durable acknowledgement: {error:?}")
        });
    assert!(!released.replayed);
    let written = released.commit_sequence.expect("a committed write");
    let kept = last_number(&line_of(voters.node(2), "publication-held\t", deadline));
    assert!(
        applied_on(&voters, 2).await < Some(written),
        "node 2's published reads trail the write"
    );
    let report = report_of(&voters, 2, deadline).await;
    // The report reaches the kept-back durable frame, which the published
    // reads still do not.
    assert!(
        report.transaction_sequence >= kept,
        "node 2 reports its durable received frame {kept}, not its published reads: {report:?}"
    );
    assert!(applied_on(&voters, 2).await < Some(written));
    voters.stop(2);
    voters.stop(1);

    // Nothing was reported or released beyond node 2's durable frontier.
    let durable = super::oracle::follower(&voters.fixture.database(name(2)))
        .journal_tail_history()
        .unwrap();
    let tail = durable.tail();
    assert!(
        tail.frontier().application().map(|s| s.get()) >= Some(written),
        "the released write lies within node 2's durable frontier"
    );
    assert!(report.transaction_sequence <= tail.sequence().get());
    assert_eq!(
        (report.leadership_epoch, report.history_incarnation),
        (
            durable.lineage().leadership_epoch().get(),
            durable.lineage().history_incarnation(),
        )
    );
    assert_eq!(report.history_hash.len(), 32);
}

/// ADR-0405 decision 6: a designee killed at `CutoverPending` is completed
/// by the designation recovery path at restart, which records its `Primary`
/// role state for its store; it then stops cleanly and starts again as the
/// primary of the promoted store, releasing the acknowledged write's retry
/// as the original commit and a new one once the other survivor crosses its
/// anchor, with exactly one Promotion transaction.
// req: CPC-028, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_completed_by_restart_recovery_restarts_as_the_primary() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(53).await;
    let edge = "live-cutover-pending";
    voters
        .form(&[("RIFFDB_PROMOTION_ABORT", edge)], deadline)
        .await;
    let acknowledged = released_on(&voters, 1, 0x74, deadline).await;
    voters.kill(1);
    let (designee, exited) = await_designee(&voters, Some(edge), deadline);
    assert!(exited, "the designee aborted at {edge}");
    voters.nodes[usize::try_from(designee - 1).unwrap()]
        .take()
        .unwrap()
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    let role_state = voters
        .fixture
        .data_directory(name(designee))
        .join("replication-role-state-v1.json");
    assert!(
        records_primary(&role_state).is_none(),
        "the abort fell before the live cutover recorded the role"
    );
    voters.start(designee, &[]);
    let (completed, _) = await_designee(&voters, None, deadline);
    assert_eq!(completed, designee);
    let retried = released_on(&voters, designee, 0x74, deadline).await;
    assert!(retried.replayed);
    assert_eq!(retried.commit_sequence, acknowledged.commit_sequence);
    voters.stop(designee);

    let recorded = records_primary(&role_state).expect("restart recovery records the role");
    assert!(
        recorded.contains(&format!(
            "\"history_incarnation\":{}",
            voters.lineage.history_incarnation() + 1
        )),
        "{recorded}"
    );

    // Started again with its follower configuration unchanged, it serves as
    // the primary of the promoted store.
    voters.start(designee, &[]);
    expect_line(voters.node(designee), "riffdbd-ready-v1\t", deadline);
    let retried = released_on(&voters, designee, 0x74, deadline).await;
    assert!(retried.replayed);
    assert_eq!(retried.commit_sequence, acknowledged.commit_sequence);
    // The restarted primary releases a fresh write.
    assert!(
        !released_on(&voters, designee, 0x75, deadline)
            .await
            .replayed
    );
    voters.stop(5 - designee);
    voters.stop(designee);
    assert_promoted_once(&voters, designee);
    assert!(application_head(&voters, designee) > acknowledged.commit_sequence);
}

/// ADR-0405 decision 9 over a real daemon: node 2 holds an operator
/// promotion audited before its control plane was configured, so it starts
/// into the startup retry. Its exact retry, by the same operator, is refused
/// before drain with the control-plane remedy, as a fresh one is: the node
/// never reaches its armed draining edge, the retry is recorded
/// `Denied(AuthorizationDenied)` with no attempt drained or selected, and
/// the store is still an attached follower of the old incarnation.
// req: CPC-028, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_startup_promotion_retry_under_a_control_plane_is_refused_before_drain() {
    use riffdb_storage_api::{
        ChangelogTransactionSequence, ReplicationPromotionFailureV1, ReplicationPromotionReceiptV1,
        ReplicationPromotionRequestV1, ReplicationPromotionStepV1, ReplicationSourceHoldIdV1,
    };
    use riffdb_types::{
        ActorId, ActorKind, ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1,
        ReplicationPromotionOperationId, RequestId,
    };
    let deadline = Instant::now() + 2 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(55).await;
    let lineage = voters.lineage;
    let hold = super::failover::HOLDS[0];
    let (operation, fence_operation) = (fresh_request_id(), fresh_request_id());
    let request = ReplicationPromotionRequestV1::new(
        ReplicationPromotionOperationId::from_bytes(operation.clone().try_into().unwrap()).unwrap(),
        ReplicationFenceOperationId::from_bytes(fence_operation.clone().try_into().unwrap())
            .unwrap(),
        ReplicationFollowerAuditTargetV1::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch(),
            ReplicationSourceHoldIdV1::new(hold).unwrap(),
        )
        .unwrap(),
        ChangelogTransactionSequence::new(1).unwrap(),
    );
    // The operator's interrupted attempt, audited before the plane existed.
    let backups = voters.fixture.root().join(format!("{}-backups", name(2)));
    let mut owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        voters.fixture.database(name(2)),
        backups.clone(),
    )
    .unwrap();
    let interrupted = ReplicationPromotionReceiptV1::attempted(
        request,
        RequestId::from_bytes(fresh_request_id().try_into().unwrap()).unwrap(),
        riffdb_storage_api::AuditPrincipalV1::new(
            ActorId::new("interrupted-operator-promotion").unwrap(),
            ActorKind::Human,
            super::support::capability_id(1),
            std::num::NonZeroU64::MIN,
        ),
        None,
        super::support::now(),
    );
    owner.persist_promotion_receipt(&interrupted).unwrap();
    drop(owner);

    // Started under the control plane, armed to abort if it ever drains.
    voters.start(2, &[("RIFFDB_PROMOTION_ABORT", "draining")]);
    let tls = voters.fixture.tls_config(name(2));
    let retry = fresh_request_id();
    loop {
        assert!(Instant::now() < deadline, "the retry was never answered");
        // The node binds its listener only once it is up.
        let answered = match riffdb_client_rust::RiffDbClient::connect_verified_tls(&tls).await {
            Ok(mut client) => Some(
                client
                    .promote_follower(
                        v1::PromoteFollowerRequest {
                            request_id: retry.clone(),
                            operation_id: operation.clone(),
                            fence_operation_id: fence_operation.clone(),
                            target: Some(follower_target(lineage, hold)),
                            registration_generation: 1,
                            lossless_switchover: false,
                            accept_cutover_loss_operation_id: Vec::new(),
                        },
                        &voters.admin,
                    )
                    .await,
            ),
            Err(_) => None,
        };
        match answered {
            Some(Ok(answer)) => panic!("a promotion under a control plane: {answer:?}"),
            Some(Err(riffdb_client_rust::ClientError::Public(refused)))
                if refused.kind() == riffdb_errors::PublicErrorKind::AuthorizationDenied =>
            {
                assert_eq!(
                    refused.operator_remedy(),
                    Some(riffdb_errors::OperatorRemedyCode::UseControlPlanePromotion),
                    "the control plane's refusal, not another denial"
                );
                break;
            }
            // The retry route is not bound yet, or the node went away.
            _ => match seen(voters.node(2), Duration::from_millis(100)) {
                Seen::Line(line) => assert!(
                    !line.starts_with("riffdbd-test-abort-v1\t")
                        && !line.starts_with("riffdbd-test-failure-v1"),
                    "node 2 drained an operator promotion under a control plane: {line}"
                ),
                Seen::Exited => panic!("node 2 exited"),
                Seen::Quiet => {}
            },
        }
    }
    // Still in the startup retry, the node is not ready and takes no
    // shutdown command; it is killed.
    voters.kill(2);

    // The retry was denied before drain; no attempt drained or selected.
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        voters.fixture.database(name(2)),
        backups,
    )
    .unwrap();
    let receipts = owner.promotion_receipts().unwrap();
    assert!(
        receipts
            .receipts()
            .iter()
            .any(
                |receipt| receipt.request_id().as_bytes().as_slice() == retry.as_slice()
                    && receipt.steps().last()
                        == Some(&ReplicationPromotionStepV1::Denied(
                            ReplicationPromotionFailureV1::AuthorizationDenied
                        ))
            ),
        "the retry is Denied(AuthorizationDenied)"
    );
    for receipt in receipts.receipts() {
        assert!(receipt.selection().is_none(), "never selected");
        assert!(
            !receipt.steps().iter().any(|step| matches!(
                step,
                ReplicationPromotionStepV1::Phase(
                    riffdb_storage_api::ReplicationPromotionPhaseV1::Draining
                )
            )),
            "never drained: {:?}",
            receipt.steps()
        );
    }
    assert!(super::support::current_promotion(&owner).is_none());
    drop(owner);
    let follower = super::oracle::follower(&voters.fixture.database(name(2)))
        .journal_tail_history()
        .unwrap()
        .lineage();
    assert_eq!(follower, lineage, "an intact follower of the old lineage");
}

/// Reads both survivors' lines until `wanted` accepts one, returning the
/// node and the line; every line passes through `each` first. A failure
/// line, an exit or the deadline fails the test with `waiting`.
fn await_line(
    voters: &Voters,
    deadline: Instant,
    waiting: &str,
    mut each: impl FnMut(u64, &str),
    wanted: impl Fn(u64, &str) -> bool,
) -> (u64, String) {
    loop {
        assert!(Instant::now() < deadline, "{waiting}");
        for id in [2, 3] {
            match seen(voters.node(id), Duration::from_millis(100)) {
                Seen::Line(line) => {
                    assert!(
                        !line.starts_with("riffdbd-test-failure-v1")
                            && !line.starts_with("riffdbd-test-abort-v1")
                            && !line.ends_with("\tfailed"),
                        "node {id}: {line}"
                    );
                    each(id, &line);
                    if wanted(id, &line) {
                        return (id, line);
                    }
                }
                Seen::Exited => panic!("node {id} exited while {waiting}"),
                Seen::Quiet => {}
            }
        }
    }
}

/// ADR-0405 decision 3 over real daemons, with the vote really moving: the
/// primary dies, a survivor is designated by `Fork` and takes its follower
/// offline, and the fixture holds it there while it, still the leader,
/// transfers leadership to the other survivor, so its persisted vote moves
/// above the designation's epoch. Released, its second check refuses as
/// `VoteMoved` and the attempt fails closed with its follower restarted over
/// the unchanged store. A failed designee steps down like a failed Raft
/// candidate and a later term designates a survivor again: it promotes, its
/// store holds exactly one Promotion with RPO 0 beside the attempt closed
/// before `CutoverPending`, and a write commits under the new designation.
/// Before the fix the restarted follower's promotion owner was never
/// served, so the later designation waited on it for good.
// req: CPC-028, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_whose_second_check_fails_stays_an_attached_follower() {
    use riffdb_storage_api::{ReplicationPromotionFailureV1, ReplicationPromotionStepV1};
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(54).await;
    let (hold, hold_text) = hold_path(&voters, "offline.hold");
    let edge_hold = format!("live-offline:{hold_text}");
    let transfers = [
        hold_path(&voters, "transfer-2"),
        hold_path(&voters, "transfer-3"),
    ];
    std::fs::write(&hold, b"").unwrap();
    voters
        .form_each(
            &[],
            [
                &[
                    ("RIFFDB_TEST_EDGE_HOLD", edge_hold.as_str()),
                    ("RIFFDB_TEST_TRANSFER", transfers[0].1.as_str()),
                ],
                &[
                    ("RIFFDB_TEST_EDGE_HOLD", edge_hold.as_str()),
                    ("RIFFDB_TEST_TRANSFER", transfers[1].1.as_str()),
                ],
            ],
            deadline,
        )
        .await;
    let acknowledged = released_on(&voters, 1, 0x76, deadline).await;
    assert!(!acknowledged.replayed);
    voters.kill(1);

    // A survivor is designated and holds with its follower taken offline,
    // reporting the epoch its persisted vote maps to there: the
    // designation's, which its second check will require.
    let (held, line) = await_line(
        &voters,
        deadline,
        "no designee took its follower offline",
        |id, line| {
            assert!(
                !(line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                    && line.ends_with("\tDesignated")),
                "node {id} promoted through the hold: {line}"
            );
        },
        |_, line| line.starts_with(&format!("{OBSERVED}\tedge-held\tlive-offline\t")),
    );
    let designated = last_number(&line);
    assert!(designated > 0, "the held designee has voted: {line}");
    let index = usize::try_from(held - 2).unwrap();
    let other = 5 - held;

    // Still the leader, it hands leadership to the other survivor, and its
    // persisted vote moves above the designation's epoch.
    std::fs::write(&transfers[index].0, other.to_string()).unwrap();
    await_line(
        &voters,
        deadline,
        "the held designee's vote never moved",
        |id, line| {
            assert!(
                !line.starts_with(&format!("{OBSERVED}\ttransfer-failed")),
                "node {id} could not transfer: {line}"
            );
        },
        |id, line| {
            id == held
                && line.starts_with(&format!("{OBSERVED}\tvoted\t"))
                && last_number(line) > designated
        },
    );
    std::fs::remove_file(&transfers[index].0).unwrap();

    // Released, its second check refuses on the moved vote, for real.
    std::fs::remove_file(&hold).unwrap();
    let (_, refused) = await_line(
        &voters,
        deadline,
        "the held designee's second check never ran",
        |id, line| {
            assert!(
                !(line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                    && line.ends_with("\tDesignated")),
                "node {id} promoted before the held check: {line}"
            );
        },
        |id, line| id == held && line.starts_with(&format!("{OBSERVED}\tsecond-check-refused\t")),
    );
    assert_eq!(
        refused,
        format!("{OBSERVED}\tsecond-check-refused\tVoteMoved"),
        "the second check refuses on the moved vote"
    );

    // The failed designee stepped down; a later term designates a survivor,
    // which promotes and releases a write at the designated epoch once the
    // other survivor crosses its anchor.
    let (designee, _) = await_designee(&voters, None, deadline);
    assert!(
        !released_on(&voters, designee, 0x77, deadline)
            .await
            .replayed
    );
    voters.stop(5 - designee);
    voters.stop(designee);

    // The held designee's attempt closed before `CutoverPending`, so its
    // store stayed an attached follower; whichever survivor was designated
    // later holds exactly one Promotion, and the write committed under it.
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        voters.fixture.database(name(held)),
        voters
            .fixture
            .root()
            .join(format!("{}-backups", name(held))),
    )
    .unwrap();
    let receipts = owner.promotion_receipts().unwrap();
    let closed = receipts
        .receipts()
        .iter()
        .filter(|receipt| {
            receipt.steps().last()
                == Some(&ReplicationPromotionStepV1::FailedClosed(
                    ReplicationPromotionFailureV1::FenceInvalid,
                ))
        })
        .collect::<Vec<_>>();
    assert_eq!(closed.len(), 1, "one attempt failed closed");
    assert!(closed[0].selection().is_none(), "closed before Selected");
    drop(owner);
    let lineage = assert_promoted_once(&voters, designee);
    assert!(lineage.leadership_epoch().get() > designated);
    assert!(application_head(&voters, designee) > acknowledged.commit_sequence);
}
