//! ADR-0387 Amendment 2 over real daemons: `cluster switchover --target`
//! drains the designated primary to `S_handoff`, waits at most L for the
//! target to acknowledge it, records the hand-off in the primary's admission
//! row and transfers leadership; the target designates itself `Continue` and
//! promotes keeping the incarnation, and the former primary crosses the
//! target's anchor and attaches at `S_handoff + 1`.
// req: CPC-013, REP-011

use super::deposed::{attached_in_incarnation_of, instance};
use super::failover::{Voters, name, primary_lineage, released_on};
use super::*;

/// `cluster switchover --target` on node `id` under `request_id`.
pub(super) async fn switchover(
    voters: &Voters,
    id: u64,
    target: u64,
    request_id: Vec<u8>,
) -> Result<Result<v1::ClusterStatus, v1::ClusterRefusal>, riffdb_client_rust::ClientError> {
    let mut client = voters.fixture.client(name(id)).await;
    let response = client
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id,
                change: Some(v1::change_cluster_request::Change::SwitchoverTo(target)),
            },
            &voters.admin,
        )
        .await?;
    Ok(match response.result.expect("a result") {
        v1::change_cluster_response::Result::Changed(status) => Ok(status),
        v1::change_cluster_response::Result::Refused(code) => {
            Err(v1::ClusterRefusal::try_from(code).expect("a typed refusal"))
        }
    })
}

/// One write attempt of `probe` on node `id`: its commit sequence once
/// released, or `None` for any refusal, unknown outcome or unavailability.
/// Its input is [`released_on`]'s, so a later `released_on` of the same
/// probe replays it wherever it was kept.
async fn attempt_once(voters: &Voters, id: u64, probe: u8) -> Option<u64> {
    use riffdb_ticketdesk::*;
    let connection = tokio::time::timeout(
        GROUP_TIMEOUT,
        voters.fixture.application_client_for(name(id)),
    )
    .await
    .ok()?;
    let mut client = TicketDeskClient::new(
        connection,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    tokio::time::timeout(
        GROUP_TIMEOUT,
        client.create_organization(CreateOrganizationInput {
            name: "failover probe".into(),
            organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
            idempotency_key: format!("acknowledgement-probe-{probe:02x}"),
        }),
    )
    .await
    .ok()?
    .ok()?
    .commit_sequence
}

/// Node `id`'s cluster status, or `None` while it does not accept a
/// connection or answers otherwise, as while it restarts.
async fn status_of(voters: &Voters, id: u64) -> Option<v1::ClusterStatus> {
    let mut client = voters.fixture.try_client(name(id)).await?;
    let response = client
        .get_cluster_status(
            v1::GetClusterStatusRequest {
                request_id: fresh_request_id(),
            },
            &voters.admin,
        )
        .await
        .ok()?;
    match response.result? {
        v1::get_cluster_status_response::Result::Status(status) => Some(status),
        v1::get_cluster_status_response::Result::Refused(_) => None,
    }
}

/// Polls the running nodes `ids` until one answers the cluster status as
/// the designated primary; returns its id and status.
async fn primary_among(
    voters: &Voters,
    ids: &[u64],
    deadline: Instant,
) -> (u64, v1::ClusterStatus) {
    loop {
        assert!(
            Instant::now() < deadline,
            "none of {ids:?} serves as primary"
        );
        for &id in ids {
            if voters.nodes[usize::try_from(id - 1).unwrap()].is_none() {
                continue;
            }
            let answered =
                tokio::time::timeout(Duration::from_secs(2), status_of(voters, id)).await;
            if let Ok(Some(status)) = answered
                && status.node_id == id
                && status.designated_node_id == id
            {
                return (id, status);
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The hand-off node `id`'s closed store records, as `S_handoff`.
fn handoff_of(voters: &Voters, id: u64) -> Option<u64> {
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    open_primary(&voters.fixture.database(name(id)))
        .read_replication_primary_admission()
        .unwrap()
        .handoff()
        .map(|handoff| handoff.handoff().sequence().get())
}

/// Every administration audit record in node `id`'s closed store, in order.
fn administration_records(
    voters: &Voters,
    id: u64,
) -> Vec<riffdb_storage_api::StoredAdministrationAuditRecordV1> {
    use riffdb_storage_api::{
        AdministrationAuditReader as _, AdministrationAuditScan, AdministrationAuditScanRequest,
        StorageScanLimit,
    };
    let ports = open_primary(&voters.fixture.database(name(id)));
    let mut after = None;
    let mut found = Vec::new();
    // The reopened store answers `Unavailable` until its command locators,
    // which resolve command audits, are built in the background.
    let deadline = Instant::now() + GROUP_TIMEOUT;
    for _ in 0..64 {
        let mut backoff = PollBackoff::new();
        let scan = loop {
            match ports.scan_administration_audit(AdministrationAuditScanRequest::new(
                after,
                StorageScanLimit::new(256).unwrap(),
            )) {
                Err(error)
                    if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                        && Instant::now() < deadline =>
                {
                    backoff.pause();
                }
                scanned => break scanned.unwrap(),
            }
        };
        let (records, next) = match scan {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
            AdministrationAuditScan::ExactEnd { records } => (records, None),
        };
        found.extend(records.into_iter().map(|item| item.value().clone()));
        match next {
            Some(next) => after = Some(next),
            None => return found,
        }
    }
    panic!("the administration audit ends within its bound")
}

/// The service audit records of `request_id` in node `id`'s closed store.
fn audit_of(
    voters: &Voters,
    id: u64,
    request_id: &[u8],
) -> Vec<riffdb_storage_api::StoredServiceAuditRecordV1> {
    let request = riffdb_types::RequestId::from_bytes(request_id.try_into().unwrap()).unwrap();
    administration_records(voters, id)
        .into_iter()
        .filter_map(|record| match record {
            riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(record)
                if record.request_id() == request =>
            {
                Some(record)
            }
            _ => None,
        })
        .collect()
}

/// Node `id`'s closed store as a primary: its admission row's hand-off
/// epoch and point, if handed off, and its durable history.
fn closed_primary(
    voters: &Voters,
    id: u64,
) -> (
    Option<(u64, riffdb_storage_api::ChangelogHistoryPointV3)>,
    riffdb_storage_api::ChangelogHistoryStateV3,
) {
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    let ports = open_primary(&voters.fixture.database(name(id)));
    let handoff = ports
        .read_replication_primary_admission()
        .unwrap()
        .handoff()
        .map(|handoff| {
            (
                handoff.lineage().leadership_epoch().get(),
                handoff.handoff(),
            )
        });
    let history = ports
        .shared_ports()
        .observe_replication_source_progress_v3()
        .unwrap()
        .history();
    (handoff, history)
}

/// Item 10's first proof. Three voters run under quorum, and writes are in
/// flight on the primary while `switchover --target` names a follower. No
/// write the primary releases lies past its recorded `S_handoff`; the target
/// is designated, keeps the incarnation and holds every released write; the
/// former primary converts in place, with no bootstrap, and attaches past
/// `S_handoff`; the command's audit is recorded and a repeated `request_id`
/// changes nothing. RED: the arm does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switchover_hands_over_without_loss_and_the_former_primary_attaches() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xa1, true).await;
    voters.form(&[], deadline).await;
    let written = released_on(&voters, 1, 0xa1, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    let incarnation = {
        let (_, status) = primary_among(&voters, &[1], deadline).await;
        status.history_incarnation
    };
    let request = fresh_request_id();
    let finished = std::sync::atomic::AtomicBool::new(false);
    let commanded = async {
        let answer = switchover(&voters, 1, 2, request.clone()).await;
        finished.store(true, std::sync::atomic::Ordering::SeqCst);
        answer
    };
    let writing = async {
        let mut released = Vec::new();
        let mut probe = 0xb0_u8;
        while !finished.load(std::sync::atomic::Ordering::SeqCst) && probe < 0xef {
            if let Some(sequence) = attempt_once(&voters, 1, probe).await {
                released.push((probe, sequence));
            }
            probe += 1;
        }
        released
    };
    let (answer, in_flight) = tokio::join!(commanded, writing);
    let status = answer
        .expect("the primary answers")
        .expect("the switchover is served");
    assert_eq!(status.designated_node_id, 2, "the target is designated");
    let (target, after) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(target, 2);
    assert_eq!(
        after.history_incarnation, incarnation,
        "the target continues the incarnation"
    );
    // A repeat under the same request id answers as done, changing nothing.
    let replayed = switchover(&voters, 2, 2, request.clone())
        .await
        .expect("the target answers")
        .expect("the replay is served");
    assert_eq!(replayed.designated_node_id, 2);
    assert_eq!(replayed.history_incarnation, incarnation);
    // Every write released before is readable on the target.
    assert!(released_on(&voters, 2, 0xa1, deadline).await.replayed);
    for (probe, _) in &in_flight {
        assert!(
            released_on(&voters, 2, *probe, deadline).await.replayed,
            "released write {probe:02x} survives the switchover"
        );
    }
    let next = released_on(&voters, 2, 0xa2, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::failover::applied_through(&voters, 1, next, deadline).await;
    voters.stop(3);
    voters.stop(2);
    voters.stop(1);
    // The former primary crossed the target's switchover anchor in place, so
    // its store, whose admission row went with the conversion, starts at
    // that anchor, directly after `S_handoff`.
    let crossed = super::oracle::follower(&voters.fixture.database(name(1)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        crossed.lineage().history_incarnation(),
        incarnation,
        "the former primary keeps the incarnation"
    );
    // The anchor changes no application state: its application frontier is
    // `S_handoff`'s, the last commit the former primary could release.
    let handoff = crossed
        .anchor()
        .frontier()
        .application()
        .map_or(0, |head| head.get());
    for (probe, sequence) in &in_flight {
        assert!(
            *sequence <= handoff,
            "write {probe:02x} released at {sequence}, past S_handoff's commit {handoff}"
        );
    }
    assert!(next > handoff, "the target writes past S_handoff");
    attached_in_incarnation_of(&voters, 1, 2, next);
    assert_eq!(
        primary_lineage(&voters, 2).history_incarnation(),
        incarnation,
        "the target's store keeps the incarnation"
    );
    assert!(
        instance(&voters, 1).is_some(),
        "the store keeps its identity"
    );
    assert_eq!(
        super::bootstrap::bootstrap_holds(&voters, 2),
        0,
        "no bootstrap hold"
    );
    let audit = audit_of(&voters, 2, &request);
    assert_eq!(
        audit
            .iter()
            .map(riffdb_storage_api::StoredServiceAuditRecordV1::phase)
            .collect::<Vec<_>>(),
        [
            riffdb_types::ServiceAuditPhaseV1::Started,
            riffdb_types::ServiceAuditPhaseV1::Succeeded
        ],
        "one started record, from the former primary, settled once: {audit:?}"
    );
}

/// Item 10's second proof. The target holds the frames it receives
/// (`RIFFDB_TEST_STREAM_HOLD`) while node 3 acknowledges them, so it stays
/// behind the drained tail. The switchover is refused `TARGET_BEHIND`, no
/// hand-off is written, and the primary releases a write afterwards.
/// Amendment 9 item 1: the primary waits a lease for the attached target
/// to catch up with admission open, and refuses it with no hold. RED: the
/// arm does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switchover_to_a_lagging_target_is_refused_and_the_primary_keeps_serving() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xa3, true).await;
    let stream = voters.fixture.root().join("stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
    voters.form_each(&[], [&held, &[]], deadline).await;
    let before = released_on(&voters, 1, 0xa3, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, before, deadline).await;
    std::fs::write(&stream, b"").unwrap();
    let behind = released_on(&voters, 1, 0xa4, deadline).await;
    assert!(!behind.replayed);
    expect_line(
        voters.node(2),
        &format!("{OBSERVED}\tstream-held\t"),
        deadline,
    );
    assert_eq!(
        switchover(&voters, 1, 2, fresh_request_id())
            .await
            .expect("the primary answers"),
        Err(v1::ClusterRefusal::TargetBehind)
    );
    let hold = format!("{OBSERVED}\tswitchover-hold");
    let behind = format!("{OBSERVED}\tswitchover-behind\t2");
    assert_eq!(
        first_of(voters.node(1), &[&hold, &behind], deadline),
        behind,
        "the primary closed admission for a target that never caught up"
    );
    let (primary, _) = primary_among(&voters, &[1], deadline).await;
    assert_eq!(primary, 1, "the primary is still designated");
    let after = released_on(&voters, 1, 0xa5, deadline).await;
    assert!(!after.replayed, "the primary keeps serving");
    std::fs::remove_file(&stream).unwrap();
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    assert_eq!(handoff_of(&voters, 1), None, "no hand-off is written");
}

/// Item 10's third proof. Node 1 is killed at each switchover step
/// (`RIFFDB_SWITCHOVER_CRASH_EDGE`): before the record, after it, and after
/// the transfer, then restarted. Each time exactly one node serves as
/// primary, every released write is kept, and node 1 either is designated
/// again or attaches in the primary's history. RED: the arm does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_killed_at_each_switchover_step_never_writes_at_its_epoch_again() {
    for (seed, edge) in [
        (0xa6_u8, "before-record"),
        (0xa7, "after-record"),
        (0xa8, "after-transfer"),
    ] {
        let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
        let mut voters = Voters::prepare_with(seed, true).await;
        let crash = [("RIFFDB_SWITCHOVER_CRASH_EDGE", edge)];
        voters.form_each(&crash, [&[], &[]], deadline).await;
        let written = released_on(&voters, 1, seed, deadline)
            .await
            .commit_sequence
            .unwrap();
        super::deposed::applied_by_both(&voters, written, deadline).await;
        let (_, formed) = primary_among(&voters, &[1], deadline).await;
        // Under load the target may not acknowledge within L; that refusal
        // writes nothing and reopens writes, so the command is retried.
        let answer = loop {
            let answer = switchover(&voters, 1, 2, fresh_request_id()).await;
            if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind)))
                || Instant::now() >= deadline
            {
                break answer;
            }
        };
        assert!(
            !matches!(
                answer,
                Ok(Ok(_)) | Ok(Err(v1::ClusterRefusal::TargetBehind))
            ),
            "edge {edge}: node 1 dies before it answers, not {answer:?}"
        );
        expect_line(
            voters.node(1),
            &format!("{OBSERVED}\tswitchover-edge\t{edge}"),
            deadline,
        );
        // The edge exits the process itself; its reaper may already have
        // ended, so the exit is awaited rather than a kill sent.
        let exit = voters.nodes[0]
            .take()
            .expect("node 1 running")
            .wait_for_exit(GROUP_TIMEOUT)
            .unwrap();
        assert_eq!(exit.status.code(), Some(91), "node 1 exited at {edge}");
        // At the kill, node 1's history at its epoch E ends at the hand-off
        // it recorded, `S_handoff`, if it recorded one.
        let (recorded, killed) = closed_primary(&voters, 1);
        let killed_epoch = killed.lineage().leadership_epoch().get();
        match (edge, recorded) {
            ("before-record", None) => {}
            ("after-record" | "after-transfer", Some((epoch, handoff))) => {
                assert_eq!(epoch, killed_epoch, "edge {edge}: handed off at E");
                assert_eq!(
                    killed.tail(),
                    handoff,
                    "edge {edge}: no frame past S_handoff (tail {:?} {:?}, hand-off {:?} {:?})",
                    killed.tail().sequence(),
                    killed.tail().frontier(),
                    handoff.sequence(),
                    handoff.frontier()
                );
            }
            (_, recorded) => panic!("edge {edge}: unexpected hand-off {recorded:?}"),
        }
        voters.start(1, &[]);
        let (primary, status) = primary_among(&voters, &[1, 2, 3], deadline).await;
        assert_eq!(
            status.history_incarnation, formed.history_incarnation,
            "edge {edge}: the history continues losslessly"
        );
        assert!(
            released_on(&voters, primary, seed, deadline).await.replayed,
            "edge {edge}: the released write is kept"
        );
        let next = released_on(&voters, primary, seed + 0x10, deadline)
            .await
            .commit_sequence
            .unwrap();
        // Exactly one primary: every other node refuses status as a
        // follower, and node 1, unless designated, applies the next write.
        for id in [1, 2, 3] {
            if id != primary {
                assert!(
                    !matches!(
                        status_of(&voters, id).await,
                        Some(status) if status.designated_node_id == id
                    ),
                    "edge {edge}: node {id} also serves as primary"
                );
            }
        }
        if primary != 1 {
            super::failover::applied_through(&voters, 1, next, deadline).await;
        }
        voters.stop(1);
        voters.stop(2);
        voters.stop(3);
        if primary != 1 {
            attached_in_incarnation_of(&voters, 1, primary, next);
        }
        // Node 1's store holds no frame at E past `S_handoff`: E's history
        // ends there, either at node 1's own epoch step to its next
        // designation or at the anchor it crossed as a follower.
        if let Some((epoch, handoff)) = recorded {
            if primary == 1 {
                let (_, history) = closed_primary(&voters, 1);
                assert!(
                    history.lineage().leadership_epoch().get() > epoch,
                    "edge {edge}: node 1 writes only at a later designation"
                );
                let steps =
                    administration_records(&voters, 1)
                        .into_iter()
                        .filter_map(|record| match record {
                            riffdb_storage_api::StoredAdministrationAuditRecordV1::EpochStep(
                                step,
                            ) if step.from_epoch().get() == epoch => Some(step.predecessor()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                assert_eq!(
                    steps,
                    [handoff],
                    "edge {edge}: E's history ends at S_handoff"
                );
            } else {
                let crossed = super::oracle::follower(&voters.fixture.database(name(1)))
                    .journal_tail_history()
                    .unwrap();
                assert!(
                    crossed.lineage().leadership_epoch().get() > epoch,
                    "edge {edge}: node 1 left E"
                );
                assert_eq!(
                    crossed.anchor().sequence().get(),
                    handoff.sequence().get() + 1,
                    "edge {edge}: node 1 crossed directly after S_handoff"
                );
            }
        }
    }
}

/// Item 10's fourth proof. An application principal is refused
/// `switchover` with nothing written, and a follower refuses it
/// `NOT_LEADER`. RED: the arm does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_switchover_is_refused_for_application_roles_and_served_only_by_the_leader() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xa9, false).await;
    voters.form(&[], deadline).await;
    for id in [1, 2] {
        let mut client = voters.fixture.client(name(id)).await;
        // A follower still opening answers `StorageUnavailable` first.
        let refused = loop {
            let refused = client
                .change_cluster(
                    v1::ChangeClusterRequest {
                        request_id: fresh_request_id(),
                        change: Some(v1::change_cluster_request::Change::SwitchoverTo(3)),
                    },
                    &voters.application,
                )
                .await
                .expect_err("an application principal is refused");
            if Instant::now() < deadline
                && refused.public_error().map(|error| error.kind())
                    == Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            break refused;
        };
        assert_eq!(
            refused.public_error().map(|error| error.kind()),
            Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
            "node {id}: {refused:?}"
        );
    }
    assert_eq!(
        switchover(&voters, 2, 3, fresh_request_id())
            .await
            .expect("the follower answers"),
        Err(v1::ClusterRefusal::NotLeader)
    );
    assert_eq!(
        switchover(&voters, 1, 1, fresh_request_id())
            .await
            .expect("the primary answers"),
        Err(v1::ClusterRefusal::NotVoter),
        "the target must be another voter"
    );
    assert_eq!(
        switchover(&voters, 1, 99, fresh_request_id())
            .await
            .expect("the primary answers"),
        Err(v1::ClusterRefusal::NotVoter)
    );
    let (primary, status) = primary_among(&voters, &[1], deadline).await;
    assert_eq!((primary, status.designated_node_id), (1, 1));
    let still = released_on(&voters, 1, 0xa9, deadline).await;
    assert!(!still.replayed, "nothing was handed off");
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    assert_eq!(handoff_of(&voters, 1), None, "nothing was written");
}

/// WP-984 review I1 (ADR-0387 Amendment 5): the primary records its
/// hand-off, then its leadership transfer fails
/// (`RIFFDB_TEST_SWITCHOVER_TRANSFER_FAIL`). Still leading its term with no
/// later designation, it reverts the hand-off and answers `UNAVAILABLE`;
/// cluster status is served throughout; it releases writes again, loses
/// none, keeps its outstanding permission, which the revert restores from the
/// `handed_off` row (Amendment 7 item 3), and a retry once transfers succeed
/// hands over. RED: the primary
/// stayed leader with admission closed and refused every retry.
// req: CPC-013, REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switchover_whose_transfer_fails_reverts_and_the_primary_resumes() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xaa, true).await;
    let failing = voters.fixture.root().join("transfer.fail");
    let failing_path = failing.to_str().unwrap().to_owned();
    let environment = [(
        "RIFFDB_TEST_SWITCHOVER_TRANSFER_FAIL",
        failing_path.as_str(),
    )];
    voters.form_each(&environment, [&[], &[]], deadline).await;
    let written = released_on(&voters, 1, 0xaa, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    // An outstanding permission, which the revert restores from the
    // `handed_off` row (ADR-0387 Amendment 7 item 3).
    super::rebootstrap::rebootstrap(&voters, 1, 3, fresh_request_id())
        .await
        .expect("the designated primary permits node 3");
    std::fs::write(&failing, b"").unwrap();
    let mut backoff = PollBackoff::new();
    let answer = loop {
        let answer = switchover(&voters, 1, 2, fresh_request_id()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind)))
            || Instant::now() >= deadline
        {
            break answer;
        }
        backoff.pause_async().await;
    };
    let refused = answer.expect_err("a reverted switchover is answered as an error");
    assert_eq!(
        refused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::StorageUnavailable),
        "{refused:?}"
    );
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tswitchover-revert\tSome(Reverted)"),
        deadline,
    );
    // Node 1 still leads and is designated, serves status, and writes again.
    let (primary, _) = primary_among(&voters, &[1], deadline).await;
    assert_eq!(primary, 1);
    let resumed = released_on(&voters, 1, 0xab, deadline).await;
    assert!(!resumed.replayed, "the primary releases a new write");
    assert_eq!(
        super::rebootstrap::rebootstrap(&voters, 1, 3, fresh_request_id()).await,
        Err(v1::ClusterRefusal::InProgress),
        "the revert restored the permission the hand-off recorded"
    );
    // Once the transfer can succeed, a retry hands over without loss.
    std::fs::remove_file(&failing).unwrap();
    let mut backoff = PollBackoff::new();
    let handed = loop {
        let answer = switchover(&voters, 1, 2, fresh_request_id()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind)))
            || Instant::now() >= deadline
        {
            break answer;
        }
        backoff.pause_async().await;
    };
    assert_eq!(
        handed
            .expect("the primary answers")
            .expect("the retry is served")
            .designated_node_id,
        2
    );
    let (target, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(target, 2);
    for probe in [0xaa, 0xab] {
        assert!(
            released_on(&voters, 2, probe, deadline).await.replayed,
            "write {probe:02x} survives"
        );
    }
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
}

/// ADR-0387 Amendment 6 item 6: a switchover's request id reused, on the
/// target that continued its history, for a switchover to another node is
/// refused `IDEMPOTENCY_KEY_REUSE`, writes nothing, and leaves the target
/// designated; the same request id and target still answers done. RED: the
/// reused id replayed the first switchover's `Started` row and ran a new
/// switchover to node 3 under it, answered `TARGET_BEHIND`.
// req: CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reused_switchover_request_id_with_another_target_is_refused() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xad, true).await;
    voters.form(&[], deadline).await;
    let written = released_on(&voters, 1, 0xad, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    let request = loop {
        let request = fresh_request_id();
        let answer = switchover(&voters, 1, 2, request.clone()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind))) {
            assert_eq!(
                answer
                    .expect("the primary answers")
                    .expect("the switchover is served")
                    .designated_node_id,
                2
            );
            break request;
        }
        assert!(Instant::now() < deadline, "node 2 never caught up");
    };
    let (target, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(target, 2);
    // Asked on the target under the same request id, naming node 3.
    let reused = loop {
        let answer = switchover(&voters, 2, 3, request.clone()).await;
        let transient = matches!(
            &answer,
            Err(error) if error.public_error().is_some_and(|public| matches!(
                public.kind(),
                riffdb_errors::PublicErrorKind::StorageUnavailable
                    | riffdb_errors::PublicErrorKind::Overloaded
            ))
        );
        if !transient {
            break answer;
        }
        assert!(Instant::now() < deadline, "node 2 never served");
    };
    let refused = reused.expect_err("a reused request id for another target is refused");
    assert_eq!(
        refused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::IdempotencyKeyReuse),
        "{refused:?}"
    );
    let (still, status) = primary_among(&voters, &[2, 3], deadline).await;
    assert_eq!((still, status.designated_node_id), (2, 2));
    // The same request id and target is the original switchover's replay.
    assert_eq!(
        switchover(&voters, 2, 2, request)
            .await
            .expect("node 2 answers")
            .expect("the replay answers done")
            .designated_node_id,
        2
    );
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
}

/// WP-984 (ADR-0410 decision 2, Amendment 5 decision 3): a follower offered
/// the target's switchover anchor ends its receiver to cross in place. A
/// clean stop that reaches the daemon before the crossing restart is a clean
/// stop, with the store kept for the next start to cross. The crossing is
/// held, and released by the stop itself, so the stop always wins. The
/// next start is answered the same way and completes, crossing in place or
/// rebuilding, and node 3 then applies the target's writes. RED: the daemon exited unsuccessfully with
/// `replication_source` (`ForeignLineage`), the receiver's crossing request.
// req: CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_stopped_before_it_crosses_the_switchover_anchor_stops_cleanly() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xae, true).await;
    let held = voters.fixture.root().join("crossing.hold");
    std::fs::write(&held, b"").unwrap();
    let held_path = held.to_str().unwrap().to_owned();
    voters
        .form_each(
            &[],
            [&[], &[("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str())]],
            deadline,
        )
        .await;
    let written = released_on(&voters, 1, 0xae, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    assert_eq!(
        switchover_past_target_behind(&voters, deadline)
            .await
            .expect("the primary answers")
            .expect("the switchover is served")
            .designated_node_id,
        2
    );
    expect_line(
        voters.node(3),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    // The stop releases the hold: the receiver ends to cross while the
    // daemon is already stopping, and the daemon exits successfully.
    voters.stop(3);
    std::fs::remove_file(&held).unwrap();
    // The kept store's next start is answered the same way, and then
    // completes: node 3 applies the target's next write. Node 3 holds
    // `S_handoff` only if it applied the former primary's last frames before
    // the hand-off, which this test does not order: at it, it crosses the
    // anchor in place; behind it, it is rebuilt from the target.
    voters.start(3, &[]);
    loop {
        let line = expect_line(voters.node(3), OBSERVED, deadline);
        for refused in [
            "rebuild-incomplete",
            "rebuild-refused",
            "fork-crossing-refused",
        ] {
            assert!(
                !line.starts_with(&format!("{OBSERVED}\t{refused}")),
                "node 3 observed {line}"
            );
        }
        if line == format!("{OBSERVED}\tfork-crossed") || line == format!("{OBSERVED}\trebuilt") {
            break;
        }
    }
    let next = released_on(&voters, 2, 0xaf, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::failover::applied_through(&voters, 3, next, deadline).await;
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
    attached_in_incarnation_of(&voters, 3, 2, next);
}

/// Retries a switchover from node 1 to node 2 answered `TARGET_BEHIND`,
/// which writes nothing, at a bounded backoff; returns the first other
/// answer.
async fn switchover_past_target_behind(
    voters: &Voters,
    deadline: Instant,
) -> Result<Result<v1::ClusterStatus, v1::ClusterRefusal>, riffdb_client_rust::ClientError> {
    let mut backoff = PollBackoff::new();
    loop {
        let answer = switchover(voters, 1, 2, fresh_request_id()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind))) {
            return answer;
        }
        assert!(Instant::now() < deadline, "node 2 never caught up");
        backoff.pause_async().await;
    }
}

/// Forms three voters with node 1 exiting at the switchover crash edge after
/// its hand-off record, stops node 3 so node 2 alone can designate nothing,
/// and switches over to node 2: node 1 records its hand-off and exits.
/// Returns the hand-off point node 1's closed store records.
async fn handed_off_and_exited(
    voters: &mut Voters,
    seed: u8,
    deadline: Instant,
) -> riffdb_storage_api::ChangelogHistoryPointV3 {
    let crash = [("RIFFDB_SWITCHOVER_CRASH_EDGE", "after-record")];
    voters.form_each(&crash, [&[], &[]], deadline).await;
    let written = released_on(voters, 1, seed, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(voters, written, deadline).await;
    voters.stop(3);
    let answer = switchover_past_target_behind(voters, deadline).await;
    assert!(
        !matches!(answer, Ok(Ok(_))),
        "node 1 dies before it answers, not {answer:?}"
    );
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tswitchover-edge\tafter-record"),
        deadline,
    );
    let exit = voters.nodes[0]
        .take()
        .expect("node 1 running")
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    assert_eq!(
        exit.status.code(),
        Some(91),
        "node 1 exited after the record"
    );
    let (recorded, killed) = closed_primary(voters, 1);
    let (_, handoff) = recorded.expect("node 1 recorded its hand-off");
    assert_eq!(
        killed.tail(),
        handoff,
        "no frame past S_handoff at the exit (tail {:?}, hand-off {:?})",
        killed.tail().sequence(),
        handoff.sequence()
    );
    handoff
}

/// WP-984 review I3 (ADR-0387 Amendment 2 item 1, Amendment 4 item 1): a
/// former primary's store writes no frame at its epoch past `S_handoff`.
/// Node 1 records its hand-off and exits; nothing is designated, and node 1
/// restarts alone over its dirty store, opens it, and stops. Its history still ends
/// at `S_handoff`: the dirty activation and the clean close defer their
/// lifecycle receipts, and storage refuses every receipt on the handed-off
/// row. RED (with 1f5e9a1a7's storage change reverted): the open appended a
/// `DirtyActivation` receipt at the epoch, one past `S_handoff`.
// req: CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handed_off_primary_restarted_writes_no_frame_past_its_hand_off() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xaf, true).await;
    let handoff = handed_off_and_exited(&mut voters, 0xaf, deadline).await;
    // Hold elections on both live voters so nothing is designated while node 2
    // stays up to answer Amendment 10's pre-participation RollbackCheck.
    let elections = voters.fixture.root().join("election.hold");
    std::fs::write(&elections, b"").unwrap();
    let elections_path = elections.to_str().unwrap().to_owned();
    voters.stop(2);
    voters.start(2, &[("RIFFDB_TEST_ELECTION_HOLD", elections_path.as_str())]);
    voters.start(1, &[("RIFFDB_TEST_ELECTION_HOLD", elections_path.as_str())]);
    // A registration attempt is answered by its coordinator, so the store
    // is open: the dirty activation has run.
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tregistration\t"),
        deadline,
    );
    voters.stop(1);
    voters.stop(2);
    let (recorded, history) = closed_primary(&voters, 1);
    assert_eq!(
        recorded.map(|(_, point)| point),
        Some(handoff),
        "the row is still handed off at S_handoff"
    );
    assert_eq!(
        history.tail(),
        handoff,
        "no frame past S_handoff after a restart (tail {:?}, hand-off {:?})",
        history.tail().sequence(),
        handoff.sequence()
    );
}

/// WP-984 review I4 (ADR-0387 Amendment 2 item 6, ADR-0410 decision 2): a
/// store of the switchover's own incarnation past `S_handoff` holds history
/// the continued one does not, and its open is answered `HISTORY_DIVERGED`.
/// Node 1 records its hand-off and exits; restarted with its elections held,
/// it reports the hand-off and node 2 designates itself `Continue`. Node 1,
/// deposed, crosses toward the anchor and is cut before its demotion
/// commits, so its store still ends at `S_handoff`. A test fixture then
/// writes the frame no product path writes: with the row put back to
/// `Active` for one open, the dirty activation appends a receipt at the
/// epoch past `S_handoff`, and the hand-off row is restored. Restarted,
/// node 1 is deposed at start and its probe is answered `HISTORY_DIVERGED`,
/// the documented rebootstrap path. RED (with 946e52f82's cursor change
/// reverted): the open was not anchored and kept its stale-epoch refusal,
/// so node 1 probed again forever with no answer.
// req: CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_past_s_handoff_is_answered_history_diverged() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xb0, true).await;
    let handoff = handed_off_and_exited(&mut voters, 0xb0, deadline).await;
    let elections = voters.fixture.root().join("election.hold");
    std::fs::write(&elections, b"").unwrap();
    let elections_path = elections.to_str().unwrap().to_owned();
    voters.start(
        1,
        &[
            ("RIFFDB_TEST_ELECTION_HOLD", elections_path.as_str()),
            ("RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE", "before-commit"),
        ],
    );
    let (target, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(target, 2, "node 2 took the hand-off");
    // Node 1, deposed at runtime, is cut before its conversion commits.
    let cut = voters.nodes[0]
        .take()
        .expect("node 1 running")
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    assert!(!cut.status.success(), "node 1 was cut: {:?}", cut.status);
    std::fs::remove_file(&elections).unwrap();
    let (recorded, cut_history) = closed_primary(&voters, 1);
    assert_eq!(recorded.map(|(_, point)| point), Some(handoff));
    assert_eq!(cut_history.tail(), handoff, "the conversion did not commit");
    // The fixture's protocol violation: one frame at E past `S_handoff`.
    let database = voters.fixture.database(name(1));
    let handed = riffdb_storage_redb::replace_primary_admission_fixture(
        &database,
        &riffdb_storage_api::ReplicationPrimaryAdmissionV1::active_catalog_bound(
            cut_history.lineage(),
        )
        .unwrap(),
    )
    .unwrap();
    drop(open_primary(&database));
    let active =
        riffdb_storage_redb::replace_primary_admission_fixture(&database, &handed).unwrap();
    assert!(active.is_active());
    let (_, past) = closed_primary(&voters, 1);
    assert_eq!(past.lineage(), cut_history.lineage());
    assert!(
        past.tail().sequence() > handoff.sequence(),
        "the fixture wrote past S_handoff"
    );
    voters.start(1, &[]);
    super::deposed::observe_until(
        &voters,
        "deposed-answer\tdiverged",
        &[
            "deposed-answer\tanchor",
            "deposed-answer\tbehind",
            "deposed-answer\ttruncate",
            "suffix-intent",
            "rebuil",
        ],
        deadline,
    );
    voters.kill(1);
    voters.start(3, &[]);
    let (still, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(still, 2, "the designee keeps serving");
    voters.stop(3);
    voters.stop(2);
}

/// WP-984 (ADR-0387 Amendment 2 item 6, ADR-0410 Amendment 5 decision 3): a
/// follower stopped behind the former primary's `S_handoff` is answered
/// `BEHIND_FORK_ANCHOR` by the target, and rebuilds itself from it with no
/// operator step: the switchover keeps the incarnation and steps the epoch,
/// so its store is a prefix of the target's history at an earlier epoch.
/// RED: the rebuild's publication refused the store as corrupt because its
/// epoch was not the target's (`rebuild-incomplete Source(CorruptHistory)`),
/// and node 3 never applied again.
// req: CPC-011, CPC-013, CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_behind_the_switchover_anchor_rebuilds_from_the_target() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xb4, true).await;
    voters.form(&[], deadline).await;
    let written = released_on(&voters, 1, 0xb4, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    voters.stop(3);
    let missed = released_on(&voters, 1, 0xb5, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::failover::applied_through(&voters, 2, missed, deadline).await;
    assert_eq!(
        switchover_past_target_behind(&voters, deadline)
            .await
            .expect("the primary answers")
            .expect("the switchover is served")
            .designated_node_id,
        2
    );
    primary_among(&voters, &[2], deadline).await;
    voters.start(3, &[]);
    loop {
        let line = expect_line(voters.node(3), OBSERVED, deadline);
        for refused in ["rebuild-incomplete", "rebuild-refused", "fork-crossed"] {
            assert!(
                !line.starts_with(&format!("{OBSERVED}\t{refused}")),
                "node 3 observed {line}"
            );
        }
        if line == format!("{OBSERVED}\trebuilt") {
            break;
        }
    }
    let next = released_on(&voters, 2, 0xb6, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::failover::applied_through(&voters, 3, next, deadline).await;
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
    attached_in_incarnation_of(&voters, 3, 2, next);
}

/// The first of `wanted` that node `process` observes, skipping other lines.
fn first_of(process: &ChildProcessController, wanted: &[&str], deadline: Instant) -> String {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "none of {wanted:?} was observed");
        let line = process
            .wait_for_readiness("riffdb", remaining)
            .expect("the node writes a line");
        if wanted.iter().any(|prefix| line.starts_with(prefix)) {
            return line;
        }
    }
}

/// The `StreamChangelog` service audit records in node `id`'s closed store
/// after `seeded`.
fn stream_audits_after(
    voters: &Voters,
    id: u64,
    seeded: riffdb_types::AdministrationSequence,
) -> usize {
    administration_records(voters, id)
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(record)
                    if record.operation() == riffdb_types::ServiceOperationV1::StreamChangelog
                        && record.administration_sequence() > seeded
            )
        })
        .count()
}

/// ADR-0387 Amendment 8 item 8's first proof. The primary closes the
/// target's member stream as each switchover closes admission
/// (`RIFFDB_TEST_SWITCHOVER_DROPS_TARGET_STREAM`). The target reopens it
/// during the hold, a member stream needing no audit, and the switchover
/// hands over without loss. No member stream wrote a `StreamChangelog` audit
/// row on either store, and the primary logged the target's streams as
/// `RDB-LOG-0313` and `RDB-LOG-0314`. RED: every attempt held admission for
/// a lease and answered `TARGET_BEHIND`, because the target's reopen was an
/// audited operation the closed primary refused.
// req: CPC-005, CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switchover_whose_target_stream_drops_as_the_hold_begins_hands_over() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xb1, true).await;
    let dropping = voters.fixture.root().join("target-stream.drop");
    let dropping_path = dropping.to_str().unwrap().to_owned();
    let caught_up = voters.fixture.root().join("caught-up.hold");
    let caught_up_path = caught_up.to_str().unwrap().to_owned();
    let stream_hold = voters.fixture.root().join("target-receive.hold");
    let stream_hold_path = stream_hold.to_str().unwrap().to_owned();
    let seed = [
        (
            "RIFFDB_TEST_SWITCHOVER_DROPS_TARGET_STREAM",
            dropping_path.as_str(),
        ),
        (
            "RIFFDB_TEST_SWITCHOVER_CAUGHT_UP_HOLD",
            caught_up_path.as_str(),
        ),
    ];
    let target_env = [("RIFFDB_TEST_STREAM_HOLD", stream_hold_path.as_str())];
    // The stopped seed's last record: the fixture streamed to followers
    // that were not yet members before it.
    let seeded = administration_records(&voters, 1)
        .last()
        .map(|record| record.administration_sequence())
        .expect("the seed is audited");
    voters
        .form_each_logged(&seed, [&target_env, &[]], deadline)
        .await;
    let written = released_on(&voters, 1, 0xb1, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    std::fs::write(&dropping, b"").unwrap();
    // Every attempt that reaches `close_for_handoff` first advances `S_handoff`
    // past what node 2 acknowledged during `caught_up` (holding node 2's
    // receive so it cannot acknowledge on its existing stream), then closes
    // node 2's established stream as the hold begins; only a member stream
    // reopened during the hold can acknowledge `S_handoff` and complete it.
    let window = Instant::now() + Duration::from_secs(20);
    let mut backoff = PollBackoff::new();
    let mut committed = vec![0xb1_u8];
    let mut next_probe = 0xb2_u8;
    let handed = loop {
        std::fs::write(&caught_up, b"").unwrap();
        let finished = std::sync::atomic::AtomicBool::new(false);
        let probe = next_probe;
        let commanded = async {
            let answer = switchover(&voters, 1, 2, fresh_request_id()).await;
            finished.store(true, std::sync::atomic::Ordering::SeqCst);
            answer
        };
        let advance_and_drop = async {
            let caught_up_line = format!("{OBSERVED}\tswitchover-caught-up");
            let mut reached_hold = false;
            let mut poll = PollBackoff::new();
            while !finished.load(std::sync::atomic::Ordering::SeqCst) {
                assert!(
                    Instant::now() < deadline,
                    "switchover hung before caught-up"
                );
                if printed_within(voters.node(1), &caught_up_line, Duration::from_millis(5)) {
                    reached_hold = true;
                    break;
                }
                poll.pause_async().await;
            }
            if !reached_hold {
                let _ = std::fs::remove_file(&caught_up);
                return false;
            }
            // Hold node 2's incoming frames while keeping its stream attached,
            // commit a new write on node 1 (released via voter 3) so `S_handoff`
            // is strictly ahead of node 2's acknowledged point, then let the
            // primary close admission and drop node 2's stream before releasing
            // node 2 to apply and reopen during the hold.
            std::fs::write(&stream_hold, b"").unwrap();
            let advanced = released_on(&voters, 1, probe, deadline).await;
            assert!(!advanced.replayed, "probe {probe:02x} advances the tail");
            expect_line(
                voters.node(2),
                &format!("{OBSERVED}\tstream-held\t"),
                deadline,
            );
            std::fs::remove_file(&caught_up).unwrap();
            // `member-stream-ended\t2\tsource_closed` fires only once
            // `close_streams_of(2)` closed node 2's established stream and the
            // primary's stream task exited (dropping its acknowledgement task).
            expect_line(
                voters.node(1),
                &format!("{OBSERVED}\tmember-stream-ended\t2\tsource_closed"),
                deadline,
            );
            std::fs::remove_file(&stream_hold).unwrap();
            expect_line(
                voters.node(2),
                &format!("{OBSERVED}\tstream-released"),
                deadline,
            );
            true
        };
        let (answer, advanced) = tokio::join!(commanded, advance_and_drop);
        if advanced {
            committed.push(probe);
            next_probe = next_probe.checked_add(1).expect("bounded probes");
        }
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind))) {
            assert!(
                advanced,
                "the winning switchover must cross the dropped hold"
            );
            break answer;
        }
        assert!(
            Instant::now() < window,
            "the target never reopened its stream during a hold"
        );
        backoff.pause_async().await;
    };
    assert_eq!(
        handed
            .expect("the primary answers")
            .expect("the switchover is served")
            .designated_node_id,
        2
    );
    // Consumed strictly after `member-streams-closed\t2\t1` on node 1's stdout:
    // node 2 reopened a member stream on node 1 while admission was closed for
    // the hand-off.
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tmember-stream-established\t2"),
        deadline,
    );
    let (target, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(target, 2);
    for probe in committed {
        assert!(
            released_on(&voters, 2, probe, deadline).await.replayed,
            "write {probe:02x} released before the switchover survives"
        );
    }
    let opened = voters.await_records(1, "RDB-LOG-0313", deadline);
    assert!(
        opened
            .iter()
            .any(|record| record["attributes"]["node_id"] == 2),
        "{opened:?}"
    );
    let ended = voters.await_records(1, "RDB-LOG-0314", deadline);
    assert!(
        ended
            .iter()
            .any(|record| record["attributes"]["node_id"] == 2
                && record["attributes"]["reason"] == "source_closed"),
        "{ended:?}"
    );
    std::fs::remove_file(&dropping).unwrap();
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
    // The target continued node 1's history: its store holds node 1's
    // audit up to the hand-off and its own after it.
    assert_eq!(
        stream_audits_after(&voters, 2, seeded),
        0,
        "a member stream was audited"
    );
}

/// ADR-0387 Amendment 8 item 8's second proof. With the target's member
/// streams closed and refused on the primary (`RIFFDB_TEST_MEMBER_STREAMS_REFUSED`),
/// a switchover answers `TARGET_BEHIND` without closing admission, and the
/// primary keeps releasing writes. Once the target is attached again, a
/// switchover whose transfer fails (`RIFFDB_TEST_SWITCHOVER_TRANSFER_FAIL`)
/// reverts; one sent at once after it answers `TARGET_BEHIND` without
/// closing admission again, within a lease of the reopening. RED: the
/// primary closed admission for the detached target and held it a lease.
// req: CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switchover_to_a_detached_target_is_refused_before_admission_closes() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xb4, true).await;
    let refused = voters.fixture.root().join("member-streams.refused");
    let refused_path = refused.to_str().unwrap().to_owned();
    let failing = voters.fixture.root().join("transfer.fail");
    let failing_path = failing.to_str().unwrap().to_owned();
    let seed = [
        ("RIFFDB_TEST_MEMBER_STREAMS_REFUSED", refused_path.as_str()),
        (
            "RIFFDB_TEST_SWITCHOVER_TRANSFER_FAIL",
            failing_path.as_str(),
        ),
    ];
    voters.form_each(&seed, [&[], &[]], deadline).await;
    let written = released_on(&voters, 1, 0xb4, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    std::fs::write(&refused, b"2").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tmember-streams-refused\t2"),
        deadline,
    );
    let hold = format!("{OBSERVED}\tswitchover-hold");
    let detached = format!("{OBSERVED}\tswitchover-detached\t2");
    let held_off = format!("{OBSERVED}\tswitchover-held-off");
    assert_eq!(
        switchover(&voters, 1, 2, fresh_request_id())
            .await
            .expect("the primary answers"),
        Err(v1::ClusterRefusal::TargetBehind)
    );
    assert_eq!(
        first_of(voters.node(1), &[&hold, &detached], deadline),
        detached,
        "the primary closed admission for a detached target"
    );
    let resumed = released_on(&voters, 1, 0xb5, deadline).await;
    assert!(!resumed.replayed, "the primary keeps serving");
    // Attached again; the transfer fails, so the hold reverts.
    std::fs::remove_file(&refused).unwrap();
    std::fs::write(&failing, b"").unwrap();
    let mut backoff = PollBackoff::new();
    let reverted = loop {
        let answer = switchover(&voters, 1, 2, fresh_request_id()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind))) {
            break answer;
        }
        assert!(Instant::now() < deadline, "node 2 never attached again");
        backoff.pause_async().await;
    };
    assert_eq!(
        reverted
            .expect_err("a reverted switchover is answered as an error")
            .public_error()
            .map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
    );
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tswitchover-revert\tSome(Reverted)"),
        deadline,
    );
    // Sent at once: within a lease of the reopening, nothing closes.
    assert_eq!(
        switchover(&voters, 1, 2, fresh_request_id())
            .await
            .expect("the primary answers"),
        Err(v1::ClusterRefusal::TargetBehind)
    );
    assert_eq!(
        first_of(voters.node(1), &[&hold, &held_off], deadline),
        held_off,
        "a retry closed admission again within a lease of the revert"
    );
    std::fs::remove_file(&failing).unwrap();
    let after = released_on(&voters, 1, 0xb6, deadline).await;
    assert!(!after.replayed, "the primary keeps serving");
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    assert_eq!(handoff_of(&voters, 1), None, "no hand-off is written");
}

/// ADR-0387 Amendment 9's proof. Three voters are formed and left idle for
/// longer than the lease, so the target's latest acknowledgement is old and
/// the switchover's own `Started` row is past it. While idle, the primary
/// ends the target's member stream once (`RIFFDB_TEST_MEMBER_STREAMS_REFUSED`,
/// then released), so the stream the target reopens carries its open as its
/// only acknowledgement, as after the idle limit. One `riffdb cluster
/// switchover --target 2` on the primary then hands over at its first
/// attempt, and the write released before it is on the target. RED: the
/// target was found detached, or behind, and the CLI answered
/// `cluster_target_behind`.
// req: CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switchover_on_a_quiet_cluster_hands_over_at_its_first_attempt_through_the_cli() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let binary = super::cluster_cli::riffdb_binary();
    let mut voters = Voters::prepare_with(0xb7, true).await;
    let refused = voters.fixture.root().join("member-streams.refused");
    let refused_path = refused.to_str().unwrap().to_owned();
    let seed = [("RIFFDB_TEST_MEMBER_STREAMS_REFUSED", refused_path.as_str())];
    voters.form_each(&seed, [&[], &[]], deadline).await;
    let written = released_on(&voters, 1, 0xb7, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    // The target's stream ends once and is reopened, acknowledging nothing
    // after its open.
    std::fs::write(&refused, b"2").unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tmember-streams-refused\t2"),
        deadline,
    );
    std::fs::remove_file(&refused).unwrap();
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tmember-stream-established\t2"),
        deadline,
    );
    // Quiet for twice the default lease (2 s), longer than the fixture's:
    // no write and no administration.
    let quiet = Instant::now() + Duration::from_secs(4);
    let mut clock = tokio::time::interval(Duration::from_millis(100));
    while Instant::now() < quiet {
        clock.tick().await;
    }
    let cli = super::cluster_cli::Cli {
        binary,
        endpoint: voters.fixture.endpoint(name(1)),
        trust_root: voters.fixture.root().join("ca.crt"),
        credential: voters.fixture.root().join("admin.token"),
    };
    let handed = cli
        .once(&["switchover", "--target", "2"])
        .expect("the first switchover hands over");
    assert_eq!(handed["designated_node_id"], 2, "{handed}");
    let (target, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(target, 2);
    assert!(
        released_on(&voters, 2, 0xb7, deadline).await.replayed,
        "the write released before the switchover survives"
    );
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
}

// req: REP-005, STO-030, STO-031
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn switchover_with_online_retention_then_replace_voter_and_readmit_learner() {
    use super::failover::{LEARNER, await_designee};
    use std::io::Write as _;
    use v1::change_cluster_request::Change;

    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;
    let binary = super::cluster_cli::riffdb_binary();
    let mut voters = Voters::prepare_with_learner(0xc1).await;
    for id in [1, 2, 3, LEARNER] {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(voters.fixture.config(name(id)))
            .unwrap();
        writeln!(
            file,
            "\n[maintenance.limits]\nextent_profile = \"compact\"\n\n[maintenance.retention]\nretained_sequences = 8\nsequences_per_epoch = 256"
        )
        .unwrap();
    }
    voters.form(&[], deadline).await;

    async fn write_batch(
        voters: &Voters,
        primary: u64,
        prefix: &str,
        count: u32,
        pad: usize,
        deadline: Instant,
    ) -> u64 {
        let app = voters.application.clone();
        let connection = voters.fixture.application_client_for(name(primary)).await;
        let mut td = riffdb_ticketdesk::TicketDeskClient::new(
            connection,
            app,
            riffdb_client_rust::AttemptBudget::new(3).unwrap(),
        );
        let padding = "x".repeat(pad);
        let mut last = 0u64;
        for i in 0..count {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&i.to_be_bytes());
            id[4..8].copy_from_slice(prefix.as_bytes().get(..4).unwrap_or(b"tst1"));
            let out = loop {
                match td
                    .create_organization(riffdb_ticketdesk::CreateOrganizationInput {
                        name: format!("{prefix}-{i}-{padding}"),
                        organization_id: riffdb_app_baseline_core::format_uuid(id),
                        idempotency_key: format!("{prefix}-{i}"),
                    })
                    .await
                {
                    Ok(out) => break out,
                    Err(riffdb_client_rust::ApplicationClientError::Client(
                        riffdb_client_rust::ClientError::Application(ref app_err),
                    )) if matches!(
                        app_err.code(),
                        riffdb_errors::ApplicationErrorCode::StorageUnavailable
                            | riffdb_errors::ApplicationErrorCode::OutcomeUnknown
                    ) && Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(err) => {
                        panic!("write_batch({prefix}-{i}) on node {primary} failed: {err:?}")
                    }
                }
            };
            last = out.commit_sequence.unwrap();
        }
        last
    }

    let seq1 = write_batch(&voters, 1, "b001", 80, 40, deadline).await;
    super::deposed::applied_by_both(&voters, seq1, deadline).await;

    // Failover (kill primary 1 -> survivor promotes by Fork, restart 1 as follower).
    voters.kill(1);
    let (after_fork, _) = await_designee(&voters, None, deadline);
    let seq2 = write_batch(&voters, after_fork, "b002", 80, 40, deadline).await;
    voters.start(1, &[]);
    super::failover::applied_through(&voters, 1, seq2, deadline).await;

    // Lossless switchover (P1) to the other live voter.
    let target = if after_fork == 2 { 3 } else { 2 };
    let switched = loop {
        match switchover(&voters, after_fork, target, fresh_request_id())
            .await
            .expect("switchover rpc")
        {
            Ok(status) => break status,
            Err(v1::ClusterRefusal::InProgress | v1::ClusterRefusal::TargetBehind) => {
                assert!(Instant::now() < deadline, "switchover timed out");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("switchover refused: {err:?}"),
        }
    };
    assert_eq!(switched.designated_node_id, target);
    let (new_primary, _) = primary_among(&voters, &[target], deadline).await;
    assert_eq!(new_primary, target);

    // Commit enough volume on the switched-over primary (compact 8 MiB extent)
    // to force in-place checkpoints, fullness extent rotation (`rotations_fullness >= 1`),
    // online retention prune frames, and V3 source reclamation frames.
    let seq3 = write_batch(&voters, new_primary, "b003", 200, 40, deadline).await;
    super::failover::applied_through(&voters, after_fork, seq3, deadline).await;
    super::failover::applied_through(&voters, LEARNER, seq3, deadline).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let seq3b = write_batch(&voters, new_primary, "b03b", 200, 40, deadline).await;
    super::failover::applied_through(&voters, after_fork, seq3b, deadline).await;
    super::failover::applied_through(&voters, LEARNER, seq3b, deadline).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    // P3: Replace live voter `after_fork` with `LEARNER`.
    let replaced = loop {
        match super::membership::change(
            &voters,
            new_primary,
            Some(Change::ReplaceVoter(v1::ClusterVoterReplacement {
                voter_node_id: after_fork,
                learner_node_id: LEARNER,
            })),
        )
        .await
        {
            Ok(status) => break status,
            Err(v1::ClusterRefusal::LearnerBehind | v1::ClusterRefusal::InProgress) => {
                assert!(Instant::now() < deadline, "replace voter timed out");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("replace voter refused: {err:?}"),
        }
    };
    assert!(replaced.members.iter().all(|m| m.node_id != after_fork));

    // Stop replaced voter, wipe its data & backup dirs, re-add via `cluster member add --join-file`,
    // and start it fresh as a learner with a real `[server.replication.control_plane]` config.
    voters.stop(after_fork);
    let db_path = voters.fixture.database(name(after_fork));
    let data_dir = db_path.parent().unwrap().to_path_buf();
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).unwrap();
    let backup_dir = voters
        .fixture
        .root()
        .join(format!("{}-backups", name(after_fork)));
    let _ = std::fs::remove_dir_all(&backup_dir);
    std::fs::create_dir_all(&backup_dir).unwrap();

    let join_path = voters.fixture.root().join("rejoin.json");
    let cluster_port = voters.cluster(after_fork);
    let member_endpoint = format!("https://127.0.0.1:{cluster_port}");
    let cli = super::cluster_cli::Cli {
        binary,
        endpoint: voters.fixture.endpoint(name(new_primary)),
        trust_root: voters.fixture.root().join("ca.crt"),
        credential: voters.fixture.root().join("admin.token"),
    };
    let added = loop {
        match cli.once(&[
            "member",
            "add",
            "--member-endpoint",
            &member_endpoint,
            "--tls-identity",
            &identity(after_fork),
            "--join-file",
            join_path.to_str().unwrap(),
        ]) {
            Ok(val) => break val,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("member add after replace voter: {err}"),
        }
    };
    assert!(
        added["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["tls_identity"].as_str() == Some(identity(after_fork).as_str()))
    );
    let leaf = &voters.certificates.nodes[usize::try_from(after_fork - 1).unwrap()];
    let cfg_path = voters.fixture.config(name(after_fork));
    let mut cfg_text = std::fs::read_to_string(&cfg_path).unwrap();
    cfg_text.push_str(&format!(
        "\n[server.replication.control_plane]\n\
         listen = \"127.0.0.1:{cluster_port}\"\n\
         endpoint = \"{member_endpoint}\"\n\
         tls_identity = \"{tls_id}\"\n\
         member_ca = \"{ca}\"\n\
         certificate_chain = \"{cert}\"\n\
         private_key = \"{key}\"\n\
         credential_file = \"{cred}\"\n\
         lease_duration_ms = 2000\n\
         join_file = \"{join}\"\n",
        tls_id = identity(after_fork),
        ca = voters.certificates.ca.display(),
        cert = leaf.certificate.display(),
        key = leaf.key.display(),
        cred = voters.fixture.root().join("replication.token").display(),
        join = join_path.display(),
    ));
    std::fs::write(&cfg_path, cfg_text).unwrap();
    let restarted_err = voters.fixture.stderr_log("restarted");
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd")).unwrap();
    spec = spec
        .stderr_log(&restarted_err)
        .arg("--config")
        .unwrap()
        .arg(&cfg_path)
        .unwrap()
        .arg("--mode")
        .unwrap()
        .arg("follower")
        .unwrap();
    let restarted = ChildProcessController::spawn(&spec).unwrap();
    let ready_deadline = Instant::now() + Duration::from_secs(35);
    let mut ready_seen = false;
    let mut restarted_lines = Vec::new();
    while Instant::now() < ready_deadline {
        match super::failover::seen(&restarted, Duration::from_millis(200)) {
            super::failover::Seen::Line(line) => {
                let is_ready = line.contains("riffdbd-ready-v1\t");
                restarted_lines.push(line);
                if is_ready {
                    ready_seen = true;
                    break;
                }
            }
            super::failover::Seen::Quiet => {}
            super::failover::Seen::Exited => break,
        }
    }
    if !ready_seen {
        let stderr_text = std::fs::read_to_string(&restarted_err).unwrap_or_default();
        eprintln!(
            "=== restarted (after_fork={after_fork}) stdout ===\n{}\n=== restarted stderr ===\n{stderr_text}",
            restarted_lines.join("\n")
        );
        panic!("restarted learner did not become ready");
    }
    voters.nodes[usize::try_from(after_fork - 1).unwrap()] = Some(restarted);

    let seq4 = write_batch(&voters, new_primary, "b004", 20, 40, deadline).await;
    super::failover::applied_through(&voters, after_fork, seq4, deadline).await;

    for id in [1, 2, 3, LEARNER] {
        if id != new_primary {
            voters.stop(id);
        }
    }
    let primary_stderr_path = voters.fixture.stderr_log(name(new_primary));
    voters.stop(new_primary);
    let primary_stderr = std::fs::read_to_string(&primary_stderr_path).unwrap_or_default();
    assert!(
        !primary_stderr.contains("RDB-LOG-0302"),
        "switched-over primary refused online retention:\n{primary_stderr}"
    );
    assert!(
        primary_stderr.contains("online_retention=idle")
            || primary_stderr.contains("online_retention=advancing")
            || primary_stderr.contains("online_retention=cancelled"),
        "expected online retention lane healthy on switched-over primary:\n{primary_stderr}"
    );
}

/// Regression: a promoted primary holds its `CutoverHoldRoute` during
/// `cluster switchover` (`ADR-0387` Amendment 2 item 4), which must park
/// application writes/reads without parking inbound Raft control-plane RPCs
/// (`Vote`, `ReportFrontier`, `Append`) from the switchover target.
/// Round-trip switchover `1 -> 2 -> 1` must complete losslessly without timing out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_promoted_primary_switches_over_back_to_the_former_primary() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0xc7, true).await;
    voters.form(&[], deadline).await;

    let first = released_on(&voters, 1, 0xc7, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, first, deadline).await;

    // First switchover: initial primary 1 -> voter 2.
    let to_two = switchover(&voters, 1, 2, fresh_request_id())
        .await
        .expect("switchover 1 -> 2 rpc")
        .expect("switchover 1 -> 2 succeeds");
    assert_eq!(to_two.designated_node_id, 2);
    let (primary_two, _) = primary_among(&voters, &[2], deadline).await;
    assert_eq!(primary_two, 2);

    // Commit on the promoted primary and wait for former primary 1 to catch up.
    let second = released_on(&voters, 2, 0xc8, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::failover::applied_through(&voters, 1, second, deadline).await;

    // Second switchover: promoted primary 2 -> voter 1.
    let to_one = loop {
        match switchover(&voters, 2, 1, fresh_request_id())
            .await
            .expect("switchover 2 -> 1 rpc")
        {
            Ok(status) => break status,
            Err(v1::ClusterRefusal::InProgress | v1::ClusterRefusal::TargetBehind) => {
                assert!(Instant::now() < deadline, "switchover 2 -> 1 timed out");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("switchover 2 -> 1 refused: {err:?}"),
        }
    };
    assert_eq!(to_one.designated_node_id, 1);
    let (primary_one, _) = primary_among(&voters, &[1], deadline).await;
    assert_eq!(primary_one, 1);

    // Confirm writes succeed on 1 after round-trip switchover and replicate to 2.
    let third = released_on(&voters, 1, 0xc9, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::failover::applied_through(&voters, 2, third, deadline).await;

    for id in [1, 2, 3] {
        voters.stop(id);
    }
}
