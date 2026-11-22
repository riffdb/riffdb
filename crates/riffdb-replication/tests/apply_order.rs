//! ADR-0387 decisions 4 and 6 (annex 4.2), premise U11 (OpenRaft's part):
//! a new leader appends a blank entry in its own term, and every member
//! applies control entries only once committed and strictly in log order.

mod support;

use std::time::Duration;

use support::{Cluster, EntryKind, LEASE, Probe, Rpc, metrics, probe_config};

#[tokio::test(start_paused = true)]
async fn new_leader_appends_blank_and_members_apply_in_log_order() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    cluster.raft(1).client_write(Probe(1)).await.expect("write");

    // Depose node 1; one of the others leads in a higher term.
    let first_term = cluster.term(1);
    cluster.router.isolate(1, &[1, 2, 3]);
    tokio::time::sleep(LEASE * 4).await;
    let leader = [2, 3]
        .into_iter()
        .find(|id| metrics(cluster.raft(*id)).state == openraft::ServerState::Leader)
        .expect("a new leader");
    let second_term = cluster.term(leader);
    assert!(second_term > first_term);
    cluster
        .raft(leader)
        .client_write(Probe(2))
        .await
        .expect("write in the new term");
    cluster.router.heal();
    let last = metrics(cluster.raft(leader)).last_log_index;
    for id in [1, 2, 3] {
        cluster
            .raft(id)
            .wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(last, "every member applies the new term")
            .await
            .expect("applied");
    }

    for id in [1, 2, 3] {
        let applied = cluster.store(id).applied();
        // Strictly in log order, with no gap and no repeat.
        for (position, entry) in applied.iter().enumerate() {
            assert_eq!(
                entry.log_id.index, position as u64,
                "node {id} applies index {position} in order"
            );
        }
        // The first entry of each leader's term is a blank entry of that term.
        for term in [first_term, second_term] {
            let first_of_term = applied
                .iter()
                .find(|e| e.log_id.leader_id.term == term)
                .expect("term present");
            assert_eq!(
                first_of_term.kind,
                EntryKind::Blank,
                "node {id}: term {term} opens with a blank entry"
            );
        }
    }

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn members_do_not_apply_an_appended_uncommitted_entry() {
    let cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    // Node 2 receives entries but the leader never learns; node 3 receives
    // nothing. The next entry is appended on 1 and 2 but cannot commit.
    cluster.router.drop_replies(1, 2, &[Rpc::Append]);
    cluster.router.drop_requests(1, 3, &[Rpc::Append]);
    let applied_before = [1, 2].map(|id| metrics(cluster.raft(id)).last_applied);

    let writer = cluster.raft(1).clone();
    let pending = tokio::spawn(async move { writer.client_write(Probe(9)).await });
    tokio::time::sleep(Duration::from_millis(300)).await;

    let appended = cluster
        .store(2)
        .log_entries()
        .into_iter()
        .any(|(_, kind)| kind == EntryKind::Normal(9));
    assert!(appended, "node 2 appended the entry");
    for (id, before) in [1, 2].into_iter().zip(applied_before) {
        assert_eq!(
            metrics(cluster.raft(id)).last_applied,
            before,
            "node {id} did not apply it"
        );
        assert!(
            !cluster
                .store(id)
                .applied()
                .iter()
                .any(|e| e.kind == EntryKind::Normal(9)),
            "node {id}'s state machine never saw the uncommitted entry"
        );
    }
    assert!(!pending.is_finished());

    pending.abort();
    cluster.shutdown().await;
}
