//! ADR-0387 decision 4, premise U1: can the initial vote be seeded?
//!
//! `ClusterInit` sets the epoch base to the store's epoch. Whether the base
//! could instead be 0, with terms starting at the store's epoch, depends on
//! seeding the initial vote. These probes pin what OpenRaft 0.10.1 does:
//! `Raft::initialize` starts every cluster at term 0 with the first leader at
//! term 1, and refuses a store whose vote has a non-zero term; a store seeded
//! directly with a vote and an initial membership entry at term T starts and
//! elects its first leader at term T + 1.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use openraft::entry::RaftEntry;
use openraft::error::{InitializeError, RaftError};
use openraft::{EmptyNode, LogId, ServerState, Vote};
use support::{Cluster, EntryKind, ProbeEntry, ProbeMembership, StoreState, metrics, probe_config};

#[tokio::test(start_paused = true)]
async fn initialize_starts_at_term_zero_and_first_leader_at_term_one() {
    let cluster = Cluster::voters(&[1], probe_config()).await;
    assert_eq!(cluster.term(1), 1, "the first leader's term is 1");
    let log: Vec<_> = cluster.store(1).log_entries();
    assert_eq!(
        log[0].0,
        LogId::new(openraft::vote::leader_id_std::CommittedLeaderId::new(0), 0)
    );
    assert!(
        matches!(log[0].1, EntryKind::Membership(_)),
        "index 0 is the initial membership at term 0"
    );
    assert_eq!(log[1].0.leader_id.term, 1);
    assert_eq!(
        log[1].1,
        EntryKind::Blank,
        "the first leader appends a blank entry at term 1"
    );
    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn initialize_refuses_a_store_seeded_with_a_vote() {
    let store = Arc::new(StoreState::default());
    store.seed(Some(Vote::new(7, 1)), Vec::new());

    let mut cluster = Cluster::new();
    let node = cluster.start_with_store(1, probe_config(), store).await;
    let result = node.initialize(BTreeSet::from([1u64])).await;
    assert!(
        matches!(
            result,
            Err(RaftError::APIError(InitializeError::NotAllowed(_)))
        ),
        "a vote of term 7 makes the node count as initialised: {result:?}"
    );
    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn store_seeded_at_term_t_elects_its_first_leader_at_t_plus_one() {
    const SEED_TERM: u64 = 41;
    let membership = ProbeMembership::new(
        vec![BTreeSet::from([1u64])],
        BTreeMap::from([(1u64, EmptyNode {})]),
    )
    .expect("membership");
    let initial = ProbeEntry::new_membership(
        LogId::new(
            openraft::vote::leader_id_std::CommittedLeaderId::new(SEED_TERM),
            0,
        ),
        membership,
    );
    let store = Arc::new(StoreState::default());
    store.seed(Some(Vote::new_committed(SEED_TERM, 1)), vec![initial]);

    let mut cluster = Cluster::new();
    let node = cluster
        .start_with_store(1, probe_config(), store.clone())
        .await;
    node.wait(Some(support::LEASE * 10))
        .state(ServerState::Leader, "the seeded node leads")
        .await
        .expect("seeded node elected");

    assert_eq!(
        metrics(&node).current_term,
        SEED_TERM + 1,
        "first leader at seed term + 1"
    );
    let log = store.log_entries();
    assert_eq!(log[0].0.leader_id.term, SEED_TERM);
    assert_eq!(log[1].0.leader_id.term, SEED_TERM + 1);
    assert_eq!(log[1].1, EntryKind::Blank);
    cluster.shutdown().await;
}
