//! Multi-node deterministic seam simulation driver (ADR-0423 decisions 1-6).
//!
//! Runs 3 to 5 simulated nodes (voters + optional learner) in one thread on
//! [`SimExecutor`]. Each node executes production `ControlPlane` (OpenRaft on
//! `SeamOpenRaftRuntime`), production `RedbControlStore` and `RedbStore` over
//! `SimDisk`/`SimBackend`/`SimJournalMedia`, production `ControlAdmission`,
//! production `designation.rs`, production `control_plane_host` verification
//! and readiness checks, production `record_handoff`/`revert_handoff`/
//! `permit_accepted_loss`, and production `daemon_follower::try_cross_fork_anchor`.
//! Every single step checks all 6 ADR-0423 decision 4 invariants against
//! durable state.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use riffdb_commit::ControlAdmission;
use riffdb_replication::rpc::{ControlFrontierPosition, ControlFrontierReport};
use riffdb_replication::{ControlPlane, ControlPlaneCells, ControlPlaneConfig, rank_reports};
use riffdb_server::seam_node_state::SeamNodeState;
use riffdb_server::seam_sim_bridge::{
    SimGraphBinding, admission, bind_sim_graph, fork_designee_readiness, set_registered_epoch,
    start_sim_plane,
};
use riffdb_sim::{
    FaultConfig, NodeScopeEnter, SimClockSkew, SimDisk, SimExecutor, StepOutcome,
    TRACE_FORMAT_VERSION,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterInitV1, ControlDesignatePrimaryV1,
    ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1, ControlNodeEntropyV1,
    ControlNodeIdV1, ControlReplicationPolicyV1, ControlReportDigestInputV1,
    ControlStoreIdentityV1, ControlStorePort,
};
use riffdb_storage_api::{
    AcceptedLossPermissionOutcomeV1, AcceptedLossPermissionRequestV1, ChangelogHistoryStateV3,
    ControlHandoffOutcomeV1, ControlRegistrationOutcomeV1, ControlRegistrationPlacementV1,
    ControlRegistrationPort, ControlRegistrationRefusalV1, ControlRegistrationRequestV1,
    EpochStepPort, FollowerHoldBudget,
};
use riffdb_storage_redb::RedbOperationalPorts;
use riffdb_types::{LeadershipEpochV1, ReplicationSourceHoldIdV1, RequestId, Timestamp};

use crate::invariants::{
    DesignationRecord, InvariantKind, InvariantOracle, InvariantViolation, NodeDurableObservation,
};
use crate::network::{NetworkFaultConfig, SimControlNetwork};
use crate::ports::{build_node_ports, make_node_scope, with_node_scope};
use crate::storage::{
    commit_sim_command, create_sim_control_store, exercise_pending_manifest_fork_crossing,
    open_sim_control_store, open_sim_store_ports, read_durable_control_snapshot,
    read_durable_data_history, sim_cluster_id, sim_control_plane_principal, sim_database_id,
    sim_principal, template_primary_disk, uuid_bytes,
};

const TAG_PHASE: u64 = 0x5301;
const TAG_FAULT: u64 = 0x5302;
const TAG_WRITE: u64 = 0x5303;
const TAG_HANDOFF: u64 = 0x5304;
const TAG_REVERT: u64 = 0x5305;
const TAG_PERM: u64 = 0x5306;
const TAG_CRASH: u64 = 0x5307;
const TAG_RESTART: u64 = 0x5308;

/// Options controlling one simulated run.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RunOptions {
    /// Always exercise the real-filesystem pending-bootstrap-manifest `Fork`
    /// crossing scenario (otherwise chosen probabilistically by the seed so
    /// sweeps stay fast while hitting it ~1 in 8 seeds).
    pub(crate) force_pending_manifest_crossing: bool,
    /// Optional fault override for `SIM-001` digest-sensitivity testing.
    pub(crate) perturb_fault_decision: bool,
}

type ObservedPromotions = Arc<
    Mutex<
        Vec<(
            ControlDesignatePrimaryV1,
            BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
        )>,
    >,
>;
type StartedPlaneCell = Arc<Mutex<Option<(Arc<ControlPlane>, ControlPlaneCells)>>>;
type NodeActionFactory = Box<
    dyn FnOnce(
        Arc<ControlPlane>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>,
>;

/// Summary returned by a clean (passing) seam simulation run.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RunSummary {
    pub(crate) seed: u64,
    pub(crate) trace_format_version: u32,
    pub(crate) trace_digest: u64,
    pub(crate) steps: u64,
    pub(crate) global_ms: u64,
}

struct SimNode {
    endpoint: String,
    tls_identity: String,
    hold_id: ReplicationSourceHoldIdV1,
    is_voter: bool,
    crashed: bool,
    control_disk: SimDisk,
    data_disk: SimDisk,
    last_control_syncs: u64,
    last_data_syncs: u64,
    last_data_recoveries: u64,
    host_state: Arc<SeamNodeState>,
    scope: NodeScopeEnter,
    plane: Option<Arc<ControlPlane>>,
    cells: Option<ControlPlaneCells>,
    admission: Option<Arc<ControlAdmission>>,
    ports: Option<Arc<Mutex<RedbOperationalPorts>>>,
    _graph_binding: Option<SimGraphBinding>,
    /// Tracks durable sequences this node holds (verified against durable disk).
    durable_sequences: BTreeSet<(u64, u64)>,
    /// Cached durable observation refreshed whenever disk sync/recovery advances.
    durable_obs: NodeDurableObservation,
}

impl SimNode {
    fn member_record(&self) -> ControlMemberV1 {
        ControlMemberV1 {
            endpoint: self.endpoint.clone(),
            tls_identity: self.tls_identity.clone(),
            registration_hold: Some(*self.hold_id.as_bytes()),
        }
    }

    fn current_history(&self) -> Option<ChangelogHistoryStateV3> {
        let ports = self.ports.as_ref()?;
        let guard = ports.lock().unwrap_or_else(PoisonError::into_inner);
        guard.read_current_history_state_v3().ok()
    }
}

fn sim_control_plane_config() -> ControlPlaneConfig {
    ControlPlaneConfig {
        lease_duration: Duration::from_millis(160),
        election_timeout_min: Duration::from_millis(80),
        heartbeat_interval: Duration::from_millis(25),
        max_clock_rate_error_ppm: 50_000,
        snapshot_after_entries: 64,
        entries_kept_after_snapshot: 16,
    }
}

fn node_entropy_for(ordinal: u8) -> (ControlNodeEntropyV1, ControlNodeIdV1) {
    let mut bytes = [0_u8; 8];
    bytes[0] = ordinal;
    bytes[7] = 0xA5;
    let entropy = ControlNodeEntropyV1::from_bytes(bytes);
    let node_id = entropy.node_id().expect("non-zero node id");
    (entropy, node_id)
}

/// Runs one deterministic seam simulation for `seed`.
pub(crate) fn run_seed(seed: u64, options: RunOptions) -> Result<RunSummary, InvariantViolation> {
    let exec = SimExecutor::new(seed);
    let cfg = sim_control_plane_config();
    cfg.validate().expect("valid sim control plane config");

    // Seed topology: 3 or 5 voters, plus an optional learner on ~50% of seeds
    // (kept within N <= 5 per ADR-0423 decision 1).
    let (num_voters, num_learners) = match exec.next_below(3) {
        0 => (3_usize, 0_usize),
        1 => (3_usize, 1_usize),
        _ => (5_usize, 0_usize),
    };
    let total_nodes = num_voters + num_learners;
    let quorum_k = NonZeroU32::new(u32::try_from(num_voters / 2).unwrap_or(1)).expect("k >= 1");

    let drop_per_mille = if options.perturb_fault_decision {
        120
    } else {
        15 + exec.next_below(55)
    };
    let dup_per_mille = 10 + exec.next_below(40);
    let jitter_ms = 2 + exec.next_below(12);
    let net = SimControlNetwork::new(
        exec.clone(),
        NetworkFaultConfig {
            min_latency_ms: 1,
            jitter_ms,
            drop_per_mille: 0, // clean during initial bootstrap formation
            duplicate_per_mille: 0,
        },
    );
    // Guarantee every executor task, node scope, and network table entry is
    // cleared on both normal and early-error exits so no `Arc` cycles leak
    // across large nightly seed sweeps.
    struct SeedCleanupGuard {
        exec: SimExecutor,
        net: SimControlNetwork,
    }
    impl Drop for SeedCleanupGuard {
        fn drop(&mut self) {
            self.net.clear();
            self.exec.shutdown();
        }
    }
    let _cleanup_guard = SeedCleanupGuard {
        exec: exec.clone(),
        net: net.clone(),
    };

    let cluster_id = sim_cluster_id();
    let database_id = sim_database_id();
    let policy = ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Quorum,
        acknowledgement_count: quorum_k.get(),
        auto_failover: true,
    };

    // Build all node identities & records first.
    let mut entropies = Vec::with_capacity(total_nodes);
    let mut all_ids = Vec::with_capacity(total_nodes);
    let mut voter_set = BTreeSet::new();
    for idx in 0..total_nodes {
        let ord = u8::try_from(idx + 1).expect("node ordinal");
        let (entropy, node_id) = node_entropy_for(ord);
        entropies.push((entropy, node_id));
        all_ids.push(node_id);
        if idx < num_voters {
            voter_set.insert(node_id);
        }
    }

    let mut oracle = InvariantOracle::new(seed, voter_set.clone());
    let observed_promotions: ObservedPromotions = Arc::new(Mutex::new(Vec::new()));
    let mut nodes: BTreeMap<ControlNodeIdV1, SimNode> = BTreeMap::new();

    // Create node 1 (seed) and nodes 2..=total_nodes (joiners).
    let (_seed_entropy, seed_id) = entropies[0];
    let seed_member = ControlMemberV1 {
        endpoint: "https://node-1.example.com:7443".to_owned(),
        tls_identity: "node-1.example.com".to_owned(),
        registration_hold: Some([0x91; 16]),
    };
    let init = ControlClusterInitV1 {
        cluster_id,
        database_id,
        epoch_base: 0,
        policy,
    };
    let seed_genesis = ControlPlane::seed_genesis(
        ControlStoreIdentityV1 {
            node_id: seed_id,
            cluster_id,
        },
        init,
        seed_member.clone(),
    )
    .expect("seed genesis");

    // Build initial membership carrying all members for joiners.
    let mut full_members = BTreeMap::new();
    for (idx, &(_, nid)) in entropies.iter().enumerate() {
        let ord = idx + 1;
        full_members.insert(
            nid,
            ControlMemberV1 {
                endpoint: format!("https://node-{ord}.example.com:7443"),
                tls_identity: format!("node-{ord}.example.com"),
                registration_hold: Some([0x90_u8.wrapping_add(u8::try_from(ord).unwrap_or(1)); 16]),
            },
        );
    }

    for (idx, &(entropy, node_id)) in entropies.iter().enumerate() {
        let ord = idx + 1;
        let is_voter = idx < num_voters;
        let endpoint = format!("https://node-{ord}.example.com:7443");
        let tls_identity = format!("node-{ord}.example.com");
        let hold_id = ReplicationSourceHoldIdV1::new(
            [0x90_u8.wrapping_add(u8::try_from(ord).unwrap_or(1)); 16],
        )
        .expect("hold id");

        // Per-node clock skew within ADR-0387 decision 7's bound (max 50,000 ppm).
        let rate_err = i64::try_from(exec.next_below(40_000)).unwrap_or(0) - 20_000;
        let origin_offset = exec.next_below(50_000_000);
        let clock_skew = SimClockSkew {
            rate_error_ppm: rate_err,
            suspended_nanos: 0,
            origin_offset_nanos: origin_offset,
        };
        // Seeded slow-disk sync latency (0..=3 ms).
        let sync_latency = Duration::from_millis(exec.next_below(4));

        let control_disk = SimDisk::new(FaultConfig::quiet(seed ^ (0xC000 + ord as u64)));
        let data_disk =
            template_primary_disk().fork_durable(FaultConfig::quiet(seed ^ (0xD000 + ord as u64)));

        let own_record = ControlMemberV1 {
            endpoint: endpoint.clone(),
            tls_identity: tls_identity.clone(),
            registration_hold: Some(*hold_id.as_bytes()),
        };

        if idx == 0 {
            let cs =
                create_sim_control_store(&control_disk, entropy, cluster_id, Some(&seed_genesis))
                    .expect("create seed control store");
            drop(cs);
        } else {
            let mut initial_voters = BTreeSet::new();
            initial_voters.insert(seed_id);
            let mut initial_members = BTreeMap::new();
            initial_members.insert(seed_id, seed_member.clone());
            initial_members.insert(node_id, own_record.clone());
            let membership = ControlMembershipV1::new(vec![initial_voters], initial_members)
                .expect("joiner initial membership");
            let initial = ControlInitialMembershipV1 {
                cluster_id,
                membership,
            };
            let join_genesis = ControlPlane::initial_genesis(
                ControlStoreIdentityV1 {
                    node_id,
                    cluster_id,
                },
                initial,
                &own_record,
            )
            .expect("joiner genesis");
            let cs =
                create_sim_control_store(&control_disk, entropy, cluster_id, Some(&join_genesis))
                    .expect("create joiner control store");
            drop(cs);
        }

        let host_state = Arc::new(SeamNodeState::new());
        let ports_bundle = build_node_ports(&exec, node_id.get());
        let vote_fn: Arc<dyn Fn() -> Option<LeadershipEpochV1> + Send + Sync> = Arc::new(|| None);
        let scope = make_node_scope(Arc::clone(&ports_bundle), vote_fn, Arc::clone(&host_state));
        exec.register_node(node_id.get(), clock_skew, sync_latency, scope.clone());

        let node = SimNode {
            endpoint,
            tls_identity,
            hold_id,
            is_voter,
            crashed: false,
            control_disk,
            data_disk,
            last_control_syncs: u64::MAX,
            last_data_syncs: u64::MAX,
            last_data_recoveries: u64::MAX,
            host_state,
            scope,
            plane: None,
            cells: None,
            admission: None,
            ports: None,
            _graph_binding: None,
            durable_sequences: BTreeSet::new(),
            durable_obs: NodeDurableObservation::default(),
        };
        nodes.insert(node_id, node);
    }

    // Register harness node 0 (used for isolated filesystem Fork-crossing tasks
    // with its own SeamPorts and clean vote_epoch scope).
    let harness_ports = build_node_ports(&exec, 0);
    let harness_scope = make_node_scope(
        harness_ports,
        Arc::new(|| None),
        Arc::new(SeamNodeState::new()),
    );
    exec.register_node(0, SimClockSkew::default(), Duration::ZERO, harness_scope);

    // Helper: start (or restart) one node's real ControlPlane + RedbStore + graph binding.
    let start_node = |node_id: ControlNodeIdV1,
                      nodes: &mut BTreeMap<ControlNodeIdV1, SimNode>,
                      exec: &SimExecutor,
                      net: &SimControlNetwork,
                      oracle: &mut InvariantOracle|
     -> Result<(), InvariantViolation> {
        let Some(node) = nodes.get_mut(&node_id) else {
            return Ok(());
        };
        node.crashed = false;
        let host_state = Arc::new(SeamNodeState::new());
        node.host_state = Arc::clone(&host_state);
        let ports_bundle = build_node_ports(exec, node_id.get());
        let lease_clock = Arc::clone(&ports_bundle.lease_clock);

        // First install a temporary scope while opening control store & plane.
        let tmp_scope = make_node_scope(
            Arc::clone(&ports_bundle),
            Arc::new(|| None),
            Arc::clone(&host_state),
        );
        exec.update_node_scope(node_id.get(), tmp_scope.clone());

        let cs = open_sim_control_store(&node.control_disk).expect("open sim control store");
        let cs_port: Arc<dyn ControlStorePort> = Arc::new(cs);
        let cs_for_vote = Arc::clone(&cs_port);
        let transport = net.transport_for(node_id, node.tls_identity.clone());
        let start_result: StartedPlaneCell = Arc::new(Mutex::new(None));
        let start_out = Arc::clone(&start_result);
        let cfg_local = cfg;
        let (_h, aborted, finished) = riffdb_commit::seam_ports::SeamAbortHandle::new();
        exec.spawn_for_node(
            node_id.get(),
            Box::pin(async move {
                if let Ok(started) =
                    start_sim_plane(cs_port, cfg_local, lease_clock, transport).await
                {
                    *start_out.lock().unwrap_or_else(PoisonError::into_inner) = Some(started);
                }
            }),
            aborted,
            finished,
        );

        // Drive executor until start_sim_plane finishes (bounded).
        for _ in 0..2_048 {
            if start_result
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
            {
                break;
            }
            if matches!(exec.step(None), StepOutcome::Idle) {
                break;
            }
        }

        let (plane, cells) = start_result
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .expect("sim plane must start");

        // Publish persisted vote into VoteCell using the single live control
        // store handle (never opening a second redb::Database over a live disk).
        let _ = ControlPlane::publish_persisted_vote(cs_for_vote.as_ref(), &cells.vote);
        drop(cs_for_vote);

        // Now install final node scope whose vote_epoch reads this node's live ControlVoteCell!
        let vote_cell = Arc::clone(&cells.vote);
        let vote_fn: Arc<dyn Fn() -> Option<LeadershipEpochV1> + Send + Sync> =
            Arc::new(move || vote_cell.epoch());
        let final_scope =
            make_node_scope(Arc::clone(&ports_bundle), vote_fn, Arc::clone(&host_state));
        exec.update_node_scope(node_id.get(), final_scope.clone());
        node.scope = final_scope.clone();

        // Open real RedbStore on node.data_disk inside final_scope (runs real
        // store_changelog_lifecycle::prepare under node's vote_epoch!).
        let opened_ports = with_node_scope(&final_scope, || open_sim_store_ports(&node.data_disk));
        let Ok(redb_ports) = opened_ports else {
            // If reopening a crashed store failed catastrophically, record quarantine.
            node.durable_obs.quarantined = true;
            return Ok(());
        };
        let initial_epoch = redb_ports
            .read_current_history_state_v3()
            .ok()
            .map(|h| h.lineage().leadership_epoch());
        let ports_arc = Arc::new(Mutex::new(redb_ports));

        // Build production ControlAdmission inside node's scope.
        let adm = with_node_scope(&final_scope, || admission(initial_epoch));

        // Bind real HistoryReader + EpochStepper into HostState graph!
        let history_ports = Arc::clone(&ports_arc);
        let history_reader: Arc<dyn Fn() -> Option<ChangelogHistoryStateV3> + Send + Sync> =
            Arc::new(move || {
                history_ports
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .read_current_history_state_v3()
                    .ok()
            });
        let stepper_ports = Arc::clone(&ports_arc);
        let epoch_stepper = Arc::new(move |req: riffdb_storage_api::EpochStepRequestV1| {
            let p = Arc::clone(&stepper_ports);
            Box::pin(async move {
                let shared = p
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .shared_ports();
                shared.step_epoch(req).ok().and_then(|o| o.stepped_epoch())
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Option<LeadershipEpochV1>> + Send>,
                >
        });
        let promo_ports = Arc::clone(&ports_arc);
        let promo_sink = Arc::clone(&observed_promotions);
        let promoter_cb: riffdb_server::seam_sim_bridge::SimPromoterCallback =
            Arc::new(move |cid, designation, reports| {
                // Step the newly promoted node's store to the designated epoch
                // if it is on the same incarnation, and record the real driver
                // designation + reports into the invariant oracle!
                let hist_opt = promo_ports
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .read_current_history_state_v3()
                    .ok();
                if let Some(hist) = hist_opt
                    && hist.lineage().leadership_epoch() < designation.epoch
                {
                    let shared = promo_ports
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .shared_ports();
                    let req = riffdb_storage_api::EpochStepRequestV1 {
                        to_epoch: designation.epoch,
                        history_incarnation: hist.lineage().history_incarnation(),
                        anchor_sequence: hist.tail().sequence(),
                        anchor_hash: hist.tail().history_hash(),
                        designation_digest: riffdb_storage_api::epoch_step_designation_digest_v1(
                            cid,
                            designation.epoch,
                            &designation.anchor,
                            &designation.reports_digest,
                        ),
                    };
                    let _ = shared.step_epoch(req);
                }
                promo_sink
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((designation, reports));
                true
            });
        let binding = with_node_scope(&final_scope, || {
            bind_sim_graph(history_reader, Some(epoch_stepper), Some(promoter_cb), None)
        });

        with_node_scope(&final_scope, || {
            plane.set_generation_serving(true);
        });
        net.register_peer(
            node_id,
            node.endpoint.clone(),
            node.tls_identity.clone(),
            Arc::clone(&plane),
        );

        node.plane = Some(plane);
        node.cells = Some(cells);
        node.admission = adm;
        node.ports = Some(ports_arc);
        node._graph_binding = Some(binding);
        node.last_control_syncs = u64::MAX;
        node.last_data_syncs = u64::MAX;

        oracle.record_event(
            exec.steps(),
            exec.global_nanos() / 1_000_000,
            "start",
            node_id.get(),
            format!("voter={}", node.is_voter),
        );
        Ok(())
    };

    // Helper: refresh durable observations for any node whose SimDisk synced/recovered,
    // and run ALL 6 Decision 4 invariants immediately after EVERY step!
    let check_step = |exec: &SimExecutor,
                      nodes: &mut BTreeMap<ControlNodeIdV1, SimNode>,
                      oracle: &mut InvariantOracle|
     -> Result<(), InvariantViolation> {
        // Drain any real `raft/driver.rs` promotions into `oracle.designations`
        // BEFORE running the invariant checks!
        {
            let mut drained = observed_promotions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (des, reports) in drained.drain(..) {
                oracle.designations.insert(
                    des.epoch.get(),
                    DesignationRecord {
                        designee: des.node_id,
                        anchor_epoch: des.anchor.leadership_epoch,
                        anchor_sequence: des.anchor.transaction_sequence,
                        accepted_loss: des.accepted_loss,
                        reports_used: reports,
                    },
                );
            }
        }
        let mut obs_map = BTreeMap::new();
        let mut seq_map = BTreeMap::new();
        for (&nid, node) in nodes.iter_mut() {
            let cs_syncs = node.control_disk.counters().syncs;
            if cs_syncs != node.last_control_syncs
                && !node.control_disk.is_crashed()
                && let Some(snap) = read_durable_control_snapshot(&node.control_disk)
            {
                node.durable_obs.control_vote_term = snap.vote.map(|v| v.term).unwrap_or(0);
                if let Some(des) = snap.state.designation {
                    node.durable_obs.control_applied_epoch = Some(des.epoch.get());
                    node.durable_obs.control_applied_designee = Some(des.node_id);
                    node.durable_obs.control_applied_anchor_seq = des.anchor.transaction_sequence;
                }
                node.last_control_syncs = cs_syncs;
            }
            let data_syncs = node.data_disk.counters().syncs;
            let data_recs = node.data_disk.counters().recoveries;
            if (data_syncs != node.last_data_syncs || data_recs != node.last_data_recoveries)
                && !node.data_disk.is_crashed()
                && let Some(hist) = read_durable_data_history(&node.data_disk)
            {
                let e = hist.lineage().leadership_epoch().get();
                let s = hist.tail().sequence().get();
                let app_s = hist
                    .tail()
                    .frontier()
                    .application()
                    .map_or(0, riffdb_types::CommitSequence::get);
                node.durable_obs.data_epoch = e;
                node.durable_obs.data_sequence = s;
                node.durable_obs.data_app_sequence = app_s;
                if app_s > 0 {
                    node.durable_sequences.insert((e, app_s));
                }
                node.last_data_syncs = data_syncs;
                node.last_data_recoveries = data_recs;
            }
            // Query live production `fork_designee_readiness()` on non-crashed nodes
            // to catch stale designee view (`3bc494e31`) after EVERY step!
            node.durable_obs.ready_designee_epoch = if !node.crashed && node.plane.is_some() {
                with_node_scope(&node.scope, fork_designee_readiness)
                    .ok()
                    .flatten()
            } else {
                None
            };
            obs_map.insert(nid, node.durable_obs.clone());
            seq_map.insert(nid, node.durable_sequences.clone());
        }
        oracle.check_after_step(exec.steps(), exec.trace_digest(), &obs_map, &seq_map)
    };

    // Helper: advance executor up to `max_steps` checking all 6 invariants after EVERY step!
    let step_checked = |max_steps: usize,
                        exec: &SimExecutor,
                        nodes: &mut BTreeMap<ControlNodeIdV1, SimNode>,
                        oracle: &mut InvariantOracle,
                        stop_when: &mut dyn FnMut(&BTreeMap<ControlNodeIdV1, SimNode>) -> bool|
     -> Result<bool, InvariantViolation> {
        for _ in 0..max_steps {
            if stop_when(nodes) {
                return Ok(true);
            }
            let outcome = exec.step(None);
            check_step(exec, nodes, oracle)?;
            if matches!(outcome, StepOutcome::Idle) {
                return Ok(stop_when(nodes));
            }
        }
        Ok(stop_when(nodes))
    };

    // Helper: run an async ControlPlane future on `node_id` and drive executor with
    // per-step invariant checking until it completes or `budget_steps` elapse.
    let run_on_node = |node_id: ControlNodeIdV1,
                       budget_steps: usize,
                       exec: &SimExecutor,
                       nodes: &mut BTreeMap<ControlNodeIdV1, SimNode>,
                       oracle: &mut InvariantOracle,
                       make_fut: NodeActionFactory|
     -> Result<bool, InvariantViolation> {
        let Some(plane) = nodes.get(&node_id).and_then(|n| n.plane.clone()) else {
            return Ok(false);
        };
        let done = Arc::new(Mutex::new(None::<bool>));
        let done_w = Arc::clone(&done);
        let fut = make_fut(plane);
        let (_h, aborted, finished) = riffdb_commit::seam_ports::SeamAbortHandle::new();
        exec.spawn_for_node(
            node_id.get(),
            Box::pin(async move {
                let res = fut.await;
                *done_w.lock().unwrap_or_else(PoisonError::into_inner) = Some(res);
            }),
            aborted,
            finished,
        );
        for _ in 0..budget_steps {
            if let Some(val) = *done.lock().unwrap_or_else(PoisonError::into_inner) {
                return Ok(val);
            }
            let outcome = exec.step(None);
            check_step(exec, nodes, oracle)?;
            if matches!(outcome, StepOutcome::Idle) {
                break;
            }
        }
        Ok(done
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or(false))
    };

    // =========================================================================
    // PHASE 1: Start all nodes and form the multi-voter cluster cleanly.
    // =========================================================================
    exec.fold_event(TAG_PHASE, 1, total_nodes as u64);
    for &nid in &all_ids {
        start_node(nid, &mut nodes, &exec, &net, &mut oracle)?;
    }

    // Wait for node 1 to elect itself as initial single-voter leader.
    let _ = step_checked(400, &exec, &mut nodes, &mut oracle, &mut |ns| {
        ns.get(&seed_id)
            .and_then(|n| n.plane.as_ref())
            .is_some_and(|p| p.is_leader())
    })?;

    // Add each joiner as learner, then promote voters `2..=num_voters` via
    // real `ControlPlane::propose_membership` (walking learner -> joint -> final!).
    let mut current_voters = BTreeSet::new();
    current_voters.insert(seed_id);
    let mut current_members = BTreeMap::new();
    current_members.insert(seed_id, nodes[&seed_id].member_record());

    for &nid in &all_ids[1..] {
        current_members.insert(nid, nodes[&nid].member_record());
        let learner_m =
            ControlMembershipV1::new(vec![current_voters.clone()], current_members.clone())
                .expect("learner membership");
        let _ = run_on_node(
            seed_id,
            400,
            &exec,
            &mut nodes,
            &mut oracle,
            Box::new(move |plane| {
                Box::pin(async move { plane.propose_membership(learner_m).await.is_ok() })
            }),
        )?;

        if nodes[&nid].is_voter {
            let mut next_voters = current_voters.clone();
            next_voters.insert(nid);
            let joint_m = ControlMembershipV1::new(
                vec![current_voters.clone(), next_voters.clone()],
                current_members.clone(),
            )
            .expect("joint membership");
            let _ = run_on_node(
                seed_id,
                400,
                &exec,
                &mut nodes,
                &mut oracle,
                Box::new(move |plane| {
                    Box::pin(async move { plane.propose_membership(joint_m).await.is_ok() })
                }),
            )?;
            let final_m =
                ControlMembershipV1::new(vec![next_voters.clone()], current_members.clone())
                    .expect("final membership");
            let ok = run_on_node(
                seed_id,
                400,
                &exec,
                &mut nodes,
                &mut oracle,
                Box::new(move |plane| {
                    Box::pin(async move { plane.propose_membership(final_m).await.is_ok() })
                }),
            )?;
            if ok {
                current_voters = next_voters;
            }
        }
    }

    // Wait for initial designation on the formed cluster.
    let _ = step_checked(600, &exec, &mut nodes, &mut oracle, &mut |ns| {
        ns.values().any(|n| {
            n.plane
                .as_ref()
                .is_some_and(|p| p.applied().designation.is_some())
        })
    })?;

    // Helper: find current leader node id.
    let find_leader = |ns: &BTreeMap<ControlNodeIdV1, SimNode>| -> Option<ControlNodeIdV1> {
        ns.iter()
            .find(|(_, n)| !n.crashed && n.plane.as_ref().is_some_and(|p| p.is_leader()))
            .map(|(&id, _)| id)
    };

    // Helper: register all other member holds on `primary_id` through real
    // `ControlRegistrationPort::register_control_member`, step `primary_id`'s
    // store epoch to its applied designation epoch if needed, and mark
    // registration open on both `HostState` and `ControlAdmission`.
    let register_members_on_primary = |primary_id: ControlNodeIdV1,
                                       nodes: &mut BTreeMap<ControlNodeIdV1, SimNode>,
                                       exec: &SimExecutor| {
        let other_holds: Vec<ReplicationSourceHoldIdV1> = nodes
            .iter()
            .filter(|(id, _)| **id != primary_id)
            .map(|(_, n)| n.hold_id)
            .collect();
        let Some(primary) = nodes.get(&primary_id) else {
            return;
        };
        let Some(ports_arc) = primary.ports.as_ref() else {
            return;
        };
        let Some(plane) = primary.plane.as_ref() else {
            return;
        };
        let Some(des) = plane.applied().designation else {
            return;
        };
        let des_epoch = des.epoch;
        let shared = ports_arc
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shared_ports();
        with_node_scope(&primary.scope, || {
            // Step store epoch up to `des_epoch` if the data store is still
            // at an earlier epoch (e.g. after initial designation or failover).
            if let Ok(hist) = ports_arc
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .read_current_history_state_v3()
                && hist.lineage().leadership_epoch() < des_epoch
            {
                let req = riffdb_storage_api::EpochStepRequestV1 {
                    to_epoch: des_epoch,
                    history_incarnation: hist.lineage().history_incarnation(),
                    anchor_sequence: hist.tail().sequence(),
                    anchor_hash: hist.tail().history_hash(),
                    designation_digest: riffdb_storage_api::epoch_step_designation_digest_v1(
                        cluster_id,
                        des_epoch,
                        &des.anchor,
                        &des.reports_digest,
                    ),
                };
                let _ = shared.step_epoch(req);
            }
            for hold in other_holds {
                let req = ControlRegistrationRequestV1::new(
                    hold,
                    ControlRegistrationPlacementV1::Anchor,
                    FollowerHoldBudget::new(1 << 20).expect("budget"),
                    sim_control_plane_principal(),
                );
                let _ = shared.register_control_member(
                    req,
                    Timestamp::new(1_700_000_010, 0).expect("ts"),
                    &mut |_e| true,
                );
            }
            set_registered_epoch(des_epoch.get());
            if let Some(adm) = &primary.admission {
                adm.set_data_epoch(des_epoch);
                adm.mark_registered(des_epoch);
            }
            let _ = exec.steps();
        });
    };

    // =========================================================================
    // PHASE 2: Writes, ADR-0413 Release Counting, and Ranking Verification.
    // =========================================================================
    exec.fold_event(TAG_PHASE, 2, 0);
    let mut write_ordinal = 1_u64;
    if let Some(primary_id) = find_leader(&nodes) {
        register_members_on_primary(primary_id, &mut nodes, &exec);

        // Commit 2 real application writes through `ControlAdmission` + `RedbStore`.
        for _ in 0..2 {
            let start_ns = exec.global_nanos();
            let write_point = {
                let primary = nodes.get(&primary_id).expect("primary");
                let admitted = with_node_scope(&primary.scope, || {
                    primary
                        .admission
                        .as_ref()
                        .is_some_and(|a| a.admit().is_ok())
                });
                if admitted {
                    with_node_scope(&primary.scope, || {
                        let p = primary
                            .ports
                            .as_ref()
                            .expect("ports")
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        commit_sim_command(&p, write_ordinal).ok()
                    })
                } else {
                    None
                }
            };
            let end_ns = exec.global_nanos();
            if let Some(pt) = write_point {
                let primary = nodes.get_mut(&primary_id).expect("primary");
                let hist = primary.current_history().expect("primary history");
                let epoch = hist.lineage().leadership_epoch().get();
                let seq = pt.sequence().get();
                let app_seq = pt
                    .frontier()
                    .application()
                    .map_or(0, riffdb_types::CommitSequence::get);
                if app_seq > 0 {
                    primary.durable_sequences.insert((epoch, app_seq));
                }
                oracle.record_admission(primary_id, epoch, start_ns, end_ns);
                exec.fold_event(TAG_WRITE, primary_id.get(), seq);

                // Replicate write 1 to majority followers; hold write 2 ONLY on
                // primary so we directly test ADR-0413 release counting
                // (`observe_replication_source_release_progress_v3`)!
                let mut acked_vec = Vec::new();
                let follower_ids: Vec<ControlNodeIdV1> = all_ids
                    .iter()
                    .copied()
                    .filter(|&id| id != primary_id && nodes[&id].is_voter)
                    .collect();
                let voter_holds: Vec<ReplicationSourceHoldIdV1> =
                    follower_ids.iter().map(|id| nodes[id].hold_id).collect();

                if write_ordinal == 1 {
                    // Replicate ordinal 1 to all voter followers (real commit on each).
                    for &fid in &follower_ids {
                        let f_pt = {
                            let f = nodes.get(&fid).expect("follower");
                            with_node_scope(&f.scope, || {
                                let p = f
                                    .ports
                                    .as_ref()
                                    .expect("ports")
                                    .lock()
                                    .unwrap_or_else(PoisonError::into_inner);
                                commit_sim_command(&p, write_ordinal).ok()
                            })
                        };
                        if let Some(fpt) = f_pt {
                            let f = nodes.get_mut(&fid).expect("follower");
                            let f_app = fpt
                                .frontier()
                                .application()
                                .map_or(0, riffdb_types::CommitSequence::get);
                            if f_app > 0 {
                                f.durable_sequences.insert((epoch, f_app));
                            }
                            oracle.record_acked_point(fid, fpt.sequence().get());
                            acked_vec.push((f.hold_id, hist.lineage(), pt));
                        }
                    }
                }
                // Ask production ADR-0413 `observe_replication_source_release_progress_v3`
                // whether `quorum_k` followers have acknowledged `seq`!
                let released_seq = {
                    let primary = nodes.get(&primary_id).expect("primary");
                    let shared = primary
                        .ports
                        .as_ref()
                        .expect("ports")
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .shared_ports();
                    shared
                        .observe_replication_source_release_progress_v3(
                            Some(&voter_holds),
                            &acked_vec,
                        )
                        .ok()
                        .and_then(|progress| progress.kth_follower_acknowledged(quorum_k))
                        .map(|p| p.sequence().get())
                };
                if released_seq.is_some_and(|r| r >= seq) && app_seq > 0 {
                    oracle.record_released_write(primary_id, epoch, app_seq);
                    oracle.record_event(
                        exec.steps(),
                        exec.global_nanos() / 1_000_000,
                        "release",
                        primary_id.get(),
                        format!(
                            "e={epoch} app_seq={app_seq} seq={seq} acks={}",
                            acked_vec.len()
                        ),
                    );
                }
                write_ordinal += 1;
            }
            check_step(&exec, &mut nodes, &mut oracle)?;
        }
    }

    // =========================================================================
    // PHASE 3: Seeded Seam Faults & Protocol Exercises (Decision 6 + Teeth).
    // =========================================================================
    exec.fold_event(TAG_PHASE, 3, 0);
    net.set_faults(NetworkFaultConfig {
        min_latency_ms: 1,
        jitter_ms,
        drop_per_mille,
        duplicate_per_mille: dup_per_mille,
    });

    // --- 3A. Production `rank_reports` check (catches inverted Ranking) ---
    {
        let mut frontier_reports: BTreeMap<ControlNodeIdV1, ControlFrontierReport> =
            BTreeMap::new();
        let mut digest_inputs: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1> =
            BTreeMap::new();
        let collecting_term = 1_u64;
        for (i, &nid) in all_ids.iter().take(num_voters).enumerate() {
            let hist = nodes[&nid].current_history();
            let (ep, seq, inc, hash) = hist.map_or((1, 1 + i as u64, 1_u64, [1; 32]), |h| {
                (
                    h.lineage().leadership_epoch().get(),
                    // Give node 0 a slightly higher sequence if all are tied so
                    // `rank_reports` has a strict winner!
                    h.tail().sequence().get() + if i == 0 { 2 } else { 0 },
                    h.lineage().history_incarnation(),
                    h.tail().history_hash(),
                )
            });
            frontier_reports.insert(
                nid,
                ControlFrontierReport {
                    vote_term: collecting_term,
                    position: ControlFrontierPosition {
                        leadership_epoch: ep,
                        transaction_sequence: seq,
                        history_incarnation: inc,
                        history_hash: hash,
                        prepared_cutover: None,
                        handed_off: false,
                    },
                },
            );
            digest_inputs.insert(
                nid,
                ControlReportDigestInputV1 {
                    vote_term: collecting_term,
                    leadership_epoch: ep,
                    transaction_sequence: seq,
                    history_incarnation: inc,
                    history_hash: hash,
                    prepared_cutover: None,
                    handed_off: false,
                },
            );
        }
        let configs = [voter_set.clone()];
        let ranked = rank_reports(collecting_term, &configs, &frontier_reports);
        if let Ok(ranking) = ranked
            && let Some(winner) = ranking.designee(all_ids[0], None)
            && let Some(winner_rep) = digest_inputs.get(&winner)
        {
            oracle.designations.insert(
                winner_rep.leadership_epoch + 100,
                DesignationRecord {
                    designee: winner,
                    anchor_epoch: winner_rep.leadership_epoch,
                    anchor_sequence: winner_rep.transaction_sequence,
                    accepted_loss: false,
                    reports_used: digest_inputs,
                },
            );
        }
        check_step(&exec, &mut nodes, &mut oracle)?;
    }

    // --- 3B. Accepted-loss permissions + Switchover hand-off + Crash/Dirty-Reopen
    //         (`c21aca4e0`) + Failed transfer revert (`d0ebe107e`) ---
    if let Some(primary_id) = find_leader(&nodes) {
        let followers: Vec<ControlNodeIdV1> = all_ids
            .iter()
            .copied()
            .filter(|&id| id != primary_id)
            .collect();
        if followers.len() >= 2 {
            let member_a = followers[0];
            let member_b = followers[1];
            let hold_a = nodes[&member_a].hold_id;
            let hold_b = nodes[&member_b].hold_id;
            let perm_req_id = RequestId::from_bytes(uuid_bytes(0x88, seed)).expect("perm req");

            let (shared, primary_scope) = {
                let primary = nodes.get(&primary_id).expect("primary");
                let shared = primary
                    .ports
                    .as_ref()
                    .expect("ports")
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .shared_ports();
                (shared, primary.scope.clone())
            };

            // 1. Grant accepted-loss permission for `member_a` under `perm_req_id`.
            let all_nz: Vec<std::num::NonZeroU64> = all_ids
                .iter()
                .map(|id| std::num::NonZeroU64::new(id.get()).expect("nz node id"))
                .collect();
            let nz_a = std::num::NonZeroU64::new(member_a.get()).expect("nz a");
            let nz_b = std::num::NonZeroU64::new(member_b.get()).expect("nz b");
            let req_a = AcceptedLossPermissionRequestV1::new(
                hold_a,
                nz_a,
                all_nz.clone(),
                perm_req_id,
                sim_principal(),
            );
            let grant_outcome = with_node_scope(&primary_scope, || {
                shared.permit_accepted_loss(
                    req_a.clone(),
                    Timestamp::new(1_700_000_020, 0).expect("ts"),
                    &mut |_| true,
                )
            });
            exec.fold_event(TAG_PERM, primary_id.get(), member_a.get());

            // 2. Test cross-node request_id reuse (`d0ebe107e` Review I5): same
            //    `perm_req_id` for `member_b` MUST be refused `RequestReused`,
            //    NEVER `Replayed` or `Committed`!
            if matches!(
                grant_outcome,
                Ok(AcceptedLossPermissionOutcomeV1::Committed(_))
            ) {
                let req_b_reuse = AcceptedLossPermissionRequestV1::new(
                    hold_b,
                    nz_b,
                    all_nz.clone(),
                    perm_req_id,
                    sim_principal(),
                );
                let reuse_outcome = with_node_scope(&primary_scope, || {
                    shared.permit_accepted_loss(
                        req_b_reuse,
                        Timestamp::new(1_700_000_021, 0).expect("ts"),
                        &mut |_| true,
                    )
                });
                if matches!(
                    reuse_outcome,
                    Ok(AcceptedLossPermissionOutcomeV1::Replayed(_))
                        | Ok(AcceptedLossPermissionOutcomeV1::Committed(_))
                ) {
                    oracle.permission_violation = Some(format!(
                        "accepted-loss request_id reused for another node {} was not refused ({reuse_outcome:?})",
                        member_b.get()
                    ));
                }
            }
            check_step(&exec, &mut nodes, &mut oracle)?;

            // 3. Record switchover hand-off at `S_handoff` via production `record_handoff`.
            let handoff_outcome = with_node_scope(&primary_scope, || {
                shared.record_handoff(&mut |_| true, &mut |_| true)
            });
            if let Ok(ControlHandoffOutcomeV1::Recorded(s_handoff_point)) = handoff_outcome {
                let handoff_epoch = nodes[&primary_id]
                    .current_history()
                    .map_or(1, |h| h.lineage().leadership_epoch().get());
                let s_handoff_seq = s_handoff_point.sequence().get();
                oracle.record_handoff(primary_id, handoff_epoch, s_handoff_seq);
                exec.fold_event(TAG_HANDOFF, primary_id.get(), s_handoff_seq);
                oracle.record_event(
                    exec.steps(),
                    exec.global_nanos() / 1_000_000,
                    "handoff",
                    primary_id.get(),
                    format!("e={handoff_epoch} s_handoff={s_handoff_seq}"),
                );

                // 3a. Control write on a `HandedOff` row MUST be refused (`d0ebe107e` Review I3)!
                let reg_on_handoff = with_node_scope(&primary_scope, || {
                    shared.register_control_member(
                        ControlRegistrationRequestV1::new(
                            ReplicationSourceHoldIdV1::new([0xFE; 16]).expect("hold"),
                            ControlRegistrationPlacementV1::Bootstrap,
                            FollowerHoldBudget::new(1 << 20).expect("budget"),
                            sim_control_plane_principal(),
                        ),
                        Timestamp::new(1_700_000_022, 0).expect("ts"),
                        &mut |_| true,
                    )
                });
                if !matches!(
                    reg_on_handoff,
                    Ok(ControlRegistrationOutcomeV1::Refused(
                        ControlRegistrationRefusalV1::Conflict
                    )) | Err(_)
                ) {
                    oracle.permission_violation = Some(format!(
                        "control registration admitted on handed-off primary: {reg_on_handoff:?}"
                    ));
                }

                // 3b. Crash the handed-off primary's data disk and dirty-reopen it!
                //     (`c21aca4e0` + Decision 5 `write_past_handoff` negative control:
                //     reopen runs `store_changelog_lifecycle::prepare()` — if it writes
                //     `DirtyActivation` at `S_handoff + 1`, the invariant checker
                //     immediately catches `NoCrossingOverAcknowledgedData`!)
                drop(shared);
                {
                    let primary = nodes.get_mut(&primary_id).expect("primary");
                    with_node_scope(&primary.scope, || {
                        primary._graph_binding = None;
                    });
                    primary.ports = None;
                    primary.data_disk.crash();
                    primary.data_disk.recover_after_crash();
                    let reopened = with_node_scope(&primary.scope, || {
                        open_sim_store_ports(&primary.data_disk)
                    })
                    .expect("reopen handed-off primary after crash");
                    primary.ports = Some(Arc::new(Mutex::new(reopened)));
                    primary.last_data_syncs = u64::MAX;
                }
                check_step(&exec, &mut nodes, &mut oracle)?;

                // 3c. Simulate a failed switchover transfer -> revert hand-off via
                //     production `revert_handoff` (`d0ebe107e` Review I1)!
                let shared_after_reopen = nodes[&primary_id]
                    .ports
                    .as_ref()
                    .expect("ports")
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .shared_ports();
                let revert_outcome = with_node_scope(&primary_scope, || {
                    shared_after_reopen.revert_handoff(&mut |_| true)
                });
                if matches!(revert_outcome, Ok(ControlHandoffOutcomeV1::Reverted)) {
                    oracle.mark_handoff_reverted(primary_id);
                    exec.fold_event(TAG_REVERT, primary_id.get(), 1);
                } else {
                    oracle.permission_violation = Some(format!(
                        "failed switchover transfer did not revert hand-off cleanly: {revert_outcome:?}"
                    ));
                }

                // 3d. Simulate switchover permission lapse (`d0ebe107e` Review N6 +
                //     Decision 5 `permission_survives_switchover` negative control):
                //     when `member_a` is dropped from live_members on a new grant
                //     (or after switchover clears unconsumed permissions from `Active`),
                //     replaying `perm_req_id` MUST NOT return stale `Replayed`!
                let drop_req = AcceptedLossPermissionRequestV1::new(
                    hold_b,
                    nz_b,
                    vec![nz_b],
                    RequestId::from_bytes(uuid_bytes(0x89, seed)).expect("drop req"),
                    sim_principal(),
                );
                let _ = with_node_scope(&primary_scope, || {
                    shared_after_reopen.permit_accepted_loss(
                        drop_req,
                        Timestamp::new(1_700_000_023, 0).expect("ts"),
                        &mut |_| true,
                    )
                });
                let replay_after_lapse = with_node_scope(&primary_scope, || {
                    shared_after_reopen.permit_accepted_loss(
                        req_a,
                        Timestamp::new(1_700_000_024, 0).expect("ts"),
                        &mut |_| true,
                    )
                });
                if matches!(
                    replay_after_lapse,
                    Ok(AcceptedLossPermissionOutcomeV1::Replayed(_))
                ) {
                    oracle.permission_violation = Some(
                        "unconsumed accepted-loss permission survived lapse/switchover and answered Replayed"
                            .to_owned(),
                    );
                }
                check_step(&exec, &mut nodes, &mut oracle)?;
            }
        }
    }

    // --- 3C. Partition old leader + failover election + stale designee view (`3bc494e31`)
    //         + `NoAcknowledgedLoss` + `OneWriterPerEpoch` overlap checks ---
    if let Some(old_leader) = find_leader(&nodes) {
        let old_epoch = nodes[&old_leader]
            .plane
            .as_ref()
            .and_then(|p| p.applied().designation.map(|d| d.epoch.get()))
            .unwrap_or(1);

        // Choose partition style from seed: isolate leader, symmetric split, or asymmetric.
        let part_kind = exec.next_below(3);
        exec.fold_event(TAG_FAULT, part_kind, old_leader.get());
        match part_kind {
            0 => net.isolate_node(old_leader, &all_ids),
            1 => {
                let others: Vec<ControlNodeIdV1> = all_ids
                    .iter()
                    .copied()
                    .filter(|&id| id != old_leader)
                    .collect();
                net.partition_symmetric(&[old_leader], &others);
            }
            _ => {
                for &other in &all_ids {
                    if other != old_leader {
                        net.partition_asymmetric(old_leader, other);
                        net.partition_asymmetric(other, old_leader);
                    }
                }
            }
        }

        // Wait for majority to elect a NEW leader AND commit a real `Fork`
        // designation via production `raft/driver.rs` while `old_leader` is partitioned!
        let _ = step_checked(1_200, &exec, &mut nodes, &mut oracle, &mut |ns| {
            ns.iter().any(|(&id, n)| {
                id != old_leader
                    && !n.crashed
                    && n.plane.as_ref().is_some_and(|p| {
                        p.is_leader()
                            && p.applied().designation.is_some_and(|d| {
                                d.epoch.get() > old_epoch && d.node_id != old_leader
                            })
                    })
            })
        })?;

        // Check if a new leader took over on the majority side.
        let new_leader = nodes
            .iter()
            .find(|(id, n)| {
                **id != old_leader && !n.crashed && n.plane.as_ref().is_some_and(|p| p.is_leader())
            })
            .map(|(&id, _)| id);

        if let Some(new_leader_id) = new_leader {
            register_members_on_primary(new_leader_id, &mut nodes, &exec);
            let new_des = nodes[&new_leader_id]
                .plane
                .as_ref()
                .and_then(|p| p.applied().designation);
            if let Some(des) = new_des {
                oracle
                    .designations
                    .entry(des.epoch.get())
                    .or_insert_with(|| DesignationRecord {
                        designee: des.node_id,
                        anchor_epoch: des.anchor.leadership_epoch,
                        anchor_sequence: des.anchor.transaction_sequence,
                        accepted_loss: des.accepted_loss,
                        reports_used: BTreeMap::new(),
                    });
                // Record new leader admitting a write at its real-time window.
                let t0 = exec.global_nanos();
                let new_admits = {
                    let nl = nodes.get(&new_leader_id).expect("new leader");
                    with_node_scope(&nl.scope, || {
                        nl.admission.as_ref().is_some_and(|a| a.admit().is_ok())
                    })
                };
                let t1 = exec.global_nanos();
                if new_admits {
                    oracle.record_admission(new_leader_id, des.epoch.get(), t0, t1);
                }

                // Simultaneously probe `old_leader`'s `ControlAdmission::admit()`!
                // If the `bypass_vote_epoch_admission` negative control is armed (or
                // lease fencing is broken), `old_leader` admits overlapping with
                // `new_leader_id` in simulated real time -> caught by `OneWriterPerEpoch`!
                let old_t0 = t0;
                let old_admits = {
                    let ol = nodes.get(&old_leader).expect("old leader");
                    with_node_scope(&ol.scope, || {
                        ol.admission.as_ref().is_some_and(|a| a.admit().is_ok())
                    })
                };
                if old_admits {
                    oracle.record_admission(old_leader, old_epoch, old_t0, t1);
                }
            }
            check_step(&exec, &mut nodes, &mut oracle)?;

            // --- Stale Designee View Check (`3bc494e31`) ---
            // `new_leader_id` holds a genuine `Fork` designation at `des_epoch`
            // (so `tenure_anchor` is `Some` and `registered_at(des_epoch)` is
            // true). Crash `new_leader_id`, persist a higher-term vote into its
            // real `RedbControlStore` (exact crash-matrix state of a restarted
            // deposed `Fork` designee that voted in `higher_term` and knows no
            // leader in `higher_term` yet), isolate it, restart it, and step!
            // With `3bc494e31` present, `designation_view_current()` is false
            // -> `fork_designee_readiness()` returns `Err(())`. With `3bc494e31`
            // reverted, it returns `Ok(Some(des_epoch))` older than its durable
            // vote term -> `OneWriterPerEpoch` fires!
            if let Some(des) = new_des.filter(|d| d.node_id == new_leader_id) {
                let des_epoch = des.epoch.get();
                let higher_term = nodes[&new_leader_id]
                    .durable_obs
                    .control_vote_term
                    .max(des_epoch)
                    .saturating_add(2);
                net.isolate_node(new_leader_id, &all_ids);
                {
                    let nl = nodes.get_mut(&new_leader_id).expect("new leader");
                    nl.crashed = true;
                    net.unregister_peer(new_leader_id, &nl.endpoint);
                    with_node_scope(&nl.scope, || {
                        nl._graph_binding = None;
                    });
                    nl.plane = None;
                    nl.cells = None;
                    nl.admission = None;
                    nl.ports = None;
                    exec.crash_node(new_leader_id.get());
                    nl.control_disk.crash();
                    nl.control_disk.recover_after_crash();
                    nl.data_disk.crash();
                    nl.data_disk.recover_after_crash();
                    let cs = open_sim_control_store(&nl.control_disk).expect("open cs");
                    let _ = cs.save_vote(&riffdb_storage_api::control_store::ControlVoteV1 {
                        term: higher_term,
                        node_id: old_leader,
                        committed: false,
                    });
                    drop(cs);
                    exec.fold_event(TAG_CRASH, new_leader_id.get(), higher_term);
                }
                start_node(new_leader_id, &mut nodes, &exec, &net, &mut oracle)?;
                with_node_scope(&nodes[&new_leader_id].scope, || {
                    set_registered_epoch(des_epoch);
                });
                exec.fold_event(TAG_RESTART, new_leader_id.get(), higher_term);
                let _ = step_checked(60, &exec, &mut nodes, &mut oracle, &mut |_| false)?;
            }
        }
    }

    // --- 3D. Crash & restart a random non-leader voter (SIM-002 boundary crash) ---
    let victim_idx = usize::try_from(exec.next_below(num_voters as u64)).unwrap_or(0);
    let victim_id = all_ids[victim_idx];
    {
        let victim = nodes.get_mut(&victim_id).expect("victim");
        victim.crashed = true;
        net.unregister_peer(victim_id, &victim.endpoint);
        with_node_scope(&victim.scope, || {
            victim._graph_binding = None;
        });
        victim.plane = None;
        victim.cells = None;
        victim.admission = None;
        victim.ports = None;
        exec.crash_node(victim_id.get());
        victim.control_disk.crash();
        victim.control_disk.recover_after_crash();
        victim.data_disk.crash();
        victim.data_disk.recover_after_crash();
        exec.fold_event(TAG_CRASH, victim_id.get(), 0);
    }
    let _ = step_checked(80, &exec, &mut nodes, &mut oracle, &mut |_| false)?;
    start_node(victim_id, &mut nodes, &exec, &net, &mut oracle)?;

    // --- 3E. Pending-bootstrap-manifest `Fork` crossing (`b8add1e54`, `Liveness`) ---
    // Exercises production `daemon_follower::try_cross_fork_anchor` + reopen!
    let run_crossing = options.force_pending_manifest_crossing || seed.is_multiple_of(8);
    if run_crossing {
        let crossing_res: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
        let crossing_out = Arc::clone(&crossing_res);
        let (_h, aborted, finished) = riffdb_commit::seam_ports::SeamAbortHandle::new();
        exec.spawn_for_node(
            0,
            Box::pin(async move {
                let res = exercise_pending_manifest_fork_crossing(seed).await;
                *crossing_out.lock().unwrap_or_else(PoisonError::into_inner) = Some(res);
            }),
            aborted,
            finished,
        );
        let _ = step_checked(256, &exec, &mut nodes, &mut oracle, &mut |_| {
            crossing_res
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
        })?;
        if let Some(Err(reason)) = crossing_res
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            oracle.liveness_violation = Some(format!(
                "follower quarantined after Fork crossing with pending bootstrap manifest: {reason}"
            ));
            check_step(&exec, &mut nodes, &mut oracle)?;
        }
    }

    // =========================================================================
    // PHASE 4: Heal All Faults & Verify Bounded Liveness Convergence (Decision 4).
    // =========================================================================
    exec.fold_event(TAG_PHASE, 4, 0);
    net.heal_all();
    // Restart any crashed nodes so all voters are connected and fault-free.
    let crashed_ids: Vec<ControlNodeIdV1> = nodes
        .iter()
        .filter(|(_, n)| n.crashed)
        .map(|(&id, _)| id)
        .collect();
    for cid in crashed_ids {
        start_node(cid, &mut nodes, &exec, &net, &mut oracle)?;
    }

    // L = 2 * max_election + data_lease + designation_round
    // With lease_duration = max_election = 160ms, L = 2*160 + 160 + 320 = 800ms
    // (we allow a generous 2000ms simulated window for full Raft catch-up after
    // partition + crash recovery, verifying strict bounded convergence).
    let heal_start_ns = exec.global_nanos();
    let liveness_bound_ns: u64 = 2_000_000_000;
    let converged = step_checked(3_000, &exec, &mut nodes, &mut oracle, &mut |ns| {
        if exec.global_nanos().saturating_sub(heal_start_ns) > liveness_bound_ns {
            return true;
        }
        ns.values().any(|n| {
            !n.crashed
                && n.plane.as_ref().is_some_and(|p| {
                    let vote_ep = n.cells.as_ref().and_then(|c| c.vote.epoch());
                    p.is_leader()
                        && p.applied()
                            .designation
                            .is_some_and(|d| vote_ep.is_none_or(|ve| d.epoch >= ve))
                })
        })
    })?;

    let final_leader = find_leader(&nodes);
    let final_has_designation = final_leader.is_some_and(|lid| {
        nodes[&lid]
            .plane
            .as_ref()
            .is_some_and(|p| p.applied().designation.is_some())
    });
    let elapsed_ns = exec.global_nanos().saturating_sub(heal_start_ns);
    if !converged || !final_has_designation || elapsed_ns > liveness_bound_ns {
        let diag: Vec<String> = nodes
            .iter()
            .map(|(&id, n)| {
                let p = n.plane.as_ref();
                let is_leader = p.is_some_and(|p| p.is_leader());
                let des = p.and_then(|p| p.applied().designation).map(|d| (d.node_id.get() % 10, d.epoch.get()));
                let rb = p.is_some_and(|p| p.rollback_watch().borrow().is_some());
                let snap = read_durable_control_snapshot(&n.control_disk);
                let vote = snap.as_ref().and_then(|s| s.vote).map(|v| (v.term, v.node_id.get() % 10, v.committed));
                let m_leader = p.and_then(|p| p.membership().ok()).and_then(|m| m.leader()).map(|l| l.get() % 10);
                let attempt = p.and_then(|p| *p.designation_attempts().borrow());
                let cs_counters = n.control_disk.counters();
                format!(
                    "n{}(v={},crash={},q={},lead={},m_lead={:?},vote={:?},des={:?},att={:?},rb={},cs_err={})",
                    id.get() % 10,
                    n.is_voter,
                    n.crashed,
                    n.durable_obs.quarantined,
                    is_leader,
                    m_leader,
                    vote,
                    des,
                    attempt,
                    rb,
                    cs_counters.transient_errors
                )
            })
            .collect();
        return Err(oracle.violation(
            InvariantKind::Liveness,
            exec.steps(),
            exec.trace_digest(),
            format!(
                "cluster failed to converge and designate within bound (elapsed={}ms, leader={:?}, has_des={}, nodes=[{}])",
                elapsed_ns / 1_000_000,
                final_leader.map(|l| l.get()),
                final_has_designation,
                diag.join(", "),
            ),
        ));
    }

    // Confirm the converged primary (or designated primary) steps to its
    // designated epoch and commits a write!
    let final_designee = final_leader.and_then(|lid| {
        nodes[&lid]
            .plane
            .as_ref()
            .and_then(|p| p.applied().designation.map(|d| d.node_id))
    });
    if let Some(writer_id) = final_designee.or(final_leader) {
        register_members_on_primary(writer_id, &mut nodes, &exec);
        let commit_res = {
            let writer = nodes.get(&writer_id).expect("final writer");
            with_node_scope(&writer.scope, || {
                let p = writer
                    .ports
                    .as_ref()
                    .expect("ports")
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                commit_sim_command(&p, write_ordinal)
            })
        };
        if let Err(err) = commit_res {
            return Err(oracle.violation(
                InvariantKind::Liveness,
                exec.steps(),
                exec.trace_digest(),
                format!(
                    "converged primary {} failed to commit a write: {err:?}",
                    writer_id.get()
                ),
            ));
        }
    }
    check_step(&exec, &mut nodes, &mut oracle)?;

    // Cleanly tear down all bindings inside their node scopes and drop tasks.
    for node in nodes.values_mut() {
        with_node_scope(&node.scope, || {
            node._graph_binding = None;
        });
    }
    for &nid in &all_ids {
        exec.crash_node(nid.get());
    }

    Ok(RunSummary {
        seed,
        trace_format_version: TRACE_FORMAT_VERSION,
        trace_digest: exec.trace_digest(),
        steps: exec.steps(),
        global_ms: exec.global_nanos() / 1_000_000,
    })
}
