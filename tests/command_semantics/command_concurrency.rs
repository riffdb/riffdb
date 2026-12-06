#![forbid(unsafe_code)]

//! Real-redb command serialization and idempotency evidence.

mod checkpoint_pipeline;
#[path = "indexed_selection.rs"]
mod indexed_selection;
mod support;
#[path = "write_evidence.rs"]
mod write_evidence;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use riffdb_commit::{
    ApplicationCommitNotificationSink, CommandExecutionAdmissionError, CommandExecutionResult,
    CommitCallTerminal, CommitTelemetry, CommitTelemetryEvent, CommittedOutcomeDisposition,
    CoordinatorLifecycleState,
};
use riffdb_conflict::{
    CancellationToken, ConflictManager, ConflictManagerConfig, ShardedConflictManager,
};
use riffdb_contract_compiler::{CompilerDiagnosticCode, compile_contract_source};
use riffdb_storage_api::AuthoritativePointReader;
use riffdb_storage_api::{ApplicationCommandTransactionPort, EmptyCommandBatch};
use riffdb_storage_redb::{RedbTestController, RedbTestOperation, RedbTestPhase};
use riffdb_types::{
    AggregateTypeId, CommitSequence, ConflictKey, ConflictKeyBuilder, ExecutionFailureCode,
};

use support::{
    BudgetDatabase, BulkRowsDatabase, CountingProvenanceSource,
    FailingApplicationCommitNotifications, FixedAdmissionClock, FrameworkProfileDatabase,
    IncrementingProvenanceSource, PanickingApplicationCommitNotifications,
    RecordingApplicationCommitNotifications, SINGLETON_ITEM_COUNT, UniqueUserDatabase,
    command_timestamp, runtime, start_coordinator_with_notifications,
    start_group_coordinator_with_commit_telemetry, start_group_coordinator_with_notifications,
    start_sync_coordinator_with_notifications,
};

const CROSS_AGGREGATE_WITH_DYNAMIC_CONFLICT: &str = r"
contract DynamicUnion version 1 {
  entity Product {
    key (tenant_id: uuid, product_id: uuid)
    field stock: u64
    delete_policy no_inbound
  }
  entity Order {
    key (tenant_id: uuid, order_id: uuid)
    delete_policy no_inbound
  }
  aggregate ProductData {
    root Product
    partition_by tenant_id
    conflict_key (tenant_id, stock)
  }
  aggregate OrderData {
    root Order
    partition_by tenant_id
    conflict_key (tenant_id, order_id)
  }
  command Checkout {
    input request_id: uuid
    input tenant_id: uuid
    input product_id: uuid
    input order_id: uuid
    idempotency_key request_id
    mutate Product(tenant_id, product_id) as product else ProductMissing {}
    create Order(tenant_id, order_id) as order else OrderExists {}
    set product.stock = product.stock + 0
    return CheckoutCompleted {}
  }
}
";

// req: PERF-005
#[test]
fn a_cross_aggregate_union_with_a_state_derived_conflict_key_is_rejected() {
    let error = compile_contract_source(CROSS_AGGREGATE_WITH_DYNAMIC_CONFLICT)
        .expect_err("every conflict key in the cross-aggregate union must be input-computable");
    let diagnostics = match error {
        riffdb_contract_compiler::CompilationError::Semantic(diagnostics) => diagnostics,
        other => panic!("expected a semantic rejection, got {other:?}"),
    };
    assert!(
        diagnostics.as_slice().iter().any(|diagnostic| {
            diagnostic.code() == CompilerDiagnosticCode::ConflictNotInputComputable
        }),
        "a state-derived member of the union must raise RDB-C016"
    );
}

// req: PERF-005
#[test]
fn disjoint_cross_aggregate_union_conflicts_do_not_serialize() {
    fn key(aggregate: u32, value: u64) -> ConflictKey {
        let mut builder =
            ConflictKeyBuilder::new(AggregateTypeId::new(aggregate).expect("nonzero aggregate"));
        builder.push_u64(value).expect("bounded component");
        builder.finish().expect("conflict key")
    }

    let manager =
        ShardedConflictManager::new(ConflictManagerConfig::default()).expect("conflict manager");
    let runtime = runtime();
    let deadline = || {
        Instant::now()
            .checked_add(Duration::from_secs(30))
            .expect("future deadline")
    };
    let first = runtime
        .block_on(manager.acquire_mut(
            vec![key(1, 11), key(2, 12)],
            deadline(),
            CancellationToken::new(),
        ))
        .expect("first cross-aggregate union acquires");

    let mut second = manager.acquire_mut(
        vec![key(1, 21), key(2, 22)],
        deadline(),
        CancellationToken::new(),
    );
    let mut context = Context::from_waker(Waker::noop());
    let second = match second.as_mut().poll(&mut context) {
        Poll::Ready(Ok(lease)) => lease,
        Poll::Ready(Err(error)) => panic!("disjoint union was refused: {error}"),
        Poll::Pending => panic!("disjoint cross-aggregate unions must not serialize"),
    };
    assert_eq!(first.key_count(), 2);
    assert_eq!(second.key_count(), 2);

    // The control intersects both held unions. It must remain blocked after
    // only one lease drops, proving the ready result above came from key
    // disjointness rather than from incomplete capability retention.
    let mut intersecting = manager.acquire_mut(
        vec![key(1, 11), key(2, 22)],
        deadline(),
        CancellationToken::new(),
    );
    assert!(matches!(
        intersecting.as_mut().poll(&mut context),
        Poll::Pending
    ));
    drop(first);
    assert!(matches!(
        intersecting.as_mut().poll(&mut context),
        Poll::Pending
    ));
    drop(second);
    runtime
        .block_on(intersecting)
        .expect("dropping both intersected unions releases the control")
        .release();
}

#[test]
// req: BLK-066, BLK-069
fn thousand_element_command_plus_root_commits_and_replays_atomically_through_redb() {
    let database = BulkRowsDatabase::create("high-cardinality-atomic");
    let ports = database.open();
    let seed = database.prepare_shared_initialized_put(&ports, &[[0x41; 16]], 0x42, 0x52, 0x62);
    let row_ids = (1_u64..=1_000)
        .map(|ordinal| {
            let mut id = [0_u8; 16];
            id[8..].copy_from_slice(&ordinal.to_be_bytes());
            id
        })
        .collect::<Vec<_>>();
    let first = database.prepare_many_rows(&ports, &row_ids, 0x43, 0x53, 0x63);
    let replay = database.prepare_many_rows(&ports, &row_ids, 0x43, 0x53, 0x64);
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x73)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();

    let (seed, first, replay) = runtime().block_on(async {
        let seed = executor
            .reserve_capacity()
            .await
            .expect("reserve summary seed")
            .submit(seed)
            .expect("submit summary seed")
            .completion()
            .await
            .expect("complete summary seed");
        let first = executor
            .reserve_capacity()
            .await
            .expect("reserve high-cardinality command")
            .submit(first)
            .expect("submit high-cardinality command")
            .completion()
            .await
            .expect("complete high-cardinality command");
        let replay = executor
            .reserve_capacity()
            .await
            .expect("reserve high-cardinality replay")
            .submit(replay)
            .expect("submit high-cardinality replay")
            .completion()
            .await
            .expect("complete high-cardinality replay");
        (seed, first, replay)
    });

    assert!(matches!(seed, CommandExecutionResult::Committed(_)));
    let CommandExecutionResult::Committed(first) = first else {
        panic!("high-cardinality command must commit");
    };
    let CommandExecutionResult::Committed(replay) = replay else {
        panic!("high-cardinality replay must resolve");
    };
    assert_eq!(
        first.disposition(),
        CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(replay.disposition(), CommittedOutcomeDisposition::Replay);
    assert_eq!(first.stored_outcome(), replay.stored_outcome());
    assert_eq!(
        first.stored_outcome().commit_sequence(),
        CommitSequence::new(2).unwrap()
    );

    drop(executor);
    coordinator
        .shutdown()
        .expect("drain high-cardinality coordinator");
    let reopened = database.open();
    database.assert_many_rows_present(&reopened, &row_ids);
    database.assert_commit_graph(&reopened, first.stored_outcome(), 0);
}

/// ADR-0177 decision 2 counts the 256 conflict-key ceiling after canonical
/// deduplication. `PutSingletonItems` declares 301 conflict derivations, one
/// per mutating binding, that all derive the SharedItems key `(tenant_id)`:
/// it compiles, declares one key per mutation instance at runtime, acquires
/// that one key, and commits every row atomically and idempotently.
// req: BLK-026
#[test]
fn many_duplicate_conflict_derivations_commit_as_one_key_through_redb() {
    let database = BulkRowsDatabase::create("duplicate-conflict-keys");
    let item_ids = (1_u64..=SINGLETON_ITEM_COUNT as u64)
        .map(|ordinal| {
            let mut id = [0_u8; 16];
            id[0] = 0x5a;
            id[8..].copy_from_slice(&ordinal.to_be_bytes());
            id
        })
        .collect::<Vec<_>>();
    assert_eq!(
        database.singleton_declared_conflict_keys(&item_ids),
        (SINGLETON_ITEM_COUNT + 1, 1)
    );
    let ports = database.open();
    let first = database.prepare_singleton_items(&ports, &item_ids, 0x45, 0x55, 0x65);
    let replay = database.prepare_singleton_items(&ports, &item_ids, 0x45, 0x55, 0x66);
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x75)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    let (first, replay) = runtime().block_on(async {
        let first = executor
            .reserve_capacity()
            .await
            .expect("reserve duplicate-key command")
            .submit(first)
            .expect("submit duplicate-key command")
            .completion()
            .await
            .expect("complete duplicate-key command");
        let replay = executor
            .reserve_capacity()
            .await
            .expect("reserve duplicate-key replay")
            .submit(replay)
            .expect("submit duplicate-key replay")
            .completion()
            .await
            .expect("complete duplicate-key replay");
        (first, replay)
    });
    let CommandExecutionResult::Committed(first) = first else {
        panic!("duplicate-key command must commit");
    };
    let CommandExecutionResult::Committed(replay) = replay else {
        panic!("duplicate-key replay must resolve");
    };
    assert_eq!(
        first.disposition(),
        CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(replay.disposition(), CommittedOutcomeDisposition::Replay);
    assert_eq!(first.stored_outcome(), replay.stored_outcome());
    assert_eq!(first.stored_outcome().conflict_hashes().len(), 1);
    drop(executor);
    coordinator
        .shutdown()
        .expect("drain duplicate-key coordinator");
    let reopened = database.open();
    database.assert_singleton_items_present(&reopened, &item_ids);
}

/// A top-level binding's unique-key derivation can read the collection
/// element: `RelabelUser` mutates one user outside the loop and overwrites its
/// unique email from each tag. The derivation is evaluated per element, so
/// the command commits and locks every element's unique email key, not only
/// the keys of bindings inside the loop (ADR-0177 decision 2).
// req: BLK-026
#[test]
fn an_outer_unique_field_written_in_the_loop_locks_every_elements_unique_key() {
    let database = UniqueUserDatabase::create("relabel-outer-unique");
    let ports = database.open();
    let user = [0x46; 16];
    let setup = [
        database.prepare_organization(&ports),
        database.prepare(
            &ports,
            user,
            "original@example.test",
            "create-relabel-user",
            0x66,
            0x58,
        ),
    ];
    let relabel = database.prepare_relabel(
        &ports,
        user,
        &[([0x47; 16], "first-tag"), ([0x48; 16], "second-tag")],
        "relabel-user",
        0x67,
        0x59,
    );
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x76)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    let relabeled = runtime().block_on(async {
        for preparation in setup {
            let result = executor
                .reserve_capacity()
                .await
                .expect("reserve relabel setup")
                .submit(preparation)
                .expect("submit relabel setup")
                .completion()
                .await
                .expect("complete relabel setup");
            assert!(matches!(result, CommandExecutionResult::Committed(_)));
        }
        executor
            .reserve_capacity()
            .await
            .expect("reserve relabel")
            .submit(relabel)
            .expect("submit relabel")
            .completion()
            .await
            .expect("complete relabel")
    });
    let CommandExecutionResult::Committed(relabeled) = relabeled else {
        panic!("relabel with an element-dependent outer unique key must commit");
    };
    let locked = relabeled.stored_outcome().conflict_hashes();
    for email in ["first-tag", "second-tag"] {
        assert!(
            locked.contains(&database.relabel_unique_email_conflict_hash(email)),
            "the element's unique email key {email} is locked"
        );
    }
    // The aggregate key plus one unique email key per element.
    assert_eq!(locked.len(), 3);
    drop(executor);
    coordinator.shutdown().expect("drain relabel coordinator");
    let reopened = database.open();
    database.assert_user_email(&reopened, user, "second-tag");
}

/// Uniqueness is judged on the row the command commits, not on each value
/// the loop writes on the way: `RelabelUser` writes an email another user
/// holds at an intermediate element and a free email last, and commits with
/// the free email while the other user keeps theirs.
// req: BLK-026
#[test]
fn an_intermediate_outer_unique_value_held_elsewhere_does_not_refuse_the_final_free_value() {
    let database = UniqueUserDatabase::create("relabel-intermediate-unique");
    let ports = database.open();
    let holder = [0x49; 16];
    let user = [0x4a; 16];
    let setup = [
        database.prepare_organization(&ports),
        database.prepare(
            &ports,
            holder,
            "taken@example.test",
            "create-email-holder",
            0x68,
            0x5a,
        ),
        database.prepare(
            &ports,
            user,
            "original@example.test",
            "create-relabeled-user",
            0x69,
            0x5b,
        ),
    ];
    let relabel = database.prepare_relabel(
        &ports,
        user,
        &[
            ([0x4b; 16], "taken@example.test"),
            ([0x4c; 16], "free@example.test"),
        ],
        "relabel-through-taken",
        0x6a,
        0x5c,
    );
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x77)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    let relabeled = runtime().block_on(async {
        for preparation in setup {
            let result = executor
                .reserve_capacity()
                .await
                .expect("reserve intermediate setup")
                .submit(preparation)
                .expect("submit intermediate setup")
                .completion()
                .await
                .expect("complete intermediate setup");
            assert!(matches!(result, CommandExecutionResult::Committed(_)));
        }
        executor
            .reserve_capacity()
            .await
            .expect("reserve intermediate relabel")
            .submit(relabel)
            .expect("submit intermediate relabel")
            .completion()
            .await
            .expect("complete intermediate relabel")
    });
    match relabeled {
        CommandExecutionResult::Committed(_) => {}
        CommandExecutionResult::ExecutionFailed(failure) => panic!(
            "an intermediate unique value refused the final free value: {:?}",
            failure.code()
        ),
        _ => panic!("intermediate relabel neither committed nor failed"),
    }
    drop(executor);
    coordinator
        .shutdown()
        .expect("drain intermediate relabel coordinator");
    let reopened = database.open();
    database.assert_user_email(&reopened, user, "free@example.test");
    database.assert_user_email(&reopened, holder, "taken@example.test");
}

/// The negative control: `RelabelUser` writes a free email at an
/// intermediate element and one another user holds last. The final value is
/// taken, so the command answers `UniqueConflict` and persists nothing; the
/// unique index stays intact, refusing the taken email to a new user and
/// granting the intermediate free one.
// req: BLK-026
#[test]
fn a_final_outer_unique_value_held_elsewhere_is_a_unique_conflict_and_keeps_the_index() {
    let database = UniqueUserDatabase::create("relabel-final-unique");
    let ports = database.open();
    let holder = [0x4d; 16];
    let user = [0x4e; 16];
    let setup = [
        database.prepare_organization(&ports),
        database.prepare(
            &ports,
            holder,
            "taken@example.test",
            "create-final-holder",
            0x6b,
            0x5d,
        ),
        database.prepare(
            &ports,
            user,
            "original@example.test",
            "create-final-relabeled",
            0x6c,
            0x5e,
        ),
    ];
    let relabel = database.prepare_relabel(
        &ports,
        user,
        &[
            ([0x4f; 16], "free@example.test"),
            ([0x50; 16], "taken@example.test"),
        ],
        "relabel-onto-taken",
        0x6d,
        0x5f,
    );
    let taken = database.prepare(
        &ports,
        [0x51; 16],
        "taken@example.test",
        "create-taken-after",
        0x6e,
        0x60,
    );
    let free = database.prepare(
        &ports,
        [0x52; 16],
        "free@example.test",
        "create-free-after",
        0x6f,
        0x61,
    );
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x78)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    let results = runtime().block_on(async {
        for preparation in setup {
            let result = executor
                .reserve_capacity()
                .await
                .expect("reserve final setup")
                .submit(preparation)
                .expect("submit final setup")
                .completion()
                .await
                .expect("complete final setup");
            assert!(matches!(result, CommandExecutionResult::Committed(_)));
        }
        let mut results = Vec::new();
        for preparation in [relabel, taken, free] {
            results.push(
                executor
                    .reserve_capacity()
                    .await
                    .expect("reserve final command")
                    .submit(preparation)
                    .expect("submit final command")
                    .completion()
                    .await
                    .expect("complete final command"),
            );
        }
        results
    });
    let [relabeled, taken, free] = <[_; 3]>::try_from(results).expect("three results");
    let CommandExecutionResult::ExecutionFailed(relabeled) = relabeled else {
        panic!("a taken final unique value must be a deterministic failure");
    };
    assert_eq!(relabeled.code(), ExecutionFailureCode::UniqueConflict);
    let CommandExecutionResult::ExecutionFailed(taken) = taken else {
        panic!("the index must still refuse the taken email");
    };
    assert_eq!(taken.code(), ExecutionFailureCode::UniqueConflict);
    assert!(
        matches!(free, CommandExecutionResult::Committed(_)),
        "the intermediate free email was never claimed"
    );
    drop(executor);
    coordinator
        .shutdown()
        .expect("drain final relabel coordinator");
    let reopened = database.open();
    database.assert_user_email(&reopened, user, "original@example.test");
    database.assert_user_email(&reopened, holder, "taken@example.test");
    database.assert_user_email(&reopened, [0x52; 16], "free@example.test");
}

#[test]
fn initialized_transition_revalidates_absent_and_present_races_without_stale_conversion() {
    let database = BulkRowsDatabase::create("initialized-transition-races");
    let ports = database.open();
    let row = [0x40; 16];
    let first = database.prepare_initialized_put(&ports, &[row], 0x41, 0x51, 0x61);
    let second = database.prepare_initialized_put(&ports, &[row], 0x42, 0x52, 0x62);
    let third = database.prepare_initialized_put(&ports, &[row], 0x43, 0x53, 0x63);
    let fourth = database.prepare_initialized_put(&ports, &[row], 0x44, 0x54, 0x64);
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x71)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let outcomes = runtime().block_on(async {
        let first = executor
            .reserve_capacity()
            .await
            .expect("reserve first absent transition")
            .submit(first)
            .expect("submit first absent transition");
        let second = executor
            .reserve_capacity()
            .await
            .expect("reserve second absent transition")
            .submit(second)
            .expect("submit second absent transition");
        let first = first.completion().await.expect("first absent completion");
        let second = second.completion().await.expect("second absent completion");

        let third = executor
            .reserve_capacity()
            .await
            .expect("reserve first present transition")
            .submit(third)
            .expect("submit first present transition");
        let fourth = executor
            .reserve_capacity()
            .await
            .expect("reserve second present transition")
            .submit(fourth)
            .expect("submit second present transition");
        let third = third.completion().await.expect("first present completion");
        let fourth = fourth
            .completion()
            .await
            .expect("second present completion");
        [first, second, third, fourth]
    });
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CommandExecutionResult::Committed(_)))
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence"),
            CommitSequence::new(3).expect("third sequence"),
            CommitSequence::new(4).expect("fourth sequence"),
        ]
    );

    drop(executor);
    coordinator
        .shutdown()
        .expect("drain initialized-transition coordinator");
    let reopened = database.open();
    database.assert_row_versions(
        &reopened,
        &[row],
        riffdb_types::EntityVersion::new(4).expect("fourth version"),
    );
}

// req: LOG-001
#[test]
fn sealed_decision_apply_then_no_effect_persists_two_outcomes_and_one_entity_version() {
    let database = BulkRowsDatabase::create("sealed-decision-apply-no-effect");
    let ports = database.open();
    let rows = [[0x48; 16], [0x49; 16]];
    let apply = database.prepare_decision_put(&ports, &rows, 0x4a, 0x5a, 0x6a);
    let no_effect = database.prepare_decision_put(&ports, &rows, 0x4b, 0x5b, 0x6b);
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x72)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let outcomes = runtime().block_on(async {
        let apply = executor
            .reserve_capacity()
            .await
            .expect("reserve apply")
            .submit(apply)
            .expect("submit apply")
            .completion()
            .await
            .expect("complete apply");
        let no_effect = executor
            .reserve_capacity()
            .await
            .expect("reserve no effect")
            .submit(no_effect)
            .expect("submit no effect")
            .completion()
            .await
            .expect("complete no effect");
        [apply, no_effect]
    });
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CommandExecutionResult::Committed(_)))
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence"),
        ]
    );

    drop(executor);
    coordinator.shutdown().expect("drain decision coordinator");
    let reopened = database.open();
    for row in rows {
        let stored = reopened
            .read_entity(&database.row_target(row))
            .expect("read decision row")
            .expect("decision row exists");
        assert_eq!(
            stored.entity_version(),
            riffdb_types::EntityVersion::first()
        );
    }
}

#[test]
fn sealed_decision_mixed_apply_and_no_effect_persists_one_atomic_outcome() {
    let database = BulkRowsDatabase::create("sealed-decision-mixed-apply-no-effect");
    let ports = database.open();
    let existing = [0x4c; 16];
    let absent = [0x4d; 16];
    let seed =
        database.prepare_decision_put_with_values(&ports, &[existing], &[1], 0x4e, 0x5e, 0x6e);
    let mixed = database.prepare_decision_put_with_values(
        &ports,
        &[existing, absent],
        &[2, 0],
        0x4f,
        0x5f,
        0x6f,
    );
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x73)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let outcomes = runtime().block_on(async {
        let seed = executor
            .reserve_capacity()
            .await
            .expect("reserve seed")
            .submit(seed)
            .expect("submit seed")
            .completion()
            .await
            .expect("complete seed");
        let mixed = executor
            .reserve_capacity()
            .await
            .expect("reserve mixed")
            .submit(mixed)
            .expect("submit mixed")
            .completion()
            .await
            .expect("complete mixed");
        [seed, mixed]
    });
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CommandExecutionResult::Committed(_)))
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence"),
        ]
    );

    drop(executor);
    coordinator.shutdown().expect("drain decision coordinator");
    let reopened = database.open();
    let stored = reopened
        .read_entity(&database.row_target(existing))
        .expect("read applied row")
        .expect("applied row exists");
    assert_eq!(
        stored.entity_version(),
        riffdb_types::EntityVersion::new(2).expect("second version")
    );
    assert!(
        reopened
            .read_entity(&database.row_target(absent))
            .expect("read ignored row")
            .is_none(),
        "no-effect on an absent initialized binding must not create a row"
    );
}

#[test]
fn sealed_decision_rejection_discards_every_earlier_bulk_effect() {
    let database = BulkRowsDatabase::create("sealed-decision-whole-command-rejection");
    let ports = database.open();
    let rejected_row = [0x4c; 16];
    let provisional_row = [0x4d; 16];
    let seed =
        database.prepare_decision_put_with_values(&ports, &[rejected_row], &[-1], 0x4e, 0x5e, 0x6e);
    let reject = database.prepare_decision_put_with_values(
        &ports,
        &[provisional_row, rejected_row],
        &[7, 2],
        0x4f,
        0x5f,
        0x6f,
    );
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x73)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let outcomes = runtime().block_on(async {
        let seed = executor
            .reserve_capacity()
            .await
            .expect("reserve negative seed")
            .submit(seed)
            .expect("submit negative seed")
            .completion()
            .await
            .expect("complete negative seed");
        let reject = executor
            .reserve_capacity()
            .await
            .expect("reserve rejecting bulk command")
            .submit(reject)
            .expect("submit rejecting bulk command")
            .completion()
            .await
            .expect("complete typed rejection");
        [seed, reject]
    });
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CommandExecutionResult::Committed(_)))
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("rejection sequence"),
        ]
    );

    drop(executor);
    coordinator.shutdown().expect("drain decision coordinator");
    let reopened = database.open();
    assert!(
        reopened
            .read_entity(&database.row_target(provisional_row))
            .expect("read provisional row")
            .is_none(),
        "an earlier apply arm must not survive a later element rejection"
    );
    let rejected = reopened
        .read_entity(&database.row_target(rejected_row))
        .expect("read rejected row")
        .expect("negative seed remains");
    assert_eq!(
        rejected.entity_version(),
        riffdb_types::EntityVersion::first()
    );
}

#[test]
fn shared_initialized_root_and_local_transitions_commit_and_replay_as_one_graph() {
    let database = BulkRowsDatabase::create("shared-initialized-root");
    let ports = database.open();
    let item_ids = [[0x45; 16], [0x46; 16]];
    let first = database.prepare_shared_initialized_put(&ports, &item_ids, 0x47, 0x57, 0x67);
    let replay = database.prepare_shared_initialized_put(&ports, &item_ids, 0x47, 0x57, 0x68);
    let replace = database.prepare_shared_initialized_put(&ports, &item_ids, 0x48, 0x58, 0x69);
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x71)),
        notifications,
    );
    let executor = coordinator.command_executor();

    let (first, replay, replace) = runtime().block_on(async {
        let first = executor
            .reserve_capacity()
            .await
            .expect("reserve shared initialized transition")
            .submit(first)
            .expect("submit shared initialized transition")
            .completion()
            .await
            .expect("complete shared initialized transition");
        let replay = executor
            .reserve_capacity()
            .await
            .expect("reserve shared initialized replay")
            .submit(replay)
            .expect("submit shared initialized replay")
            .completion()
            .await
            .expect("complete shared initialized replay");
        let replace = executor
            .reserve_capacity()
            .await
            .expect("reserve shared initialized replacements")
            .submit(replace)
            .expect("submit shared initialized replacements")
            .completion()
            .await
            .expect("complete shared initialized replacements");
        (first, replay, replace)
    });
    let CommandExecutionResult::Committed(first) = first else {
        panic!("shared initialized transition must commit");
    };
    let CommandExecutionResult::Committed(replay) = replay else {
        panic!("shared initialized transition replay must resolve");
    };
    let CommandExecutionResult::Committed(replace) = replace else {
        panic!("shared initialized replacements must commit");
    };
    assert_eq!(
        first.disposition(),
        CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(replay.disposition(), CommittedOutcomeDisposition::Replay);
    assert_eq!(
        replace.disposition(),
        CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(first.stored_outcome(), replay.stored_outcome());

    drop(executor);
    coordinator
        .shutdown()
        .expect("drain shared initialized coordinator");
    let reopened = database.open();
    database.assert_shared_initialized_versions(
        &reopened,
        &item_ids,
        riffdb_types::EntityVersion::new(2).expect("second shared initialized version"),
    );
}

#[test]
fn unary_delete_race_commits_one_preimage_and_replays_after_reopen() {
    let database = BulkRowsDatabase::create("unary-delete-race");
    let ports = database.open();
    let row = [0x41; 16];
    let seed = database.prepare_put(&ports, &[row], 0x42, 0x52, 0x62);
    let first = database.prepare_consume_child(&ports, row, row, 0x43, 0x53, 0x63);
    let second = database.prepare_consume_child(&ports, row, row, 0x44, 0x54, 0x64);
    let replay = database.prepare_consume_child(&ports, row, row, 0x43, 0x53, 0x65);
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x71)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (winner, loser, replayed) = runtime().block_on(async {
        let seeded = executor
            .reserve_capacity()
            .await
            .expect("reserve seed")
            .submit(seed)
            .expect("submit seed")
            .completion()
            .await
            .expect("complete seed");
        assert!(matches!(seeded, CommandExecutionResult::Committed(_)));

        let first_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve first consume");
        let second_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve second consume");
        let first = first_permit.submit(first).expect("submit first consume");
        let second = second_permit.submit(second).expect("submit second consume");
        let winner = first.completion().await.expect("complete first consume");
        let loser = second.completion().await.expect("complete second consume");
        let replayed = executor
            .reserve_capacity()
            .await
            .expect("reserve replay")
            .submit(replay)
            .expect("submit replay")
            .completion()
            .await
            .expect("complete replay");
        (winner, loser, replayed)
    });

    assert_transition_outcome(
        &winner,
        database.outcome_id("ConsumeChild", "ChildConsumed"),
        CommittedOutcomeDisposition::FirstCommit,
        "winning consume",
    );
    assert_transition_outcome(
        &loser,
        database.outcome_id("ConsumeChild", "ChildMissing"),
        CommittedOutcomeDisposition::FirstCommit,
        "losing consume",
    );
    assert_transition_outcome(
        &replayed,
        database.outcome_id("ConsumeChild", "ChildConsumed"),
        CommittedOutcomeDisposition::Replay,
        "replayed consume",
    );

    drop(executor);
    coordinator
        .shutdown()
        .expect("drain unary-delete coordinator");
    let reopened = database.open();
    database.assert_child_present(&reopened, row, row, false);
    assert_eq!(notifications.sequences().len(), 3);
}

// req: TXN-001, TXN-042, ID-002
#[cfg(feature = "test-fixtures")]
#[test]
fn writer_private_cascade_orders_a_competing_child_delete() {
    let database = BulkRowsDatabase::create("parallel-cascade-child-delete");
    let ports = database.open();
    let row = [0xb1; 16];
    let seed = database.prepare_put(&ports, &[row], 0xb2, 0xc2, 0xd2);
    let cascade = database.prepare_delete(&ports, &[row], 0xb3, 0xc3, 0xd3);
    let child = database.prepare_consume_child(&ports, row, row, 0xb4, 0xc4, 0xd4);
    let retry = database.prepare_consume_child(&ports, row, row, 0xb4, 0xc4, 0xd5);
    let blocker = ports.begin_empty_batch().expect("hold writer admission");
    let (clock, first_admission) = FixedAdmissionClock::observed(command_timestamp());
    let coordinator = start_parallel_group_coordinator(
        ports,
        Arc::new(clock),
        Arc::new(IncrementingProvenanceSource::new(0xe1)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    runtime().block_on(async {
        let seed = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(seed)
            .unwrap();
        first_admission
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        let cascade = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(cascade)
            .unwrap();
        let child = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(child)
            .unwrap();
        blocker.rollback();
        assert_transition_outcome(
            &seed.completion().await.expect("seed completion"),
            database.outcome_id("PutRows", "Written"),
            CommittedOutcomeDisposition::FirstCommit,
            "seed",
        );
        assert_transition_outcome(
            &cascade.completion().await.expect("cascade completion"),
            database.outcome_id("DeleteRows", "Deleted"),
            CommittedOutcomeDisposition::FirstCommit,
            "cascade winner",
        );
        let missing = database.outcome_id("ConsumeChild", "ChildMissing");
        assert_transition_outcome(
            &child
                .completion()
                .await
                .expect("child completion after cascade"),
            missing,
            CommittedOutcomeDisposition::FirstCommit,
            "child observes ordered cascade",
        );
        let replayed = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(retry)
            .unwrap()
            .completion()
            .await
            .expect("child replay completion");
        assert_transition_outcome(
            &replayed,
            missing,
            CommittedOutcomeDisposition::Replay,
            "child refusal replay",
        );
    });
    drop(executor);
    coordinator.shutdown().expect("drain cascade coordinator");
    database.assert_rows_present(&database.open(), &[row], false);
}

#[test]
fn audited_standard_singleton_uses_one_unpublished_root_and_one_journal_tail() {
    let database = UniqueUserDatabase::create("audited-deferred-singleton");
    let controller = RedbTestController::observing();
    let ports = database.open_with_controller(controller.clone());
    let command =
        database.prepare_audited_organization_for(&ports, [0x86; 16], "audit-only", 0x86, 0x96);
    let admission_clock = Arc::new(FixedAdmissionClock::new(command_timestamp()));
    let provenance_source = Arc::new(IncrementingProvenanceSource::new(0xa6));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_group_coordinator_with_notifications(
        ports,
        admission_clock,
        provenance_source,
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let result = runtime().block_on(async {
        executor
            .reserve_capacity()
            .await
            .expect("reserve audited singleton")
            .submit(command)
            .expect("submit audited singleton")
            .completion()
            .await
            .expect("audited singleton completion")
    });
    assert!(matches!(result, CommandExecutionResult::Committed(_)));
    assert_eq!(notifications.sequences(), vec![CommitSequence::first()]);

    drop(executor);
    coordinator.shutdown().expect("drain grouped coordinator");
    let transitions = controller
        .events()
        .into_iter()
        .filter(|event| event.phase() == RedbTestPhase::BeforeEngineCommit)
        .filter(|event| event.operation() != RedbTestOperation::ValidatedPrefixCheckpoint)
        .map(|event| event.operation())
        .collect::<Vec<_>>();
    assert_eq!(
        transitions,
        vec![
            RedbTestOperation::DeferredCommandBatch,
            RedbTestOperation::CommandEpochTail,
        ],
        "a Standard audited singleton never opens the direct redb command path"
    );
}

// req: PERF-004
#[test]
fn audited_standard_group_uses_one_unpublished_root_and_one_immediate_tail() {
    let database = UniqueUserDatabase::create("audited-deferred-group");
    let controller = RedbTestController::observing();
    let ports = database.open_with_controller(controller.clone());
    let organization =
        database.prepare_organization_for(&ports, [0x83; 16], "audit-blocker", 0x83, 0x93);
    let first =
        database.prepare_audited_organization_for(&ports, [0x84; 16], "audit-first", 0x84, 0x94);
    let second =
        database.prepare_audited_organization_for(&ports, [0x85; 16], "audit-second", 0x85, 0x95);
    let blocker = ports.begin_empty_batch().expect("hold writer admission");
    let (admission_clock, first_admission) = FixedAdmissionClock::observed(command_timestamp());
    let admission_clock = Arc::new(admission_clock);
    let provenance_source = Arc::new(IncrementingProvenanceSource::new(0xa4));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_group_coordinator_with_notifications(
        ports,
        Arc::clone(&admission_clock),
        provenance_source,
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (first, second) = runtime().block_on(async {
        let organization = executor
            .reserve_capacity()
            .await
            .expect("reserve organization")
            .submit(organization)
            .expect("submit organization");
        first_admission
            .recv_timeout(Duration::from_secs(10))
            .expect("organization reached the explicit admission-clock hook");
        assert_eq!(admission_clock.calls(), 1);

        let first = executor
            .reserve_capacity()
            .await
            .expect("reserve first audited command")
            .submit(first)
            .expect("submit first audited command");
        let second = executor
            .reserve_capacity()
            .await
            .expect("reserve second audited command")
            .submit(second)
            .expect("submit second audited command");
        blocker.rollback();

        assert!(matches!(
            organization
                .completion()
                .await
                .expect("organization completion"),
            CommandExecutionResult::Committed(_)
        ));
        (
            first.completion().await.expect("first audited completion"),
            second
                .completion()
                .await
                .expect("second audited completion"),
        )
    });

    let CommandExecutionResult::Committed(first) = first else {
        panic!("first audited command commits");
    };
    let CommandExecutionResult::Committed(second) = second else {
        panic!("second audited command commits");
    };
    assert_ne!(
        first.stored_outcome().identity(),
        second.stored_outcome().identity()
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence"),
            CommitSequence::new(3).expect("third sequence"),
        ]
    );

    drop(executor);
    coordinator.shutdown().expect("drain grouped coordinator");
    let transitions = controller
        .events()
        .into_iter()
        .filter(|event| event.phase() == RedbTestPhase::BeforeEngineCommit)
        .filter(|event| event.operation() != RedbTestOperation::ValidatedPrefixCheckpoint)
        .map(|event| event.operation())
        .collect::<Vec<_>>();
    assert_eq!(
        transitions,
        vec![
            RedbTestOperation::DeferredCommandBatch,
            RedbTestOperation::CommandEpochTail,
            RedbTestOperation::DeferredCommandBatch,
            RedbTestOperation::CommandEpochTail,
        ],
        "each audited group uses one private root plus one durable tail"
    );
}

// req: OUT-002
#[test]
fn grouped_same_key_different_input_is_a_request_rejection() {
    let database = UniqueUserDatabase::create("grouped-idempotency-mismatch");
    let ports = database.open();
    let blocker_command =
        database.prepare_organization_for(&ports, [0x83; 16], "group-blocker", 0x83, 0x93);
    let first = database.prepare_organization_for(&ports, [0x84; 16], "group-key", 0x84, 0x94);
    let second = database.prepare_organization_for(&ports, [0x85; 16], "group-key", 0x84, 0x95);
    let survivor =
        database.prepare_organization_for(&ports, [0x86; 16], "group-survivor", 0x86, 0x96);
    let blocker = ports.begin_empty_batch().expect("hold writer admission");
    let (clock, admission_started) = FixedAdmissionClock::observed(command_timestamp());
    let provenance = Arc::new(IncrementingProvenanceSource::new(0xa5));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_group_coordinator_with_notifications(
        ports,
        Arc::new(clock),
        provenance,
        notifications.clone(),
    );
    let executor = coordinator.command_executor();
    runtime().block_on(async {
        let submit = |command| {
            let executor = &executor;
            async move {
                executor
                    .reserve_capacity()
                    .await
                    .unwrap()
                    .submit(command)
                    .unwrap()
            }
        };
        let initial = submit(blocker_command).await;
        admission_started
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        let first = submit(first).await;
        let second = submit(second).await;
        blocker.rollback();

        assert!(matches!(
            initial.completion().await,
            Ok(CommandExecutionResult::Committed(_))
        ));
        let first = first.completion().await;
        assert!(
            matches!(first, Ok(CommandExecutionResult::Committed(_))),
            "{first:?}"
        );
        let result = second.completion().await;
        assert!(
            matches!(result, Ok(CommandExecutionResult::InputMismatch)),
            "{result:?}"
        );
        assert!(matches!(
            submit(survivor).await.completion().await,
            Ok(CommandExecutionResult::Committed(_))
        ));
    });
    assert_eq!(notifications.sequences().len(), 3);
    drop(executor);
    coordinator.shutdown().unwrap();
}

// req: OUT-001, OUT-002, CTX-006, CTX-007
#[test]
fn contextual_causation_mismatch_rejects_only_the_request() {
    let database = BudgetDatabase::create("contextual-idempotency-mismatch");
    let ports = database.open();
    let seed = database.prepare(&ports, 12_500, 0x41);
    let cause = database.prepare_allocation(&ports, 2_500, 0x42);
    let contextual = database.prepare_budget_for(&ports, [0x71; 16], 0x43);
    let ordinary = database.prepare_budget_for_request(&ports, [0x71; 16], 0x43, 0x45);
    let retry = database.prepare_budget_for_request(&ports, [0x71; 16], 0x43, 0x46);
    let survivor = database.prepare_budget_for(&ports, [0x72; 16], 0x44);
    let provenance = Arc::new(IncrementingProvenanceSource::new(0xa7));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_group_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        provenance,
        notifications.clone(),
    );
    let executor = coordinator.command_executor();
    runtime().block_on(async {
        let execute = |command| {
            let executor = &executor;
            async move {
                executor
                    .reserve_capacity()
                    .await
                    .unwrap()
                    .submit(command)
                    .unwrap()
                    .completion()
                    .await
            }
        };
        assert!(matches!(
            execute(seed).await,
            Ok(CommandExecutionResult::Committed(_))
        ));
        let CommandExecutionResult::Committed(cause) = execute(cause).await.unwrap() else {
            panic!("the causing command commits");
        };
        let root = cause.stored_outcome().admission_request_id();
        let event = riffdb_types::EventId::new(cause.stored_outcome().commit_sequence(), 0);
        let contextual = contextual.with_causation(event, root).unwrap();
        let CommandExecutionResult::Committed(original) = execute(contextual).await.unwrap() else {
            panic!("the contextual command commits");
        };
        assert_eq!(
            original
                .stored_outcome()
                .causation()
                .unwrap()
                .causing_event_id(),
            event
        );
        let result = execute(ordinary).await;
        assert!(
            matches!(result, Ok(CommandExecutionResult::InputMismatch)),
            "{result:?}"
        );
        let CommandExecutionResult::Committed(replay) =
            execute(retry.with_causation(event, root).unwrap())
                .await
                .unwrap()
        else {
            panic!("matching causation replays");
        };
        assert_eq!(replay.disposition(), CommittedOutcomeDisposition::Replay);
        assert_eq!(replay.stored_outcome(), original.stored_outcome());
        assert!(matches!(
            execute(survivor).await,
            Ok(CommandExecutionResult::Committed(_))
        ));
    });
    assert_eq!(notifications.sequences().len(), 4);
    drop(executor);
    coordinator.shutdown().unwrap();
}

/// Counts CommitCallCompleted samples that feed durable-flush histograms.
struct FlushCountingTelemetry {
    commits: AtomicUsize,
}
impl CommitTelemetry for FlushCountingTelemetry {
    fn record(&self, event: CommitTelemetryEvent) {
        if matches!(
            event,
            CommitTelemetryEvent::CommitCallCompleted {
                terminal: CommitCallTerminal::Committed,
                ..
            }
        ) {
            self.commits.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[test]
fn hardened_audited_group_stays_direct_and_keeps_independent_results() {
    let database = UniqueUserDatabase::create("hardened-grouped-disjoint");
    let controller = RedbTestController::observing();
    let ports = database.open_with_controller(controller.clone());
    let organization =
        database.prepare_organization_for(&ports, [0x80; 16], "group-blocker", 0x80, 0x90);
    let first =
        database.prepare_audited_organization_for(&ports, [0x81; 16], "group-first", 0x81, 0x91);
    let second =
        database.prepare_audited_organization_for(&ports, [0x82; 16], "group-second", 0x82, 0x92);
    let blocker = ports.begin_empty_batch().expect("hold writer admission");
    let (admission_clock, first_admission) = FixedAdmissionClock::observed(command_timestamp());
    let admission_clock = Arc::new(admission_clock);
    let provenance_source = Arc::new(IncrementingProvenanceSource::new(0xa1));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_sync_coordinator_with_notifications(
        ports,
        Arc::clone(&admission_clock),
        provenance_source,
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (first, second) = runtime().block_on(async {
        let organization = executor
            .reserve_capacity()
            .await
            .expect("reserve organization")
            .submit(organization)
            .expect("submit organization");
        first_admission
            .recv_timeout(Duration::from_secs(10))
            .expect("organization reached the explicit admission-clock hook");
        assert_eq!(
            admission_clock.calls(),
            1,
            "organization reached the explicit admission-clock hook"
        );

        let first = executor
            .reserve_capacity()
            .await
            .expect("reserve first grouped command")
            .submit(first)
            .expect("submit first grouped command");
        let second = executor
            .reserve_capacity()
            .await
            .expect("reserve second grouped command")
            .submit(second)
            .expect("submit second grouped command");
        blocker.rollback();

        assert!(matches!(
            organization
                .completion()
                .await
                .expect("organization completion"),
            CommandExecutionResult::Committed(_)
        ));
        (
            first.completion().await.expect("first grouped completion"),
            second
                .completion()
                .await
                .expect("second grouped completion"),
        )
    });

    let CommandExecutionResult::Committed(first) = first else {
        panic!("first disjoint command commits");
    };
    let CommandExecutionResult::Committed(second) = second else {
        panic!("second disjoint command commits");
    };
    assert_ne!(
        first.stored_outcome().identity(),
        second.stored_outcome().identity()
    );
    assert_ne!(
        first.stored_outcome().provenance_id(),
        second.stored_outcome().provenance_id()
    );
    assert_eq!(
        first.stored_outcome().durability_mode(),
        riffdb_storage_api::DurabilityMode::Sync
    );
    assert_eq!(
        second.stored_outcome().durability_mode(),
        riffdb_storage_api::DurabilityMode::Sync
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence"),
            CommitSequence::new(3).expect("third sequence"),
        ]
    );

    drop(executor);
    coordinator.shutdown().expect("drain grouped coordinator");
    let transitions = controller
        .events()
        .into_iter()
        .filter(|event| event.phase() == RedbTestPhase::BeforeEngineCommit)
        // Startup may write a validated-prefix checkpoint on open; ignore it.
        .filter(|event| event.operation() != RedbTestOperation::ValidatedPrefixCheckpoint)
        .map(|event| event.operation())
        .collect::<Vec<_>>();
    assert_eq!(
        transitions,
        vec![
            RedbTestOperation::CommandBatch,
            RedbTestOperation::CommandBatch,
        ],
        "hardened commands persist their fused terminal transitions directly"
    );
}

#[test]
fn equal_key_commands_commit_once_and_replay_exactly() {
    let database = BudgetDatabase::create("concurrency");
    let ports = database.open();
    let first_preparation = database.prepare(&ports, 12_500, 0x11);
    let replay_preparation = database.prepare(&ports, 12_500, 0x12);
    let changed_preparation = database.prepare(&ports, 12_600, 0x13);
    let admission_clock = Arc::new(FixedAdmissionClock::new(command_timestamp()));
    let provenance_source = Arc::new(CountingProvenanceSource::new(0x21));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::clone(&admission_clock),
        Arc::clone(&provenance_source),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (left, right, changed) = runtime().block_on(async {
        let first_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve first equal-key command");
        let replay_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve concurrent equal-key command");
        let first_receipt = first_permit
            .submit(first_preparation)
            .expect("submit first equal-key command");
        let replay_receipt = replay_permit
            .submit(replay_preparation)
            .expect("submit concurrent equal-key command");

        let left = first_receipt
            .completion()
            .await
            .expect("first equal-key completion");
        let right = replay_receipt
            .completion()
            .await
            .expect("second equal-key completion");

        let changed = executor
            .reserve_capacity()
            .await
            .expect("reserve changed-input command")
            .submit(changed_preparation)
            .expect("submit changed-input command")
            .completion()
            .await
            .expect("changed-input completion");
        (left, right, changed)
    });

    let CommandExecutionResult::Committed(left) = left else {
        panic!("first equal-key submission must return a committed outcome");
    };
    let CommandExecutionResult::Committed(right) = right else {
        panic!("second equal-key submission must return a committed outcome");
    };
    assert_ne!(left.disposition(), right.disposition());
    assert!(
        [left.disposition(), right.disposition()]
            .contains(&CommittedOutcomeDisposition::FirstCommit)
    );
    assert!(
        [left.disposition(), right.disposition()].contains(&CommittedOutcomeDisposition::Replay)
    );
    assert_eq!(left.stored_outcome(), right.stored_outcome());
    assert_eq!(
        left.stored_outcome().commit_sequence(),
        riffdb_types::CommitSequence::first()
    );
    assert_eq!(
        left.stored_outcome().provenance_id(),
        right.stored_outcome().provenance_id()
    );
    assert_eq!(changed, CommandExecutionResult::InputMismatch);
    assert_eq!(notifications.sequences(), vec![CommitSequence::first()]);
    // Two schedules are valid and both commit once. When the writer groups
    // both submissions, each concurrently observed vacancy receives a proposed
    // logical time and the grouped atomic admission retains the FIFO winner,
    // rebinding the equal-input follower to that exact durable Pending record
    // (two clock reads). When the writer takes the first submission alone, the
    // follower is admitted after the commit and replays the stored outcome
    // without a new vacancy (one clock read). The second submission is sent
    // right after the first with no hold on the writer, so which schedule runs
    // depends on thread timing; either way exactly one provenance is drawn.
    let clock_reads = admission_clock.calls();
    assert!(
        clock_reads == 1 || clock_reads == 2,
        "one clock read per observed vacancy, got {clock_reads}"
    );
    assert_eq!(provenance_source.calls(), 1);

    let durable = left.into_stored_outcome();
    drop(executor);
    coordinator.shutdown().expect("drain command coordinator");

    let ports = database.open();
    database.assert_one_budget_commit(&ports, &durable, 12_500);
}

#[test]
fn durable_flush_duration_is_recorded_under_group_durability() {
    // End-to-end (M8): one Group commit through a real store emits
    // CommitCallCompleted (source of the durable-flush histogram).
    let database = BudgetDatabase::create("group-flush-histogram");
    let ports = database.open();
    let preparation = database.prepare(&ports, 9_900, 0x56);
    let telemetry = Arc::new(FlushCountingTelemetry {
        commits: AtomicUsize::new(0),
    });
    let coordinator = start_group_coordinator_with_commit_telemetry(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0xf1)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
        Arc::clone(&telemetry) as Arc<dyn CommitTelemetry>,
    );
    let executor = coordinator.command_executor();
    let result = runtime().block_on(async {
        executor
            .reserve_capacity()
            .await
            .expect("reserve")
            .submit(preparation)
            .expect("submit")
            .completion()
            .await
            .expect("complete")
    });
    assert!(matches!(result, CommandExecutionResult::Committed(_)));
    coordinator.shutdown().expect("shutdown");
    assert!(
        telemetry.commits.load(Ordering::Relaxed) > 0,
        "Group commit must emit CommitCallCompleted (durable-flush source event)"
    );
}

#[test]
fn notification_failure_or_panic_preserves_commit_and_stops_admission() {
    assert_defective_notification_sink(
        "notification-error",
        0x31,
        Arc::new(FailingApplicationCommitNotifications),
    );
    assert_defective_notification_sink(
        "notification-panic",
        0x32,
        Arc::new(PanickingApplicationCommitNotifications),
    );
}

// req: TXN-001, TXN-042, ID-002
#[cfg(feature = "test-fixtures")]
#[test]
fn equal_scoped_unique_values_commit_once_and_loser_replays_without_sequence() {
    let database = UniqueUserDatabase::create("same-email");
    let ports = database.open();
    let organization = database.prepare_organization(&ports);
    let first_user = [0x41; 16];
    let second_user = [0x42; 16];
    let first = database.prepare_audited(
        &ports,
        first_user,
        "same@example.test",
        "create-first",
        0x61,
        0x51,
    );
    let second = database.prepare_audited(
        &ports,
        second_user,
        "same@example.test",
        "create-second",
        0x62,
        0x52,
    );
    let second_replay = database.prepare_audited(
        &ports,
        second_user,
        "same@example.test",
        "create-second",
        0x62,
        0x53,
    );
    let blocker = ports.begin_empty_batch().expect("hold writer admission");
    let (admission_clock, first_admission) = FixedAdmissionClock::observed(command_timestamp());
    let admission_clock = Arc::new(admission_clock);
    let provenance_source = Arc::new(IncrementingProvenanceSource::new(0x71));
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_parallel_group_coordinator(
        ports,
        admission_clock,
        provenance_source,
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (winner, loser, replay) = runtime().block_on(async {
        let organization = executor
            .reserve_capacity()
            .await
            .expect("reserve organization")
            .submit(organization)
            .expect("submit organization");
        first_admission
            .recv_timeout(Duration::from_secs(10))
            .expect("organization reached the admission hook while the writer is blocked");
        let winner_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve unique winner");
        let loser_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve concurrent unique loser");
        let winner_receipt = winner_permit.submit(first).expect("submit unique winner");
        let loser_receipt = loser_permit
            .submit(second)
            .expect("submit concurrent unique loser");
        blocker.rollback();
        assert!(matches!(
            organization
                .completion()
                .await
                .expect("complete organization"),
            CommandExecutionResult::Committed(_)
        ));
        let winner = winner_receipt
            .completion()
            .await
            .expect("complete unique winner");
        let loser = loser_receipt
            .completion()
            .await
            .expect("complete unique loser");
        let replay = executor
            .reserve_capacity()
            .await
            .expect("reserve unique loser replay")
            .submit(second_replay)
            .expect("submit unique loser replay")
            .completion()
            .await
            .expect("complete unique loser replay");
        (winner, loser, replay)
    });

    assert!(matches!(winner, CommandExecutionResult::Committed(_)));
    let CommandExecutionResult::ExecutionFailed(loser) = loser else {
        panic!("unique loser must be a deterministic failure");
    };
    let CommandExecutionResult::ExecutionFailed(replay) = replay else {
        panic!("unique loser replay must remain a deterministic failure");
    };
    assert_eq!(loser.code(), ExecutionFailureCode::UniqueConflict);
    assert_eq!(
        loser.disposition(),
        riffdb_commit::CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(replay.code(), loser.code());
    assert_eq!(
        replay.disposition(),
        riffdb_commit::CommittedOutcomeDisposition::Replay
    );
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence")
        ]
    );

    drop(executor);
    coordinator.shutdown().expect("drain unique coordinator");
    let ports = database.open();
    database.assert_user_exists(&ports, first_user, true);
    database.assert_user_exists(&ports, second_user, false);
    assert!(
        ports
            .read_commit(CommitSequence::new(3).expect("third sequence"))
            .expect("read second sequence")
            .is_none(),
        "unique collision and replay must not allocate a commit sequence"
    );
}

#[test]
fn create_before_delete_refuses_then_delete_releases_unique_value_for_reinsert() {
    let database = UniqueUserDatabase::create("create-delete-reinsert");
    let ports = database.open();
    let organization = database.prepare_organization(&ports);
    let first_user = [0x45; 16];
    let second_user = [0x46; 16];
    let third_user = [0x47; 16];
    let first = database.prepare_audited(
        &ports,
        first_user,
        "owner@example.test",
        "create-first-owner",
        0x66,
        0x58,
    );
    // A fresh identity (new user, caller key, and request) re-inserting the
    // committed unique value sequentially: not a replay, a new admission.
    let sequential_reinsert = database.prepare(
        &ports,
        second_user,
        "owner@example.test",
        "create-second-owner",
        0x67,
        0x59,
    );
    let delete_first =
        database.prepare_delete(&ports, first_user, "delete-first-owner", 0x68, 0x5a);
    let reinsert_after_release = database.prepare_audited(
        &ports,
        third_user,
        "owner@example.test",
        "create-third-owner",
        0x69,
        0x5b,
    );
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x79)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (refused, deleted, reinserted) = runtime().block_on(async {
        for preparation in [organization, first] {
            let seeded = executor
                .reserve_capacity()
                .await
                .expect("reserve unique seed")
                .submit(preparation)
                .expect("submit unique seed")
                .completion()
                .await
                .expect("complete unique seed");
            assert!(matches!(seeded, CommandExecutionResult::Committed(_)));
        }
        let refused = executor
            .reserve_capacity()
            .await
            .expect("reserve sequential reinsert")
            .submit(sequential_reinsert)
            .expect("submit sequential reinsert")
            .completion()
            .await
            .expect("complete sequential reinsert");
        let deleted = executor
            .reserve_capacity()
            .await
            .expect("reserve owner delete")
            .submit(delete_first)
            .expect("submit owner delete")
            .completion()
            .await
            .expect("complete owner delete");
        let reinserted = executor
            .reserve_capacity()
            .await
            .expect("reserve post-release reinsert")
            .submit(reinsert_after_release)
            .expect("submit post-release reinsert")
            .completion()
            .await
            .expect("complete post-release reinsert");
        (refused, deleted, reinserted)
    });

    // Refusal side: the sequential re-insert of an owned unique value is the
    // declared typed conflict, not a duplicate row and not a replay.
    let CommandExecutionResult::ExecutionFailed(refused) = refused else {
        panic!("sequential reinsert of an owned unique value must fail deterministically");
    };
    assert_eq!(refused.code(), ExecutionFailureCode::UniqueConflict);
    assert_eq!(
        refused.disposition(),
        riffdb_commit::CommittedOutcomeDisposition::FirstCommit
    );
    // Success side: deleting the owner removes the exact old unique entry and
    // frees it for a new admission in the next transaction.
    assert!(matches!(deleted, CommandExecutionResult::Committed(_)));
    assert!(matches!(reinserted, CommandExecutionResult::Committed(_)));
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("first-owner sequence"),
            CommitSequence::new(3).expect("delete sequence"),
            CommitSequence::new(4).expect("reinsert sequence"),
        ],
        "the refused reinsert must not allocate a commit sequence"
    );

    drop(executor);
    coordinator
        .shutdown()
        .expect("drain create-delete-reinsert coordinator");
    let ports = database.open();
    database.assert_user_exists(&ports, first_user, false);
    database.assert_user_exists(&ports, second_user, false);
    database.assert_user_email(&ports, third_user, "owner@example.test");
}

#[test]
fn delete_before_create_releases_unique_value_in_submission_order() {
    let database = UniqueUserDatabase::create("delete-create-order");
    let ports = database.open();
    let first_user = [0x48; 16];
    let second_user = [0x49; 16];
    let organization = database.prepare_organization(&ports);
    let first = database.prepare_audited(
        &ports,
        first_user,
        "ordered@example.test",
        "ordered-first-owner",
        0x6a,
        0x5c,
    );
    let delete_first =
        database.prepare_delete(&ports, first_user, "ordered-delete-owner", 0x6b, 0x5d);
    let create_second = database.prepare_audited(
        &ports,
        second_user,
        "ordered@example.test",
        "ordered-second-owner",
        0x6c,
        0x5e,
    );
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x7a)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (deleted, created) = runtime().block_on(async {
        for preparation in [organization, first] {
            let seeded = executor
                .reserve_capacity()
                .await
                .expect("reserve ordered unique seed")
                .submit(preparation)
                .expect("submit ordered unique seed")
                .completion()
                .await
                .expect("complete ordered unique seed");
            assert!(matches!(seeded, CommandExecutionResult::Committed(_)));
        }
        let deleted = executor
            .reserve_capacity()
            .await
            .expect("reserve ordered delete")
            .submit(delete_first)
            .expect("submit ordered delete");
        let created = executor
            .reserve_capacity()
            .await
            .expect("reserve ordered create")
            .submit(create_second)
            .expect("submit ordered create");
        (
            deleted
                .completion()
                .await
                .expect("ordered delete completion"),
            created
                .completion()
                .await
                .expect("ordered create completion"),
        )
    });

    assert!(matches!(deleted, CommandExecutionResult::Committed(_)));
    assert!(matches!(created, CommandExecutionResult::Committed(_)));
    assert_eq!(
        notifications.sequences(),
        vec![
            CommitSequence::first(),
            CommitSequence::new(2).expect("second sequence"),
            CommitSequence::new(3).expect("third sequence"),
            CommitSequence::new(4).expect("fourth sequence"),
        ],
        "the same aggregate conflict preserves delete-before-create order"
    );

    drop(executor);
    coordinator.shutdown().expect("drain ordered coordinator");
    let ports = database.open();
    database.assert_user_exists(&ports, first_user, false);
    database.assert_user_email(&ports, second_user, "ordered@example.test");
}

#[test]
fn changing_to_an_owned_unique_value_preserves_the_original_entity_and_replays() {
    let database = UniqueUserDatabase::create("change-email");
    let ports = database.open();
    let first_user = [0x43; 16];
    let second_user = [0x44; 16];
    let preparations = [
        database.prepare_organization(&ports),
        database.prepare(
            &ports,
            first_user,
            "first@example.test",
            "create-first-change-test",
            0x63,
            0x54,
        ),
        database.prepare(
            &ports,
            second_user,
            "second@example.test",
            "create-second-change-test",
            0x64,
            0x55,
        ),
    ];
    let change = database.prepare_email_change(
        &ports,
        second_user,
        "first@example.test",
        "change-second-to-first",
        0x65,
        0x56,
    );
    let replay = database.prepare_email_change(
        &ports,
        second_user,
        "first@example.test",
        "change-second-to-first",
        0x65,
        0x57,
    );
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x75)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    let (failure, replayed) = runtime().block_on(async {
        for preparation in preparations {
            let result = executor
                .reserve_capacity()
                .await
                .expect("reserve uniqueness setup")
                .submit(preparation)
                .expect("submit uniqueness setup")
                .completion()
                .await
                .expect("complete uniqueness setup");
            assert!(matches!(result, CommandExecutionResult::Committed(_)));
        }
        let failure = executor
            .reserve_capacity()
            .await
            .expect("reserve conflicting change")
            .submit(change)
            .expect("submit conflicting change")
            .completion()
            .await
            .expect("complete conflicting change");
        let replayed = executor
            .reserve_capacity()
            .await
            .expect("reserve conflicting change replay")
            .submit(replay)
            .expect("submit conflicting change replay")
            .completion()
            .await
            .expect("complete conflicting change replay");
        (failure, replayed)
    });
    let CommandExecutionResult::ExecutionFailed(failure) = failure else {
        panic!("conflicting change must be a deterministic failure");
    };
    let CommandExecutionResult::ExecutionFailed(replayed) = replayed else {
        panic!("conflicting change replay must remain a deterministic failure");
    };
    assert_eq!(failure.code(), ExecutionFailureCode::UniqueConflict);
    assert_eq!(
        failure.disposition(),
        riffdb_commit::CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(replayed.code(), failure.code());
    assert_eq!(
        replayed.disposition(),
        riffdb_commit::CommittedOutcomeDisposition::Replay
    );

    drop(executor);
    coordinator.shutdown().expect("drain change coordinator");
    let ports = database.open();
    database.assert_user_email(&ports, first_user, "first@example.test");
    database.assert_user_email(&ports, second_user, "second@example.test");
    assert!(
        ports
            .read_commit(CommitSequence::new(4).expect("fourth sequence"))
            .expect("read fourth sequence")
            .is_none(),
        "failed change and replay must not allocate a sequence"
    );
}

fn race_session_transitions(
    label: &str,
    submit_refresh_first: bool,
) -> (
    FrameworkProfileDatabase,
    CommandExecutionResult,
    CommandExecutionResult,
    CommandExecutionResult,
    Vec<CommitSequence>,
) {
    let database = FrameworkProfileDatabase::create(label);
    let ports = database.open();
    let organization = [0x21; 16];
    let user = [0x22; 16];
    let account = [0x23; 16];
    let session = [0x24; 16];
    let signup = database.prepare_signup(
        &ports,
        organization,
        user,
        account,
        session,
        "digest-initial",
        0xa1,
        0x6a,
        0x5c,
    );
    let refresh = database.prepare_refresh(
        &ports,
        organization,
        user,
        session,
        1,
        "digest-successor",
        0xa2,
        0x6b,
        0x5d,
    );
    let revoke = database.prepare_revoke(&ports, organization, user, session, 1, 0xa3, 0x6c, 0x5e);
    // The loser's declared refusal must be a durable terminal outcome: the
    // same caller identity replayed later returns the stored outcome.
    let loser_replay = if submit_refresh_first {
        database.prepare_revoke(&ports, organization, user, session, 1, 0xa3, 0x6c, 0x5f)
    } else {
        database.prepare_refresh(
            &ports,
            organization,
            user,
            session,
            1,
            "digest-successor",
            0xa2,
            0x6b,
            0x5f,
        )
    };
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x7b)),
        notifications.clone(),
    );
    let executor = coordinator.command_executor();

    let (winner, loser, replay) = runtime().block_on(async {
        let seeded = executor
            .reserve_capacity()
            .await
            .expect("reserve signup graph")
            .submit(signup)
            .expect("submit signup graph")
            .completion()
            .await
            .expect("complete signup graph");
        assert!(matches!(seeded, CommandExecutionResult::Committed(_)));

        // Deterministic schedule: both admissions are reserved before either
        // submission, then submitted in a fixed order; the coordinator's
        // conflict machinery decides the loser, not test timing.
        let first_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve first transition");
        let second_permit = executor
            .reserve_capacity()
            .await
            .expect("reserve concurrent transition");
        let (winner_receipt, loser_receipt) = if submit_refresh_first {
            (
                first_permit.submit(refresh).expect("submit refresh"),
                second_permit.submit(revoke).expect("submit revoke"),
            )
        } else {
            (
                first_permit.submit(revoke).expect("submit revoke"),
                second_permit.submit(refresh).expect("submit refresh"),
            )
        };
        let winner = winner_receipt
            .completion()
            .await
            .expect("complete winning transition");
        let loser = loser_receipt
            .completion()
            .await
            .expect("complete losing transition");
        let replay = executor
            .reserve_capacity()
            .await
            .expect("reserve loser replay")
            .submit(loser_replay)
            .expect("submit loser replay")
            .completion()
            .await
            .expect("complete loser replay");
        (winner, loser, replay)
    });

    drop(executor);
    coordinator
        .shutdown()
        .expect("drain session race coordinator");
    (database, winner, loser, replay, notifications.sequences())
}

fn assert_transition_outcome(
    result: &CommandExecutionResult,
    expected: riffdb_types::OutcomeId,
    expected_disposition: CommittedOutcomeDisposition,
    role: &str,
) {
    let CommandExecutionResult::Committed(outcome) = result else {
        panic!("{role} transition must resolve to a declared terminal outcome");
    };
    assert_eq!(
        outcome.stored_outcome().declared_outcome().outcome_id(),
        expected,
        "{role} outcome identity"
    );
    assert_eq!(
        outcome.disposition(),
        expected_disposition,
        "{role} disposition"
    );
}

// WP-598 escalation, discharged by WP-606: these two schedules are the
// acceptance evidence for the commit-path version audit. The V9 grammar/IR
// pair is admitted by the audited derivation whitelist
// (crates/riffdb-commit/src/command_index.rs, WP-606 audit notes at
// `index_derivation_version_supported`), and the profile harness commits
// through the audited capsule path consistently. Both schedules pass with
// their WP-598 assertions unchanged.
#[test]
fn framework_refresh_wins_the_race_and_revocation_observes_its_declared_stale_outcome() {
    let (database, winner, loser, replay, sequences) =
        race_session_transitions("refresh-first", true);

    // Winner side: the refresh committed its declared success outcome.
    assert_transition_outcome(
        &winner,
        database.outcome_id("RefreshSession", "SessionRefreshed"),
        CommittedOutcomeDisposition::FirstCommit,
        "winning refresh",
    );
    // Loser side: the revocation observed its declared stale refusal, and
    // that refusal is durable — the identical caller identity replays it.
    assert_transition_outcome(
        &loser,
        database.outcome_id("RevokeSession", "RevokeSessionStale"),
        CommittedOutcomeDisposition::FirstCommit,
        "losing revocation",
    );
    assert_transition_outcome(
        &replay,
        database.outcome_id("RevokeSession", "RevokeSessionStale"),
        CommittedOutcomeDisposition::Replay,
        "replayed losing revocation",
    );

    // Exactly one transition survived revision 1: the session advanced once,
    // kept the refreshed digest, and remained Active.
    let ports = database.open();
    database.assert_session(
        &ports,
        [0x21; 16],
        [0x22; 16],
        [0x24; 16],
        &database.session_state_value("Active"),
        "digest-successor",
        2,
    );
    assert_eq!(
        sequences.first(),
        Some(&CommitSequence::first()),
        "the signup graph owns the first commit sequence"
    );
}

#[test]
fn framework_revocation_wins_the_race_and_refresh_observes_its_declared_stale_outcome() {
    let (database, winner, loser, replay, sequences) =
        race_session_transitions("revoke-first", false);

    assert_transition_outcome(
        &winner,
        database.outcome_id("RevokeSession", "SessionRevoked"),
        CommittedOutcomeDisposition::FirstCommit,
        "winning revocation",
    );
    assert_transition_outcome(
        &loser,
        database.outcome_id("RefreshSession", "RefreshSessionStale"),
        CommittedOutcomeDisposition::FirstCommit,
        "losing refresh",
    );
    assert_transition_outcome(
        &replay,
        database.outcome_id("RefreshSession", "RefreshSessionStale"),
        CommittedOutcomeDisposition::Replay,
        "replayed losing refresh",
    );

    // The mirrored order: revocation survived, the refresh digest never
    // landed, and the session is Revoked at exactly revision 2.
    let ports = database.open();
    database.assert_session(
        &ports,
        [0x21; 16],
        [0x22; 16],
        [0x24; 16],
        &database.session_state_value("Revoked"),
        "digest-initial",
        2,
    );
    assert_eq!(
        sequences.first(),
        Some(&CommitSequence::first()),
        "the signup graph owns the first commit sequence"
    );
}

fn assert_defective_notification_sink(
    label: &str,
    seed: u8,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
) {
    let database = BudgetDatabase::create(label);
    let ports = database.open();
    let preparation = database.prepare(&ports, 12_500, seed);
    let admission_clock = Arc::new(FixedAdmissionClock::new(command_timestamp()));
    let provenance_source = Arc::new(CountingProvenanceSource::new(seed.wrapping_add(0x20)));
    let coordinator = start_coordinator_with_notifications(
        ports,
        admission_clock,
        provenance_source,
        notifications,
    );
    let executor = coordinator.command_executor();

    let result = runtime().block_on(async {
        executor
            .reserve_capacity()
            .await
            .expect("reserve command before sink defect")
            .submit(preparation)
            .expect("submit command before sink defect")
            .completion()
            .await
            .expect("known durable result survives sink defect")
    });
    let CommandExecutionResult::Committed(committed) = result else {
        panic!("sink defect must not rewrite a known committed outcome");
    };
    assert_eq!(
        committed.disposition(),
        CommittedOutcomeDisposition::FirstCommit
    );
    assert_eq!(
        executor.lifecycle_state(),
        CoordinatorLifecycleState::Stopped
    );
    assert!(matches!(
        runtime().block_on(executor.reserve_capacity()),
        Err(CommandExecutionAdmissionError::Stopped)
    ));

    let durable = committed.into_stored_outcome();
    drop(executor);
    coordinator
        .shutdown()
        .expect("join coordinator stopped by sink defect");
    let ports = database.open();
    database.assert_one_budget_commit(&ports, &durable, 12_500);
}

// Retained live pin from WP-598: a declared refusal with zero mutations
// bypasses index derivation entirely and commits terminally on the V9
// bundle. Under WP-606's audited whitelist mutating commands also commit
// (the race schedules above); this pin keeps the zero-mutation shape
// independently anchored.
#[test]
fn framework_profile_declared_refusal_commits_terminally_on_the_v9_bundle() {
    let database = FrameworkProfileDatabase::create("v9-declared-refusal");
    let ports = database.open();
    let refresh = database.prepare_refresh(
        &ports,
        [0x21; 16],
        [0x22; 16],
        [0x24; 16],
        1,
        "digest-successor",
        0xa2,
        0x6b,
        0x5d,
    );
    let coordinator = start_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0x7b)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    let result = runtime().block_on(async {
        executor
            .reserve_capacity()
            .await
            .expect("reserve refresh")
            .submit(refresh)
            .expect("submit refresh")
            .completion()
            .await
            .expect("complete refresh")
    });
    let CommandExecutionResult::Committed(outcome) = &result else {
        panic!("refresh of missing session must produce a declared outcome");
    };
    assert_eq!(
        outcome.stored_outcome().declared_outcome().outcome_id(),
        database.outcome_id("RefreshSession", "RefreshSessionMissing")
    );
    assert_eq!(
        outcome.disposition(),
        CommittedOutcomeDisposition::FirstCommit,
        "the declared refusal must persist as a first terminal outcome"
    );
    drop(executor);
    coordinator
        .shutdown()
        .expect("drain declared-refusal coordinator");
}

#[test]
fn duplicate_request_id_in_group_isolates_offending_command_as_request_conflict() {
    let database = BudgetDatabase::create("duplicate-request-id-group-isolation");
    let ports = database.open();
    let first = database.prepare_budget_for_request(&ports, [0x81; 16], 0x51, 0x51);
    let duplicate_req = database.prepare_budget_for_request(&ports, [0x82; 16], 0x52, 0x51);
    let innocent = database.prepare_budget_for_request(&ports, [0x83; 16], 0x53, 0x53);
    let survivor = database.prepare_budget_for_request(&ports, [0x84; 16], 0x54, 0x54);
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let coordinator = start_group_coordinator_with_notifications(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(0xb1)),
        notifications,
    );
    let executor = coordinator.command_executor();

    let (first_res, dup_res, innocent_res, survivor_res) = runtime().block_on(async {
        let first_res = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(first)
            .unwrap()
            .completion()
            .await;
        // Submit the duplicate-request-id command and an innocent peer together
        // so both enter the coordinator's grouped commit path.
        let dup_permit = executor.reserve_capacity().await.unwrap();
        let innocent_permit = executor.reserve_capacity().await.unwrap();
        let dup_receipt = dup_permit.submit(duplicate_req).unwrap();
        let innocent_receipt = innocent_permit.submit(innocent).unwrap();
        let (dup_res, innocent_res) =
            tokio::join!(dup_receipt.completion(), innocent_receipt.completion());
        let survivor_res = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(survivor)
            .unwrap()
            .completion()
            .await;
        (first_res, dup_res, innocent_res, survivor_res)
    });

    assert!(
        matches!(first_res, Ok(CommandExecutionResult::Committed(_))),
        "initial command must commit: {first_res:?}"
    );
    assert_eq!(
        dup_res
            .expect_err("reused request_id must fail with non-retryable RequestConflict")
            .kind(),
        riffdb_commit::CommandExecutionErrorKind::RequestConflict
    );
    assert!(
        matches!(innocent_res, Ok(CommandExecutionResult::Committed(_))),
        "innocent peer in the same commit group must still commit: {innocent_res:?}"
    );
    assert!(
        matches!(survivor_res, Ok(CommandExecutionResult::Committed(_))),
        "coordinator must remain Accepting after RequestConflict: {survivor_res:?}"
    );
    drop(executor);
    coordinator
        .shutdown()
        .expect("drain duplicate-request-id coordinator");
}

// req: TXN-001, TXN-002
#[test]
fn cancelled_peer_in_grouped_batch_commits_survivor_without_stopping_coordinator() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    struct GatedConflictManager {
        inner: ShardedConflictManager,
        armed: AtomicBool,
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl riffdb_conflict::ConflictManager for GatedConflictManager {
        fn acquire_mut(
            &self,
            keys: Vec<riffdb_types::ConflictKey>,
            deadline: std::time::Instant,
            cancellation: riffdb_conflict::CancellationToken,
        ) -> riffdb_conflict::AcquisitionFuture<'_> {
            if self.armed.swap(false, Ordering::SeqCst) {
                let entered = self.entered.lock().expect("entered lock").take();
                let release = self.release.lock().expect("release lock").take();
                return Box::pin(async move {
                    if let Some(tx) = entered {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release {
                        let _ = rx.await;
                    }
                    Err(riffdb_conflict::ConflictError::Cancelled)
                });
            }
            self.inner.acquire_mut(keys, deadline, cancellation)
        }

        fn try_acquire_mut(
            &self,
            keys: Vec<riffdb_types::ConflictKey>,
            deadline: std::time::Instant,
            cancellation: riffdb_conflict::CancellationToken,
        ) -> Result<Option<riffdb_conflict::MutationLease>, riffdb_conflict::ConflictError>
        {
            self.inner.try_acquire_mut(keys, deadline, cancellation)
        }
    }

    #[derive(Debug)]
    #[expect(dead_code, reason = "fields rendered via Debug on assertion failure")]
    struct PartitionObservation {
        selected: u16,
        completion_groups: u16,
        conflict_key_splits: u16,
        exact_access_splits: u16,
        commutative_shared_groups: u16,
    }

    #[derive(Default)]
    struct SharedGroupTelemetry {
        commutative_shared_groups: AtomicU64,
        partitions: std::sync::Mutex<Vec<PartitionObservation>>,
    }

    impl riffdb_commit::CommitTelemetry for SharedGroupTelemetry {
        fn record(&self, event: riffdb_commit::CommitTelemetryEvent) {
            if let riffdb_commit::CommitTelemetryEvent::CommandGroupPartitioned {
                selected,
                completion_groups,
                conflict_key_splits,
                exact_access_splits,
                commutative_shared_groups,
            } = event
            {
                self.partitions
                    .lock()
                    .expect("partitions lock")
                    .push(PartitionObservation {
                        selected,
                        completion_groups,
                        conflict_key_splits,
                        exact_access_splits,
                        commutative_shared_groups,
                    });
                self.commutative_shared_groups
                    .fetch_add(u64::from(commutative_shared_groups), Ordering::SeqCst);
            }
        }
    }

    let database = support::BulkRowsDatabase::create("cancelled-peer-shared-lease-survivor");
    let shared_row = [0x44; 16];
    // 1. Seed the parent row durably in a predecessor coordinator and shut it down
    //    so the coordinator under test starts with an empty deferred-publication
    //    queue (`CommandEvaluationFrontier::Published`).
    {
        let seed_ports = database.open();
        let seed_row = database.prepare_put(&seed_ports, &[shared_row], 0x51, 0x51, 0x51);
        let seed_coord = start_group_coordinator_with_notifications(
            seed_ports,
            Arc::new(FixedAdmissionClock::new(command_timestamp())),
            Arc::new(IncrementingProvenanceSource::new(0xb1)),
            Arc::new(RecordingApplicationCommitNotifications::default()),
        );
        let seed_exec = seed_coord.command_executor();
        let seed_res = runtime().block_on(async {
            seed_exec
                .reserve_capacity()
                .await
                .unwrap()
                .submit(seed_row)
                .unwrap()
                .completion()
                .await
        });
        assert!(
            matches!(seed_res, Ok(CommandExecutionResult::Committed(_))),
            "seed row must commit: {seed_res:?}"
        );
        drop(seed_exec);
        seed_coord.shutdown().expect("drain seed coordinator");
    }

    let ports = database.open();
    let (blocker_child, blocker_cancel) = database
        .prepare_extra_child_with_cancel_handle(&ports, shared_row, [0x60; 16], 0x50, 0x50, 0x50);
    // Two commutative PutExtraChild commands targeting the EXACT SAME parent
    // `(ORGANIZATION_ID, shared_row)` conflict key: peer 1 is pre-cancelled so
    // `partition_pending_fifo_by_compatibility` sets `shared_conflict_lease = true`
    // and then `drive_compatible_pending_group` pre-filters peer 1 leaving 1 survivor (P-01).
    let cancelled_child =
        database.prepare_cancelled_extra_child(&ports, shared_row, [0x61; 16], 0x52, 0x52, 0x52);
    let survivor_child =
        database.prepare_extra_child(&ports, shared_row, [0x62; 16], 0x53, 0x53, 0x53);
    let followup_child =
        database.prepare_extra_child(&ports, shared_row, [0x63; 16], 0x54, 0x54, 0x54);

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let conflicts = Arc::new(GatedConflictManager {
        inner: ShardedConflictManager::new(ConflictManagerConfig::default())
            .expect("start conflict manager"),
        armed: AtomicBool::new(true),
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let notifications = Arc::new(RecordingApplicationCommitNotifications::default());
    let telemetry = Arc::new(SharedGroupTelemetry::default());
    let coordinator = riffdb_commit::RunningCommandCoordinator::start_with_commit_telemetry(
        riffdb_commit::CoordinatorWorkloadCapacity::new(8).expect("nonzero coordinator capacity"),
        riffdb_commit::CoordinatorDurability::Group,
        ports,
        conflicts,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(support::FixedServiceUuidV7Source),
        Arc::new(support::FixedAdministrationClock(support::timestamp(
            1_700_000_200,
        ))),
        Arc::new(support::FixedAuthorizationClock(support::timestamp(200))),
        Arc::new(IncrementingProvenanceSource::new(0xc1)),
        notifications,
        telemetry.clone(),
    )
    .expect("start shared-group telemetry coordinator");
    let executor = coordinator.command_executor();

    let (blocker_res, cancelled_res, survivor_res, followup_res) = runtime().block_on(async {
        // 2. Park the single coordinator writer inside `blocker_child` conflict
        //    acquisition on `Published` frontier while we enqueue BOTH commutative
        //    peers into the intake queue together.
        let pb = executor.reserve_capacity().await.unwrap();
        let rb = pb.submit(blocker_child).unwrap();
        entered_rx
            .await
            .expect("blocker must park inside conflict acquisition");

        let p1 = executor.reserve_capacity().await.unwrap();
        let p2 = executor.reserve_capacity().await.unwrap();
        let r1 = p1.submit(cancelled_child).unwrap();
        let r2 = p2.submit(survivor_child).unwrap();
        blocker_cancel.cancel();
        release_tx.send(()).expect("release blocker conflict gate");

        let (bk_res, c_res, a_res) =
            tokio::join!(rb.completion(), r1.completion(), r2.completion());
        let b_res = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(followup_child)
            .unwrap()
            .completion()
            .await;
        (bk_res, c_res, a_res, b_res)
    });

    assert_eq!(
        blocker_res
            .expect_err("gated blocker must cancel without writing")
            .kind(),
        riffdb_commit::CommandExecutionErrorKind::Cancelled
    );
    assert!(
        telemetry.commutative_shared_groups.load(Ordering::SeqCst) >= 1,
        "test must actually exercise a shared_conflict_lease commutative group; observed partitions: {:?}",
        telemetry.partitions.lock().expect("partitions lock")
    );
    assert_eq!(
        cancelled_res
            .expect_err("pre-cancelled peer must fail as Cancelled")
            .kind(),
        riffdb_commit::CommandExecutionErrorKind::Cancelled
    );
    assert!(
        matches!(survivor_res, Ok(CommandExecutionResult::Committed(_))),
        "single surviving peer in shared commutative group must commit cleanly: {survivor_res:?}"
    );
    assert!(
        matches!(followup_res, Ok(CommandExecutionResult::Committed(_))),
        "coordinator must remain Accepting after single-survivor shared-lease group commit: {followup_res:?}"
    );
    drop(executor);
    coordinator
        .shutdown()
        .expect("drain cancelled-peer shared-lease coordinator");
}

#[cfg(feature = "test-fixtures")]
fn start_parallel_group_coordinator(
    ports: riffdb_storage_redb::RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<IncrementingProvenanceSource>,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
) -> riffdb_commit::RunningCommandCoordinator {
    let reads = ports.shared_ports();
    riffdb_commit::RunningCommandCoordinator::start_with_parallel_evaluation_fixture(
        riffdb_commit::CoordinatorWorkloadCapacity::new(8).expect("nonzero coordinator capacity"),
        ports,
        reads,
        Arc::new(
            ShardedConflictManager::new(ConflictManagerConfig::default())
                .expect("start conflict manager"),
        ),
        admission_clock,
        Arc::new(support::FixedServiceUuidV7Source),
        Arc::new(support::FixedAdministrationClock(support::timestamp(
            1_700_000_002,
        ))),
        Arc::new(support::FixedAuthorizationClock(support::timestamp(
            1_700_000_002,
        ))),
        provenance_source,
        notifications,
    )
    .expect("start coordinator with parallel evaluation")
}
