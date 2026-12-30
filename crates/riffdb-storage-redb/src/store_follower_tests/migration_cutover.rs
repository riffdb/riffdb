//! Crash-point table for the follower online-migration stage cutover: every
//! cut runs the real publish and resume functions over a real follower store
//! and its real stage, then reopens through `RedbFollowerStore::open`.
// req: REP-005, REC-001

use super::*;
use crate::migration_stage::delta_stage::{
    FollowerCutoverStep as Step,
    complete_interrupted_follower_online_migration_cutover_observed as resume_observed,
    publish_follower_online_migration_stage_observed as publish_observed,
};
use riffdb_types::ContractMigrationOperationId;

const STEPS: [Step; 5] = [
    Step::IntentDurable,
    Step::BaseRenamed,
    Step::DerivedSettled,
    Step::MarkerRenamed,
    Step::IntentRemoved,
];

/// Test-only table that tells one derived sidecar file from another across
/// renames and reopens.
const ORIGIN: redb::TableDefinition<&str, &str> = redb::TableDefinition::new("cutover-test-origin");

fn stamp_derived(database: &Path, origin: &str) {
    let primary = redb::Database::open(database).unwrap();
    let binding = crate::derived::binding::read_primary_binding(&primary)
        .unwrap()
        .expect("primary sidecar binding");
    drop(primary);
    let derived = redb::Database::create(crate::store::derived_store_path(database)).unwrap();
    let write = derived.begin_write().unwrap();
    crate::derived::binding::write_sidecar_binding(&write, binding).unwrap();
    drop(
        write
            .open_table(crate::layout::PROJECTION_FRONTIER)
            .unwrap(),
    );
    write
        .open_table(ORIGIN)
        .unwrap()
        .insert("origin", origin)
        .unwrap();
    write.commit().unwrap();
}

fn derived_origin(database: &Path) -> Option<String> {
    let path = crate::store::derived_store_path(database);
    if !path.exists() {
        return None;
    }
    let derived = redb::Database::create(path).unwrap();
    let read = derived.begin_read().unwrap();
    let table = match read.open_table(ORIGIN) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return None,
        Err(error) => panic!("derived origin table: {error}"),
    };
    table
        .get("origin")
        .unwrap()
        .map(|value| value.value().to_owned())
}

fn cut_after(step: Step) -> impl FnMut(Step) -> Result<(), StorageError> {
    move |reached| {
        if reached == step {
            Err(storage_error(StorageErrorKind::Unavailable))
        } else {
            Ok(())
        }
    }
}

fn stage_leftovers(database: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(database.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".follower-migration-"))
        .collect();
    names.sort();
    names
}

/// Runs one schedule: cut the publish after `publish_cut`, optionally cut the
/// first resume after `resume_cut`, then reopen the follower.
fn run_schedule(stage_has_derived: bool, publish_cut: Step, resume_cut: Option<Step>) {
    let label =
        format!("derived={stage_has_derived} publish={publish_cut:?} resume={resume_cut:?}");
    let scope = crate::test_path::ScopedDirectory::new("follower-cutover-crash-table");
    let path = scope.join("db.redb");
    let expected = fixture(&path);
    let operation =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(41, [0x5a; 10]).unwrap();

    // The predecessor follower owns a derived sidecar.
    drop(RedbFollowerStore::open(&path).expect("open predecessor follower"));
    stamp_derived(&path, "predecessor");

    // The stage is the real snapshot, opened the way stage preparation opens it.
    let stage = crate::snapshot_follower_for_online_migration(&path, operation).unwrap();
    drop(RedbFollowerStore::open(&stage).expect("open follower stage"));
    if stage_has_derived {
        stamp_derived(&stage, "stage");
    } else {
        crate::store::discard_replaced_derived_sidecar(&stage).unwrap();
    }

    let published = publish_observed(&path, operation, &mut cut_after(publish_cut));
    assert!(
        published.is_err(),
        "{label}: the cut must interrupt publish"
    );
    let committed = publish_cut != Step::IntentDurable;

    if let Some(resume_cut) = resume_cut {
        let resumed = resume_observed(&path, &mut cut_after(resume_cut));
        // A finished cutover (only the sentinel left) reports nothing to resume.
        if publish_cut == Step::MarkerRenamed || publish_cut == Step::IntentRemoved {
            assert_eq!(resumed.ok(), Some(false), "{label}");
        } else {
            assert!(resumed.is_err(), "{label}: the cut must interrupt resume");
        }
    }

    let store = RedbFollowerStore::open(&path)
        .unwrap_or_else(|error| panic!("{label}: reopen after crash: {error:?}"));
    let read = store.0.shared.database.begin_read().unwrap();
    assert_eq!(
        crate::changelog_v3_roots::read_checkpoint_roots(&read).unwrap(),
        Some(expected),
        "{label}"
    );
    drop(read);
    drop(store);

    let origin = derived_origin(&path);
    if !committed {
        // Before the commit point the predecessor and its sidecar are intact
        // and the stage is still a discardable sibling.
        assert_eq!(origin.as_deref(), Some("predecessor"), "{label}");
        assert!(stage.exists(), "{label}");
        crate::discard_follower_online_migration_stage(&path, operation).unwrap();
    } else if stage_has_derived {
        assert_eq!(
            origin.as_deref(),
            Some("stage"),
            "{label}: the promoted stage derived sidecar must survive resume"
        );
    } else {
        assert_eq!(
            origin, None,
            "{label}: predecessor derived state must not stay beside the successor"
        );
    }
    assert_eq!(stage_leftovers(&path), Vec::<String>::new(), "{label}");
}

#[test]
fn follower_stage_cutover_is_idempotent_at_every_crash_point() {
    for stage_has_derived in [true, false] {
        for (index, publish_cut) in STEPS.into_iter().enumerate() {
            run_schedule(stage_has_derived, publish_cut, None);
            if publish_cut == Step::IntentDurable {
                continue;
            }
            // A second crash during the resume, at or after the first cut.
            for resume_cut in STEPS
                .into_iter()
                .skip(index)
                .filter(|step| !matches!(step, Step::IntentDurable | Step::BaseRenamed))
            {
                run_schedule(stage_has_derived, publish_cut, Some(resume_cut));
            }
        }
    }
}

#[test]
fn uninterrupted_follower_stage_cutover_promotes_the_stage_sidecar() {
    let scope = crate::test_path::ScopedDirectory::new("follower-cutover-clean");
    let path = scope.join("db.redb");
    fixture(&path);
    let operation =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(42, [0x5b; 10]).unwrap();
    drop(RedbFollowerStore::open(&path).unwrap());
    stamp_derived(&path, "predecessor");
    let stage = crate::snapshot_follower_for_online_migration(&path, operation).unwrap();
    drop(RedbFollowerStore::open(&stage).unwrap());
    stamp_derived(&stage, "stage");
    crate::publish_follower_online_migration_stage(&path, operation).unwrap();
    drop(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(derived_origin(&path).as_deref(), Some("stage"));
    assert_eq!(stage_leftovers(&path), Vec::<String>::new());
}

#[test]
fn repeated_publish_after_a_post_rename_failure_keeps_the_recorded_intent() {
    let scope = crate::test_path::ScopedDirectory::new("follower-cutover-republish");
    let path = scope.join("db.redb");
    fixture(&path);
    let operation =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(43, [0x5c; 10]).unwrap();
    drop(RedbFollowerStore::open(&path).unwrap());
    stamp_derived(&path, "predecessor");
    let stage = crate::snapshot_follower_for_online_migration(&path, operation).unwrap();
    drop(RedbFollowerStore::open(&stage).unwrap());
    stamp_derived(&stage, "stage");
    assert!(publish_observed(&path, operation, &mut cut_after(Step::DerivedSettled)).is_err());
    // The caller retries the publish: the base is already in place, so the
    // retry must finish the cutover from the intent recorded the first time,
    // not record a new one from the half-moved stage.
    crate::publish_follower_online_migration_stage(&path, operation)
        .expect("retried publish completes the committed cutover");
    drop(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(derived_origin(&path).as_deref(), Some("stage"));
    assert_eq!(stage_leftovers(&path), Vec::<String>::new());

    // With nothing left of the stage there is nothing to publish.
    assert!(crate::publish_follower_online_migration_stage(&path, operation).is_err());
    assert_eq!(derived_origin(&path).as_deref(), Some("stage"));
    assert_eq!(stage_leftovers(&path), Vec::<String>::new());
}
