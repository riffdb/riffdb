//! Process-kill coverage of the follower online-migration stage cutover.
//!
//! A real child process runs the public publish (or the reopen that resumes
//! it) and is killed, without unwinding, right after one durable boundary.
//! The parent then reopens the follower through the complete structural walk
//! and requires the whole predecessor or the whole successor: base file,
//! derived sidecar and stage leftovers together.
// req: REP-005, REC-001, MIG-023
use super::*;
use riffdb_storage_redb::{
    discard_follower_online_migration_stage, follower_online_migration_stage_path,
    publish_follower_online_migration_stage, snapshot_follower_for_online_migration,
};
use riffdb_types::ContractMigrationOperationId;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::process::ExitStatusExt as _;

const CHILD_PATH: &str = "RIFFDB_FOLLOWER_CUTOVER_CHILD_PATH";
const CHILD_ACTION: &str = "RIFFDB_FOLLOWER_CUTOVER_CHILD_ACTION";
/// The `test-fixtures` failpoint of the storage crate's cutover boundaries.
const FAILPOINT: &str = "RIFFDB_FOLLOWER_CUTOVER_CRASH";
const SIGABRT: i32 = 6;

/// Index in [`STEPS`] of the format marker rename.
const MARKER_RENAMED: usize = 3;

/// Cutover boundaries in execution order; the base rename is the commit point.
const STEPS: [&str; 5] = [
    "intent-durable",
    "base-renamed",
    "derived-settled",
    "marker-renamed",
    "intent-removed",
];

/// Test-only table that tells one derived sidecar file from another across
/// renames and reopens.
const ORIGIN: TableDefinition<&str, &str> = TableDefinition::new("cutover-test-origin");

fn operation() -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(41, [0x5a; 10]).unwrap()
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.file_name().unwrap().to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

fn derived_path(database: &Path) -> PathBuf {
    with_suffix(database, ".derived")
}

fn sentinel_path(database: &Path) -> PathBuf {
    with_suffix(
        &follower_online_migration_stage_path(database, operation()),
        ".cutover-intent",
    )
}

fn stamp_derived(
    database: &Path,
    origin: &str,
    database_id: riffdb_types::DatabaseId,
    history_incarnation: u64,
) {
    let binding =
        riffdb_storage_api::StoredSidecarBindingV1::new(database_id, history_incarnation).unwrap();
    let encoded = riffdb_storage_api::encode_sidecar_binding_v1(binding);
    let derived = Database::create(derived_path(database)).unwrap();
    let write = derived.begin_write().unwrap();
    write
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap()
        .insert("sidecar_binding/v1", encoded.as_slice())
        .unwrap();
    drop(
        write
            .open_table(TableDefinition::<&[u8], &[u8]>::new("projection_frontier"))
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
    let path = derived_path(database);
    if !path.exists() {
        return None;
    }
    let derived = Database::create(path).unwrap();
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

fn stage_leftovers(database: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(database.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".follower-migration-"))
        .collect();
    names.sort();
    names
}

fn inode(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().ino()
}

/// A bootstrapped follower with a stamped derived sidecar and a prepared
/// migration stage beside it, built once and copied for every schedule.
struct Template {
    scope: ScratchScope,
    cases: AtomicU64,
}

impl Template {
    fn new(label: &str, stage_has_derived: bool) -> Self {
        let scope = ScratchScope::new(label);
        let source_dir = scope.path().join("source");
        let template_dir = scope.path().join("template");
        std::fs::create_dir(&source_dir).unwrap();
        std::fs::create_dir(&template_dir).unwrap();
        let source = source_dir.join("db.redb");
        install_fixture(&source);
        let (ports, _receiver) = observed_ports(&source, RedbCommitProfile::Hardened);
        for ordinal in 1..=3 {
            commit_command_fixture(&ports, &command_fixture_at(ordinal));
        }
        let path = template_dir.join("db.redb");
        let _ = bootstrap(&ports, &path);
        let lineage = open_follower(&path)
            .journal_tail_history()
            .unwrap()
            .lineage();
        stamp_derived(
            &path,
            "predecessor",
            lineage.database_id(),
            lineage.history_incarnation(),
        );

        // The stage is the real snapshot, opened the way stage preparation
        // opens it.
        let stage = snapshot_follower_for_online_migration(&path, operation()).unwrap();
        drop(RedbFollowerStore::open(&stage).expect("open follower stage"));
        if stage_has_derived {
            stamp_derived(
                &stage,
                "stage",
                lineage.database_id(),
                lineage.history_incarnation(),
            );
        } else {
            match std::fs::remove_file(derived_path(&stage)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("remove stage derived sidecar: {error}"),
            }
        }
        Self {
            scope,
            cases: AtomicU64::new(0),
        }
    }

    /// A private copy of the follower and its stage; returns the follower path.
    fn case(&self) -> PathBuf {
        let ordinal = self.cases.fetch_add(1, Ordering::Relaxed);
        let directory = self.scope.path().join(format!("case-{ordinal}"));
        std::fs::create_dir(&directory).unwrap();
        for entry in std::fs::read_dir(self.scope.path().join("template")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            let text = name.to_str().unwrap();
            if entry.file_type().unwrap().is_file()
                && (text.starts_with("db.redb") || text.starts_with(".db.redb"))
            {
                std::fs::copy(entry.path(), directory.join(&name)).unwrap();
            }
        }
        directory.join("db.redb")
    }
}

#[test]
fn follower_cutover_crash_child() {
    let Some(path) = std::env::var_os(CHILD_PATH) else {
        return;
    };
    let path = PathBuf::from(path);
    match std::env::var(CHILD_ACTION).as_deref() {
        Ok("publish") => {
            let _ = publish_follower_online_migration_stage(&path, operation());
            panic!("armed cutover boundary was not reached");
        }
        // The reopen resumes a committed cutover before it opens the store.
        Ok("reopen") => drop(RedbFollowerStore::open(&path)),
        other => panic!("unknown follower cutover child action {other:?}"),
    }
}

fn run_child(path: &Path, action: &str, step: &str) -> std::process::ExitStatus {
    Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("v3_command_receipts::prefix_predecessors::follower_cutover_crash::follower_cutover_crash_child")
        .env(CHILD_PATH, path)
        .env(CHILD_ACTION, action)
        .env(FAILPOINT, step)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
}

/// What one schedule left behind, before the parent reopens anything.
struct Cut {
    path: PathBuf,
    predecessor_inode: u64,
    stage_inode: u64,
    committed: bool,
    label: String,
}

/// Kills the publish after `publish_cut` and, when given, kills the first
/// reopen after `resume_cut`.
fn cut(template: &Template, publish_cut: usize, resume_cut: Option<usize>) -> Cut {
    let path = template.case();
    let stage = follower_online_migration_stage_path(&path, operation());
    let predecessor_inode = inode(&path);
    let stage_inode = inode(&stage);
    let label = format!(
        "publish={} resume={:?}",
        STEPS[publish_cut],
        resume_cut.map(|step| STEPS[step])
    );

    let status = run_child(&path, "publish", STEPS[publish_cut]);
    assert_eq!(
        status.signal(),
        Some(SIGABRT),
        "{label}: the publish must be killed at its boundary ({status:?})"
    );
    if let Some(resume_cut) = resume_cut {
        let status = run_child(&path, "reopen", STEPS[resume_cut]);
        // Once the marker is renamed only the sentinel is left and the reopen
        // has no boundary to be killed at.
        if publish_cut >= MARKER_RENAMED {
            assert!(status.success(), "{label}: {status:?}");
        } else {
            assert_eq!(
                status.signal(),
                Some(SIGABRT),
                "{label}: the resume must be killed at its boundary ({status:?})"
            );
        }
    }
    Cut {
        path,
        predecessor_inode,
        stage_inode,
        committed: publish_cut != 0,
        label,
    }
}

/// Reopens through the complete structural walk and requires one whole state.
fn assert_whole_state(cut: &Cut, stage_has_derived: bool) {
    let path = &cut.path;
    let label = format!("derived={stage_has_derived} {}", cut.label);
    let stage = follower_online_migration_stage_path(path, operation());
    drop(open_follower(path));
    let origin = derived_origin(path);
    if cut.committed {
        assert_eq!(
            inode(path),
            cut.stage_inode,
            "{label}: the stage base is the follower"
        );
        if stage_has_derived {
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
    } else {
        // Before the commit point the predecessor and its sidecar are intact
        // and the stage is still a discardable sibling.
        assert_eq!(inode(path), cut.predecessor_inode, "{label}");
        assert_eq!(origin.as_deref(), Some("predecessor"), "{label}");
        assert_eq!(inode(&stage), cut.stage_inode, "{label}");
        discard_follower_online_migration_stage(path, operation()).unwrap();
        drop(open_follower(path));
    }
    assert_eq!(stage_leftovers(path), Vec::<String>::new(), "{label}");
}

fn every_publish_cut(stage_has_derived: bool) {
    let template = Template::new("follower-cutover-publish-kill", stage_has_derived);
    for publish_cut in 0..STEPS.len() {
        assert_whole_state(&cut(&template, publish_cut, None), stage_has_derived);
    }
}

fn every_resume_cut(stage_has_derived: bool) {
    let template = Template::new("follower-cutover-resume-kill", stage_has_derived);
    for publish_cut in 1..STEPS.len() {
        // A second kill during the resume, at or after the first; the resume
        // never repeats the intent write or the base rename.
        for resume_cut in publish_cut.max(2)..STEPS.len() {
            assert_whole_state(
                &cut(&template, publish_cut, Some(resume_cut)),
                stage_has_derived,
            );
        }
    }
}

#[test]
fn killed_publish_with_a_stage_derived_sidecar_reopens_whole_at_every_boundary() {
    every_publish_cut(true);
}

#[test]
fn killed_publish_without_a_stage_derived_sidecar_reopens_whole_at_every_boundary() {
    every_publish_cut(false);
}

#[test]
fn killed_resume_with_a_stage_derived_sidecar_reopens_whole_at_every_boundary() {
    every_resume_cut(true);
}

#[test]
fn killed_resume_without_a_stage_derived_sidecar_reopens_whole_at_every_boundary() {
    every_resume_cut(false);
}

#[test]
fn garbage_cutover_sentinel_is_treated_as_absent_after_a_kill() {
    let template = Template::new("follower-cutover-garbage-sentinel", true);
    for garbage in [&b""[..], b"not a sentinel", b"RFCUTIX\x01\x01"] {
        // Killed with the stage sidecar already promoted and the marker not
        // yet renamed: only the sentinel says the promoted sidecar is new.
        let cut = cut(&template, 2, None);
        assert_eq!(derived_origin(&cut.path).as_deref(), Some("stage"));
        std::fs::write(sentinel_path(&cut.path), garbage).unwrap();
        // Without a readable sentinel the resume cannot tell the promoted
        // sidecar from the predecessor's, so it discards the rebuildable file
        // instead of refusing the open or keeping a possibly stale one.
        drop(open_follower(&cut.path));
        assert_eq!(inode(&cut.path), cut.stage_inode, "{garbage:?}");
        assert_eq!(derived_origin(&cut.path), None, "{garbage:?}");
        assert_eq!(
            stage_leftovers(&cut.path),
            Vec::<String>::new(),
            "{garbage:?}"
        );
    }
}

#[test]
fn unknown_version_cutover_sentinel_refuses_the_open_after_a_kill() {
    let template = Template::new("follower-cutover-unknown-sentinel", true);
    // A later format version, and a v1 sentinel with a flag this binary does
    // not know.
    for unknown in [&b"RFCUTIN\x02\x01"[..], b"RFCUTIN\x02", b"RFCUTIN\x01\x04"] {
        let cut = cut(&template, 2, None);
        let sentinel = sentinel_path(&cut.path);
        let recorded = std::fs::read(&sentinel).unwrap();
        std::fs::write(&sentinel, unknown).unwrap();
        let before = stage_leftovers(&cut.path);

        let refused = RedbFollowerStore::open(&cut.path);
        assert!(
            refused.is_err(),
            "{unknown:?}: an unknown sentinel version must refuse the open"
        );
        // The refusal discarded nothing.
        assert_eq!(std::fs::read(&sentinel).unwrap(), unknown, "{unknown:?}");
        assert_eq!(stage_leftovers(&cut.path), before, "{unknown:?}");
        assert_eq!(
            derived_origin(&cut.path).as_deref(),
            Some("stage"),
            "{unknown:?}"
        );

        // With the recorded sentinel back, the same store resumes whole.
        std::fs::write(&sentinel, recorded).unwrap();
        assert_whole_state(&cut, true);
    }
}
