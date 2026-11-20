#![forbid(unsafe_code)]

//! Repository-local scratch placement and lifecycle for this crate's unit
//! tests.
//!
//! Storage tests never allocate under the ambient temp directory (enforced by
//! `tests/architecture.rs`); everything lives below
//! `target/riffdb-test-data/storage-redb-unit/<pid-namespace>`. [`ScopedDirectory`] scopes one
//! test's database and every side file it grows (journal, checkpoint, spare,
//! durable-format marker, …) to a single directory removed on `Drop` — pass,
//! fail, or panic — so cleanup never depends on a hand-maintained file list.
//! Directory names embed the owning pid; creation sweeps sibling scopes whose
//! pid is dead, bounding what interrupted runs can accumulate. The 24-hour
//! staleness belt outranks liveness: a scope idle for over a day is swept
//! even if its owner is still alive (the price of closing the pid-reuse
//! leak), so a long-lived process must keep touching its scope.
//!
//! This intentionally mirrors `riffdb_testkit::scratch::ScratchDir`; the
//! testkit itself depends on this crate, so the storage layer keeps a local
//! copy instead of importing it back (dependency cycle).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

/// Leading component of every unit-test scope directory.
const SCOPE_PREFIX: &str = "scope-";

/// Age beyond which a scope is swept even if its embedded pid looks alive
/// (pid-reuse belt, mirrored from `riffdb-bench-root`).
const MAX_STALE_AGE: Duration = Duration::from_secs(24 * 60 * 60);

static NEXT_SCOPE: AtomicU64 = AtomicU64::new(1);

pub(crate) fn root() -> PathBuf {
    // RAM-backed when available (riffdb_bench_root::test_data_root); benchmarks,
    // not tests, measure the device.
    let root = riffdb_bench_root::test_data_root(
        "storage-redb-unit",
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/riffdb-test-data/storage-redb-unit"),
    );
    // A pid is meaningful only inside its PID namespace. Independent sandbox
    // runs share this checkout but cannot observe each other's /proc entries.
    // Sweeping a shared flat root would delete another run's live databases.
    #[cfg(target_os = "linux")]
    let root = namespace_root(
        &root,
        &fs::read_link("/proc/self/ns/pid").expect("read test process PID namespace"),
    );
    fs::create_dir_all(&root).expect("create repository-local redb test root");
    fs::canonicalize(root).expect("canonicalize repository-local redb test root")
}

pub(crate) fn disk_root() -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/riffdb-test-data/storage-redb-unit");
    #[cfg(target_os = "linux")]
    let root = namespace_root(
        &root,
        &fs::read_link("/proc/self/ns/pid").expect("read test process PID namespace"),
    );
    fs::create_dir_all(&root).expect("create repository-local redb disk test root");
    fs::canonicalize(root).expect("canonicalize repository-local redb disk test root")
}

#[cfg(target_os = "linux")]
fn namespace_root(root: &Path, namespace: &Path) -> PathBuf {
    let id = namespace
        .to_str()
        .and_then(|name| name.strip_prefix("pid:["))
        .and_then(|name| name.strip_suffix(']'))
        .filter(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
        .expect("kernel PID namespace identity");
    root.join(format!("pidns-{id}"))
}

/// One unit test's scratch scope: `<root>/scope-<label>-<pid>-<n>`, removed
/// recursively on `Drop`.
#[derive(Debug)]
pub(crate) struct ScopedDirectory(PathBuf);

impl ScopedDirectory {
    /// Creates a fresh scope under the configured test scratch root (RAM when
    /// `RIFFDB_TEST_DATA_ROOT` points to tmpfs) after sweeping dead-pid siblings.
    pub(crate) fn new(label: &str) -> Self {
        Self::create_in(root(), label)
    }

    /// Creates a fresh scope forced onto real disk (ext4/local FS), for tests
    /// that exercise filesystem-specific ioctls such as `SourceStagingDiskJob`.
    pub(crate) fn new_on_disk(label: &str) -> Self {
        Self::create_in(disk_root(), label)
    }

    fn create_in(root: PathBuf, label: &str) -> Self {
        #[cfg(unix)]
        {
            let _ = rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o077));
        }
        sweep_stale_scopes(&root);
        // Retry on AlreadyExists: after pid reuse a stale scope carrying our
        // pid survives the sweep, and inheriting it would make a test
        // non-hermetic. Terminates because the ordinal is monotonic.
        loop {
            let ordinal = NEXT_SCOPE.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!(
                "{SCOPE_PREFIX}{label}-{}-{ordinal}",
                std::process::id()
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("create unit test scope directory: {error}"),
            }
        }
    }

    /// Joins a file name onto the scope.
    pub(crate) fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for ScopedDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Removes `scope-…-<pid>-<n>` siblings whose pid is dead or whose mtime is
/// older than 24 hours. Best-effort: failures only lose hygiene, never tests.
fn sweep_stale_scopes(root: &Path) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(pid) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(SCOPE_PREFIX))
            .and_then(extract_scope_pid)
        else {
            continue;
        };
        if pid == std::process::id() {
            continue;
        }
        let pid_dead = !Path::new("/proc").join(pid.to_string()).exists();
        let too_old = entry
            .metadata()
            .ok()
            .and_then(|meta| meta.modified().ok())
            .and_then(|mtime| now.duration_since(mtime).ok())
            .is_some_and(|age| age > MAX_STALE_AGE);
        if pid_dead || too_old {
            match fs::remove_dir_all(&path) {
                Ok(()) => eprintln!(
                    "riffdb-storage-redb: swept stale unit scope {} \
                     (pid_dead={pid_dead} too_old={too_old})",
                    path.display()
                ),
                Err(error) => eprintln!(
                    "riffdb-storage-redb: failed to sweep {}: {error}",
                    path.display()
                ),
            }
        }
    }
}

/// Strict `…-<pid>-<ordinal>` tail parse; anything else is not ours to sweep.
fn extract_scope_pid(tail: &str) -> Option<u32> {
    let mut parts = tail.rsplit('-');
    let ordinal = parts.next()?;
    let pid = parts.next()?;
    if ordinal.is_empty() || !ordinal.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    pid.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Mutex;

    #[cfg(target_os = "linux")]
    #[test]
    fn stale_scope_cleanup_never_inspects_a_foreign_pid_namespace() {
        let host = ScopedDirectory::new("namespace-isolation");
        let own = namespace_root(&host.0, Path::new("pid:[100]"));
        let foreign = namespace_root(&host.0, Path::new("pid:[200]"));
        // The same PID may be dead here and alive in the other sandbox.
        let local_dead = own.join("scope-fixture-999999-1");
        let foreign_live = foreign.join("scope-fixture-999999-1");
        fs::create_dir_all(&local_dead).unwrap();
        fs::create_dir_all(&foreign_live).unwrap();
        fs::write(foreign_live.join("db.redb"), b"live foreign database").unwrap();
        sweep_stale_scopes(&own);
        assert!(!local_dead.exists());
        assert_eq!(
            fs::read(foreign_live.join("db.redb")).unwrap(),
            b"live foreign database"
        );
    }

    /// Falsifiability for the guard itself: cleanup must happen on the panic
    /// path. With `Drop` neutered this observes the leak and fails.
    #[test]
    fn panicking_test_body_still_removes_the_scope() {
        let observed = Mutex::new(Option::<PathBuf>::None);
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let scope = ScopedDirectory::new("panic-proof");
            fs::write(scope.join("db.redb"), b"payload").expect("write evidence");
            fs::write(scope.join("db.redb.riffjournal"), b"side file").expect("side file");
            *observed.lock().expect("record path") = Some(scope.0.clone());
            panic!("simulated unit test failure inside the scope");
        }));
        assert!(outcome.is_err(), "the scoped body must have panicked");
        let path = observed
            .into_inner()
            .expect("path mutex")
            .expect("path recorded before the panic");
        assert!(
            !path.exists(),
            "unit scope {} must be removed on the panic path",
            path.display()
        );
    }

    #[test]
    fn sweep_removes_dead_pid_scopes_and_keeps_live_and_foreign_entries() {
        // Host the fixture inside a scope so this test cleans after itself;
        // the sweep under test runs against that inner root.
        let host = ScopedDirectory::new("sweep-host");
        let inner_root = host.join("inner-root");
        fs::create_dir(&inner_root).expect("inner root");
        // Mirror riffdb-bench-root: a very high never-started pid reads dead.
        let dead = inner_root.join("scope-dead-999999-1");
        let live = inner_root.join(format!("scope-live-{}-2", std::process::id()));
        let init = inner_root.join("scope-init-1-3");
        let foreign = inner_root.join("keep-me");
        let malformed = inner_root.join("scope-malformed-notapid-4");
        for dir in [&dead, &live, &init, &foreign, &malformed] {
            fs::create_dir(dir).expect("seed sweep candidate");
        }
        sweep_stale_scopes(&inner_root);
        assert!(!dead.exists(), "dead-pid scope must be swept");
        assert!(live.exists(), "own-pid scope must survive");
        assert!(init.exists(), "live foreign-pid scope must survive");
        assert!(foreign.exists(), "non-scope names are never touched");
        assert!(malformed.exists(), "unparseable names are never touched");
    }

    /// Kill-path pin: merely constructing a scope must reap a dead session's
    /// orphan under the shared unit root. With the construction-time sweep
    /// call deleted, this test fails — the direct-call sweep test above
    /// cannot catch that, because it exercises the sweep on an inner root.
    #[test]
    fn constructing_a_scope_reaps_a_dead_sessions_orphan() {
        let orphan = root().join("scope-kill-pin-999999-1");
        fs::create_dir(&orphan).expect("seed dead-pid orphan");
        fs::write(orphan.join("db.redb"), b"leak").expect("seed leaked database");

        let _fresh = ScopedDirectory::new("kill-pin");
        assert!(
            !orphan.exists(),
            "constructing a scope must sweep the dead session's orphan"
        );
    }
}
