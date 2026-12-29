//! Per-database storage, request-rate, and concurrency resource enforcement.

use super::*;
use std::fs;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use riffdb_errors::PublicError;
use riffdb_service::{
    DatabaseResourceAdmissionPort, operation_grows_authoritative_storage,
    operation_is_exempt_from_resource_limits, operation_uses_write_rate_bucket,
};
use riffdb_types::ServiceOperationV1;

/// Minimum configurable per-database storage quota (`64 KiB`).
pub(crate) const MIN_STORAGE_QUOTA_BYTES: u64 = 64 * 1024;
/// Maximum configurable per-database request rate (`1,000,000` RPS).
pub(crate) const MAX_RATE_LIMIT_RPS: u32 = 1_000_000;
/// Maximum configurable blocking worker threads per database.
pub(crate) const MAX_BLOCKING_WORKER_THREADS: u16 = 8;
/// Maximum configurable blocking port operations per database.
pub(crate) const MAX_BLOCKING_PORT_OPERATIONS: u16 = 256;
/// Maximum configurable commit coordinator workload capacity per database.
pub(crate) const MAX_COORDINATOR_WORKLOAD_CAPACITY: u16 = 4_096;
/// Maximum configurable idle hibernation window per database (`24` hours).
pub(crate) const MAX_IDLE_HIBERNATE_SECONDS: u64 = 86_400;

const TOKENS_PER_OPERATION: u128 = 1_000_000_000;
const MAX_QUOTA_DIRECTORY_DEPTH: usize = 8;
const MAX_QUOTA_DIRECTORY_ENTRIES: usize = 4_096;
/// Bounded TTL cache for storage-quota filesystem accounting so hot write paths
/// avoid re-walking directories on every RPC while enforcing quotas promptly.
pub(crate) const STORAGE_QUOTA_CACHE_TTL: Duration = Duration::from_millis(250);

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LimitsDocument {
    max_storage_bytes: Option<u64>,
    max_write_rps: Option<u32>,
    write_burst: Option<u32>,
    max_read_rps: Option<u32>,
    read_burst: Option<u32>,
    max_blocking_operations: Option<u16>,
    blocking_worker_threads: Option<u16>,
    max_coordinator_capacity: Option<u16>,
    extent_profile: Option<String>,
    cache_profile: Option<String>,
    idle_hibernate_seconds: Option<u64>,
}

impl fmt::Debug for LimitsDocument {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LimitsDocument([CONFIGURED])")
    }
}

/// Validated token-bucket rate and burst ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RateBucketConfig {
    rate_per_second: NonZeroU32,
    burst: NonZeroU32,
}

#[cfg(test)]
impl RateBucketConfig {
    pub(crate) const fn rate_per_second(self) -> NonZeroU32 {
        self.rate_per_second
    }

    pub(crate) const fn burst(self) -> NonZeroU32 {
        self.burst
    }
}

/// Paired immutable storage allocation and cache sizing profiles for a database.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DatabaseStorageProfiles {
    pub(crate) extent_profile: riffdb_storage_redb::JournalExtentProfile,
    pub(crate) cache_profile: riffdb_storage_redb::RedbCacheProfile,
}

/// Validated per-database storage, request-rate, and concurrency bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DatabaseLimitsConfig {
    max_storage_bytes: Option<NonZeroU64>,
    write_rate: Option<RateBucketConfig>,
    read_rate: Option<RateBucketConfig>,
    max_blocking_operations: NonZeroU16,
    blocking_worker_threads: NonZeroU16,
    max_coordinator_capacity: Option<NonZeroU16>,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
    idle_hibernate: Option<Duration>,
}

impl Default for DatabaseLimitsConfig {
    fn default() -> Self {
        Self {
            max_storage_bytes: None,
            write_rate: None,
            read_rate: None,
            max_blocking_operations: NonZeroU16::new(MAX_BLOCKING_PORT_OPERATIONS)
                .unwrap_or(NonZeroU16::MIN),
            blocking_worker_threads: NonZeroU16::new(MAX_BLOCKING_WORKER_THREADS)
                .unwrap_or(NonZeroU16::MIN),
            max_coordinator_capacity: None,
            extent_profile: riffdb_storage_redb::JournalExtentProfile::Standard,
            cache_profile: riffdb_storage_redb::RedbCacheProfile::Standard,
            idle_hibernate: None,
        }
    }
}

impl DatabaseLimitsConfig {
    pub(crate) const fn max_storage_bytes(self) -> Option<NonZeroU64> {
        self.max_storage_bytes
    }

    #[cfg(test)]
    pub(crate) const fn write_rate(self) -> Option<RateBucketConfig> {
        self.write_rate
    }

    #[cfg(test)]
    pub(crate) const fn read_rate(self) -> Option<RateBucketConfig> {
        self.read_rate
    }

    pub(crate) const fn max_blocking_operations(self) -> NonZeroU16 {
        self.max_blocking_operations
    }

    pub(crate) const fn blocking_worker_threads(self) -> NonZeroU16 {
        self.blocking_worker_threads
    }

    pub(crate) const fn max_coordinator_capacity(self) -> Option<NonZeroU16> {
        self.max_coordinator_capacity
    }

    pub(crate) const fn extent_profile(self) -> riffdb_storage_redb::JournalExtentProfile {
        self.extent_profile
    }

    pub(crate) const fn cache_profile(self) -> riffdb_storage_redb::RedbCacheProfile {
        self.cache_profile
    }

    pub(crate) const fn storage_profiles(self) -> DatabaseStorageProfiles {
        DatabaseStorageProfiles {
            extent_profile: self.extent_profile,
            cache_profile: self.cache_profile,
        }
    }

    pub(crate) const fn idle_hibernate(self) -> Option<Duration> {
        self.idle_hibernate
    }

    /// Returns true when all immutable (non-hot-reloadable) limit fields match.
    ///
    /// Soft fields (`max_storage_bytes`, `write_rate`, `read_rate`) may be
    /// updated online without restarting (`ADR-0445` Decision 2).
    pub(crate) fn immutable_fields_equal(self, other: Self) -> bool {
        self.max_blocking_operations == other.max_blocking_operations
            && self.blocking_worker_threads == other.blocking_worker_threads
            && self.max_coordinator_capacity == other.max_coordinator_capacity
            && self.extent_profile == other.extent_profile
            && self.cache_profile == other.cache_profile
            && self.idle_hibernate == other.idle_hibernate
    }
}

pub(super) fn parse_limits(
    document: Option<LimitsDocument>,
) -> Result<DatabaseLimitsConfig, ServerConfigError> {
    let Some(document) = document else {
        return Ok(DatabaseLimitsConfig::default());
    };
    let max_storage_bytes = match document.max_storage_bytes {
        Some(bytes) => {
            let nonzero =
                NonZeroU64::new(bytes).ok_or(ServerConfigError::InvalidLimitsConfiguration)?;
            if nonzero.get() < MIN_STORAGE_QUOTA_BYTES {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            Some(nonzero)
        }
        None => None,
    };
    let write_rate = parse_rate_bucket(document.max_write_rps, document.write_burst)?;
    let read_rate = parse_rate_bucket(document.max_read_rps, document.read_burst)?;
    let max_blocking_operations = match document.max_blocking_operations {
        Some(operations) => {
            let nonzero =
                NonZeroU16::new(operations).ok_or(ServerConfigError::InvalidLimitsConfiguration)?;
            if nonzero.get() > MAX_BLOCKING_PORT_OPERATIONS {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            nonzero
        }
        None => NonZeroU16::new(MAX_BLOCKING_PORT_OPERATIONS).unwrap_or(NonZeroU16::MIN),
    };
    let blocking_worker_threads = match document.blocking_worker_threads {
        Some(threads) => {
            let nonzero =
                NonZeroU16::new(threads).ok_or(ServerConfigError::InvalidLimitsConfiguration)?;
            if nonzero.get() > MAX_BLOCKING_WORKER_THREADS
                || nonzero.get() > max_blocking_operations.get()
            {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            nonzero
        }
        None => {
            let default_threads = MAX_BLOCKING_WORKER_THREADS.min(max_blocking_operations.get());
            NonZeroU16::new(default_threads).unwrap_or(NonZeroU16::MIN)
        }
    };
    let max_coordinator_capacity = match document.max_coordinator_capacity {
        Some(capacity) => {
            let nonzero =
                NonZeroU16::new(capacity).ok_or(ServerConfigError::InvalidLimitsConfiguration)?;
            if nonzero.get() > MAX_COORDINATOR_WORKLOAD_CAPACITY {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            Some(nonzero)
        }
        None => None,
    };
    let extent_profile = match document.extent_profile.as_deref() {
        None | Some("standard") => riffdb_storage_redb::JournalExtentProfile::Standard,
        Some("compact") => riffdb_storage_redb::JournalExtentProfile::Compact,
        Some(_) => return Err(ServerConfigError::InvalidLimitsConfiguration),
    };
    let cache_profile = match document.cache_profile.as_deref() {
        None => riffdb_storage_redb::RedbCacheProfile::Standard,
        Some(raw) => riffdb_storage_redb::RedbCacheProfile::from_name(raw)
            .ok_or(ServerConfigError::InvalidLimitsConfiguration)?,
    };
    let idle_hibernate = match document.idle_hibernate_seconds {
        Some(seconds) => {
            let nonzero =
                NonZeroU64::new(seconds).ok_or(ServerConfigError::InvalidLimitsConfiguration)?;
            if nonzero.get() > MAX_IDLE_HIBERNATE_SECONDS {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            Some(Duration::from_secs(nonzero.get()))
        }
        None => None,
    };
    Ok(DatabaseLimitsConfig {
        max_storage_bytes,
        write_rate,
        read_rate,
        max_blocking_operations,
        blocking_worker_threads,
        max_coordinator_capacity,
        extent_profile,
        cache_profile,
        idle_hibernate,
    })
}

fn parse_rate_bucket(
    rate_per_second: Option<u32>,
    burst: Option<u32>,
) -> Result<Option<RateBucketConfig>, ServerConfigError> {
    match (rate_per_second, burst) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(ServerConfigError::InvalidLimitsConfiguration),
        (Some(rate), burst) => {
            let rate_per_second =
                NonZeroU32::new(rate).ok_or(ServerConfigError::InvalidLimitsConfiguration)?;
            if rate_per_second.get() > MAX_RATE_LIMIT_RPS {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            let burst = match burst {
                Some(raw_burst) => NonZeroU32::new(raw_burst)
                    .ok_or(ServerConfigError::InvalidLimitsConfiguration)?,
                None => rate_per_second,
            };
            if burst.get() > MAX_RATE_LIMIT_RPS {
                return Err(ServerConfigError::InvalidLimitsConfiguration);
            }
            Ok(Some(RateBucketConfig {
                rate_per_second,
                burst,
            }))
        }
    }
}

struct TokenBucketState {
    tokens: u128,
    last_refill: Instant,
}

struct TokenBucket {
    rate_per_second: u128,
    max_tokens: u128,
    state: Mutex<TokenBucketState>,
}

impl TokenBucket {
    fn new(config: RateBucketConfig, now: Instant) -> Self {
        let max_tokens = u128::from(config.burst.get()).saturating_mul(TOKENS_PER_OPERATION);
        Self {
            rate_per_second: u128::from(config.rate_per_second.get()),
            max_tokens,
            state: Mutex::new(TokenBucketState {
                tokens: max_tokens,
                last_refill: now,
            }),
        }
    }

    fn try_acquire(&self, now: Instant) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let elapsed_ns = now.saturating_duration_since(state.last_refill).as_nanos();
        if elapsed_ns > 0 {
            let added = elapsed_ns.saturating_mul(self.rate_per_second);
            state.tokens = state.tokens.saturating_add(added).min(self.max_tokens);
            state.last_refill = now;
        }
        if state.tokens >= TOKENS_PER_OPERATION {
            state.tokens -= TOKENS_PER_OPERATION;
            true
        } else {
            false
        }
    }
}

/// All on-disk paths owned by one hosted database for total storage quota
/// enforcement and Prometheus usage metrics (`ADR-0445` Decision 1).
#[derive(Clone, Debug)]
pub(crate) struct DatabaseDiskPaths {
    database_path: PathBuf,
    control_store_path: PathBuf,
    projections_root: PathBuf,
    outbox_root: Option<PathBuf>,
    backup_root: Option<PathBuf>,
}

/// Categorized on-disk byte accounting for one hosted database.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DatabaseDiskBreakdown {
    pub(crate) authoritative_bytes: u64,
    pub(crate) journal_bytes: u64,
    pub(crate) derived_bytes: u64,
    pub(crate) projections_bytes: u64,
    pub(crate) outbox_bytes: u64,
    pub(crate) backup_bytes: u64,
}

impl DatabaseDiskBreakdown {
    pub(crate) const fn total_bytes(self) -> u64 {
        self.authoritative_bytes
            .saturating_add(self.journal_bytes)
            .saturating_add(self.derived_bytes)
            .saturating_add(self.projections_bytes)
            .saturating_add(self.outbox_bytes)
            .saturating_add(self.backup_bytes)
    }
}

impl DatabaseDiskPaths {
    pub(crate) fn new(
        database_path: PathBuf,
        projections_root: PathBuf,
        outbox_root: Option<PathBuf>,
        backup_root: Option<PathBuf>,
    ) -> Self {
        let control_store_path = riffdb_storage_redb::control_store_path(&database_path);
        Self {
            database_path,
            control_store_path,
            projections_root,
            outbox_root,
            backup_root,
        }
    }

    pub(crate) fn measure(&self) -> DatabaseDiskBreakdown {
        let mut authoritative_bytes = 0_u64;
        for path in authoritative_database_files(&self.database_path) {
            authoritative_bytes = authoritative_bytes.saturating_add(regular_file_len(&path));
        }
        let journal_bytes = journal_and_extent_bytes(&self.database_path);
        let mut derived_bytes = regular_file_len(&append_suffix(&self.database_path, ".derived"))
            .saturating_add(regular_file_len(&self.control_store_path));
        let legacy_control = append_suffix(&self.database_path, ".control.redb");
        if legacy_control != self.control_store_path {
            derived_bytes = derived_bytes.saturating_add(regular_file_len(&legacy_control));
        }
        let projections_bytes = directory_tree_bytes(&self.projections_root);
        let outbox_bytes = self.outbox_root.as_deref().map_or(0, directory_tree_bytes);
        let backup_bytes = self.backup_root.as_deref().map_or(0, directory_tree_bytes);
        DatabaseDiskBreakdown {
            authoritative_bytes,
            journal_bytes,
            derived_bytes,
            projections_bytes,
            outbox_bytes,
            backup_bytes,
        }
    }
}

struct StorageQuotaPaths {
    max_storage_bytes: NonZeroU64,
    paths: DatabaseDiskPaths,
    cache: Mutex<Option<(Instant, u64)>>,
}

impl StorageQuotaPaths {
    fn new(max_storage_bytes: NonZeroU64, paths: DatabaseDiskPaths) -> Self {
        Self {
            max_storage_bytes,
            paths,
            cache: Mutex::new(None),
        }
    }

    fn is_within_quota(&self, now: Instant) -> bool {
        self.observed_storage_bytes(now) < self.max_storage_bytes.get()
    }

    fn observed_storage_bytes(&self, now: Instant) -> u64 {
        {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((measured_at, cached_bytes)) = *guard
                && now.saturating_duration_since(measured_at) < STORAGE_QUOTA_CACHE_TTL
            {
                return cached_bytes;
            }
        }
        let measured = self.paths.measure().total_bytes();
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some((now, measured));
        measured
    }
}

fn append_suffix(database_path: &Path, suffix: &str) -> PathBuf {
    let mut os = database_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn regular_file_len(path: &Path) -> u64 {
    fs::symlink_metadata(path)
        .ok()
        .filter(fs::Metadata::is_file)
        .map_or(0, |meta| meta.len())
}

fn authoritative_database_files(database_path: &Path) -> [PathBuf; 4] {
    [
        database_path.to_path_buf(),
        append_suffix(database_path, ".riffdb-format"),
        append_suffix(database_path, ".riffdb-format-v1"),
        append_suffix(database_path, ".format"),
    ]
}

fn journal_and_extent_bytes(database_path: &Path) -> u64 {
    let Some(file_name) = database_path.file_name().and_then(OsStr::to_str) else {
        return 0;
    };
    let parent = database_path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let riffjournal_prefix = format!("{file_name}.riffjournal");
    let legacy_journal = format!("{file_name}.journal");
    let legacy_extent_prefix = format!("{file_name}.journal.ext.");
    let Ok(entries) = fs::read_dir(parent) else {
        return 0;
    };
    let mut total = 0_u64;
    for entry in entries.take(MAX_QUOTA_DIRECTORY_ENTRIES).flatten() {
        let name = entry.file_name();
        if name.to_str().is_some_and(|text| {
            text.starts_with(&riffjournal_prefix)
                || text == legacy_journal
                || text.starts_with(&legacy_extent_prefix)
        }) && let Ok(metadata) = entry.metadata()
            && metadata.is_file()
        {
            total = total.saturating_add(metadata.len());
        }
    }
    total
}

fn directory_tree_bytes(root: &Path) -> u64 {
    let mut total = 0_u64;
    let mut visited_entries = 0_usize;
    let mut stack = vec![(root.to_path_buf(), 0_usize)];
    while let Some((current, depth)) = stack.pop() {
        if depth > MAX_QUOTA_DIRECTORY_DEPTH || visited_entries >= MAX_QUOTA_DIRECTORY_ENTRIES {
            break;
        }
        let Ok(entries) = fs::read_dir(&current) else {
            continue;
        };
        for entry in entries {
            if visited_entries >= MAX_QUOTA_DIRECTORY_ENTRIES {
                break;
            }
            visited_entries += 1;
            let Ok(entry) = entry else {
                continue;
            };
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_file() {
                if let Ok(metadata) = entry.metadata() {
                    total = total.saturating_add(metadata.len());
                }
            } else if file_type.is_dir() && depth < MAX_QUOTA_DIRECTORY_DEPTH {
                stack.push((entry.path(), depth + 1));
            }
        }
    }
    total
}

struct SoftLimitState {
    storage_quota: Option<StorageQuotaPaths>,
    write_bucket: Option<TokenBucket>,
    read_bucket: Option<TokenBucket>,
}

/// Server-owned runtime enforcer for per-database rate and storage quotas.
/// Supports O(1) atomic online updates of soft limits (`ADR-0445` Decision 2).
pub(crate) struct ServerDatabaseResourceGovernor {
    clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    disk_paths: DatabaseDiskPaths,
    state: RwLock<SoftLimitState>,
}

impl ServerDatabaseResourceGovernor {
    pub(crate) fn new(limits: DatabaseLimitsConfig, disk_paths: DatabaseDiskPaths) -> Self {
        Self::with_clock(limits, disk_paths, Arc::new(Instant::now))
    }

    pub(crate) fn with_clock(
        limits: DatabaseLimitsConfig,
        disk_paths: DatabaseDiskPaths,
        clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Self {
        let now = clock();
        let state = build_soft_limit_state(limits, &disk_paths, now);
        Self {
            clock,
            disk_paths,
            state: RwLock::new(state),
        }
    }

    /// Atomically replaces soft per-database quotas and token buckets online.
    pub(crate) fn update_soft_limits(&self, limits: DatabaseLimitsConfig) {
        let now = (self.clock)();
        let next = build_soft_limit_state(limits, &self.disk_paths, now);
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = next;
    }
}

fn build_soft_limit_state(
    limits: DatabaseLimitsConfig,
    disk_paths: &DatabaseDiskPaths,
    now: Instant,
) -> SoftLimitState {
    SoftLimitState {
        storage_quota: limits
            .max_storage_bytes
            .map(|max_storage_bytes| StorageQuotaPaths::new(max_storage_bytes, disk_paths.clone())),
        write_bucket: limits
            .write_rate
            .map(|config| TokenBucket::new(config, now)),
        read_bucket: limits.read_rate.map(|config| TokenBucket::new(config, now)),
    }
}

impl DatabaseResourceAdmissionPort for ServerDatabaseResourceGovernor {
    fn admit_operation(&self, operation: ServiceOperationV1) -> Result<(), PublicError> {
        if operation_is_exempt_from_resource_limits(operation) {
            return Ok(());
        }
        let state = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.storage_quota.is_none()
            && state.write_bucket.is_none()
            && state.read_bucket.is_none()
        {
            return Ok(());
        }
        let now = (self.clock)();
        if operation_grows_authoritative_storage(operation)
            && let Some(storage_quota) = &state.storage_quota
            && !storage_quota.is_within_quota(now)
        {
            return Err(PublicError::overloaded());
        }
        if operation_uses_write_rate_bucket(operation) {
            if let Some(bucket) = &state.write_bucket
                && !bucket.try_acquire(now)
            {
                return Err(PublicError::overloaded());
            }
        } else if let Some(bucket) = &state.read_bucket
            && !bucket.try_acquire(now)
        {
            return Err(PublicError::overloaded());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    // req: NET-005, PERF-007
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn limits_configuration_validates_bounds_and_defaults_worker_threads_to_blocking_cap() {
        let root = tempfile::tempdir().unwrap();
        let config_path = root.path().join("config.toml");

        let valid = format!(
            "[databases.dev]\npath = '{0}/dev.redb'\nbackup_root = '{0}/dev-backups'\nprojections_root = '{0}/dev-projections'\nenvironment = 'development'\n[databases.dev.limits]\nmax_storage_bytes = 536870912\nmax_write_rps = 50\nwrite_burst = 100\nmax_read_rps = 250\nread_burst = 500\nmax_blocking_operations = 4\nmax_coordinator_capacity = 64\nextent_profile = 'compact'\nidle_hibernate_seconds = 300\n",
            root.path().display()
        );
        fs::write(&config_path, &valid).unwrap();
        let resolved = ServerConfig::resolve(
            ["--config".into(), config_path.clone().into_os_string()],
            &EmptyEnvironment,
            root.path(),
        )
        .expect("valid developer database limits");
        let limits = resolved.databases()[0].limits();
        assert_eq!(limits.max_storage_bytes().unwrap().get(), 536_870_912);
        assert_eq!(limits.write_rate().unwrap().rate_per_second().get(), 50);
        assert_eq!(limits.write_rate().unwrap().burst().get(), 100);
        assert_eq!(limits.read_rate().unwrap().rate_per_second().get(), 250);
        assert_eq!(limits.read_rate().unwrap().burst().get(), 500);
        assert_eq!(limits.max_blocking_operations().get(), 4);
        assert_eq!(limits.blocking_worker_threads().get(), 4);
        assert_eq!(limits.max_coordinator_capacity().unwrap().get(), 64);
        assert_eq!(
            limits.extent_profile(),
            riffdb_storage_redb::JournalExtentProfile::Compact
        );
        assert_eq!(limits.idle_hibernate(), Some(Duration::from_secs(300)));

        for invalid in [
            valid.replace("536870912", "1024"),
            valid.replace("max_write_rps = 50\n", ""),
            valid.replace("max_blocking_operations = 4", "max_blocking_operations = 0"),
            valid.replace(
                "max_blocking_operations = 4",
                "max_blocking_operations = 4\nblocking_worker_threads = 8",
            ),
            valid.replace(
                "max_coordinator_capacity = 64",
                "max_coordinator_capacity = 8192",
            ),
            valid.replace("extent_profile = 'compact'", "extent_profile = 'tiny'"),
            valid.replace("idle_hibernate_seconds = 300", "idle_hibernate_seconds = 0"),
            valid.replace(
                "idle_hibernate_seconds = 300",
                "idle_hibernate_seconds = 86401",
            ),
        ] {
            fs::write(&config_path, invalid).unwrap();
            assert_eq!(
                ServerConfig::resolve(
                    ["--config".into(), config_path.clone().into_os_string()],
                    &EmptyEnvironment,
                    root.path(),
                )
                .unwrap_err(),
                ServerConfigError::InvalidLimitsConfiguration
            );
        }
    }

    #[test]
    fn governor_enforces_token_buckets_and_preserves_reads_and_exports_at_storage_ceiling() {
        let root = tempfile::tempdir().unwrap();
        let db_path = root.path().join("dev.redb");
        let projections_root = root.path().join("projections");
        fs::create_dir_all(&projections_root).unwrap();
        fs::write(&db_path, vec![0_u8; 40 * 1024]).unwrap();

        let now = Arc::new(Mutex::new(Instant::now()));
        let clock_now = Arc::clone(&now);
        let limits = parse_limits(Some(LimitsDocument {
            max_storage_bytes: Some(64 * 1024),
            max_write_rps: Some(2),
            write_burst: Some(2),
            max_read_rps: Some(3),
            read_burst: Some(3),
            max_blocking_operations: Some(16),
            blocking_worker_threads: Some(2),
            max_coordinator_capacity: Some(32),
            extent_profile: Some("compact".to_owned()),
            cache_profile: Some("compact".to_owned()),
            idle_hibernate_seconds: Some(300),
        }))
        .unwrap();
        assert_eq!(
            limits.cache_profile(),
            riffdb_storage_redb::RedbCacheProfile::Compact
        );
        let governor = ServerDatabaseResourceGovernor::with_clock(
            limits,
            DatabaseDiskPaths::new(db_path.clone(), projections_root.clone(), None, None),
            Arc::new(move || *clock_now.lock().unwrap()),
        );

        // Two writes succeed within the burst of 2; third write is rate-limited.
        assert!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .is_ok()
        );
        assert!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .is_ok()
        );
        assert_eq!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .unwrap_err()
                .kind(),
            riffdb_errors::PublicErrorKind::Overloaded
        );

        // Reads use their own independent bucket and remain available while writes are throttled.
        for _ in 0..3 {
            assert!(
                governor
                    .admit_operation(ServiceOperationV1::ExecuteQuery)
                    .is_ok()
            );
        }
        assert_eq!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteQuery)
                .unwrap_err()
                .kind(),
            riffdb_errors::PublicErrorKind::Overloaded
        );
        // Health and statistics probes remain exempt even when both buckets are empty.
        assert!(
            governor
                .admit_operation(ServiceOperationV1::GetHealth)
                .is_ok()
        );
        assert!(
            governor
                .admit_operation(ServiceOperationV1::GetStatistics)
                .is_ok()
        );

        // Advance clock by 2 seconds to refill both token buckets to full burst capacity.
        *now.lock().unwrap() += Duration::from_secs(2);

        // Grow projection storage so total database footprint exceeds the 64 KiB ceiling.
        fs::write(projections_root.join("segment.bin"), vec![0_u8; 32 * 1024]).unwrap();

        // Storage-growing writes fail closed with Overloaded.
        assert_eq!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .unwrap_err()
                .kind(),
            riffdb_errors::PublicErrorKind::Overloaded
        );
        assert_eq!(
            governor
                .admit_operation(ServiceOperationV1::DeployContract)
                .unwrap_err()
                .kind(),
            riffdb_errors::PublicErrorKind::Overloaded
        );

        // Reads, uncertainty recovery, application exports, and capability revocation remain admitted!
        for safe_operation in [
            ServiceOperationV1::ExecuteQuery,
            ServiceOperationV1::ResolveCommandOutcome,
            ServiceOperationV1::RecoverCommandOutcome,
            ServiceOperationV1::StartApplicationExport,
            ServiceOperationV1::GetApplicationExportPage,
            ServiceOperationV1::RevokeCapability,
        ] {
            *now.lock().unwrap() += Duration::from_secs(1);
            assert!(
                governor.admit_operation(safe_operation).is_ok(),
                "{safe_operation:?} must remain admissible at storage ceiling"
            );
        }
    }

    #[test]
    fn disk_accounting_measures_current_files_and_caches_within_ttl() {
        let root = tempfile::tempdir().unwrap();
        let db_path = root.path().join("tenant.redb");
        let projections_root = root.path().join("projections");
        let outbox_root = root.path().join("outbox");
        let backup_root = root.path().join("backups");
        fs::create_dir_all(&projections_root).unwrap();
        fs::create_dir_all(&outbox_root).unwrap();
        fs::create_dir_all(&backup_root).unwrap();

        fs::write(&db_path, vec![0_u8; 4_096]).unwrap();
        fs::write(
            root.path().join("tenant.redb.riffdb-format-v1"),
            vec![0_u8; 512],
        )
        .unwrap();
        fs::write(
            root.path().join("tenant.redb.riffjournal"),
            vec![0_u8; 16_384],
        )
        .unwrap();
        fs::write(
            root.path().join("tenant.redb.riffjournal.checkpoint"),
            vec![0_u8; 2_048],
        )
        .unwrap();
        fs::write(
            root.path()
                .join("tenant.redb.riffjournal.ext.0000000000000001"),
            vec![0_u8; 8_192],
        )
        .unwrap();
        fs::write(root.path().join("tenant.redb.derived"), vec![0_u8; 1_024]).unwrap();
        fs::write(
            riffdb_storage_redb::control_store_path(&db_path),
            vec![0_u8; 3_072],
        )
        .unwrap();
        fs::write(projections_root.join("p.bin"), vec![0_u8; 4_096]).unwrap();
        fs::write(outbox_root.join("o.bin"), vec![0_u8; 2_048]).unwrap();
        fs::write(backup_root.join("b.bin"), vec![0_u8; 8_192]).unwrap();

        // Sibling database files in the same directory MUST NOT leak into tenant's quota.
        fs::write(
            root.path().join("other.redb.riffjournal"),
            vec![0_u8; 100_000],
        )
        .unwrap();

        let disk_paths = DatabaseDiskPaths::new(
            db_path.clone(),
            projections_root,
            Some(outbox_root),
            Some(backup_root.clone()),
        );
        let breakdown = disk_paths.measure();
        assert_eq!(breakdown.authoritative_bytes, 4_096 + 512);
        assert_eq!(breakdown.journal_bytes, 16_384 + 2_048 + 8_192);
        assert_eq!(breakdown.derived_bytes, 1_024 + 3_072);
        assert_eq!(breakdown.projections_bytes, 4_096);
        assert_eq!(breakdown.outbox_bytes, 2_048);
        assert_eq!(breakdown.backup_bytes, 8_192);
        assert_eq!(breakdown.total_bytes(), 49_664);

        // Verify TTL caching: a 64 KiB quota admits writes initially, stays cached
        // for < STORAGE_QUOTA_CACHE_TTL even after disk grows, and trips once TTL elapses.
        let now = Arc::new(Mutex::new(Instant::now()));
        let clock_now = Arc::clone(&now);
        let limits = parse_limits(Some(LimitsDocument {
            max_storage_bytes: Some(64 * 1024),
            ..LimitsDocument::default()
        }))
        .unwrap();
        let governor = ServerDatabaseResourceGovernor::with_clock(
            limits,
            disk_paths,
            Arc::new(move || *clock_now.lock().unwrap()),
        );
        assert!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .is_ok()
        );
        // Push total past 64 KiB while still inside TTL window.
        fs::write(backup_root.join("extra.bin"), vec![0_u8; 32 * 1024]).unwrap();
        *now.lock().unwrap() += Duration::from_millis(50);
        assert!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .is_ok(),
            "within TTL window, quota check must serve cached measurement"
        );
        // Advance past TTL: governor refreshes and fails closed with Overloaded.
        *now.lock().unwrap() += STORAGE_QUOTA_CACHE_TTL;
        assert_eq!(
            governor
                .admit_operation(ServiceOperationV1::ExecuteCommand)
                .unwrap_err()
                .kind(),
            riffdb_errors::PublicErrorKind::Overloaded
        );
    }
}
