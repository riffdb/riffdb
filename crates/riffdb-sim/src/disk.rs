//! The simulated storage medium: durable/volatile images plus a seeded fault
//! schedule (`SIM-002`), with every operation and fault decision folded into
//! the versioned trace chain (`SIM-001`).

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};

use crate::rng::SplitMix64;
use crate::trace::{TraceHash, fnv1a64};

// Trace event tags. Stable within one `TRACE_FORMAT_VERSION`. The operation
// tags double as operation-kind discriminators inside refusal events (stale
// handle, closed handle, out of range, capacity), so refusals are
// self-sufficient trace entries.
pub(crate) const TRACE_LEN: u64 = 1;
pub(crate) const TRACE_READ: u64 = 2;
pub(crate) const TRACE_WRITE: u64 = 3;
pub(crate) const TRACE_SET_LEN: u64 = 4;
pub(crate) const TRACE_SYNC: u64 = 5;
pub(crate) const TRACE_CLOSE: u64 = 6;
const TRACE_CRASH: u64 = 7;
const TRACE_RECOVER_BEGIN: u64 = 8;
const TRACE_RECOVER_DECISION: u64 = 9;
const TRACE_RECOVER_END: u64 = 10;
const TRACE_TRANSIENT_ERROR: u64 = 11;
const TRACE_CAPACITY_EXHAUSTED: u64 = 12;
const TRACE_STALE_HANDLE: u64 = 13;
const TRACE_OUT_OF_RANGE: u64 = 14;
const TRACE_FAULTS_TOGGLED: u64 = 15;
const TRACE_CAPACITY_CHANGED: u64 = 16;
const TRACE_SCHEDULE_CHANGED: u64 = 17;
const TRACE_CLOSED_REFUSAL: u64 = 18;
// Media (journal side-file) events, trace format version 3. Media reads and
// writes reuse TRACE_READ / TRACE_WRITE / TRACE_SET_LEN with the same
// parameter shape as the backend operations; the tags below cover the
// namespace surface the engine backend never touches.
pub(crate) const TRACE_MEDIA_PROBE: u64 = 19;
pub(crate) const TRACE_MEDIA_OPEN: u64 = 20;
pub(crate) const TRACE_MEDIA_CREATE: u64 = 21;
pub(crate) const TRACE_MEDIA_REMOVE: u64 = 22;
pub(crate) const TRACE_MEDIA_RENAME: u64 = 23;
pub(crate) const TRACE_MEDIA_PARENT_SYNC: u64 = 24;
pub(crate) const TRACE_MEDIA_SYNC: u64 = 25;
const TRACE_MEDIA_NOT_FOUND: u64 = 26;
const TRACE_MEDIA_ALREADY_EXISTS: u64 = 27;
const TRACE_MEDIA_DIRECTORY_OPEN: u64 = 28;
const TRACE_MEDIA_DIRECTORY_NEXT: u64 = 29;
const TRACE_MEDIA_NOT_A_DIRECTORY: u64 = 30;

// Recovery decisions for one unsynced mutation.
const DECISION_KEEP: u64 = 0;
const DECISION_DROP: u64 = 1;
const DECISION_TORN_PREFIX: u64 = 2;

/// Seeded fault schedule configuration. All arms draw from the same seed, so
/// one `u64` replays the complete schedule.
#[derive(Clone, Debug)]
pub struct FaultConfig {
    /// Seed for the fault-schedule PRNG stream.
    pub seed: u64,
    /// Torn-write granularity in bytes: on crash, a torn unsynced write keeps
    /// a prefix that is a whole number of granules. Defaults to 512.
    pub torn_write_granularity: u64,
    /// Half-open range the schedule draws `operations-until-crash` from after
    /// every recovery. `None` disables scheduled crashes; explicit
    /// [`SimDisk::crash`] calls remain available.
    pub crash_after_operations: Option<(u64, u64)>,
    /// Denominator `d` of the per-write/per-sync transient-error probability
    /// `1/d`. Zero disables transient errors.
    pub transient_error_denominator: u64,
    /// Total capacity across all simulated files. Growth beyond it fails with
    /// a storage-full error. `None` means unbounded.
    pub capacity_bytes: Option<u64>,
}

impl FaultConfig {
    /// A schedule with every fault arm disabled: a plain deterministic disk.
    #[must_use]
    pub const fn quiet(seed: u64) -> Self {
        Self {
            seed,
            torn_write_granularity: 512,
            crash_after_operations: None,
            transient_error_denominator: 0,
            capacity_bytes: None,
        }
    }
}

/// Counters proving which fault arms actually fired for a seed. A fault kind
/// no seed can reach would make `SIM-002` evidence vacuous; sweep tests assert
/// these stay live.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultCounters {
    /// Acknowledged writes.
    pub writes: u64,
    /// Acknowledged syncs (volatile image folded into the durable image).
    pub syncs: u64,
    /// Acknowledged reads.
    pub reads: u64,
    /// Crashes, scheduled or explicit.
    pub crashes: u64,
    /// Completed [`SimDisk::recover_after_crash`] calls.
    pub recoveries: u64,
    /// Injected transient write/sync errors.
    pub transient_errors: u64,
    /// Rejected growth beyond the configured capacity.
    pub capacity_rejections: u64,
    /// Unsynced mutations kept whole during crash recovery.
    pub torn_kept: u64,
    /// Unsynced mutations dropped whole during crash recovery.
    pub torn_dropped: u64,
    /// Unsynced writes kept as a granule prefix during crash recovery.
    pub torn_truncated: u64,
}

#[derive(Clone, Debug)]
enum Mutation {
    Write { offset: u64, data: Vec<u8> },
    SetLen { len: u64 },
}

/// Seed-drawn fate of one unsynced mutation at crash recovery.
enum RecoveryDecision {
    Keep,
    Drop,
    TornPrefix(u64),
}

#[derive(Clone, Debug, Default)]
struct SimFile {
    /// Contents as of the last acknowledged sync.
    durable: Vec<u8>,
    /// Contents as seen by readers: durable plus unsynced mutations.
    volatile: Vec<u8>,
    /// Ordered unsynced mutations; each faces an independent keep, drop, or
    /// prefix-truncate decision on crash.
    unsynced: Vec<Mutation>,
}

#[derive(Clone, Debug)]
struct DiskInner {
    files: BTreeMap<String, SimFile>,
    config: FaultConfig,
    rng: SplitMix64,
    trace: TraceHash,
    counters: FaultCounters,
    crashed: bool,
    /// Bumped on every recovery; handles from earlier epochs fail closed.
    epoch: u64,
    /// Remaining countable operations before the next scheduled crash.
    operations_until_crash: Option<u64>,
    faults_enabled: bool,
}

impl DiskInner {
    fn fold_name(&mut self, file: &str) {
        self.trace.fold_u64(file.len() as u64);
        self.trace.fold_bytes(file.as_bytes());
    }

    /// Folds a self-sufficient out-of-range refusal: operation kind, offset,
    /// and length, so the chain does not depend on refusals being derivable
    /// from prior events.
    fn fold_out_of_range(&mut self, file: &str, operation: u64, offset: u64, length: u64) {
        self.trace.fold_u64(TRACE_OUT_OF_RANGE);
        self.fold_name(file);
        self.trace.fold_u64(operation);
        self.trace.fold_u64(offset);
        self.trace.fold_u64(length);
    }

    /// Folds a self-sufficient missing-file refusal for a media operation.
    fn fold_media_not_found(&mut self, file: &str, operation: u64) {
        self.trace.fold_u64(TRACE_MEDIA_NOT_FOUND);
        self.fold_name(file);
        self.trace.fold_u64(operation);
    }

    fn draw_crash_countdown(&mut self) -> Option<u64> {
        let (low, high) = self.config.crash_after_operations?;
        assert!(
            low < high,
            "crash_after_operations must be a nonempty range"
        );
        Some(low + self.rng.next_below(high - low))
    }

    /// Injects the transient-error and scheduled-crash arms for one countable
    /// operation. `Err` means the operation must not be applied.
    fn fault_gate(&mut self, transient_eligible: bool) -> Result<(), io::Error> {
        if !self.faults_enabled {
            return Ok(());
        }
        if transient_eligible && self.rng.chance(1, self.config.transient_error_denominator) {
            self.counters.transient_errors += 1;
            self.trace.fold_u64(TRACE_TRANSIENT_ERROR);
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "simulated transient storage error",
            ));
        }
        if let Some(remaining) = self.operations_until_crash.as_mut() {
            if *remaining == 0 {
                self.crash();
                return Err(crashed_error());
            }
            *remaining -= 1;
        }
        Ok(())
    }

    fn crash(&mut self) {
        self.crashed = true;
        self.counters.crashes += 1;
        self.trace.fold_u64(TRACE_CRASH);
        self.trace.fold_u64(self.epoch);
    }

    fn total_volatile_bytes(&self) -> u64 {
        self.files
            .values()
            .map(|file| file.volatile.len() as u64)
            .sum()
    }
}

fn crashed_error() -> io::Error {
    io::Error::other("simulated disk crashed; outstanding handles fail closed")
}

fn media_not_found_error() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "simulated media file not found")
}

fn media_already_exists_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        "simulated media file already exists",
    )
}

fn media_eof_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "simulated media read beyond end of file",
    )
}

fn stale_error() -> io::Error {
    io::Error::other("simulated disk handle predates the last crash recovery")
}

fn out_of_range_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "simulated access beyond file length",
    )
}

/// A simulated disk holding named files, each with a durable image (contents
/// as of the last acknowledged sync) and a volatile image (unsynced writes).
///
/// `write` mutates the volatile image, `sync` folds volatile into durable, and
/// `read` sees volatile-over-durable. [`SimDisk::crash`] is a first-class
/// operation: outstanding handles fail closed until
/// [`SimDisk::recover_after_crash`] resolves every unsynced mutation with a
/// seeded keep/drop/prefix-truncate decision and opens a fresh handle epoch.
#[derive(Clone, Debug)]
pub struct SimDisk {
    inner: Arc<Mutex<DiskInner>>,
}

impl SimDisk {
    /// Creates a disk with the given fault schedule.
    #[must_use]
    pub fn new(config: FaultConfig) -> Self {
        assert!(
            config.torn_write_granularity > 0,
            "torn_write_granularity must be nonzero"
        );
        let mut inner = DiskInner {
            files: BTreeMap::new(),
            rng: SplitMix64::new(config.seed),
            config,
            trace: TraceHash::new(),
            counters: FaultCounters::default(),
            crashed: false,
            epoch: 0,
            operations_until_crash: None,
            faults_enabled: true,
        };
        inner.operations_until_crash = inner.draw_crash_countdown();
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, DiskInner> {
        self.inner
            .lock()
            .expect("simulated disk lock poisoned by a panicking test")
    }

    /// Current handle epoch; recovery bumps it so stale handles fail closed.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.lock().epoch
    }

    /// Deep-copies the simulated disk (files, PRNG state, trace chain,
    /// counters, and schedule) into an independent `SimDisk` instance so crash
    /// sweeps can reuse an expensive fixture setup without sharing mutable state.
    #[must_use]
    pub fn fork(&self) -> Self {
        let cloned = self.lock().clone();
        Self {
            inner: Arc::new(Mutex::new(cloned)),
        }
    }

    /// Creates an independent `SimDisk` containing only the synced durable
    /// bytes of every file on this disk, initialized with `config`.
    ///
    /// Used both to stamp out per-node disks from a synced template and to
    /// inspect durable state independently of live handles.
    #[must_use]
    pub fn fork_durable(&self, config: FaultConfig) -> Self {
        assert!(
            config.torn_write_granularity > 0,
            "torn_write_granularity must be nonzero"
        );
        let guard = self.lock();
        let files = guard
            .files
            .iter()
            .map(|(name, file)| {
                (
                    name.clone(),
                    SimFile {
                        durable: file.durable.clone(),
                        volatile: file.durable.clone(),
                        unsynced: Vec::new(),
                    },
                )
            })
            .collect();
        drop(guard);
        let mut inner = DiskInner {
            files,
            rng: SplitMix64::new(config.seed),
            config,
            trace: TraceHash::new(),
            counters: FaultCounters::default(),
            crashed: false,
            epoch: 0,
            operations_until_crash: None,
            faults_enabled: true,
        };
        inner.operations_until_crash = inner.draw_crash_countdown();
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    /// Whether the disk is crashed and awaiting recovery.
    #[must_use]
    pub fn is_crashed(&self) -> bool {
        self.lock().crashed
    }

    /// Digest of the versioned trace chain over every operation and fault
    /// decision so far.
    #[must_use]
    pub fn trace_digest(&self) -> u64 {
        self.lock().trace.digest()
    }

    /// Counters of operations and fired fault arms.
    #[must_use]
    pub fn counters(&self) -> FaultCounters {
        self.lock().counters
    }

    /// Enables or disables the seeded fault arms (crash schedule, transient
    /// errors). Deterministic campaigns use this to guarantee termination;
    /// the toggle itself is traced.
    pub fn set_faults_enabled(&self, enabled: bool) {
        let mut inner = self.lock();
        inner.faults_enabled = enabled;
        inner.trace.fold_u64(TRACE_FAULTS_TOGGLED);
        inner.trace.fold_u64(u64::from(enabled));
    }

    /// Changes the configured capacity (the simulated operator adding or
    /// removing space). Capacity exhaustion is state-derived rather than
    /// schedule-drawn, so recovery from a full disk needs this seam. The
    /// change itself is traced.
    pub fn set_capacity_bytes(&self, capacity: Option<u64>) {
        let mut inner = self.lock();
        inner.config.capacity_bytes = capacity;
        inner.trace.fold_u64(TRACE_CAPACITY_CHANGED);
        inner.trace.fold_u64(capacity.unwrap_or(u64::MAX));
    }

    /// Replaces the crash schedule and immediately redraws the countdown, so
    /// a campaign can aim crashes at a specific window (for example the
    /// recovery reopen reads). The change itself is traced.
    pub fn set_crash_after_operations(&self, range: Option<(u64, u64)>) {
        let mut inner = self.lock();
        inner.config.crash_after_operations = range;
        inner.operations_until_crash = inner.draw_crash_countdown();
        inner.trace.fold_u64(TRACE_SCHEDULE_CHANGED);
        let (low, high) = range.unwrap_or((u64::MAX, u64::MAX));
        inner.trace.fold_u64(low);
        inner.trace.fold_u64(high);
    }

    /// Total unsynced mutations across all files: the exact torn-decision
    /// candidate set a crash at this moment would hand to recovery (test
    /// oracle surface; untraced, like the image accessors).
    #[must_use]
    pub fn unsynced_mutation_count(&self) -> u64 {
        self.lock()
            .files
            .values()
            .map(|file| file.unsynced.len() as u64)
            .sum()
    }

    /// Copy of a file's durable image (test oracle surface).
    #[must_use]
    pub fn durable_bytes(&self, file: &str) -> Vec<u8> {
        self.lock()
            .files
            .get(file)
            .map(|state| state.durable.clone())
            .unwrap_or_default()
    }

    /// Copy of a file's volatile image (test oracle surface).
    #[must_use]
    pub fn volatile_bytes(&self, file: &str) -> Vec<u8> {
        self.lock()
            .files
            .get(file)
            .map(|state| state.volatile.clone())
            .unwrap_or_default()
    }

    /// Crashes the disk: outstanding handles fail closed until recovery.
    pub fn crash(&self) {
        let mut inner = self.lock();
        if !inner.crashed {
            inner.crash();
        }
    }

    /// Resolves the crash: every unsynced mutation is independently kept,
    /// dropped, or prefix-truncated at the configured granularity; volatile
    /// images are rebuilt from the surviving durable images; a fresh handle
    /// epoch opens. Panics if the disk is not crashed — recovering a healthy
    /// disk is a harness bug.
    pub fn recover_after_crash(&self) {
        let mut inner = self.lock();
        assert!(inner.crashed, "recover_after_crash requires a crashed disk");
        inner.trace.fold_u64(TRACE_RECOVER_BEGIN);
        let granularity = inner.config.torn_write_granularity;
        let names: Vec<String> = inner.files.keys().cloned().collect();
        for name in names {
            let mut file = inner
                .files
                .remove(&name)
                .expect("file present while recovering");
            let mutations = std::mem::take(&mut file.unsynced);
            for (index, mutation) in mutations.into_iter().enumerate() {
                let decision = match &mutation {
                    Mutation::Write { data, .. } => match inner.rng.next_below(4) {
                        // Writes: keep 2/4, drop 1/4, prefix-truncate 1/4.
                        0 | 1 => RecoveryDecision::Keep,
                        2 => RecoveryDecision::Drop,
                        _ => {
                            let granules = (data.len() as u64).div_ceil(granularity).max(1);
                            RecoveryDecision::TornPrefix(
                                inner.rng.next_below(granules) * granularity,
                            )
                        }
                    },
                    // Length changes are metadata: they survive whole or not
                    // at all (keep 1/2, drop 1/2).
                    Mutation::SetLen { .. } => {
                        if inner.rng.next_below(2) == 0 {
                            RecoveryDecision::Keep
                        } else {
                            RecoveryDecision::Drop
                        }
                    }
                };
                let (decision_tag, kept_bytes) = match decision {
                    RecoveryDecision::Keep => {
                        inner.counters.torn_kept += 1;
                        (
                            DECISION_KEEP,
                            apply_kept_mutation(&mut file, &mutation, u64::MAX),
                        )
                    }
                    RecoveryDecision::Drop => {
                        inner.counters.torn_dropped += 1;
                        (DECISION_DROP, 0)
                    }
                    RecoveryDecision::TornPrefix(kept) => {
                        inner.counters.torn_truncated += 1;
                        (
                            DECISION_TORN_PREFIX,
                            apply_kept_mutation(&mut file, &mutation, kept),
                        )
                    }
                };
                inner.trace.fold_u64(TRACE_RECOVER_DECISION);
                inner.trace.fold_u64(index as u64);
                inner.trace.fold_u64(decision_tag);
                inner.trace.fold_u64(kept_bytes);
            }
            file.volatile = file.durable.clone();
            inner.files.insert(name, file);
        }
        inner.crashed = false;
        inner.epoch += 1;
        inner.counters.recoveries += 1;
        inner.operations_until_crash = inner.draw_crash_countdown();
        let epoch = inner.epoch;
        inner.trace.fold_u64(TRACE_RECOVER_END);
        inner.trace.fold_u64(epoch);
    }

    pub(crate) fn guarded_len(&self, epoch: u64, file: &str) -> Result<u64, io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_LEN)?;
        let length = inner
            .files
            .get(file)
            .map_or(0, |state| state.volatile.len() as u64);
        inner.trace.fold_u64(TRACE_LEN);
        inner.fold_name(file);
        inner.trace.fold_u64(length);
        Ok(length)
    }

    pub(crate) fn guarded_read(
        &self,
        epoch: u64,
        file: &str,
        offset: u64,
        out: &mut [u8],
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_READ)?;
        // Reads count toward the crash schedule so crashes can land inside a
        // recovery/reopen window, not only between workload writes.
        inner.fault_gate(false)?;
        let state = inner.files.entry(file.to_owned()).or_default();
        let volatile_len = state.volatile.len() as u64;
        let out_of_range = offset
            .checked_add(out.len() as u64)
            .is_none_or(|end| end > volatile_len);
        if out_of_range {
            inner.fold_out_of_range(file, TRACE_READ, offset, out.len() as u64);
            return Err(out_of_range_error());
        }
        let offset = usize::try_from(offset).expect("bounded by volatile length");
        out.copy_from_slice(&state.volatile[offset..offset + out.len()]);
        let digest = fnv1a64(out);
        inner.counters.reads += 1;
        inner.trace.fold_u64(TRACE_READ);
        inner.fold_name(file);
        inner.trace.fold_u64(offset as u64);
        inner.trace.fold_u64(out.len() as u64);
        inner.trace.fold_u64(digest);
        Ok(())
    }

    pub(crate) fn guarded_write(
        &self,
        epoch: u64,
        file: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_WRITE)?;
        inner.fault_gate(true)?;
        let state = inner.files.entry(file.to_owned()).or_default();
        let volatile_len = state.volatile.len() as u64;
        // Beyond-length writes mirror redb's in-memory backend contract: the
        // engine always grows the file through `set_len` before writing.
        let out_of_range = offset
            .checked_add(data.len() as u64)
            .is_none_or(|end| end > volatile_len);
        if out_of_range {
            inner.fold_out_of_range(file, TRACE_WRITE, offset, data.len() as u64);
            return Err(out_of_range_error());
        }
        let start = usize::try_from(offset).expect("bounded by volatile length");
        state.volatile[start..start + data.len()].copy_from_slice(data);
        state.unsynced.push(Mutation::Write {
            offset,
            data: data.to_vec(),
        });
        let digest = fnv1a64(data);
        inner.counters.writes += 1;
        inner.trace.fold_u64(TRACE_WRITE);
        inner.fold_name(file);
        inner.trace.fold_u64(offset);
        inner.trace.fold_u64(data.len() as u64);
        inner.trace.fold_u64(digest);
        Ok(())
    }

    pub(crate) fn guarded_set_len(
        &self,
        epoch: u64,
        file: &str,
        len: u64,
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_SET_LEN)?;
        let current = inner
            .files
            .get(file)
            .map_or(0, |state| state.volatile.len() as u64);
        if let Some(capacity) = inner.config.capacity_bytes
            && len > current
            && inner.total_volatile_bytes() + (len - current) > capacity
        {
            inner.counters.capacity_rejections += 1;
            inner.trace.fold_u64(TRACE_CAPACITY_EXHAUSTED);
            inner.fold_name(file);
            inner.trace.fold_u64(TRACE_SET_LEN);
            inner.trace.fold_u64(len);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "simulated disk capacity exhausted",
            ));
        }
        inner.fault_gate(false)?;
        let state = inner.files.entry(file.to_owned()).or_default();
        let Ok(target) = usize::try_from(len) else {
            inner.fold_out_of_range(file, TRACE_SET_LEN, 0, len);
            return Err(out_of_range_error());
        };
        // Growth zero-initializes, per the redb StorageBackend contract.
        state.volatile.resize(target, 0);
        state.unsynced.push(Mutation::SetLen { len });
        inner.trace.fold_u64(TRACE_SET_LEN);
        inner.fold_name(file);
        inner.trace.fold_u64(len);
        Ok(())
    }

    pub(crate) fn guarded_sync(&self, epoch: u64, file: &str) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_SYNC)?;
        // A crash at the sync boundary strikes before the fold: the sync is
        // not acknowledged and its mutations stay torn-write candidates.
        inner.fault_gate(true)?;
        let state = inner.files.entry(file.to_owned()).or_default();
        flush_unsynced_to_durable(state);
        inner.counters.syncs += 1;
        inner.trace.fold_u64(TRACE_SYNC);
        inner.fold_name(file);
        Ok(())
    }

    /// Folds a refusal issued by an already-closed backend handle. The
    /// refusal never reaches the guarded operations, so it carries its own
    /// discriminator and the refused operation kind; it consumes no fault
    /// randomness and is legal in any disk state.
    pub(crate) fn trace_closed_refusal(&self, file: &str, operation: u64) {
        let mut inner = self.lock();
        inner.trace.fold_u64(TRACE_CLOSED_REFUSAL);
        inner.fold_name(file);
        inner.trace.fold_u64(operation);
    }

    pub(crate) fn trace_close(&self, epoch: u64, file: &str) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_CLOSE)?;
        inner.trace.fold_u64(TRACE_CLOSE);
        inner.fold_name(file);
        Ok(())
    }

    // --- Journal media surface (trace format version 3) -------------------
    //
    // The operations below model the side-file namespace the journal media
    // port needs: existence probes, open/create/remove/rename, parent
    // directory syncs, and cursor-free positional plus caller-cursored
    // sequential data access. Data mutations share the durable/volatile/
    // unsynced machinery (and therefore the crash torn-write decisions) with
    // the backend surface. Namespace mutations (create/remove/rename) are
    // modeled as immediately durable: a crash can still land AT any namespace
    // operation through the fault gate (refusing it with all earlier
    // operations applied), but an acknowledged namespace change is never
    // reverted by recovery. Exploring lost-but-acknowledged renames needs a
    // directory journal with its own durable image — future SimDisk work,
    // out of SIM-B scope.

    /// Existence-and-length probe (`stat`). Returns the volatile length when
    /// the file exists. Traced; consumes no fault randomness.
    pub(crate) fn media_probe(&self, epoch: u64, file: &str) -> Result<Option<u64>, io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_MEDIA_PROBE)?;
        let length = inner
            .files
            .get(file)
            .map(|state| state.volatile.len() as u64);
        inner.trace.fold_u64(TRACE_MEDIA_PROBE);
        inner.fold_name(file);
        inner
            .trace
            .fold_u64(length.map_or(0, |length| length.saturating_add(1)));
        Ok(length)
    }

    pub(crate) fn media_directory_open(&self, epoch: u64, directory: &str) -> io::Result<()> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, directory, TRACE_MEDIA_DIRECTORY_OPEN)?;
        if inner.files.contains_key(directory) {
            inner.trace.fold_u64(TRACE_MEDIA_NOT_A_DIRECTORY);
            inner.fold_name(directory);
            inner.trace.fold_u64(TRACE_MEDIA_DIRECTORY_OPEN);
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                "not a directory",
            ));
        }
        // The simulator represents directories implicitly through descendant
        // files. One ordered lookup proves this directory exists; it does not
        // manufacture an empty directory when the requested parent is absent.
        let prefix = if matches!(directory, "" | ".") {
            String::new()
        } else {
            format!("{}/", directory.trim_end_matches('/'))
        };
        if !inner
            .files
            .range(prefix.clone()..)
            .next()
            .is_some_and(|(name, _)| name.starts_with(&prefix))
        {
            inner.fold_media_not_found(directory, TRACE_MEDIA_DIRECTORY_OPEN);
            return Err(media_not_found_error());
        }
        inner.fault_gate(false)?;
        inner.trace.fold_u64(TRACE_MEDIA_DIRECTORY_OPEN);
        inner.fold_name(directory);
        Ok(())
    }

    /// One namespace lookup, retaining only the caller's last name. No snapshot
    /// vector of the file population is allocated by a directory handle.
    pub(crate) fn media_directory_next(
        &self,
        epoch: u64,
        directory: &str,
        after: Option<(&str, bool)>,
    ) -> io::Result<Option<(String, String, bool)>> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let prefix = if matches!(directory, "" | ".") {
            String::new()
        } else {
            format!("{}/", directory.trim_end_matches('/'))
        };
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, directory, TRACE_MEDIA_DIRECTORY_NEXT)?;
        let lower = after.map_or(Included(prefix.as_str()), |(name, inclusive)| {
            if inclusive {
                Included(name)
            } else {
                Excluded(name)
            }
        });
        let next = inner
            .files
            .range::<str, _>((lower, Unbounded))
            .next()
            .filter(|(name, _)| name.starts_with(&prefix))
            .map(|(name, _)| {
                let relative = &name[prefix.len()..];
                if let Some((directory, _)) = relative.split_once('/') {
                    // '/' precedes '0': this inclusive boundary skips the whole
                    // subtree but preserves a sibling named exactly `<dir>0`.
                    (directory.to_owned(), format!("{prefix}{directory}0"), true)
                } else {
                    (relative.to_owned(), name.clone(), false)
                }
            });
        inner.trace.fold_u64(TRACE_MEDIA_DIRECTORY_NEXT);
        inner.fold_name(directory);
        inner.trace.fold_u64(u64::from(after.is_some()));
        if let Some((after, inclusive)) = after {
            inner.fold_name(after);
            inner.trace.fold_u64(u64::from(inclusive));
        }
        inner.trace.fold_u64(u64::from(next.is_some()));
        if let Some((entry, boundary, inclusive)) = &next {
            inner.fold_name(entry);
            inner.fold_name(boundary);
            inner.trace.fold_u64(u64::from(*inclusive));
        }
        Ok(next)
    }

    /// Opens an existing file; fails closed with `NotFound` when absent.
    pub(crate) fn media_open(&self, epoch: u64, file: &str, write: bool) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_MEDIA_OPEN)?;
        if !inner.files.contains_key(file) {
            inner.fold_media_not_found(file, TRACE_MEDIA_OPEN);
            return Err(media_not_found_error());
        }
        inner.fault_gate(false)?;
        inner.trace.fold_u64(TRACE_MEDIA_OPEN);
        inner.fold_name(file);
        inner.trace.fold_u64(u64::from(write));
        Ok(())
    }

    /// Creates a new empty file; `create_new` exclusivity fails closed with
    /// `AlreadyExists`.
    pub(crate) fn media_create_new(&self, epoch: u64, file: &str) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_MEDIA_CREATE)?;
        if inner.files.contains_key(file) {
            // Self-sufficient refusal: class discriminator, name, and the
            // refused operation kind, mirroring `fold_media_not_found`.
            inner.trace.fold_u64(TRACE_MEDIA_ALREADY_EXISTS);
            inner.fold_name(file);
            inner.trace.fold_u64(TRACE_MEDIA_CREATE);
            return Err(media_already_exists_error());
        }
        inner.fault_gate(false)?;
        inner.files.insert(file.to_owned(), SimFile::default());
        inner.trace.fold_u64(TRACE_MEDIA_CREATE);
        inner.fold_name(file);
        Ok(())
    }

    /// Removes a file; `NotFound` when absent.
    pub(crate) fn media_remove(&self, epoch: u64, file: &str) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_MEDIA_REMOVE)?;
        if !inner.files.contains_key(file) {
            inner.fold_media_not_found(file, TRACE_MEDIA_REMOVE);
            return Err(media_not_found_error());
        }
        inner.fault_gate(false)?;
        inner.files.remove(file);
        inner.trace.fold_u64(TRACE_MEDIA_REMOVE);
        inner.fold_name(file);
        Ok(())
    }

    /// Atomically renames `from` over `to`, replacing any existing `to`.
    pub(crate) fn media_rename(&self, epoch: u64, from: &str, to: &str) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, from, TRACE_MEDIA_RENAME)?;
        let Some(file) = inner.files.remove(from) else {
            inner.fold_media_not_found(from, TRACE_MEDIA_RENAME);
            return Err(media_not_found_error());
        };
        if let Err(error) = inner.fault_gate(false) {
            // A refused rename leaves the source in place, exactly as a
            // crashed real rename that never reached the directory.
            inner.files.insert(from.to_owned(), file);
            return Err(error);
        }
        inner.files.insert(to.to_owned(), file);
        inner.trace.fold_u64(TRACE_MEDIA_RENAME);
        inner.fold_name(from);
        inner.fold_name(to);
        Ok(())
    }

    /// Parent-directory sync (`fdatasync`/`fsync` on the directory handle).
    /// Namespace changes are already durable in this model, so the operation
    /// is a traced, fault-eligible synchronization point only.
    pub(crate) fn media_parent_sync(
        &self,
        epoch: u64,
        directory: &str,
        all: bool,
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, directory, TRACE_MEDIA_PARENT_SYNC)?;
        inner.fault_gate(true)?;
        inner.trace.fold_u64(TRACE_MEDIA_PARENT_SYNC);
        inner.fold_name(directory);
        inner.trace.fold_u64(u64::from(all));
        Ok(())
    }

    /// Handle length (`fstat`); `NotFound` once the name is gone.
    pub(crate) fn media_len(&self, epoch: u64, file: &str) -> Result<u64, io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_LEN)?;
        let Some(length) = inner
            .files
            .get(file)
            .map(|state| state.volatile.len() as u64)
        else {
            inner.fold_media_not_found(file, TRACE_LEN);
            return Err(media_not_found_error());
        };
        inner.trace.fold_u64(TRACE_LEN);
        inner.fold_name(file);
        inner.trace.fold_u64(length);
        Ok(length)
    }

    /// Positional exact read; short reads fail with `UnexpectedEof`.
    pub(crate) fn media_read_exact_at(
        &self,
        epoch: u64,
        file: &str,
        offset: u64,
        out: &mut [u8],
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_READ)?;
        inner.fault_gate(false)?;
        if !inner.files.contains_key(file) {
            inner.fold_media_not_found(file, TRACE_READ);
            return Err(media_not_found_error());
        }
        let volatile_len = inner
            .files
            .get(file)
            .map_or(0, |state| state.volatile.len() as u64);
        let out_of_range = offset
            .checked_add(out.len() as u64)
            .is_none_or(|end| end > volatile_len);
        if out_of_range {
            inner.fold_out_of_range(file, TRACE_READ, offset, out.len() as u64);
            return Err(media_eof_error());
        }
        let start = usize::try_from(offset).expect("bounded by volatile length");
        let state = inner.files.get(file).expect("presence checked above");
        out.copy_from_slice(&state.volatile[start..start + out.len()]);
        let digest = fnv1a64(out);
        inner.counters.reads += 1;
        inner.trace.fold_u64(TRACE_READ);
        inner.fold_name(file);
        inner.trace.fold_u64(offset);
        inner.trace.fold_u64(out.len() as u64);
        inner.trace.fold_u64(digest);
        Ok(())
    }

    /// Sequential read at a caller-held cursor; returns the bytes read,
    /// `Ok(0)` at end of file, matching `std::io::Read::read`.
    pub(crate) fn media_read_sequential(
        &self,
        epoch: u64,
        file: &str,
        cursor: u64,
        out: &mut [u8],
    ) -> Result<usize, io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_READ)?;
        inner.fault_gate(false)?;
        if !inner.files.contains_key(file) {
            inner.fold_media_not_found(file, TRACE_READ);
            return Err(media_not_found_error());
        }
        let state = inner.files.get(file).expect("presence checked above");
        let volatile_len = state.volatile.len() as u64;
        let available = volatile_len.saturating_sub(cursor);
        let count = usize::try_from(available.min(out.len() as u64))
            .expect("bounded by the caller's buffer");
        let start = usize::try_from(cursor.min(volatile_len)).expect("bounded by volatile length");
        out[..count].copy_from_slice(&state.volatile[start..start + count]);
        let digest = fnv1a64(&out[..count]);
        inner.counters.reads += 1;
        inner.trace.fold_u64(TRACE_READ);
        inner.fold_name(file);
        inner.trace.fold_u64(cursor);
        inner.trace.fold_u64(count as u64);
        inner.trace.fold_u64(digest);
        Ok(count)
    }

    /// Positional complete write. Writes beyond the current length extend the
    /// file (recorded as a length change plus a write, so crash recovery
    /// resolves the extension and the payload independently, as on a real
    /// medium where the covering length change may not survive).
    pub(crate) fn media_write_at(
        &self,
        epoch: u64,
        file: &str,
        offset: u64,
        data: &[u8],
    ) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_WRITE)?;
        if !inner.files.contains_key(file) {
            inner.fold_media_not_found(file, TRACE_WRITE);
            return Err(media_not_found_error());
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "media write overflow"))?;
        let volatile_len = inner
            .files
            .get(file)
            .map_or(0, |state| state.volatile.len() as u64);
        if let Some(capacity) = inner.config.capacity_bytes
            && end > volatile_len
            && inner.total_volatile_bytes() + (end - volatile_len) > capacity
        {
            inner.counters.capacity_rejections += 1;
            inner.trace.fold_u64(TRACE_CAPACITY_EXHAUSTED);
            inner.fold_name(file);
            inner.trace.fold_u64(TRACE_WRITE);
            inner.trace.fold_u64(end);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "simulated disk capacity exhausted",
            ));
        }
        inner.fault_gate(true)?;
        if end > volatile_len {
            let target = usize::try_from(end).expect("media write accepted within capacity");
            let state = inner.files.get_mut(file).expect("presence checked above");
            state.volatile.resize(target, 0);
            state.unsynced.push(Mutation::SetLen { len: end });
            inner.trace.fold_u64(TRACE_SET_LEN);
            inner.fold_name(file);
            inner.trace.fold_u64(end);
        }
        let start = usize::try_from(offset).expect("bounded by extended length");
        let state = inner.files.get_mut(file).expect("presence checked above");
        state.volatile[start..start + data.len()].copy_from_slice(data);
        state.unsynced.push(Mutation::Write {
            offset,
            data: data.to_vec(),
        });
        let digest = fnv1a64(data);
        inner.counters.writes += 1;
        inner.trace.fold_u64(TRACE_WRITE);
        inner.fold_name(file);
        inner.trace.fold_u64(offset);
        inner.trace.fold_u64(data.len() as u64);
        inner.trace.fold_u64(digest);
        Ok(())
    }

    /// File sync (`fdatasync`/`fsync`): folds the volatile image into the
    /// durable image, exactly like a backend sync.
    pub(crate) fn media_sync(&self, epoch: u64, file: &str, all: bool) -> Result<(), io::Error> {
        let mut inner = self.lock();
        check_epoch(&mut inner, epoch, file, TRACE_MEDIA_SYNC)?;
        inner.fault_gate(true)?;
        if let Some(state) = inner.files.get_mut(file) {
            flush_unsynced_to_durable(state);
        }
        inner.counters.syncs += 1;
        inner.trace.fold_u64(TRACE_MEDIA_SYNC);
        inner.fold_name(file);
        inner.trace.fold_u64(u64::from(all));
        Ok(())
    }
}

/// Applies the pending unsynced mutations into `state.durable` in place instead
/// of cloning the entire volatile file buffer on every sync.
fn flush_unsynced_to_durable(state: &mut SimFile) {
    for mutation in state.unsynced.drain(..) {
        match mutation {
            Mutation::SetLen { len } => {
                let target = usize::try_from(len).expect("set_len accepted within capacity");
                state.durable.resize(target, 0);
            }
            Mutation::Write { offset, data } => {
                let start = usize::try_from(offset).expect("bounded by volatile length");
                state.durable[start..start + data.len()].copy_from_slice(&data);
            }
        }
    }
    debug_assert_eq!(state.durable.len(), state.volatile.len());
}

/// Applies the kept portion of one recovered mutation to the durable image and
/// returns the number of bytes applied. Writes landing beyond the surviving
/// file length are clamped: their covering length change did not survive, so
/// the orphaned tail is unreachable, exactly as on a real medium.
fn apply_kept_mutation(file: &mut SimFile, mutation: &Mutation, kept_limit: u64) -> u64 {
    match mutation {
        Mutation::SetLen { len } => {
            let target = usize::try_from(*len).expect("set_len accepted within capacity");
            file.durable.resize(target, 0);
            *len
        }
        Mutation::Write { offset, data } => {
            let kept = (data.len() as u64).min(kept_limit);
            let durable_len = file.durable.len() as u64;
            if *offset >= durable_len {
                return 0;
            }
            let writable = kept.min(durable_len - *offset);
            let start = usize::try_from(*offset).expect("bounded by durable length");
            let end = start + usize::try_from(writable).expect("bounded by durable length");
            file.durable[start..end]
                .copy_from_slice(&data[..usize::try_from(writable).expect("bounded slice")]);
            writable
        }
    }
}

fn check_epoch(
    inner: &mut DiskInner,
    epoch: u64,
    file: &str,
    operation: u64,
) -> Result<(), io::Error> {
    if inner.crashed {
        inner.trace.fold_u64(TRACE_STALE_HANDLE);
        inner.fold_name(file);
        inner.trace.fold_u64(operation);
        return Err(crashed_error());
    }
    if epoch != inner.epoch {
        inner.trace.fold_u64(TRACE_STALE_HANDLE);
        inner.fold_name(file);
        inner.trace.fold_u64(operation);
        return Err(stale_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::TraceHash;

    /// Mirrors `DiskInner::fold_name` for expected-stream construction.
    fn fold_name(chain: &mut TraceHash, name: &str) {
        chain.fold_u64(name.len() as u64);
        chain.fold_bytes(name.as_bytes());
    }

    /// Encoding pin for the media refusal events: the exact fold streams of
    /// an `AlreadyExists` refusal and a `NotFound` refusal, rebuilt manually
    /// from the tag constants. Deleting or reordering ANY fold in either
    /// refusal branch — including the class discriminator alone — reds this
    /// test, which digest-inequality tests over real histories cannot
    /// guarantee (no two reachable operation histories align byte-for-byte
    /// around a single missing fold). This is the falsifier behind the
    /// class-divergence case in `tests/trace_sensitivity.rs`.
    #[test]
    fn media_refusal_events_fold_their_class_name_and_operation() {
        let name = "/journal/side-file";

        // AlreadyExists: one acknowledged create, then a refused create.
        let disk = SimDisk::new(FaultConfig::quiet(41));
        let epoch = disk.epoch();
        disk.media_create_new(epoch, name).expect("first create");
        assert_eq!(
            disk.media_create_new(epoch, name)
                .expect_err("exclusive create refuses")
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        let mut expected = TraceHash::new();
        expected.fold_u64(TRACE_MEDIA_CREATE);
        fold_name(&mut expected, name);
        expected.fold_u64(TRACE_MEDIA_ALREADY_EXISTS);
        fold_name(&mut expected, name);
        expected.fold_u64(TRACE_MEDIA_CREATE);
        assert_eq!(
            disk.trace_digest(),
            expected.digest(),
            "the AlreadyExists refusal must fold class, name, and operation"
        );

        // NotFound: a refused open of an absent file.
        let disk = SimDisk::new(FaultConfig::quiet(42));
        let epoch = disk.epoch();
        assert_eq!(
            disk.media_open(epoch, name, false)
                .expect_err("open of a missing file refuses")
                .kind(),
            io::ErrorKind::NotFound
        );
        let mut expected = TraceHash::new();
        expected.fold_u64(TRACE_MEDIA_NOT_FOUND);
        fold_name(&mut expected, name);
        expected.fold_u64(TRACE_MEDIA_OPEN);
        assert_eq!(
            disk.trace_digest(),
            expected.digest(),
            "the NotFound refusal must fold class, name, and operation"
        );
    }

    /// The two refusal classes must be distinguishable in the chain even for
    /// the same name: their expected streams differ exactly in the class
    /// discriminator and operation kind.
    #[test]
    fn refusal_classes_are_distinct_chain_encodings() {
        let name = "/journal/side-file";
        let mut already_exists = TraceHash::new();
        already_exists.fold_u64(TRACE_MEDIA_ALREADY_EXISTS);
        fold_name(&mut already_exists, name);
        already_exists.fold_u64(TRACE_MEDIA_CREATE);
        let mut not_found = TraceHash::new();
        not_found.fold_u64(TRACE_MEDIA_NOT_FOUND);
        fold_name(&mut not_found, name);
        not_found.fold_u64(TRACE_MEDIA_CREATE);
        assert_ne!(already_exists.digest(), not_found.digest());
    }

    #[test]
    fn incremental_sync_matches_full_volatile_image_across_writes_and_truncations() {
        fn apply_mutation(file: &mut SimFile, mutation: Mutation) {
            match &mutation {
                Mutation::Write { offset, data } => {
                    let start = usize::try_from(*offset).unwrap();
                    let end = start + data.len();
                    if file.volatile.len() < end {
                        file.volatile.resize(end, 0);
                        file.unsynced.push(Mutation::SetLen { len: end as u64 });
                    }
                    file.volatile[start..end].copy_from_slice(data);
                }
                Mutation::SetLen { len } => {
                    file.volatile.resize(*len as usize, 0);
                }
            }
            file.unsynced.push(mutation);
        }

        let mut file = SimFile::default();
        apply_mutation(
            &mut file,
            Mutation::Write {
                offset: 4,
                data: b"alpha".to_vec(),
            },
        );
        apply_mutation(
            &mut file,
            Mutation::Write {
                offset: 20,
                data: b"omega".to_vec(),
            },
        );
        apply_mutation(&mut file, Mutation::SetLen { len: 12 });
        apply_mutation(
            &mut file,
            Mutation::Write {
                offset: 8,
                data: b"beta-tail".to_vec(),
            },
        );
        apply_mutation(&mut file, Mutation::SetLen { len: 32 });
        let expected_before = file.volatile.clone();
        flush_unsynced_to_durable(&mut file);
        assert!(file.unsynced.is_empty());
        assert_eq!(file.durable, expected_before);
        assert_eq!(file.durable, file.volatile);

        // Second sync cycle shrinking below previous durable length.
        apply_mutation(&mut file, Mutation::SetLen { len: 6 });
        apply_mutation(
            &mut file,
            Mutation::Write {
                offset: 0,
                data: b"Z".to_vec(),
            },
        );
        let expected_after = file.volatile.clone();
        flush_unsynced_to_durable(&mut file);
        assert!(file.unsynced.is_empty());
        assert_eq!(file.durable, expected_after);
        assert_eq!(file.durable, file.volatile);
    }

    #[test]
    fn fork_produces_completely_independent_disk_state() {
        let base = SimDisk::new(FaultConfig::quiet(77));
        let epoch = base.epoch();
        let name = "/db/file";
        base.media_create_new(epoch, name).unwrap();
        base.media_write_at(epoch, name, 0, b"baseline-data")
            .unwrap();
        base.media_sync(epoch, name, true).unwrap();
        let base_digest = base.trace_digest();
        let base_counters = base.counters();

        let forked = base.fork();
        let fork_epoch = forked.epoch();
        forked
            .media_write_at(fork_epoch, name, 0, b"MUTATED!!")
            .unwrap();
        forked.media_sync(fork_epoch, name, true).unwrap();
        forked.crash();

        assert!(!base.is_crashed());
        assert_eq!(base.trace_digest(), base_digest);
        assert_eq!(base.counters(), base_counters);
        let mut buf = [0u8; 13];
        base.media_read_exact_at(epoch, name, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"baseline-data");
    }
}
