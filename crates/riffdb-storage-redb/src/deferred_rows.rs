//! ADR-0420 Amendments 5 and 6: the deferred-rows map.
//!
//! A direct commit writes its `COMMITS` row and none of its `COMMAND_LOCATORS`
//! or `OUTBOX_PENDING` rows. Its writer stages those rows here instead. The
//! map is immutable once published: each publication is a [`Snapshot`] of
//! sorted runs, oldest first, installed atomically with the redb root epoch
//! its rows belong to (see `commit_with_source_custody`). A root captured at a
//! stable epoch carries the snapshot published with it, so no reader sees a
//! segment without its rows or rows without their segment.
//!
//! Only reads of those two tables merge the map over the root, newest run
//! first. A put present in both the map and the root must be byte-equal;
//! otherwise the read is typed corruption. A tombstone hides a root row.
//!
//! A background fold writes the oldest runs into redb in one transaction per
//! batch, advances the `META` fold watermark to the last commit sequence they
//! cover, and publishes a snapshot without them. Every entry the map holds
//! concerns a commit sequence above the watermark, so a store reopened after a
//! crash re-derives exactly the map's rows from `COMMITS`, `OUTBOX` and
//! `OUTBOX_STATUS` past the watermark (Amendment 5 item 3).

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use riffdb_storage_api::{StorageError, StorageErrorKind};

use crate::error::storage_error;
use crate::journal::JournalTable;

/// Fold once the map holds this many entries.
pub(crate) const FOLD_START_ENTRIES: usize = 65_536;
/// At most this many entries of committed runs fold in one transaction.
pub(crate) const FOLD_BATCH_MAX_ENTRIES: usize = 131_072;
/// ADR-0435 Decision 4 (amending ADR-0420 Amendment 7): a Standard store folds
/// its checkpoints' locator rows once the map holds 65,536 entries.
pub(crate) const STANDARD_FOLD_START_ENTRIES: usize = 65_536;
/// A Standard fold writes everything the start bound admits in one sorted
/// transaction: a run is at most half a batch, so twice the bound.
pub(crate) const STANDARD_FOLD_BATCH_MAX_ENTRIES: usize = 2 * STANDARD_FOLD_START_ENTRIES;
/// ADR-0435 Decision 4 (amending ADR-0420 decision 3): at 64 MiB of deferred
/// map bytes a direct writer waits for the fold before it begins.
pub(crate) const WRITER_WAIT_BYTES: usize = 64 * 1024 * 1024;
/// The longest a writer waits for the fold before its begin is unavailable.
const WRITER_WAIT_LIMIT: Duration = Duration::from_secs(30);
/// Accounted bytes per entry beyond its key: the entry, its run slot and
/// allocator overhead.
const ENTRY_OVERHEAD_BYTES: usize = 64;
/// The largest value either table holds: a 15-byte locator record.
const MAX_VALUE_BYTES: usize = crate::command_locators::LOCATOR_VALUE_BYTES;

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

/// One of the two engine-derived tables the map may hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DeferredTable {
    CommandLocators,
    OutboxPending,
}

impl DeferredTable {
    pub(crate) const ALL: [Self; 2] = [Self::CommandLocators, Self::OutboxPending];

    pub(crate) const fn of(table: JournalTable) -> Option<Self> {
        match table {
            JournalTable::CommandLocators => Some(Self::CommandLocators),
            JournalTable::OutboxPending => Some(Self::OutboxPending),
            _ => None,
        }
    }

    const fn slot(self) -> usize {
        match self {
            Self::CommandLocators => 0,
            Self::OutboxPending => 1,
        }
    }

    pub(crate) const fn definition(
        self,
    ) -> redb::TableDefinition<'static, &'static [u8], &'static [u8]> {
        match self {
            Self::CommandLocators => crate::layout::COMMAND_LOCATORS,
            Self::OutboxPending => crate::layout::OUTBOX_PENDING,
        }
    }
}

/// A row value held inline: both tables' values are at most 15 bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Value {
    len: u8,
    bytes: [u8; MAX_VALUE_BYTES],
}

impl Value {
    pub(crate) fn new(value: &[u8]) -> Result<Self, StorageError> {
        if value.len() > MAX_VALUE_BYTES {
            return Err(invariant());
        }
        let mut bytes = [0; MAX_VALUE_BYTES];
        bytes[..value.len()].copy_from_slice(value);
        Ok(Self {
            len: u8::try_from(value.len()).map_err(|_| invariant())?,
            bytes,
        })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
}

/// One staged change: a put, or a tombstone (`None`) hiding a row.
pub(crate) type Change = Option<Value>;

#[derive(Clone, Debug)]
struct Entry {
    prefix: u64,
    key: Arc<[u8]>,
    value: Change,
}

fn key_prefix(key: &[u8]) -> u64 {
    let mut bytes = [0_u8; 8];
    let take = key.len().min(8);
    bytes[..take].copy_from_slice(&key[..take]);
    u64::from_be_bytes(bytes)
}

fn cmp_entry_key(entry: &Entry, target_prefix: u64, key: &[u8]) -> Ordering {
    entry
        .prefix
        .cmp(&target_prefix)
        .then_with(|| entry.key.as_ref().cmp(key))
}

fn entry_bytes(key: &[u8]) -> usize {
    key.len().saturating_add(ENTRY_OVERHEAD_BYTES)
}

/// One immutable sorted run: each table's entries, unique by key.
#[derive(Debug, Default)]
pub(crate) struct Run {
    tables: [Vec<Entry>; 2],
    /// The greatest commit sequence whose segment rows this run holds; zero
    /// when it holds only later status moves.
    last_sequence: u64,
    bytes: usize,
}

impl Run {
    fn entries(&self) -> usize {
        self.tables[0].len().saturating_add(self.tables[1].len())
    }

    fn get(&self, table: DeferredTable, key: &[u8]) -> Option<&Entry> {
        let entries = &self.tables[table.slot()];
        let target_prefix = key_prefix(key);
        entries
            .binary_search_by(|entry| cmp_entry_key(entry, target_prefix, key))
            .ok()
            .map(|index| &entries[index])
    }

    fn bounds(&self, table: DeferredTable, start: &[u8], end: Option<&[u8]>) -> (usize, usize) {
        let entries = &self.tables[table.slot()];
        let start_prefix = key_prefix(start);
        let lo = entries
            .partition_point(|entry| cmp_entry_key(entry, start_prefix, start) == Ordering::Less);
        let hi = end.map_or(entries.len(), |end| {
            let end_prefix = key_prefix(end);
            entries.partition_point(|entry| cmp_entry_key(entry, end_prefix, end) == Ordering::Less)
        });
        (lo, hi.max(lo))
    }

    /// Merges `older` and `newer` into one run; the newer change of a key wins.
    fn merge(older: &Self, newer: &Self) -> Self {
        let mut tables: [Vec<Entry>; 2] = [Vec::new(), Vec::new()];
        let mut bytes = 0_usize;
        for table in DeferredTable::ALL {
            let (a, b) = (&older.tables[table.slot()], &newer.tables[table.slot()]);
            let merged = &mut tables[table.slot()];
            merged.reserve(a.len().saturating_add(b.len()));
            let (mut i, mut j) = (0, 0);
            while i < a.len() || j < b.len() {
                let next = match (a.get(i), b.get(j)) {
                    (Some(x), Some(y)) => {
                        match x.prefix.cmp(&y.prefix).then_with(|| x.key.cmp(&y.key)) {
                            Ordering::Less => {
                                i += 1;
                                x
                            }
                            Ordering::Greater => {
                                j += 1;
                                y
                            }
                            Ordering::Equal => {
                                i += 1;
                                j += 1;
                                y
                            }
                        }
                    }
                    (Some(x), None) => {
                        i += 1;
                        x
                    }
                    (None, Some(y)) => {
                        j += 1;
                        y
                    }
                    (None, None) => break,
                };
                bytes = bytes.saturating_add(entry_bytes(&next.key));
                merged.push(next.clone());
            }
        }
        Self {
            tables,
            last_sequence: older.last_sequence.max(newer.last_sequence),
            bytes,
        }
    }

    /// This run without the pending-outbox entries of events at or below
    /// `watermark`, which the fold that reached it has written.
    fn without_folded_events(&self, watermark: u64) -> Self {
        let mut tables = self.tables.clone();
        tables[DeferredTable::OutboxPending.slot()]
            .retain(|entry| pending_event_sequence(&entry.key).is_none_or(|seq| seq > watermark));
        let bytes = tables
            .iter()
            .flatten()
            .map(|entry| entry_bytes(&entry.key))
            .fold(0_usize, usize::saturating_add);
        Self {
            tables,
            last_sequence: self.last_sequence,
            bytes,
        }
    }
}

/// The commit sequence of a pending-outbox key's event: its state byte, then
/// the 12-byte event key whose first 8 bytes are the big-endian sequence.
fn pending_event_sequence(key: &[u8]) -> Option<u64> {
    let bytes: [u8; 8] = key.get(1..9)?.try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

/// One direct transaction's staged changes, newest change of a key winning.
#[derive(Debug, Default)]
pub(crate) struct RunBuilder {
    tables: [Vec<Entry>; 2],
    last_sequence: u64,
}

fn compact_entries(mut entries: Vec<Entry>) -> Vec<Entry> {
    if entries.len() <= 1 {
        return entries;
    }
    entries.sort_by(|left, right| {
        left.prefix
            .cmp(&right.prefix)
            .then_with(|| left.key.cmp(&right.key))
    });
    let mut write = 0_usize;
    for read in 1..entries.len() {
        if entries[write].prefix == entries[read].prefix && entries[write].key == entries[read].key
        {
            entries[write].value = entries[read].value;
        } else {
            write += 1;
            if write != read {
                entries.swap(write, read);
            }
        }
    }
    entries.truncate(write + 1);
    entries
}

impl RunBuilder {
    pub(crate) fn is_empty(&self) -> bool {
        self.tables.iter().all(Vec::is_empty)
    }

    pub(crate) fn reserve(&mut self, table: DeferredTable, additional: usize) {
        self.tables[table.slot()].reserve(additional);
    }

    pub(crate) fn put_arc(
        &mut self,
        table: DeferredTable,
        key: Arc<[u8]>,
        value: &[u8],
    ) -> Result<(), StorageError> {
        let value = Value::new(value)?;
        let prefix = key_prefix(&key);
        self.tables[table.slot()].push(Entry {
            prefix,
            key,
            value: Some(value),
        });
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn put(
        &mut self,
        table: DeferredTable,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), StorageError> {
        self.put_arc(table, Arc::from(key), value)
    }

    pub(crate) fn tombstone_arc(&mut self, table: DeferredTable, key: Arc<[u8]>) {
        let prefix = key_prefix(&key);
        self.tables[table.slot()].push(Entry {
            prefix,
            key,
            value: None,
        });
    }

    #[cfg(test)]
    pub(crate) fn tombstone(&mut self, table: DeferredTable, key: &[u8]) {
        self.tombstone_arc(table, Arc::from(key));
    }

    /// Records that this run holds the rows of a segment ending at `sequence`.
    pub(crate) fn note_segment(&mut self, last_sequence: u64) {
        self.last_sequence = self.last_sequence.max(last_sequence);
    }

    pub(crate) fn get(&self, table: DeferredTable, key: &[u8]) -> Option<Change> {
        let entries = &self.tables[table.slot()];
        if entries.is_empty() {
            return None;
        }
        let target_prefix = key_prefix(key);
        entries
            .iter()
            .rev()
            .find(|entry| entry.prefix == target_prefix && entry.key.as_ref() == key)
            .map(|entry| entry.value)
    }

    fn range(&self, table: DeferredTable, start: &[u8], end: Option<&[u8]>) -> Vec<Entry> {
        let entries = &self.tables[table.slot()];
        if entries.is_empty() {
            return Vec::new();
        }
        let matching = entries
            .iter()
            .filter(|entry| {
                let k = entry.key.as_ref();
                k >= start && end.is_none_or(|end| k < end)
            })
            .cloned()
            .collect::<Vec<_>>();
        compact_entries(matching)
    }

    pub(crate) fn finish(self) -> Run {
        let mut bytes = 0_usize;
        let tables = self.tables.map(|table| {
            let compacted = compact_entries(table);
            for entry in &compacted {
                bytes = bytes.saturating_add(entry_bytes(&entry.key));
            }
            compacted
        });
        Run {
            tables,
            last_sequence: self.last_sequence,
            bytes,
        }
    }
}

/// One immutable publication of the map: its runs, oldest first, and the
/// fold watermark of the root it was published with.
#[derive(Clone, Debug, Default)]
pub(crate) struct Snapshot {
    inner: Arc<SnapshotInner>,
}

#[derive(Debug, Default)]
struct SnapshotInner {
    runs: Vec<Arc<Run>>,
    entries: usize,
    bytes: usize,
    watermark: Option<u64>,
}

/// One fold transaction's work: the changes to write, in order, the
/// watermark they reach, and the snapshot to publish with that root.
pub(crate) struct FoldPlan {
    pub(crate) changes: Vec<(DeferredTable, Arc<[u8]>, Change)>,
    pub(crate) committed_entries: usize,
    pub(crate) watermark: u64,
    pub(crate) remaining: Snapshot,
}

impl Snapshot {
    fn from_runs(runs: Vec<Arc<Run>>, watermark: Option<u64>) -> Self {
        let entries = runs
            .iter()
            .map(|run| run.entries())
            .fold(0, usize::saturating_add);
        let bytes = runs
            .iter()
            .map(|run| run.bytes)
            .fold(0, usize::saturating_add);
        Self {
            inner: Arc::new(SnapshotInner {
                runs,
                entries,
                bytes,
                watermark,
            }),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.entries == 0
    }

    pub(crate) fn entries(&self) -> usize {
        self.inner.entries
    }

    pub(crate) fn bytes(&self) -> usize {
        self.inner.bytes
    }

    /// Whether any run holds an entry of `table`.
    pub(crate) fn holds(&self, table: DeferredTable) -> bool {
        self.inner
            .runs
            .iter()
            .any(|run| !run.tables[table.slot()].is_empty())
    }

    #[cfg(test)]
    pub(crate) fn runs(&self) -> usize {
        self.inner.runs.len()
    }

    /// The fold watermark of the root this snapshot was published with;
    /// `None` while no direct commit has deferred a row.
    pub(crate) fn watermark(&self) -> Option<u64> {
        self.inner.watermark
    }

    pub(crate) fn with_watermark(&self, watermark: Option<u64>) -> Self {
        Self::from_runs(self.inner.runs.clone(), watermark)
    }

    /// The newest change the map holds for `key`, if any.
    pub(crate) fn point(&self, table: DeferredTable, key: &[u8]) -> Option<Change> {
        self.inner
            .runs
            .iter()
            .rev()
            .find_map(|run| run.get(table, key).map(|entry| entry.value))
    }

    /// This snapshot with `run` appended. Adjacent runs merge while the older
    /// is no larger than the newer and the result stays within `max_run`
    /// entries, so a snapshot keeps logarithmically many runs and every run
    /// fits in one fold batch.
    pub(crate) fn with_run(&self, run: Run, max_run: usize) -> Self {
        if run.entries() == 0 {
            return self.clone();
        }
        let mut runs = self.inner.runs.clone();
        runs.push(Arc::new(run));
        while runs.len() >= 2 {
            let newer = &runs[runs.len() - 1];
            let older = &runs[runs.len() - 2];
            if older.entries() > newer.entries().saturating_mul(2)
                || older.entries().saturating_add(newer.entries()) > max_run
            {
                break;
            }
            let merged = Run::merge(older, newer);
            runs.truncate(runs.len() - 2);
            runs.push(Arc::new(merged));
        }
        Self::from_runs(runs, self.inner.watermark)
    }

    /// The next fold batch: the oldest runs whose entries total at most
    /// `max_entries` (at least one run), the later pending-outbox moves of
    /// their events, and the snapshot that remains. `None` when empty.
    pub(crate) fn fold_plan(&self, max_entries: usize) -> Option<FoldPlan> {
        let runs = &self.inner.runs;
        if runs.is_empty() {
            return None;
        }
        let mut take = 0;
        let mut committed_entries = 0_usize;
        for run in runs {
            let next = committed_entries.saturating_add(run.entries());
            if take > 0 && next > max_entries {
                break;
            }
            committed_entries = next;
            take += 1;
        }
        let watermark = runs[..take]
            .iter()
            .map(|run| run.last_sequence)
            .chain(self.inner.watermark)
            .max()
            .unwrap_or(0);
        let mut changes = Vec::with_capacity(committed_entries);
        for run in &runs[..take] {
            for table in DeferredTable::ALL {
                for entry in &run.tables[table.slot()] {
                    changes.push((table, Arc::clone(&entry.key), entry.value));
                }
            }
        }
        // Amendment 7 item 2: written sorted by key. The sort is stable, so
        // of two changes to one key the newer run's still lands last.
        changes.sort_by(|left, right| (left.0.slot(), &left.1).cmp(&(right.0.slot(), &right.1)));
        let mut remaining = Vec::with_capacity(runs.len() - take);
        for run in &runs[take..] {
            let moved = run.tables[DeferredTable::OutboxPending.slot()]
                .iter()
                .filter(|entry| {
                    pending_event_sequence(&entry.key).is_some_and(|seq| seq <= watermark)
                })
                .map(|entry| {
                    (
                        DeferredTable::OutboxPending,
                        Arc::clone(&entry.key),
                        entry.value,
                    )
                })
                .collect::<Vec<_>>();
            if moved.is_empty() {
                remaining.push(Arc::clone(run));
            } else {
                changes.extend(moved);
                let kept = run.without_folded_events(watermark);
                if kept.entries() > 0 {
                    remaining.push(Arc::new(kept));
                }
            }
        }
        Some(FoldPlan {
            changes,
            committed_entries,
            watermark,
            remaining: Self::from_runs(remaining, Some(watermark)),
        })
    }

    fn cursor(
        &self,
        table: DeferredTable,
        start: &[u8],
        end: Option<&[u8]>,
        reverse: bool,
    ) -> MapCursor {
        let runs = self
            .inner
            .runs
            .iter()
            .map(|run| {
                let (lo, hi) = run.bounds(table, start, end);
                RunCursor {
                    run: Arc::clone(run),
                    lo,
                    hi,
                }
            })
            .filter(|cursor| cursor.lo < cursor.hi)
            .collect();
        MapCursor {
            table,
            runs,
            reverse,
            peeked: None,
        }
    }
}

struct RunCursor {
    run: Arc<Run>,
    lo: usize,
    hi: usize,
}

/// A lazy k-way merge of every run's entries in one key range; for a key in
/// several runs the newest run's change wins.
struct MapCursor {
    table: DeferredTable,
    runs: Vec<RunCursor>,
    reverse: bool,
    peeked: Option<Entry>,
}

impl MapCursor {
    fn front<'a>(&self, cursor: &'a RunCursor) -> Option<&'a Entry> {
        if cursor.lo >= cursor.hi {
            return None;
        }
        let entries = &cursor.run.tables[self.table.slot()];
        Some(if self.reverse {
            &entries[cursor.hi - 1]
        } else {
            &entries[cursor.lo]
        })
    }

    fn advance(&mut self) -> Option<Entry> {
        let mut best: Option<(usize, Arc<[u8]>)> = None;
        for (index, cursor) in self.runs.iter().enumerate() {
            let Some(entry) = self.front(cursor) else {
                continue;
            };
            let better = match &best {
                None => true,
                Some((_, key)) => {
                    let order = entry.key.as_ref().cmp(key.as_ref());
                    let order = if self.reverse { order.reverse() } else { order };
                    // Runs are oldest first: a later run's equal key wins.
                    order != Ordering::Greater
                }
            };
            if better {
                best = Some((index, Arc::clone(&entry.key)));
            }
        }
        let (winner, key) = best?;
        let value = self.front(&self.runs[winner]).map(|entry| entry.value)?;
        let reverse = self.reverse;
        let table = self.table.slot();
        for cursor in &mut self.runs {
            if cursor.lo >= cursor.hi {
                continue;
            }
            let entries = &cursor.run.tables[table];
            let front = if reverse { cursor.hi - 1 } else { cursor.lo };
            if entries[front].key == key {
                if reverse {
                    cursor.hi -= 1;
                } else {
                    cursor.lo += 1;
                }
            }
        }
        Some(Entry {
            prefix: key_prefix(&key),
            key,
            value,
        })
    }

    fn peek(&mut self) -> Option<&Entry> {
        if self.peeked.is_none() {
            self.peeked = self.advance();
        }
        self.peeked.as_ref()
    }

    fn take(&mut self) -> Option<Entry> {
        self.peek();
        self.peeked.take()
    }
}

/// One base row as both root range readers produce it.
pub(crate) type Row = (Box<[u8]>, Box<[u8]>);

/// A root range merged with the map: a tombstone hides its root row, a put
/// present in both must be byte-equal (otherwise the item is `corrupt()`),
/// and a put present only in the map is a row.
pub(crate) struct Merged<I: Iterator<Item = Result<Row, E>>, E> {
    base: std::iter::Peekable<I>,
    map: Option<MapCursor>,
    reverse: bool,
    corrupt: fn() -> E,
}

/// Merges `base`, a range of `table` in the given direction, with
/// `snapshot`'s changes in the same range. With no deferred change in scope
/// this is `base` unchanged.
pub(crate) fn merge_range<I, E>(
    snapshot: &Snapshot,
    table: JournalTable,
    start: &[u8],
    end: Option<&[u8]>,
    reverse: bool,
    base: I,
    corrupt: fn() -> E,
) -> Merged<I, E>
where
    I: Iterator<Item = Result<Row, E>>,
{
    merge_range_with(snapshot, None, table, start, end, reverse, base, corrupt)
}

/// As [`merge_range`], with `staged` (one open transaction's changes)
/// newer than every run of `snapshot`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn merge_range_with<I, E>(
    snapshot: &Snapshot,
    staged: Option<&RunBuilder>,
    table: JournalTable,
    start: &[u8],
    end: Option<&[u8]>,
    reverse: bool,
    base: I,
    corrupt: fn() -> E,
) -> Merged<I, E>
where
    I: Iterator<Item = Result<Row, E>>,
{
    let map = DeferredTable::of(table).and_then(|table| {
        let staged = staged
            .map(|staged| staged.range(table, start, end))
            .unwrap_or_default();
        if snapshot.is_empty() && staged.is_empty() {
            return None;
        }
        let mut snapshot = snapshot.clone();
        if !staged.is_empty() {
            let run = Run {
                tables: match table {
                    DeferredTable::CommandLocators => [staged, Vec::new()],
                    DeferredTable::OutboxPending => [Vec::new(), staged],
                },
                last_sequence: 0,
                bytes: 0,
            };
            let mut runs = snapshot.inner.runs.clone();
            runs.push(Arc::new(run));
            snapshot = Snapshot::from_runs(runs, snapshot.inner.watermark);
        }
        Some(snapshot.cursor(table, start, end, reverse))
    });
    Merged {
        base: base.peekable(),
        map,
        reverse,
        corrupt,
    }
}

impl<I, E> Iterator for Merged<I, E>
where
    I: Iterator<Item = Result<Row, E>>,
{
    type Item = Result<Row, E>;

    fn next(&mut self) -> Option<Self::Item> {
        let Some(map) = self.map.as_mut() else {
            return self.base.next();
        };
        loop {
            let order = match (map.peek(), self.base.peek()) {
                (None, _) => return self.base.next(),
                (Some(_), None) => None,
                (Some(_), Some(Err(_))) => return self.base.next(),
                (Some(entry), Some(Ok((key, _)))) => {
                    let order = entry.key.as_ref().cmp(key.as_ref());
                    Some(if self.reverse { order.reverse() } else { order })
                }
            };
            match order {
                None | Some(Ordering::Less) => {
                    let entry = map.take()?;
                    if let Some(value) = entry.value {
                        return Some(Ok((entry.key.as_ref().into(), value.as_slice().into())));
                    }
                }
                Some(Ordering::Greater) => return self.base.next(),
                Some(Ordering::Equal) => {
                    let entry = map.take()?;
                    let row = self.base.next()?;
                    match (entry.value, row) {
                        (None, _) => {}
                        (Some(value), Ok(row)) if value.as_slice() == row.1.as_ref() => {
                            return Some(Ok(row));
                        }
                        (Some(_), Ok(_)) => return Some(Err((self.corrupt)())),
                        (Some(_), Err(error)) => return Some(Err(error)),
                    }
                }
            }
        }
    }
}

/// A point read of `table` merged with the map's newest change of `key`.
pub(crate) fn merge_point(
    change: Option<Change>,
    base: Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>, StorageError> {
    match change {
        None => Ok(base),
        Some(None) => Ok(None),
        Some(Some(value)) => match base {
            Some(base) if base.as_slice() != value.as_slice() => Err(corrupt()),
            _ => Ok(Some(value.as_slice().to_vec())),
        },
    }
}

/// The fold's lowerable limits; production values are the constants above.
#[derive(Debug)]
pub(crate) struct Limits {
    fold_start_entries: AtomicUsize,
    fold_batch_entries: AtomicUsize,
    writer_wait_bytes: AtomicUsize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            fold_start_entries: AtomicUsize::new(FOLD_START_ENTRIES),
            fold_batch_entries: AtomicUsize::new(FOLD_BATCH_MAX_ENTRIES),
            writer_wait_bytes: AtomicUsize::new(WRITER_WAIT_BYTES),
        }
    }
}

impl Limits {
    pub(crate) fn fold_start_entries(&self) -> usize {
        self.fold_start_entries.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn fold_batch_entries(&self) -> usize {
        self.fold_batch_entries.load(AtomicOrdering::Acquire)
    }

    /// The largest run: half a batch, so any run folds within one batch.
    pub(crate) fn max_run_entries(&self) -> usize {
        (self.fold_batch_entries() / 2).max(1)
    }

    pub(crate) fn writer_wait_bytes(&self) -> usize {
        self.writer_wait_bytes.load(AtomicOrdering::Acquire)
    }

    /// A Standard source handle's limits (Amendment 7 item 2).
    pub(crate) fn use_standard(&self) {
        #[cfg(not(feature = "test-fixtures"))]
        let (start, batch, wait_bytes) = (
            STANDARD_FOLD_START_ENTRIES,
            STANDARD_FOLD_BATCH_MAX_ENTRIES,
            WRITER_WAIT_BYTES,
        );
        #[cfg(feature = "test-fixtures")]
        let (start, batch, wait_bytes) = {
            let mut start = STANDARD_FOLD_START_ENTRIES;
            let mut batch = STANDARD_FOLD_BATCH_MAX_ENTRIES;
            let mut wait_bytes = WRITER_WAIT_BYTES;
            if let Some(lowered) = crate::capacity_fixture::standard_fold_start_entries() {
                start = lowered;
                batch = lowered.saturating_mul(2).max(2);
            }
            if let Some(ceiling) = crate::capacity_fixture::standard_overlay_ceiling_bytes() {
                wait_bytes = ceiling / 2;
            }
            (start, batch, wait_bytes)
        };
        self.fold_start_entries
            .store(start, AtomicOrdering::Release);
        self.fold_batch_entries
            .store(batch, AtomicOrdering::Release);
        self.writer_wait_bytes
            .store(wait_bytes, AtomicOrdering::Release);
    }
}

#[derive(Debug, Default)]
struct FoldState {
    requested: bool,
    shutdown: bool,
    waiting_writers: usize,
    /// The background thread holds the store for a fold pass.
    active: bool,
    /// Test hook: a pass that upgrades its store holds it here while set.
    #[cfg(test)]
    hold: bool,
    /// Test hook: a pass holds the store at the hook.
    #[cfg(test)]
    holding: bool,
    /// Test hook: closes waiting for a pass to release the store.
    #[cfg(test)]
    idle_waiters: usize,
    /// Test hook: a close the test runs returned.
    #[cfg(test)]
    close_returned: bool,
}

/// The fold's wake-up and writer-wait coordination. The background thread
/// holds this, never the store, while it waits.
#[derive(Debug, Default)]
struct FoldSignal {
    state: Mutex<FoldState>,
    changed: Condvar,
}

/// The shared map of one store handle: the snapshot published with the
/// current root, the snapshot staged for the commit in flight, and the
/// fold's wake-up and writer-wait coordination.
#[derive(Debug, Default)]
pub(crate) struct DeferredRows {
    published: Mutex<Snapshot>,
    staged: Mutex<Option<(std::thread::ThreadId, Snapshot)>>,
    signal: Arc<FoldSignal>,
    pub(crate) limits: Limits,
    /// Whether this handle's direct commits defer their rows: a Hardened
    /// source handle.
    enabled: AtomicBool,
    /// Whether this handle's checkpoints defer their locator rows and fold
    /// the map in their own transaction: a Standard source handle
    /// (Amendment 7).
    checkpoints_defer: AtomicBool,
    /// Whether a background fold thread serves this handle; a deterministic
    /// test folds explicitly instead.
    background: AtomicBool,
    folds: AtomicU64,
    largest_fold: AtomicUsize,
}

impl DeferredRows {
    pub(crate) fn current(&self) -> Result<Snapshot, StorageError> {
        self.published
            .lock()
            .map(|published| published.clone())
            .map_err(|_| invariant())
    }

    /// Stages `snapshot` for the next commit this thread makes; installed
    /// with that commit's root, or discarded when it fails.
    pub(crate) fn stage(&self, snapshot: Snapshot) -> Result<(), StorageError> {
        let mut staged = self.staged.lock().map_err(|_| invariant())?;
        if staged.is_some() {
            return Err(invariant());
        }
        *staged = Some((std::thread::current().id(), snapshot));
        Ok(())
    }

    /// Takes the snapshot this thread staged for the commit it is making.
    pub(crate) fn take_staged(&self) -> Result<Option<Snapshot>, StorageError> {
        let mut staged = self.staged.lock().map_err(|_| invariant())?;
        let mine = staged
            .as_ref()
            .is_some_and(|(thread, _)| *thread == std::thread::current().id());
        Ok(if mine {
            staged.take().map(|(_, snapshot)| snapshot)
        } else {
            None
        })
    }

    /// Installs `snapshot` while the root epoch is odd, after its root
    /// committed and before the even epoch publishes both.
    pub(crate) fn install(&self, snapshot: Snapshot) -> Result<(), StorageError> {
        let wake = {
            let mut published = self.published.lock().map_err(|_| invariant())?;
            *published = snapshot;
            published.entries() >= self.limits.fold_start_entries()
                || published.bytes() >= self.limits.writer_wait_bytes()
        };
        let mut state = self.signal.state.lock().map_err(|_| invariant())?;
        if wake {
            state.requested = true;
        }
        drop(state);
        self.signal.changed.notify_all();
        Ok(())
    }

    pub(crate) fn needs_fold(&self) -> Result<bool, StorageError> {
        let published = self.current()?;
        let waiting = self
            .signal
            .state
            .lock()
            .map_err(|_| invariant())?
            .waiting_writers
            > 0;
        Ok(!published.is_empty()
            && (published.entries() >= self.limits.fold_start_entries() || waiting))
    }

    pub(crate) fn request_fold(&self) {
        if let Ok(mut state) = self.signal.state.lock() {
            state.requested = true;
        }
        self.signal.changed.notify_all();
    }

    pub(crate) fn note_fold(&self, committed_entries: usize) {
        self.folds.fetch_add(1, AtomicOrdering::AcqRel);
        self.largest_fold
            .fetch_max(committed_entries, AtomicOrdering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn folds(&self) -> u64 {
        self.folds.load(AtomicOrdering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn largest_fold(&self) -> usize {
        self.largest_fold.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn enable(&self) {
        self.enabled.store(true, AtomicOrdering::Release);
    }

    pub(crate) fn checkpoints_defer(&self) -> bool {
        self.checkpoints_defer.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn defer_checkpoints(&self) {
        self.checkpoints_defer.store(true, AtomicOrdering::Release);
    }

    #[cfg(test)]
    pub(crate) fn background(&self) -> bool {
        self.background.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn set_background(&self, background: bool) {
        self.background.store(background, AtomicOrdering::Release);
    }

    /// A direct writer's wait, off the mutation lease, while the map holds
    /// the overlay trigger's bytes (Amendment 5 item 2).
    pub(crate) fn await_capacity(&self) -> Result<(), StorageError> {
        let limit = self.limits.writer_wait_bytes();
        if self.current()?.bytes() < limit {
            return Ok(());
        }
        let started = Instant::now();
        let mut state = self.signal.state.lock().map_err(|_| invariant())?;
        state.waiting_writers += 1;
        state.requested = true;
        self.signal.changed.notify_all();
        let result = loop {
            if self.current()?.bytes() < self.limits.writer_wait_bytes() {
                break Ok(());
            }
            if state.shutdown {
                break Err(storage_error(StorageErrorKind::Unavailable));
            }
            let Some(remaining) = WRITER_WAIT_LIMIT.checked_sub(started.elapsed()) else {
                break Err(storage_error(StorageErrorKind::Unavailable));
            };
            state = match self.signal.changed.wait_timeout(state, remaining) {
                Ok((state, _)) => state,
                Err(_) => return Err(invariant()),
            };
        };
        state.waiting_writers -= 1;
        drop(state);
        self.signal.changed.notify_all();
        result
    }

    /// Waits, bounded, until the background thread holds the store for no
    /// fold pass, so a closed store's last handle closes its file. The caller
    /// holds no mutation lease: a pass may be waiting for it.
    pub(crate) fn await_fold_idle(&self) -> Result<(), StorageError> {
        let started = Instant::now();
        let mut state = self.signal.state.lock().map_err(|_| invariant())?;
        #[cfg(test)]
        if state.active {
            state.idle_waiters += 1;
            self.signal.changed.notify_all();
        }
        while state.active {
            let Some(remaining) = WRITER_WAIT_LIMIT.checked_sub(started.elapsed()) else {
                return Err(storage_error(StorageErrorKind::Unavailable));
            };
            state = match self.signal.changed.wait_timeout(state, remaining) {
                Ok((state, _)) => state,
                Err(_) => return Err(invariant()),
            };
        }
        Ok(())
    }

    /// Arms the hold: the next pass holds the store, after it upgrades its
    /// reference and before it folds, until [`Self::release_hold`].
    #[cfg(test)]
    pub(crate) fn arm_hold(&self) {
        if let Ok(mut state) = self.signal.state.lock() {
            state.hold = true;
        }
    }

    #[cfg(test)]
    pub(crate) fn release_hold(&self) {
        if let Ok(mut state) = self.signal.state.lock() {
            state.hold = false;
        }
        self.signal.changed.notify_all();
    }

    /// Blocks until a pass holds the store at the hook.
    #[cfg(test)]
    pub(crate) fn await_holding(&self) -> Result<(), StorageError> {
        let mut state = self.signal.state.lock().map_err(|_| invariant())?;
        while !state.holding {
            state = self.signal.changed.wait(state).map_err(|_| invariant())?;
        }
        Ok(())
    }

    /// Whether a pass holds the store at the hook.
    #[cfg(test)]
    pub(crate) fn holding(&self) -> bool {
        self.signal.state.lock().is_ok_and(|state| state.holding)
    }

    /// Records that the close a test runs returned.
    #[cfg(test)]
    pub(crate) fn note_close_returned(&self) {
        if let Ok(mut state) = self.signal.state.lock() {
            state.close_returned = true;
        }
        self.signal.changed.notify_all();
    }

    /// Blocks until a close waits for the pass (true) or returns (false).
    #[cfg(test)]
    pub(crate) fn await_idle_waiter_or_close(&self) -> Result<bool, StorageError> {
        let mut state = self.signal.state.lock().map_err(|_| invariant())?;
        loop {
            if state.idle_waiters > 0 {
                return Ok(true);
            }
            if state.close_returned {
                return Ok(false);
            }
            state = self.signal.changed.wait(state).map_err(|_| invariant())?;
        }
    }

    /// Writers currently waiting for the fold.
    #[cfg(test)]
    pub(crate) fn waiting_writers(&self) -> usize {
        self.signal
            .state
            .lock()
            .map_or(0, |state| state.waiting_writers)
    }

    /// Blocks until a writer waits for the fold (deterministic tests).
    #[cfg(test)]
    pub(crate) fn await_waiting_writer(&self) -> Result<(), StorageError> {
        let mut state = self.signal.state.lock().map_err(|_| invariant())?;
        while state.waiting_writers == 0 {
            state = self.signal.changed.wait(state).map_err(|_| invariant())?;
        }
        Ok(())
    }

    /// Lowers the limits (deterministic tests and test-fixtures daemons).
    #[cfg(test)]
    pub(crate) fn set_limits_for_test(&self, start: usize, batch: usize, wait_bytes: usize) {
        self.limits
            .fold_start_entries
            .store(start, AtomicOrdering::Release);
        self.limits
            .fold_batch_entries
            .store(batch, AtomicOrdering::Release);
        self.limits
            .writer_wait_bytes
            .store(wait_bytes, AtomicOrdering::Release);
    }

    pub(crate) fn shutdown(&self) {
        if let Ok(mut state) = self.signal.state.lock() {
            state.shutdown = true;
        }
        self.signal.changed.notify_all();
    }
}

impl FoldSignal {
    /// The background fold thread's wait: true once a fold is requested,
    /// false once the handle shuts down.
    fn await_request(&self) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        loop {
            if state.shutdown {
                return false;
            }
            if state.requested {
                state.requested = false;
                state.active = true;
                self.changed.notify_all();
                return true;
            }
            state = match self.changed.wait(state) {
                Ok(state) => state,
                Err(_) => return false,
            };
        }
    }

    /// Test hook: holds the upgraded store while the hold is armed.
    #[cfg(test)]
    fn hold_point(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if !state.hold {
            return;
        }
        state.holding = true;
        self.changed.notify_all();
        while state.hold {
            state = match self.changed.wait(state) {
                Ok(state) => state,
                Err(_) => return,
            };
        }
        state.holding = false;
        self.changed.notify_all();
    }

    /// The background thread released the store after a fold pass.
    fn finish_pass(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.active = false;
        }
        self.changed.notify_all();
    }
}

/// Starts the background fold of one Hardened source handle. The thread holds
/// only a weak reference between folds, so it never keeps a closed store open.
pub(crate) fn spawn_fold_thread(
    shared: &Arc<crate::store::SharedRedb>,
) -> Result<(), StorageError> {
    shared.deferred_rows.set_background(true);
    let weak = Arc::downgrade(shared);
    let signal = Arc::clone(&shared.deferred_rows.signal);
    std::thread::Builder::new()
        .name("riffdb-row-fold".to_owned())
        .spawn(move || {
            while signal.await_request() {
                let Some(shared) = weak.upgrade() else {
                    signal.finish_pass();
                    return;
                };
                #[cfg(test)]
                signal.hold_point();
                while shared.deferred_rows.needs_fold().unwrap_or(false) {
                    if shared.fold_deferred_rows_once().is_err() {
                        break;
                    }
                }
                drop(shared);
                signal.finish_pass();
            }
        })
        .map(drop)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))
}

/// The fold watermark's only encoding: a version byte, then the big-endian
/// commit sequence.
const WATERMARK_VERSION: u8 = 1;

pub(crate) fn encode_watermark(sequence: u64) -> [u8; 9] {
    let mut bytes = [0; 9];
    bytes[0] = WATERMARK_VERSION;
    bytes[1..].copy_from_slice(&sequence.to_be_bytes());
    bytes
}

pub(crate) fn decode_watermark(bytes: &[u8]) -> Result<u64, StorageError> {
    match bytes {
        [WATERMARK_VERSION, rest @ ..] if rest.len() == 8 => {
            let mut sequence = [0; 8];
            sequence.copy_from_slice(rest);
            Ok(u64::from_be_bytes(sequence))
        }
        _ => Err(corrupt()),
    }
}

/// The fold watermark `meta` holds, if any.
pub(crate) fn read_watermark(
    meta: &impl redb::ReadableTable<&'static str, &'static [u8]>,
) -> Result<Option<u64>, StorageError> {
    meta.get(crate::layout::META_COMMAND_ROW_FOLD_WATERMARK)
        .map_err(crate::error::precommit_storage_error)?
        .map(|value| decode_watermark(value.value()))
        .transpose()
}

pub(crate) fn write_watermark(
    transaction: &redb::WriteTransaction,
    sequence: u64,
) -> Result<(), StorageError> {
    let mut meta = transaction
        .open_table(crate::layout::META)
        .map_err(crate::error::table_error)?;
    meta.insert(
        crate::layout::META_COMMAND_ROW_FOLD_WATERMARK,
        encode_watermark(sequence).as_slice(),
    )
    .map_err(crate::error::precommit_storage_error)?;
    Ok(())
}

/// Writes `changes` into redb in order: a locator put must find its key
/// absent or equal (ADR-0420 decision 2), a pending put finds it absent or
/// equal, and a tombstone removes whatever row the key holds.
pub(crate) fn apply_changes(
    transaction: &redb::WriteTransaction,
    changes: &[(DeferredTable, Arc<[u8]>, Change)],
) -> Result<(), StorageError> {
    for table in DeferredTable::ALL {
        let mut opened = transaction
            .open_table(table.definition())
            .map_err(crate::error::table_error)?;
        for (_, key, change) in changes.iter().filter(|(owner, _, _)| *owner == table) {
            match change {
                Some(value) => {
                    let prior = opened
                        .insert(key.as_ref(), value.as_slice())
                        .map_err(crate::error::precommit_storage_error)?;
                    if prior.is_some_and(|prior| prior.value() != value.as_slice()) {
                        return Err(corrupt());
                    }
                }
                None => {
                    opened
                        .remove(key.as_ref())
                        .map_err(crate::error::precommit_storage_error)?;
                }
            }
        }
    }
    Ok(())
}

/// One direct transaction's view of the map: the snapshot it began from (less
/// any runs it folded itself), the run it stages, and the watermark.
#[derive(Debug)]
pub(crate) struct Stage {
    base: Snapshot,
    run: RunBuilder,
    watermark: Option<u64>,
    changed: bool,
    max_run: usize,
    fold_batch: usize,
}

impl Stage {
    pub(crate) fn new(base: Snapshot, limits: &Limits) -> Self {
        Self {
            watermark: base.watermark(),
            base,
            run: RunBuilder::default(),
            changed: false,
            max_run: limits.max_run_entries(),
            fold_batch: limits.fold_batch_entries(),
        }
    }

    pub(crate) fn watermark(&self) -> Option<u64> {
        self.watermark
    }

    /// Entries of the map this transaction began from that it has not folded.
    pub(crate) fn base_entries(&self) -> usize {
        self.base.entries()
    }

    /// Accounted bytes of the map this transaction began from that it has not folded.
    pub(crate) fn base_bytes(&self) -> usize {
        self.base.bytes()
    }

    /// Advances the watermark to `sequence` in this transaction, which has
    /// written the rows of every segment through it.
    pub(crate) fn advance_to(
        &mut self,
        transaction: &redb::WriteTransaction,
        sequence: u64,
    ) -> Result<(), StorageError> {
        if !self.base.is_empty() || self.watermark.is_some_and(|watermark| watermark > sequence) {
            return Err(invariant());
        }
        write_watermark(transaction, sequence)?;
        self.watermark = Some(sequence);
        self.changed = true;
        Ok(())
    }

    /// The newest change this transaction or the map holds for `key`.
    pub(crate) fn point(&self, table: DeferredTable, key: &[u8]) -> Option<Change> {
        self.run
            .get(table, key)
            .or_else(|| self.base.point(table, key))
    }

    /// The newest change this transaction itself staged for `key`, ignoring
    /// `base` (for a caller that merges over its begin root, which already
    /// carries `base`).
    pub(crate) fn staged_point(&self, table: DeferredTable, key: &[u8]) -> Option<Change> {
        self.run.get(table, key)
    }

    pub(crate) fn merge<I, E>(
        &self,
        table: JournalTable,
        start: &[u8],
        end: Option<&[u8]>,
        reverse: bool,
        base: I,
        corrupt: fn() -> E,
    ) -> Merged<I, E>
    where
        I: Iterator<Item = Result<Row, E>>,
    {
        merge_range_with(
            &self.base,
            Some(&self.run),
            table,
            start,
            end,
            reverse,
            base,
            corrupt,
        )
    }

    pub(crate) fn run_mut(&mut self) -> &mut RunBuilder {
        self.changed = true;
        &mut self.run
    }

    /// Starts deferral in this transaction at `watermark`.
    pub(crate) fn start_at(&mut self, watermark: u64) {
        self.watermark = Some(watermark);
        self.changed = true;
    }

    /// Folds this transaction's base, in batches, until the watermark covers
    /// `through` or nothing remains. Only a transaction that staged nothing
    /// itself may fold (a prune step, Amendment 5 item 4).
    pub(crate) fn fold_through(
        &mut self,
        transaction: &redb::WriteTransaction,
        through: u64,
    ) -> Result<(), StorageError> {
        if !self.run.is_empty() {
            return Err(invariant());
        }
        while self.watermark.is_some_and(|watermark| watermark < through) && !self.base.is_empty() {
            let Some(plan) = self.base.fold_plan(self.fold_batch) else {
                break;
            };
            apply_changes(transaction, &plan.changes)?;
            write_watermark(transaction, plan.watermark)?;
            self.watermark = Some(plan.watermark);
            self.base = plan.remaining;
            self.changed = true;
        }
        Ok(())
    }

    /// The snapshot to publish with this transaction's root; `None` when it
    /// changed nothing the map holds.
    pub(crate) fn finish(self) -> Option<Snapshot> {
        if !self.changed {
            return None;
        }
        Some(
            self.base
                .with_watermark(self.watermark)
                .with_run(self.run.finish(), self.max_run),
        )
    }
}

/// Accounted deferred-map bytes of `rows` if staged as one run.
pub(crate) fn locator_rows_accounted_bytes(rows: &[crate::command_locators::LocatorRow]) -> usize {
    rows.iter()
        .map(|(key, _)| entry_bytes(key))
        .fold(0_usize, usize::saturating_add)
}

/// The highest application commit sequence materialized in `transaction`.
pub(crate) fn write_transaction_materialized_head(
    transaction: &redb::WriteTransaction,
) -> Result<u64, StorageError> {
    use redb::ReadableTable;
    let mut head = 0_u64;
    match transaction.open_table(crate::layout::META) {
        Ok(meta) => {
            if let Some(row) = meta
                .get(crate::layout::META_APPLICATION_SEQUENCE)
                .map_err(crate::error::precommit_storage_error)?
            {
                let next =
                    match crate::codec::decode_application_sequence_allocator_v1(row.value())?
                        .into_parts()
                        .0
                    {
                        riffdb_storage_api::ApplicationSequenceAllocator::Next(next) => {
                            next.get().saturating_sub(1)
                        }
                        riffdb_storage_api::ApplicationSequenceAllocator::Exhausted => u64::MAX,
                    };
                head = head.max(next);
            }
            if let Some(row) = meta
                .get(crate::layout::META_RETENTION_WATERMARK)
                .map_err(crate::error::precommit_storage_error)?
            {
                let watermark = riffdb_storage_api::decode_retention_watermark_v1(row.value())
                    .map_err(crate::error::codec_error)?
                    .into_parts()
                    .0
                    .watermark_sequence();
                head = head.max(watermark);
            }
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(error) => return Err(crate::error::table_error(error)),
    }
    match transaction.open_table(crate::layout::COMMITS) {
        Ok(commits) => {
            if let Some((key, value)) = commits
                .last()
                .map_err(crate::error::precommit_storage_error)?
            {
                let physical = crate::keys::decode_application_sequence_key(key.value())
                    .map_err(|_| corrupt())?;
                let end = if let Some(summary) =
                    crate::history_stub::segment_summary(value.value())?
                {
                    if summary.first_commit_sequence != Some(physical) {
                        return Err(corrupt());
                    }
                    summary.last_commit_sequence.ok_or_else(corrupt)?.get()
                } else {
                    match crate::history_stub::decode_segment_value(value.value()) {
                        Ok(segment) => segment.value().last_commit_sequence().get(),
                        Err(error)
                            if error.kind()
                                == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
                        {
                            physical.get()
                        }
                        Err(error) => return Err(crate::error::codec_error(error)),
                    }
                };
                head = head.max(end);
            }
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(error) => return Err(crate::error::table_error(error)),
    }
    Ok(head)
}

#[cfg(test)]
#[path = "deferred_rows_tests.rs"]
mod tests;
