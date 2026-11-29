//! A bounded-memory external merge sort over scratch files.
//!
//! The complete check joins facts by key, element, idempotency key, event, and
//! time. Each join is a sort: facts are buffered until their estimated
//! in-memory size reaches the sorter's byte budget, then a sorted run spills
//! to the scratch directory. Runs form a merge tree: when one level holds
//! [`MAX_FAN_IN`] runs they merge into one run of the next level, so every
//! fact is rewritten once per level, `O(n log n)` in all, and no merge opens
//! more than [`MAX_FAN_IN`] runs. Memory is bounded by the byte budget plus
//! one fact per open run, never by history length. Every run file is removed
//! once merged or read, and on drop, so an aborted check leaves no scratch.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Lines, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};

/// The most runs one merge opens at once.
pub(crate) const MAX_FAN_IN: usize = 64;

/// An estimate of a fact's heap footprint beyond its inline size.
pub(crate) trait Footprint {
    /// Bytes the fact's heap allocations cost, each counted with
    /// [`allocation`].
    fn heap_bytes(&self) -> usize;
}

/// What one heap allocation of `len` bytes costs: the allocator rounds it
/// up to a 16-byte granule and adds a 16-byte header. An empty string or
/// vector allocates nothing.
pub(crate) const fn allocation(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        len.div_ceil(16) * 16 + 16
    }
}

/// Accumulates facts and spills sorted runs.
pub(crate) struct ExternalSorter<T> {
    dir: PathBuf,
    name: String,
    budget: usize,
    buffer: Vec<T>,
    buffered: usize,
    levels: Vec<Vec<PathBuf>>,
    next_run: usize,
}

impl<T: Ord + Serialize + DeserializeOwned + Footprint> ExternalSorter<T> {
    /// A sorter spilling runs named `name-*` into `dir` whenever its buffer
    /// reaches `budget` estimated bytes.
    #[must_use]
    pub(crate) fn new(dir: &Path, name: &str, budget: usize) -> Self {
        Self {
            dir: dir.to_path_buf(),
            name: name.to_owned(),
            budget: budget.max(1),
            buffer: Vec::new(),
            buffered: 0,
            levels: Vec::new(),
            next_run: 0,
        }
    }

    /// Adds one fact.
    ///
    /// # Errors
    ///
    /// Fails if a run cannot be spilled.
    pub(crate) fn push(&mut self, fact: T) -> io::Result<()> {
        // The buffer's spare capacity is counted too: a Vec may hold up to
        // twice its length.
        self.buffered += 2 * size_of::<T>() + fact.heap_bytes();
        self.buffer.push(fact);
        if self.buffered >= self.budget {
            self.spill()?;
        }
        Ok(())
    }

    fn run_path(&mut self) -> PathBuf {
        self.next_run += 1;
        self.dir
            .join(format!("{}-{}.jsonl", self.name, self.next_run))
    }

    fn spill(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        self.buffer.sort();
        let path = self.run_path();
        let written = write_run(&path, self.buffer.drain(..).map(Ok));
        self.buffer = Vec::new();
        self.buffered = 0;
        self.add_run(0, path, written)
    }

    fn add_run(&mut self, level: usize, path: PathBuf, written: io::Result<()>) -> io::Result<()> {
        if self.levels.len() <= level {
            self.levels.resize_with(level + 1, Vec::new);
        }
        // Tracked before the result is checked, so a failed write is removed.
        self.levels[level].push(path);
        written?;
        if self.levels[level].len() >= MAX_FAN_IN {
            self.merge_level(level)?;
        }
        Ok(())
    }

    /// Merges every run of one level into one run of the next.
    fn merge_level(&mut self, level: usize) -> io::Result<()> {
        let runs = std::mem::take(&mut self.levels[level]);
        let merged = self.run_path();
        let written = Merge::<T>::open(runs).and_then(|merge| write_run(&merged, merge));
        self.add_run(level + 1, merged, written)
    }

    /// Spills what remains and streams every fact in order.
    ///
    /// # Errors
    ///
    /// Fails if a run cannot be spilled, merged, or opened.
    pub(crate) fn finish(mut self) -> io::Result<Merge<T>> {
        self.spill()?;
        // Fold the lowest levels upward until one merge can open every run.
        let mut level = 0;
        while self.levels.iter().map(Vec::len).sum::<usize>() > MAX_FAN_IN {
            if !self.levels[level].is_empty() {
                self.merge_level(level)?;
            }
            level += 1;
        }
        let runs = self.levels.drain(..).flatten().collect();
        Merge::open(runs)
    }
}

impl<T> Drop for ExternalSorter<T> {
    fn drop(&mut self) {
        for path in self.levels.iter().flatten() {
            let _ = fs::remove_file(path);
        }
    }
}

fn write_run<T: Serialize>(
    path: &Path,
    facts: impl Iterator<Item = io::Result<T>>,
) -> io::Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    for fact in facts {
        serde_json::to_writer(&mut out, &fact?).map_err(io::Error::other)?;
        out.write_all(b"\n")?;
    }
    out.flush()
}

/// A k-way merge of sorted runs; each run file is removed once exhausted,
/// and every remaining one when the merge is dropped.
pub(crate) struct Merge<T> {
    readers: Vec<Option<(PathBuf, Lines<BufReader<File>>)>>,
    heap: BinaryHeap<Reverse<(T, usize)>>,
}

impl<T: Ord + DeserializeOwned> Merge<T> {
    fn open(runs: Vec<PathBuf>) -> io::Result<Self> {
        let mut merge = Self {
            readers: runs.iter().map(|_| None).collect(),
            heap: BinaryHeap::new(),
        };
        let mut opened = Ok(());
        for (index, path) in runs.into_iter().enumerate() {
            if opened.is_err() {
                let _ = fs::remove_file(&path);
                continue;
            }
            match File::open(&path) {
                Ok(file) => {
                    merge.readers[index] = Some((path, BufReader::new(file).lines()));
                    opened = merge.advance(index);
                }
                Err(error) => {
                    let _ = fs::remove_file(&path);
                    opened = Err(error);
                }
            }
        }
        opened.map(|()| merge)
    }

    fn advance(&mut self, index: usize) -> io::Result<()> {
        let Some((path, lines)) = self.readers[index].as_mut() else {
            return Ok(());
        };
        match lines.next() {
            Some(line) => {
                let fact = serde_json::from_str(&line?).map_err(io::Error::other)?;
                self.heap.push(Reverse((fact, index)));
            }
            None => {
                let _ = fs::remove_file(&*path);
                self.readers[index] = None;
            }
        }
        Ok(())
    }
}

impl<T: Ord + DeserializeOwned> Iterator for Merge<T> {
    type Item = io::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        let Reverse((fact, index)) = self.heap.pop()?;
        if let Err(error) = self.advance(index) {
            return Some(Err(error));
        }
        Some(Ok(fact))
    }
}

impl<T> Drop for Merge<T> {
    fn drop(&mut self) {
        for (path, _) in self.readers.iter().flatten() {
            let _ = fs::remove_file(path);
        }
    }
}
