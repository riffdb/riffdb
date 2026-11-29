//! A bounded-memory external merge sort over scratch files.
//!
//! The complete check joins facts by key, element, idempotency key, event, and
//! time. Each join is a sort: at most `run_limit` facts are held in memory,
//! sorted runs spill to the scratch directory, and a k-way merge with at most
//! [`MAX_FAN_IN`] open runs streams them back. Memory is bounded by the run
//! limit, never by history length.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Lines, Write};
use std::path::{Path, PathBuf};

/// The most runs one merge opens at once.
pub(crate) const MAX_FAN_IN: usize = 64;

/// Accumulates facts and spills sorted runs.
pub(crate) struct ExternalSorter<T> {
    dir: PathBuf,
    name: String,
    run_limit: usize,
    buffer: Vec<T>,
    runs: Vec<PathBuf>,
    next_run: usize,
}

impl<T: Ord + Serialize + DeserializeOwned> ExternalSorter<T> {
    /// A sorter spilling runs named `name-*` into `dir`.
    #[must_use]
    pub(crate) fn new(dir: &Path, name: &str, run_limit: usize) -> Self {
        Self {
            dir: dir.to_path_buf(),
            name: name.to_owned(),
            run_limit: run_limit.max(1),
            buffer: Vec::new(),
            runs: Vec::new(),
            next_run: 0,
        }
    }

    /// Adds one fact.
    ///
    /// # Errors
    ///
    /// Fails if a run cannot be spilled.
    pub(crate) fn push(&mut self, fact: T) -> io::Result<()> {
        self.buffer.push(fact);
        if self.buffer.len() >= self.run_limit {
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
        let mut out = BufWriter::new(File::create(&path)?);
        for fact in self.buffer.drain(..) {
            serde_json::to_writer(&mut out, &fact).map_err(io::Error::other)?;
            out.write_all(b"\n")?;
        }
        out.flush()?;
        self.runs.push(path);
        if self.runs.len() >= MAX_FAN_IN {
            let runs = std::mem::take(&mut self.runs);
            let merged = self.run_path();
            let mut out = BufWriter::new(File::create(&merged)?);
            for fact in Merge::<T>::open(runs)? {
                serde_json::to_writer(&mut out, &fact?).map_err(io::Error::other)?;
                out.write_all(b"\n")?;
            }
            out.flush()?;
            self.runs.push(merged);
        }
        Ok(())
    }

    /// Spills what remains and streams every fact in order.
    ///
    /// # Errors
    ///
    /// Fails if a run cannot be spilled or opened.
    pub(crate) fn finish(mut self) -> io::Result<Merge<T>> {
        self.spill()?;
        Merge::open(std::mem::take(&mut self.runs))
    }
}

/// A k-way merge of sorted runs; each run file is removed once exhausted.
pub(crate) struct Merge<T> {
    readers: Vec<Option<(PathBuf, Lines<BufReader<File>>)>>,
    heap: BinaryHeap<Reverse<(T, usize)>>,
}

impl<T: Ord + DeserializeOwned> Merge<T> {
    fn open(runs: Vec<PathBuf>) -> io::Result<Self> {
        let mut merge = Self {
            readers: Vec::with_capacity(runs.len()),
            heap: BinaryHeap::new(),
        };
        for (index, path) in runs.into_iter().enumerate() {
            let lines = BufReader::new(File::open(&path)?).lines();
            merge.readers.push(Some((path, lines)));
            merge.advance(index)?;
        }
        Ok(merge)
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
