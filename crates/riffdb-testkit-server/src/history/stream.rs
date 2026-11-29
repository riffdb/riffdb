//! Streams records from history files, merged by order time.
//!
//! Each file is in order-time order (the recorders guarantee it); the merge
//! holds one pending record per file, so memory is bounded by the number of
//! files. A malformed or out-of-order line is a `malformed_history` violation
//! and is skipped, so a damaged history never passes.

use super::record::{ClockAnchor, MAX_LINE_BYTES, Record};
use super::report::{OpRef, Violation, ViolationClass, Violations};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;
use std::sync::Arc;

/// One record with where it came from.
#[derive(Clone, Debug)]
pub struct Located {
    /// The record.
    pub record: Record,
    /// Its file and offset.
    pub at: OpRef,
    /// The worker that wrote it.
    pub worker: Arc<str>,
    /// The time that orders it.
    pub order_ns: u64,
}

struct Source {
    index: u32,
    reader: BufReader<File>,
    offset: u64,
    worker: Arc<str>,
    anchor: Option<ClockAnchor>,
    last_order: u64,
}

impl Source {
    fn open(index: u32, path: &PathBuf, violations: &mut Violations) -> io::Result<Option<Self>> {
        let mut source = Self {
            index,
            reader: BufReader::new(File::open(path)?),
            offset: 0,
            worker: Arc::from(""),
            anchor: None,
            last_order: 0,
        };
        let at = OpRef {
            file: index,
            offset: 0,
        };
        match source.line(violations)? {
            Some(Some(Record::Header(header))) => {
                source.worker = Arc::from(header.worker.as_str());
                source.anchor = Some(header.anchor);
                Ok(Some(source))
            }
            _ => {
                violations.push(Violation::new(
                    ViolationClass::MalformedHistory,
                    "a history file does not start with its header",
                    &[at],
                ));
                Ok(None)
            }
        }
    }

    /// Reads one line: `None` at the end, `Some(None)` for a malformed line.
    fn line(&mut self, violations: &mut Violations) -> io::Result<Option<Option<Record>>> {
        let at = OpRef {
            file: self.index,
            offset: self.offset,
        };
        let mut bytes = Vec::new();
        let read = (&mut self.reader)
            .take(MAX_LINE_BYTES as u64 + 1)
            .read_until(b'\n', &mut bytes)?;
        if read == 0 {
            return Ok(None);
        }
        self.offset += read as u64;
        if bytes.last() != Some(&b'\n') {
            if bytes.len() > MAX_LINE_BYTES {
                // Skip the rest of the oversized line.
                let mut rest = Vec::new();
                self.offset += self.reader.read_until(b'\n', &mut rest)? as u64;
            }
            violations.push(Violation::new(
                ViolationClass::MalformedHistory,
                "a line is unterminated or longer than 1 MiB",
                &[at],
            ));
            return Ok(Some(None));
        }
        let parsed = serde_json::from_slice::<Record>(&bytes)
            .map_err(|error| format!("unparseable record: {error}"))
            .and_then(|record| record.validate().map(|()| record));
        match parsed {
            Ok(record) => Ok(Some(Some(record))),
            Err(detail) => {
                violations.push(Violation::new(
                    ViolationClass::MalformedHistory,
                    detail,
                    &[at],
                ));
                Ok(Some(None))
            }
        }
    }

    fn next(&mut self, violations: &mut Violations) -> io::Result<Option<Located>> {
        loop {
            let at = OpRef {
                file: self.index,
                offset: self.offset,
            };
            let Some(line) = self.line(violations)? else {
                return Ok(None);
            };
            let Some(record) = line else { continue };
            if matches!(record, Record::Header(_)) {
                violations.push(Violation::new(
                    ViolationClass::MalformedHistory,
                    "a second header",
                    &[at],
                ));
                continue;
            }
            let order_ns = record.order_ns().unwrap_or(self.last_order);
            if order_ns < self.last_order {
                violations.push(Violation::new(
                    ViolationClass::MalformedHistory,
                    "a record is out of its file's order-time order",
                    &[at],
                ));
                continue;
            }
            self.last_order = order_ns;
            return Ok(Some(Located {
                record,
                at,
                worker: Arc::clone(&self.worker),
                order_ns,
            }));
        }
    }
}

/// A merge of history files by order time.
pub struct Merged {
    sources: Vec<Source>,
    pending: Vec<Option<Located>>,
    heap: BinaryHeap<Reverse<(u64, u32, u64)>>,
}

impl Merged {
    /// Opens every file; a file without a header is reported and skipped.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be opened or read.
    pub fn open(files: &[PathBuf], violations: &mut Violations) -> io::Result<Self> {
        let mut merged = Self {
            sources: Vec::new(),
            pending: Vec::new(),
            heap: BinaryHeap::new(),
        };
        for (index, path) in files.iter().enumerate() {
            let index = u32::try_from(index).map_err(io::Error::other)?;
            if let Some(source) = Source::open(index, path, violations)? {
                merged.sources.push(source);
                merged.pending.push(None);
                let slot = merged.sources.len() - 1;
                merged.refill(slot, violations)?;
            }
        }
        Ok(merged)
    }

    fn refill(&mut self, slot: usize, violations: &mut Violations) -> io::Result<()> {
        if let Some(next) = self.sources[slot].next(violations)? {
            self.heap
                .push(Reverse((next.order_ns, next.at.file, next.at.offset)));
            self.pending[slot] = Some(next);
        }
        Ok(())
    }

    /// Each opened file's index and clock anchor, in file order.
    #[must_use]
    pub fn anchors(&self) -> Vec<(u32, ClockAnchor)> {
        self.sources
            .iter()
            .filter_map(|source| source.anchor.map(|anchor| (source.index, anchor)))
            .collect()
    }

    /// The next record in order time, ties broken by file and offset.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be read.
    pub fn next(&mut self, violations: &mut Violations) -> io::Result<Option<Located>> {
        let Some(Reverse((_, file, _))) = self.heap.pop() else {
            return Ok(None);
        };
        let slot = self
            .sources
            .iter()
            .position(|source| source.index == file)
            .ok_or_else(|| io::Error::other("merge lost a source"))?;
        let record = self.pending[slot].take();
        self.refill(slot, violations)?;
        Ok(record)
    }
}
