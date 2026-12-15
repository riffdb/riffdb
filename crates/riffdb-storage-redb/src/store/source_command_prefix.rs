//! Shared Original segment/event/sequence traversal; only closed native transports.
use super::source_original_retention::OriginalLogicalRead;
use super::*;
use riffdb_storage_api::{
    ProjectionSourceCommandReadV1, ProjectionSourceRecordDecodeErrorV1, StoredCommitRecordV1,
};

pub(super) enum SourceCommandReadV1<'a, 'read, 'context, 'ports> {
    Primary(&'a mut OriginalLogicalRead<'read, 'context, 'ports>),
}
impl SourceCommandReadV1<'_, '_, '_, '_> {
    fn command(
        &mut self,
        physical: CommitSequence,
    ) -> Result<ProjectionSourceCommandReadV1, StorageError> {
        match self {
            Self::Primary(read) => read.command(physical),
        }
    }
    fn command_covering(
        &mut self,
        target: CommitSequence,
    ) -> Result<(CommitSequence, ProjectionSourceCommandReadV1), StorageError> {
        match self {
            Self::Primary(read) => read.command_covering(target),
        }
    }
    fn join_event(
        &mut self,
        graph: &mut ProjectionSourceCommandReadV1,
        index: usize,
    ) -> Result<(), StorageError> {
        match self {
            Self::Primary(read) => read.join_event(graph, index),
        }
    }
}

pub(super) struct SourceCommandPrefixV1 {
    graph: Option<ProjectionSourceCommandReadV1>,
    frontier: Option<CommitSequence>,
    next: Option<CommitSequence>,
    next_physical: Option<CommitSequence>,
    index: usize,
    initial_seek: bool,
}
impl SourceCommandPrefixV1 {
    pub(super) fn new_from(
        start: Option<CommitSequence>,
        frontier: Option<CommitSequence>,
    ) -> Self {
        let initial_seek = start.is_some_and(|s| s > CommitSequence::first());
        Self {
            graph: None,
            frontier,
            next: start,
            next_physical: start,
            index: 0,
            initial_seek,
        }
    }
    pub(super) fn prepare_next(&mut self) -> Option<(CommitSequence, bool)> {
        let Some(expected) = self
            .next
            .filter(|n| self.frontier.is_some_and(|frontier| *n <= frontier))
        else {
            self.graph = None;
            return None;
        };
        let exhausted = self
            .graph
            .as_ref()
            .is_none_or(|graph| self.index == graph.commit_count());
        if exhausted {
            self.graph = None;
            self.index = 0;
        }
        Some((expected, exhausted))
    }
    pub(super) fn next_buffered_commit(
        &mut self,
    ) -> Result<Option<&StoredCommitRecordV1>, StorageError> {
        let Some((expected, exhausted)) = self.prepare_next() else {
            return Ok(None);
        };
        if exhausted {
            return Err(cursor_corrupt());
        }
        let graph = self.graph.as_ref().ok_or_else(cursor_corrupt)?;
        let commit = graph.commit(self.index).ok_or_else(cursor_corrupt)?;
        if commit.commit_sequence() != expected {
            return Err(cursor_corrupt());
        }
        self.index = self.index.checked_add(1).ok_or_else(cursor_corrupt)?;
        self.next = expected.checked_next();
        Ok(Some(commit))
    }
    pub(super) fn next_commit(
        &mut self,
        read: &mut SourceCommandReadV1<'_, '_, '_, '_>,
    ) -> Result<Option<&StoredCommitRecordV1>, StorageError> {
        let Some((expected, exhausted)) = self.prepare_next() else {
            return Ok(None);
        };
        if exhausted {
            let (physical, mut graph) = if self.initial_seek {
                read.command_covering(expected)?
            } else {
                let physical = self.next_physical.ok_or_else(cursor_corrupt)?;
                let graph = read.command(physical)?;
                (physical, graph)
            };
            for index in 0..graph.required_events().len() {
                read.join_event(&mut graph, index)?;
            }
            graph.finish_event_join().map_err(source_codec_error)?;
            if graph.commit_count() == 0 {
                return Err(cursor_corrupt());
            }
            let mut sequence = Some(physical);
            for index in 0..graph.commit_count() {
                let commit = graph.commit(index).ok_or_else(cursor_corrupt)?;
                if Some(commit.commit_sequence()) != sequence {
                    return Err(cursor_corrupt());
                }
                sequence = commit.commit_sequence().checked_next();
            }
            let start_index = if self.initial_seek {
                if physical > expected {
                    return Err(cursor_corrupt());
                }
                let offset = usize::try_from(expected.get() - physical.get())
                    .map_err(|_| cursor_corrupt())?;
                if offset >= graph.commit_count() {
                    return Err(cursor_corrupt());
                }
                offset
            } else {
                if physical != expected {
                    return Err(cursor_corrupt());
                }
                0
            };
            // Install only after all fields, joins and sequence checks succeed.
            self.initial_seek = false;
            self.index = start_index;
            self.next_physical = sequence;
            self.graph = Some(graph);
        }
        let graph = self.graph.as_ref().ok_or_else(cursor_corrupt)?;
        let commit = graph.commit(self.index).ok_or_else(cursor_corrupt)?;
        if commit.commit_sequence() != expected {
            return Err(cursor_corrupt());
        }
        self.index = self.index.checked_add(1).ok_or_else(cursor_corrupt)?;
        self.next = expected.checked_next();
        Ok(Some(commit))
    }
}
fn cursor_corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}
fn source_codec_error(error: ProjectionSourceRecordDecodeErrorV1) -> StorageError {
    match error {
        ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
            storage_error(StorageErrorKind::Unavailable)
        }
        _ => cursor_corrupt(),
    }
}
