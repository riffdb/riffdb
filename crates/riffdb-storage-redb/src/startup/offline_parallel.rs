//! Bounded same-pin row inspection for complete validation. No writer or evidence authority.
use super::*;
use crate::error::storage_error;
use riffdb_storage_api::{StorageError, StorageErrorKind};

pub(super) const MAX_ROWS: usize = riffdb_storage_api::MAX_INTEGRITY_FINDINGS;
const WORKERS: usize = 4;

pub(super) fn inspect_rows<T: Send>(
    count: usize,
    inspect: impl Fn(usize) -> Result<T, StorageError> + Sync,
) -> Result<Vec<Result<T, StorageError>>, StorageError> {
    if count > MAX_ROWS {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    if count < WORKERS * 2 {
        return Ok((0..count).map(inspect).collect());
    }
    std::thread::scope(|scope| {
        let chunk = count.div_ceil(WORKERS);
        let mut handles = Vec::with_capacity(WORKERS);
        let mut spawn_failure = None;
        for start in (0..count).step_by(chunk) {
            let end = (start + chunk).min(count);
            let inspect = &inspect;
            match std::thread::Builder::new()
                .name("riffdb-offline-check".to_owned())
                .spawn_scoped(scope, move || (start..end).map(inspect).collect::<Vec<_>>())
            {
                Ok(handle) => handles.push(handle),
                Err(_) => {
                    spawn_failure = Some(storage_error(StorageErrorKind::Unavailable));
                    break;
                }
            }
        }
        // Join every started worker, even after spawn failure or a panic. No
        // worker can outlive the immutable pin or the owner's mutation lease.
        let mut results = Vec::with_capacity(count);
        let mut join_failure = None;
        for handle in handles {
            match handle.join() {
                Ok(chunk) => results.extend(chunk),
                Err(_) => {
                    join_failure = Some(storage_error(StorageErrorKind::InvariantViolation));
                }
            }
        }
        if let Some(error) = spawn_failure.or(join_failure) {
            return Err(error);
        }
        if results.len() != count {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        // Results retain physical row order, irrespective of completion order.
        Ok(results)
    })
}

/// Original row-inspector input, or its existing command-cache result. The
/// stateful command cache stays on the owner thread; workers share only the
/// immutable engine pin and immutable publication facts.
type RowInspection = Result<Option<StructuralFinding>, StorageError>;
type AuditPage = Option<Vec<RowInspection>>;

enum AuditInspection {
    Ready(RowInspection),
    Row {
        index: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    RawEntity {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    RawIndex {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    RawTerminal {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    RawProvenance {
        key: Vec<u8>,
        value: Vec<u8>,
    },
}

enum ParallelOutcome {
    Ready(RowInspection),
    Entity {
        decoded_key: Option<riffdb_types::EntityKey>,
        record:
            Option<Result<Box<riffdb_storage_api::StoredEntityRecordV1>, StructuralFindingCode>>,
        binding_ok: bool,
    },
    Terminal {
        finding: Option<StructuralFinding>,
        plan: Result<Option<riffdb_storage_api::ExecutablePlanRef>, ()>,
        is_execution_failed: bool,
    },
    TerminalCommandLocator(Box<IdempotencyRecordV1>),
    Provenance {
        finding: Option<StructuralFinding>,
        plan: Result<riffdb_storage_api::ExecutablePlanRef, ()>,
    },
    ProvenanceNeedsOwner,
}

fn evaluate_audit_inspection<O: EvidenceScanReadOwnerV1>(
    phase: usize,
    read: &ReadTransaction,
    read_cache: Option<&StructuralReadCache>,
    context: &StructuralInspectContext<'_, O>,
    cancellation: Option<&AtomicBool>,
    item: &AuditInspection,
) -> Result<ParallelOutcome, StorageError> {
    if cancellation.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    match item {
        AuditInspection::Ready(result) => Ok(ParallelOutcome::Ready(result.clone())),
        AuditInspection::RawEntity { key, value } => {
            let Ok(decoded_key) = keys::decode_entity_key(key) else {
                return Ok(ParallelOutcome::Entity {
                    decoded_key: None,
                    record: None,
                    binding_ok: false,
                });
            };
            let record = decoded(codec::decode_entity_record_v1(value));
            let binding_ok = record
                .as_ref()
                .is_ok_and(|rec| context.binding_bundles.contains(rec.schema_binding()));
            Ok(ParallelOutcome::Entity {
                decoded_key: Some(decoded_key),
                record: Some(record.map(Box::new)),
                binding_ok,
            })
        }
        AuditInspection::RawIndex { key, value } => {
            let finding = inspect_index_row(context.binding_bundles, key, value)?;
            Ok(ParallelOutcome::Ready(Ok(finding)))
        }
        AuditInspection::RawTerminal { key, value } => {
            let record = decoded(codec::decode_idempotency_record_v1(value));
            if matches!(record, Ok(IdempotencyRecordV1::CommandLocator(_))) {
                let Ok(locator) = record else {
                    return Err(invariant());
                };
                return Ok(ParallelOutcome::TerminalCommandLocator(Box::new(locator)));
            }
            let is_execution_failed = matches!(record, Ok(IdempotencyRecordV1::ExecutionFailed(_)));
            let plan = match (&record, keys::decode_idempotency_key(key)) {
                (Ok(IdempotencyRecordV1::StoredOutcome(v)), Ok(physical))
                    if v.identity().storage_key().ok().as_ref() == Some(&physical) =>
                {
                    Ok(Some(v.plan().clone()))
                }
                (Ok(IdempotencyRecordV1::ExecutionFailed(v)), Ok(physical))
                    if v.pending().identity().storage_key().ok().as_ref() == Some(&physical) =>
                {
                    Ok(Some(v.pending().plan().clone()))
                }
                _ => Err(()),
            };
            let read_cache = read_cache.ok_or_else(invariant)?;
            let mut scope = context.engine.begin_evidence_read_scope()?;
            let finding = inspect_materialized_terminal_row(
                read_cache,
                context.binding_bundles,
                context.inputs,
                context.database_id,
                key,
                record,
            )?;
            scope.finish()?;
            Ok(ParallelOutcome::Terminal {
                finding,
                plan,
                is_execution_failed,
            })
        }
        AuditInspection::RawProvenance { key, value } => {
            let Ok(record) = decoded(codec::decode_provenance_record_v1(value)) else {
                return Ok(ParallelOutcome::ProvenanceNeedsOwner);
            };
            let plan = match keys::decode_provenance_key(key) {
                Ok(id) if record.provenance_id() == id => Ok(record.plan().clone()),
                _ => Err(()),
            };
            let read_cache = read_cache.ok_or_else(invariant)?;
            let mut scope = context.engine.begin_evidence_read_scope()?;
            let finding = inspect_materialized_provenance_row(
                read_cache,
                context.binding_bundles,
                key,
                &record,
            )?;
            scope.finish()?;
            Ok(ParallelOutcome::Provenance { finding, plan })
        }
        AuditInspection::Row { index, key, value } => {
            let mut scope = context.engine.begin_evidence_read_scope()?;
            let result = if phase == 21 {
                let read_cache = read_cache.ok_or_else(invariant)?;
                read_cache.inspect_audit_row_cached(read, context, *index, key, value)
            } else if phase == 22 {
                let read_cache = read_cache.ok_or_else(invariant)?;
                read_cache.inspect_audit_by_request_row_cached(read, context.segments, key, value)
            } else {
                inspect_table_row_from_bytes(read, context, phase, *index, key, value)
            };
            scope.finish()?;
            Ok(ParallelOutcome::Ready(result))
        }
    }
}

impl<O: EvidenceScanReadOwnerV1> EvidenceScanCoreV1<O> {
    fn apply_entity_outcome(
        &mut self,
        decoded_key: Option<riffdb_types::EntityKey>,
        record: Option<
            Result<Box<riffdb_storage_api::StoredEntityRecordV1>, StructuralFindingCode>,
        >,
        binding_ok: bool,
    ) -> Result<Option<StructuralFinding>, StorageError> {
        let Some(decoded_key) = decoded_key else {
            return Ok(Some(authoritative(StructuralFindingCode::MalformedRecord)));
        };
        self.mark_entity_row_seen(&decoded_key);
        let record = match record.ok_or_else(invariant)? {
            Ok(rec) => rec,
            Err(code) => return Ok(Some(authoritative(code))),
        };
        if let Some(state) = self.entity_chains.as_mut()
            && let Some(chain) = state.chains.get_mut(record.target())
        {
            chain.consumed = true;
        }
        if record.target().key() != &decoded_key {
            return Ok(Some(authoritative(
                StructuralFindingCode::CrossLinkMismatch,
            )));
        }
        if !binding_ok {
            return Ok(Some(authoritative(StructuralFindingCode::MissingCrossLink)));
        }
        let history_ok = {
            let state = self.entity_chains.as_mut().ok_or_else(invariant)?;
            match state.chains.get(record.target()) {
                Some(chain) => entity_row_matches_chain(chain, &record),
                None => state.pruned_floor > 0,
            }
        };
        Ok((!history_ok).then(|| authoritative(StructuralFindingCode::MissingCrossLink)))
    }

    pub(super) fn inspect_parallel_audit_page(
        &mut self,
        position: u64,
        requested: u64,
    ) -> Result<AuditPage, StorageError> {
        if !matches!(
            self.purpose,
            EvidenceOpenPurpose::OfflineIntegrityScrub | EvidenceOpenPurpose::Startup
        ) || self.bounded_dirty_startup
            || self.checkpoint.is_some()
        {
            return Ok(None);
        }
        let Some(cursors) = self.structural_cursors.as_ref() else {
            return Ok(None);
        };
        let phase = cursors.phase;
        if !matches!(phase, 5 | 6 | 8 | 11 | 21 | 22) {
            return Ok(None);
        }
        let remaining = self.structural_counts[phase]
            .checked_sub(cursors.consumed_in_phase)
            .ok_or_else(invariant)?;
        if remaining == 0 {
            return Ok(None);
        }
        if phase == 5 {
            self.ensure_entity_chains_built()?;
        }
        if matches!(phase, 8 | 11 | 21 | 22) {
            if matches!(phase, 8 | 11 | 21) {
                self.ensure_command_cache()?;
            }
            self.ensure_structural_read_cache()?;
        }
        let count = requested.min(remaining).min(MAX_ROWS as u64) as usize;
        let mut rows = Vec::with_capacity(count);
        let mut bytes = 0usize;
        // Each copied key/value is bounded before allocation by the common
        // structural reader. Admit its maximum combined charge before reading
        // another row. Thus this page owns at most 64 MiB of input, not 256
        // maximum-sized envelopes. Worker outputs remain at most 256 findings.
        const MAX_ONE_ROW: usize = 2 * riffdb_storage_api::MAX_DURABLE_ENCODED_CONTENT_BYTES;
        const MAX_PAGE_INPUT: usize = 2 * MAX_ONE_ROW;
        for offset in 0..count {
            if bytes > MAX_PAGE_INPUT - MAX_ONE_ROW {
                break;
            }
            let row = self
                .next_structural_row_raw()
                .and_then(source_validation_admission::RawStructuralRowV1::into_existing_parts);
            let (actual_phase, index, key, value) = match row {
                Ok(row) => row,
                Err(error) => {
                    rows.push(AuditInspection::Ready(Err(error)));
                    break;
                }
            };
            let relative = position
                .checked_add(offset as u64)
                .and_then(|v| v.checked_sub(1))
                .ok_or_else(invariant)?;
            let before = self.structural_counts[..phase]
                .iter()
                .try_fold(0_u64, |sum, count| {
                    sum.checked_add(*count).ok_or_else(invariant)
                })?;
            if actual_phase != phase
                || index != relative.checked_sub(before).ok_or_else(invariant)?
            {
                rows.push(AuditInspection::Ready(Err(invariant())));
                break;
            }
            bytes = bytes
                .checked_add(key.len())
                .and_then(|v| v.checked_add(value.len()))
                .ok_or_else(limit_exceeded)?;
            if phase == 5 {
                rows.push(AuditInspection::RawEntity { key, value });
            } else if phase == 6 {
                rows.push(AuditInspection::RawIndex { key, value });
            } else if phase == 8 {
                rows.push(AuditInspection::RawTerminal { key, value });
            } else if phase == 11 {
                rows.push(AuditInspection::RawProvenance { key, value });
            } else if phase == 21 {
                let inspect_index = keys::decode_audit_key(&key)
                    .map(|sequence| sequence.get().saturating_sub(1))
                    .unwrap_or(index);
                match inspect_cached_command_audit_row(
                    self.validation_read.as_ref().ok_or_else(invariant)?,
                    &self.command_history,
                    inspect_index,
                    &key,
                    &value,
                ) {
                    Ok(Some(finding)) => rows.push(AuditInspection::Ready(Ok(finding))),
                    Ok(None) => rows.push(AuditInspection::Row {
                        index: inspect_index,
                        key,
                        value,
                    }),
                    Err(error) => {
                        rows.push(AuditInspection::Ready(Err(error)));
                        break;
                    }
                }
            } else {
                rows.push(AuditInspection::Row { index, key, value });
            }
        }
        if rows
            .iter()
            .all(|row| matches!(row, AuditInspection::Ready(_)))
        {
            let mut results = Vec::with_capacity(rows.len());
            for row in rows {
                if let AuditInspection::Ready(result) = row {
                    results.push(result);
                }
            }
            if phase == 21 {
                self.walked_suffix_counts[phase] = self.walked_suffix_counts[phase]
                    .checked_add(results.len() as u64)
                    .ok_or_else(limit_exceeded)?;
            }
            return Ok(Some(results));
        }
        let read = self.validation_read.as_ref().ok_or_else(invariant)?;
        let read_cache = self.structural_read_cache.as_ref();
        let context = StructuralInspectContext {
            engine: &self.shared,
            inputs: &self.inputs,
            segments: &self.segments,
            binding_bundles: &self.binding_bundles,
            publication_audits: self.publication_audits.as_ref().ok_or_else(invariant)?,
            database_id: self.database_id,
        };
        let cancellation = self.cancellation.as_deref();
        let outcomes = inspect_rows(rows.len(), |index| {
            evaluate_audit_inspection(
                phase,
                read,
                read_cache,
                &context,
                cancellation,
                &rows[index],
            )
        })?;
        let mut results = Vec::with_capacity(outcomes.len());
        for (row, outcome) in rows.into_iter().zip(outcomes) {
            match outcome {
                Err(error) => {
                    results.push(Err(error));
                }
                Ok(ParallelOutcome::Ready(result)) => {
                    results.push(result);
                }
                Ok(ParallelOutcome::Entity {
                    decoded_key,
                    record,
                    binding_ok,
                }) => {
                    results.push(self.apply_entity_outcome(decoded_key, record, binding_ok));
                }
                Ok(ParallelOutcome::Terminal {
                    finding,
                    plan,
                    is_execution_failed,
                }) => {
                    if is_execution_failed {
                        self.terminal_execution_failure_rows =
                            self.terminal_execution_failure_rows.saturating_add(1);
                    }
                    if let Some(collector) = self.idempotency_plan_collector.as_mut() {
                        match plan {
                            Ok(Some(plan)) => collector.push_valid(&plan),
                            Ok(None) => {}
                            Err(()) => collector.fail(corrupt()),
                        }
                    }
                    results.push(Ok(finding));
                }
                Ok(ParallelOutcome::TerminalCommandLocator(record)) => {
                    let AuditInspection::RawTerminal { key, .. } = row else {
                        return Err(invariant());
                    };
                    if let Some(collector) = self.idempotency_plan_collector.as_mut() {
                        collector.idempotency_record(&key, Ok(record.as_ref()));
                    }
                    let read = self.validation_read.as_ref().ok_or_else(invariant)?;
                    let read_cache = self.structural_read_cache.as_ref().ok_or_else(invariant)?;
                    let res = inspect_terminal_row(
                        read,
                        read_cache,
                        &self.command_history,
                        &self.binding_bundles,
                        &self.inputs,
                        self.database_id,
                        &key,
                        Ok(*record),
                    );
                    results.push(res);
                }
                Ok(ParallelOutcome::Provenance { finding, plan }) => {
                    if let Some(collector) = self.provenance_plan_collector.as_mut() {
                        match plan {
                            Ok(plan) => collector.push_valid(&plan),
                            Err(()) => collector.fail(corrupt()),
                        }
                    }
                    results.push(Ok(finding));
                }
                Ok(ParallelOutcome::ProvenanceNeedsOwner) => {
                    let AuditInspection::RawProvenance { key, value } = row else {
                        return Err(invariant());
                    };
                    let read = self.validation_read.as_ref().ok_or_else(invariant)?;
                    let read_cache = self.structural_read_cache.as_ref().ok_or_else(invariant)?;
                    let res = inspect_provenance_row(
                        read,
                        read_cache,
                        &self.command_history,
                        &self.binding_bundles,
                        &key,
                        &value,
                    );
                    if let Some(collector) = self.provenance_plan_collector.as_mut() {
                        collector.provenance_row(&key, &value);
                    }
                    results.push(res);
                }
            }
        }
        if phase == 5 {
            self.maybe_queue_orphans_after_entity_row();
        }
        if phase == 21 {
            self.walked_suffix_counts[phase] = self.walked_suffix_counts[phase]
                .checked_add(results.len() as u64)
                .ok_or_else(limit_exceeded)?;
        }
        Ok(Some(results))
    }

    /// Drains one entire parallel structural phase (`5 | 6 | 8 | 11 | 21 | 22`)
    /// inside `walk_complete_structural` using a single 4-worker
    /// `std::thread::scope` (`ADR-0441` decision 3), eliminating per-page OS
    /// thread churn while retaining `<= MAX_ROWS` (`256`) rows and `<= 64 MiB`
    /// input per batch, exact physical row order, and immediate fail-closed
    /// exit on the first finding or cancellation.
    pub(super) fn try_drain_parallel_phase_scoped(
        &mut self,
        cursor: &mut StructuralEvidenceCursor,
    ) -> Result<bool, StorageError> {
        if !matches!(
            self.purpose,
            EvidenceOpenPurpose::OfflineIntegrityScrub | EvidenceOpenPurpose::Startup
        ) || self.bounded_dirty_startup
            || self.checkpoint.is_some()
            || cursor.position() == 0
            || cursor.position() >= self.source_component_start
            || cursor.position() >= self.structural_total
        {
            return Ok(false);
        }
        if cursor != &self.next_structural {
            return Err(invariant());
        }
        self.ensure_structural_continuity()?;
        let Some((phase, remaining)) = self.structural_cursors.as_ref().map(|c| {
            (
                c.phase,
                self.structural_counts
                    .get(c.phase)
                    .copied()
                    .unwrap_or(0)
                    .saturating_sub(c.consumed_in_phase),
            )
        }) else {
            return Ok(false);
        };
        if !matches!(phase, 5 | 6 | 8 | 11 | 21 | 22) || remaining < (WORKERS * 2) as u64 {
            return Ok(false);
        }
        let source_start = self
            .structural_counts
            .iter()
            .chain(
                self.additive_structural_counts[..EXISTING_ADDITIVE_STRUCTURAL_TABLE_COUNT].iter(),
            )
            .try_fold(1_u64, |n, count| {
                n.checked_add(*count).ok_or_else(limit_exceeded)
            })?;
        if cursor.position() >= source_start {
            return Ok(false);
        }
        if phase == 5 {
            self.ensure_entity_chains_built()?;
        }
        if matches!(phase, 8 | 11 | 21 | 22) {
            if matches!(phase, 8 | 11 | 21) {
                self.ensure_command_cache()?;
            }
            self.ensure_structural_read_cache()?;
        }
        // Open the phase's table range once before entering the scope so the
        // owner thread advances only `cursors.bytes` while workers borrow
        // immutable references to the pinned snapshot and caches.
        let need_open = self
            .structural_cursors
            .as_ref()
            .ok_or_else(invariant)?
            .bytes
            .is_none();
        if need_open {
            let transaction = self.validation_read.as_ref().ok_or_else(invariant)?;
            let table = match phase {
                5 => transaction.open_table(ENTITIES).map_err(table_error)?,
                6 => transaction
                    .open_table(SECONDARY_INDEXES)
                    .map_err(table_error)?,
                8 => transaction.open_table(IDEMPOTENCY).map_err(table_error)?,
                11 => transaction.open_table(PROVENANCE).map_err(table_error)?,
                21 => transaction.open_table(AUDIT).map_err(table_error)?,
                22 => transaction
                    .open_table(AUDIT_BY_REQUEST)
                    .map_err(table_error)?,
                _ => return Err(invariant()),
            };
            let range = self.open_structural_phase_range(phase, table)?;
            self.structural_cursors
                .as_mut()
                .ok_or_else(invariant)?
                .bytes = Some(range);
        }

        let before = self.structural_counts[..phase]
            .iter()
            .try_fold(0_u64, |sum, count| {
                sum.checked_add(*count).ok_or_else(invariant)
            })?;
        let phase_total = self.structural_counts[phase];
        let read = self.validation_read.as_ref().ok_or_else(invariant)?;
        let read_cache = self.structural_read_cache.as_ref();
        let context = StructuralInspectContext {
            engine: &self.shared,
            inputs: &self.inputs,
            segments: &self.segments,
            binding_bundles: &self.binding_bundles,
            publication_audits: self.publication_audits.as_ref().ok_or_else(invariant)?,
            database_id: self.database_id,
        };
        let cancellation = self.cancellation.as_deref();
        let durable_commit_epoch = self.durable_commit_epoch;
        let structural_total = self.structural_total;
        let database_id = self.database_id;
        let cursors = self.structural_cursors.as_mut().ok_or_else(invariant)?;
        let command_history = &self.command_history;
        let entity_chains = &mut self.entity_chains;
        let terminal_execution_failure_rows = &mut self.terminal_execution_failure_rows;
        let idempotency_plan_collector = &mut self.idempotency_plan_collector;
        let provenance_plan_collector = &mut self.provenance_plan_collector;
        let walked_suffix_counts = &mut self.walked_suffix_counts;
        let next_structural = &mut self.next_structural;

        const MAX_ONE_ROW: usize = 2 * riffdb_storage_api::MAX_DURABLE_ENCODED_CONTENT_BYTES;
        const MAX_PAGE_INPUT: usize = 2 * MAX_ONE_ROW;

        let loop_result: Result<(), StorageError> = std::thread::scope(|scope| {
            type Batch = Vec<AuditInspection>;
            type BatchOut = Vec<Result<ParallelOutcome, StorageError>>;
            let mut work_txs = Vec::with_capacity(WORKERS);
            let mut done_rxs = Vec::with_capacity(WORKERS);
            let mut handles = Vec::with_capacity(WORKERS);
            let mut spawn_failure = None;
            for _ in 0..WORKERS {
                let (w_tx, w_rx) = std::sync::mpsc::sync_channel::<Batch>(1);
                let (d_tx, d_rx) = std::sync::mpsc::sync_channel::<BatchOut>(1);
                let ctx_ref = &context;
                match std::thread::Builder::new()
                    .name("riffdb-offline-check".to_owned())
                    .spawn_scoped(scope, move || {
                        while let Ok(batch) = w_rx.recv() {
                            let out = batch
                                .iter()
                                .map(|item| {
                                    evaluate_audit_inspection(
                                        phase,
                                        read,
                                        read_cache,
                                        ctx_ref,
                                        cancellation,
                                        item,
                                    )
                                })
                                .collect::<Vec<_>>();
                            if d_tx.send(out).is_err() {
                                break;
                            }
                        }
                    }) {
                    Ok(handle) => {
                        work_txs.push(w_tx);
                        done_rxs.push(d_rx);
                        handles.push(handle);
                    }
                    Err(_) => {
                        spawn_failure = Some(storage_error(StorageErrorKind::Unavailable));
                        break;
                    }
                }
            }
            if let Some(error) = spawn_failure {
                drop(work_txs);
                for handle in handles {
                    let _ = handle.join();
                }
                return Err(error);
            }

            let mut phase_err: Option<StorageError> = None;
            while cursors.consumed_in_phase < phase_total
                && cursor.position() < source_start
                && cursor.position() < structural_total
            {
                if cancellation.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                    phase_err = Some(storage_error(StorageErrorKind::Unavailable));
                    break;
                }
                match context.engine.scan_epoch_matches(durable_commit_epoch) {
                    Ok(true) => {}
                    Ok(false) => {
                        phase_err = Some(corrupt());
                        break;
                    }
                    Err(error) => {
                        phase_err = Some(error);
                        break;
                    }
                }
                if let Err(error) = context.engine.validate_scan_binding(read) {
                    phase_err = Some(error);
                    break;
                }
                let rem_phase = phase_total - cursors.consumed_in_phase;
                let rem_total = structural_total - cursor.position();
                let rem_source = source_start - cursor.position();
                let mut count = rem_phase
                    .min(rem_total)
                    .min(rem_source)
                    .min(MAX_ROWS as u64);
                if count == rem_total {
                    let row_budget =
                        (MAX_ROWS as u64).saturating_sub(ENTITY_CHAIN_ORPHAN_FINDING_CAP as u64);
                    if count > row_budget {
                        count = row_budget;
                    }
                }
                let count = count as usize;
                let mut rows = Vec::with_capacity(count);
                let mut bytes = 0usize;
                for offset in 0..count {
                    if bytes > MAX_PAGE_INPUT - MAX_ONE_ROW {
                        break;
                    }
                    let next_row = cursors
                        .bytes
                        .as_mut()
                        .ok_or_else(invariant)?
                        .next()
                        .transpose()
                        .map_err(precommit_storage_error);
                    let (key, value) = match next_row {
                        Ok(Some((k, v))) => match copy_structural_row(k.value(), v.value()) {
                            Ok(pair) => pair,
                            Err(error) => {
                                phase_err = Some(error);
                                break;
                            }
                        },
                        Ok(None) => {
                            phase_err = Some(corrupt());
                            break;
                        }
                        Err(error) => {
                            phase_err = Some(error);
                            break;
                        }
                    };
                    let index = cursors.consumed_in_phase;
                    cursors.consumed_in_phase = cursors
                        .consumed_in_phase
                        .checked_add(1)
                        .ok_or_else(limit_exceeded)?;
                    let relative = cursor
                        .position()
                        .checked_add(offset as u64)
                        .and_then(|v| v.checked_sub(1))
                        .ok_or_else(invariant)?;
                    if index != relative.checked_sub(before).ok_or_else(invariant)? {
                        phase_err = Some(invariant());
                        break;
                    }
                    bytes = bytes
                        .checked_add(key.len())
                        .and_then(|v| v.checked_add(value.len()))
                        .ok_or_else(limit_exceeded)?;
                    if phase == 5 {
                        rows.push(AuditInspection::RawEntity { key, value });
                    } else if phase == 6 {
                        rows.push(AuditInspection::RawIndex { key, value });
                    } else if phase == 8 {
                        rows.push(AuditInspection::RawTerminal { key, value });
                    } else if phase == 11 {
                        rows.push(AuditInspection::RawProvenance { key, value });
                    } else if phase == 21 {
                        let inspect_index = keys::decode_audit_key(&key)
                            .map(|sequence| sequence.get().saturating_sub(1))
                            .unwrap_or(index);
                        match inspect_cached_command_audit_row(
                            read,
                            command_history,
                            inspect_index,
                            &key,
                            &value,
                        ) {
                            Ok(Some(finding)) => rows.push(AuditInspection::Ready(Ok(finding))),
                            Ok(None) => rows.push(AuditInspection::Row {
                                index: inspect_index,
                                key,
                                value,
                            }),
                            Err(error) => {
                                phase_err = Some(error);
                                break;
                            }
                        }
                    } else {
                        rows.push(AuditInspection::Row { index, key, value });
                    }
                }
                if phase_err.is_some() {
                    break;
                }
                let inspected = rows.len();
                let mut outcomes = Vec::with_capacity(inspected);
                let mut saved_rows = Vec::with_capacity(inspected);
                if inspected < WORKERS * 2
                    || rows
                        .iter()
                        .all(|row| matches!(row, AuditInspection::Ready(_)))
                {
                    for item in rows {
                        let out = evaluate_audit_inspection(
                            phase,
                            read,
                            read_cache,
                            &context,
                            cancellation,
                            &item,
                        );
                        saved_rows.push(item);
                        outcomes.push(out);
                    }
                } else {
                    // Dispatch across the already-running 4 scoped workers.
                    let chunk = inspected.div_ceil(WORKERS);
                    let mut dispatched = 0usize;
                    let mut iter = rows.into_iter();
                    for work_tx in work_txs.iter().take(WORKERS) {
                        let mut sub = Vec::with_capacity(chunk);
                        for _ in 0..chunk {
                            if let Some(item) = iter.next() {
                                sub.push(item);
                            } else {
                                break;
                            }
                        }
                        if sub.is_empty() {
                            break;
                        }
                        // Preserve owner-needed keys/values only for command locators / fallback.
                        for item in &sub {
                            match item {
                                AuditInspection::RawTerminal { key, value } => {
                                    saved_rows.push(AuditInspection::RawTerminal {
                                        key: key.clone(),
                                        value: value.clone(),
                                    });
                                }
                                AuditInspection::RawProvenance { key, value } => {
                                    saved_rows.push(AuditInspection::RawProvenance {
                                        key: key.clone(),
                                        value: value.clone(),
                                    });
                                }
                                _ => saved_rows.push(AuditInspection::Ready(Ok(None))),
                            }
                        }
                        if work_tx.send(sub).is_err() {
                            phase_err = Some(storage_error(StorageErrorKind::InvariantViolation));
                            break;
                        }
                        dispatched += 1;
                    }
                    if phase_err.is_some() {
                        break;
                    }
                    for done_rx in done_rxs.iter().take(dispatched) {
                        match done_rx.recv() {
                            Ok(chunk_out) => outcomes.extend(chunk_out),
                            Err(_) => {
                                phase_err =
                                    Some(storage_error(StorageErrorKind::InvariantViolation));
                                break;
                            }
                        }
                    }
                    if phase_err.is_some() {
                        break;
                    }
                }

                for (row, outcome) in saved_rows.into_iter().zip(outcomes) {
                    let finding_res: Result<Option<StructuralFinding>, StorageError> = match outcome
                    {
                        Err(error) => Err(error),
                        Ok(ParallelOutcome::Ready(res)) => res,
                        Ok(ParallelOutcome::Entity {
                            decoded_key,
                            record,
                            binding_ok,
                        }) => {
                            if let Some(decoded_key) = decoded_key {
                                if let Some(state) = entity_chains.as_mut() {
                                    mark_entity_chain_consumed(&mut state.chains, &decoded_key);
                                }
                                match record {
                                    Some(Ok(rec)) => {
                                        if let Some(state) = entity_chains.as_mut()
                                            && let Some(chain) = state.chains.get_mut(rec.target())
                                        {
                                            chain.consumed = true;
                                        }
                                        if rec.target().key() != &decoded_key {
                                            Ok(Some(authoritative(
                                                StructuralFindingCode::CrossLinkMismatch,
                                            )))
                                        } else if !binding_ok {
                                            Ok(Some(authoritative(
                                                StructuralFindingCode::MissingCrossLink,
                                            )))
                                        } else {
                                            let history_ok = match entity_chains.as_ref() {
                                                Some(state) => match state.chains.get(rec.target())
                                                {
                                                    Some(chain) => {
                                                        entity_row_matches_chain(chain, &rec)
                                                    }
                                                    None => state.pruned_floor > 0,
                                                },
                                                None => false,
                                            };
                                            Ok((!history_ok).then(|| {
                                                authoritative(
                                                    StructuralFindingCode::MissingCrossLink,
                                                )
                                            }))
                                        }
                                    }
                                    Some(Err(code)) => Ok(Some(authoritative(code))),
                                    None => Err(invariant()),
                                }
                            } else {
                                Ok(Some(authoritative(StructuralFindingCode::MalformedRecord)))
                            }
                        }
                        Ok(ParallelOutcome::Terminal {
                            finding,
                            plan,
                            is_execution_failed,
                        }) => {
                            if is_execution_failed {
                                *terminal_execution_failure_rows =
                                    terminal_execution_failure_rows.saturating_add(1);
                            }
                            if let Some(collector) = idempotency_plan_collector.as_mut() {
                                match plan {
                                    Ok(Some(plan)) => collector.push_valid(&plan),
                                    Ok(None) => {}
                                    Err(()) => collector.fail(corrupt()),
                                }
                            }
                            Ok(finding)
                        }
                        Ok(ParallelOutcome::TerminalCommandLocator(record)) => {
                            let AuditInspection::RawTerminal { key, .. } = row else {
                                phase_err = Some(invariant());
                                break;
                            };
                            if let Some(collector) = idempotency_plan_collector.as_mut() {
                                collector.idempotency_record(&key, Ok(record.as_ref()));
                            }
                            let read_cache = read_cache.ok_or_else(invariant)?;
                            inspect_terminal_row(
                                read,
                                read_cache,
                                command_history,
                                context.binding_bundles,
                                context.inputs,
                                database_id,
                                &key,
                                Ok(*record),
                            )
                        }
                        Ok(ParallelOutcome::Provenance { finding, plan }) => {
                            if let Some(collector) = provenance_plan_collector.as_mut() {
                                match plan {
                                    Ok(plan) => collector.push_valid(&plan),
                                    Err(()) => collector.fail(corrupt()),
                                }
                            }
                            Ok(finding)
                        }
                        Ok(ParallelOutcome::ProvenanceNeedsOwner) => {
                            let AuditInspection::RawProvenance { key, value } = row else {
                                phase_err = Some(invariant());
                                break;
                            };
                            let read_cache = read_cache.ok_or_else(invariant)?;
                            let res = inspect_provenance_row(
                                read,
                                read_cache,
                                command_history,
                                context.binding_bundles,
                                &key,
                                &value,
                            );
                            if let Some(collector) = provenance_plan_collector.as_mut() {
                                collector.provenance_row(&key, &value);
                            }
                            res
                        }
                    };
                    match finding_res {
                        Ok(None) => {}
                        Ok(Some(_)) => {
                            phase_err = Some(storage_error(StorageErrorKind::CorruptData));
                            break;
                        }
                        Err(error) => {
                            phase_err = Some(error);
                            break;
                        }
                    }
                }
                if phase_err.is_some() {
                    break;
                }
                if phase == 21 {
                    walked_suffix_counts[phase] = walked_suffix_counts[phase]
                        .checked_add(inspected as u64)
                        .ok_or_else(limit_exceeded)?;
                }
                let next = cursor
                    .advanced(inspected as u64)
                    .map_err(value_error_as_storage)?;
                *cursor = next;
                *next_structural = next;
            }

            drop(work_txs);
            let mut join_failure = None;
            for handle in handles {
                if handle.join().is_err() {
                    join_failure = Some(storage_error(StorageErrorKind::InvariantViolation));
                }
            }
            if let Some(error) = phase_err.or(join_failure) {
                return Err(error);
            }
            Ok(())
        });

        loop_result?;
        if phase == 5 {
            self.maybe_queue_orphans_after_entity_row();
            if !self.pending_entity_orphan_findings.is_empty() {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            self.entity_chains = None;
        }
        // Advance past this phase's drained cursor just like next_structural_row_raw.
        if let Some(cursors) = self.structural_cursors.as_mut()
            && cursors.phase == phase
            && cursors.consumed_in_phase == phase_total
        {
            cursors.bytes = None;
            cursors.phase = cursors.phase.checked_add(1).ok_or_else(invariant)?;
            cursors.consumed_in_phase = 0;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Barrier, Condvar, Mutex};

    // req: REC-006, STO-031
    #[test]
    fn offline_parallel_joins_all_inspections_before_reporting_first_failure() {
        let visited = AtomicU64::new(0);
        let results = inspect_rows(16, |index| {
            visited.fetch_or(1 << index, Ordering::SeqCst);
            if index == 0 {
                Err(storage_error(StorageErrorKind::CorruptData))
            } else if index == 12 {
                Err(storage_error(StorageErrorKind::Unavailable))
            } else {
                Ok(index)
            }
        });
        assert_eq!(
            visited.load(Ordering::SeqCst),
            (1 << 16) - 1,
            "all bounded workers must join before reporting an ordered row failure"
        );
        let results = results.expect("workers joined");
        assert_eq!(
            results[0].as_ref().unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
        assert_eq!(
            results[12].as_ref().unwrap_err().kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(*results[15].as_ref().unwrap(), 15);
    }

    // req: REC-006, STO-031
    #[test]
    fn offline_parallel_preserves_row_order_when_later_workers_finish_first() {
        let barrier = Barrier::new(WORKERS);
        let completed = (Mutex::new(false), Condvar::new());
        let results = inspect_rows(16, |index| {
            if index.is_multiple_of(4) {
                barrier.wait();
            }
            if index == 0 {
                let (lock, ready) = &completed;
                let mut later = lock.lock().unwrap();
                while !*later {
                    later = ready.wait(later).unwrap();
                }
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if index == 15 {
                let (lock, ready) = &completed;
                *lock.lock().unwrap() = true;
                ready.notify_one();
            }
            Ok(index)
        })
        .expect("bounded workers joined");
        assert_eq!(results.len(), 16);
        for (index, result) in results.into_iter().enumerate() {
            if index == 0 {
                assert_eq!(result.unwrap_err().kind(), StorageErrorKind::CorruptData);
            } else {
                assert_eq!(result.unwrap(), index);
            }
        }
    }

    // req: REC-006, STO-031
    #[test]
    fn offline_parallel_refuses_oversized_batches_without_starting_work() {
        let visited = AtomicU64::new(0);
        let result = inspect_rows(MAX_ROWS + 1, |_| {
            visited.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::LimitExceeded);
        assert_eq!(visited.load(Ordering::SeqCst), 0);
    }
}
