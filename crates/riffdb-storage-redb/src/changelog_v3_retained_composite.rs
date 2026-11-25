//! The same complete source validation, paged over an acknowledged composite pin.

use super::*;

impl RetainedHistoryValidation {
    pub(super) fn composite_receipts(&mut self, limit: usize) -> Result<bool, StorageError> {
        let source = self.root.as_ref().ok_or_else(corrupt)?.clone();
        let table = source.open_table(HISTORY).map_err(table_error)?;
        let start_sequence = match self.after_receipt {
            Some(key) => {
                let previous = u64::from_be_bytes(key);
                if previous == self.history.tail().sequence().get() {
                    None
                } else {
                    Some(previous.checked_add(1).ok_or_else(corrupt)?)
                }
            }
            None => Some(self.history.minimum_resume().sequence().get()),
        };
        if let Some(start_sequence) = start_sequence {
            let mut bytes = 0_usize;
            let mut stopped_on_bytes = false;
            source.visit_receipt_summary_page_with_cache(
                &table,
                &mut self.page_cache,
                start_sequence,
                self.history.tail().sequence().get(),
                limit,
                |sequence, summary| {
                    if summary.encoded_len() > MAX_CHANGELOG_FRAME_BYTES {
                        return Err(corrupt());
                    }
                    let next = bytes
                        .checked_add(summary.encoded_len())
                        .ok_or_else(corrupt)?;
                    if next > MAX_CHANGELOG_FRAME_BYTES {
                        stopped_on_bytes = true;
                        return Ok(false);
                    }
                    if summary.binding().sequence != sequence
                        || sequence > self.history.tail().sequence()
                    {
                        return Err(corrupt());
                    }
                    self.closed.observe(&summary, self.history, &source)?;
                    if self.first {
                        summary
                            .validate_terminal_receipt(self.covered)
                            .map_err(|_| corrupt())?;
                        self.first = false;
                    } else {
                        self.covered = summary
                            .advance_history(self.covered)
                            .map_err(|_| corrupt())?;
                    }
                    if !matches!(
                        summary.attribution(),
                        ChangelogAttributionV3::HistoryReclamation
                            | ChangelogAttributionV3::ValidatedPrefixCheckpoint
                    ) {
                        self.independent_sequence = sequence.get();
                    }
                    self.step_rows[usize::from(self.initial_pass_complete)] =
                        self.step_rows[usize::from(self.initial_pass_complete)].saturating_add(1);
                    #[cfg(test)]
                    {
                        self.rows_read[0] += 1;
                    }
                    self.after_receipt = Some(sequence.get().to_be_bytes());
                    bytes = next;
                    Ok(true)
                },
            )?;
            if stopped_on_bytes {
                return Ok(false);
            }
        }
        if self.after_receipt != Some(self.history.tail().sequence().get().to_be_bytes()) {
            return Ok(false);
        }
        if self.first || self.covered != self.history {
            return Err(corrupt());
        }
        let holds = source.open_table(SOURCE_HOLDS).map_err(table_error)?;
        crate::changelog_v3_roots::validate_source_holds(&holds, self.history, &source)?;
        self.phase = Phase::Audit;
        Ok(false)
    }

    pub(super) fn composite_audit(&mut self, limit: usize) -> Result<bool, StorageError> {
        let source = self.root.as_ref().ok_or_else(corrupt)?.clone();
        let ValidationSource::Composite(view) = &source else {
            return Err(corrupt());
        };
        let audit = CompositePoints {
            view,
            table: crate::journal::JournalTable::Audit,
        };
        let indexes = CompositePoints {
            view,
            table: crate::journal::JournalTable::AuditByRequest,
        };
        if limit == 0 {
            return Ok(false);
        }
        let after = self.after_audit.take();
        let mut last_key = Vec::new();
        let mut bytes = 0_usize;
        let exhausted = source.visit_audit_page(after.as_deref(), limit, |key, value| {
            if key.len() > riffdb_types::MAX_KEY_BYTES || value.len() > AUDIT_PAGE_BYTES {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            let next = bytes.checked_add(value.len()).ok_or_else(corrupt)?;
            if next > AUDIT_PAGE_BYTES {
                return Ok(false);
            }
            if !crate::source_validation_pin::ValidationSource::is_service_audit_v3_compact_header(
                value,
            ) {
                let holds = source.open_table(SOURCE_HOLDS).map_err(table_error)?;
                self.registrations.observe(key, value, &holds, &source)?;
                if let Some(fence) = &mut self.fence {
                    fence.observe(key, value, &source)?;
                }
                self.promotion
                    .observe((key, value), self.history, &audit, &indexes, &source)?;
            }
            self.step_rows[usize::from(self.initial_pass_complete)] =
                self.step_rows[usize::from(self.initial_pass_complete)].saturating_add(1);
            #[cfg(test)]
            {
                self.rows_read[1] += 1;
            }
            last_key.clear();
            last_key.extend_from_slice(key);
            bytes = next;
            Ok(true)
        });
        if !last_key.is_empty() {
            self.after_audit = Some(last_key);
        } else {
            self.after_audit = after;
        }
        let exhausted = exhausted?;
        if exhausted {
            self.registrations.finish()?;
            if let Some(fence) = &self.fence {
                fence.finish()?;
            }
            self.promotion.finish(self.history, &source)?;
            self.phase = Phase::Done;
            self.initial_pass_complete = true;
            return Ok(true);
        }
        Ok(false)
    }
}
