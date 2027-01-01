//! Closed classification of actual, predecessor-checked native mutations.
//! No public caller may assert qualification. Unknown writers invalidate before
//! durability; one checked epoch replaces mutation queues and ancestor pins.

use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N, AuthoritativeNamespaceV2 as N2,
    AuthoritativeNamespaceV3 as N3, ChangelogHistoryStateV3, CompositeMutationV1,
    CompositeTableV1 as T,
};
use riffdb_types::{AdministrationSequence, CommitSequence};

/// Produced only by the sealed native write/materialization owners. Absence
/// of source changes is established from their complete actual mutation set.
#[derive(Clone, Copy)]
pub(crate) struct SourceContinuationFootprint {
    /// Every other mutation keeps the epoch.
    append_only: bool,
    /// The commit carries a follower hold advance (`ADR-0413` Amendment 2).
    hold_advance: bool,
    /// True only when the complete actual mutation set touched neither entity
    /// rows nor application commit rows (e.g. capability or admin-only writes).
    entities_untouched: bool,
}

impl SourceContinuationFootprint {
    pub(crate) const fn unknown() -> Self {
        Self {
            append_only: false,
            hold_advance: false,
            entities_untouched: false,
        }
    }

    /// A fresh, exclusively owned transaction with no earlier raw writes.
    pub(crate) const fn fresh() -> Self {
        Self {
            append_only: true,
            hold_advance: false,
            entities_untouched: true,
        }
    }

    /// Carried follower hold advances (`ADR-0413` Amendment 2 decision 4).
    /// A hold write is `RetainedHistory`, so the commit moves the epoch once;
    /// only when the commit's other mutations alone would have kept it may
    /// the source-control owner rebase across that move.
    pub(crate) const fn carried_hold_advance() -> Self {
        Self {
            append_only: true,
            hold_advance: true,
            entities_untouched: true,
        }
    }

    pub(crate) fn combine(&mut self, other: Self) {
        self.append_only &= other.append_only;
        self.hold_advance |= other.hold_advance;
        self.entities_untouched &= other.entities_untouched;
    }

    /// Whether the complete actual mutation set left entity and application
    /// commit state untouched.
    pub(crate) const fn entities_untouched(self) -> bool {
        self.entities_untouched
    }

    /// Marks entity writes carried by this footprint as already-published
    /// journal materialization (checkpoint drain) rather than new logical
    /// entity mutations. Callers MUST still combine this with any newly
    /// captured mutations in the same redb transaction.
    pub(crate) const fn with_already_published_entities(mut self) -> Self {
        self.entities_untouched = true;
        self
    }

    /// Whether the commit keeps the epoch: a carried hold advance never does.
    pub(crate) const fn is_append_only(self) -> bool {
        self.append_only && !self.hold_advance
    }

    /// Whether the commit carries a hold advance.
    pub(crate) const fn carries_hold_advance(self) -> bool {
        self.hold_advance
    }

    /// Whether the carried hold advance is the commit's only epoch move.
    pub(crate) const fn rebasable_hold_advance(self) -> bool {
        self.append_only && self.hold_advance
    }

    pub(crate) fn captured(
        history: ChangelogHistoryStateV3,
        mutations: &[AuthoritativeMutationV3],
    ) -> Self {
        let entities_untouched = mutations.iter().all(|mutation| {
            mutation.namespace() != N::Entities && mutation.namespace() != N::Commits
        });
        Self {
            hold_advance: false,
            entities_untouched,
            append_only: mutations.iter().all(|mutation| {
                unchanged_source_or_append(
                    mutation.namespace(),
                    mutation.key(),
                    mutation.expected_hash(),
                    mutation.value(),
                    history.tail().frontier().administration(),
                )
            }),
        }
    }

    /// Invoked on the net mutations returned by the checked composite stage,
    /// and again on the very mutations applied by native materialization.
    pub(crate) fn composite(
        prior: Option<AdministrationSequence>,
        mutations: &[CompositeMutationV1],
    ) -> Self {
        let entities_untouched = mutations
            .iter()
            .all(|mutation| !matches!(mutation.table(), T::Entities | T::Commits));
        Self {
            hold_advance: false,
            entities_untouched,
            append_only: mutations.iter().all(|mutation| {
                match mutation.table() {
                    T::Meta => {
                        // The non-recursive receipt owner alone applies this checked
                        // allocator. Every other metadata key is classified by the
                        // full catalog, V2 and V3 singletons included, exactly as
                        // `captured` classifies it; an unknown key fails closed.
                        mutation.key()
                            == N::NextChangelogTransaction
                                .metadata_key()
                                .map(str::as_bytes)
                                .unwrap_or_default()
                            || meta_namespace(mutation.key()).is_some_and(|namespace| {
                                unchanged_source_or_append(
                                    namespace,
                                    mutation.key(),
                                    mutation.expected_hash(),
                                    mutation.value(),
                                    prior,
                                )
                            })
                    }
                    // ADR-0420 derived locator rows hold no Source state.
                    T::CommandLocators | T::OutboxPending => true,
                    table => composite_table_namespace(table).is_some_and(|namespace| {
                        unchanged_source_or_append(
                            namespace.into(),
                            mutation.key(),
                            mutation.expected_hash(),
                            mutation.value(),
                            prior,
                        )
                    }),
                }
            }),
        }
    }

    /// Qualifies the source-independent representation change performed by
    /// native command pruning. Inspect actual predecessor bytes, not merely
    /// the namespace or a claimed retention attribution. A locator and its
    /// materialized record must name the exact same canonical command audit.
    pub(crate) fn composite_checked(
        prior: Option<AdministrationSequence>,
        mutations: &[CompositeMutationV1],
        mut before: impl FnMut(
            &CompositeMutationV1,
        ) -> Result<Option<Vec<u8>>, riffdb_storage_api::StorageError>,
        mut command_row: impl FnMut(
            CommitSequence,
        ) -> Result<
            Option<(Vec<u8>, Vec<u8>)>,
            riffdb_storage_api::StorageError,
        >,
    ) -> Result<Self, riffdb_storage_api::StorageError> {
        let mut segment = None;
        let mut entities_untouched = true;
        for mutation in mutations {
            let single = Self::composite(prior, std::slice::from_ref(mutation));
            entities_untouched &= single.entities_untouched;
            if single.is_append_only() {
                continue;
            }
            if mutation.table() != T::Audit
                || !checked_audit_representation(
                    prior,
                    (mutation.key(), mutation.expected_hash(), mutation.value()),
                    before(mutation)?,
                    &mut command_row,
                    &mut segment,
                )?
            {
                return Ok(Self::unknown());
            }
        }
        Ok(Self {
            append_only: true,
            hold_advance: false,
            entities_untouched,
        })
    }

    /// Checked canonical service-audit materialization before a decoded journal
    /// source is applied. The same closed audit proof serves both native paths.
    pub(crate) fn captured_checked(
        history: ChangelogHistoryStateV3,
        mutations: &[AuthoritativeMutationV3],
        mut before: impl FnMut(
            &AuthoritativeMutationV3,
        ) -> Result<Option<Vec<u8>>, riffdb_storage_api::StorageError>,
        mut command_row: impl FnMut(
            CommitSequence,
        ) -> Result<
            Option<(Vec<u8>, Vec<u8>)>,
            riffdb_storage_api::StorageError,
        >,
    ) -> Result<Self, riffdb_storage_api::StorageError> {
        let mut segment = None;
        let mut entities_untouched = true;
        for mutation in mutations {
            let single = Self::captured(history, std::slice::from_ref(mutation));
            entities_untouched &= single.entities_untouched;
            if single.is_append_only() {
                continue;
            }
            if mutation.namespace() != N::Audit
                || !checked_audit_representation(
                    history.tail().frontier().administration(),
                    (mutation.key(), mutation.expected_hash(), mutation.value()),
                    before(mutation)?,
                    &mut command_row,
                    &mut segment,
                )?
            {
                return Ok(Self::unknown());
            }
        }
        Ok(Self {
            append_only: true,
            hold_advance: false,
            entities_untouched,
        })
    }
}

// One decoded segment, shared by the complete bounded native frame. The actual
// preimage is checked before canonical audit classification, never afterward.
fn checked_audit_representation(
    prior: Option<AdministrationSequence>,
    (key, expected_hash, value): (&[u8], Option<[u8; 32]>, Option<&[u8]>),
    before: Option<Vec<u8>>,
    command_row: &mut impl FnMut(
        CommitSequence,
    )
        -> Result<Option<(Vec<u8>, Vec<u8>)>, riffdb_storage_api::StorageError>,
    segment: &mut Option<riffdb_storage_api::StoredCommandSegmentV1>,
) -> Result<bool, riffdb_storage_api::StorageError> {
    // Reuse the checked composite preimage primitive; hashing stays
    // within its existing reviewed integrity boundary.
    let observed = before
        .as_deref()
        .map(|bytes| {
            CompositeMutationV1::delete_matching(T::Audit, key, bytes)
                .map(|checked| checked.expected_hash())
        })
        .transpose();
    let Ok(observed) = observed else {
        return Ok(false);
    };
    if observed.flatten() != expected_hash {
        return Ok(false);
    }
    let Some(after) = value else {
        return Ok(false);
    };
    let Ok(after) = riffdb_storage_api::decode_service_audit_record(after) else {
        return Ok(false);
    };
    let after = after.value();
    if key != crate::keys::encode_audit_key(after.administration_sequence())
        || prior.is_none_or(|prior| after.administration_sequence() > prior)
    {
        return Ok(false);
    }
    // Current command segments provide their audit through derived
    // indexes without a physical AUDIT row. Pruning inserts a canonical
    // Service record below the administration frontier. Actual absence
    // is checked above: no previously validated source audit changes,
    // and all three native source validators ignore this closed type.
    let Some(before) = before.as_deref() else {
        return Ok(true);
    };
    let Ok(locator) = riffdb_storage_api::decode_command_audit_locator_v1(before) else {
        // A physical record may remain byte-for-byte equal, but no
        // changed retained record or source-control audit is eligible.
        if value != Some(before) {
            return Ok(false);
        }
        return Ok(true);
    };
    let locator = *locator.value();
    let sequence = locator.commit_sequence();
    if !segment.as_ref().is_some_and(|segment| {
        segment.first_commit_sequence() <= sequence && sequence <= segment.last_commit_sequence()
    }) {
        drop(segment.take());
        let Some((key, encoded)) = command_row(sequence)? else {
            return Ok(false);
        };
        let Ok(decoded) = crate::history_stub::decode_segment_value(&encoded) else {
            return Ok(false);
        };
        let decoded = decoded.into_parts().0;
        if key != crate::keys::encode_application_sequence_key(decoded.first_commit_sequence()) {
            return Ok(false);
        }
        *segment = Some(decoded);
    }
    let Some(command) = segment.as_ref().and_then(|segment| {
        sequence
            .get()
            .checked_sub(segment.first_commit_sequence().get())
            .and_then(|ordinal| usize::try_from(ordinal).ok())
            .and_then(|ordinal| segment.commands().get(ordinal))
            .filter(|command| command.commit_sequence() == sequence)
    }) else {
        return Ok(false);
    };
    if command.base().audit(locator.member()) != after {
        return Ok(false);
    }
    Ok(true)
}

/// Whether ADR-0296 source validation depends on a namespace (`ADR-0416`
/// Amendment 1 decision 1). A namespace is `RetainedHistory` when source
/// validation reads it, or when it fixes the lineage, catalog, registry or
/// format under which history is read; a write to any other namespace cannot
/// change what a completed validation proved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SourceDependence {
    RetainedHistory,
    Independent,
}

/// The one classification of the closed catalog, shared by every footprint.
/// It matches exhaustively with no wildcard arm, so a new namespace does not
/// compile until it is classified.
pub(crate) const fn source_dependence(namespace: N3) -> SourceDependence {
    use SourceDependence::{Independent, RetainedHistory};
    match namespace {
        N3::Existing(N2::Existing(namespace)) => match namespace {
            N::ChangelogHistory
            | N::ChangelogHistoryState
            | N::NextChangelogTransaction
            | N::ReplicationSourceHolds
            | N::Audit
            | N::AuditByRequest
            | N::LeadershipEpoch
            | N::AuthoritativeStateCatalog
            | N::DatabaseIdentity
            | N::HistoryIncarnation
            | N::RecordRegistry
            | N::FormatVersion
            | N::CleanCloseLifecycle
            | N::ChangelogV2RotationReceipt
            | N::ReplicationFollowerState => RetainedHistory,
            N::ContractBundles
            | N::CatalogActive
            | N::QueryModules
            | N::QueryModuleActive
            | N::Entities
            | N::EntityChainHeads
            | N::SecondaryIndexes
            | N::IndexEpochs
            | N::Idempotency
            | N::IdempotencyPending
            | N::Commits
            | N::Provenance
            | N::Events
            | N::EventRoutes
            | N::Outbox
            | N::OutboxStatus
            | N::ProjectionState
            | N::ProjectionFrontier
            | N::ProjectionApplied
            | N::Capabilities
            | N::CapabilityTokens
            | N::ContractMigrationJournal
            | N::ContractMigrations
            | N::ContractWriteRetirements
            | N::RetiredEntities
            | N::HistoryTombstones
            | N::ReactiveModules
            | N::EventConsumers
            | N::EventConsumerDeliveries
            | N::ApplicationInstallationCampaigns
            | N::ApplicationExportOperations
            | N::ValidatedPrefixEntityHeads
            | N::VectorEvidence
            | N::VectorObservations
            | N::VectorEvidenceIndex
            | N::VectorProjectionControls
            | N::ColumnarProjectionControls
            | N::IdempotencyLocators
            | N::ProvenanceLocators
            | N::AuditByRequestLocators
            | N::ApplicationExportPageCommitments
            | N::NextApplicationSequence
            | N::NextAdministrationSequence
            | N::CapabilityBootstrap
            | N::IndexEpochRowsRepaired
            | N::ValidatedPrefixCheckpoint
            | N::RetentionWatermark
            | N::RetentionHolds => Independent,
        },
        // Source validation reads primary admission with the history it
        // validates (`rebind_native_evidence`).
        N3::Existing(N2::ReplicationPrimaryAdmission) => RetainedHistory,
        N3::ProjectionSourceRows
        | N3::ProjectionSourceObjects
        | N3::ProjectionSourceRoots
        | N3::ProjectionSourceMaintenance
        | N3::GenerationSourceBases
        | N3::ProjectionSourceAllocator => Independent,
    }
}

/// The namespace of a composite journal table. The mixed metadata table has
/// none of its own and is classified by key.
const fn composite_table_namespace(table: T) -> Option<N> {
    Some(match table {
        T::Meta => return None,
        T::Entities => N::Entities,
        T::SecondaryIndexes => N::SecondaryIndexes,
        T::IndexEpochs => N::IndexEpochs,
        T::Idempotency => N::Idempotency,
        T::IdempotencyPending => N::IdempotencyPending,
        T::Events => N::Events,
        T::EventRoutes => N::EventRoutes,
        T::Outbox => N::Outbox,
        T::Provenance => N::Provenance,
        T::Commits => N::Commits,
        T::Audit => N::Audit,
        T::AuditByRequest => N::AuditByRequest,
        T::EntityChainHeads => N::EntityChainHeads,
        T::VectorEvidence => N::VectorEvidence,
        T::VectorObservations => N::VectorObservations,
        T::VectorEvidenceIndex => N::VectorEvidenceIndex,
        T::IdempotencyLocators => N::IdempotencyLocators,
        T::ProvenanceLocators => N::ProvenanceLocators,
        T::AuditByRequestLocators => N::AuditByRequestLocators,
        T::HistoryTombstones => N::HistoryTombstones,
        T::OutboxStatus => N::OutboxStatus,
        T::EventConsumers => N::EventConsumers,
        T::EventConsumerDeliveries => N::EventConsumerDeliveries,
        T::ApplicationInstallationCampaigns => N::ApplicationInstallationCampaigns,
        T::CommandLocators | T::OutboxPending => return None,
    })
}

/// The catalog namespace of one mixed metadata key, from the whole closed
/// catalog (V1, the V2 primary admission and the V3 source allocator), or
/// `None` for a key no namespace declares.
fn meta_namespace(key: &[u8]) -> Option<N3> {
    riffdb_storage_api::AuthoritativeStateCatalogV3.lookup("meta", key)
}

/// Whether one mutation keeps the qualification epoch: every `Independent`
/// write does, and a `RetainedHistory` write does only as an append source
/// validation checks on continuation (Amendment 1 decision 2).
fn unchanged_source_or_append(
    namespace: N3,
    key: &[u8],
    before: Option<[u8; 32]>,
    after: Option<&[u8]>,
    prior: Option<AdministrationSequence>,
) -> bool {
    match source_dependence(namespace) {
        SourceDependence::Independent => true,
        SourceDependence::RetainedHistory => match namespace.as_v1() {
            Some(N::Audit) => {
                before.is_none()
                    && after.is_some()
                    && crate::keys::decode_audit_key(key)
                        .is_ok_and(|sequence| prior.is_none_or(|prior| sequence > prior))
            }
            Some(N::AuditByRequest) => before.is_none() && after.is_some(),
            // Source authority, registration, lineage, receipt, clean-close
            // and restore changes. Fail closed.
            _ => false,
        },
    }
}

// Newly added accounting is scalar; native decoders/validators keep their own
// existing bounds. No mutation history, per-hold copy or additional pin here.
const _: () = assert!(
    std::mem::size_of::<SourceContinuationFootprint>()
        + std::mem::size_of::<std::sync::atomic::AtomicU64>()
        <= 64 * 1024
);

#[cfg(test)]
#[path = "source_continuation_tests.rs"]
mod tests;
