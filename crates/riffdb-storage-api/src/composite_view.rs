#![expect(
    clippy::expect_used,
    reason = "balanced overlays retain the iterator cardinality established by their validated lengths"
)]

//! Closed, bounded checkpoint-plus-journal-overlay read-view primitives.
//!
//! These values implement ADR-0104's engine-neutral overlay semantics. They do
//! not select the overlay for production acknowledgement; the redb adapter owns
//! the checkpoint root and publication boundary.

use std::array;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound::{Excluded, Included, Unbounded};

use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId, SchemaHash};
use sha2::{Digest, Sha256};

use crate::StorageValueError;

#[path = "composite_provider_read.rs"]
mod provider_read;
pub use provider_read::BorrowedOverlayPointV1;

/// Maximum complete published journal suffix represented by one overlay.
pub const MAX_COMPOSITE_OVERLAY_TRANSITIONS: usize = 65_536;
/// Maximum cumulative encoded journal bytes represented by one overlay.
pub const MAX_COMPOSITE_SUFFIX_BYTES: usize = 256 * 1024 * 1024;
/// Independent in-memory charge for one published overlay.
pub const MAX_COMPOSITE_OVERLAY_BYTES: usize = 256 * 1024 * 1024;
/// Maximum key or value component accepted from one journal mutation.
pub const MAX_COMPOSITE_COMPONENT_BYTES: usize = 16 * 1024 * 1024;
/// Size-derived bound for distinct node, byte-owner and shared family controls.
/// The numeric 256-MiB ceiling is unchanged; construction stack is checked separately.
const OVERLAY_ENTRY_OVERHEAD: usize = OVERLAY_NODE_CONTROL_BYTES
    + 2 * OVERLAY_BYTE_CONTROL_BYTES
    + OVERLAY_FAMILY_CONTROL_BYTES
    + 128;
const TABLE_COUNT: usize = 27;

/// Closed authoritative table catalog shared by journal overlays.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum CompositeTableV1 {
    /// Database metadata rows permitted in application or audit frames.
    Meta = 1,
    /// Materialized entity records.
    Entities = 2,
    /// Secondary-index records.
    SecondaryIndexes = 3,
    /// Logical index-generation records.
    IndexEpochs = 4,
    /// Terminal idempotency records or locators.
    Idempotency = 5,
    /// Pending command identities.
    IdempotencyPending = 6,
    /// Durable domain events.
    Events = 7,
    /// Event route records.
    EventRoutes = 8,
    /// Durable outbox intents.
    Outbox = 9,
    /// Command provenance records or locators.
    Provenance = 10,
    /// Commit records or command segments.
    Commits = 11,
    /// Service-audit records or command audit evidence.
    Audit = 12,
    /// Service-audit request lookup rows.
    AuditByRequest = 13,
    /// Authoritative delete-aware entity-chain heads.
    EntityChainHeads = 14,
    /// Authoritative per-entity vector source/model evidence.
    VectorEvidence = 15,
    /// Authoritative maintained vector counters.
    VectorObservations = 16,
    /// Authoritative partition-ordered vector-evidence index.
    VectorEvidenceIndex = 17,
    /// Retired idempotency-key locators, for historical frame replay only.
    IdempotencyLocators = 18,
    /// Retired provenance-id locators, for historical frame replay only.
    ProvenanceLocators = 19,
    /// Retired audit-request locators, for historical frame replay only.
    AuditByRequestLocators = 20,
    /// Chained history-prune evidence.
    HistoryTombstones = 21,
    /// Durable event delivery state.
    OutboxStatus = 22,
    /// Authoritative saga rows in the shared installation campaign table.
    ApplicationInstallationCampaigns = 23,
    /// Durable event-consumer rows (ADR-0418).
    EventConsumers = 24,
    /// Durable event-consumer delivery rows (ADR-0418).
    EventConsumerDeliveries = 25,
    /// Exact command locators derived from retained command segments
    /// (ADR-0420). Command frames never carry a put to this table.
    CommandLocators = 26,
    /// Undelivered events by delivery state, derived from command segments,
    /// outbox intents and their status rows (ADR-0420 Amendment 1). Frames
    /// never carry a put to this table; only a prune frame carries a delete.
    OutboxPending = 27,
}

impl CompositeTableV1 {
    /// All tables in durable tag order.
    pub const ALL: [Self; TABLE_COUNT] = [
        Self::Meta,
        Self::Entities,
        Self::SecondaryIndexes,
        Self::IndexEpochs,
        Self::Idempotency,
        Self::IdempotencyPending,
        Self::Events,
        Self::EventRoutes,
        Self::Outbox,
        Self::Provenance,
        Self::Commits,
        Self::Audit,
        Self::AuditByRequest,
        Self::EntityChainHeads,
        Self::VectorEvidence,
        Self::VectorObservations,
        Self::VectorEvidenceIndex,
        Self::IdempotencyLocators,
        Self::ProvenanceLocators,
        Self::AuditByRequestLocators,
        Self::HistoryTombstones,
        Self::OutboxStatus,
        Self::ApplicationInstallationCampaigns,
        Self::EventConsumers,
        Self::EventConsumerDeliveries,
        Self::CommandLocators,
        Self::OutboxPending,
    ];

    const fn index(self) -> usize {
        self as usize - 1
    }

    /// Whether rows of this table derive from other tables' rows (ADR-0420):
    /// command frames imply their puts rather than carrying them.
    #[must_use]
    pub const fn is_derived(self) -> bool {
        matches!(self, Self::CommandLocators | Self::OutboxPending)
    }

    /// Whether a derived row of this table may also be removed by the rows
    /// that imply it (ADR-0420 Amendment 1: a status transition moves an
    /// event's pending-outbox row between states).
    #[must_use]
    pub const fn admits_derived_delete(self) -> bool {
        matches!(self, Self::OutboxPending)
    }
}

/// One exact journal mutation used to build an immutable overlay.
#[derive(Clone, Eq, PartialEq)]
pub enum CompositeMutationV1 {
    /// Inserts an absent key or replaces the value matching `expected_hash`.
    Put {
        /// Closed authoritative table.
        table: CompositeTableV1,
        /// Canonical physical table key.
        key: Box<[u8]>,
        /// `None` means the key must be absent.
        expected_hash: Option<[u8; 32]>,
        /// Complete canonical stored value.
        value: Box<[u8]>,
    },
    /// Removes the value matching `expected_hash`.
    Delete {
        /// Closed authoritative table.
        table: CompositeTableV1,
        /// Canonical physical table key.
        key: Box<[u8]>,
        /// SHA-256 of the exact required prior value.
        expected_hash: [u8; 32],
    },
}

impl fmt::Debug for CompositeMutationV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Put { .. } => "CompositeMutationV1::Put([REDACTED])",
            Self::Delete { .. } => "CompositeMutationV1::Delete([REDACTED])",
        })
    }
}

impl CompositeMutationV1 {
    /// Constructs an absence-checked put.
    pub fn put(
        table: CompositeTableV1,
        key: impl Into<Box<[u8]>>,
        value: impl Into<Box<[u8]>>,
    ) -> Result<Self, StorageValueError> {
        Self::put_checked(table, key, None, value)
    }

    /// Constructs a prior-value-checked replacement.
    pub fn replace(
        table: CompositeTableV1,
        key: impl Into<Box<[u8]>>,
        expected: &[u8],
        value: impl Into<Box<[u8]>>,
    ) -> Result<Self, StorageValueError> {
        validate_component(expected)?;
        Self::put_checked(table, key, Some(digest(expected)), value)
    }

    /// Constructs a prior-value-checked tombstone.
    pub fn delete_matching(
        table: CompositeTableV1,
        key: impl Into<Box<[u8]>>,
        expected: &[u8],
    ) -> Result<Self, StorageValueError> {
        let key = key.into();
        validate_component(&key)?;
        validate_component(expected)?;
        Ok(Self::Delete {
            table,
            key,
            expected_hash: digest(expected),
        })
    }

    /// Constructs a decoded journal put while preserving its expected hash.
    pub fn put_checked(
        table: CompositeTableV1,
        key: impl Into<Box<[u8]>>,
        expected_hash: Option<[u8; 32]>,
        value: impl Into<Box<[u8]>>,
    ) -> Result<Self, StorageValueError> {
        let key = key.into();
        let value = value.into();
        validate_component(&key)?;
        validate_component(&value)?;
        Ok(Self::Put {
            table,
            key,
            expected_hash,
            value,
        })
    }

    /// Constructs a decoded journal delete while preserving its expected hash.
    pub fn delete_checked(
        table: CompositeTableV1,
        key: impl Into<Box<[u8]>>,
        expected_hash: [u8; 32],
    ) -> Result<Self, StorageValueError> {
        let key = key.into();
        validate_component(&key)?;
        Ok(Self::Delete {
            table,
            key,
            expected_hash,
        })
    }

    /// Returns the mutation table.
    #[must_use]
    pub const fn table(&self) -> CompositeTableV1 {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } => *table,
        }
    }

    /// Returns the canonical physical key.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } => key,
        }
    }

    /// Returns the complete replacement value, or `None` for a tombstone.
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        match self {
            Self::Put { value, .. } => Some(value),
            Self::Delete { .. } => None,
        }
    }

    /// Returns the required prior-value hash; `None` requires absence.
    #[must_use]
    pub const fn expected_hash(&self) -> Option<[u8; 32]> {
        match self {
            Self::Put { expected_hash, .. } => *expected_hash,
            Self::Delete { expected_hash, .. } => Some(*expected_hash),
        }
    }

    fn into_table_and_key(self) -> (CompositeTableV1, Box<[u8]>) {
        match self {
            Self::Put { table, key, .. } | Self::Delete { table, key, .. } => (table, key),
        }
    }
}

/// Immutable identity of the redb checkpoint beneath an overlay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompositeCheckpointV1 {
    database_id: DatabaseId,
    history_incarnation: u64,
    registry_digest: SchemaHash,
    application_frontier: Option<CommitSequence>,
    administration_frontier: Option<AdministrationSequence>,
    terminal_frame_hash: [u8; 32],
}

impl CompositeCheckpointV1 {
    /// Constructs one validated checkpoint identity.
    pub fn new(
        database_id: DatabaseId,
        history_incarnation: u64,
        registry_digest: SchemaHash,
        application_frontier: Option<CommitSequence>,
        administration_frontier: Option<AdministrationSequence>,
        terminal_frame_hash: [u8; 32],
    ) -> Result<Self, StorageValueError> {
        if history_incarnation == 0 {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            database_id,
            history_incarnation,
            registry_digest,
            application_frontier,
            administration_frontier,
            terminal_frame_hash,
        })
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// Returns the history incarnation.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// Returns the durable record-registry digest.
    #[must_use]
    pub const fn registry_digest(&self) -> SchemaHash {
        self.registry_digest
    }

    /// Returns the checkpoint application frontier.
    #[must_use]
    pub const fn application_frontier(&self) -> Option<CommitSequence> {
        self.application_frontier
    }

    /// Returns the checkpoint administration frontier.
    #[must_use]
    pub const fn administration_frontier(&self) -> Option<AdministrationSequence> {
        self.administration_frontier
    }

    /// Returns the terminal journal-frame hash covered by the checkpoint.
    #[must_use]
    pub const fn terminal_frame_hash(&self) -> [u8; 32] {
        self.terminal_frame_hash
    }
}

/// One complete validated journal frame presented to an overlay builder.
#[derive(Clone, Eq, PartialEq)]
pub struct CompositeFrameV1 {
    kind: CompositeFrameKindV1,
    database_id: DatabaseId,
    predecessor_application: Option<CommitSequence>,
    covered_application: Option<CommitSequence>,
    predecessor_administration: Option<AdministrationSequence>,
    covered_administration: Option<AdministrationSequence>,
    transition_count: u16,
    encoded_bytes: usize,
    previous_hash: [u8; 32],
    frame_hash: [u8; 32],
    mutations: Vec<CompositeMutationV1>,
    /// ADR-0420 derived puts the frame implies but never carries.
    derived: Vec<CompositeMutationV1>,
}

impl fmt::Debug for CompositeFrameV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CompositeFrameV1")
            .field("kind", &self.kind)
            .field("transition_count", &self.transition_count)
            .field("encoded_bytes", &self.encoded_bytes)
            .field("mutations", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

/// Closed journal-frame class used by overlay continuity validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompositeFrameKindV1 {
    /// One or more complete command transitions, including their audit rows.
    Command,
    /// One or more standalone service-audit transitions.
    ServiceAudit,
    /// One bounded prune, with application and administration frontiers unchanged.
    RetentionPrune,
    /// One closed source-history cut; both application frontiers are unchanged.
    SourceReclamation,
    /// One or more checked saga transitions with both frontiers unchanged.
    SagaTransition,
    /// One to sixteen outbox status transitions with both frontiers unchanged.
    OutboxTransition,
    /// One event-consumer transition with both frontiers unchanged.
    EventConsumerTransition,
}

impl CompositeFrameV1 {
    /// Constructs one bounded frame description. Continuity is checked when it
    /// is applied to a specific checkpoint or predecessor frame.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        kind: CompositeFrameKindV1,
        database_id: DatabaseId,
        predecessor_application: Option<CommitSequence>,
        covered_application: Option<CommitSequence>,
        predecessor_administration: Option<AdministrationSequence>,
        covered_administration: Option<AdministrationSequence>,
        transition_count: u16,
        encoded_bytes: usize,
        previous_hash: [u8; 32],
        frame_hash: [u8; 32],
        mutations: Vec<CompositeMutationV1>,
    ) -> Result<Self, StorageValueError> {
        if transition_count == 0
            || encoded_bytes == 0
            || encoded_bytes > MAX_COMPOSITE_COMPONENT_BYTES
            || mutations.is_empty()
        {
            return Err(StorageValueError::InvalidShape);
        }
        let app_delta = sequence_delta(
            predecessor_application.map(CommitSequence::get),
            covered_application.map(CommitSequence::get),
        )?;
        let admin_delta = sequence_delta(
            predecessor_administration.map(AdministrationSequence::get),
            covered_administration.map(AdministrationSequence::get),
        )?;
        let transitions = u64::from(transition_count);
        let counts_match = match kind {
            CompositeFrameKindV1::Command => {
                app_delta == transitions && (admin_delta == 0 || admin_delta >= transitions)
            }
            CompositeFrameKindV1::ServiceAudit => app_delta == 0 && admin_delta == transitions,
            CompositeFrameKindV1::SagaTransition | CompositeFrameKindV1::OutboxTransition => {
                app_delta == 0 && admin_delta == 0
            }
            CompositeFrameKindV1::EventConsumerTransition => {
                app_delta == 0 && (admin_delta == 0 || admin_delta == 2) && transitions == 1
            }
            CompositeFrameKindV1::RetentionPrune | CompositeFrameKindV1::SourceReclamation => {
                app_delta == 0 && admin_delta == 0 && transitions == 1
            }
        };
        if !counts_match {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            kind,
            database_id,
            predecessor_application,
            covered_application,
            predecessor_administration,
            covered_administration,
            transition_count,
            encoded_bytes,
            previous_hash,
            frame_hash,
            mutations,
            derived: Vec::new(),
        })
    }

    /// Adds the derived rows this frame's command segments imply (ADR-0420
    /// decision 3). Each must be an unconditional put of a derived table; the
    /// overlay applies them after the frame's own mutations and tracks them in
    /// its lineage, but they never become part of the frame.
    pub fn with_derived(
        mut self,
        derived: Vec<CompositeMutationV1>,
    ) -> Result<Self, StorageValueError> {
        if derived
            .iter()
            .any(|mutation| !is_derived_mutation(mutation))
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.derived = derived;
        Ok(self)
    }

    /// Returns the closed frame class.
    #[must_use]
    pub const fn kind(&self) -> CompositeFrameKindV1 {
        self.kind
    }
}

/// Checkpoint lookup and canonical-byte validation used while rebuilding an
/// overlay. A backend must answer from one frozen checkpoint root.
pub trait CompositeViewBase {
    /// Reads one exact checkpoint value.
    fn read_base(
        &self,
        table: CompositeTableV1,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageValueError>;

    /// Validates the canonical key and optional complete value for this table.
    fn validate_entry(
        &self,
        table: CompositeTableV1,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<(), StorageValueError>;
}

/// Mutable, unpublished construction state for one exact overlay suffix.
#[derive(Clone)]
pub struct CompositeOverlayBuilder {
    checkpoint: CompositeCheckpointV1,
    current_application: Option<CommitSequence>,
    current_administration: Option<AdministrationSequence>,
    current_hash: [u8; 32],
    transition_count: usize,
    encoded_frame_bytes: usize,
    charged_bytes: usize,
    tables: [PersistentOverlayMap; TABLE_COUNT],
    lineage: Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
    lineage_bytes: usize,
}

impl CompositeOverlayBuilder {
    /// Starts an empty suffix over one frozen checkpoint identity.
    #[must_use]
    pub fn new(checkpoint: CompositeCheckpointV1) -> Self {
        Self {
            current_application: checkpoint.application_frontier,
            current_administration: checkpoint.administration_frontier,
            current_hash: checkpoint.terminal_frame_hash,
            checkpoint,
            transition_count: 0,
            encoded_frame_bytes: 0,
            charged_bytes: 0,
            tables: array::from_fn(|_| PersistentOverlayMap::default()),
            lineage: None,
            lineage_bytes: 0,
        }
    }

    /// Forks an immutable published suffix into writer-private construction
    /// state in O(1). Only paths touched by successor mutations are copied.
    /// Captured readers therefore retain their exact prior roots while the sole
    /// writer can continue from the published frontier without cloning the
    /// complete bounded overlay.
    #[must_use]
    pub fn from_published(published: &FrozenCompositeOverlay) -> Self {
        Self {
            checkpoint: published.checkpoint.clone(),
            current_application: published.published_application,
            current_administration: published.published_administration,
            current_hash: published.terminal_frame_hash,
            transition_count: published.transition_count,
            encoded_frame_bytes: published.encoded_frame_bytes,
            charged_bytes: published.charged_bytes,
            tables: published.tables.clone(),
            lineage: published.lineage.clone(),
            lineage_bytes: published.lineage_bytes,
        }
    }

    /// Applies one complete successor frame or fails without changing the
    /// builder. Prior-value checks resolve through the newest overlay value and
    /// then the captured checkpoint.
    pub fn apply_frame(
        &mut self,
        frame: &CompositeFrameV1,
        base: &impl CompositeViewBase,
    ) -> Result<(), StorageValueError> {
        self.validate_frame_identity(frame)?;
        validate_overlay_family(&self.tables)?;
        let mut tables = self.tables.clone();
        let family = if frame.mutations.is_empty() {
            tables[0].family.clone()
        } else {
            let minimum = raw_entry_charge(frame.mutations[0].key(), frame.mutations[0].value())?;
            if minimum
                .checked_add(OVERLAY_NODE_PLAN_BYTES)
                .is_none_or(|n| n > MAX_COMPOSITE_OVERLAY_BYTES)
            {
                return Err(StorageValueError::LimitExceeded);
            }
            Some(ensure_overlay_family(&mut tables))
        };
        let (lineage, lineage_bytes) = overlay_lineage_successor(
            self.lineage.clone(),
            self.lineage_bytes,
            &frame.mutations,
            &frame.derived,
            family.as_ref(),
        )?;
        let maximum_table_charge = MAX_COMPOSITE_OVERLAY_BYTES
            .checked_sub(lineage_bytes)
            .and_then(|n| n.checked_sub(OVERLAY_NODE_PLAN_BYTES))
            .ok_or(StorageValueError::LimitExceeded)?;
        let mut charged_bytes = self.charged_bytes;
        apply_mutations_atomically(
            &mut tables,
            &mut charged_bytes,
            &frame.mutations,
            base,
            maximum_table_charge,
        )?;
        if !frame.derived.is_empty() {
            apply_mutations_atomically(
                &mut tables,
                &mut charged_bytes,
                &frame.derived,
                base,
                maximum_table_charge,
            )?;
        }
        self.charged_bytes = charged_bytes;
        self.transition_count = self
            .transition_count
            .checked_add(usize::from(frame.transition_count))
            .ok_or(StorageValueError::SizeOverflow)?;
        self.encoded_frame_bytes = self
            .encoded_frame_bytes
            .checked_add(frame.encoded_bytes)
            .ok_or(StorageValueError::SizeOverflow)?;
        self.current_application = frame.covered_application;
        self.current_administration = frame.covered_administration;
        self.current_hash = frame.frame_hash;
        self.tables = tables;
        self.lineage = lineage;
        self.lineage_bytes = lineage_bytes;
        Ok(())
    }

    fn validate_frame_identity(&self, frame: &CompositeFrameV1) -> Result<(), StorageValueError> {
        if frame.database_id != self.checkpoint.database_id
            || frame.predecessor_application != self.current_application
            || frame.predecessor_administration != self.current_administration
            || frame.previous_hash != self.current_hash
            || self
                .transition_count
                .checked_add(usize::from(frame.transition_count))
                .is_none_or(|count| count > MAX_COMPOSITE_OVERLAY_TRANSITIONS)
            || self
                .encoded_frame_bytes
                .checked_add(frame.encoded_bytes)
                .is_none_or(|bytes| bytes > MAX_COMPOSITE_SUFFIX_BYTES)
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(())
    }

    /// Freezes the exact checkpoint-plus-suffix view.
    #[must_use]
    pub fn freeze(self) -> FrozenCompositeOverlay {
        FrozenCompositeOverlay {
            checkpoint: self.checkpoint,
            published_application: self.current_application,
            published_administration: self.current_administration,
            terminal_frame_hash: self.current_hash,
            transition_count: self.transition_count,
            encoded_frame_bytes: self.encoded_frame_bytes,
            charged_bytes: self.charged_bytes,
            tables: self.tables,
            lineage: self.lineage,
            lineage_bytes: self.lineage_bytes,
        }
    }
}

/// Unpublished read-your-writes stage for one command subgroup.
///
/// This value intentionally has no publication or frontier-advancing method.
/// Its ordered mutations must first become one validated journal frame; only
/// applying that frame to [`CompositeOverlayBuilder`] creates a publishable
/// successor. Dropping the stage publishes nothing.
pub struct CompositeMutationStage {
    checkpoint: CompositeCheckpointV1,
    predecessor_application: Option<CommitSequence>,
    predecessor_administration: Option<AdministrationSequence>,
    predecessor_hash: [u8; 32],
    predecessor_transition_count: usize,
    predecessor_encoded_frame_bytes: usize,
    tables: [PersistentOverlayMap; TABLE_COUNT],
    charged_bytes: usize,
    mutations: Vec<CompositeMutationV1>,
    /// ADR-0420 derived keys: visible to staged reads and tracked in lineage,
    /// never part of the sealed frame.
    derived: Vec<(CompositeTableV1, Box<[u8]>)>,
    predecessor_lineage: Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
    predecessor_lineage_bytes: usize,
    staged_lineage_bytes: usize,
    /// One insertion's worst-case node plan, kept across this stage's
    /// insertions and topped up before each one, so an insertion registers
    /// only the members the previous one consumed instead of a whole plan.
    /// [`OVERLAY_NODE_PLAN_BYTES`] already reserves it in every charge check.
    node_plan: Option<OverlayNodeAdmission>,
}

impl CompositeMutationStage {
    /// Forks one captured view for private subgroup staging in O(1).
    #[must_use]
    pub fn new(predecessor: &FrozenCompositeOverlay) -> Self {
        Self {
            checkpoint: predecessor.checkpoint.clone(),
            predecessor_application: predecessor.published_application,
            predecessor_administration: predecessor.published_administration,
            predecessor_hash: predecessor.terminal_frame_hash,
            predecessor_transition_count: predecessor.transition_count,
            predecessor_encoded_frame_bytes: predecessor.encoded_frame_bytes,
            tables: predecessor.tables.clone(),
            charged_bytes: predecessor.charged_bytes,
            mutations: Vec::new(),
            derived: Vec::new(),
            predecessor_lineage: predecessor.lineage.clone(),
            predecessor_lineage_bytes: predecessor.lineage_bytes,
            staged_lineage_bytes: 0,
            node_plan: None,
        }
    }

    /// The ordered mutations staged so far: exactly the list a later
    /// [`Self::seal_encoded_frame_with_mutations`] validates and returns.
    #[must_use]
    pub fn staged_mutations(&self) -> &[CompositeMutationV1] {
        &self.mutations
    }

    /// Applies one exact mutation to private read-your-writes state. A failed
    /// validation leaves the complete stage unchanged.
    pub fn apply(
        &mut self,
        mutation: CompositeMutationV1,
        base: &impl CompositeViewBase,
    ) -> Result<(), StorageValueError> {
        validate_overlay_family(&self.tables)?;
        base.validate_entry(mutation.table(), mutation.key(), mutation.value())?;
        let current = match self.tables[mutation.table().index()].get(mutation.key()) {
            Some(value) => value.as_bytes().map(<[u8]>::to_vec),
            None => base.read_base(mutation.table(), mutation.key())?,
        };
        self.apply_after_current_validation(mutation, current.as_deref(), false)
    }

    /// Stages one derived put the staged mutations imply (ADR-0420 decision
    /// 3): a fresh row of a derived table, charged to the overlay like any
    /// other entry and published with the frame, but never part of it. A
    /// prior private value for the key is a conflict.
    pub fn stage_derived(
        &mut self,
        mutation: CompositeMutationV1,
    ) -> Result<(), StorageValueError> {
        if !is_derived_put(&mutation) {
            return Err(StorageValueError::InvalidShape);
        }
        if self.tables[mutation.table().index()]
            .get(mutation.key())
            .is_some_and(|value| value.as_bytes().is_some())
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.apply_after_current_validation(mutation, None, true)
    }

    /// Stages one segment's derived puts into `table` as one batch (ADR-0420
    /// decision 3): the puts, charges and lineage of [`Self::stage_derived`]
    /// row by row, validated and admitted against the overlay bound once
    /// before the tree changes, then inserted in one sorted pass. A prior
    /// private value for any key, including a key repeated in `rows`, refuses
    /// the whole batch with nothing staged.
    pub fn stage_derived_puts(
        &mut self,
        table: CompositeTableV1,
        rows: &[(&[u8], &[u8])],
    ) -> Result<(), StorageValueError> {
        if !table.is_derived() {
            return Err(StorageValueError::InvalidShape);
        }
        if rows.is_empty() {
            return Ok(());
        }
        validate_overlay_family(&self.tables)?;
        let mut sorted = rows.to_vec();
        sorted.sort_unstable_by(|left, right| left.0.cmp(right.0));
        let mut added_charge = 0_usize;
        let mut added_lineage = 0_usize;
        let mut previous: Option<&[u8]> = None;
        for &(key, value) in &sorted {
            if previous == Some(key) {
                return Err(StorageValueError::IdentityMismatch);
            }
            previous = Some(key);
            validate_component(key)?;
            validate_component(value)?;
            added_charge = added_charge
                .checked_add(raw_entry_charge(key, Some(value))?)
                .ok_or(StorageValueError::SizeOverflow)?;
            added_lineage = added_lineage
                .checked_add(lineage_key_charge(key)?)
                .ok_or(StorageValueError::SizeOverflow)?;
        }
        let (released_charge, replaced_tombstones) =
            scan_sorted_priors(self.tables[table.index()].root.as_deref(), &sorted)?;
        let next_charge = self
            .charged_bytes
            .checked_sub(released_charge)
            .and_then(|n| n.checked_add(added_charge))
            .ok_or(StorageValueError::SizeOverflow)?;
        let next_staged_lineage_bytes = self
            .staged_lineage_bytes
            .checked_add(added_lineage)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next_charge
            .checked_add(self.predecessor_lineage_bytes)
            .and_then(|n| n.checked_add(next_staged_lineage_bytes))
            .and_then(|n| n.checked_add(OVERLAY_NODE_PLAN_BYTES))
            .is_none_or(|n| n > MAX_COMPOSITE_OVERLAY_BYTES)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        let family = ensure_overlay_family(&mut self.tables);
        let keys = OverlayBytes::try_new_batch(&sorted, |(key, _)| key, &family)?;
        let mut entries = Vec::with_capacity(sorted.len());
        for (key, &(_, value)) in keys.into_iter().zip(&sorted) {
            entries.push(Some((key, OverlayValue::try_new(value, &family)?)));
        }
        let plan = staged_node_plan(&mut self.node_plan, &family);
        let map = &mut self.tables[table.index()];
        map.insert_sorted_batch(&mut entries, replaced_tombstones, plan)?;
        self.derived.reserve(sorted.len());
        for (key, _) in sorted {
            self.derived.push((table, Box::from(key)));
        }
        self.charged_bytes = next_charge;
        self.staged_lineage_bytes = next_staged_lineage_bytes;
        Ok(())
    }

    /// Stages one derived delete the staged mutations imply (ADR-0420
    /// Amendment 1): the removal of a derived row whose exact current bytes,
    /// `current`, the caller resolved from this stage. Like a derived put it
    /// is charged to the overlay and tracked in lineage, never part of the
    /// frame. Only a table that admits derived deletes accepts one.
    pub fn stage_derived_delete(
        &mut self,
        mutation: CompositeMutationV1,
        current: &[u8],
    ) -> Result<(), StorageValueError> {
        if !is_derived_mutation(&mutation) || mutation.value().is_some() {
            return Err(StorageValueError::InvalidShape);
        }
        self.apply_after_current_validation(mutation, Some(current), true)
    }

    #[cfg(test)]
    fn staged_derived_keys(&self) -> &[(CompositeTableV1, Box<[u8]>)] {
        &self.derived
    }

    /// Applies one mutation using the exact current bytes already read by the
    /// sole storage writer immediately before constructing that mutation.
    ///
    /// This is an engine-internal pay-once boundary, not an application
    /// transaction surface. The caller must retain exclusive mutation
    /// ownership between the observation and this call. Canonical value
    /// validation still runs here; only the duplicate point lookup is omitted.
    pub fn apply_with_observed_current(
        &mut self,
        mutation: CompositeMutationV1,
        observed_current: Option<&[u8]>,
        base: &impl CompositeViewBase,
    ) -> Result<(), StorageValueError> {
        validate_overlay_family(&self.tables)?;
        base.validate_entry(mutation.table(), mutation.key(), mutation.value())?;
        self.apply_after_current_validation(mutation, observed_current, false)
    }

    /// Applies canonical bytes already proven by a typed in-process record
    /// constructor, using transaction-current bytes already observed by the
    /// sole storage writer.
    ///
    /// Both proofs are engine-internal and move-only at the caller. Recovery,
    /// startup, external input, and retained-history reads must continue to use
    /// the fully validating boundary. This method omits only the duplicate
    /// envelope validation and duplicate point lookup.
    pub fn apply_with_proven_current(
        &mut self,
        mutation: CompositeMutationV1,
        proven_current: Option<&[u8]>,
    ) -> Result<(), StorageValueError> {
        self.apply_after_current_validation(mutation, proven_current, false)
    }

    /// Replaces the private value of the row that staged mutation `index`
    /// freshly inserted with an equivalent representation of it, and
    /// recharges the overlay for it. The staged mutation, which the journal
    /// frame and its checkpoint carry, keeps the value. The storage engine uses
    /// this for a history stub standing for a command segment the journal
    /// retains (ADR-0263); readers resolve it.
    ///
    /// Returns `false`, changing nothing, unless that mutation inserted a row
    /// without a prior and the row's current private value is still its value.
    pub fn represent_staged(
        &mut self,
        index: usize,
        representation: &[u8],
    ) -> Result<bool, StorageValueError> {
        let Some(mutation) = self.mutations.get(index) else {
            return Err(StorageValueError::IdentityMismatch);
        };
        let (Some(value), None) = (mutation.value(), mutation.expected_hash()) else {
            return Ok(false);
        };
        validate_overlay_family(&self.tables)?;
        let family = ensure_overlay_family(&mut self.tables);
        let entries = &mut self.tables[mutation.table().index()];
        let prior = match entries.get(mutation.key()) {
            Some(prior) if prior.as_bytes() == Some(value) => prior,
            _ => return Ok(false),
        };
        let charge = self
            .charged_bytes
            .checked_sub(entry_charge(mutation.key(), prior)?)
            .ok_or(StorageValueError::SizeOverflow)?
            .checked_add(raw_entry_charge(mutation.key(), Some(representation))?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if charge
            .checked_add(self.predecessor_lineage_bytes)
            .and_then(|n| n.checked_add(self.staged_lineage_bytes))
            .and_then(|n| n.checked_add(OVERLAY_NODE_PLAN_BYTES))
            .is_none_or(|n| n > MAX_COMPOSITE_OVERLAY_BYTES)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        let key = OverlayBytes::try_new(mutation.key(), &family)?;
        let replacement = OverlayValue::try_new(representation, &family)?;
        let plan = staged_node_plan(&mut self.node_plan, &family);
        entries.insert_replacing_with(key, replacement, plan)?;
        self.charged_bytes = charge;
        Ok(true)
    }

    fn apply_after_current_validation(
        &mut self,
        mutation: CompositeMutationV1,
        current: Option<&[u8]>,
        derived: bool,
    ) -> Result<(), StorageValueError> {
        validate_overlay_family(&self.tables)?;
        validate_before_image(current, mutation.expected_hash())?;
        let next_staged_lineage_bytes = self
            .staged_lineage_bytes
            .checked_add(lineage_key_charge(mutation.key())?)
            .ok_or(StorageValueError::SizeOverflow)?;
        let mut next_charge = self.charged_bytes;
        if let Some(prior) = self.tables[mutation.table().index()].get(mutation.key()) {
            next_charge = next_charge
                .checked_sub(entry_charge(mutation.key(), prior)?)
                .ok_or(StorageValueError::SizeOverflow)?;
        }
        next_charge = next_charge
            .checked_add(raw_entry_charge(mutation.key(), mutation.value())?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next_charge
            .checked_add(self.predecessor_lineage_bytes)
            .and_then(|n| n.checked_add(next_staged_lineage_bytes))
            .and_then(|n| n.checked_add(OVERLAY_NODE_PLAN_BYTES))
            .is_none_or(|n| n > MAX_COMPOSITE_OVERLAY_BYTES)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        let family = ensure_overlay_family(&mut self.tables);
        let key = OverlayBytes::try_new(mutation.key(), &family)?;
        let replacement = match mutation.value() {
            Some(value) => OverlayValue::try_new(value, &family)?,
            None => OverlayValue::Tombstone,
        };
        let plan = staged_node_plan(&mut self.node_plan, &family);
        self.tables[mutation.table().index()].insert_replacing_with(key, replacement, plan)?;
        self.charged_bytes = next_charge;
        self.staged_lineage_bytes = next_staged_lineage_bytes;
        if derived {
            self.derived.push(mutation.into_table_and_key());
        } else {
            self.mutations.push(mutation);
        }
        Ok(())
    }

    /// Seals the already-validated private state as one exact successor frame.
    ///
    /// The frame must contain the byte-identical ordered mutation list staged
    /// here and must name this stage's captured predecessor. No value is
    /// decoded or hashed again at this boundary.
    pub fn seal_frame(
        self,
        frame: &CompositeFrameV1,
    ) -> Result<FrozenCompositeOverlay, StorageValueError> {
        validate_overlay_family(&self.tables)?;
        if frame.database_id != self.checkpoint.database_id
            || frame.predecessor_application != self.predecessor_application
            || frame.predecessor_administration != self.predecessor_administration
            || frame.previous_hash != self.predecessor_hash
            || frame.mutations != self.mutations
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let transition_count = self
            .predecessor_transition_count
            .checked_add(usize::from(frame.transition_count))
            .filter(|count| *count <= MAX_COMPOSITE_OVERLAY_TRANSITIONS)
            .ok_or(StorageValueError::LimitExceeded)?;
        let encoded_frame_bytes = self
            .predecessor_encoded_frame_bytes
            .checked_add(frame.encoded_bytes)
            .filter(|bytes| *bytes <= MAX_COMPOSITE_SUFFIX_BYTES)
            .ok_or(StorageValueError::LimitExceeded)?;
        let (lineage, lineage_bytes) = overlay_lineage_successor_owned(
            self.predecessor_lineage,
            self.predecessor_lineage_bytes,
            &self.mutations,
            self.derived,
            self.tables[0].family.as_ref(),
        )?;
        if lineage_bytes
            .checked_add(self.charged_bytes)
            .is_none_or(|charge| charge > MAX_COMPOSITE_OVERLAY_BYTES)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(FrozenCompositeOverlay {
            checkpoint: self.checkpoint,
            published_application: frame.covered_application,
            published_administration: frame.covered_administration,
            terminal_frame_hash: frame.frame_hash,
            transition_count,
            encoded_frame_bytes,
            charged_bytes: self.charged_bytes,
            tables: self.tables,
            lineage,
            lineage_bytes,
        })
    }

    /// Seals a live frame from its already-encoded identity without cloning or
    /// decoding its mutation graph.
    ///
    /// This boundary is for a storage adapter whose typed staging path feeds
    /// the same ordered mutations to this stage and to its canonical frame
    /// encoder. The constructor rechecks all frontier, predecessor, bound, and
    /// frame-shape facts. Startup, recovery, and externally sourced bytes still
    /// decode independently; a same-process checkpoint may consume the exact
    /// typed mutations returned by [`Self::seal_encoded_frame_with_mutations`].
    #[allow(clippy::too_many_arguments)]
    pub fn seal_encoded_frame(
        self,
        kind: CompositeFrameKindV1,
        database_id: DatabaseId,
        predecessor_application: Option<CommitSequence>,
        covered_application: Option<CommitSequence>,
        predecessor_administration: Option<AdministrationSequence>,
        covered_administration: Option<AdministrationSequence>,
        transition_count: u16,
        encoded_bytes: usize,
        previous_hash: [u8; 32],
        frame_hash: [u8; 32],
    ) -> Result<FrozenCompositeOverlay, StorageValueError> {
        self.seal_encoded_frame_with_mutations(
            kind,
            database_id,
            predecessor_application,
            covered_application,
            predecessor_administration,
            covered_administration,
            transition_count,
            encoded_bytes,
            previous_hash,
            frame_hash,
        )
        .map(|(overlay, _mutations)| overlay)
    }

    /// Seals a live frame and returns the exact already-validated ordered
    /// mutations for a same-process checkpoint handoff.
    ///
    /// The returned values carry no durability or publication authority. They
    /// are useful only while paired with the encoded frame identity proven by
    /// this call; startup, recovery, and externally sourced bytes must decode
    /// and validate the durable frame independently.
    #[allow(clippy::too_many_arguments)]
    pub fn seal_encoded_frame_with_mutations(
        self,
        kind: CompositeFrameKindV1,
        database_id: DatabaseId,
        predecessor_application: Option<CommitSequence>,
        covered_application: Option<CommitSequence>,
        predecessor_administration: Option<AdministrationSequence>,
        covered_administration: Option<AdministrationSequence>,
        transition_count: u16,
        encoded_bytes: usize,
        previous_hash: [u8; 32],
        frame_hash: [u8; 32],
    ) -> Result<(FrozenCompositeOverlay, Vec<CompositeMutationV1>), StorageValueError> {
        validate_overlay_family(&self.tables)?;
        let Self {
            checkpoint,
            predecessor_application: staged_predecessor_application,
            predecessor_administration: staged_predecessor_administration,
            predecessor_hash,
            predecessor_transition_count,
            predecessor_encoded_frame_bytes,
            tables,
            charged_bytes,
            mutations,
            derived,
            predecessor_lineage,
            predecessor_lineage_bytes,
            staged_lineage_bytes: _,
            node_plan: _,
        } = self;
        if database_id != checkpoint.database_id
            || predecessor_application != staged_predecessor_application
            || predecessor_administration != staged_predecessor_administration
            || previous_hash != predecessor_hash
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let frame = CompositeFrameV1::new(
            kind,
            database_id,
            predecessor_application,
            covered_application,
            predecessor_administration,
            covered_administration,
            transition_count,
            encoded_bytes,
            previous_hash,
            frame_hash,
            mutations,
        )?;
        let transition_count = predecessor_transition_count
            .checked_add(usize::from(frame.transition_count))
            .filter(|count| *count <= MAX_COMPOSITE_OVERLAY_TRANSITIONS)
            .ok_or(StorageValueError::LimitExceeded)?;
        let encoded_frame_bytes = predecessor_encoded_frame_bytes
            .checked_add(frame.encoded_bytes)
            .filter(|bytes| *bytes <= MAX_COMPOSITE_SUFFIX_BYTES)
            .ok_or(StorageValueError::LimitExceeded)?;
        let (lineage, lineage_bytes) = overlay_lineage_successor_owned(
            predecessor_lineage,
            predecessor_lineage_bytes,
            &frame.mutations,
            derived,
            tables[0].family.as_ref(),
        )?;
        if lineage_bytes
            .checked_add(charged_bytes)
            .is_none_or(|charge| charge > MAX_COMPOSITE_OVERLAY_BYTES)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        let mutations = frame.mutations;
        Ok((
            FrozenCompositeOverlay {
                checkpoint,
                published_application: frame.covered_application,
                published_administration: frame.covered_administration,
                terminal_frame_hash: frame.frame_hash,
                transition_count,
                encoded_frame_bytes,
                charged_bytes,
                tables,
                lineage,
                lineage_bytes,
            },
            mutations,
        ))
    }

    /// Resolves a private point through staged state and then the checkpoint.
    pub fn resolve_point(
        &self,
        base: &impl CompositeViewBase,
        table: CompositeTableV1,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageValueError> {
        validate_overlay_family(&self.tables)?;
        resolve_overlay_point(&self.tables, base, table, key)
    }

    /// Returns the number of tombstones currently staged in `table` in O(1) (`F-66`).
    #[must_use]
    pub fn table_tombstone_count(&self, table: CompositeTableV1) -> usize {
        self.tables[table.index()].tombstone_count
    }

    /// Canonically merges one bounded checkpoint range with private staged
    /// values for transaction-current validation.
    pub fn merge_bounded<I>(
        &self,
        table: CompositeTableV1,
        base: I,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageValueError>
    where
        I: IntoIterator<Item = Result<(Box<[u8]>, Box<[u8]>), StorageValueError>>,
    {
        validate_overlay_family(&self.tables)?;
        merge_overlay_bounded(
            &self.tables,
            table,
            base,
            start_inclusive,
            end_exclusive,
            max_rows,
            max_inspected,
        )
    }

    /// Canonically merges one bounded checkpoint range in descending key
    /// order with private staged values.
    pub fn merge_bounded_reverse<I>(
        &self,
        table: CompositeTableV1,
        base: I,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageValueError>
    where
        I: IntoIterator<Item = Result<(Box<[u8]>, Box<[u8]>), StorageValueError>>,
    {
        validate_overlay_family(&self.tables)?;
        merge_overlay_bounded_reverse(
            &self.tables,
            table,
            base,
            start_inclusive,
            end_exclusive,
            max_rows,
            max_inspected,
        )
    }

    /// Returns the number of exact ordered mutations retained for framing.
    #[must_use]
    pub fn mutation_count(&self) -> usize {
        self.mutations.len()
    }

    /// Consumes the stage into the exact ordered mutations that must be encoded
    /// in its journal frame.
    #[must_use]
    pub fn into_mutations(self) -> Vec<CompositeMutationV1> {
        self.mutations
    }
}

/// One immutable validated overlay bound to one checkpoint identity.
#[derive(Clone)]
pub struct FrozenCompositeOverlay {
    checkpoint: CompositeCheckpointV1,
    published_application: Option<CommitSequence>,
    published_administration: Option<AdministrationSequence>,
    terminal_frame_hash: [u8; 32],
    transition_count: usize,
    encoded_frame_bytes: usize,
    charged_bytes: usize,
    tables: [PersistentOverlayMap; TABLE_COUNT],
    lineage: Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
    lineage_bytes: usize,
}

impl FrozenCompositeOverlay {
    /// First-party numeric ownership family; it contains no table data or authority.
    #[doc(hidden)]
    pub fn provider_ownership_family(
        &self,
    ) -> Option<&riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily> {
        self.tables[0].family.as_ref()
    }

    /// Returns the exact checkpoint identity.
    #[must_use]
    pub const fn checkpoint(&self) -> &CompositeCheckpointV1 {
        &self.checkpoint
    }

    /// Returns the published application frontier.
    #[must_use]
    pub const fn published_application(&self) -> Option<CommitSequence> {
        self.published_application
    }

    /// Returns the published administration frontier.
    #[must_use]
    pub const fn published_administration(&self) -> Option<AdministrationSequence> {
        self.published_administration
    }

    /// Returns the terminal frame hash at the published frontier.
    #[must_use]
    pub const fn terminal_frame_hash(&self) -> [u8; 32] {
        self.terminal_frame_hash
    }

    /// Returns the exact suffix transition count.
    #[must_use]
    pub const fn transition_count(&self) -> usize {
        self.transition_count
    }

    /// Returns the encoded journal-frame bytes represented by the overlay.
    #[must_use]
    pub const fn encoded_frame_bytes(&self) -> usize {
        self.encoded_frame_bytes
    }

    /// Returns whether `table` has any overlay entry (put or tombstone) whose
    /// key falls in `[start_inclusive, end_exclusive)`.
    #[must_use]
    pub fn table_has_entries_in_range(
        &self,
        table: CompositeTableV1,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
    ) -> bool {
        self.tables[table.index()].has_entries_in_range(start_inclusive, end_exclusive)
    }

    /// Borrows overlay entries in `[start_inclusive, end_exclusive)` in
    /// ascending key order without copying keys or values. Tombstones yield
    /// `None` as the value slice.
    #[doc(hidden)]
    pub fn table_borrowed_range<'map>(
        &'map self,
        table: CompositeTableV1,
        start_inclusive: &'map [u8],
        end_exclusive: &'map [u8],
    ) -> impl Iterator<Item = (&'map [u8], Option<&'map [u8]>)> + 'map {
        self.tables[table.index()]
            .range(Included(start_inclusive), Excluded(end_exclusive))
            .map(|(k, v)| (k, v.as_bytes()))
    }

    /// Borrows overlay entries in `[start_inclusive, end_exclusive)` in
    /// descending key order without copying keys or values. Tombstones yield
    /// `None` as the value slice.
    #[doc(hidden)]
    pub fn table_borrowed_range_reverse<'map>(
        &'map self,
        table: CompositeTableV1,
        start_inclusive: &'map [u8],
        end_exclusive: &'map [u8],
    ) -> impl Iterator<Item = (&'map [u8], Option<&'map [u8]>)> + 'map {
        self.tables[table.index()]
            .range_reverse(Included(start_inclusive), Excluded(end_exclusive))
            .map(|(k, v)| (k, v.as_bytes()))
    }

    /// Returns the conservative overlay-memory charge.
    #[must_use]
    pub const fn charged_bytes(&self) -> usize {
        self.charged_bytes + self.lineage_bytes
    }

    /// Re-roots this published view after `covered` has been materialized by
    /// an independently durable checkpoint.
    ///
    /// The successor retains only final key states that differ from the exact
    /// covered view. Because published overlays are persistent maps, this is a
    /// bounded final-state diff rather than a replay of every newer mutation.
    /// A key changed and then restored to its covered value needs no overlay
    /// entry over the new checkpoint.
    pub fn rebase_after(
        &self,
        covered: &Self,
        checkpoint: CompositeCheckpointV1,
    ) -> Result<Self, StorageValueError> {
        if self.checkpoint != covered.checkpoint
            || checkpoint.database_id != covered.checkpoint.database_id
            || checkpoint.history_incarnation != covered.checkpoint.history_incarnation
            || checkpoint.registry_digest != covered.checkpoint.registry_digest
            || checkpoint.application_frontier != covered.published_application
            || checkpoint.administration_frontier != covered.published_administration
            || checkpoint.terminal_frame_hash != covered.terminal_frame_hash
            || self.transition_count < covered.transition_count
            || self.encoded_frame_bytes < covered.encoded_frame_bytes
        {
            return Err(StorageValueError::IdentityMismatch);
        }

        validate_overlay_family(&self.tables)?;
        validate_overlay_family(&covered.tables)?;
        let mut touched = BTreeMap::<(CompositeTableV1, Box<[u8]>), ()>::new();
        let mut lineage = self.lineage.as_ref();
        while !same_lineage(lineage, covered.lineage.as_ref()) {
            let node = lineage.ok_or(StorageValueError::IdentityMismatch)?;
            for (table, key) in node.keys.iter() {
                touched.insert((*table, key.clone()), ());
            }
            lineage = node.predecessor.as_ref();
        }

        let mut pending: [BTreeMap<OverlayBytes, OverlayValue>; TABLE_COUNT] =
            array::from_fn(|_| BTreeMap::new());
        let mut charged_bytes = 0_usize;
        for ((table, key), ()) in touched {
            let table_index = table.index();
            let value = self.tables[table_index]
                .get(&key)
                .ok_or(StorageValueError::IdentityMismatch)?;
            if covered.tables[table_index]
                .get(&key)
                .is_some_and(|covered| overlay_values_equal(covered, value))
            {
                continue;
            }
            charged_bytes = charged_bytes
                .checked_add(entry_charge(&key, value)?)
                .filter(|charge| {
                    charge
                        .checked_add(OVERLAY_NODE_PLAN_BYTES)
                        .is_some_and(|n| n <= MAX_COMPOSITE_OVERLAY_BYTES)
                })
                .ok_or(StorageValueError::LimitExceeded)?;
            let owned_key = self.tables[table_index]
                .key(&key)
                .ok_or(StorageValueError::IdentityMismatch)?
                .clone();
            pending[table_index].insert(owned_key, value.clone());
        }
        let family = self.tables[0].family.as_ref().cloned();
        let mut tables: [PersistentOverlayMap; TABLE_COUNT] =
            array::from_fn(|_| PersistentOverlayMap::default());
        for (target, entries) in tables.iter_mut().zip(pending) {
            if let Some(family) = &family {
                *target = PersistentOverlayMap::from_sorted_entries(entries, (family).clone())?;
            } else if !entries.is_empty() {
                return Err(StorageValueError::IdentityMismatch);
            }
        }

        Ok(Self {
            checkpoint,
            published_application: self.published_application,
            published_administration: self.published_administration,
            terminal_frame_hash: self.terminal_frame_hash,
            transition_count: self.transition_count - covered.transition_count,
            encoded_frame_bytes: self.encoded_frame_bytes - covered.encoded_frame_bytes,
            charged_bytes,
            tables,
            lineage: None,
            lineage_bytes: 0,
        })
    }

    /// Resolves one point from the overlay only. `Unchanged` falls back to the
    /// captured checkpoint; `Tombstone` is authoritative absence.
    #[must_use]
    pub fn lookup(&self, table: CompositeTableV1, key: &[u8]) -> OverlayLookup<'_> {
        match self.tables[table.index()].get(key) {
            None => OverlayLookup::Unchanged,
            Some(value) => value
                .as_bytes()
                .map_or(OverlayLookup::Tombstone, OverlayLookup::Value),
        }
    }

    /// Resolves one complete point using overlay-first/tombstone semantics.
    pub fn resolve_point(
        &self,
        base: &impl CompositeViewBase,
        table: CompositeTableV1,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageValueError> {
        validate_overlay_family(&self.tables)?;
        resolve_overlay_point(&self.tables, base, table, key)
    }

    /// Returns the number of tombstones currently present in `table` in O(1) (`F-66`).
    #[must_use]
    pub fn table_tombstone_count(&self, table: CompositeTableV1) -> usize {
        self.tables[table.index()].tombstone_count
    }

    /// Canonically merges a sorted checkpoint range with this overlay without
    /// materializing an unbounded union.
    pub fn merge_bounded<I>(
        &self,
        table: CompositeTableV1,
        base: I,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageValueError>
    where
        I: IntoIterator<Item = Result<(Box<[u8]>, Box<[u8]>), StorageValueError>>,
    {
        validate_overlay_family(&self.tables)?;
        merge_overlay_bounded(
            &self.tables,
            table,
            base,
            start_inclusive,
            end_exclusive,
            max_rows,
            max_inspected,
        )
    }

    /// Canonically merges a descending checkpoint range with this overlay
    /// without materializing an unbounded union.
    pub fn merge_bounded_reverse<I>(
        &self,
        table: CompositeTableV1,
        base: I,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageValueError>
    where
        I: IntoIterator<Item = Result<(Box<[u8]>, Box<[u8]>), StorageValueError>>,
    {
        validate_overlay_family(&self.tables)?;
        merge_overlay_bounded_reverse(
            &self.tables,
            table,
            base,
            start_inclusive,
            end_exclusive,
            max_rows,
            max_inspected,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn merge_overlay_bounded<I>(
    tables: &[PersistentOverlayMap; TABLE_COUNT],
    table: CompositeTableV1,
    base: I,
    start_inclusive: &[u8],
    end_exclusive: Option<&[u8]>,
    max_rows: usize,
    max_inspected: usize,
) -> Result<BoundedCompositePage, StorageValueError>
where
    I: IntoIterator<Item = Result<(Box<[u8]>, Box<[u8]>), StorageValueError>>,
{
    if max_rows == 0 || max_inspected == 0 || max_rows > max_inspected {
        return Err(StorageValueError::InvalidShape);
    }
    let mut base = base.into_iter().peekable();
    let end_bound = end_exclusive.map(Excluded).unwrap_or(Unbounded);
    let mut overlay = tables[table.index()]
        .range(Included(start_inclusive), end_bound)
        .peekable();
    let mut rows = Vec::with_capacity(max_rows.min(256));
    let mut inspected = 0usize;
    let mut last_base_key: Option<Box<[u8]>> = None;

    while rows.len() < max_rows {
        let base_key = match base.peek() {
            Some(Ok((key, _))) => {
                validate_range_key(key, start_inclusive, end_exclusive)?;
                if last_base_key
                    .as_deref()
                    .is_some_and(|last| last >= key.as_ref())
                {
                    return Err(StorageValueError::NonCanonicalOrder);
                }
                Some(key.as_ref())
            }
            Some(Err(_)) => {
                return match base.next().ok_or(StorageValueError::InvalidShape)? {
                    Err(error) => Err(error),
                    Ok(_) => Err(StorageValueError::InvalidShape),
                };
            }
            None => None,
        };
        let overlay_key = overlay.peek().map(|(key, _)| *key);
        if base_key.is_none() && overlay_key.is_none() {
            break;
        }
        inspected = inspected
            .checked_add(1)
            .ok_or(StorageValueError::SizeOverflow)?;
        if inspected > max_inspected {
            return Err(StorageValueError::LimitExceeded);
        }

        match (base_key, overlay_key) {
            (Some(base_key), Some(overlay_key)) if base_key < overlay_key => {
                let (key, value) = base.next().ok_or(StorageValueError::InvalidShape)??;
                last_base_key = Some(key.clone());
                rows.push((key, value));
            }
            (Some(base_key), Some(overlay_key)) if base_key == overlay_key => {
                let (key, _) = base.next().ok_or(StorageValueError::InvalidShape)??;
                last_base_key = Some(key.clone());
                let (_, value) = overlay.next().ok_or(StorageValueError::InvalidShape)?;
                if let Some(value) = value.as_bytes() {
                    rows.push((key, value.into()));
                }
            }
            (Some(_), Some(_)) | (None, Some(_)) => {
                let (key, value) = overlay.next().ok_or(StorageValueError::InvalidShape)?;
                if let Some(value) = value.as_bytes() {
                    rows.push((key.into(), value.into()));
                }
            }
            (Some(_), None) => {
                let (key, value) = base.next().ok_or(StorageValueError::InvalidShape)??;
                last_base_key = Some(key.clone());
                rows.push((key, value));
            }
            (None, None) => break,
        }
    }
    Ok(BoundedCompositePage { rows, inspected })
}

#[allow(clippy::too_many_arguments)]
fn merge_overlay_bounded_reverse<I>(
    tables: &[PersistentOverlayMap; TABLE_COUNT],
    table: CompositeTableV1,
    base: I,
    start_inclusive: &[u8],
    end_exclusive: Option<&[u8]>,
    max_rows: usize,
    max_inspected: usize,
) -> Result<BoundedCompositePage, StorageValueError>
where
    I: IntoIterator<Item = Result<(Box<[u8]>, Box<[u8]>), StorageValueError>>,
{
    if max_rows == 0 || max_inspected == 0 || max_rows > max_inspected {
        return Err(StorageValueError::InvalidShape);
    }
    let mut base = base.into_iter().peekable();
    let end_bound = end_exclusive.map(Excluded).unwrap_or(Unbounded);
    let mut overlay = tables[table.index()]
        .range_reverse(Included(start_inclusive), end_bound)
        .peekable();
    let mut rows = Vec::with_capacity(max_rows.min(256));
    let mut inspected = 0usize;
    let mut last_base_key: Option<Box<[u8]>> = None;

    while rows.len() < max_rows {
        let base_key = match base.peek() {
            Some(Ok((key, _))) => {
                validate_range_key(key, start_inclusive, end_exclusive)?;
                if last_base_key
                    .as_deref()
                    .is_some_and(|last| last <= key.as_ref())
                {
                    return Err(StorageValueError::NonCanonicalOrder);
                }
                Some(key.as_ref())
            }
            Some(Err(_)) => {
                return match base.next().ok_or(StorageValueError::InvalidShape)? {
                    Err(error) => Err(error),
                    Ok(_) => Err(StorageValueError::InvalidShape),
                };
            }
            None => None,
        };
        let overlay_key = overlay.peek().map(|(key, _)| *key);
        if base_key.is_none() && overlay_key.is_none() {
            break;
        }
        inspected = inspected
            .checked_add(1)
            .ok_or(StorageValueError::SizeOverflow)?;
        if inspected > max_inspected {
            return Err(StorageValueError::LimitExceeded);
        }

        match (base_key, overlay_key) {
            (Some(base_key), Some(overlay_key)) if base_key > overlay_key => {
                let (key, value) = base.next().ok_or(StorageValueError::InvalidShape)??;
                last_base_key = Some(key.clone());
                rows.push((key, value));
            }
            (Some(base_key), Some(overlay_key)) if base_key == overlay_key => {
                let (key, _) = base.next().ok_or(StorageValueError::InvalidShape)??;
                last_base_key = Some(key.clone());
                let (_, value) = overlay.next().ok_or(StorageValueError::InvalidShape)?;
                if let Some(value) = value.as_bytes() {
                    rows.push((key, value.into()));
                }
            }
            (Some(_), Some(_)) | (None, Some(_)) => {
                let (key, value) = overlay.next().ok_or(StorageValueError::InvalidShape)?;
                if let Some(value) = value.as_bytes() {
                    rows.push((key.into(), value.into()));
                }
            }
            (Some(_), None) => {
                let (key, value) = base.next().ok_or(StorageValueError::InvalidShape)??;
                last_base_key = Some(key.clone());
                rows.push((key, value));
            }
            (None, None) => break,
        }
    }
    Ok(BoundedCompositePage { rows, inspected })
}

/// Overlay-only point result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverlayLookup<'a> {
    /// The checkpoint value remains authoritative.
    Unchanged,
    /// The key is absent even if the checkpoint contains it.
    Tombstone,
    /// The newest complete overlay value.
    Value(&'a [u8]),
}

/// One owned canonical physical key and complete stored value.
pub type CompositeRow = (Box<[u8]>, Box<[u8]>);

/// Bounded canonical merged rows and inspected-work evidence.
#[derive(Clone, Eq, PartialEq)]
pub struct BoundedCompositePage {
    rows: Vec<CompositeRow>,
    inspected: usize,
}

impl fmt::Debug for BoundedCompositePage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BoundedCompositePage")
            .field("row_count", &self.rows.len())
            .field("inspected", &self.inspected)
            .field("rows", &"[REDACTED]")
            .finish()
    }
}

impl BoundedCompositePage {
    /// Returns the canonical merged rows.
    #[must_use]
    pub fn rows(&self) -> &[CompositeRow] {
        &self.rows
    }

    /// Consumes the page into its canonical merged rows.
    #[must_use]
    pub fn into_rows(self) -> Vec<CompositeRow> {
        self.rows
    }

    /// Returns the number of merge candidates inspected.
    #[must_use]
    pub const fn inspected(&self) -> usize {
        self.inspected
    }
}

// Byte allocations are shared independently of their AVL nodes; a derived
// batch shares one slab across its keys so one registration admits the batch.
struct OverlayByteSlab {
    bytes: Box<[u8]>,
    _ownership: riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember,
}
#[derive(Clone)]
struct OverlayBytes {
    slab: riffdb_types::OwnedCapacitySharedV1<OverlayByteSlab>,
    offset: u32,
    len: u32,
}
impl OverlayBytes {
    fn try_new(
        bytes: &[u8],
        family: &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
    ) -> Result<Self, StorageValueError> {
        let len = u32::try_from(bytes.len()).map_err(|_| StorageValueError::SizeOverflow)?;
        let charge = bytes
            .len()
            .checked_add(std::mem::size_of::<OverlayByteSlab>() + 32)
            .ok_or(StorageValueError::SizeOverflow)?;
        let ownership = family
            .register_member(u64::try_from(charge).map_err(|_| StorageValueError::SizeOverflow)?)
            .map_err(|_| StorageValueError::LimitExceeded)?;
        Ok(Self {
            slab: riffdb_types::OwnedCapacitySharedV1::new(OverlayByteSlab {
                bytes: bytes.into(),
                _ownership: ownership,
            }),
            offset: 0,
            len,
        })
    }

    fn try_new_batch<T>(
        items: &[T],
        slice_of: impl Fn(&T) -> &[u8],
        family: &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
    ) -> Result<Vec<Self>, StorageValueError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut total_bytes = 0_usize;
        for item in items {
            total_bytes = total_bytes
                .checked_add(slice_of(item).len())
                .ok_or(StorageValueError::SizeOverflow)?;
        }
        let _ = u32::try_from(total_bytes).map_err(|_| StorageValueError::SizeOverflow)?;
        let charge = total_bytes
            .checked_add(std::mem::size_of::<OverlayByteSlab>() + 32)
            .ok_or(StorageValueError::SizeOverflow)?;
        let ownership = family
            .register_member(u64::try_from(charge).map_err(|_| StorageValueError::SizeOverflow)?)
            .map_err(|_| StorageValueError::LimitExceeded)?;
        let mut concat = Vec::with_capacity(total_bytes);
        let mut ranges = Vec::with_capacity(items.len());
        for item in items {
            let slice = slice_of(item);
            let offset =
                u32::try_from(concat.len()).map_err(|_| StorageValueError::SizeOverflow)?;
            let len = u32::try_from(slice.len()).map_err(|_| StorageValueError::SizeOverflow)?;
            concat.extend_from_slice(slice);
            ranges.push((offset, len));
        }
        let slab = riffdb_types::OwnedCapacitySharedV1::new(OverlayByteSlab {
            bytes: concat.into_boxed_slice(),
            _ownership: ownership,
        });
        Ok(ranges
            .into_iter()
            .map(|(offset, len)| Self {
                slab: slab.clone(),
                offset,
                len,
            })
            .collect())
    }

    fn family(&self) -> &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily {
        self.slab._ownership.family()
    }

    #[cfg(test)]
    fn same_allocation(&self, other: &Self) -> bool {
        self.slab.same_allocation(&other.slab)
            && self.offset == other.offset
            && self.len == other.len
    }
}
impl std::ops::Deref for OverlayBytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        let start = self.offset as usize;
        let end = start + self.len as usize;
        &self.slab.bytes[start..end]
    }
}
impl AsRef<[u8]> for OverlayBytes {
    fn as_ref(&self) -> &[u8] {
        self
    }
}
impl std::borrow::Borrow<[u8]> for OverlayBytes {
    fn borrow(&self) -> &[u8] {
        self
    }
}
impl PartialEq for OverlayBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}
impl Eq for OverlayBytes {}
impl PartialOrd for OverlayBytes {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for OverlayBytes {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_ref().cmp(other.as_ref())
    }
}

fn ensure_overlay_family(
    tables: &mut [PersistentOverlayMap; TABLE_COUNT],
) -> riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily {
    if let Some(family) = &tables[0].family {
        return (family).clone();
    }
    // The first entry's size-derived metadata allowance admits this bounded
    // control before allocating it; empty overlays allocate no family.
    let family = riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily::new(
        OVERLAY_FAMILY_CONTROL_BYTES as u64,
    );
    for table in tables {
        table.family = Some(family.clone());
    }
    family
}

fn validate_overlay_family(
    tables: &[PersistentOverlayMap; TABLE_COUNT],
) -> Result<(), StorageValueError> {
    if let Some(family) = &tables[0].family
        && !family
            .observation()
            .map_err(|_| StorageValueError::LimitExceeded)?
            .enabled
    {
        return Err(StorageValueError::LimitExceeded);
    }
    Ok(())
}

const OVERLAY_FAMILY_CONTROL_BYTES: usize =
    riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily::control_allocation_bytes();
const OVERLAY_NODE_CONTROL_BYTES: usize = std::mem::size_of::<OverlayNode>() + 32;
const OVERLAY_BYTE_CONTROL_BYTES: usize = std::mem::size_of::<OverlayByteSlab>() + 32;
const INLINE_OVERLAY_VALUE_BYTES: usize = 16;

#[derive(Clone)]
enum OverlayValue {
    Tombstone,
    Inline {
        len: u8,
        bytes: [u8; INLINE_OVERLAY_VALUE_BYTES],
    },
    Value(OverlayBytes),
}

impl OverlayValue {
    fn try_new(
        bytes: &[u8],
        family: &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
    ) -> Result<Self, StorageValueError> {
        if bytes.len() <= INLINE_OVERLAY_VALUE_BYTES
            && let Ok(len) = u8::try_from(bytes.len())
        {
            let mut inline = [0_u8; INLINE_OVERLAY_VALUE_BYTES];
            inline[..bytes.len()].copy_from_slice(bytes);
            return Ok(Self::Inline { len, bytes: inline });
        }
        Ok(Self::Value(OverlayBytes::try_new(bytes, family)?))
    }

    fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Tombstone => None,
            Self::Inline { len, bytes } => Some(&bytes[..usize::from(*len)]),
            Self::Value(value) => Some(value.as_ref()),
        }
    }
}

/// Exact persistent publication ancestry used to identify the bounded set of
/// keys changed after a checkpoint capture. Values remain solely in the
/// overlay maps; lineage retains no duplicate payload bytes.
struct OverlayLineageNode {
    predecessor: Option<riffdb_types::OwnedCapacitySharedV1<Self>>,
    keys: Box<[(CompositeTableV1, Box<[u8]>)]>,
    _ownership: riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember,
}

impl Drop for OverlayLineageNode {
    fn drop(&mut self) {
        // Supported publication ancestry is much deeper than the maintenance
        // stack. Detach unique predecessors before dropping their keys; a
        // shared predecessor stays intact for its remaining snapshot owners.
        let mut predecessor = self.predecessor.take();
        while let Some(node) = predecessor {
            // Unlike try_unwrap().ok(), into_inner also guarantees one owner
            // extracts the node when the last Arc clones retire concurrently.
            let Some(mut node) = node.into_value_on_final_owner() else {
                break;
            };
            predecessor = node.predecessor.take();
        }
    }
}

fn overlay_lineage_successor(
    predecessor: Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
    predecessor_bytes: usize,
    frame_mutations: &[CompositeMutationV1],
    derived: &[CompositeMutationV1],
    family: Option<&riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily>,
) -> Result<
    (
        Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
        usize,
    ),
    StorageValueError,
> {
    let derived_keys = derived
        .iter()
        .map(|mutation| (mutation.table(), Box::<[u8]>::from(mutation.key())))
        .collect::<Vec<_>>();
    overlay_lineage_successor_owned(
        predecessor,
        predecessor_bytes,
        frame_mutations,
        derived_keys,
        family,
    )
}

fn overlay_lineage_successor_owned(
    predecessor: Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
    predecessor_bytes: usize,
    frame_mutations: &[CompositeMutationV1],
    derived: Vec<(CompositeTableV1, Box<[u8]>)>,
    family: Option<&riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily>,
) -> Result<
    (
        Option<riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
        usize,
    ),
    StorageValueError,
> {
    if frame_mutations.is_empty() && derived.is_empty() {
        return Ok((predecessor, predecessor_bytes));
    }
    let key_slices = || {
        frame_mutations
            .iter()
            .map(CompositeMutationV1::key)
            .chain(derived.iter().map(|(_, key)| key.as_ref()))
    };
    let mutation_count = frame_mutations.len() + derived.len();
    let mut added_bytes = 0_usize;
    for key in key_slices() {
        added_bytes = added_bytes
            .checked_add(lineage_key_charge(key)?)
            .ok_or(StorageValueError::SizeOverflow)?;
    }
    let lineage_bytes = predecessor_bytes
        .checked_add(added_bytes)
        .filter(|bytes| {
            bytes
                .checked_add(OVERLAY_NODE_PLAN_BYTES)
                .is_some_and(|n| n <= MAX_COMPOSITE_OVERLAY_BYTES)
        })
        .ok_or(StorageValueError::LimitExceeded)?;
    let family = family.ok_or(StorageValueError::IdentityMismatch)?;
    // The per-key bound includes the complete node/control even for one key.
    // Admit exact closed owned capacities before allocating the vector or keys.
    let actual_bytes = std::mem::size_of::<OverlayLineageNode>()
        .checked_add(32)
        .and_then(|n| {
            n.checked_add(
                mutation_count.checked_mul(std::mem::size_of::<(CompositeTableV1, Box<[u8]>)>())?,
            )
        })
        .and_then(|n| key_slices().try_fold(n, |n, key| n.checked_add(key.len())))
        .ok_or(StorageValueError::SizeOverflow)?;
    let ownership = family
        .register_member(u64::try_from(actual_bytes).map_err(|_| StorageValueError::SizeOverflow)?)
        .map_err(|_| StorageValueError::LimitExceeded)?;
    let mut keys = Vec::with_capacity(mutation_count);
    for mutation in frame_mutations {
        keys.push((mutation.table(), mutation.key().into()));
    }
    keys.extend(derived);
    Ok((
        Some(riffdb_types::OwnedCapacitySharedV1::new(
            OverlayLineageNode {
                predecessor,
                keys: keys.into_boxed_slice(),
                _ownership: ownership,
            },
        )),
        lineage_bytes,
    ))
}
fn lineage_key_charge(key: &[u8]) -> Result<usize, StorageValueError> {
    key.len()
        .checked_add(
            std::mem::size_of::<(CompositeTableV1, Box<[u8]>)>()
                + std::mem::size_of::<OverlayLineageNode>()
                + 32,
        )
        .ok_or(StorageValueError::SizeOverflow)
}

fn same_lineage(
    left: Option<&riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
    right: Option<&riffdb_types::OwnedCapacitySharedV1<OverlayLineageNode>>,
) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => left.same_allocation(right),
        _ => false,
    }
}

fn overlay_values_equal(left: &OverlayValue, right: &OverlayValue) -> bool {
    left.as_bytes() == right.as_bytes()
}

fn apply_mutations_atomically(
    tables: &mut [PersistentOverlayMap; TABLE_COUNT],
    charged_bytes: &mut usize,
    mutations: &[CompositeMutationV1],
    base: &impl CompositeViewBase,
    maximum_table_charge: usize,
) -> Result<(), StorageValueError> {
    let mut pending_tables: [BTreeMap<OverlayBytes, OverlayValue>; TABLE_COUNT] =
        array::from_fn(|_| BTreeMap::new());
    let mut candidate_charge = *charged_bytes;
    validate_overlay_family(tables)?;
    let family = tables[0].family.as_ref().cloned();
    for mutation in mutations {
        base.validate_entry(mutation.table(), mutation.key(), mutation.value())?;
        let table_index = mutation.table().index();
        let pending = pending_tables[table_index].get(mutation.key());
        let current = match pending.or_else(|| tables[table_index].get(mutation.key())) {
            Some(value) => value.as_bytes().map(<[u8]>::to_vec),
            None => base.read_base(mutation.table(), mutation.key())?,
        };
        validate_before_image(current.as_deref(), mutation.expected_hash())?;

        let prior_overlay = pending_tables[table_index]
            .get(mutation.key())
            .or_else(|| tables[table_index].get(mutation.key()));
        if let Some(prior) = prior_overlay {
            candidate_charge = candidate_charge
                .checked_sub(entry_charge(mutation.key(), prior)?)
                .ok_or(StorageValueError::SizeOverflow)?;
        }
        candidate_charge = candidate_charge
            .checked_add(raw_entry_charge(mutation.key(), mutation.value())?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if candidate_charge > maximum_table_charge {
            return Err(StorageValueError::LimitExceeded);
        }
        let family = family.as_ref().ok_or(StorageValueError::IdentityMismatch)?;
        let key = OverlayBytes::try_new(mutation.key(), family)?;
        let replacement = match mutation.value() {
            Some(value) => OverlayValue::try_new(value, family)?,
            None => OverlayValue::Tombstone,
        };
        pending_tables[table_index].insert(key, replacement);
    }

    for (target, pending) in tables.iter_mut().zip(pending_tables) {
        for (key, value) in pending {
            target.insert(key, value)?;
        }
    }
    *charged_bytes = candidate_charge;
    Ok(())
}

fn resolve_overlay_point(
    tables: &[PersistentOverlayMap; TABLE_COUNT],
    base: &impl CompositeViewBase,
    table: CompositeTableV1,
    key: &[u8],
) -> Result<Option<Vec<u8>>, StorageValueError> {
    match tables[table.index()].get(key) {
        None => base.read_base(table, key),
        Some(value) => Ok(value.as_bytes().map(<[u8]>::to_vec)),
    }
}

/// Persistent AVL map used by immutable published views.
///
/// A successor reuses every untouched node and copies only one logarithmic
/// search path, reusing uniquely owned nodes during private staging. This is intentionally private: callers can observe only the
/// closed overlay lookup and bounded merge contracts above.
#[derive(Clone, Default)]
struct PersistentOverlayMap {
    family: Option<riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily>,
    root: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    tombstone_count: usize,
}

struct OverlayNode {
    // Shared, never copied. A successor copies one search path, and a
    // `Box<[u8]>` key here made that copy allocate and memcpy every key on the
    // path; a shared closed byte owner makes it a refcount bump. The bytes are immutable
    // once inserted, so sharing them across successors is exact.
    key: OverlayBytes,
    value: OverlayValue,
    height: u16,
    left: Option<riffdb_types::OwnedCapacitySharedV1<Self>>,
    right: Option<riffdb_types::OwnedCapacitySharedV1<Self>>,
    _ownership: riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember,
}

/// The stage's retained node plan for `family`, started empty on first use.
/// A stage's tables share one family; another family starts a fresh plan.
fn staged_node_plan<'plan>(
    plan: &'plan mut Option<OverlayNodeAdmission>,
    family: &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
) -> &'plan mut OverlayNodeAdmission {
    if plan
        .as_ref()
        .is_some_and(|plan| !plan.family.same_family(family))
    {
        *plan = None;
    }
    plan.get_or_insert_with(|| OverlayNodeAdmission {
        family: family.clone(),
        members: Vec::new(),
    })
}

// A bounded preallocation schedule prevents accounting refusal after a private
// tree has begun changing. Unused numerical reservations are released on return.
const MAX_OVERLAY_HEIGHT: usize = 2 * usize::BITS as usize + 2;
const MAX_OVERLAY_NODE_COPIES: usize = 4 * MAX_OVERLAY_HEIGHT + 8;
// The plan's members live on the heap: one insertion's worst case is 528
// members, and an inline array of them overflowed the 384 KiB retention lane
// on its online source cut. The charge is the plan's real worst-case memory,
// the struct plus 528 members' heap capacity: 12,704 bytes on a 64-bit target.
// The inline array of `Option` members charged 16,912; the bound is lower now
// because it no longer counts the `Option` discriminants and padding.
const OVERLAY_NODE_PLAN_BYTES: usize = std::mem::size_of::<OverlayNodeAdmission>()
    + MAX_OVERLAY_NODE_COPIES
        * std::mem::size_of::<riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember>();
struct OverlayNodeAdmission {
    family: riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
    members: Vec<riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember>,
}
impl OverlayNodeAdmission {
    #[cfg(test)]
    fn try_new(
        family: &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
        height: usize,
    ) -> Result<Self, StorageValueError> {
        if height > MAX_OVERLAY_HEIGHT {
            return Err(StorageValueError::LimitExceeded);
        }
        let planned = 4 * height + 8;
        let mut members = Vec::with_capacity(planned);
        for _ in 0..planned {
            members.push(
                family
                    .register_member(OVERLAY_NODE_CONTROL_BYTES as u64)
                    .map_err(|_| StorageValueError::LimitExceeded)?,
            );
        }
        Ok(Self {
            family: (family).clone(),
            members,
        })
    }
    /// Registers members until this plan again covers one insertion's worst
    /// case at `height`. Members an insertion did not consume stay planned.
    fn top_up(&mut self, height: usize) -> Result<(), StorageValueError> {
        if height > MAX_OVERLAY_HEIGHT {
            return Err(StorageValueError::LimitExceeded);
        }
        let planned = 4 * height + 8;
        self.members
            .reserve(planned.saturating_sub(self.members.len()));
        while self.members.len() < planned {
            self.members.push(
                self.family
                    .register_member(OVERLAY_NODE_CONTROL_BYTES as u64)
                    .map_err(|_| StorageValueError::LimitExceeded)?,
            );
        }
        Ok(())
    }
    fn top_up_planned(&mut self, planned: usize) -> Result<(), StorageValueError> {
        let planned = planned.min(MAX_OVERLAY_NODE_COPIES);
        self.members
            .reserve(planned.saturating_sub(self.members.len()));
        while self.members.len() < planned {
            self.members.push(
                self.family
                    .register_member(OVERLAY_NODE_CONTROL_BYTES as u64)
                    .map_err(|_| StorageValueError::LimitExceeded)?,
            );
        }
        Ok(())
    }
    fn take(
        &mut self,
    ) -> Result<riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember, StorageValueError>
    {
        self.members.pop().ok_or_else(|| {
            self.family.refuse();
            StorageValueError::LimitExceeded
        })
    }
    fn take_for_batch(
        &mut self,
    ) -> Result<riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember, StorageValueError>
    {
        if self.members.is_empty() {
            self.top_up_planned(16)?;
        }
        self.take()
    }
}

impl PersistentOverlayMap {
    fn key(&self, key: &[u8]) -> Option<&OverlayBytes> {
        let mut current = self.root.as_deref();
        while let Some(node) = current {
            match key.cmp(node.key.as_ref()) {
                std::cmp::Ordering::Less => current = node.left.as_deref(),
                std::cmp::Ordering::Equal => return Some(&node.key),
                std::cmp::Ordering::Greater => current = node.right.as_deref(),
            }
        }
        None
    }
    fn get(&self, key: &[u8]) -> Option<&OverlayValue> {
        let mut current = self.root.as_deref();
        while let Some(node) = current {
            match key.cmp(node.key.as_ref()) {
                std::cmp::Ordering::Less => current = node.left.as_deref(),
                std::cmp::Ordering::Equal => return Some(&node.value),
                std::cmp::Ordering::Greater => current = node.right.as_deref(),
            }
        }
        None
    }
    fn has_entries_in_range(&self, start_inclusive: &[u8], end_exclusive: Option<&[u8]>) -> bool {
        let mut current = self.root.as_deref();
        while let Some(node) = current {
            let key = node.key.as_ref();
            if key < start_inclusive {
                current = node.right.as_deref();
            } else if end_exclusive.is_some_and(|end| key >= end) {
                current = node.left.as_deref();
            } else {
                return true;
            }
        }
        false
    }
    fn insert(&mut self, key: OverlayBytes, value: OverlayValue) -> Result<(), StorageValueError> {
        self.insert_replacing(key, value).map(|_| ())
    }
    fn insert_replacing(
        &mut self,
        key: OverlayBytes,
        value: OverlayValue,
    ) -> Result<Option<OverlayValue>, StorageValueError> {
        let mut admission = OverlayNodeAdmission {
            family: key.family().clone(),
            members: Vec::new(),
        };
        self.insert_replacing_with(key, value, &mut admission)
    }
    /// Inserts with a caller-retained node plan, which must belong to the
    /// key's family. The plan is topped up to the worst case before the tree
    /// changes, so no admission can refuse after the insertion has begun.
    fn insert_replacing_with(
        &mut self,
        key: OverlayBytes,
        value: OverlayValue,
        admission: &mut OverlayNodeAdmission,
    ) -> Result<Option<OverlayValue>, StorageValueError> {
        let family = key.family();
        if !admission.family.same_family(family) {
            return Err(StorageValueError::IdentityMismatch);
        }
        if self
            .family
            .as_ref()
            .is_some_and(|current| !current.same_family(family))
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        if let OverlayValue::Value(bytes) = &value
            && !family.same_family(bytes.family())
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        admission.top_up(usize::from(overlay_height(&self.root)))?;
        self.family = Some((family).clone());
        let new_is_tombstone = matches!(value, OverlayValue::Tombstone);
        let mut prior = None;
        self.root = Some(insert_overlay_node(
            self.root.take(),
            key,
            value,
            &mut prior,
            admission,
        )?);
        let old_is_tombstone = matches!(prior, Some(OverlayValue::Tombstone));
        if new_is_tombstone && !old_is_tombstone {
            self.tombstone_count = self.tombstone_count.saturating_add(1);
        } else if !new_is_tombstone && old_is_tombstone {
            self.tombstone_count = self.tombstone_count.saturating_sub(1);
        }
        Ok(prior)
    }
    fn insert_sorted_batch(
        &mut self,
        entries: &mut [Option<(OverlayBytes, OverlayValue)>],
        replaced_tombstones: usize,
        admission: &mut OverlayNodeAdmission,
    ) -> Result<(), StorageValueError> {
        let Some((first_key, _)) = entries.first().and_then(Option::as_ref) else {
            return Ok(());
        };
        let family = first_key.family().clone();
        if !admission.family.same_family(&family) {
            return Err(StorageValueError::IdentityMismatch);
        }
        if self
            .family
            .as_ref()
            .is_some_and(|current| !current.same_family(&family))
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let height = usize::from(overlay_height(&self.root));
        if height > MAX_OVERLAY_HEIGHT {
            return Err(StorageValueError::LimitExceeded);
        }
        admission.top_up_planned((4 * height + 8).saturating_add(entries.len() * 2))?;
        self.family = Some(family);
        self.root = insert_sorted_nodes(self.root.take(), entries, admission)?;
        self.tombstone_count = self.tombstone_count.saturating_sub(replaced_tombstones);
        Ok(())
    }
    #[expect(
        clippy::mutable_key_type,
        reason = "overlay ordering uses only immutable bytes; interior mutability tracks allocation ownership"
    )]
    fn from_sorted_entries(
        entries: BTreeMap<OverlayBytes, OverlayValue>,
        family: riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
    ) -> Result<Self, StorageValueError> {
        let len = entries.len();
        let tombstone_count = entries
            .values()
            .filter(|value| matches!(value, OverlayValue::Tombstone))
            .count();
        let mut entries = entries.into_iter();
        Ok(Self {
            root: build_balanced_overlay(&mut entries, len, &family)?,
            family: Some(family),
            tombstone_count,
        })
    }
    fn range<'map>(
        &'map self,
        start: std::ops::Bound<&'map [u8]>,
        end: std::ops::Bound<&'map [u8]>,
    ) -> PersistentOverlayRange<'map> {
        PersistentOverlayRange::new(self.root.as_deref(), start, end)
    }
    fn range_reverse<'map>(
        &'map self,
        start: std::ops::Bound<&'map [u8]>,
        end: std::ops::Bound<&'map [u8]>,
    ) -> PersistentOverlayRangeReverse<'map> {
        PersistentOverlayRangeReverse::new(self.root.as_deref(), start, end)
    }
}
fn build_balanced_overlay(
    entries: &mut impl Iterator<Item = (OverlayBytes, OverlayValue)>,
    len: usize,
    family: &riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily,
) -> Result<Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>, StorageValueError> {
    if len == 0 {
        return Ok(None);
    }
    let left_len = len / 2;
    let left = build_balanced_overlay(entries, left_len, family)?;
    let (key, value) = entries
        .next()
        .expect("balanced overlay length matches its owned iterator");
    if !family.same_family(key.family()) {
        return Err(StorageValueError::IdentityMismatch);
    }
    if let OverlayValue::Value(bytes) = &value
        && !family.same_family(bytes.family())
    {
        return Err(StorageValueError::IdentityMismatch);
    }
    let right = build_balanced_overlay(entries, len - left_len - 1, family)?;
    let ownership = family
        .register_member(OVERLAY_NODE_CONTROL_BYTES as u64)
        .map_err(|_| StorageValueError::LimitExceeded)?;
    Ok(Some(overlay_node_owned(key, value, left, right, ownership)))
}
fn scan_sorted_priors(
    node: Option<&OverlayNode>,
    rows: &[(&[u8], &[u8])],
) -> Result<(usize, usize), StorageValueError> {
    let Some(node) = node else {
        return Ok((0, 0));
    };
    if rows.is_empty() {
        return Ok((0, 0));
    }
    match rows.binary_search_by(|(key, _)| (*key).cmp(node.key.as_ref())) {
        Ok(mid) => {
            if node.value.as_bytes().is_some() {
                return Err(StorageValueError::IdentityMismatch);
            }
            let own_released = entry_charge(rows[mid].0, &node.value)?;
            let (left_released, left_tombstones) =
                scan_sorted_priors(node.left.as_deref(), &rows[..mid])?;
            let (right_released, right_tombstones) =
                scan_sorted_priors(node.right.as_deref(), &rows[mid + 1..])?;
            let released = left_released
                .checked_add(own_released)
                .and_then(|n| n.checked_add(right_released))
                .ok_or(StorageValueError::SizeOverflow)?;
            Ok((released, left_tombstones + 1 + right_tombstones))
        }
        Err(split) => {
            let (left_released, left_tombstones) =
                scan_sorted_priors(node.left.as_deref(), &rows[..split])?;
            let (right_released, right_tombstones) =
                scan_sorted_priors(node.right.as_deref(), &rows[split..])?;
            let released = left_released
                .checked_add(right_released)
                .ok_or(StorageValueError::SizeOverflow)?;
            Ok((released, left_tombstones + right_tombstones))
        }
    }
}
fn build_balanced_from_slice(
    entries: &mut [Option<(OverlayBytes, OverlayValue)>],
    admission: &mut OverlayNodeAdmission,
) -> Result<Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>, StorageValueError> {
    if entries.is_empty() {
        return Ok(None);
    }
    let mid = entries.len() / 2;
    let (left_slice, rest) = entries.split_at_mut(mid);
    let (pivot_slot, right_slice) = rest
        .split_first_mut()
        .expect("nonempty slice has middle element");
    let left = build_balanced_from_slice(left_slice, admission)?;
    let (key, value) = pivot_slot
        .take()
        .expect("sorted batch slot not yet consumed");
    let right = build_balanced_from_slice(right_slice, admission)?;
    let ownership = admission.take_for_batch()?;
    Ok(Some(overlay_node_owned(key, value, left, right, ownership)))
}
fn owned_overlay_node_for_batch<'a>(
    node: &'a mut riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    admission: &mut OverlayNodeAdmission,
) -> Result<&'a mut OverlayNode, StorageValueError> {
    if node.get_mut().is_none() {
        let ownership = admission.take_for_batch()?;
        *node = riffdb_types::OwnedCapacitySharedV1::new(OverlayNode {
            key: node.key.clone(),
            value: node.value.clone(),
            height: node.height,
            left: node.left.clone(),
            right: node.right.clone(),
            _ownership: ownership,
        });
    }
    node.get_mut().ok_or_else(|| {
        admission.family.refuse();
        StorageValueError::LimitExceeded
    })
}
fn insert_sorted_nodes(
    node: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    entries: &mut [Option<(OverlayBytes, OverlayValue)>],
    admission: &mut OverlayNodeAdmission,
) -> Result<Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>, StorageValueError> {
    if entries.is_empty() {
        return Ok(node);
    }
    let Some(mut node) = node else {
        return build_balanced_from_slice(entries, admission);
    };
    let position = entries.binary_search_by(|slot| {
        slot.as_ref()
            .expect("sorted batch slot not yet consumed")
            .0
            .as_ref()
            .cmp(node.key.as_ref())
    });
    let owned = owned_overlay_node_for_batch(&mut node, admission)?;
    let left = owned.left.take();
    let right = owned.right.take();
    let (new_left, new_right) = match position {
        Ok(mid) => {
            let (key, value) = entries[mid]
                .take()
                .expect("sorted batch slot not yet consumed");
            owned.key = key;
            owned.value = value;
            let (left_slice, rest) = entries.split_at_mut(mid);
            let right_slice = &mut rest[1..];
            let new_left = insert_sorted_nodes(left, left_slice, admission)?;
            let new_right = insert_sorted_nodes(right, right_slice, admission)?;
            (new_left, new_right)
        }
        Err(split) => {
            let (left_slice, right_slice) = entries.split_at_mut(split);
            let new_left = insert_sorted_nodes(left, left_slice, admission)?;
            let new_right = insert_sorted_nodes(right, right_slice, admission)?;
            (new_left, new_right)
        }
    };
    join_overlay_avl(new_left, node, new_right, admission).map(Some)
}
fn rebalance_for_batch(
    node: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    if admission.members.len() < 8 {
        admission.top_up_planned(16)?;
    }
    rebalance_overlay_node(node, admission)
}
fn join_overlay_avl(
    left: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    mut pivot: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    right: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let hl = overlay_height(&left);
    let hr = overlay_height(&right);
    if hl > hr.saturating_add(1) {
        return join_overlay_right(left, pivot, right, admission);
    }
    if hr > hl.saturating_add(1) {
        return join_overlay_left(left, pivot, right, admission);
    }
    let owned = owned_overlay_node_for_batch(&mut pivot, admission)?;
    owned.left = left;
    owned.right = right;
    update_overlay_height(owned);
    Ok(pivot)
}
fn join_overlay_right(
    left: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    mut pivot: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    right: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let mut l = left.expect("join_overlay_right requires taller left tree");
    let hr = overlay_height(&right);
    if overlay_height(&l.right) <= hr.saturating_add(1) {
        let l_owned = owned_overlay_node_for_batch(&mut l, admission)?;
        let c = l_owned.right.take();
        let p_owned = owned_overlay_node_for_batch(&mut pivot, admission)?;
        p_owned.left = c;
        p_owned.right = right;
        update_overlay_height(p_owned);
        let pivot = rebalance_for_batch(pivot, admission)?;
        l_owned.right = Some(pivot);
        update_overlay_height(l_owned);
        return rebalance_for_batch(l, admission);
    }
    let l_owned = owned_overlay_node_for_batch(&mut l, admission)?;
    let l_right = l_owned.right.take();
    l_owned.right = Some(join_overlay_right(l_right, pivot, right, admission)?);
    update_overlay_height(l_owned);
    rebalance_for_batch(l, admission)
}
fn join_overlay_left(
    left: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    mut pivot: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    right: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let mut r = right.expect("join_overlay_left requires taller right tree");
    let hl = overlay_height(&left);
    if overlay_height(&r.left) <= hl.saturating_add(1) {
        let r_owned = owned_overlay_node_for_batch(&mut r, admission)?;
        let c = r_owned.left.take();
        let p_owned = owned_overlay_node_for_batch(&mut pivot, admission)?;
        p_owned.left = left;
        p_owned.right = c;
        update_overlay_height(p_owned);
        let pivot = rebalance_for_batch(pivot, admission)?;
        r_owned.left = Some(pivot);
        update_overlay_height(r_owned);
        return rebalance_for_batch(r, admission);
    }
    let r_owned = owned_overlay_node_for_batch(&mut r, admission)?;
    let r_left = r_owned.left.take();
    r_owned.left = Some(join_overlay_left(left, pivot, r_left, admission)?);
    update_overlay_height(r_owned);
    rebalance_for_batch(r, admission)
}
fn owned_overlay_node<'a>(
    node: &'a mut riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    admission: &mut OverlayNodeAdmission,
) -> Result<&'a mut OverlayNode, StorageValueError> {
    if node.get_mut().is_none() {
        let ownership = admission.take()?;
        *node = riffdb_types::OwnedCapacitySharedV1::new(OverlayNode {
            key: node.key.clone(),
            value: node.value.clone(),
            height: node.height,
            left: node.left.clone(),
            right: node.right.clone(),
            _ownership: ownership,
        });
    }
    node.get_mut().ok_or_else(|| {
        admission.family.refuse();
        StorageValueError::LimitExceeded
    })
}
fn insert_overlay_node(
    node: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    key: OverlayBytes,
    value: OverlayValue,
    prior: &mut Option<OverlayValue>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let Some(mut node) = node else {
        return Ok(overlay_node_owned(
            key,
            value,
            None,
            None,
            admission.take()?,
        ));
    };
    let owned = owned_overlay_node(&mut node, admission)?;
    match key.as_ref().cmp(owned.key.as_ref()) {
        std::cmp::Ordering::Less => {
            owned.left = Some(insert_overlay_node(
                owned.left.take(),
                key,
                value,
                prior,
                admission,
            )?)
        }
        std::cmp::Ordering::Equal => {
            owned.key = key;
            *prior = Some(std::mem::replace(&mut owned.value, value));
        }
        std::cmp::Ordering::Greater => {
            owned.right = Some(insert_overlay_node(
                owned.right.take(),
                key,
                value,
                prior,
                admission,
            )?)
        }
    }
    update_overlay_height(owned);
    rebalance_overlay_node(node, admission)
}
fn update_overlay_height(node: &mut OverlayNode) {
    node.height = overlay_height(&node.left)
        .max(overlay_height(&node.right))
        .saturating_add(1);
}
fn overlay_node_owned(
    key: OverlayBytes,
    value: OverlayValue,
    left: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    right: Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>,
    ownership: riffdb_types::exact_provider_budget_v1::PhysicalOwnershipMember,
) -> riffdb_types::OwnedCapacitySharedV1<OverlayNode> {
    let height = overlay_height(&left)
        .max(overlay_height(&right))
        .saturating_add(1);
    riffdb_types::OwnedCapacitySharedV1::new(OverlayNode {
        key,
        value,
        height,
        left,
        right,
        _ownership: ownership,
    })
}
fn overlay_height(node: &Option<riffdb_types::OwnedCapacitySharedV1<OverlayNode>>) -> u16 {
    node.as_ref().map_or(0, |node| node.height)
}
fn rebalance_overlay_node(
    mut node: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let balance = i32::from(overlay_height(&node.left)) - i32::from(overlay_height(&node.right));
    if balance > 1 {
        let left = node
            .left
            .as_ref()
            .expect("positive AVL balance has left child");
        if overlay_height(&left.left) < overlay_height(&left.right) {
            let owned = owned_overlay_node(&mut node, admission)?;
            let left = owned
                .left
                .take()
                .expect("positive AVL balance has left child");
            owned.left = Some(rotate_overlay_left(left, admission)?);
            update_overlay_height(owned);
        }
        return rotate_overlay_right(node, admission);
    }
    if balance < -1 {
        let right = node
            .right
            .as_ref()
            .expect("negative AVL balance has right child");
        if overlay_height(&right.right) < overlay_height(&right.left) {
            let owned = owned_overlay_node(&mut node, admission)?;
            let right = owned
                .right
                .take()
                .expect("negative AVL balance has right child");
            owned.right = Some(rotate_overlay_right(right, admission)?);
            update_overlay_height(owned);
        }
        return rotate_overlay_left(node, admission);
    }
    Ok(node)
}
fn rotate_overlay_left(
    mut node: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let mut right = owned_overlay_node(&mut node, admission)?
        .right
        .take()
        .expect("AVL left rotation has right child");
    let middle = owned_overlay_node(&mut right, admission)?.left.take();
    let owned = owned_overlay_node(&mut node, admission)?;
    owned.right = middle;
    update_overlay_height(owned);
    let owned = owned_overlay_node(&mut right, admission)?;
    owned.left = Some(node);
    update_overlay_height(owned);
    Ok(right)
}
fn rotate_overlay_right(
    mut node: riffdb_types::OwnedCapacitySharedV1<OverlayNode>,
    admission: &mut OverlayNodeAdmission,
) -> Result<riffdb_types::OwnedCapacitySharedV1<OverlayNode>, StorageValueError> {
    let mut left = owned_overlay_node(&mut node, admission)?
        .left
        .take()
        .expect("AVL right rotation has left child");
    let middle = owned_overlay_node(&mut left, admission)?.right.take();
    let owned = owned_overlay_node(&mut node, admission)?;
    owned.left = middle;
    update_overlay_height(owned);
    let owned = owned_overlay_node(&mut left, admission)?;
    owned.right = Some(node);
    update_overlay_height(owned);
    Ok(left)
}

struct PersistentOverlayRange<'map> {
    stack: Vec<&'map OverlayNode>,
    end: std::ops::Bound<&'map [u8]>,
}

impl<'map> PersistentOverlayRange<'map> {
    fn new(
        root: Option<&'map OverlayNode>,
        start: std::ops::Bound<&'map [u8]>,
        end: std::ops::Bound<&'map [u8]>,
    ) -> Self {
        let mut range = Self {
            stack: Vec::new(),
            end,
        };
        let mut current = root;
        while let Some(node) = current {
            let before_start = match start {
                Included(start) => node.key.as_ref() < start,
                Excluded(start) => node.key.as_ref() <= start,
                Unbounded => false,
            };
            if before_start {
                current = node.right.as_deref();
            } else {
                range.stack.push(node);
                current = node.left.as_deref();
            }
        }
        range
    }

    fn push_left(&mut self, mut current: Option<&'map OverlayNode>) {
        while let Some(node) = current {
            self.stack.push(node);
            current = node.left.as_deref();
        }
    }
}

impl<'map> Iterator for PersistentOverlayRange<'map> {
    type Item = (&'map [u8], &'map OverlayValue);

    fn next(&mut self) -> Option<Self::Item> {
        let node = self.stack.pop()?;
        let beyond_end = match self.end {
            Included(end) => node.key.as_ref() > end,
            Excluded(end) => node.key.as_ref() >= end,
            Unbounded => false,
        };
        if beyond_end {
            self.stack.clear();
            return None;
        }
        self.push_left(node.right.as_deref());
        Some((node.key.as_ref(), &node.value))
    }
}

struct PersistentOverlayRangeReverse<'map> {
    stack: Vec<&'map OverlayNode>,
    start: std::ops::Bound<&'map [u8]>,
}

impl<'map> PersistentOverlayRangeReverse<'map> {
    fn new(
        root: Option<&'map OverlayNode>,
        start: std::ops::Bound<&'map [u8]>,
        end: std::ops::Bound<&'map [u8]>,
    ) -> Self {
        let mut range = Self {
            stack: Vec::new(),
            start,
        };
        let mut current = root;
        while let Some(node) = current {
            let beyond_end = match end {
                Included(end) => node.key.as_ref() > end,
                Excluded(end) => node.key.as_ref() >= end,
                Unbounded => false,
            };
            if beyond_end {
                current = node.left.as_deref();
            } else {
                range.stack.push(node);
                current = node.right.as_deref();
            }
        }
        range
    }

    fn push_right(&mut self, mut current: Option<&'map OverlayNode>) {
        while let Some(node) = current {
            self.stack.push(node);
            current = node.right.as_deref();
        }
    }
}

impl<'map> Iterator for PersistentOverlayRangeReverse<'map> {
    type Item = (&'map [u8], &'map OverlayValue);

    fn next(&mut self) -> Option<Self::Item> {
        let node = self.stack.pop()?;
        let before_start = match self.start {
            Included(start) => node.key.as_ref() < start,
            Excluded(start) => node.key.as_ref() <= start,
            Unbounded => false,
        };
        if before_start {
            self.stack.clear();
            return None;
        }
        self.push_right(node.left.as_deref());
        Some((node.key.as_ref(), &node.value))
    }
}

/// A derived put: a fresh row of a derived table, with no prior image.
fn is_derived_put(mutation: &CompositeMutationV1) -> bool {
    mutation.table().is_derived()
        && mutation.value().is_some()
        && mutation.expected_hash().is_none()
}

/// A derived put, or a checked delete of a table that admits derived deletes.
fn is_derived_mutation(mutation: &CompositeMutationV1) -> bool {
    is_derived_put(mutation)
        || (mutation.table().admits_derived_delete()
            && mutation.value().is_none()
            && mutation.expected_hash().is_some())
}

fn validate_before_image(
    current: Option<&[u8]>,
    expected_hash: Option<[u8; 32]>,
) -> Result<(), StorageValueError> {
    match (current, expected_hash) {
        (None, None) => Ok(()),
        (Some(value), Some(expected)) if digest(value) == expected => Ok(()),
        _ => Err(StorageValueError::IdentityMismatch),
    }
}

fn validate_component(bytes: &[u8]) -> Result<(), StorageValueError> {
    if bytes.is_empty() {
        return Err(StorageValueError::Empty);
    }
    if bytes.len() > MAX_COMPOSITE_COMPONENT_BYTES {
        return Err(StorageValueError::LimitExceeded);
    }
    Ok(())
}

fn validate_range_key(
    key: &[u8],
    start_inclusive: &[u8],
    end_exclusive: Option<&[u8]>,
) -> Result<(), StorageValueError> {
    if key < start_inclusive || end_exclusive.is_some_and(|end| key >= end) {
        return Err(StorageValueError::InvalidShape);
    }
    validate_component(key)
}

fn raw_entry_charge(key: &[u8], value: Option<&[u8]>) -> Result<usize, StorageValueError> {
    key.len()
        .checked_add(value.map_or(1, <[u8]>::len))
        .and_then(|n| n.checked_add(OVERLAY_ENTRY_OVERHEAD))
        .ok_or(StorageValueError::SizeOverflow)
}

fn entry_charge(key: &[u8], value: &OverlayValue) -> Result<usize, StorageValueError> {
    key.len()
        .checked_add(value.as_bytes().map_or(1, <[u8]>::len))
        .and_then(|bytes| bytes.checked_add(OVERLAY_ENTRY_OVERHEAD))
        .ok_or(StorageValueError::SizeOverflow)
}

fn sequence_delta(
    predecessor: Option<u64>,
    covered: Option<u64>,
) -> Result<u64, StorageValueError> {
    match (predecessor, covered) {
        (None, None) => Ok(0),
        (None, Some(covered)) => Ok(covered),
        (Some(predecessor), Some(covered)) => covered
            .checked_sub(predecessor)
            .ok_or(StorageValueError::InvalidShape),
        (Some(_), None) => Err(StorageValueError::InvalidShape),
    }
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[cfg(test)]
#[path = "composite_physical_ownership_tests.rs"]
mod physical_ownership_tests;

#[cfg(test)]
#[path = "composite_lineage_drop_tests.rs"]
mod lineage_drop_tests;

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[derive(Default)]
    pub(super) struct Base {
        rows: BTreeMap<(CompositeTableV1, Vec<u8>), Vec<u8>>,
        reads: Cell<usize>,
        validations: Cell<usize>,
    }

    impl Base {
        fn insert(&mut self, table: CompositeTableV1, key: &[u8], value: &[u8]) {
            self.rows.insert((table, key.to_vec()), value.to_vec());
        }

        fn reset_counts(&self) {
            self.reads.set(0);
            self.validations.set(0);
        }
    }

    impl CompositeViewBase for Base {
        fn read_base(
            &self,
            table: CompositeTableV1,
            key: &[u8],
        ) -> Result<Option<Vec<u8>>, StorageValueError> {
            self.reads.set(self.reads.get() + 1);
            Ok(self.rows.get(&(table, key.to_vec())).cloned())
        }

        fn validate_entry(
            &self,
            _table: CompositeTableV1,
            key: &[u8],
            value: Option<&[u8]>,
        ) -> Result<(), StorageValueError> {
            self.validations.set(self.validations.get() + 1);
            validate_component(key)?;
            if let Some(value) = value {
                validate_component(value)?;
            }
            Ok(())
        }
    }

    pub(super) fn database_id() -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1, [7; 10]).expect("database")
    }

    pub(super) fn checkpoint() -> CompositeCheckpointV1 {
        CompositeCheckpointV1::new(
            database_id(),
            1,
            SchemaHash::from_bytes([3; 32]),
            Some(CommitSequence::first()),
            Some(AdministrationSequence::first()),
            [5; 32],
        )
        .expect("checkpoint")
    }

    pub(super) fn frame(mutations: Vec<CompositeMutationV1>) -> CompositeFrameV1 {
        CompositeFrameV1::new(
            CompositeFrameKindV1::Command,
            database_id(),
            Some(CommitSequence::first()),
            CommitSequence::new(2),
            Some(AdministrationSequence::first()),
            AdministrationSequence::new(2),
            1,
            512,
            [5; 32],
            [6; 32],
            mutations,
        )
        .expect("frame")
    }

    pub(super) fn second_frame(mutations: Vec<CompositeMutationV1>) -> CompositeFrameV1 {
        CompositeFrameV1::new(
            CompositeFrameKindV1::Command,
            database_id(),
            CommitSequence::new(2),
            CommitSequence::new(3),
            AdministrationSequence::new(2),
            AdministrationSequence::new(3),
            1,
            384,
            [6; 32],
            [7; 32],
            mutations,
        )
        .expect("second frame")
    }

    #[test]
    fn composite_bounds_keep_frames_small_and_give_checkpoints_half_full_headroom() {
        // ADR-0263 Decision 7.
        assert_eq!(MAX_COMPOSITE_OVERLAY_TRANSITIONS, 65_536);
        assert_eq!(MAX_COMPOSITE_SUFFIX_BYTES, 256 * 1024 * 1024);
        assert_eq!(MAX_COMPOSITE_OVERLAY_BYTES, 256 * 1024 * 1024);
        assert_eq!(MAX_COMPOSITE_COMPONENT_BYTES, 16 * 1024 * 1024);
        assert_eq!(MAX_COMPOSITE_OVERLAY_TRANSITIONS / 2, 32_768);
        assert_eq!(MAX_COMPOSITE_SUFFIX_BYTES / 2, 128 * 1024 * 1024);
    }

    #[test]
    fn composite_suffix_accepts_exact_hard_bounds_and_rejects_each_successor() {
        let base = Base::default();
        let exact_frame = CompositeFrameV1::new(
            CompositeFrameKindV1::Command,
            database_id(),
            Some(CommitSequence::first()),
            CommitSequence::new(2),
            Some(AdministrationSequence::first()),
            AdministrationSequence::new(2),
            1,
            1,
            [5; 32],
            [6; 32],
            vec![
                CompositeMutationV1::put(
                    CompositeTableV1::Entities,
                    b"exact".as_slice(),
                    b"value".as_slice(),
                )
                .expect("exact mutation"),
            ],
        )
        .expect("exact frame");

        let mut exact = CompositeOverlayBuilder::new(checkpoint());
        exact.transition_count = MAX_COMPOSITE_OVERLAY_TRANSITIONS - 1;
        exact.encoded_frame_bytes = MAX_COMPOSITE_SUFFIX_BYTES - 1;
        exact
            .apply_frame(&exact_frame, &base)
            .expect("exact hard bounds");
        let exact = exact.freeze();
        assert_eq!(exact.transition_count(), MAX_COMPOSITE_OVERLAY_TRANSITIONS);
        assert_eq!(exact.encoded_frame_bytes(), MAX_COMPOSITE_SUFFIX_BYTES);

        let mut transitions_over = CompositeOverlayBuilder::new(checkpoint());
        transitions_over.transition_count = MAX_COMPOSITE_OVERLAY_TRANSITIONS;
        assert_eq!(
            transitions_over.apply_frame(&exact_frame, &base),
            Err(StorageValueError::IdentityMismatch)
        );

        let mut bytes_over = CompositeOverlayBuilder::new(checkpoint());
        bytes_over.encoded_frame_bytes = MAX_COMPOSITE_SUFFIX_BYTES;
        assert_eq!(
            bytes_over.apply_frame(&exact_frame, &base),
            Err(StorageValueError::IdentityMismatch)
        );
    }

    // req: TXN-041, TXN-042, TXN-043, TXN-044, PERF-008
    #[test]
    fn rebase_retains_only_exact_post_checkpoint_lineage() {
        let mut old_base = Base::default();
        old_base.insert(CompositeTableV1::Entities, b"ticket", b"open");
        let mut covered_builder = CompositeOverlayBuilder::new(checkpoint());
        covered_builder
            .apply_frame(
                &frame(vec![
                    CompositeMutationV1::replace(
                        CompositeTableV1::Entities,
                        b"ticket".as_slice(),
                        b"open",
                        b"assigned".as_slice(),
                    )
                    .expect("replace"),
                    CompositeMutationV1::put(
                        CompositeTableV1::Entities,
                        b"comment".as_slice(),
                        b"first".as_slice(),
                    )
                    .expect("put"),
                ]),
                &old_base,
            )
            .expect("covered frame");
        let covered = covered_builder.freeze();

        let mut current_builder = CompositeOverlayBuilder::from_published(&covered);
        current_builder
            .apply_frame(
                &second_frame(vec![
                    CompositeMutationV1::replace(
                        CompositeTableV1::Entities,
                        b"ticket".as_slice(),
                        b"assigned",
                        b"closed".as_slice(),
                    )
                    .expect("replace"),
                ]),
                &old_base,
            )
            .expect("newer frame");
        let current = current_builder.freeze();
        let new_checkpoint = CompositeCheckpointV1::new(
            database_id(),
            1,
            SchemaHash::from_bytes([3; 32]),
            CommitSequence::new(2),
            AdministrationSequence::new(2),
            [6; 32],
        )
        .expect("materialized checkpoint");
        let rebased = current
            .rebase_after(&covered, new_checkpoint)
            .expect("exact rebase");

        let mut new_base = Base::default();
        new_base.insert(CompositeTableV1::Entities, b"ticket", b"assigned");
        new_base.insert(CompositeTableV1::Entities, b"comment", b"first");
        assert_eq!(rebased.transition_count(), 1);
        assert_eq!(rebased.encoded_frame_bytes(), 384);
        assert_eq!(
            rebased.resolve_point(&new_base, CompositeTableV1::Entities, b"ticket"),
            Ok(Some(b"closed".to_vec()))
        );
        new_base.reset_counts();
        assert_eq!(
            rebased.resolve_point(&new_base, CompositeTableV1::Entities, b"comment"),
            Ok(Some(b"first".to_vec()))
        );
        assert_eq!(
            new_base.reads.get(),
            1,
            "covered-only keys fall through to the new checkpoint"
        );
    }

    #[test]
    fn private_stage_seals_exact_frame_without_revalidating_checkpoint_values() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::Entities, b"ticket", b"open");
        let mutation = CompositeMutationV1::replace(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"open",
            b"closed".as_slice(),
        )
        .expect("replace");
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut stage = CompositeMutationStage::new(&predecessor);
        stage
            .apply(mutation.clone(), &base)
            .expect("stage mutation");
        assert_eq!(base.reads.get(), 1);
        assert_eq!(base.validations.get(), 1);

        base.reset_counts();
        let successor = stage
            .seal_frame(&frame(vec![mutation]))
            .expect("seal frame");
        assert_eq!(
            base.reads.get(),
            0,
            "seal must not re-read checkpoint state"
        );
        assert_eq!(
            base.validations.get(),
            0,
            "seal must not repeat entry validation"
        );
        assert_eq!(successor.transition_count(), 1);
        assert_eq!(
            successor.resolve_point(&base, CompositeTableV1::Entities, b"ticket"),
            Ok(Some(b"closed".to_vec()))
        );
    }

    /// Every overlay entry's charge, recomputed independently of the stage.
    fn recomputed_charge(stage: &CompositeMutationStage) -> usize {
        stage
            .tables
            .iter()
            .flat_map(|table| table.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded))
            .map(|(key, value)| entry_charge(key, value).expect("charge"))
            .sum()
    }

    fn overlay_rows(stage: &CompositeMutationStage) -> Vec<(usize, Vec<u8>, Option<Vec<u8>>)> {
        stage
            .tables
            .iter()
            .enumerate()
            .flat_map(|(index, table)| {
                table
                    .range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
                    .map(move |(key, value)| {
                        (index, key.to_vec(), value.as_bytes().map(<[u8]>::to_vec))
                    })
            })
            .collect()
    }

    // req: STO-012
    #[test]
    fn single_descent_staging_charges_exactly_the_overlay_it_leaves() {
        let mut base = Base::default();
        for key in 0..8_u8 {
            base.insert(CompositeTableV1::Entities, &[b'k', key], &[key; 3]);
        }
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut stage = CompositeMutationStage::new(&predecessor);
        // Deterministic mixed history: inserts, growing and shrinking
        // replacements, deletes, and reinserts after delete across 16 keys.
        let mut current: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        for step in 0..600_u32 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let key = vec![b'k', u8::try_from(state % 16).unwrap()];
            let observed = current.get(&key).cloned().unwrap_or_else(|| {
                base.rows
                    .get(&(CompositeTableV1::Entities, key.clone()))
                    .cloned()
            });
            let value =
                vec![u8::try_from(step % 251).unwrap(); 1 + usize::try_from(state % 97).unwrap()];
            let mutation = match (&observed, state % 3) {
                (Some(before), 0) => CompositeMutationV1::delete_matching(
                    CompositeTableV1::Entities,
                    key.as_slice(),
                    before,
                ),
                (Some(before), _) => CompositeMutationV1::replace(
                    CompositeTableV1::Entities,
                    key.as_slice(),
                    before,
                    value.clone(),
                ),
                (None, _) => CompositeMutationV1::put(
                    CompositeTableV1::Entities,
                    key.as_slice(),
                    value.clone(),
                ),
            }
            .expect("mutation");
            let deleted = observed.is_some() && state.is_multiple_of(3);
            stage.apply(mutation, &base).expect("stage");
            current.insert(key, (!deleted).then_some(value));
            assert_eq!(
                stage.charged_bytes,
                recomputed_charge(&stage),
                "step {step}"
            );
        }
        for (key, value) in &current {
            assert_eq!(
                stage.resolve_point(&base, CompositeTableV1::Entities, key),
                Ok(value.clone())
            );
        }
    }

    /// A batch of derived puts leaves exactly the overlay, charge, lineage
    /// and derived keys that the same puts staged row by row leave, including
    /// over a derived tombstone; a batch with a key the stage already holds,
    /// or a key repeated, refuses with nothing staged (ADR-0420 decision 3).
    // req: STO-012
    #[test]
    fn a_batch_of_derived_puts_stages_exactly_what_its_rows_stage_one_by_one() {
        let base = Base::default();
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut single = CompositeMutationStage::new(&predecessor);
        let mut batch = CompositeMutationStage::new(&predecessor);
        let table = CompositeTableV1::OutboxPending;
        // A derived tombstone the next batch puts over.
        for stage in [&mut single, &mut batch] {
            stage
                .stage_derived(
                    CompositeMutationV1::put(table, b"p-3".as_slice(), b"v".as_slice()).unwrap(),
                )
                .unwrap();
            stage
                .stage_derived_delete(
                    CompositeMutationV1::delete_matching(table, b"p-3".as_slice(), b"v").unwrap(),
                    b"v",
                )
                .unwrap();
        }
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = 0_u32;
        for round in 0..40_u32 {
            let mut rows = Vec::new();
            for _ in 0..(1 + round % 9) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let key = format!("k-{:016x}-{next}", state).into_bytes();
                next += 1;
                let value = vec![
                    u8::try_from(round % 251).unwrap();
                    1 + usize::try_from(state % 40).unwrap()
                ];
                rows.push((key, value));
            }
            if round == 7 {
                rows.push((b"p-3".to_vec(), b"again".to_vec()));
            }
            for (key, value) in &rows {
                single
                    .stage_derived(
                        CompositeMutationV1::put(table, key.as_slice(), value.as_slice()).unwrap(),
                    )
                    .unwrap();
            }
            let borrowed = rows
                .iter()
                .map(|(key, value)| (key.as_slice(), value.as_slice()))
                .collect::<Vec<_>>();
            batch.stage_derived_puts(table, &borrowed).unwrap();
            assert_avl_valid(batch.tables[table.index()].root.as_deref(), None, None);
            assert_eq!(overlay_rows(&batch), overlay_rows(&single), "round {round}");
            assert_eq!(batch.charged_bytes, single.charged_bytes, "round {round}");
            assert_eq!(
                batch.charged_bytes,
                recomputed_charge(&batch),
                "round {round}"
            );
            assert_eq!(batch.staged_lineage_bytes, single.staged_lineage_bytes);
            let keys = |stage: &CompositeMutationStage| {
                let mut keys = stage
                    .staged_derived_keys()
                    .iter()
                    .map(|(table, key)| (*table, key.to_vec()))
                    .collect::<Vec<_>>();
                keys.sort();
                keys
            };
            assert_eq!(keys(&batch), keys(&single));
        }
        let before = (
            overlay_rows(&batch),
            batch.charged_bytes,
            batch.staged_lineage_bytes,
            batch.staged_derived_keys().len(),
        );
        let unchanged = |stage: &CompositeMutationStage| {
            (
                overlay_rows(stage),
                stage.charged_bytes,
                stage.staged_lineage_bytes,
                stage.staged_derived_keys().len(),
            )
        };
        // A key the stage already holds, behind a fresh key.
        assert_eq!(
            batch.stage_derived_puts(table, &[(b"z-fresh", b"v"), (b"p-3", b"v")]),
            Err(StorageValueError::IdentityMismatch)
        );
        assert_eq!(unchanged(&batch), before);
        // A key repeated in the batch.
        assert_eq!(
            batch.stage_derived_puts(table, &[(b"z-twice", b"v"), (b"z-twice", b"w")]),
            Err(StorageValueError::IdentityMismatch)
        );
        assert_eq!(unchanged(&batch), before);
        // A table whose rows are not derived.
        assert_eq!(
            batch.stage_derived_puts(CompositeTableV1::Entities, &[(b"e", b"v")]),
            Err(StorageValueError::InvalidShape)
        );
        assert_eq!(unchanged(&batch), before);
        assert_eq!(
            batch.resolve_point(&base, table, b"p-3"),
            Ok(Some(b"again".to_vec()))
        );
    }

    /// The node admission plan is charged its real worst-case memory: the
    /// struct plus the heap capacity of its 528 planned members, no less
    /// than one maximal plan actually holds.
    // req: STO-012
    #[test]
    fn the_overlay_node_plan_charge_is_its_worst_case_memory() {
        use riffdb_types::exact_provider_budget_v1::{
            PhysicalOwnershipFamily, PhysicalOwnershipMember,
        };
        let family = PhysicalOwnershipFamily::new(OVERLAY_FAMILY_CONTROL_BYTES as u64);
        let plan =
            OverlayNodeAdmission::try_new(&family, MAX_OVERLAY_HEIGHT).expect("maximal plan");
        assert_eq!(plan.members.len(), MAX_OVERLAY_NODE_COPIES);
        let held = std::mem::size_of::<OverlayNodeAdmission>()
            + plan.members.capacity() * std::mem::size_of::<PhysicalOwnershipMember>();
        assert!(
            held <= OVERLAY_NODE_PLAN_BYTES,
            "a maximal plan holds {held} bytes, above its {OVERLAY_NODE_PLAN_BYTES}-byte charge"
        );
        assert_eq!(
            OVERLAY_NODE_PLAN_BYTES,
            std::mem::size_of::<OverlayNodeAdmission>()
                + MAX_OVERLAY_NODE_COPIES * std::mem::size_of::<PhysicalOwnershipMember>()
        );
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            OVERLAY_NODE_PLAN_BYTES, 12_704,
            "the bound the comment names"
        );
        assert!(OverlayNodeAdmission::try_new(&family, MAX_OVERLAY_HEIGHT + 1).is_err());
    }

    // req: STO-012
    #[test]
    fn staging_near_the_overlay_bound_is_exact_and_a_refusal_changes_nothing() {
        let base = Base::default();
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut stage = CompositeMutationStage::new(&predecessor);
        let large = vec![7_u8; 1_000];
        stage
            .apply(
                CompositeMutationV1::put(
                    CompositeTableV1::Entities,
                    b"row".as_slice(),
                    large.clone(),
                )
                .expect("put"),
                &base,
            )
            .expect("seed");
        let entry = stage.charged_bytes;
        // Leave room for a replacement only once the prior entry is released,
        // so the conservative single-descent bound refuses and the exact
        // path must decide.
        let lineage = stage.predecessor_lineage_bytes
            + stage.staged_lineage_bytes
            + lineage_key_charge(b"row").expect("lineage");
        stage.charged_bytes = MAX_COMPOSITE_OVERLAY_BYTES - lineage - OVERLAY_NODE_PLAN_BYTES - 100;
        let headroom_charge = stage.charged_bytes;
        let smaller = vec![8_u8; 900];
        stage
            .apply(
                CompositeMutationV1::replace(
                    CompositeTableV1::Entities,
                    b"row".as_slice(),
                    &large,
                    smaller.clone(),
                )
                .expect("replace"),
                &base,
            )
            .expect("exact path admits a shrinking replacement");
        assert_eq!(stage.charged_bytes, headroom_charge - entry + (entry - 100));

        let rows = overlay_rows(&stage);
        let charged = stage.charged_bytes;
        let staged = stage.mutation_count();
        assert_eq!(
            stage.apply(
                CompositeMutationV1::put(
                    CompositeTableV1::Entities,
                    b"new".as_slice(),
                    vec![1; 200]
                )
                .expect("put"),
                &base,
            ),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(overlay_rows(&stage), rows);
        assert_eq!(stage.charged_bytes, charged);
        assert_eq!(stage.mutation_count(), staged);
    }

    #[test]
    fn a_freshly_inserted_row_takes_a_smaller_representation_and_the_frame_keeps_its_value() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::Entities, b"ticket", b"open");
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut stage = CompositeMutationStage::new(&predecessor);
        let segment = vec![0x5e; 4096];
        let insert = CompositeMutationV1::put(
            CompositeTableV1::Commits,
            b"segment".as_slice(),
            segment.clone(),
        )
        .expect("put");
        let replace = CompositeMutationV1::replace(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"open",
            b"closed".as_slice(),
        )
        .expect("replace");
        stage.apply(insert, &base).expect("stage insert");
        stage.apply(replace, &base).expect("stage replace");
        let charged = stage.charged_bytes;

        assert_eq!(
            stage.represent_staged(1, b"stub"),
            Ok(false),
            "not an insert"
        );
        assert_eq!(stage.represent_staged(0, b"stub"), Ok(true));
        assert_eq!(stage.charged_bytes, charged - segment.len() + b"stub".len());
        assert_eq!(
            stage.represent_staged(0, b"again"),
            Ok(false),
            "value changed"
        );
        assert_eq!(
            stage.represent_staged(2, b"stub"),
            Err(StorageValueError::IdentityMismatch)
        );
        assert_eq!(
            stage.staged_mutations()[0].value(),
            Some(segment.as_slice())
        );
        assert_eq!(
            stage.resolve_point(&base, CompositeTableV1::Commits, b"segment"),
            Ok(Some(b"stub".to_vec()))
        );
    }

    #[test]
    fn observed_current_is_consumed_once_and_still_checks_before_image() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::Entities, b"ticket", b"open");
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mutation = CompositeMutationV1::replace(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"open",
            b"closed".as_slice(),
        )
        .expect("replace");
        let mut stage = CompositeMutationStage::new(&predecessor);
        stage
            .apply_with_observed_current(mutation, Some(b"open"), &base)
            .expect("exact observation applies");
        assert_eq!(base.reads.get(), 0, "the exact observation is not reread");
        assert_eq!(base.validations.get(), 1, "new bytes remain validated");

        let mutation = CompositeMutationV1::replace(
            CompositeTableV1::Entities,
            b"other".as_slice(),
            b"expected",
            b"next".as_slice(),
        )
        .expect("replace");
        assert_eq!(
            CompositeMutationStage::new(&predecessor).apply_with_observed_current(
                mutation,
                Some(b"different"),
                &base,
            ),
            Err(StorageValueError::IdentityMismatch)
        );
    }

    #[test]
    fn proven_current_is_consumed_without_lookup_or_duplicate_value_validation() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::Entities, b"ticket", b"open");
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mutation = CompositeMutationV1::replace(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"open",
            b"closed".as_slice(),
        )
        .expect("replace");
        let mut stage = CompositeMutationStage::new(&predecessor);
        stage
            .apply_with_proven_current(mutation, Some(b"open"))
            .expect("exact proven observation applies");
        assert_eq!(base.reads.get(), 0, "proven bytes are not reread");
        assert_eq!(
            base.validations.get(),
            0,
            "typed canonical output is not revalidated"
        );

        let mutation = CompositeMutationV1::replace(
            CompositeTableV1::Entities,
            b"other".as_slice(),
            b"expected",
            b"next".as_slice(),
        )
        .expect("replace");
        assert_eq!(
            CompositeMutationStage::new(&predecessor)
                .apply_with_proven_current(mutation, Some(b"different")),
            Err(StorageValueError::IdentityMismatch),
            "pay-once must not weaken exact before-image checking"
        );
    }

    #[test]
    fn live_encoded_seal_is_identical_to_the_independently_decoded_frame_path() {
        let base = Base::default();
        let mutation = CompositeMutationV1::put(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"open".as_slice(),
        )
        .expect("put");
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut decoded_stage = CompositeMutationStage::new(&predecessor);
        decoded_stage
            .apply(mutation.clone(), &base)
            .expect("decoded stage mutation");
        let mut live_stage = CompositeMutationStage::new(&predecessor);
        live_stage
            .apply(mutation.clone(), &base)
            .expect("live stage mutation");

        let decoded = decoded_stage
            .seal_frame(&frame(vec![mutation.clone()]))
            .expect("decoded seal");
        let (live, checkpoint_mutations) = live_stage
            .seal_encoded_frame_with_mutations(
                CompositeFrameKindV1::Command,
                database_id(),
                Some(CommitSequence::first()),
                CommitSequence::new(2),
                Some(AdministrationSequence::first()),
                AdministrationSequence::new(2),
                1,
                512,
                [5; 32],
                [6; 32],
            )
            .expect("live encoded seal");
        assert_eq!(checkpoint_mutations, vec![mutation]);
        assert_eq!(live.checkpoint(), decoded.checkpoint());
        assert_eq!(
            live.published_application(),
            decoded.published_application()
        );
        assert_eq!(
            live.published_administration(),
            decoded.published_administration()
        );
        assert_eq!(live.terminal_frame_hash(), decoded.terminal_frame_hash());
        assert_eq!(live.transition_count(), decoded.transition_count());
        assert_eq!(live.encoded_frame_bytes(), decoded.encoded_frame_bytes());
        assert_eq!(live.charged_bytes(), decoded.charged_bytes());
        assert_eq!(live.lineage_bytes, decoded.lineage_bytes);
        assert_eq!(
            live.resolve_point(&base, CompositeTableV1::Entities, b"ticket"),
            decoded.resolve_point(&base, CompositeTableV1::Entities, b"ticket")
        );
    }

    #[test]
    fn private_stage_rejects_a_frame_that_differs_from_validated_mutations() {
        let base = Base::default();
        let staged = CompositeMutationV1::put(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"open".as_slice(),
        )
        .expect("staged mutation");
        let changed = CompositeMutationV1::put(
            CompositeTableV1::Entities,
            b"ticket".as_slice(),
            b"closed".as_slice(),
        )
        .expect("changed mutation");
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut stage = CompositeMutationStage::new(&predecessor);
        stage.apply(staged, &base).expect("stage mutation");

        assert!(matches!(
            stage.seal_frame(&frame(vec![changed])),
            Err(StorageValueError::IdentityMismatch)
        ));
    }

    // req: OQ-040
    #[test]
    fn point_reads_distinguish_value_tombstone_and_checkpoint_fallback() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::Entities, b"kept", b"old-kept");
        base.insert(CompositeTableV1::Entities, b"deleted", b"old-deleted");
        let mutations = vec![
            CompositeMutationV1::replace(
                CompositeTableV1::Entities,
                b"kept".as_slice(),
                b"old-kept",
                b"new-kept".as_slice(),
            )
            .expect("replace"),
            CompositeMutationV1::delete_matching(
                CompositeTableV1::Entities,
                b"deleted".as_slice(),
                b"old-deleted",
            )
            .expect("delete"),
            CompositeMutationV1::put(
                CompositeTableV1::Entities,
                b"created".as_slice(),
                b"new-created".as_slice(),
            )
            .expect("put"),
        ];
        let mut builder = CompositeOverlayBuilder::new(checkpoint());
        builder
            .apply_frame(&frame(mutations), &base)
            .expect("apply");
        let view = builder.freeze();
        assert_eq!(
            view.borrowed_provider_point_v1(CompositeTableV1::Entities, b"kept"),
            BorrowedOverlayPointV1::Value(b"new-kept")
        );
        assert_eq!(
            view.borrowed_provider_point_v1(CompositeTableV1::Entities, b"deleted"),
            BorrowedOverlayPointV1::Tombstone
        );
        assert_eq!(
            view.borrowed_provider_point_v1(CompositeTableV1::Entities, b"missing"),
            BorrowedOverlayPointV1::Checkpoint
        );
        assert_eq!(
            view.borrowed_provider_next_v1(CompositeTableV1::Entities, b"created", None, b"z"),
            Some((b"created".as_slice(), Some(b"new-created".as_slice())))
        );

        assert_eq!(
            view.resolve_point(&base, CompositeTableV1::Entities, b"kept"),
            Ok(Some(b"new-kept".to_vec()))
        );
        assert_eq!(
            view.resolve_point(&base, CompositeTableV1::Entities, b"deleted"),
            Ok(None)
        );
        assert_eq!(
            view.resolve_point(&base, CompositeTableV1::Entities, b"created"),
            Ok(Some(b"new-created".to_vec()))
        );
        assert_eq!(
            view.resolve_point(&base, CompositeTableV1::Entities, b"missing"),
            Ok(None)
        );
    }

    #[test]
    fn frame_application_is_atomic_on_prior_hash_failure() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::Entities, b"a", b"one");
        let mutations = vec![
            CompositeMutationV1::replace(
                CompositeTableV1::Entities,
                b"a".as_slice(),
                b"wrong",
                b"two".as_slice(),
            )
            .expect("replace"),
        ];
        let mut builder = CompositeOverlayBuilder::new(checkpoint());
        assert_eq!(
            builder.apply_frame(&frame(mutations), &base),
            Err(StorageValueError::IdentityMismatch)
        );
        let view = builder.freeze();
        assert_eq!(view.transition_count(), 0);
        assert_eq!(
            view.lookup(CompositeTableV1::Entities, b"a"),
            OverlayLookup::Unchanged
        );
    }

    #[test]
    fn frames_must_be_gap_free_and_hash_chained() {
        let base = Base::default();
        let mut builder = CompositeOverlayBuilder::new(checkpoint());
        let wrong = CompositeFrameV1::new(
            CompositeFrameKindV1::Command,
            database_id(),
            CommitSequence::new(2),
            CommitSequence::new(3),
            AdministrationSequence::new(2),
            AdministrationSequence::new(3),
            1,
            128,
            [9; 32],
            [10; 32],
            vec![
                CompositeMutationV1::put(
                    CompositeTableV1::Entities,
                    b"a".as_slice(),
                    b"one".as_slice(),
                )
                .expect("put"),
            ],
        )
        .expect("frame shape");
        assert_eq!(
            builder.apply_frame(&wrong, &base),
            Err(StorageValueError::IdentityMismatch)
        );
    }

    #[test]
    fn bounded_merge_replaces_deletes_and_inserts_canonically() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::SecondaryIndexes, b"b", b"base-b");
        base.insert(CompositeTableV1::SecondaryIndexes, b"d", b"base-d");
        base.insert(CompositeTableV1::SecondaryIndexes, b"f", b"base-f");
        let mutations = vec![
            CompositeMutationV1::put(
                CompositeTableV1::SecondaryIndexes,
                b"a".as_slice(),
                b"new-a".as_slice(),
            )
            .expect("put"),
            CompositeMutationV1::replace(
                CompositeTableV1::SecondaryIndexes,
                b"d".as_slice(),
                b"base-d",
                b"new-d".as_slice(),
            )
            .expect("replace"),
            CompositeMutationV1::delete_matching(
                CompositeTableV1::SecondaryIndexes,
                b"f".as_slice(),
                b"base-f",
            )
            .expect("delete"),
        ];
        let mut builder = CompositeOverlayBuilder::new(checkpoint());
        builder
            .apply_frame(&frame(mutations), &base)
            .expect("apply");
        let view = builder.freeze();
        let base_rows = [
            Ok((
                b"b".to_vec().into_boxed_slice(),
                b"base-b".to_vec().into_boxed_slice(),
            )),
            Ok((
                b"d".to_vec().into_boxed_slice(),
                b"base-d".to_vec().into_boxed_slice(),
            )),
            Ok((
                b"f".to_vec().into_boxed_slice(),
                b"base-f".to_vec().into_boxed_slice(),
            )),
        ];
        let page = view
            .merge_bounded(
                CompositeTableV1::SecondaryIndexes,
                base_rows,
                b"a",
                Some(b"z"),
                10,
                10,
            )
            .expect("merge");
        let rows: Vec<(&[u8], &[u8])> = page
            .rows()
            .iter()
            .map(|(key, value)| (key.as_ref(), value.as_ref()))
            .collect();
        assert_eq!(
            rows,
            vec![
                (b"a".as_slice(), b"new-a".as_slice()),
                (b"b".as_slice(), b"base-b".as_slice()),
                (b"d".as_slice(), b"new-d".as_slice()),
            ]
        );
    }

    #[test]
    fn reverse_bounded_merge_replaces_deletes_and_inserts_canonically() {
        let mut base = Base::default();
        base.insert(CompositeTableV1::SecondaryIndexes, b"b", b"base-b");
        base.insert(CompositeTableV1::SecondaryIndexes, b"d", b"base-d");
        base.insert(CompositeTableV1::SecondaryIndexes, b"f", b"base-f");
        let mutations = vec![
            CompositeMutationV1::put(
                CompositeTableV1::SecondaryIndexes,
                b"z".as_slice(),
                b"new-z".as_slice(),
            )
            .expect("put"),
            CompositeMutationV1::replace(
                CompositeTableV1::SecondaryIndexes,
                b"d".as_slice(),
                b"base-d",
                b"new-d".as_slice(),
            )
            .expect("replace"),
            CompositeMutationV1::delete_matching(
                CompositeTableV1::SecondaryIndexes,
                b"b".as_slice(),
                b"base-b",
            )
            .expect("delete"),
        ];
        let mut builder = CompositeOverlayBuilder::new(checkpoint());
        builder
            .apply_frame(&frame(mutations), &base)
            .expect("apply");
        let view = builder.freeze();
        let base_rows = [
            Ok((
                b"f".to_vec().into_boxed_slice(),
                b"base-f".to_vec().into_boxed_slice(),
            )),
            Ok((
                b"d".to_vec().into_boxed_slice(),
                b"base-d".to_vec().into_boxed_slice(),
            )),
            Ok((
                b"b".to_vec().into_boxed_slice(),
                b"base-b".to_vec().into_boxed_slice(),
            )),
        ];
        let page = view
            .merge_bounded_reverse(
                CompositeTableV1::SecondaryIndexes,
                base_rows,
                b"a",
                None,
                10,
                10,
            )
            .expect("merge");
        let rows: Vec<(&[u8], &[u8])> = page
            .rows()
            .iter()
            .map(|(key, value)| (key.as_ref(), value.as_ref()))
            .collect();
        assert_eq!(
            rows,
            vec![
                (b"z".as_slice(), b"new-z".as_slice()),
                (b"f".as_slice(), b"base-f".as_slice()),
                (b"d".as_slice(), b"new-d".as_slice()),
            ]
        );
    }

    #[test]
    fn bounded_merge_rejects_noncanonical_base_and_work_exhaustion() {
        let view = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let unsorted = [
            Ok((
                b"b".to_vec().into_boxed_slice(),
                b"one".to_vec().into_boxed_slice(),
            )),
            Ok((
                b"a".to_vec().into_boxed_slice(),
                b"two".to_vec().into_boxed_slice(),
            )),
        ];
        assert_eq!(
            view.merge_bounded(CompositeTableV1::Entities, unsorted, b"a", Some(b"z"), 2, 2,),
            Err(StorageValueError::NonCanonicalOrder)
        );

        let base = [
            Ok((
                b"a".to_vec().into_boxed_slice(),
                b"one".to_vec().into_boxed_slice(),
            )),
            Ok((
                b"b".to_vec().into_boxed_slice(),
                b"two".to_vec().into_boxed_slice(),
            )),
        ];
        assert_eq!(
            view.merge_bounded(CompositeTableV1::Entities, base, b"a", Some(b"z"), 2, 1,),
            Err(StorageValueError::InvalidShape)
        );
    }

    #[test]
    fn private_overlay_updates_reuse_owned_paths_without_changing_snapshots() {
        let family = riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily::new(
            OVERLAY_FAMILY_CONTROL_BYTES as u64,
        );
        let mut stage = PersistentOverlayMap::from_sorted_entries(
            (0_u64..127)
                .map(|key| {
                    (
                        OverlayBytes::try_new(&key.to_be_bytes(), &family).unwrap(),
                        OverlayValue::try_new(&key.to_be_bytes(), &family).unwrap(),
                    )
                })
                .collect(),
            family.clone(),
        )
        .unwrap();
        let predecessor = stage.clone();
        let key = OverlayBytes::try_new(&1_u64.to_be_bytes(), &family).unwrap();
        stage.insert(key.clone(), OverlayValue::Tombstone).unwrap();
        let path = |map: &PersistentOverlayMap| {
            let mut nodes = Vec::new();
            let mut cursor = map.root.as_ref();
            while let Some(node) = cursor {
                nodes.push(std::ptr::from_ref(node.as_ref()));
                cursor = match key.as_ref().cmp(node.key.as_ref()) {
                    std::cmp::Ordering::Less => node.left.as_ref(),
                    std::cmp::Ordering::Greater => node.right.as_ref(),
                    std::cmp::Ordering::Equal => break,
                };
            }
            nodes
        };
        let private_path = path(&stage);
        for value in 0_u64..100 {
            stage
                .insert(
                    key.clone(),
                    OverlayValue::try_new(&value.to_be_bytes(), &family).unwrap(),
                )
                .unwrap();
            assert_eq!(
                path(&stage),
                private_path,
                "private updates must not copy tree nodes"
            );
            assert_eq!(
                predecessor.get(&key).and_then(OverlayValue::as_bytes),
                Some(1_u64.to_be_bytes().as_slice())
            );
        }
        // Unchanged subtrees are still shared with the frozen predecessor.
        assert!(
            stage
                .root
                .as_ref()
                .unwrap()
                .right
                .as_ref()
                .unwrap()
                .same_allocation(predecessor.root.as_ref().unwrap().right.as_ref().unwrap())
        );
    }

    /// A node plan retained across insertions yields the same tree and, once
    /// released, the same family accounting as a fresh plan per insertion:
    /// top-up registers only what the previous insertion consumed, and no
    /// planned member outlives its plan.
    // req: STO-012
    #[test]
    fn a_retained_node_plan_matches_a_plan_per_insertion() {
        use riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily;
        let fresh = PhysicalOwnershipFamily::new(OVERLAY_FAMILY_CONTROL_BYTES as u64);
        let retained = PhysicalOwnershipFamily::new(OVERLAY_FAMILY_CONTROL_BYTES as u64);
        let mut by_insertion = PersistentOverlayMap::default();
        let mut by_plan = PersistentOverlayMap::default();
        let mut plan = None;
        // Inserts and in-place replacements, in an order that rotates.
        let keys = (0_u16..1_500).map(|key| key.wrapping_mul(7_919) % 1_000);
        for (step, key) in keys.enumerate() {
            let bytes = key.to_be_bytes();
            let value = u16::try_from(step).unwrap().to_be_bytes();
            let entry = |family: &PhysicalOwnershipFamily| {
                (
                    OverlayBytes::try_new(&bytes, family).unwrap(),
                    OverlayValue::try_new(&value, family).unwrap(),
                )
            };
            let (key_bytes, value_bytes) = entry(&fresh);
            let expected = by_insertion
                .insert_replacing(key_bytes, value_bytes)
                .unwrap()
                .is_some();
            let (key_bytes, value_bytes) = entry(&retained);
            let admission = staged_node_plan(&mut plan, &retained);
            let replaced = by_plan
                .insert_replacing_with(key_bytes, value_bytes, admission)
                .unwrap()
                .is_some();
            assert_eq!(replaced, expected, "step {step}");
            let planned = plan.as_ref().unwrap().members.len();
            assert!(planned <= MAX_OVERLAY_NODE_COPIES, "step {step}: {planned}");
        }
        assert_eq!(
            by_plan.root.as_ref().unwrap().height,
            by_insertion.root.as_ref().unwrap().height
        );
        for key in 0_u16..1_000 {
            let bytes = key.to_be_bytes();
            let value = |map: &PersistentOverlayMap| {
                map.get(&bytes)
                    .and_then(OverlayValue::as_bytes)
                    .map(<[u8]>::to_vec)
            };
            assert_eq!(value(&by_plan), value(&by_insertion), "key {key}");
        }
        assert!(
            retained.observation().unwrap().uncovered > fresh.observation().unwrap().uncovered,
            "the live plan holds registered members"
        );
        drop(plan);
        let (retained, fresh) = (
            retained.observation().unwrap(),
            fresh.observation().unwrap(),
        );
        assert_eq!(
            (
                retained.enabled,
                retained.cut,
                retained.uncovered,
                retained.covered
            ),
            (fresh.enabled, fresh.cut, fresh.uncovered, fresh.covered),
            "a released plan leaves exactly the accounting of per-insertion plans"
        );
        // `next` counts registrations: the retained plan registers about one
        // member per node an insertion consumes, not a whole plan each time.
        assert!(
            retained.next * 10 < fresh.next,
            "{} registrations against {}",
            retained.next,
            fresh.next
        );
    }

    /// A plan registered against another family is refused before the tree
    /// or either family changes.
    // req: STO-012
    #[test]
    fn a_node_plan_from_another_family_is_refused() {
        use riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily;
        let family = PhysicalOwnershipFamily::new(OVERLAY_FAMILY_CONTROL_BYTES as u64);
        let other = PhysicalOwnershipFamily::new(OVERLAY_FAMILY_CONTROL_BYTES as u64);
        let mut map = PersistentOverlayMap::default();
        let mut plan = None;
        let foreign = staged_node_plan(&mut plan, &other);
        let before = other.observation().unwrap();
        assert_eq!(
            map.insert_replacing_with(
                OverlayBytes::try_new(b"key", &family).unwrap(),
                OverlayValue::Tombstone,
                foreign,
            )
            .map(|_| ()),
            Err(StorageValueError::IdentityMismatch)
        );
        assert!(map.root.is_none());
        assert!(foreign.members.is_empty());
        assert_eq!(other.observation().unwrap(), before);
        // The stage's plan follows the key's family instead.
        assert!(
            staged_node_plan(&mut plan, &family)
                .family
                .same_family(&family)
        );
    }

    #[test]
    fn persistent_overlay_map_stays_balanced_for_ordered_keys() {
        for descending in [false, true] {
            let family = riffdb_types::exact_provider_budget_v1::PhysicalOwnershipFamily::new(
                OVERLAY_FAMILY_CONTROL_BYTES as u64,
            );
            let mut map = PersistentOverlayMap::default();
            let keys: Vec<u16> = if descending {
                (0..4_096).rev().collect()
            } else {
                (0..4_096).collect()
            };
            for key in keys {
                map.insert(
                    OverlayBytes::try_new(&key.to_be_bytes(), &family).unwrap(),
                    OverlayValue::try_new(&key.to_be_bytes(), &family).unwrap(),
                )
                .unwrap();
            }
            let root = map.root.as_ref().expect("nonempty map");
            assert!(root.height <= 14, "AVL height was {}", root.height);
            for key in [0_u16, 1, 2_047, 4_095] {
                assert_eq!(
                    map.get(&key.to_be_bytes()).and_then(OverlayValue::as_bytes),
                    Some(key.to_be_bytes().as_slice())
                );
            }
            let rows: Vec<u16> = map
                .range(
                    Included(&1_000_u16.to_be_bytes()),
                    Excluded(&1_100_u16.to_be_bytes()),
                )
                .map(|(key, _)| u16::from_be_bytes([key[0], key[1]]))
                .collect();
            assert_eq!(rows, (1_000..1_100).collect::<Vec<_>>());
        }
    }

    fn assert_avl_valid<'a>(
        node: Option<&'a OverlayNode>,
        lower: Option<&'a [u8]>,
        upper: Option<&'a [u8]>,
    ) -> u16 {
        let Some(node) = node else {
            return 0;
        };
        let key = node.key.as_ref();
        if let Some(lower) = lower {
            assert!(lower < key, "AVL key order violated on lower bound");
        }
        if let Some(upper) = upper {
            assert!(key < upper, "AVL key order violated on upper bound");
        }
        let hl = assert_avl_valid(node.left.as_deref(), lower, Some(key));
        let hr = assert_avl_valid(node.right.as_deref(), Some(key), upper);
        assert!(
            hl.abs_diff(hr) <= 1,
            "AVL balance violated: left={hl} right={hr}"
        );
        let expected_height = hl.max(hr) + 1;
        assert_eq!(node.height, expected_height, "AVL stored height mismatch");
        expected_height
    }

    #[test]
    fn batch_derived_puts_preserve_avl_invariants_under_skewed_and_interleaved_loads() {
        let predecessor = CompositeOverlayBuilder::new(checkpoint()).freeze();
        let mut stage = CompositeMutationStage::new(&predecessor);
        let table = CompositeTableV1::CommandLocators;
        // 1. Ascending skewed batches (exercises join_overlay_right).
        for batch_idx in 0_u16..30 {
            let owned = (0_u16..16)
                .map(|i| {
                    let k = (batch_idx * 100 + i).to_be_bytes();
                    (k, [7_u8; 15])
                })
                .collect::<Vec<_>>();
            let refs = owned
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect::<Vec<_>>();
            stage.stage_derived_puts(table, &refs).unwrap();
            assert_avl_valid(stage.tables[table.index()].root.as_deref(), None, None);
        }
        // 2. Descending skewed batches before existing keys (exercises join_overlay_left).
        let mut desc_stage = CompositeMutationStage::new(&predecessor);
        for batch_idx in (1_u16..=30).rev() {
            let owned = (0_u16..16)
                .map(|i| {
                    let k = (batch_idx * 100 + i).to_be_bytes();
                    (k, [9_u8; 15])
                })
                .collect::<Vec<_>>();
            let refs = owned
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect::<Vec<_>>();
            desc_stage.stage_derived_puts(table, &refs).unwrap();
            assert_avl_valid(desc_stage.tables[table.index()].root.as_deref(), None, None);
        }
        assert_eq!(overlay_rows(&stage).len(), 30 * 16);
        assert_eq!(overlay_rows(&desc_stage).len(), 30 * 16);
    }
}
