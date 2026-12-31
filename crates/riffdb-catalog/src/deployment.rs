//! Pure catalog activation preparation for coordinator-owned persistence.

use std::fmt;

use riffdb_contract_ir::{
    CompatibilityClass, ContractBundle, ContractCandidateV1, compare_successor,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AuditPrincipalV1, CatalogActivationIntentV1, CatalogRepository,
};
use riffdb_types::{ApprovalId, ContractVersion, RequestId, Timestamp};

use crate::lineage::LineageMaterializationProof;
use crate::{ActiveCatalogSnapshot, CatalogError, CatalogErrorKind, ValidatedContractBundle};

/// Whether preparation represents a new pointer or an exact idempotent replay.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CatalogActivationMode {
    /// Candidate is not currently active and requires a durable CAS.
    NewActivation,
    /// The exact immutable pointer is already active; storage resolves its sequence.
    ExactReplay,
}

/// Catalog-checked input to the coordinator-owned administrative transition.
#[derive(Clone)]
pub struct PreparedCatalogActivation {
    expected_active_version: Option<ContractVersion>,
    bundle: ValidatedContractBundle,
    mode: CatalogActivationMode,
    projected_lineage_proof: riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
    preserves_serving_floor: bool,
    retire_serving_versions_before: Option<ContractVersion>,
}

impl PreparedCatalogActivation {
    /// Caller-supplied expected active version, including expected absence.
    #[must_use]
    pub const fn expected_active_version(&self) -> Option<ContractVersion> {
        self.expected_active_version
    }

    /// Fully revalidated immutable candidate.
    #[must_use]
    pub const fn bundle(&self) -> &ValidatedContractBundle {
        &self.bundle
    }

    /// Whether this is a new activation or an exact replay.
    #[must_use]
    pub const fn mode(&self) -> CatalogActivationMode {
        self.mode
    }

    /// Attaches an explicit operator-requested floor retirement version (`retire-before`).
    #[must_use]
    pub const fn with_retire_serving_versions_before(
        mut self,
        floor_version: Option<ContractVersion>,
    ) -> Self {
        self.retire_serving_versions_before = floor_version;
        self
    }

    /// Lowers checked semantics plus coordinator-supplied operational metadata.
    ///
    /// This creates no mutation authority. Only `riffdb-commit` may submit the
    /// resulting typed intent through the coordinator-only storage authority.
    pub fn into_storage_intent(
        self,
        request_id: RequestId,
        principal: AuditPrincipalV1,
        timestamp: Timestamp,
        approval_id: Option<ApprovalId>,
    ) -> Result<CatalogActivationIntentV1, CatalogError> {
        Ok(CatalogActivationIntentV1::new(
            self.expected_active_version,
            self.bundle.to_stored()?,
            request_id,
            principal,
            timestamp,
            approval_id,
        )
        .with_serving_floor_policy(
            self.preserves_serving_floor,
            self.retire_serving_versions_before,
        ))
    }
}

impl fmt::Debug for PreparedCatalogActivation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedCatalogActivation")
            .field("expected_active_version", &self.expected_active_version)
            .field("bundle", &self.bundle)
            .field("mode", &self.mode)
            .field("projected_lineage_proof", &"[CHECKED]")
            .field(
                "projected_lineage_bundle_count",
                &self.projected_lineage_proof.bundle_count(),
            )
            .finish()
    }
}

/// Closed pure preparation result before the coordinator opens a transaction.
#[derive(Clone, Debug)]
pub enum CatalogPreparationResult {
    /// Candidate is valid and may be submitted through the coordinator.
    Prepared(PreparedCatalogActivation),
    /// The observed active version/absence differed from the requested CAS.
    ExpectedActiveVersionMismatch {
        /// Observed active application version, or absence before first deployment.
        actual: Option<ContractVersion>,
    },
}

/// Revalidates one compiler bundle and prepares a typed expected-version operation.
///
/// The exact already-active pointer takes precedence over a stale expected version,
/// matching the durable repository's retry semantics. Every new successor report
/// is recomputed from parent and candidate; the stored report is never trusted as
/// an activation verdict.
pub fn prepare_catalog_activation(
    candidate: ContractBundle,
    expected_active_version: Option<ContractVersion>,
    active: Option<&ActiveCatalogSnapshot>,
) -> Result<CatalogPreparationResult, CatalogError> {
    let candidate = ValidatedContractBundle::from_compiler_bundle(candidate)?;
    let requested = ActiveCatalogPointerV1::new(
        candidate.lineage().clone(),
        candidate.contract_version(),
        candidate.bundle_hash(),
    );

    if let Some(active) = active {
        if active.pointer() == &requested {
            return Ok(CatalogPreparationResult::Prepared(
                PreparedCatalogActivation {
                    expected_active_version,
                    bundle: candidate,
                    mode: CatalogActivationMode::ExactReplay,
                    projected_lineage_proof: (active.lineage_proof()).clone(),
                    preserves_serving_floor: true,
                    retire_serving_versions_before: None,
                },
            ));
        }
        if active.pointer().lineage() == requested.lineage()
            && active.pointer().contract_version() == requested.contract_version()
        {
            return Err(CatalogError::new(CatalogErrorKind::BundleIdentityConflict));
        }
    }

    let actual = active.map(|snapshot| snapshot.pointer().contract_version());
    if actual != expected_active_version {
        return Ok(CatalogPreparationResult::ExpectedActiveVersionMismatch { actual });
    }

    validate_activation_compatibility(&candidate, active)?;
    let preserves_serving_floor = active.is_none_or(|active| {
        crate::transition_preserves_serving_floor(active.bundle(), &candidate)
    });
    let projected_lineage_proof = match active {
        Some(active) => active.lineage_proof().extend(candidate.clone())?,
        None => LineageMaterializationProof::from_forward_bundles(vec![candidate.clone()])?,
    };
    Ok(CatalogPreparationResult::Prepared(
        PreparedCatalogActivation {
            expected_active_version,
            bundle: candidate,
            mode: CatalogActivationMode::NewActivation,
            projected_lineage_proof,
            preserves_serving_floor,
            retire_serving_versions_before: None,
        },
    ))
}

pub(crate) fn validate_activation_compatibility(
    candidate: &ValidatedContractBundle,
    active: Option<&ActiveCatalogSnapshot>,
) -> Result<(), CatalogError> {
    let bundle = candidate.bundle();
    let Some(active) = active else {
        if bundle.parent().is_some()
            || bundle.compatibility().overall() != CompatibilityClass::Compatible
            || !bundle.compatibility().entries().is_empty()
        {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        }
        return Ok(());
    };

    let parent_reference = bundle
        .parent()
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
    if bundle.lineage() != active.bundle().lineage()
        || parent_reference.contract_version() != active.bundle().contract_version()
        || parent_reference.bundle_hash() != active.bundle().bundle_hash()
    {
        return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
    }

    validate_successor_compatibility(candidate, active.bundle())
}

pub(crate) fn validate_successor_compatibility(
    candidate: &ValidatedContractBundle,
    parent: &ValidatedContractBundle,
) -> Result<(), CatalogError> {
    validate_successor_compatibility_with_mode(candidate, parent, false)
}

/// Re-validates a stored forward edge during `load_active`.
///
/// Pre-cutoff stored bundles (`format_version < BUNDLE_FORMAT_VERSION_V27`)
/// did not include `role:` or `row_policy:` entries in their embedded
/// compatibility report. Tolerating only those omitted pre-existing findings
/// on pre-cutoff stored edges preserves startup loadability while post-cutoff
/// V27+ edges and all new deployments remain fail-closed (F-54, Pass-5
/// Decision 3).
pub(crate) fn validate_stored_successor_compatibility(
    candidate: &ValidatedContractBundle,
    parent: &ValidatedContractBundle,
) -> Result<(), CatalogError> {
    let allow_legacy =
        candidate.bundle().format_version() < riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27;
    validate_successor_compatibility_with_mode(candidate, parent, allow_legacy)
}

/// Whether a successor's stored compatibility report names exactly the role
/// and row-policy changes recomputed from its parent and itself, and is
/// written at `BUNDLE_FORMAT_VERSION_V27` or later when there are any.
///
/// Bundle version selection is least-sufficient: V27 is written only for a
/// successor whose report carries a `role:` or `row_policy:` finding. A
/// candidate that changes a role or row policy but hides the finding is
/// therefore below V27, and one that reports a finding the bundles do not
/// support is inconsistent; both are refused. Only these name-keyed findings
/// are compared, because a migration-aware report may legitimately differ
/// from the direct recomputation in its other entries.
pub(crate) fn policy_findings_are_exact(
    candidate: &ValidatedContractBundle,
    parent: &ValidatedContractBundle,
) -> bool {
    let bundle = candidate.bundle();
    let expected =
        riffdb_contract_ir::changed_role_names(parent.bundle().schema(), bundle.schema())
            .into_iter()
            .map(|name| format!("role:{name}"))
            .chain(
                riffdb_contract_ir::changed_row_policy_names(
                    parent.bundle().schema(),
                    parent.bundle().row_policies().policies(),
                    bundle.row_policies().policies(),
                )
                .into_iter()
                .map(|name| format!("row_policy:{name}")),
            )
            .collect::<std::collections::BTreeSet<_>>();
    let stored = bundle
        .compatibility()
        .entries()
        .iter()
        .map(riffdb_contract_ir::CompatibilityEntry::affected_path)
        .filter(|path| path.starts_with("role:") || path.starts_with("row_policy:"))
        .map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>();
    stored == expected
        && (expected.is_empty()
            || bundle.format_version() >= riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27)
}

/// Re-validates a stored migration-authorized edge during `load_active`.
///
/// For a candidate at V27 or later the stored `role:` and `row_policy:`
/// findings must be exactly the recomputed ones. Earlier candidates predate
/// those findings and are authorized by their stored report alone, as they
/// always were; deployment refuses to store a new one that hides a change.
pub(crate) fn validate_stored_migrated_compatibility(
    candidate: &ValidatedContractBundle,
    parent: &ValidatedContractBundle,
) -> Result<(), CatalogError> {
    if candidate.bundle().format_version() < riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27
        || policy_findings_are_exact(candidate, parent)
    {
        Ok(())
    } else {
        Err(CatalogError::new(CatalogErrorKind::IncompatibleContract))
    }
}

/// Requires a post-cutoff migrated edge's retained migration to acknowledge
/// every role and row-policy change between its parent and candidate.
///
/// The difference is recomputed from the two bundles, never read from a
/// report. An edge that changes neither needs no evidence. One that does must
/// name each change in the exact migration bundle its permanent record
/// identifies; a migration that was not retained, does not decode, or is not
/// the one the record names acknowledges nothing, so the edge fails closed.
pub(crate) fn validate_stored_migration_acknowledgements<R: CatalogRepository>(
    repository: &R,
    parent: &ValidatedContractBundle,
    candidate: &ValidatedContractBundle,
    migration: riffdb_types::MigrationBundleHash,
) -> Result<(), CatalogError> {
    validate_retained_migration_acknowledgements(parent, candidate, migration, |migration| {
        Ok(repository.read_contract_migration_bundle(migration)?)
    })
}

/// The acknowledgement check of
/// [`validate_stored_migration_acknowledgements`] over any source of retained
/// migration bundles. `read_retained` is called at most once, and only for an
/// edge that needs evidence.
pub(crate) fn validate_retained_migration_acknowledgements(
    parent: &ValidatedContractBundle,
    candidate: &ValidatedContractBundle,
    migration: riffdb_types::MigrationBundleHash,
    read_retained: impl FnOnce(
        riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, CatalogError>,
) -> Result<(), CatalogError> {
    if candidate.bundle().format_version() < riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27 {
        return Ok(());
    }
    let roles = riffdb_contract_ir::changed_role_names(
        parent.bundle().schema(),
        candidate.bundle().schema(),
    );
    let policies = riffdb_contract_ir::changed_row_policy_names(
        parent.bundle().schema(),
        parent.bundle().row_policies().policies(),
        candidate.bundle().row_policies().policies(),
    );
    if roles.is_empty() && policies.is_empty() {
        return Ok(());
    }
    let unacknowledged = || CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch);
    let bytes = read_retained(migration)?.ok_or_else(unacknowledged)?;
    let retained =
        riffdb_contract_ir::MigrationBundleV1::decode(&bytes).map_err(|_| unacknowledged())?;
    if retained.bundle_hash() != migration
        || retained.parent_bundle_hash() != parent.bundle_hash()
        || retained.candidate_bundle_hash() != candidate.bundle_hash()
    {
        return Err(unacknowledged());
    }
    let mut acknowledged_roles = std::collections::BTreeSet::new();
    let mut acknowledged_policies = std::collections::BTreeSet::new();
    for step in retained.steps() {
        match step.kind() {
            riffdb_contract_ir::MigrationStepKindV1::AcknowledgeRole { name } => {
                acknowledged_roles.insert(name.as_str());
            }
            riffdb_contract_ir::MigrationStepKindV1::AcknowledgeRowPolicy { name } => {
                acknowledged_policies.insert(name.as_str());
            }
            _ => {}
        }
    }
    if roles
        .iter()
        .all(|role| acknowledged_roles.contains(role.as_str()))
        && policies
            .iter()
            .all(|policy| acknowledged_policies.contains(policy.as_str()))
    {
        Ok(())
    } else {
        Err(unacknowledged())
    }
}

fn recompute_successor_compatibility(
    candidate: &ValidatedContractBundle,
    parent: &ValidatedContractBundle,
) -> Result<riffdb_contract_ir::CompatibilityReport, CatalogError> {
    let bundle = candidate.bundle();
    let checked_candidate = ContractCandidateV1::new(
        bundle.schema(),
        bundle.commands(),
        bundle.projections(),
        bundle.mcp_command_names(),
    )
    .map(|candidate| {
        candidate
            .with_workflows(bundle.workflows().workflows())
            .with_row_policies(bundle.row_policies().policies())
            .with_ledger(bundle.ledger())
    })
    .map_err(|error| CatalogError::from_ir(&error))?;
    compare_successor(parent.bundle(), checked_candidate)
        .map_err(|error| CatalogError::from_ir(&error))
}

fn validate_successor_compatibility_with_mode(
    candidate: &ValidatedContractBundle,
    parent: &ValidatedContractBundle,
    allow_legacy_role_or_row_policy_omission: bool,
) -> Result<(), CatalogError> {
    let bundle = candidate.bundle();
    let recomputed = recompute_successor_compatibility(candidate, parent)?;
    if &recomputed == bundle.compatibility()
        && recomputed.overall() != CompatibilityClass::Incompatible
    {
        return Ok(());
    }
    if allow_legacy_role_or_row_policy_omission
        && bundle.compatibility().overall() != CompatibilityClass::Incompatible
    {
        let filtered: Vec<_> = recomputed
            .entries()
            .iter()
            .filter(|entry| {
                !(entry.code() == riffdb_contract_ir::CompatibilityCode::ExistingPlanChange
                    && (entry.affected_path().starts_with("role:")
                        || entry.affected_path().starts_with("row_policy:")))
            })
            .cloned()
            .collect();
        let stored_entries = bundle.compatibility().entries();
        let matches_filtered = if filtered.is_empty() {
            stored_entries.len() == 1
                && stored_entries[0].code()
                    == riffdb_contract_ir::CompatibilityCode::NoSemanticChange
        } else {
            stored_entries == filtered.as_slice()
        };
        if matches_filtered {
            return Ok(());
        }
    }
    Err(CatalogError::new(CatalogErrorKind::IncompatibleContract))
}
