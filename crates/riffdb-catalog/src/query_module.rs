//! Catalog-owned query-module validation and activation preparation.

use std::fmt;
use std::sync::Arc;

use riffdb_query_module::{QueryModule, QueryModuleCandidate, QueryModuleErrorKind};
use riffdb_storage_api::{
    ActiveQueryModulePointerV1, AuditPrincipalV1, QueryModuleActivationIntentV1,
    QueryModuleActiveExpectationV1, StoredQueryModuleV1,
};
use riffdb_types::{ApprovalId, QueryModuleHash, RequestId, Timestamp};

use crate::ValidatedContractBundle;

/// Closed redaction-safe query-module catalog failure.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QueryModuleCatalogError {
    /// Query source or its compiled module is invalid.
    InvalidModule,
    /// Module content is not pinned to the supplied exact contract.
    ContractMismatch,
    /// Canonical bytes and their asserted identity disagree.
    IdentityMismatch,
    /// The module compiler broke one of its own invariants on source it had
    /// already accepted (`RDB-QM011`): a defect, never a caller error.
    CompilerInvariant,
}

impl QueryModuleCatalogError {
    /// Fixed safe diagnostic text.
    #[must_use]
    pub const fn safe_message(self) -> &'static str {
        match self {
            Self::InvalidModule => "query module is invalid",
            Self::ContractMismatch => "query module contract does not match",
            Self::IdentityMismatch => "query module identity does not match",
            Self::CompilerInvariant => "query module compiler invariant failed",
        }
    }
}

impl fmt::Display for QueryModuleCatalogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.safe_message())
    }
}

impl std::error::Error for QueryModuleCatalogError {}

/// An immutable module recompiled at the catalog trust boundary.
#[derive(Clone)]
pub struct ValidatedQueryModule(Arc<QueryModule>);

impl ValidatedQueryModule {
    /// Compiles a source candidate against one exact validated contract.
    pub fn compile(
        candidate: QueryModuleCandidate,
        contract: &ValidatedContractBundle,
    ) -> Result<Self, QueryModuleCatalogError> {
        QueryModule::compile(candidate, contract.bundle())
            .map(Arc::new)
            .map(Self)
            .map_err(map_module_error)
    }

    /// Compiles a source candidate using the complete installed contract lineage
    /// through `contract` when contiguous from version 1, falling back to
    /// single-bundle compilation otherwise.
    pub fn compile_with_lineage(
        candidate: QueryModuleCandidate,
        contract: &ValidatedContractBundle,
        lineage: &[ValidatedContractBundle],
    ) -> Result<Self, QueryModuleCatalogError> {
        if let Some(prefix) = contiguous_lineage_prefix(contract, lineage) {
            QueryModule::compile_with_lineage(candidate, &prefix)
                .map(Arc::new)
                .map(Self)
                .map_err(map_module_error)
        } else {
            Self::compile(candidate, contract)
        }
    }

    /// Recompiles opaque durable bytes and checks every repeated identity.
    pub fn from_stored(
        stored: &StoredQueryModuleV1,
        contract: &ValidatedContractBundle,
    ) -> Result<Self, QueryModuleCatalogError> {
        Self::from_stored_with_lineage(stored, contract, &[])
    }

    /// Recompiles opaque durable bytes using the complete installed contract
    /// lineage through `contract` when contiguous from version 1.
    pub fn from_stored_with_lineage(
        stored: &StoredQueryModuleV1,
        contract: &ValidatedContractBundle,
        lineage: &[ValidatedContractBundle],
    ) -> Result<Self, QueryModuleCatalogError> {
        let module = if let Some(prefix) = contiguous_lineage_prefix(contract, lineage) {
            QueryModule::decode_and_validate_with_lineage(stored.canonical_bytes(), &prefix)
        } else {
            QueryModule::decode_and_validate(stored.canonical_bytes(), contract.bundle())
        }
        .map_err(map_module_error)?;
        if module.name() != stored.module_name()
            || module.version() != stored.module_version()
            || module.identity() != stored.module_hash()
            || module.contract_lineage() != stored.contract_lineage()
            || module.contract_version() != stored.contract_version()
            || module.contract_hash() != stored.contract_bundle_hash()
        {
            return Err(QueryModuleCatalogError::IdentityMismatch);
        }
        Ok(Self(Arc::new(module)))
    }

    /// Complete executable checked module.
    #[must_use]
    pub fn module(&self) -> &QueryModule {
        &self.0
    }

    /// Immutable content identity.
    #[must_use]
    pub fn identity(&self) -> QueryModuleHash {
        self.0.identity()
    }

    /// IR-opaque durable representation.
    pub fn to_stored(&self) -> Result<StoredQueryModuleV1, QueryModuleCatalogError> {
        StoredQueryModuleV1::new(
            self.0.name().clone(),
            self.0.version(),
            self.0.identity(),
            self.0.contract_lineage().clone(),
            self.0.contract_version(),
            self.0.contract_hash(),
            self.0.canonical_bytes().to_vec(),
        )
        .map_err(|_| QueryModuleCatalogError::InvalidModule)
    }
}

impl fmt::Debug for ValidatedQueryModule {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedQueryModule")
            .field("identity", &self.identity())
            .field("module", &"[CHECKED]")
            .finish()
    }
}

/// API-neutral transaction-current active-module expectation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActiveQueryModuleExpectation {
    /// Replace any transaction-current pointer.
    Any,
    /// Require no active module for the exact contract.
    Absent,
    /// Require one exact active module identity.
    Exact(QueryModuleHash),
}

impl ActiveQueryModuleExpectation {
    const fn into_storage(self) -> QueryModuleActiveExpectationV1 {
        match self {
            Self::Any => QueryModuleActiveExpectationV1::Any,
            Self::Absent => QueryModuleActiveExpectationV1::Absent,
            Self::Exact(hash) => QueryModuleActiveExpectationV1::Exact(hash),
        }
    }
}

/// Move-ready catalog preparation for one atomic module activation.
#[derive(Clone, Debug)]
pub struct PreparedQueryModuleActivation {
    module: ValidatedQueryModule,
    expectation: ActiveQueryModuleExpectation,
}

impl PreparedQueryModuleActivation {
    /// Prepares a candidate after comparing the caller's active-pointer CAS.
    #[must_use]
    pub const fn new(
        module: ValidatedQueryModule,
        expectation: ActiveQueryModuleExpectation,
    ) -> Self {
        Self {
            module,
            expectation,
        }
    }

    /// Checked module.
    #[must_use]
    pub const fn module(&self) -> &ValidatedQueryModule {
        &self.module
    }

    /// Transaction-current storage expectation.
    #[must_use]
    pub const fn expectation(&self) -> ActiveQueryModuleExpectation {
        self.expectation
    }

    /// Exact requested post-image.
    #[must_use]
    pub fn requested_active(&self) -> ActiveQueryModulePointerV1 {
        let module = self.module.module();
        ActiveQueryModulePointerV1::new(
            module.name().clone(),
            module.version(),
            module.identity(),
            module.contract_lineage().clone(),
            module.contract_version(),
            module.contract_hash(),
        )
    }

    /// Adds coordinator-owned operational metadata and lowers to storage.
    pub fn into_storage_intent(
        self,
        request_id: RequestId,
        principal: AuditPrincipalV1,
        timestamp: Timestamp,
        approval_id: Option<ApprovalId>,
    ) -> Result<QueryModuleActivationIntentV1, QueryModuleCatalogError> {
        Ok(QueryModuleActivationIntentV1::new(
            self.expectation.into_storage(),
            self.module.to_stored()?,
            request_id,
            principal,
            timestamp,
            approval_id,
        ))
    }
}

fn contiguous_lineage_prefix(
    contract: &ValidatedContractBundle,
    lineage: &[ValidatedContractBundle],
) -> Option<Vec<riffdb_contract_ir::ContractBundle>> {
    if lineage.is_empty() || contract.contract_version().get() <= 1 {
        return None;
    }
    let target_version = contract.contract_version().get();
    let mut prefix = Vec::with_capacity(usize::try_from(target_version).ok()?);
    for (index, member) in lineage.iter().enumerate() {
        let expected_version = u64::try_from(index + 1).ok()?;
        if member.lineage() != contract.lineage()
            || member.contract_version().get() != expected_version
        {
            return None;
        }
        prefix.push(member.bundle().clone());
        if expected_version == target_version {
            return (member.bundle_hash() == contract.bundle_hash()).then_some(prefix);
        }
    }
    None
}

fn map_module_error(error: riffdb_query_module::QueryModuleError) -> QueryModuleCatalogError {
    map_module_error_kind(error.kind())
}

/// Classifies a module compilation failure at the catalog boundary.
///
/// A canonical form that does not reproduce an accepted query is the
/// compiler's own defect (`RDB-QM011`, `internal_invariant`), so it is kept
/// apart from every caller-correctable refusal.
const fn map_module_error_kind(kind: QueryModuleErrorKind) -> QueryModuleCatalogError {
    match kind {
        QueryModuleErrorKind::ContractMismatch => QueryModuleCatalogError::ContractMismatch,
        QueryModuleErrorKind::IdentityMismatch => QueryModuleCatalogError::IdentityMismatch,
        QueryModuleErrorKind::InvalidName
        | QueryModuleErrorKind::LimitExceeded
        | QueryModuleErrorKind::DuplicateQuery
        | QueryModuleErrorKind::QueryNameMismatch
        | QueryModuleErrorKind::InvalidQuery
        | QueryModuleErrorKind::InvalidContract
        | QueryModuleErrorKind::InvalidEncoding
        | QueryModuleErrorKind::UnsupportedVersion => QueryModuleCatalogError::InvalidModule,
        QueryModuleErrorKind::CanonicalFormMismatch => QueryModuleCatalogError::CompilerInvariant,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: RQL-005
    #[test]
    fn a_canonical_form_mismatch_is_a_compiler_invariant_not_an_invalid_module() {
        assert_eq!(
            map_module_error_kind(QueryModuleErrorKind::CanonicalFormMismatch),
            QueryModuleCatalogError::CompilerInvariant
        );
        for kind in [
            QueryModuleErrorKind::InvalidName,
            QueryModuleErrorKind::LimitExceeded,
            QueryModuleErrorKind::DuplicateQuery,
            QueryModuleErrorKind::QueryNameMismatch,
            QueryModuleErrorKind::InvalidQuery,
            QueryModuleErrorKind::InvalidContract,
            QueryModuleErrorKind::InvalidEncoding,
            QueryModuleErrorKind::UnsupportedVersion,
        ] {
            assert_eq!(
                map_module_error_kind(kind),
                QueryModuleCatalogError::InvalidModule,
                "{kind:?}"
            );
        }
        assert_eq!(
            QueryModuleCatalogError::CompilerInvariant.safe_message(),
            "query module compiler invariant failed"
        );
    }
}
