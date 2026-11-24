//! Digest-free current capability reloads for authorization safe points.

use std::{error::Error, fmt};

use riffdb_storage_api::{CapabilityLifecycleV1, CapabilityReader, StoredCapabilityRecordV1};
use riffdb_types::{
    ActorId, ActorKind, Audience, CapabilityGrantV1, CapabilityId, DatabaseId, Environment,
    Timestamp,
};

use crate::{
    AuthenticatedPrincipal, PrincipalFactBindingError, PrincipalFactBindingV1,
    SagaCompensationAuthority, SagaStepAuthority,
};

/// Current irreversible lifecycle activity relevant to policy evaluation.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CurrentCapabilityActivity {
    /// The capability remains eligible for policy evaluation.
    Active,
    /// The capability was irreversibly revoked.
    Revoked,
}

/// One digest-free checked current capability snapshot.
///
/// Construction is confined to the storage-backed resolver. This value carries
/// no credential, lookup digest, storage key, reader, clock, or policy result.
#[derive(Clone, Eq, PartialEq)]
pub struct CurrentCapability {
    capability_id: CapabilityId,
    revision: std::num::NonZeroU64,
    activity: CurrentCapabilityActivity,
    database_id: DatabaseId,
    environment: Environment,
    principal_id: ActorId,
    row_policy_principal_id: ActorId,
    actor_kind: ActorKind,
    audiences: Vec<Audience>,
    issued_at: Timestamp,
    expires_at: Timestamp,
    grant: CapabilityGrantV1,
}

impl CurrentCapability {
    fn from_record(record: &StoredCapabilityRecordV1) -> Self {
        let activity = match record.lifecycle() {
            CapabilityLifecycleV1::Active => CurrentCapabilityActivity::Active,
            CapabilityLifecycleV1::Revoked { .. } => CurrentCapabilityActivity::Revoked,
        };
        let principal_id = record.principal_id().clone();
        Self {
            capability_id: record.capability_id(),
            revision: record.revision(),
            activity,
            database_id: record.database_id(),
            environment: record.environment().clone(),
            principal_id,
            row_policy_principal_id: record.principal_id().clone(),
            actor_kind: record.actor_kind(),
            audiences: record.audiences().to_vec(),
            issued_at: record.issued_at(),
            expires_at: record.expires_at(),
            grant: record.grant().clone(),
        }
    }

    /// Returns the stable capability identity.
    #[must_use]
    pub const fn capability_id(&self) -> CapabilityId {
        self.capability_id
    }

    /// Returns the transaction-current nonzero lifecycle revision.
    #[must_use]
    pub const fn revision(&self) -> std::num::NonZeroU64 {
        self.revision
    }

    /// Returns the current active or irreversibly revoked state.
    #[must_use]
    pub const fn activity(&self) -> CurrentCapabilityActivity {
        self.activity
    }

    /// Returns the permanent database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// Returns the exact configured environment.
    #[must_use]
    pub const fn environment(&self) -> &Environment {
        &self.environment
    }

    /// Returns the stable principal identity.
    #[must_use]
    pub const fn principal_id(&self) -> &ActorId {
        &self.principal_id
    }

    /// Returns the trusted actor classification.
    #[must_use]
    pub const fn actor_kind(&self) -> ActorKind {
        self.actor_kind
    }

    /// Returns the complete canonical configured audience set.
    #[must_use]
    pub fn audiences(&self) -> &[Audience] {
        &self.audiences
    }

    /// Returns the authoritative issue time.
    #[must_use]
    pub const fn issued_at(&self) -> Timestamp {
        self.issued_at
    }

    /// Returns the authoritative exclusive expiry time.
    #[must_use]
    pub const fn expires_at(&self) -> Timestamp {
        self.expires_at
    }

    /// Returns the complete checked grant for policy evaluation.
    #[must_use]
    pub const fn grant(&self) -> &CapabilityGrantV1 {
        &self.grant
    }

    /// Reconstructs the only trusted principal-fact binding for a V4 capability.
    ///
    /// The fact set is loaded from the transaction-current durable record; no
    /// request or cached authentication result can supply or override it.
    pub fn row_policy_principal_binding(
        &self,
    ) -> Option<Result<PrincipalFactBindingV1, PrincipalFactBindingError>> {
        self.grant.internal_row_policy().map(|extension| {
            PrincipalFactBindingV1::new(
                self.capability_id,
                self.revision,
                self.database_id,
                self.environment.clone(),
                self.row_policy_principal_id.clone(),
                self.actor_kind,
                self.audiences.clone(),
                self.grant.tenant_scope().clone(),
                self.issued_at,
                self.expires_at,
                extension.internal_principal_facts().clone(),
            )
        })
    }
}

impl fmt::Debug for CurrentCapability {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CurrentCapability([REDACTED])")
    }
}

/// A closed redacted failure to reload retained current capability state.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct CurrentCapabilityResolutionError;

impl fmt::Debug for CurrentCapabilityResolutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CurrentCapabilityResolutionError([REDACTED])")
    }
}

impl fmt::Display for CurrentCapabilityResolutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("current capability resolution failed")
    }
}

impl Error for CurrentCapabilityResolutionError {}

/// Synchronous current-capability source used at service authorization points.
pub trait CurrentCapabilityResolver: Send + Sync {
    /// Reloads by the authenticated stable capability ID on every call.
    fn resolve_current(
        &self,
        principal: &AuthenticatedPrincipal,
    ) -> Result<CurrentCapability, CurrentCapabilityResolutionError>;

    /// Reloads by the retained saga step capability ID after verifying the durable
    /// saga instance in authoritative storage.
    ///
    /// Resolvers that do not back authoritative saga coordination fail closed.
    fn resolve_current_saga_step(
        &self,
        _authority: &SagaStepAuthority,
    ) -> Result<CurrentCapability, CurrentCapabilityResolutionError> {
        Err(CurrentCapabilityResolutionError)
    }

    /// Loads the saga row and the capability pinned on the step a compensation
    /// undoes, and checks the row half of `ADR-0381` decision 3.
    ///
    /// Resolvers that do not back authoritative saga coordination fail closed.
    fn resolve_saga_compensation(
        &self,
        _authority: &SagaCompensationAuthority,
    ) -> Result<SagaCompensationResolution, CurrentCapabilityResolutionError> {
        Err(CurrentCapabilityResolutionError)
    }
}

/// The stored facts a compensating step is authorized against (`ADR-0381`
/// decision 3): the pinned capability's immutable record, bound to the
/// pinned revision, and the saga row's identity. Lifecycle and expiry are
/// carried but never consulted for a compensation.
#[derive(Clone)]
pub struct SagaCompensationResolution {
    pinned: CurrentCapability,
    tenant_scope: riffdb_types::TenantScope,
    contract_lineage: riffdb_types::ContractLineage,
    saga_name: String,
    delegated_actor_id: ActorId,
    command_id: riffdb_types::CommandId,
}

impl SagaCompensationResolution {
    /// The pinned capability, its revision the pinned one.
    #[must_use]
    pub const fn pinned(&self) -> &CurrentCapability {
        &self.pinned
    }

    /// The saga's tenant.
    #[must_use]
    pub const fn tenant_scope(&self) -> &riffdb_types::TenantScope {
        &self.tenant_scope
    }

    /// The saga's contract lineage.
    #[must_use]
    pub const fn contract_lineage(&self) -> &riffdb_types::ContractLineage {
        &self.contract_lineage
    }

    /// The saga's name in its pinned plan.
    #[must_use]
    pub fn saga_name(&self) -> &str {
        &self.saga_name
    }

    /// The delegated saga actor the step commits as.
    #[must_use]
    pub const fn delegated_actor_id(&self) -> &ActorId {
        &self.delegated_actor_id
    }

    /// The stored pending compensating command.
    #[must_use]
    pub const fn command_id(&self) -> riffdb_types::CommandId {
        self.command_id
    }
}

impl fmt::Debug for SagaCompensationResolution {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SagaCompensationResolution([REDACTED])")
    }
}

/// The row half of `ADR-0381` decision 3, over a stored saga row: the pinned
/// capability of the step the pending compensation undoes, or `None` when the
/// row does not admit `authority`.
fn saga_compensation_pin(
    saga: &riffdb_types::StoredSagaInstanceV2,
    authority: &SagaCompensationAuthority,
) -> Option<(CapabilityId, std::num::NonZeroU64)> {
    use riffdb_types::{SagaRowFormatV1, SagaStepDirectionV1, SagaStepEffectDispositionV1};
    let fence = authority.step_fence();
    let declared = authority.declaration();
    if saga.saga_id() != authority.saga_id()
        || saga.row_format() != SagaRowFormatV1::V2
        || saga.lifecycle_status().is_terminal()
        || fence.direction() != SagaStepDirectionV1::Compensate
        || !fence.admits(saga)
    {
        return None;
    }
    let pending = saga.pending_invocation()?;
    if pending.direction() != SagaStepDirectionV1::Compensate
        || pending.step_index() != fence.step_index()
        || pending.command_id() != declared.command_id()
        || pending.command_plan_hash() != declared.command_plan_hash()
        || pending.input_bytes() != declared.input_bytes()
        || pending.delegated_actor_id() != saga.delegated_actor_id()
        || pending.contract_lineage() != saga.contract_lineage()
        || pending.contract_version() != saga.contract_version()
        || pending.contract_bundle_hash() != saga.contract_bundle_hash()
        || pending.tenant_scope() != saga.tenant_scope()
        || saga
            .committed_compensating_step(fence.step_index())
            .is_some()
    {
        return None;
    }
    let forward = saga.committed_forward_step(fence.step_index())?;
    if forward.effect_disposition() != SagaStepEffectDispositionV1::Effectful {
        return None;
    }
    forward.authority_pin()?.pinned()
}

/// Mechanical resolver over the least-authority semantic capability reader.
pub struct CapabilityReaderCurrentResolver<'a, R: ?Sized> {
    reader: &'a R,
}

impl<'a, R: ?Sized> CapabilityReaderCurrentResolver<'a, R> {
    /// Wires one non-caching current-capability resolver.
    #[must_use]
    pub const fn new(reader: &'a R) -> Self {
        Self { reader }
    }
}

impl<R> CurrentCapabilityResolver for CapabilityReaderCurrentResolver<'_, R>
where
    R: CapabilityReader + Sync + ?Sized,
{
    fn resolve_current(
        &self,
        principal: &AuthenticatedPrincipal,
    ) -> Result<CurrentCapability, CurrentCapabilityResolutionError> {
        let expected_id = principal.capability_id();
        let record = self
            .reader
            .read_capability(expected_id)
            .map_err(|_| CurrentCapabilityResolutionError)?
            .ok_or(CurrentCapabilityResolutionError)?;
        if record.capability_id() != expected_id {
            return Err(CurrentCapabilityResolutionError);
        }
        Ok(CurrentCapability::from_record(&record))
    }

    fn resolve_current_saga_step(
        &self,
        authority: &SagaStepAuthority,
    ) -> Result<CurrentCapability, CurrentCapabilityResolutionError> {
        let saga = self
            .reader
            .read_saga_for_authority(authority.saga_id())
            .map_err(|_| CurrentCapabilityResolutionError)?
            .ok_or(CurrentCapabilityResolutionError)?;
        if saga.saga_id() != authority.saga_id()
            || saga.lifecycle_status().is_terminal()
            || saga.tenant_scope() != authority.tenant_scope()
            || saga.contract_lineage() != authority.delegation().contract_lineage()
            || saga.saga_name() != authority.delegation().saga_name()
            || saga.execution_role() != authority.delegation().execution_role()
            || saga.delegated_actor_id() != authority.delegation().delegated_actor_id()
        {
            return Err(CurrentCapabilityResolutionError);
        }
        let retained = saga.retained_authority();
        if retained.capability_id() != authority.capability_id()
            || retained.capability_revision() != authority.capability_revision()
            || retained.principal_id() != authority.capability_principal_id()
            || retained.actor_kind() != authority.actor_kind()
            || retained.audience() != authority.audience()
            || retained.tenant_scope() != authority.tenant_scope()
            || retained.authenticated_at() != authority.authenticated_at()
        {
            return Err(CurrentCapabilityResolutionError);
        }
        let Some(pending) = saga.pending_invocation() else {
            return Err(CurrentCapabilityResolutionError);
        };
        if pending.delegated_actor_id() != authority.delegation().delegated_actor_id()
            || pending.contract_lineage() != authority.delegation().contract_lineage()
            || pending.tenant_scope() != authority.tenant_scope()
            || !authority
                .delegation()
                .allowed_commands()
                .contains(&pending.command_id())
        {
            return Err(CurrentCapabilityResolutionError);
        }
        let expected_id = authority.capability_id();
        let record = self
            .reader
            .read_capability(expected_id)
            .map_err(|_| CurrentCapabilityResolutionError)?
            .ok_or(CurrentCapabilityResolutionError)?;
        if record.capability_id() != expected_id {
            return Err(CurrentCapabilityResolutionError);
        }
        Ok(CurrentCapability::from_record(&record))
    }

    fn resolve_saga_compensation(
        &self,
        authority: &SagaCompensationAuthority,
    ) -> Result<SagaCompensationResolution, CurrentCapabilityResolutionError> {
        let saga = self
            .reader
            .read_saga_for_authority(authority.saga_id())
            .map_err(|_| CurrentCapabilityResolutionError)?
            .ok_or(CurrentCapabilityResolutionError)?;
        let (capability_id, pinned_revision) =
            saga_compensation_pin(&saga, authority).ok_or(CurrentCapabilityResolutionError)?;
        let record = self
            .reader
            .read_capability(capability_id)
            .map_err(|_| CurrentCapabilityResolutionError)?
            .ok_or(CurrentCapabilityResolutionError)?;
        // Only lifecycle and revision ever change, and the revision only
        // grows (`ADR-0381` decision 1): a record behind its pin is not the
        // capability that authorised the step.
        if record.capability_id() != capability_id || record.revision() < pinned_revision {
            return Err(CurrentCapabilityResolutionError);
        }
        let mut pinned = CurrentCapability::from_record(&record);
        // Row policy evaluates with the binding of the pinned revision, the
        // facts as they stood when the step was authorised (decision 5).
        pinned.revision = pinned_revision;
        let command_id = saga
            .pending_invocation()
            .map(riffdb_types::PendingStepInvocationV1::command_id)
            .ok_or(CurrentCapabilityResolutionError)?;
        Ok(SagaCompensationResolution {
            pinned,
            tenant_scope: saga.tenant_scope().clone(),
            contract_lineage: saga.contract_lineage().clone(),
            saga_name: saga.saga_name().to_owned(),
            delegated_actor_id: saga.delegated_actor_id().clone(),
            command_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        num::{NonZeroU16, NonZeroU32, NonZeroU64},
        sync::Mutex,
    };

    use riffdb_storage_api::{
        CapabilityLookupResult, CapabilityPermissionV1, CapabilityPermissionsV1,
        CapabilityRequestedRecordV1, PartitionScopeV1, RevocationReasonCodeV1, StorageError,
        StorageErrorKind,
    };
    use riffdb_types::{AdministrationSequence, CapabilityTokenDigest, RequestId, TenantScope};

    use crate::{
        AuthenticationClock, AuthenticationClockError, AuthenticationContext,
        CapabilityAuthenticator, CapabilityDigestKeyProvider, CredentialAuthenticator,
        NoopAuthenticationTelemetry, OpaqueCredential, RawCapabilityToken,
    };

    use super::*;

    const TOKEN: &[u8] = b"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
    const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    struct FixedClock;

    impl AuthenticationClock for FixedClock {
        fn now(&self) -> Result<Timestamp, AuthenticationClockError> {
            Ok(timestamp(150))
        }
    }

    struct AuthenticationReader {
        record: StoredCapabilityRecordV1,
    }

    impl CapabilityReader for AuthenticationReader {
        fn read_capability(
            &self,
            _capability_id: CapabilityId,
        ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
            panic!("initial authentication must use the digest lookup")
        }

        fn resolve_capability_digests(
            &self,
            _candidates: &[CapabilityTokenDigest],
        ) -> Result<CapabilityLookupResult, StorageError> {
            Ok(CapabilityLookupResult::Found(Box::new(self.record.clone())))
        }
    }

    struct SequencedReader {
        results: Mutex<VecDeque<Result<Option<StoredCapabilityRecordV1>, StorageError>>>,
        requested_ids: Mutex<Vec<CapabilityId>>,
    }

    impl SequencedReader {
        fn new(results: Vec<Result<Option<StoredCapabilityRecordV1>, StorageError>>) -> Self {
            Self {
                results: Mutex::new(results.into()),
                requested_ids: Mutex::new(Vec::new()),
            }
        }
    }

    impl CapabilityReader for SequencedReader {
        fn read_capability(
            &self,
            capability_id: CapabilityId,
        ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
            self.requested_ids
                .lock()
                .expect("requested-ID mutex")
                .push(capability_id);
            self.results
                .lock()
                .expect("result mutex")
                .pop_front()
                .expect("test supplied one result per call")
        }

        fn resolve_capability_digests(
            &self,
            _candidates: &[CapabilityTokenDigest],
        ) -> Result<CapabilityLookupResult, StorageError> {
            panic!("current resolution must never perform a digest lookup")
        }
    }

    fn timestamp(seconds: i64) -> Timestamp {
        Timestamp::new(seconds, 9).expect("canonical timestamp")
    }

    fn uuid_bytes(fill: u8) -> [u8; 16] {
        let mut bytes = [fill; 16];
        bytes[6] = 0x70 | (fill & 0x0f);
        bytes[8] = 0x80 | (fill & 0x3f);
        bytes
    }

    fn capability_id() -> CapabilityId {
        CapabilityId::from_bytes(uuid_bytes(0x11)).expect("UUIDv7 capability ID")
    }

    fn database_id() -> DatabaseId {
        DatabaseId::from_bytes(uuid_bytes(0x22)).expect("UUIDv7 database ID")
    }

    fn request_id() -> RequestId {
        RequestId::from_bytes(uuid_bytes(0x33)).expect("UUIDv7 request ID")
    }

    fn environment() -> Environment {
        Environment::new("test").expect("environment")
    }

    fn audience() -> Audience {
        Audience::new("riffdb-test").expect("audience")
    }

    fn keys() -> CapabilityDigestKeyProvider {
        CapabilityDigestKeyProvider::parse_document(
            format!("riffdb-capability-digest-keys-v1\n1:{KEY}\n").as_bytes(),
        )
        .expect("key document")
    }

    fn active_record(keys: &CapabilityDigestKeyProvider) -> StoredCapabilityRecordV1 {
        let raw = RawCapabilityToken::parse_canonical(TOKEN).expect("canonical token");
        let lookup_value = keys.digest_candidates(&raw).current();
        let permissions = CapabilityPermissionsV1::new(Vec::<CapabilityPermissionV1>::new())
            .expect("permissions");
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            permissions,
            Vec::new(),
            NonZeroU16::new(37).expect("row limit"),
            Vec::new(),
        )
        .expect("grant");
        let requested = CapabilityRequestedRecordV1::new(
            database_id(),
            environment(),
            ActorId::new("current-principal").expect("actor ID"),
            ActorKind::Service,
            NonZeroU32::new(100).expect("duration"),
            vec![audience()],
            grant,
        )
        .expect("requested record");
        StoredCapabilityRecordV1::active(
            capability_id(),
            lookup_value,
            requested,
            timestamp(100),
            timestamp(200),
            AdministrationSequence::first(),
            request_id(),
        )
        .expect("active record")
    }

    fn principal(
        keys: &CapabilityDigestKeyProvider,
        record: &StoredCapabilityRecordV1,
    ) -> AuthenticatedPrincipal {
        let reader = AuthenticationReader {
            record: record.clone(),
        };
        CapabilityAuthenticator::new(&reader, keys, &FixedClock, &NoopAuthenticationTelemetry)
            .authenticate(
                OpaqueCredential::new(TOKEN),
                &AuthenticationContext::new(database_id(), environment(), audience()),
            )
            .expect("initial authentication")
    }

    #[test]
    fn reloads_every_call_and_exposes_revocation_as_current_policy_data() {
        let keys = keys();
        let active = active_record(&keys);
        let revoked = active
            .revoked(
                NonZeroU64::MIN,
                timestamp(160),
                AdministrationSequence::new(2).expect("sequence two"),
                RevocationReasonCodeV1::Requested,
            )
            .expect("revoked record");
        let principal = principal(&keys, &active);
        let reader = SequencedReader::new(vec![Ok(Some(active)), Ok(Some(revoked))]);
        let resolver = CapabilityReaderCurrentResolver::new(&reader);

        let first = resolver
            .resolve_current(&principal)
            .expect("first current state");
        let second = resolver
            .resolve_current(&principal)
            .expect("second current state");

        assert_eq!(first.activity(), CurrentCapabilityActivity::Active);
        assert_eq!(first.revision(), NonZeroU64::MIN);
        assert_eq!(second.activity(), CurrentCapabilityActivity::Revoked);
        assert_eq!(second.revision(), NonZeroU64::new(2).expect("revision two"));
        assert_eq!(first.database_id(), database_id());
        assert_eq!(first.environment(), &environment());
        assert_eq!(first.principal_id().as_str(), "current-principal");
        assert_eq!(first.actor_kind(), ActorKind::Service);
        assert_eq!(first.audiences(), &[audience()]);
        assert_eq!(first.issued_at(), timestamp(100));
        assert_eq!(first.expires_at(), timestamp(200));
        assert_eq!(first.grant().max_scan_rows().get(), 37);
        assert_eq!(
            *reader.requested_ids.lock().expect("requested-ID mutex"),
            vec![capability_id(), capability_id()]
        );
    }

    #[test]
    fn missing_and_repository_failure_have_one_redacted_internal_shape() {
        let keys = keys();
        let active = active_record(&keys);
        let principal = principal(&keys, &active);
        let reader = SequencedReader::new(vec![
            Ok(None),
            Err(StorageError::new(StorageErrorKind::Unavailable, None)),
        ]);
        let resolver = CapabilityReaderCurrentResolver::new(&reader);

        let missing = resolver.resolve_current(&principal).unwrap_err();
        let unavailable = resolver.resolve_current(&principal).unwrap_err();

        assert_eq!(missing, CurrentCapabilityResolutionError);
        assert_eq!(unavailable, CurrentCapabilityResolutionError);
        assert_eq!(missing.to_string(), "current capability resolution failed");
        assert_eq!(
            format!("{missing:?}"),
            "CurrentCapabilityResolutionError([REDACTED])"
        );
        assert!(missing.source().is_none());
    }

    #[test]
    fn current_value_and_production_api_contain_no_lookup_material() {
        let keys = keys();
        let active = active_record(&keys);
        let principal = principal(&keys, &active);
        let reader = SequencedReader::new(vec![Ok(Some(active))]);
        let current = CapabilityReaderCurrentResolver::new(&reader)
            .resolve_current(&principal)
            .expect("current state");
        let debug = format!("{current:?}");
        let production_source = include_str!("current.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("production source prefix");

        assert_eq!(debug, "CurrentCapability([REDACTED])");
        assert!(!debug.contains(KEY));
        assert!(!production_source.contains("token_digest"));
        assert!(!production_source.contains("CapabilityTokenDigest"));
        assert!(!production_source.contains("resolve_capability_digests"));
    }

    #[test]
    fn saga_step_resolution_requires_matching_durable_saga_record() {
        let keys = keys();
        let active = active_record(&keys);
        let reader = SequencedReader::new(vec![Ok(Some(active))]);
        let resolver = CapabilityReaderCurrentResolver::new(&reader);
        let delegation = crate::SagaExecutionDelegation::new(
            riffdb_types::ContractLineage::new("Orders").expect("lineage"),
            "PlaceOrder",
            "CheckoutRole",
            vec![riffdb_types::CommandId::first()],
        )
        .expect("delegation");
        let forged_authority = SagaStepAuthority::new(
            riffdb_types::SagaStepFence::new(
                riffdb_types::SagaId::from_bytes(uuid_bytes(0x44)).expect("saga id"),
                riffdb_types::SagaFencingToken::first(),
                0,
                riffdb_types::SagaStepDirectionV1::Forward,
            ),
            capability_id(),
            NonZeroU64::MIN,
            ActorId::new("current-principal").expect("actor id"),
            ActorKind::Service,
            audience(),
            TenantScope::Global,
            timestamp(150),
            delegation,
        );

        assert_eq!(
            resolver.resolve_current_saga_step(&forged_authority),
            Err(CurrentCapabilityResolutionError)
        );
        assert!(
            reader
                .requested_ids
                .lock()
                .expect("requested-ID mutex")
                .is_empty()
        );
    }

    struct SagaReader {
        saga: riffdb_types::StoredSagaInstanceV2,
        record: StoredCapabilityRecordV1,
    }

    impl CapabilityReader for SagaReader {
        fn read_capability(
            &self,
            capability_id: CapabilityId,
        ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
            Ok((capability_id == self.record.capability_id()).then(|| self.record.clone()))
        }

        fn resolve_capability_digests(
            &self,
            _candidates: &[CapabilityTokenDigest],
        ) -> Result<CapabilityLookupResult, StorageError> {
            panic!("compensation resolution must never perform a digest lookup")
        }

        fn read_saga_for_authority(
            &self,
            saga_id: riffdb_types::SagaId,
        ) -> Result<Option<riffdb_types::StoredSagaInstanceV2>, StorageError> {
            Ok((saga_id == self.saga.saga_id()).then(|| self.saga.clone()))
        }
    }

    fn plan(fill: u8) -> riffdb_types::PlanHash {
        riffdb_types::PlanHash::from_bytes([fill; 32])
    }

    /// A V2 row compensating step 0, whose forward entry is pinned to
    /// [`capability_id`] at revision 1.
    fn compensating_saga(
        pin: riffdb_types::StepAuthorityPinV1,
    ) -> riffdb_types::StoredSagaInstanceV2 {
        use riffdb_types::{
            CommittedSagaStepRecordV1, ContractBundleHash, ContractLineage, ContractVersion,
            IdempotencyKey, OutcomeId, PendingStepInvocationV1, SagaFencingToken, SagaId,
            SagaLifecycleStatusV1, SagaRetainedAuthorityV1, SagaRevision, SagaStepDirectionV1,
            SagaStepEffectDispositionV1, StoredSagaInstanceV2, format_saga_delegated_actor_id,
        };
        let lineage = ContractLineage::new("Orders").expect("lineage");
        let actor = format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutRole")
            .expect("delegated actor");
        let retained = SagaRetainedAuthorityV1::new(
            capability_id(),
            NonZeroU64::MIN,
            ActorId::new("current-principal").expect("actor"),
            ActorKind::Service,
            audience(),
            TenantScope::Global,
            timestamp(120),
        );
        let forward = CommittedSagaStepRecordV1::new(
            0,
            SagaStepDirectionV1::Forward,
            OutcomeId::new(1).expect("outcome"),
            SagaStepEffectDispositionV1::Effectful,
            Vec::new(),
        )
        .expect("ledger entry");
        let v1 = StoredSagaInstanceV2::new(
            SagaId::from_bytes(uuid_bytes(0x44)).expect("saga id"),
            database_id(),
            environment(),
            TenantScope::Global,
            lineage.clone(),
            ContractVersion::new(1).expect("version"),
            ContractBundleHash::from_bytes([0x55; 32]),
            plan(0x66),
            "PlaceOrder",
            "CheckoutRole",
            actor.clone(),
            7,
            IdempotencyKey::new("order-1").expect("key"),
            retained,
            SagaRevision::first(),
            SagaFencingToken::first(),
            SagaLifecycleStatusV1::Compensating,
            0,
            true,
            0,
            timestamp(130),
            None,
            vec![1],
            None,
            vec![forward],
            None,
            None,
            timestamp(120),
            timestamp(130),
        )
        .expect("v1 row");
        let converted = riffdb_types::convert_saga_row_v1_to_v2(v1, |_, _| pin).expect("v2 row");
        let mut parts = converted.to_parts();
        parts.pending_invocation = Some(
            PendingStepInvocationV1::new(
                0,
                SagaStepDirectionV1::Compensate,
                riffdb_types::CommandId::first(),
                lineage,
                ContractVersion::new(1).expect("version"),
                ContractBundleHash::from_bytes([0x55; 32]),
                plan(0x77),
                vec![9, 9],
                TenantScope::Global,
                actor,
                IdempotencyKey::new("order-1").expect("key"),
            )
            .expect("pending compensation"),
        );
        parts.build().expect("compensating row")
    }

    fn compensation_authority(
        saga: &riffdb_types::StoredSagaInstanceV2,
        step: u16,
        direction: riffdb_types::SagaStepDirectionV1,
        command: riffdb_types::CommandId,
        plan_hash: riffdb_types::PlanHash,
        input: Vec<u8>,
    ) -> SagaCompensationAuthority {
        SagaCompensationAuthority::new(
            riffdb_types::SagaStepFence::new(saga.saga_id(), saga.fencing_token(), step, direction),
            crate::SagaCompensationDeclaration::new(command, plan_hash, input),
        )
    }

    fn revoked_and_expired(keys: &CapabilityDigestKeyProvider) -> StoredCapabilityRecordV1 {
        // Issued at 100, expired at 200, revoked at 160: lifecycle and expiry
        // never matter to a compensation (`ADR-0381` decision 3).
        active_record(keys)
            .revoked(
                NonZeroU64::MIN,
                timestamp(160),
                AdministrationSequence::new(2).expect("sequence two"),
                RevocationReasonCodeV1::Requested,
            )
            .expect("revoked record")
    }

    // req: SGC-002, SGC-004
    #[test]
    fn compensation_resolves_the_pinned_capability_at_its_pinned_revision() {
        let keys = keys();
        let saga = compensating_saga(riffdb_types::StepAuthorityPinV1::Pinned {
            capability_id: capability_id(),
            capability_revision: NonZeroU64::MIN,
        });
        let reader = SagaReader {
            saga: saga.clone(),
            record: revoked_and_expired(&keys),
        };
        let resolution = CapabilityReaderCurrentResolver::new(&reader)
            .resolve_saga_compensation(&compensation_authority(
                &saga,
                0,
                riffdb_types::SagaStepDirectionV1::Compensate,
                riffdb_types::CommandId::first(),
                plan(0x77),
                vec![9, 9],
            ))
            .expect("pinned compensation resolves");
        assert_eq!(resolution.pinned().capability_id(), capability_id());
        assert_eq!(resolution.pinned().revision(), NonZeroU64::MIN);
        assert_eq!(
            resolution.pinned().activity(),
            CurrentCapabilityActivity::Revoked
        );
        assert_eq!(
            resolution.pinned().principal_id().as_str(),
            "current-principal"
        );
        assert_eq!(resolution.command_id(), riffdb_types::CommandId::first());
        assert_eq!(resolution.saga_name(), "PlaceOrder");
        assert_eq!(
            format!("{resolution:?}"),
            "SagaCompensationResolution([REDACTED])"
        );
    }

    // req: SGC-003, SGC-004, SGC-005
    #[test]
    fn compensation_refuses_every_authority_the_stored_row_does_not_admit() {
        use riffdb_types::{SagaStepDirectionV1, StepAuthorityPinV1};
        let keys = keys();
        let pinned = StepAuthorityPinV1::Pinned {
            capability_id: capability_id(),
            capability_revision: NonZeroU64::MIN,
        };
        let saga = compensating_saga(pinned);
        let refused = |saga: &riffdb_types::StoredSagaInstanceV2,
                       record: StoredCapabilityRecordV1,
                       authority: SagaCompensationAuthority| {
            let reader = SagaReader {
                saga: saga.clone(),
                record,
            };
            CapabilityReaderCurrentResolver::new(&reader)
                .resolve_saga_compensation(&authority)
                .is_err()
        };
        let declared = |step, direction, command, plan_hash, input| {
            compensation_authority(&saga, step, direction, command, plan_hash, input)
        };
        let other_command = riffdb_types::CommandId::new(2).expect("command two");
        let compensate = SagaStepDirectionV1::Compensate;
        let record = || revoked_and_expired(&keys);
        // Another input, command, plan, step, or a forward step.
        for authority in [
            declared(
                0,
                compensate,
                riffdb_types::CommandId::first(),
                plan(0x77),
                vec![9, 8],
            ),
            declared(0, compensate, other_command, plan(0x77), vec![9, 9]),
            declared(
                0,
                compensate,
                riffdb_types::CommandId::first(),
                plan(0x78),
                vec![9, 9],
            ),
            declared(
                1,
                compensate,
                riffdb_types::CommandId::first(),
                plan(0x77),
                vec![9, 9],
            ),
            declared(
                0,
                SagaStepDirectionV1::Forward,
                riffdb_types::CommandId::first(),
                plan(0x77),
                vec![9, 9],
            ),
        ] {
            assert!(refused(&saga, record(), authority));
        }
        let valid = || {
            compensation_authority(
                &saga,
                0,
                compensate,
                riffdb_types::CommandId::first(),
                plan(0x77),
                vec![9, 9],
            )
        };
        // A stale fence.
        let stale = SagaCompensationAuthority::new(
            riffdb_types::SagaStepFence::new(
                saga.saga_id(),
                saga.fencing_token().checked_next().expect("token"),
                0,
                compensate,
            ),
            crate::SagaCompensationDeclaration::new(
                riffdb_types::CommandId::first(),
                plan(0x77),
                vec![9, 9],
            ),
        );
        assert!(refused(&saga, record(), stale));
        // An underivable pin, or a row with the step already compensated.
        assert!(refused(
            &compensating_saga(StepAuthorityPinV1::Underivable),
            record(),
            valid()
        ));
        // A terminal row.
        let mut terminal = saga.to_parts();
        terminal.lifecycle_status = riffdb_types::SagaLifecycleStatusV1::Compensated;
        terminal.pending_invocation = None;
        assert!(refused(
            &terminal.build().expect("terminal row"),
            record(),
            valid()
        ));
        // A capability record behind the pin is not the authorising one.
        let behind = compensating_saga(StepAuthorityPinV1::Pinned {
            capability_id: capability_id(),
            capability_revision: NonZeroU64::new(3).expect("revision three"),
        });
        assert!(refused(&behind, record(), valid()));
        // A V1 row (catalog V2 store) never resolves a pinned compensation.
        let mut v1 = saga.to_parts();
        v1.row_format = riffdb_types::SagaRowFormatV1::V1;
        v1.step_ledger = saga
            .step_ledger()
            .iter()
            .map(|entry| {
                riffdb_types::CommittedSagaStepRecordV1::new(
                    entry.step_index(),
                    entry.direction(),
                    entry.outcome_id(),
                    entry.effect_disposition(),
                    entry.outcome_payload_bytes().to_vec(),
                )
                .expect("unpinned entry")
            })
            .collect();
        if let Ok(v1) = v1.build() {
            assert!(refused(&v1, record(), valid()));
        }
    }
}
