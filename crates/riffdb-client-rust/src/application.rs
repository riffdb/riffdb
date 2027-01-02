//! Name-addressed application requests that hide the kernel wire model.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{StreamExt, stream};
use riffdb_errors::{
    ApplicationError, ApplicationErrorCode, ApplicationErrorContext, ApplicationOperation,
    ApplicationRecoveryAction, PublicErrorKind,
};
use riffdb_proto::{app::v1 as app_v1, application_error_from_proto, v1};
use tonic::transport::{Channel, Endpoint};

use crate::{
    AttemptBudget, CallMetadata, ClientError, DatabaseAlias, DetailsFreeStatus,
    GeneratedExecutionError, IdempotentCommand, RiffDbClient, generate_request_id,
    generated::{GeneratedCommand, GeneratedQuery},
};
use riffdb_config::TlsClientConfig;

const MAX_GENERATED_TRANSPORT_BATCH_ITEMS: usize = 16;
/// Maximum independently in-flight items in one generated command batch.
pub const MAX_GENERATED_BATCH_CONCURRENCY: usize = 384;
const MAX_STANDBY_CLIENTS: usize = 4;
const MAX_READ_REPLICA_CLIENTS: usize = 4;
/// Default bounded startup readiness wait when active contract is a locked ancestor.
pub const DEFAULT_STARTUP_CONTRACT_WAIT: Duration = Duration::from_secs(30);
/// Hard cap on bounded startup contract readiness wait (`5 minutes`).
pub const MAX_STARTUP_CONTRACT_WAIT: Duration = Duration::from_secs(300);
const DEFAULT_QUERY_ATTEMPTS: u32 = 3;

const APPLICATION_CATALOG_SCHEMA_V1: &str = "riffdb.application-catalog/v1";

/// Closed application feature vocabulary returned by symbolic catalog preflight.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ApplicationCatalogFeature {
    /// Finite compiler-owned optional predicate families.
    OperationalOptionalPredicates,
    /// Snapshot-bound stable cursor pages.
    StableCursorPages,
    /// Indexed null and existence predicates.
    NullExistencePredicates,
    /// Exact binary UTF-8 prefix indexes.
    BinaryTextPrefix,
    /// Versioned Unicode-fold prefix indexes.
    UnicodeFoldTextPrefixV1,
    /// Bounded exact operational aggregates.
    ExactAggregates,
}

/// Availability of one closed application feature.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplicationCatalogFeatureState {
    /// The exact selected server surface implements the feature.
    Available,
    /// The feature is explicitly unavailable and must not be emulated.
    Unavailable,
}

/// One checked symbolic application feature view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ApplicationCatalogFeatureView {
    /// Closed feature identity.
    pub feature: ApplicationCatalogFeature,
    /// Checked availability state.
    pub state: ApplicationCatalogFeatureState,
}

/// Checked feature-preflight result for one exact application contract.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationCatalogPreflight {
    /// Exact contract lineage returned by the authorized catalog.
    pub contract_lineage: String,
    /// Exact contract version returned by the authorized catalog.
    pub contract_version: u64,
    /// Exact contract bundle hash returned by the authorized catalog.
    pub contract_bundle_hash: [u8; 32],
    /// Active query-module identities in canonical server order.
    pub query_module_hashes: Vec<[u8; 32]>,
    /// Complete closed feature registry.
    pub features: Vec<ApplicationCatalogFeatureView>,
}

impl ApplicationCatalogPreflight {
    /// Returns whether the exact selected server surface exposes `feature`.
    #[must_use]
    pub fn is_available(&self, feature: ApplicationCatalogFeature) -> bool {
        self.features.iter().any(|view| {
            view.feature == feature && view.state == ApplicationCatalogFeatureState::Available
        })
    }
}

/// A local shape failure for one bounded transport batch of ordinary commands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdempotentTransportBatchError {
    /// The transport batch was empty.
    Empty,
    /// The transport batch exceeded the public protocol bound of 16 items.
    TooManyItems,
}

impl fmt::Display for IdempotentTransportBatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Empty => "command transport batch is empty",
            Self::TooManyItems => "command transport batch exceeds 16 items",
        })
    }
}

impl std::error::Error for IdempotentTransportBatchError {}

/// Authoritative active (or retained serving-window) contract identity
/// returned by `riffdbd` for direct in-process handshake verification (`ADR-0454`).
#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveContractIdentity {
    /// Authoritative database alias served by the remote peer.
    pub database_alias: String,
    /// Authoritative contract lineage name.
    pub contract_lineage: String,
    /// Authoritative contract version (active version or requested retained version).
    pub contract_version: u64,
    /// Authoritative 32-byte contract bundle hash for `contract_version`.
    pub bundle_hash: [u8; 32],
    /// Lowest contract version retained in the remote serving window.
    pub serving_floor_version: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PinnedContractIdentity {
    database: String,
    lineage: String,
    version: u64,
    bundle_hash: [u8; 32],
    ancestry: Vec<(u64, [u8; 32])>,
    startup_contract_wait: Duration,
}

/// Bound on the distinct verified contract identities one shared topology
/// retains: one per application a driver host serves over the same pool.
const MAX_PINNED_CONTRACTS: usize = 64;

/// The facts one call states about the application identity it runs under.
/// A shared topology serves several verified applications (for example `v1`
/// and `v2` of one role), so replica-response validation and standby
/// verification use the identity of the calling application, never a
/// topology-global one.
#[derive(Clone, Copy, Debug, Default)]
struct PinSelector<'a> {
    database: Option<&'a str>,
    lineage: Option<&'a str>,
    version: Option<u64>,
}

impl<'a> PinSelector<'a> {
    fn for_call(metadata: &'a CallMetadata) -> Self {
        Self {
            database: metadata.database().map(DatabaseAlias::as_str),
            lineage: None,
            version: None,
        }
    }

    fn for_query(query: &'a NamedQuery, metadata: &'a CallMetadata) -> Self {
        let mut selector = Self::for_call(metadata);
        if let ApplicationContract::Exact {
            lineage, version, ..
        } = &query.contract
        {
            selector.lineage = Some(lineage);
            selector.version = Some(*version);
        }
        selector
    }

    fn matches(&self, pin: &PinnedContractIdentity) -> bool {
        self.database
            .is_none_or(|database| database == pin.database)
            && self.lineage.is_none_or(|lineage| lineage == pin.lineage)
            && self.version.is_none_or(|version| version == pin.version)
    }

    /// The most recently verified identity this call names. A call naming no
    /// verified identity gets the most recent one, which then fails closed on
    /// any mismatch exactly as a single-application client does.
    fn select(&self, pins: &[PinnedContractIdentity]) -> Option<PinnedContractIdentity> {
        pins.iter()
            .rev()
            .find(|pin| self.matches(pin))
            .or_else(|| pins.last())
            .cloned()
    }
}

/// Records one verified identity, replacing an earlier verification of the
/// same `(database, lineage, version)` and evicting the oldest past the bound.
fn record_pinned_contract(pins: &mut Vec<PinnedContractIdentity>, pin: PinnedContractIdentity) {
    pins.retain(|existing| {
        existing.database != pin.database
            || existing.lineage != pin.lineage
            || existing.version != pin.version
    });
    if pins.len() >= MAX_PINNED_CONTRACTS {
        pins.remove(0);
    }
    pins.push(pin);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ContractReadiness {
    Ready,
    ActiveIsLockedAncestor,
}

#[derive(Default)]
struct ScriptedPeer {
    active_contract: Mutex<Option<v1::GetActiveContractResponse>>,
    active_contract_sequence: Mutex<std::collections::VecDeque<v1::GetActiveContractResponse>>,
    contract_versions: Mutex<BTreeMap<u64, [u8; 32]>>,
    commands: Mutex<std::collections::VecDeque<Result<v1::ExecuteCommandResponse, ClientError>>>,
    queries: Mutex<std::collections::VecDeque<Result<app_v1::ExecuteQueryResponse, ClientError>>>,
    outcomes: Mutex<std::collections::VecDeque<Result<v1::GetOutcomeResponse, ClientError>>>,
    recorded_command_inputs: Mutex<Vec<Option<v1::Value>>>,
    recorded_outcome_lookups: Mutex<Vec<v1::ExecuteCommandRequest>>,
    recorded_queries: Mutex<Vec<(String, Option<u64>, bool)>>,
}

/// A scripted peer as the shared recovery routine drives it: scripted
/// submissions and scripted answers to the input-bound recovery call.
struct ScriptedRecovery<'peer>(&'peer ScriptedPeer);

impl crate::client::ExecuteRetryAttempt for ScriptedRecovery<'_> {
    async fn submit_execute_attempt(
        &mut self,
        request: v1::ExecuteCommandRequest,
        _metadata: &CallMetadata,
    ) -> Result<v1::ExecuteCommandResponse, ClientError> {
        self.0
            .recorded_command_inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(request.input);
        self.0
            .commands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Err(ClientError::ConnectionFailure))
    }
}

impl crate::client::OutcomeRecoveryAttempt for ScriptedRecovery<'_> {
    async fn submit_outcome_attempt(
        &mut self,
        request: v1::ExecuteCommandRequest,
        _metadata: &CallMetadata,
    ) -> Result<v1::GetOutcomeResponse, crate::client::OutcomeAttemptFailure> {
        self.0
            .recorded_outcome_lookups
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(request);
        self.0
            .outcomes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Err(ClientError::ConnectionFailure))
            .map_err(crate::client::OutcomeAttemptFailure::sent)
    }

    fn recovery_deadline(&self) -> Duration {
        crate::command::DEFAULT_REQUEST_DEADLINE
    }
}

#[derive(Clone)]
struct PeerClient {
    inner: RiffDbClient,
    scripted: Option<Arc<ScriptedPeer>>,
    peer_token: Arc<()>,
}

impl PeerClient {
    async fn verify_active_contract(
        &mut self,
        expected: &PinnedContractIdentity,
        metadata: &CallMetadata,
    ) -> Result<(), ApplicationClientError> {
        self.verify_active_contract_inner(expected, metadata, true)
            .await
    }

    async fn verify_standby_contract(
        &mut self,
        expected: &PinnedContractIdentity,
        metadata: &CallMetadata,
    ) -> Result<(), ApplicationClientError> {
        match self
            .verify_active_contract_inner(expected, metadata, false)
            .await
        {
            Ok(()) => Ok(()),
            Err(ApplicationClientError::Client(
                ClientError::DetailsFree(DetailsFreeStatus::TransportUnavailable)
                | ClientError::ConnectionFailure,
            )) => {
                // An idle HTTP/2 standby channel whose remote pod restarted during an
                // earlier rolling upgrade reports one transport EOF before Tower's
                // reconnect layer dials the fresh socket. Probe once more on the
                // reconnected channel while keeping identity mismatches fail-closed.
                self.verify_active_contract_inner(expected, metadata, false)
                    .await
            }
            Err(err) => Err(err),
        }
    }

    async fn verify_active_contract_inner(
        &mut self,
        expected: &PinnedContractIdentity,
        metadata: &CallMetadata,
        allow_ancestor_wait: bool,
    ) -> Result<(), ApplicationClientError> {
        if expected.database.is_empty() || expected.lineage.is_empty() || expected.version == 0 {
            return Err(ApplicationClientError::InvalidInput);
        }
        let seed_id =
            generate_request_id().map_err(|_| ApplicationClientError::IdentifierUnavailable)?;
        let sb = seed_id.as_bytes();
        let jitter_seed =
            u64::from_le_bytes([sb[0], sb[1], sb[2], sb[3], sb[4], sb[5], sb[6], sb[7]]);
        let mut deadline: Option<tokio::time::Instant> = None;
        let mut poll_index: u32 = 0;
        let mut saw_locked_ancestor = false;
        loop {
            match self.verify_active_contract_once(expected, metadata).await {
                Ok(ContractReadiness::Ready) => return Ok(()),
                Ok(ContractReadiness::ActiveIsLockedAncestor) => {
                    if !allow_ancestor_wait || expected.startup_contract_wait.is_zero() {
                        return Err(ApplicationClientError::InvalidResponse);
                    }
                    saw_locked_ancestor = true;
                    let wait_deadline = *deadline.get_or_insert_with(|| {
                        tokio::time::Instant::now() + expected.startup_contract_wait
                    });
                    let now = tokio::time::Instant::now();
                    if now >= wait_deadline {
                        return Err(ApplicationClientError::InvalidResponse);
                    }
                    let delay = crate::command::overloaded_backoff(jitter_seed, poll_index)
                        .min(wait_deadline.saturating_duration_since(now));
                    poll_index = poll_index.saturating_add(1);
                    if !delay.is_zero() {
                        crate::command::apply_overloaded_backoff(delay).await;
                    }
                }
                Err(ApplicationClientError::Client(client_err))
                    if saw_locked_ancestor
                        && crate::command::requires_retry_backoff(&client_err) =>
                {
                    let Some(wait_deadline) = deadline else {
                        return Err(ApplicationClientError::Client(client_err));
                    };
                    let now = tokio::time::Instant::now();
                    if now >= wait_deadline {
                        return Err(ApplicationClientError::Client(client_err));
                    }
                    let delay = crate::command::overloaded_backoff(jitter_seed, poll_index)
                        .min(wait_deadline.saturating_duration_since(now));
                    poll_index = poll_index.saturating_add(1);
                    if !delay.is_zero() {
                        crate::command::apply_overloaded_backoff(delay).await;
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn verify_active_contract_once(
        &mut self,
        expected: &PinnedContractIdentity,
        metadata: &CallMetadata,
    ) -> Result<ContractReadiness, ApplicationClientError> {
        let request_id = Vec::from(
            generate_request_id()
                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?
                .into_bytes(),
        );
        let response = if let Some(scripted) = &self.scripted {
            let queued = scripted
                .active_contract_sequence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pop_front();
            match queued {
                Some(next) => {
                    *scripted
                        .active_contract
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(next.clone());
                    next
                }
                None => scripted
                    .active_contract
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
                    .ok_or(ClientError::ConnectionFailure)?,
            }
        } else {
            self.inner
                .get_active_contract(v1::GetActiveContractRequest { request_id }, metadata)
                .await?
        };
        let Some(v1::get_active_contract_response::Result::Present(contract)) = response.result
        else {
            return Err(ApplicationClientError::InvalidResponse);
        };
        if response.database_alias != expected.database
            || contract.contract_lineage != expected.lineage
        {
            return Err(ApplicationClientError::InvalidResponse);
        }
        if contract.contract_version == expected.version {
            if contract.bundle_hash.as_slice() != expected.bundle_hash {
                return Err(ApplicationClientError::InvalidResponse);
            }
            return Ok(ContractReadiness::Ready);
        }
        let serving_floor = contract
            .serving_floor_version
            .filter(|floor| *floor > 0)
            .unwrap_or(contract.contract_version);
        if serving_floor <= expected.version && expected.version < contract.contract_version {
            let retained_hash = self
                .get_contract_version_bundle_hash(&expected.lineage, expected.version, metadata)
                .await?;
            if retained_hash != expected.bundle_hash {
                return Err(ApplicationClientError::InvalidResponse);
            }
            return Ok(ContractReadiness::Ready);
        }
        if contract.contract_version < expected.version
            && expected.ancestry.iter().any(|(version, bundle_hash)| {
                *version == contract.contract_version
                    && contract.bundle_hash.as_slice() == bundle_hash.as_slice()
            })
        {
            return Ok(ContractReadiness::ActiveIsLockedAncestor);
        }
        Err(ApplicationClientError::InvalidResponse)
    }

    async fn describe_active_contract_identity(
        &mut self,
        requested_version: Option<u64>,
        metadata: &CallMetadata,
    ) -> Result<Option<ActiveContractIdentity>, ApplicationClientError> {
        let request_id = Vec::from(
            generate_request_id()
                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?
                .into_bytes(),
        );
        let response = if let Some(scripted) = &self.scripted {
            scripted
                .active_contract
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or(ClientError::ConnectionFailure)?
        } else {
            self.inner
                .get_active_contract(v1::GetActiveContractRequest { request_id }, metadata)
                .await?
        };
        let contract = match response.result {
            Some(v1::get_active_contract_response::Result::Present(contract)) => contract,
            Some(v1::get_active_contract_response::Result::Absent(_)) => return Ok(None),
            None => return Err(ApplicationClientError::InvalidResponse),
        };
        let active_bundle_hash: [u8; 32] = contract
            .bundle_hash
            .as_slice()
            .try_into()
            .map_err(|_| ApplicationClientError::InvalidResponse)?;
        let serving_floor = contract
            .serving_floor_version
            .filter(|floor| *floor > 0)
            .unwrap_or(contract.contract_version);
        if let Some(version) = requested_version
            && serving_floor <= version
            && version < contract.contract_version
        {
            let retained_hash = self
                .get_contract_version_bundle_hash(&contract.contract_lineage, version, metadata)
                .await?;
            return Ok(Some(ActiveContractIdentity {
                database_alias: response.database_alias,
                contract_lineage: contract.contract_lineage,
                contract_version: version,
                bundle_hash: retained_hash,
                serving_floor_version: serving_floor,
            }));
        }
        Ok(Some(ActiveContractIdentity {
            database_alias: response.database_alias,
            contract_lineage: contract.contract_lineage,
            contract_version: contract.contract_version,
            bundle_hash: active_bundle_hash,
            serving_floor_version: serving_floor,
        }))
    }

    async fn get_contract_version_bundle_hash(
        &mut self,
        lineage: &str,
        version: u64,
        metadata: &CallMetadata,
    ) -> Result<[u8; 32], ApplicationClientError> {
        if let Some(scripted) = &self.scripted {
            return scripted
                .contract_versions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&version)
                .copied()
                .ok_or(ApplicationClientError::InvalidResponse);
        }
        let request_id = Vec::from(
            generate_request_id()
                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?
                .into_bytes(),
        );
        let response = self
            .inner
            .get_contract_version(
                v1::GetContractVersionRequest {
                    request_id,
                    contract_lineage: lineage.to_owned(),
                    contract_version: version,
                },
                metadata,
            )
            .await?;
        let Some(v1::get_contract_version_response::Result::Found(summary)) = response.result
        else {
            return Err(ApplicationClientError::InvalidResponse);
        };
        if summary.contract_lineage != lineage || summary.contract_version != version {
            return Err(ApplicationClientError::InvalidResponse);
        }
        summary
            .bundle_hash
            .as_slice()
            .try_into()
            .map_err(|_| ApplicationClientError::InvalidResponse)
    }

    /// Submits through the one shared recovery routine,
    /// [`RiffDbClient::execute_with_retry`]. A scripted peer is driven by
    /// that same routine, one scripted result per submission.
    async fn execute_with_retry(
        &mut self,
        command: &IdempotentCommand,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<v1::ExecuteCommandResponse, ClientError> {
        if let Some(scripted) = &self.scripted {
            return crate::client::execute_recovering_attempts(
                &mut ScriptedRecovery(scripted),
                command,
                AttemptBudget::new(1).unwrap_or(attempts),
                metadata,
                &mut crate::SystemIdSource::new(),
            )
            .await;
        }
        self.inner
            .execute_with_retry(command, attempts, metadata)
            .await
    }

    async fn execute_named_application_query_wire(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<app_v1::ExecuteQueryResponse, ApplicationClientError> {
        if let Some(scripted) = &self.scripted {
            scripted
                .recorded_queries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((
                    query.name.clone(),
                    query.minimum_application_head,
                    query.admission_head_consistency,
                ));
            let response = scripted
                .queries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pop_front()
                .unwrap_or(Err(ClientError::ConnectionFailure))?;
            validate_query_response_identity(
                &response,
                &query.contract,
                &query.name,
                query.module_hash,
                query.expected_plan_hash,
            )?;
            return Ok(response);
        }
        self.inner
            .execute_named_application_query_wire(query, metadata)
            .await
    }

    async fn execute_named_application_query_wire_with_retry(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<app_v1::ExecuteQueryResponse, ApplicationClientError> {
        let max_submissions = query.maximum_attempts.maximum_submissions().max(1);
        let mut query = Some(query);
        let mut jitter_seed: Option<u64> = None;
        let mut retry_index = 0_u32;
        for attempt in 0..max_submissions {
            let attempt_query = if attempt + 1 == max_submissions {
                match query.take() {
                    Some(query) => query,
                    None => return Err(ApplicationClientError::IdentifierUnavailable),
                }
            } else {
                match query.as_ref() {
                    Some(query) => query.clone(),
                    None => return Err(ApplicationClientError::IdentifierUnavailable),
                }
            };
            match self
                .execute_named_application_query_wire(attempt_query, metadata)
                .await
            {
                Ok(response) => return Ok(response),
                Err(error)
                    if attempt + 1 < max_submissions
                        && query_error_requires_backoff_retry(&error) =>
                {
                    let seed = match jitter_seed {
                        Some(seed) => seed,
                        None => {
                            let seed_id = generate_request_id()
                                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?;
                            let sb = seed_id.as_bytes();
                            let seed = u64::from_le_bytes([
                                sb[0], sb[1], sb[2], sb[3], sb[4], sb[5], sb[6], sb[7],
                            ]);
                            jitter_seed = Some(seed);
                            seed
                        }
                    };
                    let delay = crate::command::overloaded_backoff(seed, retry_index);
                    // A retry that could not start before the caller's
                    // deadline returns the last answer instead of sleeping
                    // past it.
                    if metadata.request_deadline().is_some_and(|deadline| {
                        Instant::now()
                            .checked_add(delay)
                            .is_none_or(|wake| wake >= deadline)
                    }) {
                        return Err(error);
                    }
                    retry_index = retry_index.saturating_add(1);
                    crate::command::apply_overloaded_backoff(delay).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(ApplicationClientError::IdentifierUnavailable)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CursorOrigin {
    Primary,
    Replica(usize),
}

struct TopologyState {
    initial_active: PeerClient,
    promoted_active: Option<PeerClient>,
    standby: Vec<PeerClient>,
    /// Every identity verified through this topology, oldest first. Several
    /// applications may share one topology, so this is never one slot.
    pinned_contracts: Vec<PinnedContractIdentity>,
    cursor_affinity: std::collections::VecDeque<(String, CursorOrigin)>,
}

struct ClientTopology {
    state: Mutex<TopologyState>,
    read_replicas: Vec<PeerClient>,
    next_replica: AtomicUsize,
}

impl ClientTopology {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, TopologyState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lookup_cursor_affinity(&self, cursor: Option<&str>) -> Option<CursorOrigin> {
        let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
        self.lock_state()
            .cursor_affinity
            .iter()
            .rev()
            .find_map(|(stored, origin)| (stored == cursor).then_some(*origin))
    }

    fn record_cursor_affinity(&self, cursor: Option<&str>, origin: CursorOrigin) {
        let Some(cursor) = cursor.filter(|cursor| !cursor.is_empty()) else {
            return;
        };
        let mut state = self.lock_state();
        if let Some(pos) = state
            .cursor_affinity
            .iter()
            .position(|(stored, _)| stored == cursor)
        {
            state.cursor_affinity.remove(pos);
        }
        if state.cursor_affinity.len() >= 1_024 {
            state.cursor_affinity.pop_front();
        }
        state.cursor_affinity.push_back((cursor.to_owned(), origin));
    }
}

/// Application-only client facade.
///
/// This type deliberately has no accessor for its kernel client. Stable
/// application code can execute name-addressed commands and exact named
/// queries, but cannot construct raw entity/index requests through this
/// surface.
#[derive(Clone)]
pub struct StableApplicationClient {
    pub(crate) inner: RiffDbClient,
    scripted: Option<Arc<ScriptedPeer>>,
    peer_token: Arc<()>,
    pinned_contract: Option<PinnedContractIdentity>,
    startup_contract_wait: Duration,
    topology: Option<Arc<ClientTopology>>,
    request_timeout: Duration,
}

/// Logical deadline of one query when the caller supplies none: the
/// first-party transports' default per-request timeout.
const DEFAULT_QUERY_DEADLINE: Duration = Duration::from_secs(30);

/// Largest share of a query's deadline a routed read-after-commit attempt may
/// spend on a read replica before falling back to the primary.
///
/// A follower holds such a read until its applied frontier reaches the floor.
/// In the local release shake-down a caught-up follower answered those reads
/// in 48 ms at the median; 250 ms covers that with fivefold headroom, while a
/// lagging replica costs a routed read at most a quarter of a second before
/// the primary, whose acknowledged commits are always visible, answers.
const MAX_ROUTED_REPLICA_FRESHNESS_WAIT: Duration = Duration::from_millis(250);

/// The replica share of one routed read-after-commit query: a quarter of the
/// time remaining, capped at [`MAX_ROUTED_REPLICA_FRESHNESS_WAIT`].
fn routed_replica_share(deadline: Instant) -> Duration {
    (deadline.saturating_duration_since(Instant::now()) / 4).min(MAX_ROUTED_REPLICA_FRESHNESS_WAIT)
}

fn validate_loopback_cleartext_endpoint(endpoint: &str) -> Result<(), ClientError> {
    if endpoint.is_empty()
        || endpoint.len() > 512
        || !endpoint.is_ascii()
        || endpoint.bytes().any(|byte| byte.is_ascii_whitespace())
    {
        return Err(ClientError::ConnectionFailure);
    }
    let authority = endpoint
        .strip_prefix("http://")
        .ok_or(ClientError::ConnectionFailure)?;
    if authority.contains(['/', '?', '#', '@']) {
        return Err(ClientError::ConnectionFailure);
    }
    let (address, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, port) = bracketed
            .split_once("]:")
            .ok_or(ClientError::ConnectionFailure)?;
        if host.is_empty() || port.contains(':') {
            return Err(ClientError::ConnectionFailure);
        }
        let address = host
            .parse::<std::net::Ipv6Addr>()
            .map(std::net::IpAddr::V6)
            .map_err(|_| ClientError::ConnectionFailure)?;
        (address, port)
    } else {
        let (host, port) = authority
            .split_once(':')
            .ok_or(ClientError::ConnectionFailure)?;
        if host.is_empty() || port.contains(':') {
            return Err(ClientError::ConnectionFailure);
        }
        let address = host
            .parse::<std::net::Ipv4Addr>()
            .map(std::net::IpAddr::V4)
            .map_err(|_| ClientError::ConnectionFailure)?;
        (address, port)
    };
    if !address.is_loopback()
        || port.is_empty()
        || (port.starts_with('0') && port.len() > 1)
        || !port.bytes().all(|byte| byte.is_ascii_digit())
        || port.parse::<u16>().ok().filter(|port| *port != 0).is_none()
    {
        return Err(ClientError::ConnectionFailure);
    }
    Ok(())
}

fn validate_loopback_cleartext_uri(uri: &tonic::codegen::http::Uri) -> Result<(), ClientError> {
    if uri.scheme_str() != Some("http") {
        return Err(ClientError::ConnectionFailure);
    }
    if uri
        .path_and_query()
        .is_some_and(|path_and_query| path_and_query.as_str() != "/")
    {
        return Err(ClientError::ConnectionFailure);
    }
    let authority = uri.authority().ok_or(ClientError::ConnectionFailure)?;
    if authority.as_str().contains('@') {
        return Err(ClientError::ConnectionFailure);
    }
    let host = uri.host().ok_or(ClientError::ConnectionFailure)?;
    let trimmed_host = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host);
    let address = trimmed_host
        .parse::<std::net::IpAddr>()
        .map_err(|_| ClientError::ConnectionFailure)?;
    if !address.is_loopback() || uri.port_u16().filter(|port| *port != 0).is_none() {
        return Err(ClientError::ConnectionFailure);
    }
    Ok(())
}

impl StableApplicationClient {
    /// Connects the application-only facade through mandatory explicit TLS
    /// trust and exact peer-name verification.
    pub async fn connect_verified_tls(config: &TlsClientConfig) -> Result<Self, ClientError> {
        Ok(Self::from_client(
            RiffDbClient::connect_verified_tls(config).await?,
        ))
    }

    /// Connects with verified TLS and a caller-owned remote request ceiling.
    ///
    /// The ceiling must be positive and at most 310 seconds. Driver hosts
    /// use a higher remote ceiling so their own checked invocation deadline
    /// governs submitted operations.
    pub async fn connect_verified_tls_with_request_timeout(
        config: &TlsClientConfig,
        request_timeout: Duration,
    ) -> Result<Self, ClientError> {
        let inner = crate::VerifiedTlsConnector::new(config.clone())?
            .connect_with_request_timeout(request_timeout)
            .await?;
        let mut client = Self::from_client(inner);
        client.request_timeout = request_timeout;
        Ok(client)
    }

    /// Connects the application facade from one bounded loopback cleartext URI
    /// without exposing the transport package to application code.
    ///
    /// Remote endpoints must connect through [`Self::connect_verified_tls`].
    pub async fn connect_uri(endpoint: String) -> Result<Self, ClientError> {
        validate_loopback_cleartext_endpoint(&endpoint)?;
        let endpoint = Endpoint::from_shared(endpoint)
            .map_err(|_| ClientError::ConnectionFailure)?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30));
        Self::connect(endpoint).await
    }

    /// Connects the application facade over one reusable loopback HTTP/2 channel.
    ///
    /// Remote endpoints must connect through [`Self::connect_verified_tls`].
    pub async fn connect(endpoint: Endpoint) -> Result<Self, ClientError> {
        validate_loopback_cleartext_uri(endpoint.uri())?;
        Ok(Self {
            inner: RiffDbClient::connect(endpoint).await?,
            scripted: None,
            peer_token: Arc::new(()),
            pinned_contract: None,
            startup_contract_wait: DEFAULT_STARTUP_CONTRACT_WAIT,
            topology: None,
            request_timeout: DEFAULT_QUERY_DEADLINE,
        })
    }

    /// Constructs the application facade over an existing channel.
    #[must_use]
    pub fn from_channel(channel: Channel) -> Self {
        Self::from_client(RiffDbClient::from_channel(channel))
    }

    fn from_client(inner: RiffDbClient) -> Self {
        Self {
            inner,
            scripted: None,
            peer_token: Arc::new(()),
            pinned_contract: None,
            startup_contract_wait: DEFAULT_STARTUP_CONTRACT_WAIT,
            topology: None,
            request_timeout: DEFAULT_QUERY_DEADLINE,
        }
    }

    /// Configures the bounded readiness wait (`<= 300s`, default `30s`) applied
    /// when `verify_active_contract_with_ancestry` observes an active contract
    /// that is a verified locked ancestor of this client's contract version.
    #[must_use]
    pub fn with_startup_contract_wait(mut self, wait: Duration) -> Self {
        self.startup_contract_wait = wait.min(MAX_STARTUP_CONTRACT_WAIT);
        self
    }

    /// Returns the configured bounded startup contract readiness wait.
    #[must_use]
    pub const fn startup_contract_wait(&self) -> Duration {
        self.startup_contract_wait
    }

    #[doc(hidden)]
    #[must_use]
    pub fn scripted_for_test(active_contract: v1::GetActiveContractResponse) -> Self {
        let scripted = Arc::new(ScriptedPeer {
            active_contract: Mutex::new(Some(active_contract)),
            ..ScriptedPeer::default()
        });
        Self {
            inner: RiffDbClient::from_channel(
                Endpoint::from_static("http://127.0.0.1:9").connect_lazy(),
            ),
            scripted: Some(scripted),
            peer_token: Arc::new(()),
            pinned_contract: None,
            startup_contract_wait: DEFAULT_STARTUP_CONTRACT_WAIT,
            topology: None,
            request_timeout: DEFAULT_QUERY_DEADLINE,
        }
    }

    #[doc(hidden)]
    #[must_use]
    pub fn push_scripted_active_contract(self, response: v1::GetActiveContractResponse) -> Self {
        if let Some(scripted) = &self.scripted {
            scripted
                .active_contract_sequence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push_back(response);
        }
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn insert_scripted_contract_version(self, version: u64, bundle_hash: [u8; 32]) -> Self {
        if let Some(scripted) = &self.scripted {
            scripted
                .contract_versions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(version, bundle_hash);
        }
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn push_scripted_outcome(
        self,
        result: Result<v1::GetOutcomeResponse, ClientError>,
    ) -> Self {
        if let Some(scripted) = &self.scripted {
            scripted
                .outcomes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push_back(result);
        }
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn scripted_outcome_lookups(&self) -> Vec<v1::ExecuteCommandRequest> {
        self.scripted
            .as_ref()
            .map(|scripted| {
                scripted
                    .recorded_outcome_lookups
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            })
            .unwrap_or_default()
    }

    #[doc(hidden)]
    #[must_use]
    pub fn push_scripted_command(
        self,
        result: Result<v1::ExecuteCommandResponse, ClientError>,
    ) -> Self {
        if let Some(scripted) = &self.scripted {
            scripted
                .commands
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push_back(result);
        }
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn push_scripted_query(
        self,
        result: Result<app_v1::ExecuteQueryResponse, ClientError>,
    ) -> Self {
        if let Some(scripted) = &self.scripted {
            scripted
                .queries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push_back(result);
        }
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn scripted_command_inputs(&self) -> Vec<Option<v1::Value>> {
        self.scripted
            .as_ref()
            .map(|scripted| {
                scripted
                    .recorded_command_inputs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            })
            .unwrap_or_default()
    }

    #[doc(hidden)]
    #[must_use]
    pub fn scripted_queries(&self) -> Vec<(String, Option<u64>, bool)> {
        self.scripted
            .as_ref()
            .map(|scripted| {
                scripted
                    .recorded_queries
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            })
            .unwrap_or_default()
    }

    fn peer_client(&self) -> PeerClient {
        PeerClient {
            inner: self.inner.clone(),
            scripted: self.scripted.clone(),
            peer_token: Arc::clone(&self.peer_token),
        }
    }

    /// Attaches up to 4 standby channels for automatic
    /// contract-verified failover when the primary is fenced or unreachable.
    pub fn with_standby_clients(
        mut self,
        standby: Vec<Self>,
    ) -> Result<Self, ApplicationClientError> {
        if standby.len() > MAX_STANDBY_CLIENTS {
            return Err(ApplicationClientError::InvalidInput);
        }
        let standby_peers: Vec<PeerClient> = standby
            .into_iter()
            .map(|client| client.peer_client())
            .collect();
        let current_peer = self.peer_client();
        let pinned_contracts = self.pinned_contracts();
        let (initial_active, promoted_active, read_replicas) = match self.topology.take() {
            Some(existing) => {
                let state = existing.lock_state();
                (
                    state.initial_active.clone(),
                    state.promoted_active.clone(),
                    existing.read_replicas.clone(),
                )
            }
            None => (current_peer, None, Vec::new()),
        };
        if standby_peers.is_empty() && read_replicas.is_empty() && promoted_active.is_none() {
            self.topology = None;
        } else {
            self.topology = Some(Arc::new(ClientTopology {
                state: Mutex::new(TopologyState {
                    initial_active,
                    promoted_active,
                    standby: standby_peers,
                    pinned_contracts,
                    cursor_affinity: std::collections::VecDeque::new(),
                }),
                read_replicas,
                next_replica: AtomicUsize::new(0),
            }));
        }
        Ok(self)
    }

    /// Attaches up to 4 follower read-replica channels
    /// for eligible read queries with automatic primary fallback.
    pub fn with_read_replica_clients(
        mut self,
        replicas: Vec<Self>,
    ) -> Result<Self, ApplicationClientError> {
        if replicas.len() > MAX_READ_REPLICA_CLIENTS {
            return Err(ApplicationClientError::InvalidInput);
        }
        let read_replicas: Vec<PeerClient> = replicas
            .into_iter()
            .map(|client| client.peer_client())
            .collect();
        let current_peer = self.peer_client();
        let pinned_contracts = self.pinned_contracts();
        let (initial_active, promoted_active, standby) = match self.topology.take() {
            Some(existing) => {
                let state = existing.lock_state();
                (
                    state.initial_active.clone(),
                    state.promoted_active.clone(),
                    state.standby.clone(),
                )
            }
            None => (current_peer, None, Vec::new()),
        };
        if standby.is_empty() && read_replicas.is_empty() && promoted_active.is_none() {
            self.topology = None;
        } else {
            self.topology = Some(Arc::new(ClientTopology {
                state: Mutex::new(TopologyState {
                    initial_active,
                    promoted_active,
                    standby,
                    pinned_contracts,
                    cursor_affinity: std::collections::VecDeque::new(),
                }),
                read_replicas,
                next_replica: AtomicUsize::new(0),
            }));
        }
        Ok(self)
    }

    /// Returns the number of remaining standby channels configured on this facade.
    #[must_use]
    pub fn standby_client_count(&self) -> usize {
        self.topology
            .as_ref()
            .map_or(0, |topology| topology.lock_state().standby.len())
    }

    /// Returns the number of read-replica channels configured on this facade.
    #[must_use]
    pub fn read_replica_client_count(&self) -> usize {
        self.topology
            .as_ref()
            .map_or(0, |topology| topology.read_replicas.len())
    }

    /// Shares the topology state (failover active peer, read-replica round-robin,
    /// and cursor affinity) from `template` while keeping this client's own
    /// underlying primary channel for steady-state pooled concurrency.
    #[doc(hidden)]
    pub fn share_topology_from(&mut self, template: &Self) {
        self.topology = template.topology.clone();
    }

    fn sync_active_from_topology(&mut self) {
        if let Some(topology) = &self.topology {
            let state = topology.lock_state();
            if let Some(promoted) = &state.promoted_active {
                self.inner = promoted.inner.clone();
                self.scripted = promoted.scripted.clone();
                self.peer_token = Arc::clone(&promoted.peer_token);
            }
        }
    }

    /// Every identity verified through this facade or its shared topology,
    /// oldest first.
    fn pinned_contracts(&self) -> Vec<PinnedContractIdentity> {
        let mut pins = self
            .topology
            .as_ref()
            .map(|topology| topology.lock_state().pinned_contracts.clone())
            .unwrap_or_default();
        if pins.is_empty()
            && let Some(own) = &self.pinned_contract
        {
            pins.push(own.clone());
        }
        pins
    }

    /// The verified identity that governs one call (see [`PinSelector`]).
    fn pinned_contract_for(&self, selector: PinSelector<'_>) -> Option<PinnedContractIdentity> {
        selector.select(&self.pinned_contracts())
    }

    fn standby_candidates(
        &self,
        selector: PinSelector<'_>,
    ) -> (Vec<PeerClient>, Option<PinnedContractIdentity>) {
        let standby = self
            .topology
            .as_ref()
            .map(|topology| topology.lock_state().standby.clone())
            .unwrap_or_default();
        (standby, self.pinned_contract_for(selector))
    }

    fn promote_standby_candidate(&mut self, promoted: PeerClient) {
        self.inner = promoted.inner.clone();
        self.scripted = promoted.scripted.clone();
        self.peer_token = Arc::clone(&promoted.peer_token);
        if let Some(topology) = &self.topology {
            let mut state = topology.lock_state();
            let current_active_token = state
                .promoted_active
                .as_ref()
                .map_or(&state.initial_active.peer_token, |active| {
                    &active.peer_token
                });
            if Arc::ptr_eq(current_active_token, &promoted.peer_token) {
                return;
            }
            let Some(pos) = state
                .standby
                .iter()
                .position(|candidate| Arc::ptr_eq(&candidate.peer_token, &promoted.peer_token))
            else {
                return;
            };
            state.standby.remove(pos);
            let demoted = state
                .promoted_active
                .replace(promoted)
                .unwrap_or_else(|| state.initial_active.clone());
            if !state
                .standby
                .iter()
                .any(|candidate| Arc::ptr_eq(&candidate.peer_token, &demoted.peer_token))
            {
                state.standby.push(demoted);
            }
        }
    }

    /// Opens the optional bounded multiplexed application transport against
    /// one exact generated application identity. Unary transport remains the
    /// default until this explicit operation succeeds.
    pub async fn open_bounded_session(
        &mut self,
        identity: crate::ApplicationSessionIdentity,
        metadata: &CallMetadata,
    ) -> Result<(), ApplicationClientError> {
        self.sync_active_from_topology();
        self.inner
            .enable_bounded_application_session(identity, metadata.clone())
            .await?;
        Ok(())
    }

    /// Reports whether this facade explicitly selected the bounded session.
    #[must_use]
    pub const fn bounded_session_enabled(&self) -> bool {
        self.inner.bounded_application_session_enabled()
    }

    /// Explicitly closes the optional bounded session and returns this facade
    /// to unary transport. In-flight operations are released under the same
    /// uncertainty rules as stream loss.
    pub fn close_bounded_session(&mut self) {
        self.inner.disable_bounded_application_session();
    }

    /// Proves that the authenticated remote database exposes the exact contract
    /// identity (or retains it inside `[v_floor ..= v_active]`) compiled into
    /// the application lock.
    pub async fn verify_active_contract(
        &mut self,
        database: &str,
        lineage: &str,
        version: u64,
        bundle_hash: [u8; 32],
        metadata: &CallMetadata,
    ) -> Result<(), ApplicationClientError> {
        self.verify_active_contract_with_ancestry(
            database,
            lineage,
            version,
            bundle_hash,
            &[],
            metadata,
        )
        .await
    }

    /// Proves that the authenticated remote database exposes the exact contract
    /// identity (or retains it inside `[v_floor ..= v_active]`), waiting up to
    /// [`Self::startup_contract_wait`] if the active contract is one of the
    /// verified locked ancestors in `ancestry`.
    pub async fn verify_active_contract_with_ancestry(
        &mut self,
        database: &str,
        lineage: &str,
        version: u64,
        bundle_hash: [u8; 32],
        ancestry: &[(u64, [u8; 32])],
        metadata: &CallMetadata,
    ) -> Result<(), ApplicationClientError> {
        if ancestry.len() > 64 {
            return Err(ApplicationClientError::InvalidInput);
        }
        self.sync_active_from_topology();
        let expected = PinnedContractIdentity {
            database: database.to_owned(),
            lineage: lineage.to_owned(),
            version,
            bundle_hash,
            ancestry: ancestry.to_vec(),
            startup_contract_wait: self.startup_contract_wait,
        };
        self.peer_client()
            .verify_active_contract(&expected, metadata)
            .await?;
        self.pinned_contract = Some(expected.clone());
        if let Some(topology) = &self.topology {
            record_pinned_contract(&mut topology.lock_state().pinned_contracts, expected);
        }
        Ok(())
    }

    /// Queries the remote peer's authoritative active (or retained serving-window)
    /// contract identity for direct in-process handshake verification (`ADR-0454`).
    #[doc(hidden)]
    pub async fn describe_active_contract_identity(
        &mut self,
        requested_version: Option<u64>,
        metadata: &CallMetadata,
    ) -> Result<Option<ActiveContractIdentity>, ApplicationClientError> {
        self.sync_active_from_topology();
        self.peer_client()
            .describe_active_contract_identity(requested_version, metadata)
            .await
    }

    /// Reads and validates the symbolic feature catalog for one exact contract.
    ///
    /// This application-only view deliberately omits catalog symbols, numeric
    /// identities, raw IR, and capability details. An unavailable feature is
    /// explicit and never authorizes a client-side fallback.
    pub async fn preflight_application_features(
        &mut self,
        contract: ApplicationContract,
        metadata: &CallMetadata,
    ) -> Result<ApplicationCatalogPreflight, ApplicationClientError> {
        self.sync_active_from_topology();
        let expected = contract.clone();
        let request_id = Vec::from(
            generate_request_id()
                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?
                .into_bytes(),
        );
        let response = self
            .inner
            .get_application_catalog(
                app_v1::GetApplicationCatalogRequest {
                    contract: lower_contract(contract),
                    limit: 1,
                    cursor: None,
                    request_id,
                },
                metadata,
            )
            .await?;
        raise_application_catalog_preflight(response, &expected)
    }

    /// Inspects one compiler-declared production vector field through the
    /// symbolic, policy-filtered application operation.
    pub async fn inspect_vector_state(
        &mut self,
        request: VectorStateInspection,
        metadata: &CallMetadata,
    ) -> Result<VectorStateInspectionResult, ApplicationClientError> {
        self.sync_active_from_topology();
        request.validate()?;
        let request_id = Vec::from(
            generate_request_id()
                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?
                .into_bytes(),
        );
        let response = self
            .inner
            .inspect_vector_state(
                app_v1::InspectVectorStateRequest {
                    contract: lower_contract(request.contract),
                    entity: request.entity,
                    field: request.field,
                    partition: Some(lower_value(request.partition)?),
                    kind: match request.kind {
                        VectorStateInspectionKind::Stale => {
                            app_v1::VectorStateInspectionKind::StaleEntities as i32
                        }
                        VectorStateInspectionKind::OutdatedModel => {
                            app_v1::VectorStateInspectionKind::OutdatedModelEntities as i32
                        }
                    },
                    page: Some(v1::PageRequest {
                        limit: Some(request.limit),
                        cursor: request.cursor,
                    }),
                    request_id,
                },
                metadata,
            )
            .await?;
        VectorStateInspectionResult::try_from(response)
    }

    /// Executes one exact named module query.
    pub async fn execute_named_query(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<NamedQueryResult, ApplicationClientError> {
        let shared = self.execute_named_query_shared(query, metadata).await?;
        Ok(Arc::unwrap_or_clone(shared))
    }

    /// Executes one exact named module query and returns a shared reference-counted
    /// result without deep-cloning cached result maps.
    #[doc(hidden)]
    pub async fn execute_named_query_shared(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<Arc<NamedQueryResult>, ApplicationClientError> {
        let (response, captured_wire) =
            with_client_wire_carrier(self.execute_named_query_wire(query, metadata)).await;
        raise_query_result_shared_from_client_wire(response?, captured_wire)
    }

    /// Executes one named query while retaining its validated negotiated wire
    /// arm for first-party generated-language adapters.
    #[doc(hidden)]
    pub async fn execute_named_query_wire(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<app_v1::ExecuteQueryResponse, ApplicationClientError> {
        self.route_named_query(query, metadata, &mut None).await
    }

    async fn route_named_query(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
        origin: &mut Option<CursorOrigin>,
    ) -> Result<app_v1::ExecuteQueryResponse, ApplicationClientError> {
        // One logical deadline for every attempt, sent as `grpc-timeout` so a
        // server-side freshness wait never outlives the caller.
        let deadline = Instant::now().checked_add(self.request_timeout).map_or(
            metadata.request_deadline(),
            |own| {
                Some(
                    metadata
                        .request_deadline()
                        .map_or(own, |caller| caller.min(own)),
                )
            },
        );
        let deadline_metadata = match deadline {
            Some(deadline) if metadata.request_deadline() != Some(deadline) => {
                std::borrow::Cow::Owned(metadata.clone().with_request_deadline(deadline))
            }
            _ => std::borrow::Cow::Borrowed(metadata),
        };
        let metadata: &CallMetadata = deadline_metadata.as_ref();
        // A stream exclusively borrows this handle. Keep its original primary
        // even if another handle promotes a standby between pages.
        if origin.is_none() {
            self.sync_active_from_topology();
        }
        if self.topology.is_none() {
            let mut active = self.peer_client();
            return active
                .execute_named_application_query_wire_with_retry(query, metadata)
                .await;
        }
        let cursor_affinity = origin.or_else(|| {
            self.topology
                .as_ref()
                .and_then(|topology| topology.lookup_cursor_affinity(query.cursor.as_deref()))
        });
        if !query.admission_head_consistency
            && let Some(topology) = &self.topology
            && !topology.read_replicas.is_empty()
        {
            let replicas = &topology.read_replicas;
            // A replica answer is checked against the identity of the
            // application issuing this query, not the last one verified.
            let pinned = self.pinned_contract_for(PinSelector::for_query(&query, metadata));
            match cursor_affinity {
                Some(CursorOrigin::Primary) => {
                    // Cursor was minted by the primary; do not route to a read
                    // replica where it would fail with CursorInvalid.
                }
                Some(CursorOrigin::Replica(replica_idx)) if replica_idx < replicas.len() => {
                    // Cursor was minted by `replicas[replica_idx]`. Never fall
                    // back to a different replica or primary on error (F-179):
                    // doing so converts a retryable error into CursorInvalid.
                    let mut replica = replicas[replica_idx].clone();
                    let response = replica
                        .execute_named_application_query_wire(query, metadata)
                        .await?;
                    if let Some(pinned) = &pinned {
                        validate_pinned_query_response(&response, pinned)?;
                    }
                    topology.record_cursor_affinity(
                        response.next_cursor.as_deref(),
                        CursorOrigin::Replica(replica_idx),
                    );
                    *origin = Some(CursorOrigin::Replica(replica_idx));
                    return Ok(response);
                }
                _ => {
                    // A read-after-commit floor may make a lagging replica
                    // wait; bound every replica attempt together by a small
                    // share of the deadline, then fall back to the primary
                    // with what remains. Reads without a floor never wait.
                    let replica_deadline = query
                        .minimum_application_head
                        .and(deadline)
                        .map(|deadline| Instant::now() + routed_replica_share(deadline));
                    let replica_metadata = match replica_deadline {
                        Some(share) => metadata.clone().with_request_deadline(share),
                        None => metadata.clone(),
                    };
                    let start =
                        topology.next_replica.fetch_add(1, Ordering::Relaxed) % replicas.len();
                    for offset in 0..replicas.len() {
                        let replica_idx = (start + offset) % replicas.len();
                        let mut replica = replicas[replica_idx].clone();
                        let attempt = replica
                            .execute_named_application_query_wire(query.clone(), &replica_metadata);
                        let result = match replica_deadline {
                            Some(share) => match tokio::time::timeout_at(
                                tokio::time::Instant::from_std(share),
                                attempt,
                            )
                            .await
                            {
                                Ok(result) => result,
                                // The share is spent: the primary answers.
                                Err(_) => break,
                            },
                            None => attempt.await,
                        };
                        match result {
                            Ok(response) => {
                                if let Some(pinned) = &pinned {
                                    validate_pinned_query_response(&response, pinned)?;
                                }
                                topology.record_cursor_affinity(
                                    response.next_cursor.as_deref(),
                                    CursorOrigin::Replica(replica_idx),
                                );
                                *origin = Some(CursorOrigin::Replica(replica_idx));
                                return Ok(response);
                            }
                            Err(error)
                                if application_query_error_allows_replica_fallback(&error)
                                    || (replica_deadline.is_some()
                                        && application_query_error_is_deadline(&error)) => {}
                            Err(error) => return Err(error),
                        }
                        if replica_deadline.is_some_and(|share| Instant::now() >= share) {
                            break;
                        }
                    }
                }
            }
        }
        let mut active = self.peer_client();
        match active
            .execute_named_application_query_wire_with_retry(query.clone(), metadata)
            .await
        {
            Ok(response) => {
                if let Some(topology) = &self.topology {
                    topology.record_cursor_affinity(
                        response.next_cursor.as_deref(),
                        CursorOrigin::Primary,
                    );
                }
                *origin = Some(CursorOrigin::Primary);
                Ok(response)
            }
            Err(error) if origin.is_some() => Err(error),
            Err(primary_error) => {
                let (standby, pinned) =
                    self.standby_candidates(PinSelector::for_query(&query, metadata));
                if !standby.is_empty()
                    && matches!(
                        &primary_error,
                        ApplicationClientError::Client(error)
                            if query_error_triggers_standby_failover(error)
                    )
                {
                    let max_passes = if query.maximum_attempts.maximum_submissions() > 1 {
                        MAX_STANDBY_SWITCHOVER_PASSES
                    } else {
                        1
                    };
                    let jitter_seed = standby_jitter_seed();
                    for pass in 0..max_passes {
                        if pass > 0 {
                            let delay = crate::command::overloaded_backoff(jitter_seed, pass - 1);
                            crate::command::apply_overloaded_backoff(delay).await;
                        }
                        let mut saw_switchover_in_progress = false;
                        for mut candidate in standby.iter().cloned() {
                            if let Some(pinned) = &pinned {
                                match candidate.verify_standby_contract(pinned, metadata).await {
                                    Ok(()) => {}
                                    Err(ApplicationClientError::Client(ref err))
                                        if query_error_indicates_switchover_in_progress(err) =>
                                    {
                                        saw_switchover_in_progress = true;
                                        continue;
                                    }
                                    Err(_) => continue,
                                }
                            }
                            match candidate
                                .execute_named_application_query_wire_with_retry(
                                    query.clone(),
                                    metadata,
                                )
                                .await
                            {
                                Ok(response) => {
                                    self.promote_standby_candidate(candidate);
                                    if let Some(topology) = &self.topology {
                                        topology.record_cursor_affinity(
                                            response.next_cursor.as_deref(),
                                            CursorOrigin::Primary,
                                        );
                                    }
                                    *origin = Some(CursorOrigin::Primary);
                                    return Ok(response);
                                }
                                Err(ApplicationClientError::Client(ref error))
                                    if query_error_triggers_standby_failover(error) =>
                                {
                                    if query_error_indicates_switchover_in_progress(error) {
                                        saw_switchover_in_progress = true;
                                    }
                                }
                                Err(error) => {
                                    return Err(error);
                                }
                            }
                        }
                        if !saw_switchover_in_progress {
                            break;
                        }
                    }
                }
                Err(primary_error)
            }
        }
    }

    /// Executes and decodes one generated exact named-query shape.
    pub async fn execute_generated_query<Q: GeneratedQuery>(
        &mut self,
        query: Q,
        options: QueryOptions,
        metadata: &CallMetadata,
    ) -> Result<TypedQueryResult<Q::Output>, ApplicationClientError> {
        let query = query.named_query(options)?;
        let response = self.execute_named_query_wire(query, metadata).await?;
        decode_generated_page::<Q>(response)
    }

    /// Opens a bounded multi-page continuation stream over a named query (`ADR-0339`).
    ///
    /// Page 1 establishes the pinned snapshot identity and `application_head`;
    /// every subsequent page is verified to share the exact identity and
    /// `application_head` before release.
    #[must_use]
    pub fn stream_named_query<'a>(
        &'a mut self,
        query: NamedQuery,
        metadata: &'a CallMetadata,
    ) -> NamedQueryPageStream<'a> {
        NamedQueryPageStream::new(NamedQueryStreamClient::Stable(self), Ok(query), metadata)
    }

    /// Opens a bounded multi-page continuation stream over a generated query (`ADR-0339`).
    #[must_use]
    pub fn stream_generated_query<'a, Q: GeneratedQuery>(
        &'a mut self,
        query: Q,
        options: QueryOptions,
        metadata: &'a CallMetadata,
    ) -> GeneratedQueryPageStream<'a, Q> {
        GeneratedQueryPageStream::new(
            NamedQueryStreamClient::Stable(self),
            query,
            options,
            metadata,
        )
    }

    /// Executes one exact symbolic command with bounded uncertainty recovery.
    pub async fn execute_command(
        &mut self,
        command: ApplicationCommand,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<ApplicationCommandResult, ApplicationClientError> {
        self.sync_active_from_topology();
        let command_name = command.name.clone();
        let pin_selector = PinSelector {
            version: command.expected_contract_version,
            ..PinSelector::for_call(metadata)
        };
        let idempotent = command.into_idempotent_command()?;
        let mut active = self.peer_client();
        match active
            .execute_with_retry(&idempotent, attempts, metadata)
            .await
        {
            Ok(response) => raise_application_command_result(response),
            Err(primary_error) => {
                let (standby, pinned) = self.standby_candidates(pin_selector);
                if !standby.is_empty() && client_error_triggers_standby_failover(&primary_error) {
                    let max_passes = if attempts.maximum_submissions() > 1 {
                        MAX_STANDBY_SWITCHOVER_PASSES
                    } else {
                        1
                    };
                    let jitter_seed = standby_jitter_seed();
                    for pass in 0..max_passes {
                        if pass > 0 {
                            let delay = crate::command::overloaded_backoff(jitter_seed, pass - 1);
                            crate::command::apply_overloaded_backoff(delay).await;
                        }
                        let mut saw_switchover_in_progress = false;
                        for mut candidate in standby.iter().cloned() {
                            if let Some(pinned) = &pinned {
                                match candidate.verify_standby_contract(pinned, metadata).await {
                                    Ok(()) => {}
                                    Err(ApplicationClientError::Client(ref err))
                                        if client_error_indicates_switchover_in_progress(err) =>
                                    {
                                        saw_switchover_in_progress = true;
                                        continue;
                                    }
                                    Err(_) => continue,
                                }
                            }
                            match candidate
                                .execute_with_retry(&idempotent, attempts, metadata)
                                .await
                            {
                                Ok(response) => {
                                    self.promote_standby_candidate(candidate);
                                    return raise_application_command_result(response);
                                }
                                Err(error)
                                    if !crate::status::carries_uncertainty(&error)
                                        && client_error_triggers_standby_failover(&error) =>
                                {
                                    if client_error_indicates_switchover_in_progress(&error) {
                                        saw_switchover_in_progress = true;
                                    }
                                }
                                Err(error) => {
                                    let final_error =
                                        if crate::status::carries_uncertainty(&primary_error)
                                            || crate::status::carries_uncertainty(&error)
                                        {
                                            ClientError::OutcomeUnknown(crate::OutcomeUnknown)
                                        } else {
                                            contextualize_command_client_error(error, &command_name)
                                        };
                                    return Err(ApplicationClientError::Client(final_error));
                                }
                            }
                        }
                        if !saw_switchover_in_progress {
                            break;
                        }
                    }
                }
                let final_error = if crate::status::carries_uncertainty(&primary_error) {
                    ClientError::OutcomeUnknown(crate::OutcomeUnknown)
                } else {
                    contextualize_command_client_error(primary_error, &command_name)
                };
                Err(ApplicationClientError::Client(final_error))
            }
        }
    }

    /// Executes and decodes one generated command, then performs one exact
    /// same-key outcome lookup if transport uncertainty remains.
    pub async fn execute_generated_command<C: GeneratedCommand>(
        &mut self,
        command: &C,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<TypedCommandResult<C::Outcome>, GeneratedExecutionError> {
        self.sync_active_from_topology();
        let execution = match self
            .inner
            .execute_generated(command, attempts, metadata)
            .await
        {
            Ok(execution) => execution,
            Err(primary_error) => {
                let primary_uncertain = matches!(
                    &primary_error,
                    GeneratedExecutionError::Client(error)
                        if crate::status::carries_uncertainty(error)
                );
                let (standby, pinned) = self.standby_candidates(PinSelector::for_call(metadata));
                let mut promoted_execution = None;
                if !standby.is_empty()
                    && matches!(
                        &primary_error,
                        GeneratedExecutionError::Client(error)
                            if client_error_triggers_standby_failover(error)
                    )
                {
                    let max_passes = if attempts.maximum_submissions() > 1 {
                        MAX_STANDBY_SWITCHOVER_PASSES
                    } else {
                        1
                    };
                    let jitter_seed = standby_jitter_seed();
                    'passes: for pass in 0..max_passes {
                        if pass > 0 {
                            let delay = crate::command::overloaded_backoff(jitter_seed, pass - 1);
                            crate::command::apply_overloaded_backoff(delay).await;
                        }
                        let mut saw_switchover_in_progress = false;
                        for mut candidate in standby.iter().cloned() {
                            if let Some(pinned) = &pinned {
                                match candidate.verify_standby_contract(pinned, metadata).await {
                                    Ok(()) => {}
                                    Err(ApplicationClientError::Client(ref err))
                                        if client_error_indicates_switchover_in_progress(err) =>
                                    {
                                        saw_switchover_in_progress = true;
                                        continue;
                                    }
                                    Err(_) => continue,
                                }
                            }
                            match candidate
                                .inner
                                .execute_generated(command, attempts, metadata)
                                .await
                            {
                                Ok(execution) => {
                                    self.promote_standby_candidate(candidate);
                                    promoted_execution = Some(Ok(execution));
                                    break 'passes;
                                }
                                Err(GeneratedExecutionError::Client(ref error))
                                    if !crate::status::carries_uncertainty(error)
                                        && client_error_triggers_standby_failover(error) =>
                                {
                                    if client_error_indicates_switchover_in_progress(error) {
                                        saw_switchover_in_progress = true;
                                    }
                                }
                                Err(error) => {
                                    let standby_uncertain = matches!(
                                        &error,
                                        GeneratedExecutionError::Client(client)
                                            if crate::status::carries_uncertainty(client)
                                    );
                                    let final_error = if primary_uncertain || standby_uncertain {
                                        GeneratedExecutionError::Client(
                                            ClientError::OutcomeUnknown(crate::OutcomeUnknown),
                                        )
                                    } else {
                                        error
                                    };
                                    promoted_execution = Some(Err(final_error));
                                    break 'passes;
                                }
                            }
                        }
                        if !saw_switchover_in_progress {
                            break;
                        }
                    }
                }
                match promoted_execution {
                    Some(result) => result?,
                    None => {
                        if primary_uncertain {
                            return Err(GeneratedExecutionError::Client(
                                ClientError::OutcomeUnknown(crate::OutcomeUnknown),
                            ));
                        }
                        return Err(primary_error);
                    }
                }
            }
        };
        let (outcome, response) = execution.into_parts();
        let workflow_revisions = command
            .workflow_successor_revisions(&response)
            .map_err(GeneratedExecutionError::CommandShape)?;
        Ok(TypedCommandResult {
            outcome,
            commit_sequence: (response.commit_sequence != 0).then_some(response.commit_sequence),
            contract_version: response.contract_version,
            plan_hash: response.plan_hash.try_into().map_err(|_| {
                GeneratedExecutionError::CommandShape(
                    crate::generated::GeneratedCommandError::InvalidOutcomeShape,
                )
            })?,
            replayed: response.status
                == v1::execute_command_response::CompletionStatus::Replayed as i32,
            outcome_uri: response.outcome_uri,
            workflow_revisions,
        })
    }

    /// Executes a bounded collection of ordinary generated commands with
    /// backpressure and independently ordered per-item results.
    pub async fn execute_generated_command_batch<C>(
        &self,
        commands: Vec<C>,
        options: GeneratedBatchOptions,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<GeneratedBatchResult<C::Outcome>, GeneratedBatchError>
    where
        C: GeneratedCommand + Clone,
    {
        self.execute_generated_command_batch_with_progress(
            commands,
            options,
            attempts,
            metadata,
            |_| {},
        )
        .await
    }

    /// Executes a bounded generated-command batch and reports completion plus
    /// the largest contiguous, safely resumable input checkpoint.
    pub async fn execute_generated_command_batch_with_progress<C, F>(
        &self,
        commands: Vec<C>,
        options: GeneratedBatchOptions,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
        mut report_progress: F,
    ) -> Result<GeneratedBatchResult<C::Outcome>, GeneratedBatchError>
    where
        C: GeneratedCommand + Clone,
        F: FnMut(GeneratedBatchProgress),
    {
        options.validate(commands.len())?;
        let total = commands.len();
        let (transport_batch_size, transport_concurrency) =
            generated_transport_batch_policy(options.concurrency);
        let mut chunks = Vec::new();
        let mut chunk = Vec::with_capacity(transport_batch_size);
        for item in commands.into_iter().enumerate().skip(options.checkpoint) {
            chunk.push(item);
            if chunk.len() == transport_batch_size {
                chunks.push(std::mem::replace(
                    &mut chunk,
                    Vec::with_capacity(transport_batch_size),
                ));
            }
        }
        if !chunk.is_empty() {
            chunks.push(chunk);
        }
        let mut pending = stream::iter(chunks.into_iter().map(|chunk| {
            let client = self.clone();
            let metadata = metadata.clone();
            async move {
                client
                    .execute_generated_transport_batch(chunk, attempts, &metadata)
                    .await
            }
        }))
        .buffer_unordered(transport_concurrency);
        let mut items = Vec::with_capacity(total - options.checkpoint);
        let mut progress_state = BatchCheckpointState::new(options.checkpoint);
        while let Some(completed_chunk) = pending.next().await {
            for (index, result) in completed_chunk {
                record_generated_batch_item_completion(
                    index,
                    result,
                    total,
                    &mut progress_state,
                    &mut items,
                    &mut report_progress,
                );
            }
        }
        items.sort_by_key(|item| item.index);
        Ok(GeneratedBatchResult {
            items,
            checkpoint: progress_state.checkpoint,
        })
    }

    async fn execute_generated_transport_batch<C: GeneratedCommand + Clone>(
        &self,
        commands: Vec<(usize, C)>,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Vec<(
        usize,
        Result<TypedCommandResult<C::Outcome>, GeneratedExecutionError>,
    )> {
        let mut requests = Vec::with_capacity(commands.len());
        let mut prepared = Vec::with_capacity(commands.len());
        let mut completed = Vec::new();
        for (index, command) in commands {
            let generic = match command.idempotent_command() {
                Ok(generic) => generic,
                Err(error) => {
                    completed.push((index, Err(GeneratedExecutionError::CommandShape(error))));
                    continue;
                }
            };
            let request_id = match generate_request_id() {
                Ok(request_id) => request_id,
                Err(error) => {
                    completed.push((
                        index,
                        Err(GeneratedExecutionError::Client(
                            ClientError::IdentifierGeneration(error),
                        )),
                    ));
                    continue;
                }
            };
            requests.push(generic.request(request_id));
            prepared.push((index, command));
        }
        if prepared.is_empty() {
            return completed;
        }

        let mut client = self.inner.clone();
        let response = client
            .execute_batch(
                v1::ExecuteCommandBatchRequest { commands: requests },
                metadata,
            )
            .await;
        let Ok(response) = response else {
            // Transport-level or whole-RPC failure: re-enter every item through
            // the normal same-idempotency-key recovery path.
            let recovered: Vec<_> = stream::iter(prepared.into_iter().map(|(index, command)| {
                let mut client = self.clone();
                let metadata = metadata.clone();
                async move {
                    let result = client
                        .execute_generated_command(&command, attempts, &metadata)
                        .await;
                    (index, result)
                }
            }))
            .buffer_unordered(MAX_GENERATED_TRANSPORT_BATCH_ITEMS)
            .collect()
            .await;
            completed.extend(recovered);
            return completed;
        };

        // Prefer per-item carriage when present (ADR-0084). Older servers leave
        // items empty and only populate legacy success rows.
        if !response.items.is_empty() {
            let recovered =
                complete_batch_items_with_reentry(prepared, response.items, |index, command| {
                    let mut client = self.clone();
                    let metadata = metadata.clone();
                    async move {
                        let result = client
                            .execute_generated_command(&command, attempts, &metadata)
                            .await;
                        (index, result)
                    }
                })
                .await;
            completed.extend(recovered);
            return completed;
        }

        // Legacy items-absent path: positional zip on success rows.
        completed.extend(prepared.into_iter().zip(response.responses).map(
            |((index, command), response)| {
                let outcome = command
                    .decode_outcome(&response)
                    .map_err(GeneratedExecutionError::CommandShape);
                (
                    index,
                    outcome.and_then(|outcome| typed_command_result(&command, outcome, response)),
                )
            },
        ));
        completed
    }
}

impl RiffDbClient {
    /// Executes at most 16 ordinary idempotent commands through one transport
    /// batch while preserving independent per-item recovery.
    ///
    /// This is transport coalescing only: every item remains a separately
    /// authorized command with its own idempotency identity, commit decision,
    /// provenance, and typed outcome. Whole-RPC uncertainty and retryable item
    /// failures re-enter through [`RiffDbClient::execute_with_retry`] with the
    /// identical command input and key.
    pub async fn execute_idempotent_transport_batch_with_retry(
        &self,
        commands: Vec<IdempotentCommand>,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Vec<Result<v1::ExecuteCommandResponse, ClientError>>, IdempotentTransportBatchError>
    {
        validate_idempotent_transport_batch_len(commands.len())?;

        let mut requests = Vec::with_capacity(commands.len());
        for command in &commands {
            let request_id = match generate_request_id() {
                Ok(request_id) => request_id,
                Err(_) => {
                    // Nothing was submitted. Re-enter every immutable command
                    // through the ordinary path so request-id uncertainty is
                    // classified independently and no item is misattributed.
                    return Ok(
                        reenter_idempotent_commands(self, commands, attempts, metadata).await,
                    );
                }
            };
            requests.push(command.request(request_id));
        }

        let mut client = self.clone();
        let response = client
            .execute_batch(
                v1::ExecuteCommandBatchRequest { commands: requests },
                metadata,
            )
            .await;
        let Ok(response) = response else {
            return Ok(reenter_idempotent_commands(self, commands, attempts, metadata).await);
        };

        if response.items.is_empty() {
            return Ok(response.responses.into_iter().map(Ok).collect());
        }

        let mut resolved = Vec::with_capacity(commands.len());
        let mut reenter = Vec::new();
        for (index, (command, item)) in commands.into_iter().zip(response.items).enumerate() {
            match item.result {
                Some(v1::execute_command_batch_item::Result::Response(response)) => {
                    resolved.push((index, Ok(response)));
                }
                Some(v1::execute_command_batch_item::Result::Error(error_wire)) => {
                    match application_error_from_proto(&error_wire) {
                        Ok(error) if application_error_requires_reentry(&error) => {
                            reenter.push((index, command));
                        }
                        Ok(error) => {
                            resolved.push((index, Err(ClientError::Application(Box::new(error)))));
                        }
                        Err(_) => reenter.push((index, command)),
                    }
                }
                None => reenter.push((index, command)),
            }
        }

        if !reenter.is_empty() {
            let recovered: Vec<_> = stream::iter(reenter.into_iter().map(|(index, command)| {
                let mut client = self.clone();
                let metadata = metadata.clone();
                async move {
                    let result = client
                        .execute_with_retry(&command, attempts, &metadata)
                        .await;
                    (index, result)
                }
            }))
            .buffer_unordered(MAX_GENERATED_TRANSPORT_BATCH_ITEMS)
            .collect()
            .await;
            resolved.extend(recovered);
        }
        resolved.sort_by_key(|(index, _)| *index);
        Ok(resolved.into_iter().map(|(_, result)| result).collect())
    }
}

const fn validate_idempotent_transport_batch_len(
    item_count: usize,
) -> Result<(), IdempotentTransportBatchError> {
    if item_count == 0 {
        return Err(IdempotentTransportBatchError::Empty);
    }
    if item_count > MAX_GENERATED_TRANSPORT_BATCH_ITEMS {
        return Err(IdempotentTransportBatchError::TooManyItems);
    }
    Ok(())
}

async fn reenter_idempotent_commands(
    client: &RiffDbClient,
    commands: Vec<IdempotentCommand>,
    attempts: AttemptBudget,
    metadata: &CallMetadata,
) -> Vec<Result<v1::ExecuteCommandResponse, ClientError>> {
    stream::iter(commands.into_iter().map(|command| {
        let mut client = client.clone();
        let metadata = metadata.clone();
        async move {
            client
                .execute_with_retry(&command, attempts, &metadata)
                .await
        }
    }))
    .buffered(MAX_GENERATED_TRANSPORT_BATCH_ITEMS)
    .collect()
    .await
}

type ResolvedBatchItem<T> = (
    usize,
    Result<TypedCommandResult<T>, GeneratedExecutionError>,
);

/// One batch item scheduled for same-key re-entry.
struct ReenterCandidate<C> {
    index: usize,
    command: C,
    /// Defense-in-depth original protocol failure. Production wire validation
    /// rejects unset/undecodable item arms before this path runs; when re-entry
    /// is exhausted, this is surfaced instead of the generic re-entry error.
    protocol_failure: Option<crate::ProtocolFailure>,
}

type BatchItemResolution<C> = (
    Vec<ResolvedBatchItem<<C as GeneratedCommand>::Outcome>>,
    Vec<ReenterCandidate<C>>,
);

/// Contiguous-progress counters for a generated command batch.
struct BatchCheckpointState {
    completed: usize,
    checkpoint: usize,
    completed_after_checkpoint: BTreeSet<usize>,
}

impl BatchCheckpointState {
    /// Seeds completed/checkpoint from a retained resume checkpoint.
    fn new(checkpoint: usize) -> Self {
        Self {
            completed: checkpoint,
            checkpoint,
            completed_after_checkpoint: BTreeSet::new(),
        }
    }
}

/// Records one independent batch item result and advances the contiguous successful checkpoint.
///
/// Checkpoint advances only over contiguous successful (`Ok`) results (F-62),
/// matching `riffdb-driverd`, Go, Python, and TypeScript. Failed or uncertain
/// items stop checkpoint advancement while remaining in `items` for inspection
/// and same-key recovery.
fn record_generated_batch_item_completion<T, F>(
    index: usize,
    result: Result<TypedCommandResult<T>, GeneratedExecutionError>,
    total: usize,
    state: &mut BatchCheckpointState,
    items: &mut Vec<GeneratedBatchItem<T>>,
    report_progress: &mut F,
) where
    F: FnMut(GeneratedBatchProgress),
{
    state.completed += 1;
    if result.is_ok() {
        state.completed_after_checkpoint.insert(index);
        while state.completed_after_checkpoint.remove(&state.checkpoint) {
            state.checkpoint += 1;
        }
    }
    items.push(GeneratedBatchItem { index, result });
    report_progress(GeneratedBatchProgress {
        completed: state.completed,
        total,
        checkpoint: state.checkpoint,
    });
}

/// Classifies per-item batch carriage into terminal results and re-entry candidates.
///
/// Re-entry uses the registry-derived recovery action, not a hand-listed code set:
/// [`ApplicationRecoveryAction::Retry`] and
/// [`ApplicationRecoveryAction::ResolveWithSameIdempotencyKey`] re-enter
/// `execute_generated_command` (same idempotency key; its AttemptBudget and
/// Overloaded backoff then apply). Every other recovery action is terminal and
/// surfaces directly with zero re-entry.
///
/// Undecodable error details and unset oneof arms are **defense-in-depth**:
/// production clients reject both shapes at the kept client inbound decode
/// (`decode_public_message` inside StrictProstDecoder — no separate client
/// re-walk after decode) before an `Ok` batch response exists, so those wire
/// defects arrive as transport-level protocol failures and take the blanket
/// re-entry path. If a decoded response still reaches these arms, same-key
/// re-entry is scheduled; when that re-entry is exhausted, the original
/// protocol failure is surfaced as the item error.
fn resolve_generated_batch_items<C: GeneratedCommand>(
    prepared: Vec<(usize, C)>,
    items: Vec<v1::ExecuteCommandBatchItem>,
) -> BatchItemResolution<C> {
    let mut resolved = Vec::with_capacity(prepared.len());
    let mut reenter = Vec::new();
    for ((index, command), item) in prepared.into_iter().zip(items) {
        match item.result {
            Some(v1::execute_command_batch_item::Result::Response(item_response)) => {
                let outcome = command
                    .decode_outcome(&item_response)
                    .map_err(GeneratedExecutionError::CommandShape);
                resolved.push((
                    index,
                    outcome
                        .and_then(|outcome| typed_command_result(&command, outcome, item_response)),
                ));
            }
            Some(v1::execute_command_batch_item::Result::Error(error_wire)) => {
                match application_error_from_proto(&error_wire) {
                    Ok(error) if application_error_requires_reentry(&error) => {
                        reenter.push(ReenterCandidate {
                            index,
                            command,
                            protocol_failure: None,
                        });
                    }
                    Ok(error) => {
                        resolved.push((
                            index,
                            Err(GeneratedExecutionError::Client(ClientError::Application(
                                Box::new(error),
                            ))),
                        ));
                    }
                    Err(_) => {
                        reenter.push(ReenterCandidate {
                            index,
                            command,
                            protocol_failure: Some(crate::ProtocolFailure::new(
                                crate::ProtocolFailureKind::InvalidApplicationErrorDetails,
                            )),
                        });
                    }
                }
            }
            None => {
                reenter.push(ReenterCandidate {
                    index,
                    command,
                    protocol_failure: Some(crate::ProtocolFailure::new(
                        crate::ProtocolFailureKind::InvalidInboundMessage,
                    )),
                });
            }
        }
    }
    (resolved, reenter)
}

/// Finishes one transport-batch response: keep terminal arms, re-enter the rest.
async fn complete_batch_items_with_reentry<C, F, Fut>(
    prepared: Vec<(usize, C)>,
    items: Vec<v1::ExecuteCommandBatchItem>,
    reenter_one: F,
) -> Vec<ResolvedBatchItem<C::Outcome>>
where
    C: GeneratedCommand + Clone,
    F: Fn(usize, C) -> Fut,
    Fut: std::future::Future<
            Output = (
                usize,
                Result<TypedCommandResult<C::Outcome>, GeneratedExecutionError>,
            ),
        >,
{
    let (mut resolved, reenter) = resolve_generated_batch_items(prepared, items);
    if !reenter.is_empty() {
        let recovered: Vec<_> = stream::iter(reenter.into_iter().map(|candidate| {
            let protocol_failure = candidate.protocol_failure;
            let reenter_one = &reenter_one;
            async move {
                let (index, result) = reenter_one(candidate.index, candidate.command).await;
                let result = match (result, protocol_failure) {
                    (Err(_), Some(failure)) => Err(GeneratedExecutionError::Client(
                        ClientError::Protocol(failure),
                    )),
                    (other, _) => other,
                };
                (index, result)
            }
        }))
        .buffer_unordered(MAX_GENERATED_TRANSPORT_BATCH_ITEMS)
        .collect()
        .await;
        resolved.extend(recovered);
    }
    resolved
}

const fn application_error_requires_reentry(error: &ApplicationError) -> bool {
    matches!(
        error.recovery_action(),
        ApplicationRecoveryAction::Retry | ApplicationRecoveryAction::ResolveWithSameIdempotencyKey
    )
}

fn generated_transport_batch_policy(item_concurrency: usize) -> (usize, usize) {
    let transport_concurrency = item_concurrency.div_ceil(MAX_GENERATED_TRANSPORT_BATCH_ITEMS);
    let transport_batch_size = item_concurrency / transport_concurrency;
    (transport_batch_size, transport_concurrency)
}

pub(crate) fn typed_command_result<C: GeneratedCommand<Outcome = T>, T>(
    command: &C,
    outcome: T,
    response: v1::ExecuteCommandResponse,
) -> Result<TypedCommandResult<T>, GeneratedExecutionError> {
    let workflow_revisions = command
        .workflow_successor_revisions(&response)
        .map_err(GeneratedExecutionError::CommandShape)?;
    let plan_hash = response.plan_hash.try_into().map_err(|_| {
        GeneratedExecutionError::CommandShape(
            crate::generated::GeneratedCommandError::InvalidOutcomeShape,
        )
    })?;
    Ok(TypedCommandResult {
        outcome,
        commit_sequence: (response.commit_sequence != 0).then_some(response.commit_sequence),
        contract_version: response.contract_version,
        plan_hash,
        replayed: response.status
            == v1::execute_command_response::CompletionStatus::Replayed as i32,
        outcome_uri: response.outcome_uri,
        workflow_revisions,
    })
}

/// Bounds for generated command batches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GeneratedBatchOptions {
    /// Maximum simultaneously in-flight ordinary command calls.
    pub concurrency: usize,
    /// Contiguous input prefix already represented by a retained checkpoint.
    pub checkpoint: usize,
}

impl GeneratedBatchOptions {
    /// Constructs a checked batch policy.
    pub fn new(concurrency: usize) -> Result<Self, GeneratedBatchError> {
        let value = Self {
            concurrency,
            checkpoint: 0,
        };
        value.validate(1)?;
        Ok(value)
    }

    /// Resumes after a previously reported contiguous input checkpoint.
    #[must_use]
    pub const fn with_checkpoint(mut self, checkpoint: usize) -> Self {
        self.checkpoint = checkpoint;
        self
    }

    fn validate(self, item_count: usize) -> Result<(), GeneratedBatchError> {
        if self.concurrency == 0
            || self.concurrency > MAX_GENERATED_BATCH_CONCURRENCY
            || item_count == 0
            || item_count > 4_096
            || self.checkpoint > item_count
        {
            return Err(GeneratedBatchError::InvalidBounds);
        }
        Ok(())
    }
}

/// One independently completed generated command at its stable input offset.
pub struct GeneratedBatchItem<T> {
    /// Zero-based position in the complete input collection.
    pub index: usize,
    /// Typed command result or its independent public execution failure.
    pub result: Result<TypedCommandResult<T>, GeneratedExecutionError>,
}

/// Bounded progress safe to persist without command inputs or outcomes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GeneratedBatchProgress {
    /// Number of inputs covered by the initial checkpoint or completed now.
    pub completed: usize,
    /// Total number of inputs in the bound collection.
    pub total: usize,
    /// Largest contiguous completed input prefix, safe for exact resume.
    pub checkpoint: usize,
}

/// Stable per-item generated batch result and resumable item checkpoint.
pub struct GeneratedBatchResult<T> {
    /// Newly executed, input-ordered independent outcomes and original offsets.
    pub items: Vec<GeneratedBatchItem<T>>,
    /// Largest contiguous completed input prefix.
    pub checkpoint: usize,
}

/// Failure before a generated batch can submit any item.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GeneratedBatchError {
    /// Item count or concurrency exceeded the public bounds.
    InvalidBounds,
}

impl fmt::Display for GeneratedBatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("generated command batch bounds are invalid")
    }
}

impl std::error::Error for GeneratedBatchError {}

/// Canonical UUID value with lazy display text.
///
/// Wire raise paths keep the 16-byte form; the 36-char text is formatted only
/// when a caller asks for display via [`as_str`](Self::as_str) or
/// [`into_string`](Self::into_string). Parameter construction from validated
/// text retains the original string so adapters that already hold display form
/// do not re-allocate.
#[derive(Debug)]
pub struct ApplicationUuid {
    bytes: [u8; 16],
    text: OnceLock<String>,
}

impl Clone for ApplicationUuid {
    fn clone(&self) -> Self {
        let text = OnceLock::new();
        if let Some(existing) = self.text.get() {
            let _ = text.set(existing.clone());
        }
        Self {
            bytes: self.bytes,
            text,
        }
    }
}

impl ApplicationUuid {
    /// Builds from the exact 16-byte public UUID value (raise path).
    #[must_use]
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self {
            bytes,
            text: OnceLock::new(),
        }
    }

    /// Builds from canonical UUID text (parameter path).
    pub fn from_text(text: impl Into<String>) -> Result<Self, ApplicationClientError> {
        let text = text.into();
        let bytes = parse_uuid(&text)?;
        let cell = OnceLock::new();
        let _ = cell.set(text);
        Ok(Self { bytes, text: cell })
    }

    /// Exact 16-byte form without a text round-trip.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.bytes
    }

    /// Canonical 36-char text; formatted on first access when raised from bytes.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.text
            .get_or_init(|| format_uuid_text(&self.bytes))
            .as_str()
    }

    /// Consumes into canonical text (formats once if never requested).
    #[must_use]
    pub fn into_string(self) -> String {
        match self.text.into_inner() {
            Some(text) => text,
            None => format_uuid_text(&self.bytes),
        }
    }

    /// True when display text has already been materialized.
    #[must_use]
    pub fn text_is_materialized(&self) -> bool {
        self.text.get().is_some()
    }
}

impl PartialEq for ApplicationUuid {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for ApplicationUuid {}

impl From<[u8; 16]> for ApplicationUuid {
    fn from(bytes: [u8; 16]) -> Self {
        Self::from_bytes(bytes)
    }
}

/// A bounded application value addressed only by contract names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplicationValue {
    /// Explicit null.
    Null,
    /// Boolean.
    Bool(bool),
    /// Signed integer.
    I64(i64),
    /// Unsigned integer.
    U64(u64),
    /// Exact fixed-scale decimal.
    Decimal {
        /// Minimal big-endian two's-complement coefficient.
        coefficient_twos_complement: Vec<u8>,
        /// Fractional scale.
        scale: u32,
        /// Optional declared precision assertion.
        precision: Option<u32>,
    },
    /// Currency-qualified exact decimal.
    Money {
        /// Three-letter currency code.
        currency: String,
        /// Exact amount.
        amount: Box<Self>,
    },
    /// Exact text.
    String(String),
    /// Canonical UUID (bytes form; display text is lazy).
    Uuid(ApplicationUuid),
    /// Contract enum variant name lowered without caller-visible numeric IDs.
    Enum(String),
    /// Compiler-generated stable enum identity. Application code uses the name.
    EnumIdentity {
        /// Stable enum type identifier pinned by the application lock.
        type_id: u32,
        /// Stable enum variant identifier pinned by the application lock.
        variant_id: u32,
        /// Symbolic variant name retained for checked presentation.
        name: String,
    },
    /// Opaque bytes.
    Bytes(Vec<u8>),
    /// Days since the Unix epoch.
    Date(i32),
    /// UTC timestamp.
    Timestamp {
        /// Whole seconds since the Unix epoch.
        seconds: i64,
        /// Nanosecond fraction.
        nanos: u32,
    },
    /// Canonical finite binary32 vector with a structurally bounded dimension.
    Vector(riffdb_types::CanonicalVector),
    /// Ordered bounded values.
    List(Vec<Self>),
    /// Name-addressed record.
    Record(BTreeMap<String, Self>),
}

/// Closed population selected by an authoritative vector-state inspection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VectorStateInspectionKind {
    /// Source-newer or missing embedding evidence.
    Stale,
    /// Embeddings produced by a non-current declared model version.
    OutdatedModel,
}

/// One symbolic bounded vector-state inspection request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VectorStateInspection {
    contract: ApplicationContract,
    entity: String,
    field: String,
    partition: ApplicationValue,
    kind: VectorStateInspectionKind,
    limit: u32,
    cursor: Option<Vec<u8>>,
}

impl VectorStateInspection {
    /// Creates one initial bounded inspection page.
    #[must_use]
    pub fn new(
        contract: ApplicationContract,
        entity: impl Into<String>,
        field: impl Into<String>,
        partition: ApplicationValue,
        kind: VectorStateInspectionKind,
        limit: u32,
    ) -> Self {
        Self {
            contract,
            entity: entity.into(),
            field: field.into(),
            partition,
            kind,
            limit,
            cursor: None,
        }
    }

    /// Continues from one opaque server-issued cursor.
    #[must_use]
    pub fn after(mut self, cursor: Vec<u8>) -> Self {
        self.cursor = Some(cursor);
        self
    }

    fn validate(&self) -> Result<(), ApplicationClientError> {
        validate_contract(&self.contract)?;
        if self.entity.is_empty()
            || self.entity.len() > 256
            || self.field.is_empty()
            || self.field.len() > 256
            || self.limit == 0
            || self.limit > 500
            || self
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.len() != 16)
        {
            return Err(ApplicationClientError::InvalidInput);
        }
        Ok(())
    }
}

/// Whole-partition staleness summary, returned only when policy permits counts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VectorStalenessSummary {
    /// Total live entities covered by the authoritative observation.
    pub total_entities: u64,
    /// Source-stale live entities.
    pub stale_count: u64,
    /// Strict declared count threshold.
    pub stale_entity_count_threshold: u64,
    /// Whether `stale_count` strictly exceeds the threshold.
    pub slo_breached: bool,
}

/// Whole-partition model-version summary, returned only when policy permits counts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VectorModelVersionSummary {
    /// Embeddings carrying the current declared model identity and version.
    pub current_count: u64,
    /// Embeddings carrying another retained model identity or version.
    pub outdated_count: u64,
}

/// One policy-visible stale entity observation.
#[derive(Clone, Eq, PartialEq)]
pub struct VectorStalenessItem {
    /// Opaque canonical entity key bytes.
    pub entity_key: Vec<u8>,
    /// Newest declared source-field write.
    pub newest_source_write: u64,
    /// Last embedding write, or absence when no embedding exists.
    pub embedding_write: Option<u64>,
}

impl fmt::Debug for VectorStalenessItem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VectorStalenessItem")
            .field("entity_key", &"[REDACTED]")
            .field("newest_source_write", &self.newest_source_write)
            .field("embedding_write", &self.embedding_write)
            .finish()
    }
}

/// One policy-visible outdated model observation.
#[derive(Clone, Eq, PartialEq)]
pub struct VectorModelVersionItem {
    /// Opaque canonical entity key bytes.
    pub entity_key: Vec<u8>,
    /// Bounded model identity.
    pub model: String,
    /// Bounded model version.
    pub model_version: String,
    /// Authoritative embedding write sequence.
    pub embedding_write: u64,
}

impl fmt::Debug for VectorModelVersionItem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VectorModelVersionItem")
            .field("entity_key", &"[REDACTED]")
            .field("model", &"[REDACTED]")
            .field("model_version", &"[REDACTED]")
            .field("embedding_write", &self.embedding_write)
            .finish()
    }
}

/// One bounded policy-filtered vector-state page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VectorInspectionPage<T> {
    /// Visible canonical items.
    pub items: Vec<T>,
    /// Opaque continuation cursor.
    pub next_cursor: Option<Vec<u8>>,
    /// Authoritative observation frontier, when one exists.
    pub observed_frontier: Option<u64>,
}

/// Closed response shape. Count summaries and row-policy-filtered pages cannot
/// be confused or silently substituted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VectorStateInspectionResult {
    /// Whole-partition staleness counts.
    StalenessSummary(VectorStalenessSummary),
    /// Policy-filtered stale entities.
    StaleEntities(VectorInspectionPage<VectorStalenessItem>),
    /// Whole-partition model-version counts.
    ModelVersionSummary(VectorModelVersionSummary),
    /// Policy-filtered outdated embeddings.
    OutdatedModelEntities(VectorInspectionPage<VectorModelVersionItem>),
}

impl TryFrom<app_v1::InspectVectorStateResponse> for VectorStateInspectionResult {
    type Error = ApplicationClientError;

    fn try_from(response: app_v1::InspectVectorStateResponse) -> Result<Self, Self::Error> {
        use app_v1::inspect_vector_state_response::Result;
        Ok(
            match response
                .result
                .ok_or(ApplicationClientError::InvalidResponse)?
            {
                Result::StalenessSummary(report) => {
                    Self::StalenessSummary(VectorStalenessSummary {
                        total_entities: report.total_entities,
                        stale_count: report.stale_count,
                        stale_entity_count_threshold: report.stale_entity_count_threshold,
                        slo_breached: report.slo_breached,
                    })
                }
                Result::StaleEntities(page) => Self::StaleEntities(VectorInspectionPage {
                    items: page
                        .items
                        .into_iter()
                        .map(|item| VectorStalenessItem {
                            entity_key: item.entity_key,
                            newest_source_write: item.newest_source_write,
                            embedding_write: item.embedding_write,
                        })
                        .collect(),
                    next_cursor: page.next_cursor,
                    observed_frontier: page.observed_frontier,
                }),
                Result::ModelVersionSummary(report) => {
                    Self::ModelVersionSummary(VectorModelVersionSummary {
                        current_count: report.current_count,
                        outdated_count: report.outdated_count,
                    })
                }
                Result::OutdatedModelEntities(page) => {
                    Self::OutdatedModelEntities(VectorInspectionPage {
                        items: page
                            .items
                            .into_iter()
                            .map(|item| VectorModelVersionItem {
                                entity_key: item.entity_key,
                                model: item.model,
                                model_version: item.model_version,
                                embedding_write: item.embedding_write,
                            })
                            .collect(),
                        next_cursor: page.next_cursor,
                        observed_frontier: page.observed_frontier,
                    })
                }
            },
        )
    }
}

/// Active or exact symbolic contract selection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplicationContract {
    /// Resolve the current active contract.
    Active,
    /// Resolve one exact retained contract.
    Exact {
        /// Contract lineage.
        lineage: String,
        /// Positive contract version.
        version: u64,
        /// Optional exact bundle hash.
        bundle_hash: Option<[u8; 32]>,
    },
}

const DEFAULT_QUERY_ATTEMPT_BUDGET: AttemptBudget = match AttemptBudget::new(DEFAULT_QUERY_ATTEMPTS)
{
    Some(budget) => budget,
    None => panic!("DEFAULT_QUERY_ATTEMPTS must be nonzero"),
};

/// One named query invocation pinned optionally to an immutable module hash.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NamedQuery {
    contract: ApplicationContract,
    name: String,
    module_hash: Option<[u8; 32]>,
    expected_plan_hash: Option<[u8; 32]>,
    parameters: BTreeMap<String, ApplicationValue>,
    cursor: Option<String>,
    minimum_application_head: Option<u64>,
    admission_head_consistency: bool,
    accept_packed_result_v1: bool,
    maximum_attempts: AttemptBudget,
}

impl NamedQuery {
    /// Builds a name-addressed query call.
    pub fn new(
        contract: ApplicationContract,
        name: impl Into<String>,
        module_hash: Option<[u8; 32]>,
        parameters: BTreeMap<String, ApplicationValue>,
        cursor: Option<String>,
    ) -> Result<Self, ApplicationClientError> {
        let name = name.into();
        if name.is_empty() || name.len() > 256 || parameters.len() > 4_096 {
            return Err(ApplicationClientError::InvalidInput);
        }
        validate_contract(&contract)?;
        if parameters
            .iter()
            .any(|(name, _)| name.is_empty() || name.len() > 256)
        {
            return Err(ApplicationClientError::InvalidInput);
        }
        Ok(Self {
            contract,
            name,
            module_hash,
            expected_plan_hash: None,
            parameters,
            cursor,
            minimum_application_head: None,
            admission_head_consistency: false,
            accept_packed_result_v1: false,
            maximum_attempts: DEFAULT_QUERY_ATTEMPT_BUDGET,
        })
    }

    /// Requires the server to return this exact compiler-owned query plan.
    #[must_use]
    pub const fn expect_plan_hash(mut self, plan_hash: [u8; 32]) -> Self {
        self.expected_plan_hash = Some(plan_hash);
        self
    }

    /// Advertises the packed result arm for a compiler-covered generated query.
    #[doc(hidden)]
    #[must_use]
    pub const fn accept_packed_result_v1(mut self) -> Self {
        self.accept_packed_result_v1 = true;
        self
    }

    /// Overrides the bounded submission budget used for transient query retries.
    #[must_use]
    pub const fn with_maximum_attempts(mut self, attempts: AttemptBudget) -> Self {
        self.maximum_attempts = attempts;
        self
    }

    /// Applies generated pagination and read-after-commit options.
    pub fn with_options(mut self, options: QueryOptions) -> Result<Self, ApplicationClientError> {
        if options.read_after_commit == Some(0) {
            return Err(ApplicationClientError::InvalidInput);
        }
        self.cursor = options.cursor;
        self.minimum_application_head = options.read_after_commit;
        self.admission_head_consistency = options.admission_head;
        self.maximum_attempts = options.maximum_attempts;
        Ok(self)
    }
}

/// Three-state (`keep` / `clear` / `set`) command input patch for nullable entity fields (`ADR-0453`).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum Patch<T> {
    /// Preserve the existing stored value (whether `null` or present).
    #[default]
    Keep,
    /// Clear the nullable field to `null`.
    Clear,
    /// Replace the nullable field with a present value.
    Set(T),
}

impl<T> Patch<T> {
    /// Preserves the existing stored value.
    #[must_use]
    pub const fn keep() -> Self {
        Self::Keep
    }

    /// Clears the nullable field to `null`.
    #[must_use]
    pub const fn clear() -> Self {
        Self::Clear
    }

    /// Replaces the nullable field with `value`.
    #[must_use]
    pub const fn set(value: T) -> Self {
        Self::Set(value)
    }

    /// Converts this typed patch into its closed wire [`ApplicationValue`] record representation.
    #[must_use]
    pub fn into_application_value(
        self,
        encode: impl FnOnce(T) -> ApplicationValue,
    ) -> ApplicationValue {
        match self {
            Self::Keep => ApplicationValue::Record(BTreeMap::from([(
                "op".to_owned(),
                ApplicationValue::String("keep".to_owned()),
            )])),
            Self::Clear => ApplicationValue::Record(BTreeMap::from([(
                "op".to_owned(),
                ApplicationValue::String("clear".to_owned()),
            )])),
            Self::Set(value) => ApplicationValue::Record(BTreeMap::from([
                ("op".to_owned(), ApplicationValue::String("set".to_owned())),
                ("value".to_owned(), encode(value)),
            ])),
        }
    }
}

/// Typed execution options shared by every generated named query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryOptions {
    cursor: Option<String>,
    read_after_commit: Option<u64>,
    admission_head: bool,
    maximum_attempts: AttemptBudget,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryOptions {
    /// Creates default query options (`maximum_attempts = 3`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            cursor: None,
            read_after_commit: None,
            admission_head: false,
            maximum_attempts: DEFAULT_QUERY_ATTEMPT_BUDGET,
        }
    }

    /// Overrides the bounded submission budget used for transient query retries.
    #[must_use]
    pub const fn with_maximum_attempts(mut self, attempts: AttemptBudget) -> Self {
        self.maximum_attempts = attempts;
        self
    }

    /// Continues from one opaque application cursor.
    #[must_use]
    pub fn after(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    /// Routes one compiler-typed generated cursor without overriding a low-level option.
    #[doc(hidden)]
    pub fn with_generated_cursor(
        mut self,
        cursor: Option<String>,
    ) -> Result<Self, ApplicationClientError> {
        if self.cursor.is_some() && cursor.is_some() {
            return Err(ApplicationClientError::InvalidInput);
        }
        if cursor.is_some() {
            self.cursor = cursor;
        }
        Ok(self)
    }

    /// Requires a snapshot at or after one observed application commit.
    #[must_use]
    pub const fn read_after_commit(mut self, commit_sequence: u64) -> Self {
        self.read_after_commit = Some(commit_sequence);
        self
    }

    /// Requires a snapshot or provider epoch at least as recent as the
    /// authoritative application head observed after server admission.
    #[must_use]
    pub const fn at_least_admission_head(mut self) -> Self {
        self.admission_head = true;
        self
    }
}

/// Typed generated result with its snapshot and pagination metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TypedQueryResult<T> {
    /// Generated declared-result value.
    pub value: T,
    /// Exact returned identity, verified against the generated request.
    pub identity: QueryResponseIdentity,
    /// Authoritative application head observed by the one-snapshot read.
    pub application_head: u64,
    /// Opaque continuation cursor, when another bounded page exists.
    pub next_cursor: Option<String>,
    /// Whether the page stopped at the hidden-work ceiling.
    pub disposition: riffdb_types::QueryPageDisposition,
}

/// Typed generated command result without kernel protocol exposure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TypedCommandResult<T> {
    /// Generated declared business outcome.
    pub outcome: T,
    /// Durable application commit sequence.
    pub commit_sequence: Option<u64>,
    /// Exact contract version used by execution.
    pub contract_version: u64,
    /// Exact compiler-owned command plan used by execution.
    pub plan_hash: [u8; 32],
    /// Whether the invocation replayed an already durable result.
    pub replayed: bool,
    /// Durable opaque outcome locator, when available.
    pub outcome_uri: Option<String>,
    /// Compiler-derived successor revisions for successful checked workflow
    /// mutations, keyed by source binding rather than numeric entity IDs.
    pub workflow_revisions: Vec<crate::generated::WorkflowSuccessorRevision>,
}

/// One symbolic command invocation with only name-addressed input.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationCommand {
    name: String,
    expected_contract_version: Option<u64>,
    input: BTreeMap<String, ApplicationValue>,
    saga_operation: bool,
}

impl ApplicationCommand {
    /// Builds a command invocation.
    ///
    /// The caller states nothing about uncertainty recovery. After an
    /// uncertain submission the client offers this exact request to the
    /// server, which derives the command's idempotency key and compares the
    /// input itself, so there is no binding a caller could get wrong or leave
    /// out.
    pub fn new(
        name: impl Into<String>,
        expected_contract_version: Option<u64>,
        input: BTreeMap<String, ApplicationValue>,
    ) -> Result<Self, ApplicationClientError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > 256
            || expected_contract_version == Some(0)
            || input.is_empty()
            || input.len() > 4_096
            || input
                .keys()
                .any(|field| field.is_empty() || field.len() > 256)
        {
            return Err(ApplicationClientError::InvalidInput);
        }
        Ok(Self {
            name,
            expected_contract_version,
            input,
            saga_operation: false,
        })
    }

    /// Builds a kernel saga operation. A saga is keyed by its saga identity
    /// and stores no command outcome, so an uncertain saga operation is
    /// resolved by reading or repeating it under that identity and is never
    /// offered to command outcome recovery. Only the saga client builds one.
    pub(crate) fn saga_operation(
        name: impl Into<String>,
        expected_contract_version: Option<u64>,
        input: BTreeMap<String, ApplicationValue>,
    ) -> Result<Self, ApplicationClientError> {
        let mut command = Self::new(name, expected_contract_version, input)?;
        command.saga_operation = true;
        Ok(command)
    }

    pub(crate) fn into_idempotent_command(
        self,
    ) -> Result<IdempotentCommand, ApplicationClientError> {
        // The server dispatches a submission as a kernel saga operation when
        // it names a reserved `__saga_` operation or carries the reserved
        // `__saga_op` input field; a contract command has neither. The same
        // submission is therefore never offered to command outcome recovery,
        // whichever binding built it (ADR-0382 decision 8).
        let saga_operation = self.saga_operation
            || self.name.starts_with(SAGA_OPERATION_NAME_PREFIX)
            || self.input.contains_key(SAGA_OPERATION_FIELD);
        let input = lower_value(ApplicationValue::Record(self.input))?;
        let command = IdempotentCommand::new(self.name, self.expected_contract_version, input)
            .map_err(|_| ApplicationClientError::InvalidInput)?;
        Ok(if saga_operation {
            command.into_saga_operation()
        } else {
            command
        })
    }
}

/// Reserved operation-name prefix the server dispatches as a saga operation.
const SAGA_OPERATION_NAME_PREFIX: &str = "__saga_";
/// Reserved input field the server dispatches as a saga operation.
const SAGA_OPERATION_FIELD: &str = "__saga_op";

/// Query result cardinality declared in RiffQL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplicationCardinality {
    /// Exactly one record.
    One,
    /// Zero or one record.
    Maybe,
    /// Bounded records.
    Many,
}

/// One name-addressed returned record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationRecord {
    /// Optional entity symbol.
    pub entity: String,
    /// Fields by contract symbol.
    pub fields: BTreeMap<String, ApplicationValue>,
}

/// One top-level query result field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationResultField {
    /// Declared cardinality.
    pub cardinality: ApplicationCardinality,
    /// Returned records.
    pub records: Vec<ApplicationRecord>,
}

/// Complete one-snapshot named query result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NamedQueryResult {
    /// Exact query outcome name.
    pub outcome: String,
    /// Authoritative snapshot head.
    pub application_head: u64,
    /// Result fields by declared name.
    pub fields: BTreeMap<String, ApplicationResultField>,
    /// Opaque continuation cursor.
    pub next_cursor: Option<String>,
    /// Whether the page stopped at the hidden-work ceiling.
    pub disposition: riffdb_types::QueryPageDisposition,
    /// Exact symbolic identity used by named execution.
    pub identity: QueryResponseIdentity,
}

/// Exact server-returned identity for one named query execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryResponseIdentity {
    /// Exact contract lineage.
    pub contract_lineage: String,
    /// Exact contract version.
    pub contract_version: u64,
    /// Exact contract bundle hash.
    pub contract_bundle_hash: [u8; 32],
    /// Exact deployed query module hash.
    pub module_hash: [u8; 32],
    /// Exact query operation name.
    pub query_name: String,
    /// Exact compiler-owned query plan hash.
    pub plan_hash: [u8; 32],
}

/// Hard upper bound on streamed continuation pages per cursor stream (`ADR-0339`).
pub const MAX_STREAMED_QUERY_PAGES: u32 = 1_024;

enum NamedQueryStreamClient<'a> {
    Stable(&'a mut StableApplicationClient),
    Direct(&'a mut RiffDbClient),
}

fn decode_generated_page<Q: GeneratedQuery>(
    response: app_v1::ExecuteQueryResponse,
) -> Result<TypedQueryResult<Q::Output>, ApplicationClientError> {
    let application_head = response.application_head;
    let disposition = query_page_disposition(&response)?;
    let next_cursor = response.next_cursor.clone();
    let identity = query_response_identity(&response)?;
    let value = match app_v1::NamedResultEncoding::try_from(response.selected_result_encoding) {
        Ok(app_v1::NamedResultEncoding::CompactV1) => {
            if !response.fields.is_empty() {
                return Err(ApplicationClientError::InvalidResponse);
            }
            Q::decode_compact_result(
                response.outcome,
                response
                    .compact_result
                    .ok_or(ApplicationClientError::InvalidResponse)?,
            )?
        }
        Ok(app_v1::NamedResultEncoding::PackedV1) => {
            if !response.fields.is_empty() || response.compact_result.is_some() {
                return Err(ApplicationClientError::InvalidResponse);
            }
            Q::decode_packed_result(
                response.outcome,
                response
                    .packed_result
                    .ok_or(ApplicationClientError::InvalidResponse)?,
            )?
        }
        Ok(app_v1::NamedResultEncoding::LegacyRecords)
        | Ok(app_v1::NamedResultEncoding::Unspecified) => {
            Q::decode_result(raise_query_result(response)?)?
        }
        Err(_) => return Err(ApplicationClientError::InvalidResponse),
    };
    Ok(TypedQueryResult {
        value,
        identity,
        application_head,
        next_cursor,
        disposition,
    })
}

/// Inclusive per-RPC page cap enforced by `ApplicationQueryService::StreamQuery` (`ADR-0436`).
const MAX_STREAM_QUERY_RPC_PAGES: u32 = 256;

struct ActiveNamedQueryStream {
    expected_contract: ApplicationContract,
    expected_name: String,
    expected_module_hash: Option<[u8; 32]>,
    expected_plan_hash: Option<[u8; 32]>,
    rpc_pages_remaining: u32,
    stream: tonic::Streaming<app_v1::ExecuteQueryResponse>,
}

struct LoweredNamedQueryRequest {
    expected_contract: ApplicationContract,
    expected_name: String,
    expected_module_hash: Option<[u8; 32]>,
    expected_plan_hash: Option<[u8; 32]>,
    wire: app_v1::ExecuteQueryRequest,
}

struct OpenedNamedQueryStream {
    expected_contract: ApplicationContract,
    expected_name: String,
    expected_module_hash: Option<[u8; 32]>,
    expected_plan_hash: Option<[u8; 32]>,
    stream: tonic::Streaming<app_v1::ExecuteQueryResponse>,
}

/// Bounded multi-page continuation stream over a named query (ADR-0339 / ADR-0436).
pub struct NamedQueryPageStream<'a> {
    client: NamedQueryStreamClient<'a>,
    request: Result<NamedQuery, ApplicationClientError>,
    metadata: &'a CallMetadata,
    origin: Option<CursorOrigin>,
    pinned: Option<(QueryResponseIdentity, u64)>,
    pages_emitted: u32,
    max_pages: Option<u32>,
    exhausted: bool,
    active_stream: Option<ActiveNamedQueryStream>,
    unary_fallback: bool,
}

impl<'a> NamedQueryPageStream<'a> {
    fn new(
        client: NamedQueryStreamClient<'a>,
        request: Result<NamedQuery, ApplicationClientError>,
        metadata: &'a CallMetadata,
    ) -> Self {
        Self {
            client,
            request,
            metadata,
            origin: None,
            pinned: None,
            pages_emitted: 0,
            max_pages: None,
            exhausted: false,
            active_stream: None,
            unary_fallback: false,
        }
    }

    /// Sets the total page budget, required for collection. Values outside
    /// 1..=MAX_STREAMED_QUERY_PAGES fail before the next submission.
    #[must_use]
    pub fn with_max_pages(mut self, max_pages: u32) -> Self {
        self.max_pages = Some(max_pages);
        self
    }

    /// Number of pages yielded so far.
    #[must_use]
    pub const fn pages_emitted(&self) -> u32 {
        self.pages_emitted
    }

    /// Snapshot head established by the first page.
    #[must_use]
    pub const fn pinned_application_head(&self) -> Option<u64> {
        match self.pinned {
            Some((_, head)) => Some(head),
            None => None,
        }
    }

    async fn poll_active_stream(
        &mut self,
    ) -> Result<Option<app_v1::ExecuteQueryResponse>, ApplicationClientError> {
        let Some(active) = self.active_stream.as_mut() else {
            return Ok(None);
        };
        match active.stream.message().await {
            Ok(Some(response)) => {
                validate_query_response_identity(
                    &response,
                    &active.expected_contract,
                    &active.expected_name,
                    active.expected_module_hash,
                    active.expected_plan_hash,
                )?;
                active.rpc_pages_remaining = active.rpc_pages_remaining.saturating_sub(1);
                if active.rpc_pages_remaining == 0 {
                    self.active_stream = None;
                }
                Ok(Some(response))
            }
            Ok(None) => {
                self.active_stream = None;
                self.exhausted = true;
                Err(ApplicationClientError::InvalidResponse)
            }
            Err(status) => {
                self.active_stream = None;
                self.exhausted = true;
                Err(ApplicationClientError::from(
                    RiffDbClient::map_stream_query_status(status),
                ))
            }
        }
    }

    async fn next_wire(
        &mut self,
    ) -> Result<Option<app_v1::ExecuteQueryResponse>, ApplicationClientError> {
        if self.exhausted {
            return Ok(None);
        }
        let bound = self.max_pages.unwrap_or(MAX_STREAMED_QUERY_PAGES);
        if bound == 0 || bound > MAX_STREAMED_QUERY_PAGES || self.pages_emitted >= bound {
            self.active_stream = None;
            self.exhausted = true;
            return Err(ApplicationClientError::InvalidInput);
        }
        if self.active_stream.is_some() {
            return self.poll_active_stream().await;
        }
        let request = match &mut self.request {
            Ok(request) => request.clone(),
            Err(error) => {
                self.exhausted = true;
                return Err(std::mem::replace(
                    error,
                    ApplicationClientError::InvalidInput,
                ));
            }
        };
        if !self.unary_fallback {
            let rpc_max_pages = (bound - self.pages_emitted).min(MAX_STREAM_QUERY_RPC_PAGES);
            let opened = match &mut self.client {
                NamedQueryStreamClient::Direct(client) => client
                    .open_named_application_query_stream_wire(
                        request.clone(),
                        rpc_max_pages,
                        self.metadata,
                    )
                    .await
                    .map(Some),
                NamedQueryStreamClient::Stable(client) => {
                    if client.topology.is_none() {
                        let mut active = client.peer_client();
                        if active.scripted.is_none() {
                            let deadline = Instant::now()
                                .checked_add(client.request_timeout)
                                .map_or(self.metadata.request_deadline(), |own| {
                                    Some(
                                        self.metadata
                                            .request_deadline()
                                            .map_or(own, |caller| caller.min(own)),
                                    )
                                });
                            let deadline_metadata = match deadline {
                                Some(deadline) => {
                                    self.metadata.clone().with_request_deadline(deadline)
                                }
                                None => self.metadata.clone(),
                            };
                            active
                                .inner
                                .open_named_application_query_stream_wire(
                                    request.clone(),
                                    rpc_max_pages,
                                    &deadline_metadata,
                                )
                                .await
                                .map(Some)
                        } else {
                            Ok(None)
                        }
                    } else {
                        Ok(None)
                    }
                }
            }?;
            match opened {
                Some(Ok(opened)) => {
                    self.active_stream = Some(ActiveNamedQueryStream {
                        expected_contract: opened.expected_contract,
                        expected_name: opened.expected_name,
                        expected_module_hash: opened.expected_module_hash,
                        expected_plan_hash: opened.expected_plan_hash,
                        rpc_pages_remaining: rpc_max_pages,
                        stream: opened.stream,
                    });
                    return self.poll_active_stream().await;
                }
                Some(Err(())) | None => {
                    self.unary_fallback = true;
                }
            }
        }
        match &mut self.client {
            NamedQueryStreamClient::Stable(client) => client
                .route_named_query(request, self.metadata, &mut self.origin)
                .await
                .map(Some),
            NamedQueryStreamClient::Direct(client) => client
                .execute_named_application_query_wire(request, self.metadata)
                .await
                .map(Some),
        }
    }

    fn advance(
        &mut self,
        identity: &QueryResponseIdentity,
        head: u64,
        next: Option<&str>,
    ) -> Result<(), ApplicationClientError> {
        let request = self
            .request
            .as_mut()
            .map_err(|_| ApplicationClientError::InvalidInput)?;
        if self
            .pinned
            .as_ref()
            .is_some_and(|(id, expected)| id != identity || *expected != head)
            || request
                .minimum_application_head
                .is_some_and(|floor| head < floor)
            || next.is_some_and(|token| {
                token.is_empty() || head == 0 || Some(token) == request.cursor.as_deref()
            })
        {
            self.exhausted = true;
            return Err(ApplicationClientError::InvalidResponse);
        }
        if self.pinned.is_none() {
            self.pinned = Some((identity.clone(), head));
        }
        self.pages_emitted += 1;
        request.cursor = next.map(str::to_owned);
        request.minimum_application_head = Some(head);
        self.exhausted = next.is_none();
        if self.exhausted {
            self.active_stream = None;
        }
        Ok(())
    }

    /// Fetches one bounded page, or returns Ok(None) after the final page.
    pub async fn next_page(&mut self) -> Result<Option<NamedQueryResult>, ApplicationClientError> {
        let (response, captured) = with_client_wire_carrier(self.next_wire()).await;
        let Some(response) = response? else {
            return Ok(None);
        };
        let page = raise_query_result_from_client_wire(response, captured)?;
        self.advance(
            &page.identity,
            page.application_head,
            page.next_cursor.as_deref(),
        )?;
        Ok(Some(page))
    }

    /// Collects all remaining pages. Requires an explicit `with_max_pages`
    /// budget and fails if the complete stream exceeds it.
    pub async fn collect_pages(mut self) -> Result<Vec<NamedQueryResult>, ApplicationClientError> {
        self.max_pages.ok_or(ApplicationClientError::InvalidInput)?;
        let mut pages = Vec::new();
        while let Some(page) = self.next_page().await? {
            pages.push(page);
        }
        Ok(pages)
    }
}

/// Typed cursor stream sharing the named stream's routing, budget and snapshot.
pub struct GeneratedQueryPageStream<'a, Q> {
    inner: NamedQueryPageStream<'a>,
    decoder: std::marker::PhantomData<fn() -> Q>,
}

impl<'a, Q: GeneratedQuery> GeneratedQueryPageStream<'a, Q> {
    fn new(
        client: NamedQueryStreamClient<'a>,
        query: Q,
        options: QueryOptions,
        metadata: &'a CallMetadata,
    ) -> Self {
        // Lower once. A generated parameter may itself carry the initial
        // cursor, which subsequent server cursors replace.
        Self {
            inner: NamedQueryPageStream::new(client, query.named_query(options), metadata),
            decoder: std::marker::PhantomData,
        }
    }

    /// Sets the same total budget as [NamedQueryPageStream::with_max_pages].
    #[must_use]
    pub fn with_max_pages(mut self, max_pages: u32) -> Self {
        self.inner = self.inner.with_max_pages(max_pages);
        self
    }

    /// Number of pages yielded so far.
    #[must_use]
    pub const fn pages_emitted(&self) -> u32 {
        self.inner.pages_emitted()
    }

    /// Snapshot head established by the first page.
    #[must_use]
    pub const fn pinned_application_head(&self) -> Option<u64> {
        self.inner.pinned_application_head()
    }

    /// Fetches one typed page, or returns Ok(None) after the final page.
    pub async fn next_page(
        &mut self,
    ) -> Result<Option<TypedQueryResult<Q::Output>>, ApplicationClientError> {
        let Some(response) = self.inner.next_wire().await? else {
            return Ok(None);
        };
        let page = decode_generated_page::<Q>(response)?;
        self.inner.advance(
            &page.identity,
            page.application_head,
            page.next_cursor.as_deref(),
        )?;
        Ok(Some(page))
    }

    /// Collects all remaining typed pages within an explicit `with_max_pages` budget.
    pub async fn collect_pages(
        mut self,
    ) -> Result<Vec<TypedQueryResult<Q::Output>>, ApplicationClientError> {
        self.inner
            .max_pages
            .ok_or(ApplicationClientError::InvalidInput)?;
        let mut pages = Vec::new();
        while let Some(page) = self.next_page().await? {
            pages.push(page);
        }
        Ok(pages)
    }
}

/// Successful command completion without kernel protocol details.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationCommandResult {
    /// Declared business outcome name when present.
    pub outcome: Option<String>,
    /// Complete name-addressed declared outcome payload.
    pub outcome_value: Option<ApplicationValue>,
    /// Application commit sequence; absent for unjournaled read-only commands.
    pub commit_sequence: Option<u64>,
    /// Exact contract version used by the command.
    pub contract_version: u64,
    /// Exact command plan hash used by the command.
    pub plan_hash: [u8; 32],
    /// Whether this invocation replayed an already durable result.
    pub replayed: bool,
    /// Durable outcome locator when present.
    pub outcome_uri: Option<String>,
}

pub(crate) fn raise_application_command_result(
    response: v1::ExecuteCommandResponse,
) -> Result<ApplicationCommandResult, ApplicationClientError> {
    Ok(ApplicationCommandResult {
        outcome: (!response.outcome_type.is_empty()).then_some(response.outcome_type),
        outcome_value: response.outcome.map(raise_value).transpose()?,
        commit_sequence: (response.commit_sequence != 0).then_some(response.commit_sequence),
        contract_version: response.contract_version,
        plan_hash: response
            .plan_hash
            .try_into()
            .map_err(|_| ApplicationClientError::InvalidResponse)?,
        replayed: response.status
            == v1::execute_command_response::CompletionStatus::Replayed as i32,
        outcome_uri: response.outcome_uri,
    })
}

/// Closed application-client failure.
#[derive(Debug)]
pub enum ApplicationClientError {
    /// Submitted name-addressed shape is invalid.
    InvalidInput,
    /// Server returned an invalid or low-level-shaped application response.
    InvalidResponse,
    /// Request identity generation failed.
    IdentifierUnavailable,
    /// Checked public transport failure.
    Client(ClientError),
}

impl fmt::Display for ApplicationClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput => formatter.write_str("application input is invalid"),
            Self::InvalidResponse => formatter.write_str("application response is invalid"),
            Self::IdentifierUnavailable => formatter.write_str("request identity is unavailable"),
            Self::Client(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for ApplicationClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Client(error) => Some(error),
            Self::InvalidInput | Self::InvalidResponse | Self::IdentifierUnavailable => None,
        }
    }
}

impl ApplicationClientError {
    /// Returns the checked semantic application failure, when supplied by RiffDB.
    #[must_use]
    pub const fn semantic_error(&self) -> Option<&riffdb_errors::ApplicationError> {
        match self {
            Self::Client(error) => error.application_error(),
            Self::InvalidInput | Self::InvalidResponse | Self::IdentifierUnavailable => None,
        }
    }

    /// Returns the closed idempotency key-reuse diagnostic when supplied by RiffDB.
    #[must_use]
    pub fn idempotency_diagnostic(&self) -> Option<riffdb_errors::IdempotencyDiagnosticCode> {
        match self {
            Self::Client(error) => {
                if let Some(semantic) = error.application_error() {
                    semantic.context().idempotency_diagnostic()
                } else if let Some(public) = error.public_error() {
                    public.idempotency_diagnostic()
                } else {
                    None
                }
            }
            Self::InvalidInput | Self::InvalidResponse | Self::IdentifierUnavailable => None,
        }
    }
}

impl From<ClientError> for ApplicationClientError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

impl From<GeneratedExecutionError> for ApplicationClientError {
    fn from(error: GeneratedExecutionError) -> Self {
        match error {
            GeneratedExecutionError::Client(error) => Self::Client(error),
            // An input the caller built wrongly and an outcome the server sent
            // wrongly are different faults with different fixes. Reporting the
            // first as `InvalidResponse` sends callers to audit the decoder for
            // a mistake that is in their own request.
            GeneratedExecutionError::CommandShape(
                crate::generated::GeneratedCommandError::InvalidInputShape
                | crate::generated::GeneratedCommandError::InputBudget(_),
            ) => Self::InvalidInput,
            GeneratedExecutionError::CommandShape(
                crate::generated::GeneratedCommandError::InvalidOutcomeShape,
            ) => Self::InvalidResponse,
        }
    }
}

impl RiffDbClient {
    /// Executes one named module query through one public application RPC.
    pub async fn execute_named_application_query(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<NamedQueryResult, ApplicationClientError> {
        let (response, captured_wire) =
            with_client_wire_carrier(self.execute_named_application_query_wire(query, metadata))
                .await;
        raise_query_result_from_client_wire(response?, captured_wire)
    }

    /// Opens a bounded multi-page continuation stream over a named query (`ADR-0339`).
    #[must_use]
    pub fn stream_named_application_query<'a>(
        &'a mut self,
        query: NamedQuery,
        metadata: &'a CallMetadata,
    ) -> NamedQueryPageStream<'a> {
        NamedQueryPageStream::new(NamedQueryStreamClient::Direct(self), Ok(query), metadata)
    }

    /// Opens a typed cursor stream on this endpoint.
    #[must_use]
    pub fn stream_generated_query<'a, Q: GeneratedQuery>(
        &'a mut self,
        query: Q,
        options: QueryOptions,
        metadata: &'a CallMetadata,
    ) -> GeneratedQueryPageStream<'a, Q> {
        GeneratedQueryPageStream::new(
            NamedQueryStreamClient::Direct(self),
            query,
            options,
            metadata,
        )
    }

    fn lower_named_query_request(
        query: NamedQuery,
    ) -> Result<LoweredNamedQueryRequest, ApplicationClientError> {
        let expected_contract = query.contract.clone();
        let expected_name = query.name.clone();
        let expected_module_hash = query.module_hash;
        let expected_plan_hash = query.expected_plan_hash;
        let request_id = Vec::from(
            generate_request_id()
                .map_err(|_| ApplicationClientError::IdentifierUnavailable)?
                .into_bytes(),
        );
        // Move owned parameter names once; avoid intermediate (name, value) copies.
        let mut parameters = Vec::with_capacity(query.parameters.len());
        for (name, value) in query.parameters {
            parameters.push(app_v1::Parameter {
                name,
                value: Some(lower_value(value)?),
            });
        }
        let wire = app_v1::ExecuteQueryRequest {
            contract: lower_contract(query.contract),
            query: Some(app_v1::execute_query_request::Query::QueryName(query.name)),
            module_hash: query.module_hash.map(|hash| hash.to_vec()),
            parameters,
            cursor: query.cursor,
            minimum_application_head: query.minimum_application_head,
            accepted_result_encodings: if query.accept_packed_result_v1 {
                vec![
                    app_v1::NamedResultEncoding::LegacyRecords as i32,
                    app_v1::NamedResultEncoding::CompactV1 as i32,
                    app_v1::NamedResultEncoding::PackedV1 as i32,
                ]
            } else {
                vec![
                    app_v1::NamedResultEncoding::LegacyRecords as i32,
                    app_v1::NamedResultEncoding::CompactV1 as i32,
                ]
            },
            consistency: if query.admission_head_consistency {
                app_v1::QueryConsistency::AdmissionHead as i32
            } else {
                app_v1::QueryConsistency::Unspecified as i32
            },
            request_id,
        };
        Ok(LoweredNamedQueryRequest {
            expected_contract,
            expected_name,
            expected_module_hash,
            expected_plan_hash,
            wire,
        })
    }

    async fn execute_named_application_query_wire(
        &mut self,
        query: NamedQuery,
        metadata: &CallMetadata,
    ) -> Result<app_v1::ExecuteQueryResponse, ApplicationClientError> {
        let lowered = Self::lower_named_query_request(query)?;
        let response = self
            .execute_selected_query_transport(lowered.wire, metadata)
            .await?;
        validate_query_response_identity(
            &response,
            &lowered.expected_contract,
            &lowered.expected_name,
            lowered.expected_module_hash,
            lowered.expected_plan_hash,
        )?;
        Ok(response)
    }

    async fn open_named_application_query_stream_wire(
        &mut self,
        query: NamedQuery,
        max_pages: u32,
        metadata: &CallMetadata,
    ) -> Result<Result<OpenedNamedQueryStream, ()>, ApplicationClientError> {
        let lowered = Self::lower_named_query_request(query)?;
        match self
            .stream_query_raw(
                app_v1::StreamQueryRequest {
                    query: Some(lowered.wire),
                    max_pages,
                },
                metadata,
            )
            .await?
        {
            Ok(stream) => Ok(Ok(OpenedNamedQueryStream {
                expected_contract: lowered.expected_contract,
                expected_name: lowered.expected_name,
                expected_module_hash: lowered.expected_module_hash,
                expected_plan_hash: lowered.expected_plan_hash,
                stream,
            })),
            Err(_unimplemented) => Ok(Err(())),
        }
    }

    /// Executes one symbolic command with bounded retry and no kernel-shaped caller input.
    pub async fn execute_application_command(
        &mut self,
        command: ApplicationCommand,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<ApplicationCommandResult, ApplicationClientError> {
        let command_name = command.name.clone();
        let command = command.into_idempotent_command()?;
        let response = self
            .execute_with_retry(&command, attempts, metadata)
            .await
            .map_err(|error| contextualize_command_client_error(error, &command_name))?;
        raise_application_command_result(response)
    }
}

pub(crate) fn contextualize_command_client_error(
    error: ClientError,
    command_name: &str,
) -> ClientError {
    let ClientError::Public(public) = error else {
        return error;
    };
    let context = ApplicationErrorContext::empty()
        .with_operation_symbol(command_name.to_owned())
        .unwrap_or_else(|_| ApplicationErrorContext::empty());
    ClientError::Application(Box::new(ApplicationError::from_public_error(
        &public,
        ApplicationOperation::ExecuteCommand,
        context,
    )))
}

fn validate_pinned_query_response(
    response: &app_v1::ExecuteQueryResponse,
    pinned: &PinnedContractIdentity,
) -> Result<(), ApplicationClientError> {
    let identity = response
        .identity
        .as_ref()
        .ok_or(ApplicationClientError::InvalidResponse)?;
    if identity.contract_lineage != pinned.lineage
        || identity.contract_version != pinned.version
        || identity.contract_bundle_hash.as_slice() != pinned.bundle_hash
    {
        return Err(ApplicationClientError::InvalidResponse);
    }
    Ok(())
}

/// Whether a failed query attempt is retried, with backoff, within the
/// caller's attempt budget and deadline.
///
/// Beyond the transport and capacity failures every operation retries, a query
/// retries `FreshnessUnsatisfied`: the server's bounded wait ended before a
/// provider, still building or catching up, could serve the request
/// (ADR-0164 decision 4). Reads are side-effect free, so a fresh submission
/// is always safe.
const fn query_error_requires_backoff_retry(error: &ApplicationClientError) -> bool {
    match error {
        ApplicationClientError::Client(client) => {
            crate::command::requires_retry_backoff(client)
                || matches!(
                    client,
                    ClientError::Application(application)
                        if matches!(application.code(), ApplicationErrorCode::FreshnessUnsatisfied)
                )
        }
        ApplicationClientError::InvalidInput
        | ApplicationClientError::InvalidResponse
        | ApplicationClientError::IdentifierUnavailable => false,
    }
}

const MAX_STANDBY_SWITCHOVER_PASSES: u32 = 32;

fn standby_jitter_seed() -> u64 {
    generate_request_id().map_or(0x517c_c1b7_2722_0a95, |id| {
        let sb = id.as_bytes();
        u64::from_le_bytes([sb[0], sb[1], sb[2], sb[3], sb[4], sb[5], sb[6], sb[7]])
    })
}

const fn query_error_indicates_switchover_in_progress(error: &ClientError) -> bool {
    client_error_indicates_switchover_in_progress(error)
        || matches!(
            error,
            ClientError::Application(application)
                if matches!(application.code(), ApplicationErrorCode::FreshnessUnsatisfied)
        )
}

const fn query_error_triggers_standby_failover(error: &ClientError) -> bool {
    client_error_triggers_standby_failover(error)
        || matches!(
            error,
            ClientError::Application(application)
                if matches!(application.code(), ApplicationErrorCode::FreshnessUnsatisfied)
        )
}

const fn client_error_indicates_switchover_in_progress(error: &ClientError) -> bool {
    match error {
        ClientError::Public(public) => matches!(
            public.kind(),
            PublicErrorKind::PrimaryFenced
                | PublicErrorKind::FollowerMode
                | PublicErrorKind::StorageUnavailable
        ),
        ClientError::Application(application) => matches!(
            application.code(),
            ApplicationErrorCode::PrimaryFenced
                | ApplicationErrorCode::FollowerMode
                | ApplicationErrorCode::StorageUnavailable
        ),
        ClientError::DetailsFree(_)
        | ClientError::ConnectionFailure
        | ClientError::OutcomeUnknown(_)
        | ClientError::Protocol(_)
        | ClientError::IdentifierGeneration(_)
        | ClientError::Tls(_) => false,
    }
}

const fn client_error_triggers_standby_failover(error: &ClientError) -> bool {
    match error {
        ClientError::DetailsFree(DetailsFreeStatus::TransportUnavailable)
        | ClientError::ConnectionFailure
        | ClientError::OutcomeUnknown(_) => true,
        ClientError::Public(public) => matches!(
            public.kind(),
            PublicErrorKind::PrimaryFenced
                | PublicErrorKind::FollowerMode
                | PublicErrorKind::StorageUnavailable
        ),
        ClientError::Application(application) => matches!(
            application.code(),
            ApplicationErrorCode::PrimaryFenced
                | ApplicationErrorCode::FollowerMode
                | ApplicationErrorCode::StorageUnavailable
                | ApplicationErrorCode::OutcomeUnknown
        ),
        ClientError::Protocol(_)
        | ClientError::IdentifierGeneration(_)
        | ClientError::Tls(_)
        | ClientError::DetailsFree(_) => false,
    }
}

/// A replica attempt that ended at its own (shortened) deadline.
const fn application_query_error_is_deadline(error: &ApplicationClientError) -> bool {
    matches!(
        error,
        ApplicationClientError::Client(ClientError::DetailsFree(
            DetailsFreeStatus::DeadlineExceeded
        ))
    )
}

const fn application_query_error_allows_replica_fallback(error: &ApplicationClientError) -> bool {
    match error {
        ApplicationClientError::Client(client) => match client {
            ClientError::DetailsFree(DetailsFreeStatus::TransportUnavailable)
            | ClientError::ConnectionFailure
            | ClientError::OutcomeUnknown(_) => true,
            ClientError::Public(public) => matches!(
                public.kind(),
                PublicErrorKind::FollowerMode
                    | PublicErrorKind::PrimaryFenced
                    | PublicErrorKind::StorageUnavailable
                    | PublicErrorKind::Overloaded
            ),
            ClientError::Application(application) => matches!(
                application.code(),
                ApplicationErrorCode::FreshnessUnsatisfied
                    | ApplicationErrorCode::SnapshotRetired
                    | ApplicationErrorCode::ProjectionDiverged
                    | ApplicationErrorCode::FollowerMode
                    | ApplicationErrorCode::PrimaryFenced
                    | ApplicationErrorCode::StorageUnavailable
                    | ApplicationErrorCode::Overloaded
            ),
            ClientError::Protocol(_)
            | ClientError::IdentifierGeneration(_)
            | ClientError::Tls(_)
            | ClientError::DetailsFree(_) => false,
        },
        ApplicationClientError::InvalidInput
        | ApplicationClientError::InvalidResponse
        | ApplicationClientError::IdentifierUnavailable => false,
    }
}

fn validate_query_response_identity(
    response: &app_v1::ExecuteQueryResponse,
    contract: &ApplicationContract,
    query_name: &str,
    module_hash: Option<[u8; 32]>,
    plan_hash: Option<[u8; 32]>,
) -> Result<(), ApplicationClientError> {
    let identity = response
        .identity
        .as_ref()
        .ok_or(ApplicationClientError::InvalidResponse)?;
    if identity.query_name.as_deref() != Some(query_name)
        || module_hash
            .is_some_and(|expected| identity.module_hash.as_deref() != Some(expected.as_slice()))
        || plan_hash.is_some_and(|expected| identity.plan_hash.as_slice() != expected.as_slice())
    {
        return Err(ApplicationClientError::InvalidResponse);
    }
    if let ApplicationContract::Exact {
        lineage,
        version,
        bundle_hash,
    } = contract
        && (identity.contract_lineage != *lineage
            || identity.contract_version != *version
            || bundle_hash.is_some_and(|expected| {
                identity.contract_bundle_hash.as_slice() != expected.as_slice()
            }))
    {
        return Err(ApplicationClientError::InvalidResponse);
    }
    Ok(())
}

fn raise_application_catalog_preflight(
    response: app_v1::GetApplicationCatalogResponse,
    contract: &ApplicationContract,
) -> Result<ApplicationCatalogPreflight, ApplicationClientError> {
    if response.schema != APPLICATION_CATALOG_SCHEMA_V1
        || response.contract_lineage.is_empty()
        || response.contract_version == 0
    {
        return Err(ApplicationClientError::InvalidResponse);
    }
    let contract_bundle_hash: [u8; 32] = response
        .contract_bundle_hash
        .try_into()
        .map_err(|_| ApplicationClientError::InvalidResponse)?;
    if let ApplicationContract::Exact {
        lineage,
        version,
        bundle_hash,
    } = contract
        && (response.contract_lineage != *lineage
            || response.contract_version != *version
            || bundle_hash.is_some_and(|expected| expected != contract_bundle_hash))
    {
        return Err(ApplicationClientError::InvalidResponse);
    }

    let mut query_module_hashes = Vec::with_capacity(response.query_module_hashes.len());
    for hash in response.query_module_hashes {
        query_module_hashes.push(
            hash.try_into()
                .map_err(|_| ApplicationClientError::InvalidResponse)?,
        );
    }
    if query_module_hashes
        .windows(2)
        .any(|pair| pair[0] >= pair[1])
    {
        return Err(ApplicationClientError::InvalidResponse);
    }

    let mut features = Vec::with_capacity(response.features.len());
    for view in response.features {
        let feature = match app_v1::ApplicationCatalogFeature::try_from(view.feature) {
            Ok(app_v1::ApplicationCatalogFeature::OperationalOptionalPredicates) => {
                ApplicationCatalogFeature::OperationalOptionalPredicates
            }
            Ok(app_v1::ApplicationCatalogFeature::StableCursorPages) => {
                ApplicationCatalogFeature::StableCursorPages
            }
            Ok(app_v1::ApplicationCatalogFeature::NullExistencePredicates) => {
                ApplicationCatalogFeature::NullExistencePredicates
            }
            Ok(app_v1::ApplicationCatalogFeature::BinaryTextPrefix) => {
                ApplicationCatalogFeature::BinaryTextPrefix
            }
            Ok(app_v1::ApplicationCatalogFeature::UnicodeFoldTextPrefixV1) => {
                ApplicationCatalogFeature::UnicodeFoldTextPrefixV1
            }
            Ok(app_v1::ApplicationCatalogFeature::ExactAggregates) => {
                ApplicationCatalogFeature::ExactAggregates
            }
            Ok(app_v1::ApplicationCatalogFeature::Unspecified) | Err(_) => {
                return Err(ApplicationClientError::InvalidResponse);
            }
        };
        let state = match app_v1::ApplicationCatalogFeatureState::try_from(view.state) {
            Ok(app_v1::ApplicationCatalogFeatureState::Available) => {
                ApplicationCatalogFeatureState::Available
            }
            Ok(app_v1::ApplicationCatalogFeatureState::Unavailable) => {
                ApplicationCatalogFeatureState::Unavailable
            }
            Ok(app_v1::ApplicationCatalogFeatureState::Unspecified) | Err(_) => {
                return Err(ApplicationClientError::InvalidResponse);
            }
        };
        features.push(ApplicationCatalogFeatureView { feature, state });
    }
    if features.len() != 6
        || features
            .windows(2)
            .any(|pair| pair[0].feature >= pair[1].feature)
    {
        return Err(ApplicationClientError::InvalidResponse);
    }

    Ok(ApplicationCatalogPreflight {
        contract_lineage: response.contract_lineage,
        contract_version: response.contract_version,
        contract_bundle_hash,
        query_module_hashes,
        features,
    })
}

pub(crate) fn validate_contract(
    contract: &ApplicationContract,
) -> Result<(), ApplicationClientError> {
    if let ApplicationContract::Exact {
        lineage, version, ..
    } = contract
        && (lineage.is_empty() || lineage.len() > 256 || *version == 0)
    {
        return Err(ApplicationClientError::InvalidInput);
    }
    Ok(())
}

fn lower_contract(contract: ApplicationContract) -> Option<app_v1::ContractSelector> {
    match contract {
        ApplicationContract::Active => None,
        ApplicationContract::Exact {
            lineage,
            version,
            bundle_hash,
        } => Some(app_v1::ContractSelector {
            lineage,
            version,
            bundle_hash: bundle_hash.map_or_else(Vec::new, |hash| hash.to_vec()),
        }),
    }
}

pub(crate) fn lower_value(value: ApplicationValue) -> Result<v1::Value, ApplicationClientError> {
    use v1::value::Kind;
    let kind = match value {
        ApplicationValue::Null => Kind::NullValue(v1::NullValue::NullValue as i32),
        ApplicationValue::Bool(value) => Kind::BoolValue(value),
        ApplicationValue::I64(value) => Kind::I64Value(value),
        ApplicationValue::U64(value) => Kind::U64Value(value),
        ApplicationValue::Decimal {
            coefficient_twos_complement,
            scale,
            precision,
        } => Kind::DecimalValue(v1::Decimal {
            coefficient_twos_complement,
            scale,
            precision,
        }),
        ApplicationValue::Money { currency, amount } => {
            let Kind::DecimalValue(amount) = lower_value(*amount)?
                .kind
                .ok_or(ApplicationClientError::InvalidInput)?
            else {
                return Err(ApplicationClientError::InvalidInput);
            };
            Kind::MoneyValue(v1::Money {
                currency,
                amount: Some(amount),
            })
        }
        ApplicationValue::String(value) => Kind::StringValue(value),
        ApplicationValue::Uuid(value) => Kind::UuidValue(value.as_bytes().to_vec()),
        ApplicationValue::Enum(name) if !name.is_empty() && name.len() <= 256 => {
            Kind::EnumValue(v1::EnumValue {
                type_id: 0,
                variant_id: 0,
                name,
            })
        }
        ApplicationValue::Enum(_) => return Err(ApplicationClientError::InvalidInput),
        ApplicationValue::EnumIdentity {
            type_id,
            variant_id,
            name,
        } if type_id != 0 && variant_id != 0 && !name.is_empty() && name.len() <= 256 => {
            Kind::EnumValue(v1::EnumValue {
                type_id,
                variant_id,
                name,
            })
        }
        ApplicationValue::EnumIdentity { .. } => {
            return Err(ApplicationClientError::InvalidInput);
        }
        ApplicationValue::Bytes(value) => Kind::BytesValue(value),
        ApplicationValue::Date(days_since_unix_epoch) => Kind::DateValue(v1::Date {
            days_since_unix_epoch,
        }),
        ApplicationValue::Timestamp { seconds, nanos } if nanos < 1_000_000_000 => {
            Kind::TimestampValue(v1::Timestamp { seconds, nanos })
        }
        ApplicationValue::Timestamp { .. } => {
            return Err(ApplicationClientError::InvalidInput);
        }
        ApplicationValue::Vector(value) => Kind::VectorValue(v1::VectorValue {
            components: value.into_components(),
        }),
        ApplicationValue::List(values) => Kind::ListValue(v1::ValueList {
            values: values
                .into_iter()
                .map(lower_value)
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ApplicationValue::Record(fields) => Kind::RecordValue(v1::ValueRecord {
            fields: fields
                .into_iter()
                .map(|(name, value)| {
                    Ok(v1::ValueField {
                        field_id: None,
                        name,
                        value: Some(lower_value(value)?),
                    })
                })
                .collect::<Result<Vec<_>, ApplicationClientError>>()?,
        }),
    };
    Ok(v1::Value { kind: Some(kind) })
}

const LOCAL_RAISED_QUERY_CACHE_CAP: usize = 256;
const LOCAL_RAISED_QUERY_HASH_SLOTS: usize = 512;
const SHARED_RAISED_QUERY_SHARDS: usize = 16;
const SHARED_RAISED_QUERY_SHARD_CAP: usize = 64;

#[derive(Clone)]
struct CachedRaisedQueryResult {
    wire_cache_id: u32,
    result: Arc<NamedQueryResult>,
}

struct LocalRaisedQueryCache {
    entries: Vec<CachedRaisedQueryResult>,
    next_slot: usize,
    by_wire_id: [u16; LOCAL_RAISED_QUERY_HASH_SLOTS],
}

impl Default for LocalRaisedQueryCache {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            next_slot: 0,
            by_wire_id: [0; LOCAL_RAISED_QUERY_HASH_SLOTS],
        }
    }
}

impl LocalRaisedQueryCache {
    fn bucket(wire_cache_id: u32) -> usize {
        (wire_cache_id as usize) & (LOCAL_RAISED_QUERY_HASH_SLOTS - 1)
    }

    fn lookup(&self, wire_cache_id: u32) -> Option<&Arc<NamedQueryResult>> {
        let bucket = Self::bucket(wire_cache_id);
        let idx1 = self.by_wire_id[bucket] as usize;
        if idx1 != 0
            && let Some(entry) = self.entries.get(idx1 - 1)
            && entry.wire_cache_id == wire_cache_id
        {
            return Some(&entry.result);
        }
        self.entries
            .iter()
            .find(|entry| entry.wire_cache_id == wire_cache_id)
            .map(|entry| &entry.result)
    }

    fn insert(&mut self, wire_cache_id: u32, result: Arc<NamedQueryResult>) {
        let bucket = Self::bucket(wire_cache_id);
        let entry = CachedRaisedQueryResult {
            wire_cache_id,
            result,
        };
        let slot = if self.entries.len() < LOCAL_RAISED_QUERY_CACHE_CAP {
            let slot = self.entries.len();
            self.entries.push(entry);
            slot
        } else {
            let slot = self.next_slot;
            self.entries[slot] = entry;
            self.next_slot = (slot + 1) % LOCAL_RAISED_QUERY_CACHE_CAP;
            slot
        };
        self.by_wire_id[bucket] = (slot + 1) as u16;
    }
}

#[derive(Default)]
struct SharedRaisedQueryShard {
    entries: Vec<CachedRaisedQueryResult>,
    next_slot: usize,
}

static SHARED_RAISED_QUERY_CACHE: OnceLock<
    [std::sync::RwLock<SharedRaisedQueryShard>; SHARED_RAISED_QUERY_SHARDS],
> = OnceLock::new();
#[cfg(feature = "test-fixtures")]
type BeforeRaiseQueryResultHook = Arc<dyn Fn(i32) + Send + Sync>;
#[cfg(feature = "test-fixtures")]
static BEFORE_RAISE_QUERY_RESULT_HOOK: OnceLock<
    std::sync::RwLock<Option<BeforeRaiseQueryResultHook>>,
> = OnceLock::new();

#[cfg(feature = "test-fixtures")]
fn before_raise_query_result_hook_slot()
-> &'static std::sync::RwLock<Option<BeforeRaiseQueryResultHook>> {
    BEFORE_RAISE_QUERY_RESULT_HOOK.get_or_init(|| std::sync::RwLock::new(None))
}

fn shared_raised_query_cache()
-> &'static [std::sync::RwLock<SharedRaisedQueryShard>; SHARED_RAISED_QUERY_SHARDS] {
    SHARED_RAISED_QUERY_CACHE.get_or_init(|| {
        std::array::from_fn(|_| std::sync::RwLock::new(SharedRaisedQueryShard::default()))
    })
}

std::thread_local! {
    static LOCAL_RAISED_QUERY_CACHE: std::cell::RefCell<LocalRaisedQueryCache> =
        std::cell::RefCell::new(LocalRaisedQueryCache::default());
}

/// Clears the current thread's local raised query cache and all process-shared
/// raised query cache shards (for deterministic cache-eviction tests).
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn clear_raised_query_caches_for_test() {
    LOCAL_RAISED_QUERY_CACHE.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            *guard = LocalRaisedQueryCache::default();
        }
    });
    for shard in shared_raised_query_cache() {
        if let Ok(mut guard) = shard.write() {
            guard.entries.clear();
            guard.next_slot = 0;
        }
    }
}

/// Installs or removes a deterministic test hook invoked immediately before
/// reconstructing a `NamedQueryResult` from a decoded `ExecuteQueryResponse`.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn install_before_raise_query_result_hook_for_test(hook: Option<BeforeRaiseQueryResultHook>) {
    if let Ok(mut guard) = before_raise_query_result_hook_slot().write() {
        *guard = hook;
    }
}

fn lookup_shared_raised_query_result(wire_cache_id: u32) -> Option<Arc<NamedQueryResult>> {
    let shard_idx = (wire_cache_id as usize) & (SHARED_RAISED_QUERY_SHARDS - 1);
    let guard = shared_raised_query_cache()[shard_idx].read().ok()?;
    guard
        .entries
        .iter()
        .find(|entry| entry.wire_cache_id == wire_cache_id)
        .map(|entry| Arc::clone(&entry.result))
}

fn insert_shared_raised_query_result(wire_cache_id: u32, result: Arc<NamedQueryResult>) {
    let shard_idx = (wire_cache_id as usize) & (SHARED_RAISED_QUERY_SHARDS - 1);
    let Ok(mut guard) = shared_raised_query_cache()[shard_idx].write() else {
        return;
    };
    if guard
        .entries
        .iter()
        .any(|entry| entry.wire_cache_id == wire_cache_id)
    {
        return;
    }
    let entry = CachedRaisedQueryResult {
        wire_cache_id,
        result,
    };
    if guard.entries.len() < SHARED_RAISED_QUERY_SHARD_CAP {
        guard.entries.push(entry);
    } else {
        let slot = guard.next_slot;
        guard.entries[slot] = entry;
        guard.next_slot = (slot + 1) % SHARED_RAISED_QUERY_SHARD_CAP;
    }
}

type CapturedClientWireResponse = (u32, Arc<app_v1::ExecuteQueryResponse>);

async fn with_client_wire_carrier<F: std::future::Future>(
    future: F,
) -> (F::Output, Option<CapturedClientWireResponse>) {
    let mut pinned = std::pin::pin!(future);
    let mut captured = None;
    let output = std::future::poll_fn(|cx| {
        let _guard = riffdb_proto::enter_client_query_wire_carrier_scope();
        let poll = pinned.as_mut().poll(cx);
        if let Some(latest) = riffdb_proto::take_captured_client_query_wire_response() {
            captured = Some(latest);
        }
        poll
    })
    .await;
    (output, captured)
}

fn raise_query_result_from_client_wire(
    response: app_v1::ExecuteQueryResponse,
    captured_wire: Option<CapturedClientWireResponse>,
) -> Result<NamedQueryResult, ApplicationClientError> {
    raise_query_result_shared_from_client_wire(response, captured_wire).map(Arc::unwrap_or_clone)
}

fn raise_query_result_shared_from_client_wire(
    response: app_v1::ExecuteQueryResponse,
    captured_wire: Option<CapturedClientWireResponse>,
) -> Result<Arc<NamedQueryResult>, ApplicationClientError> {
    #[cfg(feature = "test-fixtures")]
    if let Some(hook) = before_raise_query_result_hook_slot()
        .read()
        .ok()
        .and_then(|guard| guard.clone())
    {
        hook(response.selected_result_encoding);
    }
    if response.selected_result_encoding < 0
        && response.fields.is_empty()
        && response.compact_result.is_none()
        && response.packed_result.is_none()
    {
        let wire_cache_id = response.selected_result_encoding.unsigned_abs();
        if wire_cache_id >= riffdb_proto::CLIENT_WIRE_CARRIER_ID_BASE {
            if let Some(cached) = LOCAL_RAISED_QUERY_CACHE.with(|cell| {
                let guard = cell.try_borrow().ok()?;
                guard.lookup(wire_cache_id).cloned()
            }) {
                return Ok(cached);
            }
            if let Some(shared) = lookup_shared_raised_query_result(wire_cache_id) {
                LOCAL_RAISED_QUERY_CACHE.with(|cell| {
                    if let Ok(mut guard) = cell.try_borrow_mut() {
                        guard.insert(wire_cache_id, Arc::clone(&shared));
                    }
                });
                return Ok(shared);
            }
            let full_response = captured_wire
                .and_then(|(captured_id, full)| (captured_id == wire_cache_id).then_some(full))
                .or_else(|| riffdb_proto::lookup_client_query_wire_response(wire_cache_id));
            if let Some(full_response) = full_response {
                let raised = Arc::new(raise_query_result((*full_response).clone())?);
                insert_shared_raised_query_result(wire_cache_id, Arc::clone(&raised));
                LOCAL_RAISED_QUERY_CACHE.with(|cell| {
                    if let Ok(mut guard) = cell.try_borrow_mut() {
                        guard.insert(wire_cache_id, Arc::clone(&raised));
                    }
                });
                return Ok(raised);
            }
        }
    }
    raise_query_result(response).map(Arc::new)
}

#[doc(hidden)]
pub fn raise_query_result(
    response: app_v1::ExecuteQueryResponse,
) -> Result<NamedQueryResult, ApplicationClientError> {
    let identity = query_response_identity(&response)?;
    let disposition = query_page_disposition(&response)?;
    let selected_encoding =
        app_v1::NamedResultEncoding::try_from(response.selected_result_encoding)
            .map_err(|_| ApplicationClientError::InvalidResponse)?;
    let fields = match selected_encoding {
        app_v1::NamedResultEncoding::Unspecified | app_v1::NamedResultEncoding::LegacyRecords => {
            if response.compact_result.is_some() || response.packed_result.is_some() {
                return Err(ApplicationClientError::InvalidResponse);
            }
            raise_legacy_query_fields(response.fields)?
        }
        app_v1::NamedResultEncoding::CompactV1 => {
            if !response.fields.is_empty() || response.packed_result.is_some() {
                return Err(ApplicationClientError::InvalidResponse);
            }
            raise_compact_query_field(
                response
                    .compact_result
                    .ok_or(ApplicationClientError::InvalidResponse)?,
            )?
        }
        app_v1::NamedResultEncoding::PackedV1 => {
            return Err(ApplicationClientError::InvalidResponse);
        }
    };
    Ok(NamedQueryResult {
        outcome: response.outcome,
        application_head: response.application_head,
        fields,
        next_cursor: response.next_cursor,
        disposition,
        identity,
    })
}

/// Validates the page disposition and its required continuation evidence.
#[doc(hidden)]
pub fn query_page_disposition(
    response: &app_v1::ExecuteQueryResponse,
) -> Result<riffdb_types::QueryPageDisposition, ApplicationClientError> {
    match app_v1::QueryPageDisposition::try_from(response.disposition) {
        Ok(app_v1::QueryPageDisposition::Page | app_v1::QueryPageDisposition::Unspecified) => {
            Ok(riffdb_types::QueryPageDisposition::Page)
        }
        Ok(app_v1::QueryPageDisposition::BoundedProgress)
            if response
                .next_cursor
                .as_ref()
                .is_some_and(|cursor| !cursor.is_empty()) =>
        {
            Ok(riffdb_types::QueryPageDisposition::BoundedProgress)
        }
        _ => Err(ApplicationClientError::InvalidResponse),
    }
}

fn query_response_identity(
    response: &app_v1::ExecuteQueryResponse,
) -> Result<QueryResponseIdentity, ApplicationClientError> {
    let identity = response
        .identity
        .as_ref()
        .ok_or(ApplicationClientError::InvalidResponse)?;
    Ok(QueryResponseIdentity {
        contract_lineage: identity.contract_lineage.clone(),
        contract_version: identity.contract_version,
        contract_bundle_hash: identity
            .contract_bundle_hash
            .as_slice()
            .try_into()
            .map_err(|_| ApplicationClientError::InvalidResponse)?,
        module_hash: identity
            .module_hash
            .as_deref()
            .ok_or(ApplicationClientError::InvalidResponse)?
            .try_into()
            .map_err(|_| ApplicationClientError::InvalidResponse)?,
        query_name: identity
            .query_name
            .clone()
            .ok_or(ApplicationClientError::InvalidResponse)?,
        plan_hash: identity
            .plan_hash
            .as_slice()
            .try_into()
            .map_err(|_| ApplicationClientError::InvalidResponse)?,
    })
}

fn raise_legacy_query_fields(
    wire_fields: Vec<app_v1::ResultField>,
) -> Result<BTreeMap<String, ApplicationResultField>, ApplicationClientError> {
    let mut fields = BTreeMap::new();
    for field in wire_fields {
        let cardinality = match app_v1::ResultCardinality::try_from(field.cardinality) {
            Ok(app_v1::ResultCardinality::One) => ApplicationCardinality::One,
            Ok(app_v1::ResultCardinality::Maybe) => ApplicationCardinality::Maybe,
            Ok(app_v1::ResultCardinality::Many) => ApplicationCardinality::Many,
            Ok(app_v1::ResultCardinality::Unspecified) | Err(_) => {
                return Err(ApplicationClientError::InvalidResponse);
            }
        };
        let records = field
            .records
            .into_iter()
            .map(|record| {
                let mut fields = BTreeMap::new();
                for field in record.fields {
                    if fields
                        .insert(
                            field.name,
                            raise_value(
                                field.value.ok_or(ApplicationClientError::InvalidResponse)?,
                            )?,
                        )
                        .is_some()
                    {
                        return Err(ApplicationClientError::InvalidResponse);
                    }
                }
                Ok(ApplicationRecord {
                    entity: record.entity,
                    fields,
                })
            })
            .collect::<Result<Vec<_>, ApplicationClientError>>()?;
        if fields
            .insert(
                field.name,
                ApplicationResultField {
                    cardinality,
                    records,
                },
            )
            .is_some()
        {
            return Err(ApplicationClientError::InvalidResponse);
        }
    }
    Ok(fields)
}

fn raise_compact_query_field(
    field: app_v1::CompactResultField,
) -> Result<BTreeMap<String, ApplicationResultField>, ApplicationClientError> {
    if field.name.is_empty() || field.entity.is_empty() || field.fields.is_empty() {
        return Err(ApplicationClientError::InvalidResponse);
    }
    let cardinality = match app_v1::ResultCardinality::try_from(field.cardinality) {
        Ok(app_v1::ResultCardinality::Many) => ApplicationCardinality::Many,
        _ => return Err(ApplicationClientError::InvalidResponse),
    };
    let mut names = BTreeSet::new();
    for name in &field.fields {
        if name.is_empty() || !names.insert(name.as_str()) {
            return Err(ApplicationClientError::InvalidResponse);
        }
    }
    let width = field.fields.len();
    let records = field
        .rows
        .into_iter()
        .map(|row| {
            if row.values.len() != width {
                return Err(ApplicationClientError::InvalidResponse);
            }
            let fields = field
                .fields
                .iter()
                .cloned()
                .zip(row.values)
                .map(|(name, value)| Ok((name, raise_value(value)?)))
                .collect::<Result<BTreeMap<_, _>, ApplicationClientError>>()?;
            Ok(ApplicationRecord {
                entity: field.entity.clone(),
                fields,
            })
        })
        .collect::<Result<Vec<_>, ApplicationClientError>>()?;
    Ok(BTreeMap::from([(
        field.name,
        ApplicationResultField {
            cardinality,
            records,
        },
    )]))
}

#[doc(hidden)]
pub fn raise_value(value: v1::Value) -> Result<ApplicationValue, ApplicationClientError> {
    use v1::value::Kind;
    match value.kind.ok_or(ApplicationClientError::InvalidResponse)? {
        Kind::NullValue(_) => Ok(ApplicationValue::Null),
        Kind::BoolValue(value) => Ok(ApplicationValue::Bool(value)),
        Kind::I64Value(value) => Ok(ApplicationValue::I64(value)),
        Kind::U64Value(value) => Ok(ApplicationValue::U64(value)),
        Kind::DecimalValue(value) => Ok(ApplicationValue::Decimal {
            coefficient_twos_complement: value.coefficient_twos_complement,
            scale: value.scale,
            precision: value.precision,
        }),
        Kind::MoneyValue(value) => {
            let amount = value
                .amount
                .ok_or(ApplicationClientError::InvalidResponse)?;
            Ok(ApplicationValue::Money {
                currency: value.currency,
                amount: Box::new(ApplicationValue::Decimal {
                    coefficient_twos_complement: amount.coefficient_twos_complement,
                    scale: amount.scale,
                    precision: amount.precision,
                }),
            })
        }
        Kind::StringValue(value) => Ok(ApplicationValue::String(value)),
        Kind::BytesValue(value) => Ok(ApplicationValue::Bytes(value)),
        Kind::UuidValue(value) => {
            let bytes: [u8; 16] = value
                .as_slice()
                .try_into()
                .map_err(|_| ApplicationClientError::InvalidResponse)?;
            Ok(ApplicationValue::Uuid(ApplicationUuid::from_bytes(bytes)))
        }
        Kind::EnumValue(value) if !value.name.is_empty() => Ok(ApplicationValue::Enum(value.name)),
        Kind::ListValue(values) => Ok(ApplicationValue::List(
            values
                .values
                .into_iter()
                .map(raise_value)
                .collect::<Result<Vec<_>, _>>()?,
        )),
        Kind::RecordValue(record) => {
            let mut fields = BTreeMap::new();
            for field in record.fields {
                if field.name.is_empty()
                    || fields
                        .insert(
                            field.name,
                            raise_value(
                                field.value.ok_or(ApplicationClientError::InvalidResponse)?,
                            )?,
                        )
                        .is_some()
                {
                    return Err(ApplicationClientError::InvalidResponse);
                }
            }
            Ok(ApplicationValue::Record(fields))
        }
        Kind::DateValue(value) => Ok(ApplicationValue::Date(value.days_since_unix_epoch)),
        Kind::TimestampValue(value) if value.nanos < 1_000_000_000 => {
            Ok(ApplicationValue::Timestamp {
                seconds: value.seconds,
                nanos: value.nanos,
            })
        }
        Kind::VectorValue(value) => riffdb_types::CanonicalVector::new(value.components)
            .map(ApplicationValue::Vector)
            .map_err(|_| ApplicationClientError::InvalidResponse),
        Kind::TimestampValue(_) | Kind::EnumValue(_) => {
            Err(ApplicationClientError::InvalidResponse)
        }
    }
}

fn format_uuid_text(bytes: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(36);
    for (index, byte) in bytes.iter().copied().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            output.push('-');
        }
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

fn parse_uuid(value: &str) -> Result<[u8; 16], ApplicationClientError> {
    if value.len() != 36 {
        return Err(ApplicationClientError::InvalidInput);
    }
    let bytes = value.as_bytes();
    if [8, 13, 18, 23]
        .into_iter()
        .any(|index| bytes[index] != b'-')
    {
        return Err(ApplicationClientError::InvalidInput);
    }
    let mut output = [0_u8; 16];
    let mut encoded = bytes.iter().copied().filter(|byte| *byte != b'-');
    for byte in &mut output {
        let high = encoded
            .next()
            .and_then(hex_nibble)
            .ok_or(ApplicationClientError::InvalidInput)?;
        let low = encoded
            .next()
            .and_then(hex_nibble)
            .ok_or(ApplicationClientError::InvalidInput)?;
        *byte = (high << 4) | low;
    }
    encoded
        .next()
        .is_none()
        .then_some(output)
        .ok_or(ApplicationClientError::InvalidInput)
}

const fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routed_replica_share_is_a_quarter_capped_at_the_freshness_wait() {
        let now = Instant::now();
        assert_eq!(
            routed_replica_share(now + Duration::from_secs(30)),
            MAX_ROUTED_REPLICA_FRESHNESS_WAIT
        );
        let short = routed_replica_share(now + Duration::from_millis(400));
        assert!(short <= Duration::from_millis(100), "{short:?}");
        assert_eq!(routed_replica_share(now), Duration::ZERO);
    }

    fn pin(database: &str, version: u64) -> PinnedContractIdentity {
        PinnedContractIdentity {
            database: database.to_owned(),
            lineage: "Ledger".to_owned(),
            version,
            bundle_hash: [u8::try_from(version).unwrap_or(0xff); 32],
            ancestry: Vec::new(),
            startup_contract_wait: Duration::ZERO,
        }
    }

    // req: DRV-019
    #[test]
    fn a_shared_topology_selects_the_calling_applications_pinned_identity() {
        let mut pins = Vec::new();
        record_pinned_contract(&mut pins, pin("default", 1));
        record_pinned_contract(&mut pins, pin("default", 2));
        let exact = |version| PinSelector {
            database: Some("default"),
            lineage: Some("Ledger"),
            version: Some(version),
        };
        // The defect: one slot held the last verified identity (v2), so a v1
        // replica answer was compared with v2 and refused.
        assert_eq!(exact(1).select(&pins), Some(pin("default", 1)));
        assert_eq!(exact(2).select(&pins), Some(pin("default", 2)));
        // A call naming no verified identity gets the latest one and fails
        // closed on mismatch, as a single-application client always has.
        assert_eq!(exact(3).select(&pins), Some(pin("default", 2)));
        assert_eq!(
            PinSelector::default().select(&pins),
            Some(pin("default", 2))
        );
        assert_eq!(PinSelector::default().select(&[]), None);
        let other_database = PinSelector {
            database: Some("other"),
            ..exact(1)
        };
        assert_eq!(other_database.select(&pins), Some(pin("default", 2)));

        // Re-verifying one identity replaces it; the set stays bounded.
        record_pinned_contract(&mut pins, pin("default", 1));
        assert_eq!(pins, vec![pin("default", 2), pin("default", 1)]);
        for version in 3..=u64::try_from(MAX_PINNED_CONTRACTS).unwrap() + 3 {
            record_pinned_contract(&mut pins, pin("default", version));
        }
        assert_eq!(pins.len(), MAX_PINNED_CONTRACTS);
        assert!(pins.iter().all(|kept| kept.version > 2));
    }
    use riffdb_errors::ApplicationErrorCode;

    #[test]
    fn exact_tonic_endpoint_defaults_tcp_nodelay_on() {
        // tonic is exact-pinned at 0.14.6 by the workspace. This executable
        // assertion accompanies WP-632's source receipt so a dependency
        // change cannot silently reintroduce Nagle delay into the diagnosis.
        let endpoint = Endpoint::from_static("http://127.0.0.1:7443");
        assert!(endpoint.get_tcp_nodelay());
    }

    #[test]
    fn named_query_builder_is_name_addressed_and_module_pinned() {
        let mut parameters = BTreeMap::new();
        parameters.insert(
            "organization_id".to_owned(),
            ApplicationValue::String("01900000-0000-7000-8000-000000000001".to_owned()),
        );
        let query = NamedQuery::new(
            ApplicationContract::Exact {
                lineage: "TicketDesk".to_owned(),
                version: 1,
                bundle_hash: None,
            },
            "TicketPage",
            Some([7; 32]),
            parameters,
            None,
        )
        .expect("query");
        assert_eq!(query.name, "TicketPage");
        assert_eq!(query.module_hash, Some([7; 32]));
    }

    #[test]
    fn generated_query_options_preserve_cursor_and_read_fence() {
        let query = NamedQuery::new(
            ApplicationContract::Exact {
                lineage: "TicketDesk".to_owned(),
                version: 1,
                bundle_hash: Some([9; 32]),
            },
            "TicketPage",
            Some([7; 32]),
            BTreeMap::new(),
            None,
        )
        .expect("query")
        .with_options(
            QueryOptions::new()
                .after("opaque-cursor")
                .read_after_commit(41)
                .at_least_admission_head(),
        )
        .expect("options");
        assert_eq!(query.cursor.as_deref(), Some("opaque-cursor"));
        assert_eq!(query.minimum_application_head, Some(41));
        assert!(query.admission_head_consistency);
        assert!(
            NamedQuery::new(
                ApplicationContract::Active,
                "TicketPage",
                Some([7; 32]),
                BTreeMap::new(),
                None,
            )
            .expect("query")
            .with_options(QueryOptions::new().read_after_commit(0))
            .is_err()
        );
    }

    // req: OQ-031
    #[test]
    fn generated_cursor_routing_preserves_low_level_options_and_rejects_collision() {
        let routed = QueryOptions::new()
            .read_after_commit(41)
            .at_least_admission_head()
            .with_generated_cursor(Some("generated-cursor".to_owned()))
            .expect("generated cursor");
        assert_eq!(routed.cursor.as_deref(), Some("generated-cursor"));
        assert_eq!(routed.read_after_commit, Some(41));
        assert!(routed.admission_head);

        let first_page = QueryOptions::new()
            .read_after_commit(42)
            .with_generated_cursor(None)
            .expect("first page");
        assert_eq!(first_page.cursor, None);
        assert_eq!(first_page.read_after_commit, Some(42));

        assert!(matches!(
            QueryOptions::new()
                .after("low-level-cursor")
                .with_generated_cursor(Some("generated-cursor".to_owned())),
            Err(ApplicationClientError::InvalidInput)
        ));
    }

    #[test]
    fn query_response_raises_only_names_and_typed_values() {
        let response = app_v1::ExecuteQueryResponse {
            disposition: 0,
            identity: Some(app_v1::QueryIdentity {
                contract_lineage: "TicketDesk".to_owned(),
                contract_version: 1,
                contract_bundle_hash: vec![1; 32],
                query_name: Some("TicketPage".to_owned()),
                plan_hash: vec![2; 32],
                module_hash: Some(vec![3; 32]),
            }),
            outcome: "Found".to_owned(),
            application_head: 4,
            fields: vec![app_v1::ResultField {
                name: "ticket".to_owned(),
                cardinality: app_v1::ResultCardinality::One as i32,
                records: vec![app_v1::ResultRecord {
                    fields: vec![app_v1::Parameter {
                        name: "title".to_owned(),
                        value: Some(v1::Value {
                            kind: Some(v1::value::Kind::StringValue("Hello".to_owned())),
                        }),
                    }],
                    entity: "Ticket".to_owned(),
                }],
            }],
            next_cursor: None,
            selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
            compact_result: None,
            packed_result: None,
        };
        let result = raise_query_result(response).expect("result");
        assert_eq!(result.outcome, "Found");
        assert_eq!(result.identity.contract_lineage, "TicketDesk");
        assert_eq!(result.identity.contract_version, 1);
        assert_eq!(result.identity.contract_bundle_hash, [1; 32]);
        assert_eq!(result.identity.module_hash, [3; 32]);
        assert_eq!(result.identity.query_name, "TicketPage");
        assert_eq!(result.identity.plan_hash, [2; 32]);
        assert_eq!(
            result.fields["ticket"].records[0].fields["title"],
            ApplicationValue::String("Hello".to_owned())
        );
    }

    #[test]
    fn generated_identity_expectations_reject_contract_module_and_name_drift() {
        let response = app_v1::ExecuteQueryResponse {
            identity: Some(app_v1::QueryIdentity {
                contract_lineage: "TicketDesk".to_owned(),
                contract_version: 1,
                contract_bundle_hash: vec![1; 32],
                query_name: Some("TicketPage".to_owned()),
                plan_hash: vec![2; 32],
                module_hash: Some(vec![3; 32]),
            }),
            ..Default::default()
        };
        let contract = ApplicationContract::Exact {
            lineage: "TicketDesk".to_owned(),
            version: 1,
            bundle_hash: Some([1; 32]),
        };
        validate_query_response_identity(
            &response,
            &contract,
            "TicketPage",
            Some([3; 32]),
            Some([2; 32]),
        )
        .expect("exact identity");
        assert!(matches!(
            validate_query_response_identity(
                &response,
                &contract,
                "Other",
                Some([3; 32]),
                Some([2; 32])
            ),
            Err(ApplicationClientError::InvalidResponse)
        ));
        assert!(matches!(
            validate_query_response_identity(
                &response,
                &contract,
                "TicketPage",
                Some([4; 32]),
                Some([2; 32])
            ),
            Err(ApplicationClientError::InvalidResponse)
        ));
        assert!(matches!(
            validate_query_response_identity(
                &response,
                &contract,
                "TicketPage",
                Some([3; 32]),
                Some([4; 32])
            ),
            Err(ApplicationClientError::InvalidResponse)
        ));
        let changed_contract = ApplicationContract::Exact {
            lineage: "TicketDesk".to_owned(),
            version: 1,
            bundle_hash: Some([9; 32]),
        };
        assert!(matches!(
            validate_query_response_identity(
                &response,
                &changed_contract,
                "TicketPage",
                Some([3; 32]),
                Some([2; 32])
            ),
            Err(ApplicationClientError::InvalidResponse)
        ));
    }

    #[test]
    fn application_catalog_preflight_is_exact_closed_and_name_only() {
        let contract = ApplicationContract::Exact {
            lineage: "TicketDesk".to_owned(),
            version: 3,
            bundle_hash: Some([7; 32]),
        };
        let response = app_v1::GetApplicationCatalogResponse {
            schema: APPLICATION_CATALOG_SCHEMA_V1.to_owned(),
            contract_lineage: "TicketDesk".to_owned(),
            contract_version: 3,
            contract_bundle_hash: vec![7; 32],
            query_module_hashes: vec![vec![3; 32], vec![5; 32]],
            features: [
                app_v1::ApplicationCatalogFeature::OperationalOptionalPredicates,
                app_v1::ApplicationCatalogFeature::StableCursorPages,
                app_v1::ApplicationCatalogFeature::NullExistencePredicates,
                app_v1::ApplicationCatalogFeature::BinaryTextPrefix,
                app_v1::ApplicationCatalogFeature::UnicodeFoldTextPrefixV1,
                app_v1::ApplicationCatalogFeature::ExactAggregates,
            ]
            .into_iter()
            .map(|feature| app_v1::ApplicationCatalogFeatureView {
                feature: feature as i32,
                state: if feature == app_v1::ApplicationCatalogFeature::UnicodeFoldTextPrefixV1 {
                    app_v1::ApplicationCatalogFeatureState::Unavailable as i32
                } else {
                    app_v1::ApplicationCatalogFeatureState::Available as i32
                },
            })
            .collect(),
            ..Default::default()
        };

        let preflight =
            raise_application_catalog_preflight(response, &contract).expect("preflight");
        assert_eq!(preflight.contract_lineage, "TicketDesk");
        assert_eq!(preflight.contract_version, 3);
        assert_eq!(preflight.contract_bundle_hash, [7; 32]);
        assert_eq!(preflight.query_module_hashes, vec![[3; 32], [5; 32]]);
        assert!(preflight.is_available(ApplicationCatalogFeature::BinaryTextPrefix));
        assert!(!preflight.is_available(ApplicationCatalogFeature::UnicodeFoldTextPrefixV1));
    }

    #[test]
    fn application_catalog_preflight_rejects_identity_and_registry_drift() {
        let contract = ApplicationContract::Exact {
            lineage: "TicketDesk".to_owned(),
            version: 3,
            bundle_hash: Some([7; 32]),
        };
        let response = app_v1::GetApplicationCatalogResponse {
            schema: APPLICATION_CATALOG_SCHEMA_V1.to_owned(),
            contract_lineage: "TicketDesk".to_owned(),
            contract_version: 4,
            contract_bundle_hash: vec![7; 32],
            ..Default::default()
        };
        assert!(matches!(
            raise_application_catalog_preflight(response, &contract),
            Err(ApplicationClientError::InvalidResponse)
        ));

        let response = app_v1::GetApplicationCatalogResponse {
            schema: APPLICATION_CATALOG_SCHEMA_V1.to_owned(),
            contract_lineage: "TicketDesk".to_owned(),
            contract_version: 3,
            contract_bundle_hash: vec![7; 32],
            query_module_hashes: vec![vec![5; 32], vec![3; 32]],
            ..Default::default()
        };
        assert!(matches!(
            raise_application_catalog_preflight(response, &contract),
            Err(ApplicationClientError::InvalidResponse)
        ));
    }

    #[test]
    fn generated_batch_bounds_and_resume_checkpoint_are_closed() {
        let options = GeneratedBatchOptions::new(MAX_GENERATED_BATCH_CONCURRENCY)
            .expect("maximum concurrency")
            .with_checkpoint(4_096);
        options.validate(4_096).expect("complete checkpoint");
        assert_eq!(options.checkpoint, 4_096);

        assert_eq!(
            GeneratedBatchOptions::new(0),
            Err(GeneratedBatchError::InvalidBounds)
        );
        assert_eq!(
            GeneratedBatchOptions::new(MAX_GENERATED_BATCH_CONCURRENCY + 1),
            Err(GeneratedBatchError::InvalidBounds)
        );
        assert_eq!(
            GeneratedBatchOptions::new(1)
                .expect("options")
                .with_checkpoint(2)
                .validate(1),
            Err(GeneratedBatchError::InvalidBounds)
        );
        assert_eq!(
            GeneratedBatchOptions::new(1)
                .expect("options")
                .validate(4_097),
            Err(GeneratedBatchError::InvalidBounds)
        );
    }

    #[test]
    fn generated_transport_batches_never_exceed_the_item_concurrency_bound() {
        for item_concurrency in 1..=MAX_GENERATED_BATCH_CONCURRENCY {
            let (batch_size, transport_concurrency) =
                generated_transport_batch_policy(item_concurrency);
            assert!((1..=MAX_GENERATED_TRANSPORT_BATCH_ITEMS).contains(&batch_size));
            assert!(transport_concurrency > 0);
            assert!(batch_size * transport_concurrency <= item_concurrency);
        }
        assert_eq!(generated_transport_batch_policy(64), (16, 4));
        assert_eq!(generated_transport_batch_policy(128), (16, 8));
        assert_eq!(generated_transport_batch_policy(384), (16, 24));
        assert_eq!(generated_transport_batch_policy(17), (8, 2));
    }

    #[test]
    fn ordinary_transport_batch_bound_is_closed_before_submission() {
        assert_eq!(
            validate_idempotent_transport_batch_len(0),
            Err(IdempotentTransportBatchError::Empty)
        );
        assert_eq!(validate_idempotent_transport_batch_len(1), Ok(()));
        assert_eq!(
            validate_idempotent_transport_batch_len(MAX_GENERATED_TRANSPORT_BATCH_ITEMS),
            Ok(())
        );
        assert_eq!(
            validate_idempotent_transport_batch_len(MAX_GENERATED_TRANSPORT_BATCH_ITEMS + 1),
            Err(IdempotentTransportBatchError::TooManyItems)
        );
    }

    #[derive(Clone)]
    struct StubBatchCommand {
        outcome: &'static str,
        key: &'static str,
    }

    impl GeneratedCommand for StubBatchCommand {
        type Outcome = String;

        fn idempotent_command(
            &self,
        ) -> Result<crate::IdempotentCommand, crate::generated::GeneratedCommandError> {
            crate::IdempotentCommand::new(
                "OkCommand",
                Some(1),
                v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: vec![v1::ValueField {
                            field_id: Some(1),
                            name: String::new(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::StringValue(self.key.to_owned())),
                            }),
                        }],
                    })),
                },
            )
            .map_err(|_| crate::generated::GeneratedCommandError::InvalidInputShape)
        }

        fn outcome_request(
            &self,
            request_id: riffdb_types::RequestId,
        ) -> Result<v1::GetOutcomeRequest, crate::generated::GeneratedCommandError> {
            Ok(v1::GetOutcomeRequest {
                request_id: request_id.into_bytes().to_vec(),
                contract_lineage: "lineage".to_owned(),
                command_name: "OkCommand".to_owned(),
                idempotency_key: self.key.to_owned(),
                outcome_uri: None,
            })
        }

        fn decode_outcome(
            &self,
            response: &v1::ExecuteCommandResponse,
        ) -> Result<Self::Outcome, crate::generated::GeneratedCommandError> {
            if response.outcome_type == self.outcome {
                Ok(self.outcome.to_owned())
            } else {
                Err(crate::generated::GeneratedCommandError::InvalidOutcomeShape)
            }
        }

        fn workflow_successor_revisions(
            &self,
            response: &v1::ExecuteCommandResponse,
        ) -> Result<
            Vec<crate::generated::WorkflowSuccessorRevision>,
            crate::generated::GeneratedCommandError,
        > {
            if response.outcome_type == "Workflow" {
                Ok(vec![
                    crate::generated::WorkflowSuccessorRevision::generated("work", 8),
                ])
            } else {
                Ok(Vec::new())
            }
        }
    }

    fn stub_command(outcome: &'static str, key: &'static str) -> StubBatchCommand {
        StubBatchCommand { outcome, key }
    }

    fn stub_response(outcome: &str) -> v1::ExecuteCommandResponse {
        v1::ExecuteCommandResponse {
            status: v1::execute_command_response::CompletionStatus::ExecutedReadOnly as i32,
            commit_sequence: 0,
            contract_version: 1,
            plan_hash: vec![0x44; 32],
            outcome_type: outcome.to_owned(),
            outcome: Some(v1::Value {
                kind: Some(v1::value::Kind::NullValue(v1::NullValue::NullValue as i32)),
            }),
            provenance_uri: String::new(),
            durability_mode: String::new(),
            outcome_uri: None,
            history_incarnation: 1,
        }
    }

    #[test]
    fn typed_command_results_preserve_generated_workflow_revision_evidence() {
        let command = stub_command("Workflow", "workflow-key");
        let response = stub_response("Workflow");
        let outcome = command.decode_outcome(&response).expect("outcome");
        let result = typed_command_result(&command, outcome, response).expect("typed result");

        assert_eq!(result.workflow_revisions.len(), 1);
        assert_eq!(result.workflow_revisions[0].binding(), "work");
        assert_eq!(result.workflow_revisions[0].revision(), 8);
    }

    fn stub_error_item(code: ApplicationErrorCode) -> v1::ExecuteCommandBatchItem {
        v1::ExecuteCommandBatchItem {
            result: Some(v1::execute_command_batch_item::Result::Error(
                riffdb_proto::application_error_to_proto(&ApplicationError::new(
                    code,
                    ApplicationOperation::BatchCommand,
                    ApplicationErrorContext::empty(),
                    None,
                )),
            )),
        }
    }

    fn application_overloaded() -> ClientError {
        ClientError::Application(Box::new(ApplicationError::new(
            ApplicationErrorCode::Overloaded,
            ApplicationOperation::BatchCommand,
            ApplicationErrorContext::empty(),
            None,
        )))
    }

    fn block_on_with_time<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("test runtime")
            .block_on(future)
    }

    /// Scripted ExecuteRetryAttempt mirror of client.rs tests::ExecuteAttempts.
    struct ScriptedExecuteAttempts {
        results: std::collections::VecDeque<Result<v1::ExecuteCommandResponse, ClientError>>,
        requests: Vec<v1::ExecuteCommandRequest>,
    }

    impl ScriptedExecuteAttempts {
        fn new(
            results: impl IntoIterator<Item = Result<v1::ExecuteCommandResponse, ClientError>>,
        ) -> Self {
            Self {
                results: results.into_iter().collect(),
                requests: Vec::new(),
            }
        }
    }

    impl crate::client::ExecuteRetryAttempt for ScriptedExecuteAttempts {
        async fn submit_execute_attempt(
            &mut self,
            request: v1::ExecuteCommandRequest,
            _metadata: &CallMetadata,
        ) -> Result<v1::ExecuteCommandResponse, ClientError> {
            self.requests.push(request);
            self.results.pop_front().expect("scripted execute result")
        }
    }

    struct FixedRequestIds {
        values: std::collections::VecDeque<riffdb_types::RequestId>,
    }

    impl crate::client::RetryRequestIdSource for FixedRequestIds {
        fn next_request_id(
            &mut self,
        ) -> Result<riffdb_types::RequestId, crate::IdentifierGenerationError> {
            self.values
                .pop_front()
                .ok_or(crate::IdentifierGenerationError::EntropyUnavailable)
        }
    }

    fn request_id(ordinal: u8) -> riffdb_types::RequestId {
        riffdb_types::RequestId::from_unix_milliseconds_and_random(
            u64::from(ordinal),
            [ordinal; 10],
        )
        .expect("request id")
    }

    #[test]
    fn batch_items_non_retryable_errors_surface_without_reentry_candidates() {
        let prepared = vec![
            (0, stub_command("Ok", "k0")),
            (1, stub_command("Ok", "k1")),
            (2, stub_command("Ok", "k2")),
        ];
        let items = vec![
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(
                    stub_response("Ok"),
                )),
            },
            stub_error_item(ApplicationErrorCode::InputInvalid),
            stub_error_item(ApplicationErrorCode::AuthorizationDenied),
        ];
        let (resolved, reenter) = resolve_generated_batch_items(prepared, items);
        assert!(reenter.is_empty(), "non-retryable errors must not re-enter");
        assert_eq!(resolved.len(), 3);
        assert!(resolved[0].1.is_ok());
        assert!(matches!(
            &resolved[1].1,
            Err(GeneratedExecutionError::Client(ClientError::Application(error)))
                if error.code() == ApplicationErrorCode::InputInvalid
        ));
        assert!(matches!(
            &resolved[2].1,
            Err(GeneratedExecutionError::Client(ClientError::Application(error)))
                if error.code() == ApplicationErrorCode::AuthorizationDenied
        ));
        assert_eq!(
            resolved.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn batch_items_registry_retryable_errors_are_reentry_candidates() {
        let prepared = vec![
            (0, stub_command("A", "k0")),
            (1, stub_command("B", "k1")),
            (2, stub_command("C", "k2")),
            (3, stub_command("D", "k3")),
        ];
        let items = vec![
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(
                    stub_response("A"),
                )),
            },
            stub_error_item(ApplicationErrorCode::OutcomeUnknown),
            stub_error_item(ApplicationErrorCode::Overloaded),
            stub_error_item(ApplicationErrorCode::StorageUnavailable),
        ];
        let (resolved, reenter) = resolve_generated_batch_items(prepared, items);
        assert_eq!(resolved.len(), 1);
        assert!(resolved[0].1.is_ok());
        assert_eq!(
            reenter
                .iter()
                .map(|candidate| candidate.index)
                .collect::<Vec<_>>(),
            vec![1, 2, 3],
            "Retry and ResolveWithSameIdempotencyKey must re-enter"
        );
        assert!(reenter.iter().all(|c| c.protocol_failure.is_none()));
        assert_eq!(
            ApplicationErrorCode::Overloaded.recovery_action(),
            ApplicationRecoveryAction::Retry
        );
        assert_eq!(
            ApplicationErrorCode::OutcomeUnknown.recovery_action(),
            ApplicationRecoveryAction::ResolveWithSameIdempotencyKey
        );
    }

    #[test]
    fn batch_items_corrupt_or_unset_error_arms_reenter() {
        let prepared = vec![
            (0, stub_command("A", "k0")),
            (1, stub_command("B", "k1")),
            (2, stub_command("C", "k2")),
        ];
        let corrupt = v1::ExecuteCommandBatchItem {
            result: Some(v1::execute_command_batch_item::Result::Error(
                app_v1::ApplicationError {
                    envelope_version: 0,
                    code: 0,
                    category: 0,
                    recovery_action: 0,
                    operation: 0,
                    ..Default::default()
                },
            )),
        };
        let items = vec![
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(
                    stub_response("A"),
                )),
            },
            corrupt,
            v1::ExecuteCommandBatchItem { result: None },
        ];
        let (resolved, reenter) = resolve_generated_batch_items(prepared, items);
        assert_eq!(resolved.len(), 1);
        assert_eq!(
            reenter
                .iter()
                .map(|candidate| candidate.index)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            reenter[0].protocol_failure.map(|f| f.kind()),
            Some(crate::ProtocolFailureKind::InvalidApplicationErrorDetails)
        );
        assert_eq!(
            reenter[1].protocol_failure.map(|f| f.kind()),
            Some(crate::ProtocolFailureKind::InvalidInboundMessage)
        );
    }

    #[test]
    fn complete_batch_items_retries_all_overloaded_through_real_budget_and_succeeds() {
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        let prepared = vec![
            (0, stub_command("Ok", "k0")),
            (1, stub_command("Ok", "k1")),
            (2, stub_command("Ok", "k2")),
        ];
        let items = vec![
            stub_error_item(ApplicationErrorCode::Overloaded),
            stub_error_item(ApplicationErrorCode::Overloaded),
            stub_error_item(ApplicationErrorCode::Overloaded),
        ];
        let attempt_counts: Arc<Mutex<HashMap<usize, usize>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let recovered = block_on_with_time(complete_batch_items_with_reentry(
            prepared,
            items,
            |index, command| {
                let attempt_counts = Arc::clone(&attempt_counts);
                async move {
                    let generic = command.idempotent_command().expect("stub command shape");
                    let success = stub_response(command.outcome);
                    let mut attempts = ScriptedExecuteAttempts::new([
                        Err(application_overloaded()),
                        Ok(success.clone()),
                    ]);
                    let mut ids = FixedRequestIds {
                        values: [request_id(10 + index as u8), request_id(40 + index as u8)]
                            .into_iter()
                            .collect(),
                    };
                    let response = crate::client::execute_retry_attempts(
                        &mut attempts,
                        &generic,
                        AttemptBudget::new(3).expect("budget"),
                        &CallMetadata::default(),
                        &mut ids,
                    )
                    .await
                    .expect("capacity frees on second attempt");
                    attempt_counts
                        .lock()
                        .expect("counts")
                        .insert(index, attempts.requests.len());
                    let outcome = command
                        .decode_outcome(&response)
                        .map_err(GeneratedExecutionError::CommandShape)
                        .and_then(|outcome| typed_command_result(&command, outcome, response));
                    (index, outcome)
                }
            },
        ));
        assert_eq!(recovered.len(), 3);
        assert!(recovered.iter().all(|(_, result)| result.is_ok()));
        let counts = attempt_counts.lock().expect("counts");
        assert_eq!(counts.len(), 3);
        assert!(
            counts.values().all(|count| *count > 1),
            "mock must record multi-attempt real RetryState path: {counts:?}"
        );
    }

    #[test]
    fn complete_batch_items_real_budget_exhaustion_surfaces_err_while_siblings_succeed() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let prepared = vec![
            (0, stub_command("Ok", "k0")),
            (1, stub_command("Fail", "k1")),
            (2, stub_command("Ok", "k2")),
        ];
        let items = vec![
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(
                    stub_response("Ok"),
                )),
            },
            stub_error_item(ApplicationErrorCode::Overloaded),
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(
                    stub_response("Ok"),
                )),
            },
        ];
        let reenter_attempts = Arc::new(AtomicUsize::new(0));
        let mut recovered = block_on_with_time(complete_batch_items_with_reentry(
            prepared,
            items,
            |index, command| {
                let reenter_attempts = Arc::clone(&reenter_attempts);
                async move {
                    let generic = command.idempotent_command().expect("stub command shape");
                    // Budget of 2: both submissions fail Overloaded → Return after
                    // exactly two real execute_retry_attempts submissions.
                    let mut attempts = ScriptedExecuteAttempts::new([
                        Err(application_overloaded()),
                        Err(application_overloaded()),
                    ]);
                    let mut ids = FixedRequestIds {
                        values: [request_id(20), request_id(21)].into_iter().collect(),
                    };
                    let budget = AttemptBudget::new(2).expect("budget");
                    let error = crate::client::execute_retry_attempts(
                        &mut attempts,
                        &generic,
                        budget,
                        &CallMetadata::default(),
                        &mut ids,
                    )
                    .await
                    .expect_err("budget exhausted");
                    reenter_attempts.store(attempts.requests.len(), Ordering::SeqCst);
                    assert_eq!(
                        attempts.requests.len(),
                        budget.maximum_submissions() as usize
                    );
                    (index, Err(GeneratedExecutionError::Client(error)))
                }
            },
        ));
        recovered.sort_by_key(|(index, _)| *index);
        assert_eq!(reenter_attempts.load(Ordering::SeqCst), 2);
        assert!(recovered[0].1.is_ok());
        assert!(matches!(
            &recovered[1].1,
            Err(GeneratedExecutionError::Client(ClientError::Application(error)))
                if error.code() == ApplicationErrorCode::Overloaded
        ));
        assert!(recovered[2].1.is_ok());
    }

    #[test]
    fn complete_batch_items_corrupt_error_arm_reenters_and_can_succeed() {
        let prepared = vec![
            (0, stub_command("Ok", "k0")),
            (1, stub_command("Replay", "k1")),
        ];
        let items = vec![
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(
                    stub_response("Ok"),
                )),
            },
            v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Error(
                    app_v1::ApplicationError {
                        envelope_version: 0,
                        code: 0,
                        category: 0,
                        recovery_action: 0,
                        operation: 0,
                        ..Default::default()
                    },
                )),
            },
        ];
        let mut recovered = block_on_with_time(complete_batch_items_with_reentry(
            prepared,
            items,
            |index, command| async move {
                (
                    index,
                    Ok(TypedCommandResult {
                        outcome: command.outcome.to_owned(),
                        commit_sequence: None,
                        contract_version: 1,
                        plan_hash: [0x55; 32],
                        replayed: true,
                        outcome_uri: None,
                        workflow_revisions: Vec::new(),
                    }),
                )
            },
        ));
        recovered.sort_by_key(|(index, _)| *index);
        assert_eq!(recovered.len(), 2);
        assert!(recovered[0].1.is_ok());
        assert_eq!(recovered[1].1.as_ref().expect("replayed").outcome, "Replay");
    }

    #[test]
    fn complete_batch_items_corrupt_error_arm_surfaces_protocol_failure_on_reentry_exhaustion() {
        let prepared = vec![(0, stub_command("Replay", "k0"))];
        let items = vec![v1::ExecuteCommandBatchItem {
            result: Some(v1::execute_command_batch_item::Result::Error(
                app_v1::ApplicationError {
                    envelope_version: 0,
                    code: 0,
                    category: 0,
                    recovery_action: 0,
                    operation: 0,
                    ..Default::default()
                },
            )),
        }];
        let recovered = block_on_with_time(complete_batch_items_with_reentry(
            prepared,
            items,
            |index, _command| async move {
                // Re-entry itself fails (budget exhausted / still unknown).
                (
                    index,
                    Err(GeneratedExecutionError::Client(ClientError::Application(
                        Box::new(ApplicationError::new(
                            ApplicationErrorCode::Overloaded,
                            ApplicationOperation::BatchCommand,
                            ApplicationErrorContext::empty(),
                            None,
                        )),
                    ))),
                )
            },
        ));
        assert_eq!(recovered.len(), 1);
        assert!(matches!(
            &recovered[0].1,
            Err(GeneratedExecutionError::Client(ClientError::Protocol(failure)))
                if failure.kind() == crate::ProtocolFailureKind::InvalidApplicationErrorDetails
        ));
    }

    #[test]
    fn record_generated_batch_item_completion_advances_checkpoint_in_production_order() {
        // Drive the production completion recorder (used by
        // execute_generated_command_batch_with_progress) with mixed Ok/Err and
        // out-of-order arrivals.
        let mut items = Vec::new();
        let mut state = BatchCheckpointState::new(0);
        let mut progress = Vec::new();
        let total = 3usize;

        let ok = |label: &str| {
            Ok(TypedCommandResult {
                outcome: label.to_owned(),
                commit_sequence: None,
                contract_version: 1,
                plan_hash: [0x11; 32],
                replayed: false,
                outcome_uri: None,
                workflow_revisions: Vec::new(),
            })
        };
        let err = Err(GeneratedExecutionError::Client(ClientError::Application(
            Box::new(ApplicationError::new(
                ApplicationErrorCode::InputInvalid,
                ApplicationOperation::BatchCommand,
                ApplicationErrorContext::empty(),
                None,
            )),
        )));

        // Out of order: 2, then 0, then 1(Err). Checkpoint stays 0 until 0 lands,
        // then 1, then 3 once the Err at 1 closes the prefix.
        record_generated_batch_item_completion(
            2,
            ok("two"),
            total,
            &mut state,
            &mut items,
            &mut |p| progress.push(p.checkpoint),
        );
        assert_eq!(state.checkpoint, 0);
        record_generated_batch_item_completion(
            0,
            ok("zero"),
            total,
            &mut state,
            &mut items,
            &mut |p| progress.push(p.checkpoint),
        );
        assert_eq!(state.checkpoint, 1);
        record_generated_batch_item_completion(1, err, total, &mut state, &mut items, &mut |p| {
            progress.push(p.checkpoint)
        });
        assert_eq!(state.checkpoint, 1);
        assert_eq!(state.completed, 3);
        assert_eq!(progress, vec![0, 1, 1]);
        assert_eq!(items.len(), 3);
        assert!(
            items
                .iter()
                .any(|item| item.index == 1 && item.result.is_err())
        );
    }

    #[test]
    fn record_generated_batch_item_completion_respects_resumed_checkpoint_seed() {
        let mut items = Vec::new();
        // Production seeds both completed and checkpoint from options.checkpoint.
        let mut state = BatchCheckpointState::new(2);
        let mut progress = Vec::new();
        let total = 4usize;
        let ok = |label: &str| {
            Ok(TypedCommandResult {
                outcome: label.to_owned(),
                commit_sequence: None,
                contract_version: 1,
                plan_hash: [0x22; 32],
                replayed: false,
                outcome_uri: None,
                workflow_revisions: Vec::new(),
            })
        };
        record_generated_batch_item_completion(
            2,
            ok("two"),
            total,
            &mut state,
            &mut items,
            &mut |p| progress.push((p.completed, p.checkpoint)),
        );
        record_generated_batch_item_completion(
            3,
            ok("three"),
            total,
            &mut state,
            &mut items,
            &mut |p| progress.push((p.completed, p.checkpoint)),
        );
        assert_eq!(state.checkpoint, 4);
        assert_eq!(state.completed, 4);
        assert_eq!(progress, vec![(3, 3), (4, 4)]);
    }

    /// R3d: raised UUID bytes equal the text path after parse, without forcing
    /// text materialization on raise.
    #[test]
    fn raised_uuid_bytes_match_parsed_text_and_text_is_lazy() {
        let bytes = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let raised = raise_value(v1::Value {
            kind: Some(v1::value::Kind::UuidValue(bytes.to_vec())),
        })
        .expect("raise uuid");
        let ApplicationValue::Uuid(uuid) = raised else {
            panic!("expected uuid value");
        };
        assert!(!uuid.text_is_materialized(), "raise must not allocate text");
        assert_eq!(uuid.as_bytes(), &bytes);
        let text = uuid.as_str().to_owned();
        assert!(uuid.text_is_materialized());
        let from_text = ApplicationUuid::from_text(text.clone()).expect("parse text");
        assert_eq!(from_text.as_bytes(), &bytes);
        assert_eq!(from_text.into_string(), text);
        // Adapter-equivalence: bytes path and re-parsed text path agree.
        let re_lowered = lower_value(ApplicationValue::Uuid(ApplicationUuid::from_bytes(bytes)))
            .expect("lower bytes");
        let text_lowered = lower_value(ApplicationValue::Uuid(
            ApplicationUuid::from_text(text).expect("text"),
        ))
        .expect("lower text");
        assert_eq!(re_lowered, text_lowered);
    }

    #[test]
    fn canonical_vector_values_round_trip_without_punning() {
        let vector =
            riffdb_types::CanonicalVector::new(vec![-0.0, 1.5, -2.25]).expect("canonical vector");
        let lowered = lower_value(ApplicationValue::Vector(vector.clone())).expect("lower");
        let Some(v1::value::Kind::VectorValue(wire)) = lowered.kind.as_ref() else {
            panic!("expected the dedicated vector wire arm");
        };
        assert_eq!(wire.components, vector.components());
        assert_eq!(
            raise_value(lowered).expect("raise"),
            ApplicationValue::Vector(vector)
        );
    }

    #[test]
    fn non_finite_vector_response_is_rejected() {
        let result = raise_value(v1::Value {
            kind: Some(v1::value::Kind::VectorValue(v1::VectorValue {
                components: vec![f32::NAN],
            })),
        });
        assert!(matches!(
            result,
            Err(ApplicationClientError::InvalidResponse)
        ));
    }

    // req: REP-004, REP-005, DRV-001, DRV-005
    #[test]
    fn driver_pool_and_application_client_failover_to_standby_and_route_replica_reads() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(async {
            let active_contract = |bundle_hash: [u8; 32]| v1::GetActiveContractResponse {
                result: Some(v1::get_active_contract_response::Result::Present(
                    v1::ContractDescriptor {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        bundle_hash: bundle_hash.to_vec(),
                        ..v1::ContractDescriptor::default()
                    },
                )),
                database_alias: "default".to_owned(),
            };

            let primary = StableApplicationClient::scripted_for_test(active_contract([7; 32]))
                .push_scripted_command(Err(ClientError::Public(
                    riffdb_errors::PublicError::primary_fenced(),
                )));
            let standby_mismatched =
                StableApplicationClient::scripted_for_test(active_contract([9; 32]))
                    .push_scripted_command(Ok(stub_response("WrongStandby")));
            let query_response = |head: u64, outcome: &str| app_v1::ExecuteQueryResponse {
                disposition: 0,
                identity: Some(app_v1::QueryIdentity {
                    contract_lineage: "TicketDesk".to_owned(),
                    contract_version: 1,
                    contract_bundle_hash: vec![7; 32],
                    query_name: Some("TicketPage".to_owned()),
                    plan_hash: vec![2; 32],
                    module_hash: Some(vec![3; 32]),
                }),
                outcome: outcome.to_owned(),
                application_head: head,
                fields: Vec::new(),
                next_cursor: None,
                selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
                compact_result: None,
                packed_result: None,
            };
            let standby_promoted =
                StableApplicationClient::scripted_for_test(active_contract([7; 32]))
                    .push_scripted_command(Ok(v1::ExecuteCommandResponse {
                        status: v1::execute_command_response::CompletionStatus::Committed as i32,
                        commit_sequence: 19,
                        contract_version: 1,
                        plan_hash: vec![0x44; 32],
                        outcome_type: "Created".to_owned(),
                        outcome: Some(v1::Value {
                            kind: Some(v1::value::Kind::NullValue(
                                v1::NullValue::NullValue as i32,
                            )),
                        }),
                        provenance_uri: String::new(),
                        durability_mode: String::new(),
                        outcome_uri: Some("riffdb://outcomes/19".to_owned()),
                        history_incarnation: 2,
                    }))
                    .push_scripted_query(Ok(query_response(50, "PrimaryCaughtUp")));
            let replica = StableApplicationClient::scripted_for_test(active_contract([7; 32]))
                .push_scripted_query(Ok(query_response(18, "ReplicaAvailable")))
                .push_scripted_query(Err(ClientError::Application(Box::new(
                    ApplicationError::new(
                        ApplicationErrorCode::FreshnessUnsatisfied,
                        ApplicationOperation::ExecuteQuery,
                        ApplicationErrorContext::empty(),
                        None,
                    ),
                ))));

            assert!(matches!(
                primary.clone().with_standby_clients(vec![
                    standby_promoted.clone(),
                    standby_promoted.clone(),
                    standby_promoted.clone(),
                    standby_promoted.clone(),
                    standby_promoted.clone(),
                ]),
                Err(ApplicationClientError::InvalidInput)
            ));
            assert!(matches!(
                primary.clone().with_read_replica_clients(vec![
                    replica.clone(),
                    replica.clone(),
                    replica.clone(),
                    replica.clone(),
                    replica.clone(),
                ]),
                Err(ApplicationClientError::InvalidInput)
            ));

            let mut client = primary
                .clone()
                .with_standby_clients(vec![standby_mismatched.clone(), standby_promoted.clone()])
                .expect("bounded standbys")
                .with_read_replica_clients(vec![replica.clone()])
                .expect("bounded replicas");
            assert_eq!(client.standby_client_count(), 2);
            assert_eq!(client.read_replica_client_count(), 1);

            let metadata = CallMetadata::default();
            client
                .verify_active_contract("default", "TicketDesk", 1, [7; 32], &metadata)
                .await
                .expect("verify primary active contract");

            let command = ApplicationCommand::new(
                "CreateTicket",
                Some(1),
                BTreeMap::from([(
                    "title".to_owned(),
                    ApplicationValue::String("Failover ticket".to_owned()),
                )]),
            )
            .expect("command");
            let result = client
                .execute_command(
                    command,
                    AttemptBudget::new(2).expect("attempt budget"),
                    &metadata,
                )
                .await
                .expect("failover command execution");
            assert_eq!(result.outcome.as_deref(), Some("Created"));
            assert_eq!(result.commit_sequence, Some(19));
            assert_eq!(standby_mismatched.scripted_command_inputs().len(), 0);
            assert_eq!(primary.scripted_command_inputs().len(), 1);
            assert_eq!(
                primary.scripted_command_inputs(),
                standby_promoted.scripted_command_inputs(),
                "standby retry must preserve the exact command input and idempotency key from the fenced primary attempt"
            );

            let base_query = NamedQuery::new(
                ApplicationContract::Exact {
                    lineage: "TicketDesk".to_owned(),
                    version: 1,
                    bundle_hash: Some([7; 32]),
                },
                "TicketPage",
                Some([3; 32]),
                BTreeMap::new(),
                None,
            )
            .expect("query")
            .expect_plan_hash([2; 32]);

            let replica_result = client
                .execute_named_query(base_query.clone(), &metadata)
                .await
                .expect("replica query");
            assert_eq!(replica_result.outcome, "ReplicaAvailable");
            assert_eq!(replica.scripted_queries().len(), 1);
            assert_eq!(standby_promoted.scripted_queries().len(), 0);

            let causal_query = base_query
                .with_options(QueryOptions::new().read_after_commit(50))
                .expect("causal query");
            let fallback_result = client
                .execute_named_query(causal_query, &metadata)
                .await
                .expect("fallback to promoted primary on replica lag");
            assert_eq!(fallback_result.outcome, "PrimaryCaughtUp");
            assert_eq!(replica.scripted_queries().len(), 2);
            assert_eq!(standby_promoted.scripted_queries().len(), 1);
        });
    }

    // req: DRV-019, REP-011
    #[test]
    fn standby_failover_waits_across_transient_follower_mode_during_switchover() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(async {
            let active_contract = v1::GetActiveContractResponse {
                result: Some(v1::get_active_contract_response::Result::Present(
                    v1::ContractDescriptor {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        bundle_hash: vec![7; 32],
                        ..v1::ContractDescriptor::default()
                    },
                )),
                database_alias: "default".to_owned(),
            };
            let primary = StableApplicationClient::scripted_for_test(active_contract.clone())
                .push_scripted_command(Err(ClientError::Public(
                    riffdb_errors::PublicError::primary_fenced(),
                )));
            let standby = StableApplicationClient::scripted_for_test(active_contract)
                .push_scripted_command(Err(ClientError::Public(
                    riffdb_errors::PublicError::follower_mode(),
                )))
                .push_scripted_command(Ok(v1::ExecuteCommandResponse {
                    status: v1::execute_command_response::CompletionStatus::Committed as i32,
                    commit_sequence: 23,
                    contract_version: 1,
                    plan_hash: vec![0x55; 32],
                    outcome_type: "Created".to_owned(),
                    outcome: Some(v1::Value {
                        kind: Some(v1::value::Kind::NullValue(v1::NullValue::NullValue as i32)),
                    }),
                    provenance_uri: String::new(),
                    durability_mode: String::new(),
                    outcome_uri: Some("riffdb://outcomes/23".to_owned()),
                    history_incarnation: 1,
                }));

            let mut client = primary
                .clone()
                .with_standby_clients(vec![standby.clone()])
                .expect("standby attached");
            let metadata = CallMetadata::default();
            client
                .verify_active_contract("default", "TicketDesk", 1, [7; 32], &metadata)
                .await
                .expect("verify primary active contract");

            let command = ApplicationCommand::new(
                "CreateTicket",
                Some(1),
                BTreeMap::from([(
                    "title".to_owned(),
                    ApplicationValue::String("Switchover in flight".to_owned()),
                )]),
            )
            .expect("command");
            let result = client
                .execute_command(
                    command,
                    AttemptBudget::new(3).expect("attempt budget"),
                    &metadata,
                )
                .await
                .expect("failover waits across transient FollowerMode until standby promotes");
            assert_eq!(result.outcome.as_deref(), Some("Created"));
            assert_eq!(result.commit_sequence, Some(23));
            assert_eq!(standby.scripted_command_inputs().len(), 2);
            assert_eq!(
                primary.scripted_command_inputs()[0],
                standby.scripted_command_inputs()[1],
                "second switchover pass must preserve exact command input and idempotency key"
            );
        });
    }

    // req: DRV-019, REP-011
    #[test]
    fn causal_query_fails_over_from_lagging_follower_to_promoted_standby() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(async {
            let active_contract = v1::GetActiveContractResponse {
                result: Some(v1::get_active_contract_response::Result::Present(
                    v1::ContractDescriptor {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        bundle_hash: vec![7; 32],
                        ..v1::ContractDescriptor::default()
                    },
                )),
                database_alias: "default".to_owned(),
            };
            let freshness_err = || {
                Err(ClientError::Application(Box::new(ApplicationError::new(
                    ApplicationErrorCode::FreshnessUnsatisfied,
                    ApplicationOperation::ExecuteQuery,
                    ApplicationErrorContext::empty(),
                    None,
                ))))
            };
            let query_response = |head: u64, outcome: &str| app_v1::ExecuteQueryResponse {
                disposition: 0,
                identity: Some(app_v1::QueryIdentity {
                    contract_lineage: "TicketDesk".to_owned(),
                    contract_version: 1,
                    contract_bundle_hash: vec![7; 32],
                    query_name: Some("TicketPage".to_owned()),
                    plan_hash: vec![2; 32],
                    module_hash: Some(vec![3; 32]),
                }),
                outcome: outcome.to_owned(),
                application_head: head,
                fields: Vec::new(),
                next_cursor: None,
                selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
                compact_result: None,
                packed_result: None,
            };

            let demoted_primary =
                StableApplicationClient::scripted_for_test(active_contract.clone())
                    .push_scripted_query(freshness_err())
                    .push_scripted_query(freshness_err());
            let sibling_follower =
                StableApplicationClient::scripted_for_test(active_contract.clone())
                    .push_scripted_query(freshness_err())
                    .push_scripted_query(freshness_err());
            let promoted_standby = StableApplicationClient::scripted_for_test(active_contract)
                .push_scripted_query(Ok(query_response(92, "FoundOnPromoted")));

            let mut client = demoted_primary
                .with_standby_clients(vec![sibling_follower, promoted_standby])
                .expect("standby attached");
            let metadata = CallMetadata::default();
            client
                .verify_active_contract("default", "TicketDesk", 1, [7; 32], &metadata)
                .await
                .expect("verify primary active contract");

            let causal_query = NamedQuery::new(
                ApplicationContract::Exact {
                    lineage: "TicketDesk".to_owned(),
                    version: 1,
                    bundle_hash: Some([7; 32]),
                },
                "TicketPage",
                Some([3; 32]),
                BTreeMap::new(),
                None,
            )
            .expect("query")
            .expect_plan_hash([2; 32])
            .with_options(
                QueryOptions::new()
                    .with_maximum_attempts(AttemptBudget::new(2).expect("budget"))
                    .read_after_commit(92),
            )
            .expect("query options");

            let result = client
                .execute_named_query(causal_query, &metadata)
                .await
                .expect("causal query fails over past lagging followers to promoted standby");
            assert_eq!(result.outcome, "FoundOnPromoted");
            assert_eq!(result.application_head, 92);
        });
    }

    fn freshness_retry_fixture(
        scripted: Vec<Result<app_v1::ExecuteQueryResponse, ClientError>>,
    ) -> StableApplicationClient {
        let active_contract = v1::GetActiveContractResponse {
            result: Some(v1::get_active_contract_response::Result::Present(
                v1::ContractDescriptor {
                    contract_lineage: "TicketDesk".to_owned(),
                    contract_version: 1,
                    bundle_hash: vec![7; 32],
                    ..v1::ContractDescriptor::default()
                },
            )),
            database_alias: "default".to_owned(),
        };
        scripted.into_iter().fold(
            StableApplicationClient::scripted_for_test(active_contract),
            StableApplicationClient::push_scripted_query,
        )
    }

    fn freshness_refusal() -> Result<app_v1::ExecuteQueryResponse, ClientError> {
        Err(ClientError::Application(Box::new(ApplicationError::new(
            ApplicationErrorCode::FreshnessUnsatisfied,
            ApplicationOperation::ExecuteQuery,
            ApplicationErrorContext::empty(),
            None,
        ))))
    }

    fn freshness_retry_found() -> Result<app_v1::ExecuteQueryResponse, ClientError> {
        Ok(app_v1::ExecuteQueryResponse {
            disposition: 0,
            identity: Some(app_v1::QueryIdentity {
                contract_lineage: "TicketDesk".to_owned(),
                contract_version: 1,
                contract_bundle_hash: vec![7; 32],
                query_name: Some("TicketPage".to_owned()),
                plan_hash: vec![2; 32],
                module_hash: Some(vec![3; 32]),
            }),
            outcome: "Found".to_owned(),
            application_head: 5,
            fields: Vec::new(),
            next_cursor: None,
            selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
            compact_result: None,
            packed_result: None,
        })
    }

    fn freshness_retry_query(attempts: u32) -> NamedQuery {
        NamedQuery::new(
            ApplicationContract::Exact {
                lineage: "TicketDesk".to_owned(),
                version: 1,
                bundle_hash: Some([7; 32]),
            },
            "TicketPage",
            Some([3; 32]),
            BTreeMap::new(),
            None,
        )
        .expect("query")
        .expect_plan_hash([2; 32])
        .with_options(
            QueryOptions::new()
                .with_maximum_attempts(AttemptBudget::new(attempts).expect("budget")),
        )
        .expect("query options")
    }

    fn freshness_code(error: &ApplicationClientError) -> Option<ApplicationErrorCode> {
        error.semantic_error().map(ApplicationError::code)
    }

    /// A provider still building past the server's readiness window answers
    /// `FreshnessUnsatisfied`; the query retries it within its attempt budget.
    // req: QRY-001, DRV-005
    #[test]
    fn query_retries_freshness_unsatisfied_within_its_attempt_budget() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(async {
            let metadata = CallMetadata::default();

            let mut client = freshness_retry_fixture(vec![
                freshness_refusal(),
                freshness_refusal(),
                freshness_retry_found(),
            ]);
            let result = client
                .execute_named_query(freshness_retry_query(3), &metadata)
                .await
                .expect("the third attempt is served");
            assert_eq!(result.outcome, "Found");
            assert_eq!(client.scripted_queries().len(), 3);

            let mut client =
                freshness_retry_fixture(vec![freshness_refusal(), freshness_retry_found()]);
            let error = client
                .execute_named_query(freshness_retry_query(1), &metadata)
                .await
                .expect_err("one attempt returns the freshness refusal");
            assert_eq!(
                freshness_code(&error),
                Some(ApplicationErrorCode::FreshnessUnsatisfied)
            );
            assert_eq!(client.scripted_queries().len(), 1);

            let mut client = freshness_retry_fixture(vec![
                freshness_refusal(),
                freshness_refusal(),
                freshness_refusal(),
                freshness_retry_found(),
            ]);
            let error = client
                .execute_named_query(freshness_retry_query(3), &metadata)
                .await
                .expect_err("the budget bounds the retries");
            assert_eq!(
                freshness_code(&error),
                Some(ApplicationErrorCode::FreshnessUnsatisfied)
            );
            assert_eq!(client.scripted_queries().len(), 3);
        });
    }

    /// A freshness retry never starts after the caller's deadline: when the
    /// backoff would end past it, the last refusal is returned.
    // req: QRY-001, DRV-005
    #[test]
    fn query_freshness_retry_never_sleeps_past_the_caller_deadline() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(async {
            let metadata = CallMetadata::default().with_request_deadline(Instant::now());
            let mut client =
                freshness_retry_fixture(vec![freshness_refusal(), freshness_retry_found()]);
            let error = client
                .execute_named_query(freshness_retry_query(3), &metadata)
                .await
                .expect_err("no retry fits before the deadline");
            assert_eq!(
                freshness_code(&error),
                Some(ApplicationErrorCode::FreshnessUnsatisfied)
            );
            assert_eq!(client.scripted_queries().len(), 1);
        });
    }

    // req: QRY-001, QRY-002, QRY-004, DRV-001
    #[test]
    fn named_query_page_stream_follows_cursors_and_verifies_pinned_snapshot() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        runtime.block_on(async {
            let active_contract = v1::GetActiveContractResponse {
                result: Some(v1::get_active_contract_response::Result::Present(
                    v1::ContractDescriptor {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        bundle_hash: vec![7; 32],
                        ..v1::ContractDescriptor::default()
                    },
                )),
                database_alias: "default".to_owned(),
            };
            let page_response =
                |head: u64, next_cursor: Option<&str>| app_v1::ExecuteQueryResponse {
                    disposition: 0,
                    identity: Some(app_v1::QueryIdentity {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        contract_bundle_hash: vec![7; 32],
                        query_name: Some("TicketPage".to_owned()),
                        plan_hash: vec![2; 32],
                        module_hash: Some(vec![3; 32]),
                    }),
                    outcome: "Found".to_owned(),
                    application_head: head,
                    fields: Vec::new(),
                    next_cursor: next_cursor.map(str::to_owned),
                    selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
                    compact_result: None,
                    packed_result: None,
                };

            let mut client = StableApplicationClient::scripted_for_test(active_contract.clone())
                .push_scripted_query(Ok(page_response(77, Some("cursor-page-2"))))
                .push_scripted_query(Ok(page_response(77, Some("cursor-page-3"))))
                .push_scripted_query(Ok(page_response(77, None)));
            let base_query = NamedQuery::new(
                ApplicationContract::Exact {
                    lineage: "TicketDesk".to_owned(),
                    version: 1,
                    bundle_hash: Some([7; 32]),
                },
                "TicketPage",
                Some([3; 32]),
                BTreeMap::new(),
                None,
            )
            .expect("query")
            .expect_plan_hash([2; 32]);
            let metadata = CallMetadata::default();

            let pages = client
                .stream_named_query(base_query.clone(), &metadata)
                .with_max_pages(3)
                .collect_pages()
                .await
                .expect("stream all 3 pages");
            assert_eq!(pages.len(), 3);
            assert!(pages.iter().all(|p| p.application_head == 77));
            let scripted = client.scripted_queries();
            assert_eq!(scripted.len(), 3);
            assert_eq!(scripted[0], ("TicketPage".to_owned(), None, false));
            assert_eq!(scripted[1], ("TicketPage".to_owned(), Some(77), false));
            assert_eq!(scripted[2], ("TicketPage".to_owned(), Some(77), false));

            // Snapshot head drift on page 2 is rejected with InvalidResponse
            let mut drifted_client = StableApplicationClient::scripted_for_test(active_contract)
                .push_scripted_query(Ok(page_response(77, Some("cursor-page-2"))))
                .push_scripted_query(Ok(page_response(78, None)));
            let err = drifted_client
                .stream_named_query(base_query, &metadata)
                .with_max_pages(3)
                .collect_pages()
                .await
                .expect_err("snapshot drift must fail closed");
            assert!(matches!(err, ApplicationClientError::InvalidResponse));
        });
    }

    #[test]
    fn connect_uri_and_connect_reject_remote_cleartext_and_non_loopback_endpoints() {
        assert!(validate_loopback_cleartext_endpoint("http://127.0.0.1:7443").is_ok());
        assert!(validate_loopback_cleartext_endpoint("http://[::1]:7443").is_ok());
        for rejected in [
            "http://198.51.100.10:7443",
            "http://[2001:db8::1]:7443",
            "http://example.com:7443",
            "http://localhost:7443",
            "https://198.51.100.10:7443",
            "http://127.0.0.1:0",
            "http://127.0.0.1:07443",
            "http://127.0.0.1:7443/path",
            "http://user@127.0.0.1:7443",
        ] {
            assert!(
                validate_loopback_cleartext_endpoint(rejected).is_err(),
                "expected {rejected} to be rejected"
            );
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime");
        runtime.block_on(async {
            assert!(
                StableApplicationClient::connect_uri("http://198.51.100.10:7443".to_owned())
                    .await
                    .is_err()
            );
            assert!(
                StableApplicationClient::connect(Endpoint::from_static(
                    "http://198.51.100.10:7443"
                ))
                .await
                .is_err()
            );
        });
    }

    // req: DRV-007, REP-003
    #[test]
    fn replica_cursor_affinity_pins_origin_across_shared_topology_without_misrouting() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime");
        runtime.block_on(async {
            let active_contract = v1::GetActiveContractResponse {
                result: Some(v1::get_active_contract_response::Result::Present(
                    v1::ContractDescriptor {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        bundle_hash: vec![7; 32],
                        ..v1::ContractDescriptor::default()
                    },
                )),
                database_alias: "default".to_owned(),
            };
            let query_response =
                |outcome: &str, cursor: Option<&str>| app_v1::ExecuteQueryResponse {
                    disposition: 0,
                    identity: Some(app_v1::QueryIdentity {
                        contract_lineage: "TicketDesk".to_owned(),
                        contract_version: 1,
                        contract_bundle_hash: vec![7; 32],
                        query_name: Some("TicketPage".to_owned()),
                        plan_hash: vec![2; 32],
                        module_hash: Some(vec![3; 32]),
                    }),
                    outcome: outcome.to_owned(),
                    application_head: 10,
                    fields: Vec::new(),
                    next_cursor: cursor.map(str::to_owned),
                    selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
                    compact_result: None,
                    packed_result: None,
                };
            let make_query = |cursor: Option<&str>, admission_head: bool| {
                let mut query = NamedQuery::new(
                    ApplicationContract::Exact {
                        lineage: "TicketDesk".to_owned(),
                        version: 1,
                        bundle_hash: Some([7; 32]),
                    },
                    "TicketPage",
                    Some([3; 32]),
                    BTreeMap::new(),
                    cursor.map(str::to_owned),
                )
                .expect("query");
                if admission_head {
                    query.admission_head_consistency = true;
                }
                query
            };

            let primary = StableApplicationClient::scripted_for_test(active_contract.clone())
                .push_scripted_query(Ok(query_response("PrimaryPage1", Some("cursor-primary-1"))))
                .push_scripted_query(Ok(query_response("PrimaryPage2", None)));
            let replica_a = StableApplicationClient::scripted_for_test(active_contract.clone())
                .push_scripted_query(Ok(query_response("ReplicaAPage1", Some("cursor-a-1"))))
                .push_scripted_query(Ok(query_response("ReplicaAPage2", Some("cursor-a-2"))))
                .push_scripted_query(Err(ClientError::Public(
                    riffdb_errors::PublicError::storage_unavailable(),
                )));
            let replica_b = StableApplicationClient::scripted_for_test(active_contract)
                .push_scripted_query(Ok(query_response("ReplicaBUnexpected", None)));

            let mut client_slot_0 = primary
                .clone()
                .with_read_replica_clients(vec![replica_a, replica_b])
                .expect("two read replicas");
            let mut client_slot_1 = primary;
            client_slot_1.share_topology_from(&client_slot_0);

            let metadata = CallMetadata::default();

            // Page 1 starts on replica A via slot 0.
            let page1 = client_slot_0
                .execute_named_query_wire(make_query(None, false), &metadata)
                .await
                .expect("page 1");
            assert_eq!(page1.outcome, "ReplicaAPage1");
            assert_eq!(page1.next_cursor.as_deref(), Some("cursor-a-1"));

            // Page 2 executes via slot 1 (simulating pooled DriverPool) and must stay pinned to replica A.
            let page2 = client_slot_1
                .execute_named_query_wire(make_query(Some("cursor-a-1"), false), &metadata)
                .await
                .expect("page 2 on replica A");
            assert_eq!(page2.outcome, "ReplicaAPage2");
            assert_eq!(page2.next_cursor.as_deref(), Some("cursor-a-2"));

            // Page 3 encounters a transient error on replica A; must NOT fall back to replica B or primary.
            let page3_err = client_slot_0
                .execute_named_query_wire(make_query(Some("cursor-a-2"), false), &metadata)
                .await
                .expect_err("pinned replica error must not fall back");
            assert!(matches!(
                page3_err,
                ApplicationClientError::Client(ClientError::Public(ref error))
                    if error.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable
            ));

            // A cursor minted by the primary stays pinned to the primary even on non-head reads.
            let primary_page1 = client_slot_0
                .execute_named_query_wire(make_query(None, true), &metadata)
                .await
                .expect("primary page 1");
            assert_eq!(primary_page1.outcome, "PrimaryPage1");
            let primary_page2 = client_slot_1
                .execute_named_query_wire(make_query(Some("cursor-primary-1"), false), &metadata)
                .await
                .expect("primary page 2 stays on primary");
            assert_eq!(primary_page2.outcome, "PrimaryPage2");
        });
    }

    #[test]
    fn patch_three_state_helpers_encode_closed_keep_clear_set_wire_values() {
        assert_eq!(Patch::<i32>::default(), Patch::Keep);
        assert_eq!(
            Patch::<i32>::Keep.into_application_value(ApplicationValue::Date),
            ApplicationValue::Record(BTreeMap::from([(
                "op".to_owned(),
                ApplicationValue::String("keep".to_owned()),
            )]))
        );
        assert_eq!(
            Patch::<i32>::Clear.into_application_value(ApplicationValue::Date),
            ApplicationValue::Record(BTreeMap::from([(
                "op".to_owned(),
                ApplicationValue::String("clear".to_owned()),
            )]))
        );
        assert_eq!(
            Patch::Set(20_909_i32).into_application_value(ApplicationValue::Date),
            ApplicationValue::Record(BTreeMap::from([
                ("op".to_owned(), ApplicationValue::String("set".to_owned())),
                ("value".to_owned(), ApplicationValue::Date(20_909)),
            ]))
        );
    }
}
