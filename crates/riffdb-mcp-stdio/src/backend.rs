//! Ordinary public-gRPC backend for the common MCP handler.

use std::collections::{BTreeMap, BTreeSet};

use riffdb_api_mcp::{
    McpBackend, McpBackendError, McpBackendFuture, McpBackendRequest, McpCancellationSignal,
    McpDiscoveryRequest, McpDynamicToolDefinition, McpGeneratedSchemaKind, McpInvocationTarget,
    McpObserverPhysicalCallHandle, McpRequestId, McpResourceBody, McpResourceContent,
    McpResourceDescriptor, McpResourceDiscoveryRequest, McpResourceDiscoverySurface,
    McpResourceJson, McpResourceLocator, McpResourcePage, McpResourceReadRequest,
    McpStdioClientActivity, McpSubscriptionRequest, McpToolDiscoveryItem, McpToolInvocation,
    McpToolPage, McpToolResult, McpTransportKind, RequestIdSourceError, SchemaDocument,
    decode_application_query_cursor, decode_dynamic_command_input, decode_fixed_tool_request,
    encode_application_query_cursor, fixed_tool_registry, format_active_contract_locator,
    format_application_guidance_locator, format_command_documentation_locator_from_public,
    format_command_plan_locator_from_public, format_commit_locator,
    format_commit_locator_from_public, format_commit_template_locator,
    format_contract_version_locator, format_contract_version_locator_from_public,
    format_entity_schema_locator, format_entity_schema_locator_from_public, format_outcome_locator,
    format_outcome_template_locator_from_public, format_projection_status_locator,
    format_projection_status_locator_from_public, format_provenance_locator,
    format_provenance_locator_from_public, format_provenance_template_locator,
    format_reactive_wakeup_locator, format_server_health_locator, generated_named_query_pagination,
    parse_resource_locator, render_application_guidance,
};
use riffdb_client_rust::{
    ApplicationContract, ApplicationValue, CallMetadata, ClientError, DetailsFreeStatus,
    NamedQuery, ProtocolFailureKind, RiffDbClient, generate_request_id, v1,
};

use crate::response;
use crate::wire::{self, FixedGrpcRequest};

const MAX_INITIAL_DISCOVERY_PAGES: usize = 3;
const MAX_INITIAL_DISCOVERY_ITEMS: usize = 1_024;
const MAX_DYNAMIC_TOOL_RESOLUTION_PAGES: usize = 33;
const MAX_DYNAMIC_TOOL_RESOLUTION_ITEMS: usize = 16_384;
const MAX_FULL_CONCRETE_RESOURCE_ITEMS: usize = 16_387;
const MAX_GUIDANCE_DISCOVERY_PAGES: usize = 5;

#[derive(Default)]
struct SessionHistoryIncarnationTracker {
    observed: std::sync::atomic::AtomicU64,
}

impl SessionHistoryIncarnationTracker {
    fn with_initial(initial: Option<u64>) -> Self {
        Self {
            observed: std::sync::atomic::AtomicU64::new(initial.unwrap_or(0)),
        }
    }

    fn get(&self) -> Option<u64> {
        let observed = self.observed.load(std::sync::atomic::Ordering::Acquire);
        (observed >= 1).then_some(observed)
    }

    fn record(&self, observed: Option<u64>) {
        if let Some(observed) = observed
            && observed >= 1
        {
            self.observed
                .fetch_max(observed, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

/// Public-client MCP backend with no local service or authorization authority.
pub struct PublicGrpcMcpBackend {
    client: RiffDbClient,
    metadata: CallMetadata,
    client_activity: McpStdioClientActivity,
    observed_history_incarnation: SessionHistoryIncarnationTracker,
}

#[derive(Clone)]
pub struct PublicGrpcInvocation {
    pub(crate) request_id: [u8; 16],
    pub(crate) cancellation: Option<McpCancellationSignal>,
    pub(crate) observer_physical_calls: Option<McpObserverPhysicalCallHandle>,
}

impl PublicGrpcInvocation {
    pub(crate) fn charge_observer_physical_call(&self) -> Result<(), McpBackendError> {
        self.observer_physical_calls
            .as_ref()
            .map_or(Ok(()), |calls| {
                calls.charge().map_err(|_| McpBackendError::Cancelled)
            })
    }
}

#[derive(Clone, Copy)]
enum CommandResourceKind {
    Plan,
    Documentation,
}

#[derive(Clone)]
enum ResolvedDynamicTool {
    Command {
        definition: McpDynamicToolDefinition,
        source_command: String,
        contract_lineage: String,
        contract_version: u64,
        command_id: u32,
    },
    NamedQuery {
        definition: McpDynamicToolDefinition,
        source_query: String,
        contract_lineage: String,
        contract_version: u64,
        module_hash: [u8; 32],
    },
}

impl ResolvedDynamicTool {
    fn into_definition(self) -> McpDynamicToolDefinition {
        match self {
            Self::Command { definition, .. } | Self::NamedQuery { definition, .. } => definition,
        }
    }
}

impl PublicGrpcMcpBackend {
    /// Creates the bridge over one fixed public client and credential.
    #[must_use]
    pub fn new(client: RiffDbClient, metadata: CallMetadata) -> Self {
        Self::with_client_activity(client, metadata, McpStdioClientActivity::new())
    }

    /// Creates the production bridge with its shared stdio idle clock.
    #[must_use]
    pub fn with_client_activity(
        client: RiffDbClient,
        metadata: CallMetadata,
        client_activity: McpStdioClientActivity,
    ) -> Self {
        let initial_incarnation = client.observed_history_incarnation();
        Self {
            client,
            metadata,
            client_activity,
            observed_history_incarnation: SessionHistoryIncarnationTracker::with_initial(
                initial_incarnation,
            ),
        }
    }

    /// Returns the session's observed history incarnation, if any.
    #[must_use]
    pub fn observed_history_incarnation(&self) -> Option<u64> {
        self.observed_history_incarnation.get()
    }

    fn clone_client(&self) -> RiffDbClient {
        let mut client = self.client.clone();
        client.set_observed_history_incarnation(self.observed_history_incarnation());
        client
    }

    fn remember_client_history_incarnation(&self, client: &RiffDbClient) {
        self.observed_history_incarnation
            .record(client.observed_history_incarnation());
    }

    async fn discover_tool_page(
        &self,
        request_id: [u8; 16],
        request: McpDiscoveryRequest,
    ) -> Result<McpToolPage, McpBackendError> {
        let mut client = self.client.clone();
        let response = client
            .discover_command_tools(
                tool_discovery_request(request_id, request.limit(), request.cursor()),
                &self.metadata,
            )
            .await
            .authenticated_client_result(&self.client_activity)?;
        tool_page_from_public(response)
    }

    async fn discover_resource_page(
        &self,
        request_id: [u8; 16],
        request: McpResourceDiscoveryRequest,
    ) -> Result<McpResourcePage, McpBackendError> {
        let mut client = self.client.clone();
        let response = client
            .discover_resources(
                resource_discovery_request(
                    request_id,
                    request.page().limit(),
                    request.page().cursor(),
                    resource_kind(request.surface()),
                ),
                &self.metadata,
            )
            .await
            .authenticated_client_result(&self.client_activity)?;
        resource_page_from_public(response, request.surface())
    }

    pub(crate) async fn read_resource_locator(
        &self,
        invocation: &PublicGrpcInvocation,
        locator: McpResourceLocator,
    ) -> Result<McpResourceContent, McpBackendError> {
        reject_cancelled(invocation)?;

        match locator {
            McpResourceLocator::ApplicationGuidance => {
                self.read_application_guidance(invocation).await
            }
            McpResourceLocator::ActiveContract => {
                let mut client = self.client.clone();
                invocation.charge_observer_physical_call()?;
                let response = client
                    .get_active_contract(
                        v1::GetActiveContractRequest {
                            request_id: invocation.request_id.to_vec(),
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                let contract = match response.result {
                    Some(v1::get_active_contract_response::Result::Present(contract)) => contract,
                    Some(v1::get_active_contract_response::Result::Absent(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                json_resource(
                    "active_contract",
                    format_active_contract_locator().to_owned(),
                    response::active_contract_resource(contract)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::ContractVersion { lineage, version } => {
                let uri = format_contract_version_locator(&lineage, version);
                let expected_lineage = lineage.as_str().to_owned();
                let expected_version = version.get();
                let mut client = self.client.clone();
                let response = client
                    .get_contract_version(
                        v1::GetContractVersionRequest {
                            request_id: invocation.request_id.to_vec(),
                            contract_lineage: expected_lineage.clone(),
                            contract_version: expected_version,
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                let contract = match response.result {
                    Some(v1::get_contract_version_response::Result::Found(contract)) => contract,
                    Some(v1::get_contract_version_response::Result::NotFound(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                if contract.contract_lineage != expected_lineage
                    || contract.contract_version != expected_version
                {
                    return Err(McpBackendError::InvalidResponse);
                }
                json_resource(
                    "contract_version",
                    uri,
                    response::contract_version_resource(contract)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::EntitySchema { lineage, entity_id } => {
                let uri = format_entity_schema_locator(&lineage, entity_id);
                let schema = self
                    .read_entity_schema(invocation, lineage.as_str().to_owned(), entity_id.get())
                    .await?;
                json_resource("entity_schema", uri, schema)
            }
            McpResourceLocator::CommandPlan {
                lineage,
                command_id,
            } => {
                let uri =
                    format_command_plan_locator_from_public(lineage.as_str(), command_id.get())
                        .map_err(|_| McpBackendError::InvalidResponse)?;
                let (source_command, explained) = self
                    .authorize_command_resource(
                        invocation,
                        lineage.as_str(),
                        command_id.get(),
                        CommandResourceKind::Plan,
                    )
                    .await?;
                json_resource(
                    "command_plan",
                    uri,
                    response::command_plan_resource(&source_command, explained)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::CommandDocumentation {
                lineage,
                command_id,
            } => {
                let uri = format_command_documentation_locator_from_public(
                    lineage.as_str(),
                    command_id.get(),
                )
                .map_err(|_| McpBackendError::InvalidResponse)?;
                let (source_command, explained) = self
                    .authorize_command_resource(
                        invocation,
                        lineage.as_str(),
                        command_id.get(),
                        CommandResourceKind::Documentation,
                    )
                    .await?;
                let document = response::command_documentation_resource(&source_command, explained)
                    .map_err(|_| McpBackendError::InvalidResponse)?;
                McpResourceContent::new(
                    "command_documentation",
                    uri,
                    McpResourceBody::Markdown(document),
                )
                .map_err(|_| McpBackendError::InvalidResponse)
            }
            McpResourceLocator::Outcome {
                principal,
                lineage,
                command_id,
                tool_name,
                key_hash,
            } => {
                let uri =
                    format_outcome_locator(&principal, &lineage, command_id, &tool_name, key_hash)
                        .map_err(|_| McpBackendError::InvalidResponse)?;
                let mut client = self.client.clone();
                let response = client
                    .get_outcome(
                        v1::GetOutcomeRequest {
                            request_id: invocation.request_id.to_vec(),
                            contract_lineage: String::new(),
                            command_name: String::new(),
                            idempotency_key: String::new(),
                            outcome_uri: Some(uri.clone()),
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                let outcome = match response.result {
                    Some(v1::get_outcome_response::Result::Found(outcome)) => outcome,
                    Some(v1::get_outcome_response::Result::NotFound(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                json_resource(
                    "command_outcome",
                    uri.clone(),
                    response::outcome_resource(outcome, &uri)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::Commit(sequence) => {
                let expected_sequence = sequence.get();
                let uri = format_commit_locator(sequence);
                let mut client = self.clone_client();
                let response = client
                    .get_commit(
                        v1::GetCommitRequest {
                            request_id: invocation.request_id.to_vec(),
                            commit_sequence: expected_sequence,
                            observed_history_incarnation: None,
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                self.remember_client_history_incarnation(&client);
                let commit = match response.result {
                    Some(v1::get_commit_response::Result::Found(commit)) => commit,
                    Some(v1::get_commit_response::Result::NotFound(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                json_resource(
                    "commit.commit_sequence",
                    uri,
                    response::commit_resource(commit, expected_sequence)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::Provenance(provenance_id) => {
                let uri = format_provenance_locator(provenance_id);
                let mut client = self.client.clone();
                let response = client
                    .trace_provenance(
                        v1::TraceProvenanceRequest {
                            request_id: invocation.request_id.to_vec(),
                            selector: Some(v1::ProvenanceSelection {
                                selection: Some(v1::provenance_selection::Selection::ProvenanceId(
                                    provenance_id.as_bytes().to_vec(),
                                )),
                            }),
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                let provenance = match response.result {
                    Some(v1::trace_provenance_response::Result::Found(provenance)) => provenance,
                    Some(v1::trace_provenance_response::Result::NotFound(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                json_resource(
                    "provenance.provenance_id",
                    uri,
                    response::provenance_resource(provenance, provenance_id.as_bytes())
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::ProjectionStatus {
                lineage,
                projection_id,
            } => {
                let uri = format_projection_status_locator(&lineage, projection_id);
                let expected_lineage = lineage.as_str().to_owned();
                let expected_projection_id = projection_id.get();
                let mut client = self.client.clone();
                invocation.charge_observer_physical_call()?;
                let response = client
                    .get_projection_status(
                        v1::GetProjectionStatusRequest {
                            request_id: invocation.request_id.to_vec(),
                            contract: Some(v1::ContractSelection {
                                selection: Some(v1::contract_selection::Selection::Active(
                                    v1::Unit {},
                                )),
                            }),
                            projection_id: expected_projection_id,
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                let status = match response.result {
                    Some(v1::get_projection_status_response::Result::Found(status)) => status,
                    Some(v1::get_projection_status_response::Result::NotFound(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                json_resource(
                    "projection_status",
                    uri,
                    response::projection_status_resource(
                        status,
                        &expected_lineage,
                        expected_projection_id,
                    )
                    .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::ServerHealth => {
                let mut client = self.client.clone();
                invocation.charge_observer_physical_call()?;
                let response = client
                    .health(
                        v1::HealthRequest {
                            request_id: Some(invocation.request_id.to_vec()),
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                let health = match response.result {
                    Some(v1::health_response::Result::Authenticated(health)) => health,
                    Some(v1::health_response::Result::PreBootstrap(_)) | None => {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                };
                json_resource(
                    "server_health",
                    format_server_health_locator().to_owned(),
                    response::authenticated_health_resource(health)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
            McpResourceLocator::ReactiveWakeup => {
                let mut client = self.client.clone();
                invocation.charge_observer_physical_call()?;
                let response = client
                    .get_reactive_wakeup(
                        v1::GetReactiveWakeupRequest {
                            request_id: invocation.request_id.to_vec(),
                        },
                        &self.metadata,
                    )
                    .await
                    .authenticated_client_result(&self.client_activity)?;
                if response.generation.len() != 32 {
                    return Err(McpBackendError::InvalidResponse);
                }
                json_resource(
                    "reactive_wakeup",
                    format_reactive_wakeup_locator().to_owned(),
                    McpResourceJson::from_serializable(&serde_json::json!({
                        "generation": lower_hex(&response.generation),
                    }))
                    .map_err(|_| McpBackendError::InvalidResponse)?,
                )
            }
        }
    }

    async fn read_application_guidance(
        &self,
        invocation: &PublicGrpcInvocation,
    ) -> Result<McpResourceContent, McpBackendError> {
        let mut cursor = None;
        let mut fence: Option<v1::DiscoveryCatalogFence> = None;
        let mut resource_uris = Vec::new();
        let mut seen_resource_uris = BTreeSet::new();
        let mut active_contract_visible = false;
        let mut observed = 0_usize;
        for page_index in 0..MAX_GUIDANCE_DISCOVERY_PAGES {
            invocation.charge_observer_physical_call()?;
            let mut client = self.client.clone();
            let response = client
                .discover_resources(
                    compact_resource_discovery_request(
                        invocation.request_id,
                        cursor,
                        None,
                        v1::ResourceDiscoveryKind::Concrete,
                    ),
                    &self.metadata,
                )
                .await
                .authenticated_client_result(&self.client_activity)?;
            let page = match response.result {
                Some(v1::discover_resources_response::Result::CompactPage(page)) => page,
                _ => return Err(McpBackendError::InvalidResponse),
            };
            let observed_fence = page
                .observed_fence
                .as_ref()
                .ok_or(McpBackendError::InvalidResponse)?;
            validate_public_fence(observed_fence)?;
            if fence
                .as_ref()
                .is_some_and(|expected| expected != observed_fence)
            {
                return Err(McpBackendError::InvalidResponse);
            }
            fence.get_or_insert_with(|| observed_fence.clone());
            observed = observed
                .checked_add(page.items.len())
                .ok_or(McpBackendError::InvalidResponse)?;
            if observed > MAX_FULL_CONCRETE_RESOURCE_ITEMS {
                return Err(McpBackendError::InvalidResponse);
            }
            for item in page.items {
                let descriptor = compact_resource_descriptor_from_public(item)?;
                if !seen_resource_uris.insert(descriptor.uri().to_owned()) {
                    return Err(McpBackendError::InvalidResponse);
                }
                active_contract_visible |= descriptor.descriptor_branch() == "active_contract";
                if matches!(
                    descriptor.descriptor_branch(),
                    "entity_schema"
                        | "command_plan"
                        | "command_documentation"
                        | "projection_status"
                        | "server_health"
                        | "reactive_wakeup"
                ) {
                    resource_uris.push(descriptor.uri().to_owned());
                }
            }
            cursor = optional_public_cursor(page.next_cursor)?;
            if cursor.is_none() {
                break;
            }
            if page_index + 1 == MAX_GUIDANCE_DISCOVERY_PAGES {
                return Err(McpBackendError::InvalidResponse);
            }
        }
        if !active_contract_visible {
            return Err(McpBackendError::TargetUnavailable);
        }
        let fence = fence.ok_or(McpBackendError::TargetUnavailable)?;
        let active = match fence.state.as_ref() {
            Some(v1::discovery_catalog_fence::State::ActiveContract(active)) => active,
            Some(v1::discovery_catalog_fence::State::NoActiveContract(_)) | None => {
                return Err(McpBackendError::TargetUnavailable);
            }
        };
        let lineage = active.contract_lineage.clone();
        let version = active.contract_version;
        let bundle_hash = lower_hex(&active.bundle_hash);

        let mut cursor = None;
        let mut tool_names = Vec::new();
        let mut seen_tool_items = BTreeSet::new();
        for page_index in 0..MAX_INITIAL_DISCOVERY_PAGES {
            invocation.charge_observer_physical_call()?;
            let mut client = self.client.clone();
            let response = client
                .discover_command_tools(
                    compact_tool_discovery_request(invocation.request_id, cursor),
                    &self.metadata,
                )
                .await
                .authenticated_client_result(&self.client_activity)?;
            let page = match response.result {
                Some(v1::discover_command_tools_response::Result::CompactPage(page)) => page,
                _ => return Err(McpBackendError::InvalidResponse),
            };
            if page.observed_fence.as_ref() != Some(&fence) {
                return Err(McpBackendError::InvalidResponse);
            }
            for item in page.items {
                match item.item {
                    Some(v1::compact_command_tool_discovery_item::Item::FixedTool(kind)) => {
                        if !seen_tool_items.insert(format!("fixed:{kind}")) {
                            return Err(McpBackendError::InvalidResponse);
                        }
                    }
                    Some(v1::compact_command_tool_discovery_item::Item::CommandTool(tool)) => {
                        if !seen_tool_items.insert(format!("dynamic:{}", tool.tool_name)) {
                            return Err(McpBackendError::InvalidResponse);
                        }
                        tool_names.push(tool.tool_name);
                    }
                    Some(v1::compact_command_tool_discovery_item::Item::NamedQueryTool(tool)) => {
                        if !seen_tool_items.insert(format!("dynamic:{}", tool.tool_name)) {
                            return Err(McpBackendError::InvalidResponse);
                        }
                        tool_names.push(tool.tool_name);
                    }
                    None => return Err(McpBackendError::InvalidResponse),
                }
            }
            cursor = optional_public_cursor(page.next_cursor)?;
            if cursor.is_none() {
                break;
            }
            if page_index + 1 == MAX_INITIAL_DISCOVERY_PAGES {
                return Err(McpBackendError::InvalidResponse);
            }
        }

        invocation.charge_observer_physical_call()?;
        let mut client = self.client.clone();
        let response = client
            .discover_resources(
                compact_resource_discovery_request(
                    invocation.request_id,
                    None,
                    Some(fence.clone()),
                    v1::ResourceDiscoveryKind::Concrete,
                ),
                &self.metadata,
            )
            .await
            .authenticated_client_result(&self.client_activity)?;
        if !matches!(response.result, Some(v1::discover_resources_response::Result::CatalogUnchanged(returned)) if returned == fence)
        {
            return Err(McpBackendError::InvalidResponse);
        }
        let document = render_application_guidance(
            &lineage,
            version,
            &bundle_hash,
            &tool_names,
            &resource_uris,
        )
        .map_err(|_| McpBackendError::InvalidResponse)?;
        McpResourceContent::new(
            "application_guidance",
            format_application_guidance_locator(),
            McpResourceBody::Markdown(document),
        )
        .map_err(|_| McpBackendError::InvalidResponse)
    }

    pub(crate) async fn observe_command_plan(
        &self,
        invocation: &PublicGrpcInvocation,
        expected_lineage: &str,
        expected_command_id: u32,
        uri: &str,
    ) -> Result<riffdb_api_mcp::McpVisibleFingerprint, McpBackendError> {
        reject_cancelled(invocation)?;
        let (source_command, explained) = self
            .authorize_command_resource(
                invocation,
                expected_lineage,
                expected_command_id,
                CommandResourceKind::Plan,
            )
            .await?;
        response::command_plan_observation(uri, &source_command, explained)
            .map_err(|_| McpBackendError::InvalidResponse)
    }

    async fn read_entity_schema(
        &self,
        invocation: &PublicGrpcInvocation,
        expected_lineage: String,
        expected_entity_id: u32,
    ) -> Result<McpResourceJson, McpBackendError> {
        let mut client = self.client.clone();
        let mut request_id = invocation.request_id;
        let mut cursor = None;
        let mut observed_fence = None;
        let mut seen_items = 0_usize;
        let mut seen_uris = BTreeSet::new();
        let mut matched_schema = None;

        for _ in 0..=MAX_FULL_CONCRETE_RESOURCE_ITEMS {
            reject_cancelled(invocation)?;
            let response = client
                .discover_resources(
                    resource_discovery_request(
                        request_id,
                        500,
                        cursor,
                        v1::ResourceDiscoveryKind::Concrete,
                    ),
                    &self.metadata,
                )
                .await
                .authenticated_client_result(&self.client_activity)?;
            let page = match response.result {
                Some(v1::discover_resources_response::Result::Page(page)) => page,
                Some(
                    v1::discover_resources_response::Result::CatalogUnchanged(_)
                    | v1::discover_resources_response::Result::CompactPage(_),
                )
                | None => return Err(McpBackendError::InvalidResponse),
            };
            let fence = page
                .observed_fence
                .as_ref()
                .ok_or(McpBackendError::InvalidResponse)?;
            validate_public_fence(fence)?;
            if observed_fence
                .as_ref()
                .is_some_and(|observed| observed != fence)
            {
                return Err(McpBackendError::InvalidResponse);
            }
            observed_fence.get_or_insert_with(|| fence.clone());

            seen_items = seen_items
                .checked_add(page.items.len())
                .ok_or(McpBackendError::InvalidResponse)?;
            if seen_items > MAX_FULL_CONCRETE_RESOURCE_ITEMS {
                return Err(McpBackendError::InvalidResponse);
            }
            for descriptor in page.items {
                if let Some(v1::resource_descriptor::Resource::EntitySchema(entity)) =
                    descriptor.resource.as_ref()
                    && entity.contract_lineage == expected_lineage
                    && entity.entity_type_id == expected_entity_id
                {
                    if matched_schema.is_some() {
                        return Err(McpBackendError::InvalidResponse);
                    }
                    matched_schema = Some(
                        entity
                            .schema
                            .clone()
                            .ok_or(McpBackendError::InvalidResponse)?,
                    );
                }
                let descriptor = resource_descriptor_from_public(descriptor)?;
                if !seen_uris.insert(descriptor.uri().to_owned()) {
                    return Err(McpBackendError::InvalidResponse);
                }
            }

            cursor = optional_public_cursor(page.next_cursor)?;
            if cursor.is_none() {
                let schema = matched_schema.ok_or(McpBackendError::TargetUnavailable)?;
                return response::entity_schema_resource(schema, expected_entity_id)
                    .map_err(|_| McpBackendError::InvalidResponse);
            }
            if seen_items == MAX_FULL_CONCRETE_RESOURCE_ITEMS {
                return Err(McpBackendError::InvalidResponse);
            }
            request_id = fresh_public_request_id().map_err(|_| McpBackendError::InvalidResponse)?;
        }
        Err(McpBackendError::InvalidResponse)
    }

    async fn authorize_command_resource(
        &self,
        invocation: &PublicGrpcInvocation,
        expected_lineage: &str,
        expected_command_id: u32,
        kind: CommandResourceKind,
    ) -> Result<(String, v1::ExplainedCommand), McpBackendError> {
        let mut client = self.client.clone();
        let mut request_id = invocation.request_id;
        let mut cursor = None;
        let mut observed_fence = None;
        let mut total = 0_usize;
        let mut seen_uris = BTreeSet::new();
        let mut matched_descriptor = None;

        for page_index in 0..MAX_INITIAL_DISCOVERY_PAGES {
            reject_cancelled(invocation)?;
            invocation.charge_observer_physical_call()?;
            let response = client
                .discover_resources(
                    compact_resource_discovery_request(
                        request_id,
                        cursor,
                        None,
                        v1::ResourceDiscoveryKind::Concrete,
                    ),
                    &self.metadata,
                )
                .await
                .authenticated_client_result(&self.client_activity)?;
            let page = match response.result {
                Some(v1::discover_resources_response::Result::CompactPage(page)) => page,
                Some(
                    v1::discover_resources_response::Result::CatalogUnchanged(_)
                    | v1::discover_resources_response::Result::Page(_),
                )
                | None => return Err(McpBackendError::InvalidResponse),
            };
            let fence = page
                .observed_fence
                .as_ref()
                .ok_or(McpBackendError::InvalidResponse)?;
            validate_public_fence(fence)?;
            if observed_fence
                .as_ref()
                .is_some_and(|observed| observed != fence)
            {
                return Err(McpBackendError::InvalidResponse);
            }
            observed_fence.get_or_insert_with(|| fence.clone());

            total = total
                .checked_add(page.items.len())
                .ok_or(McpBackendError::InvalidResponse)?;
            if total > MAX_INITIAL_DISCOVERY_ITEMS {
                return Err(McpBackendError::InvalidResponse);
            }
            for descriptor in page.items {
                let candidate = command_resource_candidate(
                    &descriptor,
                    kind,
                    expected_lineage,
                    expected_command_id,
                )?;
                let descriptor = compact_resource_descriptor_from_public(descriptor)?;
                if !seen_uris.insert(descriptor.uri().to_owned()) {
                    return Err(McpBackendError::InvalidResponse);
                }
                if let Some(candidate) = candidate
                    && matched_descriptor.replace(candidate).is_some()
                {
                    return Err(McpBackendError::InvalidResponse);
                }
            }

            cursor = optional_public_cursor(page.next_cursor)?;
            if cursor.is_none() {
                break;
            }
            if total == MAX_INITIAL_DISCOVERY_ITEMS || page_index + 1 == MAX_INITIAL_DISCOVERY_PAGES
            {
                return Err(McpBackendError::InvalidResponse);
            }
            request_id = fresh_public_request_id().map_err(|_| McpBackendError::InvalidResponse)?;
        }

        let descriptor = matched_descriptor.ok_or(McpBackendError::TargetUnavailable)?;
        let fence = observed_fence.ok_or(McpBackendError::InvalidResponse)?;
        reject_cancelled(invocation)?;
        request_id = fresh_public_request_id().map_err(|_| McpBackendError::InvalidResponse)?;
        invocation.charge_observer_physical_call()?;
        let explain_response = client
            .explain_command(
                v1::ExplainCommandRequest {
                    request_id: request_id.to_vec(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Exact(
                            v1::ExactContractSelection {
                                contract_lineage: descriptor.contract_lineage.clone(),
                                contract_version: descriptor.contract_version,
                            },
                        )),
                    }),
                    command_name: descriptor.source_command.clone(),
                },
                &self.metadata,
            )
            .await
            .authenticated_client_result(&self.client_activity)?;
        let explained = match explain_response.result {
            Some(v1::explain_command_response::Result::Found(explained)) => explained,
            Some(v1::explain_command_response::Result::NotFound(_)) | None => {
                return Err(McpBackendError::TargetUnavailable);
            }
        };
        let contract = explained
            .contract
            .as_ref()
            .ok_or(McpBackendError::InvalidResponse)?;
        if contract.contract_lineage != expected_lineage
            || contract.contract_version != descriptor.contract_version
            || explained.command_id != expected_command_id
        {
            return Err(McpBackendError::InvalidResponse);
        }
        response::explain_command(v1::ExplainCommandResponse {
            result: Some(v1::explain_command_response::Result::Found(
                explained.clone(),
            )),
        })
        .map_err(|_| McpBackendError::InvalidResponse)?;

        reject_cancelled(invocation)?;
        request_id = fresh_public_request_id().map_err(|_| McpBackendError::InvalidResponse)?;
        invocation.charge_observer_physical_call()?;
        let final_response = client
            .discover_resources(
                compact_resource_discovery_request(
                    request_id,
                    None,
                    Some(fence.clone()),
                    v1::ResourceDiscoveryKind::Concrete,
                ),
                &self.metadata,
            )
            .await
            .authenticated_client_result(&self.client_activity)?;
        match final_response.result {
            Some(v1::discover_resources_response::Result::CatalogUnchanged(returned))
                if returned == fence =>
            {
                validate_public_fence(&returned)?;
                Ok((descriptor.source_command, explained))
            }
            Some(
                v1::discover_resources_response::Result::CatalogUnchanged(_)
                | v1::discover_resources_response::Result::Page(_)
                | v1::discover_resources_response::Result::CompactPage(_),
            )
            | None => Err(McpBackendError::InvalidResponse),
        }
    }

    async fn resolve_dynamic(
        &self,
        first_request_id: [u8; 16],
        exact_name: String,
    ) -> Result<ResolvedDynamicTool, McpBackendError> {
        let mut client = self.client.clone();
        let mut cursor = None;
        let mut request_id = first_request_id;
        let mut observed_fence = None;
        let mut total = 0_usize;
        let mut matched = None;
        for page_index in 0..MAX_DYNAMIC_TOOL_RESOLUTION_PAGES {
            let response = client
                .discover_command_tools(
                    tool_discovery_request(request_id, 500, cursor),
                    &self.metadata,
                )
                .await
                .authenticated_client_result(&self.client_activity)
                .map_err(hide_dynamic_resolution_error)?;
            let fence = match response.result.as_ref() {
                Some(v1::discover_command_tools_response::Result::Page(page)) => page
                    .observed_fence
                    .as_ref()
                    .ok_or(McpBackendError::TargetUnavailable)?,
                Some(
                    v1::discover_command_tools_response::Result::CatalogUnchanged(_)
                    | v1::discover_command_tools_response::Result::CompactPage(_),
                )
                | None => return Err(McpBackendError::TargetUnavailable),
            };
            validate_public_fence(fence).map_err(|_| McpBackendError::TargetUnavailable)?;
            if observed_fence
                .as_ref()
                .is_some_and(|observed| observed != fence)
            {
                return Err(McpBackendError::TargetUnavailable);
            }
            observed_fence.get_or_insert_with(|| fence.clone());
            if let Some(v1::discover_command_tools_response::Result::Page(page)) =
                response.result.as_ref()
            {
                let mut passed_target = false;
                for item in &page.items {
                    let candidate = match item.item.as_ref() {
                        Some(v1::command_tool_discovery_item::Item::CommandTool(tool)) => {
                            if tool.tool_name == exact_name {
                                Some(resolved_dynamic_command_from_public(tool.clone())?)
                            } else {
                                if tool.tool_name.as_str() > exact_name.as_str() {
                                    passed_target = true;
                                }
                                None
                            }
                        }
                        Some(v1::command_tool_discovery_item::Item::NamedQueryTool(tool)) => {
                            if tool.tool_name == exact_name {
                                Some(resolved_dynamic_query_from_public(tool.clone())?)
                            } else {
                                if tool.tool_name.as_str() > exact_name.as_str() {
                                    passed_target = true;
                                }
                                None
                            }
                        }
                        _ => None,
                    };
                    if let Some(candidate) = candidate
                        && matched.replace(candidate).is_some()
                    {
                        return Err(McpBackendError::TargetUnavailable);
                    }
                }
                if let Some(candidate) = matched {
                    return Ok(candidate);
                }
                // F-167: Dynamic tools are emitted in strict ascending
                // lexicographical order; stop paging once past `exact_name`.
                if passed_target {
                    return Err(McpBackendError::TargetUnavailable);
                }
            }
            let page =
                tool_page_from_public(response).map_err(|_| McpBackendError::TargetUnavailable)?;
            total = total
                .checked_add(page.items().len())
                .ok_or(McpBackendError::TargetUnavailable)?;
            if total >= MAX_DYNAMIC_TOOL_RESOLUTION_ITEMS
                || page_index + 1 == MAX_DYNAMIC_TOOL_RESOLUTION_PAGES
            {
                return Err(McpBackendError::TargetUnavailable);
            }
            cursor = page.next_cursor();
            if cursor.is_none() {
                return Err(McpBackendError::TargetUnavailable);
            }
            request_id =
                fresh_public_request_id().map_err(|_| McpBackendError::TargetUnavailable)?;
        }
        Err(McpBackendError::TargetUnavailable)
    }

    async fn invoke_fixed(
        &self,
        request_id: [u8; 16],
        tag: u8,
        request: &McpToolInvocation,
    ) -> Result<McpToolResult, McpBackendError> {
        // A schema-valid argument that decoding or its gRPC conversion
        // refuses is the caller's to correct; an adapter tag or a shape only a
        // bridge defect yields stays internal.
        let request = decode_fixed_tool_request(tag, request.arguments())
            .map_err(McpBackendError::from_conversion)?;
        let request = wire::fixed_request_to_proto(request_id, request).map_err(|error| {
            if error.is_caller_input() {
                McpBackendError::invalid_input()
            } else {
                McpBackendError::InvalidResponse
            }
        })?;
        let mut client = self.clone_client();
        match request {
            FixedGrpcRequest::ValidateContract(request) => response::validate_contract(
                client
                    .validate_contract(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::GetActiveContract(request) => response::get_active_contract(
                client
                    .get_active_contract(request, &self.metadata)
                    .await
                    .authenticated_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ExplainCommand(request) => response::explain_command(
                client
                    .explain_command(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::DeployContract(request) => response::deploy_contract(
                client
                    .deploy_contract(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::GetOutcome(request) => response::get_outcome(
                client
                    .get_outcome(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::GetEntity(request) => response::get_entity(
                client
                    .get_entity(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ScanIndex(request) => response::scan_index(
                client
                    .scan_index(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::GetCommit(request) => {
                let expected_sequence = request.commit_sequence;
                let response = client
                    .get_commit(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?;
                self.remember_client_history_incarnation(&client);
                response::get_commit(response, expected_sequence)
            }
            FixedGrpcRequest::ScanCommits(request) => {
                let response = client
                    .scan_commits(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?;
                self.remember_client_history_incarnation(&client);
                response::scan_commits(response)
            }
            FixedGrpcRequest::TraceProvenance(request) => response::trace_provenance(
                client
                    .trace_provenance(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::QueryProjection(request) => response::query_projection(
                client
                    .query_projection(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::GetProjectionStatus(request) => response::get_projection_status(
                client
                    .get_projection_status(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ListPendingOutboxDeliveries(request) => {
                response::list_pending_outbox_deliveries(
                    client
                        .list_pending_outbox_deliveries(request, &self.metadata)
                        .await
                        .argument_client_result(&self.client_activity)?,
                )
            }
            FixedGrpcRequest::Health(request) => response::health(
                client
                    .health(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::DescribeContract(request) => response::describe_contract(
                client
                    .describe_contract(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ApplicationCatalog(request) => response::application_catalog(
                client
                    .get_application_catalog(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::InspectVectorState(request) => response::inspect_vector_state(
                client
                    .inspect_vector_state(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::CheckQuery(request) => response::check_query(
                client
                    .check_query(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ExplainQuery(request) => response::explain_query(
                client
                    .explain_query(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ExecuteQuery(request) => response::execute_query(
                client
                    .execute_query(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::RunCommand(request) => response::run_command(
                client
                    .execute(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::EventNext(request) => response::event_next(
                client
                    .consume_event_stream(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::EventAck(request) => response::event_acknowledgements(
                client
                    .acknowledge_event_stream(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::EventNack(request) => response::event_mutation(
                22,
                client
                    .negative_acknowledge_event_stream(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::EventSeek(request) => response::event_mutation(
                23,
                client
                    .seek_event_stream_consumer(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::EventStatus(request) => response::event_status(
                client
                    .get_event_stream_consumer_status(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::QueryWatch(request) => {
                let mut stream = client
                    .watch_named_query(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?;
                let update = stream
                    .message()
                    .await
                    .authenticated_client_result(&self.client_activity)?
                    .ok_or(McpBackendError::TargetUnavailable)?;
                response::query_watch(update)
            }
            FixedGrpcRequest::ContextualNext(request) => response::contextual_next(
                client
                    .consume_contextual_subscription(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ContextualAck(request) => response::event_mutation(
                27,
                client
                    .acknowledge_contextual_subscription(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ContextualNack(request) => response::event_mutation(
                28,
                client
                    .negative_acknowledge_contextual_subscription(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ContextualStatus(request) => response::contextual_status(
                client
                    .get_contextual_subscription_status(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
            FixedGrpcRequest::ContextualReaction(request) => response::contextual_reaction(
                client
                    .execute_contextual_reaction(request, &self.metadata)
                    .await
                    .argument_client_result(&self.client_activity)?,
            ),
        }
        .map_err(|_| McpBackendError::InvalidResponse)
    }

    async fn invoke_dynamic(
        &self,
        invocation: &PublicGrpcInvocation,
        exact_name: String,
        request: &McpToolInvocation,
    ) -> Result<McpToolResult, McpBackendError> {
        let resolution_request_id =
            fresh_public_request_id().map_err(|_| McpBackendError::InvalidResponse)?;
        let resolved = self
            .resolve_dynamic(resolution_request_id, exact_name)
            .await?;
        match resolved {
            ResolvedDynamicTool::Command {
                definition,
                source_command,
                contract_lineage,
                contract_version,
                command_id,
            } => {
                self.invoke_dynamic_command(
                    invocation,
                    request,
                    definition,
                    source_command,
                    contract_lineage,
                    contract_version,
                    command_id,
                )
                .await
            }
            ResolvedDynamicTool::NamedQuery {
                definition,
                source_query,
                contract_lineage,
                contract_version,
                module_hash,
            } => {
                self.invoke_dynamic_named_query(
                    invocation,
                    request,
                    definition,
                    source_query,
                    contract_lineage,
                    contract_version,
                    module_hash,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_dynamic_command(
        &self,
        invocation: &PublicGrpcInvocation,
        request: &McpToolInvocation,
        definition: McpDynamicToolDefinition,
        source_command: String,
        contract_lineage: String,
        contract_version: u64,
        expected_command_id: u32,
    ) -> Result<McpToolResult, McpBackendError> {
        let fields = decode_dynamic_command_input(request.arguments(), definition.input_schema())
            .map_err(McpBackendError::from_conversion)?;
        let input = wire::submitted_record_to_proto(fields)
            .map_err(|_| McpBackendError::invalid_input())?;
        reject_cancelled(invocation)?;
        let request_id = fresh_public_request_id().map_err(|_| McpBackendError::InvalidResponse)?;
        let mut client = self.client.clone();
        let response = client
            .execute(
                v1::ExecuteCommandRequest {
                    request_id: request_id.to_vec(),
                    command_name: source_command,
                    expected_contract_version: Some(contract_version),
                    input: Some(input),
                },
                &self.metadata,
            )
            .await
            .argument_client_result(&self.client_activity)?;
        if let Some(uri) = response.outcome_uri.as_deref() {
            match parse_resource_locator(uri) {
                Ok(McpResourceLocator::Outcome {
                    lineage,
                    command_id,
                    tool_name,
                    ..
                }) if lineage.as_str() == contract_lineage
                    && command_id.get() == expected_command_id
                    && tool_name == definition.name() => {}
                _ => return Err(McpBackendError::InvalidResponse),
            }
        }
        response::dynamic_command_result(
            response,
            contract_version,
            definition.outcome_schema(),
            definition.result_schema(),
        )
        .map_err(|_| McpBackendError::InvalidResponse)
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_dynamic_named_query(
        &self,
        invocation: &PublicGrpcInvocation,
        request: &McpToolInvocation,
        definition: McpDynamicToolDefinition,
        source_query: String,
        contract_lineage: String,
        contract_version: u64,
        module_hash: [u8; 32],
    ) -> Result<McpToolResult, McpBackendError> {
        let pagination =
            generated_named_query_pagination(definition.input_schema(), definition.result_schema())
                .map_err(|_| McpBackendError::InvalidResponse)?;
        let pagination_parameter = pagination
            .as_ref()
            .map(|profile| profile.parameter().to_owned());
        let mut arguments = request
            .arguments()
            .deserialize::<BTreeMap<String, serde_json::Value>>()
            .map_err(|_| McpBackendError::invalid_input())?;
        let cursor = match pagination_parameter.as_deref() {
            None => None,
            Some(parameter) => match arguments.remove(parameter) {
                None => None,
                Some(serde_json::Value::Null)
                    if pagination
                        .as_ref()
                        .is_some_and(|profile| profile.accepts_null()) =>
                {
                    None
                }
                Some(serde_json::Value::String(value)) => {
                    let bytes = decode_application_query_cursor(&value)
                        .map_err(|_| McpBackendError::invalid_input())?;
                    if encode_application_query_cursor(bytes) != value {
                        return Err(McpBackendError::invalid_input());
                    }
                    Some(value)
                }
                Some(_) => return Err(McpBackendError::invalid_input()),
            },
        };
        let input_schema_json: serde_json::Value =
            serde_json::from_str(definition.input_schema().canonical_json())
                .map_err(|_| McpBackendError::InvalidResponse)?;
        let properties = input_schema_json
            .get("properties")
            .and_then(serde_json::Value::as_object);
        let parameters = arguments
            .into_iter()
            .map(|(name, value)| {
                let schema = properties.and_then(|props| props.get(&name));
                Ok((name, application_query_value(value, schema)?))
            })
            .collect::<Result<BTreeMap<_, _>, McpBackendError>>()?;
        let query = NamedQuery::new(
            ApplicationContract::Exact {
                lineage: contract_lineage.clone(),
                version: contract_version,
                bundle_hash: None,
            },
            source_query.clone(),
            Some(module_hash),
            parameters,
            cursor,
        )
        .map_err(|_| McpBackendError::invalid_input())?;
        reject_cancelled(invocation)?;
        let mut client = self.client.clone();
        let result = client
            .execute_named_application_query(query, &self.metadata)
            .await
            .map_err(|error| match error {
                riffdb_client_rust::ApplicationClientError::Client(error) => {
                    map_argument_client_error(error)
                }
                riffdb_client_rust::ApplicationClientError::InvalidInput => {
                    McpBackendError::invalid_input()
                }
                riffdb_client_rust::ApplicationClientError::InvalidResponse
                | riffdb_client_rust::ApplicationClientError::IdentifierUnavailable => {
                    McpBackendError::InvalidResponse
                }
            })?;
        if result.identity.contract_lineage != contract_lineage
            || result.identity.contract_version != contract_version
            || result.identity.module_hash != module_hash
            || result.identity.query_name != source_query
        {
            return Err(McpBackendError::InvalidResponse);
        }
        let next_cursor = result
            .next_cursor
            .as_deref()
            .map(|cursor| {
                decode_application_query_cursor(cursor)
                    .map(encode_application_query_cursor)
                    .map_err(|_| McpBackendError::InvalidResponse)
            })
            .transpose()?;
        let disposition = result.disposition.as_str();
        let business = named_query_result_payload(result)?;
        let payload = if pagination_parameter.is_some() {
            serde_json::json!({
                "result": business,
                "page": {"next_cursor": next_cursor, "disposition": disposition},
            })
        } else {
            business
        };
        let value = McpToolResult::from_serializable(&payload)
            .map_err(|_| McpBackendError::InvalidResponse)?;
        let _ = definition;
        Ok(value)
    }
}

impl McpBackend for PublicGrpcMcpBackend {
    type Invocation = PublicGrpcInvocation;

    fn next_request_id(&self) -> Result<McpRequestId, RequestIdSourceError> {
        McpRequestId::from_public_bytes(&fresh_public_request_id()?)
    }

    fn begin_invocation(
        &self,
        request: McpBackendRequest<'_>,
    ) -> Result<Self::Invocation, riffdb_client_rust::PublicError> {
        if request.source() != McpTransportKind::Stdio {
            return Err(riffdb_client_rust::PublicError::authorization_denied());
        }
        Ok(PublicGrpcInvocation {
            request_id: request.request_id().into_public_bytes(),
            cancellation: request.cancellation().cloned(),
            observer_physical_calls: None,
        })
    }

    fn discover_tools<'a>(
        &'a self,
        invocation: &'a Self::Invocation,
        request: McpDiscoveryRequest,
    ) -> McpBackendFuture<'a, McpToolPage> {
        Box::pin(async move {
            reject_cancelled(invocation)?;
            self.discover_tool_page(invocation.request_id, request)
                .await
        })
    }

    fn resolve_dynamic_tool<'a>(
        &'a self,
        invocation: &'a Self::Invocation,
        exact_name: String,
    ) -> McpBackendFuture<'a, McpDynamicToolDefinition> {
        Box::pin(async move {
            reject_cancelled(invocation)?;
            self.resolve_dynamic(invocation.request_id, exact_name)
                .await
                .map(ResolvedDynamicTool::into_definition)
        })
    }

    fn invoke_tool<'a>(
        &'a self,
        invocation: &'a Self::Invocation,
        request: McpToolInvocation,
    ) -> McpBackendFuture<'a, McpToolResult> {
        Box::pin(async move {
            reject_cancelled(invocation)?;
            match request.target().clone() {
                McpInvocationTarget::Fixed { tag, name: _ } => {
                    self.invoke_fixed(invocation.request_id, tag, &request)
                        .await
                }
                McpInvocationTarget::Dynamic(exact_name) => {
                    self.invoke_dynamic(invocation, exact_name, &request).await
                }
            }
        })
    }

    fn discover_resources<'a>(
        &'a self,
        invocation: &'a Self::Invocation,
        request: McpResourceDiscoveryRequest,
    ) -> McpBackendFuture<'a, McpResourcePage> {
        Box::pin(async move {
            reject_cancelled(invocation)?;
            self.discover_resource_page(invocation.request_id, request)
                .await
        })
    }

    fn read_resource<'a>(
        &'a self,
        invocation: &'a Self::Invocation,
        request: McpResourceReadRequest,
    ) -> McpBackendFuture<'a, riffdb_api_mcp::McpResourceContent> {
        Box::pin(async move {
            reject_cancelled(invocation)?;
            self.read_resource_locator(invocation, request.locator().clone())
                .await
        })
    }

    fn authorize_subscription<'a>(
        &'a self,
        invocation: &'a Self::Invocation,
        request: McpSubscriptionRequest,
    ) -> McpBackendFuture<'a, riffdb_api_mcp::McpVisibleFingerprint> {
        Box::pin(async move {
            reject_cancelled(invocation)?;
            match request.locator() {
                McpResourceLocator::ActiveContract
                | McpResourceLocator::CommandPlan { .. }
                | McpResourceLocator::ProjectionStatus { .. }
                | McpResourceLocator::ServerHealth
                | McpResourceLocator::ReactiveWakeup => self
                    .read_resource_locator(invocation, request.locator().clone())
                    .await?
                    .visible_fingerprint()
                    .map_err(|_| McpBackendError::InvalidResponse),
                McpResourceLocator::ContractVersion { .. }
                | McpResourceLocator::ApplicationGuidance
                | McpResourceLocator::EntitySchema { .. }
                | McpResourceLocator::CommandDocumentation { .. }
                | McpResourceLocator::Outcome { .. }
                | McpResourceLocator::Commit(_)
                | McpResourceLocator::Provenance(_) => Err(McpBackendError::TargetUnavailable),
            }
        })
    }
}

fn reject_cancelled(invocation: &PublicGrpcInvocation) -> Result<(), McpBackendError> {
    if invocation
        .cancellation
        .as_ref()
        .is_some_and(McpCancellationSignal::is_cancelled)
    {
        Err(McpBackendError::Cancelled)
    } else {
        Ok(())
    }
}

fn fresh_public_request_id() -> Result<[u8; 16], RequestIdSourceError> {
    generate_request_id()
        .map(|request_id| request_id.into_bytes())
        .map_err(|_| RequestIdSourceError)
}

pub(crate) fn map_client_error(error: ClientError) -> McpBackendError {
    match error {
        ClientError::Public(error) => McpBackendError::Public(error),
        ClientError::Application(error) => McpBackendError::Application(error),
        ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated) => {
            McpBackendError::AuthenticationLost
        }
        ClientError::DetailsFree(DetailsFreeStatus::Cancelled) => McpBackendError::Cancelled,
        ClientError::DetailsFree(_)
        | ClientError::Protocol(_)
        | ClientError::IdentifierGeneration(_)
        | ClientError::ConnectionFailure
        | ClientError::Tls(_)
        | ClientError::OutcomeUnknown(_) => McpBackendError::InvalidResponse,
    }
}

/// Maps the result of a request built from a tool call's arguments: the
/// SDK refusing it before sending is the caller's to correct. Requests the
/// bridge builds itself keep [`map_client_error`], where the same refusal is
/// a bridge defect.
fn map_argument_client_error(error: ClientError) -> McpBackendError {
    match error {
        ClientError::Protocol(failure)
            if failure.kind() == ProtocolFailureKind::InvalidOutboundMessage =>
        {
            McpBackendError::invalid_input()
        }
        error => map_client_error(error),
    }
}

trait AuthenticatedClientResult<T> {
    fn authenticated_client_result(
        self,
        activity: &McpStdioClientActivity,
    ) -> Result<T, McpBackendError>;

    /// [`Self::authenticated_client_result`] for a request built from a tool
    /// call's arguments (see [`map_argument_client_error`]).
    fn argument_client_result(
        self,
        activity: &McpStdioClientActivity,
    ) -> Result<T, McpBackendError>;
}

impl<T> AuthenticatedClientResult<T> for Result<T, ClientError> {
    fn authenticated_client_result(
        self,
        activity: &McpStdioClientActivity,
    ) -> Result<T, McpBackendError> {
        if client_result_proves_authentication(&self) && !activity.authenticated_request_completed()
        {
            return Err(McpBackendError::InvalidResponse);
        }
        self.map_err(map_client_error)
    }

    fn argument_client_result(
        self,
        activity: &McpStdioClientActivity,
    ) -> Result<T, McpBackendError> {
        match self {
            Err(ClientError::Protocol(failure))
                if failure.kind() == ProtocolFailureKind::InvalidOutboundMessage =>
            {
                Err(McpBackendError::invalid_input())
            }
            result => result.authenticated_client_result(activity),
        }
    }
}

fn client_result_proves_authentication<T>(result: &Result<T, ClientError>) -> bool {
    matches!(
        result,
        Ok(_) | Err(ClientError::Public(_) | ClientError::Application(_))
    )
}

fn hide_dynamic_resolution_error(error: McpBackendError) -> McpBackendError {
    match error {
        McpBackendError::AuthenticationLost | McpBackendError::Cancelled => error,
        McpBackendError::Public(_)
        | McpBackendError::Application(_)
        | McpBackendError::InvalidResponse
        | McpBackendError::RateLimited
        | McpBackendError::TargetUnavailable => McpBackendError::TargetUnavailable,
    }
}

fn json_resource(
    branch: &'static str,
    uri: String,
    json: McpResourceJson,
) -> Result<McpResourceContent, McpBackendError> {
    McpResourceContent::new(branch, uri, McpResourceBody::Json(json))
        .map_err(|_| McpBackendError::InvalidResponse)
}

pub(crate) fn validate_public_fence(
    fence: &v1::DiscoveryCatalogFence,
) -> Result<(), McpBackendError> {
    if fence.server_generation.len() != 16 {
        return Err(McpBackendError::InvalidResponse);
    }
    match fence
        .state
        .as_ref()
        .ok_or(McpBackendError::InvalidResponse)?
    {
        v1::discovery_catalog_fence::State::NoActiveContract(_) => {}
        v1::discovery_catalog_fence::State::ActiveContract(active) => {
            format_contract_version_locator_from_public(
                &active.contract_lineage,
                active.contract_version,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?;
            if active.bundle_hash.len() != 32
                || !matches!(active.active_query_module_hash.len(), 0 | 32)
            {
                return Err(McpBackendError::InvalidResponse);
            }
        }
    }

    let identities = fence
        .operation_schemas
        .as_ref()
        .ok_or(McpBackendError::InvalidResponse)?;
    let registry = fixed_tool_registry().map_err(|_| McpBackendError::InvalidResponse)?;
    let expected = registry.operation_schemas();
    if expected.len() != 2 {
        return Err(McpBackendError::InvalidResponse);
    }
    for (identity, expected) in [
        identities.command_operation_envelope.as_ref(),
        identities.command_get_outcome_result.as_ref(),
    ]
    .into_iter()
    .zip(expected)
    {
        let identity = identity.ok_or(McpBackendError::InvalidResponse)?;
        if identity.schema_id != expected.schema_id()
            || identity.schema_hash.as_slice() != expected.schema_hash_bytes()
        {
            return Err(McpBackendError::InvalidResponse);
        }
    }
    Ok(())
}

fn validate_operation_catalog(catalog: &v1::OperationSchemaCatalog) -> Result<(), McpBackendError> {
    let registry = fixed_tool_registry().map_err(|_| McpBackendError::InvalidResponse)?;
    let expected = registry.operation_schemas();
    if expected.len() != 2 {
        return Err(McpBackendError::InvalidResponse);
    }
    for (artifact, expected) in [
        catalog.command_operation_envelope.as_ref(),
        catalog.command_get_outcome_result.as_ref(),
    ]
    .into_iter()
    .zip(expected)
    {
        let artifact = artifact.ok_or(McpBackendError::InvalidResponse)?;
        if artifact.schema_id != expected.schema_id()
            || artifact.dialect != "https://json-schema.org/draft/2020-12/schema"
            || artifact.schema_hash.as_slice() != expected.schema_hash_bytes()
            || artifact.canonical_json != expected.canonical_json()
        {
            return Err(McpBackendError::InvalidResponse);
        }
        SchemaDocument::from_public_parts(
            artifact.schema_id.clone(),
            &artifact.schema_hash,
            artifact.canonical_json.clone(),
        )
        .map_err(|_| McpBackendError::InvalidResponse)?;
    }
    Ok(())
}

fn command_resource_candidate(
    descriptor: &v1::CompactResourceDescriptor,
    kind: CommandResourceKind,
    expected_lineage: &str,
    expected_command_id: u32,
) -> Result<Option<v1::CommandResource>, McpBackendError> {
    let resource = descriptor
        .resource
        .as_ref()
        .ok_or(McpBackendError::InvalidResponse)?;
    let resource = match (kind, resource) {
        (
            CommandResourceKind::Plan,
            v1::compact_resource_descriptor::Resource::CommandPlan(resource),
        )
        | (
            CommandResourceKind::Documentation,
            v1::compact_resource_descriptor::Resource::CommandDocumentation(resource),
        ) => resource,
        _ => return Ok(None),
    };
    if resource.contract_lineage == expected_lineage && resource.command_id == expected_command_id {
        Ok(Some(resource.clone()))
    } else {
        Ok(None)
    }
}

pub(crate) fn compact_resource_descriptor_from_public(
    descriptor: v1::CompactResourceDescriptor,
) -> Result<McpResourceDescriptor, McpBackendError> {
    use v1::compact_resource_descriptor::Resource;

    let (branch, uri) = match descriptor
        .resource
        .ok_or(McpBackendError::InvalidResponse)?
    {
        Resource::ActiveContract(_) => (
            "active_contract",
            format_active_contract_locator().to_owned(),
        ),
        Resource::ContractVersion(resource) => (
            "contract_version",
            format_contract_version_locator_from_public(
                &resource.contract_lineage,
                resource.contract_version,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::EntitySchema(resource) => {
            let identity = resource.schema.ok_or(McpBackendError::InvalidResponse)?;
            let key = identity
                .key
                .and_then(|key| key.artifact)
                .ok_or(McpBackendError::InvalidResponse)?;
            if key != v1::schema_artifact_key::Artifact::EntityId(resource.entity_type_id)
                || identity.schema_hash.len() != 32
            {
                return Err(McpBackendError::InvalidResponse);
            }
            (
                "entity_schema",
                format_entity_schema_locator_from_public(
                    &resource.contract_lineage,
                    resource.entity_type_id,
                )
                .map_err(|_| McpBackendError::InvalidResponse)?,
            )
        }
        Resource::CommandPlan(resource) => {
            validate_command_resource_identity(&resource)?;
            (
                "command_plan",
                format_command_plan_locator_from_public(
                    &resource.contract_lineage,
                    resource.command_id,
                )
                .map_err(|_| McpBackendError::InvalidResponse)?,
            )
        }
        Resource::CommandDocumentation(resource) => {
            validate_command_resource_identity(&resource)?;
            (
                "command_documentation",
                format_command_documentation_locator_from_public(
                    &resource.contract_lineage,
                    resource.command_id,
                )
                .map_err(|_| McpBackendError::InvalidResponse)?,
            )
        }
        Resource::CommandOutcome(resource) => (
            "command_outcome",
            format_outcome_template_locator_from_public(
                &resource.contract_lineage,
                resource.command_id,
                &resource.tool_name,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::Commit(resource) => {
            match resource.target.ok_or(McpBackendError::InvalidResponse)? {
                v1::commit_resource::Target::ClassTemplate(_) => (
                    "commit.class_template",
                    format_commit_template_locator().to_owned(),
                ),
                v1::commit_resource::Target::CommitSequence(sequence) => (
                    "commit.commit_sequence",
                    format_commit_locator_from_public(sequence)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                ),
            }
        }
        Resource::Provenance(resource) => {
            match resource.target.ok_or(McpBackendError::InvalidResponse)? {
                v1::provenance_resource::Target::ClassTemplate(_) => (
                    "provenance.class_template",
                    format_provenance_template_locator().to_owned(),
                ),
                v1::provenance_resource::Target::ProvenanceId(id) => (
                    "provenance.provenance_id",
                    format_provenance_locator_from_public(&id)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                ),
            }
        }
        Resource::ProjectionStatus(resource) => (
            "projection_status",
            format_projection_status_locator_from_public(
                &resource.contract_lineage,
                resource.projection_id,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::ServerHealth(_) => ("server_health", format_server_health_locator().to_owned()),
        Resource::ReactiveWakeup(_) => (
            "reactive_wakeup",
            format_reactive_wakeup_locator().to_owned(),
        ),
    };
    McpResourceDescriptor::new(branch, uri).map_err(|_| McpBackendError::InvalidResponse)
}

fn validate_command_resource_identity(
    resource: &v1::CommandResource,
) -> Result<(), McpBackendError> {
    if resource.contract_version == 0 || resource.source_command.is_empty() {
        Err(McpBackendError::InvalidResponse)
    } else {
        Ok(())
    }
}

fn tool_discovery_request(
    request_id: [u8; 16],
    limit: u16,
    cursor: Option<[u8; 16]>,
) -> v1::DiscoverCommandToolsRequest {
    v1::DiscoverCommandToolsRequest {
        request_id: request_id.to_vec(),
        page: Some(v1::PageRequest {
            limit: Some(u32::from(limit)),
            cursor: cursor.map(|cursor| cursor.to_vec()),
        }),
        prior_fence: None,
        representation: v1::DiscoveryRepresentation::Full as i32,
    }
}

fn compact_tool_discovery_request(
    request_id: [u8; 16],
    cursor: Option<[u8; 16]>,
) -> v1::DiscoverCommandToolsRequest {
    v1::DiscoverCommandToolsRequest {
        request_id: request_id.to_vec(),
        page: Some(v1::PageRequest {
            limit: Some(500),
            cursor: cursor.map(|cursor| cursor.to_vec()),
        }),
        prior_fence: None,
        representation: v1::DiscoveryRepresentation::CompactObservation as i32,
    }
}

fn resource_discovery_request(
    request_id: [u8; 16],
    limit: u16,
    cursor: Option<[u8; 16]>,
    kind: v1::ResourceDiscoveryKind,
) -> v1::DiscoverResourcesRequest {
    v1::DiscoverResourcesRequest {
        request_id: request_id.to_vec(),
        page: Some(v1::PageRequest {
            limit: Some(u32::from(limit)),
            cursor: cursor.map(|cursor| cursor.to_vec()),
        }),
        prior_fence: None,
        representation: v1::DiscoveryRepresentation::Full as i32,
        kind: kind as i32,
    }
}

fn compact_resource_discovery_request(
    request_id: [u8; 16],
    cursor: Option<[u8; 16]>,
    prior_fence: Option<v1::DiscoveryCatalogFence>,
    kind: v1::ResourceDiscoveryKind,
) -> v1::DiscoverResourcesRequest {
    v1::DiscoverResourcesRequest {
        request_id: request_id.to_vec(),
        page: Some(v1::PageRequest {
            limit: Some(500),
            cursor: cursor.map(|cursor| cursor.to_vec()),
        }),
        prior_fence,
        representation: v1::DiscoveryRepresentation::CompactObservation as i32,
        kind: kind as i32,
    }
}

fn resource_kind(surface: McpResourceDiscoverySurface) -> v1::ResourceDiscoveryKind {
    match surface {
        McpResourceDiscoverySurface::Concrete => v1::ResourceDiscoveryKind::Concrete,
        McpResourceDiscoverySurface::Template => v1::ResourceDiscoveryKind::Template,
    }
}

fn tool_page_from_public(
    response: v1::DiscoverCommandToolsResponse,
) -> Result<McpToolPage, McpBackendError> {
    let page = match response.result {
        Some(v1::discover_command_tools_response::Result::Page(page)) => page,
        Some(
            v1::discover_command_tools_response::Result::CatalogUnchanged(_)
            | v1::discover_command_tools_response::Result::CompactPage(_),
        )
        | None => return Err(McpBackendError::InvalidResponse),
    };
    validate_public_fence(
        page.observed_fence
            .as_ref()
            .ok_or(McpBackendError::InvalidResponse)?,
    )?;
    validate_operation_catalog(
        page.operation_schemas
            .as_ref()
            .ok_or(McpBackendError::InvalidResponse)?,
    )?;
    let items = page
        .items
        .into_iter()
        .map(tool_item_from_public)
        .collect::<Result<Vec<_>, _>>()?;
    let cursor = optional_public_cursor(page.next_cursor)?;
    McpToolPage::new(items, cursor).map_err(|_| McpBackendError::InvalidResponse)
}

fn tool_item_from_public(
    item: v1::CommandToolDiscoveryItem,
) -> Result<McpToolDiscoveryItem, McpBackendError> {
    match item.item {
        Some(v1::command_tool_discovery_item::Item::FixedTool(tag)) => {
            let tag =
                v1::FixedToolKind::try_from(tag).map_err(|_| McpBackendError::InvalidResponse)?;
            let tag = u8::try_from(tag as i32).map_err(|_| McpBackendError::InvalidResponse)?;
            if tag == 0 {
                return Err(McpBackendError::InvalidResponse);
            }
            Ok(McpToolDiscoveryItem::Fixed(tag))
        }
        Some(v1::command_tool_discovery_item::Item::CommandTool(tool)) => {
            dynamic_tool_from_public(tool)
                .map(Box::new)
                .map(McpToolDiscoveryItem::Dynamic)
        }
        Some(v1::command_tool_discovery_item::Item::NamedQueryTool(tool)) => {
            dynamic_query_from_public(tool)
                .map(Box::new)
                .map(McpToolDiscoveryItem::Dynamic)
        }
        None => Err(McpBackendError::InvalidResponse),
    }
}

fn dynamic_tool_from_public(
    tool: v1::CommandToolDescriptor,
) -> Result<McpDynamicToolDefinition, McpBackendError> {
    if tool.contract_version == 0 || tool.source_command.is_empty() {
        return Err(McpBackendError::InvalidResponse);
    }
    format_command_plan_locator_from_public(&tool.contract_lineage, tool.command_id)
        .map_err(|_| McpBackendError::InvalidResponse)?;
    let input = generated_command_schema(
        tool.input_schema,
        tool.command_id,
        GeneratedCommandSchemaKind::Input,
    )?;
    let outcome = generated_command_schema(
        tool.outcome_schema,
        tool.command_id,
        GeneratedCommandSchemaKind::Outcome,
    )?;
    McpDynamicToolDefinition::from_discovered_command(tool.tool_name, input, outcome)
        .map_err(|_| McpBackendError::InvalidResponse)
}

fn resolved_dynamic_command_from_public(
    tool: v1::CommandToolDescriptor,
) -> Result<ResolvedDynamicTool, McpBackendError> {
    let source_command = tool.source_command.clone();
    let contract_lineage = tool.contract_lineage.clone();
    let contract_version = tool.contract_version;
    let command_id = tool.command_id;
    let definition = dynamic_tool_from_public(tool)?;
    Ok(ResolvedDynamicTool::Command {
        definition,
        source_command,
        contract_lineage,
        contract_version,
        command_id,
    })
}

fn dynamic_query_schema(
    schema: Option<v1::NamedQueryToolSchemaArtifact>,
    schema_id: String,
) -> Result<SchemaDocument, McpBackendError> {
    let schema = schema.ok_or(McpBackendError::InvalidResponse)?;
    SchemaDocument::from_public_parts(schema_id, &schema.schema_hash, &schema.canonical_json)
        .map_err(|_| McpBackendError::InvalidResponse)
}

fn lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

fn unwrap_optional_json_schema(schema: &serde_json::Value) -> &serde_json::Value {
    if let Some(branches) = schema.get("anyOf").and_then(serde_json::Value::as_array)
        && let Some(non_null) = branches
            .iter()
            .find(|branch| branch.get("type").and_then(serde_json::Value::as_str) != Some("null"))
    {
        return non_null;
    }
    schema
}

fn json_schema_is_vector(schema: &serde_json::Value) -> bool {
    let schema = unwrap_optional_json_schema(schema);
    schema.get("type").and_then(serde_json::Value::as_str) == Some("array")
        && schema
            .get("items")
            .and_then(|items| items.get("type"))
            .and_then(serde_json::Value::as_str)
            == Some("number")
}

#[cfg(test)]
fn application_value(value: serde_json::Value) -> Result<ApplicationValue, McpBackendError> {
    application_query_value(value, None)
}

fn application_query_value(
    value: serde_json::Value,
    schema: Option<&serde_json::Value>,
) -> Result<ApplicationValue, McpBackendError> {
    match value {
        serde_json::Value::Null => Ok(ApplicationValue::Null),
        serde_json::Value::Bool(value) => Ok(ApplicationValue::Bool(value)),
        serde_json::Value::Number(value) => value
            .as_u64()
            .map(ApplicationValue::U64)
            .or_else(|| value.as_i64().map(ApplicationValue::I64))
            .ok_or_else(McpBackendError::invalid_input),
        serde_json::Value::String(value) => Ok(ApplicationValue::String(value)),
        serde_json::Value::Array(values) => {
            let is_vector = schema.is_some_and(json_schema_is_vector)
                || (!values.is_empty()
                    && values.iter().all(serde_json::Value::is_number)
                    && values
                        .iter()
                        .any(|item| item.as_u64().is_none() && item.as_i64().is_none()));
            if is_vector {
                let components = values
                    .into_iter()
                    .map(|item| {
                        let raw = item.as_f64().ok_or_else(McpBackendError::invalid_input)?;
                        let component = raw as f32;
                        component
                            .is_finite()
                            .then_some(component)
                            .ok_or_else(McpBackendError::invalid_input)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                return riffdb_client_rust::CanonicalVector::new(components)
                    .map(ApplicationValue::Vector)
                    .map_err(|_| McpBackendError::invalid_input());
            }
            let item_schema = schema
                .map(unwrap_optional_json_schema)
                .and_then(|s| s.get("items"));
            values
                .into_iter()
                .map(|item| application_query_value(item, item_schema))
                .collect::<Result<Vec<_>, _>>()
                .map(ApplicationValue::List)
        }
        serde_json::Value::Object(values) => {
            let props = schema
                .map(unwrap_optional_json_schema)
                .and_then(|s| s.get("properties"))
                .and_then(serde_json::Value::as_object);
            values
                .into_iter()
                .map(|(name, value)| {
                    let field_schema = props.and_then(|p| p.get(&name));
                    Ok((name, application_query_value(value, field_schema)?))
                })
                .collect::<Result<BTreeMap<_, _>, McpBackendError>>()
                .map(ApplicationValue::Record)
        }
    }
}

fn named_query_result_payload(
    result: riffdb_client_rust::NamedQueryResult,
) -> Result<serde_json::Value, McpBackendError> {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "outcome".to_owned(),
        serde_json::Value::String(result.outcome),
    );
    for (name, field) in result.fields {
        let value = match field.cardinality {
            riffdb_client_rust::ApplicationCardinality::One => {
                let [record] = <[_; 1]>::try_from(field.records)
                    .map_err(|_| McpBackendError::InvalidResponse)?;
                application_record_payload(record)?
            }
            riffdb_client_rust::ApplicationCardinality::Maybe => match field.records.as_slice() {
                [] => serde_json::Value::Null,
                [_] => application_record_payload(
                    field
                        .records
                        .into_iter()
                        .next()
                        .ok_or(McpBackendError::InvalidResponse)?,
                )?,
                _ => return Err(McpBackendError::InvalidResponse),
            },
            riffdb_client_rust::ApplicationCardinality::Many => serde_json::Value::Array(
                field
                    .records
                    .into_iter()
                    .map(application_record_payload)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        };
        if payload.insert(name, value).is_some() {
            return Err(McpBackendError::InvalidResponse);
        }
    }
    Ok(serde_json::Value::Object(payload))
}

fn application_record_payload(
    record: riffdb_client_rust::ApplicationRecord,
) -> Result<serde_json::Value, McpBackendError> {
    record
        .fields
        .into_iter()
        .map(|(name, value)| Ok((name, application_result_value(value)?)))
        .collect::<Result<serde_json::Map<_, _>, McpBackendError>>()
        .map(serde_json::Value::Object)
}

fn application_result_value(value: ApplicationValue) -> Result<serde_json::Value, McpBackendError> {
    match value {
        ApplicationValue::Null => Ok(serde_json::Value::Null),
        ApplicationValue::Bool(value) => Ok(serde_json::Value::Bool(value)),
        ApplicationValue::I64(value) => Ok(serde_json::Value::Number(value.into())),
        ApplicationValue::U64(value) => Ok(serde_json::Value::Number(value.into())),
        ApplicationValue::String(value) | ApplicationValue::Enum(value) => {
            Ok(serde_json::Value::String(value))
        }
        ApplicationValue::EnumIdentity { name, .. } => Ok(serde_json::Value::String(name)),
        ApplicationValue::Uuid(value) => Ok(serde_json::Value::String(value.into_string())),
        ApplicationValue::Bytes(value) => Ok(serde_json::Value::String(base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            value,
        ))),
        ApplicationValue::Date(value) => Ok(serde_json::Value::String(value.to_string())),
        ApplicationValue::Timestamp { seconds, nanos } => {
            Ok(serde_json::Value::String(format!("{seconds}.{nanos:09}")))
        }
        ApplicationValue::Decimal {
            coefficient_twos_complement,
            scale,
            precision: _,
        } => {
            let coefficient = crate::response::decode_minimal_i128(&coefficient_twos_complement)
                .map_err(|_| McpBackendError::InvalidResponse)?;
            Ok(serde_json::Value::String(format!("{coefficient}e-{scale}")))
        }
        ApplicationValue::Money { currency, amount } => {
            let rendered = application_result_value(*amount)?;
            let rendered = rendered.as_str().ok_or(McpBackendError::InvalidResponse)?;
            Ok(serde_json::Value::String(format!("{currency}:{rendered}")))
        }
        ApplicationValue::Vector(value) => value
            .components()
            .iter()
            .map(|component| {
                serde_json::Number::from_f64(f64::from(*component))
                    .map(serde_json::Value::Number)
                    .ok_or(McpBackendError::InvalidResponse)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(serde_json::Value::Array),
        ApplicationValue::List(values) => values
            .into_iter()
            .map(application_result_value)
            .collect::<Result<Vec<_>, _>>()
            .map(serde_json::Value::Array),
        ApplicationValue::Record(values) => values
            .into_iter()
            .map(|(name, value)| Ok((name, application_result_value(value)?)))
            .collect::<Result<serde_json::Map<_, _>, McpBackendError>>()
            .map(serde_json::Value::Object),
    }
}

fn dynamic_query_from_public(
    tool: v1::NamedQueryToolDescriptor,
) -> Result<McpDynamicToolDefinition, McpBackendError> {
    let module_hash: [u8; 32] = tool
        .query_module_hash
        .as_slice()
        .try_into()
        .map_err(|_| McpBackendError::InvalidResponse)?;
    if tool.contract_version == 0
        || tool.query_module_version == 0
        || tool.source_query.is_empty()
        || tool.query_module_name.is_empty()
    {
        return Err(McpBackendError::InvalidResponse);
    }
    let hash = lower_hex(&module_hash);
    let input_profile = tool
        .input_schema
        .as_ref()
        .and_then(|schema| serde_json::from_str::<serde_json::Value>(&schema.canonical_json).ok())
        .and_then(|schema| schema.get("x-riffdb-continuationParameter").cloned());
    let result_profile = tool
        .result_schema
        .as_ref()
        .and_then(|schema| serde_json::from_str::<serde_json::Value>(&schema.canonical_json).ok())
        .and_then(|schema| schema.get("x-riffdb-resultProfile").cloned());
    let paginated = match (input_profile, result_profile) {
        (None, None) => false,
        (Some(_), Some(_)) => true,
        _ => return Err(McpBackendError::InvalidResponse),
    };
    let version = if paginated { "v2" } else { "v1" };
    let input = dynamic_query_schema(
        tool.input_schema,
        format!(
            "riffdb.named-query/{hash}/{}/input/{version}",
            tool.source_query
        ),
    )?;
    let result = dynamic_query_schema(
        tool.result_schema,
        format!(
            "riffdb.named-query/{hash}/{}/result/{version}",
            tool.source_query
        ),
    )?;
    McpDynamicToolDefinition::from_discovered_query(tool.tool_name, input, result)
        .map_err(|_| McpBackendError::InvalidResponse)
}

fn resolved_dynamic_query_from_public(
    tool: v1::NamedQueryToolDescriptor,
) -> Result<ResolvedDynamicTool, McpBackendError> {
    let source_query = tool.source_query.clone();
    let contract_lineage = tool.contract_lineage.clone();
    let contract_version = tool.contract_version;
    let module_hash = tool
        .query_module_hash
        .as_slice()
        .try_into()
        .map_err(|_| McpBackendError::InvalidResponse)?;
    let definition = dynamic_query_from_public(tool)?;
    Ok(ResolvedDynamicTool::NamedQuery {
        definition,
        source_query,
        contract_lineage,
        contract_version,
        module_hash,
    })
}

#[derive(Clone, Copy)]
enum GeneratedCommandSchemaKind {
    Input,
    Outcome,
}

fn generated_command_schema(
    schema: Option<v1::GeneratedSchemaArtifact>,
    command_id: u32,
    kind: GeneratedCommandSchemaKind,
) -> Result<SchemaDocument, McpBackendError> {
    let schema = schema.ok_or(McpBackendError::InvalidResponse)?;
    if schema.dialect != "https://json-schema.org/draft/2020-12/schema" {
        return Err(McpBackendError::InvalidResponse);
    }
    let key = schema
        .key
        .and_then(|key| key.artifact)
        .ok_or(McpBackendError::InvalidResponse)?;
    let (generated_kind, matches) = match (kind, key) {
        (
            GeneratedCommandSchemaKind::Input,
            v1::schema_artifact_key::Artifact::CommandInputId(id),
        ) => (McpGeneratedSchemaKind::CommandInput, id == command_id),
        (
            GeneratedCommandSchemaKind::Outcome,
            v1::schema_artifact_key::Artifact::CommandOutcomeUnionId(id),
        ) => (
            McpGeneratedSchemaKind::CommandOutcomeUnion,
            id == command_id,
        ),
        _ => return Err(McpBackendError::InvalidResponse),
    };
    if !matches {
        return Err(McpBackendError::InvalidResponse);
    }
    SchemaDocument::from_public_generated(
        generated_kind,
        command_id,
        &schema.schema_hash,
        schema.canonical_json,
    )
    .map_err(|_| McpBackendError::InvalidResponse)
}

fn resource_page_from_public(
    response: v1::DiscoverResourcesResponse,
    surface: McpResourceDiscoverySurface,
) -> Result<McpResourcePage, McpBackendError> {
    let page = match response.result {
        Some(v1::discover_resources_response::Result::Page(page)) => page,
        Some(
            v1::discover_resources_response::Result::CatalogUnchanged(_)
            | v1::discover_resources_response::Result::CompactPage(_),
        )
        | None => return Err(McpBackendError::InvalidResponse),
    };
    validate_public_fence(
        page.observed_fence
            .as_ref()
            .ok_or(McpBackendError::InvalidResponse)?,
    )?;
    let items = page
        .items
        .into_iter()
        .map(resource_descriptor_from_public)
        .collect::<Result<Vec<_>, _>>()?;
    let cursor = optional_public_cursor(page.next_cursor)?;
    McpResourcePage::new(surface, items, cursor).map_err(|_| McpBackendError::InvalidResponse)
}

fn resource_descriptor_from_public(
    descriptor: v1::ResourceDescriptor,
) -> Result<McpResourceDescriptor, McpBackendError> {
    use v1::resource_descriptor::Resource;

    let (branch, uri) = match descriptor
        .resource
        .ok_or(McpBackendError::InvalidResponse)?
    {
        Resource::ActiveContract(_) => (
            "active_contract",
            format_active_contract_locator().to_owned(),
        ),
        Resource::ContractVersion(resource) => (
            "contract_version",
            format_contract_version_locator_from_public(
                &resource.contract_lineage,
                resource.contract_version,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::EntitySchema(resource) => (
            "entity_schema",
            format_entity_schema_locator_from_public(
                &resource.contract_lineage,
                resource.entity_type_id,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::CommandPlan(resource) => (
            {
                validate_command_resource_identity(&resource)?;
                "command_plan"
            },
            format_command_plan_locator_from_public(
                &resource.contract_lineage,
                resource.command_id,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::CommandDocumentation(resource) => (
            {
                validate_command_resource_identity(&resource)?;
                "command_documentation"
            },
            format_command_documentation_locator_from_public(
                &resource.contract_lineage,
                resource.command_id,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::CommandOutcome(resource) => (
            "command_outcome",
            format_outcome_template_locator_from_public(
                &resource.contract_lineage,
                resource.command_id,
                &resource.tool_name,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::Commit(resource) => {
            match resource.target.ok_or(McpBackendError::InvalidResponse)? {
                v1::commit_resource::Target::ClassTemplate(_) => (
                    "commit.class_template",
                    format_commit_template_locator().to_owned(),
                ),
                v1::commit_resource::Target::CommitSequence(sequence) => (
                    "commit.commit_sequence",
                    format_commit_locator_from_public(sequence)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                ),
            }
        }
        Resource::Provenance(resource) => {
            match resource.target.ok_or(McpBackendError::InvalidResponse)? {
                v1::provenance_resource::Target::ClassTemplate(_) => (
                    "provenance.class_template",
                    format_provenance_template_locator().to_owned(),
                ),
                v1::provenance_resource::Target::ProvenanceId(id) => (
                    "provenance.provenance_id",
                    format_provenance_locator_from_public(&id)
                        .map_err(|_| McpBackendError::InvalidResponse)?,
                ),
            }
        }
        Resource::ProjectionStatus(resource) => (
            "projection_status",
            format_projection_status_locator_from_public(
                &resource.contract_lineage,
                resource.projection_id,
            )
            .map_err(|_| McpBackendError::InvalidResponse)?,
        ),
        Resource::ServerHealth(_) => ("server_health", format_server_health_locator().to_owned()),
        Resource::ReactiveWakeup(_) => (
            "reactive_wakeup",
            format_reactive_wakeup_locator().to_owned(),
        ),
    };
    McpResourceDescriptor::new(branch, uri).map_err(|_| McpBackendError::InvalidResponse)
}

pub(crate) fn optional_public_cursor(
    cursor: Option<Vec<u8>>,
) -> Result<Option<[u8; 16]>, McpBackendError> {
    cursor
        .map(|cursor| {
            cursor
                .try_into()
                .map_err(|_| McpBackendError::InvalidResponse)
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use riffdb_api_mcp::McpObserverPhysicalCallBudget;

    use super::*;

    fn operation_identity(schema: &SchemaDocument) -> v1::OperationSchemaIdentity {
        v1::OperationSchemaIdentity {
            schema_id: schema.schema_id().to_owned(),
            schema_hash: schema.schema_hash_bytes().to_vec(),
        }
    }

    fn operation_artifact(schema: &SchemaDocument) -> v1::OperationSchemaArtifact {
        v1::OperationSchemaArtifact {
            schema_id: schema.schema_id().to_owned(),
            dialect: "https://json-schema.org/draft/2020-12/schema".to_owned(),
            schema_hash: schema.schema_hash_bytes().to_vec(),
            canonical_json: schema.canonical_json().to_owned(),
        }
    }

    fn accepted_fence() -> v1::DiscoveryCatalogFence {
        let registry = fixed_tool_registry().expect("accepted registry");
        let schemas = registry.operation_schemas();
        v1::DiscoveryCatalogFence {
            server_generation: vec![7; 16],
            operation_schemas: Some(v1::OperationSchemaCatalogIdentity {
                command_operation_envelope: Some(operation_identity(&schemas[0])),
                command_get_outcome_result: Some(operation_identity(&schemas[1])),
            }),
            state: Some(v1::discovery_catalog_fence::State::NoActiveContract(
                v1::Unit {},
            )),
            history_incarnation: 1,
        }
    }

    #[test]
    fn public_operation_catalog_must_equal_the_common_sources() {
        let registry = fixed_tool_registry().expect("accepted registry");
        let schemas = registry.operation_schemas();
        let mut catalog = v1::OperationSchemaCatalog {
            command_operation_envelope: Some(operation_artifact(&schemas[0])),
            command_get_outcome_result: Some(operation_artifact(&schemas[1])),
        };
        assert!(validate_operation_catalog(&catalog).is_ok());

        catalog
            .command_operation_envelope
            .as_mut()
            .expect("artifact")
            .schema_id
            .push_str("-different");
        assert!(validate_operation_catalog(&catalog).is_err());
    }

    #[test]
    fn public_fence_requires_generation_and_exact_operation_identities() {
        let mut fence = accepted_fence();
        assert!(validate_public_fence(&fence).is_ok());

        fence.server_generation.pop();
        assert!(validate_public_fence(&fence).is_err());

        let mut fence = accepted_fence();
        fence
            .operation_schemas
            .as_mut()
            .and_then(|catalog| catalog.command_get_outcome_result.as_mut())
            .expect("identity")
            .schema_hash[0] ^= 0xff;
        assert!(validate_public_fence(&fence).is_err());
    }

    #[test]
    fn command_resource_descriptors_require_self_contained_resolution_facts() {
        let descriptor = v1::ResourceDescriptor {
            resource: Some(v1::resource_descriptor::Resource::CommandPlan(
                v1::CommandResource {
                    contract_lineage: "LegalSpend".to_owned(),
                    command_id: 2,
                    contract_version: 0,
                    source_command: "AllocateBudget".to_owned(),
                },
            )),
        };
        assert!(resource_descriptor_from_public(descriptor).is_err());
    }

    #[test]
    fn deployed_named_query_descriptor_becomes_a_read_only_dynamic_tool() {
        let input = concat!(
            "{\"$schema\":\"https://json-schema.org/draft/2020-12/schema\",",
            "\"additionalProperties\":false,\"properties\":{},\"required\":[],\"type\":\"object\"}"
        );
        let result = concat!(
            "{\"$schema\":\"https://json-schema.org/draft/2020-12/schema\",",
            "\"oneOf\":[{\"additionalProperties\":false,\"properties\":{",
            "\"outcome\":{\"const\":\"Found\",\"type\":\"string\"}},",
            "\"required\":[\"outcome\"],\"type\":\"object\"}],\"type\":\"object\"}"
        );
        let schema = |source: &str| v1::NamedQueryToolSchemaArtifact {
            schema_hash: riffdb_types::hash_schema(source.as_bytes())
                .as_bytes()
                .to_vec(),
            canonical_json: source.to_owned(),
        };
        let descriptor = v1::NamedQueryToolDescriptor {
            tool_name: "ticket_desk_ticket_page".to_owned(),
            source_query: "TicketPage".to_owned(),
            contract_lineage: "TicketDesk".to_owned(),
            contract_version: 7,
            query_module_name: "TicketDesk".to_owned(),
            query_module_version: 2,
            query_module_hash: vec![0x71; 32],
            input_schema: Some(schema(input)),
            result_schema: Some(schema(result)),
        };

        let definition = dynamic_query_from_public(descriptor.clone()).expect("query tool");
        assert_eq!(definition.name(), "ticket_desk_ticket_page");
        assert_eq!(definition.input_schema().canonical_json(), input);
        assert_eq!(definition.result_schema().canonical_json(), result);

        let resolved = resolved_dynamic_query_from_public(descriptor).expect("resolved query");
        assert!(matches!(
            resolved,
            ResolvedDynamicTool::NamedQuery {
                source_query,
                contract_version: 7,
                module_hash,
                ..
            } if source_query == "TicketPage" && module_hash == [0x71; 32]
        ));
    }

    #[test]
    fn lost_public_transport_authentication_remains_distinct() {
        assert!(matches!(
            map_client_error(ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated)),
            McpBackendError::AuthenticationLost
        ));
        assert!(matches!(
            map_client_error(ClientError::DetailsFree(DetailsFreeStatus::Cancelled)),
            McpBackendError::Cancelled
        ));
        assert!(client_result_proves_authentication(&Ok::<_, ClientError>(
            ()
        )));
        assert!(client_result_proves_authentication(&Err::<(), _>(
            ClientError::Public(riffdb_client_rust::PublicError::authorization_denied())
        )));
        assert!(!client_result_proves_authentication(&Err::<(), _>(
            ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated)
        )));
        assert!(matches!(
            hide_dynamic_resolution_error(McpBackendError::AuthenticationLost),
            McpBackendError::AuthenticationLost
        ));
        assert!(matches!(
            hide_dynamic_resolution_error(McpBackendError::Public(
                riffdb_client_rust::PublicError::authorization_denied()
            )),
            McpBackendError::TargetUnavailable
        ));
        for failure in [
            riffdb_client_rust::TlsClientFailure::TrustRootUnavailable,
            riffdb_client_rust::TlsClientFailure::TrustRootPermissions,
            riffdb_client_rust::TlsClientFailure::InvalidConfiguration,
            riffdb_client_rust::TlsClientFailure::ConnectionOrPeerVerification,
        ] {
            assert!(matches!(
                map_client_error(ClientError::Tls(failure)),
                McpBackendError::InvalidResponse
            ));
        }
    }

    #[test]
    fn observer_invocation_enforces_five_calls_while_client_work_is_unmetered() {
        let budget = Arc::new(McpObserverPhysicalCallBudget::new());
        let observer = PublicGrpcInvocation {
            request_id: [1; 16],
            cancellation: None,
            observer_physical_calls: Some(budget.subscribed_resource()),
        };
        for _ in 0..5 {
            observer
                .charge_observer_physical_call()
                .expect("subscribed call within bound");
        }
        assert!(matches!(
            observer.charge_observer_physical_call(),
            Err(McpBackendError::Cancelled)
        ));
        assert_eq!(budget.calls(), 5);

        let client = PublicGrpcInvocation {
            request_id: [2; 16],
            cancellation: None,
            observer_physical_calls: None,
        };
        for _ in 0..6 {
            client
                .charge_observer_physical_call()
                .expect("client work is outside watcher meter");
        }
        assert_eq!(budget.calls(), 5);
    }

    // req: REC-002, STO-001, DX-014
    #[test]
    fn client_and_mcp_track_observed_history_incarnation_across_commit_and_event_reads() {
        let tracker = SessionHistoryIncarnationTracker::with_initial(None);
        assert_eq!(tracker.get(), None);
        tracker.record(Some(0));
        assert_eq!(tracker.get(), None);
        tracker.record(Some(6));
        assert_eq!(tracker.get(), Some(6));
        tracker.record(None);
        assert_eq!(tracker.get(), Some(6));
        tracker.record(Some(8));
        assert_eq!(tracker.get(), Some(8));
        tracker.record(Some(6));
        assert_eq!(tracker.get(), Some(8));
    }

    // req: MCP-010, QRY-001
    #[test]
    fn dynamic_query_vector_parameters_accept_float_and_integer_arrays() {
        let prop_schema = serde_json::json!({
            "type": "array",
            "items": {"type": "number"},
            "minItems": 3,
            "maxItems": 3
        });
        for (raw, expected) in [
            (serde_json::json!([0.25, -0.5, 1.0]), [0.25_f32, -0.5, 1.0]),
            (serde_json::json!([1, 0, -1]), [1.0_f32, 0.0, -1.0]),
        ] {
            let ApplicationValue::Vector(vector) =
                application_query_value(raw.clone(), Some(&prop_schema))
                    .expect("query vector parameter")
            else {
                panic!("expected ApplicationValue::Vector for {raw}");
            };
            assert_eq!(vector.components(), &expected);
        }
        let ApplicationValue::Vector(float_vec) =
            application_value(serde_json::json!([0.25, -0.5, 1.0]))
                .expect("untyped float array decodes as vector")
        else {
            panic!("expected ApplicationValue::Vector");
        };
        assert_eq!(float_vec.components(), &[0.25_f32, -0.5, 1.0]);
    }
}
