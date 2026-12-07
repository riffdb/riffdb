//! Shared helpers of the ADR-0418 daemon tests: the streamable budget
//! contract, per-client budgets and allocations, the durable consumer over
//! one budget's partition, and the outbox native stage census.

use std::net::SocketAddr;

use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{BearerCredential, CallMetadata, generate_capability_id};
use riffdb_proto::v1;

use super::support::*;

/// The budget contract with a compiler-proved event partition, and the
/// reactive stream over it the durable consumer pulls.
pub(crate) const STREAMABLE_BUDGET_CONTRACT: &str =
    include_str!("../grpc/fixtures/budget_streamable.riff");
pub(crate) const BUDGET_STREAM_MODULE: &str =
    include_str!("../grpc/fixtures/budget_allocations.riffr");
pub(crate) const BUDGET_STREAM_OPERATION: &str = "BudgetAllocations";
pub(crate) const CONSUMER_NAME: &str = "journaled-transition-consumer";

/// Budget organizations of this test, distinct from the shared harness's.
pub(crate) const ORGANIZATION_PREFIX: u8 = 0x6d;
/// Every outbox native census stage. They time only a direct commit (the
/// drain stages were deleted with the drain, `ADR-0418` decision 9), so none
/// may run for a Standard outbox transition.
pub(crate) const DRAIN_STAGES: [&str; 4] =
    ["gate_wait", "engine_open", "begin_held", "commit_finish"];

pub(crate) fn organization(client: u64) -> [u8; 16] {
    let mut organization_id = [ORGANIZATION_PREFIX; 16];
    organization_id[..8].copy_from_slice(&client.to_be_bytes());
    organization_id
}

pub(crate) fn budget_for(client: u64) -> CreateBudget {
    CreateBudget {
        idempotency_key: format!("journaled-budget-{client}"),
        organization_id: organization(client),
        fiscal_year: 2027,
        approved_amount: Amount::from_minor_units(1_000_000_000)
            .expect("the approval fits the generated decimal"),
    }
}

pub(crate) fn matter(client: u64, ordinal: u64) -> [u8; 16] {
    let mut matter_id = [0x4e_u8; 16];
    matter_id[..8].copy_from_slice(&client.to_be_bytes());
    matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
    matter_id
}

pub(crate) fn allocation_for(client: u64, ordinal: u64) -> AllocateBudget {
    AllocateBudget {
        idempotency_key: format!("journaled-allocation-{client}-{ordinal}"),
        organization_id: organization(client),
        fiscal_year: 2027,
        matter_id: matter(client, ordinal),
        amount: Amount::from_minor_units(1).expect("one cent fits the generated decimal"),
    }
}

pub(crate) fn consumer_selection(module_hash: &[u8], client: u64) -> v1::EventConsumerSelection {
    v1::EventConsumerSelection {
        reactive_module_hash: module_hash.to_vec(),
        operation_name: BUDGET_STREAM_OPERATION.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "organization_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(organization(client).to_vec())),
            }),
        }],
        consumer_name: CONSUMER_NAME.to_owned(),
    }
}

/// Publishes the budget stream module and mints a capability that may
/// consume it.
pub(crate) async fn consumer_metadata(
    database: &Database,
    address: SocketAddr,
) -> TestResult<(Vec<u8>, CallMetadata)> {
    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    let (lineage, version, bundle_hash) = database
        .active_contract
        .clone()
        .ok_or_else(|| failure("no active contract"))?;
    let publication = rpc(
        "stream module publication",
        client.deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage,
                    version,
                    bundle_hash,
                }),
                source: BUDGET_STREAM_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: request_id()?,
            },
            &root,
        ),
    )
    .await?;
    let module_hash = publication
        .module
        .ok_or_else(|| failure("the stream module was not published"))?
        .module_hash;
    use v1::capability_permission::Permission;
    let created = rpc(
        "consumer capability",
        client.create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.into_bytes().to_vec(),
                principal_id: "journaled-transition-consumer".to_owned(),
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![
                        v1::CapabilityPermission {
                            permission: Some(Permission::ReadHealth(v1::Unit {})),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ConsumeEventStream(
                                v1::ReactiveOperationPermission {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    reactive_module_hash: module_hash.clone(),
                                    operation_name: BUDGET_STREAM_OPERATION.to_owned(),
                                },
                            )),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::SeekEventStreamConsumer(
                                v1::ReactiveOperationPermission {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    reactive_module_hash: module_hash.clone(),
                                    operation_name: BUDGET_STREAM_OPERATION.to_owned(),
                                },
                            )),
                        },
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: CONTRACT_LINEAGE.to_owned(),
                        entity_type_id: 1,
                        field_ids: vec![1, 2, 3, 4, 5],
                        secret_field_ids: Vec::new(),
                    }],
                    max_scan_rows: 100,
                    approval_required: Vec::new(),
                    row_policy: None,
                    export: None,
                    reimport: None,
                    vector_inspection: None,
                }),
                rotates_capability_id: None,
            },
            &root,
        ),
    )
    .await?;
    let Some(v1::create_capability_response::Result::Normal(result)) = created.result else {
        return Err(failure(
            "the consumer capability used the wrong result family",
        ));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(failure("the consumer capability was not created"));
    };
    Ok((
        module_hash,
        CallMetadata::authenticated(BearerCredential::new(&created.token)?),
    ))
}

/// The last outbox native stage census line the daemon emitted, as
/// `label -> count`.
pub(crate) fn native_stage_counts(
    lines: &[String],
) -> TestResult<std::collections::BTreeMap<String, u64>> {
    let line = lines
        .iter()
        .rev()
        .find_map(|line| {
            line.find("riffdb-outbox-native-stages-v1")
                .map(|start| &line[start..])
        })
        .ok_or_else(|| failure("the daemon emitted no outbox native stage census"))?;
    let mut counts = std::collections::BTreeMap::new();
    for field in line.split('\t').skip(1) {
        let (label, values) = field
            .split_once('=')
            .ok_or_else(|| failure(format!("malformed census field {field}")))?;
        let count = values
            .split(',')
            .next()
            .and_then(|count| count.trim().parse::<u64>().ok())
            .ok_or_else(|| failure(format!("malformed census field {field}")))?;
        counts.insert(label.to_owned(), count);
    }
    Ok(counts)
}

/// Executes a generated command and returns the raw response, without
/// decoding the outcome against the generated contract: the streamable
/// contract numbers its outcome types apart from it.
pub(crate) async fn execute_raw(
    client: &mut riffdb_client_rust::RiffDbClient,
    command: &impl riffdb_client_rust::generated::GeneratedCommand,
    metadata: &CallMetadata,
) -> TestResult<v1::ExecuteCommandResponse> {
    let command = command
        .idempotent_command()
        .map_err(|error| failure(format!("command shape: {error:?}")))?;
    rpc(
        "command",
        client.execute_with_retry(&command, one_attempt(), metadata),
    )
    .await
}
