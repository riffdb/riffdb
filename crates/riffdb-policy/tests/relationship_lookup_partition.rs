#![forbid(unsafe_code)]
// req: RAP-002, RAP-011

//! Public-boundary regression: a relationship row policy probes the partition
//! storage derives for the related rows, whatever the width of the aggregate
//! root's key.
//!
//! In `document-grant.riff` the `Documents` aggregate is keyed by
//! `(organization_id, document_id)` and partitioned by `organization_id`. The
//! partition of every `DocumentGrant` row is therefore the single
//! `organization_id` component. The lookup once encoded the whole root key as
//! the partition, which failed, so the policy denied a principal holding the
//! grant row.

use std::num::NonZeroU16;

use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::{ContractBundle, RowPolicyOperationV1};
use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizationClock, AuthorizationClockError,
    CommandExecutionClass, CommandPolicyView, CurrentAuthorizer, Decision,
    NoopAuthorizationTelemetry, OperationRequest, UntrustedInvocationClaims,
    resolve_command_row_authorities,
};
use riffdb_testkit::authorization::{
    AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
};
use riffdb_types::{
    ActorId, ActorKind, ApplicationRoleHash, Audience, CanonicalRecord, CanonicalValue,
    CapabilityGrantV1, CapabilityPermissionV1, CapabilityPermissionsV1, CapabilityPrincipalFactsV1,
    CapabilityRowPolicyBindingV1, CapabilityRowPolicyGrantV1, CapabilityRowPolicyOperationV1,
    DatabaseId, Environment, PartitionKeyBuilder, PartitionScopeV1, RowPolicyName, TenantScope,
    Timestamp,
};

/// `fixtures/compiler/row-policy/valid/document-grant.riff` with one command
/// that reads the protected row.
const SOURCE: &str = r#"
contract RelationshipPolicy version 1 {
  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field published: bool
  }

  entity DocumentGrant {
    key (organization_id: uuid, document_id: uuid, subject_id: uuid)
    index by_document_subject (organization_id, document_id, subject_id)
  }

  aggregate Documents {
    root Document
    child DocumentGrant
    partition_by organization_id
    conflict_key (organization_id, document_id)
  }

  row policy DocumentAccess on Document {
    allow read when published == true
      || exists DocumentGrant.by_document_subject(
        organization_id,
        document_id,
        principal.id,
      )
  }

  command PeekDocument {
    input organization_id: uuid
    input document_id: uuid
    read Document(organization_id, document_id) as doc else Missing {}
    return Peeked { published: doc.published }
  }
}
"#;
const PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000202";
const ORGANIZATION: [u8; 16] = [0x01; 16];

struct FixedClock(Timestamp);

impl AuthorizationClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
        Ok(self.0)
    }
}

fn timestamp(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).expect("timestamp")
}

fn database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1, [0x11; 10]).expect("database UUIDv7")
}

fn environment() -> Environment {
    Environment::new("relationship-lookup-test").expect("environment")
}

fn document_row(bundle: &ContractBundle) -> CanonicalRecord {
    let entity = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Document")
        .expect("Document entity");
    CanonicalRecord::new(
        entity
            .record()
            .fields()
            .iter()
            .map(|field| {
                let value = match field.name() {
                    "organization_id" => CanonicalValue::Uuid(ORGANIZATION),
                    "document_id" => CanonicalValue::Uuid([0x02; 16]),
                    "published" => CanonicalValue::Bool(false),
                    _ => panic!("unexpected Document field"),
                };
                (field.id(), value)
            })
            .collect(),
    )
    .expect("Document row")
}

// req: RAP-002, RAP-011
#[test]
fn a_relationship_probe_targets_the_partition_storage_derives_for_a_composite_root_key() {
    let bundle = compile_contract_source(SOURCE).expect("document-grant contract compiles");
    let schema = bundle.schema();
    let document = schema
        .entities()
        .iter()
        .find(|entity| entity.name() == "Document")
        .expect("Document entity");
    let grant_entity = schema
        .entities()
        .iter()
        .find(|entity| entity.name() == "DocumentGrant")
        .expect("DocumentGrant entity");
    assert!(
        document.primary_key_fields().len() > 1,
        "the regression needs a root key wider than its partition"
    );
    let aggregate = schema
        .aggregate_for_entity(grant_entity.id())
        .expect("DocumentGrant aggregate");

    let command_id = bundle
        .commands()
        .iter()
        .find(|plan| plan.name() == "PeekDocument")
        .expect("PeekDocument command")
        .command_id();
    let role = ApplicationRoleHash::from_bytes([0x63; 32]);
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(vec![
            CapabilityPermissionV1::InvokeCommand(bundle.lineage().clone(), command_id),
            CapabilityPermissionV1::ApplicationRoleIdentity(role),
        ])
        .expect("permissions"),
        Vec::new(),
        NonZeroU16::new(16).expect("row bound"),
        Vec::new(),
    )
    .expect("base grant")
    .with_row_policy(
        CapabilityRowPolicyGrantV1::new(
            role,
            CapabilityPrincipalFactsV1::empty(),
            vec![
                CapabilityRowPolicyBindingV1::new(
                    bundle.lineage().clone(),
                    RowPolicyName::new("DocumentAccess").expect("policy name"),
                    document.id(),
                    vec![CapabilityRowPolicyOperationV1::Read],
                )
                .expect("row policy binding"),
            ],
        )
        .expect("row policy grant"),
    )
    .expect("row policy capability grant");
    let fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
        database_id(),
        environment(),
        ActorId::new(PRINCIPAL).expect("principal"),
        ActorKind::Human,
        Audience::new("riffdb-relationship-lookup").expect("audience"),
        AuthorizationFixtureTimes::new(timestamp(100), timestamp(300), timestamp(150)),
        grant,
    ))
    .expect("authorization fixture");
    let mut partition = PartitionKeyBuilder::new(aggregate.id());
    partition
        .push_uuid(&ORGANIZATION)
        .expect("partition component");
    let partition = partition.finish().expect("partition");
    let command = bundle
        .commands()
        .iter()
        .find(|plan| plan.name() == "PeekDocument")
        .expect("PeekDocument command");
    let resolver = fixture.current_capability_resolver();
    let decision = CurrentAuthorizer::new(
        &resolver,
        &FixedClock(timestamp(200)),
        &NoopAuthorizationTelemetry,
        database_id(),
        environment(),
    )
    .authorize(
        fixture.authenticated_principal(),
        OperationRequest::execute_command(
            bundle.lineage().clone(),
            command.contract_version(),
            command.command_id(),
            CommandExecutionClass::ReadOnly,
            partition.clone(),
        ),
    )
    .expect("authorize");
    let Decision::Allow(proof) = decision else {
        panic!("the grant allows the command");
    };
    let authorization = proof
        .into_command_execution(
            UntrustedInvocationClaims::new(None, None, None, None, None),
            AgentSessionAdmissionPolicy::Discard,
        )
        .expect("command execution");
    let (authorities, token) =
        resolve_command_row_authorities(&authorization, &bundle).expect("row policy authorities");
    let view = CommandPolicyView::new(authorities, token);
    let context = view
        .protected_context()
        .expect("a V4 grant resolves a protected command view");

    let row = document_row(&bundle);
    let lookups = context
        .relationship_lookups(document.id(), RowPolicyOperationV1::Read, Some(&row), None)
        .expect("the relationship probe resolves for a composite root key");
    assert_eq!(
        lookups.len(),
        1,
        "DocumentAccess has one relationship probe"
    );
    assert_eq!(lookups[0].target_entity(), grant_entity.id());
    assert_eq!(
        lookups[0].partition(),
        &partition,
        "the probe must read the partition every DocumentGrant row is stored under"
    );
}
