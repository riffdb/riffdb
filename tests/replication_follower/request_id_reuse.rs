//! A command that reuses a `request_id` already recorded by another request's
//! audit lifecycle is refused with the non-retryable `InvalidValue` validation
//! error (ADR-0374 decision 4), never the retryable `StorageUnavailable`, and
//! the primary keeps accepting writes.
// req: TXN-001, TXN-002

use super::columnar_reads::{authority, create_document, deploy};
use super::support::*;
use riffdb_client_rust::{CallMetadata, ClientError, RiffDbClient, v1};
use riffdb_errors::{
    PublicError, ValidationCode, ValidationIssue, ValidationIssues, ValidationPath,
};
use riffdb_types::RequestId;

/// The one refusal a reused audit `request_id` returns.
fn request_reuse_refusal() -> PublicError {
    PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        ValidationCode::InvalidValue,
        ValidationPath::root(),
    )))
}

/// A request id no other call of this test uses, distinct per `ordinal`.
fn fresh_request_id(ordinal: u8) -> Vec<u8> {
    RequestId::from_unix_milliseconds_and_random(2000, [ordinal; 10])
        .unwrap()
        .as_bytes()
        .to_vec()
}

async fn create(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    document: u8,
    request_id: Vec<u8>,
) -> Result<v1::ExecuteCommandResponse, ClientError> {
    let mut request = create_document(document, 0x11, "reuse", [1.0, 0.0, 0.0, 0.5]);
    request.request_id = request_id;
    client.execute(request, caller).await
}

fn assert_reuse_refused(label: &str, result: Result<v1::ExecuteCommandResponse, ClientError>) {
    match result {
        Err(ClientError::Public(error)) => assert_eq!(
            error,
            request_reuse_refusal(),
            "{label}: a reused request_id is the non-retryable InvalidValue refusal"
        ),
        other => panic!("{label}: a reused request_id was not refused as validation: {other:?}"),
    }
}

/// A command reusing the `request_id` of the bootstrap capability audit, or
/// of an earlier committed command, is refused as validation every time, and
/// a fresh request commits afterwards.
// req: TXN-001, TXN-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_reusing_an_audited_request_id_is_refused_as_validation() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (_lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;

    let committed = create(&mut client, &caller, 1, fresh_request_id(1))
        .await
        .unwrap();
    assert_eq!(committed.outcome_type, "Created");

    // `seed_primary` recorded the bootstrap capability audit under
    // `request_id(1)`. The command's own commit and its audit both conflict.
    for attempt in 0..2 {
        assert_reuse_refused(
            &format!("bootstrap audit request id, attempt {attempt}"),
            create(&mut client, &caller, 2, request_id(1)).await,
        );
    }
    // The earlier command's request id under a different command input.
    assert_reuse_refused(
        "committed command request id",
        create(&mut client, &caller, 3, fresh_request_id(1)).await,
    );

    let after = create(&mut client, &caller, 4, fresh_request_id(4))
        .await
        .unwrap();
    assert_eq!(after.outcome_type, "Created");
    assert!(after.commit_sequence > committed.commit_sequence);
    stop(&mut primary);
}

const CONTRACT: &str = include_str!("../../fixtures/vector-exit/documents.riff");

async fn deploy_contract(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    request_id: Vec<u8>,
) -> Result<v1::DeployContractResponse, ClientError> {
    client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id,
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
}

async fn create_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    capability: u8,
    request_id: Vec<u8>,
) -> Result<v1::CreateCapabilityResponse, ClientError> {
    client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(capability).as_bytes().to_vec(),
                principal_id: "request-id-reuse-reader".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(v1::capability_permission::Permission::ReadHealth(
                            v1::Unit {},
                        )),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
}

fn assert_capability_created(label: &str, response: v1::CreateCapabilityResponse) {
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("{label}: normal creation expected: {response:?}")
    };
    assert!(
        matches!(
            normal.result,
            Some(v1::normal_create_capability_result::Result::Created(_))
        ),
        "{label}: a fresh capability is created, so no earlier refusal wrote it: {normal:?}"
    );
}

async fn active_contract_present(client: &mut RiffDbClient, admin: &CallMetadata, id: u8) -> bool {
    let active = client
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: fresh_request_id(id),
            },
            admin,
        )
        .await
        .unwrap();
    match active.result {
        Some(v1::get_active_contract_response::Result::Present(_)) => true,
        Some(v1::get_active_contract_response::Result::Absent(_)) => false,
        None => panic!("active contract result missing"),
    }
}

/// Operations whose audit `Started` row is written immediately (a contract
/// deploy and a capability creation) refuse a `request_id` that another
/// request's audit lifecycle already recorded with the non-retryable
/// `InvalidValue` validation error (ADR-0374 decision 4, ADR-0391 decision 1),
/// never the retryable `StorageUnavailable`. Nothing is written, and a fresh
/// `request_id` then succeeds.
// req: TXN-001, TXN-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immediate_start_operations_refuse_a_reused_request_id_as_validation() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (_lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    // `seed_primary` recorded the bootstrap capability audit under
    // `request_id(1)`.
    for attempt in 0..2 {
        assert_reuse_refused_with(
            &format!("contract deploy reusing the bootstrap request id, attempt {attempt}"),
            deploy_contract(&mut client, &admin, request_id(1)).await,
        );
        assert_reuse_refused_with(
            &format!("capability creation reusing the bootstrap request id, attempt {attempt}"),
            create_capability(&mut client, &admin, 7, request_id(1)).await,
        );
    }
    assert!(
        !active_contract_present(&mut client, &admin, 10).await,
        "a refused deploy activates no contract"
    );

    // Fresh request ids succeed, and the refused capability was never written.
    let deployed = deploy_contract(&mut client, &admin, fresh_request_id(11))
        .await
        .unwrap();
    assert!(
        matches!(
            deployed.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "a fresh deploy activates: {deployed:?}"
    );
    assert!(active_contract_present(&mut client, &admin, 12).await);
    assert_capability_created(
        "fresh capability request id",
        create_capability(&mut client, &admin, 7, fresh_request_id(13))
            .await
            .unwrap(),
    );

    // Each completed request's id is refused by the other operation, and by
    // an exact repeat of its own non-replayable request.
    for (label, result) in [
        (
            "capability creation reusing the deploy request id",
            create_capability(&mut client, &admin, 8, fresh_request_id(11))
                .await
                .map(|_| ()),
        ),
        (
            "capability creation repeating its own request id",
            create_capability(&mut client, &admin, 7, fresh_request_id(13))
                .await
                .map(|_| ()),
        ),
        (
            "contract deploy reusing the capability request id",
            deploy_contract(&mut client, &admin, fresh_request_id(13))
                .await
                .map(|_| ()),
        ),
        (
            "contract deploy repeating its own request id",
            deploy_contract(&mut client, &admin, fresh_request_id(11))
                .await
                .map(|_| ()),
        ),
    ] {
        assert_reuse_refused_with(label, result);
    }
    assert_capability_created(
        "capability 8 after its refused request",
        create_capability(&mut client, &admin, 8, fresh_request_id(14))
            .await
            .unwrap(),
    );
    stop(&mut primary);
}

fn assert_reuse_refused_with<T: std::fmt::Debug>(label: &str, result: Result<T, ClientError>) {
    match result {
        Err(ClientError::Public(error)) => assert_eq!(
            error,
            request_reuse_refusal(),
            "{label}: a reused request_id is the non-retryable InvalidValue refusal"
        ),
        other => panic!("{label}: a reused request_id was not refused as validation: {other:?}"),
    }
}
