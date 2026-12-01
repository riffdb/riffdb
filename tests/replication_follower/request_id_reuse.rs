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
