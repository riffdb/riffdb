//! Uncertainty recovery for the in-process request the Python binding sends.
//!
//! The Python runtime reaches the server only through
//! `parse_in_process_command` and `dispatch_command`, so these are its
//! recovery tests: the shared Rust client resolves an uncertain submission
//! by offering the exact submitted request to the server's input-bound
//! recovery call.

// req: DRV-001, DRV-012, PYD-002

use riffdb_client_rust::{
    ApplicationClientError, CallMetadata, ClientError, OutcomeUnknown, StableApplicationClient, v1,
};
use riffdb_driver_host::{ProtocolCoreError, dispatch_command, parse_in_process_command};

const PLAN_HASH: [u8; 32] = [0x5a; 32];

fn request() -> String {
    format!(
        r#"{{"contract_lineage":"TicketDesk","contract_version":1,"command_name":"CreateTicket","plan_hash":"{}","input":{{"request_key":{{"kind":"string","value":"py-uncertain-1"}},"title":{{"kind":"string","value":"Recovered"}}}},"maximum_submissions":1}}"#,
        "5a".repeat(32),
    )
}

/// A peer whose one submission ends in uncertainty and whose recovery call
/// is answered with `outcome`.
fn uncertain_peer(outcome: v1::GetOutcomeResponse) -> StableApplicationClient {
    uncertain_peer_answering(Ok(outcome))
}

fn uncertain_peer_answering(
    answer: Result<v1::GetOutcomeResponse, ClientError>,
) -> StableApplicationClient {
    StableApplicationClient::scripted_for_test(v1::GetActiveContractResponse::default())
        .push_scripted_command(Err(ClientError::OutcomeUnknown(OutcomeUnknown)))
        .push_scripted_outcome(answer)
}

async fn dispatch(
    peer: &StableApplicationClient,
    source: &str,
) -> Result<riffdb_client_rust::ApplicationCommandResult, ApplicationClientError> {
    let parsed = parse_in_process_command(source).expect("in-process command");
    dispatch_command(
        &mut peer.clone(),
        &CallMetadata::default(),
        parsed.command,
        parsed.attempts,
        Some((parsed.expected_contract_version, parsed.expected_plan_hash)),
    )
    .await
}

/// One recovery call, carrying the exact request that was submitted once.
fn assert_one_declared_lookup(peer: &StableApplicationClient) {
    let submitted = peer.scripted_command_inputs();
    assert_eq!(
        submitted.len(),
        1,
        "recovery must never resubmit the command"
    );
    let lookups = peer.scripted_outcome_lookups();
    assert_eq!(lookups.len(), 1);
    assert_eq!(lookups[0].command_name, "CreateTicket");
    assert_eq!(lookups[0].expected_contract_version, Some(1));
    assert_eq!(lookups[0].input, submitted[0]);
}

#[tokio::test]
async fn an_uncertain_in_process_command_returns_its_stored_outcome() {
    let peer = uncertain_peer(v1::GetOutcomeResponse {
        result: Some(v1::get_outcome_response::Result::Found(
            v1::ExecuteCommandResponse {
                status: v1::execute_command_response::CompletionStatus::Replayed as i32,
                commit_sequence: 9,
                contract_version: 1,
                plan_hash: PLAN_HASH.to_vec(),
                outcome_type: "Created".to_owned(),
                outcome: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: Vec::new(),
                    })),
                }),
                provenance_uri: "riffdb://provenance/019bf6aa-a640-7de6-89c9-8a7f70bbbd23"
                    .to_owned(),
                durability_mode: "sync".to_owned(),
                outcome_uri: None,
                history_incarnation: 2,
            },
        )),
    });

    let result = dispatch(&peer, &request())
        .await
        .expect("a stored outcome is the command's result");

    assert_eq!(result.outcome.as_deref(), Some("Created"));
    assert_eq!(result.commit_sequence, Some(9));
    assert!(result.replayed);
    assert_one_declared_lookup(&peer);
}

#[tokio::test]
async fn an_uncertain_in_process_command_without_a_stored_outcome_stays_unknown() {
    let peer = uncertain_peer(v1::GetOutcomeResponse {
        result: Some(v1::get_outcome_response::Result::NotFound(v1::Unit {})),
    });

    let error = dispatch(&peer, &request())
        .await
        .expect_err("no stored outcome leaves the outcome unknown");

    assert!(
        matches!(
            error,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "got: {error:?}"
    );
    assert_one_declared_lookup(&peer);
}

// The key holds an outcome for different input: the Python caller is told
// so and is never handed the other request's result.
#[tokio::test]
async fn an_uncertain_in_process_command_whose_key_holds_different_input_reports_key_reuse() {
    let peer = uncertain_peer_answering(Err(ClientError::Public(
        riffdb_client_rust::PublicError::idempotency_key_reuse(),
    )));

    let error = dispatch(&peer, &request())
        .await
        .expect_err("another request's outcome is never this command's result");

    assert!(
        matches!(
            &error,
            ApplicationClientError::Client(ClientError::Application(error))
                if error.code() == riffdb_client_rust::ApplicationErrorCode::IdempotencyKeyReuse
        ),
        "got: {error:?}"
    );
    assert_one_declared_lookup(&peer);
}

// Whether a command stores an outcome is the server's answer, never a
// property the request asserts: a command that declares no idempotency input
// is offered to recovery like any other, and the server finds nothing.
#[tokio::test]
async fn a_command_that_declares_no_idempotency_input_cannot_opt_out_of_recovery() {
    let peer = uncertain_peer(v1::GetOutcomeResponse {
        result: Some(v1::get_outcome_response::Result::NotFound(v1::Unit {})),
    });

    let error = dispatch(&peer, &request())
        .await
        .expect_err("nothing is stored for this request");

    assert!(matches!(
        error,
        ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
    ));
    assert_one_declared_lookup(&peer);
}

// The server derives the outcome key from the request itself, so the host
// accepts no idempotency binding from its local caller: a request that names
// one is refused before anything is sent.
#[test]
fn a_request_that_names_its_own_idempotency_binding_is_refused() {
    let bound = request().replace(
        r#""maximum_submissions":1"#,
        r#""maximum_submissions":1,"idempotency_input":"request_key""#,
    );
    assert!(bound.contains("idempotency_input"));
    assert_eq!(
        parse_in_process_command(&bound).err(),
        Some(ProtocolCoreError::InvalidInput)
    );
    assert!(parse_in_process_command(&request()).is_ok());
}

// A generated Python saga method sends the reserved `__saga_op` field. A
// saga operation stores no command outcome and is keyed by its saga
// identity, so an uncertain one reports `OutcomeUnknown` without being
// offered to command outcome recovery (ADR-0382 decision 8).
#[tokio::test]
async fn an_uncertain_in_process_saga_operation_is_never_offered_to_recovery() {
    let saga = format!(
        r#"{{"contract_lineage":"TicketDesk","contract_version":1,"command_name":"RefundSaga","plan_hash":"{}","input":{{"__saga_op":{{"kind":"string","value":"get"}},"saga_id":{{"kind":"string","value":"py-saga-1"}}}},"maximum_submissions":1}}"#,
        "5a".repeat(32),
    );
    let peer = uncertain_peer(v1::GetOutcomeResponse {
        result: Some(v1::get_outcome_response::Result::NotFound(v1::Unit {})),
    });

    let error = dispatch(&peer, &saga)
        .await
        .expect_err("an uncertain saga operation stays unknown");

    assert!(
        matches!(
            error,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "got: {error:?}"
    );
    assert_eq!(peer.scripted_command_inputs().len(), 1);
    assert!(
        peer.scripted_outcome_lookups().is_empty(),
        "a saga operation is never offered to RecoverOutcome"
    );
}

fn saga_operation_request(operation: &str, by_identity: bool) -> String {
    format!(
        r#"{{"contract_lineage":"TicketDesk","contract_version":2,"command_name":"RefundSaga","plan_hash":"{}","input":{{"__saga_op":{{"kind":"string","value":"{operation}"}},"saga_id":{{"kind":"string","value":"py-saga-2"}}}},"maximum_submissions":1,"by_identity":{by_identity}}}"#,
        "5b".repeat(32),
    )
}

// ADR-0409 Amendment 1: a saga get, await, cancel, or resume answers with
// the instance's identity, here version 1 and another plan hash, so a
// by-identity request is not checked against the facade's version 2. The
// same answer to a request that is not by identity is still refused.
// req: DRV-001, GEN-005
#[tokio::test]
async fn a_by_identity_saga_operation_accepts_the_instance_identity() {
    let answer = || {
        StableApplicationClient::scripted_for_test(v1::GetActiveContractResponse::default())
            .push_scripted_command(Ok(v1::ExecuteCommandResponse {
                status: v1::execute_command_response::CompletionStatus::Committed as i32,
                contract_version: 1,
                plan_hash: PLAN_HASH.to_vec(),
                outcome_type: "SagaStatus".to_owned(),
                outcome: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: Vec::new(),
                    })),
                }),
                ..v1::ExecuteCommandResponse::default()
            }))
    };
    for operation in ["get", "await", "cancel", "resume"] {
        let parsed = parse_in_process_command(&saga_operation_request(operation, true))
            .expect("by-identity saga operation");
        assert!(parsed.by_identity);
        let result = dispatch_command(
            &mut answer(),
            &CallMetadata::default(),
            parsed.command,
            parsed.attempts,
            (!parsed.by_identity)
                .then_some((parsed.expected_contract_version, parsed.expected_plan_hash)),
        )
        .await
        .expect("the instance identity is accepted");
        assert_eq!((result.contract_version, result.plan_hash), (1, PLAN_HASH));
    }
    let pinned =
        parse_in_process_command(&saga_operation_request("get", false)).expect("saga operation");
    assert!(!pinned.by_identity);
    assert!(matches!(
        dispatch_command(
            &mut answer(),
            &CallMetadata::default(),
            pinned.command,
            pinned.attempts,
            Some((pinned.expected_contract_version, pinned.expected_plan_hash)),
        )
        .await,
        Err(ApplicationClientError::InvalidResponse)
    ));
}

// Only a saga get, await, cancel, or resume may be sent by identity.
// req: DRV-001
#[test]
fn only_a_by_identity_saga_operation_may_skip_the_contract_version() {
    for refused in [
        saga_operation_request("start", true),
        request().replace(
            r#""maximum_submissions":1"#,
            r#""maximum_submissions":1,"by_identity":true"#,
        ),
    ] {
        assert_eq!(
            parse_in_process_command(&refused).err(),
            Some(ProtocolCoreError::InvalidInput)
        );
    }
}
