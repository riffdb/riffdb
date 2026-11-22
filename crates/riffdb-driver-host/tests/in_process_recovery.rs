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

fn request(idempotency_input: &str) -> String {
    format!(
        r#"{{"contract_lineage":"TicketDesk","contract_version":1,"command_name":"CreateTicket","plan_hash":"{}","input":{{"request_key":{{"kind":"string","value":"py-uncertain-1"}},"title":{{"kind":"string","value":"Recovered"}}}},"maximum_submissions":1,"idempotency_input":{idempotency_input}}}"#,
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

    let result = dispatch(&peer, &request(r#""request_key""#))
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

    let error = dispatch(&peer, &request(r#""request_key""#))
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

    let error = dispatch(&peer, &request(r#""request_key""#))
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

    let error = dispatch(&peer, &request("null"))
        .await
        .expect_err("nothing is stored for this request");

    assert!(matches!(
        error,
        ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
    ));
    assert_one_declared_lookup(&peer);
}

// A module generated by an earlier release does not state the declared
// idempotency input. It is refused with the error that names regeneration.
#[test]
fn a_request_from_an_earlier_generated_module_requires_regeneration() {
    let unstated = request("null").replace(r#","idempotency_input":null"#, "");
    assert!(!unstated.contains("idempotency_input"));
    let error = parse_in_process_command(&unstated)
        .err()
        .expect("an unstated request is refused");
    assert_eq!(error, ProtocolCoreError::RegenerationRequired);
    assert!(
        error
            .to_string()
            .contains("`riffdb application lock --write`")
    );

    // A stated input the request does not carry is an invalid request.
    assert_eq!(
        parse_in_process_command(&request(r#""absent_input""#)).err(),
        Some(ProtocolCoreError::InvalidInput)
    );
}
