//! Uncertainty recovery for the in-process request the Python binding sends.
//!
//! The Python runtime reaches the server only through
//! `parse_in_process_command` and `dispatch_command`, so these are its
//! recovery tests: the generated module states the command's declared
//! idempotency input, and the shared Rust client resolves an uncertain
//! submission by it.

// req: DRV-001, DRV-012, PYD-002

use riffdb_client_rust::{
    ApplicationClientError, CallMetadata, ClientError, OutcomeUnknown, StableApplicationClient, v1,
};
use riffdb_driver_host::{dispatch_command, parse_in_process_command};

const PLAN_HASH: [u8; 32] = [0x5a; 32];

fn request(idempotency_input: &str) -> String {
    format!(
        r#"{{"contract_lineage":"TicketDesk","contract_version":1,"command_name":"CreateTicket","plan_hash":"{}","input":{{"request_key":{{"kind":"string","value":"py-uncertain-1"}},"title":{{"kind":"string","value":"Recovered"}}}},"maximum_submissions":1,"idempotency_input":{idempotency_input}}}"#,
        "5a".repeat(32),
    )
}

/// A peer whose one submission ends in uncertainty and whose outcome lookup
/// is answered with `outcome`.
fn uncertain_peer(outcome: v1::GetOutcomeResponse) -> StableApplicationClient {
    StableApplicationClient::scripted_for_test(v1::GetActiveContractResponse::default())
        .push_scripted_command(Err(ClientError::OutcomeUnknown(OutcomeUnknown)))
        .push_scripted_outcome(Ok(outcome))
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

fn assert_one_declared_lookup(peer: &StableApplicationClient) {
    assert_eq!(
        peer.scripted_command_inputs().len(),
        1,
        "recovery must never resubmit the command"
    );
    let lookups = peer.scripted_outcome_lookups();
    assert_eq!(lookups.len(), 1);
    assert_eq!(lookups[0].contract_lineage, "TicketDesk");
    assert_eq!(lookups[0].command_name, "CreateTicket");
    assert_eq!(lookups[0].idempotency_key, "py-uncertain-1");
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

#[tokio::test]
async fn a_command_that_declares_no_idempotency_input_is_not_looked_up() {
    let peer = uncertain_peer(v1::GetOutcomeResponse::default());

    let error = dispatch(&peer, &request("null"))
        .await
        .expect_err("nothing is stored to look up");

    assert!(matches!(
        error,
        ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
    ));
    assert!(peer.scripted_outcome_lookups().is_empty());
}

#[test]
fn a_request_that_does_not_state_its_idempotency_input_is_refused() {
    let unstated = request("null").replace(r#","idempotency_input":null"#, "");
    assert!(!unstated.contains("idempotency_input"));
    assert!(parse_in_process_command(&unstated).is_err());

    // The stated input must carry the key the outcome is stored under.
    assert!(parse_in_process_command(&request(r#""absent_input""#)).is_err());
}
