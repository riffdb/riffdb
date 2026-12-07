//! Frozen local driver protocol boundary tests.

use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use riffdb_driver_host::{
    DRIVER_ERROR_REGISTRY_HASH, DRIVER_PROTOCOL_VERSION, DRIVER_VALUE_REGISTRY_HASH,
    DriverQueryConsistency, DriverRequest, DriverResponse, DriverValue, DriverVector, FrameCodec,
    InvokeOptions, ProtocolError,
};

const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

#[test]
fn byte_values_retain_the_canonical_half_mebibyte_boundary_over_base64() {
    let request = DriverRequest::Invoke {
        request_id: "bytes-1".to_owned(),
        operation: "policy_write_mutations".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::from([(
            "context".to_owned(),
            DriverValue::Bytes(STANDARD.encode(vec![0xa5; 524_288])),
        )]),
        options: InvokeOptions {
            deadline_millis: 10_000,
            maximum_attempts: 3,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    let encoded = FrameCodec::encode_request(&request).expect("bounded byte request");
    assert_eq!(
        FrameCodec::decode_request(&encoded).expect("decode bounded byte request"),
        request
    );
}

#[test]
fn request_round_trip_is_exact_and_name_addressed() {
    let request = DriverRequest::Invoke {
        request_id: "req-1".to_owned(),
        operation: "ticketdesk_create_ticket".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::from([
            ("priority".to_owned(), DriverValue::I64("2".to_owned())),
            (
                "title".to_owned(),
                DriverValue::String("Cannot sign in".to_owned()),
            ),
        ]),
        options: InvokeOptions {
            deadline_millis: 10_000,
            maximum_attempts: 3,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    let encoded = FrameCodec::encode_request(&request).expect("encode");
    assert_eq!(
        FrameCodec::decode_request(&encoded).expect("decode"),
        request
    );
    let text = std::str::from_utf8(&encoded[4..]).expect("utf8");
    for forbidden in [
        "credential",
        "bearer",
        "endpoint",
        "entity_type_id",
        "field_id",
        "protobuf",
    ] {
        assert!(
            !text.contains(forbidden),
            "forbidden local surface: {forbidden}"
        );
    }
}

#[test]
fn admission_head_query_consistency_round_trips_as_one_closed_value() {
    let request = DriverRequest::Invoke {
        request_id: "fresh-query".to_owned(),
        operation: "ticketdesk_get_ticket".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::new(),
        options: InvokeOptions {
            deadline_millis: 1_000,
            maximum_attempts: 1,
            read_after_commit: Some(42),
            cursor: None,
            query_consistency: Some(DriverQueryConsistency::AdmissionHead),
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    let encoded = FrameCodec::encode_request(&request).expect("encode stronger query");
    assert_eq!(
        FrameCodec::decode_request(&encoded).expect("decode stronger query"),
        request
    );
    assert!(
        std::str::from_utf8(&encoded[4..])
            .expect("canonical JSON")
            .contains("\"query_consistency\":\"admission_head\"")
    );

    let hostile = std::str::from_utf8(&encoded[4..])
        .expect("canonical JSON")
        .replace("admission_head", "stale_ok");
    let mut frame = Vec::from(
        u32::try_from(hostile.len())
            .expect("bounded hostile request")
            .to_be_bytes(),
    );
    frame.extend_from_slice(hostile.as_bytes());
    assert_eq!(
        FrameCodec::decode_request(&frame),
        Err(ProtocolError::InvalidMessage)
    );
}

#[test]
fn canonical_vector_registry_round_trips_exact_component_bits() {
    let vector = DriverValue::Vector(DriverVector {
        component_bits: vec![0, 1.5_f32.to_bits(), (-2.25_f32).to_bits()],
    });
    let request = DriverRequest::Invoke {
        request_id: "vector-1".to_owned(),
        operation: "docs_set_document_embedding".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::from([("embedding".to_owned(), vector.clone())]),
        options: InvokeOptions {
            deadline_millis: 10_000,
            maximum_attempts: 1,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    let encoded = FrameCodec::encode_request(&request).expect("encode vector request");
    assert_eq!(
        FrameCodec::decode_request(&encoded).expect("decode"),
        request
    );
    assert!(
        std::str::from_utf8(&encoded[4..])
            .expect("json")
            .contains("component_bits")
    );
}

#[test]
fn non_finite_driver_vector_bits_fail_before_dispatch() {
    let request = DriverRequest::Invoke {
        request_id: "vector-invalid".to_owned(),
        operation: "docs_set_document_embedding".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::from([(
            "embedding".to_owned(),
            DriverValue::Vector(DriverVector {
                component_bits: vec![f32::NAN.to_bits()],
            }),
        )]),
        options: InvokeOptions {
            deadline_millis: 10_000,
            maximum_attempts: 1,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    assert_eq!(
        FrameCodec::encode_request(&request),
        Err(ProtocolError::InvalidBounds)
    );
}

// req: DRV-004
#[test]
fn handshake_registry_identities_are_frozen() {
    let request = DriverRequest::Handshake {
        request_id: "hello-1".to_owned(),
        protocol_version: DRIVER_PROTOCOL_VERSION,
        application_manifest_hash: HASH.to_owned(),
        operation_catalog_hash: HASH.to_owned(),
        contract_lineage: "Ea".to_owned(),
        contract_version: 4,
        contract_bundle_hash: HASH.to_owned(),
        value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
        error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
        database: "ea".to_owned(),
        role: "EaApplication".to_owned(),
        role_definition_hash: HASH.to_owned(),
        remote_identity_hash: HASH.to_owned(),
    };
    let encoded = FrameCodec::encode_request(&request).expect("encode");
    assert_eq!(
        FrameCodec::decode_request(&encoded).expect("decode"),
        request
    );
    let expected = include_bytes!("../../../fixtures/driver/v4/handshake-request.json");
    assert_eq!(
        &encoded[4..],
        expected.strip_suffix(b"\n").unwrap_or(expected)
    );
}

#[test]
fn v3_handshake_remains_packed_read_compatible() {
    let body = include_bytes!("../../../fixtures/driver/v3/handshake-request.json")
        .strip_suffix(b"\n")
        .unwrap_or(include_bytes!(
            "../../../fixtures/driver/v3/handshake-request.json"
        ));
    let mut frame = Vec::from(
        u32::try_from(body.len())
            .expect("bounded fixture")
            .to_be_bytes(),
    );
    frame.extend_from_slice(body);
    assert!(matches!(
        FrameCodec::decode_request(&frame).expect("decode V3 handshake"),
        DriverRequest::Handshake {
            protocol_version: 3,
            ..
        }
    ));
}

#[test]
fn v1_handshake_and_invoke_remain_legacy_read_compatible() {
    let body = include_bytes!("../../../fixtures/driver/v1/handshake-request.json")
        .strip_suffix(b"\n")
        .unwrap_or(include_bytes!(
            "../../../fixtures/driver/v1/handshake-request.json"
        ));
    let mut frame = Vec::from(
        u32::try_from(body.len())
            .expect("bounded fixture")
            .to_be_bytes(),
    );
    frame.extend_from_slice(body);
    assert!(matches!(
        FrameCodec::decode_request(&frame).expect("decode V1 handshake"),
        DriverRequest::Handshake {
            protocol_version: 1,
            ..
        }
    ));

    let body = format!(
        "{{\"type\":\"invoke\",\"request_id\":\"v1-query\",\"operation\":\"ticketdesk_get_ticket\",\"input_schema_hash\":\"{HASH}\",\"input\":{{}},\"options\":{{\"deadline_millis\":1000,\"maximum_attempts\":1,\"read_after_commit\":null,\"cursor\":null}}}}"
    );
    let mut frame = Vec::from(
        u32::try_from(body.len())
            .expect("bounded request")
            .to_be_bytes(),
    );
    frame.extend_from_slice(body.as_bytes());
    let DriverRequest::Invoke { options, .. } =
        FrameCodec::decode_request(&frame).expect("decode V1 invoke")
    else {
        panic!("expected invoke");
    };
    assert!(!options.accept_compact_result);
    assert!(!options.accept_packed_result);
}

#[test]
fn v2_handshake_and_invoke_remain_compact_read_compatible() {
    let body = include_bytes!("../../../fixtures/driver/v2/handshake-request.json")
        .strip_suffix(b"\n")
        .unwrap_or(include_bytes!(
            "../../../fixtures/driver/v2/handshake-request.json"
        ));
    let mut frame = Vec::from(
        u32::try_from(body.len())
            .expect("bounded fixture")
            .to_be_bytes(),
    );
    frame.extend_from_slice(body);
    assert!(matches!(
        FrameCodec::decode_request(&frame).expect("decode V2 handshake"),
        DriverRequest::Handshake {
            protocol_version: 2,
            ..
        }
    ));

    let body = format!(
        "{{\"type\":\"invoke\",\"request_id\":\"v2-query\",\"operation\":\"ticketdesk_get_ticket\",\"input_schema_hash\":\"{HASH}\",\"input\":{{}},\"options\":{{\"deadline_millis\":1000,\"maximum_attempts\":1,\"read_after_commit\":null,\"cursor\":null,\"accept_compact_result\":true}}}}"
    );
    let mut frame = Vec::from(
        u32::try_from(body.len())
            .expect("bounded request")
            .to_be_bytes(),
    );
    frame.extend_from_slice(body.as_bytes());
    let DriverRequest::Invoke { options, .. } =
        FrameCodec::decode_request(&frame).expect("decode V2 invoke")
    else {
        panic!("expected invoke");
    };
    assert!(options.accept_compact_result);
    assert!(!options.accept_packed_result);
}

// req: DRV-012
#[test]
fn structured_application_error_context_is_frozen() {
    let response = DriverResponse::Error {
        request_id: Some("req-1".to_owned()),
        code: "RDB-AUTH-0214".to_owned(),
        category: "authorization".to_owned(),
        operation: Some("ticketdesk_ticket_page".to_owned()),
        symbol_path: vec!["Ticket".to_owned(), "description".to_owned()],
        authorization_diagnostic: None,
        idempotency_diagnostic: None,
        resource: None,
        contract_lineage: Some("TicketDesk".to_owned()),
        contract_version: Some(5),
        trace_id: Some("018f0f79-7b5e-7c03-9b12-b16f57a4c998".to_owned()),
        incident_id: Some("incident-1".to_owned()),
        message: "application operation is not authorized".to_owned(),
        retryability: "not_retryable".to_owned(),
        recovery_action: "obtain_permission".to_owned(),
        outcome_uncertain: false,
    };
    let encoded = FrameCodec::encode_response(&response).expect("encode");
    assert_eq!(
        FrameCodec::decode_response(&encoded).expect("decode"),
        response
    );
    let expected = include_bytes!("../../../fixtures/driver/v1/application-error.json");
    assert_eq!(
        &encoded[4..],
        expected.strip_suffix(b"\n").unwrap_or(expected)
    );
}

#[test]
fn maximum_u64_result_is_frozen_as_an_exact_json_number() {
    let response = DriverResponse::Result {
        request_id: "max-u64".to_owned(),
        value: DriverValue::U64(u64::MAX.to_string()),
        application_head: Some(u64::MAX),
        cursor: None,
        disposition: None,
        replayed: false,
    };
    let encoded = FrameCodec::encode_response(&response).expect("encode");
    assert_eq!(
        FrameCodec::decode_response(&encoded).expect("decode"),
        response
    );
    let expected = include_bytes!("../../../fixtures/driver/v1/max-u64-result.json");
    assert_eq!(
        &encoded[4..],
        expected.strip_suffix(b"\n").unwrap_or(expected)
    );
}

#[test]
fn compact_query_result_preserves_compiler_order_and_rejects_shape_drift() {
    let response = DriverResponse::CompactQueryResult {
        request_id: "board-1".to_owned(),
        outcome: "Found".to_owned(),
        result_name: "tickets".to_owned(),
        entity: "Ticket".to_owned(),
        fields: vec![
            "ticket_id".to_owned(),
            "project_id".to_owned(),
            "title".to_owned(),
        ],
        rows: vec![vec![
            DriverValue::Uuid("018f0f79-7b5e-7c03-9b12-b16f57a4c998".to_owned()),
            DriverValue::Uuid("018f0f79-7b5e-7c03-9b12-b16f57a4c999".to_owned()),
            DriverValue::String("Cannot sign in".to_owned()),
        ]],
        application_head: 17,
        cursor: Some("rfcur_17".to_owned()),
    };
    let encoded = FrameCodec::encode_response(&response).expect("encode compact result");
    assert_eq!(
        FrameCodec::decode_response(&encoded).expect("decode compact result"),
        response
    );

    let duplicate_fields = DriverResponse::CompactQueryResult {
        request_id: "board-2".to_owned(),
        outcome: "Found".to_owned(),
        result_name: "tickets".to_owned(),
        entity: "Ticket".to_owned(),
        fields: vec!["ticket_id".to_owned(), "ticket_id".to_owned()],
        rows: vec![vec![DriverValue::Null, DriverValue::Null]],
        application_head: 17,
        cursor: None,
    };
    assert_eq!(
        FrameCodec::encode_response(&duplicate_fields),
        Err(ProtocolError::InvalidBounds)
    );

    let wrong_width = DriverResponse::CompactQueryResult {
        request_id: "board-3".to_owned(),
        outcome: "Found".to_owned(),
        result_name: "tickets".to_owned(),
        entity: "Ticket".to_owned(),
        fields: vec!["ticket_id".to_owned(), "title".to_owned()],
        rows: vec![vec![DriverValue::Null]],
        application_head: 17,
        cursor: None,
    };
    assert_eq!(
        FrameCodec::encode_response(&wrong_width),
        Err(ProtocolError::InvalidBounds)
    );
}

#[test]
fn packed_query_result_preserves_columns_and_rejects_malformed_cells() {
    use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};

    // Canonical string cells: tag 0x05 followed by a big-endian u32 byte length.
    let first = [1_u8, 6, 0, 0, 0, 1, b'a'];
    let second = [1_u8, 6, 0, 0, 0, 2, b'b', b'c'];
    let data = [first.as_slice(), second.as_slice()].concat();
    let response = DriverResponse::PackedQueryResult {
        request_id: "board-packed-1".to_owned(),
        outcome: "Found".to_owned(),
        result_name: "tickets".to_owned(),
        entity: "Ticket".to_owned(),
        fields: vec!["title".to_owned()],
        row_count: 2,
        columns: vec![riffdb_driver_host::DriverPackedColumn {
            data: BASE64.encode(data),
            offsets: vec![0, 7, 15],
        }],
        application_head: 17,
        cursor: Some("rfcur_17".to_owned()),
    };
    let encoded = FrameCodec::encode_response(&response).expect("encode packed result");
    assert_eq!(
        FrameCodec::decode_response(&encoded).expect("decode packed result"),
        response
    );

    let malformed = DriverResponse::PackedQueryResult {
        request_id: "board-packed-2".to_owned(),
        outcome: "Found".to_owned(),
        result_name: "tickets".to_owned(),
        entity: "Ticket".to_owned(),
        fields: vec!["title".to_owned()],
        row_count: 1,
        columns: vec![riffdb_driver_host::DriverPackedColumn {
            data: BASE64.encode([1_u8, 6, 0, 0, 0, 2, b'a']),
            offsets: vec![0, 7],
        }],
        application_head: 17,
        cursor: None,
    };
    assert_eq!(
        FrameCodec::encode_response(&malformed),
        Err(ProtocolError::InvalidBounds)
    );
}

#[test]
fn packed_negotiation_requires_the_compact_predecessor() {
    let request = DriverRequest::Invoke {
        request_id: "packed-without-compact".to_owned(),
        operation: "ticketdesk_board_page450".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::new(),
        options: InvokeOptions {
            deadline_millis: 1_000,
            maximum_attempts: 1,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: true,
        },
    };
    assert_eq!(
        FrameCodec::encode_request(&request),
        Err(ProtocolError::InvalidBounds)
    );
}

#[test]
fn hostile_lengths_and_unknown_fields_fail_closed() {
    let mut oversized = Vec::from(u32::MAX.to_be_bytes());
    oversized.extend_from_slice(b"{}");
    assert_eq!(
        FrameCodec::decode_request(&oversized),
        Err(ProtocolError::InvalidFrameLength)
    );

    let body = br#"{"type":"cancel","request_id":"cancel-1","target_request_id":"req-1","endpoint":"https://attacker"}"#;
    let mut frame = Vec::from(u32::try_from(body.len()).expect("small").to_be_bytes());
    frame.extend_from_slice(body);
    assert_eq!(
        FrameCodec::decode_request(&frame),
        Err(ProtocolError::InvalidMessage)
    );
}

#[test]
fn bounded_batch_round_trip_retains_independent_items_and_checkpoint() {
    let request = DriverRequest::Batch {
        request_id: "seed-1".to_owned(),
        operation: "ticketdesk_create_comment".to_owned(),
        input_schema_hash: HASH.to_owned(),
        items: vec![
            BTreeMap::from([("body".to_owned(), DriverValue::String("first".to_owned()))]),
            BTreeMap::from([("body".to_owned(), DriverValue::String("second".to_owned()))]),
        ],
        concurrency: 2,
        checkpoint: 0,
        options: InvokeOptions {
            deadline_millis: 30_000,
            maximum_attempts: 3,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    let frame = FrameCodec::encode_request(&request).expect("encode batch");
    assert_eq!(
        FrameCodec::decode_request(&frame).expect("decode batch"),
        request
    );
}

#[test]
fn response_rows_above_input_collection_bound_succeed_while_request_inputs_stay_capped() {
    let row_count = 5_000_usize;
    let compact = DriverResponse::CompactQueryResult {
        request_id: "wide-compact".to_owned(),
        outcome: "Found".to_owned(),
        result_name: "rows".to_owned(),
        entity: "Ticket".to_owned(),
        fields: vec!["id".to_owned()],
        rows: vec![vec![DriverValue::I64("1".to_owned())]; row_count],
        application_head: 17,
        cursor: None,
    };
    let encoded = FrameCodec::encode_response(&compact).expect("encode 5000 compact rows");
    assert_eq!(
        FrameCodec::decode_response(&encoded).expect("decode 5000 compact rows"),
        compact
    );

    let list_result = DriverResponse::Result {
        request_id: "wide-list".to_owned(),
        value: DriverValue::List(vec![DriverValue::Null; row_count]),
        application_head: Some(17),
        cursor: None,
        disposition: None,
        replayed: false,
    };
    let encoded_list = FrameCodec::encode_response(&list_result).expect("encode 5000 list items");
    assert_eq!(
        FrameCodec::decode_response(&encoded_list).expect("decode 5000 list items"),
        list_result
    );

    let oversized_input = DriverRequest::Invoke {
        request_id: "oversized-input".to_owned(),
        operation: "ticketdesk_list".to_owned(),
        input_schema_hash: HASH.to_owned(),
        input: BTreeMap::from([(
            "ids".to_owned(),
            DriverValue::List(vec![DriverValue::Null; 4_097]),
        )]),
        options: InvokeOptions {
            deadline_millis: 30_000,
            maximum_attempts: 1,
            read_after_commit: None,
            cursor: None,
            query_consistency: None,
            accept_compact_result: false,
            accept_packed_result: false,
        },
    };
    assert_eq!(
        FrameCodec::encode_request(&oversized_input),
        Err(ProtocolError::InvalidBounds)
    );
}
