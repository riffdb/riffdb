//! Language-neutral request/result fixtures for every accepted public RPC.

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorSet};
use riffdb_proto::{
    PRODUCTION_FILE_DESCRIPTOR_SET, PublicMessage, PublicWireError, ValueValidationError,
    decode_public_message, decode_value, v1,
};

const VECTORS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/public-client-vectors.txt"
));
const VECTOR_WIRE_BOUNDARIES: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/vector-wire-boundaries-v1.txt"
));
const PRE_WP137_PUBLIC_SCHEMA_HASHES: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/pre-wp137-public-schema-hashes.txt"
));
const REGISTRY_HEADER: &str = "riffdb-public-client-registry-v1";

fn decode_hex(value: &str) -> Vec<u8> {
    assert_eq!(value.len() % 2, 0);
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            u8::from_str_radix(std::str::from_utf8(pair).expect("ASCII hex"), 16)
                .expect("valid hex")
        })
        .collect()
}

fn decode<M: PublicMessage>(bytes: &[u8]) {
    decode_public_message::<M>(bytes).expect("strict public fixture");
}

#[test]
fn every_client_vector_passes_its_strict_public_boundary() {
    let mut lines = VECTORS.lines();
    assert_eq!(lines.next(), Some("riffdb-public-client-vectors-v1"));
    let mut rpcs = BTreeSet::new();
    let mut request_rpcs = BTreeSet::new();
    let mut visible_rpcs = BTreeSet::new();
    let mut count = 0usize;
    for line in lines {
        if line == REGISTRY_HEADER {
            break;
        }
        let mut fields = line.split_whitespace();
        let rpc = fields.next().expect("RPC");
        let direction = fields.next().expect("direction");
        let _branch = fields.next().expect("branch");
        let message_type = fields.next().expect("message type");
        let bytes = decode_hex(fields.next().expect("hex bytes"));
        assert!(fields.next().is_none());
        rpcs.insert(rpc);
        if direction == "request" {
            request_rpcs.insert(rpc);
        } else {
            visible_rpcs.insert(rpc);
        }
        match message_type {
            "riffdb.v1.RegisterFollowerRequest" => decode::<v1::RegisterFollowerRequest>(&bytes),
            "riffdb.v1.RegisterFollowerResponse" => decode::<v1::RegisterFollowerResponse>(&bytes),
            "riffdb.v1.RetireFollowerRequest" => decode::<v1::RetireFollowerRequest>(&bytes),
            "riffdb.v1.RetireFollowerResponse" => decode::<v1::RetireFollowerResponse>(&bytes),
            "riffdb.v1.FenceReplicationPrimaryRequest" => {
                decode::<v1::FenceReplicationPrimaryRequest>(&bytes)
            }
            "riffdb.v1.FenceReplicationPrimaryResponse" => {
                decode::<v1::FenceReplicationPrimaryResponse>(&bytes)
            }
            "riffdb.v1.ValidateContractRequest" => decode::<v1::ValidateContractRequest>(&bytes),
            "riffdb.v1.ValidateContractResponse" => decode::<v1::ValidateContractResponse>(&bytes),
            "riffdb.v1.ExplainCommandRequest" => decode::<v1::ExplainCommandRequest>(&bytes),
            "riffdb.v1.ExplainCommandResponse" => decode::<v1::ExplainCommandResponse>(&bytes),
            "riffdb.v1.DeployContractRequest" => decode::<v1::DeployContractRequest>(&bytes),
            "riffdb.v1.DeployContractResponse" => decode::<v1::DeployContractResponse>(&bytes),
            "riffdb.v1.GetActiveContractRequest" => decode::<v1::GetActiveContractRequest>(&bytes),
            "riffdb.v1.GetActiveContractResponse" => {
                decode::<v1::GetActiveContractResponse>(&bytes)
            }
            "riffdb.v1.GetContractVersionRequest" => {
                decode::<v1::GetContractVersionRequest>(&bytes)
            }
            "riffdb.v1.GetContractVersionResponse" => {
                decode::<v1::GetContractVersionResponse>(&bytes)
            }
            "riffdb.v1.DiscoverCommandToolsRequest" => {
                decode::<v1::DiscoverCommandToolsRequest>(&bytes)
            }
            "riffdb.v1.DiscoverCommandToolsResponse" => {
                decode::<v1::DiscoverCommandToolsResponse>(&bytes)
            }
            "riffdb.v1.DiscoverResourcesRequest" => decode::<v1::DiscoverResourcesRequest>(&bytes),
            "riffdb.v1.DiscoverResourcesResponse" => {
                decode::<v1::DiscoverResourcesResponse>(&bytes)
            }
            "riffdb.v1.ExecuteCommandRequest" => decode::<v1::ExecuteCommandRequest>(&bytes),
            "riffdb.v1.ExecuteCommandResponse" => decode::<v1::ExecuteCommandResponse>(&bytes),
            "riffdb.v1.GetOutcomeRequest" => decode::<v1::GetOutcomeRequest>(&bytes),
            "riffdb.v1.GetOutcomeResponse" => decode::<v1::GetOutcomeResponse>(&bytes),
            "riffdb.v1.GetEntityRequest" => decode::<v1::GetEntityRequest>(&bytes),
            "riffdb.v1.GetEntityResponse" => decode::<v1::GetEntityResponse>(&bytes),
            "riffdb.v1.ScanIndexRequest" => decode::<v1::ScanIndexRequest>(&bytes),
            "riffdb.v1.ScanIndexResponse" => decode::<v1::ScanIndexResponse>(&bytes),
            "riffdb.v1.QueryProjectionRequest" => decode::<v1::QueryProjectionRequest>(&bytes),
            "riffdb.v1.QueryProjectionResponse" => decode::<v1::QueryProjectionResponse>(&bytes),
            "riffdb.v1.WatchNamedQueryRequest" => decode::<v1::WatchNamedQueryRequest>(&bytes),
            "riffdb.v1.LiveQueryUpdate" => decode::<v1::LiveQueryUpdate>(&bytes),
            "riffdb.v1.GetProjectionStatusRequest" => {
                decode::<v1::GetProjectionStatusRequest>(&bytes)
            }
            "riffdb.v1.GetProjectionStatusResponse" => {
                decode::<v1::GetProjectionStatusResponse>(&bytes)
            }
            "riffdb.v1.GetCommitRequest" => decode::<v1::GetCommitRequest>(&bytes),
            "riffdb.v1.GetCommitResponse" => decode::<v1::GetCommitResponse>(&bytes),
            "riffdb.v1.ScanCommitsRequest" => decode::<v1::ScanCommitsRequest>(&bytes),
            "riffdb.v1.ScanCommitsResponse" => decode::<v1::ScanCommitsResponse>(&bytes),
            "riffdb.v1.SubscribeCommitsRequest" => decode::<v1::SubscribeCommitsRequest>(&bytes),
            "riffdb.v1.CommitNotification" => decode::<v1::CommitNotification>(&bytes),
            "riffdb.v1.TraceProvenanceRequest" => decode::<v1::TraceProvenanceRequest>(&bytes),
            "riffdb.v1.TraceProvenanceResponse" => decode::<v1::TraceProvenanceResponse>(&bytes),
            "riffdb.v1.HealthRequest" => decode::<v1::HealthRequest>(&bytes),
            "riffdb.v1.HealthResponse" => decode::<v1::HealthResponse>(&bytes),
            "riffdb.v1.StatsRequest" => decode::<v1::StatsRequest>(&bytes),
            "riffdb.v1.StatsResponse" => decode::<v1::StatsResponse>(&bytes),
            "riffdb.v1.CreateCapabilityRequest" => decode::<v1::CreateCapabilityRequest>(&bytes),
            "riffdb.v1.CreateCapabilityResponse" => decode::<v1::CreateCapabilityResponse>(&bytes),
            "riffdb.v1.RevokeCapabilityRequest" => decode::<v1::RevokeCapabilityRequest>(&bytes),
            "riffdb.v1.RevokeCapabilityResponse" => decode::<v1::RevokeCapabilityResponse>(&bytes),
            "riffdb.v1.ListPendingOutboxDeliveriesRequest" => {
                decode::<v1::ListPendingOutboxDeliveriesRequest>(&bytes)
            }
            "riffdb.v1.ListPendingOutboxDeliveriesResponse" => {
                decode::<v1::ListPendingOutboxDeliveriesResponse>(&bytes)
            }
            "riffdb.v1.CreateOfflineBackupRequest" => {
                decode::<v1::CreateOfflineBackupRequest>(&bytes)
            }
            "riffdb.v1.CreateOfflineBackupResponse" => {
                decode::<v1::CreateOfflineBackupResponse>(&bytes)
            }
            "riffdb.v1.RestoreArchivedBackupRequest" => {
                decode::<v1::RestoreArchivedBackupRequest>(&bytes)
            }
            "riffdb.v1.RestoreArchivedBackupResponse" => {
                decode::<v1::RestoreArchivedBackupResponse>(&bytes)
            }
            "riffdb.v1.RestoreOfflineBackupRequest" => {
                decode::<v1::RestoreOfflineBackupRequest>(&bytes)
            }
            "riffdb.v1.RestoreOfflineBackupResponse" => {
                decode::<v1::RestoreOfflineBackupResponse>(&bytes)
            }
            "riffdb.v1.GetOfflineMaintenanceOperationRequest" => {
                decode::<v1::GetOfflineMaintenanceOperationRequest>(&bytes)
            }
            "riffdb.v1.GetOfflineMaintenanceOperationResponse" => {
                decode::<v1::GetOfflineMaintenanceOperationResponse>(&bytes)
            }
            other => panic!("unexpected client fixture type: {other}"),
        }
        count += 1;
    }
    assert_eq!(count, 189);
    assert_eq!(rpcs.len(), 31);
    assert_eq!(request_rpcs, rpcs);
    assert_eq!(visible_rpcs, rpcs);
}

#[derive(Debug)]
struct FixtureVector<'a> {
    message_type: &'a str,
    bytes: Vec<u8>,
}

fn fixture_sections() -> (BTreeMap<String, FixtureVector<'static>>, BTreeSet<String>) {
    let mut lines = VECTORS.lines();
    assert_eq!(lines.next(), Some("riffdb-public-client-vectors-v1"));
    let mut vectors = BTreeMap::new();
    let mut registry = BTreeSet::new();
    let mut in_registry = false;
    for line in lines {
        if line == REGISTRY_HEADER {
            assert!(!in_registry, "duplicate registry header");
            in_registry = true;
            continue;
        }
        if in_registry {
            assert!(registry.insert(line.to_owned()), "duplicate registry row");
            continue;
        }
        let fields = line.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 5);
        let key = format!("{}:{}:{}", fields[0], fields[1], fields[2]);
        assert!(
            vectors
                .insert(
                    key,
                    FixtureVector {
                        message_type: fields[3],
                        bytes: decode_hex(fields[4]),
                    },
                )
                .is_none(),
            "duplicate client-vector key"
        );
    }
    assert!(in_registry, "missing registry section");
    (vectors, registry)
}

fn boundary_varint(mut value: usize) -> Vec<u8> {
    let mut encoded = Vec::new();
    loop {
        let mut byte = u8::try_from(value & 0x7f).expect("seven-bit varint chunk");
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        encoded.push(byte);
        if value == 0 {
            return encoded;
        }
    }
}

fn boundary_length_delimited(field_number: usize, payload: &[u8]) -> Vec<u8> {
    let mut encoded = boundary_varint((field_number << 3) | 2);
    encoded.extend(boundary_varint(payload.len()));
    encoded.extend_from_slice(payload);
    encoded
}

fn boundary_vector(component_count: usize, packed: bool) -> Vec<u8> {
    let mut vector = Vec::new();
    if packed {
        vector = boundary_length_delimited(1, &vec![0_u8; component_count * size_of::<f32>()]);
    } else {
        vector.reserve(component_count * 5);
        for _ in 0..component_count {
            vector.push(0x0d);
            vector.extend_from_slice(&0.0_f32.to_le_bytes());
        }
    }
    boundary_length_delimited(15, &vector)
}

#[test]
fn canonical_client_vector_pins_branch_order_and_positive_zero_bits() {
    let (vectors, _) = fixture_sections();
    let fixture = vectors
        .get("CommandService.Execute:request:vector-canonical")
        .expect("canonical vector fixture");
    assert_eq!(fixture.message_type, "riffdb.v1.ExecuteCommandRequest");
    let request = v1::ExecuteCommandRequest::decode(fixture.bytes.as_slice()).expect("request");
    let Some(v1::value::Kind::VectorValue(vector)) =
        request.input.as_ref().and_then(|value| value.kind.as_ref())
    else {
        panic!("field 15 vector branch");
    };
    assert_eq!(
        vector
            .components
            .iter()
            .map(|component| component.to_bits())
            .collect::<Vec<_>>(),
        [0.0_f32, 1.5, -2.25]
            .into_iter()
            .map(f32::to_bits)
            .collect::<Vec<_>>()
    );
    assert_eq!(request.encode_to_vec(), fixture.bytes);
}

#[test]
fn checked_in_vector_wire_boundary_recipes_hit_every_strict_trigger() {
    let mut lines = VECTOR_WIRE_BOUNDARIES.lines();
    assert_eq!(lines.next(), Some("riffdb-vector-wire-boundaries-v1"));
    let mut observed = BTreeSet::new();
    for line in lines {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 4, "boundary fixture row");
        let id = fields[0];
        let encoding = fields[1];
        let bytes = match encoding {
            "packed" | "unpacked" => boundary_vector(
                fields[2].parse().expect("component count"),
                encoding == "packed",
            ),
            "literal" => decode_hex(fields[2]),
            other => panic!("unknown vector boundary encoding {other}"),
        };
        match fields[3] {
            "accepted-vector" => {
                let value = decode_value(&bytes).expect("accepted vector boundary");
                let Some(v1::value::Kind::VectorValue(vector)) = value.kind else {
                    panic!("vector branch");
                };
                assert_eq!(vector.components.len(), 4_096);
                assert!(
                    vector
                        .components
                        .iter()
                        .all(|component| component.to_bits() == 0.0_f32.to_bits())
                );
            }
            "accepted-null" => {
                let value = decode_value(&bytes).expect("unknown field remains ignorable");
                assert!(matches!(value.kind, Some(v1::value::Kind::NullValue(_))));
            }
            "preflight-limit" => assert_eq!(
                decode_value(&bytes),
                Err(ValueValidationError::PreflightLimitExceeded)
            ),
            "malformed" => assert_eq!(
                decode_value(&bytes),
                Err(ValueValidationError::MalformedEncoding)
            ),
            other => panic!("unknown vector boundary outcome {other}"),
        }
        assert!(observed.insert(id));
    }
    assert_eq!(
        observed,
        [
            "duplicate-oneof",
            "field-16-unknown",
            "malformed-packed",
            "packed-4096",
            "packed-4097",
            "unpacked-4096",
            "unpacked-4097",
        ]
        .into_iter()
        .collect()
    );
}

fn baseline_symbols() -> BTreeSet<String> {
    let mut lines = PRE_WP137_PUBLIC_SCHEMA_HASHES.lines();
    assert_eq!(lines.next(), Some("riffdb-public-schema-hashes-v1"));
    lines
        .map(|line| {
            let fields = line.split_whitespace().collect::<Vec<_>>();
            assert_eq!(fields.len(), 3);
            format!("{} {}", fields[0], fields[1])
        })
        .collect()
}

fn collect_messages<'a>(
    prefix: &str,
    messages: &'a [DescriptorProto],
    output: &mut Vec<(String, &'a DescriptorProto)>,
) {
    for message in messages {
        let name = format!("{prefix}.{}", message.name());
        output.push((name.clone(), message));
        collect_messages(&name, &message.nested_type, output);
    }
}

fn collect_enums<'a>(
    prefix: &str,
    enums: &'a [EnumDescriptorProto],
    messages: &'a [DescriptorProto],
    output: &mut Vec<(String, &'a EnumDescriptorProto)>,
) {
    output.extend(
        enums
            .iter()
            .map(|enumeration| (format!("{prefix}.{}", enumeration.name()), enumeration)),
    );
    for message in messages {
        let name = format!("{prefix}.{}", message.name());
        collect_enums(&name, &message.enum_type, &message.nested_type, output);
    }
}

fn descriptor_delta() -> (BTreeSet<String>, BTreeSet<String>) {
    let baseline = baseline_symbols();
    let descriptors = FileDescriptorSet::decode(PRODUCTION_FILE_DESCRIPTOR_SET)
        .expect("checked production descriptor set");
    let public_files = descriptors
        .file
        .iter()
        .filter(|file| file.package() == "riffdb.v1")
        .collect::<Vec<_>>();
    let mut enums = Vec::new();
    for file in &public_files {
        collect_enums(
            file.package(),
            &file.enum_type,
            &file.message_type,
            &mut enums,
        );
    }
    let enum_values = enums
        .into_iter()
        .flat_map(|(name, enumeration)| {
            let baseline = &baseline;
            enumeration.value.iter().filter_map(move |value| {
                let symbol = format!("enum-value {name}.{}", value.name());
                (!baseline.contains(&symbol))
                    .then(|| format!("enum-value {name} {} {}", value.number(), value.name()))
            })
        })
        .collect();

    let mut messages = Vec::new();
    for file in public_files {
        collect_messages(file.package(), &file.message_type, &mut messages);
    }
    let optional_fields = messages
        .into_iter()
        .flat_map(|(message_name, message)| {
            let baseline = &baseline;
            message.field.iter().filter_map(move |field| {
                let field_name = format!("{message_name}.{}", field.name());
                (field.proto3_optional() && !baseline.contains(&format!("field {field_name}")))
                    .then_some(field_name)
            })
        })
        .collect();
    (enum_values, optional_fields)
}

fn expected_enum_values() -> BTreeSet<String> {
    let mut values = [
        (
            "riffdb.v1.ExecutionLimitResource",
            0,
            "EXECUTION_LIMIT_RESOURCE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ExecutionLimitResource",
            1,
            "EXECUTION_LIMIT_RESOURCE_HIDDEN_WORK_CEILING",
        ),
        (
            "riffdb.v1.PrimaryFenceRefusal",
            0,
            "PRIMARY_FENCE_REFUSAL_UNSPECIFIED",
        ),
        (
            "riffdb.v1.PrimaryFenceRefusal",
            1,
            "PRIMARY_FENCE_REFUSAL_LINEAGE_MISMATCH",
        ),
        (
            "riffdb.v1.PrimaryFenceRefusal",
            2,
            "PRIMARY_FENCE_REFUSAL_REGISTRATION_MISSING_OR_STALE",
        ),
        (
            "riffdb.v1.PrimaryFenceRefusal",
            3,
            "PRIMARY_FENCE_REFUSAL_FENCE_CONFLICT",
        ),
        (
            "riffdb.v1.FollowerAdministrationRefusal",
            0,
            "FOLLOWER_ADMINISTRATION_REFUSAL_UNSPECIFIED",
        ),
        (
            "riffdb.v1.FollowerAdministrationRefusal",
            1,
            "FOLLOWER_ADMINISTRATION_REFUSAL_LINEAGE_MISMATCH",
        ),
        (
            "riffdb.v1.FollowerAdministrationRefusal",
            2,
            "FOLLOWER_ADMINISTRATION_REFUSAL_REGISTRATION_CONFLICT",
        ),
        (
            "riffdb.v1.FollowerAdministrationRefusal",
            3,
            "FOLLOWER_ADMINISTRATION_REFUSAL_REGISTRATION_MISSING_OR_STALE",
        ),
        (
            "riffdb.v1.FollowerAdministrationRefusal",
            4,
            "FOLLOWER_ADMINISTRATION_REFUSAL_EXPIRY_REACHED",
        ),
        (
            "riffdb.v1.FollowerAdministrationRefusal",
            5,
            "FOLLOWER_ADMINISTRATION_REFUSAL_CAPACITY_EXHAUSTED",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            0,
            "REPLICATION_REFUSAL_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            1,
            "REPLICATION_REFUSAL_FOREIGN_LINEAGE",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            2,
            "REPLICATION_REFUSAL_STALE_EPOCH",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            3,
            "REPLICATION_REFUSAL_HISTORY_PRUNED",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            4,
            "REPLICATION_REFUSAL_UNSUPPORTED_FORMAT",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            5,
            "REPLICATION_REFUSAL_UNSUPPORTED_CATALOG",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            6,
            "REPLICATION_REFUSAL_UNSUPPORTED_BOUNDS",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            7,
            "REPLICATION_REFUSAL_INVALID_POSITION",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            8,
            "REPLICATION_REFUSAL_CORRUPT_HISTORY",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            9,
            "REPLICATION_REFUSAL_UNAVAILABLE",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            10,
            "REPLICATION_REFUSAL_AUTHORIZATION_DENIED",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            11,
            "REPLICATION_REFUSAL_NOT_MEMBER",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            12,
            "REPLICATION_REFUSAL_NOT_DESIGNEE",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            13,
            "REPLICATION_REFUSAL_BOOTSTRAP_NOT_PERMITTED",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            14,
            "REPLICATION_REFUSAL_BEHIND_FORK_ANCHOR",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            15,
            "REPLICATION_REFUSAL_TRUNCATE_SUFFIX",
        ),
        (
            "riffdb.v1.ReplicationRefusal",
            16,
            "REPLICATION_REFUSAL_HISTORY_DIVERGED",
        ),
        (
            "riffdb.v1.CapabilityApplicationExportScope",
            0,
            "CAPABILITY_APPLICATION_EXPORT_SCOPE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.CapabilityApplicationExportScope",
            1,
            "CAPABILITY_APPLICATION_EXPORT_SCOPE_PRINCIPAL_FILTERED",
        ),
        (
            "riffdb.v1.CapabilityApplicationExportScope",
            2,
            "CAPABILITY_APPLICATION_EXPORT_SCOPE_WHOLE_APPLICATION",
        ),
        (
            "riffdb.v1.CapabilityApplicationReimportScope",
            0,
            "CAPABILITY_APPLICATION_REIMPORT_SCOPE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.CapabilityApplicationReimportScope",
            1,
            "CAPABILITY_APPLICATION_REIMPORT_SCOPE_PRINCIPAL_FILTERED",
        ),
        (
            "riffdb.v1.CapabilityApplicationReimportScope",
            2,
            "CAPABILITY_APPLICATION_REIMPORT_SCOPE_WHOLE_APPLICATION",
        ),
        (
            "riffdb.v1.ApplicationReimportPhase",
            0,
            "APPLICATION_REIMPORT_PHASE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationReimportPhase",
            1,
            "APPLICATION_REIMPORT_PHASE_APPLYING",
        ),
        (
            "riffdb.v1.ApplicationReimportPhase",
            2,
            "APPLICATION_REIMPORT_PHASE_RECONCILING",
        ),
        (
            "riffdb.v1.ApplicationReimportPhase",
            3,
            "APPLICATION_REIMPORT_PHASE_RECONCILED",
        ),
        (
            "riffdb.v1.ApplicationReimportPhase",
            4,
            "APPLICATION_REIMPORT_PHASE_CANCELLED",
        ),
        (
            "riffdb.v1.ApplicationReimportPhase",
            5,
            "APPLICATION_REIMPORT_PHASE_FAILED",
        ),
        (
            "riffdb.v1.ApplicationReimportFailure",
            0,
            "APPLICATION_REIMPORT_FAILURE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationReimportFailure",
            1,
            "APPLICATION_REIMPORT_FAILURE_AUTHORITY_CHANGED",
        ),
        (
            "riffdb.v1.ApplicationReimportFailure",
            2,
            "APPLICATION_REIMPORT_FAILURE_SOURCE_MISMATCH",
        ),
        (
            "riffdb.v1.ApplicationReimportFailure",
            3,
            "APPLICATION_REIMPORT_FAILURE_COMMAND_FAILED",
        ),
        (
            "riffdb.v1.ApplicationReimportFailure",
            4,
            "APPLICATION_REIMPORT_FAILURE_OBSERVATION_MISMATCH",
        ),
        (
            "riffdb.v1.ApplicationReimportFailure",
            5,
            "APPLICATION_REIMPORT_FAILURE_CANCELLED",
        ),
        (
            "riffdb.v1.ApplicationExportRecordClass",
            0,
            "APPLICATION_EXPORT_RECORD_CLASS_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationExportRecordClass",
            1,
            "APPLICATION_EXPORT_RECORD_CLASS_ENTITY",
        ),
        (
            "riffdb.v1.ApplicationExportRecordClass",
            2,
            "APPLICATION_EXPORT_RECORD_CLASS_EVENT",
        ),
        (
            "riffdb.v1.ApplicationExportRecordClass",
            3,
            "APPLICATION_EXPORT_RECORD_CLASS_PROVENANCE",
        ),
        (
            "riffdb.v1.ApplicationExportRecordClass",
            4,
            "APPLICATION_EXPORT_RECORD_CLASS_PUBLIC_AUDIT",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            0,
            "APPLICATION_EXPORT_PHASE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            1,
            "APPLICATION_EXPORT_PHASE_ACCEPTED",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            2,
            "APPLICATION_EXPORT_PHASE_EXPORTING",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            3,
            "APPLICATION_EXPORT_PHASE_COMPLETED",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            4,
            "APPLICATION_EXPORT_PHASE_CANCELLED",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            5,
            "APPLICATION_EXPORT_PHASE_EXPIRED",
        ),
        (
            "riffdb.v1.ApplicationExportPhase",
            6,
            "APPLICATION_EXPORT_PHASE_FAILED_CLOSED",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            0,
            "APPLICATION_EXPORT_FAILURE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            1,
            "APPLICATION_EXPORT_FAILURE_AUTHORITY_CHANGED",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            2,
            "APPLICATION_EXPORT_FAILURE_SNAPSHOT_UNAVAILABLE",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            3,
            "APPLICATION_EXPORT_FAILURE_SOURCE_INVALID",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            4,
            "APPLICATION_EXPORT_FAILURE_LEASE_EXPIRED",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            5,
            "APPLICATION_EXPORT_FAILURE_CANCELLED",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            6,
            "APPLICATION_EXPORT_FAILURE_LIMIT_EXCEEDED",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            7,
            "APPLICATION_EXPORT_FAILURE_INTERNAL",
        ),
        (
            "riffdb.v1.ApplicationExportFailure",
            8,
            "APPLICATION_EXPORT_FAILURE_WORKFLOW_NOT_QUIESCENT",
        ),
        (
            "riffdb.v1.ApplicationExportStartDisposition",
            0,
            "APPLICATION_EXPORT_START_DISPOSITION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationExportStartDisposition",
            1,
            "APPLICATION_EXPORT_START_DISPOSITION_ACCEPTED",
        ),
        (
            "riffdb.v1.ApplicationExportStartDisposition",
            2,
            "APPLICATION_EXPORT_START_DISPOSITION_ALREADY_ACCEPTED",
        ),
        (
            "riffdb.v1.ApplicationExportStartDisposition",
            3,
            "APPLICATION_EXPORT_START_DISPOSITION_TERMINAL",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            0,
            "CAPABILITY_ROW_POLICY_OPERATION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            1,
            "CAPABILITY_ROW_POLICY_OPERATION_READ",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            2,
            "CAPABILITY_ROW_POLICY_OPERATION_CREATE",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            3,
            "CAPABILITY_ROW_POLICY_OPERATION_UPDATE",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            4,
            "CAPABILITY_ROW_POLICY_OPERATION_DELETE",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            20,
            "CAPABILITY_PERMISSION_KIND_CHECK_AD_HOC_QUERY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            21,
            "CAPABILITY_PERMISSION_KIND_EXPLAIN_AD_HOC_QUERY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            22,
            "CAPABILITY_PERMISSION_KIND_EXECUTE_AD_HOC_QUERY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            23,
            "CAPABILITY_PERMISSION_KIND_EXPLAIN_NAMED_QUERY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            24,
            "CAPABILITY_PERMISSION_KIND_EXECUTE_NAMED_QUERY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            25,
            "CAPABILITY_PERMISSION_KIND_APPLICATION_ROLE_IDENTITY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            26,
            "CAPABILITY_PERMISSION_KIND_MIGRATE_CONTRACT",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            27,
            "CAPABILITY_PERMISSION_KIND_CONSUME_EVENT_STREAM",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            28,
            "CAPABILITY_PERMISSION_KIND_SEEK_EVENT_STREAM_CONSUMER",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            29,
            "CAPABILITY_PERMISSION_KIND_WATCH_NAMED_QUERY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            30,
            "CAPABILITY_PERMISSION_KIND_CONSUME_CONTEXTUAL_SUBSCRIPTION",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            31,
            "CAPABILITY_PERMISSION_KIND_INSTALL_APPLICATION",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            32,
            "CAPABILITY_PERMISSION_KIND_INSPECT_VECTOR_STATE",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            33,
            "CAPABILITY_PERMISSION_KIND_REPLICATE_CHANGELOG",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            34,
            "CAPABILITY_PERMISSION_KIND_FENCE_REPLICATION_PRIMARY",
        ),
        (
            "riffdb.v1.CapabilityPermissionKind",
            35,
            "CAPABILITY_PERMISSION_KIND_EXECUTE_SAGA",
        ),
        // Inherited-base completeness repair, not a WP-596 enum addition:
        // bac8c0db added this enum and its generated fixture rows before the
        // WP-596 base, but omitted them from this exhaustive expected set.
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            0,
            "CAPABILITY_ROW_POLICY_OPERATION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            1,
            "CAPABILITY_ROW_POLICY_OPERATION_READ",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            2,
            "CAPABILITY_ROW_POLICY_OPERATION_CREATE",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            3,
            "CAPABILITY_ROW_POLICY_OPERATION_UPDATE",
        ),
        (
            "riffdb.v1.CapabilityRowPolicyOperation",
            4,
            "CAPABILITY_ROW_POLICY_OPERATION_DELETE",
        ),
        (
            "riffdb.v1.ApplicationInstallationDriver",
            0,
            "APPLICATION_INSTALLATION_DRIVER_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationDriver",
            1,
            "APPLICATION_INSTALLATION_DRIVER_RUST",
        ),
        (
            "riffdb.v1.ApplicationInstallationDriver",
            2,
            "APPLICATION_INSTALLATION_DRIVER_TYPESCRIPT",
        ),
        (
            "riffdb.v1.ApplicationInstallationDriver",
            3,
            "APPLICATION_INSTALLATION_DRIVER_GO",
        ),
        (
            "riffdb.v1.ApplicationInstallationDriver",
            4,
            "APPLICATION_INSTALLATION_DRIVER_PYTHON",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            0,
            "APPLICATION_INSTALLATION_STAGE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            1,
            "APPLICATION_INSTALLATION_STAGE_PREFLIGHT",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            2,
            "APPLICATION_INSTALLATION_STAGE_CONTRACT",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            3,
            "APPLICATION_INSTALLATION_STAGE_MIGRATION",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            4,
            "APPLICATION_INSTALLATION_STAGE_QUERY_MODULES",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            5,
            "APPLICATION_INSTALLATION_STAGE_REACTIVE_MODULES",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            6,
            "APPLICATION_INSTALLATION_STAGE_ROLES",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            7,
            "APPLICATION_INSTALLATION_STAGE_CREDENTIALS",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            8,
            "APPLICATION_INSTALLATION_STAGE_DRIVER_PROOF",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            9,
            "APPLICATION_INSTALLATION_STAGE_SEEDS",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            10,
            "APPLICATION_INSTALLATION_STAGE_RECEIPT",
        ),
        (
            "riffdb.v1.ApplicationInstallationStage",
            11,
            "APPLICATION_INSTALLATION_STAGE_REIMPORT",
        ),
        (
            "riffdb.v1.ApplicationInstallationPhase",
            0,
            "APPLICATION_INSTALLATION_PHASE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationPhase",
            1,
            "APPLICATION_INSTALLATION_PHASE_RUNNING",
        ),
        (
            "riffdb.v1.ApplicationInstallationPhase",
            2,
            "APPLICATION_INSTALLATION_PHASE_PARTIAL",
        ),
        (
            "riffdb.v1.ApplicationInstallationPhase",
            3,
            "APPLICATION_INSTALLATION_PHASE_INSTALLED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            0,
            "APPLICATION_INSTALLATION_FAILURE_CODE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            1,
            "APPLICATION_INSTALLATION_FAILURE_CODE_LOCAL_ARTIFACT_MISMATCH",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            2,
            "APPLICATION_INSTALLATION_FAILURE_CODE_REMOTE_IDENTITY_MISMATCH",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            3,
            "APPLICATION_INSTALLATION_FAILURE_CODE_MIGRATION_GATE_REQUIRED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            4,
            "APPLICATION_INSTALLATION_FAILURE_CODE_ROLE_WIDENING_APPROVAL_REQUIRED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            5,
            "APPLICATION_INSTALLATION_FAILURE_CODE_CREDENTIAL_DESTINATION_OCCUPIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            6,
            "APPLICATION_INSTALLATION_FAILURE_CODE_DRIVER_PROOF_FAILED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            7,
            "APPLICATION_INSTALLATION_FAILURE_CODE_SEED_PARTIAL",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            8,
            "APPLICATION_INSTALLATION_FAILURE_CODE_AUTHORIZATION_DENIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            9,
            "APPLICATION_INSTALLATION_FAILURE_CODE_SERVICE_UNAVAILABLE",
        ),
        (
            "riffdb.v1.ApplicationInstallationFailureCode",
            10,
            "APPLICATION_INSTALLATION_FAILURE_CODE_REIMPORT_PARTIAL",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            0,
            "APPLICATION_INSTALLATION_NEXT_ACTION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            1,
            "APPLICATION_INSTALLATION_NEXT_ACTION_VALIDATE_LOCAL_ARTIFACTS",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            2,
            "APPLICATION_INSTALLATION_NEXT_ACTION_DEPLOY_CONTRACT",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            3,
            "APPLICATION_INSTALLATION_NEXT_ACTION_APPLY_MIGRATION",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            4,
            "APPLICATION_INSTALLATION_NEXT_ACTION_DEPLOY_QUERY_MODULES",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            5,
            "APPLICATION_INSTALLATION_NEXT_ACTION_DEPLOY_REACTIVE_MODULES",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            6,
            "APPLICATION_INSTALLATION_NEXT_ACTION_RECONCILE_ROLES",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            7,
            "APPLICATION_INSTALLATION_NEXT_ACTION_ROTATE_CREDENTIALS",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            8,
            "APPLICATION_INSTALLATION_NEXT_ACTION_PROVE_DRIVERS",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            9,
            "APPLICATION_INSTALLATION_NEXT_ACTION_RUN_SEEDS",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            10,
            "APPLICATION_INSTALLATION_NEXT_ACTION_SEAL_RECEIPT",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            11,
            "APPLICATION_INSTALLATION_NEXT_ACTION_NONE",
        ),
        (
            "riffdb.v1.ApplicationInstallationNextAction",
            12,
            "APPLICATION_INSTALLATION_NEXT_ACTION_REIMPORT_APPLICATION",
        ),
        (
            "riffdb.v1.ContextualQueryCardinality",
            0,
            "CONTEXTUAL_QUERY_CARDINALITY_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContextualQueryCardinality",
            1,
            "CONTEXTUAL_QUERY_CARDINALITY_ONE",
        ),
        (
            "riffdb.v1.ContextualQueryCardinality",
            2,
            "CONTEXTUAL_QUERY_CARDINALITY_MAYBE",
        ),
        (
            "riffdb.v1.ContextualQueryCardinality",
            3,
            "CONTEXTUAL_QUERY_CARDINALITY_MANY",
        ),
        (
            "riffdb.v1.ContractMigrationApplyConfirmation",
            0,
            "CONTRACT_MIGRATION_APPLY_CONFIRMATION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContractMigrationApplyConfirmation",
            1,
            "CONTRACT_MIGRATION_APPLY_CONFIRMATION_ALLOW_APPLY_CONTRACT_MIGRATION",
        ),
        (
            "riffdb.v1.CutoverPrepareRefusalClass",
            0,
            "CUTOVER_PREPARE_REFUSAL_CLASS_UNSPECIFIED",
        ),
        (
            "riffdb.v1.CutoverPrepareRefusalClass",
            1,
            "CUTOVER_PREPARE_REFUSAL_CLASS_TRIAL_FAILED",
        ),
        (
            "riffdb.v1.CutoverPrepareRefusalClass",
            2,
            "CUTOVER_PREPARE_REFUSAL_CLASS_VOTE_ABOVE_STREAM_EPOCH",
        ),
        (
            "riffdb.v1.CutoverPrepareRefusalClass",
            3,
            "CUTOVER_PREPARE_REFUSAL_CLASS_NOT_AT_PREDECESSOR",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            0,
            "CONTRACT_MIGRATION_FAILURE_CLASS_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            1,
            "CONTRACT_MIGRATION_FAILURE_CLASS_ARTIFACT_MISMATCH",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            2,
            "CONTRACT_MIGRATION_FAILURE_CLASS_INVALID_PREDECESSOR",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            3,
            "CONTRACT_MIGRATION_FAILURE_CLASS_PENDING_ADMISSION",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            4,
            "CONTRACT_MIGRATION_FAILURE_CLASS_CAPACITY_EXHAUSTED",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            5,
            "CONTRACT_MIGRATION_FAILURE_CLASS_DISK_UNAVAILABLE",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            6,
            "CONTRACT_MIGRATION_FAILURE_CLASS_STAGE_CORRUPT",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            7,
            "CONTRACT_MIGRATION_FAILURE_CLASS_PUBLICATION_UNCERTAIN",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            8,
            "CONTRACT_MIGRATION_FAILURE_CLASS_PUBLISHED_VALIDATION_FAILED",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            9,
            "CONTRACT_MIGRATION_FAILURE_CLASS_ROLLBACK_FAILED",
        ),
        (
            "riffdb.v1.ContractMigrationFailureClass",
            10,
            "CONTRACT_MIGRATION_FAILURE_CLASS_OPERATOR_ABORTED",
        ),
        (
            "riffdb.v1.ContractMigrationOperationKind",
            0,
            "CONTRACT_MIGRATION_OPERATION_KIND_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContractMigrationOperationKind",
            1,
            "CONTRACT_MIGRATION_OPERATION_KIND_CHECK",
        ),
        (
            "riffdb.v1.ContractMigrationOperationKind",
            2,
            "CONTRACT_MIGRATION_OPERATION_KIND_APPLY",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            0,
            "CONTRACT_MIGRATION_PHASE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            1,
            "CONTRACT_MIGRATION_PHASE_ACCEPTED",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            2,
            "CONTRACT_MIGRATION_PHASE_DRAINING",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            3,
            "CONTRACT_MIGRATION_PHASE_PREFLIGHT",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            4,
            "CONTRACT_MIGRATION_PHASE_BACKUP_PUBLISHED",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            5,
            "CONTRACT_MIGRATION_PHASE_STAGING",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            6,
            "CONTRACT_MIGRATION_PHASE_TRANSFORMING",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            7,
            "CONTRACT_MIGRATION_PHASE_REBUILDING_PROJECTIONS",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            8,
            "CONTRACT_MIGRATION_PHASE_VALIDATING_STAGE",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            9,
            "CONTRACT_MIGRATION_PHASE_PUBLISHING",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            10,
            "CONTRACT_MIGRATION_PHASE_VALIDATING_PUBLISHED",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            11,
            "CONTRACT_MIGRATION_PHASE_ROLLING_BACK",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            12,
            "CONTRACT_MIGRATION_PHASE_SUCCEEDED",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            13,
            "CONTRACT_MIGRATION_PHASE_FAILED_CLOSED",
        ),
        (
            "riffdb.v1.ContractMigrationPhase",
            14,
            "CONTRACT_MIGRATION_PHASE_FAILED_ROLLED_BACK",
        ),
        (
            "riffdb.v1.ContractMigrationStartDisposition",
            0,
            "CONTRACT_MIGRATION_START_DISPOSITION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContractMigrationStartDisposition",
            1,
            "CONTRACT_MIGRATION_START_DISPOSITION_ACCEPTED",
        ),
        (
            "riffdb.v1.ContractMigrationStartDisposition",
            2,
            "CONTRACT_MIGRATION_START_DISPOSITION_ALREADY_ACCEPTED",
        ),
        (
            "riffdb.v1.ContractMigrationStartDisposition",
            3,
            "CONTRACT_MIGRATION_START_DISPOSITION_TERMINAL",
        ),
        (
            "riffdb.v1.ContractMigrationStartDisposition",
            4,
            "CONTRACT_MIGRATION_START_DISPOSITION_ALREADY_APPLIED",
        ),
        (
            "riffdb.v1.ContractMigrationStartDisposition",
            5,
            "CONTRACT_MIGRATION_START_DISPOSITION_BUSY",
        ),
        (
            "riffdb.v1.ContractCompatibilityClass",
            0,
            "CONTRACT_COMPATIBILITY_CLASS_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ContractCompatibilityClass",
            1,
            "CONTRACT_COMPATIBILITY_CLASS_COMPATIBLE",
        ),
        (
            "riffdb.v1.ContractCompatibilityClass",
            2,
            "CONTRACT_COMPATIBILITY_CLASS_REQUIRES_EXPLICIT_VERSION",
        ),
        (
            "riffdb.v1.ContractCompatibilityClass",
            3,
            "CONTRACT_COMPATIBILITY_CLASS_INCOMPATIBLE",
        ),
        (
            "riffdb.v1.ContractCompatibilityClass",
            4,
            "CONTRACT_COMPATIBILITY_CLASS_REQUIRES_MIGRATION",
        ),
        (
            "riffdb.v1.DiscoveryRepresentation",
            0,
            "DISCOVERY_REPRESENTATION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.DiscoveryRepresentation",
            1,
            "DISCOVERY_REPRESENTATION_FULL",
        ),
        (
            "riffdb.v1.DiscoveryRepresentation",
            2,
            "DISCOVERY_REPRESENTATION_COMPACT_OBSERVATION",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            0,
            "EVENT_CONSUMER_MUTATION_RESULT_UNSPECIFIED",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            1,
            "EVENT_CONSUMER_MUTATION_RESULT_APPLIED",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            2,
            "EVENT_CONSUMER_MUTATION_RESULT_STATE_CHANGED",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            3,
            "EVENT_CONSUMER_MUTATION_RESULT_NOT_FOUND",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            4,
            "EVENT_CONSUMER_MUTATION_RESULT_OUTSTANDING_LEASE",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            5,
            "EVENT_CONSUMER_MUTATION_RESULT_STALE_LEASE",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            6,
            "EVENT_CONSUMER_MUTATION_RESULT_LEASE_EXPIRED",
        ),
        (
            "riffdb.v1.EventConsumerMutationResult",
            7,
            "EVENT_CONSUMER_MUTATION_RESULT_ALREADY_RESOLVED",
        ),
        (
            "riffdb.v1.EventConsumerPullDisposition",
            0,
            "EVENT_CONSUMER_PULL_DISPOSITION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.EventConsumerPullDisposition",
            1,
            "EVENT_CONSUMER_PULL_DISPOSITION_READY",
        ),
        (
            "riffdb.v1.EventConsumerPullDisposition",
            2,
            "EVENT_CONSUMER_PULL_DISPOSITION_WAIT_TIMED_OUT",
        ),
        (
            "riffdb.v1.EventConsumerPullDisposition",
            3,
            "EVENT_CONSUMER_PULL_DISPOSITION_BOUNDED_PROGRESS",
        ),
        (
            "riffdb.v1.EventPageDisposition",
            0,
            "EVENT_PAGE_DISPOSITION_UNSPECIFIED",
        ),
        (
            "riffdb.v1.EventPageDisposition",
            1,
            "EVENT_PAGE_DISPOSITION_PAGE",
        ),
        (
            "riffdb.v1.EventPageDisposition",
            2,
            "EVENT_PAGE_DISPOSITION_BOUNDED_PROGRESS",
        ),
        (
            "riffdb.v1.ExecutionFailureCode",
            3,
            "EXECUTION_FAILURE_CODE_UNIQUE_CONFLICT",
        ),
        ("riffdb.v1.FixedToolKind", 0, "FIXED_TOOL_KIND_UNSPECIFIED"),
        (
            "riffdb.v1.FixedToolKind",
            1,
            "FIXED_TOOL_KIND_VALIDATE_CONTRACT",
        ),
        (
            "riffdb.v1.FixedToolKind",
            2,
            "FIXED_TOOL_KIND_GET_ACTIVE_CONTRACT",
        ),
        (
            "riffdb.v1.FixedToolKind",
            3,
            "FIXED_TOOL_KIND_EXPLAIN_COMMAND",
        ),
        (
            "riffdb.v1.FixedToolKind",
            4,
            "FIXED_TOOL_KIND_DEPLOY_CONTRACT",
        ),
        (
            "riffdb.v1.FixedToolKind",
            5,
            "FIXED_TOOL_KIND_RESOLVE_COMMAND_OUTCOME",
        ),
        ("riffdb.v1.FixedToolKind", 6, "FIXED_TOOL_KIND_GET_ENTITY"),
        ("riffdb.v1.FixedToolKind", 7, "FIXED_TOOL_KIND_SCAN_INDEX"),
        ("riffdb.v1.FixedToolKind", 8, "FIXED_TOOL_KIND_GET_COMMIT"),
        ("riffdb.v1.FixedToolKind", 9, "FIXED_TOOL_KIND_SCAN_COMMITS"),
        (
            "riffdb.v1.FixedToolKind",
            10,
            "FIXED_TOOL_KIND_TRACE_PROVENANCE",
        ),
        (
            "riffdb.v1.FixedToolKind",
            11,
            "FIXED_TOOL_KIND_QUERY_PROJECTION",
        ),
        (
            "riffdb.v1.FixedToolKind",
            12,
            "FIXED_TOOL_KIND_GET_PROJECTION_STATUS",
        ),
        (
            "riffdb.v1.FixedToolKind",
            13,
            "FIXED_TOOL_KIND_LIST_PENDING_OUTBOX_DELIVERIES",
        ),
        ("riffdb.v1.FixedToolKind", 14, "FIXED_TOOL_KIND_GET_HEALTH"),
        (
            "riffdb.v1.FixedToolKind",
            15,
            "FIXED_TOOL_KIND_DESCRIBE_CONTRACT",
        ),
        ("riffdb.v1.FixedToolKind", 16, "FIXED_TOOL_KIND_CHECK_QUERY"),
        (
            "riffdb.v1.FixedToolKind",
            17,
            "FIXED_TOOL_KIND_EXPLAIN_QUERY",
        ),
        (
            "riffdb.v1.FixedToolKind",
            18,
            "FIXED_TOOL_KIND_EXECUTE_QUERY",
        ),
        ("riffdb.v1.FixedToolKind", 19, "FIXED_TOOL_KIND_RUN_COMMAND"),
        ("riffdb.v1.FixedToolKind", 20, "FIXED_TOOL_KIND_EVENT_NEXT"),
        ("riffdb.v1.FixedToolKind", 21, "FIXED_TOOL_KIND_EVENT_ACK"),
        ("riffdb.v1.FixedToolKind", 22, "FIXED_TOOL_KIND_EVENT_NACK"),
        ("riffdb.v1.FixedToolKind", 23, "FIXED_TOOL_KIND_EVENT_SEEK"),
        (
            "riffdb.v1.FixedToolKind",
            24,
            "FIXED_TOOL_KIND_EVENT_STATUS",
        ),
        ("riffdb.v1.FixedToolKind", 25, "FIXED_TOOL_KIND_QUERY_WATCH"),
        (
            "riffdb.v1.FixedToolKind",
            26,
            "FIXED_TOOL_KIND_CONTEXTUAL_NEXT",
        ),
        (
            "riffdb.v1.FixedToolKind",
            27,
            "FIXED_TOOL_KIND_CONTEXTUAL_ACK",
        ),
        (
            "riffdb.v1.FixedToolKind",
            28,
            "FIXED_TOOL_KIND_CONTEXTUAL_NACK",
        ),
        (
            "riffdb.v1.FixedToolKind",
            29,
            "FIXED_TOOL_KIND_CONTEXTUAL_STATUS",
        ),
        (
            "riffdb.v1.FixedToolKind",
            30,
            "FIXED_TOOL_KIND_CONTEXTUAL_REACT",
        ),
        (
            "riffdb.v1.FixedToolKind",
            31,
            "FIXED_TOOL_KIND_INSPECT_VECTOR_STATE",
        ),
        (
            "riffdb.v1.HealthComponentKind",
            6,
            "HEALTH_COMPONENT_KIND_VECTOR_STALENESS",
        ),
        (
            "riffdb.v1.HealthComponentKind",
            7,
            "HEALTH_COMPONENT_KIND_REPLICATION",
        ),
        (
            "riffdb.v1.HealthComponentKind",
            8,
            "HEALTH_COMPONENT_KIND_PROMOTION_RECEIPT",
        ),
        (
            "riffdb.v1.HealthComponentKind",
            9,
            "HEALTH_COMPONENT_KIND_ARCHIVE",
        ),
        (
            "riffdb.v1.PromotionReceiptFinding",
            0,
            "PROMOTION_RECEIPT_FINDING_UNSPECIFIED",
        ),
        (
            "riffdb.v1.PromotionReceiptFinding",
            1,
            "PROMOTION_RECEIPT_FINDING_PROMOTION_RECEIPT_MISSING",
        ),
        (
            "riffdb.v1.PromotionReceiptFinding",
            2,
            "PROMOTION_RECEIPT_FINDING_ACKNOWLEDGED",
        ),
        (
            "riffdb.v1.ClusterAcknowledgementMode",
            0,
            "CLUSTER_ACKNOWLEDGEMENT_MODE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ClusterAcknowledgementMode",
            1,
            "CLUSTER_ACKNOWLEDGEMENT_MODE_LOCAL",
        ),
        (
            "riffdb.v1.ClusterAcknowledgementMode",
            2,
            "CLUSTER_ACKNOWLEDGEMENT_MODE_QUORUM",
        ),
        ("riffdb.v1.ClusterRefusal", 0, "CLUSTER_REFUSAL_UNSPECIFIED"),
        (
            "riffdb.v1.ClusterRefusal",
            1,
            "CLUSTER_REFUSAL_NOT_CONFIGURED",
        ),
        ("riffdb.v1.ClusterRefusal", 2, "CLUSTER_REFUSAL_NOT_LEADER"),
        ("riffdb.v1.ClusterRefusal", 3, "CLUSTER_REFUSAL_IN_PROGRESS"),
        (
            "riffdb.v1.ClusterRefusal",
            4,
            "CLUSTER_REFUSAL_ALREADY_MEMBER",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            5,
            "CLUSTER_REFUSAL_INVALID_RECORD",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            6,
            "CLUSTER_REFUSAL_UNKNOWN_MEMBER",
        ),
        ("riffdb.v1.ClusterRefusal", 7, "CLUSTER_REFUSAL_NOT_LEARNER"),
        ("riffdb.v1.ClusterRefusal", 8, "CLUSTER_REFUSAL_NOT_VOTER"),
        (
            "riffdb.v1.ClusterRefusal",
            9,
            "CLUSTER_REFUSAL_LEARNER_BEHIND",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            10,
            "CLUSTER_REFUSAL_REMOVES_DESIGNATED_PRIMARY",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            11,
            "CLUSTER_REFUSAL_ACKNOWLEDGEMENT_OUT_OF_RANGE",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            12,
            "CLUSTER_REFUSAL_LIMIT_EXCEEDED",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            13,
            "CLUSTER_REFUSAL_CUTOVER_UNSETTLED",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            14,
            "CLUSTER_REFUSAL_BARRIER_NOT_COVERED",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            15,
            "CLUSTER_REFUSAL_INVALID_POLICY",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            16,
            "CLUSTER_REFUSAL_ALREADY_INITIALISED",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            17,
            "CLUSTER_REFUSAL_TARGET_BEHIND",
        ),
        ("riffdb.v1.ClusterRefusal", 18, "CLUSTER_REFUSAL_DESIGNATED"),
        (
            "riffdb.v1.ClusterRefusal",
            19,
            "CLUSTER_REFUSAL_NO_MAJORITY",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            20,
            "CLUSTER_REFUSAL_TARGET_NOT_FRONTIER",
        ),
        (
            "riffdb.v1.ClusterRefusal",
            21,
            "CLUSTER_REFUSAL_LOSS_NOT_ACCEPTED",
        ),
        (
            "riffdb.v1.PromotionReceiptLossAcknowledgement",
            0,
            "PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_UNSPECIFIED",
        ),
        (
            "riffdb.v1.PromotionReceiptLossAcknowledgement",
            1,
            "PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_ACKNOWLEDGED",
        ),
        (
            "riffdb.v1.PromotionReceiptLossAcknowledgement",
            2,
            "PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_ALREADY_ACKNOWLEDGED",
        ),
        (
            "riffdb.v1.PromotionReceiptLossAcknowledgement",
            3,
            "PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_RECEIPT_PRESENT",
        ),
        (
            "riffdb.v1.PromotionReceiptLossAcknowledgement",
            4,
            "PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_NO_RETIRED_PROMOTION",
        ),
        (
            "riffdb.v1.PromotionReceiptLossAcknowledgement",
            5,
            "PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_REFUSED_LEDGER_CONFLICT",
        ),
        (
            "riffdb.v1.StorageScrubHealthState",
            0,
            "STORAGE_SCRUB_HEALTH_STATE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.StorageScrubHealthState",
            1,
            "STORAGE_SCRUB_HEALTH_STATE_PENDING",
        ),
        (
            "riffdb.v1.StorageScrubHealthState",
            2,
            "STORAGE_SCRUB_HEALTH_STATE_RUNNING",
        ),
        (
            "riffdb.v1.StorageScrubHealthState",
            3,
            "STORAGE_SCRUB_HEALTH_STATE_COMPLETE",
        ),
        (
            "riffdb.v1.StorageScrubHealthState",
            4,
            "STORAGE_SCRUB_HEALTH_STATE_FAILED",
        ),
        (
            "riffdb.v1.StorageScrubHealthState",
            5,
            "STORAGE_SCRUB_HEALTH_STATE_CANCELLED",
        ),
        (
            "riffdb.v1.ReplicationRole",
            0,
            "REPLICATION_ROLE_UNSPECIFIED",
        ),
        ("riffdb.v1.ReplicationRole", 1, "REPLICATION_ROLE_PRIMARY"),
        ("riffdb.v1.ReplicationRole", 2, "REPLICATION_ROLE_FOLLOWER"),
        (
            "riffdb.v1.OutboxDeliveryState",
            0,
            "OUTBOX_DELIVERY_STATE_UNSPECIFIED",
        ),
        (
            "riffdb.v1.OutboxDeliveryState",
            1,
            "OUTBOX_DELIVERY_STATE_PENDING",
        ),
        (
            "riffdb.v1.OutboxDeliveryState",
            2,
            "OUTBOX_DELIVERY_STATE_RETRY_SCHEDULED",
        ),
        (
            "riffdb.v1.OutboxDeliveryState",
            3,
            "OUTBOX_DELIVERY_STATE_DELIVERING",
        ),
        (
            "riffdb.v1.OutboxDeliveryState",
            4,
            "OUTBOX_DELIVERY_STATE_DEAD_LETTER",
        ),
        (
            "riffdb.v1.PublicErrorKind",
            10,
            "PUBLIC_ERROR_KIND_HISTORY_INCARNATION_MISMATCH",
        ),
        (
            "riffdb.v1.PublicErrorKind",
            11,
            "PUBLIC_ERROR_KIND_OVERLOADED",
        ),
        (
            "riffdb.v1.PublicErrorKind",
            12,
            "PUBLIC_ERROR_KIND_HISTORY_PRUNED",
        ),
        (
            "riffdb.v1.PublicErrorKind",
            13,
            "PUBLIC_ERROR_KIND_FOLLOWER_MODE",
        ),
        (
            "riffdb.v1.PublicErrorKind",
            14,
            "PUBLIC_ERROR_KIND_PRIMARY_FENCED",
        ),
        (
            "riffdb.v1.PublicErrorKind",
            15,
            "PUBLIC_ERROR_KIND_STORAGE_CAPACITY_EXHAUSTED",
        ),
        (
            "riffdb.v1.ResourceDiscoveryKind",
            0,
            "RESOURCE_DISCOVERY_KIND_UNSPECIFIED",
        ),
        (
            "riffdb.v1.ResourceDiscoveryKind",
            1,
            "RESOURCE_DISCOVERY_KIND_ALL",
        ),
        (
            "riffdb.v1.ResourceDiscoveryKind",
            2,
            "RESOURCE_DISCOVERY_KIND_CONCRETE",
        ),
        (
            "riffdb.v1.ResourceDiscoveryKind",
            3,
            "RESOURCE_DISCOVERY_KIND_TEMPLATE",
        ),
        // ADR-0050 backup-name amendment decision 3.
        (
            "riffdb.v1.ValidationCode",
            9,
            "VALIDATION_CODE_ALREADY_EXISTS",
        ),
        ("riffdb.v1.ValidationCode", 10, "VALIDATION_CODE_NOT_FOUND"),
        ("riffdb.v1.ValidationCode", 11, "VALIDATION_CODE_RETIRED"),
        // ADR-0392 Decision 7.
        (
            "riffdb.v1.ProjectionFailureCode",
            7,
            "PROJECTION_FAILURE_CODE_SOURCE_UNAVAILABLE",
        ),
    ]
    .into_iter()
    .map(|(enumeration, number, name)| format!("enum-value {enumeration} {number} {name}"))
    .collect::<BTreeSet<_>>();
    for (enumeration, names) in [
        (
            "riffdb.v1.ApplicationSessionOperationKind",
            &[
                "APPLICATION_SESSION_OPERATION_KIND_UNSPECIFIED",
                "APPLICATION_SESSION_OPERATION_KIND_COMMAND",
                "APPLICATION_SESSION_OPERATION_KIND_QUERY",
            ][..],
        ),
        (
            "riffdb.v1.ApplicationSessionCancellationDisposition",
            &[
                "APPLICATION_SESSION_CANCELLATION_DISPOSITION_UNSPECIFIED",
                "APPLICATION_SESSION_CANCELLATION_DISPOSITION_QUERY_CANCELLED",
                "APPLICATION_SESSION_CANCELLATION_DISPOSITION_COMMAND_OUTCOME_UNKNOWN",
                "APPLICATION_SESSION_CANCELLATION_DISPOSITION_NOT_LIVE",
            ][..],
        ),
        (
            "riffdb.v1.OfflineMaintenanceOperationKind",
            &[
                "OFFLINE_MAINTENANCE_OPERATION_KIND_UNSPECIFIED",
                "OFFLINE_MAINTENANCE_OPERATION_KIND_CREATE_BACKUP",
                "OFFLINE_MAINTENANCE_OPERATION_KIND_RESTORE_BACKUP",
                "OFFLINE_MAINTENANCE_OPERATION_KIND_RETIRE_BACKUP",
                "OFFLINE_MAINTENANCE_OPERATION_KIND_STORAGE_SCRUB",
            ][..],
        ),
        (
            "riffdb.v1.OnlineContractMigrationPhase",
            &[
                "ONLINE_CONTRACT_MIGRATION_PHASE_UNSPECIFIED",
                "ONLINE_CONTRACT_MIGRATION_PHASE_SNAPSHOTTING",
                "ONLINE_CONTRACT_MIGRATION_PHASE_BACKFILLING",
                "ONLINE_CONTRACT_MIGRATION_PHASE_PAUSED",
                "ONLINE_CONTRACT_MIGRATION_PHASE_CATCHING_UP",
                "ONLINE_CONTRACT_MIGRATION_PHASE_CUTTING_OVER",
                "ONLINE_CONTRACT_MIGRATION_PHASE_COMPLETE",
                "ONLINE_CONTRACT_MIGRATION_PHASE_FAILED_CLOSED",
                "ONLINE_CONTRACT_MIGRATION_PHASE_ABORTED",
                "ONLINE_CONTRACT_MIGRATION_PHASE_PROPOSED",
                "ONLINE_CONTRACT_MIGRATION_PHASE_ACTIVATING",
            ][..],
        ),
        (
            "riffdb.v1.OnlineContractMigrationWithdrawal",
            &[
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_UNSPECIFIED",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_DEADLINE",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_PREPARE_REFUSED",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_PAUSED",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_ABORTED",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_MEMBERSHIP_CHANGE",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_RESTART",
                "ONLINE_CONTRACT_MIGRATION_WITHDRAWAL_SUPERSEDED",
            ][..],
        ),
        (
            "riffdb.v1.OfflineMaintenanceReplacementConfirmation",
            &[
                "OFFLINE_MAINTENANCE_REPLACEMENT_CONFIRMATION_UNSPECIFIED",
                "OFFLINE_MAINTENANCE_REPLACEMENT_CONFIRMATION_ALLOW_REPLACE_NONEMPTY_TARGET",
            ][..],
        ),
        (
            "riffdb.v1.MaintenanceHolderKind",
            &[
                "MAINTENANCE_HOLDER_KIND_UNSPECIFIED",
                "MAINTENANCE_HOLDER_KIND_ONLINE_BACKUP",
                "MAINTENANCE_HOLDER_KIND_ONLINE_SCRUB",
                "MAINTENANCE_HOLDER_KIND_ONLINE_RESTORE",
                "MAINTENANCE_HOLDER_KIND_OFFLINE_MAINTENANCE",
                "MAINTENANCE_HOLDER_KIND_CONTRACT_MIGRATION",
                "MAINTENANCE_HOLDER_KIND_PROMOTION",
                "MAINTENANCE_HOLDER_KIND_DEMOTION",
                "MAINTENANCE_HOLDER_KIND_STARTUP_OR_RECOVERY",
            ][..],
        ),
        (
            "riffdb.v1.OfflineMaintenanceStartDisposition",
            &[
                "OFFLINE_MAINTENANCE_START_DISPOSITION_UNSPECIFIED",
                "OFFLINE_MAINTENANCE_START_DISPOSITION_ACCEPTED",
                "OFFLINE_MAINTENANCE_START_DISPOSITION_ALREADY_ACCEPTED",
                "OFFLINE_MAINTENANCE_START_DISPOSITION_TERMINAL",
                "OFFLINE_MAINTENANCE_START_DISPOSITION_BUSY",
            ][..],
        ),
        (
            "riffdb.v1.OfflineMaintenancePhase",
            &[
                "OFFLINE_MAINTENANCE_PHASE_UNSPECIFIED",
                "OFFLINE_MAINTENANCE_PHASE_ACCEPTED",
                "OFFLINE_MAINTENANCE_PHASE_DRAINING",
                "OFFLINE_MAINTENANCE_PHASE_OFFLINE",
                "OFFLINE_MAINTENANCE_PHASE_ARTIFACT_PUBLISHED",
                "OFFLINE_MAINTENANCE_PHASE_VALIDATING",
                "OFFLINE_MAINTENANCE_PHASE_SUCCEEDED",
                "OFFLINE_MAINTENANCE_PHASE_FAILED_CLOSED",
            ][..],
        ),
        (
            "riffdb.v1.OfflineMaintenanceFailureClass",
            &[
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_UNSPECIFIED",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_QUIESCENCE_FAILED",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_ARTIFACT_UNAVAILABLE",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_ARTIFACT_INVALID",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_STAGED_AUTHORIZATION_FAILED",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_STORAGE_UNAVAILABLE",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_VALIDATION_FAILED",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_RECEIPT_UNAVAILABLE",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_INTERNAL_FAILURE",
                "OFFLINE_MAINTENANCE_FAILURE_CLASS_UNSUPPORTED_FORMAT",
            ][..],
        ),
        (
            "riffdb.v1.OfflineMaintenanceFormatAction",
            &[
                "OFFLINE_MAINTENANCE_FORMAT_ACTION_UNSPECIFIED",
                "OFFLINE_MAINTENANCE_FORMAT_ACTION_CREATE_NEW_DATABASE",
                "OFFLINE_MAINTENANCE_FORMAT_ACTION_USE_NEWER_RELEASE",
            ][..],
        ),
        (
            "riffdb.v1.LiveQueryResultCardinality",
            &[
                "LIVE_QUERY_RESULT_CARDINALITY_UNSPECIFIED",
                "LIVE_QUERY_RESULT_CARDINALITY_ONE",
                "LIVE_QUERY_RESULT_CARDINALITY_MAYBE",
                "LIVE_QUERY_RESULT_CARDINALITY_MANY",
            ][..],
        ),
        (
            "riffdb.v1.LiveQueryResetReason",
            &[
                "LIVE_QUERY_RESET_REASON_UNSPECIFIED",
                "LIVE_QUERY_RESET_REASON_OUTCOME_CHANGED",
                "LIVE_QUERY_RESET_REASON_DIFF_LIMIT_EXCEEDED",
                "LIVE_QUERY_RESET_REASON_DEFINITION_CHANGED",
                "LIVE_QUERY_RESET_REASON_HISTORY_CHANGED",
                "LIVE_QUERY_RESET_REASON_CURSOR_EXPIRED",
            ][..],
        ),
        (
            "riffdb.v1.LiveQueryTerminalReason",
            &[
                "LIVE_QUERY_TERMINAL_REASON_UNSPECIFIED",
                "LIVE_QUERY_TERMINAL_REASON_AUTHORIZATION_CHANGED",
                "LIVE_QUERY_TERMINAL_REASON_BUFFER_PRESSURE",
                "LIVE_QUERY_TERMINAL_REASON_LIFETIME_EXPIRED",
                "LIVE_QUERY_TERMINAL_REASON_SERVICE_UNAVAILABLE",
                "LIVE_QUERY_TERMINAL_REASON_INTEGRITY_FAILURE",
                "LIVE_QUERY_TERMINAL_REASON_DEFINITION_CHANGED",
            ][..],
        ),
        (
            "riffdb.v1.ProjectionSourceFindingKind",
            &[
                "PROJECTION_SOURCE_FINDING_KIND_UNSPECIFIED",
                "PROJECTION_SOURCE_FINDING_KIND_SELECTED_SOURCE_BUDGET_EXCEEDED",
                "PROJECTION_SOURCE_FINDING_KIND_TOTAL_SOURCE_TABLE_BUDGET_EXCEEDED",
                "PROJECTION_SOURCE_FINDING_KIND_SOURCE_UNAVAILABLE",
            ][..],
        ),
    ] {
        for (number, name) in names.iter().enumerate() {
            assert!(values.insert(format!("enum-value {enumeration} {number} {name}")));
        }
    }
    values
}

fn expected_optional_registry() -> BTreeSet<String> {
    [
        (
            "riffdb.v1.AuthenticatedHealth.storage_scrub",
            "AdminService.Health:response:authenticated",
            "AdminService.Health:response:scrub-failed",
        ),
        (
            "riffdb.v1.StorageScrubHealth.incident_id",
            "AdminService.Health:response:scrub-complete",
            "AdminService.Health:response:scrub-failed",
        ),
        (
            "riffdb.v1.HealthComponent.promotion_receipt",
            "AdminService.Health:response:authenticated",
            "AdminService.Health:response:promotion-receipt-missing",
        ),
        (
            "riffdb.v1.RegisterFollowerRequest.expires_at_application_sequence",
            "AdminService.RegisterFollower:request:no-expiry",
            "AdminService.RegisterFollower:request:configured-expiry",
        ),
        (
            "riffdb.v1.RestoreArchivedBackupRequest.stop_at_sequence",
            "AdminService.RestoreArchivedBackup:request:last-archived",
            "AdminService.RestoreArchivedBackup:request:at-sequence",
        ),
        (
            "riffdb.v1.ArchiveRestoreObservation.stop_at_sequence",
            "AdminService.RestoreArchivedBackup:response:last-archived",
            "AdminService.RestoreArchivedBackup:response:at-sequence",
        ),
        (
            "riffdb.v1.ReplicationStatistics.registered_followers",
            "AdminService.Stats:response:replication-unknown",
            "AdminService.Stats:response:replication-primary",
        ),
        (
            "riffdb.v1.ReplicationStatistics.application_lag_sequences",
            "AdminService.Stats:response:replication-unknown",
            "AdminService.Stats:response:replication-primary",
        ),
        (
            "riffdb.v1.ReplicationStatistics.administration_lag_sequences",
            "AdminService.Stats:response:replication-unknown",
            "AdminService.Stats:response:replication-primary",
        ),
        (
            "riffdb.v1.ReplicationStatistics.journal_application_lag_sequences",
            "AdminService.Stats:response:replication-unknown",
            "AdminService.Stats:response:replication-follower",
        ),
        (
            "riffdb.v1.ReplicationStatistics.journal_administration_lag_sequences",
            "AdminService.Stats:response:replication-unknown",
            "AdminService.Stats:response:replication-follower",
        ),
        (
            "riffdb.v1.CommandToolDiscoveryPage.next_cursor",
            "ContractService.DiscoverCommandTools:response:full-boundary-empty-exact-end",
            "ContractService.DiscoverCommandTools:response:full-boundary-limit-500-continuation",
        ),
        (
            "riffdb.v1.CompactCommandToolDiscoveryPage.next_cursor",
            "ContractService.DiscoverCommandTools:response:compact-boundary-empty-exact-end",
            "ContractService.DiscoverCommandTools:response:compact-boundary-limit-500-continuation",
        ),
        (
            "riffdb.v1.CompactResourceDiscoveryPage.next_cursor",
            "ContractService.DiscoverResources:response:compact-boundary-empty-exact-end",
            "ContractService.DiscoverResources:response:compact-boundary-limit-500-continuation",
        ),
        (
            "riffdb.v1.CompiledContractCandidate.parent_version",
            "ContractService.ValidateContract:response:valid",
            "ContractService.ValidateContract:response:candidate-preview",
        ),
        (
            "riffdb.v1.ContractCompatibilitySummary.parent_bundle_hash",
            "ContractService.GetActiveContract:response:present",
            "ContractService.GetActiveContract:response:present-successor",
        ),
        (
            "riffdb.v1.ContractCompatibilitySummary.parent_contract_version",
            "ContractService.GetActiveContract:response:present",
            "ContractService.GetActiveContract:response:present-successor",
        ),
        (
            "riffdb.v1.ContractDescriptor.serving_floor_version",
            "ContractService.GetActiveContract:response:present",
            "ContractService.GetActiveContract:response:present-successor",
        ),
        (
            "riffdb.v1.Decimal.precision",
            "CommandService.Execute:request:decimal-legacy-no-precision",
            "CommandService.Execute:request:decimal-with-precision",
        ),
        (
            "riffdb.v1.DeployContractRequest.retire_serving_versions_before",
            "ContractService.DeployContract:request:expect-absent",
            "ContractService.DeployContract:request:retire-serving-floor",
        ),
        (
            "riffdb.v1.ExecuteCommandResponse.outcome_uri",
            "CommandService.Execute:response:committed-legacy-no-locator",
            "CommandService.Execute:response:committed",
        ),
        (
            "riffdb.v1.GetOutcomeRequest.outcome_uri",
            "CommandService.GetOutcome:request:resolve",
            "CommandService.GetOutcome:request:resolve-locator",
        ),
        (
            "riffdb.v1.OutboxDeliveryPage.next_cursor",
            "AdminService.ListPendingOutboxDeliveries:response:page",
            "AdminService.ListPendingOutboxDeliveries:response:page-with-cursor",
        ),
        (
            "riffdb.v1.ProvenanceClaims.approval_id",
            "CommitService.TraceProvenance:response:found-no-optional-claims",
            "CommitService.TraceProvenance:response:found",
        ),
        (
            "riffdb.v1.ProvenanceClaims.reason",
            "CommitService.TraceProvenance:response:found-no-optional-claims",
            "CommitService.TraceProvenance:response:found",
        ),
        (
            "riffdb.v1.ProvenanceClaims.source_commit",
            "CommitService.TraceProvenance:response:found-no-optional-claims",
            "CommitService.TraceProvenance:response:found",
        ),
        (
            "riffdb.v1.ProvenanceClaims.source_repository",
            "CommitService.TraceProvenance:response:found-no-optional-claims",
            "CommitService.TraceProvenance:response:found",
        ),
        (
            "riffdb.v1.ResourceDiscoveryPage.next_cursor",
            "ContractService.DiscoverResources:response:full-boundary-empty-exact-end",
            "ContractService.DiscoverResources:response:full-boundary-limit-500-continuation",
        ),
        (
            "riffdb.v1.GetCommitRequest.observed_history_incarnation",
            "CommitService.GetCommit:request:sequence",
            "CommitService.GetCommit:request:sequence-with-observed-incarnation",
        ),
        (
            "riffdb.v1.ScanCommitsRequest.observed_history_incarnation",
            "CommitService.ScanCommits:request:first-page",
            "CommitService.ScanCommits:request:first-page-with-observed-incarnation",
        ),
        (
            "riffdb.v1.SubscribeCommitsRequest.observed_history_incarnation",
            "CommitService.SubscribeCommits:request:from-head",
            "CommitService.SubscribeCommits:request:from-head-with-observed-incarnation",
        ),
        (
            "riffdb.v1.WatchNamedQueryRequest.cursor",
            "QueryService.WatchNamedQuery:request:fresh",
            "QueryService.WatchNamedQuery:request:resume",
        ),
        (
            "riffdb.v1.CreateCapabilityRequest.rotates_capability_id",
            "AdminService.CreateCapability:request:normal",
            "AdminService.CreateCapability:request:normal-rotate",
        ),
        (
            "riffdb.v1.QueryProjectionInvalid.retained_sequence",
            "QueryService.QueryProjection:response:invalid",
            "QueryService.QueryProjection:response:invalid-source-unavailable",
        ),
    ]
    .into_iter()
    .map(|(field, absent, present)| format!("optional {field} {absent} {present}"))
    .collect()
}

fn expected_page_registry() -> BTreeSet<String> {
    let endpoints = [
        (
            "riffdb.v1.CommandToolDiscoveryPage",
            "ContractService.DiscoverCommandTools",
            "full",
        ),
        (
            "riffdb.v1.CompactCommandToolDiscoveryPage",
            "ContractService.DiscoverCommandTools",
            "compact",
        ),
        (
            "riffdb.v1.ResourceDiscoveryPage",
            "ContractService.DiscoverResources",
            "full",
        ),
        (
            "riffdb.v1.CompactResourceDiscoveryPage",
            "ContractService.DiscoverResources",
            "compact",
        ),
    ];
    let boundaries = [
        ("empty-exact-end", 0, "absent", "exact_end"),
        ("one-item-exact-end", 1, "absent", "exact_end"),
        ("limit-500-continuation", 500, "present", "continuation"),
        ("limit-500-exact-end", 500, "absent", "exact_end"),
    ];
    endpoints
        .into_iter()
        .flat_map(|(message, rpc, representation)| {
            boundaries.into_iter().map(move |(suffix, items, cursor, end)| {
                format!(
                    "page {message} {rpc}:response:{representation}-boundary-{suffix} items={items} cursor={cursor} end={end}"
                )
            })
        })
        .collect()
}

fn strict_decode<M: PublicMessage>(vector: &FixtureVector<'_>, message_type: &str) -> M {
    assert_eq!(vector.message_type, message_type);
    decode_public_message::<M>(&vector.bytes).expect("strict registered public fixture")
}

fn optional_field_present(field: &str, vector: &FixtureVector<'_>) -> bool {
    let storage_scrub = |vector: &FixtureVector<'_>| match strict_decode::<v1::HealthResponse>(
        vector,
        "riffdb.v1.HealthResponse",
    )
    .result
    {
        Some(v1::health_response::Result::Authenticated(health)) => health.storage_scrub,
        _ => None,
    };
    match field {
        "riffdb.v1.AuthenticatedHealth.storage_scrub" => storage_scrub(vector).is_some(),
        "riffdb.v1.StorageScrubHealth.incident_id" => {
            storage_scrub(vector).is_some_and(|scrub| scrub.incident_id.is_some())
        }
        "riffdb.v1.HealthComponent.promotion_receipt" => {
            match strict_decode::<v1::HealthResponse>(vector, "riffdb.v1.HealthResponse").result {
                Some(v1::health_response::Result::Authenticated(health)) => health
                    .components
                    .iter()
                    .any(|component| component.promotion_receipt.is_some()),
                _ => false,
            }
        }
        "riffdb.v1.RegisterFollowerRequest.expires_at_application_sequence" => {
            strict_decode::<v1::RegisterFollowerRequest>(
                vector,
                "riffdb.v1.RegisterFollowerRequest",
            )
            .expires_at_application_sequence
            .is_some()
        }
        "riffdb.v1.RestoreArchivedBackupRequest.stop_at_sequence" => {
            strict_decode::<v1::RestoreArchivedBackupRequest>(
                vector,
                "riffdb.v1.RestoreArchivedBackupRequest",
            )
            .stop_at_sequence
            .is_some()
        }
        "riffdb.v1.ArchiveRestoreObservation.stop_at_sequence" => {
            strict_decode::<v1::RestoreArchivedBackupResponse>(
                vector,
                "riffdb.v1.RestoreArchivedBackupResponse",
            )
            .operation
            .expect("archive operation")
            .archive_restore
            .expect("archive detail")
            .stop_at_sequence
            .is_some()
        }
        "riffdb.v1.CompiledContractCandidate.parent_version" => {
            let response = strict_decode::<v1::ValidateContractResponse>(
                vector,
                "riffdb.v1.ValidateContractResponse",
            );
            match response.result.expect("registered validation result") {
                v1::validate_contract_response::Result::Candidate(candidate) => {
                    candidate.parent_version.is_some()
                }
                v1::validate_contract_response::Result::Valid(_) => false,
                _ => panic!("optional candidate fixture uses the wrong validation result"),
            }
        }
        field if field.starts_with("riffdb.v1.ContractCompatibilitySummary.") => {
            let response = strict_decode::<v1::GetActiveContractResponse>(
                vector,
                "riffdb.v1.GetActiveContractResponse",
            );
            let v1::get_active_contract_response::Result::Present(descriptor) =
                response.result.expect("registered active-contract result")
            else {
                panic!("compatibility fixture must contain an active contract");
            };
            let compatibility = descriptor
                .compatibility
                .expect("new server fixture supplies compatibility");
            match field {
                "riffdb.v1.ContractCompatibilitySummary.parent_bundle_hash" => {
                    compatibility.parent_bundle_hash.is_some()
                }
                "riffdb.v1.ContractCompatibilitySummary.parent_contract_version" => {
                    compatibility.parent_contract_version.is_some()
                }
                _ => unreachable!("closed compatibility optional registry"),
            }
        }
        "riffdb.v1.ContractDescriptor.serving_floor_version" => {
            let response = strict_decode::<v1::GetActiveContractResponse>(
                vector,
                "riffdb.v1.GetActiveContractResponse",
            );
            let v1::get_active_contract_response::Result::Present(descriptor) =
                response.result.expect("registered active-contract result")
            else {
                panic!("serving-floor fixture must contain an active contract");
            };
            descriptor.serving_floor_version.is_some()
        }
        "riffdb.v1.DeployContractRequest.retire_serving_versions_before" => {
            strict_decode::<v1::DeployContractRequest>(vector, "riffdb.v1.DeployContractRequest")
                .retire_serving_versions_before
                .is_some()
        }
        field if field.starts_with("riffdb.v1.ReplicationStatistics.") => {
            let response = strict_decode::<v1::StatsResponse>(vector, "riffdb.v1.StatsResponse");
            let progress = response
                .replication
                .expect("replication observation fixture");
            match field {
                "riffdb.v1.ReplicationStatistics.registered_followers" => {
                    progress.registered_followers.is_some()
                }
                "riffdb.v1.ReplicationStatistics.application_lag_sequences" => {
                    progress.application_lag_sequences.is_some()
                }
                "riffdb.v1.ReplicationStatistics.administration_lag_sequences" => {
                    progress.administration_lag_sequences.is_some()
                }
                "riffdb.v1.ReplicationStatistics.journal_application_lag_sequences" => {
                    progress.journal_application_lag_sequences.is_some()
                }
                "riffdb.v1.ReplicationStatistics.journal_administration_lag_sequences" => {
                    progress.journal_administration_lag_sequences.is_some()
                }
                _ => unreachable!("closed replication optional registry"),
            }
        }
        "riffdb.v1.Decimal.precision" => {
            let request = strict_decode::<v1::ExecuteCommandRequest>(
                vector,
                "riffdb.v1.ExecuteCommandRequest",
            );
            let value = request.input.expect("registered command input");
            let Some(v1::value::Kind::DecimalValue(decimal)) = value.kind else {
                panic!("registered decimal fixture must contain a decimal");
            };
            decimal.precision.is_some()
        }
        "riffdb.v1.ExecuteCommandResponse.outcome_uri" => {
            strict_decode::<v1::ExecuteCommandResponse>(vector, "riffdb.v1.ExecuteCommandResponse")
                .outcome_uri
                .is_some()
        }
        "riffdb.v1.GetOutcomeRequest.outcome_uri" => {
            strict_decode::<v1::GetOutcomeRequest>(vector, "riffdb.v1.GetOutcomeRequest")
                .outcome_uri
                .is_some()
        }
        "riffdb.v1.CreateCapabilityRequest.rotates_capability_id" => {
            strict_decode::<v1::CreateCapabilityRequest>(
                vector,
                "riffdb.v1.CreateCapabilityRequest",
            )
            .rotates_capability_id
            .is_some()
        }
        field if field.starts_with("riffdb.v1.ProvenanceClaims.") => {
            let response = strict_decode::<v1::TraceProvenanceResponse>(
                vector,
                "riffdb.v1.TraceProvenanceResponse",
            );
            let v1::trace_provenance_response::Result::Found(provenance) =
                response.result.expect("registered provenance result")
            else {
                panic!("optional claims fixture must be found");
            };
            let claims = provenance.claims.expect("claims container is required");
            match field {
                "riffdb.v1.ProvenanceClaims.approval_id" => claims.approval_id.is_some(),
                "riffdb.v1.ProvenanceClaims.reason" => claims.reason.is_some(),
                "riffdb.v1.ProvenanceClaims.source_commit" => claims.source_commit.is_some(),
                "riffdb.v1.ProvenanceClaims.source_repository" => {
                    claims.source_repository.is_some()
                }
                _ => unreachable!("closed optional-claims registry"),
            }
        }
        "riffdb.v1.OutboxDeliveryPage.next_cursor" => {
            strict_decode::<v1::ListPendingOutboxDeliveriesResponse>(
                vector,
                "riffdb.v1.ListPendingOutboxDeliveriesResponse",
            )
            .page
            .expect("registered outbox page")
            .next_cursor
            .is_some()
        }
        "riffdb.v1.CommandToolDiscoveryPage.next_cursor" => {
            let response = strict_decode::<v1::DiscoverCommandToolsResponse>(
                vector,
                "riffdb.v1.DiscoverCommandToolsResponse",
            );
            let v1::discover_command_tools_response::Result::Page(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered command page uses the wrong representation");
            };
            page.next_cursor.is_some()
        }
        "riffdb.v1.CompactCommandToolDiscoveryPage.next_cursor" => {
            let response = strict_decode::<v1::DiscoverCommandToolsResponse>(
                vector,
                "riffdb.v1.DiscoverCommandToolsResponse",
            );
            let v1::discover_command_tools_response::Result::CompactPage(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered command page uses the wrong representation");
            };
            page.next_cursor.is_some()
        }
        "riffdb.v1.ResourceDiscoveryPage.next_cursor" => {
            let response = strict_decode::<v1::DiscoverResourcesResponse>(
                vector,
                "riffdb.v1.DiscoverResourcesResponse",
            );
            let v1::discover_resources_response::Result::Page(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered resource page uses the wrong representation");
            };
            page.next_cursor.is_some()
        }
        "riffdb.v1.CompactResourceDiscoveryPage.next_cursor" => {
            let response = strict_decode::<v1::DiscoverResourcesResponse>(
                vector,
                "riffdb.v1.DiscoverResourcesResponse",
            );
            let v1::discover_resources_response::Result::CompactPage(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered resource page uses the wrong representation");
            };
            page.next_cursor.is_some()
        }
        "riffdb.v1.GetCommitRequest.observed_history_incarnation" => {
            strict_decode::<v1::GetCommitRequest>(vector, "riffdb.v1.GetCommitRequest")
                .observed_history_incarnation
                .is_some()
        }
        "riffdb.v1.ScanCommitsRequest.observed_history_incarnation" => {
            strict_decode::<v1::ScanCommitsRequest>(vector, "riffdb.v1.ScanCommitsRequest")
                .observed_history_incarnation
                .is_some()
        }
        "riffdb.v1.SubscribeCommitsRequest.observed_history_incarnation" => {
            strict_decode::<v1::SubscribeCommitsRequest>(
                vector,
                "riffdb.v1.SubscribeCommitsRequest",
            )
            .observed_history_incarnation
            .is_some()
        }
        "riffdb.v1.WatchNamedQueryRequest.cursor" => {
            strict_decode::<v1::WatchNamedQueryRequest>(vector, "riffdb.v1.WatchNamedQueryRequest")
                .cursor
                .is_some()
        }
        "riffdb.v1.QueryProjectionInvalid.retained_sequence" => {
            let response = strict_decode::<v1::QueryProjectionResponse>(
                vector,
                "riffdb.v1.QueryProjectionResponse",
            );
            match response.result {
                Some(v1::query_projection_response::Result::Invalid(invalid)) => {
                    invalid.retained_sequence.is_some()
                }
                other => panic!("unexpected QueryProjectionResponse result: {other:?}"),
            }
        }
        _ => panic!("unknown optional-field registry entry: {field}"),
    }
}

fn assert_discovery_fence(fence: &v1::DiscoveryCatalogFence) {
    assert!(fence.state.is_some());
    assert_eq!(fence.server_generation.len(), 16);
    assert!(fence.operation_schemas.is_some());
}

fn discovery_page_shape(page_type: &str, vector: &FixtureVector<'_>) -> (usize, Option<usize>) {
    match page_type {
        "riffdb.v1.CommandToolDiscoveryPage" => {
            let response = strict_decode::<v1::DiscoverCommandToolsResponse>(
                vector,
                "riffdb.v1.DiscoverCommandToolsResponse",
            );
            let v1::discover_command_tools_response::Result::Page(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered command page uses the wrong representation");
            };
            assert_discovery_fence(page.observed_fence.as_ref().expect("observed fence"));
            assert!(page.operation_schemas.is_some());
            (page.items.len(), page.next_cursor.as_ref().map(Vec::len))
        }
        "riffdb.v1.CompactCommandToolDiscoveryPage" => {
            let response = strict_decode::<v1::DiscoverCommandToolsResponse>(
                vector,
                "riffdb.v1.DiscoverCommandToolsResponse",
            );
            let v1::discover_command_tools_response::Result::CompactPage(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered command page uses the wrong representation");
            };
            assert_discovery_fence(page.observed_fence.as_ref().expect("observed fence"));
            (page.items.len(), page.next_cursor.as_ref().map(Vec::len))
        }
        "riffdb.v1.ResourceDiscoveryPage" => {
            let response = strict_decode::<v1::DiscoverResourcesResponse>(
                vector,
                "riffdb.v1.DiscoverResourcesResponse",
            );
            let v1::discover_resources_response::Result::Page(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered resource page uses the wrong representation");
            };
            assert_discovery_fence(page.observed_fence.as_ref().expect("observed fence"));
            (page.items.len(), page.next_cursor.as_ref().map(Vec::len))
        }
        "riffdb.v1.CompactResourceDiscoveryPage" => {
            let response = strict_decode::<v1::DiscoverResourcesResponse>(
                vector,
                "riffdb.v1.DiscoverResourcesResponse",
            );
            let v1::discover_resources_response::Result::CompactPage(page) =
                response.result.expect("registered discovery result")
            else {
                panic!("registered resource page uses the wrong representation");
            };
            assert_discovery_fence(page.observed_fence.as_ref().expect("observed fence"));
            (page.items.len(), page.next_cursor.as_ref().map(Vec::len))
        }
        _ => panic!("unknown page registry entry: {page_type}"),
    }
}

fn assert_unspecified_enum_rejected(enumeration: &str, message_type: &str, bytes: &[u8]) {
    match enumeration {
        "riffdb.v1.FixedToolKind" => {
            assert_eq!(message_type, "riffdb.v1.DiscoverCommandToolsResponse");
            let message = v1::DiscoverCommandToolsResponse::decode(bytes).expect("raw fixture");
            let Some(v1::discover_command_tools_response::Result::CompactPage(page)) =
                message.result
            else {
                panic!("fixed-tool rejection fixture must be a compact page");
            };
            let Some(v1::compact_command_tool_discovery_item::Item::FixedTool(value)) =
                page.items[0].item
            else {
                panic!("fixed-tool rejection fixture must carry the enum");
            };
            assert_eq!(value, 0);
            assert!(matches!(
                decode_public_message::<v1::DiscoverCommandToolsResponse>(bytes),
                Err(PublicWireError::InvalidEnum)
            ));
        }
        "riffdb.v1.DiscoveryRepresentation" => {
            assert_eq!(message_type, "riffdb.v1.DiscoverCommandToolsRequest");
            let message = v1::DiscoverCommandToolsRequest::decode(bytes).expect("raw fixture");
            assert_eq!(message.representation, 0);
            assert!(matches!(
                decode_public_message::<v1::DiscoverCommandToolsRequest>(bytes),
                Err(PublicWireError::InvalidEnum)
            ));
        }
        "riffdb.v1.ResourceDiscoveryKind" => {
            assert_eq!(message_type, "riffdb.v1.DiscoverResourcesRequest");
            let message = v1::DiscoverResourcesRequest::decode(bytes).expect("raw fixture");
            assert_eq!(message.kind, 0);
            assert!(matches!(
                decode_public_message::<v1::DiscoverResourcesRequest>(bytes),
                Err(PublicWireError::InvalidEnum)
            ));
        }
        "riffdb.v1.OutboxDeliveryState" => {
            assert_eq!(
                message_type,
                "riffdb.v1.ListPendingOutboxDeliveriesResponse"
            );
            let message =
                v1::ListPendingOutboxDeliveriesResponse::decode(bytes).expect("raw fixture");
            assert_eq!(message.page.expect("outbox page").items[0].state, 0);
            assert!(matches!(
                decode_public_message::<v1::ListPendingOutboxDeliveriesResponse>(bytes),
                Err(PublicWireError::InvalidEnum)
            ));
        }
        _ => panic!("unknown unspecified-enum registry entry: {enumeration}"),
    }
}

#[test]
fn wp137_enum_optional_and_page_registry_is_complete() {
    let (vectors, registry) = fixture_sections();
    assert_eq!(vectors.len(), 189);

    let expected_enums = expected_enum_values();
    let expected_optionals = expected_optional_registry();
    let expected_pages = expected_page_registry();
    let actual_enums = registry
        .iter()
        .filter(|row| row.starts_with("enum-value "))
        .cloned()
        .collect::<BTreeSet<_>>();
    let actual_optionals = registry
        .iter()
        .filter(|row| row.starts_with("optional "))
        .cloned()
        .collect::<BTreeSet<_>>();
    let actual_pages = registry
        .iter()
        .filter(|row| row.starts_with("page "))
        .cloned()
        .collect::<BTreeSet<_>>();
    let actual_rejections = registry
        .iter()
        .filter(|row| row.starts_with("enum-rejection "))
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(actual_enums, expected_enums);
    assert_eq!(actual_optionals, expected_optionals);
    assert_eq!(actual_pages, expected_pages);
    assert_eq!(actual_rejections.len(), 4);
    assert_eq!(
        actual_enums.len() + actual_optionals.len() + actual_pages.len() + actual_rejections.len(),
        registry.len(),
        "every registry row must have one closed evidence kind"
    );

    let (descriptor_enums, descriptor_optionals) = descriptor_delta();
    assert_eq!(descriptor_enums, expected_enums);
    assert_eq!(
        descriptor_optionals,
        expected_optionals
            .iter()
            .map(|row| row.split_whitespace().nth(1).expect("optional field"))
            .map(str::to_owned)
            .collect(),
        "new optional fields require independent test-owned coverage"
    );

    for row in &expected_optionals {
        let fields = row.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 4);
        let absent = vectors.get(fields[2]).expect("registered absent vector");
        let present = vectors.get(fields[3]).expect("registered present vector");
        assert!(!optional_field_present(fields[1], absent), "{row}");
        assert!(optional_field_present(fields[1], present), "{row}");
    }

    for row in &expected_pages {
        let fields = row.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 6);
        let vector = vectors.get(fields[2]).expect("registered page vector");
        let expected_items = fields[3]
            .strip_prefix("items=")
            .expect("items registry value")
            .parse::<usize>()
            .expect("item count");
        let expected_cursor = match fields[4] {
            "cursor=absent" => None,
            "cursor=present" => Some(16),
            value => panic!("unknown cursor registry value: {value}"),
        };
        match fields[5] {
            "end=exact_end" => assert!(expected_cursor.is_none()),
            "end=continuation" => assert_eq!(expected_cursor, Some(16)),
            value => panic!("unknown page-end registry value: {value}"),
        }
        assert_eq!(
            discovery_page_shape(fields[1], vector),
            (expected_items, expected_cursor),
            "{row}"
        );
    }

    let expected_rejections = BTreeSet::from([
        "riffdb.v1.DiscoveryRepresentation",
        "riffdb.v1.FixedToolKind",
        "riffdb.v1.OutboxDeliveryState",
        "riffdb.v1.ResourceDiscoveryKind",
    ])
    .into_iter()
    .map(str::to_owned)
    .collect::<BTreeSet<_>>();
    let mut rejection_enums = BTreeSet::new();
    for row in actual_rejections {
        let fields = row.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 5);
        assert_eq!(fields[4], "invalid_enum");
        let bytes = decode_hex(fields[3]);
        assert_unspecified_enum_rejected(fields[1], fields[2], &bytes);
        assert!(rejection_enums.insert(fields[1].to_owned()));
    }
    assert_eq!(rejection_enums, expected_rejections);

    let command_page = strict_decode::<v1::DiscoverCommandToolsResponse>(
        &vectors["ContractService.DiscoverCommandTools:response:full-page"],
        "riffdb.v1.DiscoverCommandToolsResponse",
    );
    let Some(v1::discover_command_tools_response::Result::Page(command_page)) = command_page.result
    else {
        panic!("full-page enum fixture uses the wrong representation");
    };
    assert_eq!(
        command_page
            .items
            .into_iter()
            .filter_map(|item| match item.item {
                Some(v1::command_tool_discovery_item::Item::FixedTool(value)) => Some(value),
                _ => None,
            })
            .collect::<BTreeSet<_>>(),
        (1..=14).collect()
    );

    let representations = [
        "ContractService.DiscoverCommandTools:request:full-first-page",
        "ContractService.DiscoverCommandTools:request:compact-conditional",
    ]
    .map(|key| {
        strict_decode::<v1::DiscoverCommandToolsRequest>(
            &vectors[key],
            "riffdb.v1.DiscoverCommandToolsRequest",
        )
        .representation
    })
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(representations, BTreeSet::from([1, 2]));

    let resource_kinds = [
        "ContractService.DiscoverResources:request:full-all",
        "ContractService.DiscoverResources:request:full-concrete",
        "ContractService.DiscoverResources:request:full-template",
    ]
    .map(|key| {
        strict_decode::<v1::DiscoverResourcesRequest>(
            &vectors[key],
            "riffdb.v1.DiscoverResourcesRequest",
        )
        .kind
    })
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(resource_kinds, BTreeSet::from([1, 2, 3]));

    let outbox_states = [
        "AdminService.ListPendingOutboxDeliveries:response:page-pending",
        "AdminService.ListPendingOutboxDeliveries:response:page",
        "AdminService.ListPendingOutboxDeliveries:response:page-delivering",
        "AdminService.ListPendingOutboxDeliveries:response:page-dead-letter",
    ]
    .map(|key| {
        strict_decode::<v1::ListPendingOutboxDeliveriesResponse>(
            &vectors[key],
            "riffdb.v1.ListPendingOutboxDeliveriesResponse",
        )
        .page
        .expect("outbox page")
        .items[0]
            .state
    })
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(outbox_states, BTreeSet::from([1, 2, 3, 4]));
}
