#![forbid(unsafe_code)]

//! Compile-time and source-level guards for the API-neutral service boundary.

use riffdb_service::{
    AdministrationApplication, CommandApplication, CommitApplication, ContractApplication,
    CreateCapabilityInvocation, DiscoveryApplication, EventServiceApplication,
    OfflineMaintenanceApplication, QueryApplication, RecoveryOfflineMaintenanceApplication,
    RestoreRetryOfflineMaintenanceApplication,
};

const MANIFEST: &str = include_str!("../Cargo.toml");
const ADMINISTRATION_SOURCE: &str = include_str!("../src/administration_operations.rs");
const COMMAND_SOURCE: &str = include_str!("../src/command_operations.rs");
const COMMIT_SOURCE: &str = include_str!("../src/commit_operations.rs");
const CONSUMER_SOURCE: &str = include_str!("../src/consumer_operations.rs");
const CONTEXT_SOURCE: &str = include_str!("../src/context.rs");
const DTO_SOURCE: &str = include_str!("../src/generated/dto.rs");
const EVENT_SOURCE: &str = include_str!("../src/event_operations.rs");
const LIVE_QUERY_SOURCE: &str = include_str!("../src/live_query.rs");
const MAINTENANCE_SOURCE: &str = include_str!("../src/maintenance_operations.rs");
const ORCHESTRATION_SOURCE: &str = include_str!("../src/orchestration.rs");
const PORTS_SOURCE: &str = include_str!("../src/ports.rs");
const PROJECTED_QUERY_SOURCE: &str = include_str!("../src/projected_query.rs");
const QUERY_SOURCE: &str = include_str!("../src/query_discovery_operations.rs");
const SERVICE_SOURCE: &str = include_str!("../src/service.rs");
const SYMBOLIC_QUERY_SOURCE: &str = include_str!("../src/symbolic_query.rs");
const TRAITS_SOURCE: &str = include_str!("../src/application.rs");

fn assert_data_path_object_safe(
    _contract: &dyn ContractApplication,
    _command: &dyn CommandApplication,
    _query: &dyn QueryApplication,
    _commit: &dyn CommitApplication,
    _event: &dyn EventServiceApplication,
) {
}

fn assert_control_path_object_safe(
    _administration: &dyn AdministrationApplication,
    _maintenance: &dyn OfflineMaintenanceApplication,
    _discovery: &dyn DiscoveryApplication,
) {
}

fn assert_recovery_object_safe(_recovery: &dyn RecoveryOfflineMaintenanceApplication) {}

fn assert_restore_retry_object_safe(_retry: &dyn RestoreRetryOfflineMaintenanceApplication) {}

fn exhaust_create_invocation(invocation: CreateCapabilityInvocation) {
    match invocation {
        CreateCapabilityInvocation::Normal { .. }
        | CreateCapabilityInvocation::Bootstrap { .. } => {}
    }
}

#[test]
fn eight_service_traits_are_object_safe_and_create_mode_is_closed() {
    let _ = assert_data_path_object_safe;
    let _ = assert_control_path_object_safe;
    let _ = assert_recovery_object_safe;
    let _ = assert_restore_retry_object_safe;
    let _ = exhaust_create_invocation;
}

#[test]
fn initializing_service_exposes_only_health_before_consuming_activation() {
    let initialization = SERVICE_SOURCE
        .split_once("impl InitializingRiffDbService")
        .expect("initializing service implementation exists")
        .1
        .split_once("impl fmt::Debug for InitializingRiffDbService")
        .expect("initializing service implementation has a closed boundary")
        .0;

    assert_eq!(initialization.matches("pub fn health(").count(), 1);
    for forbidden in [
        "execute_command",
        "deploy_contract",
        "get_entity",
        "scan_index",
        "create_capability",
        "storage",
        "catalog",
        "policy",
    ] {
        assert!(
            !initialization.contains(forbidden),
            "initializing service acquired forbidden surface {forbidden}"
        );
    }
    assert!(SERVICE_SOURCE.contains("pub fn activate(\n        self,"));
}

#[test]
fn service_dependency_graph_has_no_storage_runtime_or_transport_edge() {
    let production_dependencies = MANIFEST
        .split_once("[dependencies]")
        .expect("service manifest declares production dependencies")
        .1
        .split_once("\n[")
        .map_or_else(|| MANIFEST, |(dependencies, _)| dependencies);
    for forbidden in [
        "riffdb-storage-api",
        "riffdb-storage-redb",
        "riffdb-runtime",
        "riffdb-conflict",
        "riffdb-idempotency",
        "riffdb-proto",
        "tonic",
        "prost",
        "rmcp",
        "redb",
    ] {
        assert!(
            !production_dependencies.contains(forbidden),
            "riffdb-service has a forbidden production dependency on {forbidden}"
        );
    }
}

#[test]
fn projected_vector_release_revalidates_authority_after_ranked_provider_work() {
    let execution = SYMBOLIC_QUERY_SOURCE
        .split_once("async fn execute_projected_vector_named_query(")
        .expect("projected vector service path")
        .1
        .split_once("async fn execute_vector_projection_with_freshness(")
        .expect("projected vector helper boundary")
        .0;
    let provider = execution
        .find("execute_vector_projection_with_freshness(")
        .expect("compiler-owned projected provider execution");
    let release = execution
        .find("// Safe point 3: no ranked values cross the boundary under stale authority.")
        .expect("post-ranking authority safe point");
    let response = execution
        .find("vector_projection_response(")
        .expect("ranked response release");
    assert!(provider < release && release < response);
    assert!(execution.contains("release_authorization.application_role_hash() != policy_shape"));
    assert!(execution.contains("release_policy_identity != row_policy_identity"));
}

#[test]
fn exact_predicate_service_owns_member_selection_and_revalidates_before_release() {
    let execution = SYMBOLIC_QUERY_SOURCE
        .split_once("async fn execute_exact_predicate_named_query(")
        .expect("exact predicate service path")
        .1
        .split_once("fn exact_parameter_value(")
        .expect("exact predicate helper boundary")
        .0;
    let member = execution
        .find("member.presence_bits() == presence_bits")
        .expect("compiler-enumerated member selection");
    let provider = execution
        .find("execute_exact_provider_with_readiness(")
        .expect("least-authority provider execution");
    let release = execution
        .find("let release_authorization = begun")
        .expect("post-provider authorization safe point");
    let response = execution
        .find("exact_predicate_result_response(")
        .expect("response shaping");
    assert!(member < provider && provider < release && release < response);
    for forbidden in ["scan_index", "read_entity", "ExactPredicateNodeV1"] {
        assert!(
            !execution.contains(forbidden),
            "public exact predicate path acquired forbidden {forbidden}"
        );
    }
    assert!(execution.contains("release_authorization.application_role_hash()"));
    assert!(execution.contains("release_row_policy_identity != row_policy_identity"));
}

#[test]
fn nullable_exact_order_uses_the_same_safe_service_path_without_caller_structure() {
    let dispatch = SYMBOLIC_QUERY_SOURCE
        .split_once("let query = &module.module().queries()[query_index];")
        .expect("named-query dispatch")
        .1
        .split_once("let presence = query")
        .expect("exact dispatch boundary")
        .0;
    assert!(dispatch.contains("shared_nullable_exact_predicate_result"));

    let execution = SYMBOLIC_QUERY_SOURCE
        .split_once("async fn execute_exact_predicate_named_query(")
        .expect("exact predicate service path")
        .1
        .split_once("fn exact_parameter_value(")
        .expect("exact predicate helper boundary")
        .0;
    assert!(execution.contains("provider.execute_nullable("));
    for forbidden in [
        "nulls_first",
        "nulls_last",
        "sort_by",
        "scan_index",
        "read_entity",
    ] {
        assert!(
            !execution.contains(forbidden),
            "nullable public path acquired caller/proof structure {forbidden}"
        );
    }
}

#[test]
fn grpc_context_construction_fixes_ingress_and_hides_policy_claim_vocabulary() {
    let constructor = CONTEXT_SOURCE
        .split_once("pub const fn from_authenticated_grpc(")
        .and_then(|(_, remainder)| remainder.split_once("\n    }"))
        .map(|(body, _)| body)
        .expect("bounded authenticated gRPC constructor");
    assert!(constructor.contains("ServiceIngressKindV1::Grpc"));
    assert!(constructor.contains("UntrustedInvocationClaims::new(None, None, None, None, None)"));
    assert!(!constructor.contains("claims:"));
    assert!(!constructor.contains("ingress:"));
}

#[test]
fn hosted_mcp_context_construction_fixes_ingress_and_hides_policy_claim_vocabulary() {
    let remainder = CONTEXT_SOURCE
        .split_once("pub const fn from_authenticated_mcp_http(")
        .map(|(_, remainder)| remainder)
        .expect("bounded authenticated hosted MCP constructor");
    let parameters = remainder
        .split_once(") -> Self {")
        .map(|(parameters, _)| parameters)
        .expect("hosted MCP constructor has a concrete return type");
    let compact_parameters: String = parameters
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    assert_eq!(
        compact_parameters,
        "request_id:RequestId,principal:AuthenticatedPrincipal,control:RequestControl,trace:Option<TraceContext>,"
    );

    let constructor = remainder
        .split_once("\n    }")
        .map(|(body, _)| body)
        .expect("bounded authenticated hosted MCP constructor body");
    assert!(constructor.contains("request_id: RequestId"));
    assert!(constructor.contains("principal: AuthenticatedPrincipal"));
    assert!(constructor.contains("control: RequestControl"));
    assert!(constructor.contains("trace: Option<TraceContext>"));
    assert!(constructor.contains("ServiceIngressKindV1::McpHttp"));
    assert!(constructor.contains("UntrustedInvocationClaims::new(None, None, None, None, None)"));
    assert!(!constructor.contains("claims:"));
    assert!(!constructor.contains("ingress:"));
    assert!(!constructor.contains("credential"));
    assert!(!constructor.contains("session"));
    assert!(!constructor.contains("&[u8]"));
}

#[test]
fn catalog_owns_capability_partition_decoding_and_service_validates_output_keys() {
    assert!(ADMINISTRATION_SOURCE.contains("validate_capability_partition_scope("));
    assert!(!ADMINISTRATION_SOURCE.contains(".decode_partition("));
    assert!(!ADMINISTRATION_SOURCE.contains("struct CapabilityPartitionValidationError"));

    let normal_create = ADMINISTRATION_SOURCE
        .split_once("async fn create_capability_normal(")
        .expect("normal create implementation")
        .1
        .split_once("async fn create_capability_bootstrap(")
        .expect("bootstrap follows normal create")
        .0;
    let validation = normal_create
        .find("validate_capability_partition_scope(")
        .expect("normal create calls the catalog validator");
    let policy = normal_create
        .find(".begin_capability_mutation(")
        .expect("normal create begins policy and audit orchestration");
    let token = normal_create
        .find(".token_issuer.issue()")
        .expect("normal create issues a capability token");
    let control_plane = normal_create
        .find(".control_plane.reserve_capacity()")
        .expect("normal create eventually reserves control-plane capacity");
    let submission = normal_create
        .find(".submit_capability_create(preparation)")
        .expect("normal create eventually submits the checked preparation");
    assert!(
        validation < policy
            && policy < token
            && token < control_plane
            && control_plane < submission
    );
    for boundary in [
        "validate_capability_partition_scope(",
        ".begin_capability_mutation(",
        ".token_issuer.issue()",
        ".control_plane.reserve_capacity()",
        ".submit_capability_create(preparation)",
    ] {
        assert_eq!(
            normal_create.matches(boundary).count(),
            1,
            "normal create boundary drifted for {boundary}"
        );
    }

    assert!(COMMIT_SOURCE.contains("prepare_contract_version("));
    assert!(COMMIT_SOURCE.contains(".decode_entity(affected.key())"));
}

/// Returns one top-level function body, from its signature to its column-zero brace.
fn function_body<'source>(source: &'source str, signature: &str) -> &'source str {
    source
        .split_once(signature)
        .unwrap_or_else(|| panic!("{signature} is defined in this source"))
        .1
        .split_once("\n}\n")
        .unwrap_or_else(|| panic!("{signature} has a closed body"))
        .0
}

/// A sub-floor admission budget stays a typed overload at both admission stages.
///
/// Rejecting because the remaining client budget cannot host the bounded
/// pre-admission wait is a capacity shed of an unadmitted request, so it must
/// surface `Overloaded` (`RDB-CAPACITY-0101`) and record a capacity-rejection
/// stage — never details-free `DeadlineExceeded`, which would tell the caller
/// its own deadline elapsed. `AdmissionBudget::failure` owns that mapping and
/// its semantics are asserted by the crate's `admission_budget_*` unit tests;
/// this pin covers what those cannot reach, because both arms live inside
/// `async fn`s that need a fully composed service to execute and an end-to-end
/// probe would have to race a near-expired client deadline against catalog
/// preparation (the original flake).
#[test]
fn a_sub_floor_admission_budget_is_shed_as_overload_at_both_admission_stages() {
    assert_eq!(
        COMMAND_SOURCE
            .matches("fn failure(self) -> ServiceFailure {")
            .count(),
        1,
        "one rule owns the admission-budget rejection mapping"
    );

    for (function, stage) in [
        (
            "async fn admit_command_capacity(",
            "CapacityRejectionStage::QueueDepth",
        ),
        (
            "async fn attach_retained_bytes(",
            "CapacityRejectionStage::RetainedBytes",
        ),
    ] {
        let body = function_body(COMMAND_SOURCE, function);
        assert_eq!(
            body.matches("Err(budget) => {").count(),
            1,
            "{function} rejects a sub-floor budget in exactly one arm"
        );
        assert_eq!(
            body.matches("return Err(budget.failure());").count(),
            1,
            "{function} must reject a sub-floor budget through the shared mapping"
        );
        assert!(
            body.contains(stage),
            "{function} must record {stage} before shedding"
        );
        assert!(
            !body.contains("DeadlineExceeded"),
            "{function} must never surface a details-free deadline while unadmitted"
        );
    }
}

/// ADR-0119 keeps compiler-owned reimport plans out of every ordinary
/// application-command lookup, including the historical outcome resolver.
/// Both filters are pinned because either omission would turn an unlisted
/// operator-only plan into an application-reachable mutation surface.
#[test]
fn ordinary_command_resolution_excludes_reimport_plans_at_both_lookups() {
    assert_eq!(
        COMMAND_SOURCE.matches("!plan.is_reimport()").count(),
        2,
        "both active resolution and historical outcome resolution must reject reimport plans"
    );
}

#[test]
fn query_components_materialize_after_schema_selection_and_before_policy_or_lower_access() {
    for (start, end) in [
        ("async fn scan_index(", "async fn query_projection("),
        (
            "async fn query_projection(",
            "async fn get_projection_status(",
        ),
    ] {
        let operation = QUERY_SOURCE
            .split_once(start)
            .expect("query operation exists")
            .1
            .split_once(end)
            .expect("query operation has a closed source boundary")
            .0;
        let schema = operation
            .find("prepare_selected_contract(")
            .expect("selected contract is loaded");
        let materialization = operation
            .find("materialize_query_components(")
            .expect("submitted components are materialized");
        let policy = operation
            .find(".begin_invocation(")
            .expect("policy and audit invocation begins");
        let lower = operation
            .find(".reserve_")
            .expect("lower-port capacity is eventually reserved");
        assert!(schema < materialization && materialization < policy && policy < lower);
        assert_eq!(operation.matches("request.leading_components()").count(), 1);
    }
}

#[test]
fn index_scan_keeps_durable_types_out_and_performs_one_lower_scan() {
    assert!(DTO_SOURCE.contains("pub struct AuthoritativeSchemaBinding"));
    assert!(!DTO_SOURCE.contains("DurableKeySchemaBindingV1"));

    let operation = QUERY_SOURCE
        .split_once("async fn scan_index(")
        .expect("index operation exists")
        .1
        .split_once("async fn query_projection(")
        .expect("index operation has a closed source boundary")
        .0;
    assert_eq!(operation.matches(".reserve_scan_index(").count(), 1);
    assert_eq!(
        operation
            .matches("permit.submit((lower_request, authority))")
            .count(),
        1
    );
    let lower = operation
        .find("permit.submit((lower_request, authority))")
        .expect("one lower request is submitted");
    let historical = operation
        .find("validate_authoritative_index_rows(")
        .expect("lower rows are checked under exact historical bindings");
    let return_policy = operation
        .find("let return_authorization =")
        .expect("return-time authorization is present");
    let shaping = operation
        .find("let mut rows = match index_views(")
        .expect("authorized rows are shaped after return policy");
    assert!(lower < historical && historical < return_policy && return_policy < shaping);
}

#[test]
fn operation_specific_traits_expose_the_closed_method_inventory() {
    let methods = [
        "fn validate_contract(",
        "fn explain_command(",
        "fn deploy_contract(",
        "fn get_active_contract(",
        "fn get_contract_version(",
        "fn execute_command(",
        "fn resolve_command_outcome(",
        "fn get_entity(",
        "fn scan_index(",
        "fn query_projection(",
        "fn get_projection_status(",
        "fn get_commit(",
        "fn scan_commits(",
        "fn subscribe_to_commits(",
        "fn trace_provenance(",
        "fn describe_event(",
        "fn replay_events(",
        "fn tail_events(",
        "fn health(",
        "fn statistics(",
        "fn create_capability(",
        "fn revoke_capability(",
        "fn list_pending_outbox_deliveries(",
        "fn create_offline_backup(",
        "fn retire_offline_backup(",
        "fn get_offline_maintenance_operation(",
        "fn discover_command_tools(",
        "fn discover_resources(",
    ];

    for method in methods {
        assert_eq!(
            TRAITS_SOURCE.matches(method).count(),
            1,
            "service method inventory drifted for {method}"
        );
    }
    assert_eq!(
        TRAITS_SOURCE.matches("fn restore_offline_backup(").count(),
        3,
        "normal, current retry, and staged recovery restore methods must exist"
    );

    assert!(!TRAITS_SOURCE.contains("fn execute("));
    assert!(!TRAITS_SOURCE.contains("fn generic_read("));
    assert!(!TRAITS_SOURCE.contains("fn generic_mutation("));
}

#[test]
fn event_tail_registers_its_wakeup_source_before_authoritative_catch_up() {
    let operation = EVENT_SOURCE
        .split_once("async fn execute_event_read(")
        .expect("event read orchestration exists")
        .1
        .split_once("async fn establish_tail_source(")
        .expect("event read orchestration has a closed source boundary")
        .0;
    let subscribe = operation
        .find("establish_tail_source(")
        .expect("tail establishes a bounded commit notification source");
    let replay = operation
        .find("read_event_page(")
        .expect("tail performs authoritative route catch-up");
    assert!(
        subscribe < replay,
        "subscription must close the catch-up race"
    );
    assert!(operation.contains("EventReplayPosition::Continue(continuation)"));
    assert!(operation.contains("EventReplayPosition::Initial {"));
    assert!(operation.contains("after: observed_upper"));
}

#[test]
fn protected_event_replay_uses_authoritative_filtering_and_policy_bound_cursors() {
    let read = EVENT_SOURCE
        .split_once("async fn read_event_page(")
        .expect("event-page orchestration exists")
        .1
        .split_once("fn replay_policy_entities(")
        .expect("event-page orchestration has a closed boundary")
        .0;
    assert!(read.contains("resolve_event_replay_row_authorities("));
    assert!(read.contains("PolicyScopedView::new("));
    assert!(read.contains("AuthoritativeEventReplayRequest::new("));
    assert!(!read.contains("AuthoritativeEventReplayRequest::unrestricted("));
    assert!(read.contains("protected_binding"));

    let publish = EVENT_SOURCE
        .split_once("async fn publish_event_page(")
        .expect("event-page publication exists")
        .1
        .split_once("fn min_page_limit(")
        .expect("event-page publication has a closed boundary")
        .0;
    assert!(publish.contains("EventPageDisposition::BoundedProgress"));
    assert!(publish.contains("register_event_replay_unpublished("));

    let cursor = include_str!("../src/cursor.rs");
    assert!(cursor.contains("EventReplayPolicyBinding"));
    assert!(cursor.contains("policy_binding"));
}

#[test]
fn contextual_hydration_cannot_fall_back_to_an_unprotected_query_group() {
    let hydration = CONSUMER_SOURCE
        .split_once("async fn hydrate_contextual_delivery(")
        .expect("contextual hydration orchestration exists")
        .1
        .split_once("fn validate_contextual_snapshot_head(")
        .expect("contextual hydration has a closed boundary")
        .0;
    assert!(hydration.contains("resolve_contextual_row_authorities("));
    assert!(hydration.contains("PolicyScopedView::new("));
    assert!(hydration.contains("executor.execute_query_group("));
    assert!(!hydration.contains("execute_policy_query_group"));

    let release = CONSUMER_SOURCE
        .split_once("async fn finalize_consumer_delivery(")
        .expect("consumer release orchestration exists")
        .1
        .split_once("async fn hydrate_contextual_delivery(")
        .expect("consumer release has a closed boundary")
        .0;
    assert_eq!(
        release
            .matches("begun.reauthorize(service, context)")
            .count(),
        3,
        "protected contextual delivery must reauthorize before cursor publication, hydration, and final release"
    );
}

#[test]
fn protected_projection_admission_is_authoritative_and_pre_shape() {
    let ready = PROJECTED_QUERY_SOURCE
        .split_once("fn query_ready(")
        .expect("projected ready boundary exists")
        .1
        .split_once("fn field_ids_to_names(")
        .expect("projected ready boundary is closed")
        .0;
    let authorize = ready
        .find("authorize_projected_candidates(")
        .expect("authoritative candidate admission is mandatory");
    let execute = ready
        .find("query_snapshot_with_policy_admission(")
        .expect("protected columnar execution is mandatory");
    assert!(authorize < execute, "admission must precede shaping");
    assert!(!ready.contains("query_snapshot("));
    assert!(!ready.contains("filter(|row|"));
}

#[test]
fn contextual_reaction_reuses_the_authoritative_command_policy_path() {
    let reaction = CONSUMER_SOURCE
        .split_once("async fn execute_contextual_reaction_operation(")
        .expect("contextual reaction orchestration exists")
        .1
        .split_once("pub(crate) fn bind_reaction_idempotency(")
        .expect("contextual reaction has a closed boundary")
        .0;
    assert!(reaction.contains("resolve_event_row_authorities("));
    assert!(reaction.contains("PolicyScopedView::new("));
    assert!(!reaction.contains("ProtectedValidateLease"));
    assert!(reaction.contains("EventConsumerPortRequest::ValidateLease"));
    assert!(reaction.contains("CommandInvocationMode::Contextual"));
    assert!(reaction.contains("crate::command_operations::execute_command("));
    assert!(reaction.contains("finish_success(&service, &context, &begun)"));
    assert!(!reaction.contains("execute_evaluated_command"));
}

#[test]
fn maintenance_is_api_neutral_and_disjoint_from_durable_service_audit() {
    assert!(TRAITS_SOURCE.contains("pub trait OfflineMaintenanceApplication"));
    assert!(TRAITS_SOURCE.contains("pub trait RecoveryOfflineMaintenanceApplication"));
    assert!(TRAITS_SOURCE.contains("pub trait RestoreRetryOfflineMaintenanceApplication"));
    let application_service = TRAITS_SOURCE
        .split_once("pub trait ApplicationService:")
        .expect("application service marker")
        .1
        .split_once("impl<T> ApplicationService")
        .expect("application service marker has a closed boundary")
        .0;
    assert!(!application_service.contains("RecoveryOfflineMaintenanceApplication"));
    assert!(!application_service.contains("RestoreRetryOfflineMaintenanceApplication"));
    assert!(MAINTENANCE_SOURCE.contains(".authorize_offline_maintenance("));
    assert!(MAINTENANCE_SOURCE.contains(".reserve_start("));
    assert!(MAINTENANCE_SOURCE.contains(".reserve_observation("));
    assert!(MAINTENANCE_SOURCE.contains("ensure_response_budget(&result)"));
    for forbidden in [
        "ServiceOperationV1",
        "begin_invocation",
        "append_audit",
        "StoredServiceAuditRecordV1",
        "riffdb_storage",
        "redb",
        "tonic",
        "prost",
    ] {
        assert!(
            !MAINTENANCE_SOURCE.contains(forbidden),
            "maintenance acquired forbidden boundary {forbidden}"
        );
    }
}

#[test]
fn recovery_maintenance_is_restore_only_and_capability_separated() {
    let trait_source = TRAITS_SOURCE
        .split_once("pub trait RecoveryOfflineMaintenanceApplication")
        .expect("recovery maintenance trait")
        .1
        .split_once("/// Exact current-database restore retry")
        .expect("recovery trait has a closed boundary")
        .0;
    assert_eq!(
        trait_source.matches("fn restore_offline_backup(").count(),
        1
    );
    for forbidden in [
        "create_offline_backup",
        "get_offline_maintenance_operation",
        "RequestContext",
        "AuthenticatedPrincipal",
    ] {
        assert!(!trait_source.contains(forbidden), "{forbidden}");
    }

    let port = PORTS_SOURCE
        .split_once("pub trait RecoveryOfflineMaintenanceCoordinatorPort")
        .expect("recovery coordinator port")
        .1
        .split_once("/// Closed operational-state")
        .expect("recovery coordinator port has a closed boundary")
        .0;
    assert_eq!(port.matches("fn reserve_restore(").count(), 1);
    assert!(!port.contains("reserve_start"));
    assert!(!port.contains("reserve_observation"));

    let service = MAINTENANCE_SOURCE
        .split_once("struct RecoveryOfflineMaintenanceServiceInner")
        .expect("recovery service type")
        .1
        .split_once("async fn start_create_backup(")
        .expect("recovery service implementation has a closed boundary")
        .0;
    assert!(service.contains("RecoveryOfflineMaintenanceCoordinatorPort"));
    assert!(service.contains("RecoveryRestoreOfflineBackupInvocation"));
    assert!(!service.contains("authorize_current("));
    assert!(!service.contains("OfflineMaintenanceDecision"));
    assert!(!service.contains("RequestContext"));
}

#[test]
fn current_restore_retry_is_exact_and_has_no_broader_maintenance_surface() {
    let trait_source = TRAITS_SOURCE
        .split_once("pub trait RestoreRetryOfflineMaintenanceApplication")
        .expect("restore-retry trait")
        .1
        .split_once("/// Current-policy-filtered")
        .expect("restore-retry trait has a closed boundary")
        .0;
    assert_eq!(
        trait_source.matches("fn restore_offline_backup(").count(),
        1
    );
    for forbidden in [
        "create_offline_backup",
        "get_offline_maintenance_operation",
        "RecoveryRestoreOfflineBackupInvocation",
    ] {
        assert!(!trait_source.contains(forbidden), "{forbidden}");
    }

    let port = PORTS_SOURCE
        .split_once("pub trait RestoreRetryOfflineMaintenanceCoordinatorPort")
        .expect("restore-retry coordinator port")
        .1
        .split_once("/// Recovery-only restore command")
        .expect("retry coordinator port has a closed boundary")
        .0;
    assert_eq!(port.matches("fn reserve_restore(").count(), 1);
    assert!(!port.contains("reserve_start"));
    assert!(!port.contains("reserve_observation"));

    let service = MAINTENANCE_SOURCE
        .split_once("struct RestoreRetryOfflineMaintenanceServiceInner")
        .expect("restore-retry service")
        .1
        .split_once("async fn start_create_backup(")
        .expect("retry service implementation has a closed boundary")
        .0;
    assert!(service.contains("RestoreRetryOfflineMaintenanceCoordinatorPort"));
    assert!(service.contains("OfflineMaintenanceOperationId"));
    assert!(service.contains("OfflineMaintenanceInputHash"));
    assert!(!service.contains("RiffDbServiceInner"));
    assert!(!service.contains("ServiceExecutors"));
}

#[test]
fn dependent_query_batches_cannot_escape_identity_scope_or_final_reauthorization() {
    let execution = SYMBOLIC_QUERY_SOURCE
        .split_once("async fn execute_compiled_query(")
        .expect("compiled query execution")
        .1
        .split_once("async fn begin_symbolic(")
        .expect("compiled query execution has a closed boundary")
        .0;

    for cursor_identity in [
        "program.contract().lineage().clone()",
        "program.contract().version()",
        "program.contract().bundle_hash()",
        "module_hash",
        "program.identity().hash()",
        "parameter_hash",
        "context.principal().capability_id()",
        "context.principal().capability_revision()",
    ] {
        assert!(
            execution.contains(cursor_identity),
            "query cursor omitted {cursor_identity}"
        );
    }
    assert!(execution.contains("execute_authorized_query_page("));
    assert!(execution.contains(".into_application_query()"));
    // The read pipeline reauthorizes through its own revision-checked entry
    // point. Both safe points remain; only their cost differs when the
    // capability view, the validity window, and the request are unchanged.
    assert!(
        execution
            .matches(".reauthorize_read(&service, &context)")
            .count()
            >= 2,
        "execution must reauthorize before the dependent batch and before release"
    );
    assert!(
        !execution.contains(".reauthorize(&service, &context)"),
        "the read pipeline must not reach the shared unconditional entry point"
    );
    let final_authorization = execution
        .rfind("begun.reauthorize_read(&service, &context)")
        .expect("final authorization");
    let result_construction = execution
        .find("ExecuteSymbolicQueryResult::from_snapshot")
        .expect("result construction");
    let cursor_publication = execution
        .find("CursorPublicationGuard::publish")
        .expect("cursor publication");
    assert!(final_authorization < result_construction);
    assert!(result_construction < cursor_publication);

    let proof_consumer = SYMBOLIC_QUERY_SOURCE
        .split_once("fn execute_authorized_query_page(")
        .expect("authorized query proof consumer")
        .1
        .split_once("fn execution_failure(")
        .expect("proof consumer has a closed boundary")
        .0;
    for exact_requirement in [
        "target.lineage() == program.contract().lineage()",
        "target.version() == program.contract().version()",
        "target.bundle_hash() == program.contract().bundle_hash()",
        "target.plan_hash() == program.identity().hash()",
        "target.cost() == program.cost()",
        "target.accesses().len() == program.steps().len()",
        "OutputClassification::PolicyFilteredApplicationData",
        "query_partition_constraint(target)",
    ] {
        assert!(
            proof_consumer.contains(exact_requirement),
            "query proof consumer omitted {exact_requirement}"
        );
    }
}

/// The revision-checked reauthorization shortcut stays scoped to the read pipeline.
///
/// Every other caller — commits, commands, contracts, discovery, and
/// administration, including the mandatory recheck after a capacity wait —
/// reaches `full_reauthorize` unconditionally. This guards against the
/// shortcut being hoisted back into the shared entry point.
#[test]
fn the_revision_checked_reauthorization_shortcut_is_reachable_only_from_the_read_entry_point() {
    let shortcut_uses = ORCHESTRATION_SOURCE
        .matches("reissue_for_unchanged_view(")
        .count();
    assert_eq!(
        shortcut_uses, 1,
        "the reissue rule must have exactly one call site in service orchestration"
    );

    // The pin covers the whole crate, not just orchestration: a reissue call
    // appearing in any other service source would bypass the read-entry scoping.
    let mut crate_wide_uses = 0;
    for entry in
        std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/src")).expect("service src dir")
    {
        let path = entry.expect("src entry").path();
        if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let source = std::fs::read_to_string(&path).expect("service source");
            crate_wide_uses += source.matches("reissue_for_unchanged_view(").count();
        }
    }
    assert_eq!(
        crate_wide_uses, 1,
        "the reissue rule must have exactly one call site across the whole service crate"
    );

    let invocation = ORCHESTRATION_SOURCE
        .split_once("impl BegunInvocation {")
        .expect("the begun-invocation impl exists")
        .1;
    let read_entry = invocation
        .split_once("pub(crate) async fn reauthorize_read(")
        .expect("the read reauthorization entry point exists")
        .1
        .split_once("\n    /// Reauthorizes newly loaded exact facts")
        .expect("the read entry point has a closed boundary")
        .0;
    assert!(
        read_entry.contains("reissue_for_unchanged_view("),
        "the read entry point owns the only reissue call site"
    );
    assert!(
        read_entry.contains("self.full_reauthorize(service, context, request)"),
        "a declined reissue must fall through to the full evaluation"
    );

    let shared_entry = invocation
        .split_once("pub(crate) async fn reauthorize_request(")
        .expect("the shared reauthorization entry point exists")
        .1
        .split_once("\n    /// Applies the proof-shape")
        .expect("the shared entry point has a closed boundary")
        .0;
    assert!(
        !shared_entry.contains("reissue_for_unchanged_view("),
        "the shared entry point must never take the revision-checked shortcut"
    );
    assert!(
        shared_entry.contains("self.full_reauthorize(service, context, request)"),
        "the shared entry point must always fully re-evaluate"
    );
}

// ─── ADR-0118 secret reveal enumeration (WP-597) ───

const MCP_BACKEND_SOURCE: &str =
    include_str!("../../riffdb-api-mcp/src/generated/service_backend.rs");
const AUDIT_SOURCE: &str = include_str!("../../riffdb-service/src/audit.rs");

/// Recursively collects every Rust source under `root`, skipping build
/// output and this test file itself (whose expectation tables spell the
/// enumerated identifiers).
fn rust_sources(root: &std::path::Path, out: &mut Vec<(String, String)>) {
    let entries = std::fs::read_dir(root).expect("workspace directory is readable");
    for entry in entries {
        let entry = entry.expect("directory entry");
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name == "target" || name == ".git" {
                continue;
            }
            rust_sources(&path, out);
        } else if name.ends_with(".rs") && name != "architecture.rs" {
            let contents = std::fs::read_to_string(&path).expect("source file is readable");
            let relative = path
                .components()
                .map(|component| component.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            out.push((relative, contents));
        }
    }
}

/// Strips full-line comments (`//`, `///`, `//!`) so documentation
/// references do not count as call sites. Inline string literals are
/// deliberately NOT stripped: over-counting fails safe (red on drift),
/// under-counting would hide a leak.
fn without_comment_lines(source: &str) -> String {
    source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Every occurrence of the reveal method, the sealed mint, and the
/// test-fixture mint across the ENTIRE workspace (crates/ and tests/,
/// derived by walking the tree — not a hardcoded file list) is enumerated
/// here by exact per-file identifier count, comment lines excluded but test
/// modules INCLUDED. Adding a call anywhere — any crate, any new file, any
/// call form (`.method(...)`, UFCS, through a type alias: the method
/// identifier must be spelled at the call site in every form) — reds this
/// test until the new site is consciously reviewed into the table.
///
/// Known limit: identifier assembly through macros would evade a textual
/// count; the workspace forbids such macro construction of these names by
/// convention, and the sealed constructor makes an evasive call site unable
/// to obtain an authority anyway.
#[test]
fn secret_reveal_call_sites_are_exactly_enumerated_across_the_workspace() {
    let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("repository root");
    let mut sources = Vec::new();
    rust_sources(&repo.join("crates"), &mut sources);
    rust_sources(&repo.join("tests"), &mut sources);
    assert!(
        sources.len() > 300,
        "the walk must sweep the whole workspace, found only {} files",
        sources.len()
    );

    // (identifier, &[(path suffix, exact expected count)])
    let enumerated: &[(&str, &[(&str, usize)])] = &[
        (
            // The ONLY value escape from SecretValue.
            "reveal_for_authorized_display",
            &[
                // Definition plus its two boundary unit tests.
                ("crates/riffdb-policy/src/secret.rs", 3),
                // The single production release point (filter_record).
                ("crates/riffdb-service/src/query_discovery_operations.rs", 1),
            ],
        ),
        (
            // The ONLY authority mint (on the sealed FieldMask).
            "secret_reveal_authorities",
            &[
                // Definition on FieldMask.
                ("crates/riffdb-policy/src/decision.rs", 1),
                // The service helper: its definition, the mask-mint call
                // inside it, and the get_entity and scan_index call sites.
                ("crates/riffdb-service/src/query_discovery_operations.rs", 4),
            ],
        ),
        (
            // The crate-internal sealed constructor.
            "SecretRevealAuthority::sealed(",
            &[
                ("crates/riffdb-policy/src/decision.rs", 1),
                // The two boundary unit tests.
                ("crates/riffdb-policy/src/secret.rs", 2),
            ],
        ),
        (
            // The feature-gated test-fixture mint, unreachable in
            // production builds.
            "SecretRevealAuthority::test_fixture(",
            &[("crates/riffdb-service/src/query_discovery_operations.rs", 2)],
        ),
    ];

    for (identifier, expected) in enumerated {
        for (path, source) in &sources {
            let stripped = without_comment_lines(source);
            let count = stripped.matches(identifier).count();
            let allowed = expected
                .iter()
                .find(|(suffix, _)| path.ends_with(suffix))
                .map_or(0, |(_, count)| *count);
            assert_eq!(
                count, allowed,
                "`{identifier}` occurrence drift in {path}: found {count}, enumerated {allowed} — a new call site is a reviewed event"
            );
        }
    }
}

/// Fail-open guard (ADR-0118): the classification inputs are optional
/// arguments whose omission means "no secrets," so the exact production
/// call sites that supply them are pinned. A read path added without
/// declaring the schema's secret set reds the enumeration test above once
/// it calls the release machinery; this test pins the two operation
/// constructors and the schema-set derivations that feed them.
#[test]
fn secret_classification_inputs_are_supplied_at_every_read_entry() {
    let production = QUERY_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(QUERY_SOURCE, |(production, _)| production);
    assert_eq!(
        production
            .matches("with_secret_classified_fields(secret_fields.clone())")
            .count(),
        2,
        "get_entity and scan_index must both declare the schema's secret set"
    );
    assert_eq!(
        production.matches("secret_fields_for_entity(").count(),
        3,
        "get_entity, scan_index, and discovery must derive the secret set from the compiled schema"
    );
    assert_eq!(
        SYMBOLIC_QUERY_SOURCE
            .matches("secret_fields_for_entity(")
            .count(),
        1,
        "named-query access construction must derive the secret set"
    );
    assert_eq!(
        PROJECTED_QUERY_SOURCE
            .matches("secret_fields_for_entity(")
            .count(),
        1,
        "projected-query access construction must derive the secret set"
    );
}

/// Scanning an index that embeds a secret-classified field releases the
/// field's canonical bytes inside every IndexEntryKey, so the scan policy
/// request must join the embedded secrets to the requested set (ADR-0118) —
/// removing that union reds here before the authorizer ever sees the scan.
#[test]
fn index_scans_treat_embedded_secret_fields_as_projections() {
    let scan = QUERY_SOURCE
        .split_once("OperationRequest::scan_index(")
        .expect("scan_index policy request exists")
        .0;
    assert!(
        scan.contains("for field in index.fields()"),
        "the scan policy request must derive from the index's embedded fields"
    );
    assert!(
        scan.contains("policy_fields.push(*field)"),
        "every embedded non-key index field (secret and non-secret) must join the requested set (F-78)"
    );
    assert!(
        QUERY_SOURCE.contains("required_non_secret_index_fields"),
        "hidden non-secret index component fields must be denied on scan_index (F-78)"
    );
}

/// Audit targets and provenance summaries are value-free by construction
/// (ADR-0118): the audit module must never grow field-value carriage —
/// identities and closed enums only.
#[test]
fn audit_and_provenance_summaries_carry_no_field_values() {
    assert!(
        !AUDIT_SOURCE.contains("CanonicalValue"),
        "audit targets must stay value-free: IDs and closed enums only"
    );
    assert!(
        !AUDIT_SOURCE.contains("CanonicalRecord"),
        "audit targets must not carry records"
    );
}

/// The MCP entity and index renderings must consume the withheld-field list;
/// reverting to the redaction-blind record renderer reds here before any
/// sweep runs.
#[test]
fn mcp_record_renderings_consume_withheld_secret_fields() {
    assert!(
        MCP_BACKEND_SOURCE.contains("entity.redacted_fields()"),
        "entity rendering must pass the withheld-field list"
    );
    assert!(
        MCP_BACKEND_SOURCE.contains("row.redacted_fields()"),
        "index-row rendering must pass the withheld-field list"
    );
}

#[test]
fn pinned_reactive_operations_resolve_row_policy_against_pinned_bundle_and_recheck_activation() {
    assert!(
        !CONSUMER_SOURCE.contains("prepared.catalog.bundle().bundle()"),
        "consumer operations authorize against pinned_bundle and must never resolve row policy against the active catalog bundle"
    );
    let event_resolutions = CONSUMER_SOURCE
        .match_indices("resolve_event_row_authorities(")
        .count();
    let contextual_resolutions = CONSUMER_SOURCE
        .match_indices("resolve_contextual_row_authorities(")
        .count();
    assert_eq!(
        (event_resolutions, contextual_resolutions),
        (5, 1),
        "expected five event row-policy resolution sites, including position mapping, and one contextual hydration resolution site"
    );
    for marker in [
        "resolve_event_row_authorities(",
        "resolve_contextual_row_authorities(",
    ] {
        for (offset, _) in CONSUMER_SOURCE.match_indices(marker) {
            let window = &CONSUMER_SOURCE[offset..(offset + 240).min(CONSUMER_SOURCE.len())];
            assert!(
                window.contains("prepared.pinned_bundle.bundle()"),
                "consumer row-policy resolution at offset {offset} must target prepared.pinned_bundle.bundle()"
            );
        }
    }

    let refresh_helper = CONSUMER_SOURCE
        .split_once("async fn refresh_consumer_catalog(")
        .expect("consumer catalog serving-window refresh helper exists")
        .1
        .split_once("async fn inspect_consumer(")
        .expect("consumer catalog refresh helper has a closed boundary")
        .0;
    assert!(
        refresh_helper.contains("serving_window_exact_bundle(")
            && refresh_helper.contains("PublicError::contract_mismatch("),
        "refresh_consumer_catalog must enforce serving_window_exact_bundle and refuse ContractMismatch"
    );
    for (fn_start, fn_end) in [
        (
            "async fn consume_dispatch(",
            "async fn finalize_consumer_delivery(",
        ),
        (
            "async fn finalize_consumer_delivery(",
            "async fn hydrate_contextual_delivery(",
        ),
        (
            "async fn submit_consumer_mutation(",
            "async fn submit_protected_consumer_lease(",
        ),
        (
            "async fn submit_protected_consumer_lease(",
            "async fn submit_consumer_resolution(",
        ),
        (
            "async fn submit_consumer_resolution(",
            "async fn consume_stream(",
        ),
        (
            "async fn execute_contextual_reaction_operation(",
            "pub(crate) fn bind_reaction_idempotency(",
        ),
        (
            "async fn submit_consumer_acknowledgement_batch(",
            "async fn seek(",
        ),
    ] {
        let body = CONSUMER_SOURCE
            .split_once(fn_start)
            .unwrap_or_else(|| panic!("missing consumer function {fn_start}"))
            .1
            .split_once(fn_end)
            .unwrap_or_else(|| panic!("missing consumer boundary {fn_end}"))
            .0;
        assert!(
            body.contains("refresh_consumer_catalog("),
            "{fn_start} must refresh the active catalog and verify the serving window"
        );
    }

    let execute_current = LIVE_QUERY_SOURCE
        .split_once("async fn execute_current(")
        .expect("live query execute_current exists")
        .1
        .split_once("async fn current_definition_matches(")
        .expect("live query execute_current has a closed boundary")
        .0;
    let (_, after_query) = execute_current
        .split_once("execute_authorized_query_page(")
        .expect("execute_current executes the authorized query page");
    assert!(
        after_query
            .matches("self.current_definition_matches().await?")
            .count()
            >= 2,
        "execute_current must recheck current_definition_matches on both query error and query success"
    );
    let err_arm = after_query
        .split_once("Err(error) =>")
        .expect("execute_current handles query execution errors explicitly")
        .1
        .split_once("self.authorized_now()?")
        .expect("execute_current revalidates authorization after query execution")
        .0;
    let recheck = err_arm
        .find("self.current_definition_matches().await?")
        .expect("execution error retests the live query definition");
    let map_error = err_arm
        .find("return Err(match error {")
        .expect("execution error maps to a typed live query closure");
    assert!(
        recheck < map_error,
        "the definition check precedes the closure"
    );

    let event_tail = EVENT_SOURCE
        .split_once("wait_for_tail_notification(")
        .expect("event tail wait exists")
        .1
        .split_once("async fn establish_tail_source(")
        .expect("event tail wait has a closed boundary")
        .0;
    assert!(
        event_tail.contains("prepare_catalog_for_active_invocation(")
            && event_tail.contains(".reauthorize_request("),
        "event tail wakeup must refresh the active catalog and reauthorize against the refreshed pointer"
    );
}

fn workspace_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("workspace root two levels above riffdb-service")
        .to_path_buf()
}

fn strip_cfg_test_module(source: &str) -> &str {
    let bytes = source.as_bytes();
    let needle = b"\n#[cfg(test)]";
    let mut offset = 0;
    while let Some(found) = source[offset..].find("\n#[cfg(test)]") {
        let start = offset + found;
        let rest = &source[start + needle.len()..];
        let trimmed = rest.trim_start();
        if trimmed.starts_with("mod tests")
            || trimmed.starts_with("pub mod tests")
            || trimmed.starts_with("pub(crate) mod tests")
            || trimmed.starts_with("pub(super) mod tests")
        {
            return &source[..start];
        }
        offset = start + needle.len();
        if offset >= bytes.len() {
            break;
        }
    }
    source
}

fn production_crate_src_files(root: &std::path::Path) -> Vec<(String, std::path::PathBuf)> {
    let mut files = Vec::new();
    let crates_dir = root.join("crates");
    let mut stack = Vec::new();
    for entry in std::fs::read_dir(&crates_dir).expect("read crates/") {
        let entry = entry.expect("crates entry");
        let src = entry.path().join("src");
        if src.is_dir() {
            stack.push(src);
        }
    }
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("read src dir") {
            let entry = entry.expect("src entry");
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let rel = path
                    .strip_prefix(root)
                    .expect("path inside workspace")
                    .components()
                    .map(|component| component.as_os_str().to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/");
                if rel.ends_with("_tests.rs")
                    || rel.contains("/tests/")
                    || rel.ends_with("/tests.rs")
                    || rel == "crates/riffdb-storage-redb/src/query.rs"
                {
                    continue;
                }
                files.push((rel, path));
            }
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

fn manifest_production_dependencies(cargo_toml: &str) -> String {
    let mut in_deps = false;
    let mut section = String::new();
    for line in cargo_toml.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_deps = trimmed == "[dependencies]";
            continue;
        }
        if in_deps && !trimmed.starts_with('#') {
            section.push_str(trimmed);
            section.push('\n');
        }
    }
    section
}

// req: RAP-006, RAP-007, RAP-008, RAP-011
#[test]
fn public_surface_crates_cannot_reach_raw_storage_readers() {
    let root = workspace_root();

    // 1. Public-surface crates (except offline CLI maintenance's redb admin
    //    helpers) may not depend on storage crates in production [dependencies].
    for crate_name in [
        "riffdb-api-grpc",
        "riffdb-api-mcp",
        "riffdb-mcp-stdio",
        "riffdb-client-rust",
        "riffdb-driver-host",
        "riffdb-client-python-native",
        "riffdb-service",
    ] {
        let manifest_path = root.join("crates").join(crate_name).join("Cargo.toml");
        let manifest = std::fs::read_to_string(&manifest_path)
            .unwrap_or_else(|err| panic!("read {}: {err}", manifest_path.display()));
        let deps = manifest_production_dependencies(&manifest);
        assert!(
            !deps.contains("riffdb-storage-api") && !deps.contains("riffdb-storage-redb"),
            "public-surface crate `{crate_name}` must not depend on raw storage crates in [dependencies]"
        );
    }

    let raw_reader_names = [
        "AuthoritativePointReader",
        "AuthoritativeScanReader",
        "FilteredAuthoritativeScanReader",
        "OwnedSnapshotReader",
        "ProviderPolicySourceReaderV1",
        "PartitionEventRouteReader",
        "ApplicationExportSnapshotReader",
        "ApplicationExportSnapshotPort",
        "EventConsumerRepository",
        "SnapshotReader",
        "AuthoritativeEntitySnapshotReader",
        "ProjectionQueryReader",
        "VectorObservationRepository",
        "VectorEvidenceIndexRepository",
    ];
    let view_ctor_names = [
        "PolicyScopedView::new(",
        "CommandPolicyView::new(",
        "AdministrativeReadAuthorityV1::mint(",
        "ViewConstructionToken::mint(",
    ];
    let public_surface_prefixes = [
        "crates/riffdb-api-grpc/",
        "crates/riffdb-api-mcp/",
        "crates/riffdb-cli/",
        "crates/riffdb-mcp-stdio/",
        "crates/riffdb-client-rust/",
        "crates/riffdb-driver-host/",
        "crates/riffdb-client-python-native/",
        "crates/riffdb-service/",
    ];

    let mut raw_reader_files = std::collections::BTreeSet::new();
    let mut view_ctor_files = std::collections::BTreeSet::new();
    let mut token_mint_files = std::collections::BTreeSet::new();

    for (rel, path) in production_crate_src_files(&root) {
        let full = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("read {rel}: {err}"));
        let prod = strip_cfg_test_module(&full);
        for line in prod.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") {
                continue;
            }
            if raw_reader_names.iter().any(|name| trimmed.contains(name)) {
                assert!(
                    !public_surface_prefixes
                        .iter()
                        .any(|prefix| rel.starts_with(prefix)),
                    "public-surface file `{rel}` must not name a raw storage reader: {trimmed}"
                );
                raw_reader_files.insert(rel.clone());
            }
            if view_ctor_names.iter().any(|name| trimmed.contains(name)) {
                view_ctor_files.insert(rel.clone());
            }
            if trimmed.contains("ViewConstructionToken::mint(")
                || trimmed.contains("AdministrativeReadAuthorityV1::mint(")
            {
                token_mint_files.insert(rel.clone());
            }
        }
    }

    // 2. Exact enumeration of every production raw-reader site.
    let expected_raw_reader_files: std::collections::BTreeSet<String> = [
        "crates/riffdb-catalog/src/event_replay.rs",
        "crates/riffdb-catalog/src/event_replay_acknowledgement.rs",
        "crates/riffdb-columnar/src/apply.rs",
        "crates/riffdb-columnar/src/engine.rs",
        "crates/riffdb-columnar/src/generation_v2.rs",
        "crates/riffdb-columnar/src/streaming_v2.rs",
        "crates/riffdb-commit/src/audit_executor.rs",
        "crates/riffdb-commit/src/command_attempt.rs",
        "crates/riffdb-commit/src/command_execution.rs",
        "crates/riffdb-commit/src/read_only_execution.rs",
        "crates/riffdb-projection/src/batch.rs",
        "crates/riffdb-projection/src/control.rs",
        "crates/riffdb-projection/src/evaluator.rs",
        "crates/riffdb-projection/src/query.rs",
        "crates/riffdb-projection/src/recovery.rs",
        "crates/riffdb-query-executor/src/storage_executor.rs",
        "crates/riffdb-server/src/application_export_adapter.rs",
        "crates/riffdb-server/src/columnar_adapter.rs",
        "crates/riffdb-server/src/columnar_vector_view.rs",
        "crates/riffdb-server/src/columnar_worker.rs",
        "crates/riffdb-server/src/consumer_adapter.rs",
        "crates/riffdb-server/src/exact_text_adapter.rs",
        "crates/riffdb-server/src/operational_status.rs",
        "crates/riffdb-server/src/projection_adapter.rs",
        "crates/riffdb-server/src/projection_read_source.rs",
        "crates/riffdb-server/src/projection_worker.rs",
        "crates/riffdb-server/src/projection_worker_repository.rs",
        "crates/riffdb-server/src/read_adapters.rs",
        "crates/riffdb-server/src/replication_bootstrap.rs",
        "crates/riffdb-server/src/replication_follower_read_catalog.rs",
        "crates/riffdb-server/src/replication_follower_reads.rs",
        "crates/riffdb-server/src/storage.rs",
        "crates/riffdb-storage-api/src/application_export.rs",
        "crates/riffdb-storage-api/src/authoritative.rs",
        "crates/riffdb-storage-api/src/consumer.rs",
        "crates/riffdb-storage-api/src/entity_snapshot.rs",
        "crates/riffdb-storage-api/src/event_route.rs",
        "crates/riffdb-storage-api/src/owned_snapshot.rs",
        "crates/riffdb-storage-api/src/projection.rs",
        "crates/riffdb-storage-api/src/projection/batch.rs",
        "crates/riffdb-storage-api/src/snapshot.rs",
        "crates/riffdb-storage-api/src/vector_evidence.rs",
        "crates/riffdb-storage-redb/src/application.rs",
        "crates/riffdb-storage-redb/src/application_export.rs",
        "crates/riffdb-storage-redb/src/consumer.rs",
        "crates/riffdb-storage-redb/src/consumer_ports.rs",
        "crates/riffdb-storage-redb/src/derived.rs",
        "crates/riffdb-storage-redb/src/derived/batch.rs",
        "crates/riffdb-storage-redb/src/maintenance/bootstrap_projection.rs",
        "crates/riffdb-storage-redb/src/migration_stage.rs",
        "crates/riffdb-storage-redb/src/owned_snapshot.rs",
        "crates/riffdb-storage-redb/src/owned_snapshot_metadata.rs",
        "crates/riffdb-storage-redb/src/owned_snapshot_provider_read.rs",
        "crates/riffdb-storage-redb/src/reads.rs",
        "crates/riffdb-storage-redb/src/shared_ports.rs",
        "crates/riffdb-storage-redb/src/store_follower_projection.rs",
        "crates/riffdb-storage-redb/src/store_follower_recovery.rs",
        "crates/riffdb-storage-redb/src/store_follower_tests/journaled_transitions.rs",
        "crates/riffdb-testkit/src/inspection.rs",
        "crates/riffdb-testkit/src/inspection_correlated.rs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(
        raw_reader_files, expected_raw_reader_files,
        "raw storage reader call sites drifted from ADR-0428 decision 2's closed inventory"
    );

    // 3. Exact enumeration of every production view-constructor site, and
    //    minting confined strictly to riffdb-policy/src/row_authority.rs.
    let expected_view_ctor_files: std::collections::BTreeSet<String> = [
        "crates/riffdb-commit/src/command_attempt.rs",
        "crates/riffdb-commit/src/command_preparation.rs",
        "crates/riffdb-commit/src/read_only_execution.rs",
        "crates/riffdb-policy/src/row_authority.rs",
        "crates/riffdb-service/src/consumer_operations.rs",
        "crates/riffdb-service/src/event_operations.rs",
        "crates/riffdb-service/src/live_query.rs",
        "crates/riffdb-service/src/projected_query.rs",
        "crates/riffdb-service/src/query_discovery_operations.rs",
        "crates/riffdb-service/src/symbolic_query.rs",
        "crates/riffdb-service/src/symbolic_query_tokenized.rs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(
        view_ctor_files, expected_view_ctor_files,
        "view-constructor call sites drifted from ADR-0428 decision 2's closed inventory"
    );
    assert_eq!(
        token_mint_files,
        std::collections::BTreeSet::from(["crates/riffdb-policy/src/row_authority.rs".to_owned()]),
        "ViewConstructionToken and AdministrativeReadAuthorityV1 may only be minted in riffdb-policy/src/row_authority.rs"
    );

    let row_authority_src =
        std::fs::read_to_string(root.join("crates/riffdb-policy/src/row_authority.rs"))
            .expect("read row_authority.rs");
    assert!(
        row_authority_src.contains("pub(crate) const fn mint() -> Self"),
        "ViewConstructionToken::mint must stay pub(crate) in riffdb-policy"
    );
}

// req: RAP-006, RAP-007, RAP-008, RAP-011
#[test]
fn every_application_read_port_takes_a_policy_scoped_view() {
    let root = workspace_root();

    // 1. Deleted Option resolvers, unfiltered port fallbacks, and unprotected
    //    consumer/replay variants may not reappear in production sources.
    let audited_files = [
        "crates/riffdb-policy/src/lib.rs",
        "crates/riffdb-policy/src/row_policy.rs",
        "crates/riffdb-policy/src/row_authority.rs",
        "crates/riffdb-columnar/src/lib.rs",
        "crates/riffdb-columnar/src/query.rs",
        "crates/riffdb-columnar/src/engine.rs",
        "crates/riffdb-query-executor/src/lib.rs",
        "crates/riffdb-query-executor/src/storage_executor.rs",
        "crates/riffdb-commit/src/command_preparation.rs",
        "crates/riffdb-commit/src/command_admission.rs",
        "crates/riffdb-commit/src/command_attempt.rs",
        "crates/riffdb-commit/src/read_only_execution.rs",
        "crates/riffdb-service/src/ports.rs",
        "crates/riffdb-service/src/command_operations.rs",
        "crates/riffdb-service/src/commit_operations.rs",
        "crates/riffdb-service/src/query_discovery_operations.rs",
        "crates/riffdb-service/src/projected_query.rs",
        "crates/riffdb-service/src/symbolic_query.rs",
        "crates/riffdb-service/src/symbolic_query_columnar_page.rs",
        "crates/riffdb-service/src/symbolic_query_tokenized.rs",
        "crates/riffdb-service/src/live_query.rs",
        "crates/riffdb-service/src/event_operations.rs",
        "crates/riffdb-service/src/consumer_operations.rs",
        "crates/riffdb-server/src/read_adapters.rs",
        "crates/riffdb-server/src/read_adapters_follower.rs",
        "crates/riffdb-server/src/consumer_adapter.rs",
        "crates/riffdb-server/src/application_export_adapter.rs",
        "crates/riffdb-server/src/columnar_vector_view.rs",
        "crates/riffdb-server/src/exact_text_adapter.rs",
        "crates/riffdb-server/src/exact_text_delta.rs",
        "crates/riffdb-server/src/exact_source_rows.rs",
    ];
    for rel in audited_files {
        let full = std::fs::read_to_string(root.join(rel))
            .unwrap_or_else(|err| panic!("read {rel}: {err}"));
        let prod = strip_cfg_test_module(&full);
        for forbidden in [
            "AuthorizedQueryRowPolicyContextV1",
            "Option<PolicyScopedView>",
            "Option<&PolicyScopedView>",
            "Option<OwnedCapacitySharedV1<PolicyScopedView>>",
            "Option<riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>>",
            "Option<CommandPolicyView>",
            "Option<&CommandPolicyView>",
            "resolve_authorized_query_row_policy_context",
            "resolve_authorized_event_row_policy_context",
            "resolve_authorized_event_replay_row_policy_context",
            "resolve_authorized_contextual_row_policy_context",
            "resolve_authorized_command_row_policy_context",
            "resolve_authorized_application_export_row_policy_context",
            "AuthoritativeEventReplayRequest::unrestricted",
            "execute_policy_query_page",
            "execute_policy_query_group",
            "execute_policy_operational_query_page",
            "execute_policy_provider_query_page",
            "ProtectedValidateLease",
            "ProtectedLease",
            "ProtectedAcknowledge",
            "ProtectedNegativeAcknowledge",
            "reserve_vector_observation",
            "reserve_vector_evidence",
        ] {
            assert!(
                !prod.contains(forbidden),
                "deleted unfiltered or Option-based policy surface `{forbidden}` reappeared in {rel}"
            );
        }
    }

    // 2. QueryReadView is sealed in shipped builds and every data method takes
    //    non-optional &PolicyScopedView; QueryExecutionPort takes &PolicyScopedView
    //    on every execution and inspection method.
    let qe_lib = std::fs::read_to_string(root.join("crates/riffdb-query-executor/src/lib.rs"))
        .expect("read query-executor lib.rs");
    assert!(
        qe_lib.contains("pub trait QueryReadView: sealed_query_read_view::Sealed"),
        "QueryReadView must be sealed in shipped builds"
    );
    let qrv_trait = qe_lib
        .split_once("pub trait QueryReadView")
        .expect("QueryReadView trait")
        .1
        .split_once("pub struct QueryContinuation")
        .expect("QueryReadView end")
        .0;
    assert_eq!(
        qrv_trait.matches("policy: &PolicyScopedView").count(),
        8,
        "all eight QueryReadView data methods (point, dependent_point_batch, scan, dependent_point_batch_until_hidden_ceiling, scan_page_without_lookahead, scan_covered, scan_covered_rows, nearest) must take &PolicyScopedView"
    );
    let qep_trait = qe_lib
        .split_once("pub trait QueryExecutionPort")
        .expect("QueryExecutionPort trait")
        .1
        .split_once("pub struct QueryExecutionRequest")
        .expect("QueryExecutionPort end")
        .0;
    assert_eq!(
        qep_trait.matches("policy: &PolicyScopedView").count(),
        8,
        "all eight QueryExecutionPort methods must take non-optional &PolicyScopedView"
    );

    // 3. AuthoritativeReadPort administrative endpoints require
    //    AdministrativeReadAuthorityV1, and replay + consumer + projection
    //    requests carry non-optional PolicyScopedView.
    let ports_src = std::fs::read_to_string(root.join("crates/riffdb-service/src/ports.rs"))
        .expect("read service ports.rs");
    let auth_read_trait = ports_src
        .split_once("pub trait AuthoritativeReadPort: Send + Sync {")
        .expect("AuthoritativeReadPort trait")
        .1
        .split_once("\n}\n")
        .expect("AuthoritativeReadPort end")
        .0;
    assert_eq!(
        auth_read_trait
            .matches("AdministrativeReadAuthorityV1")
            .count(),
        5,
        "all five administrative read methods (entity, index, commit, scan_commits, trace_provenance) must require AdministrativeReadAuthorityV1"
    );
    assert!(
        EVENT_SOURCE.contains("policy: Box<PolicyScopedView>,")
            || EVENT_SOURCE.contains("policy: PolicyScopedView,"),
        "AuthoritativeEventReplayRequest must carry non-optional PolicyScopedView"
    );
    assert!(
        CONSUMER_SOURCE.contains("policy: Box<PolicyScopedView>,")
            || CONSUMER_SOURCE.contains("policy: PolicyScopedView,"),
        "EventConsumerPortRequest must carry non-optional PolicyScopedView"
    );
    assert_eq!(
        ports_src
            .matches("row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,")
            .count(),
        12,
        "all six projection request DTOs and constructors must carry non-optional OwnedCapacitySharedV1<PolicyScopedView>"
    );

    // 4. Columnar public query entry points require AuthorizedProjectedRowAdmissionV1;
    //    unfiltered helpers exist only under test / test-fixtures.
    let columnar_query = std::fs::read_to_string(root.join("crates/riffdb-columnar/src/query.rs"))
        .expect("read columnar query.rs");
    assert!(
        columnar_query.contains(
            "#[cfg(any(test, feature = \"test-fixtures\"))]\n#[doc(hidden)]\npub fn query_snapshot("
        ),
        "unfiltered columnar query_snapshot must be gated to test/test-fixtures"
    );
    assert!(
        columnar_query.contains("#[cfg(any(test, feature = \"test-fixtures\"))]\n#[doc(hidden)]\npub fn nearest_query_snapshot("),
        "unfiltered columnar nearest_query_snapshot must be gated to test/test-fixtures"
    );
    assert!(
        columnar_query.contains("admission: &AuthorizedProjectedRowAdmissionV1,"),
        "columnar snapshot execution must require &AuthorizedProjectedRowAdmissionV1"
    );

    // 5. Application export adapter routes exclusively through
    //    resolve_application_export_authority and PolicyScopedView.
    let export_adapter = std::fs::read_to_string(
        root.join("crates/riffdb-server/src/application_export_adapter.rs"),
    )
    .expect("read application_export_adapter.rs");
    assert!(
        export_adapter.contains("resolve_application_export_authority(")
            && export_adapter.contains("decide_row_read(")
            && export_adapter.contains("decide_event_release("),
        "application export adapter must route row and event decisions through PolicyScopedView"
    );
}

/// `ADR-0428` decision 5: every `AuthoritativeReadinessFailure::Integrity`
/// production call site across the workspace carries a typed
/// `StorageCorruption` cause and comes only from the audited authoritative
/// corruption sites.
// req: RAP-017
#[test]
fn every_integrity_readiness_call_site_carries_a_typed_storage_corruption_cause() {
    fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }

    assert_eq!(
        riffdb_service::StorageCorruption::ALL.len(),
        5,
        "StorageCorruption must enumerate all five ADR-0428 decision 5 causes"
    );

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root");
    let crates_dir = root.join("crates");
    let mut rs_files = Vec::new();
    for entry in std::fs::read_dir(&crates_dir)
        .expect("read crates dir")
        .flatten()
    {
        let src_dir = entry.path().join("src");
        if src_dir.is_dir() {
            collect_rs_files(&src_dir, &mut rs_files);
        }
    }
    rs_files.sort();

    // Files that define or match on `AuthoritativeReadinessFailure::Integrity`
    // rather than invoking `fail_authoritative_readiness`.
    let definition_and_match_files = [
        "crates/riffdb-observability/src/metrics.rs",
        "crates/riffdb-observability/src/service.rs",
        "crates/riffdb-observability/src/tracing_layer.rs",
        "crates/riffdb-server/src/runtime_support.rs",
    ];

    let mut observed_call_site_files = std::collections::BTreeMap::<String, usize>::new();
    let needle = "AuthoritativeReadinessFailure::Integrity";
    for path in rs_files {
        let rel = path
            .strip_prefix(root)
            .expect("relative path")
            .to_string_lossy()
            .replace('\\', "/");
        if definition_and_match_files.contains(&rel.as_str()) {
            continue;
        }
        let full = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("read {rel}: {err}"));
        let prod = strip_cfg_test_module(&full);
        let mut rest = prod;
        let mut count = 0usize;
        while let Some(pos) = rest.find(needle) {
            let after = &rest[pos + needle.len()..];
            assert!(
                after.starts_with('('),
                "untyped AuthoritativeReadinessFailure::Integrity in {rel}; every Integrity readiness site must carry a typed StorageCorruption cause"
            );
            count += 1;
            rest = after;
        }
        if count > 0 {
            observed_call_site_files.insert(rel, count);
        }
    }

    let expected: std::collections::BTreeMap<String, usize> = [
        ("crates/riffdb-server/src/notifications.rs", 5),
        ("crates/riffdb-server/src/port_driver.rs", 2),
        ("crates/riffdb-server/src/scrub_worker.rs", 1),
        ("crates/riffdb-server/src/storage.rs", 1),
        ("crates/riffdb-service/src/command_operations.rs", 1),
        ("crates/riffdb-service/src/commit_operations.rs", 1),
        ("crates/riffdb-service/src/contract_operations.rs", 1),
        ("crates/riffdb-service/src/live_query.rs", 3),
        ("crates/riffdb-service/src/maintenance_operations.rs", 4),
        ("crates/riffdb-service/src/service.rs", 4),
    ]
    .into_iter()
    .map(|(path, count)| (path.to_owned(), count))
    .collect();

    assert_eq!(
        observed_call_site_files, expected,
        "production AuthoritativeReadinessFailure::Integrity call sites changed; audit every site against ADR-0428 decision 5"
    );
}
