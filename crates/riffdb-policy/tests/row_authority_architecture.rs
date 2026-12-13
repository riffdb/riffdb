#![forbid(unsafe_code)]

//! Architecture proof for `OBL-0428-3`: the row-policy decision has one
//! definition (`decide_row_read_v1`) and zero duplicate copies (`ADR-0428`
//! decision 3).

use std::collections::BTreeSet;
use std::fs;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};

use riffdb_policy::{
    AuthorizationClock, AuthorizationClockError, CurrentAuthorizer, Decision,
    NoopAuthorizationTelemetry, OperationRequest, PolicyCode, RowPolicyOperationClassV1,
    row_policy_operation_class,
};
use riffdb_testkit::authorization::{
    AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
};
use riffdb_types::{
    ActorId, ActorKind, ApplicationRoleHash, Audience, CapabilityGrantV1,
    CapabilityPermissionKindV1, CapabilityPermissionV1, CapabilityPermissionsV1,
    CapabilityPrincipalFactsV1, CapabilityRowPolicyBindingV1, CapabilityRowPolicyGrantV1,
    CapabilityRowPolicyOperationV1, ContractLineage, DatabaseId, EntityTypeId, Environment,
    PartitionScopeV1, RowPolicyName, ServiceOperationV1, TenantScope, Timestamp,
};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root two levels above riffdb-policy")
        .to_path_buf()
}

fn collect_crate_src_rust_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let crates_dir = root.join("crates");
    let mut stack = Vec::new();
    for entry in fs::read_dir(&crates_dir).expect("read crates/") {
        let entry = entry.expect("crates entry");
        let src = entry.path().join("src");
        if src.is_dir() {
            stack.push(src);
        }
    }
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).expect("read src dir") {
            let entry = entry.expect("src entry");
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn relative_unix(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .expect("path inside workspace")
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

// req: RAP-006, RAP-007, RAP-008, RAP-011
#[test]
fn the_row_policy_decision_has_one_definition() {
    let root = workspace_root();
    let files = collect_crate_src_rust_files(&root);
    assert!(
        !files.is_empty(),
        "expected workspace crate source files under crates/*/src"
    );

    let mut decision_definitions = Vec::new();
    let mut evaluate_call_files = BTreeSet::new();

    for path in &files {
        let rel = relative_unix(&root, path);
        let source = fs::read_to_string(path).unwrap_or_else(|err| panic!("read {rel}: {err}"));

        for forbidden in [
            "allows_policy_record",
            "policy_allows_row",
            "filter_authorized_rows",
            "policy_visible_count",
        ] {
            assert!(
                !source.contains(forbidden),
                "duplicate or deleted row-policy decision helper `{forbidden}` must not appear in {rel}"
            );
        }

        for (index, line) in source.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") {
                continue;
            }
            if trimmed.contains("fn decide_row_read_v1") {
                decision_definitions.push(format!("{rel}:{}", index + 1));
            }
            if trimmed.contains("evaluate_row_policy(")
                && !trimmed.starts_with("pub fn evaluate_row_policy(")
                && !trimmed.starts_with("fn evaluate_row_policy(")
            {
                evaluate_call_files.insert(rel.clone());
            }
        }
    }

    assert_eq!(
        decision_definitions.len(),
        1,
        "expected exactly one `fn decide_row_read_v1` definition across crates/*/src, found {decision_definitions:?}"
    );
    assert!(
        decision_definitions[0].starts_with("crates/riffdb-policy/src/row_authority.rs:"),
        "the sole row-policy decision function must live in crates/riffdb-policy/src/row_authority.rs, found {:?}",
        decision_definitions[0]
    );

    let expected_evaluate_files = BTreeSet::from([
        "crates/riffdb-policy/src/row_authority.rs".to_owned(),
        "crates/riffdb-policy/src/row_policy.rs".to_owned(),
    ]);
    assert!(
        evaluate_call_files.is_subset(&expected_evaluate_files),
        "only crates/riffdb-policy may invoke `evaluate_row_policy(`; unexpected callers: {:?}",
        evaluate_call_files
            .difference(&expected_evaluate_files)
            .collect::<Vec<_>>()
    );
}

struct FixedClock(Timestamp);

impl AuthorizationClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
        Ok(self.0)
    }
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-017
#[test]
fn every_service_operation_has_one_row_policy_class() {
    let root = workspace_root();
    let authorizer_source = fs::read_to_string(root.join("crates/riffdb-policy/src/authorizer.rs"))
        .expect("read authorizer.rs");
    let fn_start = authorizer_source
        .find("pub const fn row_policy_operation_class(")
        .expect("row_policy_operation_class definition must exist");
    let fn_rest = &authorizer_source[fn_start..];
    let fn_end = fn_rest
        .find("\n}\n")
        .expect("row_policy_operation_class body must terminate cleanly");
    let fn_body = &fn_rest[..fn_end];
    assert!(
        !fn_body.contains("_ =>"),
        "row_policy_operation_class must classify every ServiceOperationV1 variant by name with no wildcard arm"
    );

    let policy_scoped = [
        ServiceOperationV1::ExecuteCommand,
        ServiceOperationV1::ResolveCommandOutcome,
        ServiceOperationV1::RecoverCommandOutcome,
        ServiceOperationV1::ExecuteQuery,
        ServiceOperationV1::ExecuteProjectedQuery,
        ServiceOperationV1::WatchNamedQuery,
        ServiceOperationV1::InspectVectorState,
        ServiceOperationV1::ReplayEvents,
        ServiceOperationV1::TailEvents,
        ServiceOperationV1::ConsumeEventStream,
        ServiceOperationV1::AcknowledgeEventStream,
        ServiceOperationV1::NegativeAcknowledgeEventStream,
        ServiceOperationV1::SeekEventStreamConsumer,
        ServiceOperationV1::RetireEventStreamConsumer,
        ServiceOperationV1::GetEventStreamConsumerStatus,
        ServiceOperationV1::ConsumeContextualSubscription,
        ServiceOperationV1::AcknowledgeContextualSubscription,
        ServiceOperationV1::NegativeAcknowledgeContextualSubscription,
        ServiceOperationV1::GetContextualSubscriptionStatus,
        ServiceOperationV1::ExecuteContextualReaction,
        ServiceOperationV1::AbandonSaga,
        ServiceOperationV1::StartApplicationReimport,
        ServiceOperationV1::ApplyApplicationReimportPage,
        ServiceOperationV1::GetApplicationReimport,
        ServiceOperationV1::CancelApplicationReimport,
        ServiceOperationV1::GetProjectionStatus,
    ];
    let by_bound_scope = [
        ServiceOperationV1::StartApplicationExport,
        ServiceOperationV1::GetApplicationExportPage,
        ServiceOperationV1::GetApplicationExport,
        ServiceOperationV1::CancelApplicationExport,
    ];
    let refused = [
        ServiceOperationV1::GetEntity,
        ServiceOperationV1::ScanIndex,
        ServiceOperationV1::QueryProjection,
        ServiceOperationV1::GetCommit,
        ServiceOperationV1::ScanCommits,
        ServiceOperationV1::TraceProvenance,
        ServiceOperationV1::GetReactiveWakeup,
        ServiceOperationV1::SubscribeToCommits,
        ServiceOperationV1::ListPendingOutboxDeliveries,
        ServiceOperationV1::GetStatistics,
    ];
    let administrative = [
        ServiceOperationV1::DeployContract,
        ServiceOperationV1::DeployQueryModule,
        ServiceOperationV1::DeployReactiveModule,
        ServiceOperationV1::ApplyContractMigration,
        ServiceOperationV1::CreateCapability,
        ServiceOperationV1::RevokeCapability,
        ServiceOperationV1::StartApplicationInstallation,
        ServiceOperationV1::GetApplicationInstallation,
        ServiceOperationV1::RegisterFollower,
        ServiceOperationV1::RetireFollower,
        ServiceOperationV1::FenceReplicationPrimary,
        ServiceOperationV1::StreamChangelog,
        ServiceOperationV1::PromoteFollower,
        ServiceOperationV1::AcknowledgePromotionReceiptLoss,
        ServiceOperationV1::GetClusterStatus,
        ServiceOperationV1::ChangeCluster,
    ];
    let no_application_rows = [
        ServiceOperationV1::ValidateContract,
        ServiceOperationV1::ExplainCommand,
        ServiceOperationV1::GetActiveContract,
        ServiceOperationV1::GetContractVersion,
        ServiceOperationV1::GetHealth,
        ServiceOperationV1::DiscoverCommandTools,
        ServiceOperationV1::DiscoverResources,
        ServiceOperationV1::DescribeContract,
        ServiceOperationV1::CheckQuery,
        ServiceOperationV1::ExplainQuery,
        ServiceOperationV1::DescribeEvent,
    ];

    assert_eq!(
        policy_scoped.len()
            + by_bound_scope.len()
            + refused.len()
            + administrative.len()
            + no_application_rows.len(),
        ServiceOperationV1::ALL.len(),
        "every ServiceOperationV1 variant must belong to exactly one ADR-0428 decision 4 class"
    );

    for operation in ServiceOperationV1::ALL {
        let expected = if policy_scoped.contains(&operation) {
            RowPolicyOperationClassV1::PolicyScoped
        } else if by_bound_scope.contains(&operation) {
            RowPolicyOperationClassV1::ByBoundScope
        } else if refused.contains(&operation) {
            RowPolicyOperationClassV1::RefusedWithRowPolicyGrant
        } else if administrative.contains(&operation) {
            RowPolicyOperationClassV1::Administrative
        } else if no_application_rows.contains(&operation) {
            RowPolicyOperationClassV1::NoApplicationRows
        } else {
            panic!("ServiceOperationV1::{operation:?} is missing from ADR-0428 decision 4 table");
        };
        assert_eq!(
            row_policy_operation_class(operation),
            expected,
            "row_policy_operation_class drifted for ServiceOperationV1::{operation:?}"
        );
    }

    // Prove ADR-0428 decision 4's three newly refused operations are denied to
    // any capability carrying a row-policy grant and allowed to an otherwise
    // identical capability without a row-policy grant.
    let database_id = DatabaseId::from_unix_milliseconds_and_random(1, [0x11; 10]).unwrap();
    let environment = Environment::new("test").unwrap();
    let audience = Audience::new("service-tests").unwrap();
    let role = ApplicationRoleHash::from_bytes([0x44; 32]);
    let lineage = ContractLineage::new("DocumentApp").unwrap();
    let permissions = CapabilityPermissionsV1::new(vec![
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::SubscribeCommits)
            .unwrap(),
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::InspectOutbox).unwrap(),
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::ReadStatistics)
            .unwrap(),
        CapabilityPermissionV1::ApplicationRoleIdentity(role),
    ])
    .unwrap();
    let base_grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        permissions,
        Vec::new(),
        NonZeroU16::new(100).unwrap(),
        Vec::new(),
    )
    .unwrap();
    let protected_grant = base_grant
        .clone()
        .with_row_policy(
            CapabilityRowPolicyGrantV1::new(
                role,
                CapabilityPrincipalFactsV1::empty(),
                vec![
                    CapabilityRowPolicyBindingV1::new(
                        lineage,
                        RowPolicyName::new("DocumentAccess").unwrap(),
                        EntityTypeId::first(),
                        vec![CapabilityRowPolicyOperationV1::Read],
                    )
                    .unwrap(),
                ],
            )
            .unwrap(),
        )
        .unwrap();

    let times = AuthorizationFixtureTimes::new(
        Timestamp::new(100, 0).unwrap(),
        Timestamp::new(1_000, 0).unwrap(),
        Timestamp::new(150, 0).unwrap(),
    );
    let unprotected_fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
        database_id,
        environment.clone(),
        ActorId::new("operator-without-row-policy").unwrap(),
        ActorKind::Service,
        audience.clone(),
        times,
        base_grant,
    ))
    .unwrap();
    let protected_fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
        database_id,
        environment.clone(),
        ActorId::new("caller-with-row-policy").unwrap(),
        ActorKind::Service,
        audience,
        times,
        protected_grant,
    ))
    .unwrap();

    let clock = FixedClock(Timestamp::new(200, 0).unwrap());
    let unprotected_resolver = unprotected_fixture.current_capability_resolver();
    let unprotected_authorizer = CurrentAuthorizer::new(
        &unprotected_resolver,
        &clock,
        &NoopAuthorizationTelemetry,
        database_id,
        environment.clone(),
    );
    let protected_resolver = protected_fixture.current_capability_resolver();
    let protected_authorizer = CurrentAuthorizer::new(
        &protected_resolver,
        &clock,
        &NoopAuthorizationTelemetry,
        database_id,
        environment,
    );

    for request in [
        OperationRequest::subscribe_to_commits(),
        OperationRequest::list_pending_outbox_deliveries(NonZeroU16::new(10).unwrap()),
        OperationRequest::get_statistics(),
    ] {
        assert!(
            matches!(
                unprotected_authorizer
                    .authorize(
                        unprotected_fixture.authenticated_principal(),
                        request.clone()
                    )
                    .expect("unprotected authorize"),
                Decision::Allow(_)
            ),
            "non-row-policy capability with matching permission must be allowed {:?}",
            request.operation()
        );
        assert_eq!(
            protected_authorizer
                .authorize(protected_fixture.authenticated_principal(), request.clone())
                .expect("protected authorize"),
            Decision::Deny(PolicyCode::MissingPermission),
            "row-policy capability must be refused {:?}",
            request.operation()
        );
    }
}
