#![forbid(unsafe_code)]
// req: DRV-001, DRV-012, DRV-015, PYD-002

//! Permanent cross-SDK parity checks over the closed public application error,
//! operation, and authorization-diagnostic taxonomies (`riffdb-errors`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use riffdb_driver_host::{DriverResponse, classify_driver_error_response};
use riffdb_errors::{
    APPLICATION_ERROR_CODES, ApplicationErrorCode, ApplicationOperation,
    AuthorizationDiagnosticCode, IdempotencyDiagnosticCode,
};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn all_application_operations() -> [ApplicationOperation; 11] {
    let all = [
        ApplicationOperation::DescribeContract,
        ApplicationOperation::CheckQuery,
        ApplicationOperation::ExplainQuery,
        ApplicationOperation::ExecuteQuery,
        ApplicationOperation::DeployQueryModule,
        ApplicationOperation::DeployReactiveModule,
        ApplicationOperation::GetQueryModule,
        ApplicationOperation::ExecuteCommand,
        ApplicationOperation::BatchCommand,
        ApplicationOperation::ExecuteProjectedQuery,
        ApplicationOperation::InspectVectorState,
    ];
    for op in all {
        // Exhaustive match so adding a variant to `ApplicationOperation` fails
        // compilation until it is added here and across SDK generators.
        match op {
            ApplicationOperation::DescribeContract
            | ApplicationOperation::CheckQuery
            | ApplicationOperation::ExplainQuery
            | ApplicationOperation::ExecuteQuery
            | ApplicationOperation::DeployQueryModule
            | ApplicationOperation::DeployReactiveModule
            | ApplicationOperation::GetQueryModule
            | ApplicationOperation::ExecuteCommand
            | ApplicationOperation::BatchCommand
            | ApplicationOperation::ExecuteProjectedQuery
            | ApplicationOperation::InspectVectorState => {}
        }
    }
    all
}

fn assert_exhaustive_error_codes() {
    for code in APPLICATION_ERROR_CODES {
        // Exhaustive match so adding a variant to `ApplicationErrorCode` fails
        // compilation until `APPLICATION_ERROR_CODES` and SDKs are updated.
        match code {
            ApplicationErrorCode::InvalidRequest
            | ApplicationErrorCode::InputInvalid
            | ApplicationErrorCode::AuthorizationDenied
            | ApplicationErrorCode::ContractMismatch
            | ApplicationErrorCode::QueryInvalid
            | ApplicationErrorCode::QueryUnavailable
            | ApplicationErrorCode::ModuleUnavailable
            | ApplicationErrorCode::CursorInvalid
            | ApplicationErrorCode::ResponseTooLarge
            | ApplicationErrorCode::StorageUnavailable
            | ApplicationErrorCode::OutcomeUnknown
            | ApplicationErrorCode::OperationCancelled
            | ApplicationErrorCode::DeadlineExceeded
            | ApplicationErrorCode::InternalDefect
            | ApplicationErrorCode::IdempotencyKeyReuse
            | ApplicationErrorCode::CommandExecutionFailed
            | ApplicationErrorCode::CapabilityRevoked
            | ApplicationErrorCode::ProtocolInvalid
            | ApplicationErrorCode::HistoryIncarnationMismatch
            | ApplicationErrorCode::HistoryPruned
            | ApplicationErrorCode::Overloaded
            | ApplicationErrorCode::ProjectionDiverged
            | ApplicationErrorCode::SnapshotRetired
            | ApplicationErrorCode::FreshnessUnsatisfied
            | ApplicationErrorCode::ProjectedSourceRequired
            | ApplicationErrorCode::FollowerMode
            | ApplicationErrorCode::PrimaryFenced
            | ApplicationErrorCode::StorageCapacityExhausted => {}
        }
    }
}

fn parse_python_error_codes(source: &str) -> Vec<String> {
    let section = source
        .split("class ApplicationErrorCode(StrEnum):\n")
        .nth(1)
        .expect("ApplicationErrorCode enum in Python source")
        .split("\n\n")
        .next()
        .expect("ApplicationErrorCode enum body");
    section
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                return None;
            }
            let (_, rhs) = trimmed.split_once('=')?;
            Some(rhs.trim().trim_matches('"').to_owned())
        })
        .collect()
}

type TsErrorRule = (String, String, String, Vec<String>);

fn parse_typescript_error_registry(source: &str) -> BTreeMap<String, TsErrorRule> {
    let section = source
        .split("export const APPLICATION_ERROR_REGISTRY = {\n")
        .nth(1)
        .expect("APPLICATION_ERROR_REGISTRY header")
        .split("\n} as const;")
        .next()
        .expect("APPLICATION_ERROR_REGISTRY body");
    let mut out = BTreeMap::new();
    for line in section.lines() {
        let trimmed = line.trim().trim_end_matches(',');
        if trimmed.is_empty() {
            continue;
        }
        let (raw_code, raw_rule) = trimmed
            .split_once(": ")
            .expect("TypeScript registry entry key: value");
        let code: String = serde_json::from_str(raw_code).expect("JSON string key");
        let parsed: serde_json::Value =
            serde_json::from_str(raw_rule).expect("JSON array rule value");
        let arr = parsed.as_array().expect("4-element tuple");
        assert_eq!(arr.len(), 4, "unexpected rule tuple length for {code}");
        let message = arr[0].as_str().expect("message").to_owned();
        let category = arr[1].as_str().expect("category").to_owned();
        let recovery = arr[2].as_str().expect("recovery_action").to_owned();
        let fixes = arr[3]
            .as_array()
            .expect("fixes array")
            .iter()
            .map(|fix| fix.as_str().expect("fix string").to_owned())
            .collect::<Vec<_>>();
        assert!(
            out.insert(code.clone(), (message, category, recovery, fixes))
                .is_none(),
            "duplicate code {code} in TypeScript registry"
        );
    }
    out
}

fn parse_typescript_operation_union(source: &str) -> BTreeSet<String> {
    let line = source
        .lines()
        .find(|line| line.starts_with("export type ApplicationOperation = "))
        .expect("ApplicationOperation type union");
    let rhs = line
        .trim_start_matches("export type ApplicationOperation = ")
        .trim_end_matches(';');
    rhs.split('|')
        .map(|part| part.trim().trim_matches('"').to_owned())
        .collect()
}

fn parse_typescript_operation_set(source: &str) -> BTreeSet<String> {
    let section = source
        .split("const APPLICATION_OPERATIONS: ReadonlySet<string> = new Set([")
        .nth(1)
        .expect("APPLICATION_OPERATIONS set header")
        .split("]);")
        .next()
        .expect("APPLICATION_OPERATIONS set body");
    let json_array = format!("[{}]", section.trim().trim_end_matches(','));
    let values: Vec<String> =
        serde_json::from_str(&json_array).expect("APPLICATION_OPERATIONS parses as JSON strings");
    values.into_iter().collect()
}

fn parse_quoted_tokens(section: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut rest = section;
    while let Some((_, after_open)) = rest.split_once('"') {
        let (token, after_close) = after_open
            .split_once('"')
            .expect("balanced quote in string set");
        out.insert(token.to_owned());
        rest = after_close;
    }
    out
}

#[test]
fn sdk_error_codes_operations_and_authorization_diagnostics_match_riffdb_errors() {
    assert_exhaustive_error_codes();
    let root = workspace_root();

    let expected_codes: Vec<String> = APPLICATION_ERROR_CODES
        .iter()
        .map(|code| code.as_str().to_owned())
        .collect();
    let expected_rules: BTreeMap<String, TsErrorRule> = APPLICATION_ERROR_CODES
        .iter()
        .map(|code| {
            (
                code.as_str().to_owned(),
                (
                    code.safe_message().to_owned(),
                    code.category().as_str().to_owned(),
                    code.recovery_action().as_str().to_owned(),
                    code.fixes()
                        .iter()
                        .map(|fix| fix.as_str().to_owned())
                        .collect(),
                ),
            )
        })
        .collect();
    let expected_operations: BTreeSet<String> = all_application_operations()
        .iter()
        .map(|op| op.as_str().to_owned())
        .collect();
    let expected_auth_diagnostics: BTreeSet<String> = AuthorizationDiagnosticCode::ALL
        .iter()
        .map(|diag| diag.as_str().to_owned())
        .collect();
    let expected_idempotency_diagnostics: BTreeSet<String> = IdempotencyDiagnosticCode::ALL
        .iter()
        .map(|diag| diag.as_str().to_owned())
        .collect();

    // 1. Shared Rust driver protocol core classifies every ApplicationErrorCode.
    for code in APPLICATION_ERROR_CODES {
        let response = DriverResponse::Error {
            request_id: Some("req-1".to_owned()),
            code: code.as_str().to_owned(),
            category: code.category().as_str().to_owned(),
            operation: Some("ExecuteCommand".to_owned()),
            symbol_path: Vec::new(),
            authorization_diagnostic: None,
            idempotency_diagnostic: None,
            resource: None,
            contract_lineage: None,
            contract_version: None,
            trace_id: None,
            incident_id: None,
            message: code.safe_message().to_owned(),
            retryability: "not_retryable".to_owned(),
            recovery_action: code.recovery_action().as_str().to_owned(),
            outcome_uncertain: code == ApplicationErrorCode::OutcomeUnknown,
        };
        let classified = classify_driver_error_response(&response);
        if code == ApplicationErrorCode::OutcomeUnknown {
            assert_eq!(classified.kind, "outcome_unknown");
        } else {
            assert_eq!(
                classified.kind,
                "application",
                "protocol_core failed to classify {}",
                code.as_str()
            );
        }
    }
    for diag in IdempotencyDiagnosticCode::ALL {
        let valid = DriverResponse::Error {
            request_id: Some("req-idem".to_owned()),
            code: ApplicationErrorCode::IdempotencyKeyReuse
                .as_str()
                .to_owned(),
            category: ApplicationErrorCode::IdempotencyKeyReuse
                .category()
                .as_str()
                .to_owned(),
            operation: Some("ExecuteCommand".to_owned()),
            symbol_path: Vec::new(),
            authorization_diagnostic: None,
            idempotency_diagnostic: Some(diag.as_str().to_owned()),
            resource: None,
            contract_lineage: None,
            contract_version: None,
            trace_id: None,
            incident_id: None,
            message: ApplicationErrorCode::IdempotencyKeyReuse
                .safe_message()
                .to_owned(),
            retryability: "not_retryable".to_owned(),
            recovery_action: ApplicationErrorCode::IdempotencyKeyReuse
                .recovery_action()
                .as_str()
                .to_owned(),
            outcome_uncertain: false,
        };
        let classified = classify_driver_error_response(&valid);
        assert_eq!(classified.kind, "application");
        assert_eq!(
            classified
                .details
                .as_ref()
                .and_then(|v| v["idempotency_diagnostic"].as_str()),
            Some(diag.as_str())
        );

        let mut wrong_code = valid;
        let DriverResponse::Error { code, .. } = &mut wrong_code else {
            unreachable!("constructed a driver error response");
        };
        *code = ApplicationErrorCode::InvalidRequest.as_str().to_owned();
        assert_eq!(
            classify_driver_error_response(&wrong_code).kind,
            "protocol_error"
        );
    }

    // 2. Python runtime and public-API stub match APPLICATION_ERROR_CODES and diagnostics.
    let python_init =
        fs::read_to_string(root.join("clients/python/runtime/src/riffdb_application/__init__.py"))
            .expect("read Python __init__.py");
    assert_eq!(
        parse_python_error_codes(&python_init),
        expected_codes,
        "Python ApplicationErrorCode(StrEnum) drifted from riffdb_errors::APPLICATION_ERROR_CODES"
    );
    let python_stub =
        fs::read_to_string(root.join("fixtures/application-parity/python-public-api-v1.pyi"))
            .expect("read python-public-api-v1.pyi");
    assert_eq!(
        parse_python_error_codes(&python_stub),
        expected_codes,
        "fixtures/application-parity/python-public-api-v1.pyi drifted from APPLICATION_ERROR_CODES"
    );
    let py_diag_section = python_init
        .split("_AUTHORIZATION_DIAGNOSTIC_CODES: frozenset[str] = frozenset(")
        .nth(1)
        .expect("Python _AUTHORIZATION_DIAGNOSTIC_CODES")
        .split(')')
        .next()
        .expect("Python _AUTHORIZATION_DIAGNOSTIC_CODES end");
    assert_eq!(
        parse_quoted_tokens(py_diag_section),
        expected_auth_diagnostics,
        "Python _AUTHORIZATION_DIAGNOSTIC_CODES drifted"
    );
    let py_idem_diag_section = python_init
        .split("_IDEMPOTENCY_DIAGNOSTIC_CODES: frozenset[str] = frozenset(")
        .nth(1)
        .expect("Python _IDEMPOTENCY_DIAGNOSTIC_CODES")
        .split(')')
        .next()
        .expect("Python _IDEMPOTENCY_DIAGNOSTIC_CODES end");
    assert_eq!(
        parse_quoted_tokens(py_idem_diag_section),
        expected_idempotency_diagnostics,
        "Python _IDEMPOTENCY_DIAGNOSTIC_CODES drifted"
    );

    // 3. TypeScript generator template and checked-in generated client match all 28 codes,
    //    all 11 operations, and all 9 authorization diagnostics.
    for rel in [
        "templates/generators/typescript/client.ts.j2",
        "clients/typescript/ticketdesk/client.ts",
    ] {
        let ts_source = fs::read_to_string(root.join(rel)).expect("read TypeScript client source");
        assert_eq!(
            parse_typescript_error_registry(&ts_source),
            expected_rules,
            "{rel} APPLICATION_ERROR_REGISTRY drifted from riffdb_errors"
        );
        assert_eq!(
            parse_typescript_operation_union(&ts_source),
            expected_operations,
            "{rel} ApplicationOperation union drifted from riffdb_errors::ApplicationOperation"
        );
        assert_eq!(
            parse_typescript_operation_set(&ts_source),
            expected_operations,
            "{rel} APPLICATION_OPERATIONS set drifted from riffdb_errors::ApplicationOperation"
        );
        let ts_diag_section = ts_source
            .split("const AUTHORIZATION_DIAGNOSTIC_CODES: ReadonlySet<string> = new Set([")
            .nth(1)
            .expect("TS AUTHORIZATION_DIAGNOSTIC_CODES")
            .split("]);")
            .next()
            .expect("TS AUTHORIZATION_DIAGNOSTIC_CODES end");
        assert_eq!(
            parse_quoted_tokens(ts_diag_section),
            expected_auth_diagnostics,
            "{rel} AUTHORIZATION_DIAGNOSTIC_CODES drifted"
        );
        let ts_idem_diag_section = ts_source
            .split("const IDEMPOTENCY_DIAGNOSTIC_CODES: ReadonlySet<string> = new Set([")
            .nth(1)
            .expect("TS IDEMPOTENCY_DIAGNOSTIC_CODES")
            .split("]);")
            .next()
            .expect("TS IDEMPOTENCY_DIAGNOSTIC_CODES end");
        assert_eq!(
            parse_quoted_tokens(ts_idem_diag_section),
            expected_idempotency_diagnostics,
            "{rel} IDEMPOTENCY_DIAGNOSTIC_CODES drifted"
        );
    }

    // 4. TypeScript driver runtime and Go driver runtime match AuthorizationDiagnosticCode::ALL.
    let ts_driver = fs::read_to_string(root.join("clients/typescript/runtime/src/driver.ts"))
        .expect("read driver.ts");
    let ts_driver_diag = ts_driver
        .split("const AUTHORIZATION_DIAGNOSTIC_CODES: ReadonlySet<string> = new Set([")
        .nth(1)
        .expect("driver.ts AUTHORIZATION_DIAGNOSTIC_CODES")
        .split("]);")
        .next()
        .expect("driver.ts AUTHORIZATION_DIAGNOSTIC_CODES end");
    assert_eq!(
        parse_quoted_tokens(ts_driver_diag),
        expected_auth_diagnostics,
        "driver.ts AUTHORIZATION_DIAGNOSTIC_CODES drifted"
    );
    let ts_driver_idem_diag = ts_driver
        .split("const IDEMPOTENCY_DIAGNOSTIC_CODES: ReadonlySet<string> = new Set([")
        .nth(1)
        .expect("driver.ts IDEMPOTENCY_DIAGNOSTIC_CODES")
        .split("]);")
        .next()
        .expect("driver.ts IDEMPOTENCY_DIAGNOSTIC_CODES end");
    assert_eq!(
        parse_quoted_tokens(ts_driver_idem_diag),
        expected_idempotency_diagnostics,
        "driver.ts IDEMPOTENCY_DIAGNOSTIC_CODES drifted"
    );

    let go_runtime =
        fs::read_to_string(root.join("clients/go/runtime/runtime.go")).expect("read runtime.go");
    let go_diag = go_runtime
        .split("func isValidAuthorizationDiagnostic(code string) bool {")
        .nth(1)
        .expect("Go isValidAuthorizationDiagnostic")
        .split("return true")
        .next()
        .expect("Go isValidAuthorizationDiagnostic cases");
    assert_eq!(
        parse_quoted_tokens(go_diag),
        expected_auth_diagnostics,
        "Go isValidAuthorizationDiagnostic drifted"
    );
    let go_idem_diag = go_runtime
        .split("func isValidIdempotencyDiagnostic(code string) bool {")
        .nth(1)
        .expect("Go isValidIdempotencyDiagnostic")
        .split("return true")
        .next()
        .expect("Go isValidIdempotencyDiagnostic cases");
    assert_eq!(
        parse_quoted_tokens(go_idem_diag),
        expected_idempotency_diagnostics,
        "Go isValidIdempotencyDiagnostic drifted"
    );
}
