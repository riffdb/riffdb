//! Public-boundary regressions for defects found in the language front ends.
//!
//! Each test drives a public compiler or module entry point (or the shipped
//! `riffdb` binary) with a small source that exposed a user-visible defect.

use std::process::Command;

use riffdb_contract_compiler::{CompilerDiagnosticCode, compile_contract_source};

fn index_option_after_unknown_field(option: &str) -> String {
    format!(
        r#"contract Probe version 1 {{
  entity Item {{
    key (organization_id: uuid, item_id: uuid)
    field code: optional<string<16>>
    index by_code (organization_id, missing, code) {option}
  }}
  aggregate Items {{
    root Item
    partition_by organization_id
    conflict_key (organization_id, item_id)
  }}
}}
"#
    )
}

/// An index field list containing an unknown field followed by a field named
/// by a `text_key(...)` or `presence(...)` option must be refused with the
/// unknown-name diagnostic on the misspelled field. It used to panic the
/// compiler (and every CLI or editor path that compiles a local contract).
#[test]
#[ignore = "RED: index option after unknown index field panics the contract compiler; fix needs surface change"]
fn index_option_after_unknown_field_is_a_diagnostic_not_a_panic() {
    for option in ["text_key(code, binary_utf8_v1)", "presence(code)"] {
        let source = index_option_after_unknown_field(option);
        let unknown = source.find("missing").expect("misspelled field") as u32;
        let result = std::panic::catch_unwind(|| compile_contract_source(&source));
        let error = result
            .unwrap_or_else(|_| panic!("compiler panicked on `{option}`"))
            .expect_err("unknown index field is refused");
        let diagnostics = error.semantic().expect("semantic diagnostics");
        let spans: Vec<_> = diagnostics
            .as_slice()
            .iter()
            .map(|diagnostic| {
                (
                    diagnostic.code(),
                    diagnostic.primary_span().start(),
                    diagnostic.primary_span().end(),
                )
            })
            .collect();
        assert_eq!(
            spans,
            vec![(CompilerDiagnosticCode::UnknownName, unknown, unknown + 7)],
            "`{option}`"
        );
    }
}

/// The shipped CLI must report the same diagnostic rather than abort.
#[test]
#[ignore = "RED: `riffdb contract explain` aborts with exit 101 on an index option after an unknown field; fix needs surface change"]
fn contract_explain_reports_unknown_index_field_instead_of_aborting() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("probe.riff");
    std::fs::write(
        &path,
        index_option_after_unknown_field("text_key(code, binary_utf8_v1)"),
    )
    .expect("write contract");
    let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .args(["contract", "explain"])
        .arg(&path)
        .output()
        .expect("run riffdb");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(2),
        "stdout={stdout} stderr={stderr}"
    );
    assert!(
        stderr.contains("RDB-C004"),
        "stdout={stdout} stderr={stderr}"
    );
    assert!(!stderr.contains("panicked"), "stderr={stderr}");
}

/// A reference whose source field list is shorter than its target field list
/// (here `, parent_id` was dropped from the source side) must be refused with
/// the invalid-relationship diagnostic on the reference name. It used to
/// panic while comparing partition routes before the arity was checked.
#[test]
#[ignore = "RED: reference with fewer source than target fields panics the contract compiler; fix needs surface change"]
fn reference_arity_mismatch_is_a_diagnostic_not_a_panic() {
    const SOURCE: &str = r#"contract CrossPartitionReference version 1 {
  entity Tenant { key (tenant_id: uuid) }
  entity Parent { key (tenant_id: uuid, parent_id: uuid) }
  entity Child {
    key (tenant_id: uuid, child_id: uuid)
    field parent_id: uuid
    reference parent (tenant_id) -> Parent(tenant_id, parent_id)
  }
  aggregate ParentFamily {
    root Parent
    partition_by parent_id
    conflict_key (tenant_id, parent_id)
  }
  aggregate ChildFamily {
    root Tenant
    child Child
    partition_by tenant_id
    conflict_key (tenant_id)
  }
}
"#;
    let name = SOURCE.find("parent (tenant_id)").expect("reference name") as u32;
    let error = std::panic::catch_unwind(|| compile_contract_source(SOURCE))
        .unwrap_or_else(|_| panic!("compiler panicked on a reference arity mismatch"))
        .expect_err("arity mismatch is refused");
    let diagnostics: Vec<_> = error
        .semantic()
        .expect("semantic diagnostics")
        .as_slice()
        .iter()
        .map(|diagnostic| {
            (
                diagnostic.code(),
                diagnostic.primary_span().start(),
                diagnostic.primary_span().end(),
            )
        })
        .collect();
    assert_eq!(
        diagnostics,
        vec![(CompilerDiagnosticCode::InvalidRelationship, name, name + 6)]
    );
}
