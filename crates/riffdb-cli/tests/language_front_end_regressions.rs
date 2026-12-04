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

/// The contract parser accepts an invariant of 32 conjoined comparisons, but
/// checked IR construction counts the leaf as one more level and rejects the
/// expression. The compiler discarded that bound error and reported
/// `RDB-C023` as an internal invariant ("contact operator", with help about
/// bounded collection deletes) instead of the source-level expression bound
/// the author can act on.
#[test]
#[ignore = "RED: expression at the parser nesting limit is refused as internal RDB-C023, not a bound diagnostic; fix needs surface change"]
fn expression_at_the_parser_nesting_limit_is_not_an_internal_invariant() {
    let mut predicate = String::from("amount >= 0");
    for _ in 0..31 {
        predicate.push_str(" && amount >= 0");
    }
    let source = format!(
        "contract P version 1 {{\n  entity E {{\n    key (organization_id: uuid, id: uuid)\n    field amount: i64\n    invariant positive: {predicate}\n  }}\n  aggregate Es {{ root E partition_by organization_id conflict_key (organization_id, id) }}\n}}\n"
    );
    let error = match compile_contract_source(&source) {
        // Accepting the expression is a valid repair.
        Ok(_) => return,
        // So is refusing it at the parser's own nesting bound.
        Err(riffdb_contract_compiler::CompilationError::Syntax(diagnostics)) => {
            let codes: Vec<_> = diagnostics
                .as_slice()
                .iter()
                .map(|diagnostic| diagnostic.code().as_str())
                .collect();
            assert_eq!(codes, vec!["RDB-S006"]);
            return;
        }
        Err(error) => error,
    };
    let diagnostics = error.semantic().expect("semantic diagnostics");
    let predicate_start = source.find(predicate.as_str()).expect("predicate") as u32;
    let observed: Vec<_> = diagnostics
        .as_slice()
        .iter()
        .map(|diagnostic| {
            (
                diagnostic.code(),
                diagnostic.primary_span().start(),
                diagnostic.primary_span().end(),
                diagnostic
                    .bound()
                    .map(|bound| (bound.actual(), bound.maximum())),
            )
        })
        .collect();
    assert_eq!(
        observed,
        vec![(
            CompilerDiagnosticCode::BoundExceeded,
            predicate_start,
            predicate_start + predicate.len() as u32,
            Some((33, 32)),
        )]
    );
}
