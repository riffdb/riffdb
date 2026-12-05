//! Public-boundary regressions for defects found in the language front ends.
//!
//! Each test drives a public compiler or module entry point (or the shipped
//! `riffdb` binary) with a small source that exposed a user-visible defect.

use std::process::Command;

use riffdb_contract_compiler::{CompilerDiagnosticCode, compile_contract_source};
use riffdb_query_module::{NamedQuerySource, QueryModule, QueryModuleCandidate};
use riffdb_types::{QueryModuleName, QueryModuleVersion};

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
// req: CMP-012
#[test]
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
// req: CMP-012
#[test]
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
// req: CMP-012
#[test]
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
// req: CMP-010
#[test]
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

/// The parser's expression bound is the real one: an invariant of 31 conjoined
/// comparisons, exactly 32 levels, compiles, with or without parentheses, which
/// add no level.
// req: CMP-010
#[test]
fn expression_inside_the_parser_nesting_limit_compiles() {
    let mut predicate = String::from("amount >= 0");
    for _ in 0..30 {
        predicate.push_str(" && amount >= 0");
    }
    for predicate in [predicate.clone(), format!("(({predicate}))")] {
        let source = format!(
            "contract P version 1 {{\n  entity E {{\n    key (organization_id: uuid, id: uuid)\n    field amount: i64\n    invariant positive: {predicate}\n  }}\n  aggregate Es {{ root E partition_by organization_id conflict_key (organization_id, id) }}\n}}\n"
        );
        compile_contract_source(&source).unwrap_or_else(|error| panic!("{predicate}: {error:?}"));
    }
}

const DIRECTORY_CONTRACT: &str = r#"
contract Directory version 1 {
  entity User {
    key (organization_id: uuid, user_id: uuid)
    field state: string<32>
    index by_state (organization_id, state, user_id)
  }
  aggregate Users {
    root User
    partition_by organization_id
    conflict_key (organization_id, user_id)
  }
}
"#;

fn compile_directory_query(
    query: &str,
) -> Result<QueryModule, riffdb_query_module::QueryModuleError> {
    let contract = compile_contract_source(DIRECTORY_CONTRACT).expect("contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("directory").expect("module name"),
        QueryModuleVersion::new(1).expect("version"),
        vec![NamedQuerySource::new("UsersInState", query).expect("source")],
    )
    .expect("candidate");
    QueryModule::compile(candidate, &contract)
}

/// RiffQL string literals accept the `\b` and `\f` escapes, but the canonical
/// formatter re-spells those characters as `\u0008`/`\u000c`, which the lexer
/// refuses. Module compilation reparses the canonical source, so a valid query
/// was refused with a syntax diagnostic that points into text the author never
/// wrote.
// req: RQL-001
#[test]
fn string_literal_control_escapes_survive_canonical_formatting() {
    for escape in [r"\b", r"\f"] {
        let query = format!(
            r#"query UsersInState($organization_id: User.organization_id) {{
  many users from User
    where organization_id == $organization_id && state == "a{escape}b"
    order by user_id asc
    take 10
  return Found {{ users: users {{ user_id state }} }}
  outcomes Found
}}
"#
        );
        compile_directory_query(&query)
            .unwrap_or_else(|error| panic!("module with `{escape}` is refused: {error:?}"));
        let document = riffdb_riffql_syntax::parse_query(&query).expect("source parses");
        let canonical = riffdb_riffql_syntax::format_query(&document);
        assert!(
            riffdb_riffql_syntax::parse_query(&canonical).is_ok(),
            "canonical spelling of `{escape}` does not reparse:\n{canonical}"
        );
    }
}

/// A RiffQL predicate comparing a contract field with a literal of the wrong
/// type is refused with `RDB-QP001`, but the diagnostic used a hard-coded
/// `0..0` span, so the CLI located it at line 1, column 1 and an editor drew it
/// on the first character of the file. It must point at the offending literal.
// req: RQL-005, CMP-011
#[test]
fn literal_type_mismatch_points_at_the_literal() {
    let mut snapshot = String::new();
    for (comparison, literal, field) in [
        ("state == 7", "7", "state"),
        ("state == true", "true", "state"),
    ] {
        let query = format!(
            r#"query UsersInState($organization_id: User.organization_id) {{
  many users from User
    where organization_id == $organization_id && {comparison}
    order by user_id asc
    take 10
  return Found {{ users: users {{ user_id state }} }}
  outcomes Found
}}
"#
        );
        let comparison_start = query.find(comparison).expect("comparison");
        let literal_start = (comparison_start + comparison.len() - literal.len()) as u32;
        let error = compile_directory_query(&query)
            .err()
            .unwrap_or_else(|| panic!("`{comparison}` is refused"));
        let Some(riffdb_query_module::QueryCompilationDiagnostics::Planner(diagnostics)) =
            error.diagnostics()
        else {
            panic!("`{comparison}` yields planner diagnostics: {error:?}");
        };
        let observed: Vec<_> = diagnostics
            .as_slice()
            .iter()
            .map(|diagnostic| {
                (
                    diagnostic.code().as_str(),
                    diagnostic.symbol_path().to_vec(),
                    diagnostic.primary().start,
                    diagnostic.primary().end,
                )
            })
            .collect();
        assert_eq!(
            observed,
            vec![(
                "RDB-QP001",
                vec!["User".to_owned(), field.to_owned()],
                literal_start,
                literal_start + literal.len() as u32,
            )],
            "`{comparison}`"
        );
        for diagnostic in diagnostics.as_slice() {
            snapshot.push_str(&format!(
                "{}|{}..{}|{}|{}\n",
                diagnostic.code().as_str(),
                diagnostic.primary().start,
                diagnostic.primary().end,
                diagnostic.symbol_path().join("."),
                diagnostic.summary(),
            ));
        }
    }
    assert_eq!(
        snapshot,
        include_str!("../../../fixtures/riffql/literal-type-mismatch.snapshot")
    );
}

const DEEP_CHAIN_CHILD: &str = "RIFFDB_LANGUAGE_REGRESSION_DEEP_CHAIN_CHILD";

/// A RiffQL predicate is a left-deep tree of binary operators, but the parser
/// bounds only parenthesis nesting. A 160 KiB source with an 8,000-term `&&`
/// chain (well inside the 1 MiB, 131,072-token limits) recursed through module
/// compilation until a 2 MiB thread, the default for an async worker,
/// overflowed its stack and aborted the whole process. The contract parser
/// already refuses such a chain with its nesting-limit diagnostic.
///
/// The compilation runs in a re-executed copy of this test so the abort is
/// observed as a failed child rather than taking down the harness.
// req: RQL-001, CMP-012
#[test]
fn long_predicate_operator_chain_is_refused_not_a_stack_overflow() {
    if std::env::var_os(DEEP_CHAIN_CHILD).is_some() {
        let mut predicate = String::from("organization_id == $organization_id");
        for index in 0..8_000 {
            predicate.push_str(&format!(" && state != \"s{index}\""));
        }
        let query = format!(
            "query UsersInState($organization_id: User.organization_id) {{\n  many users from User\n    where {predicate}\n    order by user_id asc\n    take 10\n  return Found {{ users: users {{ user_id state }} }}\n  outcomes Found\n}}\n"
        );
        assert!(query.len() < riffdb_riffql_syntax::MAX_SOURCE_BYTES);
        let outcome = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || compile_directory_query(&query).map(|_| ()))
            .expect("spawn compiler thread")
            .join()
            .expect("compiler thread does not panic");
        let error = outcome.expect_err("an unbounded operator chain is refused");
        assert_eq!(
            error.kind(),
            riffdb_query_module::QueryModuleErrorKind::InvalidQuery
        );
        println!("deep-chain-refused");
        return;
    }
    let output = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "long_predicate_operator_chain_is_refused_not_a_stack_overflow",
            "--include-ignored",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(DEEP_CHAIN_CHILD, "1")
        .output()
        .expect("re-execute test binary");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains("deep-chain-refused"),
        "status={:?}\nstdout={stdout}\nstderr={stderr}",
        output.status
    );
}

/// A predicate at the expression depth bound (31 conjoined comparisons) is
/// accepted by the parser, formats and reparses canonically, and reaches the
/// planner's own answer (this shape has no index, so `RDB-QP003`) through
/// every recursive walker on a 2 MiB async-worker stack.
// req: RQL-001
#[test]
fn predicate_at_the_expression_depth_bound_compiles_on_a_worker_stack() {
    let mut predicate = String::from("organization_id == $organization_id");
    for index in 1..31 {
        predicate.push_str(&format!(" && state != \"s{index}\""));
    }
    let query = format!(
        "query UsersInState($organization_id: User.organization_id) {{\n  many users from User\n    where {predicate}\n    order by user_id asc\n    take 10\n  return Found {{ users: users {{ user_id state }} }}\n  outcomes Found\n}}\n"
    );
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let document = riffdb_riffql_syntax::parse_query(&query).expect("parses at the bound");
            let canonical = riffdb_riffql_syntax::format_query(&document);
            let reparsed =
                riffdb_riffql_syntax::parse_query(&canonical).expect("canonical reparses");
            assert_eq!(riffdb_riffql_syntax::format_query(&reparsed), canonical);
            let error = compile_directory_query(&query).expect_err("no index serves `!=`");
            let Some(riffdb_query_module::QueryCompilationDiagnostics::Planner(diagnostics)) =
                error.diagnostics()
            else {
                panic!("the planner answers, not the parser: {error:?}");
            };
            assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-QP003");
        })
        .expect("spawn compiler thread")
        .join()
        .expect("compiler thread does not panic");
}
