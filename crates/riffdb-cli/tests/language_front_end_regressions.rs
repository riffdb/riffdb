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

/// The contract parser accepted an invariant of 32 conjoined comparisons, 33
/// levels, which checked IR construction then rejected; the compiler
/// discarded that bound error and reported `RDB-C023` as an internal
/// invariant instead of a source-level bound the author can act on. The
/// parser now counts depth as IR does, so the expression is refused at the
/// parser with `RDB-S006`, spanning the expression that crossed the bound.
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
    let predicate_start = source.find(predicate.as_str()).expect("predicate") as u32;
    assert_eq!(
        syntax_refusals(compile_contract_source(&source)),
        vec![(
            "RDB-S006",
            predicate_start,
            predicate_start + predicate.len() as u32
        )]
    );
}

/// Codes and byte spans of a compilation the parser refused; anything else
/// fails the test.
fn syntax_refusals<T: std::fmt::Debug>(
    result: Result<T, riffdb_contract_compiler::CompilationError>,
) -> Vec<(&'static str, u32, u32)> {
    match result {
        Err(riffdb_contract_compiler::CompilationError::Syntax(diagnostics)) => diagnostics
            .as_slice()
            .iter()
            .map(|diagnostic| {
                (
                    diagnostic.code().as_str(),
                    diagnostic.span().start(),
                    diagnostic.span().end(),
                )
            })
            .collect(),
        other => panic!("refused at the parser: {other:?}"),
    }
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

/// Lowering folds `-9223372036854775808` (negation applied directly to the
/// magnitude of `i64::MIN`) into one i64 constant, one IR level. The parser
/// counted it as a negation over a literal, two levels, so an invariant IR
/// accepts at exactly 32 levels was refused at the parser with `RDB-S006`.
/// The parser accepts exactly what IR accepts: the folded literal is a leaf,
/// and one more level is still refused.
// req: CMP-010, CMP-011
#[test]
fn folded_i64_minimum_counts_one_level_like_its_ir_constant() {
    let invariant = |terms: usize| {
        let mut predicate = String::from("amount >= -9223372036854775808");
        for _ in 1..terms {
            predicate.push_str(" && amount >= 0");
        }
        format!(
            "contract P version 1 {{\n  entity E {{\n    key (organization_id: uuid, id: uuid)\n    field amount: i64\n    invariant bounded: {predicate}\n  }}\n  aggregate Es {{ root E partition_by organization_id conflict_key (organization_id, id) }}\n}}\n"
        )
    };
    compile_contract_source(&invariant(31))
        .unwrap_or_else(|error| panic!("32 IR levels compile: {error:?}"));
    let predicate_span = |source: &str| {
        let start = source.find("amount >= -").expect("predicate");
        let end = source.find("\n  }\n  aggregate").expect("predicate end");
        ("RDB-S006", start as u32, end as u32)
    };
    let refused = invariant(32);
    assert_eq!(
        syntax_refusals(compile_contract_source(&refused)),
        vec![predicate_span(&refused)]
    );
    // A negation over a parenthesized magnitude is not folded, so it stays
    // two levels in IR and in the parser.
    let parenthesized = invariant(31).replace("-9223372036854775808", "-(9223372036854775808)");
    assert_eq!(
        syntax_refusals(compile_contract_source(&parenthesized)),
        vec![predicate_span(&parenthesized)]
    );
    // Where a decimal is expected (assigning a decimal field) lowering does
    // not fold, so the same spelling is a negation over a decimal constant,
    // two IR levels (Amendment 1). A 32-term sum whose deepest term is that
    // literal parses at 32 levels and IR refuses it at 33 as RDB-C020
    // expression_nesting located at the value (decision 3), never as an
    // internal error; 31 terms compile.
    let decimal = |terms: usize| {
        let mut value = String::from("-9223372036854775808");
        for _ in 1..terms {
            value.push_str(" + 0.00");
        }
        let source = include_str!("../../../contracts/parser-fixtures/valid/legal_spend.riff")
            .replacen(
                "set budget.allocated_amount = 0.00",
                &format!("set budget.allocated_amount = {value}"),
                1,
            );
        (source, value)
    };
    let (source, _) = decimal(31);
    compile_contract_source(&source)
        .unwrap_or_else(|error| panic!("32 IR levels compile: {error:?}"));
    let (source, value) = decimal(32);
    let error = compile_contract_source(&source).expect_err("33 IR levels are refused");
    let diagnostics = error.semantic().expect("an IR bound, not a syntax error");
    let value_start = source.find(value.as_str()).expect("value") as u32;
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
                    .map(|bound| (bound.resource().as_str(), bound.actual(), bound.maximum())),
            )
        })
        .collect();
    assert_eq!(
        observed,
        vec![(
            CompilerDiagnosticCode::BoundExceeded,
            value_start,
            value_start + value.len() as u32,
            Some(("expression_nesting", 33, 32)),
        )]
    );
    // A money context is the same: lowering keeps the negation over a money
    // constant, two IR levels, refused at the value at exactly the bound.
    let money = |terms: usize| {
        let mut value = String::from("-9223372036854775808");
        for _ in 1..terms {
            value.push_str(" + 0.00");
        }
        let source = format!(
            "contract P version 1 {{\n  entity E {{\n    key (organization_id: uuid, id: uuid)\n    field total: money<USD>\n  }}\n  aggregate Es {{ root E partition_by organization_id conflict_key (organization_id, id) }}\n  command SetTotal {{\n    input idempotency_key: string<128>\n    input organization_id: uuid\n    input id: uuid\n    idempotency_key idempotency_key\n    create E(organization_id, id) as row else Exists {{}}\n    set row.total = {value}\n    return Done {{}}\n  }}\n}}\n"
        );
        (source, value)
    };
    let (source, _) = money(31);
    compile_contract_source(&source)
        .unwrap_or_else(|error| panic!("32 IR levels compile: {error:?}"));
    let (source, value) = money(32);
    let error = compile_contract_source(&source).expect_err("33 IR levels are refused");
    let diagnostics = error.semantic().expect("an IR bound, not a syntax error");
    let value_start = source.find(value.as_str()).expect("value") as u32;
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
                    .map(|bound| (bound.resource().as_str(), bound.actual(), bound.maximum())),
            )
        })
        .collect();
    assert_eq!(
        observed,
        vec![(
            CompilerDiagnosticCode::BoundExceeded,
            value_start,
            value_start + value.len() as u32,
            Some(("expression_nesting", 33, 32)),
        )]
    );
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

fn riffdb(root: &std::path::Path, arguments: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .env("RIFFDB_CREDENTIAL_FILE", root.join("credential"))
        .env("RIFFDB_FORCE_STANDALONE_DEV", "1")
        .current_dir(root)
        .stdin(std::process::Stdio::null())
        .args(arguments)
        .output()
        .expect("run riffdb")
}

/// Checks a `migration-demo` workspace whose v1-to-v2 migration has a
/// `require` clause of `terms` copies of `term` joined by `joiner`.
fn check_migration_require(
    terms: usize,
    term: &str,
    joiner: &str,
) -> (std::process::Output, String) {
    use std::fs;

    let root = tempfile::TempDir::new().expect("temporary directory");
    let created = riffdb(
        root.path(),
        &["new", "migration-demo", "--directory", "app"],
    );
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let app = root.path().join("app");
    fs::remove_file(app.join("riffdb.application.lock.json")).expect("remove lock");
    let contract = app.join("riffdb/contract.riff");
    let genesis_source = fs::read_to_string(&contract).expect("genesis contract");
    let genesis = compile_contract_source(&genesis_source).expect("genesis compiles");
    fs::create_dir_all(app.join("retained")).expect("retained directory");
    fs::write(app.join("retained/v1.bundle"), genesis.canonical_bytes()).expect("bundle");
    let predicate = vec![term; terms].join(joiner);
    let migration = format!(
        "migration {} from 1 to 2 {{\n  transform Item {{\n    require {predicate}\n  }}\n}}\n",
        genesis.lineage(),
    );
    assert!(migration.len() < riffdb_contract_syntax::limits::MAX_MIGRATION_SOURCE_BYTES);
    fs::write(app.join("riffdb/deep.riffm"), &migration).expect("migration");
    fs::write(
        &contract,
        genesis_source.replacen("version 1", "version 2", 1),
    )
    .expect("v2 contract");
    let manifest = app.join("riffdb.application.json");
    let mut source: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest).expect("manifest")).expect("manifest JSON");
    source["contract"]["version"] = serde_json::json!(2);
    source["migrations"] = serde_json::json!([
        { "source": "riffdb/deep.riffm", "parent_bundle": "retained/v1.bundle" }
    ]);
    fs::write(
        &manifest,
        serde_json::to_vec_pretty(&source).expect("manifest bytes"),
    )
    .expect("write manifest");
    let output = riffdb(
        &app,
        &[
            "--output",
            "json-v2",
            "application",
            "check",
            "--source-only",
        ],
    );
    (output, migration)
}

/// A migration `require` clause is parsed by its own precedence-climbing
/// parser, which bounded neither chain length nor tree depth. An 8,000-term
/// `&&` chain, inside the 1 MiB migration source and 131,072-token bounds,
/// became an 8,000-level tree that aborted `riffdb application check` with a
/// stack overflow. It is refused with the contract nesting diagnostic
/// `RDB-S006` at the expression that crossed 32 levels, located in the
/// migration file.
// req: CMP-012, CMP-010
#[test]
fn long_migration_require_chain_is_refused_not_a_stack_overflow() {
    let (output, migration) = check_migration_require(8_000, "old.title == \"a\"", " && ");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(1),
        "status={:?}\nstderr={stderr}",
        output.status
    );
    let diagnostics: serde_json::Value =
        serde_json::from_slice(&output.stderr).unwrap_or_else(|_| panic!("JSON: {stderr}"));
    let entry = &diagnostics["diagnostics"][0];
    assert_eq!(entry["code"], "RDB-S006", "{entry}");
    assert_eq!(entry["path"], "riffdb/deep.riffm", "{entry}");
    // A comparison is two levels and each `&&` adds one, so 31 terms are
    // exactly 32 levels; the `&&` joining the 32nd term crosses the bound and
    // the diagnostic spans the expression it would have built.
    let start = migration.find("old.title").expect("first term");
    let term = "old.title == \"a\"".len();
    let end = start + 32 * term + 31 * " && ".len();
    assert_eq!(
        entry["span"],
        serde_json::json!({ "start": start, "end": end }),
        "{entry}"
    );
}

/// The migration bound is the contract one: 31 conjoined comparisons, exactly
/// 32 levels, parse, so the check proceeds past the parser.
// req: CMP-010
#[test]
fn migration_require_at_the_nesting_bound_parses() {
    let (output, _) = check_migration_require(31, "old.title == \"a\"", " && ");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "status={:?}\nstderr={stderr}",
        output.status
    );
    assert!(!stderr.contains("RDB-S006"), "stderr={stderr}");
}
