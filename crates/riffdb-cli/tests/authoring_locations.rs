#![forbid(unsafe_code)]
//! Exact source snapshot locations across the project authoring commands.
// req: DX-005, DX-012, ID-005
use std::process::{Command, Output, Stdio};

fn run(root: &std::path::Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .env("RIFFDB_CREDENTIAL_FILE", root.join("credential"))
        .env("RIFFDB_FORCE_STANDALONE_DEV", "1")
        .current_dir(root)
        .stdin(Stdio::null())
        .args(arguments)
        .output()
        .unwrap()
}

#[test]
fn saga_continue_diagnostic_points_to_the_obsolete_transition() {
    let root = tempfile::TempDir::new().unwrap();
    assert!(
        run(root.path(), &["new", "checkout", "--directory", "app"])
            .status
            .success()
    );
    let app = root.path().join("app");
    let source = include_str!("../../../tests/grpc/fixtures/checkout_saga.riff").replacen(
        "=> next charge",
        "=> continue",
        1,
    );
    let start = source.find("=> continue").unwrap() + "=> ".len();
    std::fs::write(app.join("riffdb/contract.riff"), &source).unwrap();
    let output = run(
        &app,
        &[
            "--output",
            "json-v2",
            "application",
            "check",
            "--source-only",
        ],
    );
    assert!(!output.status.success());
    let diagnostics: serde_json::Value = serde_json::from_slice(&output.stderr).unwrap();
    let entry = &diagnostics["diagnostics"][0];
    assert_eq!(entry["code"], "RDB-S003", "{entry}");
    assert_eq!(
        entry["span"],
        serde_json::json!({"start": start, "end": start + 8})
    );
    assert_eq!(entry["found"], "continue");
    assert_eq!(entry["expected"], serde_json::json!(["next <step>"]));
}

#[test]
fn source_only_check_and_generation_inherit_field_ids_through_retained_migration() {
    use std::fs;

    let root = tempfile::TempDir::new().unwrap();
    let created = run(
        root.path(),
        &["new", "migration-demo", "--directory", "app"],
    );
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let app = root.path().join("app");
    fs::remove_file(app.join("riffdb.application.lock.json")).unwrap();
    let contract = app.join("riffdb/contract.riff");
    let genesis_source = fs::read_to_string(&contract).unwrap();
    let genesis = riffdb_contract_compiler::compile_contract_source(&genesis_source).unwrap();
    fs::create_dir_all(app.join("retained")).unwrap();
    fs::write(app.join("retained/v1.bundle"), genesis.canonical_bytes()).unwrap();
    fs::write(
        app.join("riffdb/rename.riffm"),
        format!(
            "migration {} from 1 to 2 {{ rename field Item.title to alpha_title }}\n",
            genesis.lineage(),
        ),
    )
    .unwrap();
    fs::write(
        &contract,
        genesis_source
            .replacen("version 1", "version 2", 1)
            .replace("field title:", "field alpha_title:")
            .replace("item.title", "item.alpha_title"),
    )
    .unwrap();
    let manifest = app.join("riffdb.application.json");
    let mut source: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    source["contract"]["version"] = serde_json::json!(2);
    source["migrations"] = serde_json::json!([{ "source": "riffdb/rename.riffm", "parent_bundle": "retained/v1.bundle" }]);
    for query in source["query_modules"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|module| module["queries"].as_array().unwrap())
    {
        let path = app.join(query["source"].as_str().unwrap());
        let text = fs::read_to_string(&path)
            .unwrap()
            .replace("title", "alpha_title");
        fs::write(path, text).unwrap();
    }
    fs::write(&manifest, serde_json::to_vec_pretty(&source).unwrap()).unwrap();
    fs::write(
        app.join("riffdb.toml"),
        "[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"rust\"]\n",
    )
    .unwrap();

    for args in [
        ["application", "check", "--source-only"].as_slice(),
        ["generate"].as_slice(),
    ] {
        let output = run(&app, args);
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// A v2 command whose inputs or outcome fields changed incompatibly is
/// reported at that command in `riffdb/contract.riff`, with its cause and the
/// remedy, not at line 1 of the (empty) migration file.
// req: DX-005, DX-012
#[test]
fn incompatible_successor_command_points_at_the_command_in_the_contract() {
    use std::fs;

    type SourceEdit = fn(&str) -> String;
    let edits: [(&str, SourceEdit, &str); 2] = [
        (
            "renamed input",
            |source| {
                source
                    .replace("input title: string<128>", "input name: string<128>")
                    .replace("set item.title = title", "set item.title = name")
            },
            "an existing command input was removed, renamed, or changed",
        ),
        (
            "changed outcome fields",
            |source| {
                source.replace(
                    "else ItemExists { item_id: item_id }",
                    "else ItemExists { item_id: item_id, title: title }",
                )
            },
            "an existing command outcome's fields were removed, renamed, or changed",
        ),
    ];
    for (label, edit, cause) in edits {
        let root = tempfile::TempDir::new().unwrap();
        let created = run(
            root.path(),
            &["new", "signature-demo", "--directory", "app"],
        );
        assert!(
            created.status.success(),
            "{}",
            String::from_utf8_lossy(&created.stderr)
        );
        let app = root.path().join("app");
        fs::remove_file(app.join("riffdb.application.lock.json")).unwrap();
        let contract = app.join("riffdb/contract.riff");
        let genesis_source = fs::read_to_string(&contract).unwrap();
        let genesis = riffdb_contract_compiler::compile_contract_source(&genesis_source).unwrap();
        fs::create_dir_all(app.join("retained")).unwrap();
        fs::write(app.join("retained/v1.bundle"), genesis.canonical_bytes()).unwrap();
        fs::write(
            app.join("riffdb/v1-to-v2.riffm"),
            format!("migration {} from 1 to 2 {{}}\n", genesis.lineage()),
        )
        .unwrap();
        let successor = edit(&genesis_source.replacen("version 1", "version 2", 1));
        assert_ne!(
            successor,
            genesis_source.replacen("version 1", "version 2", 1)
        );
        fs::write(&contract, &successor).unwrap();
        let manifest = app.join("riffdb.application.json");
        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
        source["contract"]["version"] = serde_json::json!(2);
        source["migrations"] = serde_json::json!([{ "source": "riffdb/v1-to-v2.riffm", "parent_bundle": "retained/v1.bundle" }]);
        fs::write(&manifest, serde_json::to_vec_pretty(&source).unwrap()).unwrap();

        let output = run(
            &app,
            &[
                "--output",
                "json-v2",
                "application",
                "check",
                "--source-only",
            ],
        );
        assert!(!output.status.success(), "{label}: check accepted");
        let diagnostics: serde_json::Value =
            serde_json::from_slice(&output.stderr).unwrap_or_else(|error| {
                panic!(
                    "{label}: {error}: {}",
                    String::from_utf8_lossy(&output.stderr)
                )
            });
        let entry = &diagnostics["diagnostics"][0];
        assert_eq!(entry["code"], "RDB-C031", "{label}: {entry}");
        assert_eq!(entry["path"], "riffdb/contract.riff", "{label}: {entry}");
        let start = successor.find("command CreateItem").unwrap() + "command ".len();
        assert_eq!(
            entry["span"],
            serde_json::json!({"start": start, "end": start + "CreateItem".len()}),
            "{label}: {entry}"
        );
        let summary = entry["summary"].as_str().unwrap();
        assert!(summary.contains(cause), "{label}: {entry}");
        let help = entry["help"].as_str().unwrap();
        assert!(
            help.contains("rename field <Command>.<input> to <new>")
                && help.contains("retire command <Name>")
                && !help.contains("implementation gate"),
            "{label}: {entry}"
        );
        if label == "renamed input" {
            // The remedy the help names makes the same successor valid.
            fs::write(
                app.join("riffdb/v1-to-v2.riffm"),
                format!(
                    "migration {} from 1 to 2 {{\n  rename field CreateItem.title to name\n}}\n",
                    genesis.lineage()
                ),
            )
            .unwrap();
            let remedied = run(
                &app,
                &[
                    "--output",
                    "json-v2",
                    "application",
                    "check",
                    "--source-only",
                ],
            );
            assert!(
                remedied.status.success(),
                "{label}: the documented remedy was refused: {}",
                String::from_utf8_lossy(&remedied.stderr)
            );
        }
    }
}

#[test]
fn project_commands_share_source_locations_v1_compatibility_and_v2_selection() {
    let root = tempfile::TempDir::new().unwrap();
    let created = run(root.path(), &["new", "diagnostic", "--directory", "app"]);
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let app = root.path().join("app");
    // Non-secret synthetic presentation, generated only in the test directory.
    std::fs::write(app.join("credential"), "A".repeat(43)).unwrap();
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(
        app.join("credential"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    std::fs::remove_file(app.join("riffdb.application.lock.json")).unwrap();
    std::fs::write(app.join("riffdb.toml"), "[client]\nendpoint = \"http://127.0.0.1:1\"\ndatabase = \"default\"\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"rust\"]\n").unwrap();
    std::fs::write(
        app.join("riffdb/contract.riff"),
        "// α😀\r\ncontract Test secret_identifier_canary 1 {}",
    )
    .unwrap();
    for command in [
        vec!["application", "check", "--source-only"],
        vec!["application", "preview"],
        vec!["application", "lock"],
        vec!["generate"],
        vec!["push"],
        vec!["dev"],
    ] {
        for mode in ["human", "json", "json-v2"] {
            let mut args = vec!["--output", mode];
            args.extend(&command);
            let output = run(&app, &args);
            assert_eq!(
                output.status.code(),
                Some(if matches!(command[0], "application" | "dev") {
                    1
                } else {
                    2
                }),
                "{args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let text = if mode != "human" && !matches!(command[0], "application" | "dev") {
                assert!(
                    output.stderr.is_empty(),
                    "{args:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                String::from_utf8(output.stdout).unwrap()
            } else {
                assert!(output.stdout.is_empty(), "{args:?}");
                String::from_utf8(output.stderr).unwrap()
            };
            assert!(
                !text.contains("secret_identifier_canary"),
                "{args:?}: {text}"
            );
            if mode == "human" {
                assert!(
                    text.contains("riffdb/contract.riff:2:15"),
                    "{args:?}: {text}"
                );
                assert!(text.contains("found: identifier"), "{args:?}: {text}");
            } else {
                let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                let entry = &value["diagnostics"][0];
                assert_eq!(entry["span"], serde_json::json!({"start":25,"end":49}));
                if mode == "json-v2" {
                    assert_eq!(value["version"], 2);
                    assert_eq!(
                        entry["location"]["start"],
                        serde_json::json!({"line":2,"column":15})
                    );
                    assert_eq!(entry["found"], "identifier");
                    assert_eq!(entry["expected"], serde_json::json!(["version"]));
                } else {
                    assert_eq!(value["version"], 1);
                    assert!(entry.get("location").is_none());
                    assert!(entry.get("found").is_none());
                    assert!(entry.get("expected").is_none());
                }
            }
        }
    }
}

// req: DX-005, DX-012, AAA-003, OQ-019
#[test]
fn partition_set_roles_pass_application_check_and_ar007_reports_exact_offending_query_and_dimension()
 {
    let root = tempfile::TempDir::new().unwrap();
    let created = run(root.path(), &["new", "runs-app", "--directory", "app"]);
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let app = root.path().join("app");
    std::fs::remove_file(app.join("riffdb.application.lock.json")).unwrap();
    std::fs::write(
        app.join("riffdb/contract.riff"),
        r#"contract RunsApp version 1 {
  entity Run {
    key (experiment_id: u64, run_id: string<32>)
    field start_time: i64
    index by_start (experiment_id, start_time, run_id)
  }

  aggregate Runs {
    root Run
    partition_by experiment_id
    conflict_key (experiment_id, run_id)
  }
}
"#,
    )
    .unwrap();
    std::fs::create_dir_all(app.join("riffdb/queries")).unwrap();
    std::fs::write(
        app.join("riffdb/queries/search_runs.riffq"),
        r#"query SearchRuns(
    $experiment_ids: Set<Run.experiment_id, 1000>,
    $limit: Limit<5000> = 1000,
    $after: Cursor?,
) {
    many runs from Run
        where experiment_id in $experiment_ids
        order by start_time desc, run_id desc
        take $limit after $after
        else IntegrityFailure

    return Found {
        runs: runs { experiment_id run_id start_time }
    }
    outcomes Found | IntegrityFailure
}
"#,
    )
    .unwrap();
    std::fs::write(
        app.join("riffdb/queries/search_one.riffq"),
        r#"query SearchOneExperiment(
    $experiment_ids: Set<Run.experiment_id, 1>,
    $after: Cursor?,
) {
    many runs from Run
        where experiment_id in $experiment_ids
        order by start_time desc, run_id desc
        take 1 after $after
        else IntegrityFailure

    return Found {
        runs: runs { experiment_id run_id start_time }
    }
    outcomes Found | IntegrityFailure
}
"#,
    )
    .unwrap();
    std::fs::write(
        app.join("riffdb.application.json"),
        r#"{
  "application": "runs-app",
  "contract": {
    "lineage": "RunsApp",
    "source": "riffdb/contract.riff",
    "version": 1
  },
  "generation": {
    "rust": "generated/rust/client.rs"
  },
  "migrations": [],
  "query_modules": [
    {
      "name": "runs",
      "queries": [
        {
          "name": "SearchOneExperiment",
          "source": "riffdb/queries/search_one.riffq"
        },
        {
          "name": "SearchRuns",
          "source": "riffdb/queries/search_runs.riffq"
        }
      ],
      "version": 1
    }
  ],
  "reactive_modules": [],
  "roles": [
    {
      "agent_subscriptions": [],
      "commands": [],
      "environment": "development",
      "event_streams": [],
      "name": "TrackingReader",
      "queries": [
        "SearchOneExperiment",
        "SearchRuns"
      ],
      "row_policies": [],
      "tenant_scope": "global",
      "watch_queries": []
    }
  ],
  "schema": "riffdb.application-source/v7",
  "seed_inputs": []
}
"#,
    )
    .unwrap();

    let checked = run(&app, &["application", "check", "--source-only"]);
    assert!(
        checked.status.success(),
        "documented partition-set queries must pass application check: {}",
        String::from_utf8_lossy(&checked.stderr)
    );

    // Now add an ordinary multi-binding query whose aggregate index-scan rows (65,001 + 1,001 = 66,002)
    // exceed the role grant's 65,535-row scan ceiling, while keeping SearchRuns first in the role.
    std::fs::write(
        app.join("riffdb/queries/over_budget.riffq"),
        r#"query OverBudgetMultiScan(
    $experiment_id: Run.experiment_id,
) {
    many first_batch from Run
        where experiment_id == $experiment_id
        order by start_time desc, run_id desc
        take 65000

    many second_batch from Run
        where experiment_id == $experiment_id
        order by start_time asc, run_id asc
        take 1000

    return Found {
        second_batch: second_batch { experiment_id }
    }
    outcomes Found
}
"#,
    )
    .unwrap();
    std::fs::write(
        app.join("riffdb.application.json"),
        r#"{
  "application": "runs-app",
  "contract": {
    "lineage": "RunsApp",
    "source": "riffdb/contract.riff",
    "version": 1
  },
  "generation": {
    "rust": "generated/rust/client.rs"
  },
  "migrations": [],
  "query_modules": [
    {
      "name": "runs",
      "queries": [
        {
          "name": "OverBudgetMultiScan",
          "source": "riffdb/queries/over_budget.riffq"
        },
        {
          "name": "SearchOneExperiment",
          "source": "riffdb/queries/search_one.riffq"
        },
        {
          "name": "SearchRuns",
          "source": "riffdb/queries/search_runs.riffq"
        }
      ],
      "version": 1
    }
  ],
  "reactive_modules": [],
  "roles": [
    {
      "agent_subscriptions": [],
      "commands": [],
      "environment": "development",
      "event_streams": [],
      "name": "TrackingReader",
      "queries": [
        "SearchRuns",
        "SearchOneExperiment",
        "OverBudgetMultiScan"
      ],
      "row_policies": [],
      "tenant_scope": "global",
      "watch_queries": []
    }
  ],
  "schema": "riffdb.application-source/v7",
  "seed_inputs": []
}
"#,
    )
    .unwrap();

    let failed = run(
        &app,
        &[
            "--output",
            "json-v2",
            "application",
            "check",
            "--source-only",
        ],
    );
    assert_eq!(failed.status.code(), Some(1));
    let stderr = String::from_utf8(failed.stderr).unwrap();
    let payload: serde_json::Value = serde_json::from_str(&stderr).unwrap();
    let diag = &payload["diagnostics"][0];
    assert_eq!(diag["code"], "RDB-AR007");
    assert_eq!(
        diag["symbol_path"],
        serde_json::json!(["TrackingReader", "OverBudgetMultiScan"]),
        "RDB-AR007 must identify the actual offending query, not the first query with >500 scanned rows"
    );
    let summary = diag["summary"].as_str().unwrap();
    assert!(
        summary.contains("OverBudgetMultiScan")
            && summary.contains("aggregate index-scan rows")
            && summary.contains("66000")
            && summary.contains("65535")
            && !summary.contains("500"),
        "unexpected RDB-AR007 summary: {summary}"
    );
    let help = diag["help"]
        .as_str()
        .expect("RDB-AR007 must include actionable help");
    assert!(
        help.contains("OverBudgetMultiScan") && help.contains("65535"),
        "unexpected RDB-AR007 help: {help}"
    );

    // Apply the suggested reduction (64,000 + 1,000 = 65,000 <= 65,535) and verify lock + check succeed.
    let reduced_source = std::fs::read_to_string(app.join("riffdb/queries/over_budget.riffq"))
        .unwrap()
        .replace("take 65000", "take 64000");
    std::fs::write(app.join("riffdb/queries/over_budget.riffq"), reduced_source).unwrap();
    let locked = run(&app, &["application", "lock", "--write"]);
    assert!(
        locked.status.success(),
        "locking after applying RDB-AR007 repair must succeed: {}",
        String::from_utf8_lossy(&locked.stderr)
    );
    let exact_check = run(&app, &["application", "check"]);
    assert!(
        exact_check.status.success(),
        "exact application check must succeed after lock: {}",
        String::from_utf8_lossy(&exact_check.stderr)
    );
}

// req: DX-005, DX-012, ID-005
#[test]
fn unsupported_invariant_function_call_explains_construct_at_span_and_offers_valid_equivalent() {
    let dir = tempfile::TempDir::new().unwrap();
    let app = dir.path().join("app");
    let created = run(dir.path(), &["new", "diagnostic", "--directory", "app"]);
    assert!(created.status.success());

    let contract_with_length_gt_zero = r#"contract SafeApp version 1 {
  entity Post {
    key (tenant_id: uuid, post_id: uuid)
    field title: string<120>
    field view_count: u64
    invariant TitleNotEmpty: length(title) > 0
  }
}
"#;
    std::fs::write(
        app.join("riffdb/contract.riff"),
        contract_with_length_gt_zero,
    )
    .unwrap();

    let human_check = run(&app, &["application", "check", "--source-only"]);
    assert_eq!(human_check.status.code(), Some(1));
    let human_stderr = String::from_utf8(human_check.stderr).unwrap();
    assert_eq!(
        human_stderr,
        concat!(
            "riffdb application failed: RDB-S004 [contract_syntax] contract source contains an unexpected token\n",
            "  --> riffdb/contract.riff:6:30\n",
            "  found: (\n",
            "  expected: !=, &&, *, +, -, ., /, <, <=, ==, >, >=, field, index, invariant, key\n",
            "  help: replace unsupported `length(title)` function call in this invariant with `title != \"\"`; contract invariant expressions do not support `length(...)` (only `coalesce(...)` is a supported expression call); see docs/contracts/LANGUAGE.md\n",
            "  cause: invalid_syntax\n",
            "  fixes: use_language_reference\n",
            "  files: no_files_changed; retry: correct_source\n\n",
        )
    );

    let json_check = run(
        &app,
        &[
            "--output",
            "json-v2",
            "application",
            "check",
            "--source-only",
        ],
    );
    assert_eq!(json_check.status.code(), Some(1));
    let payload: serde_json::Value =
        serde_json::from_slice(&json_check.stderr).expect("json-v2 diagnostic");
    let diag = &payload["diagnostics"][0];
    assert_eq!(diag["code"], "RDB-S004");
    let start = diag["span"]["start"].as_u64().unwrap() as usize;
    let end = diag["span"]["end"].as_u64().unwrap() as usize;
    assert_eq!(
        &contract_with_length_gt_zero[start..end],
        "length(title)",
        "diagnostic span must cover the unsupported `length(title)` construct"
    );
    assert_eq!(
        diag["location"],
        serde_json::json!({
            "start": { "line": 6, "column": 30 },
            "end": { "line": 6, "column": 43 }
        })
    );

    // Bare `length(title)` also explains the construct at its span and offers `title != ""`.
    let contract_with_bare_length =
        contract_with_length_gt_zero.replace("length(title) > 0", "length(title)");
    std::fs::write(app.join("riffdb/contract.riff"), &contract_with_bare_length).unwrap();
    let bare_check = run(
        &app,
        &[
            "--output",
            "json-v2",
            "application",
            "check",
            "--source-only",
        ],
    );
    assert_eq!(bare_check.status.code(), Some(1));
    let bare_payload: serde_json::Value = serde_json::from_slice(&bare_check.stderr).unwrap();
    let bare_diag = &bare_payload["diagnostics"][0];
    let bare_start = bare_diag["span"]["start"].as_u64().unwrap() as usize;
    let bare_end = bare_diag["span"]["end"].as_u64().unwrap() as usize;
    assert_eq!(
        &contract_with_bare_length[bare_start..bare_end],
        "length(title)"
    );
    assert!(bare_diag["help"].as_str().unwrap().contains(
        "replace unsupported `length(title)` function call in this invariant with `title != \"\"`"
    ));

    // When `length(...)` is used on a non-string field (`view_count: u64`) or with a non-emptiness
    // bound (`length(title) > 5`), do NOT offer `!= ""` because it is not semantically equivalent.
    for non_equivalent in [
        contract_with_length_gt_zero.replace("length(title) > 0", "length(view_count) > 0"),
        contract_with_length_gt_zero.replace("length(title) > 0", "length(title) > 5"),
    ] {
        std::fs::write(app.join("riffdb/contract.riff"), &non_equivalent).unwrap();
        let check = run(
            &app,
            &[
                "--output",
                "json-v2",
                "application",
                "check",
                "--source-only",
            ],
        );
        assert_eq!(check.status.code(), Some(1));
        let parsed: serde_json::Value = serde_json::from_slice(&check.stderr).unwrap();
        let help = parsed["diagnostics"][0]["help"].as_str().unwrap();
        assert!(
            help.contains("contract invariant expressions")
                && help.contains("length(")
                && !help.contains("with `view_count != \"\"`")
                && !help.contains("with `title != \"\"`"),
            "non-equivalent invariant call must not suggest `!= \"\"` replacement: {help}"
        );
    }
}

// A bare default source path (`riffdb.application.json`, no `./`) has an empty
// parent directory. Syncing the manifest must still publish the manifest, the
// lock and the generated bindings, exactly as `./riffdb.application.json` does.
// req: DX-005
#[test]
fn lock_write_sync_manifest_with_the_default_bare_source_path_publishes_everything() {
    let dir = tempfile::TempDir::new().unwrap();
    let app = dir.path().join("app");
    let created = run(dir.path(), &["new", "checkout", "--directory", "app"]);
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let query = std::fs::read_to_string(app.join("riffdb/queries/item_page.riffq"))
        .unwrap()
        .replace("ItemPage", "ItemLookup");
    std::fs::write(app.join("riffdb/queries/item_lookup.riffq"), query).unwrap();
    let lock_before = std::fs::read(app.join("riffdb.application.lock.json")).unwrap();

    let locked = run(&app, &["application", "lock", "--write", "--sync-manifest"]);
    assert!(
        locked.status.success(),
        "lock --write --sync-manifest with the default source must succeed: {}",
        String::from_utf8_lossy(&locked.stderr)
    );

    let manifest = std::fs::read_to_string(app.join("riffdb.application.json")).unwrap();
    assert!(
        manifest.contains("riffdb/queries/item_lookup.riffq"),
        "the discovered query must be added to the manifest: {manifest}"
    );
    let lock_after = std::fs::read(app.join("riffdb.application.lock.json")).unwrap();
    assert_ne!(lock_before, lock_after, "the lock must be republished");
    assert!(
        String::from_utf8_lossy(&lock_after).contains("ItemLookup"),
        "the republished lock must contain the discovered query"
    );
    let exact_check = run(&app, &["application", "check"]);
    assert!(
        exact_check.status.success(),
        "manifest, lock and generated bindings must be exact after the sync: {}",
        String::from_utf8_lossy(&exact_check.stderr)
    );
}

/// ADR-0369 reserves the `riffdb_` MCP tool namespace, so a query module named
/// `riffdb_<app>` (whose tools would be `riffdb_<app>_<query>`) is refused. The
/// refusal must name that module, point at its name in the manifest, and say
/// why the name is refused, not send the author to the `riffdb/queries`
/// directory with advice the name already satisfies.
// req: DX-005, DX-012
#[test]
fn reserved_query_module_name_points_at_the_module_in_the_manifest() {
    let dir = tempfile::TempDir::new().unwrap();
    let app = dir.path().join("app");
    let created = run(dir.path(), &["new", "checkout", "--directory", "app"]);
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let manifest_path = app.join("riffdb.application.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["query_modules"][0]["name"] = serde_json::json!("riffdb_checkout");
    let manifest_text = serde_json::to_string_pretty(&manifest).unwrap();
    std::fs::write(&manifest_path, &manifest_text).unwrap();
    let start = manifest_text.find("\"riffdb_checkout\"").unwrap() + 1;
    let line = manifest_text[..start].matches('\n').count() + 1;
    let column = start
        - manifest_text[..start]
            .rfind('\n')
            .map_or(0, |index| index + 1)
        + 1;

    let output = run(&app, &["--output", "json-v2", "application", "check"]);
    assert!(!output.status.success());
    let diagnostics: serde_json::Value = serde_json::from_slice(&output.stderr).unwrap();
    let entry = &diagnostics["diagnostics"][0];
    assert_eq!(entry["code"], "RDB-QM001", "{entry}");
    assert_eq!(entry["path"], "riffdb.application.json", "{entry}");
    assert_eq!(
        entry["span"],
        serde_json::json!({"start": start, "end": start + "riffdb_checkout".len()}),
        "{entry}"
    );
    assert_eq!(entry["location"]["start"]["line"], line, "{entry}");
    assert_eq!(entry["location"]["start"]["column"], column, "{entry}");
    assert_eq!(entry["symbol_path"], serde_json::json!(["riffdb_checkout"]));
    let help = entry["help"].as_str().unwrap();
    assert!(help.contains("`riffdb_`"), "{help}");
    assert!(help.contains("reserved"), "{help}");

    let human = run(&app, &["application", "check"]);
    let rendered = String::from_utf8_lossy(&human.stderr);
    assert!(
        rendered.contains(&format!("--> riffdb.application.json:{line}:{column}")),
        "{rendered}"
    );
    assert!(rendered.contains("symbol: riffdb_checkout"), "{rendered}");
}

/// `riffdb contract explain` locates a compile failure the way every other
/// authoring command does: the source path as given, then `line:column`; JSON
/// keeps the byte span and v2 adds the location. Standard input has no path
/// and is labelled `<contract>`.
// req: CMP-010
#[test]
fn contract_explain_locates_a_diagnostic_at_its_path_line_and_column() {
    let root = tempfile::TempDir::new().unwrap();
    let source = "contract Probe version 1 {\n  entity Item {\n    key (organization_id: uuid, item_id: uuid)\n    index by_code (organization_id, missing, item_id)\n  }\n  aggregate Items {\n    root Item\n    partition_by organization_id\n    conflict_key (organization_id, item_id)\n  }\n}\n";
    let start = source.find("missing").unwrap();
    std::fs::create_dir(root.path().join("riffdb")).unwrap();
    std::fs::write(root.path().join("riffdb/probe.riff"), source).unwrap();

    for path in ["riffdb/probe.riff", "./riffdb/probe.riff"] {
        let human = run(root.path(), &["contract", "explain", path]);
        assert_eq!(human.status.code(), Some(2));
        let stderr = String::from_utf8(human.stderr).unwrap();
        assert!(
            stderr.contains("RDB-C004") && stderr.contains("  --> riffdb/probe.riff:4:37\n"),
            "{path}: {stderr}"
        );
    }

    // An absolute path under the working directory is shown relative to it,
    // never as the absolute path.
    let canonical_root = root.path().canonicalize().unwrap();
    let inside = canonical_root.join("riffdb/probe.riff");
    let human = run(
        &canonical_root,
        &["contract", "explain", inside.to_str().unwrap()],
    );
    assert_eq!(human.status.code(), Some(2));
    let stderr = String::from_utf8(human.stderr).unwrap();
    assert!(
        stderr.contains("  --> riffdb/probe.riff:4:37\n"),
        "{stderr}"
    );
    assert!(
        !stderr.contains(canonical_root.to_str().unwrap()),
        "{stderr}"
    );

    // An absolute path outside the working directory shows only its file name.
    let elsewhere = tempfile::TempDir::new().unwrap();
    let outside = elsewhere.path().join("outside.riff");
    std::fs::write(&outside, source).unwrap();
    let human = run(
        root.path(),
        &["contract", "explain", outside.to_str().unwrap()],
    );
    let stderr = String::from_utf8(human.stderr).unwrap();
    assert!(stderr.contains("  --> outside.riff:4:37\n"), "{stderr}");
    assert!(
        !stderr.contains(elsewhere.path().to_str().unwrap()),
        "{stderr}"
    );

    let json = run(
        root.path(),
        &[
            "--output",
            "json-v2",
            "contract",
            "explain",
            "riffdb/probe.riff",
        ],
    );
    assert_eq!(json.status.code(), Some(2));
    let diagnostics: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
    let entry = &diagnostics["diagnostics"][0];
    assert_eq!(entry["code"], "RDB-C004", "{entry}");
    assert_eq!(entry["path"], "riffdb/probe.riff", "{entry}");
    assert_eq!(
        entry["span"],
        serde_json::json!({"start": start, "end": start + "missing".len()})
    );
    assert_eq!(
        entry["location"],
        serde_json::json!({
            "start": {"line": 4, "column": 37},
            "end": {"line": 4, "column": 44}
        })
    );

    let mut piped = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .env("RIFFDB_FORCE_STANDALONE_DEV", "1")
        .current_dir(root.path())
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .args(["contract", "explain", "-"])
        .spawn()
        .unwrap();
    std::io::Write::write_all(&mut piped.stdin.take().unwrap(), source.as_bytes()).unwrap();
    let output = piped.wait_with_output().unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("  --> <contract>:4:37\n"), "{stderr}");
}
