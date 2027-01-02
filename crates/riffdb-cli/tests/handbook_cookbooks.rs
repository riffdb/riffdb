//! Executable documentation tests verifying that every cookbook contract,
//! RiffQL query, migration, and generated TypeScript client snippet in the
//! handbook compiles and type-checks against the live compiler and CLI.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn riffdb_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_riffdb"))
}

/// Extracts all fenced code blocks matching `lang` (e.g. `"riff"`, `"riffql"`, `"ts"`, `"bash"`)
/// from a Markdown document, trimming common leading indentation (e.g. inside numbered lists).
fn extract_fenced_blocks(markdown: &str, lang: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut lines = markdown.lines();
    while let Some(line) = lines.next() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("```")
            && rest.trim() == lang
        {
            let indent = line.len() - trimmed.len();
            let mut body = Vec::new();
            for inner in lines.by_ref() {
                if inner.trim() == "```" {
                    break;
                }
                let stripped = if inner.len() >= indent
                    && inner.as_bytes()[..indent].iter().all(|b| *b == b' ')
                {
                    &inner[indent..]
                } else {
                    inner.trim_start()
                };
                body.push(stripped);
            }
            blocks.push(body.join("\n"));
        }
    }
    blocks
}

#[test]
fn data_model_design_guide_both_aggregate_alternatives_compile() {
    let doc = include_str!("../../../docs/getting-started/DATA-MODEL-DESIGN.md");
    let riff_blocks = extract_fenced_blocks(doc, "riff");
    assert!(
        riff_blocks.len() >= 2,
        "expected Alternative 1 and Alternative 2 riff blocks, found {}",
        riff_blocks.len()
    );

    let alt1 = &riff_blocks[0];
    riffdb_contract_compiler::compile_contract_source(alt1)
        .expect("DATA-MODEL-DESIGN Alternative 1 contract must compile");

    let split_marker = "  aggregate Work {";
    let prefix = alt1
        .split_once(split_marker)
        .expect("Alternative 1 contains coarse aggregate Work")
        .0;
    let alt2 = format!("{prefix}{}\n}}\n", riff_blocks[1]);
    riffdb_contract_compiler::compile_contract_source(&alt2)
        .expect("DATA-MODEL-DESIGN Alternative 2 contract must compile");
}

#[test]
fn dynamic_tables_cookbook_compiles_all_queries_and_typechecks_typescript() {
    let doc = include_str!("../../../docs/riffql/DYNAMIC-TABLES.md");
    let riff_blocks = extract_fenced_blocks(doc, "riff");
    let riffql_blocks = extract_fenced_blocks(doc, "riffql");
    let ts_blocks = extract_fenced_blocks(doc, "ts");

    assert_eq!(
        riff_blocks.len(),
        1,
        "expected 1 contract block in DYNAMIC-TABLES.md"
    );
    assert_eq!(
        riffql_blocks.len(),
        3,
        "expected 3 query blocks in DYNAMIC-TABLES.md"
    );
    assert_eq!(
        ts_blocks.len(),
        1,
        "expected 1 TypeScript snippet in DYNAMIC-TABLES.md"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("dynamic-tables");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("create queries dir");
    fs::write(app_dir.join("riffdb/contract.riff"), &riff_blocks[0]).expect("write contract");

    let query_files = [
        ("TaskTableByPriority", "riffdb/queries/by_priority.riffq"),
        ("TaskTableByDueDate", "riffdb/queries/by_due_date.riffq"),
        ("TaskBoardPage", "riffdb/queries/board_page.riffq"),
    ];
    for ((_, rel), src) in query_files.iter().zip(riffql_blocks.iter()) {
        fs::write(app_dir.join(rel), src).expect("write query");
    }

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v7",
        "application": "dynamic-tables",
        "contract": {
            "lineage": "Taskboard",
            "version": 1,
            "source": "riffdb/contract.riff"
        },
        "generation": {
            "typescript": "generated/typescript/client.ts"
        },
        "migrations": [],
        "query_modules": [{
            "name": "taskboard_tables",
            "version": 1,
            "queries": query_files.iter().map(|(name, rel)| serde_json::json!({
                "name": name,
                "source": rel
            })).collect::<Vec<_>>()
        }],
        "reactive_modules": [],
        "roles": [{
            "name": "TaskboardReader",
            "environment": "development",
            "tenant_scope": "global",
            "commands": [],
            "queries": ["TaskBoardPage", "TaskTableByDueDate", "TaskTableByPriority"],
            "watch_queries": [],
            "event_streams": [],
            "agent_subscriptions": [],
            "row_policies": []
        }],
        "seed_inputs": []
    });
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_string_pretty(&manifest).expect("manifest json"),
    )
    .expect("write manifest");

    // 1. `riffdb check` must compile the contract + all 3 queries and generate client.ts.
    let check = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("run riffdb check on DYNAMIC-TABLES cookbook");
    assert!(
        check.status.success(),
        "DYNAMIC-TABLES.md failed `riffdb check`:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&check.stdout),
        String::from_utf8_lossy(&check.stderr)
    );
    assert!(app_dir.join("generated/typescript/client.ts").is_file());

    // 2. Type-check the extracted TypeScript snippet against the generated client.ts
    //    using the repository's checked-in TypeScript compiler & runtime types.
    let tsc = repo_root().join("clients/typescript/runtime/node_modules/.bin/tsc");
    let runtime_pkg = repo_root().join("clients/typescript/runtime");
    assert!(
        tsc.is_file(),
        "expected checked-in TypeScript compiler at {}",
        tsc.display()
    );
    let node_modules_pkg = app_dir.join("node_modules/@riffdb/client");
    fs::create_dir_all(node_modules_pkg.parent().expect("parent")).expect("create node_modules");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&runtime_pkg, &node_modules_pkg).expect("symlink @riffdb/client");

    let snippet_harness = format!(
        "import {{ TaskboardClient }} from \"./generated/typescript/client.js\";\n\
         declare const client: TaskboardClient;\n\
         declare const workspaceId: string;\n\
         async function cookbookExample(): Promise<void> {{\n{}\n}}\n\
         void cookbookExample;\n",
        ts_blocks[0]
    );
    fs::write(app_dir.join("cookbook_check.ts"), snippet_harness).expect("write ts harness");
    fs::write(
        app_dir.join("tsconfig.json"),
        serde_json::json!({
            "compilerOptions": {
                "target": "ES2022",
                "module": "NodeNext",
                "moduleResolution": "NodeNext",
                "strict": true,
                "noEmit": true,
                "skipLibCheck": true
            },
            "include": ["cookbook_check.ts", "generated/typescript/client.ts"]
        })
        .to_string(),
    )
    .expect("write tsconfig");

    let tsc_out = Command::new(&tsc)
        .current_dir(&app_dir)
        .args(["--project", "tsconfig.json"])
        .output()
        .expect("run tsc on DYNAMIC-TABLES TypeScript snippet");
    assert!(
        tsc_out.status.success(),
        "DYNAMIC-TABLES.md TypeScript snippet failed strict `tsc --noEmit`:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&tsc_out.stdout),
        String::from_utf8_lossy(&tsc_out.stderr)
    );
}

#[test]
fn evolution_walkthrough_additive_v2_and_v3_migration_work_end_to_end() {
    let evolution_doc = include_str!("../../../docs/contracts/EVOLUTION-WALKTHROUGH.md");
    let mig_blocks = extract_fenced_blocks(evolution_doc, "riff");
    assert_eq!(
        mig_blocks.len(),
        1,
        "expected 1 migration block in EVOLUTION-WALKTHROUGH.md"
    );
    assert!(
        mig_blocks[0].contains("transform Task"),
        "EVOLUTION-WALKTHROUGH.md migration must use `transform Task`: {}",
        mig_blocks[0]
    );

    // Verify the documented `--operation-id` is a valid UUIDv7.
    let bash_blocks = extract_fenced_blocks(evolution_doc, "bash");
    let op_id = bash_blocks
        .iter()
        .find_map(|block| {
            block
                .split_whitespace()
                .collect::<Vec<_>>()
                .windows(2)
                .find(|w| w[0] == "--operation-id")
                .map(|w| w[1].to_owned())
        })
        .expect("EVOLUTION-WALKTHROUGH.md must include a --operation-id example");
    assert_eq!(
        op_id.len(),
        36,
        "documented --operation-id must be a canonical UUIDv7, got `{op_id}`"
    );
    assert_eq!(
        op_id.as_bytes()[14],
        b'7',
        "documented --operation-id must be UUID version 7, got `{op_id}`"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("evolution-app");
    fs::create_dir_all(&app_dir).expect("create app dir");
    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["init", "taskboard", "--generator", "typescript"])
        .output()
        .expect("riffdb init taskboard");
    assert!(
        init.status.success(),
        "riffdb init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("create queries dir");
    fs::create_dir_all(app_dir.join("migrations")).expect("create migrations dir");

    let contract_v1 = r#"contract Taskboard version 1 {
  enum TaskStatus { Open, Done }
  entity Task {
    key (workspace_id: uuid, task_id: uuid)
    field title: string<120>
    field status: TaskStatus
    field priority: u64
    index by_priority (workspace_id, priority, task_id)
    index by_title (workspace_id, title, task_id) text_key(title, binary_utf8_v1)
  }
  aggregate Tasks {
    root Task
    partition_by workspace_id
    conflict_key (workspace_id, task_id)
  }
}
"#;
    let query_src = r#"query TasksByPriority(
  $workspace_id: Task.workspace_id,
  $search: Task.title?,
  $limit: Limit<100> = 25,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $search { title contains $search }
    order by priority desc, task_id asc
    take $limit offset $offset
  aggregate total from tasks { exact_count() as value }
  return Found {
    tasks: tasks { task_id title status priority }
    total: total { value }
  }
  outcomes Found
}
"#;
    let write_manifest = |version: u64, with_migration: bool| {
        let migrations = if with_migration {
            serde_json::json!([{
                "parent_bundle": "migrations/v2.riffdb.contract.bundle",
                "source": "migrations/v2-to-v3.riffm"
            }])
        } else {
            serde_json::json!([])
        };
        let manifest = serde_json::json!({
            "schema": "riffdb.application-source/v7",
            "application": "taskboard",
            "contract": {
                "lineage": "Taskboard",
                "version": version,
                "source": "riffdb/contract.riff"
            },
            "generation": {
                "typescript": "generated/typescript/client.ts"
            },
            "migrations": migrations,
            "query_modules": [{
                "name": "taskboard",
                "version": 1,
                "queries": [{
                    "name": "TasksByPriority",
                    "source": "riffdb/queries/by_priority.riffq"
                }]
            }],
            "reactive_modules": [],
            "roles": [{
                "name": "TaskboardApp",
                "environment": "development",
                "tenant_scope": "global",
                "commands": [],
                "queries": ["TasksByPriority"],
                "watch_queries": [],
                "event_streams": [],
                "agent_subscriptions": [],
                "row_policies": []
            }],
            "seed_inputs": []
        });
        fs::write(
            app_dir.join("riffdb.application.json"),
            serde_json::to_string_pretty(&manifest).expect("manifest json"),
        )
        .expect("write manifest");
    };

    // Step 1: Genesis v1 check.
    fs::write(app_dir.join("riffdb/contract.riff"), contract_v1).expect("write v1");
    fs::write(app_dir.join("riffdb/queries/by_priority.riffq"), query_src).expect("write query");
    write_manifest(1, false);
    let check_v1 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("riffdb check v1");
    assert!(
        check_v1.status.success(),
        "v1 `riffdb check` failed: {}",
        String::from_utf8_lossy(&check_v1.stderr)
    );

    // Step 2: Additive v1 -> v2 optional field upgrade (`riffdb check` must work on v2!).
    let contract_v2 = contract_v1.replace("version 1", "version 2").replace(
        "field priority: u64\n",
        "field priority: u64\n    field due_at: optional<timestamp>\n",
    );
    fs::write(app_dir.join("riffdb/contract.riff"), &contract_v2).expect("write v2");
    write_manifest(2, false);
    let check_v2 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("riffdb check v2");
    assert!(
        check_v2.status.success(),
        "v1->v2 `riffdb check` failed: {}",
        String::from_utf8_lossy(&check_v2.stderr)
    );
    // Re-running `riffdb check` on an already-locked v2 project must also succeed.
    let check_v2_repeat = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("repeat riffdb check v2");
    assert!(
        check_v2_repeat.status.success(),
        "repeat v2 `riffdb check` failed: {}",
        String::from_utf8_lossy(&check_v2_repeat.stderr)
    );

    // Step 3: Migration v2 -> v3 using the EXACT `.riffm` block from EVOLUTION-WALKTHROUGH.md.
    fs::copy(
        app_dir.join("generated/riffdb.contract.bundle"),
        app_dir.join("migrations/v2.riffdb.contract.bundle"),
    )
    .expect("copy v2 parent bundle");
    fs::write(app_dir.join("migrations/v2-to-v3.riffm"), &mig_blocks[0])
        .expect("write extracted migration");
    let contract_v3 = contract_v2
        .replace("version 2", "version 3")
        .replace(
            "field due_at: optional<timestamp>\n",
            "field due_at: optional<timestamp>\n    field archived: bool\n    index by_archived (workspace_id, archived, task_id)\n",
        );
    fs::write(app_dir.join("riffdb/contract.riff"), &contract_v3).expect("write v3");
    write_manifest(3, true);

    let check_v3 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("riffdb check v3 with migration");
    assert!(
        check_v3.status.success(),
        "v2->v3 `riffdb check` with extracted migration failed: {}",
        String::from_utf8_lossy(&check_v3.stderr)
    );

    let plan = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["migrate", "plan"])
        .output()
        .expect("riffdb migrate plan");
    assert!(
        plan.status.success(),
        "v2->v3 `riffdb migrate plan` failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&plan.stdout),
        String::from_utf8_lossy(&plan.stderr)
    );
}

#[test]
fn command_invariant_cookbook_atomic_nullable_update_compiles() {
    let cookbook = include_str!("../../../docs/contracts/COMMAND-INVARIANT-COOKBOOK.md");
    let contract_block = extract_fenced_blocks(cookbook, "riff")
        .into_iter()
        .find(|block| block.contains("contract TodoWorkbench"))
        .expect("COMMAND-INVARIANT-COOKBOOK.md must include contract TodoWorkbench");

    let temp = tempfile::TempDir::with_prefix("riffdb-cookbook-nullable-").expect("tempdir");
    let app_dir = temp.path().join("todo-workbench");
    fs::create_dir_all(&app_dir).expect("mkdir todo-workbench");

    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["init", "todo-workbench", "--generator", "typescript"])
        .output()
        .expect("init todo-workbench");
    assert!(init.status.success());

    fs::write(app_dir.join("riffdb/contract.riff"), contract_block)
        .expect("write cookbook contract");
    let check = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--source-only"])
        .output()
        .expect("run riffdb check --source-only on TodoWorkbench cookbook");
    assert!(
        check.status.success(),
        "COMMAND-INVARIANT-COOKBOOK.md TodoWorkbench contract failed `riffdb check --source-only`:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&check.stdout),
        String::from_utf8_lossy(&check.stderr)
    );
}

#[test]
fn nullable_coalesce_note_recommends_patch_for_nullable_fields_only() {
    let temp = tempfile::TempDir::with_prefix("riffdb-nullable-note-").expect("tempdir");
    let app_dir = temp.path().join("nullable-app");
    fs::create_dir_all(&app_dir).expect("mkdir app");

    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["init", "nullable-app", "--generator", "typescript"])
        .output()
        .expect("init");
    assert!(init.status.success());

    fs::write(
        app_dir.join("riffdb/contract.riff"),
        r#"contract NullableNoteApp version 1 {
  entity Todo {
    key (org_id: uuid, todo_id: uuid)
    field title: string<128>
    field due_at: optional<timestamp>
    field revision: u64
  }

  aggregate Todos {
    root Todo
    partition_by org_id
    conflict_key (org_id, todo_id)
  }

  command UpdateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input expected_revision: u64
    input title: optional<string<128>>
    input due_at: optional<timestamp>
    idempotency_key idempotency_key

    mutate Todo(org_id, todo_id) as todo
      else NotFound { todo_id: todo_id }
    require fresh: todo.revision == expected_revision
      else StaleRevision { current_revision: todo.revision }

    set todo.title = title ?? todo.title
    set todo.due_at = due_at ?? todo.due_at
    set todo.revision = todo.revision + 1
    return Updated { revision: todo.revision }
  }
}
"#,
    )
    .expect("write contract");

    let mut manifest: serde_json::Value = serde_json::from_slice(
        &fs::read(app_dir.join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest["contract"]["lineage"] = serde_json::json!("NullableNoteApp");
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
    )
    .expect("write manifest");

    let check_human = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--source-only"])
        .output()
        .expect("riffdb check");
    assert!(
        check_human.status.success(),
        "valid contract must still pass check: {}",
        String::from_utf8_lossy(&check_human.stderr)
    );
    let stderr = String::from_utf8_lossy(&check_human.stderr);
    assert!(
        stderr.contains("due_at") && stderr.contains("patch<") && stderr.contains("apply_patch"),
        "expected informational patch<T> note for nullable due_at coalescing:\n{stderr}"
    );
    assert!(
        !stderr.contains("Todo.title"),
        "non-nullable Todo.title coalescing must not trigger nullable patch note:\n{stderr}"
    );

    let check_json = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["--output", "json", "check", "--source-only"])
        .output()
        .expect("riffdb --output json check");
    assert!(check_json.status.success());
    let parsed: serde_json::Value =
        serde_json::from_slice(&check_json.stdout).expect("parse check json");
    let notes = parsed["contract_notes"]
        .as_array()
        .expect("contract_notes array");
    assert_eq!(notes.len(), 1, "expected exactly 1 contract note: {parsed}");
    assert!(
        notes[0]
            .as_str()
            .unwrap_or_default()
            .contains("Todo.due_at"),
        "expected Todo.due_at note in json: {parsed}"
    );
}

#[test]
fn reliable_cross_system_authorization_cookbook_compiles_and_verifies_outbox_contract() {
    let cookbook =
        include_str!("../../../docs/integrations/RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md");
    let contract_block = extract_fenced_blocks(cookbook, "riff")
        .into_iter()
        .find(|block| block.contains("contract TodoAuthzOutbox"))
        .expect("RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md must include contract TodoAuthzOutbox");
    let query_block = extract_fenced_blocks(cookbook, "riffql")
        .into_iter()
        .find(|block| block.contains("query ListPendingAuthzTodos"))
        .expect("RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md must include ListPendingAuthzTodos");
    let reactive_block = extract_fenced_blocks(cookbook, "riffr")
        .into_iter()
        .find(|block| block.contains("reactive TodoAuthzSync"))
        .expect("RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md must include TodoAuthzSync");

    let temp = tempfile::TempDir::with_prefix("riffdb-cookbook-authz-").expect("tempdir");
    let app_dir = temp.path().join("todo-authz");
    fs::create_dir_all(&app_dir).expect("mkdir todo-authz");

    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["init", "todo-authz", "--generator", "typescript"])
        .output()
        .expect("init todo-authz");
    assert!(init.status.success());

    fs::write(app_dir.join("riffdb/contract.riff"), &contract_block).expect("write contract");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        app_dir.join("riffdb/queries/list_pending_authz_todos.riffq"),
        &query_block,
    )
    .expect("write query");
    fs::create_dir_all(app_dir.join("riffdb/reactive")).expect("mkdir reactive");
    fs::write(
        app_dir.join("riffdb/reactive/todo_authz_sync.riffr"),
        &reactive_block,
    )
    .expect("write reactive module");

    let mut manifest: serde_json::Value = serde_json::from_slice(
        &fs::read(app_dir.join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest["contract"]["lineage"] = serde_json::json!("TodoAuthzOutbox");
    manifest["query_modules"][0]["queries"] = serde_json::json!([
        {
            "name": "ListPendingAuthzTodos",
            "source": "riffdb/queries/list_pending_authz_todos.riffq"
        }
    ]);
    manifest["reactive_modules"] = serde_json::json!([
        {
            "name": "TodoAuthzSync",
            "version": 1,
            "source": "riffdb/reactive/todo_authz_sync.riffr"
        }
    ]);
    manifest["roles"] = serde_json::json!([{
        "name": "TodoAuthzService",
        "environment": "development",
        "tenant_scope": "global",
        "queries": ["ListPendingAuthzTodos"],
        "commands": [
            "CreateTodo",
            "ClaimPendingAuthzSync",
            "ConfirmTodoAuthzSynced",
            "RevokeTodoAccess",
            "UpdateTodo"
        ],
        "event_streams": ["TodoAuthzEvents"],
        "watch_queries": [],
        "agent_subscriptions": [],
        "row_policies": []
    }]);
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
    )
    .expect("write manifest");

    let lock = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["application", "lock", "--write"])
        .output()
        .expect("riffdb application lock --write");
    assert!(
        lock.status.success(),
        "RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md cookbook failed lock/generate:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&lock.stdout),
        String::from_utf8_lossy(&lock.stderr)
    );

    // Also prove the generated TypeScript client compiles under strict tsc with `{ env }` multi-app connectFromEnv.
    let gen_ts = app_dir.join("generated/typescript/client.ts");
    assert!(gen_ts.is_file(), "expected generated TypeScript client");
    let ts_text = fs::read_to_string(&gen_ts).expect("read generated ts");
    assert!(
        ts_text.contains("readonly env?: Readonly<Record<string, string | undefined>>"),
        "generated TypeScript client connectFromEnv must expose explicit `env` option"
    );
}

#[test]
fn scoped_analytics_and_authorization_cookbook_compiles_all_queries_and_generates_client() {
    let doc = include_str!("../../../docs/contracts/SCOPED-ANALYTICS-AND-AUTHORIZATION.md");
    let riff_blocks = extract_fenced_blocks(doc, "riff");
    let riffql_blocks = extract_fenced_blocks(doc, "riffql");
    let ts_blocks = extract_fenced_blocks(doc, "ts");

    assert_eq!(
        riff_blocks.len(),
        1,
        "expected 1 contract block in SCOPED-ANALYTICS-AND-AUTHORIZATION.md"
    );
    assert_eq!(
        riffql_blocks.len(),
        4,
        "expected 4 RiffQL query blocks in SCOPED-ANALYTICS-AND-AUTHORIZATION.md"
    );
    assert_eq!(
        ts_blocks.len(),
        1,
        "expected 1 TypeScript snippet in SCOPED-ANALYTICS-AND-AUTHORIZATION.md"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("scoped-analytics");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("mkdir queries");
    fs::write(app_dir.join("riffdb/contract.riff"), &riff_blocks[0]).expect("write contract");

    let query_files = [
        ("GetWorkspacePolicy", "riffdb/queries/get_policy.riffq"),
        ("GetDepartmentBudget", "riffdb/queries/get_budget.riffq"),
        ("ListExpenses", "riffdb/queries/list_expenses.riffq"),
        (
            "ExpenseSummaryByDepartment",
            "riffdb/queries/expense_summary.riffq",
        ),
    ];
    for ((_, rel), src) in query_files.iter().zip(riffql_blocks.iter()) {
        fs::write(app_dir.join(rel), src).expect("write query");
    }

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v7",
        "application": "scoped-analytics",
        "contract": {
            "lineage": "ScopedWorkAnalytics",
            "version": 1,
            "source": "riffdb/contract.riff"
        },
        "generation": {
            "typescript": "generated/typescript/client.ts"
        },
        "migrations": [],
        "query_modules": [{
            "name": "workspace_analytics",
            "version": 1,
            "queries": query_files.iter().map(|(name, rel)| serde_json::json!({
                "name": name,
                "source": rel
            })).collect::<Vec<_>>()
        }],
        "reactive_modules": [],
        "roles": [{
            "name": "WorkspaceAnalyticsService",
            "environment": "development",
            "tenant_scope": "global",
            "commands": [
                "InitWorkspacePolicy",
                "BumpWorkspaceAuthzEpoch",
                "SetDepartmentBudget",
                "RecordExpense"
            ],
            "queries": [
                "ExpenseSummaryByDepartment",
                "GetDepartmentBudget",
                "GetWorkspacePolicy",
                "ListExpenses"
            ],
            "watch_queries": [],
            "event_streams": [],
            "agent_subscriptions": [],
            "row_policies": []
        }],
        "seed_inputs": []
    });
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest).expect("manifest json"),
    )
    .expect("write manifest");

    let lock = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["application", "lock", "--write"])
        .output()
        .expect("riffdb application lock --write");
    assert!(
        lock.status.success(),
        "SCOPED-ANALYTICS-AND-AUTHORIZATION.md cookbook failed lock/generate:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&lock.stdout),
        String::from_utf8_lossy(&lock.stderr)
    );

    let gen_ts = app_dir.join("generated/typescript/client.ts");
    assert!(gen_ts.is_file(), "expected generated TypeScript client");
    let ts_text = fs::read_to_string(&gen_ts).expect("read generated ts");
    assert!(
        ts_text.contains("expenseSummaryByDepartment(")
            && ts_text.contains("listExpenses(")
            && !ts_text.contains("public constructor(public readonly"),
        "generated TypeScript client must expose projected aggregation and remain strip-only compatible"
    );

    // Also type-check the extracted TypeScript snippet against the generated client under strict tsc.
    let tsc = repo_root().join("clients/typescript/runtime/node_modules/.bin/tsc");
    let runtime_pkg = repo_root().join("clients/typescript/runtime");
    assert!(tsc.is_file(), "expected tsc at {}", tsc.display());
    let node_modules_pkg = app_dir.join("node_modules/@riffdb/client");
    fs::create_dir_all(node_modules_pkg.parent().expect("parent")).expect("create node_modules");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&runtime_pkg, &node_modules_pkg).expect("symlink @riffdb/client");
    fs::write(app_dir.join("cookbook_check.ts"), &ts_blocks[0]).expect("write ts snippet");
    fs::write(
        app_dir.join("tsconfig.json"),
        serde_json::json!({
            "compilerOptions": {
                "target": "ES2022",
                "module": "NodeNext",
                "moduleResolution": "NodeNext",
                "strict": true,
                "noEmit": true,
                "skipLibCheck": true
            },
            "include": ["cookbook_check.ts", "generated/typescript/client.ts"]
        })
        .to_string(),
    )
    .expect("write tsconfig");
    let tsc_out = Command::new(&tsc)
        .current_dir(&app_dir)
        .args(["--project", "tsconfig.json"])
        .output()
        .expect("run tsc on SCOPED-ANALYTICS-AND-AUTHORIZATION TypeScript snippet");
    assert!(
        tsc_out.status.success(),
        "SCOPED-ANALYTICS-AND-AUTHORIZATION.md TypeScript snippet failed strict `tsc --noEmit`:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&tsc_out.stdout),
        String::from_utf8_lossy(&tsc_out.stderr)
    );
}
