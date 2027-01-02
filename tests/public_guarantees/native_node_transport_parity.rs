// req: DRV-005, DRV-008, DRV-012
//! `ADR-0454` `OBL-0454-1`: Through a real verified-TLS `riffdbd` under
//! production-default `Group`/`Standard` durability, the in-process Rust N-API
//! TypeScript transport executes compiled commands, named queries, batches,
//! causal read-after-commit, abort cancellation, reactive event streams,
//! connect-time identity verification, batch shutdown cancellation, public
//! transport error surfaces, immediate/in-flight cancellation races, and
//! cross-version saga by-identity semantics with byte-equivalent parity to
//! `riffdb-driverd` while keeping credentials redacted and non-serializable.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, ServerOptions, TestResult, TestWorkspace,
    require_cli_success, run_cli, uuid_str,
};

const APP_ROLE: &str = "NativeParityAppRole";
const READ_ONLY_ROLE: &str = "NativeParityReadOnlyRole";

fn contract_source_v1() -> String {
    format!(
        r#"contract {CONTRACT_LINEAGE} version {CONTRACT_VERSION} {{
  entity Note {{
    key (org_id: uuid, note_id: uuid)
    field title: string<128>
    field due_date: optional<date>
    index by_title (org_id, title, note_id)
  }}

  event NoteCreated {{
    partition_by (org_id)
    org_id: uuid
    note_id: uuid
    title: string<128>
  }}

  aggregate NoteRoot {{
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }}

  command CreateNote {{
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input title: string<128>
    idempotency_key idempotency_key
    create Note(org_id, note_id) as note else NoteExists {{}}
    set note.title = title
    emit NoteCreated {{ org_id: org_id, note_id: note_id, title: title }}
    return Created {{ note_id: note.note_id, title: note.title }}
  }}

  command UpdateNoteDueDate {{
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input due_date: patch<date>
    idempotency_key idempotency_key
    mutate Note(org_id, note_id) as note else NoteMissing {{}}
    overwrite note.due_date = apply_patch(due_date, note.due_date)
    return Updated {{ due_date: note.due_date }}
  }}

  command ArchiveNote {{
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: uuid
    idempotency_key idempotency_key
    mutate Note(org_id, note_id) as note else NoteMissing {{}}
    overwrite note.title = "archived"
    return Archived {{}}
  }}

  role NoteOrchestrator {{
    commands (
      ArchiveNote
    )
  }}

  saga ArchiveNoteSaga {{
    partition_by org_id
    input idempotency_key: string<128>
    input saga_id: uuid
    input org_id: uuid
    input note_id: uuid
    idempotency_key idempotency_key
    execution_role NoteOrchestrator

    step archive {{
      command ArchiveNote(idempotency_key, org_id, note_id)
      on Archived (effectful) => complete NoteArchived {{}}
      on NoteMissing (no_effect) => abort NoteUnavailable {{ note_id: note_id }}
    }}
  }}
}}
"#
    )
}

fn contract_source_v2() -> String {
    format!(
        r#"contract {CONTRACT_LINEAGE} version 2 {{
  entity Note {{
    key (org_id: uuid, note_id: uuid)
    field title: string<128>
    field due_date: optional<date>
    field archive_reason: optional<string<64>>
    index by_title (org_id, title, note_id)
  }}

  event NoteCreated {{
    partition_by (org_id)
    org_id: uuid
    note_id: uuid
    title: string<128>
  }}

  aggregate NoteRoot {{
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }}

  command CreateNote {{
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input title: string<128>
    idempotency_key idempotency_key
    create Note(org_id, note_id) as note else NoteExists {{}}
    set note.title = title
    emit NoteCreated {{ org_id: org_id, note_id: note_id, title: title }}
    return Created {{ note_id: note.note_id, title: note.title }}
  }}

  command UpdateNoteDueDate {{
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input due_date: patch<date>
    idempotency_key idempotency_key
    mutate Note(org_id, note_id) as note else NoteMissing {{}}
    overwrite note.due_date = apply_patch(due_date, note.due_date)
    return Updated {{ due_date: note.due_date }}
  }}

  command ArchiveNote {{
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: uuid
    idempotency_key idempotency_key
    mutate Note(org_id, note_id) as note else NoteMissing {{}}
    overwrite note.title = "archived"
    return Archived {{}}
  }}

  role NoteOrchestrator {{
    commands (
      ArchiveNote
    )
  }}

  saga ArchiveNoteSaga {{
    partition_by org_id
    input idempotency_key: string<128>
    input saga_id: uuid
    input org_id: uuid
    input note_id: uuid
    idempotency_key idempotency_key
    execution_role NoteOrchestrator

    step archive {{
      command ArchiveNote(idempotency_key, org_id, note_id)
      on Archived (effectful) => complete NoteArchived {{}}
      on NoteMissing (no_effect) => abort NoteUnavailable {{ note_id: note_id }}
    }}
  }}
}}
"#
    )
}

const QUERY_GET_NOTE: &str = r#"
query GetNote(
    $org_id: Note.org_id,
    $note_id: Note.note_id,
) {
    one note from Note
        where org_id == $org_id && note_id == $note_id
        else NotFound

    return Found {
        note: note {
            note_id
            title
            due_date
        }
    }
    outcomes Found | NotFound
}
"#;

const QUERY_LIST_NOTES: &str = r#"
query ListNotes(
    $org_id: Note.org_id,
) {
    many notes from Note
        where org_id == $org_id
        order by title asc, note_id asc
        take 25

    return Found {
        notes: notes {
            note_id
            title
            due_date
        }
    }
    outcomes Found
}
"#;

const REACTIVE_NOTE_ACTIVITY: &str = r#"
reactive NoteActivity version 1 {
  stream NoteEvents($org_id: Note.org_id) {
    partition (org_id = $org_id);
    event NoteCreated select (org_id, note_id, title);
  }
}
"#;

fn write_application(ws: &TestWorkspace, version: u64) -> TestResult<()> {
    fs::create_dir_all(ws.app_dir.join("riffdb/queries"))?;
    fs::create_dir_all(ws.app_dir.join("riffdb/reactive"))?;
    let source = if version == 1 {
        contract_source_v1()
    } else {
        contract_source_v2()
    };
    fs::write(ws.app_dir.join("riffdb/contract.riff"), source)?;
    fs::write(
        ws.app_dir.join("riffdb/queries/get_note.riffq"),
        QUERY_GET_NOTE,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/queries/list_notes.riffq"),
        QUERY_LIST_NOTES,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/reactive/note_activity.riffr"),
        REACTIVE_NOTE_ACTIVITY,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v5",
        "application": "public-guarantees-native-node-parity",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": CONTRACT_LINEAGE,
            "version": version
        },
        "generation": {
            "go": "generated/go/client.go",
            "rust": "generated/rust/client.rs",
            "typescript": "generated/typescript/client.ts",
            "python": "generated/python/client.py",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": [],
        "query_modules": [
            {
                "name": "native_parity",
                "version": version,
                "queries": [
                    { "name": "GetNote", "source": "riffdb/queries/get_note.riffq" },
                    { "name": "ListNotes", "source": "riffdb/queries/list_notes.riffq" }
                ]
            }
        ],
        "reactive_modules": [
            {
                "name": "NoteActivity",
                "version": 1,
                "source": "riffdb/reactive/note_activity.riffr"
            }
        ],
        "roles": [
            {
                "name": APP_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetNote", "ListNotes"],
                "commands": ["ArchiveNote", "ArchiveNoteSaga", "CreateNote", "UpdateNoteDueDate"],
                "event_streams": ["NoteEvents"],
                "watch_queries": [],
                "agent_subscriptions": []
            },
            {
                "name": READ_ONLY_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetNote", "ListNotes"],
                "commands": [],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": []
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}

fn compile_ts_client(tsc: &Path, input: &Path, out_dir: &Path) -> TestResult<()> {
    fs::create_dir_all(out_dir)?;
    let compiled = Command::new(tsc)
        .arg(input)
        .args([
            "--target",
            "ES2022",
            "--module",
            "NodeNext",
            "--moduleResolution",
            "NodeNext",
            "--strict",
            "--skipLibCheck",
            "--outDir",
        ])
        .arg(out_dir)
        .output()?;
    if !compiled.status.success() {
        return Err(format!(
            "tsc failed:\n{}\n{}",
            String::from_utf8_lossy(&compiled.stdout),
            String::from_utf8_lossy(&compiled.stderr)
        )
        .into());
    }
    Ok(())
}

fn node_native_library() -> TestResult<PathBuf> {
    if let Some(path) = std::env::var_os("RIFFDB_NATIVE_ADDON_PATH") {
        return Ok(PathBuf::from(path));
    }
    let exe = std::env::current_exe()?;
    let profile = exe
        .parent()
        .and_then(Path::parent)
        .ok_or("test binary has no profile directory")?;
    for name in [
        "libriffdb_client_node_native.so",
        "libriffdb_client_node_native.dylib",
    ] {
        let candidate = profile.join(name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    Err(format!(
        "riffdb-client-node-native is not built in {}; build `-p riffdb-client-node-native`",
        profile.display()
    )
    .into())
}

pub(crate) async fn native_node_transport_executes_commands_queries_reactive_and_matches_driverd_errors()
-> TestResult<()> {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .ok_or("test crate has no workspace root")?
        .to_path_buf();
    let ts_runtime = repo_root.join("clients/typescript/runtime/dist/index.js");
    if !ts_runtime.is_file() {
        return Err(format!(
            "missing compiled TypeScript runtime {}",
            ts_runtime.display()
        )
        .into());
    }
    let native_addon = node_native_library()?;
    let tsc = repo_root.join("clients/typescript/runtime/node_modules/.bin/tsc");

    let ws = TestWorkspace::new("native-node-parity")?;
    write_application(&ws, CONTRACT_VERSION)?;
    let mut server = ws.spawn_server(&ServerOptions::default())?;
    ws.bootstrap_operator()?;
    let _deployed_v1 = ws.lock_and_deploy_bound(APP_ROLE, Some("native-primary-agent"))?;
    let app_cred = ws.bind_role_credential(APP_ROLE, "native-app-agent", "app.cred")?;
    let readonly_cred =
        ws.bind_role_credential(READ_ONLY_ROLE, "native-ro-agent", "readonly.cred")?;

    let mut driver_app = ws
        .spawn_driver_host(&app_cred, APP_ROLE, "driver-app.sock")
        .await?;
    let mut driver_ro = ws
        .spawn_driver_host(&readonly_cred, APP_ROLE, "driver-ro.sock")
        .await?;

    let ts_dist_v1 = ws.root().join("ts-dist-v1");
    compile_ts_client(
        &tsc,
        &ws.app_dir.join("generated/typescript/client.ts"),
        &ts_dist_v1,
    )?;

    let script_path = ws.root().join("verify_native_parity.mjs");
    fs::write(&script_path, NODE_PARITY_SCRIPT)?;

    let org_id = uuid_str(9001);
    let note_1 = uuid_str(9002);
    let note_2 = uuid_str(9003);
    let note_3 = uuid_str(9004);
    let note_4 = uuid_str(9005);
    let missing_note = uuid_str(9099);
    let batch_org_id = uuid_str(9050);
    let socket_batch_org_id = uuid_str(9051);
    let saga_id = uuid_str(9060);
    let saga_note_id = uuid_str(9061);

    let endpoint = format!("https://127.0.0.1:{}", ws.grpc_port);
    let mut cmd = Command::new("node");
    cmd.arg(&script_path)
        .env("PARITY_TS_RUNTIME", &ts_runtime)
        .env("PARITY_TS_GENERATED", ts_dist_v1.join("client.js"))
        .env("RIFFDB_NATIVE_ADDON_PATH", &native_addon)
        .env("PARITY_ENDPOINT", &endpoint)
        .env("PARITY_CA_CERT", &ws.ca_cert_path)
        .env("PARITY_APP_CRED", &app_cred)
        .env("PARITY_RO_CRED", &readonly_cred)
        .env("PARITY_DRIVER_APP_SOCKET", &driver_app.socket_path)
        .env("PARITY_DRIVER_RO_SOCKET", &driver_ro.socket_path)
        .env("PARITY_APP_ROLE", APP_ROLE)
        .env("PARITY_RO_ROLE", READ_ONLY_ROLE)
        .env("PARITY_ORG_ID", &org_id)
        .env("PARITY_NOTE_1", &note_1)
        .env("PARITY_NOTE_2", &note_2)
        .env("PARITY_NOTE_3", &note_3)
        .env("PARITY_NOTE_4", &note_4)
        .env("PARITY_MISSING_NOTE", &missing_note)
        .env("PARITY_BATCH_ORG_ID", &batch_org_id)
        .env("PARITY_SOCKET_BATCH_ORG_ID", &socket_batch_org_id)
        .env("PARITY_SAGA_ID", &saga_id)
        .env("PARITY_SAGA_NOTE_ID", &saga_note_id);

    let output = tokio::task::spawn_blocking(move || cmd.output()).await??;
    driver_ro.shutdown().await?;
    driver_app.shutdown().await?;

    if !output.status.success() {
        server.shutdown()?;
        return Err(format!(
            "Node native parity script failed ({}):\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }

    // Evolve contract v1 -> v2 while keeping v1 in the serving window, then
    // prove a v2 generated TypeScript client reads the v1 saga instance by
    // identity with byte-equivalent parity across riffdb-driverd and connectDirect().
    write_application(&ws, 2)?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "lock".into(),
                "riffdb.application.json".into(),
                "--write".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application lock --write v2",
    )?;
    require_cli_success(
        run_cli(
            [
                "application".into(),
                "generate".into(),
                "riffdb.application.json".into(),
                "--locked".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application generate --locked v2",
    )?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--lock".into(),
                "riffdb.application.lock.json".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application deploy v2",
    )?;
    let app_cred_v2 = ws.bind_role_credential(APP_ROLE, "native-app-agent-v2", "app-v2.cred")?;
    let mut driver_app_v2 = ws
        .spawn_driver_host(&app_cred_v2, APP_ROLE, "driver-app-v2.sock")
        .await?;
    let ts_dist_v2 = ws.root().join("ts-dist-v2");
    compile_ts_client(
        &tsc,
        &ws.app_dir.join("generated/typescript/client.ts"),
        &ts_dist_v2,
    )?;

    let saga_script_path = ws.root().join("verify_saga_evolution_parity.mjs");
    fs::write(&saga_script_path, NODE_SAGA_EVOLUTION_SCRIPT)?;
    let mut saga_cmd = Command::new("node");
    saga_cmd
        .arg(&saga_script_path)
        .env("PARITY_TS_RUNTIME", &ts_runtime)
        .env("PARITY_TS_GENERATED_V1", ts_dist_v1.join("client.js"))
        .env("PARITY_TS_GENERATED_V2", ts_dist_v2.join("client.js"))
        .env("RIFFDB_NATIVE_ADDON_PATH", &native_addon)
        .env("PARITY_ENDPOINT", &endpoint)
        .env("PARITY_CA_CERT", &ws.ca_cert_path)
        .env("PARITY_APP_CRED_V2", &app_cred_v2)
        .env("PARITY_DRIVER_V2_SOCKET", &driver_app_v2.socket_path)
        .env("PARITY_APP_ROLE", APP_ROLE)
        .env("PARITY_SAGA_ID", &saga_id);
    let saga_output = tokio::task::spawn_blocking(move || saga_cmd.output()).await??;
    driver_app_v2.shutdown().await?;
    server.shutdown()?;

    if !saga_output.status.success() {
        return Err(format!(
            "Node saga evolution parity script failed ({}):\nstdout:\n{}\nstderr:\n{}",
            saga_output.status,
            String::from_utf8_lossy(&saga_output.stdout),
            String::from_utf8_lossy(&saga_output.stderr)
        )
        .into());
    }
    Ok(())
}

const NODE_PARITY_SCRIPT: &str = r#"
import assert from "node:assert/strict";
import http2 from "node:http2";
import { inspect } from "node:util";
import { pathToFileURL } from "node:url";

const runtime = await import(pathToFileURL(process.env.PARITY_TS_RUNTIME).href);
const generated = await import(pathToFileURL(process.env.PARITY_TS_GENERATED).href);

const {
  BearerCredential,
  DriverApplicationError,
  DriverApplicationTransport,
  patchFromNullableInput,
} = runtime;
const { GuaranteeSuiteClient: NativeParityClient, GuaranteeSuiteReactiveClient: NoteActivityClient } = generated;

const endpoint = process.env.PARITY_ENDPOINT;
const caCert = process.env.PARITY_CA_CERT;
const appCredPath = process.env.PARITY_APP_CRED;
const roCredPath = process.env.PARITY_RO_CRED;
const driverAppSocket = process.env.PARITY_DRIVER_APP_SOCKET;
const driverRoSocket = process.env.PARITY_DRIVER_RO_SOCKET;
const appRole = process.env.PARITY_APP_ROLE;
const orgId = process.env.PARITY_ORG_ID;
const note1 = process.env.PARITY_NOTE_1;
const note2 = process.env.PARITY_NOTE_2;
const note3 = process.env.PARITY_NOTE_3;
const note4 = process.env.PARITY_NOTE_4;
const missingNote = process.env.PARITY_MISSING_NOTE;
const batchOrgId = process.env.PARITY_BATCH_ORG_ID;
const socketBatchOrgId = process.env.PARITY_SOCKET_BATCH_ORG_ID;
const sagaId = process.env.PARITY_SAGA_ID;
const sagaNoteId = process.env.PARITY_SAGA_NOTE_ID;

const failures = [];
async function check(name, fn) {
  try {
    await fn();
  } catch (err) {
    failures.push(`[${name}] ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  }
}

// 1. Credential redaction and non-serializability.
const cred = BearerCredential.fromProtectedFile(appCredPath);
assert.equal(cred.toString(), "BearerCredential([REDACTED])");
assert.equal(JSON.stringify(cred), '"BearerCredential([REDACTED])"');
assert.equal(inspect(cred), "BearerCredential([REDACTED])");
assert.deepEqual(Object.keys(cred), []);
assert.deepEqual(Object.getOwnPropertyNames(cred), []);
const cloned = structuredClone(cred);
assert.deepEqual(cloned, {});
assert.equal(cloned instanceof BearerCredential, false);

// 2. Direct in-process N-API transport via connectFromEnv (RIFFDB_ENDPOINT, NO RIFFDB_DRIVER_SOCKET).
const directTransport = await DriverApplicationTransport.connectFromEnv({
  env: {
    RIFFDB_ENDPOINT: endpoint,
    RIFFDB_CREDENTIAL_FILE: appCredPath,
    RIFFDB_TLS_TRUST_ROOT: caCert,
    RIFFDB_TLS_SERVER_NAME: "127.0.0.1",
    RIFFDB_DATABASE: "default",
  },
});
assert.equal(directTransport instanceof DriverApplicationTransport, true);

// 3. Unix-socket riffdb-driverd transport side-by-side for byte-equivalent parity.
const socketTransport = await DriverApplicationTransport.connectFromEnv({
  env: {
    RIFFDB_DRIVER_SOCKET: driverAppSocket,
    RIFFDB_ROLE: appRole,
  },
});

const directClient = new NativeParityClient(directTransport);
const socketClient = new NativeParityClient(socketTransport);

// 4. Compiled command + patch<date> + causal readAfterCommit over direct TLS N-API.
const created = await directClient.createNote({
  idempotency_key: "native-create-1",
  org_id: orgId,
  note_id: note1,
  title: "Alpha Note",
});
assert.equal(created.outcome.outcome, "Created");
assert.equal(created.outcome.title, "Alpha Note");
assert.ok(created.commitSequence !== undefined && created.commitSequence > 0n);

// Start a v1 saga instance so the v2 evolution step can inspect it by identity.
const sagaNote = await directClient.createNote({
  idempotency_key: "native-saga-note-1",
  org_id: orgId,
  note_id: sagaNoteId,
  title: "Saga Target Note",
});
assert.equal(sagaNote.outcome.outcome, "Created");
const startedSaga = await directClient.startArchiveNoteSaga(
  {
    idempotency_key: "native-saga-start-1",
    saga_id: sagaId,
    org_id: orgId,
    note_id: sagaNoteId,
  },
  5_000n,
);
assert.equal(startedSaga.instance.sagaId, sagaId);
assert.equal(startedSaga.instance.contractVersion, 1);

const setDue = await directClient.updateNoteDueDate({
  idempotency_key: "native-patch-set",
  org_id: orgId,
  note_id: note1,
  due_date: patchFromNullableInput(20909),
});
assert.equal(setDue.outcome.outcome, "Updated");
assert.equal(setDue.outcome.due_date, 20909);

const keptDue = await directClient.updateNoteDueDate({
  idempotency_key: "native-patch-keep",
  org_id: orgId,
  note_id: note1,
  due_date: patchFromNullableInput(undefined),
});
assert.equal(keptDue.outcome.outcome, "Updated");
assert.equal(keptDue.outcome.due_date, 20909);

const clearedDue = await directClient.updateNoteDueDate({
  idempotency_key: "native-patch-clear",
  org_id: orgId,
  note_id: note1,
  due_date: patchFromNullableInput(null),
});
assert.equal(clearedDue.outcome.outcome, "Updated");
assert.equal(clearedDue.outcome.due_date, null);

// Causal readAfterCommit on BOTH direct N-API and riffdb-driverd returns identical JSON.
const directGet = await directClient.getNote(
  { org_id: orgId, note_id: note1 },
  { readAfterCommit: clearedDue.commitSequence },
);
const socketGet = await socketClient.getNote(
  { org_id: orgId, note_id: note1 },
  { readAfterCommit: clearedDue.commitSequence },
);
assert.equal(JSON.stringify(directGet.value), JSON.stringify(socketGet.value));
assert.equal(directGet.value.outcome, "Found");
assert.equal(directGet.value.note.due_date, null);

// 5. Command batch over direct TLS N-API.
const batchResult = await directClient.createNoteBatch(
  [
    { idempotency_key: "native-batch-2", org_id: orgId, note_id: note2, title: "Beta Note" },
    { idempotency_key: "native-batch-3", org_id: orgId, note_id: note3, title: "Gamma Note" },
    { idempotency_key: "native-batch-4", org_id: orgId, note_id: note4, title: "Delta Note" },
  ],
  { concurrency: 2 },
);
assert.equal(batchResult.checkpoint, 3);
assert.equal(batchResult.items.length, 3);
for (const item of batchResult.items) {
  assert.equal(item.result?.outcome.outcome, "Created");
}

// List query parity between direct N-API and riffdb-driverd.
const lastBatchCommit = batchResult.items[2].result.commitSequence;
const directList = await directClient.listNotes({ org_id: orgId }, { readAfterCommit: lastBatchCommit });
const socketList = await socketClient.listNotes({ org_id: orgId }, { readAfterCommit: lastBatchCommit });
assert.equal(JSON.stringify(directList.value), JSON.stringify(socketList.value));
assert.equal(directList.value.notes.length, 5);

// 6. Reactive event stream consume + ack over direct TLS N-API.
const directReactive = new NoteActivityClient(directTransport);
const streamAbort = new AbortController();
const seenEventIds = [];
for await (const batch of directReactive.noteEvents(
  { org_id: orgId },
  "native-parity-consumer",
  { batchLimit: 10, maximumWaitMs: 2_000, signal: streamAbort.signal },
)) {
  if (batch.events.length > 0) {
    for (const delivery of batch.events) {
      seenEventIds.push(delivery.eventId);
    }
    const acks = await directReactive.ackNoteEventsBatch(
      { org_id: orgId },
      "native-parity-consumer",
      batch.events,
    );
    assert.equal(acks.length, batch.events.length);
    for (const ack of acks) {
      assert.equal(ack.result, "applied");
    }
  }
  if (seenEventIds.length >= 5) {
    streamAbort.abort();
    break;
  }
}
assert.ok(seenEventIds.length >= 5, `expected at least 5 reactive events, saw ${seenEventIds.length}`);

// 7. AbortSignal pre-aborted cancellation fails cleanly.
const aborted = new AbortController();
aborted.abort();
await assert.rejects(
  directClient.getNote({ org_id: orgId, note_id: note1 }, { signal: aborted.signal }),
  /cancelled/,
);

// 8. Exact error parity between direct N-API and riffdb-driverd:
function errorShape(err) {
  assert.ok(err instanceof DriverApplicationError, `expected DriverApplicationError, got ${err}`);
  return {
    code: err.details.code,
    category: err.details.category,
    recoveryAction: err.details.recoveryAction,
    outcomeUncertain: err.details.outcomeUncertain,
    authorizationDiagnostic: err.details.authorizationDiagnostic ?? null,
    idempotencyDiagnostic: err.details.idempotencyDiagnostic ?? null,
    message: err.details.message,
  };
}

let directIdempErr;
try {
  await directClient.createNote({
    idempotency_key: "native-create-1",
    org_id: orgId,
    note_id: note1,
    title: "DIFFERENT TITLE",
  });
} catch (err) {
  directIdempErr = err;
}
let socketIdempErr;
try {
  await socketClient.createNote({
    idempotency_key: "native-create-1",
    org_id: orgId,
    note_id: note1,
    title: "DIFFERENT TITLE",
  });
} catch (err) {
  socketIdempErr = err;
}
assert.deepEqual(errorShape(directIdempErr), errorShape(socketIdempErr));
assert.equal(errorShape(directIdempErr).code, "RDB-COMMAND-0101");

const directRoTransport = await DriverApplicationTransport.connectDirect({
  endpoint,
  credential: BearerCredential.fromProtectedFile(roCredPath),
  tlsTrustRoot: caCert,
  tlsServerName: "127.0.0.1",
  database: "default",
});
const socketRoTransport = await DriverApplicationTransport.connect({
  socketPath: driverRoSocket,
  identity: { role: appRole },
});
const directRoClient = new NativeParityClient(directRoTransport);
const socketRoClient = new NativeParityClient(socketRoTransport);

let directAuthErr;
try {
  await directRoClient.createNote({
    idempotency_key: "native-ro-denied",
    org_id: orgId,
    note_id: missingNote,
    title: "Unauthorized",
  });
} catch (err) {
  directAuthErr = err;
}
let socketAuthErr;
try {
  await socketRoClient.createNote({
    idempotency_key: "native-ro-denied",
    org_id: orgId,
    note_id: missingNote,
    title: "Unauthorized",
  });
} catch (err) {
  socketAuthErr = err;
}
assert.deepEqual(errorShape(directAuthErr), errorShape(socketAuthErr));
assert.equal(errorShape(directAuthErr).code, "RDB-AUTH-0214");

const directMissing = await directClient.updateNoteDueDate({
  idempotency_key: "native-missing-1",
  org_id: orgId,
  note_id: missingNote,
  due_date: patchFromNullableInput(null),
});
const socketMissing = await socketClient.updateNoteDueDate({
  idempotency_key: "native-missing-2",
  org_id: orgId,
  note_id: missingNote,
  due_date: patchFromNullableInput(null),
});
assert.equal(JSON.stringify(directMissing.outcome), JSON.stringify(socketMissing.outcome));
assert.equal(directMissing.outcome.outcome, "NoteMissing");

// =========================================================================
// REGRESSION CHECKS (Issues #1, #2, #4, #5)
// =========================================================================

// Issue #5: Public invoke() and batch() on a connectDirect() transport must not
// throw JS private-field TypeErrors; they must fail with intentional typed DriverApplicationError.
await check("issue-5-public-invoke-batch", async () => {
  await assert.rejects(
    directTransport.invoke({ name: "GetNote", inputSchemaHash: "0".repeat(64) }, {}),
    (err) => err instanceof DriverApplicationError && err.details.code === "RDB-DRIVER-0003",
  );
  await assert.rejects(
    directTransport.batch({ name: "CreateNote", inputSchemaHash: "0".repeat(64) }, [{}], 1, 0),
    (err) => err instanceof DriverApplicationError && err.details.code === "RDB-DRIVER-0003",
  );
});

// Issue #2: Direct connections must verify identity against authoritative server state
// and reject mismatches / unverifiable assertions with RDB-DRIVER-0002 before executing operations.
await check("issue-2-identity-verification", async () => {
  assert.equal(directTransport.identity.contractLineage, socketTransport.identity.contractLineage);
  assert.equal(directTransport.identity.contractVersion, socketTransport.identity.contractVersion);
  assert.equal(directTransport.identity.contractBundleHash, socketTransport.identity.contractBundleHash);
  assert.equal(directTransport.identity.database, socketTransport.identity.database);
  assert.equal(directTransport.identity.remoteIdentityHash, socketTransport.identity.remoteIdentityHash);

  const badCases = [
    {
      label: "wrong-lineage",
      identity: { contractLineage: "WrongLineage" },
    },
    {
      label: "wrong-version-999",
      identity: { contractVersion: 999n },
    },
    {
      label: "wrong-bundle-hash",
      identity: { contractBundleHash: "f".repeat(64) },
    },
    {
      label: "wrong-remote-hash",
      identity: { remoteIdentityHash: "e".repeat(64) },
    },
    {
      label: "unverified-role",
      role: "WrongRole",
      identity: { role: "WrongRole" },
    },
    {
      label: "unverified-manifest-hash",
      identity: { applicationManifestHash: "a".repeat(64) },
    },
  ];
  for (const bad of badCases) {
    let rejected = false;
    try {
      const t = await DriverApplicationTransport.connectDirect({
        endpoint,
        credential: BearerCredential.fromProtectedFile(appCredPath),
        tlsTrustRoot: caCert,
        tlsServerName: "127.0.0.1",
        database: "default",
        ...(bad.role === undefined ? {} : { role: bad.role }),
        identity: bad.identity,
      });
      await t.shutdown();
    } catch (err) {
      assert.ok(
        err instanceof DriverApplicationError && err.details.code === "RDB-DRIVER-0002",
        `${bad.label}: expected DriverApplicationError(RDB-DRIVER-0002), got ${err}`,
      );
      rejected = true;
    }
    assert.equal(rejected, true, `${bad.label}: connectDirect must reject identity mismatch`);
  }

  // Exact matching server-verifiable identity constraints must succeed.
  const exactDirect = await DriverApplicationTransport.connectDirect({
    endpoint,
    credential: BearerCredential.fromProtectedFile(appCredPath),
    tlsTrustRoot: caCert,
    tlsServerName: "127.0.0.1",
    database: "default",
    identity: {
      contractLineage: socketTransport.identity.contractLineage,
      contractVersion: socketTransport.identity.contractVersion,
      contractBundleHash: socketTransport.identity.contractBundleHash,
      database: socketTransport.identity.database,
      remoteIdentityHash: socketTransport.identity.remoteIdentityHash,
    },
  });
  await exactDirect.shutdown();
});

// Issue #1: Native TypeScript batches must stop admitting queued commands upon shutdown()
// (and preserve RDB-UNCERTAIN-0101 uncertainty for already-dispatched writes).
await check("issue-1-batch-shutdown-cancellation", async () => {
  const batchTransport = await DriverApplicationTransport.connectDirect({
    endpoint,
    credential: BearerCredential.fromProtectedFile(appCredPath),
    tlsTrustRoot: caCert,
    tlsServerName: "127.0.0.1",
    database: "default",
  });
  const batchClient = new NativeParityClient(batchTransport);
  const items = Array.from({ length: 24 }, (_, idx) => ({
    idempotency_key: `batch-cancel-${idx}`,
    org_id: batchOrgId,
    note_id: `00000000-0000-7000-8000-${String(idx + 1).padStart(12, "0")}`,
    title: `Batch Item ${String(idx).padStart(2, "0")}`,
  }));
  const batchPromise = batchClient.createNoteBatch(items, { concurrency: 1 });
  batchPromise.catch(() => {});

  // Wait until at least 1 record is durably committed before shutting down.
  let seenAtShutdown = 0;
  for (let probe = 0; probe < 200; probe += 1) {
    const res = await directClient.listNotes({ org_id: batchOrgId }, { consistency: "admissionHead" });
    seenAtShutdown = res.value.notes.length;
    if (seenAtShutdown >= 1) break;
    await new Promise((r) => setTimeout(r, 10));
  }
  assert.ok(seenAtShutdown >= 1, "expected at least 1 batch record committed before shutdown");
  await batchTransport.shutdown();

  let batchErr;
  try {
    await batchPromise;
  } catch (err) {
    batchErr = err;
  }
  assert.ok(
    batchErr instanceof DriverApplicationError && batchErr.details.code === "RDB-UNCERTAIN-0101",
    `expected RDB-UNCERTAIN-0101 after shutdown during batch, got ${batchErr}`,
  );

  // Wait to observe any leaked detached child tasks continuing to write after shutdown.
  await new Promise((r) => setTimeout(r, 400));
  const afterRes = await directClient.listNotes({ org_id: batchOrgId }, { consistency: "admissionHead" });
  assert.ok(
    afterRes.value.notes.length < 24 && afterRes.value.notes.length <= seenAtShutdown + 2,
    `batch continued writing after shutdown: saw ${seenAtShutdown} at shutdown, ${afterRes.value.notes.length}/24 after shutdown`,
  );
});

// Socket batch shutdown cancellation: Unix-socket riffdb-driverd batches must also stop
// admitting queued commands on shutdown() instead of draining all 24 items in the background.
await check("socket-batch-shutdown-cancellation", async () => {
  const socketBatchTransport = await DriverApplicationTransport.connect({
    socketPath: driverAppSocket,
    identity: { role: appRole },
  });
  const socketBatchClient = new NativeParityClient(socketBatchTransport);
  const items = Array.from({ length: 24 }, (_, idx) => ({
    idempotency_key: `socket-batch-cancel-${idx}`,
    org_id: socketBatchOrgId,
    note_id: `00000000-0000-7000-8001-${String(idx + 1).padStart(12, "0")}`,
    title: `Socket Batch Item ${String(idx).padStart(2, "0")}`,
  }));
  const batchPromise = socketBatchClient.createNoteBatch(items, { concurrency: 1 });
  batchPromise.catch(() => {});

  let seenAtShutdown = 0;
  for (let probe = 0; probe < 200; probe += 1) {
    const res = await directClient.listNotes({ org_id: socketBatchOrgId }, { consistency: "admissionHead" });
    seenAtShutdown = res.value.notes.length;
    if (seenAtShutdown >= 1) break;
    await new Promise((r) => setTimeout(r, 10));
  }
  assert.ok(seenAtShutdown >= 1, "expected at least 1 socket batch record committed before shutdown");
  await socketBatchTransport.shutdown();

  let batchErr;
  try {
    await batchPromise;
  } catch (err) {
    batchErr = err;
  }
  assert.ok(
    batchErr instanceof DriverApplicationError && batchErr.details.code === "RDB-UNCERTAIN-0101",
    `expected RDB-UNCERTAIN-0101 after shutdown during socket batch, got ${batchErr}`,
  );

  await new Promise((r) => setTimeout(r, 400));
  const afterRes = await directClient.listNotes({ org_id: socketBatchOrgId }, { consistency: "admissionHead" });
  assert.ok(
    afterRes.value.notes.length < 24 && afterRes.value.notes.length <= seenAtShutdown + 2,
    `socket batch continued writing after shutdown: saw ${seenAtShutdown} at shutdown, ${afterRes.value.notes.length}/24 after shutdown`,
  );
});

// Socket immediate shutdown registration race: submitting a batch and calling shutdown()
// immediately (before the first item commits) must not race ahead of host cancellation
// registration and commit all 12 items.
await check("socket-batch-immediate-shutdown-race", async () => {
  const sessionCount = 20;
  const itemsPerBatch = 12;
  const sessionOrgs = [];
  for (let s = 0; s < sessionCount; s += 1) {
    const sessOrgId = `00000000-0000-7000-8100-${String(s + 1).padStart(12, "0")}`;
    sessionOrgs.push(sessOrgId);
    const t = await DriverApplicationTransport.connect({
      socketPath: driverAppSocket,
      identity: { role: appRole },
    });
    const c = new NativeParityClient(t);
    const items = Array.from({ length: itemsPerBatch }, (_, idx) => ({
      idempotency_key: `imm-shutdown-${s}-${idx}`,
      org_id: sessOrgId,
      note_id: `00000000-0000-7000-8101-${String(s * 100 + idx + 1).padStart(12, "0")}`,
      title: `Immediate Shutdown ${s}-${idx}`,
    }));
    const pending = c.createNoteBatch(items, { concurrency: 1 });
    pending.catch(() => {});
    await t.shutdown();
  }
  await new Promise((r) => setTimeout(r, 350));
  let batchesWithExcessWrites = 0;
  let maxCommitted = 0;
  for (const sessOrgId of sessionOrgs) {
    const res = await directClient.listNotes({ org_id: sessOrgId }, { consistency: "admissionHead" });
    const count = res.value.notes.length;
    if (count > maxCommitted) maxCommitted = count;
    if (count > 1) batchesWithExcessWrites += 1;
  }
  assert.equal(
    batchesWithExcessWrites,
    0,
    `immediate shutdown lost cancellation registration: ${batchesWithExcessWrites}/${sessionCount} batches committed >1 item (max ${maxCommitted}/${itemsPerBatch})`,
  );
});

// Socket immediate AbortSignal on lower-level transport.batch() must cancel synchronously
// before host admits queued items (not commit all 12 items).
await check("socket-batch-immediate-abort-signal-race", async () => {
  const sampleReq = generated.createNote({
    idempotency_key: "sample",
    org_id: orgId,
    note_id: note1,
    title: "Sample",
  });
  const op = sampleReq.driverOperation;
  const iterations = 8;
  const itemsPerBatch = 12;
  const batchOrgs = [];
  for (let s = 0; s < iterations; s += 1) {
    const abortOrgId = `00000000-0000-7000-8200-${String(s + 1).padStart(12, "0")}`;
    batchOrgs.push(abortOrgId);
    const wireItems = Array.from({ length: itemsPerBatch }, (_, idx) => ({
      idempotency_key: { type: "string", value: `imm-abort-${s}-${idx}` },
      org_id: { type: "uuid", value: abortOrgId },
      note_id: { type: "uuid", value: `00000000-0000-7000-8201-${String(s * 100 + idx + 1).padStart(12, "0")}` },
      title: { type: "string", value: `Immediate Abort ${s}-${idx}` },
    }));
    const ac = new AbortController();
    const pending = socketTransport.batch(op, wireItems, 1, 0, { signal: ac.signal });
    ac.abort();
    await pending.catch(() => {});
  }
  await new Promise((r) => setTimeout(r, 300));
  let batchesWithExcessWrites = 0;
  let maxCommitted = 0;
  for (const abortOrgId of batchOrgs) {
    const res = await directClient.listNotes({ org_id: abortOrgId }, { consistency: "admissionHead" });
    const count = res.value.notes.length;
    if (count > maxCommitted) maxCommitted = count;
    if (count > 1) batchesWithExcessWrites += 1;
  }
  assert.equal(
    batchesWithExcessWrites,
    0,
    `immediate AbortSignal on socketTransport.batch() lost cancellation registration: ${batchesWithExcessWrites}/${iterations} batches committed >1 item (max ${maxCommitted}/${itemsPerBatch})`,
  );
});

// Issue #4: Native cancellation must register before dispatch (0/60 immediately aborted
// commands reach HTTP/2 peer) and cancel in-flight unresponsive requests promptly.
await check("issue-4-cancellation-registration-race", async () => {
  function encodeVarint(n) {
    const out = [];
    let v = n;
    while (v >= 0x80) {
      out.push((v & 0x7f) | 0x80);
      v >>= 7;
    }
    out.push(v);
    return Buffer.from(out);
  }
  function encodeLenField(fieldNum, buf) {
    return Buffer.concat([encodeVarint((fieldNum << 3) | 2), encodeVarint(buf.length), buf]);
  }
  function encodeVarintField(fieldNum, val) {
    return Buffer.concat([encodeVarint((fieldNum << 3) | 0), encodeVarint(val)]);
  }
  const descriptor = Buffer.concat([
    encodeLenField(1, Buffer.from("CancelRace", "utf8")),
    encodeVarintField(2, 1),
    encodeLenField(3, Buffer.alloc(32, 0x11)),
    encodeLenField(4, Buffer.alloc(32, 0x22)),
    encodeLenField(5, Buffer.alloc(32, 0x33)),
  ]);
  const activeContractBody = Buffer.concat([
    encodeLenField(2, descriptor),
    encodeLenField(3, Buffer.from("default", "utf8")),
  ]);
  const grpcFrame = Buffer.alloc(5 + activeContractBody.length);
  grpcFrame[0] = 0;
  grpcFrame.writeUInt32BE(activeContractBody.length, 1);
  activeContractBody.copy(grpcFrame, 5);

  let executeHits = 0;
  let onExecuteObserved = null;
  const openStreams = new Set();
  const h2Server = http2.createServer();
  h2Server.on("stream", (stream, headers) => {
    const path = headers[":path"];
    if (path === "/riffdb.v1.ContractService/GetActiveContract") {
      stream.respond({ ":status": 200, "content-type": "application/grpc" }, { waitForTrailers: true });
      stream.on("wantTrailers", () => {
        stream.sendTrailers({ "grpc-status": "0" });
      });
      stream.end(grpcFrame);
      return;
    }
    if (path === "/riffdb.v1.CommandService/Execute") {
      executeHits += 1;
      openStreams.add(stream);
      stream.on("close", () => openStreams.delete(stream));
      if (onExecuteObserved !== null) {
        const cb = onExecuteObserved;
        onExecuteObserved = null;
        cb();
      }
      // Deliberately unresponsive peer: keep stream open until cancelled/closed.
      return;
    }
    stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": "12" });
    stream.end();
  });
  await new Promise((resolve) => h2Server.listen(0, "127.0.0.1", resolve));
  const { port } = h2Server.address();
  const mockTransport = await DriverApplicationTransport.connectDirect({
    endpoint: `http://127.0.0.1:${port}`,
    database: "default",
  });

  const dummyRequest = {
    driverOperation: { name: "CreateNote", inputSchemaHash: "1".repeat(64) },
    contractLineage: "CancelRace",
    contractVersion: 1,
    commandName: "CreateNote",
    planHash: "2".repeat(64),
    input: { idempotency_key: "race-k", org_id: orgId, note_id: note1, title: "Race" },
    idempotencyKey: "race-k",
    inputSchema: {
      kind: "record",
      fields: [
        { name: "idempotency_key", schema: { kind: "string" } },
        { name: "org_id", schema: { kind: "uuid" } },
        { name: "note_id", schema: { kind: "uuid" } },
        { name: "title", schema: { kind: "string" } },
      ],
    },
    outcomeSchemas: { Created: { kind: "record", fields: [] } },
    decodeError: (e) => new Error(String(e)),
  };

  try {
    // 4a. 60 immediately-aborted commands must NEVER reach the peer (0 of 60).
    for (let i = 0; i < 60; i += 1) {
      const ac = new AbortController();
      const promise = mockTransport.executeCommand(dummyRequest, 1, {
        signal: ac.signal,
        deadlineMillis: 150,
      });
      ac.abort();
      await assert.rejects(promise);
    }
    await new Promise((r) => setTimeout(r, 100));
    assert.equal(executeHits, 0, `immediately aborted commands leaked to HTTP/2 peer: ${executeHits}/60 reached peer`);

    // 4b. In-flight command against unresponsive peer must cancel promptly (< 2s, not 30s deadline).
    const inflightAc = new AbortController();
    const observed = new Promise((resolve) => {
      onExecuteObserved = resolve;
    });
    const startedAt = Date.now();
    const inflightPromise = mockTransport.executeCommand(dummyRequest, 1, {
      signal: inflightAc.signal,
      deadlineMillis: 30_000,
    });
    await observed;
    inflightAc.abort();
    await assert.rejects(
      inflightPromise,
      (err) => err instanceof DriverApplicationError && err.details.code === "RDB-UNCERTAIN-0101",
    );
    const elapsedMs = Date.now() - startedAt;
    assert.ok(elapsedMs < 3_000, `in-flight abort took ${elapsedMs}ms (expected < 3000ms)`);

    // 4c. One-microtask-later abort must not lose cancellation and wait for the 150ms deadline.
    await check("native-microtask-cancellation-race", async () => {
      const microtaskStart = Date.now();
      for (let i = 0; i < 15; i += 1) {
        const ac = new AbortController();
        const promise = mockTransport.executeCommand(dummyRequest, 1, {
          signal: ac.signal,
          deadlineMillis: 150,
        });
        await Promise.resolve();
        ac.abort();
        await assert.rejects(promise);
      }
      const microtaskElapsedMs = Date.now() - microtaskStart;
      assert.ok(
        microtaskElapsedMs < 800,
        `one-microtask-later aborts lost cancellation and waited for deadlines (${microtaskElapsedMs}ms across 15 iterations)`,
      );
    });

    // 4d. Native capacity exhaustion (257th concurrent reservation) must return typed RDB-CAPACITY-0101.
    await check("native-capacity-exhaustion-typed-error", async () => {
      const capacityControllers = [];
      const capacityPromises = [];
      for (let i = 0; i < 256; i += 1) {
        const ac = new AbortController();
        capacityControllers.push(ac);
        const p = mockTransport.executeCommand(dummyRequest, 1, {
          signal: ac.signal,
          deadlineMillis: 30_000,
        });
        p.catch(() => {});
        capacityPromises.push(p);
      }
      let capacityErr;
      try {
        await mockTransport.executeCommand(dummyRequest, 1, { deadlineMillis: 30_000 });
      } catch (err) {
        capacityErr = err;
      } finally {
        for (const ac of capacityControllers) ac.abort();
        await Promise.allSettled(capacityPromises);
      }
      assert.ok(
        capacityErr instanceof DriverApplicationError
          && capacityErr.details.code === "RDB-CAPACITY-0101"
          && capacityErr.details.category === "capacity"
          && capacityErr.details.outcomeUncertain === false,
        `expected typed DriverApplicationError(RDB-CAPACITY-0101) at 257th reservation, got ${capacityErr}`,
      );
    });
  } finally {
    await mockTransport.shutdown();
    for (const s of openStreams) s.close();
    await new Promise((resolve) => h2Server.close(resolve));
  }
});

await Promise.all([
  directTransport.shutdown(),
  socketTransport.shutdown(),
  directRoTransport.shutdown(),
  socketRoTransport.shutdown(),
]);

if (failures.length > 0) {
  console.error("REGRESSION CHECK FAILURES:\n" + failures.join("\n\n"));
  process.exit(1);
}
console.log("native-node-parity: ok");
"#;

const NODE_SAGA_EVOLUTION_SCRIPT: &str = r#"
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const runtime = await import(pathToFileURL(process.env.PARITY_TS_RUNTIME).href);
const generatedV1 = await import(pathToFileURL(process.env.PARITY_TS_GENERATED_V1).href);
const generatedV2 = await import(pathToFileURL(process.env.PARITY_TS_GENERATED_V2).href);

const { BearerCredential, DriverApplicationTransport } = runtime;
const { GuaranteeSuiteClient: ClientV2 } = generatedV2;

assert.equal(generatedV1.CONTRACT_VERSION, 1);
assert.equal(generatedV2.CONTRACT_VERSION, 2);

const endpoint = process.env.PARITY_ENDPOINT;
const caCert = process.env.PARITY_CA_CERT;
const appCredV2Path = process.env.PARITY_APP_CRED_V2;
const driverV2Socket = process.env.PARITY_DRIVER_V2_SOCKET;
const appRole = process.env.PARITY_APP_ROLE;
const sagaId = process.env.PARITY_SAGA_ID;

const directV2 = await DriverApplicationTransport.connectDirect({
  endpoint,
  credential: BearerCredential.fromProtectedFile(appCredV2Path),
  tlsTrustRoot: caCert,
  tlsServerName: "127.0.0.1",
  database: "default",
});
const socketV2 = await DriverApplicationTransport.connect({
  socketPath: driverV2Socket,
  identity: { role: appRole },
});

const directClientV2 = new ClientV2(directV2);
const socketClientV2 = new ClientV2(socketV2);

const socketView = await socketClientV2.getArchiveNoteSaga(sagaId);
assert.ok(socketView !== null, "socket v2 client must find v1 saga instance");
assert.equal(socketView.contractVersion, 1);
assert.equal(socketView.planHash, generatedV1.ARCHIVE_NOTE_SAGA_SAGA_PLAN_HASH);

const directView = await directClientV2.getArchiveNoteSaga(sagaId);
assert.ok(directView !== null, "direct v2 client must find v1 saga instance by identity");
assert.equal(directView.contractVersion, 1);
assert.equal(directView.planHash, generatedV1.ARCHIVE_NOTE_SAGA_SAGA_PLAN_HASH);
assert.deepEqual(directView, socketView);

const directAwaited = await directClientV2.awaitArchiveNoteSaga(sagaId, 100n);
const socketAwaited = await socketClientV2.awaitArchiveNoteSaga(sagaId, 100n);
assert.deepEqual(directAwaited, socketAwaited);

await Promise.all([directV2.shutdown(), socketV2.shutdown()]);
console.log("native-node-saga-evolution-parity: ok");
"#;
