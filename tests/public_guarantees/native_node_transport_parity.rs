// req: DRV-005, DRV-008, DRV-012
//! `ADR-0454` `OBL-0454-1`: Through a real verified-TLS `riffdbd` under
//! production-default `Group`/`Standard` durability, the in-process Rust N-API
//! TypeScript transport executes compiled commands, named queries, batches,
//! causal read-after-commit, abort cancellation, and reactive event streams
//! with byte-equivalent value and error semantics to `riffdb-driverd` while
//! keeping credentials redacted and non-serializable.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, ServerOptions, TestResult, TestWorkspace, uuid_str,
};

const APP_ROLE: &str = "NativeParityAppRole";
const READ_ONLY_ROLE: &str = "NativeParityReadOnlyRole";

fn contract_source() -> String {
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

fn write_application(ws: &TestWorkspace) -> TestResult<()> {
    fs::create_dir_all(ws.app_dir.join("riffdb/queries"))?;
    fs::create_dir_all(ws.app_dir.join("riffdb/reactive"))?;
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_source())?;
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
            "version": CONTRACT_VERSION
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
                "version": 1,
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
                "commands": ["CreateNote", "UpdateNoteDueDate"],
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

    let ws = TestWorkspace::new("native-node-parity")?;
    write_application(&ws)?;
    let mut server = ws.spawn_server(&ServerOptions::default())?;
    ws.bootstrap_operator()?;
    let _deployed = ws.lock_and_deploy_written(APP_ROLE)?;
    let app_cred = ws.bind_role_credential(APP_ROLE, "native-app-agent", "app.cred")?;
    let readonly_cred =
        ws.bind_role_credential(READ_ONLY_ROLE, "native-ro-agent", "readonly.cred")?;

    let mut driver_app = ws
        .spawn_driver_host(&app_cred, APP_ROLE, "driver-app.sock")
        .await?;
    let mut driver_ro = ws
        .spawn_driver_host(&readonly_cred, APP_ROLE, "driver-ro.sock")
        .await?;

    // Compile the generated TypeScript client against @riffdb/application.
    let tsc = repo_root.join("clients/typescript/runtime/node_modules/.bin/tsc");
    let ts_dist = ws.root().join("ts-dist");
    fs::create_dir_all(&ts_dist)?;
    let compiled = Command::new(&tsc)
        .arg(ws.app_dir.join("generated/typescript/client.ts"))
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
        .arg(&ts_dist)
        .output()?;
    if !compiled.status.success() {
        return Err(format!(
            "tsc failed:\n{}\n{}",
            String::from_utf8_lossy(&compiled.stdout),
            String::from_utf8_lossy(&compiled.stderr)
        )
        .into());
    }

    let script_path = ws.root().join("verify_native_parity.mjs");
    fs::write(&script_path, NODE_PARITY_SCRIPT)?;

    let org_id = uuid_str(9001);
    let note_1 = uuid_str(9002);
    let note_2 = uuid_str(9003);
    let note_3 = uuid_str(9004);
    let note_4 = uuid_str(9005);
    let missing_note = uuid_str(9099);

    let endpoint = format!("https://127.0.0.1:{}", ws.grpc_port);
    let mut cmd = Command::new("node");
    cmd.arg(&script_path)
        .env("PARITY_TS_RUNTIME", &ts_runtime)
        .env("PARITY_TS_GENERATED", ts_dist.join("client.js"))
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
        .env("PARITY_MISSING_NOTE", &missing_note);

    let output = tokio::task::spawn_blocking(move || cmd.output()).await??;
    driver_ro.shutdown().await?;
    driver_app.shutdown().await?;
    server.shutdown()?;

    if !output.status.success() {
        return Err(format!(
            "Node native parity script failed ({}):\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(())
}

const NODE_PARITY_SCRIPT: &str = r#"
import assert from "node:assert/strict";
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
const roRole = process.env.PARITY_RO_ROLE;
const orgId = process.env.PARITY_ORG_ID;
const note1 = process.env.PARITY_NOTE_1;
const note2 = process.env.PARITY_NOTE_2;
const note3 = process.env.PARITY_NOTE_3;
const note4 = process.env.PARITY_NOTE_4;
const missingNote = process.env.PARITY_MISSING_NOTE;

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
    RIFFDB_ROLE: appRole,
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
assert.equal(directList.value.notes.length, 4);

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
  if (seenEventIds.length >= 4) {
    streamAbort.abort();
    break;
  }
}
assert.ok(seenEventIds.length >= 4, `expected at least 4 reactive events, saw ${seenEventIds.length}`);

// 7. AbortSignal pre-aborted cancellation fails cleanly.
const aborted = new AbortController();
aborted.abort();
await assert.rejects(
  directClient.getNote({ org_id: orgId, note_id: note1 }, { signal: aborted.signal }),
  /cancelled/,
);

// 8. Exact error parity between direct N-API and riffdb-driverd:
// (a) Idempotency key reuse with different input -> RDB-COMMAND-0101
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

// (b) Unauthorized command under ReadOnlyRole -> RDB-AUTH-0214
const directRoTransport = await DriverApplicationTransport.connectDirect({
  endpoint,
  credential: BearerCredential.fromProtectedFile(roCredPath),
  tlsTrustRoot: caCert,
  tlsServerName: "127.0.0.1",
  database: "default",
  role: roRole,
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

// (c) Declared missing-entity outcome parity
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

await Promise.all([
  directTransport.shutdown(),
  socketTransport.shutdown(),
  directRoTransport.shutdown(),
  socketRoTransport.shutdown(),
]);
console.log("native-node-parity: ok");
"#;
