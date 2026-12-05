// req: BLK-026, CMP-010
//! The 256 command conflict-key ceiling counts derivations after canonical
//! deduplication (ADR-0177 decision 2). Every mutating binding derives its
//! aggregate's conflict key; bindings that derive the same key from the same
//! values share one derivation. A source with more distinct derivations than
//! the ceiling is refused with `RDB-C020` `command_conflict_keys` at the
//! binding whose derivation crosses it.
//!
//! A command with 256 top-level creates beside a bounded cascade delete used
//! to fail with an unlocated internal `RDB-C023` (`InvalidIr`) at an aggregate
//! declaration: the ceiling counted one derivation per binding before
//! deduplication, and the refusal was discarded.

use std::process::Command;

use riffdb_contract_compiler::{CompilerDiagnosticCode, compile_contract_source};

/// A contract whose `Notes` aggregate conflict key is `conflict` and one
/// command creating `creates` notes, optionally beside a bulk cascade delete.
fn source(creates: usize, conflict: &str, cascade: bool) -> String {
    let mut inputs = String::new();
    let mut body = String::new();
    for index in 0..creates {
        inputs.push_str(&format!("    input note_{index}: uuid\n"));
        body.push_str(&format!(
            "    create Note(organization_id, note_{index}) as created_{index} else NoteExists {{}}\n"
        ));
    }
    let (kind, list, delete) = if cascade {
        (
            "bulk command",
            "    input user_ids: list<uuid, 1..3>\n",
            "    for user_id in user_ids {\n      delete User(organization_id, user_id) as user else UserMissing {}\n        cascade CascadeLimitExceeded {}\n    }\n",
        )
    } else {
        ("command", "", "")
    };
    format!(
        "contract Probe version 1 {{
  entity User {{
    key (organization_id: uuid, user_id: uuid)
    delete_policy cascade {{
      relationship Account.account_user using Account.by_user maximum 32
    }}
  }}
  entity Account {{
    key (organization_id: uuid, user_id: uuid, account_id: uuid)
    index by_user (organization_id, user_id)
    reference account_user (organization_id, user_id) -> User(organization_id, user_id)
    delete_policy no_inbound
  }}
  entity Note {{
    key (organization_id: uuid, note_id: uuid)
  }}
  aggregate Users {{
    root User
    child Account
    partition_by organization_id
    conflict_key (organization_id)
  }}
  aggregate Notes {{
    root Note
    partition_by organization_id
    conflict_key {conflict}
  }}
  {kind} WriteNotes {{
    input request_id: uuid
    input organization_id: uuid
{list}{inputs}    idempotency_key request_id
{body}{delete}    return NotesWritten {{}}
  }}
}}
"
    )
}

/// 257 creates that all derive the `Notes` key `(organization_id)` are one
/// derivation, so they compile, with or without a bulk cascade delete beside
/// them. The cascade shape is the original report: 256 creates beside it
/// failed as an unlocated `InvalidIr`.
#[test]
fn duplicate_conflict_derivations_count_once() {
    for (creates, cascade) in [(256, true), (257, true), (257, false), (1_000, false)] {
        compile_contract_source(&source(creates, "(organization_id)", cascade)).unwrap_or_else(
            |error| panic!("{creates} same-key creates (cascade {cascade}): {error:?}"),
        );
    }
}

/// With the key `(organization_id, note_id)` each create derives a distinct
/// key. 256 distinct derivations compile; the 257th is refused with
/// `RDB-C020` `command_conflict_keys` (257 of 256) at the binding of the
/// create whose derivation crosses the ceiling, and `riffdb contract explain`
/// locates it there by line and column.
#[test]
fn distinct_conflict_derivations_past_the_ceiling_are_refused_at_the_crossing_binding() {
    let distinct = "(organization_id, note_id)";
    compile_contract_source(&source(256, distinct, false))
        .unwrap_or_else(|error| panic!("256 distinct derivations: {error:?}"));

    let refused = source(257, distinct, false);
    let error = compile_contract_source(&refused).expect_err("257 distinct derivations");
    let diagnostics = error
        .semantic()
        .expect("a semantic bound, not a syntax error");
    let observed: Vec<_> = diagnostics
        .as_slice()
        .iter()
        .map(|diagnostic| {
            let span = diagnostic.primary_span();
            (
                diagnostic.code(),
                &refused[span.start() as usize..span.end() as usize],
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
            "Note(organization_id, note_256) as created_256 else NoteExists {}",
            Some(("command_conflict_keys", 257, 256)),
        )]
    );

    let root = tempfile::TempDir::new().expect("temporary directory");
    std::fs::write(root.path().join("probe.riff"), &refused).expect("contract");
    let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .env("RIFFDB_FORCE_STANDALONE_DEV", "1")
        .current_dir(root.path())
        .stdin(std::process::Stdio::null())
        .args(["contract", "explain", "probe.riff"])
        .output()
        .expect("run riffdb");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    let start = refused
        .find("Note(organization_id, note_256)")
        .expect("crossing create");
    let line = refused[..start].matches('\n').count() + 1;
    let column = start
        - refused[..start]
            .rfind('\n')
            .map_or(0, |newline| newline + 1)
        + 1;
    assert!(
        stderr.contains("RDB-C020")
            && stderr.contains(&format!("  --> probe.riff:{line}:{column}\n")),
        "{stderr}"
    );
    assert!(!stderr.contains("RDB-C023"), "{stderr}");
}
