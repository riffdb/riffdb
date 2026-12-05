// req: BLK-028
//! A `bulk command` deletes only inside its collection loop. ADR-0151 admits
//! one ordinary `delete` outside a `bulk command`, and ADR-0107 and ADR-0126
//! admit a bulk command's deletes, cascade included, in its element body; no
//! accepted text admits a delete beside the loop of a bulk command.
//!
//! A bulk command deleting one folder by cascade inside its loop and a row of
//! another aggregate beside the loop used to fail with an unlocated internal
//! `RDB-C023` (`InvalidIr`) spanning the command name. It is refused as
//! `RDB-C045` at the delete beside the loop, and the same deletes compile when
//! each sits where the accepted text admits it.

use std::process::Command;

use riffdb_contract_compiler::{CompilerDiagnosticCode, compile_contract_source};

const SCHEMA: &str = "contract Probe version 1 {
  entity Folder {
    key (organization_id: uuid, folder_id: uuid)
    delete_policy cascade {
      relationship Document.folder using Document.by_folder maximum 32
    }
  }
  entity Document {
    key (organization_id: uuid, folder_id: uuid, document_id: uuid)
    index by_folder (organization_id, folder_id)
    reference folder (organization_id, folder_id) -> Folder(organization_id, folder_id)
    delete_policy no_inbound
  }
  entity Tag {
    key (organization_id: uuid, tag_id: uuid)
    delete_policy no_inbound
  }
  aggregate Folders {
    root Folder
    child Document
    partition_by organization_id
    conflict_key (organization_id)
  }
  aggregate Tags {
    root Tag
    partition_by organization_id
    conflict_key (organization_id, tag_id)
  }
";

const TAG_DELETE: &str = "delete Tag(organization_id, tag_id) as tag";

/// The schema and `commands`.
fn source(commands: &str) -> String {
    format!("{SCHEMA}{commands}}}\n")
}

/// A bulk command deleting one folder by cascade in its loop, with the tag
/// delete beside the loop when `beside` is set.
fn bulk(beside: bool) -> String {
    let tag = if beside {
        format!("    {TAG_DELETE}\n      else TagMissing {{}}\n")
    } else {
        String::new()
    };
    let input = if beside {
        "    input tag_id: uuid\n"
    } else {
        ""
    };
    source(&format!(
        "  bulk command RemoveFolderAndTag {{
    input request_id: uuid
    input organization_id: uuid
    input folder_ids: list<uuid, 1..1>
{input}    idempotency_key request_id
{tag}    for folder_id in folder_ids {{
      delete Folder(organization_id, folder_id) as folder
        else FolderMissing {{}}
        cascade CascadeLimitExceeded {{}}
    }}
    return Removed {{}}
  }}
"
    ))
}

/// The folder cascade in its bulk command and the tag delete in an ordinary
/// command, each where the accepted text admits it, compile.
#[test]
fn each_delete_compiles_where_the_accepted_text_admits_it() {
    let ordinary = format!(
        "  command RemoveTag {{
    input request_id: uuid
    input organization_id: uuid
    input tag_id: uuid
    idempotency_key request_id
    {TAG_DELETE}
      else TagMissing {{}}
    return TagRemoved {{}}
  }}
"
    );
    let both = bulk(false).replacen("  bulk command", &format!("{ordinary}  bulk command"), 1);
    compile_contract_source(&both).unwrap_or_else(|error| panic!("admitted deletes: {error:?}"));
}

/// A delete beside the loop of a bulk command is refused as `RDB-C045` at
/// that delete, never as an internal `RDB-C023` at the command name, and
/// `riffdb contract explain` locates it by line and column.
#[test]
fn a_delete_beside_a_bulk_commands_loop_is_refused_at_that_delete() {
    let refused = bulk(true);
    let error = compile_contract_source(&refused).expect_err("a delete beside the loop");
    let diagnostics = error
        .semantic()
        .expect("a semantic refusal, not a syntax error");
    let observed: Vec<_> = diagnostics
        .as_slice()
        .iter()
        .map(|diagnostic| {
            let span = diagnostic.primary_span();
            (
                diagnostic.code(),
                &refused[span.start() as usize..span.end() as usize],
                diagnostic.cause().map(|cause| cause.as_str()),
            )
        })
        .collect();
    assert_eq!(
        observed,
        vec![(
            CompilerDiagnosticCode::InvalidDeletePolicy,
            "Tag",
            Some("a delete in a bulk command belongs inside its collection loop"),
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
    let start = refused.find(TAG_DELETE).expect("tag delete") + "delete ".len();
    let line = refused[..start].matches('\n').count() + 1;
    let column = start
        - refused[..start]
            .rfind('\n')
            .map_or(0, |newline| newline + 1)
        + 1;
    assert!(
        stderr.contains("RDB-C045")
            && stderr.contains("a delete in a bulk command belongs inside its collection loop")
            && stderr.contains(&format!("  --> probe.riff:{line}:{column}\n")),
        "{stderr}"
    );
    assert!(!stderr.contains("RDB-C023"), "{stderr}");
}
