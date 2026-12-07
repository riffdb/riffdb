// req: RAP-004, RAP-006, RAP-007, RAP-013
#![forbid(unsafe_code)]

//! `ADR-0427` `OBL-0427-4`: an unaligned protected range query, ordered query,
//! or selector emits a source-spanned warning diagnostic naming the policy and
//! the disjunct preventing alignment, while compilation succeeds, `ContractBundle`
//! bytes and identity remain unchanged, and the `riffdb` CLI exits `0`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_contract_compiler::compile_contract_source;

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

const UNALIGNED_CONTRACT: &str = r#"contract PolicyAlignmentLint version 1 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field owner_id: uuid
    field listed: bool
    field priority: i64
    field available: bool
    index by_priority (org_id, priority, ticket_id)
    index by_owner_available (org_id, owner_id, available, ticket_id)
    index by_available (org_id, available, ticket_id)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id)
  }

  row policy TicketAccess on Ticket {
    allow read when owner_id == principal.id || listed == true
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }

  command ClaimUnaligned {
    input request_key: string<128>
    input org_id: uuid
    idempotency_key request_key
    mutate first Ticket.by_available(org_id, true) as ticket else NoTicket {}
    require free: ticket.available else NoTicket {}
    set ticket.available = false checked_by free
    return Claimed { ticket_id: ticket.ticket_id }
  }

  command ClaimAligned {
    input request_key: string<128>
    input org_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    mutate first Ticket.by_owner_available(org_id, owner_id, true) as ticket else NoTicket {}
    require free: ticket.available else NoTicket {}
    set ticket.available = false checked_by free
    return Claimed { ticket_id: ticket.ticket_id }
  }
}
"#;

const RANGE_QUERY: &str = r#"query HighPriorityTickets(
    $org_id: Ticket.org_id,
    $min_priority: Ticket.priority,
    $limit: Limit<50>,
) {
    many tickets from Ticket
        where org_id == $org_id && priority >= $min_priority
        order by priority asc, ticket_id asc
        take $limit

    return Found {
        tickets: tickets {
            ticket_id
            priority
        }
    }
    outcomes Found
}
"#;

const ORDERED_QUERY: &str = r#"query OrderedTickets(
    $org_id: Ticket.org_id,
    $limit: Limit<50>,
) {
    many tickets from Ticket
        where org_id == $org_id
        order by priority asc, ticket_id asc
        take $limit

    return Found {
        tickets: tickets {
            ticket_id
            priority
        }
    }
    outcomes Found
}
"#;

fn temp_app_dir() -> PathBuf {
    let ordinal = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let base = std::env::temp_dir().join(format!(
        "riffdb-policy-aligned-lint-{}-{ordinal}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(base.join("riffdb/queries")).expect("create temp app directory");
    base
}

fn locate_riffdb_cli() -> PathBuf {
    if let Some(path) = std::env::var_os("RIFFDB_CLI_BIN") {
        return PathBuf::from(path);
    }
    let exe = std::env::current_exe().expect("current test binary path");
    let profile_dir = exe
        .parent()
        .and_then(Path::parent)
        .expect("target profile directory");
    let candidate = profile_dir.join("riffdb");
    assert!(
        candidate.is_file(),
        "expected sibling `riffdb` CLI binary at {}; build `--bin riffdb` alongside this test",
        candidate.display()
    );
    candidate
}

#[test]
fn a_protected_scan_over_an_unaligned_index_warns_with_a_span() {
    let bundle = compile_contract_source(UNALIGNED_CONTRACT)
        .expect("unaligned protected selector must warn without failing compilation");
    let warnings = riffdb_contract_compiler::policy_index_alignment::selector_warnings(
        UNALIGNED_CONTRACT,
        &bundle,
    );
    assert_eq!(warnings.len(), 1, "only the unaligned selector warns");
    let recompiled =
        compile_contract_source(UNALIGNED_CONTRACT).expect("compile without collecting advisories");
    assert_eq!(recompiled.canonical_bytes(), bundle.canonical_bytes());
    assert_eq!(recompiled.bundle_hash(), bundle.bundle_hash());

    let app_dir = temp_app_dir();
    fs::write(app_dir.join("riffdb/contract.riff"), UNALIGNED_CONTRACT).expect("write contract");
    fs::write(
        app_dir.join("riffdb/queries/high_priority.riffq"),
        RANGE_QUERY,
    )
    .expect("write range query");
    fs::write(app_dir.join("riffdb/queries/ordered.riffq"), ORDERED_QUERY)
        .expect("write ordered query");
    let manifest = r#"{
  "schema": "riffdb.application-source/v6",
  "application": "policy-alignment-lint-proof",
  "contract": {
    "source": "riffdb/contract.riff",
    "lineage": "PolicyAlignmentLint",
    "version": 1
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
      "name": "ticket_queries",
      "version": 1,
      "queries": [
        { "name": "HighPriorityTickets", "source": "riffdb/queries/high_priority.riffq" },
        { "name": "OrderedTickets", "source": "riffdb/queries/ordered.riffq" }
      ]
    }
  ],
  "reactive_modules": [],
  "roles": [
    {
      "name": "TicketReader",
      "environment": "development",
      "tenant_scope": "global",
      "queries": ["HighPriorityTickets", "OrderedTickets"],
      "commands": ["ClaimUnaligned", "ClaimAligned"],
      "event_streams": [],
      "watch_queries": [],
      "agent_subscriptions": [],
      "row_policies": ["TicketAccess"]
    }
  ],
  "seed_inputs": []
}
"#;
    fs::write(app_dir.join("riffdb.application.json"), manifest).expect("write manifest");

    let cli = locate_riffdb_cli();
    let output = Command::new(&cli)
        .arg("application")
        .arg("check")
        .arg("--source-only")
        .arg(app_dir.join("riffdb.application.json"))
        .output()
        .expect("invoke riffdb application check");
    let _ = fs::remove_dir_all(&app_dir);

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "warnings must leave CLI exit status 0; status={}, stdout={stdout}, stderr={stderr}",
        output.status
    );
    let warnings = stderr
        .lines()
        .filter(|line| line.contains("warning RDB-C054"))
        .collect::<Vec<_>>();
    assert_eq!(
        warnings,
        [
            "riffdb/contract.riff:792..865: warning RDB-C054: unaligned index `by_available` for row policy `TicketAccess` disjunct 1. Alignment requires this disjunct to bind the index key to a principal ID or scalar fact.",
            "riffdb/queries/high_priority.riffq:122..207: warning RDB-C054: unaligned index `by_priority` for row policy `TicketAccess` disjunct 2. Alignment requires this disjunct to bind the index key to a principal ID or scalar fact.",
            "riffdb/queries/ordered.riffq:81..137: warning RDB-C054: unaligned index `by_priority` for row policy `TicketAccess` disjunct 2. Alignment requires this disjunct to bind the index key to a principal ID or scalar fact.",
        ],
        "warnings identify the exact binding and policy disjunct"
    );
}
