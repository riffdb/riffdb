//! `OBL-0448-1`: Through a real `riffdbd`, a bulk command with a conditional
//! `init_or_mutate` inside one `decide` arm commits cleanly when item 0 takes
//! `else` and item 1 takes `when` (or vice versa, or both take `else`), returns
//! a clean duplicate-target refusal when both take `when` on the same target,
//! and keeps the server healthy and ready (`ADR-0448` decision 1).

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationUuid, ApplicationValue, StableApplicationClient,
};

use super::*;

const BULK_DECISION_CONTRACT: &str = r#"
contract LangGraphTranscript version 1 {
  entity Transcript {
    key (org_id: uuid, thread_id: uuid)
    field last_seq: u64
    field title: string<128>
    invariant non_negative_seq: last_seq >= 0
  }

  entity TranscriptEntry {
    key (org_id: uuid, thread_id: uuid, seq: u64)
    field body: string<256>
    field update_meta: bool
  }

  entity EntryInput {
    key (org_id: uuid, thread_id: uuid, seq: u64)
    field body: string<256>
    field update_meta: bool
    field title: string<128>
  }

  aggregate Transcripts {
    root Transcript
    child TranscriptEntry
    child EntryInput
    partition_by org_id
    conflict_key (org_id, thread_id)
  }

  bulk command PutTranscriptEntries {
    input request_id: string<128>
    input org_id: uuid
    input thread_id: uuid
    input items: list<EntryInput, 1..64>
    idempotency_key request_id

    for item in items {
      observe_or_initialize TranscriptEntry(org_id, thread_id, item.seq) as entry initialize {
        body: "",
        update_meta: false,
      }
      decide entry {
        when item.update_meta == true => apply {
          init_or_mutate Transcript(org_id, thread_id) as transcript initialize {
            last_seq: 0,
            title: "",
          }
          overwrite transcript.last_seq = item.seq
          overwrite transcript.title = item.title
          overwrite entry.body = item.body
          overwrite entry.update_meta = true
        }
        else => apply {
          overwrite entry.body = item.body
          overwrite entry.update_meta = false
        }
      }
    }

    return Stored {}
  }

  command ReadTranscript {
    input org_id: uuid
    input thread_id: uuid
    read Transcript(org_id, thread_id) as transcript else Missing {}
    return Found { last_seq: transcript.last_seq, title: transcript.title }
  }
}
"#;

fn make_entry(
    org_bytes: [u8; 16],
    thread_bytes: [u8; 16],
    seq: u64,
    body: &str,
    update_meta: bool,
    title: &str,
) -> ApplicationValue {
    ApplicationValue::Record(BTreeMap::from([
        (
            "org_id".into(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(org_bytes)),
        ),
        (
            "thread_id".into(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(thread_bytes)),
        ),
        ("seq".into(), ApplicationValue::U64(seq)),
        ("body".into(), ApplicationValue::String(body.into())),
        ("update_meta".into(), ApplicationValue::Bool(update_meta)),
        ("title".into(), ApplicationValue::String(title.into())),
    ]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_decision_conditional_init_or_mutate_commits_and_preserves_duplicate_refusal()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, client, admin) =
        bootstrap_contract_process(&temporary, BULK_DECISION_CONTRACT).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;

    let org_bytes = [0x41; 16];
    let thread_bytes = [0x42; 16];
    let org = ApplicationValue::Uuid(ApplicationUuid::from_bytes(org_bytes));
    let thread = ApplicationValue::Uuid(ApplicationUuid::from_bytes(thread_bytes));

    // Case 1 (exact LangGraph repro): item 0 takes `else`, item 1 takes `when`
    // (`init_or_mutate Transcript`). Must commit cleanly without Integrity/AuditUnavailable.
    let cmd_else_then_when = ApplicationCommand::new(
        "PutTranscriptEntries",
        Some(1),
        BTreeMap::from([
            (
                "request_id".into(),
                ApplicationValue::String("req-else-then-when".into()),
            ),
            ("org_id".into(), org.clone()),
            ("thread_id".into(), thread.clone()),
            (
                "items".into(),
                ApplicationValue::List(vec![
                    make_entry(org_bytes, thread_bytes, 1, "first", false, ""),
                    make_entry(org_bytes, thread_bytes, 2, "second", true, "Thread Two"),
                ]),
            ),
        ]),
    )?;
    let res1 = stable
        .execute_command(cmd_else_then_when, one_attempt(), &admin)
        .await
        .expect("else+when bulk decision batch must commit cleanly");
    assert_eq!(res1.outcome.as_deref(), Some("Stored"));

    // Read back Transcript to verify item 1's `init_or_mutate` persisted accurately.
    let read1 = stable
        .execute_command(
            ApplicationCommand::new(
                "ReadTranscript",
                Some(1),
                BTreeMap::from([
                    ("org_id".into(), org.clone()),
                    ("thread_id".into(), thread.clone()),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    assert_eq!(read1.outcome.as_deref(), Some("Found"));
    assert_eq!(
        read1.outcome_value,
        Some(ApplicationValue::Record(BTreeMap::from([
            ("last_seq".into(), ApplicationValue::U64(2)),
            (
                "title".into(),
                ApplicationValue::String("Thread Two".into())
            ),
        ])))
    );

    // Case 2: BOTH items take `else` (neither mutates Transcript). Must commit cleanly.
    let cmd_else_else = ApplicationCommand::new(
        "PutTranscriptEntries",
        Some(1),
        BTreeMap::from([
            (
                "request_id".into(),
                ApplicationValue::String("req-else-else".into()),
            ),
            ("org_id".into(), org.clone()),
            ("thread_id".into(), thread.clone()),
            (
                "items".into(),
                ApplicationValue::List(vec![
                    make_entry(org_bytes, thread_bytes, 3, "third", false, ""),
                    make_entry(org_bytes, thread_bytes, 4, "fourth", false, ""),
                ]),
            ),
        ]),
    )?;
    let res2 = stable
        .execute_command(cmd_else_else, one_attempt(), &admin)
        .await
        .expect("else+else bulk decision batch must commit cleanly");
    assert_eq!(res2.outcome.as_deref(), Some("Stored"));

    // Case 3: item 0 takes `when`, item 1 takes `else`. Must update existing Transcript cleanly.
    let cmd_when_then_else = ApplicationCommand::new(
        "PutTranscriptEntries",
        Some(1),
        BTreeMap::from([
            (
                "request_id".into(),
                ApplicationValue::String("req-when-then-else".into()),
            ),
            ("org_id".into(), org.clone()),
            ("thread_id".into(), thread.clone()),
            (
                "items".into(),
                ApplicationValue::List(vec![
                    make_entry(org_bytes, thread_bytes, 5, "fifth", true, "Thread Five"),
                    make_entry(org_bytes, thread_bytes, 6, "sixth", false, ""),
                ]),
            ),
        ]),
    )?;
    let res3 = stable
        .execute_command(cmd_when_then_else, one_attempt(), &admin)
        .await
        .expect("when+else bulk decision batch must commit cleanly");
    assert_eq!(res3.outcome.as_deref(), Some("Stored"));

    let read3 = stable
        .execute_command(
            ApplicationCommand::new(
                "ReadTranscript",
                Some(1),
                BTreeMap::from([
                    ("org_id".into(), org.clone()),
                    ("thread_id".into(), thread.clone()),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    assert_eq!(
        read3.outcome_value,
        Some(ApplicationValue::Record(BTreeMap::from([
            ("last_seq".into(), ApplicationValue::U64(5)),
            (
                "title".into(),
                ApplicationValue::String("Thread Five".into())
            ),
        ])))
    );

    // Case 4: BOTH items take `when` targeting the same Transcript row.
    // Must fail cleanly with duplicate-target validation refusal (NOT InternalDefect)
    // and leave riffdbd healthy and accepting subsequent writes.
    let cmd_when_when = ApplicationCommand::new(
        "PutTranscriptEntries",
        Some(1),
        BTreeMap::from([
            (
                "request_id".into(),
                ApplicationValue::String("req-when-when".into()),
            ),
            ("org_id".into(), org.clone()),
            ("thread_id".into(), thread.clone()),
            (
                "items".into(),
                ApplicationValue::List(vec![
                    make_entry(org_bytes, thread_bytes, 7, "seventh", true, "A"),
                    make_entry(org_bytes, thread_bytes, 8, "eighth", true, "B"),
                ]),
            ),
        ]),
    )?;
    let dup_err = stable
        .execute_command(cmd_when_when, one_attempt(), &admin)
        .await
        .expect_err("when+when mutating the same Transcript twice must be refused");
    assert!(
        !format!("{dup_err:?}").contains("InternalDefect"),
        "duplicate target must not surface as InternalDefect: {dup_err:?}"
    );

    // Verify server remained ready and accepts a follow-up write + read cleanly.
    let follow_up = ApplicationCommand::new(
        "PutTranscriptEntries",
        Some(1),
        BTreeMap::from([
            (
                "request_id".into(),
                ApplicationValue::String("req-follow-up".into()),
            ),
            ("org_id".into(), org.clone()),
            ("thread_id".into(), thread.clone()),
            (
                "items".into(),
                ApplicationValue::List(vec![make_entry(
                    org_bytes,
                    thread_bytes,
                    9,
                    "ninth",
                    true,
                    "Thread Nine",
                )]),
            ),
        ]),
    )?;
    let res_follow_up = stable
        .execute_command(follow_up, one_attempt(), &admin)
        .await
        .expect("server must remain ready after duplicate-target refusal");
    assert_eq!(res_follow_up.outcome.as_deref(), Some("Stored"));

    let read_final = stable
        .execute_command(
            ApplicationCommand::new(
                "ReadTranscript",
                Some(1),
                BTreeMap::from([("org_id".into(), org), ("thread_id".into(), thread)]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    assert_eq!(
        read_final.outcome_value,
        Some(ApplicationValue::Record(BTreeMap::from([
            ("last_seq".into(), ApplicationValue::U64(9)),
            (
                "title".into(),
                ApplicationValue::String("Thread Nine".into())
            ),
        ])))
    );

    drop(client);
    drop(stable);
    process.shutdown_cleanly()?;
    Ok(())
}
