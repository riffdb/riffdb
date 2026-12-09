//! Protected pages on the redb port share the storage executor's guarantees.
use riffdb_auth::PrincipalFactBindingV1;
use riffdb_policy::AuthorizedQueryRowPolicyContextV1;
use riffdb_types::{
    ActorId, ActorKind, Audience, CapabilityId, CapabilityPrincipalFactsV1, Environment,
    TenantScope,
};

use super::*;

const CONTRACT: &str = r#"
contract RedbPolicyDelegation version 1 {
  entity Doc {
    key (org_id: uuid, doc_id: u64)
    field owner_id: uuid
    index by_doc (org_id, doc_id)
  }

  aggregate Docs {
    root Doc
    partition_by org_id
    conflict_key (org_id)
  }

  row policy DocAccess on Doc {
    allow read when owner_id == principal.id
    allow create when true
  }

  command SeedDoc {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input owner_id: uuid
    idempotency_key request_key
    create Doc(org_id, doc_id) as doc else Exists {}
    set doc.owner_id = owner_id
    return Seeded {}
  }
}
"#;

const QUERY: &str = r#"
query PageDocs($org_id: Doc.org_id, $limit: Limit<10>, $after: Cursor?) {
    many docs from Doc
        where org_id == $org_id
        order by doc_id asc
        take $limit after $after

    return Found {
        docs: docs { doc_id }
    }
    outcomes Found
}
"#;

const VISIBLE_OWNER: [u8; 16] = [0x0a; 16];
const HIDDEN_OWNER: [u8; 16] = [0x0b; 16];

fn principal() -> PrincipalFactBindingV1 {
    let text = VISIBLE_OWNER
        .iter()
        .enumerate()
        .map(|(index, byte)| {
            let separator = if matches!(index, 4 | 6 | 8 | 10) {
                "-"
            } else {
                ""
            };
            format!("{separator}{byte:02x}")
        })
        .collect::<String>();
    PrincipalFactBindingV1::new(
        CapabilityId::from_unix_milliseconds_and_random(1, [0x10; 10]).expect("capability"),
        std::num::NonZeroU64::new(1).expect("revision"),
        DatabaseId::from_unix_milliseconds_and_random(1, [0x20; 10]).expect("database"),
        Environment::new("test").expect("environment"),
        ActorId::new(text).expect("principal"),
        ActorKind::Human,
        vec![Audience::new("riffdb-redb-policy-test").expect("audience")],
        TenantScope::Global,
        Timestamp::new(1, 0).expect("issued"),
        Timestamp::new(10, 0).expect("expires"),
        CapabilityPrincipalFactsV1::empty(),
    )
    .expect("principal binding")
}

// req: RAP-006, RAP-007
#[test]
fn a_protected_page_on_the_redb_port_answers_bounded_progress_at_the_hidden_ceiling() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let program = compile_query(&parse_query(QUERY).expect("query"), &catalog).expect("program");
    let step = &program.steps()[0];
    let doc_schema = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Doc")
        .expect("doc entity");
    let field = |name: &str| {
        doc_schema
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == name)
            .expect("doc field")
            .id()
    };
    let binding = DurableKeySchemaBindingV1::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
    );
    let organization = CanonicalValue::Uuid([1; 16]);
    let hidden = riffdb_query_executor::MAX_QUERY_SCANNED_ROWS;
    // V1, then exactly one ceiling of hidden rows, then V2.
    let rows = std::iter::once((1_u64, VISIBLE_OWNER))
        .chain((2..=hidden + 1).map(|doc| (doc, HIDDEN_OWNER)))
        .chain(std::iter::once((hidden + 1_000, VISIBLE_OWNER)))
        .collect::<Vec<_>>();
    let path = TestPath::new();
    let mut store = RedbStore::open(&path.0).expect("store");
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x6b; 10])
                .expect("database ID"),
        )
        .expect("initialize");
    let ports = RedbStore {
        shared: Arc::clone(&store.shared),
    }
    .into_contract_migration_ports()
    .expect("activate query fixture source");
    // One write is bounded in bytes; seed in several.
    for batch in rows.chunks(8_192) {
        let write = ports.begin_write().expect("write");
        {
            let transaction = write.transaction().expect("transaction");
            let mut entities = transaction.open_table(ENTITIES).expect("entities");
            let mut indexes = transaction.open_table(SECONDARY_INDEXES).expect("indexes");
            for &(doc, owner) in batch {
                let key = step
                    .internal_entity_key_schema()
                    .encode_entity(&[organization.clone(), CanonicalValue::U64(doc)])
                    .expect("entity key");
                let record = StoredEntityRecordV1::new(
                    EntityTarget::new(step.internal_entity_id(), key.clone()).expect("target"),
                    EntityVersion::first(),
                    bundle.contract_version(),
                    binding.clone(),
                    CanonicalRecord::new(vec![
                        (field("org_id"), organization.clone()),
                        (field("doc_id"), CanonicalValue::U64(doc)),
                        (field("owner_id"), CanonicalValue::Uuid(owner)),
                    ])
                    .expect("fields"),
                )
                .expect("record");
                let encoded = encode_entity_record_v1(&record).expect("encode entity");
                entities
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
                let index_key = step
                    .internal_index_key_schema()
                    .expect("index schema")
                    .encode_index(&[organization.clone(), CanonicalValue::U64(doc)], key)
                    .expect("index key");
                let index = StoredIndexEntryV2::new(
                    index_key.clone(),
                    step_index_binding(&binding, step, &index_key),
                    CanonicalRecord::new(Vec::new()).expect("cover"),
                    step.internal_partition_key_schema()
                        .encode_partition(std::slice::from_ref(&organization))
                        .expect("partition"),
                )
                .expect("index");
                let encoded = encode_index_entry_v2(&index).expect("encode index");
                indexes
                    .insert(index.key().as_bytes(), encoded.as_bytes())
                    .expect("insert index");
            }
        }
        write.commit().expect("seed commit");
    }
    let policy = bundle
        .row_policies()
        .policies()
        .iter()
        .find(|policy| policy.name() == "DocAccess")
        .expect("policy")
        .clone();
    let context =
        AuthorizedQueryRowPolicyContextV1::test_fixture(principal(), vec![policy], bundle.schema())
            .expect("policy context");
    let parameters = QueryParameters::checked(BTreeMap::from([
        ("org_id".to_owned(), organization),
        ("limit".to_owned(), CanonicalValue::U64(10)),
    ]))
    .expect("parameters");
    let page = ports
        .execute_policy_query_page(&program, &parameters, None, &context)
        .expect("a protected page at the ceiling is an answer, not a failure");
    let Some(QueryResultValue::Many(docs)) = page.fields().get("docs") else {
        panic!("doc rows");
    };
    assert_eq!(
        docs.iter()
            .map(|row| row.field("doc_id").cloned())
            .collect::<Vec<_>>(),
        [Some(CanonicalValue::U64(1))]
    );
    assert!(
        page.is_bounded_progress() && page.continuation().is_some(),
        "the redb port must answer bounded_progress at the hidden-work ceiling"
    );
}
