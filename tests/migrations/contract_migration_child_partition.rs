#![forbid(unsafe_code)]
// req: DEP-005

//! Migration evidence for aggregate child entities.
//!
//! A contract migration derives every stored row's partition to rebuild its
//! index entries. The aggregate's partition expression reads the root
//! entity's key fields. A child entity's key begins with the root key, but the
//! child gives those key fields its own field IDs. The partition of a child
//! row therefore comes from the root-key prefix of the child's own key, never
//! from whichever child fields happen to carry the root's field IDs.
//!
//! The WP-973 campaign found this as a refused migration (`RDB-M102`) on a
//! store holding `DeskElement` rows, the child of the `DeskLogs` aggregate. Its
//! report named `DeskNote`, the vector-bearing entity, by declaration order;
//! the failing entity type ID belonged to `DeskElement`. A vector-bearing
//! entity migrates like any other, which the last test here pins.

use riffdb_catalog::{ValidatedContractBundle, ValidatedMigrationPlan};
use riffdb_commit::MigrationCoordinator;
use riffdb_contract_compiler::{
    compile_contract_source, compile_contract_successor, compile_migration_source,
};
use riffdb_contract_ir::{EntitySchema, ValueTypeTag};
use riffdb_invariant::derive_aggregate_partition;
use riffdb_storage_api::{DurableKeySchemaBindingV1, EntityTarget, StoredEntityRecordV1};
use riffdb_storage_redb::RedbMigrationStageFixture;
use riffdb_types::{CanonicalRecord, CanonicalValue, CanonicalVector, EntityVersion};

/// The campaign's shape: a log root and its element child, whose non-key
/// fields are integers. Every migration, even one that rewrites no row,
/// derives each row's partition.
const LOG_CONTRACT: &str = r#"contract ChildDesk version 1 {
  entity DeskLog {
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }

  entity DeskElement {
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    field assignee_id: uuid
    field day: u64
    field weight: u64
    index by_position (organization_id, log_id, position)
  }

  aggregate DeskLogs {
    root DeskLog
    child DeskElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }

  role DeskAgent {
    commands (OpenLog)
  }

  command OpenLog {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    idempotency_key idempotency_key
    create DeskLog(organization_id, log_id) as log
      else LogExists { log_id: log_id }
    set log.length = 0
    return Opened { log_id: log.log_id }
  }

  command CloseLog {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    idempotency_key idempotency_key
    create DeskLog(organization_id, log_id) as log
      else LogExists { log_id: log_id }
    set log.length = 1
    return Closed { log_id: log.log_id }
  }
}
"#;

/// A child whose fields are all UUIDs: a child field with the root's
/// organization field ID is then a UUID of another meaning, so deriving the
/// partition from the child's field IDs gives a wrong partition rather than an
/// error.
const UUID_CHILD_CONTRACT: &str = r#"contract UuidChild version 1 {
  entity Board {
    key (organization_id: uuid, board_id: uuid)
    field owner_id: uuid
  }

  entity Card {
    key (organization_id: uuid, board_id: uuid, card_id: uuid)
    field author_id: uuid
    field reviewer_id: uuid
    field assignee_id: uuid
    field watcher_id: uuid
    field label_id: uuid
    index by_author (organization_id, author_id, card_id)
  }

  aggregate Boards {
    root Board
    child Card
    partition_by organization_id
    conflict_key (organization_id, board_id)
  }

  command OpenBoard {
    input idempotency_key: string<128>
    input organization_id: uuid
    input board_id: uuid
    input owner_id: uuid
    idempotency_key idempotency_key
    create Board(organization_id, board_id) as board
      else BoardExists { board_id: board_id }
    set board.owner_id = owner_id
    return Opened { board_id: board.board_id }
  }
}
"#;

/// A successor that changes only a role, as the campaign's did, rewrites no
/// row but still derives the partition of every stored child row.
#[test]
fn a_role_only_migration_carries_aggregate_child_rows() {
    let successor = LOG_CONTRACT
        .replace("version 1", "version 2")
        .replace("commands (OpenLog)", "commands (CloseLog, OpenLog)");
    let plan = plan(
        LOG_CONTRACT,
        &successor,
        "migration ChildDesk from 1 to 2 {\n  acknowledge role DeskAgent\n}\n",
    );
    let rows = vec![
        row(plan.parent(), "DeskLog", 1),
        row(plan.parent(), "DeskElement", 1),
    ];
    let mut stage = stage(&plan, rows);
    MigrationCoordinator::check(&plan, &stage)
        .expect("the check accepts a store holding aggregate child rows");
    MigrationCoordinator::apply(&plan, &mut stage)
        .expect("the migration carries aggregate child rows");
}

/// A successor that changes the child rebuilds the child's index entries,
/// each of which must carry the partition of the aggregate the row belongs to.
#[test]
fn rebuilt_child_index_entries_carry_the_aggregate_partition() {
    for (parent, root, child, organization) in [
        (UUID_CHILD_CONTRACT, "Board", "Card", 7),
        (LOG_CONTRACT, "DeskLog", "DeskElement", 1),
    ] {
        let successor = parent
            .replace("version 1", "version 2")
            .replace("    index by_", "    field revision: u64\n    index by_");
        let migration = format!(
            "migration {} from 1 to 2 {{\n  transform {child} {{\n    set revision = 0\n  }}\n}}\n",
            if root == "DeskLog" {
                "ChildDesk"
            } else {
                "UuidChild"
            },
        );
        let plan = plan(parent, &successor, &migration);
        let child_row = row(plan.parent(), child, organization);
        let child_key = child_row.target().key().clone();
        let mut stage = stage(&plan, vec![child_row]);
        MigrationCoordinator::apply(&plan, &mut stage)
            .unwrap_or_else(|finding| panic!("{child} migrates: {finding:?}"));

        let schema = plan.candidate().bundle().schema();
        let root_entity = entity(schema.entities(), root);
        let expected = schema
            .aggregates()
            .iter()
            .find(|aggregate| aggregate.root() == root_entity.id())
            .expect("aggregate")
            .keys()
            .partition_schema()
            .encode_partition(&[CanonicalValue::Uuid(uuid_for(organization))])
            .expect("organization partition");
        let entries = stage.index_entries();
        assert_eq!(entries.len(), 1, "{child}: one rebuilt index entry");
        assert_eq!(
            entries[0].partition_key(),
            &expected,
            "{child}: a child row's index entry carries its organization's partition, \
             read from the root-key prefix of the child's key"
        );
        // The shared derivation every reader uses agrees with stored placement.
        let child_entity = entity(schema.entities(), child);
        let key_values = child_entity
            .primary_key()
            .decode_entity(&child_key)
            .expect("child key");
        assert_eq!(
            &derive_aggregate_partition(schema, child_entity.id(), &key_values)
                .expect("shared derivation"),
            entries[0].partition_key(),
            "{child}: the shared derivation places the row where it is stored"
        );
    }
}

/// A vector-bearing entity is not the cause: its row migrates like any other.
#[test]
fn a_vector_bearing_row_migrates() {
    let parent = r#"contract VectorDesk version 1 {
  entity DeskNote {
    key (organization_id: uuid, note_id: uuid)
    field title: string<128>
    field body: string<256>
    index by_note (organization_id, note_id)
    vector_field embedding(8, euclidean, (title, body), staleness_slo 100000,
      model "campaign-embed", current_version "2026-11-29",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 1000000,
      ann_threshold 64, recall_target_bps 9000)
  }

  aggregate DeskNotes {
    root DeskNote
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }
}
"#;
    let successor = parent.replace("version 1", "version 2").replace(
        "    index by_note",
        "    field revision: u64\n    index by_note",
    );
    let plan = plan(
        parent,
        &successor,
        "migration VectorDesk from 1 to 2 {\n  transform DeskNote {\n    set revision = 0\n  }\n}\n",
    );
    let note = row(plan.parent(), "DeskNote", 1);
    let mut stage = stage(&plan, vec![note]);
    MigrationCoordinator::apply(&plan, &mut stage).expect("a vector-bearing row migrates");
}

fn plan(parent: &str, successor: &str, migration: &str) -> ValidatedMigrationPlan {
    let parent_bundle = compile_contract_source(parent).expect("predecessor contract");
    let candidate_bundle =
        compile_contract_successor(successor, &parent_bundle).expect("successor contract");
    let migration =
        compile_migration_source(migration, &parent_bundle, &candidate_bundle).expect("migration");
    let parent = ValidatedContractBundle::from_compiler_bundle(parent_bundle).expect("parent");
    let candidate =
        ValidatedContractBundle::from_compiler_bundle(candidate_bundle).expect("candidate");
    ValidatedMigrationPlan::from_artifacts(parent, candidate, migration).expect("sealed plan")
}

fn stage(
    plan: &ValidatedMigrationPlan,
    rows: Vec<StoredEntityRecordV1>,
) -> RedbMigrationStageFixture {
    RedbMigrationStageFixture::create(
        &plan.parent().to_stored().expect("stored parent"),
        plan.candidate_bundle_hash(),
        plan.migration_bundle_hash(),
        rows,
    )
    .expect("redb migration stage")
}

fn entity<'a>(entities: &'a [EntitySchema], name: &str) -> &'a EntitySchema {
    entities
        .iter()
        .find(|entity| entity.name() == name)
        .expect("fixture entity")
}

/// One stored row of `entity_name` in organization `organization`. Every
/// other UUID differs from the organization, and every field is set.
fn row(
    parent: &ValidatedContractBundle,
    entity_name: &str,
    organization: i64,
) -> StoredEntityRecordV1 {
    let entity = entity(parent.bundle().schema().entities(), entity_name);
    let fields = entity
        .record()
        .fields()
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            let value = match field.value_type().tag() {
                ValueTypeTag::Uuid if field.name() == "organization_id" => {
                    CanonicalValue::Uuid(uuid_for(organization))
                }
                ValueTypeTag::Uuid => CanonicalValue::Uuid(uuid_for(100 + ordinal as i64)),
                ValueTypeTag::U64 => CanonicalValue::U64(3),
                ValueTypeTag::String => CanonicalValue::string("text").expect("string"),
                ValueTypeTag::Vector => CanonicalValue::Vector(
                    CanonicalVector::new(vec![0.25, -1.0, 0.5, 2.0, 0.0, 0.0, 0.0, 1.0])
                        .expect("vector"),
                ),
                other => panic!("no fixture value for {other:?}"),
            };
            (field.id(), value)
        })
        .collect::<Vec<_>>();
    let record = CanonicalRecord::new(fields).expect("canonical row");
    let key_values = entity
        .primary_key_fields()
        .iter()
        .map(|field_id| {
            record
                .fields()
                .iter()
                .find_map(|(candidate, value)| (candidate == field_id).then(|| value.clone()))
                .expect("primary key value")
        })
        .collect::<Vec<_>>();
    let key = entity
        .primary_key()
        .encode_entity(&key_values)
        .expect("canonical entity key");
    StoredEntityRecordV1::new(
        EntityTarget::new(entity.id(), key).expect("target"),
        EntityVersion::first(),
        parent.contract_version(),
        DurableKeySchemaBindingV1::new(
            parent.lineage().clone(),
            parent.contract_version(),
            parent.bundle_hash(),
        ),
        record,
    )
    .expect("stored row")
}

fn uuid_for(value: i64) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[0..8].copy_from_slice(&value.to_be_bytes());
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}
