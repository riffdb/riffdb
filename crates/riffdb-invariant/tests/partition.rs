#![forbid(unsafe_code)]
// req: RAP-004

//! The shared aggregate partition derivation places a row exactly where the
//! command that writes it does.
//!
//! A command's partition comes from its compiled locality plan over its
//! inputs, and the write path stores the row under that partition. The shared
//! derivation instead reads the row's own key. For a root and a child of an
//! aggregate whose partition is narrower than its root key, and whose child
//! gives the root key fields its own field IDs, the two must agree.

use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::{CommandPlan, SchemaIr};
use riffdb_invariant::{
    PartitionDerivationError, derive_aggregate_partition, derive_input_command_facts,
};
use riffdb_types::{CanonicalRecord, CanonicalValue, EntityTypeId};

const CONTRACT: &str = r#"contract Placement version 1 {
  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field owner_id: uuid
  }

  entity DocumentGrant {
    key (organization_id: uuid, document_id: uuid, subject_id: uuid)
    field granted_by: uuid
  }

  aggregate Documents {
    root Document
    child DocumentGrant
    partition_by organization_id
    conflict_key (organization_id, document_id)
  }

  command CreateDocument {
    input request: uuid
    input organization_id: uuid
    input document_id: uuid
    input owner_id: uuid
    idempotency_key request
    create Document(organization_id, document_id) as document
      else DocumentExists {}
    set document.owner_id = owner_id
    return Created {}
  }

  command Grant {
    input request: uuid
    input organization_id: uuid
    input document_id: uuid
    input subject_id: uuid
    input granted_by: uuid
    idempotency_key request
    create DocumentGrant(organization_id, document_id, subject_id) as grant
      else GrantExists {}
    set grant.granted_by = granted_by
    return Granted {}
  }
}
"#;

#[test]
fn the_shared_derivation_places_a_root_and_a_child_row_where_their_command_writes_them() {
    let bundle = compile_contract_source(CONTRACT).expect("placement contract");
    let schema = bundle.schema();
    for organization in [0x11, 0x22] {
        let values = |names: &[&str]| {
            names
                .iter()
                .map(|name| match *name {
                    "organization_id" => CanonicalValue::Uuid([organization; 16]),
                    "document_id" => CanonicalValue::Uuid([0x31; 16]),
                    "subject_id" => CanonicalValue::Uuid([0x41; 16]),
                    _ => CanonicalValue::Uuid([0x51; 16]),
                })
                .collect::<Vec<_>>()
        };
        for (command, entity, key) in [
            (
                "CreateDocument",
                "Document",
                &["organization_id", "document_id"][..],
            ),
            (
                "Grant",
                "DocumentGrant",
                &["organization_id", "document_id", "subject_id"][..],
            ),
        ] {
            let plan = command_plan(&bundle, command);
            let input = input(plan, |name| values(&[name]).remove(0));
            let written = derive_input_command_facts(plan, input)
                .expect("command facts")
                .partition_key()
                .clone();
            let derived =
                derive_aggregate_partition(schema, entity_id(schema, entity), &values(key))
                    .expect("shared derivation");
            assert_eq!(
                derived, written,
                "{entity}: the shared derivation must place the row in its command's partition"
            );
        }
    }
}

#[test]
fn the_shared_derivation_refuses_a_key_shorter_than_the_root_key() {
    let bundle = compile_contract_source(CONTRACT).expect("placement contract");
    let schema = bundle.schema();
    assert_eq!(
        derive_aggregate_partition(
            schema,
            entity_id(schema, "DocumentGrant"),
            &[CanonicalValue::Uuid([0x11; 16])],
        ),
        Err(PartitionDerivationError::IncompleteRootKey)
    );
}

fn command_plan<'a>(bundle: &'a riffdb_contract_ir::ContractBundle, name: &str) -> &'a CommandPlan {
    bundle
        .commands()
        .iter()
        .find(|command| command.name() == name)
        .expect("command")
}

fn entity_id(schema: &SchemaIr, name: &str) -> EntityTypeId {
    schema
        .entities()
        .iter()
        .find(|entity| entity.name() == name)
        .expect("entity")
        .id()
}

fn input(plan: &CommandPlan, value: impl Fn(&str) -> CanonicalValue) -> CanonicalRecord {
    CanonicalRecord::new(
        plan.input()
            .record()
            .fields()
            .iter()
            .map(|field| (field.id(), value(field.name())))
            .collect(),
    )
    .expect("command input")
}
