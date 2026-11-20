use super::*;

const SOURCE: &str = r#"
contract Family version 1 {
  entity Parent {
    key (tenant_id: uuid, parent_id: uuid)
    delete_policy restrict Child.by_parent
  }
  entity Child {
    key (tenant_id: uuid, parent_id: uuid, child_id: uuid)
    index by_parent (tenant_id, parent_id)
    reference parent (tenant_id, parent_id) -> Parent(tenant_id, parent_id)
    delete_policy no_inbound
  }
  entity Marker {
    key (tenant_id: uuid, parent_id: uuid)
    field active: bool
  }
  aggregate Families {
    root Parent
    child Child
    partition_by tenant_id
    conflict_key (tenant_id, parent_id)
  }
  aggregate Markers {
    root Marker
    partition_by tenant_id
    conflict_key (tenant_id, parent_id)
  }
  bulk command DeleteParents {
    input request_id: uuid
    input tenant_id: uuid
    input parent_ids: list<uuid, 1..8>
    idempotency_key request_id
    for parent_id in parent_ids {
      observe_or_initialize Marker(tenant_id, parent_id) as marker initialize { active: true }
      decide marker {
        when marker.active == true => apply {
          delete Parent(tenant_id, parent_id) as parent else Missing {} restrict Referenced {}
          overwrite marker.active = false
        }
        else => no_effect
      }
    }
    return Deleted {}
  }
}
"#;

#[test]
fn a_selected_bulk_decision_cannot_delete_a_referenced_parent() {
    for (selected, covered) in [(false, true), (true, false), (true, true)] {
        let (bundle, evaluated, _, parent) = decide_delete(SOURCE, selected, covered, false);
        let plan = command(&bundle, "DeleteParents");
        assert_eq!(
            evaluated.outcome().outcome_id(),
            outcome_id(
                plan,
                if selected && covered {
                    "Referenced"
                } else {
                    "Deleted"
                }
            ),
        );
        if selected && !covered {
            assert!(
                evaluated
                    .mutations()
                    .iter()
                    .any(|change| change.target() == &parent && change.is_delete())
            );
        } else {
            assert!(evaluated.mutations().is_empty());
        }
    }
}

#[test]
fn a_selected_bulk_decision_cascades_in_child_before_parent_order() {
    let source = SOURCE
        .replace(
            "restrict Child.by_parent",
            "cascade { relationship Child.parent using Child.by_parent maximum 2 }",
        )
        .replace("restrict Referenced {}", "cascade Referenced {}");
    let (bundle, evaluated, child, parent) = decide_delete(&source, true, true, true);
    assert_eq!(
        evaluated.outcome().outcome_id(),
        outcome_id(command(&bundle, "DeleteParents"), "Deleted")
    );
    let deletes = evaluated
        .mutations()
        .iter()
        .filter(|change| change.is_delete())
        .map(EntityMutation::target)
        .collect::<Vec<_>>();
    assert_eq!(deletes, [&child, &parent]);
}

fn decide_delete(
    source: &str,
    selected: bool,
    covered: bool,
    cascade: bool,
) -> (
    ContractBundle,
    riffdb_storage_api::EvaluatedCommand,
    EntityTarget,
    EntityTarget,
) {
    let bundle = compile_contract_source(source).unwrap();
    let plan = command(&bundle, "DeleteParents");
    let tenant = CanonicalValue::Uuid([0x81; 16]);
    let parent_id = CanonicalValue::Uuid([0x82; 16]);
    let child_id = CanonicalValue::Uuid([0x83; 16]);
    let input = input_record(
        plan.input().record(),
        [
            ("request_id", CanonicalValue::Uuid([0x84; 16])),
            ("tenant_id", tenant.clone()),
            (
                "parent_ids",
                CanonicalValue::list(vec![parent_id.clone()]).unwrap(),
            ),
        ],
    );
    let facts = derive_input_command_facts(plan, input.clone()).unwrap();
    let bind = facts
        .binding_plan_indices()
        .iter()
        .zip(facts.binding_entity_keys());
    let observations = bind
        .map(|(index, key)| {
            let entity = bundle
                .schema()
                .entity(plan.bindings()[*index as usize].entity_type())
                .unwrap();
            let target = EntityTarget::new(entity.id(), key.clone()).unwrap();
            let values = if entity.name() == "Marker" {
                input_record(
                    entity.record(),
                    [
                        ("tenant_id", tenant.clone()),
                        ("parent_id", parent_id.clone()),
                        ("active", CanonicalValue::Bool(selected)),
                    ],
                )
            } else {
                input_record(
                    entity.record(),
                    [
                        ("tenant_id", tenant.clone()),
                        ("parent_id", parent_id.clone()),
                    ],
                )
            };
            EntityObservation::Present(stored_record(&bundle, plan, target, values))
        })
        .collect::<Vec<_>>();

    let find_entity = |name| {
        bundle
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == name)
            .unwrap()
    };
    let child_entity = find_entity("Child");
    let parent_entity = find_entity("Parent");
    let key = child_entity
        .primary_key()
        .encode_entity(&[tenant.clone(), parent_id.clone(), child_id.clone()])
        .unwrap();
    let child = EntityTarget::new(child_entity.id(), key.clone()).unwrap();
    let parent = EntityTarget::new(
        parent_entity.id(),
        parent_entity
            .primary_key()
            .encode_entity(&[tenant.clone(), parent_id.clone()])
            .unwrap(),
    )
    .unwrap();
    let index = &child_entity.indexes()[0];
    let mut prefix = IndexRangePrefixBuilder::new(index.id());
    prefix.push_uuid(&[0x81; 16]).unwrap();
    prefix.push_uuid(&[0x82; 16]).unwrap();
    let child_owner = bundle
        .schema()
        .aggregate_for_entity(child_entity.id())
        .unwrap();
    let child_partition = bundle
        .schema()
        .rebind_partition_key(facts.partition_key(), child_owner.id())
        .unwrap();
    let range = IndexRangeTarget::new(child_partition, prefix.finish());
    let entries = if covered {
        let index_key = index
            .key_schema()
            .encode_index(&[tenant.clone(), parent_id.clone()], key)
            .unwrap();
        vec![
            IndexRangeEntry::new(index.id(), index_key, CanonicalRecord::new(vec![]).unwrap())
                .unwrap(),
        ]
    } else {
        vec![]
    };
    let predecessors = if cascade && covered {
        vec![EntityObservation::Present(stored_record(
            &bundle,
            plan,
            child.clone(),
            input_record(
                child_entity.record(),
                [
                    ("tenant_id", tenant),
                    ("parent_id", parent_id),
                    ("child_id", child_id),
                ],
            ),
        ))]
    } else {
        vec![]
    };
    let request = SnapshotRequest::new_with_cascade(
        plan_ref(&bundle, plan),
        observations
            .iter()
            .map(|row| row.target().clone())
            .collect(),
        vec![],
        predecessors
            .iter()
            .map(|row| row.target().clone())
            .collect(),
        vec![(range.clone(), if cascade { 3 } else { 1 })],
    )
    .unwrap();
    let snapshot = ReadSnapshot::new_with_cascade(
        &request,
        None,
        observations,
        vec![],
        predecessors,
        vec![
            IndexRangeObservation::new(
                range,
                riffdb_storage_api::IndexEpochPosition::BeforeFirst,
                entries,
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let context = context(
        &bundle,
        plan,
        &input,
        LogicalTime::new(Timestamp::new(1, 0).unwrap()),
    );
    let ExecutionResult::CommitRequired(evaluated) =
        execute_command(&bundle, &input, &snapshot, &context, EvaluationBudget::v1()).unwrap()
    else {
        panic!("a bulk decision requires a committed outcome");
    };
    (bundle, evaluated, child, parent)
}
