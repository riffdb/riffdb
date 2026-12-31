//! Adapter-shaped positive corpus for ADR-0107 bounded collection plans.

use riffdb_contract_compiler::compile_contract_source;

// req: BLK-016, BLK-018
#[test]
fn adapter_collection_sources_compile_to_one_bounded_v5_plan() {
    for (name, source) in [
        (
            "openfga",
            include_str!("../../../fixtures/contracts/bulk/openfga-tuples.riff"),
        ),
        (
            "mlflow",
            include_str!("../../../fixtures/contracts/bulk/mlflow-metrics.riff"),
        ),
        (
            "payload",
            include_str!("../../../fixtures/contracts/bulk/payload-document-graph.riff"),
        ),
        (
            "woodpecker",
            include_str!("../../../fixtures/contracts/bulk/woodpecker-pipeline-steps.riff"),
        ),
    ] {
        let bundle = compile_contract_source(source).unwrap_or_else(|error| {
            panic!("{name} bounded collection source must compile: {error}")
        });
        assert_eq!(bundle.ir_version(), 25, "{name}");
        assert_eq!(bundle.commands().len(), 1, "{name}");
        let expansion = bundle.commands()[0]
            .collection_expansion()
            .unwrap_or_else(|| panic!("{name} collection expansion"));
        assert!(expansion.maximum_elements() <= 128, "{name}");
        assert!(
            expansion
                .maximum_elements()
                .checked_mul(expansion.binding_count())
                .is_some_and(|instances| instances <= 256),
            "{name}"
        );
    }
}

// req: BLK-022, BLK-023
#[test]
fn neutral_index_rich_hundred_element_command_passes_correlated_budgets() {
    let source = include_str!("../../../fixtures/contracts/bulk/indexed-mutations.riff");
    let bundle =
        compile_contract_source(source).expect("neutral index-rich collection source must compile");
    let plan = bundle
        .commands()
        .iter()
        .find(|plan| plan.name() == "ApplyIndexedMutations")
        .expect("indexed mutation plan");
    let expansion = plan.collection_expansion().expect("collection expansion");

    assert_eq!(expansion.maximum_elements(), 100);
    assert_eq!(expansion.maximum_aggregate_element_bytes(), Some(900_000));
    assert_eq!(bundle.ir_version(), 25);
}

#[test]
fn bulk_command_constant_literal_assignment_charges_encoded_constant_bytes() {
    // LogBatch-shaped bulk command: 1,000 rows assigning "" to a string<8000> field
    // (previously charged 8,000 * 1,000 * 2 = 16 MiB and failed RDB-C020).
    let log_batch_create = r#"
contract MlflowLogBatch version 1 {
  entity Run {
    key (org_id: uuid, run_id: uuid)
    field active: bool
  }

  entity MetricEntry {
    key (org_id: uuid, run_id: uuid, seq: u64)
    field key_name: string<256>
    field val_text: string<256>
    field error_message: string<8000>
  }

  entity MetricItem {
    key (org_id: uuid, run_id: uuid, seq: u64)
    field key_name: string<256>
    field val_text: string<256>
  }

  event MetricLogged {
    org_id: uuid
    run_id: uuid
    seq: u64
    note: string<8000>
  }

  aggregate Runs {
    root Run
    child MetricEntry
    child MetricItem
    partition_by org_id
    conflict_key (org_id, run_id)
  }

  bulk command LogBatch {
    input request_id: string<128>
    input org_id: uuid
    input run_id: uuid
    input items: list<MetricItem, 1..1000> aggregate_bytes <= 262144
    idempotency_key request_id

    for item in items {
      create MetricEntry(org_id, run_id, item.seq) as entry else DuplicateMetric {}
      set entry.key_name = item.key_name
      set entry.val_text = item.val_text
      set entry.error_message = ""
      emit MetricLogged {
        org_id: org_id,
        run_id: run_id,
        seq: item.seq,
        note: ""
      }
    }
    return Logged {}
  }
}
"#;
    let bundle = compile_contract_source(log_batch_create)
        .expect("1,000-row bulk command assigning \"\" to string<8000> must fit within 4 MiB");
    assert_eq!(bundle.commands().len(), 1);

    // Unconditionally overwriting a string<8000> field with "" in `init_or_mutate`
    // also charges the constant bytes rather than 8,000 bytes.
    let log_batch_init_set = log_batch_create
        .replace(
            "create MetricEntry(org_id, run_id, item.seq) as entry else DuplicateMetric {}",
            "init_or_mutate MetricEntry(org_id, run_id, item.seq) as entry initialize {\n        key_name: \"\",\n        val_text: \"\",\n        error_message: \"\",\n      }",
        )
        .replace("set entry.key_name = item.key_name", "overwrite entry.key_name = item.key_name")
        .replace("set entry.val_text = item.val_text", "overwrite entry.val_text = item.val_text")
        .replace("set entry.error_message = \"\"", "overwrite entry.error_message = \"\"");
    compile_contract_source(&log_batch_init_set)
        .expect("init_or_mutate with unconditional overwrite = \"\" must fit within 4 MiB");

    // Safety guard: an `init_or_mutate` that sets `error_message: ""` ONLY in `initialize`
    // (without overwriting an already-existing row's potentially 8,000-byte value) MUST
    // still charge `maximum_typed_value_bytes` and fail RDB-C020.
    let unoverwritten_init = log_batch_init_set.replace("overwrite entry.error_message = \"\"", "");
    let err = compile_contract_source(&unoverwritten_init)
        .expect_err("unoverwritten InitOrMutate string<8000> field must still be rejected");
    assert!(
        err.to_string().contains("RDB-C020"),
        "expected RDB-C020 for unoverwritten string<8000>, got: {err}"
    );
}
