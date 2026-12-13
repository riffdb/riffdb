//! Bounded contract generator and committed real-world fixtures for `ADR-0428`
//! decision 7.1.
//!
//! Covers:
//! - Committed fixtures: `DocumentAccess`, `Better Auth`, and `MLflow`.
//! - Deterministic `proptest`-driven bounded contract generator (`failure_persistence: None`)
//!   producing contracts + query modules + reactive modules covering every rule
//!   form (`principal.id`, `principal.fact`, boolean combinations, `exists`
//!   relationship probes on wide keys), aligned and unaligned indexes, indexed
//!   selectors, `delete_policy cascade`, anchored and unanchored events,
//!   projections, text and vector productions, and live queries.

use std::fs;
use std::path::Path;

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config as ProptestConfig, RngAlgorithm, TestRng, TestRunner};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_query_compiler::{compile_operational_query_family, compile_query};
use riffdb_query_ir::SymbolicCatalog;
use riffdb_riffql_syntax::parse_query;

use crate::TestResult;

/// Rule shape selected by the bounded contract generator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GeneratedRuleForm {
    /// `owner_id == principal.id`
    PrincipalId,
    /// `owner_id == principal.id || group_id in principal.fact.group_ids`
    PrincipalIdOrFact,
    /// `owner_id == principal.id || exists ItemGrant.by_item(org_id, item_id)`
    PrincipalIdOrExists,
    /// `(owner_id == principal.id && !archived) || group_id in principal.fact.group_ids`
    BooleanAndFact,
}

/// One generated contract specification for a fixed seed.
#[derive(Clone, Debug)]
pub(crate) struct GeneratedContractSpec {
    pub(crate) seed: u64,
    pub(crate) rule_form: GeneratedRuleForm,
    pub(crate) aligned_index: bool,
    pub(crate) include_cascade: bool,
    pub(crate) include_selector: bool,
    pub(crate) include_text_and_vector: bool,
    pub(crate) hidden_count_a: usize,
    pub(crate) hidden_count_b: usize,
    pub(crate) hidden_payload_len_b: usize,
    pub(crate) colliding_sort_keys: bool,
}

/// Compiled contract + query module + reactive module bundle emitted for a seed.
#[derive(Clone, Debug)]
pub(crate) struct GeneratedContractArtifacts {
    pub(crate) contract_source: String,
    pub(crate) query_module_name: String,
    pub(crate) query_sources: Vec<(String, String)>,
    pub(crate) reactive_source: String,
}

fn spec_strategy(seed: u64) -> impl Strategy<Value = GeneratedContractSpec> {
    (
        prop_oneof![
            Just(GeneratedRuleForm::PrincipalId),
            Just(GeneratedRuleForm::PrincipalIdOrFact),
            Just(GeneratedRuleForm::PrincipalIdOrExists),
            Just(GeneratedRuleForm::BooleanAndFact),
        ],
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        0_usize..=2,
        1_usize..=6,
        prop_oneof![Just(1_usize), Just(32_usize), Just(2048_usize)],
        any::<bool>(),
    )
        .prop_map(
            move |(
                rule_form,
                aligned_index,
                include_cascade,
                include_selector,
                include_text_and_vector,
                hidden_count_a,
                extra_b,
                hidden_payload_len_b,
                colliding_sort_keys,
            )| {
                let hidden_count_b = hidden_count_a + extra_b;
                GeneratedContractSpec {
                    seed,
                    rule_form,
                    aligned_index,
                    include_cascade,
                    include_selector,
                    include_text_and_vector,
                    hidden_count_a,
                    hidden_count_b,
                    hidden_payload_len_b,
                    colliding_sort_keys,
                }
            },
        )
}

/// Deterministically generates a `GeneratedContractSpec` from a fixed `seed`
/// using `proptest` with `failure_persistence: None` (`ADR-0428` decision 7.6).
pub(crate) fn generate_spec_for_seed(seed: u64) -> TestResult<GeneratedContractSpec> {
    let config = ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    let mut seed_bytes = [0_u8; 32];
    let mut s = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    for chunk in seed_bytes.chunks_exact_mut(8) {
        s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = s;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        chunk.copy_from_slice(&(z ^ (z >> 31)).to_be_bytes());
    }
    let rng = TestRng::from_seed(RngAlgorithm::ChaCha, &seed_bytes);
    let mut runner = TestRunner::new_with_rng(config, rng);
    let tree = spec_strategy(seed)
        .new_tree(&mut runner)
        .map_err(|reason| format!("proptest spec generation failed: {reason}"))?;
    Ok(tree.current())
}

/// Emits a complete RiffDB contract, query module, and reactive module from `spec`.
pub(crate) fn render_generated_contract(
    spec: &GeneratedContractSpec,
) -> GeneratedContractArtifacts {
    let lineage = format!("NoninterferenceGenS{}", spec.seed);
    let read_rule = match spec.rule_form {
        GeneratedRuleForm::PrincipalId => "owner_id == principal.id",
        GeneratedRuleForm::PrincipalIdOrFact => {
            "owner_id == principal.id || group_id in principal.fact.group_ids"
        }
        GeneratedRuleForm::PrincipalIdOrExists => {
            "owner_id == principal.id || exists ItemGrant.by_item_grantee(org_id, item_id, principal.id)"
        }
        GeneratedRuleForm::BooleanAndFact => {
            "(owner_id == principal.id && archived == false) || group_id in principal.fact.group_ids"
        }
    };

    let item_index = if spec.aligned_index {
        "index by_owner_item (org_id, owner_id, item_id)\n    index by_score (org_id, score, item_id)"
    } else {
        "index by_item (org_id, item_id)\n    index by_score (org_id, score, item_id)"
    };

    let text_and_vector_fields = if spec.include_text_and_vector {
        r#"
    index by_title (org_id, title, item_id) text_key(title, binary_utf8_v1)
    vector_field embedding(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)"#
    } else {
        ""
    };

    let cascade_delete_policy = if spec.include_cascade {
        r#"
    delete_policy cascade {
      relationship ItemChild.child_of_item using ItemChild.by_parent maximum 4
    }"#
    } else {
        "\n    delete_policy no_inbound"
    };

    let cascade_entities_and_commands = if spec.include_cascade {
        r#"
  entity ItemChild {
    key (org_id: uuid, item_id: u64, child_id: u64)
    field owner_id: uuid
    field note: string<128>
    index by_parent (org_id, item_id)
    reference child_of_item (org_id, item_id) -> Item(org_id, item_id)
    delete_policy no_inbound
  }

  row policy ItemChildAccess on ItemChild {
    allow read when owner_id == principal.id
    allow create when true
    allow delete when owner_id == principal.id
  }

  command CreateItemChild {
    input request_key: string<128>
    input org_id: uuid
    input item_id: u64
    input child_id: u64
    input owner_id: uuid
    input note: string<128>
    idempotency_key request_key
    read Item(org_id, item_id) as parent else ParentMissing {}
    create ItemChild(org_id, item_id, child_id) as item_child else ChildExists {}
    set item_child.owner_id = owner_id
    set item_child.note = note
    return ChildCreated { child_id: item_child.child_id }
  }
"#
    } else {
        ""
    };

    let aggregate_children = if spec.include_cascade {
        "    child ItemGrant\n    child ItemChild"
    } else {
        "    child ItemGrant"
    };

    let selector_block = if spec.include_selector {
        r#"
  entity WorkSlot {
    key (org_id: uuid, slot_id: u64)
    field owner_id: uuid
    field available: bool
    index by_available (org_id, available, slot_id)
  }

  aggregate WorkSlots {
    root WorkSlot
    partition_by org_id
    conflict_key (org_id)
  }

  row policy WorkSlotAccess on WorkSlot {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateWorkSlot {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: u64
    input owner_id: uuid
    idempotency_key request_key
    create WorkSlot(org_id, slot_id) as slot else SlotExists {}
    set slot.owner_id = owner_id
    set slot.available = true
    return SlotCreated { slot_id: slot.slot_id }
  }

  command ClaimNextWorkSlot {
    input request_key: string<128>
    input org_id: uuid
    idempotency_key request_key
    mutate first WorkSlot.by_available(org_id, true) as slot else NoSlot {}
    require free: slot.available else NoSlot {}
    set slot.available = false checked_by free
    return SlotClaimed { slot_id: slot.slot_id }
  }
"#
    } else {
        ""
    };

    let delete_command = if spec.include_cascade {
        r#"  bulk command DeleteItems {
    input request_key: string<128>
    input org_id: uuid
    input item_ids: list<u64, 1..4>
    idempotency_key request_key
    for item_id in item_ids {
      delete Item(org_id, item_id) as item else ItemMissing {}
        cascade CascadeLimitExceeded {}
    }
    return ItemDeleted {}
  }"#
    } else {
        r#"  command DeleteItem {
    input request_key: string<128>
    input org_id: uuid
    input item_id: u64
    idempotency_key request_key
    delete Item(org_id, item_id) as item else ItemMissing {}
    return ItemDeleted { item_id: item.item_id }
  }"#
    };

    let create_item_vector_inputs = if spec.include_text_and_vector {
        "\n    input embedding: vector<4>\n    input submitted_model: string<128>\n    input submitted_version: string<128>"
    } else {
        ""
    };
    let create_item_vector_embed = if spec.include_text_and_vector {
        "\n    embed item.embedding = embedding from (submitted_model, submitted_version)"
    } else {
        ""
    };

    let contract_source = format!(
        r#"contract {lineage} version 1 {{
  principal fact group_ids: list<uuid, 16>

  entity Item {{
    key (org_id: uuid, item_id: u64)
    field owner_id: uuid
    field group_id: optional<uuid>
    field archived: bool
    field score: i64
    field title: string<128>
    field payload: string<4096>
    {item_index}{text_and_vector_fields}{cascade_delete_policy}
  }}

  entity ItemGrant {{
    key (org_id: uuid, item_id: u64, grantee_id: uuid)
    index by_item_grantee (org_id, item_id, grantee_id)
    delete_policy no_inbound
  }}

  aggregate Items {{
    root Item
{aggregate_children}
    partition_by org_id
    conflict_key (org_id)
  }}

  row policy ItemAccess on Item {{
    allow read when {read_rule}
    allow create when true
    allow update when owner_id == principal.id
    allow delete when owner_id == principal.id
  }}

  row policy ItemGrantAccess on ItemGrant {{
    allow read when grantee_id == principal.id
    allow create when true
    allow delete when grantee_id == principal.id
  }}

  entity PublicEntry {{
    key (org_id: uuid, entry_id: u64)
    field score: i64
  }}

  aggregate PublicEntries {{
    root PublicEntry
    partition_by org_id
    conflict_key (org_id)
  }}

  event ItemRecorded {{
    partition_by (org_id)
    policy_anchor current Item(org_id: org_id, item_id: item_id)
    org_id: uuid
    item_id: u64
    score: i64
  }}

  event PublicRecorded {{
    partition_by (org_id)
    org_id: uuid
    score: i64
  }}

  columnar_projection item_metrics {{
    source entity Item
    fields (score)
  }}

  projection PublicTotals {{
    source event PublicRecorded
    key (org_id)
    measure total = sum(score)
    frontier transactionally_ordered
  }}

  command CreateItem {{
    input request_key: string<128>
    input org_id: uuid
    input item_id: u64
    input owner_id: uuid
    input group_id: optional<uuid>
    input score: i64
    input title: string<128>
    input payload: string<4096>{create_item_vector_inputs}
    idempotency_key request_key
    create Item(org_id, item_id) as item else ItemExists {{}}
    set item.owner_id = owner_id
    set item.group_id = group_id
    set item.archived = false
    set item.score = score
    set item.title = title
    set item.payload = payload{create_item_vector_embed}
    emit ItemRecorded {{ org_id: org_id, item_id: item_id, score: score }}
    return ItemCreated {{ item_id: item.item_id, title: item.title }}
  }}

  command ReadItem {{
    input org_id: uuid
    input item_id: u64
    read Item(org_id, item_id) as item else ItemMissing {{}}
    return ItemFound {{ item_id: item.item_id, score: item.score, title: item.title }}
  }}

{delete_command}

  command RecordPublic {{
    input request_key: string<128>
    input org_id: uuid
    input entry_id: u64
    input score: i64
    idempotency_key request_key
    create PublicEntry(org_id, entry_id) as entry else EntryExists {{}}
    set entry.score = score
    emit PublicRecorded {{ org_id: org_id, score: score }}
    return PublicDone {{ score: score }}
  }}

  command GrantItemAccess {{
    input request_key: string<128>
    input org_id: uuid
    input item_id: u64
    input grantee_id: uuid
    idempotency_key request_key
    create ItemGrant(org_id, item_id, grantee_id) as grant else GrantExists {{}}
    return GrantCreated {{ grantee_id: grant.grantee_id }}
  }}
{cascade_entities_and_commands}{selector_block}}}
"#
    );

    let list_query = r#"query ListItemsByScore($org_id: Item.org_id) {
    many items from Item
        where org_id == $org_id
        order by score asc, item_id asc
        take 2

    return Found {
        items: items { item_id score title }
    }

    outcomes Found
}
"#
    .to_owned();

    let get_query = r#"query GetItem(
    $org_id: Item.org_id,
    $item_id: Item.item_id,
) {
    one item from Item
        where org_id == $org_id
          && item_id == $item_id
        else NotFound

    return Found {
        item: item { item_id score title }
    }

    outcomes Found | NotFound
}
"#
    .to_owned();

    let mut query_sources = vec![
        ("ListItemsByScore".to_owned(), list_query),
        ("GetItem".to_owned(), get_query),
    ];

    if spec.include_text_and_vector {
        let search_query = r#"query SearchItemTitles(
    $org_id: Item.org_id,
    $title_prefix: Item.title,
) {
    many items from Item
        where org_id == $org_id
          && title prefix $title_prefix
        order by title asc, item_id asc
        take 16

    return Found {
        items: items { item_id title }
    }

    outcomes Found
}
"#
        .to_owned();
        query_sources.push(("SearchItemTitles".to_owned(), search_query));
    }

    let reactive_source = r#"reactive ItemActivity version 1 {
  watch ItemListWatch(
    $org_id: Item.org_id
  ) query ListItemsByScore updates reset;
  stream ItemEvents($org_id: Item.org_id) {
    partition (org_id = $org_id);
    event ItemRecorded select (org_id, item_id, score);
  }
}
"#
    .to_owned();

    GeneratedContractArtifacts {
        contract_source,
        query_module_name: "ItemQueries".to_owned(),
        query_sources,
        reactive_source,
    }
}

/// Verifies all 3 committed real-world fixtures (`DocumentAccess`, `Better Auth`,
/// `MLflow`) and a fixed bank of generated seeds compile cleanly.
pub(crate) fn verify_committed_fixtures_and_generator(repo_root: &Path) -> TestResult<()> {
    // 1. Committed fixtures compile cleanly.
    for (label, rel) in [
        (
            "DocumentAccess",
            "fixtures/adapters/row-policy-conformance/riffdb/contract.riff",
        ),
        ("Better Auth", "fixtures/adapters/better-auth/contract.riff"),
        ("MLflow", "fixtures/adapters/mlflow/contract.riff"),
    ] {
        let source = fs::read_to_string(repo_root.join(rel))?;
        compile_contract_source(&source).map_err(|err| {
            format!("committed fixture `{label}` ({rel}) failed to compile: {err:?}")
        })?;
    }

    // 2. Fixed-seed generator covers every rule form, aligned & unaligned indexes,
    //    cascades, selectors, text & vector productions, projections, and live queries.
    let mut seen_rules = std::collections::BTreeSet::new();
    let mut seen_aligned = [false; 2];
    let mut seen_cascade = false;
    let mut seen_selector = false;
    let mut seen_text_vector = false;

    for seed in 1_u64..=12 {
        let spec = generate_spec_for_seed(seed)?;
        let artifacts = render_generated_contract(&spec);
        let bundle = compile_contract_source(&artifacts.contract_source).map_err(|err| {
            format!(
                "generated contract for seed {seed} failed to compile:\n{err:?}\n{}",
                artifacts.contract_source
            )
        })?;
        let catalog = SymbolicCatalog::from_bundle(&bundle)
            .map_err(|err| format!("catalog for seed {seed}: {err:?}"))?;
        for (qname, qsrc) in &artifacts.query_sources {
            if qsrc.trim_start().starts_with("projected query") {
                continue;
            }
            let parsed = parse_query(qsrc)
                .map_err(|err| format!("parse query {qname} (seed {seed}): {err:?}"))?;
            if compile_query(&parsed, &catalog).is_err() {
                compile_operational_query_family(&parsed, &catalog)
                    .map_err(|err| format!("compile query {qname} (seed {seed}): {err:?}"))?;
            }
        }
        seen_rules.insert(format!("{:?}", spec.rule_form));
        seen_aligned[usize::from(spec.aligned_index)] = true;
        seen_cascade |= spec.include_cascade;
        seen_selector |= spec.include_selector;
        seen_text_vector |= spec.include_text_and_vector;
    }

    if seen_rules.len() < 4
        || !seen_aligned[0]
        || !seen_aligned[1]
        || !seen_cascade
        || !seen_selector
        || !seen_text_vector
    {
        return Err(format!(
            "fixed seed bank did not cover every required generator axis: rules={seen_rules:?}, aligned={seen_aligned:?}, cascade={seen_cascade}, selector={seen_selector}, text_vector={seen_text_vector}"
        )
        .into());
    }
    Ok(())
}
