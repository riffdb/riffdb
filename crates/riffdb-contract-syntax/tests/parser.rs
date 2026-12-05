//! Parser corpus, AST, diagnostic, and safety-bound tests.

use proptest::prelude::*;
use riffdb_contract_syntax::ast::{
    BinaryOperator, Binding, CommandKind, DecisionAction, Declaration, DeletePolicyDeclaration,
    Effect, EntityItem, Expression, Literal, RowPolicyExpression, RowPolicyOperation,
    ServiceValueKind, TypeExpression,
};
use riffdb_contract_syntax::diagnostic::SyntaxDiagnosticCode;
use riffdb_contract_syntax::limits::{MAX_EXPECTED_TOKENS, MAX_SYNTAX_DIAGNOSTICS};
use riffdb_contract_syntax::span::Span;
use riffdb_contract_syntax::{parse_contract, parse_contract_bytes};
use std::fmt::Write as _;

const LEGAL_SPEND: &str = include_str!("../../../contracts/parser-fixtures/valid/legal_spend.riff");
const FULL_SURFACE: &str =
    include_str!("../../../contracts/parser-fixtures/valid/full_surface.riff");
const RELATIONSHIPS: &str =
    include_str!("../../../contracts/parser-fixtures/valid/relationships.riff");
const SPEC: &str = include_str!("../../../SPEC.md");
const WORKFLOW_SURFACE: &str =
    include_str!("../../../fixtures/workflows/compiler/valid/workflow_surface.riff");
const ROW_POLICY_SURFACE: &str =
    include_str!("../../../fixtures/compiler/row-policy/valid/document-access.riff");

#[test]
fn parses_sealed_decisions_in_ordinary_and_bulk_commands_with_exact_spans() {
    let source = r#"
contract SealedTransition version 1 {
  entity State {
    key (tenant_id: uuid, state_id: uuid)
    field active: bool
    field revision: u64
  }
  command PutOne {
    input request_id: uuid
    input tenant_id: uuid
    input state_id: uuid
    idempotency_key request_id
    observe_or_initialize State(tenant_id, state_id) as state initialize {
      active: false,
      revision: 0,
    }
    decide state {
      when state.active == false => apply {
        set state.active = true
        set state.revision = state.revision + 1
      }
      when state.active == true => no_effect
      else => reject StateConflict { state_id: state_id }
    }
    return Written {}
  }
  bulk command PutMany {
    input request_id: uuid
    input states: list<State, 1..100>
    idempotency_key request_id
    for state_input in states {
      observe_or_initialize State(state_input.tenant_id, state_input.state_id) as state initialize {
        active: false,
        revision: 0,
      }
      decide state {
        when state.active == false => apply {
          set state.active = true
          set state.revision = state.revision + 1
        }
        else => no_effect
      }
    }
    return Written {}
  }
}
"#;

    let document = parse_contract(source).expect("sealed decisions parse");
    let Declaration::Command(ordinary) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be an ordinary command");
    };
    assert!(ordinary.bindings.is_empty());
    assert_eq!(ordinary.decisions.len(), 1);
    let decision = &ordinary.decisions[0];
    assert_eq!(decision.value.binding.binding.value, "state");
    assert_eq!(decision.value.subject.value, "state");
    assert_eq!(decision.value.when_arms.len(), 2);
    assert!(matches!(
        decision.value.when_arms[0].value.action.value,
        DecisionAction::Apply { .. }
    ));
    assert!(matches!(
        decision.value.when_arms[1].value.action.value,
        DecisionAction::NoEffect
    ));
    assert!(matches!(
        decision.value.else_action.value,
        DecisionAction::Reject(_)
    ));
    assert_eq!(
        decision.span.start() as usize,
        source
            .find("observe_or_initialize")
            .expect("decision source")
    );
    assert_eq!(
        decision.value.when_arms[0].span.start() as usize,
        source.find("when state.active").expect("first arm source")
    );

    let Declaration::Command(bulk) = &document.contract.value.declarations[2].value else {
        panic!("third declaration must be a bulk command");
    };
    let iteration = bulk.bulk_iteration.as_ref().expect("bulk iteration");
    assert!(iteration.value.bindings.is_empty());
    assert_eq!(iteration.value.decisions.len(), 1);
    assert!(matches!(
        iteration.value.decisions[0].value.else_action.value,
        DecisionAction::NoEffect
    ));
}

#[test]
fn sealed_decisions_accept_eight_when_arms_and_reject_the_ninth() {
    fn contract_with_arms(arm_count: usize) -> String {
        let arms = (0..arm_count)
            .map(|_| "when state.active == false => no_effect")
            .collect::<Vec<_>>()
            .join("\n");
        format!(
            r#"
contract DecisionBound version 1 {{
  entity State {{
    key (state_id: uuid)
    field active: bool
  }}
  command Decide {{
    input request_id: uuid
    input state_id: uuid
    idempotency_key request_id
    observe_or_initialize State(state_id) as state initialize {{ active: false }}
    decide state {{
      {arms}
      else => no_effect
    }}
    return Decided {{}}
  }}
}}
"#
        )
    }

    parse_contract(&contract_with_arms(8)).expect("eight decision arms are valid");
    let diagnostics =
        parse_contract(&contract_with_arms(9)).expect_err("nine decision arms exceed the bound");
    assert_eq!(
        diagnostics.as_slice()[0].code(),
        SyntaxDiagnosticCode::CollectionLimit
    );
}

#[test]
fn sealed_decisions_require_a_when_and_a_total_else_arm() {
    for body in [
        "else => no_effect",
        "when state.active == false => no_effect",
    ] {
        let source = format!(
            r#"
contract DecisionShape version 1 {{
  entity State {{ key (state_id: uuid) field active: bool }}
  command Decide {{
    input request_id: uuid
    input state_id: uuid
    idempotency_key request_id
    observe_or_initialize State(state_id) as state initialize {{ active: false }}
    decide state {{ {body} }}
    return Decided {{}}
  }}
}}
"#
        );
        parse_contract(&source).expect_err("a decision requires when arms and an else arm");
    }
}

// req: BLK-036, BLK-042
#[test]
fn parses_initialized_mutable_bindings_in_ordinary_and_bulk_commands() {
    let source = r#"
contract InitializedTransition version 1 {
  entity State {
    key (tenant_id: uuid, state_id: uuid)
    field active: bool
    field revision: u64
    field payload: bytes<64>
  }
  command PutOne {
    input request_id: uuid
    input tenant_id: uuid
    input state_id: uuid
    input payload: bytes<64>
    idempotency_key request_id
    init_or_mutate State(tenant_id, state_id) as state initialize {
      active: false,
      revision: 0,
    }
    require current_revision: state.revision == 0 else Changed {}
    set state.active = true
    set state.payload = payload
    set state.revision = state.revision + 1
    return Written {}
  }
  bulk command PutMany {
    input request_id: uuid
    input states: list<State, 1..100>
    idempotency_key request_id
    for state_input in states {
      init_or_mutate State(state_input.tenant_id, state_input.state_id) as state initialize {
        active: false,
        revision: 0,
      }
      require current_revision: state.revision == 0 else Changed {}
      set state.active = true
      set state.payload = state_input.payload
      set state.revision = state.revision + 1
    }
    return Written {}
  }
}
"#;

    let document = parse_contract(source).expect("initialized mutable bindings parse");
    let Declaration::Command(ordinary) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be an ordinary command");
    };
    assert_eq!(ordinary.bindings.len(), 1);
    let Declaration::Command(bulk) = &document.contract.value.declarations[2].value else {
        panic!("third declaration must be a bulk command");
    };
    assert_eq!(
        bulk.bulk_iteration
            .as_ref()
            .expect("bulk iteration")
            .value
            .bindings
            .len(),
        1
    );
}

#[test]
fn parses_one_explicit_bulk_iteration_and_checked_delete_with_exact_spans() {
    let source = r#"
contract BulkSurface version 1 {
  entity Item {
    key (tenant_id: uuid, item_id: uuid)
    field value: u64
  }
  bulk command ReplaceItems {
    input tenant_id: uuid
    input item_ids: list<uuid, 1..256>
    idempotency_key tenant_id
    for item_id in item_ids {
      delete Item(tenant_id, item_id) as item else Missing { item_id: item_id }
    }
    return Replaced {}
  }
}
"#;
    let document = parse_contract(source).expect("bulk surface parses");
    let Declaration::Command(command) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be bulk command");
    };
    assert_eq!(command.kind, CommandKind::Bulk);
    let iteration = command.bulk_iteration.as_ref().expect("one iteration");
    assert_eq!(iteration.value.element.value, "item_id");
    assert_eq!(iteration.value.collection.value, "item_ids");
    assert!(matches!(
        iteration.value.bindings[0].value,
        Binding::Delete(_)
    ));
    assert_eq!(
        iteration.span.start() as usize,
        source.find("for item_id").expect("iteration source")
    );
    let TypeExpression::List {
        minimum, maximum, ..
    } = &command.inputs[1].value.field.ty.value
    else {
        panic!("second input must be the bounded collection");
    };
    assert_eq!(
        minimum.as_ref().map(|value| value.value.as_str()),
        Some("1")
    );
    assert_eq!(maximum.value, "256");
    // Each bound of the one `1..256` token is spanned by its own digits.
    let range = source.find("1..256").expect("list range");
    let minimum = minimum.as_ref().expect("minimum bound");
    assert_eq!(
        (minimum.span.start() as usize, minimum.span.end() as usize),
        (range, range + 1)
    );
    assert_eq!(
        (maximum.span.start() as usize, maximum.span.end() as usize),
        (range + 3, range + 6)
    );
}

// req: BLK-015
#[test]
fn parses_one_aggregate_collection_byte_constraint() {
    let source = r#"
contract AggregateBudget version 1 {
  entity Mutation {
    key (tenant_id: uuid, mutation_id: uuid)
    field context: bytes<524288>
  }
  bulk command WriteMutations {
    input request_id: uuid
    input mutations: list<Mutation, 1..100> aggregate_bytes <= 7000000
    idempotency_key request_id
    for mutation in mutations {
      create Mutation(mutation.tenant_id, mutation.mutation_id) as row else Exists {}
      set row.context = mutation.context
    }
    return Written {}
  }
}
"#;
    let document = parse_contract(source).expect("aggregate byte constraint parses");
    let Declaration::Command(command) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be bulk command");
    };
    let bound = command.inputs[1]
        .value
        .aggregate_bytes
        .as_ref()
        .expect("aggregate byte bound");
    assert_eq!(bound.value, "7000000");
    assert_eq!(
        bound.span.start() as usize,
        source.find("7000000").expect("bound source")
    );
}

// req: BLK-015
#[test]
fn aggregate_collection_byte_constraint_rejects_duplicate_and_nonliteral_bounds_at_the_token() {
    let prefix = r#"
contract AggregateBudgetSyntax version 1 {
  bulk command PutRows {
    input request_id: uuid
    input rows: list<uuid, 1..2> "#;
    let suffix = r#"
    idempotency_key request_id
    for row in rows {}
    return Written {}
  }
}
"#;

    for (clause, rejected) in [
        (
            "aggregate_bytes <= 10 aggregate_bytes <= 11",
            "aggregate_bytes",
        ),
        ("aggregate_bytes <= byte_limit", "byte_limit"),
    ] {
        let source = format!("{prefix}{clause}{suffix}");
        let diagnostics = parse_contract(&source).expect_err("invalid bound must fail");
        let diagnostic = &diagnostics.as_slice()[0];
        assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::UnexpectedToken);
        let start = source.rfind(rejected).expect("rejected source token");
        assert_eq!(
            diagnostic.span(),
            Span::new(start, start + rejected.len()).unwrap()
        );
    }
}

#[test]
fn parses_closed_reimport_commands_without_application_command_phases() {
    let source = r#"
contract PortableSessions version 1 {
  enum SessionState { Active, Revoked }
  entity Session {
    key (tenant_id: uuid, session_id: uuid)
    field state: SessionState
    field fencing_token: u64
  }
  reimport command ReconstituteSessions {
    input records: list<Session, 1..64>
    reconstitute Session from records else SessionExists {}
    return SessionsReconstituted {}
  }
}
"#;
    let document = parse_contract(source).expect("closed reimport command parses");
    let Declaration::Command(command) = &document.contract.value.declarations[2].value else {
        panic!("third declaration must be reimport command");
    };
    assert_eq!(command.kind, CommandKind::Reimport);
    let reconstitution = command
        .reconstitution
        .as_ref()
        .expect("one compiler-owned reconstitution clause");
    assert_eq!(reconstitution.value.entity.value, "Session");
    assert_eq!(reconstitution.value.source.value, "records");
    assert_eq!(
        reconstitution.value.failure.value.name.value,
        "SessionExists"
    );
    assert!(command.idempotency.is_none());
    assert!(command.bindings.is_empty());
    assert!(command.bulk_iteration.is_none());
    assert!(command.requirements.is_empty());
    assert!(command.effects.is_empty());
}

#[test]
fn parses_closed_delete_policies_and_rejects_nested_collection_expansion() {
    let source = r#"
contract DeletePolicies version 1 {
  entity Parent {
    key (tenant_id: uuid, parent_id: uuid)
    delete_policy no_inbound
  }
  entity Referenced {
    key (tenant_id: uuid, referenced_id: uuid)
    delete_policy restrict Child.by_referenced
  }
  entity Child {
    key (tenant_id: uuid, child_id: uuid)
    field referenced_id: uuid
    index by_referenced (tenant_id, referenced_id)
  }
}
"#;
    let document = parse_contract(source).expect("closed delete policies parse");
    let Declaration::Entity(parent) = &document.contract.value.declarations[0].value else {
        panic!("first declaration must be Parent");
    };
    assert!(matches!(
        parent.items[1].value,
        EntityItem::DeletePolicy(DeletePolicyDeclaration::NoInbound)
    ));
    let Declaration::Entity(referenced) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be Referenced");
    };
    let EntityItem::DeletePolicy(DeletePolicyDeclaration::Restrict {
        source_entity,
        index,
    }) = &referenced.items[1].value
    else {
        panic!("second entity must carry restrict policy");
    };
    assert_eq!(source_entity.value, "Child");
    assert_eq!(index.value, "by_referenced");

    let nested = r#"
contract NestedBulk version 1 {
  entity Row { key (tenant_id: uuid, row_id: uuid) }
  bulk command Invalid {
    input tenant_id: uuid
    input row_ids: list<uuid, 1..8>
    idempotency_key tenant_id
    for row_id in row_ids {
      for nested_id in row_ids {
        delete Row(tenant_id, nested_id) as row else Missing {}
      }
    }
    return Done {}
  }
}
"#;
    let error = parse_contract(nested).expect_err("nested expansion is not grammar");
    assert!(
        error
            .as_slice()
            .iter()
            .any(|diagnostic| diagnostic.code() == SyntaxDiagnosticCode::UnexpectedToken)
    );
}

#[test]
fn parses_exhaustive_bounded_cascade_policy_and_overflow_outcome() {
    let source = r#"
contract CascadePolicies version 1 {
  entity User {
    key (organization_id: uuid, user_id: uuid)
    delete_policy cascade {
      relationship Account.account_user using Account.by_user maximum 32
      relationship Session.session_user using Session.by_user maximum 32
    }
  }
  entity Account {
    key (organization_id: uuid, user_id: uuid, account_id: uuid)
    index by_user (organization_id, user_id)
    reference account_user (organization_id, user_id) -> User(organization_id, user_id)
  }
  entity Session {
    key (organization_id: uuid, user_id: uuid, session_id: uuid)
    index by_user (organization_id, user_id)
    reference session_user (organization_id, user_id) -> User(organization_id, user_id)
  }
  aggregate Users {
    root User
    child Account
    child Session
    partition_by organization_id
    conflict_key (organization_id)
  }
  bulk command DeleteUsers {
    input request_id: uuid
    input organization_id: uuid
    input user_ids: list<uuid, 1..3>
    idempotency_key request_id
    for user_id in user_ids {
      delete User(organization_id, user_id) as user else UserMissing {}
        cascade CascadeLimitExceeded {}
    }
    return Deleted {}
  }
}
"#;
    let document = parse_contract(source).expect("bounded cascade syntax parses");
    let Declaration::Entity(user) = &document.contract.value.declarations[0].value else {
        panic!("first declaration must be User");
    };
    let EntityItem::DeletePolicy(DeletePolicyDeclaration::Cascade { relationships }) =
        &user.items[1].value
    else {
        panic!("User must carry a cascade policy");
    };
    assert_eq!(relationships.len(), 2);
    assert_eq!(relationships[0].value.source_entity.value, "Account");
    assert_eq!(relationships[0].value.relationship.value, "account_user");
    assert_eq!(relationships[0].value.index.value, "by_user");
    assert_eq!(relationships[0].value.maximum.value, "32");

    let Declaration::Command(command) = &document.contract.value.declarations[4].value else {
        panic!("fifth declaration must be DeleteUsers");
    };
    let Binding::Delete(binding) = &command
        .bulk_iteration
        .as_ref()
        .expect("bulk iteration")
        .value
        .bindings[0]
        .value
    else {
        panic!("bulk binding must be a delete");
    };
    assert!(binding.restriction_failure.is_none());
    assert_eq!(
        binding
            .cascade_failure
            .as_ref()
            .expect("cascade overflow")
            .value
            .name
            .value,
        "CascadeLimitExceeded"
    );
}

#[test]
fn parses_principal_facts_and_closed_row_policy_rules_with_exact_spans() {
    let document = parse_contract(ROW_POLICY_SURFACE).expect("row-policy surface parses");
    let Declaration::PrincipalFact(fact) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be the principal fact");
    };
    assert_eq!(fact.name.value, "team_ids");

    let policy = document
        .contract
        .value
        .declarations
        .iter()
        .find_map(|declaration| match &declaration.value {
            Declaration::RowPolicy(policy) => Some(policy),
            _ => None,
        })
        .expect("row policy declaration");
    assert_eq!(policy.name.value, "DocumentAccess");
    assert_eq!(policy.entity.value, "Document");
    assert_eq!(policy.rules.len(), 4);
    assert_eq!(
        policy.rules[0].value.operation.value,
        RowPolicyOperation::Read
    );
    assert!(matches!(
        policy.rules[0].value.expression.value,
        RowPolicyExpression::Binary { .. }
    ));
    let start = ROW_POLICY_SURFACE
        .find("row policy DocumentAccess")
        .expect("policy source");
    assert_eq!(
        policy.name.span.start() as usize,
        start + "row policy ".len()
    );
}

#[test]
fn parses_compiler_visible_workflow_and_service_values_with_exact_spans() {
    let document = parse_contract(WORKFLOW_SURFACE).expect("workflow surface parses");
    let Declaration::Workflow(workflow) = &document.contract.value.declarations[3].value else {
        panic!("fourth declaration must be the workflow");
    };
    assert_eq!(workflow.name.value, "WorkLifecycle");
    assert_eq!(workflow.entity.value, "WorkItem");
    assert_eq!(workflow.state_field.value, "state");
    assert_eq!(workflow.transitions.len(), 2);
    assert_eq!(workflow.transitions[0].value.name.value, "Start");
    assert_eq!(
        workflow.transitions[0]
            .value
            .source_states
            .iter()
            .map(|state| state.value.as_str())
            .collect::<Vec<_>>(),
        ["Queued"]
    );
    assert_eq!(workflow.transitions[0].value.destination.value, "Running");
    let lease = workflow.lease.as_ref().expect("workflow lease");
    assert_eq!(lease.value.name.value, "execution");
    assert_eq!(lease.value.minimum_duration_seconds.value, "5");
    assert_eq!(lease.value.maximum_duration_seconds.value, "900");

    let Declaration::Command(command) = &document.contract.value.declarations[4].value else {
        panic!("fifth declaration must be the command");
    };
    assert_eq!(command.service_values.len(), 2);
    assert_eq!(
        command.service_values[0].value.kind.value,
        ServiceValueKind::TransactionTime
    );
    assert_eq!(
        command.service_values[1].value.kind.value,
        ServiceValueKind::UuidV7
    );
    let Effect::WorkflowTransition(transition) = &command.effects[0].value else {
        panic!("first effect must be an exact workflow transition");
    };
    assert_eq!(transition.transition.value, "Start");
    assert_eq!(transition.binding.value, "work");
    assert_eq!(transition.stale.value.name.value, "StaleRevision");
    assert_eq!(transition.illegal.value.name.value, "IllegalState");

    let start = WORKFLOW_SURFACE
        .find("transition Start")
        .expect("transition text");
    assert_eq!(workflow.transitions[0].span.start() as usize, start);
}

#[test]
fn parses_compiler_owned_initial_state_and_explicit_self_transition_with_exact_spans() {
    let source = r#"
contract WorkflowInitialization version 1 {
  enum SessionState { Active, Revoked }
  entity Session {
    key (tenant_id: uuid, session_id: uuid)
    field state: SessionState
  }
  workflow SessionLifecycle {
    entity Session
    state state
    initial Active
    transition Refresh from (Active) to Active
    transition Revoke from (Active) to Revoked
  }
}
"#;
    let document = parse_contract(source).expect("workflow initialization surface parses");
    let Declaration::Workflow(workflow) = &document.contract.value.declarations[2].value else {
        panic!("third declaration must be the workflow");
    };
    let initial = workflow.initial_state.as_ref().expect("initial state");
    assert_eq!(initial.value, "Active");
    assert_eq!(
        initial.span.start() as usize,
        source.find("initial Active").expect("initial source") + "initial ".len()
    );
    assert_eq!(workflow.transitions[0].value.name.value, "Refresh");
    assert_eq!(
        workflow.transitions[0].value.source_states[0].value,
        "Active"
    );
    assert_eq!(workflow.transitions[0].value.destination.value, "Active");
    assert_eq!(
        workflow.transitions[0].span.start() as usize,
        source
            .find("transition Refresh")
            .expect("self-transition source")
    );
}

#[test]
fn parses_the_closed_fenced_lease_operation_family() {
    let source = r#"
contract LeaseEffects version 1 {
  enum State { Ready, Running }
  entity Work {
    key (tenant: uuid, work_id: uuid)
    field state: State
    field owner: optional<uuid>
    field expiry: optional<timestamp>
    field fence: u64
    field attempts: u64
  }
  aggregate Works { root Work partition_by tenant conflict_key (tenant, work_id) }
  workflow Lifecycle {
    entity Work
    state state
    transition Start from (Ready) to Running
    lease execution {
      owner owner
      expires_at expiry
      fencing_token fence
      attempts attempts
      duration_seconds (5, 60)
    }
  }
  command Exercise {
    input request_key: string<32>
    input tenant: uuid
    input work_id: uuid
    input owner_id: uuid
    input duration: u64
    input revision: u64
    input token: u64
    idempotency_key request_key
    mutate Work(tenant, work_id) as work else Missing {}
    lease claim execution on work owner owner_id duration_seconds duration revision revision
      stale Stale {} unavailable Busy {} invalid InvalidDuration {} exhausted Exhausted {}
    lease renew execution on work owner owner_id fencing_token token duration_seconds duration
      revision revision stale Stale {} invalid StaleLease {} expired Expired {} exhausted Exhausted {}
    lease release execution on work owner owner_id fencing_token token revision revision
      stale Stale {} invalid StaleLease {}
    lease expire execution on work revision revision stale Stale {} active Active {}
    lease fence execution on work owner owner_id fencing_token token revision revision
      stale Stale {} invalid StaleLease {} expired Expired {}
    return Done {}
  }
}
"#;

    let document = parse_contract(source).expect("lease operations parse");
    let Declaration::Command(command) = &document.contract.value.declarations[4].value else {
        panic!("fifth declaration must be the command")
    };
    assert_eq!(command.effects.len(), 5);
    assert!(matches!(
        command.effects[0].value,
        Effect::WorkflowLease(ref effect)
            if matches!(effect.operation, riffdb_contract_syntax::ast::WorkflowLeaseOperation::Claim { .. })
    ));
    assert!(matches!(
        command.effects[4].value,
        Effect::WorkflowLease(ref effect)
            if matches!(effect.operation, riffdb_contract_syntax::ast::WorkflowLeaseOperation::Fence { .. })
    ));
}

#[test]
fn parses_required_same_partition_reference_with_exact_spans() {
    let source = concat!(
        "contract C version 1 { ",
        "entity Ticket { key (tenant_id: uuid, ticket_id: uuid) ",
        "field project_id: uuid ",
        "reference project (tenant_id, project_id) -> Project(tenant_id, project_id) } ",
        "entity Project { key (tenant_id: uuid, project_id: uuid) } }"
    );
    let document = parse_contract(source).expect("required reference parses");
    let Declaration::Entity(ticket) = &document.contract.value.declarations[0].value else {
        panic!("ticket entity");
    };
    let EntityItem::Reference(reference) = &ticket.items[2].value else {
        panic!("reference item");
    };
    assert_eq!(reference.name.value, "project");
    assert_eq!(
        reference
            .source_fields
            .iter()
            .map(|field| field.value.as_str())
            .collect::<Vec<_>>(),
        ["tenant_id", "project_id"]
    );
    assert_eq!(reference.target_entity.value, "Project");
    assert_eq!(
        &source[reference.target_entity.span.start() as usize
            ..reference.target_entity.span.end() as usize],
        "Project"
    );
}

#[test]
fn parses_declared_same_partition_unique_key_with_exact_spans() {
    let source = include_str!("../../../contracts/parser-fixtures/valid/uniqueness.riff");
    let document = parse_contract(source).expect("unique fixture parses");
    let Declaration::Entity(user) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be User");
    };
    let EntityItem::Unique(unique) = &user.items[2].value else {
        panic!("third User item must be unique");
    };
    assert_eq!(unique.name.value, "user_email");
    assert_eq!(
        unique
            .fields
            .iter()
            .map(|field| field.value.as_str())
            .collect::<Vec<_>>(),
        ["organization_id", "email"]
    );
    assert_eq!(
        &source[unique.name.span.start() as usize..unique.name.span.end() as usize],
        "user_email"
    );
}

#[test]
fn invalid_corpus_matches_golden_diagnostics() {
    for (source, golden) in [
        (
            include_str!("../../../contracts/parser-fixtures/invalid/block_comment.riff"),
            include_str!("../../../contracts/parser-fixtures/invalid/block_comment.diag"),
        ),
        (
            include_str!("../../../contracts/parser-fixtures/invalid/command_phase.riff"),
            include_str!("../../../contracts/parser-fixtures/invalid/command_phase.diag"),
        ),
        (
            include_str!("../../../contracts/parser-fixtures/invalid/deferred_query.riff"),
            include_str!("../../../contracts/parser-fixtures/invalid/deferred_query.diag"),
        ),
        (
            include_str!("../../../contracts/parser-fixtures/invalid/deferred_state_machine.riff"),
            include_str!("../../../contracts/parser-fixtures/invalid/deferred_state_machine.diag"),
        ),
        (
            include_str!("../../../contracts/parser-fixtures/invalid/generic_call.riff"),
            include_str!("../../../contracts/parser-fixtures/invalid/generic_call.diag"),
        ),
        (
            include_str!("../../../contracts/parser-fixtures/invalid/missing_binding_else.riff"),
            include_str!("../../../contracts/parser-fixtures/invalid/missing_binding_else.diag"),
        ),
    ] {
        let diagnostics = parse_contract(source).expect_err("invalid fixture must fail");
        assert_eq!(diagnostic_snapshot(&diagnostics), golden);
    }
}

fn diagnostic_snapshot(diagnostics: &riffdb_contract_syntax::SyntaxDiagnostics) -> String {
    let mut snapshot = String::new();
    for diagnostic in diagnostics.as_slice() {
        snapshot.push_str(&format!(
            "code={}\nspan={}..{}\nexpected={:?}\n",
            diagnostic.code().as_str(),
            diagnostic.span().start(),
            diagnostic.span().end(),
            diagnostic.expected(),
        ));
    }
    snapshot
}

#[test]
fn parses_the_checked_valid_corpus() {
    let legal_spend = parse_contract(LEGAL_SPEND).expect("LegalSpend must parse");
    assert_eq!(legal_spend.contract.value.name.value, "LegalSpend");
    assert_eq!(legal_spend.contract.value.version.value, "1");
    assert_eq!(legal_spend.contract.value.declarations.len(), 6);

    let full_surface = parse_contract(FULL_SURFACE).expect("full grammar surface must parse");
    assert_eq!(full_surface.contract.value.name.value, "Inventory");
    assert_eq!(full_surface.contract.value.declarations.len(), 8);
    assert!(matches!(
        full_surface.contract.value.declarations[0].value,
        Declaration::Enum(_)
    ));
    let relationships = parse_contract(RELATIONSHIPS).expect("relationship grammar must parse");
    assert_eq!(relationships.contract.value.name.value, "Relationships");
}

#[test]
fn checked_legal_spend_matches_both_authoritative_spec_copies() {
    let blocks = SPEC
        .match_indices("contract LegalSpend version 1 {")
        .map(|(start, _)| {
            let source = &SPEC[start..];
            let close = source
                .find("\n}\n```")
                .expect("LegalSpend code block must have a closing fence");
            &source[..close + "\n}\n".len()]
        })
        .collect::<Vec<_>>();

    assert_eq!(blocks.len(), 2, "SPEC must contain two canonical copies");
    for block in blocks {
        assert_eq!(block, LEGAL_SPEND);
    }
}

#[test]
fn legacy_binding_modes_retain_one_explicit_failure_outcome() {
    let legal_spend = parse_contract(LEGAL_SPEND).expect("LegalSpend must parse");
    let full_surface = parse_contract(FULL_SURFACE).expect("full surface must parse");

    let mut observed = Vec::new();
    for document in [&legal_spend, &full_surface] {
        for declaration in &document.contract.value.declarations {
            let Declaration::Command(command) = &declaration.value else {
                continue;
            };
            for binding in &command.bindings {
                let (mode, binding) = match &binding.value {
                    Binding::Read(binding) => ("read", binding),
                    Binding::Mutate(binding) => ("mutate", binding),
                    Binding::Create(binding) => ("create", binding),
                    Binding::Delete(binding) => ("delete", binding),
                    Binding::InitOrMutate(_) => continue,
                };
                observed.push((mode, binding.failure.value.name.value.as_str()));
            }
        }
    }

    assert!(observed.contains(&("read", "ItemNotFound")));
    assert!(observed.contains(&("mutate", "BudgetNotFound")));
    assert!(observed.contains(&("create", "BudgetAlreadyExists")));
    assert!(observed.contains(&("create", "ItemAlreadyExists")));
}

#[test]
fn missing_else_is_invalid_for_every_binding_mode() {
    for mode in ["read", "mutate", "create"] {
        let source = format!(
            "contract C version 1 {{ command C {{ {mode} E(id) as record return Done {{}} }} }}"
        );
        let diagnostics = parse_contract(&source).expect_err("binding else must be mandatory");
        let diagnostic = &diagnostics.as_slice()[0];
        assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::UnexpectedToken);
        assert_eq!(diagnostic.expected(), &["else"]);
    }
}

#[test]
fn preserves_exact_half_open_source_spans() {
    let source = "contract A version 7 { event E { value: i64 } }";
    let document = parse_contract(source).expect("small contract must parse");
    assert_eq!(document.contract.span.start(), 0);
    assert_eq!(document.contract.span.end() as usize, source.len());
    assert_eq!(document.contract.value.name.span.start(), 9);
    assert_eq!(document.contract.value.name.span.end(), 10);
    assert_eq!(document.contract.value.version.span.start(), 19);
    assert_eq!(document.contract.value.version.span.end(), 20);
}

#[test]
fn date_is_contextual_only_as_a_transaction_path_segment() {
    let path_source = concat!(
        "contract C version 1 { command C { ",
        "return Done { value: tx.date } } }"
    );
    assert!(parse_contract(path_source).is_ok());

    let field_source = "contract C version 1 { event E { date: date } }";
    let diagnostics = parse_contract(field_source).expect_err("date cannot be a field name");
    assert_eq!(
        diagnostics.as_slice()[0].code(),
        SyntaxDiagnosticCode::UnexpectedToken
    );
}

#[test]
fn expression_precedence_is_fixed_and_left_associative() {
    let source = concat!(
        "contract P version 1 { command C { ",
        "return Done { value: 1 + 2 * 3 - 4 == 3 && !false || null == null } ",
        "} }"
    );
    let document = parse_contract(source).expect("precedence contract must parse");
    let Declaration::Command(command) = &document.contract.value.declarations[0].value else {
        panic!("expected command declaration");
    };
    let expression = &command
        .return_clause
        .value
        .outcome
        .value
        .payload
        .value
        .fields[0]
        .value
        .value;

    let Expression::Binary { operator, left, .. } = &expression.value else {
        panic!("expected outer binary expression");
    };
    assert_eq!(operator.value, BinaryOperator::Or);
    let Expression::Binary {
        operator: and_operator,
        left: equality,
        ..
    } = &left.value
    else {
        panic!("expected and expression");
    };
    assert_eq!(and_operator.value, BinaryOperator::And);
    let Expression::Binary {
        operator: equality_operator,
        left: subtraction,
        ..
    } = &equality.value
    else {
        panic!("expected equality expression");
    };
    assert_eq!(equality_operator.value, BinaryOperator::Equal);
    let Expression::Binary {
        operator: subtraction_operator,
        left: addition,
        ..
    } = &subtraction.value
    else {
        panic!("expected subtraction expression");
    };
    assert_eq!(subtraction_operator.value, BinaryOperator::Subtract);
    let Expression::Binary {
        operator: addition_operator,
        right: multiplication,
        ..
    } = &addition.value
    else {
        panic!("expected addition expression");
    };
    assert_eq!(addition_operator.value, BinaryOperator::Add);
    assert!(matches!(
        multiplication.value,
        Expression::Binary { ref operator, .. } if operator.value == BinaryOperator::Multiply
    ));
}

#[test]
fn parses_source_spelling_without_decoding_or_typing_literals() {
    let source = concat!(
        "contract L version 0001 { command C { ",
        "return Done { unsigned: 00042, decimal_value: 001.2300, text: \"a\\n\\u0021\" } ",
        "} }"
    );
    let document = parse_contract(source).expect("literal contract must parse");
    assert_eq!(document.contract.value.version.value, "0001");
    let Declaration::Command(command) = &document.contract.value.declarations[0].value else {
        panic!("expected command declaration");
    };
    let fields = &command
        .return_clause
        .value
        .outcome
        .value
        .payload
        .value
        .fields;
    assert!(matches!(
        fields[0].value.value.value,
        Expression::Literal(ref literal) if literal.value == Literal::UInt("00042".to_owned())
    ));
    assert!(matches!(
        fields[1].value.value.value,
        Expression::Literal(ref literal)
            if literal.value == Literal::FixedDecimal("001.2300".to_owned())
    ));
    assert!(matches!(
        fields[2].value.value.value,
        Expression::Literal(ref literal)
            if literal.value == Literal::String("\"a\\n\\u0021\"".to_owned())
    ));
}

#[test]
fn enforces_command_phases_and_rejects_generic_calls() {
    for fixture in [
        include_str!("../../../contracts/parser-fixtures/invalid/command_phase.riff"),
        include_str!("../../../contracts/parser-fixtures/invalid/generic_call.riff"),
    ] {
        let diagnostics = parse_contract(fixture).expect_err("invalid grammar must fail");
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(
            diagnostics.as_slice()[0].code(),
            SyntaxDiagnosticCode::UnexpectedToken
        );
    }
}

#[test]
fn deferred_syntax_and_block_comments_have_a_closed_failure_code() {
    for fixture in [
        include_str!("../../../contracts/parser-fixtures/invalid/block_comment.riff"),
        include_str!("../../../contracts/parser-fixtures/invalid/deferred_query.riff"),
        include_str!("../../../contracts/parser-fixtures/invalid/deferred_state_machine.riff"),
    ] {
        let diagnostics = parse_contract(fixture).expect_err("deferred grammar must fail");
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(
            diagnostics.as_slice()[0].code(),
            SyntaxDiagnosticCode::UnsupportedSyntax
        );
    }
}

#[test]
fn validates_currency_as_exact_uppercase_ascii() {
    assert!(parse_contract("contract C version 1 { event E { price: money<USD> } }").is_ok());
    for currency in ["usd", "US", "USDD", "U1D"] {
        let source = format!("contract C version 1 {{ event E {{ price: money<{currency}> }} }}");
        let diagnostics = parse_contract(&source).expect_err("invalid currency must fail");
        assert_eq!(
            diagnostics.as_slice()[0].code(),
            SyntaxDiagnosticCode::InvalidToken
        );
    }
}

#[test]
fn enforces_expression_and_collection_bounds() {
    // Depth counts like checked expression IR: the leaf is one level and each
    // operator adds one, so 31 negations of a literal are exactly 32 levels.
    let at_depth = format!(
        "contract C version 1 {{ command C {{ return Done {{ value: {}true }} }} }}",
        "!".repeat(31)
    );
    assert!(parse_contract(&at_depth).is_ok());

    let above_depth = format!(
        "contract C version 1 {{ command C {{ return Done {{ value: {}true }} }} }}",
        "!".repeat(32)
    );
    let diagnostics = parse_contract(&above_depth).expect_err("deep expression must fail");
    let start = above_depth.find('!').expect("expression") as u32;
    assert_eq!(
        (
            diagnostics.as_slice()[0].code(),
            diagnostics.as_slice()[0].span().start(),
            diagnostics.as_slice()[0].span().end(),
        ),
        (SyntaxDiagnosticCode::NestingLimit, start, start + 32 + 4)
    );

    let arguments = (0..=1024).map(|_| "value").collect::<Vec<_>>().join(",");
    let above_list = format!(
        "contract C version 1 {{ command C {{ read E({arguments}) as e else Missing {{}} return Done {{}} }} }}"
    );
    let diagnostics = parse_contract(&above_list).expect_err("large list must fail");
    assert_eq!(
        diagnostics.as_slice()[0].code(),
        SyntaxDiagnosticCode::CollectionLimit
    );

    let long_path = (0..=1024)
        .map(|index| format!("segment{index}"))
        .collect::<Vec<_>>()
        .join(".");
    let path_source =
        format!("contract C version 1 {{ command C {{ return Done {{ value: {long_path} }} }} }}");
    assert!(
        parse_contract(&path_source).is_ok(),
        "path segments are governed by node bounds, not tuple-list bounds"
    );
}

#[test]
fn incomplete_input_has_bounded_static_expected_tokens() {
    let source = "contract C version 1 { event E { value:";
    let diagnostics = parse_contract(source).expect_err("incomplete source must fail");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::UnexpectedEnd);
    assert!(diagnostic.span().is_empty());
    assert_eq!(diagnostic.span().start() as usize, source.len());
    assert!(!diagnostic.expected().is_empty());
    assert!(diagnostic.expected().len() <= MAX_EXPECTED_TOKENS);
}

#[test]
fn eof_span_includes_trailing_skipped_bytes() {
    for source in [
        "contract C version 1 { event E { value:   ",
        "contract C version 1 { event E { value: // trailing comment é",
    ] {
        let diagnostics = parse_contract(source).expect_err("incomplete source must fail");
        let diagnostic = &diagnostics.as_slice()[0];
        assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::UnexpectedEnd);
        assert_eq!(diagnostic.span().start() as usize, source.len());
        assert_eq!(diagnostic.span().end() as usize, source.len());
    }
}

#[test]
fn invalid_utf8_is_rejected_at_the_first_invalid_sequence() {
    let source = b"contract C version 1 {\xff}";
    let diagnostics = parse_contract_bytes(source).expect_err("invalid UTF-8 must fail");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::InvalidToken);
    assert_eq!(
        (diagnostic.span().start(), diagnostic.span().end()),
        (22, 23)
    );
}

#[test]
fn declaration_and_item_limits_are_checked_before_ast_construction() {
    let declarations_at_limit = repeated_event_declarations(4096);
    assert!(parse_contract(&declarations_at_limit).is_ok());
    assert_collection_error_at(&repeated_event_declarations(4097), "event E4096");

    let entity_items_at_limit = repeated_entity_fields(4096);
    assert!(parse_contract(&entity_items_at_limit).is_ok());
    assert_collection_error_at(&repeated_entity_fields(4097), "field f4096");

    let projection_at_limit = repeated_projection_measures(4093);
    assert!(parse_contract(&projection_at_limit).is_ok());
    assert_collection_error_at(&repeated_projection_measures(4094), "frontier");
}

#[test]
fn each_bounded_collection_accepts_1024_and_rejects_1025_entries() {
    for (at_limit, above_limit, failing_lexeme) in [
        repeated_enum_variants(1024),
        repeated_object_fields(1024),
        repeated_key_fields(1024),
        repeated_index_fields(1024),
        repeated_arguments(1024),
    ] {
        assert!(parse_contract(&at_limit).is_ok());
        assert_collection_error_at(&above_limit, &failing_lexeme);
    }
}

fn assert_collection_error_at(source: &str, lexeme: &str) {
    let diagnostics =
        parse_contract(source).expect_err("source above a collection limit must fail");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::CollectionLimit);
    let start = source
        .rfind(lexeme)
        .expect("failing lexeme must be present in generated source");
    assert_eq!(
        diagnostic.span().start() as usize,
        start,
        "wrong collection diagnostic span for {lexeme:?} in {:?}",
        &source[..source.len().min(80)]
    );
}

fn repeated_event_declarations(count: usize) -> String {
    let mut source = String::from("contract C version 1 {");
    for index in 0..count {
        write!(source, " event E{index} {{}}").expect("String writes are infallible");
    }
    source.push('}');
    source
}

fn repeated_entity_fields(count: usize) -> String {
    let mut source = String::from("contract C version 1 { entity E {");
    for index in 0..count {
        write!(source, " field f{index}: bool").expect("String writes are infallible");
    }
    source.push_str("} }");
    source
}

fn repeated_projection_measures(count: usize) -> String {
    let mut source =
        String::from("contract C version 1 { projection P { source event E key (group)");
    for index in 0..count {
        write!(source, " measure m{index} = count()").expect("String writes are infallible");
    }
    source.push_str(" frontier transactionally_ordered } }");
    source
}

fn repeated_enum_variants(count: usize) -> (String, String, String) {
    let build = |count| {
        let values = (0..count)
            .map(|index| format!("V{index}"))
            .collect::<Vec<_>>()
            .join(",");
        format!("contract C version 1 {{ enum E {{ {values} }} }}")
    };
    (build(count), build(count + 1), format!("V{count}"))
}

fn repeated_object_fields(count: usize) -> (String, String, String) {
    let build = |count| {
        let values = (0..count)
            .map(|index| format!("f{index}: true"))
            .collect::<Vec<_>>()
            .join(",");
        format!("contract C version 1 {{ command C {{ return Done {{ {values} }} }} }}")
    };
    (build(count), build(count + 1), ":".to_owned())
}

fn repeated_key_fields(count: usize) -> (String, String, String) {
    let build = |count| {
        let values = (0..count)
            .map(|index| format!("f{index}: decimal<28,2>"))
            .collect::<Vec<_>>()
            .join(",");
        format!("contract C version 1 {{ entity E {{ key ({values}) }} }}")
    };
    (build(count), build(count + 1), format!("f{count}:"))
}

fn repeated_index_fields(count: usize) -> (String, String, String) {
    let build = |count| {
        let values = (0..count)
            .map(|index| format!("f{index}"))
            .collect::<Vec<_>>()
            .join(",");
        format!("contract C version 1 {{ entity E {{ index I ({values}) }} }}")
    };
    (build(count), build(count + 1), format!("f{count}"))
}

fn repeated_arguments(count: usize) -> (String, String, String) {
    let build = |count| {
        let values = (0..count)
            .map(|index| format!("a{index}"))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "contract C version 1 {{ command C {{ read E({values}) as e else Missing {{}} return Done {{}} }} }}"
        )
    };
    (build(count), build(count + 1), format!("a{count}"))
}

#[test]
fn diagnostics_never_include_source_or_parser_debug_text() {
    let canary = "DO_NOT_EXPOSE_THIS_CANARY";
    let source =
        format!("contract C version 1 {{ command C {{ return Done {{ value: {canary}(1) }} }} }}");
    let diagnostics = parse_contract(&source).expect_err("call syntax must fail");
    let rendered = diagnostics.to_string();
    assert!(!rendered.contains(canary));
    assert!(!rendered.contains("ParseError"));
}

proptest! {
    #[test]
    fn arbitrary_utf8_never_panics_or_escapes_diagnostic_bounds(source in any::<String>()) {
        if let Err(diagnostics) = parse_contract(&source) {
            prop_assert!(!diagnostics.is_empty());
            prop_assert!(diagnostics.len() <= MAX_SYNTAX_DIAGNOSTICS);
            for diagnostic in diagnostics.as_slice() {
                prop_assert!(diagnostic.expected().len() <= MAX_EXPECTED_TOKENS);
                prop_assert!(diagnostic.span().start() <= diagnostic.span().end());
                prop_assert!((diagnostic.span().end() as usize) <= source.len());
            }
        }
    }


    #[test]
    fn arbitrary_bytes_exercise_utf8_validation_and_parser_bounds(
        source in proptest::collection::vec(any::<u8>(), 0..4096)
    ) {
        if let Err(diagnostics) = parse_contract_bytes(&source) {
            prop_assert!(!diagnostics.is_empty());
            prop_assert!(diagnostics.len() <= MAX_SYNTAX_DIAGNOSTICS);
            for diagnostic in diagnostics.as_slice() {
                prop_assert!(diagnostic.expected().len() <= MAX_EXPECTED_TOKENS);
                prop_assert!(diagnostic.span().start() <= diagnostic.span().end());
                prop_assert!((diagnostic.span().end() as usize) <= source.len());
            }
        }
    }
}

#[test]
fn all_effect_variants_are_represented_in_the_full_fixture() {
    let document = parse_contract(FULL_SURFACE).expect("full grammar surface must parse");
    let command = document
        .contract
        .value
        .declarations
        .iter()
        .find_map(|declaration| match &declaration.value {
            Declaration::Command(command) if command.name.value == "CreateItem" => Some(command),
            _ => None,
        })
        .expect("fixture contains a command");
    assert!(
        command
            .effects
            .iter()
            .any(|effect| matches!(effect.value, Effect::Set(_)))
    );
    assert!(
        command
            .effects
            .iter()
            .any(|effect| matches!(effect.value, Effect::Emit(_)))
    );
}

// ─── Vector keywords are contextual (fix round S10) ───

/// The metric names and `staleness_slo` are ordinary identifiers outside a
/// `vector_field` declaration: the WP-591 hard keywords broke contracts
/// declaring fields with these names while claiming additive compatibility.
#[test]
fn metric_and_slo_names_remain_valid_field_identifiers() {
    let source = r#"
contract Compat version 1 {
  entity Row {
    key (id: uuid)
    field cosine: u64
    field euclidean: u64
    field dot_product: u64
    field staleness_slo: u64
  }
}
"#;
    let document = parse_contract(source).expect("metric names must stay usable as field names");
    let Declaration::Entity(entity) = &document.contract.value.declarations[0].value else {
        panic!("entity declaration");
    };
    let field_names: Vec<&str> = entity
        .items
        .iter()
        .filter_map(|item| match &item.value {
            EntityItem::Field(field) => Some(field.name.value.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        field_names,
        ["cosine", "euclidean", "dot_product", "staleness_slo"]
    );
}

/// An unknown metric identifier inside `vector_field` is rejected at its
/// exact span.
#[test]
fn unknown_vector_metric_is_rejected_at_its_span() {
    let source = r#"
contract Invalid version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, manhattan, (title), staleness_slo 60)
  }
}
"#;
    let diagnostics = parse_contract(source).expect_err("unknown metric must be rejected");
    let start = source.find("manhattan").expect("metric span");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(
        diagnostic.span(),
        Span::new(start, start + 9).expect("span")
    );
}

/// A misplaced keyword in the `staleness_slo` position is rejected at its
/// exact span.
#[test]
fn wrong_staleness_keyword_is_rejected_at_its_span() {
    let source = r#"
contract Invalid version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), freshness_slo 60)
  }
}
"#;
    let diagnostics = parse_contract(source).expect_err("wrong keyword must be rejected");
    let start = source.find("freshness_slo").expect("keyword span");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(
        diagnostic.span(),
        Span::new(start, start + 13).expect("span")
    );
}

#[test]
fn parses_atomic_vector_ann_clause_with_exact_values() {
    let source = r#"
contract Search version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60, ann_threshold 256, recall_target_bps 9500)
  }
}
"#;
    let document = parse_contract(source).expect("ANN declaration parses");
    let Declaration::Entity(entity) = &document.contract.value.declarations[0].value else {
        panic!("entity declaration");
    };
    let ann = entity
        .items
        .iter()
        .find_map(|item| match &item.value {
            EntityItem::VectorField(field) => field.ann.as_ref(),
            _ => None,
        })
        .expect("ANN clause retained in AST");
    assert_eq!(ann.row_threshold.value, "256");
    assert_eq!(ann.recall_target_bps.value, "9500");
}

#[test]
fn parses_atomic_production_vector_clause_with_exact_values() {
    let source = r#"
contract Search version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60, model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
  }
}
"#;
    let document = parse_contract(source).expect("production vector declaration parses");
    let Declaration::Entity(entity) = &document.contract.value.declarations[0].value else {
        panic!("entity declaration");
    };
    let production = entity
        .items
        .iter()
        .find_map(|item| match &item.value {
            EntityItem::VectorField(field) => field.production.as_ref(),
            _ => None,
        })
        .expect("production clause retained in AST");
    assert_eq!(production.model_identity.value, "\"embed-v1\"");
    assert_eq!(production.current_model_version.value, "\"2026-08-21\"");
    assert_eq!(production.replay_age_seconds.value, "86400");
    assert_eq!(production.replay_bytes.value, "1073741824");
    assert_eq!(production.replay_backlog.value, "100000");
}

#[test]
fn production_vector_clause_is_atomic() {
    let source = r#"
contract Invalid version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60, model "embed-v1", current_version "2026-08-21")
  }
}
"#;
    parse_contract(source).expect_err("partial production authority must be unrepresentable");
}

#[test]
fn wrong_production_vector_keyword_is_rejected_at_its_span() {
    let source = r#"
contract Invalid version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60, provider "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1024, replay_backlog 100)
  }
}
"#;
    let diagnostics = parse_contract(source).expect_err("wrong model keyword must fail");
    let start = source.find("provider").expect("keyword span");
    assert_eq!(
        diagnostics.as_slice()[0].span(),
        Span::new(start, start + "provider".len()).expect("span")
    );
}

#[test]
fn wrong_ann_keyword_is_rejected_at_its_span() {
    let source = r#"
contract Invalid version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60, approximate_at 256, recall_target_bps 9500)
  }
}
"#;
    let diagnostics = parse_contract(source).expect_err("wrong ANN keyword must fail");
    let start = source.find("approximate_at").expect("keyword span");
    assert_eq!(
        diagnostics.as_slice()[0].span(),
        Span::new(start, start + "approximate_at".len()).expect("span")
    );
}

#[test]
fn ann_threshold_without_recall_target_is_syntax_error() {
    let source = r#"
contract Invalid version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60, ann_threshold 256)
  }
}
"#;
    parse_contract(source).expect_err("partial ANN authority must be unrepresentable");
}

#[test]
fn parses_atomic_text_index_with_weighted_fields_and_frozen_options() {
    let source = r#"
contract Search version 1 {
  entity Document {
    key (id: uuid)
    field title: string<256>
    field body: string<65536>
    text_index search((title weight 4, body weight 1), analyzer standard_v1, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 1000)
  }
}
"#;
    let document = parse_contract(source).expect("text index declaration parses");
    let Declaration::Entity(entity) = &document.contract.value.declarations[0].value else {
        panic!("entity declaration");
    };
    let text_index = entity
        .items
        .iter()
        .find_map(|item| match &item.value {
            EntityItem::TextIndex(index) => Some(index),
            _ => None,
        })
        .expect("text index retained in AST");
    assert_eq!(text_index.name.value, "search");
    assert_eq!(text_index.analyzer.value, "standard_v1");
    assert_eq!(text_index.result_model.value, "boolean_v1");
    assert_eq!(
        text_index
            .source_fields
            .iter()
            .map(|source| (
                source.value.field.value.as_str(),
                source.value.weight.value.as_str()
            ))
            .collect::<Vec<_>>(),
        [("title", "4"), ("body", "1")]
    );
}

#[test]
fn text_index_option_words_remain_ordinary_identifiers() {
    let source = r#"
contract Compat version 1 {
  entity Row {
    key (id: uuid)
    field analyzer: string<8>
    field standard_v1: string<8>
    field keyword_v1: string<8>
    field weight: u64
    field boolean_v1: string<8>
    field max_terms: u64
    field max_candidates: u64
    field max_results: u64
  }
}
"#;
    parse_contract(source).expect("contextual text-index words remain identifiers");
}

// ─── Secret field classification is contextual (ADR-0118, WP-597) ───

/// `field secret name: type` records the classification with the modifier's
/// exact source span; an unclassified field records `None`.
#[test]
fn parses_secret_field_classification_with_exact_spans() {
    let source = r#"
contract Auth version 1 {
  entity Session {
    key (id: uuid)
    field secret token_hash: string<256>
    field expires_at: timestamp
  }
}
"#;
    let document = parse_contract(source).expect("secret field classification parses");
    let Declaration::Entity(entity) = &document.contract.value.declarations[0].value else {
        panic!("entity declaration");
    };
    let EntityItem::Field(token_hash) = &entity.items[1].value else {
        panic!("classified field item");
    };
    assert_eq!(token_hash.name.value, "token_hash");
    let secret = token_hash.secret.expect("classification span");
    assert_eq!(
        &source[secret.start() as usize..secret.end() as usize],
        "secret"
    );
    let EntityItem::Field(expires_at) = &entity.items[2].value else {
        panic!("plain field item");
    };
    assert_eq!(expires_at.name.value, "expires_at");
    assert_eq!(expires_at.secret, None);
}

/// `secret` stays an ordinary identifier everywhere except the classifier
/// position: a field named `secret` and a secret-classified field named
/// `secret` both parse (additive compatibility, the WP-591 S10 lesson).
#[test]
fn secret_remains_a_valid_field_identifier() {
    let source = r#"
contract Compat version 1 {
  entity Row {
    key (id: uuid)
    field secret: string<64>
    field secret secret: string<64>
  }
}
"#;
    let document = parse_contract(source).expect("`secret` must stay usable as a field name");
    let Declaration::Entity(entity) = &document.contract.value.declarations[0].value else {
        panic!("entity declaration");
    };
    let EntityItem::Field(plain) = &entity.items[1].value else {
        panic!("plain field item");
    };
    assert_eq!(plain.name.value, "secret");
    assert_eq!(plain.secret, None);
    let EntityItem::Field(classified) = &entity.items[2].value else {
        panic!("classified field item");
    };
    assert_eq!(classified.name.value, "secret");
    assert!(classified.secret.is_some());
}

/// An unknown classification modifier is rejected at its exact span with the
/// closed invalid-token code.
#[test]
fn unknown_field_classification_is_rejected_at_its_span() {
    let source = r#"
contract Invalid version 1 {
  entity Session {
    key (id: uuid)
    field hidden token_hash: string<256>
  }
}
"#;
    let diagnostics = parse_contract(source).expect_err("unknown modifier must be rejected");
    let start = source.find("hidden").expect("modifier span");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::InvalidToken);
    assert_eq!(
        diagnostic.span(),
        Span::new(start, start + 6).expect("span")
    );
}

/// The classification is unrepresentable outside stored entity fields: key
/// fields, event fields, and command inputs reject the modifier position
/// with the closed unexpected-token code at the exact span where the
/// grammar has no such position — `secret` parses as the field NAME and the
/// following identifier is the unexpected token.
#[test]
fn secret_classification_is_rejected_outside_stored_entity_fields() {
    for (source, unexpected) in [
        (
            r#"
contract Invalid version 1 {
  entity Session {
    key (secret id: uuid)
  }
}

"#,
            "id",
        ),
        (
            r#"
contract Invalid version 1 {
  event TokenIssued {
    secret token_hash: string<256>
  }
}
"#,
            "token_hash",
        ),
        (
            r#"
contract Invalid version 1 {
  command IssueToken {
    input secret token_hash: string<256>
    return issued {}
  }
}
"#,
            "token_hash",
        ),
    ] {
        let diagnostics = parse_contract(source)
            .expect_err("the classification position must not exist outside entity fields");
        let diagnostic = &diagnostics.as_slice()[0];
        assert_eq!(
            diagnostic.code(),
            SyntaxDiagnosticCode::UnexpectedToken,
            "closed rejection code for {unexpected:?}"
        );
        // Locate the exact token occurrence (followed by its `:`), not an
        // incidental substring like the `id` inside `Invalid`.
        let start = source
            .find(&format!("{unexpected}:"))
            .expect("unexpected token span");
        assert_eq!(
            diagnostic.span(),
            Span::new(start, start + unexpected.len()).expect("span"),
            "the diagnostic must land on the token following the misplaced modifier"
        );
    }
}

#[test]
fn parses_bounded_secret_reveals_at_set_and_object_flow_sites() {
    let source = r#"
contract RevealSyntax version 1 {
  entity Row {
    key (organization_id: uuid, row_id: uuid)
    field secret digest: string<128>
    field copy: string<128>
  }
  command CopyDigest {
    input organization_id: uuid
    input row_id: uuid
    mutate Row(organization_id, row_id) as row else Missing {}
    set row.copy = row.digest reveals row.digest
    return Copied { digest: row.digest reveals row.digest }
  }
}
"#;
    let document = parse_contract(source).expect("reveals syntax parses");
    let Declaration::Command(command) = &document.contract.value.declarations[1].value else {
        panic!("second declaration must be command");
    };
    let Effect::Set(set) = &command.effects[0].value else {
        panic!("first effect must be set");
    };
    assert_eq!(set.reveals.len(), 1);
    assert_eq!(set.reveals[0].value.segments[0].value, "row");
    assert_eq!(set.reveals[0].value.segments[1].value, "digest");
    let field = &command
        .return_clause
        .value
        .outcome
        .value
        .payload
        .value
        .fields[0]
        .value;
    assert_eq!(field.reveals.len(), 1);
    assert_eq!(field.reveals[0].value.segments[1].value, "digest");
}

fn row_policy_contract(predicate: &str) -> String {
    ROW_POLICY_SURFACE.replacen(
        "allow create when owner_id == principal.id",
        &format!("allow create when {predicate}"),
        1,
    )
}

/// Row-policy expressions follow the one contract depth rule (ADR-0426
/// decision 3): a leaf is one level, each operator one more, parentheses
/// none. A comparison is two levels, so a chain of 31 comparisons is exactly
/// 32 levels and one more crosses the bound, while parentheses never add a
/// level. Row policies used to count a leaf as no level and each pair of
/// parentheses as one.
// req: CMP-010
#[test]
fn row_policy_expression_depth_counts_like_contract_ir() {
    let comparisons = |terms: usize| vec!["owner_id == principal.id"; terms].join(" && ");
    // Refused at the whole predicate, the expression that crossed the bound.
    let refused = |predicate: &str| {
        let source = row_policy_contract(predicate);
        let diagnostics = parse_contract(&source).expect_err("33 levels must fail");
        let start = (source.find("allow create when ").expect("rule") + 18) as u32;
        assert_eq!(
            (
                diagnostics.as_slice()[0].code(),
                diagnostics.as_slice()[0].span().start(),
                diagnostics.as_slice()[0].span().end(),
            ),
            (
                SyntaxDiagnosticCode::NestingLimit,
                start,
                start + predicate.len() as u32
            ),
            "{predicate}"
        );
    };

    assert!(parse_contract(&row_policy_contract(&comparisons(31))).is_ok());
    refused(&comparisons(32));

    // 25 parentheses around a 12-comparison chain stay 13 levels.
    let parenthesized = format!("{}{}{}", "(".repeat(25), comparisons(12), ")".repeat(25));
    assert!(parse_contract(&row_policy_contract(&parenthesized)).is_ok());

    // Negation is an operator: 30 negations of a comparison are 32 levels.
    let negated = |count: usize| format!("{}(owner_id == principal.id)", "!".repeat(count));
    assert!(parse_contract(&row_policy_contract(&negated(30))).is_ok());
    refused(&negated(31));
}
