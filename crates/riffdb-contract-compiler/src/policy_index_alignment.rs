//! Advisory index alignment analysis for checked, protected access paths.

use std::fmt;

use riffdb_contract_ir::{
    ContractBundle, RowPolicyExpressionNodeV1 as Node, RowPolicyOperandV1 as Operand,
    RowPolicyOperationV1, RowPolicyRuleV1, RowPolicyValueSourceV1 as Source,
};
use riffdb_contract_syntax::{Span, ast::Declaration, parse_contract};
use riffdb_types::{EntityTypeId, FieldId, IndexId};

/// The advisory diagnostic emitted for a protected scan that lacks alignment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolicyIndexWarning {
    policy: String,
    disjunct: u128,
    index: String,
    missing_equality: bool,
}

impl fmt::Display for PolicyIndexWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "warning RDB-C054: unaligned index `{}` for row policy `{}` disjunct {}",
            self.index, self.policy, self.disjunct,
        )?;
        if self.missing_equality {
            f.write_str(". The scan requires an equality on the first key after the partition.")
        } else {
            f.write_str(
                ". Alignment requires this disjunct to bind the index key to a principal ID or scalar fact.",
            )
        }
    }
}

/// Checks an already compiled scan against the exact bundle and operation it uses.
/// `bound_by_equality` reports whether the planner proved an equality predicate
/// for the first post-partition index key.
pub fn scan_warning(
    bundle: &ContractBundle,
    entity: EntityTypeId,
    index: IndexId,
    operation: RowPolicyOperationV1,
    bound_by_equality: impl FnOnce(&str, usize) -> bool,
) -> Option<PolicyIndexWarning> {
    let policy = bundle
        .row_policies()
        .policies()
        .iter()
        .find(|policy| policy.entity() == entity)?;
    let rule = policy
        .rules()
        .iter()
        .find(|rule| rule.operation() == operation)?;
    let schema = bundle.schema();
    let entity_schema = schema.entity(entity)?;
    let index = entity_schema
        .indexes()
        .iter()
        .find(|candidate| candidate.id() == index)?;
    let route = schema.partition_route_fields(entity).ok()?;
    let field = index
        .fields()
        .strip_prefix(route.as_slice())
        .and_then(|fields| fields.first());
    let missing =
        field.and_then(|field| disjunct_without_binding(rule, |candidate| candidate == *field));
    let missing_equality = field
        .and_then(|field| entity_schema.record().field(*field))
        .is_none_or(|field| !bound_by_equality(field.name(), route.len()));
    if missing.is_none() && !missing_equality {
        return None;
    }
    let disjunct = disjunct_without_binding(rule, |_| true)
        .or(missing)
        .unwrap_or(1);
    Some(PolicyIndexWarning {
        policy: policy.name().to_owned(),
        disjunct,
        index: index.name().to_owned(),
        missing_equality: missing.is_none() && missing_equality,
    })
}

/// Finds selector warnings at the bindings in the source of a checked bundle.
/// Advisories never participate in bundle assembly or hashing.
pub fn selector_warnings(source: &str, bundle: &ContractBundle) -> Vec<(Span, PolicyIndexWarning)> {
    let Ok(document) = parse_contract(source) else {
        return Vec::new();
    };
    document
        .contract
        .value
        .declarations
        .iter()
        .filter_map(|declaration| {
            let Declaration::Command(command) = &declaration.value else {
                return None;
            };
            Some(&command.bindings)
        })
        .flatten()
        .filter_map(|binding| {
            let index_name = &binding.value.selection_index()?.value;
            let entity = bundle
                .schema()
                .entities()
                .iter()
                .find(|entity| entity.name() == binding.value.entity().value)?;
            let index = entity
                .indexes()
                .iter()
                .find(|index| index.name() == index_name)?;
            scan_warning(
                bundle,
                entity.id(),
                index.id(),
                RowPolicyOperationV1::Update,
                |_, position| binding.value.arguments().len() > position,
            )
            .map(|warning| (binding.span, warning))
        })
        .collect()
}

#[derive(Clone, Copy)]
struct DisjunctSummary {
    count: u128,
    first_without_binding: Option<u128>,
}

impl DisjunctSummary {
    fn atom(bound: bool) -> Self {
        Self {
            count: 1,
            first_without_binding: (!bound).then_some(0),
        }
    }

    fn and(self, right: Self) -> Self {
        Self {
            count: self.count.saturating_mul(right.count),
            first_without_binding: self
                .first_without_binding
                .zip(right.first_without_binding)
                .map(|(left, right_index)| {
                    left.saturating_mul(right.count).saturating_add(right_index)
                }),
        }
    }

    fn or(self, right: Self) -> Self {
        Self {
            count: self.count.saturating_add(right.count),
            first_without_binding: self.first_without_binding.or_else(|| {
                right
                    .first_without_binding
                    .map(|index| self.count.saturating_add(index))
            }),
        }
    }
}

fn disjunct_without_binding(
    rule: &RowPolicyRuleV1,
    matches: impl Fn(FieldId) -> bool,
) -> Option<u128> {
    // Compose summaries in IR order for both polarities. Conjunction forms a
    // Cartesian product of disjuncts, so neither walk materializes the DNF.
    let nodes = rule.nodes();
    let mut summaries: Vec<(DisjunctSummary, DisjunctSummary)> = Vec::with_capacity(nodes.len());
    for node in nodes {
        let summaries_at = |pos| summaries[usize::from(pos)];
        let summary = match node {
            Node::And { left, right } => {
                let (l, not_l) = summaries_at(*left);
                let (r, not_r) = summaries_at(*right);
                (l.and(r), not_l.or(not_r))
            }
            Node::Or { left, right } => {
                let (l, not_l) = summaries_at(*left);
                let (r, not_r) = summaries_at(*right);
                (l.or(r), not_l.and(not_r))
            }
            Node::Not { value } => {
                let (positive, negative) = summaries_at(*value);
                (negative, positive)
            }
            Node::Equal { left, right } | Node::NotEqual { left, right } => {
                let (left, right) = (&nodes[usize::from(*left)], &nodes[usize::from(*right)]);
                let bound = binds_principal(left, right, &matches)
                    || binds_principal(right, left, &matches);
                let equality = DisjunctSummary::atom(bound);
                let inequality = DisjunctSummary::atom(false);
                if matches!(node, Node::Equal { .. }) {
                    (equality, inequality)
                } else {
                    (inequality, equality)
                }
            }
            _ => (DisjunctSummary::atom(false), DisjunctSummary::atom(false)),
        };
        summaries.push(summary);
    }
    summaries[usize::from(rule.root())]
        .0
        .first_without_binding
        .map(|index| index.saturating_add(1))
}

fn binds_principal(left: &Node, right: &Node, matches: &impl Fn(FieldId) -> bool) -> bool {
    let (Node::Operand(row), Node::Operand(principal)) = (left, right) else {
        return false;
    };
    matches!(row.source(), Source::RowField(field) if matches(*field))
        && is_scalar_principal(principal)
}

fn is_scalar_principal(operand: &Operand) -> bool {
    match operand.source() {
        Source::PrincipalId => true,
        Source::PrincipalFact(_) => operand.value_type().list_parts().is_none(),
        _ => false,
    }
}
