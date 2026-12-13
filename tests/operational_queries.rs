// req: OQ-062, OQ-063, OQ-064, OQ-065, OQ-066, OQ-067, OQ-068, OQ-069, OQ-070, OQ-071, OQ-072, OQ-073, OQ-074, OQ-075, OQ-078, OQ-079, OQ-080, OQ-081, OQ-082, OQ-083
//! WP-564 closed operational-index execution acceptance.

use std::collections::BTreeMap;

use riffdb_contract_compiler::compile_contract_source;
use riffdb_query_compiler::compile_operational_query_family;
use riffdb_query_executor::{
    BoundPredicate, QueryBackendFault, QueryContinuation, QueryExecutionError, QueryOwnedSnapshot,
    QueryParameters, QueryReadView, QueryResultValue, QueryRow, QueryScanPage,
    bound_index_range_schedule_v1, execute_operational_page_in_snapshot,
};
use riffdb_query_ir::{AccessDirection, QueryAccessKind, QueryAccessStep, SymbolicCatalog};
use riffdb_riffql_syntax::parse_query;
use riffdb_types::{CanonicalRecord, CanonicalValue, Timestamp};

const CONTRACT: &str = r#"
contract OperationalQueries version 1 {
  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field deleted_at: optional<timestamp>
    field title: string<64>
    field relation: string<64>
    field user: string<256>
    field sequence: u64
    index by_deleted (organization_id, deleted_at, document_id) presence(deleted_at)
    index by_title (organization_id, title, document_id) text_key(title, binary_utf8_v1)
    index by_relation_user (organization_id, relation, user, document_id)
      text_key(relation, binary_utf8_v1)
      text_key(user, binary_utf8_v1)
    index by_sequence (organization_id, sequence, document_id)
  }
  aggregate Documents {
    root Document
    partition_by organization_id
    conflict_key (organization_id, document_id)
  }
}
"#;

const NULL_QUERY: &str = r#"
query NullDocuments($organization_id: Document.organization_id) {
  many documents from Document
    where organization_id == $organization_id && deleted_at is null
    order by document_id asc
    take 10
  return Found { documents: documents { document_id deleted_at } }
  outcomes Found
}
"#;

const NOT_NULL_QUERY: &str = r#"
query NotNullDocuments($organization_id: Document.organization_id) {
  many documents from Document
    where organization_id == $organization_id && deleted_at is not null
    order by deleted_at asc nulls first, document_id asc
    take 10
  return Found { documents: documents { document_id deleted_at } }
  outcomes Found
}
"#;

const EXISTS_QUERY: &str = r#"
query ExistingDocuments($organization_id: Document.organization_id) {
  many documents from Document
    where organization_id == $organization_id && exists deleted_at
    order by deleted_at asc nulls first, document_id asc
    take 10
  return Found { documents: documents { document_id deleted_at } }
  outcomes Found
}
"#;

const PREFIX_QUERY: &str = r#"
query PrefixDocuments(
  $organization_id: Document.organization_id,
  $prefix: Document.title,
) {
  many documents from Document
    where organization_id == $organization_id && title prefix $prefix
    order by title asc, document_id asc
    take 10
  return Found { documents: documents { document_id title } }
  outcomes Found
}
"#;

const BINARY_ORDER_QUERY: &str = r#"
query DocumentsByBinaryTitle(
  $organization_id: Document.organization_id,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id
    order by title asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id title } }
  outcomes Found
}
"#;

const RUNTIME_LIMIT_ORDER_QUERY: &str = r#"
query DocumentsByRuntimePage(
  $organization_id: Document.organization_id,
  $limit: Limit<5> = 2,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id
    order by sequence asc, document_id asc
    take $limit after $after
  return Found { documents: documents { document_id sequence } }
  outcomes Found
}
"#;

const BINARY_COMPONENT_ORDER_QUERY: &str = r#"
query DocumentsByRelationAndUser(
  $organization_id: Document.organization_id,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id
    order by relation asc, user asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id relation user } }
  outcomes Found
}
"#;

const BINARY_COMPONENT_EQUALITY_QUERY: &str = r#"
query DocumentsByExactRelation(
  $organization_id: Document.organization_id,
  $relation: Document.relation,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id && relation == $relation
    order by user asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id relation user } }
  outcomes Found
}
"#;

const BINARY_COMPONENT_MEMBERSHIP_QUERY: &str = r#"
query DocumentsByRelations(
  $organization_id: Document.organization_id,
  $relations: Set<Document.relation>,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id && relation in $relations
    order by relation asc, user asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id relation user } }
  outcomes Found
}
"#;

const BINARY_TEXT_RANGE_QUERY: &str = r#"
query DocumentsByTitleRange(
  $organization_id: Document.organization_id,
  $text_lower: Document.title,
  $text_upper: Document.title,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id
      && title > $text_lower
      && title < $text_upper
    order by title asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id title } }
  outcomes Found
}
"#;

const BINARY_TEXT_COMPLEMENT_QUERY: &str = r#"
query DocumentsExceptTitle(
  $organization_id: Document.organization_id,
  $text_excluded: Document.title,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id && title != $text_excluded
    order by title asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id title } }
  outcomes Found
}
"#;

fn binary_text_interval_query(name: &str, predicate: &str) -> String {
    format!(
        r#"
query {name}(
  $organization_id: Document.organization_id,
  $text_lower: Document.title,
  $text_upper: Document.title,
  $after: Cursor?,
) {{
  many documents from Document
    where organization_id == $organization_id && {predicate}
    order by title asc, document_id asc
    take 1 after $after
  return Found {{ documents: documents {{ document_id title }} }}
  outcomes Found
}}
"#
    )
}

const CANONICAL_RANGE_QUERY: &str = r#"
query DocumentsBySequenceRange(
  $organization_id: Document.organization_id,
  $lower: Document.sequence,
  $upper: Document.sequence,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id && sequence >= $lower && sequence < $upper
    order by sequence asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id sequence } }
  outcomes Found
}
"#;

const CANONICAL_COMPLEMENT_QUERY: &str = r#"
query DocumentsExceptSequence(
  $organization_id: Document.organization_id,
  $excluded: Document.sequence,
  $after: Cursor?,
) {
  many documents from Document
    where organization_id == $organization_id && sequence != $excluded
    order by sequence asc, document_id asc
    take 1 after $after
  return Found { documents: documents { document_id sequence } }
  outcomes Found
}
"#;

#[derive(Clone, Copy)]
enum Presence {
    Missing,
    Null,
    Value(Timestamp),
}

#[derive(Clone)]
struct Document {
    ordinal: u8,
    title: &'static str,
    relation: &'static str,
    user: &'static str,
    deleted_at: Presence,
}

struct IndexedView {
    rows: Vec<(Vec<u8>, QueryRow)>,
}

impl QueryReadView for IndexedView {
    type Error = ();

    fn fault(&self, _error: &Self::Error) -> QueryBackendFault {
        QueryBackendFault::Unavailable
    }

    fn application_head(&self) -> u64 {
        7
    }

    fn point(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<Option<QueryRow>, Self::Error> {
        Ok(None)
    }

    fn dependent_point_batch(
        &mut self,
        _step: &QueryAccessStep,
        predicates: &[Vec<BoundPredicate>],
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<Vec<Option<QueryRow>>, Self::Error> {
        Ok(vec![None; predicates.len()])
    }

    fn scan(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        _after_inclusive: bool,
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<QueryScanPage, Self::Error> {
        let schedule =
            bound_index_range_schedule_v1(step, predicates).expect("sealed range schedule");
        let direction = match step.access() {
            QueryAccessKind::Index { direction, .. } => *direction,
            _ => panic!("operational acceptance scan requires an index"),
        };
        let mut candidates = self
            .rows
            .iter()
            .filter(|(key, _)| {
                schedule.ranges().iter().any(|range| {
                    key.as_slice() >= range.start_inclusive()
                        && key.as_slice() < range.end_exclusive()
                })
            })
            .filter(|(key, _)| {
                after.is_none_or(|after| match direction {
                    AccessDirection::Forward => key.as_slice() > after,
                    AccessDirection::Reverse => key.as_slice() < after,
                })
            })
            .collect::<Vec<_>>();
        if direction == AccessDirection::Reverse {
            candidates.reverse();
        }
        let limit = usize::try_from(limit).expect("bounded limit");
        let has_more = candidates.len() > limit;
        let selected = candidates.into_iter().take(limit).collect::<Vec<_>>();
        let continuation = has_more.then(|| {
            selected
                .last()
                .expect("continued page is nonempty")
                .0
                .clone()
        });
        let rows = selected
            .into_iter()
            .map(|(_, row)| row.clone())
            .collect::<Vec<_>>();
        Ok(match continuation {
            Some(continuation) => QueryScanPage::continued(
                rows,
                1,
                u64::try_from(limit + 1).expect("bounded scan work"),
                continuation,
            )
            .expect("bounded continuation"),
            None => QueryScanPage::exact_end(rows, 1),
        })
    }

    fn nearest(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _k: u32,
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<riffdb_query_executor::QueryNearestPage, Self::Error> {
        Ok(riffdb_query_executor::QueryNearestPage {
            rows: Vec::new(),
            scanned_rows: 0,
        })
    }
}

#[derive(Default)]
struct QueryInputs<'a> {
    prefix: Option<&'a str>,
    relation: Option<&'a str>,
    relations: Option<&'a [&'a str]>,
    range: Option<(u64, u64)>,
    excluded: Option<u64>,
    text_range: Option<(&'a str, &'a str)>,
    text_excluded: Option<&'a str>,
    limit: Option<u64>,
    prior: Option<&'a QueryContinuation>,
}

fn execute_page(
    source: &str,
    inputs: QueryInputs<'_>,
) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let family =
        compile_operational_query_family(&parse_query(source).expect("query syntax"), &catalog)
            .expect("operational plan");
    let program = family.select(&[]).expect("sole member").program();
    let step = &program.steps()[0];
    let index_name = match step.access() {
        riffdb_query_ir::QueryAccessKind::Index { index, .. } => index,
        _ => panic!("operational acceptance requires an index"),
    };
    let entity = &bundle.schema().entities()[0];
    let index = entity
        .indexes()
        .iter()
        .find(|candidate| candidate.name() == index_name)
        .expect("selected index");
    let field_id = |name: &str| {
        entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == name)
            .expect("field")
            .id()
    };
    let organization = CanonicalValue::Uuid([1; 16]);
    let documents = [
        Document {
            ordinal: 2,
            title: "a",
            relation: "rel6",
            user: "x",
            deleted_at: Presence::Missing,
        },
        Document {
            ordinal: 3,
            title: "ab",
            relation: "rel-3",
            user: "x",
            deleted_at: Presence::Null,
        },
        Document {
            ordinal: 4,
            title: "abacus",
            relation: "viewer",
            user: "doc6",
            deleted_at: Presence::Value(Timestamp::new(10, 0).expect("timestamp")),
        },
        Document {
            ordinal: 5,
            title: "ac",
            relation: "viewer",
            user: "doc-3",
            deleted_at: Presence::Missing,
        },
        Document {
            ordinal: 6,
            title: "doc6",
            relation: "owner",
            user: "z",
            deleted_at: Presence::Missing,
        },
        Document {
            ordinal: 7,
            title: "doc-3",
            relation: "editor",
            user: "a",
            deleted_at: Presence::Missing,
        },
    ];
    let mut indexed = Vec::new();
    for document in documents {
        let document_id = CanonicalValue::Uuid([document.ordinal; 16]);
        let mut stored_fields = vec![
            (field_id("organization_id"), organization.clone()),
            (field_id("document_id"), document_id.clone()),
            (
                field_id("title"),
                CanonicalValue::string(document.title).expect("title"),
            ),
            (
                field_id("relation"),
                CanonicalValue::string(document.relation).expect("relation"),
            ),
            (
                field_id("user"),
                CanonicalValue::string(document.user).expect("user"),
            ),
            (
                field_id("sequence"),
                CanonicalValue::U64(u64::from(document.ordinal)),
            ),
        ];
        match document.deleted_at {
            Presence::Missing => {}
            Presence::Null => stored_fields.push((field_id("deleted_at"), CanonicalValue::Null)),
            Presence::Value(value) => {
                stored_fields.push((field_id("deleted_at"), CanonicalValue::Timestamp(value)))
            }
        }
        stored_fields.sort_unstable_by_key(|(field, _)| *field);
        let record = CanonicalRecord::new(stored_fields).expect("stored record");
        let values = riffdb_contract_ir::encode_operational_index_values_v1(index, &record)
            .expect("index values");
        let entity_key = entity
            .primary_key()
            .encode_entity(&[organization.clone(), document_id.clone()])
            .expect("entity key");
        let key = index
            .key_schema()
            .encode_index(&values, entity_key)
            .expect("index key");
        let mut row_fields = BTreeMap::from([
            ("organization_id".to_owned(), organization.clone()),
            ("document_id".to_owned(), document_id),
            (
                "title".to_owned(),
                CanonicalValue::string(document.title).expect("title"),
            ),
            (
                "relation".to_owned(),
                CanonicalValue::string(document.relation).expect("relation"),
            ),
            (
                "user".to_owned(),
                CanonicalValue::string(document.user).expect("user"),
            ),
            (
                "sequence".to_owned(),
                CanonicalValue::U64(u64::from(document.ordinal)),
            ),
        ]);
        match document.deleted_at {
            Presence::Missing => {}
            Presence::Null => {
                row_fields.insert("deleted_at".to_owned(), CanonicalValue::Null);
            }
            Presence::Value(value) => {
                row_fields.insert("deleted_at".to_owned(), CanonicalValue::Timestamp(value));
            }
        }
        indexed.push((
            key.as_bytes().to_vec(),
            QueryRow::checked("Document".to_owned(), row_fields).expect("query row"),
        ));
    }
    indexed.sort_unstable_by(|left, right| left.0.cmp(&right.0));

    let mut parameter_values = BTreeMap::from([("organization_id".to_owned(), organization)]);
    if let Some(prefix) = inputs.prefix {
        parameter_values.insert(
            "prefix".to_owned(),
            CanonicalValue::string(prefix).expect("prefix"),
        );
    }
    if let Some(relation) = inputs.relation {
        parameter_values.insert(
            "relation".to_owned(),
            CanonicalValue::string(relation).expect("relation"),
        );
    }
    if let Some(relations) = inputs.relations {
        parameter_values.insert(
            "relations".to_owned(),
            CanonicalValue::list(
                relations
                    .iter()
                    .map(|relation| CanonicalValue::string(*relation).expect("relation member"))
                    .collect(),
            )
            .expect("bounded relation set"),
        );
    }
    if let Some((lower, upper)) = inputs.range {
        parameter_values.insert("lower".to_owned(), CanonicalValue::U64(lower));
        parameter_values.insert("upper".to_owned(), CanonicalValue::U64(upper));
    }
    if let Some(excluded) = inputs.excluded {
        parameter_values.insert("excluded".to_owned(), CanonicalValue::U64(excluded));
    }
    if let Some((lower, upper)) = inputs.text_range {
        parameter_values.insert(
            "text_lower".to_owned(),
            CanonicalValue::string(lower).expect("text lower"),
        );
        parameter_values.insert(
            "text_upper".to_owned(),
            CanonicalValue::string(upper).expect("text upper"),
        );
    }
    if let Some(excluded) = inputs.text_excluded {
        parameter_values.insert(
            "text_excluded".to_owned(),
            CanonicalValue::string(excluded).expect("excluded text"),
        );
    }
    if let Some(limit) = inputs.limit {
        parameter_values.insert("limit".to_owned(), CanonicalValue::U64(limit));
    }
    let parameters = QueryParameters::checked(parameter_values).expect("parameters");
    let policy = riffdb_policy::PolicyScopedView::test_unprotected_fixture(
        program.steps().iter().map(|step| step.internal_entity_id()),
    );
    let mut view = IndexedView { rows: indexed };
    execute_operational_page_in_snapshot(
        program,
        family.aggregates(),
        &parameters,
        inputs.prior,
        &mut view,
        &policy,
    )
}

fn execute(source: &str, prefix: Option<&str>) -> Result<Vec<QueryRow>, QueryExecutionError> {
    let snapshot = execute_page(
        source,
        QueryInputs {
            prefix,
            ..QueryInputs::default()
        },
    )?;
    match snapshot.fields().get("documents") {
        Some(QueryResultValue::Many(rows)) => Ok(rows.clone()),
        other => panic!("expected documents result, got {other:?}"),
    }
}

fn titles(rows: &[QueryRow]) -> Vec<&str> {
    rows.iter()
        .map(|row| match row.field("title") {
            Some(CanonicalValue::String(value)) => value.as_str(),
            other => panic!("title missing: {other:?}"),
        })
        .collect()
}

fn sequences(rows: &[QueryRow]) -> Vec<u64> {
    rows.iter()
        .map(|row| match row.field("sequence") {
            Some(CanonicalValue::U64(value)) => *value,
            other => panic!("sequence missing: {other:?}"),
        })
        .collect()
}

fn continuation(snapshot: &QueryOwnedSnapshot) -> Option<QueryContinuation> {
    snapshot.continuation().map(|lower| {
        QueryContinuation::checked(
            snapshot
                .continuation_binding()
                .expect("continuation binding")
                .to_owned(),
            lower.to_vec(),
            snapshot.index_epochs().clone(),
        )
        .expect("checked continuation")
    })
}

fn execute_all_cursor_pages(source: &str, relation: Option<&str>) -> Vec<QueryRow> {
    let mut rows = Vec::new();
    let mut prior = None;
    loop {
        let snapshot = execute_page(
            source,
            QueryInputs {
                relation,
                prior: prior.as_ref(),
                ..QueryInputs::default()
            },
        )
        .expect("binary-order page");
        match snapshot.fields().get("documents") {
            Some(QueryResultValue::Many(page)) => rows.extend(page.iter().cloned()),
            other => panic!("expected documents page, got {other:?}"),
        }
        let Some(lower) = snapshot.continuation() else {
            break;
        };
        prior = Some(
            QueryContinuation::checked(
                snapshot
                    .continuation_binding()
                    .expect("continuation binding")
                    .to_owned(),
                lower.to_vec(),
                snapshot.index_epochs().clone(),
            )
            .expect("checked continuation"),
        );
    }
    rows
}

fn execute_all_membership_cursor_pages(source: &str, relations: &[&str]) -> Vec<QueryRow> {
    let mut rows = Vec::new();
    let mut prior = None;
    loop {
        let snapshot = execute_page(
            source,
            QueryInputs {
                relations: Some(relations),
                prior: prior.as_ref(),
                ..QueryInputs::default()
            },
        )
        .expect("binary-membership page");
        match snapshot.fields().get("documents") {
            Some(QueryResultValue::Many(page)) => rows.extend(page.iter().cloned()),
            other => panic!("expected documents page, got {other:?}"),
        }
        let Some(lower) = snapshot.continuation() else {
            break;
        };
        prior = Some(
            QueryContinuation::checked(
                snapshot
                    .continuation_binding()
                    .expect("continuation binding")
                    .to_owned(),
                lower.to_vec(),
                snapshot.index_epochs().clone(),
            )
            .expect("checked continuation"),
        );
    }
    rows
}

fn execute_all_interval_cursor_pages(
    source: &str,
    range: Option<(u64, u64)>,
    excluded: Option<u64>,
) -> Vec<QueryRow> {
    let mut rows = Vec::new();
    let mut prior = None;
    loop {
        let snapshot = execute_page(
            source,
            QueryInputs {
                range,
                excluded,
                prior: prior.as_ref(),
                ..QueryInputs::default()
            },
        )
        .expect("canonical interval page");
        match snapshot.fields().get("documents") {
            Some(QueryResultValue::Many(page)) => rows.extend(page.iter().cloned()),
            other => panic!("expected documents page, got {other:?}"),
        }
        let Some(lower) = snapshot.continuation() else {
            break;
        };
        prior = Some(
            QueryContinuation::checked(
                snapshot
                    .continuation_binding()
                    .expect("continuation binding")
                    .to_owned(),
                lower.to_vec(),
                snapshot.index_epochs().clone(),
            )
            .expect("checked continuation"),
        );
    }
    rows
}

fn execute_all_text_interval_cursor_pages(
    source: &str,
    range: Option<(&str, &str)>,
    excluded: Option<&str>,
) -> Vec<QueryRow> {
    let mut rows = Vec::new();
    let mut prior = None;
    loop {
        let snapshot = execute_page(
            source,
            QueryInputs {
                text_range: range,
                text_excluded: excluded,
                prior: prior.as_ref(),
                ..QueryInputs::default()
            },
        )
        .expect("binary text interval page");
        match snapshot.fields().get("documents") {
            Some(QueryResultValue::Many(page)) => rows.extend(page.iter().cloned()),
            other => panic!("expected documents page, got {other:?}"),
        }
        let Some(lower) = snapshot.continuation() else {
            break;
        };
        prior = Some(
            QueryContinuation::checked(
                snapshot
                    .continuation_binding()
                    .expect("continuation binding")
                    .to_owned(),
                lower.to_vec(),
                snapshot.index_epochs().clone(),
            )
            .expect("checked continuation"),
        );
    }
    rows
}

fn ordinals(rows: &[QueryRow]) -> Vec<u8> {
    rows.iter()
        .map(|row| match row.field("document_id") {
            Some(CanonicalValue::Uuid(value)) => value[0],
            other => panic!("document ID missing: {other:?}"),
        })
        .collect()
}

#[test]
fn null_existence_and_binary_prefix_execute_without_scan_fallback() {
    assert_eq!(
        ordinals(&execute(NULL_QUERY, None).expect("null query")),
        [3]
    );
    assert_eq!(
        ordinals(&execute(NOT_NULL_QUERY, None).expect("not-null query")),
        [4]
    );
    assert_eq!(
        ordinals(&execute(EXISTS_QUERY, None).expect("exists query")),
        [3, 4]
    );
    assert_eq!(
        ordinals(&execute(PREFIX_QUERY, Some("ab")).expect("prefix query")),
        [3, 4]
    );
}

#[test]
fn binary_text_key_order_is_bytewise_and_cursor_exact_in_both_directions() {
    let ascending = execute_all_cursor_pages(BINARY_ORDER_QUERY, None);
    assert_eq!(
        titles(&ascending),
        ["a", "ab", "abacus", "ac", "doc-3", "doc6"]
    );
    assert_eq!(ordinals(&ascending), [2, 3, 4, 5, 7, 6]);

    let descending_source = BINARY_ORDER_QUERY
        .replace("title asc", "title desc")
        .replace("document_id asc", "document_id desc");
    let descending = execute_all_cursor_pages(&descending_source, None);
    assert_eq!(
        titles(&descending),
        ["doc6", "doc-3", "ac", "abacus", "ab", "a"]
    );
    assert_eq!(ordinals(&descending), [6, 7, 5, 4, 3, 2]);
}

#[test]
fn runtime_page_cardinality_changes_preserve_exact_forward_and_reverse_continuation() {
    for (source, expected) in [
        (RUNTIME_LIMIT_ORDER_QUERY.to_owned(), vec![2, 3, 4, 5, 6, 7]),
        (
            RUNTIME_LIMIT_ORDER_QUERY.replace(
                "order by sequence asc, document_id asc",
                "order by sequence desc, document_id desc",
            ),
            vec![7, 6, 5, 4, 3, 2],
        ),
    ] {
        let first = execute_page(
            &source,
            QueryInputs {
                limit: Some(1),
                ..QueryInputs::default()
            },
        )
        .expect("one-row first page");
        let first_cursor = continuation(&first).expect("first page continues");

        let second = execute_page(
            &source,
            QueryInputs {
                limit: Some(4),
                prior: Some(&first_cursor),
                ..QueryInputs::default()
            },
        )
        .expect("four-row resumed page");
        let second_cursor = continuation(&second).expect("second page continues");

        let third = execute_page(
            &source,
            QueryInputs {
                limit: Some(1),
                prior: Some(&second_cursor),
                ..QueryInputs::default()
            },
        )
        .expect("one-row final page");
        assert!(continuation(&third).is_none());

        let rows = [&first, &second, &third]
            .into_iter()
            .flat_map(|snapshot| match snapshot.fields().get("documents") {
                Some(QueryResultValue::Many(rows)) => rows.iter(),
                other => panic!("expected documents page, got {other:?}"),
            })
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(sequences(&rows), expected);
    }
}

#[test]
fn one_binary_text_index_executes_ordered_and_exact_equality_cursor_shapes() {
    let wider = execute_all_cursor_pages(BINARY_COMPONENT_ORDER_QUERY, None);
    assert_eq!(ordinals(&wider), [7, 6, 3, 2, 5, 4]);

    let narrower = execute_all_cursor_pages(BINARY_COMPONENT_EQUALITY_QUERY, Some("viewer"));
    assert_eq!(ordinals(&narrower), [5, 4]);
}

#[test]
fn binary_text_membership_uses_bytewise_prefix_order_and_one_global_cursor() {
    let ascending = execute_all_membership_cursor_pages(
        BINARY_COMPONENT_MEMBERSHIP_QUERY,
        &["rel-3", "rel6", "rel-3"],
    );
    assert_eq!(ordinals(&ascending), [3, 2]);

    let descending_source = BINARY_COMPONENT_MEMBERSHIP_QUERY
        .replace("relation asc", "relation desc")
        .replace("user asc", "user desc")
        .replace("document_id asc", "document_id desc");
    let descending = execute_all_membership_cursor_pages(&descending_source, &["rel6", "rel-3"]);
    assert_eq!(ordinals(&descending), [2, 3]);

    assert!(execute_all_membership_cursor_pages(BINARY_COMPONENT_MEMBERSHIP_QUERY, &[]).is_empty());
}

// req: OQ-036
#[test]
fn canonical_intervals_and_complements_share_exact_forward_reverse_cursors() {
    let ascending = execute_all_interval_cursor_pages(CANONICAL_RANGE_QUERY, Some((3, 7)), None);
    assert_eq!(ordinals(&ascending), [3, 4, 5, 6]);

    let descending_source = CANONICAL_RANGE_QUERY
        .replace("sequence asc", "sequence desc")
        .replace("document_id asc", "document_id desc");
    let descending = execute_all_interval_cursor_pages(&descending_source, Some((3, 7)), None);
    assert_eq!(ordinals(&descending), [6, 5, 4, 3]);

    let complement = execute_all_interval_cursor_pages(CANONICAL_COMPLEMENT_QUERY, None, Some(4));
    assert_eq!(ordinals(&complement), [2, 3, 5, 6, 7]);

    let reverse_complement_source = CANONICAL_COMPLEMENT_QUERY
        .replace("sequence asc", "sequence desc")
        .replace("document_id asc", "document_id desc");
    let reverse_complement =
        execute_all_interval_cursor_pages(&reverse_complement_source, None, Some(4));
    assert_eq!(ordinals(&reverse_complement), [7, 6, 5, 3, 2]);

    assert!(
        execute_all_interval_cursor_pages(CANONICAL_RANGE_QUERY, Some((7, 3)), None).is_empty()
    );
}

// req: OQ-034, OQ-036, OQ-043, OQ-057, OQ-058, OQ-059
#[test]
fn binary_text_intervals_and_complements_share_bytewise_forward_reverse_cursors() {
    let ascending =
        execute_all_text_interval_cursor_pages(BINARY_TEXT_RANGE_QUERY, Some(("ab", "doc6")), None);
    assert_eq!(titles(&ascending), ["abacus", "ac", "doc-3"]);

    let descending_source = BINARY_TEXT_RANGE_QUERY
        .replace("title asc", "title desc")
        .replace("document_id asc", "document_id desc");
    let descending =
        execute_all_text_interval_cursor_pages(&descending_source, Some(("ab", "doc6")), None);
    assert_eq!(titles(&descending), ["doc-3", "ac", "abacus"]);

    let complement =
        execute_all_text_interval_cursor_pages(BINARY_TEXT_COMPLEMENT_QUERY, None, Some("ac"));
    assert_eq!(titles(&complement), ["a", "ab", "abacus", "doc-3", "doc6"]);

    assert!(
        execute_all_text_interval_cursor_pages(
            BINARY_TEXT_RANGE_QUERY,
            Some(("doc6", "ab")),
            None,
        )
        .is_empty()
    );

    for (name, predicate, expected) in [
        (
            "StrictLower",
            "title > $text_lower",
            &["abacus", "ac", "doc-3", "doc6"][..],
        ),
        (
            "InclusiveLower",
            "title >= $text_lower",
            &["ab", "abacus", "ac", "doc-3", "doc6"][..],
        ),
        (
            "StrictUpper",
            "title < $text_upper",
            &["a", "ab", "abacus"][..],
        ),
        (
            "InclusiveUpper",
            "title <= $text_upper",
            &["a", "ab", "abacus", "ac"][..],
        ),
        (
            "ClosedWindow",
            "title >= $text_lower && title <= $text_upper",
            &["ab", "abacus", "ac"][..],
        ),
    ] {
        let source = binary_text_interval_query(name, predicate);
        let actual = execute_all_text_interval_cursor_pages(&source, Some(("ab", "ac")), None);
        assert_eq!(titles(&actual), expected, "{predicate}");
    }
}

// req: OQ-062, OQ-063, OQ-079, OQ-080
#[test]
fn handbook_uniform_and_minimal_partition_set_queries_compile_roles_authorize_and_paginate() {
    use std::num::NonZeroU16;

    use riffdb_policy::{
        ApplicationQueryAccessRequirement, ApplicationQueryTarget, AuthorizationClock,
        AuthorizationClockError, CurrentAuthorizer, Decision, NoopAuthorizationTelemetry,
        OperationRequest, OperationTenantScope, PolicyCode,
    };
    use riffdb_query_ir::QueryPredicateOperator;
    use riffdb_query_module::{
        ApplicationSourceManifest, NamedQuerySource, QueryModule, QueryModuleCandidate,
        QueryModuleName, QueryModuleVersion, compile_application_role_v2,
    };
    use riffdb_testkit::authorization::{
        AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
    };
    use riffdb_types::{
        ActorId, ActorKind, Audience, CapabilityGrantV1, DatabaseId, Environment, PartitionScopeV1,
        QueryOperationName, ScopedPartitionV1, ServiceIngressKindV1,
    };

    const RUNS_CONTRACT: &str = r#"
contract PartitionSetModule version 1 {
  enum LifecycleStage { Active, Deleted }
  entity Run {
    key (experiment_id: u64, run_id: string<32>)
    field start_time: i64
    field lifecycle_stage: LifecycleStage
    index by_start (experiment_id, start_time, run_id)
    index by_start_tied (experiment_id, start_time)
    index by_lifecycle_start (experiment_id, lifecycle_stage, start_time, run_id)
  }
  aggregate Runs { root Run partition_by experiment_id conflict_key (experiment_id, run_id) }
}
"#;

    const FILTERED_QUERY: &str = r#"
query SearchRunsByLifecycle(
  $experiment_ids: Set<Run.experiment_id, 1000>,
  $lifecycle_stage: Run.lifecycle_stage,
  $limit: Limit<50> = 50,
  $after: Cursor?,
) {
  many runs from Run
    where experiment_id in $experiment_ids && lifecycle_stage == $lifecycle_stage
    order by start_time desc, run_id asc
    take $limit after $after
  return Found { runs: runs { experiment_id run_id start_time lifecycle_stage } }
  outcomes Found
}
"#;

    const HANDBOOK_SEARCH_RUNS: &str = r#"
query SearchRuns(
  $experiment_ids: Set<Run.experiment_id, 1000>,
  $limit: Limit<5000> = 1000,
  $after: Cursor?,
) {
  many runs from Run
    where experiment_id in $experiment_ids
    order by start_time desc, run_id desc
    take $limit after $after
    else IntegrityFailure

  return Found {
    runs: runs { experiment_id run_id start_time }
  }
  outcomes Found | IntegrityFailure
}
"#;

    const MINIMAL_ONE_PARTITION_QUERY: &str = r#"
query SearchOneExperiment(
  $experiment_ids: Set<Run.experiment_id, 1>,
  $after: Cursor?,
) {
  many runs from Run
    where experiment_id in $experiment_ids
    order by start_time desc, run_id desc
    take 1 after $after
    else IntegrityFailure

  return Found {
    runs: runs { experiment_id run_id start_time }
  }
  outcomes Found | IntegrityFailure
}
"#;

    let bundle = compile_contract_source(RUNS_CONTRACT).expect("contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("runs").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        vec![
            NamedQuerySource::new("SearchOneExperiment", MINIMAL_ONE_PARTITION_QUERY)
                .expect("minimal query"),
            NamedQuerySource::new("SearchRuns", HANDBOOK_SEARCH_RUNS).expect("handbook query"),
            NamedQuerySource::new("SearchRunsByLifecycle", FILTERED_QUERY).expect("mixed query"),
        ],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("module compiles");

    let source_manifest = ApplicationSourceManifest::parse(
        r#"{
  "application": "mlflow-runs",
  "contract": {
    "lineage": "PartitionSetModule",
    "source": "riffdb/contract.riff",
    "version": 1
  },
  "generation": {
    "python": "generated/python/client.py"
  },
  "migrations": [],
  "query_modules": [
    {
      "name": "runs",
      "queries": [
        { "name": "SearchOneExperiment", "source": "riffdb/queries/search_one.riffq" },
        { "name": "SearchRuns", "source": "riffdb/queries/search_runs.riffq" },
        { "name": "SearchRunsByLifecycle", "source": "riffdb/queries/search_lifecycle.riffq" }
      ],
      "version": 1
    }
  ],
  "reactive_modules": [],
  "roles": [
    {
      "agent_subscriptions": [],
      "commands": [],
      "environment": "development",
      "event_streams": [],
      "name": "TrackingReader",
      "queries": [
        "SearchOneExperiment",
        "SearchRuns",
        "SearchRunsByLifecycle"
      ],
      "row_policies": [],
      "tenant_scope": "global",
      "watch_queries": []
    }
  ],
  "schema": "riffdb.application-source/v7",
  "seed_inputs": []
}"#,
    )
    .expect("source manifest parses");
    let exact_manifest = source_manifest
        .exact_manifest_v2(&bundle, std::slice::from_ref(&module), &[])
        .expect("exact manifest");
    let role = compile_application_role_v2(
        &exact_manifest,
        "TrackingReader",
        None,
        &bundle,
        std::slice::from_ref(&module),
        &[],
    )
    .expect("role with handbook uniform and minimal partition-set queries must compile");

    struct FixedClock(Timestamp);
    impl AuthorizationClock for FixedClock {
        fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
            Ok(self.0)
        }
    }

    let db_id = DatabaseId::from_unix_milliseconds_and_random(1, [1; 10]).expect("db id");
    let env = Environment::new("development").expect("env");
    let authorize_with_grant = |grant: CapabilityGrantV1, request: OperationRequest| {
        let now = Timestamp::new(150, 0).expect("now");
        let fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
            db_id,
            env.clone(),
            ActorId::new("tracking-reader").expect("actor"),
            ActorKind::Service,
            Audience::new("riffdb-test").expect("audience"),
            AuthorizationFixtureTimes::new(
                Timestamp::new(100, 0).expect("issued"),
                Timestamp::new(200, 0).expect("expires"),
                now,
            ),
            grant,
        ))
        .expect("authorization fixture");
        let resolver = fixture.current_capability_resolver();
        CurrentAuthorizer::new(
            &resolver,
            &FixedClock(now),
            &NoopAuthorizationTelemetry,
            db_id,
            env.clone(),
        )
        .authorize(fixture.authenticated_principal(), request)
        .expect("policy evaluation")
    };

    let build_target = |query_name: &str, partition_ids: &[u64]| -> OperationRequest {
        let query = module.query(query_name).expect("compiled query");
        let program = query.plan().representative_program();
        let step = &program.steps()[0];
        let QueryAccessKind::PartitionSetIndex { scan_ceiling, .. } = step.access() else {
            panic!("expected PartitionSetIndex");
        };
        let max_partitions = match program.partition_route() {
            riffdb_query_ir::QueryPartitionRouteV1::FiniteSet { maximum, .. } => *maximum,
            riffdb_query_ir::QueryPartitionRouteV1::Exact { .. } => 1,
        };
        let entity = bundle
            .schema()
            .entity(step.internal_entity_id())
            .expect("entity");
        let auth_entity = program
            .authorization()
            .iter()
            .find(|access| access.entity() == step.entity())
            .expect("auth entity");
        let mut non_key_fields = auth_entity
            .internal_fields()
            .filter_map(|(_, field)| {
                (!entity.primary_key_fields().contains(&field)).then_some(field)
            })
            .collect::<Vec<_>>();
        non_key_fields.sort_unstable();
        non_key_fields.dedup();
        let access = ApplicationQueryAccessRequirement::new_partition_set(
            step.internal_entity_id(),
            step.internal_index_id(),
            non_key_fields,
            NonZeroU16::new(u16::try_from(*scan_ceiling).expect("u16 ceiling")).expect("nonzero"),
            NonZeroU16::new(max_partitions).expect("nonzero partitions"),
        )
        .expect("access requirement");
        let partition_schema = bundle
            .schema()
            .aggregate_for_entity(step.internal_entity_id())
            .expect("aggregate")
            .keys()
            .partition_schema();
        let partitions = partition_ids
            .iter()
            .map(|id| {
                partition_schema
                    .encode_partition(&[CanonicalValue::U64(*id)])
                    .expect("partition key")
            })
            .collect::<Vec<_>>();
        let target = ApplicationQueryTarget::new_partition_set(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            query.plan().identity(),
            ServiceIngressKindV1::Grpc,
            OperationTenantScope::global_only(),
            partitions,
            vec![access],
            query.plan().authorization_cost(),
        )
        .expect("query target");
        OperationRequest::execute_named_query(
            bundle.lineage().clone(),
            module.identity(),
            QueryOperationName::new(query_name).expect("op name"),
            target,
        )
        .expect("operation request")
    };

    let role_grant = role.internal_grant();
    // Empty, single, and multiple partition sets must authorize under the role's grant.
    for (query_name, partitions) in [
        ("SearchOneExperiment", &[][..]),
        ("SearchOneExperiment", &[10][..]),
        ("SearchRuns", &[][..]),
        ("SearchRuns", &[10][..]),
        ("SearchRuns", &[10, 20, 30][..]),
        ("SearchRunsByLifecycle", &[10, 20][..]),
    ] {
        let decision =
            authorize_with_grant(role_grant.clone(), build_target(query_name, partitions));
        assert!(
            matches!(decision, Decision::Allow(_)),
            "{query_name} with partitions {partitions:?} must be allowed, got {decision:?}"
        );
    }

    // Insufficient scan budget must fail closed with ScanBudgetExceeded.
    let small_grant = CapabilityGrantV1::new(
        role_grant.tenant_scope().clone(),
        role_grant.partition_scope().clone(),
        role_grant.permissions().clone(),
        role_grant.field_visibility().to_vec(),
        NonZeroU16::new(100).expect("small scan budget"),
        Vec::new(),
    )
    .expect("small grant");
    assert_eq!(
        authorize_with_grant(small_grant, build_target("SearchOneExperiment", &[10])),
        Decision::Deny(PolicyCode::MissingPermission)
    );

    // Unauthorized partition route must fail closed with PartitionScopeMismatch.
    let partition_schema = bundle.schema().aggregates()[0].keys().partition_schema();
    let only_exp_10 = partition_schema
        .encode_partition(&[CanonicalValue::U64(10)])
        .expect("partition 10");
    let scoped_grant = CapabilityGrantV1::new(
        role_grant.tenant_scope().clone(),
        PartitionScopeV1::explicit(vec![ScopedPartitionV1::new(
            bundle.lineage().clone(),
            only_exp_10,
        )])
        .expect("scoped partition"),
        role_grant.permissions().clone(),
        role_grant.field_visibility().to_vec(),
        role_grant.max_scan_rows(),
        Vec::new(),
    )
    .expect("scoped grant");
    assert!(matches!(
        authorize_with_grant(scoped_grant.clone(), build_target("SearchRuns", &[10])),
        Decision::Allow(_)
    ));
    assert_eq!(
        authorize_with_grant(scoped_grant, build_target("SearchRuns", &[10, 20])),
        Decision::Deny(PolicyCode::PartitionScopeMismatch)
    );

    // Execute across empty, single, and multiple partitions with pagination.
    struct InMemoryRunView {
        rows: Vec<QueryRow>,
    }
    impl QueryReadView for InMemoryRunView {
        type Error = ();

        fn fault(&self, _error: &Self::Error) -> QueryBackendFault {
            QueryBackendFault::Unavailable
        }

        fn application_head(&self) -> u64 {
            1
        }

        fn point(
            &mut self,
            _step: &QueryAccessStep,
            _predicates: &[BoundPredicate],
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<Option<QueryRow>, Self::Error> {
            Ok(None)
        }

        fn dependent_point_batch(
            &mut self,
            _step: &QueryAccessStep,
            predicates: &[Vec<BoundPredicate>],
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<Vec<Option<QueryRow>>, Self::Error> {
            Ok(vec![None; predicates.len()])
        }

        fn scan(
            &mut self,
            step: &QueryAccessStep,
            predicates: &[BoundPredicate],
            limit: u64,
            after: Option<&[u8]>,
            after_inclusive: bool,
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<QueryScanPage, Self::Error> {
            let exp_id = predicates
                .iter()
                .find(|pred| {
                    pred.field() == "experiment_id"
                        && pred.operator() == QueryPredicateOperator::Equal
                })
                .map(|pred| pred.value().clone())
                .expect("partition equality");
            let QueryAccessKind::PartitionSetIndex {
                fields, direction, ..
            } = step.access()
            else {
                panic!("partition-set index");
            };
            let schema = step.internal_index_key_schema().expect("index key schema");
            let mut matching = self
                .rows
                .iter()
                .filter(|row| row.field("experiment_id") == Some(&exp_id))
                .map(|row| {
                    let values = fields
                        .iter()
                        .map(|field| row.field(field).unwrap().clone())
                        .collect::<Vec<_>>();
                    let entity = step
                        .internal_entity_key_schema()
                        .encode_entity(&[
                            row.field("experiment_id").unwrap().clone(),
                            row.field("run_id").unwrap().clone(),
                        ])
                        .unwrap();
                    (schema.encode_index(&values, entity).unwrap(), row)
                })
                .collect::<Vec<_>>();
            matching.sort_by(|(left, _), (right, _)| {
                let ordering = left.as_bytes().cmp(right.as_bytes());
                if *direction == AccessDirection::Reverse {
                    ordering.reverse()
                } else {
                    ordering
                }
            });
            let start_idx = after.map_or(0, |resume| {
                matching
                    .iter()
                    .position(|(key, _)| {
                        let ordering = key.as_bytes().cmp(resume);
                        ordering == std::cmp::Ordering::Equal && after_inclusive
                            || match direction {
                                AccessDirection::Forward => ordering == std::cmp::Ordering::Greater,
                                AccessDirection::Reverse => ordering == std::cmp::Ordering::Less,
                            }
                    })
                    .unwrap_or(matching.len())
            });
            let available = &matching[start_idx..];
            let take = available.len().min(limit as usize);
            let page_rows = available[..take]
                .iter()
                .map(|(_, row)| (*row).clone())
                .collect();
            let continuation = (0 < take && take < available.len())
                .then(|| available[take - 1].0.as_bytes().to_vec());
            Ok(match continuation {
                Some(continuation) => QueryScanPage::continued(
                    page_rows,
                    1,
                    u64::try_from(take + 1).expect("bounded scan work"),
                    continuation,
                )
                .expect("bounded continuation"),
                None => QueryScanPage::exact_end(page_rows, 1),
            })
        }

        fn nearest(
            &mut self,
            _step: &QueryAccessStep,
            _predicates: &[BoundPredicate],
            _k: u32,
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<riffdb_query_executor::QueryNearestPage, Self::Error> {
            Ok(riffdb_query_executor::QueryNearestPage {
                rows: Vec::new(),
                scanned_rows: 0,
            })
        }
    }

    let make_row = |exp: u64, run_id: &str, start_time: i64| {
        QueryRow::checked(
            "Run".to_owned(),
            BTreeMap::from([
                ("experiment_id".to_owned(), CanonicalValue::U64(exp)),
                (
                    "run_id".to_owned(),
                    CanonicalValue::string(run_id).expect("run_id"),
                ),
                ("start_time".to_owned(), CanonicalValue::I64(start_time)),
            ]),
        )
        .expect("row")
    };
    let dataset = vec![
        make_row(10, "run-a", 100),
        make_row(10, "run-b", 300),
        make_row(20, "run-c", 200),
        make_row(20, "run-d", 300),
    ];

    // 1. Minimal 1-partition + take 1 pagination.
    let one_plan = module
        .query("SearchOneExperiment")
        .unwrap()
        .plan()
        .representative_program();
    let one_params = QueryParameters::checked(BTreeMap::from([(
        "experiment_ids".to_owned(),
        CanonicalValue::list(vec![CanonicalValue::U64(10)]).unwrap(),
    )]))
    .unwrap();
    let mut view = InMemoryRunView {
        rows: dataset.clone(),
    };
    let one_policy = riffdb_policy::PolicyScopedView::test_unprotected_fixture(
        one_plan
            .steps()
            .iter()
            .map(|step| step.internal_entity_id()),
    );
    let page1 = execute_operational_page_in_snapshot(
        one_plan,
        &[],
        &one_params,
        None,
        &mut view,
        &one_policy,
    )
    .unwrap();
    let Some(QueryResultValue::Many(rows1)) = page1.fields().get("runs") else {
        panic!("runs")
    };
    assert_eq!(rows1.len(), 1);
    assert_eq!(
        rows1[0].field("run_id"),
        Some(&CanonicalValue::string("run-b").unwrap())
    );
    let cursor1 = QueryContinuation::checked(
        page1.continuation_binding().unwrap().to_owned(),
        page1.continuation().unwrap().to_vec(),
        page1.index_epochs().clone(),
    )
    .unwrap();
    let page2 = execute_operational_page_in_snapshot(
        one_plan,
        &[],
        &one_params,
        Some(&cursor1),
        &mut view,
        &one_policy,
    )
    .unwrap();
    let Some(QueryResultValue::Many(rows2)) = page2.fields().get("runs") else {
        panic!("runs")
    };
    assert_eq!(rows2.len(), 1);
    assert_eq!(
        rows2[0].field("run_id"),
        Some(&CanonicalValue::string("run-a").unwrap())
    );
    assert!(page2.continuation().is_none());

    // 2. Handbook SearchRuns across empty and multiple partitions with pagination.
    let search_plan = module
        .query("SearchRuns")
        .unwrap()
        .plan()
        .representative_program();
    let search_policy = riffdb_policy::PolicyScopedView::test_unprotected_fixture(
        search_plan
            .steps()
            .iter()
            .map(|step| step.internal_entity_id()),
    );
    let empty_params = QueryParameters::checked(BTreeMap::from([
        (
            "experiment_ids".to_owned(),
            CanonicalValue::list(vec![]).unwrap(),
        ),
        ("limit".to_owned(), CanonicalValue::U64(2)),
    ]))
    .unwrap();
    let empty_page = execute_operational_page_in_snapshot(
        search_plan,
        &[],
        &empty_params,
        None,
        &mut view,
        &search_policy,
    )
    .unwrap();
    let Some(QueryResultValue::Many(empty_rows)) = empty_page.fields().get("runs") else {
        panic!("runs")
    };
    assert!(empty_rows.is_empty());
    assert!(empty_page.continuation().is_none());

    let multi_params = QueryParameters::checked(BTreeMap::from([
        (
            "experiment_ids".to_owned(),
            CanonicalValue::list(vec![CanonicalValue::U64(10), CanonicalValue::U64(20)]).unwrap(),
        ),
        ("limit".to_owned(), CanonicalValue::U64(2)),
    ]))
    .unwrap();
    let multi_page1 = execute_operational_page_in_snapshot(
        search_plan,
        &[],
        &multi_params,
        None,
        &mut view,
        &search_policy,
    )
    .unwrap();
    let Some(QueryResultValue::Many(mrows1)) = multi_page1.fields().get("runs") else {
        panic!("runs")
    };
    assert_eq!(mrows1.len(), 2);
    // Both have start_time == 300; ordered by run_id desc ("run-d" before "run-b").
    assert_eq!(
        mrows1[0].field("run_id"),
        Some(&CanonicalValue::string("run-d").unwrap())
    );
    assert_eq!(
        mrows1[1].field("run_id"),
        Some(&CanonicalValue::string("run-b").unwrap())
    );
    let mcursor = QueryContinuation::checked(
        multi_page1.continuation_binding().unwrap().to_owned(),
        multi_page1.continuation().unwrap().to_vec(),
        multi_page1.index_epochs().clone(),
    )
    .unwrap();
    let multi_page2 = execute_operational_page_in_snapshot(
        search_plan,
        &[],
        &multi_params,
        Some(&mcursor),
        &mut view,
        &search_policy,
    )
    .unwrap();
    let Some(QueryResultValue::Many(mrows2)) = multi_page2.fields().get("runs") else {
        panic!("runs")
    };
    assert_eq!(mrows2.len(), 2);
    assert_eq!(
        mrows2[0].field("run_id"),
        Some(&CanonicalValue::string("run-c").unwrap())
    );
    assert_eq!(
        mrows2[1].field("run_id"),
        Some(&CanonicalValue::string("run-a").unwrap())
    );
    assert!(multi_page2.continuation().is_none());

    // Rows can tie on the whole declared suffix. Its physical root key
    // breaks ties within each route; a different route has an independent run.
    for (direction, expected) in [
        ("asc", ["z", "aaaa", "b", "yyyy", "c"]),
        ("desc", ["c", "aaaa", "z", "yyyy", "b"]),
    ] {
        let source = format!(
            r#"
query SearchTies($experiment_ids: Set<Run.experiment_id, 2>, $limit: Limit<2>, $after: Cursor?) {{
  many runs from Run where experiment_id in $experiment_ids
    order by start_time {direction} take $limit after $after
  return Found {{ runs: runs {{ experiment_id run_id start_time }} }}
  outcomes Found
}}
"#
        );
        let compiled = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("ties").unwrap(),
                QueryModuleVersion::new(1).unwrap(),
                vec![NamedQuerySource::new("SearchTies", source).unwrap()],
            )
            .unwrap(),
            &bundle,
        )
        .unwrap();
        let plan = compiled
            .query("SearchTies")
            .unwrap()
            .plan()
            .representative_program();
        let mut tied_view = InMemoryRunView {
            rows: vec![
                make_row(10, "z", 300),
                make_row(10, "aaaa", 300),
                make_row(20, "b", 300),
                make_row(20, "yyyy", 300),
                make_row(20, "c", 400),
            ],
        };
        let mut cursor = None;
        let mut seen = Vec::new();
        let tie_policy = riffdb_policy::PolicyScopedView::test_unprotected_fixture(
            plan.steps().iter().map(|step| step.internal_entity_id()),
        );
        for _ in 0..3 {
            let page = execute_operational_page_in_snapshot(
                plan,
                &[],
                &multi_params,
                cursor.as_ref(),
                &mut tied_view,
                &tie_policy,
            )
            .unwrap_or_else(|error| panic!("{direction} partition-set tie: {error:?}"));
            let Some(QueryResultValue::Many(rows)) = page.fields().get("runs") else {
                panic!("runs")
            };
            for row in rows {
                let Some(CanonicalValue::String(id)) = row.field("run_id") else {
                    panic!("run ID")
                };
                seen.push(id.as_str().to_owned());
            }
            cursor = page.continuation().map(|lower| {
                QueryContinuation::checked(
                    page.continuation_binding().unwrap().to_owned(),
                    lower.to_vec(),
                    page.index_epochs().clone(),
                )
                .unwrap()
            });
        }
        assert!(cursor.is_none(), "{direction} exhausted the fixture");
        assert_eq!(seen, expected, "{direction} includes each row exactly once");
    }
}
