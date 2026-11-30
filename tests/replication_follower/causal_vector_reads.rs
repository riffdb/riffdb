//! Causal vector reads at the primary wait for the caller's token, not for the
//! projection to catch the moving storage head (ADR-0412).
//!
//! A writer in another organization keeps the head moving for the whole run.
//! Before ADR-0412 the primary served a vector read only while the published
//! projection epoch equalled the head, so every causal read here was refused
//! `FreshnessUnsatisfied` after its full declared wait.
// req: VEC-005, VEC-011

use super::columnar_reads::{authority, deploy};
use super::support::*;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, AttemptBudget, CallMetadata,
    NamedQuery, NamedQueryResult, QueryOptions, RiffDbClient, StableApplicationClient, v1,
};
use riffdb_errors::ApplicationErrorCode;
use riffdb_types::{CanonicalVector, RequestId};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The caller's organization; every read is scoped to it.
const CALLER_ORGANIZATION: u8 = 0x11;
/// The background writer's organization, irrelevant to the caller's partition.
const OTHER_ORGANIZATION: u8 = 0x22;
/// Causal reads of the caller's own write taken under the background writer.
const READS: usize = 20;
/// `max_wait_ms` declared by `fixtures/vector-exit/similar_documents.riffq`.
const DECLARED_WAIT: Duration = Duration::from_millis(5000);
/// Concurrent background writers in the other organization.
const WRITERS: usize = 4;
/// Publishes after which the vector freshness wait gave up before ADR-0412.
const PUBLISH_CAP_BEFORE_ADR_0412: u64 = 64;
/// Far below the 30 s client deadline, so a refusal inside it was ended by
/// the declared wait and not by the request deadline.
const DECLARED_WAIT_CEILING: Duration = Duration::from_secs(15);

/// Commits one embedded document and returns its document id and commit token.
async fn put(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    organization: u8,
    ordinal: u64,
) -> ([u8; 16], u64) {
    let mut random = [0u8; 10];
    random[..8].copy_from_slice(&ordinal.to_be_bytes());
    random[8] = organization;
    let mut document = [0u8; 16];
    document[..8].copy_from_slice(&ordinal.to_be_bytes());
    document[8] = 0x80;
    document[15] = organization;
    let mut fields = [
        (
            "idempotency_key",
            v1::value::Kind::StringValue(format!("causal-vector-{organization}-{ordinal}")),
        ),
        (
            "organization_id",
            v1::value::Kind::UuidValue(vec![organization; 16]),
        ),
        ("document_id", v1::value::Kind::UuidValue(document.to_vec())),
        ("title", v1::value::Kind::StringValue("title".into())),
        ("body", v1::value::Kind::StringValue("body".into())),
        (
            "embedding",
            v1::value::Kind::VectorValue(v1::VectorValue {
                components: vec![1.0, (ordinal % 7) as f32, 0.0, 0.5],
            }),
        ),
        (
            "submitted_model",
            v1::value::Kind::StringValue("embed-v1".into()),
        ),
        (
            "submitted_version",
            v1::value::Kind::StringValue("2026-08-21".into()),
        ),
    ]
    .into_iter()
    .map(|(name, kind)| v1::ValueField {
        name: name.into(),
        field_id: None,
        value: Some(v1::Value { kind: Some(kind) }),
    })
    .collect::<Vec<_>>();
    fields.sort_by(|left, right| left.name.cmp(&right.name));
    let response = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: RequestId::from_unix_milliseconds_and_random(1000, random)
                    .unwrap()
                    .as_bytes()
                    .to_vec(),
                command_name: "CreateEmbeddedDocument".into(),
                expected_contract_version: Some(1),
                input: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
                }),
            },
            caller,
        )
        .await
        .unwrap();
    assert_eq!(response.outcome_type, "Created");
    (document, response.commit_sequence)
}

/// One causal nearest read of the caller's organization, with no client retry.
async fn causal_nearest(
    client: &mut StableApplicationClient,
    caller: &CallMetadata,
    module: [u8; 32],
    token: u64,
) -> Result<NamedQueryResult, Option<ApplicationErrorCode>> {
    let query = NamedQuery::new(
        ApplicationContract::Active,
        "SimilarDocuments",
        Some(module),
        BTreeMap::from([
            (
                "organization_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([CALLER_ORGANIZATION; 16])),
            ),
            (
                "query_vector".into(),
                ApplicationValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).unwrap()),
            ),
            ("k".into(), ApplicationValue::U64(499)),
        ]),
        None,
    )
    .unwrap()
    .with_options(
        QueryOptions::new()
            .read_after_commit(token)
            .with_maximum_attempts(AttemptBudget::new(1).unwrap()),
    )
    .unwrap();
    client
        .execute_named_query(query, caller)
        .await
        .map_err(|error| error.semantic_error().map(|semantic| semantic.code()))
}

/// ADR-0412 Checks: with a writer in another organization, a causal nearest
/// read of the caller's own write is served with frontier at or after its
/// token, and a token above the head is refused after the declared wait.
// req: VEC-005, VEC-010, VEC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn causal_nearest_reads_wait_for_the_token_not_the_moving_head() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (_lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    put(&mut client, &caller, CALLER_ORGANIZATION, 1).await;
    stop(&mut primary);
    fixture.configure_document_projection("primary");
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let mut queries = fixture.application_client().await;

    // Demand the source once with no other writer, so the reads below measure
    // freshness under load and not the first build.
    let (_, warm) = put(&mut client, &caller, CALLER_ORGANIZATION, 2).await;
    causal_nearest(&mut queries, &caller, module, warm)
        .await
        .expect("a causal read with no other writer is served");

    let stopping = Arc::new(AtomicBool::new(false));
    let background_writes = Arc::new(AtomicU64::new(0));
    let mut writers = Vec::with_capacity(WRITERS);
    for writer in 0..WRITERS as u64 {
        let mut background = fixture.client("primary").await;
        let caller = caller.clone();
        let stopping = Arc::clone(&stopping);
        let background_writes = Arc::clone(&background_writes);
        writers.push(tokio::spawn(async move {
            let mut ordinal = 1_000_000 * (writer + 1);
            while !stopping.load(Ordering::Relaxed) {
                ordinal += 1;
                put(&mut background, &caller, OTHER_ORGANIZATION, ordinal).await;
                background_writes.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    let writes_before = background_writes.load(Ordering::Relaxed);
    let mut last_token = warm;
    for read in 0..READS {
        let ordinal = 10 + read as u64;
        let (document, token) = put(&mut client, &caller, CALLER_ORGANIZATION, ordinal).await;
        let result = causal_nearest(&mut queries, &caller, module, token)
            .await
            .unwrap_or_else(|code| {
                panic!(
                    "causal read {read} of the caller's own write at {token} was refused \
                     {code:?} while another organization wrote"
                )
            });
        assert!(
            result.application_head >= token,
            "read {read} reported frontier {} below its token {token}",
            result.application_head
        );
        let rows = &result.fields["documents"].records;
        assert!(
            rows.iter().any(|row| row.fields["document_id"]
                == ApplicationValue::Uuid(ApplicationUuid::from_bytes(document))),
            "read {read} at frontier {} omits the caller's own write at {token}",
            result.application_head
        );
        assert!(rows.iter().all(|row| row.fields["organization_id"]
            == ApplicationValue::Uuid(ApplicationUuid::from_bytes([CALLER_ORGANIZATION; 16]))));
        last_token = token;
    }
    assert!(
        background_writes.load(Ordering::Relaxed) > writes_before,
        "the other organization committed while the causal reads ran"
    );

    // A token the primary has not reached is refused with the typed freshness
    // result only once the declared wait has run, even though the other
    // organization's publishes keep arriving the whole time.
    let unreached = last_token + 1_000_000;
    let writes_before_wait = background_writes.load(Ordering::Relaxed);
    let started = Instant::now();
    let refused = causal_nearest(&mut queries, &caller, module, unreached).await;
    let waited = started.elapsed();
    let writes_during_wait = background_writes.load(Ordering::Relaxed) - writes_before_wait;
    assert_eq!(
        refused.err(),
        Some(Some(ApplicationErrorCode::FreshnessUnsatisfied)),
        "a token above the head is refused FreshnessUnsatisfied"
    );
    assert!(
        waited >= DECLARED_WAIT,
        "refused after {waited:?}, before the declared {DECLARED_WAIT:?} wait ran"
    );
    assert!(
        waited < DECLARED_WAIT_CEILING,
        "refused after {waited:?}: the wait is bounded by the declared wait"
    );
    // More publishes than the 64-observation cap the wait used to have arrived
    // inside it, so a wait that counted publishes would have ended early.
    assert!(
        writes_during_wait > PUBLISH_CAP_BEFORE_ADR_0412,
        "only {writes_during_wait} commits from the other organization landed during the wait"
    );

    stopping.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await.unwrap();
    }
    stop(&mut primary);
}
