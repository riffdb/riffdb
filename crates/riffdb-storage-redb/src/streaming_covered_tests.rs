//! Differential and fail-closed verification for zero-copy streaming
//! covered-index scans and direct streaming covered-index operational
//! aggregates on `RedbStore` + `StorageQueryExecutor`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use riffdb_contract_compiler::compile_contract_source;
use riffdb_policy::PolicyScopedView;
use riffdb_query_compiler::{compile_operational_query_family, compile_query};
use riffdb_query_executor::{
    QueryExecutionError, QueryExecutionPort, QueryParameters, StorageQueryExecutor,
};
use riffdb_query_ir::{QueryAccessProgramV1, SymbolicCatalog};
use riffdb_riffql_syntax::parse_query;
use riffdb_storage_api::{
    AuthoritativeEntityPartitionScanPage, AuthoritativeEntityPartitionScanRequest,
    AuthoritativeIndexScanPage, AuthoritativeIndexScanRequest, AuthoritativePointReader,
    AuthoritativeScanReader, CommitScanPageV1, CommitScanRequest, DurableIndexSchemaBindingV1,
    EntityTarget, FilteredAuthoritativeIndexScanPage, FilteredAuthoritativeIndexScanRequest,
    FilteredAuthoritativeScanReader, IdempotencyIdentity, IndexLayoutEpoch, OwnedSnapshotReader,
    PartitionIndexTarget, ReadSnapshot, SnapshotFenceReader, SnapshotIndexRangePageV1,
    SnapshotIndexRangeRequestV1, SnapshotObservationDecider, SnapshotReader, SnapshotRequest,
    StorageError, StoredCommitRecordV1, StoredDurableEventV1, StoredEntityRecordV1,
    StoredIndexEntryV2, StoredOutcomeV1, StoredProvenanceRecordV1, VectorEvidenceIndexPageV1,
    VectorEvidenceIndexRepository, VectorEvidenceIndexScanRequestV1, VectorHealthObservationV1,
    VectorObservationCountsV1, VectorObservationRepository, VectorObservationTargetV1,
};
use riffdb_types::{
    CanonicalRecord, CanonicalString, CanonicalValue, CommitSequence, ContractLineage,
    CurrencyCode, DatabaseId, Decimal, DecimalSpec, EntityTypeId, EventId, Money, PartitionKeyHash,
    ProvenanceId, Timestamp,
};

use crate::codec::encode_index_entry_v2;
use crate::layout::SECONDARY_INDEXES;
use crate::owned_snapshot::RedbOwnedSnapshot;
use crate::store::{RedbOperationalPorts, RedbStore};

const CONTRACT: &str = r#"
contract StreamingPerf version 1 {
  entity BillingInvoice {
    key (org_id: uuid, invoice_id: string<64>)
    field issued_at: timestamp
    field status: string<32>
    field amount: money<USD>
    field discount: decimal<12, 2>
    field seats: optional<i64>
    field is_enterprise: bool
    field auto_pay: optional<bool>
    index by_org_issued_cover (org_id, issued_at, invoice_id)
      cover (status, amount, discount, seats, is_enterprise, auto_pay)
  }

  entity SlaTask {
    key (org_id: uuid, task_id: string<64>)
    field completed_at: timestamp
    field severity: string<32>
    field duration_ms: i64
    field title: string<128>
    field environment: string<32>
    index by_org_completed_cover (org_id, completed_at, task_id)
      cover (severity, duration_ms, title, environment)
  }

  aggregate BillingInvoices {
    root BillingInvoice
    partition_by org_id
    conflict_key (org_id, invoice_id)
  }

  aggregate SlaTasks {
    root SlaTask
    partition_by org_id
    conflict_key (org_id, task_id)
  }
}
"#;

const QUERY_BILLING_KPI: &str = r#"
query BillingKpiWindow(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at desc, invoice_id desc
        take 240

    aggregate summary from invoices {
        count() as invoice_count
        count() where status == "paid" as paid_count
        count() where status == "overdue" as overdue_count
        sum(amount) as gross_revenue
        sum(amount) where status == "paid" as paid_revenue
        sum(discount) where status == "paid" as discount_total
        sum(seats) where status == "paid" as paid_seats_total
        count() where status == "paid" && seats != null as paid_seats_count
        mean(discount) as avg_discount
        min(issued_at) as min_issued_at
        max(issued_at) as max_issued_at
        any(is_enterprise) where status == "overdue" as has_overdue_enterprise
        all(auto_pay) where status == "paid" as all_paid_autopay
    }

    return Found {
        summary: summary {
            invoice_count
            paid_count
            overdue_count
            gross_revenue
            paid_revenue
            discount_total
            paid_seats_total
            paid_seats_count
            avg_discount
            min_issued_at
            max_issued_at
            has_overdue_enterprise
            all_paid_autopay
        }
    }
    outcomes Found
}
"#;

const QUERY_BILLING_DAY_BUCKET: &str = r#"
query BillingByDay(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at asc, invoice_id asc
        take 240

    aggregate daily from invoices {
        group by day(issued_at) as bucket_day
        count() as invoice_count
        sum(amount) as revenue
        having invoice_count >= 1
        order by bucket_day asc
        take 16
    }

    return Found {
        daily: daily {
            bucket_day
            invoice_count
            revenue
        }
    }
    outcomes Found
}
"#;

const QUERY_BILLING_COVERED_SCAN: &str = r#"
query BillingCoveredRows(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at desc, invoice_id desc
        take 50

    return Found {
        invoices: invoices {
            invoice_id
            issued_at
            status
            amount
            discount
        }
    }
    outcomes Found
}
"#;

const QUERY_SLA_QUANTILES: &str = r#"
query SlaQuantilesWindow(
    $org_id: SlaTask.org_id,
    $window_start: SlaTask.completed_at,
    $window_end: SlaTask.completed_at,
    $breach_threshold_ms: SlaTask.duration_ms
) {
    many tasks from SlaTask
        where org_id == $org_id
          && completed_at >= $window_start
          && completed_at <= $window_end
        order by completed_at desc, task_id desc
        take 240

    aggregate sla_by_severity from tasks {
        group by severity
        count() as sample_count
        count() where duration_ms >= $breach_threshold_ms as breach_count
        median(duration_ms) as p50_ms
        p90(duration_ms) as p90_ms
        p95(duration_ms) as p95_ms
        p99(duration_ms) as p99_ms
        stddev(duration_ms) as stddev_ms
        first(title) as latest_title
        last(title) as oldest_title
        collect_distinct(environment) as environments
        order by p99_ms desc, severity asc
        take 8
    }

    return Found {
        sla_by_severity: sla_by_severity {
            severity
            sample_count
            breach_count
            p50_ms
            p90_ms
            p95_ms
            p99_ms
            stddev_ms
            latest_title
            oldest_title
            environments
        }
    }
    outcomes Found
}
"#;

#[derive(Default)]
struct ScanCounters {
    stream_calls: AtomicUsize,
    page_calls: AtomicUsize,
}

#[derive(Clone)]
struct CountingSnapshotReader {
    inner: Arc<RedbOperationalPorts>,
    counters: Arc<ScanCounters>,
    allow_streaming: bool,
    corrupt_stream_byte: bool,
}

struct CountingSnapshot {
    inner: RedbOwnedSnapshot,
    counters: Arc<ScanCounters>,
    allow_streaming: bool,
    corrupt_stream_byte: bool,
}

impl OwnedSnapshotReader for CountingSnapshotReader {
    type Snapshot<'a> = CountingSnapshot;

    fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        Ok(CountingSnapshot {
            inner: self.inner.open_owned_snapshot()?,
            counters: Arc::clone(&self.counters),
            allow_streaming: self.allow_streaming,
            corrupt_stream_byte: self.corrupt_stream_byte,
        })
    }
}

impl AuthoritativePointReader for CountingSnapshot {
    fn read_entity(
        &self,
        target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        self.inner.read_entity(target)
    }

    fn read_stored_outcome(
        &self,
        identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        self.inner.read_stored_outcome(identity)
    }

    fn read_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        self.inner.read_commit(sequence)
    }

    fn read_provenance(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        self.inner.read_provenance(provenance_id)
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        self.inner.read_durable_event(event_id)
    }
}

impl SnapshotReader for CountingSnapshot {
    fn read_snapshot(&self, request: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        self.inner.read_snapshot(request)
    }

    fn read_decided_snapshot_group(
        &self,
        requests: Vec<(SnapshotRequest, Option<&mut dyn SnapshotObservationDecider>)>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        self.inner.read_decided_snapshot_group(requests)
    }
}

impl AuthoritativeScanReader for CountingSnapshot {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        self.inner.scan_entity_partition(request)
    }

    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        self.inner.scan_index(request)
    }

    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        self.inner.scan_commits(request)
    }
}

impl FilteredAuthoritativeScanReader for CountingSnapshot {
    fn scan_index_filtered(
        &self,
        request: FilteredAuthoritativeIndexScanRequest,
    ) -> Result<FilteredAuthoritativeIndexScanPage, StorageError> {
        self.inner.scan_index_filtered(request)
    }
}

impl VectorObservationRepository for CountingSnapshot {
    fn read_vector_observation(
        &self,
        target: &VectorObservationTargetV1,
    ) -> Result<Option<VectorObservationCountsV1>, StorageError> {
        self.inner.read_vector_observation(target)
    }

    fn read_vector_health_observation(
        &self,
        lineage: &ContractLineage,
    ) -> Result<Option<VectorHealthObservationV1>, StorageError> {
        self.inner.read_vector_health_observation(lineage)
    }
}

impl VectorEvidenceIndexRepository for CountingSnapshot {
    fn scan_vector_evidence_index(
        &self,
        request: &VectorEvidenceIndexScanRequestV1,
    ) -> Result<VectorEvidenceIndexPageV1, StorageError> {
        self.inner.scan_vector_evidence_index(request)
    }
}

impl SnapshotFenceReader for CountingSnapshot {
    fn application_frontier(&self) -> Result<Option<CommitSequence>, StorageError> {
        self.inner.application_frontier()
    }

    fn index_epoch(&self, target: &PartitionIndexTarget) -> Result<u64, StorageError> {
        self.inner.index_epoch(target)
    }

    fn scan_snapshot_index_range(
        &self,
        request: SnapshotIndexRangeRequestV1,
    ) -> Result<SnapshotIndexRangePageV1, StorageError> {
        self.counters.page_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.scan_snapshot_index_range(request)
    }

    fn stream_snapshot_index_range_raw(
        &self,
        request: &SnapshotIndexRangeRequestV1,
        visitor: riffdb_storage_api::BorrowedIndexScanVisitorV1<'_>,
    ) -> Result<Option<bool>, StorageError> {
        if !self.allow_streaming {
            return Ok(None);
        }
        self.counters.stream_calls.fetch_add(1, Ordering::Relaxed);
        if self.corrupt_stream_byte {
            return self
                .inner
                .stream_snapshot_index_range_raw(request, &mut |key, val| {
                    let mut bad = val.to_vec();
                    if let Some(last) = bad.last_mut() {
                        *last ^= 0xff;
                    }
                    visitor(key, &bad)
                });
        }
        self.inner.stream_snapshot_index_range_raw(request, visitor)
    }

    fn partition_unchanged_in_range(
        &self,
        from_exclusive: CommitSequence,
        to_inclusive: CommitSequence,
        entity: EntityTypeId,
        partition_hash: PartitionKeyHash,
        extra_entities: &[EntityTypeId],
    ) -> bool {
        self.inner.partition_unchanged_in_range(
            from_exclusive,
            to_inclusive,
            entity,
            partition_hash,
            extra_entities,
        )
    }
}

fn unprotected_view(program: &QueryAccessProgramV1) -> PolicyScopedView {
    PolicyScopedView::test_unprotected_fixture(
        program
            .steps()
            .iter()
            .map(|step| step.internal_entity_id())
            .collect::<Vec<_>>(),
    )
}

#[test]
fn streaming_covered_scans_and_aggregates_match_non_streaming_oracle_bit_for_bit() {
    let bundle = compile_contract_source(CONTRACT).expect("compile contract");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let kpi_program = compile_operational_query_family(
        &parse_query(QUERY_BILLING_KPI).expect("parse kpi"),
        &catalog,
    )
    .expect("compile kpi")
    .members()[0]
        .program()
        .clone();
    let day_program = compile_operational_query_family(
        &parse_query(QUERY_BILLING_DAY_BUCKET).expect("parse day"),
        &catalog,
    )
    .expect("compile day")
    .members()[0]
        .program()
        .clone();
    let scan_program = compile_query(
        &parse_query(QUERY_BILLING_COVERED_SCAN).expect("parse scan"),
        &catalog,
    )
    .expect("compile scan");
    let sla_program = compile_operational_query_family(
        &parse_query(QUERY_SLA_QUANTILES).expect("parse sla"),
        &catalog,
    )
    .expect("compile sla")
    .members()[0]
        .program()
        .clone();

    let kpi_step = &kpi_program.steps()[0];
    let sla_step = &sla_program.steps()[0];
    assert!(kpi_step.covered_result_layout().is_some());
    assert!(sla_step.covered_result_layout().is_some());

    let scope = tempfile::TempDir::new().expect("tempdir");
    let db_path = scope.path().join("streaming_covered.redb");
    let mut store = RedbStore::open(&db_path).expect("open store");
    let db_id = DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x42; 10])
        .expect("database id");
    let _ = store.initialize_database(db_id).expect("init");
    let ports = Arc::new(
        store
            .into_contract_migration_ports()
            .expect("activate fixture operational ports"),
    );

    // Seed 265 BillingInvoice rows (> 240 limit so we test both within-limit
    // and over-limit continuation!) and 265 SlaTask rows across two orgs.
    let usd = CurrencyCode::new("USD").expect("USD");
    let money_spec = DecimalSpec::new(38, 2).expect("money spec");
    let disc_spec = DecimalSpec::new(12, 2).expect("disc spec");

    let invoice_access = kpi_program
        .internal_entity_access("BillingInvoice")
        .expect("BillingInvoice access");
    let invoice_index_id = kpi_step.internal_index_id().expect("invoice index id");
    let invoice_index_binding = DurableIndexSchemaBindingV1::new(
        bundle.lineage().clone(),
        kpi_step.internal_entity_id(),
        invoice_index_id,
        IndexLayoutEpoch::new(
            kpi_step
                .internal_operational_index_descriptor()
                .expect("inv desc")
                .index_layout_epoch()
                .unwrap_or(std::num::NonZeroU64::MIN),
        ),
    );

    let task_access = sla_program
        .internal_entity_access("SlaTask")
        .expect("SlaTask access");
    let task_index_id = sla_step.internal_index_id().expect("task index id");
    let task_index_binding = DurableIndexSchemaBindingV1::new(
        bundle.lineage().clone(),
        sla_step.internal_entity_id(),
        task_index_id,
        IndexLayoutEpoch::new(
            sla_step
                .internal_operational_index_descriptor()
                .expect("task desc")
                .index_layout_epoch()
                .unwrap_or(std::num::NonZeroU64::MIN),
        ),
    );

    let base_ts = 1_700_000_000_i64;
    let access_write = ports.begin_write().expect("begin write");
    {
        let mut table = access_write
            .transaction()
            .expect("transaction")
            .open_table(SECONDARY_INDEXES)
            .expect("open table");
        let statuses = ["paid", "overdue", "draft"];
        let severities = ["critical", "high", "medium", "low"];
        let envs = ["prod-us", "prod-eu", "staging"];

        for org_idx in [1_u8, 2_u8] {
            let org_val = CanonicalValue::Uuid([org_idx; 16]);
            let inv_part = kpi_step
                .internal_partition_key_schema()
                .encode_partition(std::slice::from_ref(&org_val))
                .expect("inv part");
            let task_part = sla_step
                .internal_partition_key_schema()
                .encode_partition(std::slice::from_ref(&org_val))
                .expect("task part");

            for i in 0..265_u64 {
                let inv_id = CanonicalValue::String(
                    CanonicalString::new(format!("inv-{i:04}")).expect("inv id"),
                );
                let issued_at = CanonicalValue::Timestamp(
                    Timestamp::new(base_ts + (i as i64) * 3_600, 0).expect("ts"),
                );
                let ent_key = kpi_step
                    .internal_entity_key_schema()
                    .encode_entity(&[org_val.clone(), inv_id.clone()])
                    .expect("ent key");
                let idx_key = kpi_step
                    .internal_index_key_schema()
                    .expect("idx schema")
                    .encode_index(&[org_val.clone(), issued_at, inv_id], ent_key)
                    .expect("idx key");
                let status = statuses[(i as usize) % statuses.len()];
                let amount = Money::new(
                    usd,
                    Decimal::new(money_spec, ((i + 1) * 1_250) as i128).expect("amount"),
                );
                let discount = Decimal::new(disc_spec, ((i % 7) * 50) as i128).expect("disc");
                let seats = if i % 4 == 0 {
                    CanonicalValue::Null
                } else {
                    CanonicalValue::I64(5 + (i % 20) as i64)
                };
                let auto_pay = if i % 13 == 0 {
                    CanonicalValue::Null
                } else {
                    CanonicalValue::Bool(i % 9 != 0)
                };
                let covered = CanonicalRecord::new(vec![
                    (
                        invoice_access.internal_field_id("status").expect("status"),
                        CanonicalValue::String(CanonicalString::new(status).expect("status")),
                    ),
                    (
                        invoice_access.internal_field_id("amount").expect("amount"),
                        CanonicalValue::Money(amount),
                    ),
                    (
                        invoice_access
                            .internal_field_id("discount")
                            .expect("discount"),
                        CanonicalValue::Decimal(discount),
                    ),
                    (
                        invoice_access.internal_field_id("seats").expect("seats"),
                        seats,
                    ),
                    (
                        invoice_access
                            .internal_field_id("is_enterprise")
                            .expect("is_ent"),
                        CanonicalValue::Bool(i % 11 == 0),
                    ),
                    (
                        invoice_access
                            .internal_field_id("auto_pay")
                            .expect("auto_pay"),
                        auto_pay,
                    ),
                ])
                .expect("invoice cover record");
                let entry = StoredIndexEntryV2::new(
                    idx_key.clone(),
                    invoice_index_binding.clone(),
                    covered,
                    inv_part.clone(),
                )
                .expect("stored inv index");
                let encoded = encode_index_entry_v2(&entry).expect("encode inv index");
                table
                    .insert(idx_key.as_bytes(), encoded.as_bytes())
                    .expect("insert inv");

                // SlaTask row
                let task_id = CanonicalValue::String(
                    CanonicalString::new(format!("task-{i:04}")).expect("task id"),
                );
                let completed_at = CanonicalValue::Timestamp(
                    Timestamp::new(base_ts + (i as i64) * 300, 0).expect("ts"),
                );
                let task_ent_key = sla_step
                    .internal_entity_key_schema()
                    .encode_entity(&[org_val.clone(), task_id.clone()])
                    .expect("task ent key");
                let task_idx_key = sla_step
                    .internal_index_key_schema()
                    .expect("task idx schema")
                    .encode_index(&[org_val.clone(), completed_at, task_id], task_ent_key)
                    .expect("task idx key");
                let sev = severities[(i as usize) % severities.len()];
                let env = envs[((i * 7 + 3) as usize) % envs.len()];
                let duration_ms = 50 + ((i * 97) % 1_500) as i64;
                let title = format!("Task #{i} for org-{org_idx} ({sev})");
                let task_covered = CanonicalRecord::new(vec![
                    (
                        task_access.internal_field_id("severity").expect("severity"),
                        CanonicalValue::String(CanonicalString::new(sev).expect("sev")),
                    ),
                    (
                        task_access
                            .internal_field_id("duration_ms")
                            .expect("duration_ms"),
                        CanonicalValue::I64(duration_ms),
                    ),
                    (
                        task_access.internal_field_id("title").expect("title"),
                        CanonicalValue::String(CanonicalString::new(title).expect("title")),
                    ),
                    (
                        task_access
                            .internal_field_id("environment")
                            .expect("environment"),
                        CanonicalValue::String(CanonicalString::new(env).expect("env")),
                    ),
                ])
                .expect("task cover record");
                let task_entry = StoredIndexEntryV2::new(
                    task_idx_key.clone(),
                    task_index_binding.clone(),
                    task_covered,
                    task_part.clone(),
                )
                .expect("stored task index");
                let task_encoded = encode_index_entry_v2(&task_entry).expect("encode task index");
                table
                    .insert(task_idx_key.as_bytes(), task_encoded.as_bytes())
                    .expect("insert task");
            }
        }
    }
    access_write.commit().expect("commit seed");

    let streaming_counters = Arc::new(ScanCounters::default());
    let oracle_counters = Arc::new(ScanCounters::default());
    let streaming_exec = StorageQueryExecutor::new(CountingSnapshotReader {
        inner: Arc::clone(&ports),
        counters: Arc::clone(&streaming_counters),
        allow_streaming: true,
        corrupt_stream_byte: false,
    });
    let oracle_exec = StorageQueryExecutor::new(CountingSnapshotReader {
        inner: Arc::clone(&ports),
        counters: Arc::clone(&oracle_counters),
        allow_streaming: false,
        corrupt_stream_byte: false,
    });
    let corrupt_exec = StorageQueryExecutor::new(CountingSnapshotReader {
        inner: Arc::clone(&ports),
        counters: Arc::new(ScanCounters::default()),
        allow_streaming: true,
        corrupt_stream_byte: true,
    });

    let check_operational =
        |label: &str, program: &QueryAccessProgramV1, params: QueryParameters| {
            streaming_counters.stream_calls.store(0, Ordering::Relaxed);
            streaming_counters.page_calls.store(0, Ordering::Relaxed);
            oracle_counters.stream_calls.store(0, Ordering::Relaxed);
            oracle_counters.page_calls.store(0, Ordering::Relaxed);
            let policy = unprotected_view(program);
            let streaming = streaming_exec
                .execute_operational_query_page(
                    program,
                    program.surface().aggregates(),
                    &params,
                    None,
                    &policy,
                )
                .unwrap_or_else(|e| panic!("{label}: streaming failed: {e:?}"));
            let oracle = oracle_exec
                .execute_operational_query_page(
                    program,
                    program.surface().aggregates(),
                    &params,
                    None,
                    &policy,
                )
                .unwrap_or_else(|e| panic!("{label}: oracle failed: {e:?}"));
            assert_eq!(
                streaming, oracle,
                "{label}: streaming aggregate diverged from non-streaming oracle"
            );
            assert!(
                streaming_counters.stream_calls.load(Ordering::Relaxed) > 0,
                "{label}: streaming fast path did not invoke stream_snapshot_index_range_raw"
            );
            assert_eq!(
                streaming_counters.page_calls.load(Ordering::Relaxed),
                0,
                "{label}: streaming fast path unexpectedly fell back to scan_snapshot_index_range"
            );
            assert!(
                oracle_counters.page_calls.load(Ordering::Relaxed) > 0,
                "{label}: oracle did not exercise scan_snapshot_index_range"
            );
            streaming
        };

    let org_alpha = CanonicalValue::Uuid([1_u8; 16]);

    // 1. BillingKpiWindow: over-limit window (265 rows > take 240 -> continuation!)
    let over_limit_kpi = check_operational(
        "BillingKpiWindow over-limit",
        &kpi_program,
        QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), org_alpha.clone()),
            (
                "window_start".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts, 0).expect("ts")),
            ),
            (
                "window_end".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 300 * 3_600, 0).expect("ts")),
            ),
        ]))
        .expect("params"),
    );
    assert!(
        over_limit_kpi.continuation().is_some(),
        "over-limit window must retain exact continuation"
    );

    // 2. BillingKpiWindow: partial window (100 rows <= take 240 -> no continuation)
    let partial_kpi = check_operational(
        "BillingKpiWindow partial",
        &kpi_program,
        QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), org_alpha.clone()),
            (
                "window_start".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 10 * 3_600, 0).expect("ts")),
            ),
            (
                "window_end".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 109 * 3_600, 0).expect("ts")),
            ),
        ]))
        .expect("params"),
    );
    assert!(partial_kpi.continuation().is_none());

    // 3. BillingKpiWindow: empty window (0 rows)
    check_operational(
        "BillingKpiWindow empty",
        &kpi_program,
        QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), org_alpha.clone()),
            (
                "window_start".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 10_000 * 3_600, 0).expect("ts")),
            ),
            (
                "window_end".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 11_000 * 3_600, 0).expect("ts")),
            ),
        ]))
        .expect("params"),
    );

    // 4. SlaQuantilesWindow: grouped quantiles + stddev + first/last + collect_distinct + order by + over-limit
    let over_limit_sla = check_operational(
        "SlaQuantilesWindow over-limit",
        &sla_program,
        QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), org_alpha.clone()),
            (
                "window_start".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts, 0).expect("ts")),
            ),
            (
                "window_end".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 300 * 300, 0).expect("ts")),
            ),
            ("breach_threshold_ms".to_owned(), CanonicalValue::I64(750)),
        ]))
        .expect("params"),
    );
    assert!(over_limit_sla.continuation().is_some());

    // 5. SlaQuantilesWindow: single-row window (stddev n=1, singleton quantiles)
    check_operational(
        "SlaQuantilesWindow single-row",
        &sla_program,
        QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), org_alpha.clone()),
            (
                "window_start".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 5 * 300, 0).expect("ts")),
            ),
            (
                "window_end".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 5 * 300, 0).expect("ts")),
            ),
            ("breach_threshold_ms".to_owned(), CanonicalValue::I64(750)),
        ]))
        .expect("params"),
    );

    // 6. Temporal day-bucketed grouped aggregate with having + order by (forward scan!)
    check_operational(
        "BillingByDay temporal bucket",
        &day_program,
        QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), org_alpha.clone()),
            (
                "window_start".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts, 0).expect("ts")),
            ),
            (
                "window_end".to_owned(),
                CanonicalValue::Timestamp(Timestamp::new(base_ts + 200 * 3_600, 0).expect("ts")),
            ),
        ]))
        .expect("params"),
    );

    // 7. Non-aggregate covered scan: prove streaming fast path runs and matches oracle bit-for-bit.
    streaming_counters.stream_calls.store(0, Ordering::Relaxed);
    streaming_counters.page_calls.store(0, Ordering::Relaxed);
    oracle_counters.page_calls.store(0, Ordering::Relaxed);
    let scan_params = QueryParameters::checked(BTreeMap::from([
        ("org_id".to_owned(), org_alpha),
        (
            "window_start".to_owned(),
            CanonicalValue::Timestamp(Timestamp::new(base_ts, 0).expect("ts")),
        ),
        (
            "window_end".to_owned(),
            CanonicalValue::Timestamp(Timestamp::new(base_ts + 200 * 3_600, 0).expect("ts")),
        ),
    ]))
    .expect("scan params");
    let scan_policy = unprotected_view(&scan_program);
    let streaming_scan = streaming_exec
        .execute_query_page(&scan_program, &scan_params, None, &scan_policy)
        .expect("streaming covered scan");
    let oracle_scan = oracle_exec
        .execute_query_page(&scan_program, &scan_params, None, &scan_policy)
        .expect("oracle covered scan");
    assert_eq!(streaming_scan, oracle_scan);
    assert!(streaming_counters.stream_calls.load(Ordering::Relaxed) > 0);
    assert_eq!(streaming_counters.page_calls.load(Ordering::Relaxed), 0);
    assert!(oracle_counters.page_calls.load(Ordering::Relaxed) > 0);

    // 8. Runtime fail-closed corruption on both streaming covered aggregate AND covered scan.
    let corrupt_agg_err = corrupt_exec
        .execute_operational_query_page(
            &kpi_program,
            kpi_program.surface().aggregates(),
            &scan_params,
            None,
            &unprotected_view(&kpi_program),
        )
        .expect_err("corrupted compact V2 row must fail closed on streaming aggregate");
    assert!(
        matches!(corrupt_agg_err, QueryExecutionError::StorageCorruption(_)),
        "expected StorageCorruption on streaming aggregate, got {corrupt_agg_err:?}"
    );

    let corrupt_scan_err = corrupt_exec
        .execute_query_page(&scan_program, &scan_params, None, &scan_policy)
        .expect_err("corrupted compact V2 row must fail closed on streaming covered scan");
    assert!(
        matches!(corrupt_scan_err, QueryExecutionError::StorageCorruption(_)),
        "expected StorageCorruption on streaming covered scan, got {corrupt_scan_err:?}"
    );
}
