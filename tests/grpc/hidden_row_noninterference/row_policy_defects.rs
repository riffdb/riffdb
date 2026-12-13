//! `OBL-0428-5`: a row-policy defect answers its one request `InternalDefect`
//! with an incident ID and never fails readiness (`ADR-0428` decision 5).
//!
//! The daemon child links `riffdb_policy::defect_fixture`. A Unix control
//! socket arms one defect for one principal; the test waits for the child's
//! `ok` reply before it issues the request, so arming is ordered before the
//! request without any timing assumption.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::sync::{Arc, Mutex, PoisonError};

use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
use riffdb_policy::defect_fixture::{
    RowPolicyDefectFixtureV1, arm_row_policy_defect, disarm_row_policy_defect,
};
use riffdb_types::ActorId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

pub(super) const ROW_POLICY_DEFECT_FIXTURE: &str = "row-policy-defects";
pub(super) const ROW_POLICY_DEFECT_SOCKET_ENV: &str = "RIFFDB_ROW_POLICY_DEFECT_SOCKET";
pub(super) const ROW_POLICY_DEFECT_SOCKET: &str = "row-policy-defect.sock";

const CALLER_D: &str = "018f0000-0000-7000-8000-000000000503";
const CASE_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const PROJECTION_SETTLE: Duration = Duration::from_secs(20);
const ITEM_ORG: u16 = 280;
const EVENT_ORG: u16 = 281;
const HYDRATION_ORG: u16 = 282;
const MAX_EXPORT_PAGES: usize = 16;
/// One more than the process-wide burst of 16 defects that today's telemetry
/// budget allows before it fails readiness.
const DEFECT_BUDGET_REPEATS: u32 = 17;

type Deferred = Arc<Mutex<Option<(ActorId, RowPolicyDefectFixtureV1)>>>;

/// Child side: serves the defect control socket when this proof's boot set
/// [`ROW_POLICY_DEFECT_SOCKET_ENV`]. Returns `Ok(true)` when it installed the
/// contextual-hydration probe, which the caller must then not install again.
pub(super) fn install_child_row_policy_defect_control() -> Result<bool, String> {
    let Some(path) = std::env::var_os(ROW_POLICY_DEFECT_SOCKET_ENV).map(PathBuf::from) else {
        return Ok(false);
    };
    // The harness restarts the daemon once; the first child's socket file remains.
    let _ = fs::remove_file(&path);
    let listener =
        UnixListener::bind(&path).map_err(|error| format!("bind defect control: {error}"))?;
    // A contextual pull releases its event before it hydrates, and both run
    // row decisions for the same principal. A hydration case therefore arms
    // its defect from the hook that runs just before hydration executes.
    let deferred: Deferred = Arc::new(Mutex::new(None));
    let at_hydration = Arc::clone(&deferred);
    if !riffdb_service::install_before_contextual_hydration_execution_probe(move || {
        if let Some((principal, defect)) = at_hydration
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            arm_row_policy_defect(principal, defect);
        }
    }) {
        return Err("contextual hydration probe was already installed".to_owned());
    }
    std::thread::Builder::new()
        .name("row-policy-defect-control".to_owned())
        .spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut line = String::new();
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                if BufReader::new(reader).read_line(&mut line).is_err() {
                    continue;
                }
                let reply = control_command(line.trim(), &deferred);
                let _ = stream.write_all(reply.as_bytes());
            }
        })
        .map_err(|error| format!("spawn defect control: {error}"))?;
    Ok(true)
}

fn control_command(line: &str, deferred: &Deferred) -> &'static str {
    let mut words = line.split_whitespace();
    let (Some(verb), arg) = (words.next(), words.next()) else {
        return "error\n";
    };
    if verb == "clear" {
        let pending = deferred
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .is_some();
        let armed_policy = disarm_row_policy_defect();
        let armed_io = riffdb_storage_redb::disarm_transient_io_entity_read();
        return if pending || armed_policy || armed_io {
            "ok unconsumed\n"
        } else {
            "ok\n"
        };
    }
    if verb == "transient-io" {
        let Some(hex) = arg else {
            return "error\n";
        };
        let count = words
            .next()
            .map_or(Ok(1_u32), str::parse::<u32>)
            .unwrap_or(0);
        if hex.is_empty() || !hex.len().is_multiple_of(2) || count == 0 {
            return "error\n";
        }
        let mut key = Vec::with_capacity(hex.len() / 2);
        for pair in hex.as_bytes().chunks_exact(2) {
            let Ok(text) = std::str::from_utf8(pair) else {
                return "error\n";
            };
            let Ok(byte) = u8::from_str_radix(text, 16) else {
                return "error\n";
            };
            key.push(byte);
        }
        riffdb_storage_redb::arm_transient_io_entity_read(key, count);
        return "ok\n";
    }
    let Some(Ok(principal)) = arg.map(ActorId::new) else {
        return "error\n";
    };
    match verb {
        "integrity" => arm_row_policy_defect(principal, RowPolicyDefectFixtureV1::Integrity),
        "plan" => arm_row_policy_defect(principal, RowPolicyDefectFixtureV1::PlanDefect),
        "request" => arm_row_policy_defect(principal, RowPolicyDefectFixtureV1::RequestDefect),
        "hydration-integrity" | "hydration-plan" | "hydration-request" => {
            let defect = match verb {
                "hydration-plan" => RowPolicyDefectFixtureV1::PlanDefect,
                "hydration-request" => RowPolicyDefectFixtureV1::RequestDefect,
                _ => RowPolicyDefectFixtureV1::Integrity,
            };
            *deferred.lock().unwrap_or_else(PoisonError::into_inner) = Some((principal, defect));
        }
        _ => return "error\n",
    }
    "ok\n"
}

pub(super) async fn send_control(path: &Path, command: &str) -> TestResult<String> {
    let exchange = async {
        let mut stream = tokio::net::UnixStream::connect(path).await?;
        stream.write_all(format!("{command}\n").as_bytes()).await?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await?;
        TestResult::Ok(reply)
    };
    let reply = tokio::time::timeout(RPC_TIMEOUT, exchange)
        .await
        .map_err(|_| format!("defect control `{command}` did not reply"))??;
    if !reply.starts_with("ok") {
        return Err(format!("defect control `{command}` answered {reply:?}").into());
    }
    Ok(reply.trim().to_owned())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Surface {
    Query,
    ProjectedRead,
    Replay,
    ConsumerPull,
    ContextualHydration,
    ExportPage,
    Command,
}

impl Surface {
    const fn name(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::ProjectedRead => "projected read",
            Self::Replay => "replay",
            Self::ConsumerPull => "consumer pull",
            Self::ContextualHydration => "contextual hydration",
            Self::ExportPage => "export page",
            Self::Command => "command",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Defect {
    Integrity,
    Plan,
    Request,
}

impl Defect {
    const fn name(self) -> &'static str {
        match self {
            Self::Integrity => "policy integrity",
            Self::Plan => "plan defect",
            Self::Request => "request defect",
        }
    }

    fn arm_command(self, surface: Surface) -> String {
        let verb = match (surface, self) {
            (Surface::ContextualHydration, Self::Integrity) => "hydration-integrity",
            (Surface::ContextualHydration, Self::Plan) => "hydration-plan",
            (Surface::ContextualHydration, Self::Request) => "hydration-request",
            (_, Self::Integrity) => "integrity",
            (_, Self::Plan) => "plan",
            (_, Self::Request) => "request",
        };
        format!("{verb} {CALLER_D}")
    }
}

/// A request's answer reduced to what this proof asserts.
#[derive(Debug)]
pub(super) struct Refusal {
    pub(super) internal_defect_with_incident: bool,
    pub(super) text: String,
}

pub(super) fn client_refusal(error: &ClientError) -> Refusal {
    match error {
        ClientError::Public(public) => Refusal {
            internal_defect_with_incident: public.kind() == PublicErrorKind::InternalDefect
                && public.incident_id().is_some(),
            text: format!(
                "public {} ({:?}), incident ID {}",
                public.code(),
                public.kind(),
                if public.incident_id().is_some() {
                    "present"
                } else {
                    "absent"
                }
            ),
        },
        ClientError::Application(application) => Refusal {
            internal_defect_with_incident: application.code()
                == ApplicationErrorCode::InternalDefect
                && application.incident_id().is_some(),
            text: format!(
                "application {:?}, incident ID {}",
                application.code(),
                if application.incident_id().is_some() {
                    "present"
                } else {
                    "absent"
                }
            ),
        },
        other => Refusal {
            internal_defect_with_incident: false,
            text: format!("transport: {other}"),
        },
    }
}

pub(super) fn application_refusal(error: &ApplicationClientError) -> Refusal {
    match error {
        ApplicationClientError::Client(error) => client_refusal(error),
        other => Refusal {
            internal_defect_with_incident: false,
            text: format!("client-side: {other}"),
        },
    }
}

fn unexpected(text: String) -> Refusal {
    Refusal {
        internal_defect_with_incident: false,
        text: format!("unexpected answer: {text}"),
    }
}

/// State seeded once and shared by every case.
struct Seeded {
    caller: CallMetadata,
    control: PathBuf,
    item_head: u64,
    event_commit: u64,
    hydration_trigger: u64,
    export_rows: usize,
    baseline_health: HealthSnapshot,
    export_ordinal: u8,
    command_ordinal: u64,
}

fn item_scores() -> Vec<i64> {
    // `seed_items_range` scores a row `base_score + row_id`; rows 1..=3, base 10.
    vec![11, 12, 13]
}

/// The authenticated health answer: overall status and each component's status.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct HealthSnapshot {
    pub(super) status: i32,
    pub(super) components: Vec<(i32, i32)>,
}

impl HealthSnapshot {
    pub(super) fn component(&self, kind: v1::HealthComponentKind) -> Option<i32> {
        self.components
            .iter()
            .find(|(component, _)| *component == kind as i32)
            .map(|(_, status)| *status)
    }

    /// Literal `HealthStatus::Ready` with every reported component healthy.
    pub(super) fn ready(&self) -> bool {
        use v1::HealthComponentKind::{
            AuthoritativeStorage, Catalog, CommitCoordinator, Outbox, Projection,
        };
        self.status == v1::HealthStatus::Ready as i32
            && [
                AuthoritativeStorage,
                Catalog,
                CommitCoordinator,
                Outbox,
                Projection,
            ]
            .into_iter()
            .all(|kind| self.component(kind) == Some(v1::HealthComponentStatus::Healthy as i32))
            && self
                .components
                .iter()
                .all(|(_, status)| *status == v1::HealthComponentStatus::Healthy as i32)
    }
}

impl std::fmt::Display for HealthSnapshot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let status = v1::HealthStatus::try_from(self.status).map_or_else(
            |_| format!("unknown({})", self.status),
            |s| format!("{s:?}"),
        );
        let components = self
            .components
            .iter()
            .map(|(kind, status)| {
                let kind = v1::HealthComponentKind::try_from(*kind)
                    .map_or_else(|_| format!("unknown({kind})"), |k| format!("{k:?}"));
                let status = v1::HealthComponentStatus::try_from(*status)
                    .map_or_else(|_| format!("unknown({status})"), |s| format!("{s:?}"));
                format!("{kind}={status}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        write!(formatter, "{status} [{components}]")
    }
}

pub(super) async fn health(h: &mut Harness) -> Result<HealthSnapshot, String> {
    let request_id = fresh_request_id_bytes().map_err(|error| error.to_string())?;
    let response = h
        .client
        .health(
            v1::HealthRequest {
                request_id: Some(request_id),
            },
            &h.admin,
        )
        .await
        .map_err(|error| client_refusal(&error).text)?;
    match response.result {
        Some(v1::health_response::Result::Authenticated(report)) => Ok(HealthSnapshot {
            status: report.status,
            components: report
                .components
                .iter()
                .map(|component| (component.component, component.status))
                .collect(),
        }),
        other => Err(format!("unauthenticated health answer: {other:?}")),
    }
}

async fn query(h: &mut Harness, seeded: &Seeded) -> Result<(), Refusal> {
    let options = QueryOptions::new()
        .with_maximum_attempts(one_attempt())
        .read_after_commit(seeded.item_head);
    let query = NamedQuery::new(
        ApplicationContract::Active,
        "PageItems".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(ITEM_ORG)),
            ),
            ("limit".to_owned(), ApplicationValue::U64(10)),
        ]),
        None,
    )
    .and_then(|query| query.with_options(options))
    .map_err(|error| application_refusal(&error))?;
    let result = h
        .stable
        .execute_named_query(query, &seeded.caller)
        .await
        .map_err(|error| application_refusal(&error))?;
    let scores = result
        .fields
        .get("items")
        .map(|items| {
            items
                .records
                .iter()
                .filter_map(|record| match record.fields.get("score") {
                    Some(ApplicationValue::I64(score)) => Some(*score),
                    _ => None,
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if scores != item_scores() {
        return Err(unexpected(format!("scores {scores:?}")));
    }
    Ok(())
}

fn projected_query() -> TestResult<ProjectedQuery> {
    Ok(ProjectedQuery::new(
        ApplicationContract::Active,
        "item_metrics".to_owned(),
        ApplicationValue::Uuid(org_uuid(ITEM_ORG)),
    )?
    .select(vec!["score".to_owned()])
    .limit(Some(8))
    .freshness(FreshnessPolicy::Available))
}

/// One projected read. `settle` keeps reading, while the projection is still
/// catching up to the seeded head, until the settle deadline passes.
async fn projected(h: &mut Harness, seeded: &Seeded, settle: bool) -> Result<(), Refusal> {
    let query = projected_query().map_err(|error| unexpected(error.to_string()))?;
    let settle_by = std::time::Instant::now() + PROJECTION_SETTLE;
    loop {
        let outcome = h
            .stable
            .execute_projected_query(query.clone(), &seeded.caller)
            .await
            .map_err(|error| application_refusal(&error))?;
        match outcome {
            ProjectedQueryOutcome::Ready { frontier, rows, .. } if matches!(frontier.position(), FrontierPosition::AppliedThrough(sequence) if sequence.get() >= seeded.item_head) =>
            {
                let cells = rows
                    .iter()
                    .map(|row| row.cells.first().cloned())
                    .collect::<Vec<_>>();
                let expected = item_scores()
                    .into_iter()
                    .map(|score| Some(riffdb_types::CanonicalValue::I64(score)))
                    .collect::<Vec<_>>();
                if cells != expected {
                    return Err(unexpected(format!("cells {cells:?}")));
                }
                return Ok(());
            }
            ProjectedQueryOutcome::Ready { .. }
            | ProjectedQueryOutcome::Building { .. }
            | ProjectedQueryOutcome::Lagging { .. }
                if settle && std::time::Instant::now() < settle_by =>
            {
                tokio::task::yield_now().await;
            }
            other => return Err(unexpected(format!("{other:?}"))),
        }
    }
}

async fn replay(h: &mut Harness, seeded: &Seeded) -> Result<(), Refusal> {
    let request = v1::ReplayEventsRequest {
        request_id: fresh_request_id_bytes().map_err(|error| unexpected(error.to_string()))?,
        selection: Some(v1::EventSelection {
            event_name: "DocRecorded".to_owned(),
            partition: vec![v1::EventPartitionComponent {
                name: "org_id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(
                        org_uuid_bytes(EVENT_ORG).to_vec(),
                    )),
                }),
            }],
            selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
        }),
        after_event_id: None,
        page: Some(v1::PageRequest {
            limit: Some(10),
            cursor: None,
        }),
        observed_history_incarnation: 0,
    };
    let page = h
        .client
        .replay_events(request, &seeded.caller)
        .await
        .map_err(|error| client_refusal(&error))?
        .page
        .ok_or_else(|| unexpected("no replay page".to_owned()))?;
    let released = page
        .items
        .iter()
        .map(|item| {
            item.event_id
                .as_ref()
                .map(|id| (id.commit_sequence, id.event_ordinal))
        })
        .collect::<Vec<_>>();
    let expected = vec![
        Some((seeded.event_commit, 0)),
        Some((seeded.event_commit, 1)),
    ];
    if released != expected {
        return Err(unexpected(format!("replayed {released:?}")));
    }
    Ok(())
}

async fn consumer_pull(h: &mut Harness, seeded: &Seeded, name: &str) -> Result<(), Refusal> {
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocStream",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(EVENT_ORG)),
            )]),
        )
        .map_err(|error| application_refusal(&error))?,
        name,
    )
    .map_err(|error| application_refusal(&error))?;
    let batch = h
        .stable
        .consume_event_stream(
            &consumer,
            EventConsumerOptions {
                batch_limit: 2,
                in_flight_limit: 4,
                lease_seconds: 60,
                maximum_wait_nanos: 0,
            },
            &seeded.caller,
        )
        .await
        .map_err(|error| application_refusal(&error))?;
    let leased = batch
        .events
        .iter()
        .map(|delivery| {
            (
                delivery.event.id.commit_sequence,
                delivery.event.id.event_ordinal,
            )
        })
        .collect::<Vec<_>>();
    if leased != [(seeded.event_commit, 0), (seeded.event_commit, 1)] {
        return Err(unexpected(format!(
            "leased {leased:?} with {:?}",
            batch.disposition
        )));
    }
    Ok(())
}

async fn contextual_hydration(h: &mut Harness, seeded: &Seeded, name: &str) -> Result<(), Refusal> {
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocSubscription",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(HYDRATION_ORG)),
            )]),
        )
        .map_err(|error| application_refusal(&error))?,
        name,
    )
    .map_err(|error| application_refusal(&error))?;
    let batch = h
        .stable
        .consume_contextual_subscription(&consumer, 0, &seeded.caller)
        .await
        .map_err(|error| application_refusal(&error))?;
    let [item] = batch.items.as_slice() else {
        return Err(unexpected(format!(
            "{} hydrated items with {:?}",
            batch.items.len(),
            batch.disposition
        )));
    };
    if item.delivery.event.id.commit_sequence != seeded.hydration_trigger {
        return Err(unexpected(format!(
            "hydrated trigger {:?}",
            item.delivery.event.id
        )));
    }
    Ok(())
}

fn export_operation(ordinal: u8) -> TestResult<ApplicationExportOperationId> {
    Ok(ApplicationExportOperationId::from_unix_milliseconds_and_random(3, [ordinal; 10])?)
}

/// Pages one export operation from `cursor` to completion, counting rows.
async fn export_pages(
    h: &mut Harness,
    seeded: &Seeded,
    operation: ApplicationExportOperationId,
    mut cursor: Vec<u8>,
) -> Result<usize, Refusal> {
    let mut rows = 0;
    for _ in 0..MAX_EXPORT_PAGES {
        let page = h
            .client
            .get_application_export_page(
                v1::GetApplicationExportPageRequest {
                    request_id: fresh_request_id_bytes()
                        .map_err(|error| unexpected(error.to_string()))?,
                    operation_id: operation.as_bytes().to_vec(),
                    cursor,
                    max_rows: 32,
                },
                &seeded.caller,
            )
            .await
            .map_err(|error| client_refusal(&error))?
            .page
            .ok_or_else(|| unexpected("no export page".to_owned()))?;
        rows += page.canonical_json_lines.len();
        if page.operation_complete {
            return Ok(rows);
        }
        cursor = page.next_cursor;
    }
    Err(unexpected(format!(
        "export incomplete after {MAX_EXPORT_PAGES} pages"
    )))
}

async fn start_export(
    h: &mut Harness,
    seeded: &Seeded,
    operation: ApplicationExportOperationId,
) -> Result<Vec<u8>, Refusal> {
    let request_id = fresh_request_id_bytes().map_err(|error| unexpected(error.to_string()))?;
    let started = h
        .client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id,
                operation_id: operation.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: h.bundle.lineage().as_str().to_owned(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: true,
                    events: false,
                    provenance: false,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            &seeded.caller,
        )
        .await
        .map_err(|error| client_refusal(&error))?;
    Ok(started.cursor)
}

/// A complete fresh principal-filtered export, returning its row count.
async fn fresh_export(h: &mut Harness, seeded: &mut Seeded) -> Result<usize, Refusal> {
    seeded.export_ordinal += 1;
    let operation =
        export_operation(seeded.export_ordinal).map_err(|error| unexpected(error.to_string()))?;
    let cursor = start_export(h, seeded, operation).await?;
    export_pages(h, seeded, operation, cursor).await
}

async fn command(h: &mut Harness, seeded: &mut Seeded) -> Result<(), Refusal> {
    seeded.command_ordinal += 1;
    let row_id = 1_000 + seeded.command_ordinal;
    let owner =
        ApplicationUuid::from_text(CALLER_D).map_err(|error| unexpected(error.to_string()))?;
    let command = ApplicationCommand::new(
        "SeedItems",
        Some(1),
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String(format!("defect-command-{row_id}")),
            ),
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(ITEM_ORG + 10)),
            ),
            (
                "items".to_owned(),
                ApplicationValue::List(vec![ApplicationValue::Record(BTreeMap::from([
                    ("row_id".to_owned(), ApplicationValue::U64(row_id)),
                    ("owner_id".to_owned(), ApplicationValue::Uuid(owner)),
                    (
                        "title".to_owned(),
                        ApplicationValue::String("defect-command".to_owned()),
                    ),
                    (
                        "tag".to_owned(),
                        ApplicationValue::String("defect".to_owned()),
                    ),
                    ("score".to_owned(), ApplicationValue::I64(1)),
                ]))]),
            ),
        ]),
    )
    .map_err(|error| application_refusal(&error))?;
    let result = h
        .stable
        .execute_command(command, one_attempt(), &seeded.caller)
        .await
        .map_err(|error| application_refusal(&error))?;
    if result.commit_sequence.is_none() {
        return Err(unexpected("command committed no sequence".to_owned()));
    }
    Ok(())
}

/// Issues one surface's request. `label` keeps consumer names distinct so a
/// case's lease never hides the visible events from its retry or from a
/// later case.
async fn issue(
    h: &mut Harness,
    seeded: &mut Seeded,
    surface: Surface,
    label: &str,
) -> Result<(), Refusal> {
    match surface {
        Surface::Query => query(h, seeded).await,
        Surface::ProjectedRead => projected(h, seeded, false).await,
        Surface::Replay => replay(h, seeded).await,
        Surface::ConsumerPull => consumer_pull(h, seeded, label).await,
        Surface::ContextualHydration => contextual_hydration(h, seeded, label).await,
        Surface::ExportPage => {
            let rows = fresh_export(h, seeded).await?;
            if rows == seeded.export_rows {
                Ok(())
            } else {
                Err(unexpected(format!(
                    "exported {rows} rows, baseline {}",
                    seeded.export_rows
                )))
            }
        }
        Surface::Command => command(h, seeded).await,
    }
}

struct CaseOutcome {
    case: String,
    observed: String,
    failures: Vec<String>,
    daemon_lost: bool,
}

async fn run_case(
    h: &mut Harness,
    seeded: &mut Seeded,
    surface: Surface,
    defect: Defect,
    repeat: Option<u32>,
) -> CaseOutcome {
    let case = match repeat {
        None => format!("{} / {}", surface.name(), defect.name()),
        Some(repeat) => format!("{} repeat {repeat} / {}", surface.name(), defect.name()),
    };
    let mut failures = Vec::new();
    let mut observed = Vec::new();
    let mut daemon_lost = false;
    let label = format!("defect-{surface:?}-{defect:?}").to_lowercase();
    if let Err(error) = send_control(&seeded.control, &defect.arm_command(surface)).await {
        failures.push(format!("{case}: arming failed: {error}"));
        return CaseOutcome {
            case,
            observed: String::new(),
            failures,
            daemon_lost: true,
        };
    }
    let answer = issue(h, seeded, surface, &label).await;
    match &answer {
        Ok(()) => {
            observed.push("defect request succeeded".to_owned());
            failures.push(format!(
                "{case}: the defect request succeeded instead of answering InternalDefect"
            ));
        }
        Err(refusal) => {
            observed.push(format!("defect answer: {}", refusal.text));
            if !refusal.internal_defect_with_incident {
                failures.push(format!(
                    "{case}: expected InternalDefect with an incident ID, got {}",
                    refusal.text
                ));
            }
        }
    }
    match send_control(&seeded.control, "clear").await {
        Ok(reply) if reply == "ok" => {}
        Ok(_) => {
            observed.push("injected defect never reached".to_owned());
            failures.push(format!(
                "{case}: the request never reached the armed row decision"
            ));
        }
        Err(error) => failures.push(format!("{case}: disarming failed: {error}")),
    }
    match health(h).await {
        Ok(after) => {
            observed.push(format!("health: {after}"));
            if !after.ready() || after != seeded.baseline_health {
                failures.push(format!(
                    "{case}: health after the defect is {after}, not the ready baseline {}",
                    seeded.baseline_health
                ));
            }
        }
        Err(error) => {
            daemon_lost = true;
            observed.push(format!("health: {error}"));
            failures.push(format!("{case}: health read failed: {error}"));
        }
    }
    // The defect may end the export operation that met it, so the next export
    // request starts a fresh operation; every other surface repeats its request.
    match issue(h, seeded, surface, &label).await {
        Ok(()) => observed.push("next request: succeeded".to_owned()),
        Err(refusal) => {
            observed.push(format!("next request: {}", refusal.text));
            failures.push(format!(
                "{case}: the next request did not succeed: {}",
                refusal.text
            ));
        }
    }
    CaseOutcome {
        case,
        observed: observed.join("; "),
        failures,
        daemon_lost,
    }
}

async fn seed(h: &mut Harness) -> TestResult<Seeded> {
    let caller = h.issue_capability(CALLER_D, 0x31, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x32, true, 1_000)
        .await?;
    h.seed_items_range(
        &caller,
        "defect-visible",
        ITEM_ORG,
        CALLER_D,
        1,
        3,
        "visible",
        "defect",
        10,
    )
    .await?;
    let item_head = h
        .seed_items_range(
            &writer,
            "defect-hidden",
            ITEM_ORG,
            OTHER_PRINCIPAL,
            10,
            5,
            "hidden",
            "defect",
            0,
        )
        .await?;
    let event_commit = h
        .record_events(
            &caller,
            "defect-events",
            EVENT_ORG,
            &[(1, CALLER_D, 11), (2, CALLER_D, 22)],
        )
        .await?;
    h.record_events(
        &writer,
        "defect-hidden-events",
        EVENT_ORG,
        &[(100, OTHER_PRINCIPAL, 0)],
    )
    .await?;
    h.write_event_docs(
        "SeedHydrationDocs",
        &writer,
        "defect-hidden-hydration",
        HYDRATION_ORG,
        &[(0, OTHER_PRINCIPAL, 99)],
    )
    .await?;
    h.write_event_docs(
        "SeedHydrationDocs",
        &caller,
        "defect-visible-hydration",
        HYDRATION_ORG,
        &[(2, CALLER_D, 42)],
    )
    .await?;
    let hydration_trigger = h
        .record_events(
            &caller,
            "defect-hydration-trigger",
            HYDRATION_ORG,
            &[(1, CALLER_D, 1)],
        )
        .await?;
    Ok(Seeded {
        caller,
        control: h.temp.path.join(ROW_POLICY_DEFECT_SOCKET),
        item_head,
        event_commit,
        hydration_trigger,
        export_rows: 0,
        baseline_health: HealthSnapshot {
            status: 0,
            components: Vec::new(),
        },
        export_ordinal: 0,
        command_ordinal: 0,
    })
}

/// `OBL-0428-5`: Through a real `riffdbd`, an injected policy integrity fault
/// and plan defect on a query, projected read, replay, consumer pull,
/// contextual hydration, export page and command each answer `InternalDefect`
/// with an incident ID; health stays Ready and the next request succeeds.
///
/// Every case runs in one daemon within one minute, so a process-wide defect
/// budget that fails readiness is part of what this proof refutes. Surfaces
/// whose defects the code before `ADR-0428` already contained run first, so
/// each later surface's own answer is recorded before any collateral damage.
///
/// Request defects on the other surfaces join this proof with decision 2's
/// policy-scoped views. The replay adapter's `RequestDefect` arms are built
/// only from server-bounded values (the service caps the page limit and owns
/// the hidden budget), and no fixture reaches them without production code.
// req: RAP-006, RAP-011
pub(super) async fn a_row_policy_defect_answers_its_request_and_keeps_the_database_ready()
-> TestResult<()> {
    let (mut h, mut seeded) = boot_and_seed().await?;
    let mut outcomes = Vec::new();
    let mut failures = Vec::new();
    for (surface, defect, repeat) in case_plan() {
        {
            let mut outcome = run_case(&mut h, &mut seeded, surface, defect, repeat).await;
            if outcome.daemon_lost {
                // A defect that takes the daemon down is already a recorded
                // failure. A fresh daemon lets every later case record its own
                // answer instead of this one's collateral damage; a conforming
                // daemon never takes this branch, so all cases share one daemon.
                let _ = write!(
                    outcome.observed,
                    "; daemon telemetry before it stopped: {}",
                    daemon_stderr_tail(&h)
                );
                if let Err(error) = h.shutdown().await {
                    let _ = write!(outcome.observed, "; shutdown: {error}");
                }
                outcomes.push(outcome);
                (h, seeded) = boot_and_seed().await?;
                continue;
            }
            outcomes.push(outcome);
        }
    }
    if let Err(error) = h.shutdown().await {
        failures.push(format!("daemon shutdown: {error}"));
    }

    let mut report = String::from("case outcomes:\n");
    for outcome in &outcomes {
        let verdict = if outcome.failures.is_empty() {
            "PASS"
        } else {
            "FAIL"
        };
        let _ = writeln!(
            report,
            "  [{verdict}] {}: {}",
            outcome.case, outcome.observed
        );
        failures.extend(outcome.failures.iter().cloned());
    }
    eprintln!("{report}");
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!("{report}failures:\n  {}", failures.join("\n  ")).into())
    }
}

/// Every case in run order: surface, defect, and its repeat ordinal.
///
/// The surfaces whose defects the code before `ADR-0428` already contained
/// run first. The repeated query defects then spend more than the 16-defect
/// process budget within a minute, so a budget that fails readiness is part
/// of what this proof refutes. The surfaces that took the daemon down before
/// `ADR-0428` run last.
fn case_plan() -> Vec<(Surface, Defect, Option<u32>)> {
    let mut plan = Vec::new();
    for surface in [
        Surface::Query,
        Surface::ProjectedRead,
        Surface::ConsumerPull,
        Surface::ContextualHydration,
    ] {
        for defect in [Defect::Integrity, Defect::Plan, Defect::Request] {
            plan.push((surface, defect, None));
        }
    }
    for repeat in 1..=DEFECT_BUDGET_REPEATS {
        let defect = match repeat % 3 {
            1 => Defect::Integrity,
            2 => Defect::Plan,
            _ => Defect::Request,
        };
        plan.push((Surface::Query, defect, Some(repeat)));
    }
    for surface in [Surface::Replay, Surface::ExportPage, Surface::Command] {
        for defect in [Defect::Integrity, Defect::Plan, Defect::Request] {
            plan.push((surface, defect, None));
        }
    }
    plan
}

/// The telemetry kinds of the daemon's last log lines before its shutdown
/// sequence began, e.g. `AuthoritativeReadinessFailed(detail 3)`.
pub(super) fn daemon_stderr_tail(h: &Harness) -> String {
    let log = fs::read_to_string(h.temp.path.join("daemon.stderr")).unwrap_or_default();
    let field = |line: &str, name: &str| {
        let start = line.find(name)? + name.len();
        let rest = &line[start..];
        let end = rest.find([',', '}'])?;
        Some(rest[..end].trim_matches('"').to_owned())
    };
    let kinds = log
        .lines()
        .filter(|line| !line.starts_with("riffdb-shutdown-progress"))
        .filter_map(|line| {
            let kind = field(line, "\"kind\":")?;
            let detail = field(line, "\"detail_tag\":").unwrap_or_default();
            Some(format!("{kind}(detail {detail})"))
        })
        .collect::<Vec<_>>();
    kinds[kinds.len().saturating_sub(4)..].join(", ")
}

/// Boots the proof's daemon, seeds it, and records the ready baselines every
/// case is compared against.
async fn boot_and_seed() -> TestResult<(Harness, Seeded)> {
    let mut h = Harness::boot_with_rpc_timeout(ROW_POLICY_DEFECT_FIXTURE, CASE_RPC_TIMEOUT).await?;
    let mut seeded = seed(&mut h).await?;
    let mut preflight = Vec::new();
    if let Err(refusal) = projected(&mut h, &seeded, true).await {
        preflight.push(format!(
            "projected read never settled before arming: {}",
            refusal.text
        ));
    }
    match fresh_export(&mut h, &mut seeded).await {
        Ok(rows) if rows > 0 => seeded.export_rows = rows,
        Ok(rows) => preflight.push(format!("baseline export released {rows} rows")),
        Err(refusal) => preflight.push(format!("baseline export failed: {}", refusal.text)),
    }
    // With the durable-local outbox relay configured, baseline health must be
    // literal `HealthStatus::Ready` with every component healthy.
    match health(&mut h).await {
        Ok(baseline) if baseline.ready() => seeded.baseline_health = baseline,
        Ok(baseline) => {
            preflight.push(format!("health is not Ready before any defect: {baseline}"))
        }
        Err(error) => preflight.push(format!("health read failed before any defect: {error}")),
    }
    if !preflight.is_empty() {
        let _ = h.shutdown().await;
        return Err(format!("preflight: {}", preflight.join("; ")).into());
    }
    Ok((h, seeded))
}
