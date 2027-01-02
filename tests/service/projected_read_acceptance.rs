#![forbid(unsafe_code)]

//! CP2b acceptance spine (ADR-0086 §2/§3/§5/§7).
//!
//! B8 — the live cross-path equivalence gate: the compiled board_page-shaped
//! symbolic query (real executor over live redb storage) and the projected
//! columnar query (real engine applied by a real worker thread from the same
//! storage) must return BYTE-IDENTICAL row content at the same frontier.
//!
//! B9 — the freshness matrix: Causal satisfied-immediately / waits-then-serves
//! under real apply advance / times out typed; Bounded within and beyond;
//! Available always serves and reports its frontier; stale-incarnation tokens
//! never serve; revocation mid-wait (REAL `AuthorizationFixture::revoke_current`)
//! denies at the post-wake reauthorize safe point.
//!
//! Falsifiability anchors (verified as temporary code edits, see the round
//! report): (a) deleting the post-wake reauthorize from the causal loop makes
//! `revocation_mid_wait_denies_at_the_post_wake_safe_point` fail its prompt-
//! denial bound; (e) passing an empty select when fields were requested makes
//! the B8 gate fail on the served-select assertion and on cell order.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use riffdb_columnar::QueryBudget;
use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
use riffdb_service::{
    CommandApplication, ExecuteCommandRequest, ExecuteCommandResult, ExecuteProjectedQueryRequest,
    ExecuteProjectedQueryResult, ExecuteSymbolicQueryResult, NamedSymbolicQueryRequest,
    ProjectedAggregateOp, ProjectedAggregateValue as AggregateValue, ProjectedColumnPredicate,
    ProjectedGroupBySpec, ProjectedQueryApplication, ProjectedQueryBody, QueryResult,
    SubmittedValue, SymbolicContractSelector, SymbolicQueryApplication, SymbolicQueryParameters,
    SymbolicResultField,
};
use riffdb_types::{
    CanonicalString, CanonicalValue, CommitSequence, CommitToken, FreshnessPolicy,
    FrontierPosition, ProjectionFrontier, QueryModuleHash, encode_canonical_value,
};

use support::{
    BOARD_HISTORY_INCARNATION, BOARD_PROJECTION_NAME, BOARD_SELECT, ServiceHarness,
    run_async_threads,
};

/// Comparison field order for one board row (ticket_id via primary-key return).
const BOARD_ROW_FIELDS: [&str; 6] = [
    "ticket_id",
    "project_id",
    "title",
    "status",
    "reporter_id",
    "assignee_id",
];

fn uuid(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (seed & 0x0f);
    bytes[8] = 0x80 | (seed & 0x3f);
    bytes
}

fn encode(value: &CanonicalValue) -> Vec<u8> {
    encode_canonical_value(value).expect("canonical encoding")
}

/// Executes one real journaled command and returns its commit sequence.
async fn journaled(
    harness: &ServiceHarness,
    seed: u8,
    request: ExecuteCommandRequest,
) -> CommitSequence {
    let (context, _cancellation) = harness.context(seed);
    let result = harness
        .service
        .execute_command(context, request)
        .await
        .expect("board command commits through the real coordinator");
    let ExecuteCommandResult::Journaled(journaled) = result else {
        panic!("board commands are journaled mutations");
    };
    journaled.commit_sequence()
}

/// Extracts byte-encoded board rows `[ticket_id, project_id, title, status,
/// reporter_id, assignee_id]` from a projected `Ready` outcome.
///
/// Deliberately positional over the served select (never name-lookup), so a
/// service that widens or reorders the selection diverges byte-for-byte.
fn projected_board_rows(result: &ExecuteProjectedQueryResult) -> Vec<Vec<Vec<u8>>> {
    let ExecuteProjectedQueryResult::Ready {
        fields,
        primary_key_fields,
        rows,
        result: non_row,
        ..
    } = result
    else {
        panic!("projected board query must be Ready, got {result:?}");
    };
    assert!(non_row.is_none(), "board queries return rows");
    let expected_select: Vec<String> = BOARD_SELECT.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(
        fields, &expected_select,
        "served select must be exactly the requested select"
    );
    assert_eq!(
        primary_key_fields,
        &["organization_id".to_owned(), "ticket_id".to_owned()],
        "board primary-key return exposes (organization_id, ticket_id)"
    );
    rows.iter()
        .map(|row| {
            assert_eq!(
                row.cells.len(),
                BOARD_SELECT.len(),
                "row must carry exactly the selected cells"
            );
            let mut encoded = Vec::with_capacity(BOARD_ROW_FIELDS.len());
            // ticket_id from the primary-key return.
            encoded.push(encode(&row.primary_key[1]));
            // Select order is project_id, title, status, reporter_id, assignee_id
            // which continues the comparison order exactly.
            encoded.extend(row.cells.iter().map(encode));
            encoded
        })
        .collect()
}

/// Extracts byte-encoded board rows in the same field order from the compiled
/// symbolic board_page result.
fn symbolic_board_rows(result: &ExecuteSymbolicQueryResult) -> Vec<Vec<Vec<u8>>> {
    assert_eq!(result.outcome(), "Found", "board page resolves Found");
    let Some(SymbolicResultField::Many(records)) = result.fields().get("tickets") else {
        panic!("board page returns many tickets");
    };
    records
        .iter()
        .map(|record| {
            assert_eq!(record.entity(), "Ticket");
            BOARD_ROW_FIELDS
                .iter()
                .map(|name| {
                    let value = record
                        .fields()
                        .get(*name)
                        .unwrap_or_else(|| panic!("missing board field {name}"));
                    encode(value)
                })
                .collect()
        })
        .collect()
}

fn causal(token: CommitToken, max_wait: Duration) -> FreshnessPolicy {
    FreshnessPolicy::Causal { token, max_wait }
}

fn frontier_at(sequence: CommitSequence) -> ProjectionFrontier {
    ProjectionFrontier::new_scoped(
        support::database_id(),
        BOARD_HISTORY_INCARNATION,
        FrontierPosition::AppliedThrough(sequence),
    )
}

/// B8 — the live cross-path equivalence gate.
///
/// Real commands create tickets across two orgs with interleaved irrelevant
/// Note entities; the real columnar worker applies them from the same live
/// storage; both read paths execute for three (org, project, status) shapes
/// and every returned row must be byte-identical at the same frontier.
/// Run-aborting on divergence; never comparing a path to itself (the symbolic
/// path scans authoritative index/entity storage, the projected path scans
/// the columnar engine's published snapshot).
#[test]
fn board_projected_rows_are_byte_identical_to_the_compiled_board_page() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org_a = uuid(0x41);
        let org_b = uuid(0x42);
        let project_one = uuid(0x51);
        let project_two = uuid(0x54);
        let reporter = uuid(0x52);
        let assignee = uuid(0x53);

        let mut seed: u8 = 0x60;
        let mut next_seed = || {
            seed = seed.checked_add(1).expect("bounded request seed");
            seed
        };
        let mut sequences = Vec::new();

        // Org A / project one / Open: the primary board (deliberately
        // non-monotonic ticket-id creation order so `order by ticket_id asc`
        // is exercised for real).
        for ticket_seed in [0x8fu8, 0x81, 0x8b, 0x83, 0x8d, 0x85, 0x89, 0x87] {
            let request = harness.create_ticket_request(
                &format!("b8-a-open-{ticket_seed:02x}"),
                org_a,
                uuid(ticket_seed),
                project_one,
                reporter,
                assignee,
                "Open",
                &format!("a-open-{ticket_seed:02x}"),
            );
            sequences.push(journaled(&harness, next_seed(), request).await);
            // Interleave an irrelevant Note entity in the same org.
            let note = harness.create_note_request(
                &format!("b8-note-{ticket_seed:02x}"),
                org_a,
                uuid(ticket_seed.wrapping_add(0x40)),
                "irrelevant",
            );
            sequences.push(journaled(&harness, next_seed(), note).await);
        }
        // Org A / project one / Closed: excluded by the status predicate.
        for ticket_seed in [0x92u8, 0x94, 0x96] {
            let request = harness.create_ticket_request(
                &format!("b8-a-closed-{ticket_seed:02x}"),
                org_a,
                uuid(ticket_seed),
                project_one,
                reporter,
                assignee,
                "Closed",
                &format!("a-closed-{ticket_seed:02x}"),
            );
            sequences.push(journaled(&harness, next_seed(), request).await);
        }
        // Org A / project two / Open: excluded by the project predicate.
        for ticket_seed in [0x98u8, 0x9a] {
            let request = harness.create_ticket_request(
                &format!("b8-a-p2-{ticket_seed:02x}"),
                org_a,
                uuid(ticket_seed),
                project_two,
                reporter,
                assignee,
                "Open",
                &format!("a-p2-{ticket_seed:02x}"),
            );
            sequences.push(journaled(&harness, next_seed(), request).await);
        }
        // Org B / project one / Open: the cross-tenant board.
        for ticket_seed in [0xa6u8, 0xa2, 0xa4, 0xa8] {
            let request = harness.create_ticket_request(
                &format!("b8-b-open-{ticket_seed:02x}"),
                org_b,
                uuid(ticket_seed),
                project_one,
                reporter,
                assignee,
                "Open",
                &format!("b-open-{ticket_seed:02x}"),
            );
            sequences.push(journaled(&harness, next_seed(), request).await);
            let note = harness.create_note_request(
                &format!("b8-b-note-{ticket_seed:02x}"),
                org_b,
                uuid(ticket_seed.wrapping_add(0x30)),
                "irrelevant",
            );
            sequences.push(journaled(&harness, next_seed(), note).await);
        }

        let last_sequence = *sequences.last().expect("at least one committed write");
        let token = CommitToken::new_scoped(
            support::database_id(),
            BOARD_HISTORY_INCARNATION,
            last_sequence,
        );

        // Both paths for each shape, at the same frontier (Causal to the last
        // write; no further writes happen during comparison).
        let shapes: [([u8; 16], [u8; 16], &str, usize); 3] = [
            (org_a, project_one, "Open", 8),
            (org_a, project_one, "Closed", 3),
            (org_b, project_one, "Open", 4),
        ];
        let mut boards = Vec::new();
        for (organization_id, project_id, status, expected_rows) in shapes {
            let (context, _cancellation) = harness.context(next_seed());
            let projected = harness
                .service
                .execute_projected_query(
                    context,
                    harness.board_projected_request(
                        organization_id,
                        project_id,
                        status,
                        causal(token.clone(), Duration::from_secs(20)),
                    ),
                )
                .await
                .expect("projected board query serves");
            let ExecuteProjectedQueryResult::Ready { frontier, .. } = &projected else {
                panic!("projected board query must be Ready, got {projected:?}");
            };
            assert!(
                frontier.satisfies(&token),
                "served frontier must cover the causal token"
            );

            let (context, _cancellation) = harness.context(next_seed());
            let symbolic = harness
                .service
                .execute_symbolic_query(
                    context,
                    harness.board_symbolic_request(organization_id, project_id, status),
                )
                .await
                .expect("compiled board page executes over live storage");
            assert!(
                symbolic.application_head() >= last_sequence.get(),
                "symbolic snapshot must be at the same frontier as the writes"
            );

            let projected_rows = projected_board_rows(&projected);
            let symbolic_rows = symbolic_board_rows(&symbolic);
            assert_eq!(
                projected_rows.len(),
                expected_rows,
                "the equivalence gate must compare a non-trivial board"
            );
            assert_eq!(
                projected_rows, symbolic_rows,
                "CROSS-PATH DIVERGENCE: projected columnar rows differ from the \
                 compiled board_page rows for org {organization_id:02x?} status {status}"
            );
            boards.push(projected_rows);
        }
        // Tenant isolation is visible in the gate itself: the org A and org B
        // boards must not share a single row.
        let org_a_board = &boards[0];
        let org_b_board = &boards[2];
        assert!(
            org_a_board.iter().all(|row| !org_b_board.contains(row)),
            "cross-tenant rows leaked between org boards"
        );

        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

/// B9 — Causal satisfied immediately: with the projection already at the
/// token, the query serves with a zero wait budget (no parking required).
#[test]
fn causal_token_satisfied_immediately_serves_without_waiting() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let request = harness.create_ticket_request(
            "causal-now",
            org,
            uuid(0x81),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "causal-now",
        );
        let sequence = journaled(&harness, 0x21, request).await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let token =
            CommitToken::new_scoped(support::database_id(), BOARD_HISTORY_INCARNATION, sequence);
        let (context, _cancellation) = harness.context(0x22);
        let result = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(
                    org,
                    project,
                    "Open",
                    causal(token.clone(), Duration::ZERO),
                ),
            )
            .await
            .expect("satisfied causal read serves");
        let rows = projected_board_rows(&result);
        assert_eq!(rows.len(), 1, "the committed ticket is served");
        let ExecuteProjectedQueryResult::Ready { frontier, .. } = &result else {
            unreachable!("checked Ready above");
        };
        assert!(frontier.satisfies(&token));
        harness.stop_coordinator();
    });
}

/// B9 — Causal waits then serves: the wait parks while apply is paused, a
/// command committed from another task advances the head, real apply resumes
/// mid-wait, the notifier wakes the wait, and the query serves at/after the
/// token.
#[test]
fn causal_wait_parks_until_real_apply_advances_then_serves_at_the_token() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);

        // Publish once (real apply of a real commit), then park the
        // projection strictly behind the next write.
        let seeded = harness.create_note_request("causal-wait-seed", org, uuid(0xc1), "seed");
        let seeded_sequence = journaled(&harness, 0x30, seeded).await;
        harness
            .board_columnar()
            .wait_until_applied(seeded_sequence, Duration::from_secs(10));
        harness.board_columnar().set_apply_enabled(false);
        let request = harness.create_ticket_request(
            "causal-wait",
            org,
            uuid(0x83),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "causal-wait",
        );
        let sequence = journaled(&harness, 0x31, request).await;
        assert!(
            harness.board_columnar().published_position()
                < FrontierPosition::AppliedThrough(sequence),
            "paused apply must be strictly behind the write"
        );

        let token =
            CommitToken::new_scoped(support::database_id(), BOARD_HISTORY_INCARNATION, sequence);
        let service = harness.service.clone();
        let projected_request = harness.board_projected_request(
            org,
            project,
            "Open",
            causal(token.clone(), Duration::from_secs(20)),
        );
        let (context, _cancellation) = harness.context(0x32);
        let parked = tokio::spawn(async move {
            service
                .execute_projected_query(context, projected_request)
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !parked.is_finished(),
            "the causal wait must park while apply is paused"
        );

        // Drive a real command from another task while the wait is parked,
        // then resume real apply.
        let note = harness.create_note_request("causal-wait-note", org, uuid(0xc3), "mid-wait");
        let note_sequence = journaled(&harness, 0x33, note).await;
        assert!(note_sequence > sequence);
        let columnar = Arc::clone(harness.board_columnar());
        tokio::spawn(async move {
            columnar.set_apply_enabled(true);
        })
        .await
        .expect("resume task");

        let result = tokio::time::timeout(Duration::from_secs(15), parked)
            .await
            .expect("the wait must wake once real apply advances")
            .expect("join")
            .expect("woken causal read serves");
        let rows = projected_board_rows(&result);
        assert_eq!(rows.len(), 1, "the awaited ticket is served");
        let ExecuteProjectedQueryResult::Ready { frontier, .. } = &result else {
            unreachable!("checked Ready above");
        };
        assert!(
            frontier.satisfies(&token),
            "the woken read serves at/after the causal token"
        );
        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

/// B9 — Causal times out: with apply parked below the token the wait exhausts
/// its budget and returns typed `Lagging` carrying required/current/head/lag;
/// `retry_after` is `None` because the wait budget is fully exhausted.
#[test]
fn causal_wait_times_out_with_typed_lagging() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        // Publish once so the wait parks as a lag, not as Building.
        let seeded = harness.create_note_request("causal-timeout-seed", org, uuid(0xc2), "seed");
        let seeded_sequence = journaled(&harness, 0x40, seeded).await;
        harness
            .board_columnar()
            .wait_until_applied(seeded_sequence, Duration::from_secs(10));
        harness.board_columnar().set_apply_enabled(false);
        let request = harness.create_ticket_request(
            "causal-timeout",
            org,
            uuid(0x85),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "causal-timeout",
        );
        let sequence = journaled(&harness, 0x41, request).await;

        let token =
            CommitToken::new_scoped(support::database_id(), BOARD_HISTORY_INCARNATION, sequence);
        let (context, _cancellation) = harness.context(0x42);
        let result = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(
                    org,
                    project,
                    "Open",
                    causal(token, Duration::from_millis(300)),
                ),
            )
            .await
            .expect("timed-out causal read returns a typed outcome");
        let ExecuteProjectedQueryResult::Lagging {
            required,
            current,
            head,
            lag_sequences,
            retry_after,
        } = &result
        else {
            panic!("timed-out causal read must be Lagging, got {result:?}");
        };
        assert_eq!(
            required,
            &frontier_at(sequence),
            "required = the token fence"
        );
        assert!(
            current.position() < FrontierPosition::AppliedThrough(sequence),
            "current stays strictly behind the required fence"
        );
        assert!(
            head.position() >= FrontierPosition::AppliedThrough(sequence),
            "head covers the durably committed write"
        );
        assert!(
            lag_sequences.is_some_and(|lag| lag >= 1),
            "sequence-distance lag is populated"
        );
        assert!(
            retry_after.is_none(),
            "an exhausted wait budget reports no residual retry hint"
        );
        harness.board_columnar().set_apply_enabled(true);
        harness.stop_coordinator();
    });
}

/// B9 — Bounded within and beyond `max_lag_sequences`, deterministically:
/// apply is paused at a known frontier, three further commits build the lag.
#[test]
fn bounded_freshness_serves_within_and_reports_lagging_beyond_max_lag() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let request = harness.create_ticket_request(
            "bounded",
            org,
            uuid(0x87),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "bounded",
        );
        let applied_sequence = journaled(&harness, 0x51, request).await;
        harness
            .board_columnar()
            .wait_until_applied(applied_sequence, Duration::from_secs(10));
        harness.board_columnar().set_apply_enabled(false);

        let mut head_sequence = applied_sequence;
        for (ordinal, seed) in [0xc5u8, 0xc7, 0xc9].into_iter().enumerate() {
            let note = harness.create_note_request(
                &format!("bounded-note-{ordinal}"),
                org,
                uuid(seed),
                "lag",
            );
            head_sequence = journaled(&harness, 0x52 + ordinal as u8, note).await;
        }
        let lag = head_sequence.get() - applied_sequence.get();
        assert_eq!(lag, 3, "three commits build the deterministic lag");

        // Beyond: max_lag below the actual lag must report typed Lagging with
        // the head as the required fence.
        let (context, _cancellation) = harness.context(0x59);
        let beyond = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(
                    org,
                    project,
                    "Open",
                    FreshnessPolicy::Bounded {
                        max_lag_sequences: lag - 1,
                    },
                ),
            )
            .await
            .expect("beyond-bound read returns a typed outcome");
        let ExecuteProjectedQueryResult::Lagging {
            required,
            current,
            lag_sequences,
            ..
        } = &beyond
        else {
            panic!("beyond-bound read must be Lagging, got {beyond:?}");
        };
        assert_eq!(required, &frontier_at(head_sequence), "required = head");
        assert_eq!(current, &frontier_at(applied_sequence));
        assert_eq!(*lag_sequences, Some(lag));

        // Within: max_lag at the actual lag serves at the stale frontier.
        let (context, _cancellation) = harness.context(0x5a);
        let within = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(
                    org,
                    project,
                    "Open",
                    FreshnessPolicy::Bounded {
                        max_lag_sequences: lag,
                    },
                ),
            )
            .await
            .expect("within-bound read serves");
        let rows = projected_board_rows(&within);
        assert_eq!(rows.len(), 1);
        let ExecuteProjectedQueryResult::Ready { frontier, head, .. } = &within else {
            unreachable!("checked Ready above");
        };
        assert_eq!(
            frontier,
            &frontier_at(applied_sequence),
            "served frontier is reported"
        );
        assert_eq!(
            head,
            &frontier_at(head_sequence),
            "head is reported alongside"
        );

        harness.board_columnar().set_apply_enabled(true);
        harness.stop_coordinator();
    });
}

/// B9 — Available always serves and reports its (possibly stale) frontier:
/// with apply paused, a newer ticket is invisible and the reported frontier
/// stays at the applied sequence; after real apply catches up it appears.
#[test]
fn available_always_serves_and_reports_the_stale_frontier() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let first = harness.create_ticket_request(
            "available-a",
            org,
            uuid(0x89),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "available-a",
        );
        let applied_sequence = journaled(&harness, 0x61, first).await;
        harness
            .board_columnar()
            .wait_until_applied(applied_sequence, Duration::from_secs(10));
        harness.board_columnar().set_apply_enabled(false);
        let second = harness.create_ticket_request(
            "available-b",
            org,
            uuid(0x8b),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "available-b",
        );
        let head_sequence = journaled(&harness, 0x62, second).await;

        let (context, _cancellation) = harness.context(0x63);
        let stale = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(org, project, "Open", FreshnessPolicy::Available),
            )
            .await
            .expect("Available always serves");
        let rows = projected_board_rows(&stale);
        assert_eq!(rows.len(), 1, "the unapplied ticket must not be visible");
        let ExecuteProjectedQueryResult::Ready { frontier, head, .. } = &stale else {
            unreachable!("checked Ready above");
        };
        assert_eq!(
            frontier,
            &frontier_at(applied_sequence),
            "stale frontier reported"
        );
        assert_eq!(head, &frontier_at(head_sequence), "true head reported");

        harness.board_columnar().set_apply_enabled(true);
        harness
            .board_columnar()
            .wait_until_applied(head_sequence, Duration::from_secs(10));
        let (context, _cancellation) = harness.context(0x64);
        let fresh = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(org, project, "Open", FreshnessPolicy::Available),
            )
            .await
            .expect("Available serves after catch-up");
        assert_eq!(
            projected_board_rows(&fresh).len(),
            2,
            "both tickets visible"
        );
        harness.stop_coordinator();
    });
}

/// B9 — a token from another history incarnation (a restore fence) is never
/// served: the detectable mismatch is RDB-HISTORY-0101 even on a source and
/// even though the projection is fully caught up (ADR-0072 / WP-747).
// req: REP-005
#[test]
fn stale_incarnation_token_is_never_served() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let request = harness.create_ticket_request(
            "stale-incarnation",
            org,
            uuid(0x8d),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "stale-incarnation",
        );
        let sequence = journaled(&harness, 0x71, request).await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let foreign = CommitToken::new_scoped(
            support::database_id(),
            BOARD_HISTORY_INCARNATION + 1,
            sequence,
        );
        let (context, _cancellation) = harness.context(0x72);
        let failure = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(
                    org,
                    project,
                    "Open",
                    causal(foreign, Duration::from_millis(300)),
                ),
            )
            .await
            .expect_err("stale-incarnation read returns a typed history refusal");
        assert_eq!(
            failure.public_error().map(|error| error.kind()),
            Some(PublicErrorKind::HistoryIncarnationMismatch),
        );
        harness.stop_coordinator();
    });
}

/// B9 — revocation mid-wait takes effect at the post-wake safe point.
///
/// A causal wait parks on a token BEYOND anything apply will reach; the
/// capability is revoked FOR REAL (`AuthorizationFixture::revoke_current`,
/// the same active-to-revoked record transition production resolves); real
/// apply then advances (waking the parked registration WITHOUT satisfying the
/// token); the mandatory post-wake reauthorize must deny promptly — well
/// before the 90-second wait budget — and no rows are served.
///
/// Falsifiability (transcript (a)): delete the post-wake
/// `begun.reauthorize_read` from the causal loop and this test fails — the
/// revoked principal keeps camping on the wait until the budget expires,
/// breaking the prompt-denial bound below.
#[test]
fn revocation_mid_wait_denies_at_the_post_wake_safe_point() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let request = harness.create_ticket_request(
            "revoke-mid-wait",
            org,
            uuid(0x8f),
            project,
            uuid(0x52),
            uuid(0x53),
            "Open",
            "revoke-mid-wait",
        );
        let sequence = journaled(&harness, 0x81, request).await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));
        harness.board_columnar().set_apply_enabled(false);
        // Head will advance past `sequence` but never reach the fence below.
        let note = harness.create_note_request("revoke-mid-wait-note", org, uuid(0xd1), "wake");
        let note_sequence = journaled(&harness, 0x82, note).await;
        let unreachable = CommitToken::new_scoped(
            support::database_id(),
            BOARD_HISTORY_INCARNATION,
            CommitSequence::new(note_sequence.get() + 8).expect("nonzero fence"),
        );

        let service = harness.service.clone();
        let projected_request = harness.board_projected_request(
            org,
            project,
            "Open",
            causal(unreachable, Duration::from_secs(90)),
        );
        let (context, _cancellation) =
            harness.context_with_deadline(0x83, Instant::now() + Duration::from_secs(120));
        let parked = tokio::spawn(async move {
            service
                .execute_projected_query(context, projected_request)
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!parked.is_finished(), "the causal wait must be parked");

        // REAL revocation while the wait is parked.
        harness.revoke_policy();
        // Real apply advance wakes the registration without satisfying the token.
        harness.board_columnar().set_apply_enabled(true);

        let denial_deadline = Duration::from_secs(10);
        let joined = tokio::time::timeout(denial_deadline, parked).await.expect(
            "the post-wake safe point must deny promptly at the wake, \
             not at the 90s wait deadline",
        );
        let failure = joined
            .expect("join")
            .expect_err("a capability revoked mid-wait must never be served rows");
        assert_eq!(
            failure.public_error().map(|error| error.kind()),
            Some(PublicErrorKind::AuthorizationDenied),
            "post-wake reauthorize must deny, got {failure:?}"
        );
        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

/// The composed board harness itself keeps the two paths honest: symbolic and
/// projected reads answer from different machinery, so an empty write set
/// yields an empty board on both (guards against accidentally wiring one path
/// into the other in the harness).
/// A named query over the board columnar projection that waits causally for
/// the caller's commit.
const BOARD_FRESH_QUERY: &str = r#"
query BoardFresh(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
) {
    source projected board
    freshness causal inherit_session_commit true max_wait_ms 5000

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
        take 50

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

/// A board harness serving [`BOARD_FRESH_QUERY`], with one published seed and
/// one ticket committed behind a paused projection. Returns the named request
/// that waits for that ticket's commit.
async fn board_fresh_behind_paused_projection(
    org: [u8; 16],
    project: [u8; 16],
) -> (ServiceHarness, NamedSymbolicQueryRequest) {
    let (harness, module_hash) =
        ServiceHarness::columnar_board_named_query("BoardFresh", BOARD_FRESH_QUERY);
    let seeded = harness.create_note_request("board-fresh-seed", org, uuid(0xc4), "seed");
    let seeded_sequence = journaled(&harness, 0x70, seeded).await;
    harness
        .board_columnar()
        .wait_until_applied(seeded_sequence, Duration::from_secs(10));
    harness.board_columnar().set_apply_enabled(false);
    let request = harness.create_ticket_request(
        "board-fresh",
        org,
        uuid(0x87),
        project,
        uuid(0x52),
        uuid(0x53),
        "Open",
        "board-fresh",
    );
    let sequence = journaled(&harness, 0x71, request).await;
    assert!(
        harness.board_columnar().published_position() < FrontierPosition::AppliedThrough(sequence),
        "paused apply must be strictly behind the write"
    );
    let named = NamedSymbolicQueryRequest::new(
        SymbolicContractSelector::active(),
        "BoardFresh".to_owned(),
        Some(module_hash),
        SymbolicQueryParameters::new(BTreeMap::from([
            ("organization_id".to_owned(), SubmittedValue::Uuid(org)),
            ("project_id".to_owned(), SubmittedValue::Uuid(project)),
        ]))
        .expect("board parameters"),
    )
    .expect("named board request")
    .with_minimum_application_head(sequence.get());
    (harness, named)
}

/// A named query over a columnar projection that publishes more than 64
/// times within `max_wait_ms`, still behind the caller's commit, and then
/// catches up keeps waiting, paced per second, and answers from the fresh
/// snapshot instead of refusing as unsatisfied while time remains.
#[test]
fn columnar_wait_through_more_than_64_publications_answers() {
    run_async_threads(4, async move {
        const BEHIND_PUBLICATIONS: usize = 80;
        let org = uuid(0x42);
        let project = uuid(0x54);
        let (mut harness, request) = board_fresh_behind_paused_projection(org, project).await;
        let observed_before = harness.board_columnar().observations();
        harness
            .board_columnar()
            .publish_behind_then_catch_up(BEHIND_PUBLICATIONS);
        harness.control_projection_pacing();
        let (context, _cancellation) = harness.context(0x72);

        let result = harness
            .service
            .execute_named_symbolic_query(context, request)
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "a columnar wait that keeps seeing publications is answered, not refused: {:?}",
                    failure
                        .public_error()
                        .and_then(|error| error.application_code_hint())
                )
            });

        assert_eq!(result.outcome(), "Found");
        let Some(SymbolicResultField::Many(tickets)) = result.fields().get("tickets") else {
            panic!("board query returns many tickets");
        };
        assert_eq!(tickets.len(), 1, "the awaited ticket is served");
        assert_eq!(
            harness.board_columnar().observations() - observed_before,
            BEHIND_PUBLICATIONS + 1,
            "one observation per publication, then the caught-up one"
        );
        assert_eq!(
            harness.projection_paced_waits(),
            1,
            "the 64 wakes of the first window are followed by one pacing wait"
        );
        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

/// A named query over a columnar projection that publishes nothing ends at
/// its wait deadline with the documented `FreshnessUnsatisfied`, from one
/// final observation, never with the request deadline.
#[test]
fn stalled_columnar_wait_is_unsatisfied_at_its_deadline() {
    run_async_threads(4, async move {
        let org = uuid(0x43);
        let project = uuid(0x55);
        let (mut harness, request) = board_fresh_behind_paused_projection(org, project).await;
        harness.control_projection_deadline();
        let observed_before = harness.board_columnar().observations();
        let (context, _cancellation) = harness.context(0x73);
        let service = harness.service.clone();
        let invocation =
            tokio::spawn(
                async move { service.execute_named_symbolic_query(context, request).await },
            );

        harness.wait_for_projection_waiters(1).await;
        harness.elapse_projection_deadline();
        let failure = invocation
            .await
            .expect("service task does not panic")
            .expect_err("a projection still behind at the deadline is unsatisfied");

        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(ApplicationErrorCode::FreshnessUnsatisfied),
            "the wait deadline answers the typed freshness refusal, not {failure:?}"
        );
        assert_eq!(
            harness.board_columnar().observations() - observed_before,
            2,
            "the registered observation, then one final observation at the deadline"
        );
        harness.board_columnar().set_apply_enabled(true);
        harness.stop_coordinator();
    });
}

#[test]
fn empty_board_is_empty_on_both_paths() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        // One commit so the head is sequenced and the projection publishes.
        let note = harness.create_note_request("empty-board-note", org, uuid(0xd5), "seed");
        let sequence = journaled(&harness, 0x91, note).await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let (context, _cancellation) = harness.context(0x92);
        let projected = harness
            .service
            .execute_projected_query(
                context,
                harness.board_projected_request(org, project, "Open", FreshnessPolicy::Available),
            )
            .await
            .expect("empty board serves");
        assert!(projected_board_rows(&projected).is_empty());

        let (context, _cancellation) = harness.context(0x93);
        let symbolic = harness
            .service
            .execute_symbolic_query(
                context,
                harness.board_symbolic_request(org, project, "Open"),
            )
            .await
            .expect("empty compiled board executes");
        assert!(symbolic_board_rows(&symbolic).is_empty());
        harness.stop_coordinator();
    });
}

// ---------------------------------------------------------------------------
// Aggregate / group-by carriage acceptance.
//
// The spine is DIFFERENTIAL TRUTH: every aggregate the engine folds must equal
// the same value computed client-side from the row results of the same query,
// over the same real storage, real columnar apply, and real authorization.
// A fold that quietly disagreed with the rows it summarized would be invisible
// to any test that only checked the fold against a hand-written constant.
// ---------------------------------------------------------------------------

/// Seeded aggregate fixture: `(story_points, cost_minor_units, status, title)`.
const AGGREGATE_SEED: [(i64, i64, &str, &str); 6] = [
    (3, 500, "Open", "alpha"),
    (5, 250, "Open", "bravo"),
    (-2, 125, "Closed", "charlie"),
    (13, 900, "InProgress", "delta"),
    (0, 0, "Closed", "echo"),
    (8, 75, "Open", "foxtrot"),
];

/// The neighbour organization's fixture, deliberately unlike [`AGGREGATE_SEED`]
/// in every dimension an aggregate can report: a different row count, sums that
/// share no digits, and titles at the opposite end of the alphabet. Seeding
/// both orgs from one constant would separate "folded both orgs" from "folded
/// one", but not "folded mine" from "folded the neighbour's".
const NEIGHBOUR_SEED: [(i64, i64, &str, &str); 3] = [
    (1000, 10, "Open", "zulu"),
    (2000, 20, "Closed", "yankee"),
    (4000, 40, "Open", "xray"),
];

/// Seeds [`AGGREGATE_SEED`] into `org` and returns the last commit sequence.
async fn seed_aggregate_board(
    harness: &ServiceHarness,
    org: [u8; 16],
    project: [u8; 16],
    ticket_seed_base: u8,
    caller_prefix: &str,
) -> CommitSequence {
    seed_fixture(
        harness,
        org,
        project,
        ticket_seed_base,
        caller_prefix,
        &AGGREGATE_SEED,
    )
    .await
}

/// Seeds an explicit fixture into `org` and returns the last commit sequence.
async fn seed_fixture(
    harness: &ServiceHarness,
    org: [u8; 16],
    project: [u8; 16],
    ticket_seed_base: u8,
    caller_prefix: &str,
    fixture: &[(i64, i64, &str, &str)],
) -> CommitSequence {
    // Request seeds derive from the ticket base so two seeding passes in one
    // test never reuse a request identity.
    let reporter = uuid(0x52);
    let assignee = uuid(0x53);
    let mut sequence = None;
    for (index, (points, cost, status, title)) in fixture.iter().enumerate() {
        let request = harness.create_ticket_request_with_metrics(
            &format!("{caller_prefix}-{index}"),
            org,
            uuid(ticket_seed_base.wrapping_add(index as u8)),
            project,
            reporter,
            assignee,
            status,
            title,
            *points,
            *cost,
        );
        sequence =
            Some(journaled(harness, ticket_seed_base.wrapping_add(index as u8), request).await);
    }
    sequence.expect("aggregate fixture seeds at least one ticket")
}

/// The row-shaped twin of an aggregate request: same org, same predicates, all
/// aggregate input columns selected so the client can fold them itself.
fn row_twin_request(
    org: [u8; 16],
    predicates: Vec<ProjectedColumnPredicate>,
    select: &[&str],
) -> ExecuteProjectedQueryRequest {
    let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
        .with_select(select.iter().map(|name| (*name).to_owned()).collect())
        .with_predicates(predicates)
        // Authorization bounds every projected read by declared rows; the
        // engine ignores `limit` on the aggregate path, so the aggregate twin
        // below folds the whole matching set under the same declared bound.
        .with_limit(Some(50));
    ExecuteProjectedQueryRequest::new(
        SymbolicContractSelector::active(),
        BOARD_PROJECTION_NAME,
        body,
        FreshnessPolicy::Available,
    )
}

fn aggregate_request(
    org: [u8; 16],
    predicates: Vec<ProjectedColumnPredicate>,
    aggregate: ProjectedAggregateOp,
) -> ExecuteProjectedQueryRequest {
    let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
        .with_predicates(predicates)
        .with_limit(Some(50))
        .with_aggregate(Some(aggregate));
    ExecuteProjectedQueryRequest::new(
        SymbolicContractSelector::active(),
        BOARD_PROJECTION_NAME,
        body,
        FreshnessPolicy::Available,
    )
}

fn grouped_request(
    org: [u8; 16],
    keys: Vec<&str>,
    aggregates: Vec<ProjectedAggregateOp>,
) -> ExecuteProjectedQueryRequest {
    let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
        .with_limit(Some(50))
        .with_group_by(Some(ProjectedGroupBySpec {
            keys: keys.into_iter().map(str::to_owned).collect(),
            aggregates,
        }));
    ExecuteProjectedQueryRequest::new(
        SymbolicContractSelector::active(),
        BOARD_PROJECTION_NAME,
        body,
        FreshnessPolicy::Available,
    )
}

/// Extracts the single whole-set aggregate value from a Ready outcome, proving
/// on the way that the row metadata is empty for this shape.
fn whole_set_value(result: &ExecuteProjectedQueryResult) -> AggregateValue {
    let ExecuteProjectedQueryResult::Ready {
        fields,
        primary_key_fields,
        rows,
        result: Some(QueryResult::Aggregate(value)),
        ..
    } = result
    else {
        panic!("expected a whole-set aggregate, got {result:?}");
    };
    assert!(
        fields.is_empty() && primary_key_fields.is_empty() && rows.is_empty(),
        "a whole-set aggregate carries no row metadata"
    );
    value.clone()
}

/// One engine group: key cells then aggregate cells.
type EngineGroup = (Vec<CanonicalValue>, Vec<AggregateValue>);

/// Extracts group key names and groups, checking positional alignment.
fn grouped_values(result: &ExecuteProjectedQueryResult) -> (Vec<String>, Vec<EngineGroup>) {
    let ExecuteProjectedQueryResult::Ready {
        fields,
        primary_key_fields,
        rows,
        result: Some(QueryResult::Groups { key_fields, groups }),
        ..
    } = result
    else {
        panic!("expected grouped aggregates, got {result:?}");
    };
    assert!(
        primary_key_fields.is_empty() && rows.is_empty(),
        "a grouped result carries no row metadata"
    );
    assert_eq!(
        fields.len(),
        key_fields.len(),
        "group-key names must cover every engine key field"
    );
    for (keys, _) in groups {
        assert_eq!(keys.len(), key_fields.len(), "group key arity must match");
    }
    (fields.clone(), groups.clone())
}

/// Returns the served rows' cells for a row query, keyed by select position.
fn row_cells(result: &ExecuteProjectedQueryResult, select: &[&str]) -> Vec<Vec<CanonicalValue>> {
    let ExecuteProjectedQueryResult::Ready {
        fields,
        rows,
        result: non_row,
        ..
    } = result
    else {
        panic!("expected rows, got {result:?}");
    };
    assert!(non_row.is_none(), "a row query returns no folded result");
    let expected: Vec<String> = select.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(fields, &expected, "served select must be the requested one");
    rows.iter().map(|row| row.cells.clone()).collect()
}

fn as_i64(value: &CanonicalValue) -> i64 {
    match value {
        CanonicalValue::I64(value) => *value,
        other => panic!("expected an i64 cell, got {other:?}"),
    }
}

/// THE DIFFERENTIAL TRUTH GATE.
///
/// Every fold the engine performs is recomputed client-side from the row
/// results of the same predicate over the same snapshot, and the two must
/// agree exactly — count, sum, min, max, and a grouped fold with its keys.
/// Run-aborting on divergence; the client-side fold never consults the engine
/// result, and the engine fold never sees the rows.
#[test]
fn engine_aggregates_equal_client_side_folds_of_the_same_rows() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-truth").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let mut seed: u8 = 0xc0;
        let mut next_context = || {
            seed = seed.wrapping_add(1);
            harness.context(seed)
        };

        // ---- the row twin: one query, every aggregate input column ----
        let select = ["story_points", "status", "title"];
        let (context, _cancellation) = next_context();
        let rows = harness
            .service
            .execute_projected_query(context, row_twin_request(org, Vec::new(), &select))
            .await
            .expect("row twin serves");
        let cells = row_cells(&rows, &select);
        assert_eq!(
            cells.len(),
            AGGREGATE_SEED.len(),
            "the row twin must see the whole seeded set"
        );

        // ---- client-side folds, computed only from the rows above ----
        let expected_count = cells.len() as u64;
        let expected_sum: i128 = cells.iter().map(|row| i128::from(as_i64(&row[0]))).sum();
        let expected_min_points = cells
            .iter()
            .map(|row| as_i64(&row[0]))
            .min()
            .expect("non-empty");
        let expected_max_points = cells
            .iter()
            .map(|row| as_i64(&row[0]))
            .max()
            .expect("non-empty");
        // MIN/MAX and group emission use canonical typed value order, which
        // differs from the length-prefixed storage encoding for these titles.
        let expected_min_title = cells
            .iter()
            .map(|row| row[2].clone())
            .min_by(|left, right| match (left, right) {
                (CanonicalValue::String(left), CanonicalValue::String(right)) => {
                    left.as_str().cmp(right.as_str())
                }
                other => panic!("expected string title cells, got {other:?}"),
            })
            .expect("non-empty");

        // ---- the engine folds ----
        let (context, _cancellation) = next_context();
        let count = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(org, Vec::new(), ProjectedAggregateOp::Count),
            )
            .await
            .expect("count serves");
        assert_eq!(
            whole_set_value(&count),
            AggregateValue::Count(expected_count),
            "engine count must equal the client-side row count"
        );

        let (context, _cancellation) = next_context();
        let sum = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Sum {
                        field: "story_points".to_owned(),
                    },
                ),
            )
            .await
            .expect("sum serves");
        assert_eq!(
            whole_set_value(&sum),
            AggregateValue::Sum(expected_sum),
            "engine sum must equal the client-side row sum"
        );

        let (context, _cancellation) = next_context();
        let min = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Min {
                        field: "story_points".to_owned(),
                    },
                ),
            )
            .await
            .expect("min serves");
        assert_eq!(
            whole_set_value(&min),
            AggregateValue::Scalar(Some(CanonicalValue::I64(expected_min_points))),
            "engine min must equal the client-side row minimum"
        );

        let (context, _cancellation) = next_context();
        let max = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Max {
                        field: "story_points".to_owned(),
                    },
                ),
            )
            .await
            .expect("max serves");
        assert_eq!(
            whole_set_value(&max),
            AggregateValue::Scalar(Some(CanonicalValue::I64(expected_max_points))),
            "engine max must equal the client-side row maximum"
        );

        // A string column exercises the non-numeric comparison path.
        let (context, _cancellation) = next_context();
        let min_title = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Min {
                        field: "title".to_owned(),
                    },
                ),
            )
            .await
            .expect("min title serves");
        assert_eq!(
            whole_set_value(&min_title),
            AggregateValue::Scalar(Some(expected_min_title)),
            "engine string min must equal the client-side row minimum"
        );

        // ---- grouped fold versus the client-side grouping of the same rows ----
        let (context, _cancellation) = next_context();
        let grouped = harness
            .service
            .execute_projected_query(
                context,
                grouped_request(
                    org,
                    vec!["status"],
                    vec![
                        ProjectedAggregateOp::Count,
                        ProjectedAggregateOp::Sum {
                            field: "story_points".to_owned(),
                        },
                        ProjectedAggregateOp::Max {
                            field: "story_points".to_owned(),
                        },
                    ],
                ),
            )
            .await
            .expect("grouped serves");
        let (key_names, groups) = grouped_values(&grouped);
        assert_eq!(key_names, vec!["status".to_owned()]);

        // Client-side grouping keyed by the encoded status cell.
        let mut expected_groups: BTreeMap<Vec<u8>, (CanonicalValue, u64, i128, i64)> =
            BTreeMap::new();
        for row in &cells {
            let entry =
                expected_groups
                    .entry(encode(&row[1]))
                    .or_insert((row[1].clone(), 0, 0, i64::MIN));
            entry.1 += 1;
            entry.2 += i128::from(as_i64(&row[0]));
            entry.3 = entry.3.max(as_i64(&row[0]));
        }
        assert_eq!(
            groups.len(),
            expected_groups.len(),
            "engine group count must equal the client-side group count"
        );
        for ((keys, values), (_, (expected_key, count, sum, max))) in
            groups.iter().zip(expected_groups.iter())
        {
            assert_eq!(
                encode(&keys[0]),
                encode(expected_key),
                "grouped keys must match the client-side grouping, byte for byte"
            );
            assert_eq!(values.len(), 3, "three functions, three cells");
            assert_eq!(values[0], AggregateValue::Count(*count));
            assert_eq!(values[1], AggregateValue::Sum(*sum));
            assert_eq!(
                values[2],
                AggregateValue::Scalar(Some(CanonicalValue::I64(*max)))
            );
        }

        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

/// MIN/MAX and group emission compare canonical typed values rather than
/// length-prefixed storage keys (ADR-0313). The seeded titles separate
/// the two: lexicographic min is "alpha", encoded-byte min is the shortest.
// req: OQ-045
#[test]
fn min_max_use_typed_order_not_group_key_byte_order() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-orders").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let titles: Vec<CanonicalValue> = AGGREGATE_SEED
            .iter()
            .map(|(_, _, _, title)| CanonicalValue::string(*title).expect("bounded title"))
            .collect();
        let typed_min = titles
            .iter()
            .min_by(|left, right| match (left, right) {
                (CanonicalValue::String(left), CanonicalValue::String(right)) => {
                    left.as_str().cmp(right.as_str())
                }
                other => panic!("string titles only, got {other:?}"),
            })
            .expect("non-empty")
            .clone();
        let encoded_min = titles
            .iter()
            .min_by(|left, right| encode(left).cmp(&encode(right)))
            .expect("non-empty")
            .clone();
        assert_ne!(
            typed_min, encoded_min,
            "the fixture must separate the two orders, or this test proves nothing"
        );

        let (context, _cancellation) = harness.context(0xd8);
        let min = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Min {
                        field: "title".to_owned(),
                    },
                ),
            )
            .await
            .expect("min title serves");
        assert_eq!(
            whole_set_value(&min),
            AggregateValue::Scalar(Some(typed_min.clone())),
            "MIN must use typed value order, not encoded-key byte order"
        );

        // The same query grouped by title emits in canonical typed order.
        let (context, _cancellation) = harness.context(0xd9);
        let grouped = harness
            .service
            .execute_projected_query(
                context,
                grouped_request(org, vec!["title"], vec![ProjectedAggregateOp::Count]),
            )
            .await
            .expect("grouped serves");
        let (_, groups) = grouped_values(&grouped);
        assert_eq!(
            encode(&groups[0].0[0]),
            encode(&typed_min),
            "the first emitted group is the canonical typed minimum"
        );
        harness.stop_coordinator();
    });
}

/// Group emission order is the engine's canonical typed value order, and the
/// service reports it untouched. Sorting anywhere downstream would make the
/// documented ordering contract a lie.
// req: OQ-045
#[test]
fn grouped_results_arrive_in_canonical_group_key_value_order() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-order").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let (context, _cancellation) = harness.context(0xd1);
        let grouped = harness
            .service
            .execute_projected_query(
                context,
                grouped_request(org, vec!["title"], vec![ProjectedAggregateOp::Count]),
            )
            .await
            .expect("grouped serves");
        let (_, groups) = grouped_values(&grouped);
        let observed: Vec<String> = groups
            .iter()
            .map(|(keys, _)| match &keys[0] {
                CanonicalValue::String(title) => title.as_str().to_owned(),
                other => panic!("string group key expected, got {other:?}"),
            })
            .collect();
        let mut sorted = observed.clone();
        sorted.sort();
        assert_eq!(
            observed, sorted,
            "groups must arrive in ascending canonical typed value order"
        );
        assert_eq!(groups.len(), AGGREGATE_SEED.len(), "titles are distinct");
        // Explicit descending order with top-2 limit returns the top 2 groups in descending order.
        let (context, _cancellation) = harness.context(0xda);
        let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
            .with_group_by(Some(ProjectedGroupBySpec {
                keys: vec!["title".to_owned()],
                aggregates: vec![ProjectedAggregateOp::Count],
            }))
            .with_order(vec![riffdb_service::ProjectedOrderSpec {
                field: "title".to_owned(),
                direction: riffdb_columnar::SortDirection::Desc,
            }])
            .with_limit(Some(2));
        let top_two_desc = harness
            .service
            .execute_projected_query(
                context,
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    FreshnessPolicy::Available,
                ),
            )
            .await
            .expect("ordered top-2 grouped query serves");
        let (_, desc_groups) = grouped_values(&top_two_desc);
        let desc_titles: Vec<String> = desc_groups
            .iter()
            .map(|(keys, _)| match &keys[0] {
                CanonicalValue::String(s) => s.as_str().to_owned(),
                other => panic!("expected string group key, got {other:?}"),
            })
            .collect();
        let expected_top_two_desc: Vec<String> = sorted.into_iter().rev().take(2).collect();
        assert_eq!(desc_titles, expected_top_two_desc);
        harness.stop_coordinator();
    });
}

/// An aggregate is an org-scoped fold. A count that crossed the partition would
/// disclose another tenant's row cardinality with no field ever named.
#[test]
fn aggregates_never_fold_another_organizations_rows() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org_a = uuid(0x41);
        let org_b = uuid(0x42);
        let project = uuid(0x51);
        seed_fixture(&harness, org_a, project, 0x60, "agg-iso-a", &AGGREGATE_SEED).await;
        let sequence =
            seed_fixture(&harness, org_b, project, 0x80, "agg-iso-b", &NEIGHBOUR_SEED).await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let expected = |fixture: &[(i64, i64, &str, &str)]| {
            let count = fixture.len() as u64;
            let sum: i128 = fixture
                .iter()
                .map(|(points, _, _, _)| i128::from(*points))
                .sum();
            let min_title = fixture
                .iter()
                .map(|(_, _, _, title)| (*title).to_owned())
                .min()
                .expect("non-empty fixture");
            (count, sum, min_title)
        };
        let (count_a, sum_a, title_a) = expected(&AGGREGATE_SEED);
        let (count_b, sum_b, title_b) = expected(&NEIGHBOUR_SEED);
        // The fixtures must actually be distinguishable, or this test proves
        // only that both orgs were not folded together.
        assert_ne!(count_a, count_b);
        assert_ne!(sum_a, sum_b);
        assert_ne!(title_a, title_b);
        // Neither org's answer is the answer for both orgs combined.
        let combined_count = count_a + count_b;
        let combined_sum = sum_a + sum_b;

        for (org, label, count, sum, min_title) in [
            (org_a, "org_a", count_a, sum_a, title_a),
            (org_b, "org_b", count_b, sum_b, title_b),
        ] {
            let (context, _cancellation) = harness.context(0xe1);
            let observed_count = harness
                .service
                .execute_projected_query(
                    context,
                    aggregate_request(org, Vec::new(), ProjectedAggregateOp::Count),
                )
                .await
                .expect("count serves");
            assert_eq!(
                whole_set_value(&observed_count),
                AggregateValue::Count(count),
                "{label} must count exactly its own rows"
            );
            assert_ne!(
                whole_set_value(&observed_count),
                AggregateValue::Count(combined_count),
                "{label} must not count both partitions"
            );

            let (context, _cancellation) = harness.context(0xe2);
            let observed_sum = harness
                .service
                .execute_projected_query(
                    context,
                    aggregate_request(
                        org,
                        Vec::new(),
                        ProjectedAggregateOp::Sum {
                            field: "story_points".to_owned(),
                        },
                    ),
                )
                .await
                .expect("sum serves");
            assert_eq!(
                whole_set_value(&observed_sum),
                AggregateValue::Sum(sum),
                "{label} must sum only its own column values"
            );
            assert_ne!(
                whole_set_value(&observed_sum),
                AggregateValue::Sum(combined_sum),
                "{label} must not sum across partitions"
            );

            // An extreme is the sharpest probe: it names one row, so folding
            // the wrong partition changes the answer to a value that exists
            // only over there.
            let (context, _cancellation) = harness.context(0xe3);
            let observed_min = harness
                .service
                .execute_projected_query(
                    context,
                    aggregate_request(
                        org,
                        Vec::new(),
                        ProjectedAggregateOp::Min {
                            field: "title".to_owned(),
                        },
                    ),
                )
                .await
                .expect("min serves");
            assert_eq!(
                whole_set_value(&observed_min),
                AggregateValue::Scalar(Some(
                    CanonicalValue::string(&min_title).expect("bounded title")
                )),
                "{label} must take its extreme from its own partition only"
            );

            // Grouping is the other disclosure surface: the neighbour's key
            // values must never appear among this org's group keys.
            let (context, _cancellation) = harness.context(0xe4);
            let grouped = harness
                .service
                .execute_projected_query(
                    context,
                    grouped_request(org, vec!["title"], vec![ProjectedAggregateOp::Count]),
                )
                .await
                .expect("grouped serves");
            let (_, groups) = grouped_values(&grouped);
            let observed_titles: Vec<CanonicalValue> =
                groups.iter().map(|(keys, _)| keys[0].clone()).collect();
            let foreign = if org == org_a {
                &NEIGHBOUR_SEED[..]
            } else {
                &AGGREGATE_SEED[..]
            };
            for (_, _, _, title) in foreign {
                assert!(
                    !observed_titles
                        .contains(&CanonicalValue::string(*title).expect("bounded title")),
                    "{label} leaked the neighbour's group key {title}"
                );
            }
            assert_eq!(observed_titles.len(), count as usize);
        }
        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

/// Empty matching set: a whole-set fold still answers, with identity values and
/// an absent extreme. Reporting "no groups" here would be indistinguishable
/// from a query that had never run.
#[test]
fn empty_matching_set_answers_with_identity_values_and_an_absent_extreme() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-empty").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        // A project no ticket belongs to: the predicate matches nothing.
        let empty = vec![ProjectedColumnPredicate::Eq {
            field: "project_id".to_owned(),
            value: CanonicalValue::Uuid(uuid(0x5f)),
        }];

        let (context, _cancellation) = harness.context(0xf1);
        let count = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(org, empty.clone(), ProjectedAggregateOp::Count),
            )
            .await
            .expect("count over an empty set still serves");
        assert_eq!(
            whole_set_value(&count),
            AggregateValue::Count(0),
            "an empty matching set counts zero, it does not vanish"
        );

        let (context, _cancellation) = harness.context(0xf2);
        let sum = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    empty.clone(),
                    ProjectedAggregateOp::Sum {
                        field: "story_points".to_owned(),
                    },
                ),
            )
            .await
            .expect("sum over an empty set still serves");
        assert_eq!(whole_set_value(&sum), AggregateValue::Sum(0));

        for op in [
            ProjectedAggregateOp::Min {
                field: "story_points".to_owned(),
            },
            ProjectedAggregateOp::Max {
                field: "story_points".to_owned(),
            },
        ] {
            let (context, _cancellation) = harness.context(0xf3);
            let extreme = harness
                .service
                .execute_projected_query(context, aggregate_request(org, empty.clone(), op))
                .await
                .expect("extreme over an empty set still serves");
            assert_eq!(
                whole_set_value(&extreme),
                AggregateValue::Scalar(None),
                "an empty matching set has no extreme; absence is not NULL"
            );
        }

        // Grouped: no matching rows means no groups, which is the correct
        // grouped answer and is why the whole-set path is used for globals.
        let (context, _cancellation) = harness.context(0xf4);
        let grouped = harness
            .service
            .execute_projected_query(context, {
                let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
                    .with_predicates(empty)
                    .with_limit(Some(50))
                    .with_group_by(Some(ProjectedGroupBySpec {
                        keys: vec!["status".to_owned()],
                        aggregates: vec![ProjectedAggregateOp::Count],
                    }));
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    FreshnessPolicy::Available,
                )
            })
            .await
            .expect("grouped over an empty set still serves");
        let (_, groups) = grouped_values(&grouped);
        assert!(groups.is_empty(), "no matching rows means no groups");
        harness.stop_coordinator();
    });
}

/// A budget the fold exceeds must return a typed rejection, never a truncated
/// or partial answer (ADR-0087 governance).
#[test]
fn exceeded_group_cardinality_budget_is_a_typed_rejection_not_a_partial_answer() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-budget").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        // Six distinct titles against a two-group ceiling.
        let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
            .with_limit(Some(50))
            .with_group_by(Some(ProjectedGroupBySpec {
                keys: vec!["title".to_owned()],
                aggregates: vec![ProjectedAggregateOp::Count],
            }))
            .with_budget(QueryBudget {
                max_scanned_rows: 100_000,
                max_group_cardinality: 2,
            });
        let (context, _cancellation) = harness.context(0xa1);
        let failure = harness
            .service
            .execute_projected_query(
                context,
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    FreshnessPolicy::Available,
                ),
            )
            .await
            .expect_err("an exceeded grouping budget must never serve a partial fold");
        assert_eq!(
            failure.public_error().map(riffdb_errors::PublicError::kind),
            Some(PublicErrorKind::Validation),
            "budget rejection stays a typed public failure: {failure:?}"
        );

        // The scan budget is the same contract on the other axis.
        let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
            .with_limit(Some(50))
            .with_aggregate(Some(ProjectedAggregateOp::Count))
            .with_budget(QueryBudget {
                max_scanned_rows: 1,
                max_group_cardinality: 10_000,
            });
        let (context, _cancellation) = harness.context(0xa2);
        let failure = harness
            .service
            .execute_projected_query(
                context,
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    FreshnessPolicy::Available,
                ),
            )
            .await
            .expect_err("an exceeded scan budget must never serve a partial fold");
        assert_eq!(
            failure.public_error().map(riffdb_errors::PublicError::kind),
            Some(PublicErrorKind::Validation)
        );

        // The same query inside its budget still answers, so the rejections
        // above are about the budget and not about the shape.
        let (context, _cancellation) = harness.context(0xa3);
        let ok = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(org, Vec::new(), ProjectedAggregateOp::Count),
            )
            .await
            .expect("the default budget still serves");
        assert_eq!(
            whole_set_value(&ok),
            AggregateValue::Count(AGGREGATE_SEED.len() as u64)
        );
        harness.stop_coordinator();
    });
}

/// F3 — the declared row limit must bound grouped output volume, not only the
/// authorization decision.
///
/// The engine ignores `limit` on the grouped path, so without the service-side
/// clamp a caller declaring `limit = 1` — a declaration every grant this system
/// can issue admits — could receive up to the whole server grouping budget in
/// group rows of raw key-column values. The clamp makes the authorized row
/// count the grouping ceiling, and an overrun stays a typed rejection rather
/// than a truncated answer.
#[test]
fn the_declared_row_limit_bounds_grouped_output_volume() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-clamp").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        // Six distinct titles, one declared row. The default server grouping
        // budget (10,000) would happily return all six.
        let grouped_with_limit = |limit: u32| {
            let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
                .with_limit(Some(limit as usize))
                .with_group_by(Some(ProjectedGroupBySpec {
                    keys: vec!["title".to_owned()],
                    aggregates: vec![ProjectedAggregateOp::Count],
                }));
            ExecuteProjectedQueryRequest::new(
                SymbolicContractSelector::active(),
                BOARD_PROJECTION_NAME,
                body,
                FreshnessPolicy::Available,
            )
        };

        let (context, _cancellation) = harness.context(0xaa);
        let failure = harness
            .service
            .execute_projected_query(context, grouped_with_limit(1))
            .await
            .expect_err("one declared row must not admit six group rows");
        assert_eq!(
            failure.public_error().map(riffdb_errors::PublicError::kind),
            Some(PublicErrorKind::Validation),
            "the overrun must be typed, not truncated: {failure:?}"
        );

        // Exactly at the boundary the same query is served in full, so the
        // clamp is the declared bound and not an unconditional refusal.
        let (context, _cancellation) = harness.context(0xab);
        let served = harness
            .service
            .execute_projected_query(context, grouped_with_limit(AGGREGATE_SEED.len() as u32))
            .await
            .expect("a limit that covers the group count still serves");
        let (_, groups) = grouped_values(&served);
        assert_eq!(groups.len(), AGGREGATE_SEED.len());

        // One below the boundary is refused: the ceiling is exact.
        let (context, _cancellation) = harness.context(0xac);
        assert!(
            harness
                .service
                .execute_projected_query(
                    context,
                    grouped_with_limit(AGGREGATE_SEED.len() as u32 - 1)
                )
                .await
                .is_err(),
            "the clamp must be exact, not approximate"
        );

        // A whole-set aggregate is unaffected: its result cardinality is fixed
        // by the descriptor count, not by the matching set.
        let (context, _cancellation) = harness.context(0xad);
        let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
            .with_limit(Some(1))
            .with_aggregate(Some(ProjectedAggregateOp::Count));
        let whole_set = harness
            .service
            .execute_projected_query(
                context,
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    FreshnessPolicy::Available,
                ),
            )
            .await
            .expect("a whole-set fold returns one value regardless of the limit");
        assert_eq!(
            whole_set_value(&whole_set),
            AggregateValue::Count(AGGREGATE_SEED.len() as u64)
        );

        // Row reads keep their own behaviour: limit truncates, never rejects.
        let (context, _cancellation) = harness.context(0xae);
        let rows = harness
            .service
            .execute_projected_query(context, {
                let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
                    .with_select(vec!["title".to_owned()])
                    .with_limit(Some(1));
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    FreshnessPolicy::Available,
                )
            })
            .await
            .expect("row reads still truncate rather than reject");
        assert_eq!(row_cells(&rows, &["title"]).len(), 1);
        harness.stop_coordinator();
    });
}

/// Uniform-currency money sums preserve exact coefficients (ADR-0312), and
/// agree with an independent fold over the corresponding real projected rows.
// req: OQ-045, OQ-046
#[test]
fn summing_a_money_column_matches_exact_projected_row_coefficients() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-money").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let (context, _cancellation) = harness.context(0xa8);
        let sum = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Sum {
                        field: "cost".to_owned(),
                    },
                ),
            )
            .await
            .expect("uniform-currency money columns can be summed");
        let (context, _cancellation) = harness.context(0xaa);
        let rows = harness
            .service
            .execute_projected_query(context, row_twin_request(org, Vec::new(), &["cost"]))
            .await
            .expect("money row twin serves");
        let cells = row_cells(&rows, &["cost"]);
        assert_eq!(cells.len(), AGGREGATE_SEED.len());
        let expected: i128 = cells
            .iter()
            .map(|row| match row[0] {
                CanonicalValue::Money(money) => money.amount().coefficient(),
                ref other => panic!("money cell expected, got {other:?}"),
            })
            .sum();
        assert_eq!(
            expected,
            AGGREGATE_SEED
                .iter()
                .map(|(_, cost, _, _)| i128::from(*cost))
                .sum::<i128>()
        );
        assert_eq!(whole_set_value(&sum), AggregateValue::Sum(expected));

        // Min and max over the same money column retain typed comparison.
        let (context, _cancellation) = harness.context(0xa9);
        let min = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Min {
                        field: "cost".to_owned(),
                    },
                ),
            )
            .await
            .expect("money columns still compare");
        assert!(matches!(
            whole_set_value(&min),
            AggregateValue::Scalar(Some(CanonicalValue::Money(_)))
        ));
        harness.stop_coordinator();
    });
}

/// Freshness is orthogonal to result shape: a causal aggregate parks, wakes on
/// real apply, and reports the same frontier and chaining token a row read at
/// that frontier reports.
#[test]
fn causal_aggregates_carry_the_same_frontier_and_token_as_rows() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-causal").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));
        let token =
            CommitToken::new_scoped(support::database_id(), BOARD_HISTORY_INCARNATION, sequence);

        let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
            .with_limit(Some(50))
            .with_aggregate(Some(ProjectedAggregateOp::Count));
        let (context, _cancellation) = harness.context(0xb8);
        let aggregate = harness
            .service
            .execute_projected_query(
                context,
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    causal(token.clone(), Duration::from_secs(10)),
                ),
            )
            .await
            .expect("a causal aggregate serves at the token");

        let (context, _cancellation) = harness.context(0xb9);
        let rows = harness
            .service
            .execute_projected_query(context, {
                let body = ProjectedQueryBody::new(CanonicalValue::Uuid(org))
                    .with_select(vec!["story_points".to_owned()])
                    .with_limit(Some(50));
                ExecuteProjectedQueryRequest::new(
                    SymbolicContractSelector::active(),
                    BOARD_PROJECTION_NAME,
                    body,
                    causal(token, Duration::from_secs(10)),
                )
            })
            .await
            .expect("a causal row read serves at the token");

        let ExecuteProjectedQueryResult::Ready {
            frontier: aggregate_frontier,
            head: aggregate_head,
            commit_token: aggregate_token,
            ..
        } = &aggregate
        else {
            panic!("expected Ready, got {aggregate:?}");
        };
        let ExecuteProjectedQueryResult::Ready {
            frontier: row_frontier,
            head: row_head,
            commit_token: row_token,
            ..
        } = &rows
        else {
            panic!("expected Ready, got {rows:?}");
        };
        assert_eq!(
            aggregate_frontier.as_bytes(),
            row_frontier.as_bytes(),
            "both shapes report the same served frontier"
        );
        assert_eq!(aggregate_head.as_bytes(), row_head.as_bytes());
        assert_eq!(
            aggregate_token.as_ref().map(CommitToken::as_bytes),
            row_token.as_ref().map(CommitToken::as_bytes),
            "the chaining token must not depend on the result shape"
        );
        assert!(
            aggregate_token.is_some(),
            "a sequenced frontier yields a chaining token"
        );
        assert_eq!(
            whole_set_value(&aggregate),
            AggregateValue::Count(AGGREGATE_SEED.len() as u64)
        );
        harness.board_columnar().assert_no_apply_error();
        harness.stop_coordinator();
    });
}

// req: OQ-045, OQ-046
#[test]
fn summing_a_string_column_is_a_typed_actionable_rejection() {
    run_async_threads(4, async move {
        let mut harness = ServiceHarness::columnar_board();
        let org = uuid(0x41);
        let project = uuid(0x51);
        let sequence = seed_aggregate_board(&harness, org, project, 0x60, "agg-money").await;
        harness
            .board_columnar()
            .wait_until_applied(sequence, Duration::from_secs(10));

        let (context, _cancellation) = harness.context(0xa8);
        let failure = harness
            .service
            .execute_projected_query(
                context,
                aggregate_request(
                    org,
                    Vec::new(),
                    ProjectedAggregateOp::Sum {
                        field: "title".to_owned(),
                    },
                ),
            )
            .await
            .expect_err("non-numeric string columns cannot be summed by the engine");
        let error = failure
            .public_error()
            .expect("the rejection must be public and typed");
        assert_eq!(error.kind(), PublicErrorKind::Validation);
        let riffdb_errors::PublicErrorDetails::Validation(issues) = error.details() else {
            panic!("a validation failure carries its issues, got {error:?}");
        };
        assert!(
            issues
                .as_slice()
                .iter()
                .any(|issue| issue.code() == riffdb_errors::ValidationCode::TypeMismatch),
            "the caller must be told the column type is wrong, not that a value is: {issues:?}"
        );

        harness.stop_coordinator();
    });
}

/// A named query over the board columnar projection that returns one ticket
/// per page, so two tickets need a continuation.
const BOARD_PAGED_QUERY: &str = r#"
query BoardPaged(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
    $limit: Limit<10> = 1
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
        order by ticket_id asc
        take $limit

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

/// An admission-head continuation over a projected source reuses the floor
/// frozen in its cursor (docs/concepts/CONSISTENCY.md: "Continuations reuse
/// that state without capturing a moving head"). A commit between pages must
/// not turn the repeated consistency option into `CursorInvalid`.
#[test]
fn admission_head_projected_continuation_survives_an_intervening_commit() {
    run_async_threads(4, async move {
        let org = uuid(0x44);
        let project = uuid(0x56);
        let (mut harness, module_hash) =
            ServiceHarness::columnar_board_named_query("BoardPaged", BOARD_PAGED_QUERY);
        let mut last = None;
        for (index, (ticket, title)) in [(0x88_u8, "first"), (0x89, "second")]
            .into_iter()
            .enumerate()
        {
            let request = harness.create_ticket_request(
                &format!("board-paged-{index}"),
                org,
                uuid(ticket),
                project,
                uuid(0x52),
                uuid(0x53),
                "Open",
                title,
            );
            let seed = 0x74 + u8::try_from(index).expect("two tickets");
            last = Some(journaled(&harness, seed, request).await);
        }
        let last = last.expect("two tickets");
        harness
            .board_columnar()
            .wait_until_applied(last, Duration::from_secs(10));
        // The harness authoritative head is test-owned; the first page
        // captures the head at the last ticket.
        harness.set_application_head(Some(last));
        let named = || {
            NamedSymbolicQueryRequest::new(
                SymbolicContractSelector::active(),
                "BoardPaged".to_owned(),
                Some(module_hash),
                SymbolicQueryParameters::new(BTreeMap::from([
                    ("organization_id".to_owned(), SubmittedValue::Uuid(org)),
                    ("project_id".to_owned(), SubmittedValue::Uuid(project)),
                ]))
                .expect("board parameters"),
            )
            .expect("named board request")
            .with_admission_head_consistency()
        };

        let (context, _cancellation) = harness.context(0x76);
        let first = harness
            .service
            .execute_named_symbolic_query(context, named())
            .await
            .expect("the admission-head first page is served");
        let cursor = first
            .next_cursor()
            .expect("two tickets with take 1 continue on a second page");

        // Any commit advances the authoritative head between the pages.
        let note = harness.create_note_request("board-paged-note", org, uuid(0xc5), "between");
        let between = journaled(&harness, 0x77, note).await;
        harness
            .board_columnar()
            .wait_until_applied(between, Duration::from_secs(10));
        harness.set_application_head(Some(between));

        let (context, _cancellation) = harness.context(0x78);
        let second = harness
            .service
            .execute_named_symbolic_query(context, named().with_cursor(cursor))
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "the continuation reuses its frozen floor, got {:?}",
                    failure
                        .public_error()
                        .and_then(|error| error.application_code_hint())
                )
            });
        let Some(SymbolicResultField::Many(tickets)) = second.fields().get("tickets") else {
            panic!("board query returns many tickets");
        };
        assert_eq!(tickets.len(), 1, "the second page serves the second ticket");
        assert!(
            second.next_cursor().is_none(),
            "two tickets end on page two"
        );
        harness.stop_coordinator();
    });
}

/// Board queries whose declared `Limit<2>` page bound is smaller than the
/// matching set. One orders by the projected `title` column, the other by the
/// unprojected `ticket_id` key, so both the engine-ordered and the
/// executor-ordered projected-table paths page.
const BOARD_TITLE_PAGES_QUERY: &str = r#"
query BoardTitlePages(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
    $limit: Limit<2> = 1
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
        order by title asc
        take $limit

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

const BOARD_KEY_PAGES_QUERY: &str = r#"
query BoardKeyPages(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
    $limit: Limit<2> = 1
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
        order by ticket_id asc
        take $limit

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

/// `Limit<MAX>` bounds one page (ADR-0339 decision 1: "Each individual page
/// remains bounded"; docs/riffql/LANGUAGE.md: the submitted limit "controls
/// only that invocation's cardinality"). A projected-table query whose
/// matching set is larger than `MAX` keeps issuing a continuation until every
/// row is returned; it never stops silently after `MAX` rows in total.
// req: QRY-002, OQ-070
#[test]
fn projected_table_pages_continue_past_the_declared_page_maximum() {
    for (query_name, query_source) in [
        ("BoardTitlePages", BOARD_TITLE_PAGES_QUERY),
        ("BoardKeyPages", BOARD_KEY_PAGES_QUERY),
    ] {
        run_async_threads(4, async move {
            let org = uuid(0x45);
            let project = uuid(0x57);
            let (mut harness, module_hash) =
                ServiceHarness::columnar_board_named_query(query_name, query_source);
            let mut last = None;
            let tickets = [(0x90_u8, "alpha"), (0x91, "bravo"), (0x92, "charlie")];
            for (index, (ticket, title)) in tickets.into_iter().enumerate() {
                let request = harness.create_ticket_request(
                    &format!("{query_name}-{index}"),
                    org,
                    uuid(ticket),
                    project,
                    uuid(0x52),
                    uuid(0x53),
                    "Open",
                    title,
                );
                let seed = 0x60 + u8::try_from(index).expect("three tickets");
                last = Some(journaled(&harness, seed, request).await);
            }
            let last = last.expect("three tickets");
            harness
                .board_columnar()
                .wait_until_applied(last, Duration::from_secs(10));
            let named = || {
                NamedSymbolicQueryRequest::new(
                    SymbolicContractSelector::active(),
                    query_name.to_owned(),
                    Some(module_hash),
                    SymbolicQueryParameters::new(BTreeMap::from([
                        ("organization_id".to_owned(), SubmittedValue::Uuid(org)),
                        ("project_id".to_owned(), SubmittedValue::Uuid(project)),
                    ]))
                    .expect("board parameters"),
                )
                .expect("named board request")
            };

            let mut cursor = None;
            let mut titles = Vec::new();
            let mut pages = 0_u8;
            loop {
                pages += 1;
                assert!(
                    pages <= 4,
                    "{query_name}: three rows end within three pages"
                );
                let request = match cursor.take() {
                    Some(cursor) => named().with_cursor(cursor),
                    None => named(),
                };
                let (context, _cancellation) = harness.context(0x70 + pages);
                let page = harness
                    .service
                    .execute_named_symbolic_query(context, request)
                    .await
                    .unwrap_or_else(|failure| {
                        panic!(
                            "{query_name}: page {pages} is served, got {:?}",
                            failure
                                .public_error()
                                .and_then(|error| error.application_code_hint())
                        )
                    });
                let Some(SymbolicResultField::Many(rows)) = page.fields().get("tickets") else {
                    panic!("{query_name}: board query returns many tickets");
                };
                assert!(rows.len() <= 1, "{query_name}: one ticket per page");
                titles.extend(rows.iter().map(|row| row.fields()["title"].clone()));
                match page.next_cursor() {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            let expected = tickets
                .iter()
                .map(|(_, title)| CanonicalValue::string(*title).expect("title"))
                .collect::<Vec<_>>();
            assert_eq!(
                titles, expected,
                "{query_name}: every matching ticket is returned exactly once and in \
                 order, although the matching set exceeds the declared page maximum"
            );
            harness.stop_coordinator();
        });
    }
}

/// A nearest query over the vector board whose K is a page bound below its
/// declared maximum, so its first page can continue on a cursor.
const SIMILAR_DOCUMENTS_QUERY: &str = r#"
query SimilarDocuments(
    $organization_id: Document.organization_id,
    $query_vec: Document.embedding,
    $k: Limit<4> = 2
) {
    source projected Document.embedding
    freshness available

    many results from Document
        where organization_id == $organization_id
        nearest(embedding, $query_vec, $k)

    return Found { results: results { document_id title } }
    outcomes Found
}
"#;

/// A vector provider whose approximate-graph cache a test warms. Cold, it
/// serves the exact ranking; warm, it serves the documented approximate
/// ranking with recall below one (ADR-0229 decision 3).
struct CacheControlledVectorProvider {
    expected_limits: (Option<u64>, Option<u64>),
    epoch: std::sync::OnceLock<CommitSequence>,
    warm: std::sync::atomic::AtomicBool,
    /// The `Document` primary-key fields and its `title` field.
    fields: std::sync::OnceLock<(Vec<riffdb_types::FieldId>, riffdb_types::FieldId)>,
    organization: [u8; 16],
    /// Each request's K and whether it required the exact search path.
    requests: std::sync::Mutex<Vec<(u32, bool)>>,
    /// Partition scan count reported by the vector provider.
    scanned_rows: u64,
}

/// Exact distance order of the five documents.
const EXACT_RANKING: [u8; 5] = [1, 2, 3, 4, 5];
/// A warm graph's approximate order: it misses document 4 and swaps 2 and 3.
const APPROXIMATE_RANKING: [u8; 4] = [1, 3, 2, 5];

fn similar_document_id(ordinal: u8) -> [u8; 16] {
    uuid(0xa0 | ordinal)
}

impl riffdb_service::VectorProjectionPort for CacheControlledVectorProvider {
    fn execute(
        &self,
        request: riffdb_service::VectorProjectionRequest,
    ) -> Result<riffdb_service::VectorProjectionResult, riffdb_service::VectorProjectionPortError>
    {
        assert_eq!(
            (request.max_lag_commits(), request.max_lag_ms()),
            self.expected_limits
        );
        self.requests
            .lock()
            .expect("vector request log")
            .push((request.k(), request.exact_search()));
        // Like the server providers, an exact-search request never consults
        // the graph cache.
        let approximate =
            self.warm.load(std::sync::atomic::Ordering::Acquire) && !request.exact_search();
        let (ranking, search_kind) = if approximate {
            (
                &APPROXIMATE_RANKING[..],
                riffdb_columnar::NearestSearchKind::Approximate,
            )
        } else {
            (
                &EXACT_RANKING[..],
                riffdb_columnar::NearestSearchKind::Exact,
            )
        };
        let rows = ranking
            .iter()
            .take(usize::try_from(request.k()).expect("small k"))
            .map(|ordinal| riffdb_columnar::NearestResultRow {
                primary_key: vec![
                    CanonicalValue::Uuid(self.organization),
                    CanonicalValue::Uuid(similar_document_id(*ordinal)),
                ],
                cells: vec![CanonicalValue::string(format!("doc-{ordinal}")).expect("title")],
                distance: f32::from(*ordinal),
            })
            .collect();
        let frontier = ProjectionFrontier::new_scoped(
            support::database_id(),
            BOARD_HISTORY_INCARNATION,
            FrontierPosition::AppliedThrough(
                *self
                    .epoch
                    .get_or_init(|| CommitSequence::new(7).expect("epoch")),
            ),
        );
        let (primary_key_fields, title) = self.fields.get().expect("document fields");
        Ok(riffdb_service::VectorProjectionResult::new(
            riffdb_columnar::NearestQueryResult {
                primary_key_fields: primary_key_fields.clone(),
                projected_fields: vec![*title],
                rows,
                scanned_rows: self.scanned_rows,
                search_kind,
                ann_stats: None,
            },
            frontier.clone(),
            frontier,
        ))
    }
}

/// Warming the approximate-graph cache between the pages of one cursor must
/// not change the paged candidate set: ADR-0229 decision 7 runs every page of
/// continuation-based vector execution on the exact path. The pages of one
/// cursor return the exact ranking once each, never skipping or repeating a
/// row.
// req: QRY-002, VEC-009
#[test]
fn vector_pages_keep_one_ranking_when_the_graph_cache_warms_between_pages() {
    run_async_threads(4, async move {
        let organization = uuid(0x46);
        let provider = Arc::new(CacheControlledVectorProvider {
            expected_limits: (None, None),
            epoch: std::sync::OnceLock::new(),
            warm: std::sync::atomic::AtomicBool::new(false),
            fields: std::sync::OnceLock::new(),
            organization,
            requests: std::sync::Mutex::new(Vec::new()),
            scanned_rows: 5,
        });
        let (mut harness, module_hash) = ServiceHarness::vector_board_named_query(
            "SimilarDocuments",
            SIMILAR_DOCUMENTS_QUERY,
            Arc::clone(&provider) as Arc<dyn riffdb_service::VectorProjectionPort>,
        );
        provider
            .fields
            .set(harness.vector_board_document_fields())
            .expect("fields are set once");
        let named_with_k = |k: Option<u64>| {
            let mut parameters = BTreeMap::from([
                (
                    "organization_id".to_owned(),
                    SubmittedValue::Uuid(organization),
                ),
                (
                    "query_vec".to_owned(),
                    SubmittedValue::Vector(
                        riffdb_types::CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0])
                            .expect("query vector"),
                    ),
                ),
            ]);
            if let Some(k) = k {
                parameters.insert("k".to_owned(), SubmittedValue::U64(k));
            }
            NamedSymbolicQueryRequest::new(
                SymbolicContractSelector::active(),
                "SimilarDocuments".to_owned(),
                Some(module_hash),
                SymbolicQueryParameters::new(parameters).expect("vector parameters"),
            )
            .expect("named vector request")
        };
        let named = || named_with_k(None);
        let titles = |result: &ExecuteSymbolicQueryResult| {
            let Some(SymbolicResultField::Many(rows)) = result.fields().get("results") else {
                panic!("nearest query returns many results");
            };
            rows.iter()
                .map(|row| match &row.fields()["title"] {
                    CanonicalValue::String(title) => title.as_str().to_owned(),
                    other => panic!("title is a string, not {other:?}"),
                })
                .collect::<Vec<_>>()
        };

        let (context, _cancellation) = harness.context(0x7a);
        let first = harness
            .service
            .execute_named_symbolic_query(context, named().with_minimum_application_head(3))
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "the cold first page is served: {:?}",
                    failure.public_error()
                )
            });
        let cursor = first
            .next_cursor()
            .expect("two of four nearest rows continue on a second page");
        let (context, _cancellation) = harness.context(0x79);
        let failure = harness
            .service
            .execute_named_symbolic_query(
                context,
                named()
                    .with_cursor(cursor)
                    .with_admission_head_consistency(),
            )
            .await
            .expect_err("a cursor cannot acquire an admission fence after page one");
        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(riffdb_errors::ApplicationErrorCode::CursorInvalid)
        );
        let mut collected = titles(&first);

        // The background builder installs the graph between the pages.
        provider
            .warm
            .store(true, std::sync::atomic::Ordering::Release);
        let (context, _cancellation) = harness.context(0x7b);
        let second = harness
            .service
            .execute_named_symbolic_query(
                context,
                named()
                    .with_cursor(cursor)
                    .with_minimum_application_head(first.application_head()),
            )
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "the warm continuation is served: {:?}",
                    failure.public_error()
                )
            });
        collected.extend(titles(&second));
        assert!(second.next_cursor().is_none(), "K = 4 ends on page two");

        let expected = EXACT_RANKING[..4]
            .iter()
            .map(|ordinal| format!("doc-{ordinal}"))
            .collect::<Vec<_>>();
        assert_eq!(
            collected, expected,
            "the pages of one cursor return the exact ranking once each"
        );
        assert_eq!(
            provider
                .requests
                .lock()
                .expect("vector request log")
                .clone(),
            vec![(3, true), (4, true)],
            "both pages of the pageable query require the exact path"
        );

        // A first page whose K is the declared maximum can never continue, so
        // a warm graph may still serve it approximately.
        let (context, _cancellation) = harness.context(0x7c);
        let whole = harness
            .service
            .execute_named_symbolic_query(context, named_with_k(Some(4)))
            .await
            .unwrap_or_else(|failure| {
                panic!("the unpaged query is served: {:?}", failure.public_error())
            });
        assert!(whole.next_cursor().is_none());
        assert_eq!(
            titles(&whole),
            APPROXIMATE_RANKING
                .iter()
                .map(|ordinal| format!("doc-{ordinal}"))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            provider.requests.lock().expect("vector request log").last(),
            Some(&(4, false)),
            "an unpaged query keeps the approximate tier"
        );
        harness.stop_coordinator();
    });
}

const BOARD_TITLE_FROM_PAGES_QUERY: &str = r#"
query BoardTitleFromPages(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
    $from: Ticket.title,
    $limit: Limit<2> = 1
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
          && title >= $from
        order by title asc
        take $limit

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

/// Distinct 16-byte ticket identity for a seeded index.
fn seeded_ticket(index: u16) -> [u8; 16] {
    let [high, low] = index.to_be_bytes();
    let mut ticket = [0x7e_u8; 16];
    ticket[0] = high;
    ticket[1] = low;
    ticket
}

/// Long title of a seeded ticket; titles sort in seeded order.
fn seeded_title(index: u16) -> String {
    format!("{index:05}-{}", "t".repeat(114))
}

/// A board of `tickets` tickets in one project, checkpointed so its rows sit
/// in immutable segments, as aged production rows do.
/// Seeds `tickets` open tickets into one project of a fresh board and waits
/// until the board applied them; `checkpoint` then moves them from the
/// in-memory delta into segments.
async fn seeded_board(
    query_name: &str,
    query_source: &str,
    tickets: u16,
    checkpoint: bool,
) -> (ServiceHarness, QueryModuleHash, [u8; 16], [u8; 16]) {
    let org = uuid(0x46);
    let project = uuid(0x58);
    let (harness, module_hash) =
        ServiceHarness::columnar_board_named_query(query_name, query_source);
    let last = seed_board_tickets(&harness, org, project, 0..tickets).await;
    harness
        .board_columnar()
        .wait_until_applied(last, Duration::from_secs(120));
    if checkpoint {
        harness.board_columnar().checkpoint();
    }
    (harness, module_hash, org, project)
}

/// Creates one open ticket per index in `project`, each under its own request
/// number, and returns the last commit.
async fn seed_board_tickets(
    harness: &ServiceHarness,
    org: [u8; 16],
    project: [u8; 16],
    indexes: std::ops::Range<u16>,
) -> CommitSequence {
    seed_titled_board_tickets(harness, org, project, indexes, seeded_title).await
}

/// [`seed_board_tickets`] with each ticket's title given by `title`.
async fn seed_titled_board_tickets(
    harness: &ServiceHarness,
    org: [u8; 16],
    project: [u8; 16],
    indexes: std::ops::Range<u16>,
    title: fn(u16) -> String,
) -> CommitSequence {
    // A few commands in flight at once, within the harness workload capacity,
    // so group commit batches a large seed's durability waits.
    const IN_FLIGHT: u16 = 8;
    let mut last = None;
    let mut start = indexes.start;
    while start < indexes.end {
        let end = start.saturating_add(IN_FLIGHT).min(indexes.end);
        let mut batch = tokio::task::JoinSet::new();
        for index in start..end {
            let request = harness.create_ticket_request(
                &format!("seeded-{index}"),
                org,
                seeded_ticket(index),
                project,
                uuid(0x52),
                uuid(0x53),
                "Open",
                &title(index),
            );
            let (context, cancellation) = harness.numbered_context(index);
            let service = harness.service.clone();
            batch.spawn(async move {
                let _cancellation = cancellation;
                let result = service
                    .execute_command(context, request)
                    .await
                    .unwrap_or_else(|failure| {
                        panic!(
                            "seeded ticket {index} commits: {:?}",
                            failure.public_error()
                        )
                    });
                let ExecuteCommandResult::Journaled(journaled) = result else {
                    panic!("board commands are journaled mutations");
                };
                journaled.commit_sequence()
            });
        }
        while let Some(committed) = batch.join_next().await {
            let committed = committed.expect("seeding task completes");
            last = Some(last.map_or(committed, |prior: CommitSequence| prior.max(committed)));
        }
        start = end;
    }
    last.expect("seeded tickets")
}

fn board_page_request(
    query_name: &str,
    module_hash: QueryModuleHash,
    org: [u8; 16],
    project: [u8; 16],
    extra: &[(&str, SubmittedValue)],
) -> NamedSymbolicQueryRequest {
    let mut parameters = BTreeMap::from([
        ("organization_id".to_owned(), SubmittedValue::Uuid(org)),
        ("project_id".to_owned(), SubmittedValue::Uuid(project)),
    ]);
    for (name, value) in extra {
        parameters.insert((*name).to_owned(), value.clone());
    }
    NamedSymbolicQueryRequest::new(
        SymbolicContractSelector::active(),
        query_name.to_owned(),
        Some(module_hash),
        SymbolicQueryParameters::new(parameters).expect("board parameters"),
    )
    .expect("named board request")
}

fn ticket_titles(result: &ExecuteSymbolicQueryResult) -> Vec<CanonicalValue> {
    let Some(SymbolicResultField::Many(rows)) = result.fields().get("tickets") else {
        panic!("board query returns many tickets");
    };
    rows.iter()
        .map(|row| row.fields()["title"].clone())
        .collect()
}

/// A cursor over a runtime `Limit` keeps its position, not the matching rows:
/// one principal holding many open page streams over a large exact query
/// never pushes an earlier stream out of the cursor budget, whether the rows
/// sit in segments or still in the in-memory delta, which every stream of one
/// frontier shares. Each stream's `$from` lies below every title, so it
/// matches every ticket and only makes the streams distinct cursors.
// req: QRY-002, OQ-070
#[test]
fn many_open_projected_page_streams_keep_their_cursors() {
    for checkpoint in [true, false] {
        run_async_threads(4, many_open_page_streams(checkpoint));
    }
}

async fn many_open_page_streams(checkpoint: bool) {
    {
        const TICKETS: u16 = 1_000;
        const STREAMS: u8 = 48;
        let (mut harness, module_hash, org, project) = seeded_board(
            "BoardTitleFromPages",
            BOARD_TITLE_FROM_PAGES_QUERY,
            TICKETS,
            checkpoint,
        )
        .await;
        let request = |stream: u8| {
            let from = CanonicalString::new(format!("!{stream:02}")).expect("bounded from");
            board_page_request(
                "BoardTitleFromPages",
                module_hash,
                org,
                project,
                &[("from", SubmittedValue::String(from))],
            )
        };
        let mut cursors = Vec::new();
        for stream in 0..STREAMS {
            let (context, _cancellation) = harness.context(0x80 + stream);
            let first = harness
                .service
                .execute_named_symbolic_query(context, request(stream))
                .await
                .unwrap_or_else(|failure| {
                    panic!(
                        "first page {stream} is served: {:?}",
                        failure.public_error()
                    )
                });
            assert_eq!(ticket_titles(&first).len(), 1);
            cursors.push(first.next_cursor().expect("a thousand tickets continue"));
        }
        let (context, _cancellation) = harness.context(0xf0);
        let second = harness
            .service
            .execute_named_symbolic_query(context, request(0).with_cursor(cursors.remove(0)))
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "checkpoint {checkpoint}: the oldest stream's cursor is still live: {:?}",
                    failure
                        .public_error()
                        .and_then(|error| error.application_code_hint())
                )
            });
        assert_eq!(
            ticket_titles(&second),
            vec![CanonicalValue::string(seeded_title(1)).expect("title")]
        );
        harness.stop_coordinator();
    }
}

/// A small match pages normally in an organization whose unflushed delta is
/// larger than one principal's cursor budget: the cursor shares the delta
/// with the published snapshot and is never charged it against its principal.
// req: QRY-002, OQ-070
#[test]
fn a_small_match_pages_over_a_delta_larger_than_the_principal_budget() {
    run_async_threads(4, async move {
        // About 540 estimated bytes a ticket: well past 16 MiB of delta.
        const TICKETS: u16 = 34_000;
        let (mut harness, module_hash, org, _) = seeded_board(
            "BoardTitleFromPages",
            BOARD_TITLE_FROM_PAGES_QUERY,
            TICKETS,
            false,
        )
        .await;
        let small = uuid(0x5b);
        let last = seed_board_tickets(&harness, org, small, TICKETS..TICKETS + 3).await;
        harness
            .board_columnar()
            .wait_until_applied(last, Duration::from_secs(30));
        let request = || {
            board_page_request(
                "BoardTitleFromPages",
                module_hash,
                org,
                small,
                &[
                    (
                        "from",
                        SubmittedValue::String(CanonicalString::new("!").expect("from")),
                    ),
                    ("limit", SubmittedValue::U64(2)),
                ],
            )
        };
        let (context, _cancellation) = harness.context(0xe0);
        let first = harness
            .service
            .execute_named_symbolic_query(context, request())
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "a three-row match is served over a large delta: {:?}",
                    failure.public_error()
                )
            });
        let (context, _cancellation) = harness.context(0xe1);
        let second = harness
            .service
            .execute_named_symbolic_query(
                context,
                request().with_cursor(first.next_cursor().expect("three rows continue")),
            )
            .await
            .expect("the continuation is served");
        assert!(second.next_cursor().is_none());
        let titles = |indexes: std::ops::Range<u16>| {
            indexes
                .map(|index| CanonicalValue::string(seeded_title(index)).expect("title"))
                .collect::<Vec<_>>()
        };
        assert_eq!(ticket_titles(&first), titles(TICKETS..TICKETS + 2));
        assert_eq!(ticket_titles(&second), titles(TICKETS + 2..TICKETS + 3));
        harness.stop_coordinator();
    });
}

/// `title > $after` is pushed as an inclusive bound the executor re-checks, so
/// the provider does not answer it exactly and the executor orders and pages.
const BOARD_TITLE_AFTER_PAGES_QUERY: &str = r#"
query BoardTitleAfterPages(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
    $after: Ticket.title,
    $limit: Limit<2> = 1
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
          && title > $after
        order by title asc
        take $limit

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

const BOARD_FIRST_TWO_TITLES_QUERY: &str = r#"
query BoardFirstTwoTitles(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
        order by title asc
        take 2

    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;

const BOARD_STATUS_SUMMARY_QUERY: &str = r#"
query BoardStatusSummary(
    $organization_id: Ticket.organization_id,
    $project_id: Ticket.project_id,
    $limit: Limit<4> = 4
) {
    source projected board
    freshness available

    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
        order by title asc
        take $limit

    aggregate by_status from tickets {
        group by status
        count() as ticket_count
        order by status asc
        take 3
    }

    return Found {
        tickets: tickets { ticket_id title }
        by_status: by_status { status ticket_count }
    }
    outcomes Found
}
"#;

/// Creates one board ticket in `project` and returns its commit.
#[allow(clippy::too_many_arguments)]
async fn create_board_ticket(
    harness: &ServiceHarness,
    request_number: u16,
    org: [u8; 16],
    project: [u8; 16],
    ticket: [u8; 16],
    status: &str,
    title: &str,
) -> CommitSequence {
    let request = harness.create_ticket_request(
        &format!("board-ticket-{request_number}"),
        org,
        ticket,
        project,
        uuid(0x52),
        uuid(0x53),
        status,
        title,
    );
    let (context, _cancellation) = harness.numbered_context(request_number);
    let result = harness
        .service
        .execute_command(context, request)
        .await
        .unwrap_or_else(|failure| panic!("ticket {title} commits: {:?}", failure.public_error()));
    let ExecuteCommandResult::Journaled(journaled) = result else {
        panic!("board commands are journaled mutations");
    };
    journaled.commit_sequence()
}

fn string_values(values: &[&str]) -> Vec<CanonicalValue> {
    values
        .iter()
        .map(|value| CanonicalValue::string(*value).expect("bounded string"))
        .collect()
}

/// Pages of the declared maximum size return the first page's snapshot
/// exactly once, in order, whether the provider resumes after the cursor's
/// position (exact predicates and order) or the executor orders and pages
/// (an inexact predicate). Tickets created between pages, and a checkpoint
/// that replaces the segments the first page read, change no later page; a
/// new first page sees them.
// req: QRY-002, OQ-070
#[test]
fn projected_pages_at_the_page_maximum_keep_their_first_snapshot() {
    type ExtraParameters = Vec<(&'static str, SubmittedValue)>;
    let queries: [(&str, &str, ExtraParameters); 2] = [
        ("BoardTitlePages", BOARD_TITLE_PAGES_QUERY, Vec::new()),
        (
            "BoardTitleAfterPages",
            BOARD_TITLE_AFTER_PAGES_QUERY,
            vec![(
                "after",
                SubmittedValue::String(CanonicalString::new("!").expect("bounded after")),
            )],
        ),
    ];
    for (query_name, query_source, extra) in queries {
        run_async_threads(4, async move {
            let org = uuid(0x47);
            let project = uuid(0x59);
            let (mut harness, module_hash) =
                ServiceHarness::columnar_board_named_query(query_name, query_source);
            let mut last = None;
            for (index, title) in ["bravo", "delta", "foxtrot", "hotel", "kilo"]
                .into_iter()
                .enumerate()
            {
                let index = u16::try_from(index).expect("five tickets");
                last = Some(
                    create_board_ticket(
                        &harness,
                        index,
                        org,
                        project,
                        seeded_ticket(index),
                        "Open",
                        title,
                    )
                    .await,
                );
            }
            harness
                .board_columnar()
                .wait_until_applied(last.expect("tickets"), Duration::from_secs(10));
            let mut parameters = extra.clone();
            parameters.push(("limit", SubmittedValue::U64(2)));
            let request = || board_page_request(query_name, module_hash, org, project, &parameters);

            let (context, _cancellation) = harness.context(0x90);
            let first = harness
                .service
                .execute_named_symbolic_query(context, request())
                .await
                .unwrap_or_else(|failure| {
                    panic!("{query_name}: first page: {:?}", failure.public_error())
                });
            let mut pages = vec![ticket_titles(&first)];
            let mut cursor = first.next_cursor();

            // One ticket sorts before the cursor's position, one after it.
            let mut later = None;
            for (index, title) in [(10_u16, "alpha"), (11, "echo")] {
                later = Some(
                    create_board_ticket(
                        &harness,
                        index,
                        org,
                        project,
                        seeded_ticket(index),
                        "Open",
                        title,
                    )
                    .await,
                );
            }
            harness
                .board_columnar()
                .wait_until_applied(later.expect("later tickets"), Duration::from_secs(10));
            harness.board_columnar().checkpoint();

            let mut seed = 0x91;
            while let Some(next) = cursor.take() {
                let (context, _cancellation) = harness.context(seed);
                seed += 1;
                let page = harness
                    .service
                    .execute_named_symbolic_query(context, request().with_cursor(next))
                    .await
                    .unwrap_or_else(|failure| {
                        panic!(
                            "{query_name}: continuation: {:?}",
                            failure
                                .public_error()
                                .and_then(|error| error.application_code_hint())
                        )
                    });
                pages.push(ticket_titles(&page));
                cursor = page.next_cursor();
                assert!(
                    pages.len() <= 3,
                    "{query_name}: five rows end on page three"
                );
            }
            assert_eq!(
                pages,
                vec![
                    string_values(&["bravo", "delta"]),
                    string_values(&["foxtrot", "hotel"]),
                    string_values(&["kilo"]),
                ],
                "{query_name}: pages of the maximum size return the first snapshot once"
            );

            let (context, _cancellation) = harness.context(0x9f);
            let fresh = harness
                .service
                .execute_named_symbolic_query(context, request())
                .await
                .expect("a new first page is served");
            assert_eq!(ticket_titles(&fresh), string_values(&["alpha", "bravo"]));
            harness.stop_coordinator();
        });
    }
}

/// A literal `take` is the whole result, and an aggregate over a runtime
/// `Limit` binding folds exactly the taken rows: neither issues a cursor, and
/// no probe row reaches the aggregate.
// req: QRY-002
#[test]
fn literal_take_and_aggregated_limit_are_single_results() {
    for (query_name, query_source) in [
        ("BoardFirstTwoTitles", BOARD_FIRST_TWO_TITLES_QUERY),
        ("BoardStatusSummary", BOARD_STATUS_SUMMARY_QUERY),
    ] {
        run_async_threads(4, async move {
            let org = uuid(0x48);
            let project = uuid(0x5a);
            let (mut harness, module_hash) =
                ServiceHarness::columnar_board_named_query(query_name, query_source);
            let mut last = None;
            for (index, (title, status)) in [
                ("alpha", "Open"),
                ("bravo", "Closed"),
                ("charlie", "Open"),
                ("delta", "InProgress"),
                ("echo", "Open"),
            ]
            .into_iter()
            .enumerate()
            {
                let index = u16::try_from(index).expect("five tickets");
                last = Some(
                    create_board_ticket(
                        &harness,
                        index,
                        org,
                        project,
                        seeded_ticket(index),
                        status,
                        title,
                    )
                    .await,
                );
            }
            harness
                .board_columnar()
                .wait_until_applied(last.expect("tickets"), Duration::from_secs(10));
            let parameters = if query_name == "BoardStatusSummary" {
                vec![("limit", SubmittedValue::U64(3))]
            } else {
                Vec::new()
            };
            let (context, _cancellation) = harness.context(0xa0);
            let result = harness
                .service
                .execute_named_symbolic_query(
                    context,
                    board_page_request(query_name, module_hash, org, project, &parameters),
                )
                .await
                .unwrap_or_else(|failure| {
                    panic!("{query_name} is served: {:?}", failure.public_error())
                });
            assert!(
                result.next_cursor().is_none(),
                "{query_name}: a single result issues no cursor"
            );
            if query_name == "BoardFirstTwoTitles" {
                assert_eq!(ticket_titles(&result), string_values(&["alpha", "bravo"]));
            } else {
                assert_eq!(
                    ticket_titles(&result),
                    string_values(&["alpha", "bravo", "charlie"])
                );
                let Some(SymbolicResultField::Many(groups)) = result.fields().get("by_status")
                else {
                    panic!("grouped aggregate returns many groups");
                };
                let counts = groups
                    .iter()
                    .map(|group| {
                        (
                            group.fields()["status"].clone(),
                            group.fields()["ticket_count"].clone(),
                        )
                    })
                    .collect::<Vec<_>>();
                let total = counts
                    .iter()
                    .map(|(_, count)| match count {
                        CanonicalValue::U64(count) => *count,
                        other => panic!("count is u64, not {other:?}"),
                    })
                    .sum::<u64>();
                assert_eq!(
                    total, 3,
                    "the aggregate folds the three taken rows: {counts:?}"
                );
                assert_eq!(counts.len(), 2, "Open and Closed among the taken rows");
            }
            harness.stop_coordinator();
        });
    }
}

/// Cursors that pin superseded checkpoint generations are charged for the
/// segments they keep alive: each checkpoint rewrites the organization's
/// segment, and once the pinned generations exceed the global cursor budget
/// the oldest cursors are evicted, so pinned retention stays bounded. The
/// newest streams keep paging.
// req: QRY-002, OQ-070
#[test]
fn cursors_pinning_many_checkpoint_generations_stay_within_the_global_budget() {
    run_async_threads(4, async move {
        // About 2 MiB of segment rows per generation; forty generations pin
        // well past the 64 MiB global cursor budget.
        const TICKETS: u16 = 4_000;
        const GENERATIONS: u16 = 40;
        let (mut harness, module_hash, org, project) = seeded_board(
            "BoardTitleFromPages",
            BOARD_TITLE_FROM_PAGES_QUERY,
            TICKETS,
            true,
        )
        .await;
        let request = |generation: u16| {
            let from = CanonicalString::new(format!("!{generation:02}")).expect("bounded from");
            board_page_request(
                "BoardTitleFromPages",
                module_hash,
                org,
                project,
                &[("from", SubmittedValue::String(from))],
            )
        };
        let mut cursors = Vec::new();
        for generation in 0..GENERATIONS {
            let index = TICKETS + generation;
            let last = seed_board_tickets(&harness, org, project, index..index + 1).await;
            harness
                .board_columnar()
                .wait_until_applied(last, Duration::from_secs(30));
            harness.board_columnar().checkpoint();
            let (context, _cancellation) = harness.numbered_context(50_000 + generation);
            let first = harness
                .service
                .execute_named_symbolic_query(context, request(generation))
                .await
                .unwrap_or_else(|failure| {
                    panic!(
                        "generation {generation} first page: {:?}",
                        failure.public_error()
                    )
                });
            cursors.push(first.next_cursor().expect("thousands of tickets continue"));
        }

        let mut live = Vec::new();
        for (generation, cursor) in cursors.into_iter().enumerate() {
            let generation = u16::try_from(generation).expect("few generations");
            let (context, _cancellation) = harness.numbered_context(51_000 + generation);
            match harness
                .service
                .execute_named_symbolic_query(context, request(generation).with_cursor(cursor))
                .await
            {
                Ok(page) => {
                    assert_eq!(
                        ticket_titles(&page),
                        vec![CanonicalValue::string(seeded_title(1)).expect("title")],
                        "generation {generation} resumes its own snapshot"
                    );
                    live.push(generation);
                }
                Err(failure) => assert_eq!(
                    failure
                        .public_error()
                        .and_then(|error| error.application_code_hint()),
                    Some(ApplicationErrorCode::CursorInvalid),
                    "generation {generation}: an evicted cursor is invalid"
                ),
            }
        }
        assert!(
            !live.is_empty() && live.len() < usize::from(GENERATIONS),
            "the budget evicts some pinned generations and keeps the newest: {live:?}"
        );
        let oldest_live = live[0];
        assert_eq!(
            live,
            (oldest_live..GENERATIONS).collect::<Vec<_>>(),
            "the oldest pinned generations are the ones evicted"
        );
        harness.stop_coordinator();
    });
}

/// Runs one command as `principal` and returns its commit.
async fn command_as(
    harness: &ServiceHarness,
    principal: &riffdb_auth::AuthenticatedPrincipal,
    seed: u8,
    request: riffdb_service::ExecuteCommandRequest,
) -> CommitSequence {
    let (context, _cancellation) = harness.context_as(
        seed,
        Instant::now() + Duration::from_secs(30),
        principal.clone(),
    );
    let result = harness
        .service
        .execute_command(context, request)
        .await
        .unwrap_or_else(|failure| panic!("command {seed} commits: {:?}", failure.public_error()));
    let ExecuteCommandResult::Journaled(journaled) = result else {
        panic!("command {seed} is a journaled mutation");
    };
    journaled.commit_sequence()
}

/// Assigns one seeded ticket to `assignee`, as `principal`.
async fn assign_ticket(
    harness: &ServiceHarness,
    principal: &riffdb_auth::AuthenticatedPrincipal,
    seed: u8,
    org: [u8; 16],
    ticket: u16,
    assignee: [u8; 16],
) {
    let request = harness.assign_ticket_request(
        &format!("assign-{seed}"),
        org,
        seeded_ticket(ticket),
        assignee,
    );
    command_as(harness, principal, seed, request).await;
}

/// Under a row policy, a projected cursor continues while every page reaches
/// its first page's admission over the organization's pinned rows, and ends
/// with `CursorInvalid` once a change between pages alters whether any of
/// those rows is readable.
///
/// The policy reads `assignee_id == principal.id`, so the "grant" and the
/// "revocation" here are data changes: an `AssignTicket` that assigns a
/// pinned ticket to the reader, or away from it. No capability changes; the
/// reader's admission changes because the rows it is admitted by do.
// req: QRY-002, OQ-070
#[test]
fn row_policy_projected_pages_continue_only_under_their_first_admission() {
    run_async_threads(4, async move {
        let org = uuid(0x49);
        let project = uuid(0x5c);
        let subject = uuid(0x7a);
        let other = uuid(0x7b);
        let (mut harness, module_hash, reader) =
            ServiceHarness::columnar_board_named_query_with_assignee_access(
                "BoardTitlePages",
                BOARD_TITLE_PAGES_QUERY,
                subject,
            );
        // The reader files seven tickets and is assigned the first five.
        let mut last = None;
        for index in 0..7_u16 {
            let request = harness.create_ticket_request(
                &format!("policy-ticket-{index}"),
                org,
                seeded_ticket(index),
                project,
                subject,
                if index < 5 { subject } else { other },
                "Open",
                &seeded_title(index),
            );
            let seed = 0x10 + u8::try_from(index).expect("few tickets");
            last = Some(command_as(&harness, &reader, seed, request).await);
        }
        harness
            .board_columnar()
            .wait_until_applied(last.expect("tickets"), Duration::from_secs(30));

        let request = || {
            board_page_request(
                "BoardTitlePages",
                module_hash,
                org,
                project,
                &[("limit", SubmittedValue::U64(2))],
            )
        };
        let mut seed = 0xb0_u8;
        let mut page = |named: NamedSymbolicQueryRequest| {
            seed += 1;
            let (context, _cancellation) = harness.context_as(
                seed,
                Instant::now() + Duration::from_secs(30),
                reader.clone(),
            );
            let service = harness.service.clone();
            async move { service.execute_named_symbolic_query(context, named).await }
        };
        let titles = |indexes: std::ops::Range<u16>| {
            indexes
                .map(|index| CanonicalValue::string(seeded_title(index)).expect("title"))
                .collect::<Vec<_>>()
        };

        // The same admission on every page: the stream completes.
        let mut pages = Vec::new();
        let mut cursor = None;
        loop {
            let named = match cursor.take() {
                Some(cursor) => request().with_cursor(cursor),
                None => request(),
            };
            let result = page(named).await.unwrap_or_else(|failure| {
                panic!(
                    "an unchanged admission continues: {:?}",
                    failure.public_error()
                )
            });
            pages.push(ticket_titles(&result));
            cursor = result.next_cursor();
            if cursor.is_none() {
                break;
            }
            assert!(pages.len() < 3, "five rows end on page three");
        }
        assert_eq!(pages, vec![titles(0..2), titles(2..4), titles(4..5)]);

        // A write between pages that leaves every pinned row's readability
        // alone keeps the cursor: a new ticket for someone else.
        let first = page(request())
            .await
            .expect("first page before a new ticket");
        let request_other = harness.create_ticket_request(
            "policy-ticket-7",
            org,
            seeded_ticket(7),
            project,
            subject,
            other,
            "Open",
            &seeded_title(7),
        );
        command_as(&harness, &reader, 0x2f, request_other).await;
        let second = page(request().with_cursor(first.next_cursor().expect("rows continue")))
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "an unrelated write keeps the cursor: {:?}",
                    failure.public_error()
                )
            });
        assert_eq!(ticket_titles(&second), titles(2..4));

        // A grant between pages (assigning a pinned ticket to the reader)
        // admits a row the first page refused.
        let first = page(request())
            .await
            .expect("first page over five assigned tickets");
        assert_eq!(ticket_titles(&first), titles(0..2));
        assign_ticket(&harness, &reader, 0x30, org, 6, subject).await;
        let failure = page(request().with_cursor(first.next_cursor().expect("rows continue")))
            .await
            .expect_err("a grant between pages ends the cursor");
        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(ApplicationErrorCode::CursorInvalid)
        );

        // A revocation between pages (assigning a pinned ticket away from the
        // reader) refuses a row the first page admitted, though not one the
        // next page would return.
        let first = page(request())
            .await
            .expect("first page over six assigned tickets");
        assert_eq!(ticket_titles(&first), titles(0..2));
        assign_ticket(&harness, &reader, 0x31, org, 0, other).await;
        let failure = page(request().with_cursor(first.next_cursor().expect("rows continue")))
            .await
            .expect_err("a revocation between pages ends the cursor");
        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(ApplicationErrorCode::CursorInvalid)
        );
        let fresh = page(request())
            .await
            .expect("a new first page reads under the revocation");
        assert_eq!(ticket_titles(&fresh), titles(1..3));
        drop(page);
        harness.stop_coordinator();
    });
}

/// The server-wide live-cursor budget every pinned view counts against.
const LIVE_CURSOR_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Refreshing a first page across a frontier change, while the cursor it
/// supersedes pins a large view of the earlier frontier, replaces that
/// cursor's charge rather than adding to it: the refresh succeeds and another
/// principal's cursor survives.
// req: QRY-002, OQ-070
#[test]
fn a_refresh_across_a_frontier_change_keeps_other_principals_cursors() {
    run_async_threads(4, async move {
        // Each frontier's view of the large organization is a little over
        // half the global budget, so two of them never fit together.
        const TICKETS: u16 = 65_000;
        // Seeded in checkpointed chunks, so no publication ever copies a
        // large unflushed delta.
        const CHUNK: u16 = 16_250;
        let (mut harness, module_hash, org, project) = seeded_board(
            "BoardTitleFromPages",
            BOARD_TITLE_FROM_PAGES_QUERY,
            CHUNK,
            true,
        )
        .await;
        for chunk in 1..TICKETS / CHUNK {
            let last =
                seed_board_tickets(&harness, org, project, chunk * CHUNK..(chunk + 1) * CHUNK)
                    .await;
            harness
                .board_columnar()
                .wait_until_applied(last, Duration::from_secs(60));
            harness.board_columnar().checkpoint();
        }
        let small_org = uuid(0x47);
        let last = seed_board_tickets(&harness, small_org, project, 65_100..65_110).await;
        harness
            .board_columnar()
            .wait_until_applied(last, Duration::from_secs(30));
        let bundle = harness.board_bundle().clone();
        let other = harness.policy.install_second_reader(
            &bundle,
            vec![riffdb_types::CapabilityPermissionV1::ExecuteNamedQuery(
                bundle.lineage().clone(),
                module_hash,
                riffdb_types::QueryOperationName::new("BoardTitleFromPages").expect("query name"),
            )],
        );
        let request = |org: [u8; 16]| {
            board_page_request(
                "BoardTitleFromPages",
                module_hash,
                org,
                project,
                &[(
                    "from",
                    SubmittedValue::String(CanonicalString::new("!").expect("from")),
                )],
            )
        };
        let expect_page = |result: Result<_, riffdb_service::ServiceFailure>, what: &str| {
            result.unwrap_or_else(|failure: riffdb_service::ServiceFailure| {
                panic!("{what}: {:?}", failure.public_error())
            })
        };

        let (context, _cancellation) = harness.numbered_context(65_200);
        let stale = expect_page(
            harness
                .service
                .execute_named_symbolic_query(context, request(org))
                .await,
            "the large organization's first page",
        );
        let stale = stale
            .next_cursor()
            .expect("the large organization continues");
        let (context, _cancellation) = harness.context_as(
            0xc1,
            Instant::now() + Duration::from_secs(30),
            other.clone(),
        );
        let survivor = expect_page(
            harness
                .service
                .execute_named_symbolic_query(context, request(small_org))
                .await,
            "the other principal's first page",
        );
        let survivor = survivor
            .next_cursor()
            .expect("the small organization continues");

        // A new frontier rewrites the large organization's segment.
        let last = seed_board_tickets(&harness, org, project, TICKETS..TICKETS + 1).await;
        harness
            .board_columnar()
            .wait_until_applied(last, Duration::from_secs(30));
        harness.board_columnar().checkpoint();
        let view = harness.board_columnar().org_view_bytes(org);
        let small_view = harness.board_columnar().org_view_bytes(small_org);
        assert!(
            view.saturating_mul(2) > LIVE_CURSOR_BUDGET_BYTES
                && view.saturating_add(small_view) < LIVE_CURSOR_BUDGET_BYTES,
            "two frontiers of the large view exceed the budget, one fits: {view}"
        );

        let (context, _cancellation) = harness.numbered_context(65_201);
        let refreshed = expect_page(
            harness
                .service
                .execute_named_symbolic_query(context, request(org))
                .await,
            "the refresh across the frontier change",
        );
        let refreshed = refreshed
            .next_cursor()
            .expect("the large organization continues");

        let (context, _cancellation) = harness.context_as(
            0xc2,
            Instant::now() + Duration::from_secs(30),
            other.clone(),
        );
        expect_page(
            harness
                .service
                .execute_named_symbolic_query(context, request(small_org).with_cursor(survivor))
                .await,
            "the other principal's cursor survives the refresh",
        );
        let (context, _cancellation) = harness.numbered_context(65_202);
        expect_page(
            harness
                .service
                .execute_named_symbolic_query(context, request(org).with_cursor(refreshed))
                .await,
            "the refreshed cursor continues",
        );
        let (context, _cancellation) = harness.numbered_context(65_203);
        let superseded = harness
            .service
            .execute_named_symbolic_query(context, request(org).with_cursor(stale))
            .await
            .expect_err("the superseded cursor ends at the refresh");
        assert_eq!(
            superseded
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(ApplicationErrorCode::CursorInvalid)
        );
        harness.stop_coordinator();
    });
}

/// A page that would need a cursor over a pinned view larger than the whole
/// live-cursor budget fails with the deterministic `ResourceLimit` execution
/// failure, never unavailable storage, while the view's rows stay well within
/// the scan budget; a page that fits needs no cursor and still answers.
// req: QRY-002
#[test]
fn a_page_over_a_view_larger_than_the_cursor_budget_answers_resource_limit() {
    run_async_threads(4, async move {
        // About 16.5 KiB per row: 4,200 rows pin a little over 64 MiB, far
        // below the 100,000-row scan budget.
        const TITLE_BYTES: u32 = 16_384;
        const TICKETS: u16 = 4_200;
        // Checkpointed in chunks, so no publication copies a large delta.
        const CHUNK: u16 = 600;
        let org = uuid(0x46);
        let project = uuid(0x58);
        let (mut harness, module_hash) =
            ServiceHarness::columnar_board_named_query_with_wide_titles(
                "BoardTitlePages",
                BOARD_TITLE_PAGES_QUERY,
                TITLE_BYTES,
            );
        fn wide_title(index: u16) -> String {
            format!("{index:05}-{}", "w".repeat(TITLE_BYTES as usize - 6))
        }
        let mut chunk_start = 0;
        while chunk_start < TICKETS {
            let chunk_end = (chunk_start + CHUNK).min(TICKETS);
            let last = seed_titled_board_tickets(
                &harness,
                org,
                project,
                chunk_start..chunk_end,
                wide_title,
            )
            .await;
            harness
                .board_columnar()
                .wait_until_applied(last, Duration::from_secs(60));
            harness.board_columnar().checkpoint();
            chunk_start = chunk_end;
        }
        let view = harness.board_columnar().org_view_bytes(org);
        assert!(
            view > LIVE_CURSOR_BUDGET_BYTES,
            "the organization's pinned view exceeds the whole budget: {view}"
        );

        // One row per page leaves more to read, so the page needs a cursor.
        let (context, _cancellation) = harness.numbered_context(TICKETS);
        let failure = harness
            .service
            .execute_named_symbolic_query(
                context,
                board_page_request("BoardTitlePages", module_hash, org, project, &[]),
            )
            .await
            .expect_err("no cursor can hold the view");
        assert_eq!(
            failure.public_error(),
            Some(&riffdb_errors::PublicError::command_execution_failed(
                riffdb_types::ExecutionFailureCode::ResourceLimit,
            )),
            "an over-budget view answers the deterministic resource limit"
        );

        // A page whose limit covers every match carries no cursor and answers.
        let (context, _cancellation) = harness.numbered_context(TICKETS + 1);
        let single = harness
            .service
            .execute_named_symbolic_query(
                context,
                board_page_request("BoardTitlePages", module_hash, org, uuid(0x59), &[]),
            )
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "an empty project's page answers: {:?}",
                    failure.public_error()
                )
            });
        assert!(single.next_cursor().is_none());
        harness.stop_coordinator();
    });
}

// req: QRY-001, QRY-002, QRY-004
#[test]
fn named_index_cursor_accepts_the_first_page_head_but_no_newer_floor() {
    use riffdb_service::{SourceName, SubmittedEnum};

    const SOURCE: &str = r#"
query BoardStream(
    $organization_id: Ticket.organization_id, $project_id: Ticket.project_id,
    $status: TicketStatus, $limit: Limit<2> = 1, $cursor: Cursor?
) {
    many tickets from Ticket
        where organization_id == $organization_id && project_id == $project_id && status == $status
        order by ticket_id asc take $limit after $cursor
    return Found { tickets: tickets { ticket_id title } }
    outcomes Found
}
"#;
    run_async_threads(4, async move {
        let org = uuid(0x47);
        let project = uuid(0x59);
        let (mut harness, module_hash) =
            ServiceHarness::columnar_board_named_query("BoardStream", SOURCE);
        create_board_ticket(&harness, 1, org, project, uuid(0x81), "Open", "first").await;
        create_board_ticket(&harness, 2, org, project, uuid(0x82), "Open", "second").await;
        let request = || {
            board_page_request(
                "BoardStream",
                module_hash,
                org,
                project,
                &[(
                    "status",
                    SubmittedValue::Enum(SubmittedEnum::name_only(
                        SourceName::new("Open").expect("name"),
                    )),
                )],
            )
        };
        let (context, _cancel) = harness.context(0x90);
        let first = harness
            .service
            .execute_named_symbolic_query(context, request())
            .await
            .expect("first page");
        assert_eq!(ticket_titles(&first), string_values(&["first"]));
        let head = first.application_head();
        assert!(head > 0);
        let cursor = first.next_cursor().expect("more tickets");
        let (context, _cancel) = harness.context(0x91);
        let failure = harness
            .service
            .execute_named_symbolic_query(
                context,
                request()
                    .with_cursor(cursor)
                    .with_minimum_application_head(head + 1),
            )
            .await
            .expect_err("a higher floor cannot advance the snapshot");
        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(riffdb_errors::ApplicationErrorCode::CursorInvalid)
        );
        let (context, _cancel) = harness.context(0x92);
        let second = harness
            .service
            .execute_named_symbolic_query(
                context,
                request()
                    .with_cursor(cursor)
                    .with_minimum_application_head(head),
            )
            .await
            .expect("the SDK repeats the observed head");
        assert_eq!(second.application_head(), head);
        assert_eq!(ticket_titles(&second), string_values(&["second"]));
        assert!(second.next_cursor().is_none());
        harness.stop_coordinator();
    });
}

#[test]
// req: QRY-001, QRY-002, VEC-006, VEC-007, VEC-008, VEC-011
fn named_vector_join_hydrates_only_matching_tickets_at_the_ranked_epoch() {
    run_async_threads(4, async move {
        let organization = uuid(0x46);
        let provider = Arc::new(CacheControlledVectorProvider {
            expected_limits: (Some(4), Some(500)),
            epoch: std::sync::OnceLock::new(),
            warm: std::sync::atomic::AtomicBool::new(false),
            fields: std::sync::OnceLock::new(),
            organization,
            requests: std::sync::Mutex::new(Vec::new()),
            scanned_rows: 5,
        });
        let query = SIMILAR_DOCUMENTS_QUERY
            .replace("freshness available", "freshness bounded max_lag_ms 1000")
            .replace(
                "return Found { results: results { document_id title } }",
                r#"many tickets from Ticket
                for each doc in results
                where organization_id == $organization_id && project_id == doc.document_id
                order by status asc, ticket_id asc
                take 2 per doc
            return Found { results: results { document_id title tickets: tickets { title } } }"#,
            );
        let (mut harness, module_hash) =
            ServiceHarness::vector_board_named_query("SimilarDocuments", &query, provider.clone());
        provider
            .fields
            .set(harness.vector_board_document_fields())
            .unwrap();
        let ticket = |id, org| {
            harness.create_ticket_request(
                id,
                org,
                uuid(0x87),
                similar_document_id(2),
                uuid(0x52),
                uuid(0x53),
                "Open",
                id,
            )
        };
        journaled(&harness, 0x60, ticket("other", uuid(0x47))).await;
        let epoch = journaled(&harness, 0x61, ticket("related", organization)).await;
        provider.epoch.set(epoch).unwrap();
        let request = || {
            NamedSymbolicQueryRequest::new(
                SymbolicContractSelector::active(),
                "SimilarDocuments".to_owned(),
                Some(module_hash),
                SymbolicQueryParameters::new(BTreeMap::from([
                    (
                        "organization_id".to_owned(),
                        SubmittedValue::Uuid(organization),
                    ),
                    (
                        "query_vec".to_owned(),
                        SubmittedValue::Vector(
                            riffdb_types::CanonicalVector::new(vec![1., 0., 0., 0.]).unwrap(),
                        ),
                    ),
                ]))
                .unwrap(),
            )
            .unwrap()
        };
        let (ctx, _guard) = harness.context(0x62);
        let page = harness
            .service
            .execute_named_symbolic_query(ctx, request())
            .await
            .unwrap();
        let Some(SymbolicResultField::Many(rows)) = page.fields().get("results") else {
            panic!("ranked roots")
        };
        assert_eq!(rows.len(), 1, "an unmatched ranked driver is excluded");
        assert_eq!(
            rows[0].fields()["document_id"],
            CanonicalValue::Uuid(similar_document_id(2))
        );
        let children = &rows[0].nested()["tickets"];
        assert_eq!(children.len(), 1);
        assert_eq!(
            children[0].fields()["title"],
            CanonicalValue::string("related").unwrap()
        );
        assert_eq!(page.application_head(), epoch.get());
        let cursor = page.next_cursor().expect("two remaining ranked drivers");
        let (ctx, _guard) = harness.context(0x65);
        let last = harness
            .service
            .execute_named_symbolic_query(ctx, request().with_cursor(cursor))
            .await
            .expect("same epoch and expansion index");
        let Some(SymbolicResultField::Many(rows)) = last.fields().get("results") else {
            panic!("ranked roots")
        };
        assert!(rows.is_empty(), "neither remaining driver has a ticket");
        assert!(last.next_cursor().is_none());
        assert_eq!(last.application_head(), epoch.get());
        // ADR-0449: an unrelated entity commit (Note) leaves the joined
        // (Document, Ticket) partition unchanged, so the ranked epoch remains servable.
        let note = harness.create_note_request("unrelated", organization, uuid(0x44), "unrelated");
        journaled(&harness, 0x63, note).await;
        let (ctx, _guard) = harness.context(0x67);
        let still_valid = harness
            .service
            .execute_named_symbolic_query(ctx, request())
            .await
            .expect("unrelated entity mutation must not invalidate Document+Ticket vector join");
        assert_eq!(still_valid.application_head(), epoch.get());
        // Mutating a participating entity (Ticket) in the same organization advances
        // the joined storage snapshot past the ranked epoch.
        let advancing_ticket = harness.create_ticket_request(
            "advance",
            organization,
            uuid(0x88),
            similar_document_id(2),
            uuid(0x52),
            uuid(0x53),
            "Open",
            "advance",
        );
        journaled(&harness, 0x68, advancing_ticket).await;
        let (ctx, _guard) = harness.context(0x64);
        let failure = harness
            .service
            .execute_named_symbolic_query(ctx, request())
            .await
            .expect_err("the joined storage snapshot has advanced past the ranked epoch");
        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied)
        );
        let (ctx, _guard) = harness.context(0x66);
        let failure = harness
            .service
            .execute_named_symbolic_query(ctx, request().with_cursor(cursor))
            .await
            .expect_err("a continuation cannot mix storage epochs");
        assert_eq!(
            failure
                .public_error()
                .and_then(|error| error.application_code_hint()),
            Some(riffdb_errors::ApplicationErrorCode::CursorInvalid)
        );
        harness.stop_coordinator();
    });
}

/// An ANN-configured vector-join query over an organization partition larger
/// than `MAX_EXACT_VECTOR_PARTITION_ROWS_V1` (500) must hydrate its dependent
/// join rows on both warm HNSW (`Approximate`) and cold-cache (`Exact`) paths
/// instead of failing with `ResponseTooLarge` (`FuelExhausted`).
#[test]
// req: QRY-001, QRY-002, VEC-009, VEC-011
fn named_approximate_vector_join_succeeds_above_exact_scan_ceiling() {
    run_async_threads(4, async move {
        let organization = uuid(0x46);
        let provider = Arc::new(CacheControlledVectorProvider {
            expected_limits: (None, None),
            epoch: std::sync::OnceLock::new(),
            warm: std::sync::atomic::AtomicBool::new(true),
            fields: std::sync::OnceLock::new(),
            organization,
            requests: std::sync::Mutex::new(Vec::new()),
            scanned_rows: 2_000,
        });
        let query = SIMILAR_DOCUMENTS_QUERY
            .replace("$k: Limit<4> = 2", "$k: Limit<4> = 4")
            .replace(
                "return Found { results: results { document_id title } }",
                r#"many tickets from Ticket
                for each doc in results
                where organization_id == $organization_id && project_id == doc.document_id
                order by status asc, ticket_id asc
                take 2 per doc
            return Found { results: results { document_id title tickets: tickets { title } } }"#,
            );
        let (mut harness, module_hash) =
            ServiceHarness::vector_board_named_query("SimilarDocuments", &query, provider.clone());
        provider
            .fields
            .set(harness.vector_board_document_fields())
            .unwrap();
        let ticket = harness.create_ticket_request(
            "ann-joined",
            organization,
            uuid(0x88),
            similar_document_id(2),
            uuid(0x52),
            uuid(0x53),
            "Open",
            "ann-joined",
        );
        let epoch = journaled(&harness, 0x70, ticket).await;
        provider.epoch.set(epoch).unwrap();

        let request = || {
            NamedSymbolicQueryRequest::new(
                SymbolicContractSelector::active(),
                "SimilarDocuments".to_owned(),
                Some(module_hash),
                SymbolicQueryParameters::new(BTreeMap::from([
                    (
                        "organization_id".to_owned(),
                        SubmittedValue::Uuid(organization),
                    ),
                    (
                        "query_vec".to_owned(),
                        SubmittedValue::Vector(
                            riffdb_types::CanonicalVector::new(vec![1., 0., 0., 0.]).unwrap(),
                        ),
                    ),
                ]))
                .unwrap(),
            )
            .unwrap()
        };

        // Approximate (HNSW) search on a 2,000-row partition succeeds through the dependent join.
        let (ctx, _guard) = harness.context(0x71);
        let page = harness
            .service
            .execute_named_symbolic_query(ctx, request())
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "approximate vector join above 500 partition rows must succeed: {:?}",
                    failure.public_error()
                )
            });
        let Some(SymbolicResultField::Many(rows)) = page.fields().get("results") else {
            panic!("ranked roots")
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].fields()["document_id"],
            CanonicalValue::Uuid(similar_document_id(2))
        );
        assert_eq!(rows[0].nested()["tickets"].len(), 1);
        assert_eq!(
            rows[0].nested()["tickets"][0].fields()["title"],
            CanonicalValue::string("ann-joined").unwrap()
        );

        // Cold-cache exact fallback on the same ANN-configured field with 2,000
        // partition rows also hydrates the dependent join while the HNSW graph warms.
        provider
            .warm
            .store(false, std::sync::atomic::Ordering::Release);
        let (ctx, _guard) = harness.context(0x72);
        let cold_page = harness
            .service
            .execute_named_symbolic_query(ctx, request())
            .await
            .unwrap_or_else(|failure| {
                panic!(
                    "cold-cache exact fallback on ANN-configured vector join must succeed: {:?}",
                    failure.public_error()
                )
            });
        let Some(SymbolicResultField::Many(cold_rows)) = cold_page.fields().get("results") else {
            panic!("ranked roots")
        };
        assert_eq!(cold_rows.len(), 1);
        assert_eq!(cold_rows[0].nested()["tickets"].len(), 1);
        harness.stop_coordinator();
    });
}
