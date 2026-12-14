// req: QRY-001, QRY-002, QRY-004
//! Multi-page cursor behavior at the Rust application client boundary.

use riffdb_client_rust::{
    ApplicationClientError, ApplicationContract, CallMetadata, NamedQuery, NamedQueryResult,
    QueryOptions, StableApplicationClient, app_v1, generated::GeneratedQuery, v1,
};

#[derive(Clone)]
struct Tickets(Option<String>);

impl GeneratedQuery for Tickets {
    type Output = String;

    fn named_query(self, options: QueryOptions) -> Result<NamedQuery, ApplicationClientError> {
        NamedQuery::new(
            ApplicationContract::Exact {
                lineage: "TicketDesk".into(),
                version: 1,
                bundle_hash: Some([7; 32]),
            },
            "TicketPage",
            Some([3; 32]),
            Default::default(),
            None,
        )?
        .expect_plan_hash([2; 32])
        .with_options(options.with_generated_cursor(self.0)?)
    }

    fn decode_result(page: NamedQueryResult) -> Result<String, ApplicationClientError> {
        Ok(page.outcome)
    }
}

fn page(head: u64, cursor: Option<&str>) -> app_v1::ExecuteQueryResponse {
    app_v1::ExecuteQueryResponse {
        identity: Some(app_v1::QueryIdentity {
            contract_lineage: "TicketDesk".into(),
            contract_version: 1,
            contract_bundle_hash: vec![7; 32],
            query_name: Some("TicketPage".into()),
            plan_hash: vec![2; 32],
            module_hash: Some(vec![3; 32]),
        }),
        outcome: "Found".into(),
        application_head: head,
        next_cursor: cursor.map(str::to_owned),
        ..Default::default()
    }
}

fn client() -> StableApplicationClient {
    StableApplicationClient::scripted_for_test(v1::GetActiveContractResponse::default())
        .push_scripted_query(Ok(page(77, Some("second"))))
        .push_scripted_query(Ok(page(77, None)))
}

fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(test);
}

#[test]
fn generated_stream_sends_the_observed_head_on_continuation() {
    run(async {
        let mut client = client();
        let pages = client
            .stream_generated_query(
                Tickets(None),
                QueryOptions::new().read_after_commit(41),
                &CallMetadata::default(),
            )
            .with_max_pages(2)
            .collect_pages()
            .await
            .expect("two pages");
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[1].value, "Found");
        assert_eq!(client.scripted_queries()[1].1, Some(77));
    });
}

#[test]
fn generated_stream_uses_a_typed_start_cursor_only_once() {
    run(async {
        let mut client = client();
        let pages = client
            .stream_generated_query(
                Tickets(Some("start".into())),
                QueryOptions::new(),
                &CallMetadata::default(),
            )
            .with_max_pages(2)
            .collect_pages()
            .await
            .expect("continue from a generated cursor");
        assert_eq!(pages.len(), 2);
    });
}

#[test]
fn collection_requires_an_explicit_page_bound_before_io() {
    run(async {
        let mut client = client();
        let metadata = CallMetadata::default();
        let query = Tickets(None)
            .named_query(QueryOptions::new())
            .expect("query");
        assert!(matches!(
            client
                .stream_named_query(query, &metadata)
                .collect_pages()
                .await,
            Err(ApplicationClientError::InvalidInput)
        ));
        assert!(matches!(
            client
                .stream_generated_query(Tickets(None), QueryOptions::new(), &metadata)
                .collect_pages()
                .await,
            Err(ApplicationClientError::InvalidInput)
        ));
        assert!(client.scripted_queries().is_empty());
    });
}

#[test]
fn stream_keeps_its_replica_when_other_calls_evict_cursor_affinity() {
    run(async {
        let mut a = StableApplicationClient::scripted_for_test(Default::default())
            .push_scripted_query(Ok(page(77, Some("original"))));
        let mut b = StableApplicationClient::scripted_for_test(Default::default());
        // Fill the shared 1,024-entry routing cache through another handle.
        for i in 0..512 {
            a = a.push_scripted_query(Ok(page(77, Some(&format!("a-{i}")))));
            b = b.push_scripted_query(Ok(page(77, Some(&format!("b-{i}")))));
        }
        a = a.push_scripted_query(Ok(page(77, None)));
        b = b.push_scripted_query(Ok(page(78, None)));
        let mut client = client()
            .with_read_replica_clients(vec![a.clone(), b.clone()])
            .expect("replicas");
        let mut other = client.clone();
        let metadata = CallMetadata::default();
        let query = Tickets(None)
            .named_query(QueryOptions::new())
            .expect("query");
        let mut pages = client.stream_named_query(query.clone(), &metadata);
        let first = pages.next_page().await.expect("first").expect("page");
        assert_eq!(first.next_cursor.as_deref(), Some("original"));
        for _ in 0..1024 {
            other
                .execute_named_query(query.clone(), &metadata)
                .await
                .expect("other read");
        }
        assert!(
            pages
                .next_page()
                .await
                .expect("resume on original replica")
                .is_some()
        );
        assert_eq!(a.scripted_queries().len(), 514);
        assert_eq!(b.scripted_queries().len(), 512);
    });
}

#[test]
fn collection_never_reads_beyond_its_budget_or_returns_a_partial_result() {
    run(async {
        let metadata = CallMetadata::default();
        for (bound, calls) in [
            (0, 0),
            (riffdb_client_rust::MAX_STREAMED_QUERY_PAGES + 1, 0),
            (1, 1),
        ] {
            let mut client = client();
            let result = client
                .stream_generated_query(Tickets(None), QueryOptions::new(), &metadata)
                .with_max_pages(bound)
                .collect_pages()
                .await;
            assert!(matches!(result, Err(ApplicationClientError::InvalidInput)));
            assert_eq!(client.scripted_queries().len(), calls);
        }
    });
}

#[test]
fn a_drifted_head_or_nonadvancing_cursor_ends_the_typed_stream() {
    run(async {
        let metadata = CallMetadata::default();
        for bad_page in [page(78, None), page(77, Some("second")), page(77, Some(""))] {
            let mut client = StableApplicationClient::scripted_for_test(Default::default())
                .push_scripted_query(Ok(page(77, Some("second"))))
                .push_scripted_query(Ok(bad_page));
            let mut pages =
                client.stream_generated_query(Tickets(None), QueryOptions::new(), &metadata);
            assert_eq!(pages.pinned_application_head(), None);
            assert!(pages.next_page().await.expect("first page").is_some());
            assert_eq!(pages.pinned_application_head(), Some(77));
            assert!(matches!(
                pages.next_page().await,
                Err(ApplicationClientError::InvalidResponse)
            ));
            assert_eq!(pages.pages_emitted(), 1);
            assert!(
                pages
                    .next_page()
                    .await
                    .expect("terminated stream")
                    .is_none()
            );
            assert_eq!(client.scripted_queries().len(), 2);
        }
    });
}
