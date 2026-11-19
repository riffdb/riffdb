// req: PRJ-001, PRJ-002, PRJ-004
#[test]
fn a_concurrent_update_cannot_hold_back_the_captured_columnar_pass() {
    let (runtime, _scope) = board_runtime("v1-snapshot-race");
    request_projection(&runtime, "ticket_board");
    assert!(crate::columnar_worker::run_one_test_pass(&runtime));
    for ordinal in 1..=65 {
        append_board_ticket_for_worker_at(
            &runtime,
            CommitSequence::new(ordinal).unwrap(),
            u8::try_from(ordinal).unwrap(),
        );
    }

    let port = ServerColumnarProjectionPort::new(Arc::clone(&runtime));
    let binding = runtime.control_binding("ticket_board").expect("binding");
    let mut update_count = 0;
    let advanced =
        crate::columnar_worker::advance_v1_at_page_boundary_for_test(&runtime, &binding, || {
            update_count += 1;
            // The first page ended at 64. A new commit supersedes the
            // last row of the captured upper bound while the pass is in flight.
            append_board_ticket_version_for_worker(
                &runtime,
                CommitSequence::new(66).unwrap(),
                65,
                66,
                true,
            );
            false
        });
    assert_eq!(update_count, 1);
    assert!(
        advanced,
        "the exact pass must reach and checkpoint its captured frontier"
    );
    assert_eq!(
        port.observe("ticket_board")
            .unwrap()
            .published_frontier()
            .position(),
        FrontierPosition::AppliedThrough(CommitSequence::new(65).unwrap())
    );
    crate::columnar_worker::advance_one_published_v1_for_test(&runtime, &binding);
    assert_eq!(
        port.observe("ticket_board")
            .unwrap()
            .published_frontier()
            .position(),
        FrontierPosition::AppliedThrough(CommitSequence::new(66).unwrap())
    );
}
