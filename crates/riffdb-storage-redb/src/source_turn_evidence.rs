//! Test fixtures only: one line per source-turn event, appended to the file
//! named by `RIFFDB_TEST_SOURCE_TURNS`, so a real-daemon test can count a
//! follower attach's source checkpoint requests, the in-place checkpoints
//! they start, and which transaction advanced each hold. Without the feature
//! or the variable every call is a no-op.

/// A source turn asked for the ordinary checkpoint (`ADR-0417` decision 9).
pub(crate) fn source_request() {
    note(format_args!("source_request"));
}

/// An in-place checkpoint started, by its trigger.
pub(crate) fn in_place(on_demand: bool) {
    note(format_args!(
        "in_place {}",
        if on_demand { "on_demand" } else { "scheduled" }
    ));
}

/// A hold row advanced, and by which transaction: a follower's own
/// registration write, or a checkpoint carrying a counted offer.
pub(crate) fn hold_advance(_hold: &riffdb_storage_api::ReplicationSourceHoldIdV1, _by: &str) {
    #[cfg(feature = "test-fixtures")]
    note(format_args!(
        "hold_advance {} {}",
        _by,
        _hold
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ));
}

fn note(_line: std::fmt::Arguments<'_>) {
    #[cfg(feature = "test-fixtures")]
    if let Some(path) = std::env::var_os("RIFFDB_TEST_SOURCE_TURNS")
        && let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
    {
        use std::io::Write as _;
        let _ = writeln!(file, "{_line}");
    }
}
