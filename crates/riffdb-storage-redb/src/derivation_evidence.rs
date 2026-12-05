//! Test fixtures only: one line per derived-row event, appended to the file
//! named by `RIFFDB_TEST_DERIVATION_EVIDENCE`, so a real-daemon test can see
//! which path wrote a checkpoint's locator rows (ADR-0420 Amendment 3) and
//! whether anything walked the undelivered outbox backlog. Without the
//! feature or the variable every call is a no-op.

/// A checkpoint committed: how many segments it wrote with the rows the
/// writer derived, and how many it decoded to derive them.
pub(crate) fn checkpoint_segments(_writer_rows: usize, _decoded: usize) {
    #[cfg(feature = "test-fixtures")]
    if _writer_rows != 0 || _decoded != 0 {
        note(format_args!(
            "checkpoint_segments writer_rows={_writer_rows} decoded={_decoded}"
        ));
    }
}

/// A direct (Hardened or direct-lane) commit wrote a command segment, with
/// the rows its writer derived or by decoding the segment again.
pub(crate) fn direct_segment(_writer_rows: bool) {
    #[cfg(feature = "test-fixtures")]
    note(format_args!(
        "direct_segment {}",
        if _writer_rows {
            "writer_rows"
        } else {
            "decoded"
        }
    ));
}

/// A count of the whole undelivered outbox backlog began.
pub(crate) fn outbox_backlog_count() {
    #[cfg(feature = "test-fixtures")]
    note(format_args!("outbox_backlog_count"));
}

#[cfg(feature = "test-fixtures")]
fn note(line: std::fmt::Arguments<'_>) {
    if let Some(path) = std::env::var_os("RIFFDB_TEST_DERIVATION_EVIDENCE")
        && let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
    {
        use std::io::Write as _;
        let _ = writeln!(file, "{line}");
    }
}
