#![forbid(unsafe_code)]
//! `riffdbd` whose conversion host runs the test-fixtures registry, with one
//! optional process cut at a named phase edge (`PRT-008`).

fn main() -> std::process::ExitCode {
    if !riffdb_server::test_fixtures::install_storage_conversion_probe(|point| {
        if std::env::var("RIFFDB_TEST_CONVERSION_CUT").ok().as_deref() == Some(point) {
            std::process::abort();
        }
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::test_fixtures::riffdbd_main_with_conversion_fixture()
}
