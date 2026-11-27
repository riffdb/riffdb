//! The fence write a publication makes through its pinned directory guard.
// req: CVT-013
use super::*;
use riffdb_storage_api::{
    DurableFormatIdentity, DurableFormatMarkerV1, DurableFormatWriter,
    current_durable_format_fence_marker, encode_durable_format_marker_v1,
};

fn foreign_fence() -> [u8; riffdb_storage_api::DURABLE_FORMAT_MARKER_V1_BYTES] {
    let current = current_durable_format_fence_marker();
    encode_durable_format_marker_v1(DurableFormatMarkerV1::new(
        DurableFormatIdentity::new(
            current.identity().epoch(),
            DurableFormatWriter::new(current.identity().writer().get() + 1),
        ),
        current.registry_digest(),
        current.compatibility_fixture_digest(),
    ))
}

/// The fence lands in the pinned directory even after its pathname moves, a
/// stale staging file is replaced, an equal fence is kept, and an empty or
/// foreign fence refuses unchanged.
#[test]
fn guard_fence_write_follows_the_pinned_directory_and_refuses_any_other_fence() {
    let scope = crate::test_path::ScopedDirectory::new("guard-fence-write");
    let pinned = scope.join("pinned");
    fs::create_dir(&pinned).unwrap();
    let guard = PinnedDirectory::open(&pinned).unwrap();
    let moved = scope.join("moved");
    fs::rename(&pinned, &moved).unwrap();
    fs::create_dir(&pinned).unwrap();
    let database = pinned.join("store.redb");
    let fence_name = crate::format_preflight::durable_format_fence_marker_path(&database)
        .file_name()
        .unwrap()
        .to_os_string();
    let mut staging_name = fence_name.clone();
    staging_name.push(".staging");
    fs::write(moved.join(&staging_name), b"stale").unwrap();

    guard.ensure_current_fence(&database).unwrap();
    let current = encode_durable_format_marker_v1(current_durable_format_fence_marker());
    assert_eq!(fs::read(moved.join(&fence_name)).unwrap(), current);
    assert!(!moved.join(&staging_name).exists());
    assert!(
        fs::read_dir(&pinned).unwrap().next().is_none(),
        "the ambient pathname is never written"
    );
    assert!(guard.check_current_fence(&database).unwrap());
    guard.ensure_current_fence(&database).unwrap();
    assert_eq!(fs::read(moved.join(&fence_name)).unwrap(), current);

    fs::write(moved.join(&fence_name), foreign_fence()).unwrap();
    assert_eq!(
        guard.ensure_current_fence(&database).unwrap_err().kind(),
        StorageErrorKind::IncompatibleFormat
    );
    assert_eq!(fs::read(moved.join(&fence_name)).unwrap(), foreign_fence());
    fs::write(moved.join(&fence_name), b"").unwrap();
    assert_eq!(
        guard.check_current_fence(&database).unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
    assert!(fs::read(moved.join(&fence_name)).unwrap().is_empty());
}
