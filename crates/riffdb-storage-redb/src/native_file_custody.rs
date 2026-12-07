//! Scoped file exclusion for inventory and offline native-engine custody.
#![allow(clippy::items_after_test_module)]

use crate::error::{database_error, storage_error};
use riffdb_storage_api::{StorageError, StorageErrorKind};
use std::fs::File;

/// Whole-file exclusion that excludes, and is excluded by, both earlier
/// RiffDB custody (`flock`) and every redb 5 engine open. redb 5 locks only
/// open-file-description byte ranges and no longer takes the `flock` redb 4.4
/// took, so the full-range redb lock is what keeps an engine and this custody
/// apart (ADR-0419). Both are held on one open-file description, which a
/// `try_clone` of the file shares, so this owner's own engine is not refused.
pub(crate) struct LegacyFileCustody {
    file: File,
    ranges: redb::backends::FileBackend,
}

impl LegacyFileCustody {
    pub(crate) fn acquire(file: File) -> Result<Self, std::fs::TryLockError> {
        Self::acquire_with(file, false)
    }

    pub(crate) fn acquire_shared(file: File) -> Result<Self, std::fs::TryLockError> {
        Self::acquire_with(file, true)
    }

    fn acquire_with(file: File, shared: bool) -> Result<Self, std::fs::TryLockError> {
        use redb::StorageBackend as _;
        use std::ops::Bound::Unbounded;
        if shared {
            file.try_lock_shared()?;
        } else {
            file.try_lock()?;
        }
        let ranges = match file.try_clone() {
            Ok(clone) => redb::backends::FileBackend::new(clone),
            Err(error) => {
                let _ = file.unlock();
                return Err(std::fs::TryLockError::Error(error));
            }
        };
        // An exclusive range lock needs a writable descriptor. A read-only
        // descriptor holds the shared range instead: it still refuses, and is
        // refused by, every engine writer, while the exclusive flock above
        // keeps custody owners apart.
        let writable = rustix::fs::fcntl_getfl(&file).is_ok_and(|flags| {
            flags.intersects(rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::RDWR)
        });
        let acquired = if shared || !writable {
            ranges.try_lock_shared_range(Unbounded, Unbounded)
        } else {
            ranges.try_lock_range(Unbounded, Unbounded)
        };
        match acquired {
            Ok(true) => Ok(Self { file, ranges }),
            Ok(false) => {
                let _ = file.unlock();
                Err(std::fs::TryLockError::WouldBlock)
            }
            Err(error) => {
                let _ = file.unlock();
                Err(std::fs::TryLockError::Error(error.into()))
            }
        }
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl Drop for LegacyFileCustody {
    fn drop(&mut self) {
        use redb::StorageBackend as _;
        // Closing our descriptor alone does not release a lock when a
        // concurrent fork retains the same open-file description, so both
        // the redb range lock and the flock are released explicitly.
        let _ = self.ranges.close();
        let _ = self.file.unlock();
    }
}

pub(crate) struct NativeFileCustody {
    file: LegacyFileCustody,
    backend: Option<redb::backends::FullRangeFileCustody>,
}

impl NativeFileCustody {
    #[cfg(all(unix, test))]
    pub(crate) fn verify_path_binding(&self, path: &std::path::Path) -> Result<(), StorageError> {
        use std::os::unix::fs::MetadataExt;
        let current = std::fs::symlink_metadata(path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let held = self
            .file
            .file()
            .metadata()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if !current.file_type().is_file()
            || current.nlink() != 1
            || held.nlink() != 1
            || current.dev() != held.dev()
            || current.ino() != held.ino()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(())
    }

    pub(crate) fn acquire(file: File) -> Result<Self, StorageError> {
        let file = LegacyFileCustody::acquire(file)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let mut owner = Self {
            file,
            backend: None,
        };
        owner.backend = redb::backends::FullRangeFileCustody::acquire(
            owner
                .file
                .file()
                .try_clone()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?,
        )
        .map_err(|error| match error {
            redb::ReadOnlyReopenError::Native(error) => database_error(error),
            // The ordinary constructor has no resource-profile gate. Preserve
            // existing lock-error refusal, distinct from database construction.
            _ => storage_error(StorageErrorKind::Unavailable),
        })?;
        if owner.backend.is_none() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        Ok(owner)
    }
}

impl Drop for NativeFileCustody {
    fn drop(&mut self) {
        // An inherited description may outlive our descriptors. End both
        // native exclusions explicitly at the operation's custody boundary.
        // The closed Native owner closes its lock on actual destruction, before
        // the unchanged legacy guard releases the original flock.
        drop(self.backend.take());
        // The legacy guard releases its flock after the native backend.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redb::StorageBackend;
    use std::fs::OpenOptions;
    use std::ops::Bound;

    fn open(path: &std::path::Path) -> File {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap()
    }

    // req: REC-001, REC-005, STO-032
    #[test]
    fn shared_custody_releases_only_its_own_inherited_lock() {
        let scope = crate::test_path::ScopedDirectory::new("shared-custody-release");
        let path = scope.join("source");
        std::fs::write(&path, b"unchanged source").unwrap();
        let first = LegacyFileCustody::acquire_shared(open(&path)).unwrap();
        let inherited = first.file().try_clone().unwrap();
        let second = LegacyFileCustody::acquire_shared(open(&path)).unwrap();
        drop(first);
        let observer = open(&path);
        assert!(matches!(
            observer.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(second);
        observer
            .try_lock()
            .expect("ended shared custody must explicitly release its flock");
        observer.unlock().unwrap();
        assert_eq!(inherited.metadata().unwrap().len(), 16);
        assert_eq!(std::fs::read(&path).unwrap(), b"unchanged source");
    }

    // req: REC-001, REC-005, STO-032
    #[test]
    fn native_custody_releases_both_locks_with_an_inherited_description() {
        for refused in [false, true] {
            let scope = crate::test_path::ScopedDirectory::new("native-custody-release");
            let path = scope.join("source");
            std::fs::write(&path, b"unchanged source").unwrap();
            let custody = NativeFileCustody::acquire(open(&path)).unwrap();
            // Cloning retains the exact open-file description a concurrent
            // fork inherits, without depending on process timing.
            let inherited = custody.file.file().try_clone().unwrap();
            let observer = open(&path);
            let ranges = redb::backends::FileBackend::new(observer.try_clone().unwrap());
            assert!(matches!(
                observer.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            assert!(
                !ranges
                    .try_lock_range(Bound::Unbounded, Bound::Unbounded)
                    .unwrap()
            );
            if refused {
                fn refuse(_custody: NativeFileCustody) -> Result<(), ()> {
                    Err(())
                }
                assert!(refuse(custody).is_err());
            } else {
                drop(custody);
            }
            observer
                .try_lock()
                .expect("ended native custody must explicitly release flock");
            observer.unlock().unwrap();
            assert!(
                ranges
                    .try_lock_range(Bound::Unbounded, Bound::Unbounded)
                    .unwrap()
            );
            ranges.close().unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), b"unchanged source");
            assert_eq!(inherited.metadata().unwrap().len(), 16);
        }
    }

    // req: REC-001, REC-005, STO-032
    #[test]
    fn refused_native_custody_releases_only_its_own_legacy_lock() {
        let scope = crate::test_path::ScopedDirectory::new("native-custody-refusal");
        let path = scope.join("source");
        std::fs::write(&path, b"unchanged source").unwrap();
        let original = redb::backends::FileBackend::new(open(&path));
        assert!(
            original
                .try_lock_range(Bound::Unbounded, Bound::Unbounded)
                .unwrap()
        );
        assert_eq!(
            NativeFileCustody::acquire(open(&path))
                .err()
                .unwrap()
                .kind(),
            StorageErrorKind::Unavailable
        );
        let observer = open(&path);
        observer
            .try_lock()
            .expect("refused native custody must release its flock");
        observer.unlock().unwrap();
        let ranges = redb::backends::FileBackend::new(observer);
        assert!(
            !ranges
                .try_lock_range(Bound::Unbounded, Bound::Unbounded)
                .unwrap()
        );
        original.close().unwrap();
        assert!(
            ranges
                .try_lock_range(Bound::Unbounded, Bound::Unbounded)
                .unwrap()
        );
        ranges.close().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"unchanged source");
    }
}

impl NativeFileCustody {}
