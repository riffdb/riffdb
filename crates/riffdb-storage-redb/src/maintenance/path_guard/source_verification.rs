//! Complete parent-directory verification driver. Ordinary verification uses
//! std path metadata and canonicalization.

#[cfg(unix)]
use super::UnixFileIdentity;
use super::{Component, Path, PathBuf, PinnedDirectory, StorageError, corrupt, io_unavailable};
use std::fs;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ObservedPathMetadata {
    pub(super) is_dir: bool,
    pub(super) is_symlink: bool,
    #[cfg(unix)]
    pub(super) identity: UnixFileIdentity,
}

impl ObservedPathMetadata {
    fn from_std(metadata: &fs::Metadata) -> Self {
        let file_type = metadata.file_type();
        Self {
            is_dir: file_type.is_dir(),
            is_symlink: file_type.is_symlink(),
            #[cfg(unix)]
            identity: UnixFileIdentity::from_std_metadata(metadata),
        }
    }
}

pub(super) trait ParentVerificationBackend {
    fn reset_prefix(&mut self);
    fn push_prefix_component(&mut self, component: Component<'_>) -> Result<(), StorageError>;
    fn lstat_current_prefix(&mut self) -> Result<Option<ObservedPathMetadata>, StorageError>;
    fn lstat_original_path(&mut self, path: &Path) -> Result<ObservedPathMetadata, StorageError>;
    fn verify_canonical_path(&mut self, expected: &PinnedDirectory) -> Result<(), StorageError>;
    fn before_retained_check(&mut self, _expected: &PinnedDirectory) -> Result<(), StorageError> {
        Ok(())
    }
    fn verify_post_retained(
        &mut self,
        _expected: &PinnedDirectory,
        _initial_metadata: ObservedPathMetadata,
    ) -> Result<(), StorageError> {
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct OrdinaryVerificationBackend {
    prefix: PathBuf,
}

impl ParentVerificationBackend for OrdinaryVerificationBackend {
    fn reset_prefix(&mut self) {
        self.prefix.clear();
    }

    fn push_prefix_component(&mut self, component: Component<'_>) -> Result<(), StorageError> {
        self.prefix.push(component.as_os_str());
        Ok(())
    }

    fn lstat_current_prefix(&mut self) -> Result<Option<ObservedPathMetadata>, StorageError> {
        match fs::symlink_metadata(&self.prefix) {
            Ok(metadata) => Ok(Some(ObservedPathMetadata::from_std(&metadata))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_unavailable(error)),
        }
    }

    fn lstat_original_path(&mut self, path: &Path) -> Result<ObservedPathMetadata, StorageError> {
        let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
        Ok(ObservedPathMetadata::from_std(&metadata))
    }

    fn verify_canonical_path(&mut self, expected: &PinnedDirectory) -> Result<(), StorageError> {
        if fs::canonicalize(&expected.path).map_err(io_unavailable)? != expected.canonical_path {
            return Err(corrupt());
        }
        Ok(())
    }
}

pub(super) fn reject_symlink_components_with(
    path: &Path,
    backend: &mut impl ParentVerificationBackend,
) -> Result<(), StorageError> {
    backend.reset_prefix();
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {}
            Component::CurDir | Component::ParentDir => return Err(corrupt()),
        }
        backend.push_prefix_component(component)?;
        match backend.lstat_current_prefix()? {
            Some(metadata) if metadata.is_symlink => return Err(corrupt()),
            Some(_) => {}
            None => break,
        }
    }
    Ok(())
}

impl PinnedDirectory {
    pub(super) fn verify_with_backend(
        &self,
        backend: &mut impl ParentVerificationBackend,
    ) -> Result<(), StorageError> {
        reject_symlink_components_with(&self.path, backend)?;
        let metadata = backend.lstat_original_path(&self.path)?;
        if !metadata.is_dir {
            return Err(corrupt());
        }
        backend.verify_canonical_path(self)?;
        backend.before_retained_check(self)?;
        self.verify_retained()?;
        #[cfg(unix)]
        if metadata.identity != self.identity {
            return Err(corrupt());
        }
        backend.verify_post_retained(self, metadata)
    }
}
