//! Test-only view of a redb 5 `BackendError` as the `io::ErrorKind` the
//! backend raised, so fault-injection assertions keep naming the kind.

pub(crate) trait BackendErrorKind {
    fn kind(&self) -> std::io::ErrorKind;
}

impl BackendErrorKind for redb::BackendError {
    fn kind(&self) -> std::io::ErrorKind {
        match self {
            redb::BackendError::Io(error) => error.kind(),
            redb::BackendError::Unsupported => std::io::ErrorKind::Unsupported,
            _ => std::io::ErrorKind::Other,
        }
    }
}
