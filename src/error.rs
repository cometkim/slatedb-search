//! Error conversions between SlateDB, [`std::io`], and Tantivy's directory errors.

use std::io;
use std::path::Path;
use std::sync::Arc;

use tantivy::directory::error::{DeleteError, OpenReadError};

/// Convert a SlateDB error into an [`io::Error`].
pub(crate) fn slate_io(err: slatedb::Error) -> io::Error {
    io::Error::other(err)
}

/// Build an [`io::Error`] describing a failure of the async/sync bridge itself
/// — the backend runtime stopped, or a worker task panicked.
pub(crate) fn bridge_io(msg: &str) -> io::Error {
    io::Error::other(format!("slatedb-search backend: {msg}"))
}

/// Wrap an [`io::Error`] as an [`OpenReadError`] for `path`.
pub(crate) fn to_open_read(err: io::Error, path: &Path) -> OpenReadError {
    OpenReadError::wrap_io_error(err, path.to_path_buf())
}

/// Wrap an [`io::Error`] as a [`DeleteError`] for `path`.
pub(crate) fn to_delete(err: io::Error, path: &Path) -> DeleteError {
    DeleteError::IoError {
        io_error: Arc::new(err),
        filepath: path.to_path_buf(),
    }
}
