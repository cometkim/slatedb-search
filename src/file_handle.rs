//! Read side of the directory: a lazy, chunked [`FileHandle`].
//!
//! A handle holds no content. Each `read_bytes` call fetches only the chunks the
//! requested range overlaps (via the shared chunk cache), so peak memory stays
//! flat no matter how large the underlying segment file is.

use std::fmt;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use tantivy::HasLen;
use tantivy::directory::{FileHandle, OwnedBytes};

use crate::directory::Inner;

/// A handle to one virtual file in the directory.
pub(crate) struct SlateDbFileHandle {
    inner: Arc<Inner>,
    path: PathBuf,
    len: u64,
    chunk_size: u32,
}

impl SlateDbFileHandle {
    pub(crate) fn new(inner: Arc<Inner>, path: PathBuf, len: u64, chunk_size: u32) -> Self {
        SlateDbFileHandle {
            inner,
            path,
            len,
            chunk_size,
        }
    }
}

impl fmt::Debug for SlateDbFileHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SlateDbFileHandle({:?}, {} bytes)", self.path, self.len)
    }
}

impl HasLen for SlateDbFileHandle {
    fn len(&self) -> usize {
        self.len as usize
    }
}

#[async_trait]
impl FileHandle for SlateDbFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.inner
            .read_range(&self.path, self.len, self.chunk_size, range)
    }
}
