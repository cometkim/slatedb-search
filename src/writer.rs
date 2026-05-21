//! Write side of the directory.
//!
//! [`SlateDbWriter`] buffers a virtual file in memory and, when Tantivy calls
//! `terminate`, chunks it and persists it to SlateDB. [`NoopWriter`] backs lock
//! files, whose state lives only in the registry.

use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;

use tantivy::directory::{AntiCallToken, TerminatingWrite};

use crate::directory::Inner;

/// Buffered writer for a content file.
///
/// Tantivy writes a file once, sequentially, then finalizes it with `terminate`.
/// Bytes are accumulated in memory and flushed to SlateDB as chunks exactly once,
/// in `terminate_ref`.
pub(crate) struct SlateDbWriter {
    inner: Arc<Inner>,
    path: PathBuf,
    buf: Vec<u8>,
    terminated: bool,
}

impl SlateDbWriter {
    pub(crate) fn new(inner: Arc<Inner>, path: PathBuf) -> Self {
        SlateDbWriter {
            inner,
            path,
            buf: Vec::new(),
            terminated: false,
        }
    }
}

impl Write for SlateDbWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        // Durability is established by `terminate` and `sync_directory`,
        // never by an intermediate `flush`.
        Ok(())
    }
}

impl TerminatingWrite for SlateDbWriter {
    fn terminate_ref(&mut self, _: AntiCallToken) -> io::Result<()> {
        self.inner.write_file(&self.path, &self.buf, false)?;
        self.terminated = true;
        Ok(())
    }
}

impl Drop for SlateDbWriter {
    fn drop(&mut self) {
        // A writer dropped without `terminate` is an aborted write. `open_write`
        // left a placeholder registry entry; remove it. Nothing reached SlateDB.
        if !self.terminated {
            self.inner.registry.remove(&self.path);
        }
    }
}

/// Writer for lock files. A lock's existence is tracked entirely by the registry,
/// so the writer itself simply discards everything written to it.
pub(crate) struct NoopWriter;

impl Write for NoopWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl TerminatingWrite for NoopWriter {
    fn terminate_ref(&mut self, _: AntiCallToken) -> io::Result<()> {
        Ok(())
    }
}
