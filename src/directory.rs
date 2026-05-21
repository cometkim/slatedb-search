//! [`SlateDbDirectory`] — the Tantivy [`Directory`] implementation, its builder,
//! the shared backend state [`Inner`], and the chunked read/write orchestration.

use std::fmt;
use std::io::{self, BufWriter};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use slatedb::config::WriteOptions;
use slatedb::object_store::ObjectStore;
use slatedb::{Db, Settings, WriteBatch};
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, FileHandle, OwnedBytes, WatchCallback, WatchCallbackList, WatchHandle, WritePtr,
};

use crate::error::{to_delete, to_open_read};
use crate::file_handle::SlateDbFileHandle;
use crate::registry::{RegEntry, Registry};
use crate::runtime::SlateRuntime;
use crate::storage::{
    ChunkCache, DEFAULT_CACHE_CAPACITY, DEFAULT_CHUNK_SIZE, FileMeta, chunk_key, chunk_span,
    decode_meta, encode_meta, meta_key, meta_scan_prefix, num_chunks, path_from_meta_key,
};
use crate::writer::{NoopWriter, SlateDbWriter};

/// Name of Tantivy's index-metadata file; writing it triggers watch callbacks.
const META_FILENAME: &str = "meta.json";

/// Shared backend state behind every [`SlateDbDirectory`] clone.
pub(crate) struct Inner {
    pub(crate) db: Arc<Db>,
    pub(crate) registry: Registry,
    pub(crate) watches: WatchCallbackList,
    pub(crate) cache: ChunkCache,
    pub(crate) chunk_size: u32,
    pub(crate) debug_path: String,
    // Declared last so the backend runtime is the last field dropped.
    pub(crate) runtime: SlateRuntime,
}

impl Inner {
    /// Persist `data` as the chunked content of `path`, replacing any prior content.
    pub(crate) fn write_file(&self, path: &Path, data: &[u8], durable: bool) -> io::Result<()> {
        let chunk_size = self.chunk_size;
        let cs = chunk_size as usize;
        let new_len = data.len() as u64;
        let new_chunks = num_chunks(new_len, chunk_size);
        let old_chunks = match self.registry.get(path) {
            Some(RegEntry::File { len, chunk_size }) => num_chunks(len, chunk_size),
            _ => 0,
        };

        let mut batch = WriteBatch::new();
        for index in 0..new_chunks {
            let start = index as usize * cs;
            let end = (start + cs).min(data.len());
            batch.put(chunk_key(path, index), &data[start..end]);
        }
        // Drop chunks left over from a previous, longer version of this file.
        for index in new_chunks..old_chunks {
            batch.delete(chunk_key(path, index));
        }
        batch.put(meta_key(path), encode_meta(FileMeta { len: new_len, chunk_size }));

        let db = Arc::clone(&self.db);
        let write_opts = write_options();
        self.runtime
            .run(async move { db.write_with_options(batch, &write_opts).await })?;

        if durable {
            self.flush()?;
        }

        self.registry.set_file(path, new_len, chunk_size);
        self.cache.invalidate(path, 0..new_chunks.max(old_chunks));
        Ok(())
    }

    /// Fetch one chunk, consulting and populating the shared cache.
    fn read_chunk(&self, path: &Path, index: u64) -> io::Result<OwnedBytes> {
        if let Some(cached) = self.cache.get(path, index) {
            return Ok(cached);
        }
        let db = Arc::clone(&self.db);
        let key = chunk_key(path, index);
        let value = self.runtime.run(async move { db.get(key).await })?;
        let bytes = value.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("missing chunk {index} of {}", path.display()),
            )
        })?;
        let chunk = OwnedBytes::new(bytes.to_vec());
        self.cache.put(path, index, chunk.clone());
        Ok(chunk)
    }

    /// Read `range` of a file, fetching only the chunks it overlaps.
    pub(crate) fn read_range(
        &self,
        path: &Path,
        len: u64,
        chunk_size: u32,
        range: Range<usize>,
    ) -> io::Result<OwnedBytes> {
        if range.start > range.end || range.end as u64 > len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "read range {}..{} is out of bounds for the {len}-byte file {}",
                    range.start,
                    range.end,
                    path.display(),
                ),
            ));
        }
        let Some((first, last)) = chunk_span(&range, chunk_size) else {
            return Ok(OwnedBytes::empty());
        };
        let cs = chunk_size as usize;

        if first == last {
            let chunk = self.read_chunk(path, first)?;
            let base = first as usize * cs;
            return slice_chunk(&chunk, range.start - base, range.end - base, path, first);
        }

        let mut out = Vec::with_capacity(range.end - range.start);
        for index in first..=last {
            let chunk = self.read_chunk(path, index)?;
            let base = index as usize * cs;
            let lo = range.start.saturating_sub(base);
            let hi = (range.end - base).min(chunk.len());
            if lo > hi || hi > chunk.len() {
                return Err(malformed_chunk(path, index));
            }
            out.extend_from_slice(&chunk[lo..hi]);
        }
        Ok(OwnedBytes::new(out))
    }

    /// Read an entire file by concatenating all its chunks (used by `atomic_read`).
    pub(crate) fn read_whole(&self, path: &Path, len: u64, chunk_size: u32) -> io::Result<Vec<u8>> {
        let count = num_chunks(len, chunk_size);
        let mut out = Vec::with_capacity(len as usize);
        for index in 0..count {
            let chunk = self.read_chunk(path, index)?;
            out.extend_from_slice(&chunk[..]);
        }
        if out.len() as u64 != len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{} reassembled to {} bytes but its metadata claims {len}",
                    path.display(),
                    out.len(),
                ),
            ));
        }
        Ok(out)
    }

    /// Delete every chunk of a file plus its metadata record.
    pub(crate) fn delete_file(&self, path: &Path, len: u64, chunk_size: u32) -> io::Result<()> {
        let count = num_chunks(len, chunk_size);
        let mut batch = WriteBatch::new();
        for index in 0..count {
            batch.delete(chunk_key(path, index));
        }
        batch.delete(meta_key(path));

        let db = Arc::clone(&self.db);
        let write_opts = write_options();
        self.runtime
            .run(async move { db.write_with_options(batch, &write_opts).await })?;
        self.cache.invalidate(path, 0..count);
        Ok(())
    }

    /// Force everything written so far to be durable in object storage.
    pub(crate) fn flush(&self) -> io::Result<()> {
        let db = Arc::clone(&self.db);
        self.runtime.run(async move { db.flush().await })
    }
}

/// Slice `lo..hi` out of a single chunk, rejecting an under-length chunk.
fn slice_chunk(
    chunk: &OwnedBytes,
    lo: usize,
    hi: usize,
    path: &Path,
    index: u64,
) -> io::Result<OwnedBytes> {
    if lo > hi || hi > chunk.len() {
        return Err(malformed_chunk(path, index));
    }
    Ok(chunk.slice(lo..hi))
}

/// Error for a chunk shorter than its metadata implies (corruption).
fn malformed_chunk(path: &Path, index: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "chunk {index} of {} is shorter than its metadata claims",
            path.display(),
        ),
    )
}

/// Whether `path` is a Tantivy lock file — kept in memory, never persisted.
fn is_lock_path(path: &Path) -> bool {
    path.extension().is_some_and(|ext| ext == "lock")
}

/// SlateDB write options for batched writes.
///
/// Writes are always issued non-durably; durability is forced explicitly with
/// [`Db::flush`] at commit boundaries (`sync_directory` and `meta.json`). This
/// avoids waiting a full WAL flush interval on every individual write.
fn write_options() -> WriteOptions {
    WriteOptions { await_durable: false, ..Default::default() }
}

/// A Tantivy [`Directory`] backed by SlateDB.
///
/// Construct one with [`SlateDbDirectory::open`] or [`SlateDbDirectory::builder`],
/// then hand it to [`tantivy::Index::open_or_create`] (and friends) like any other
/// directory. Cloning is cheap: every clone shares one backend runtime, database
/// handle, registry, and chunk cache.
#[derive(Clone)]
pub struct SlateDbDirectory {
    inner: Arc<Inner>,
}

impl fmt::Debug for SlateDbDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SlateDbDirectory({})", self.inner.debug_path)
    }
}

impl SlateDbDirectory {
    /// Open a directory rooted at `path` within `store`, using default settings.
    ///
    /// `path` is a key prefix *inside* the object store, not a local filesystem
    /// path. If an index already exists there it is reopened; otherwise the
    /// directory starts empty.
    pub fn open(
        store: Arc<dyn ObjectStore>,
        path: impl Into<String>,
    ) -> io::Result<SlateDbDirectory> {
        Self::builder(store, path).open()
    }

    /// Start configuring a directory. See [`SlateDbDirectoryBuilder`].
    pub fn builder(
        store: Arc<dyn ObjectStore>,
        path: impl Into<String>,
    ) -> SlateDbDirectoryBuilder {
        SlateDbDirectoryBuilder {
            store,
            path: path.into(),
            chunk_size: DEFAULT_CHUNK_SIZE,
            cache_capacity: DEFAULT_CACHE_CAPACITY,
            settings: None,
        }
    }
}

/// Builder for a [`SlateDbDirectory`].
pub struct SlateDbDirectoryBuilder {
    store: Arc<dyn ObjectStore>,
    path: String,
    chunk_size: u32,
    cache_capacity: usize,
    settings: Option<Settings>,
}

impl SlateDbDirectoryBuilder {
    /// Set the chunk size, in bytes, for files written through this directory.
    ///
    /// Existing files keep the chunk size they were written with. Default: 256 KiB.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` is zero.
    #[must_use]
    pub fn chunk_size(mut self, bytes: u32) -> Self {
        assert!(bytes > 0, "chunk_size must be non-zero");
        self.chunk_size = bytes;
        self
    }

    /// Set the chunk-cache capacity, in chunks. `0` disables caching. Default: 256.
    #[must_use]
    pub fn chunk_cache_capacity(mut self, chunks: usize) -> Self {
        self.cache_capacity = chunks;
        self
    }

    /// Override SlateDB's [`Settings`].
    #[must_use]
    pub fn settings(mut self, settings: Settings) -> Self {
        self.settings = Some(settings);
        self
    }

    /// Open the directory: start the backend runtime, open the database, and
    /// rebuild the in-memory registry from persisted metadata.
    pub fn open(self) -> io::Result<SlateDbDirectory> {
        let debug_path = self.path.clone();
        let (runtime, db) = SlateRuntime::start(self.store, self.path, self.settings)?;

        let registry = Registry::new();
        let scan_db = Arc::clone(&db);
        let files = runtime.run(async move {
            let mut iter = scan_db.scan_prefix(meta_scan_prefix()).await?;
            let mut files: Vec<(PathBuf, u64, u32)> = Vec::new();
            while let Some(kv) = iter.next().await? {
                if let Some(path) = path_from_meta_key(kv.key.as_ref()) {
                    if let Ok(meta) = decode_meta(kv.value.as_ref()) {
                        files.push((path, meta.len, meta.chunk_size));
                    }
                }
            }
            Ok(files)
        })?;
        registry.load_files(files);

        let inner = Inner {
            db,
            registry,
            watches: WatchCallbackList::default(),
            cache: ChunkCache::new(self.cache_capacity),
            chunk_size: self.chunk_size,
            debug_path,
            runtime,
        };
        Ok(SlateDbDirectory { inner: Arc::new(inner) })
    }
}

impl Directory for SlateDbDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        match self.inner.registry.get(path) {
            Some(RegEntry::File { len, chunk_size }) => Ok(Arc::new(SlateDbFileHandle::new(
                Arc::clone(&self.inner),
                path.to_path_buf(),
                len,
                chunk_size,
            ))),
            _ => Err(OpenReadError::FileDoesNotExist(path.to_path_buf())),
        }
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        match self.inner.registry.remove(path) {
            None => Err(DeleteError::FileDoesNotExist(path.to_path_buf())),
            Some(RegEntry::Lock) => Ok(()),
            Some(RegEntry::File { len, chunk_size }) => self
                .inner
                .delete_file(path, len, chunk_size)
                .map_err(|e| to_delete(e, path)),
        }
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.inner.registry.contains(path))
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        if is_lock_path(path) {
            if self.inner.registry.insert_lock(path) {
                return Err(OpenWriteError::FileAlreadyExists(path.to_path_buf()));
            }
            return Ok(BufWriter::new(Box::new(NoopWriter)));
        }
        if self.inner.registry.insert_empty_file(path, self.inner.chunk_size) {
            return Err(OpenWriteError::FileAlreadyExists(path.to_path_buf()));
        }
        Ok(BufWriter::new(Box::new(SlateDbWriter::new(
            Arc::clone(&self.inner),
            path.to_path_buf(),
        ))))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        match self.inner.registry.get(path) {
            Some(RegEntry::File { len, chunk_size }) => self
                .inner
                .read_whole(path, len, chunk_size)
                .map_err(|e| to_open_read(e, path)),
            _ => Err(OpenReadError::FileDoesNotExist(path.to_path_buf())),
        }
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        // `meta.json` is the commit-publish point: it must be durable before
        // this call returns, and it triggers Tantivy's watch callbacks. Other
        // atomic writes (e.g. `.managed.json`) are flushed durably by the
        // `sync_directory` Tantivy issues just before it writes `meta.json`.
        let is_meta = path == Path::new(META_FILENAME);
        self.inner.write_file(path, data, is_meta)?;
        if is_meta {
            // `broadcast` already spawned the callback thread — drop the handle.
            drop(self.inner.watches.broadcast());
        }
        Ok(())
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.inner.flush()
    }

    fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(self.inner.watches.subscribe(watch_callback))
    }
}
