//! Key encoding, the per-file metadata codec, chunk arithmetic, and the chunk cache.
//!
//! Every Tantivy file is stored in SlateDB as:
//!
//! ```text
//! m/<path>             -> metadata: [version u8][len u64 LE][chunk_size u32 LE]
//! c/<path>/<index>     -> chunk bytes (the final chunk may be short)
//! ```
//!
//! `<index>` is zero-padded to a fixed width so a key's lexicographic order
//! matches its numeric order.

use std::io;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use lru::LruCache;
use tantivy::directory::OwnedBytes;

/// Default chunk size: 256 KiB.
pub(crate) const DEFAULT_CHUNK_SIZE: u32 = 256 * 1024;

/// Default chunk-cache capacity in chunks (~64 MiB at the default chunk size).
pub(crate) const DEFAULT_CACHE_CAPACITY: usize = 256;

/// Key prefix for per-file metadata records.
const META_PREFIX: &[u8] = b"m/";
/// Key prefix for file content chunks.
const CONTENT_PREFIX: &[u8] = b"c/";
/// Width of the zero-padded decimal chunk index in a content key.
const INDEX_WIDTH: usize = 10;
/// Metadata-record version byte.
const META_VERSION: u8 = 1;
/// Encoded metadata length: version(1) + len(8) + chunk_size(4).
const META_LEN: usize = 13;

/// Decoded form of a `m/<path>` metadata record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileMeta {
    /// Total file length in bytes.
    pub len: u64,
    /// Chunk size this file was written with.
    pub chunk_size: u32,
}

/// The scan prefix enumerating every file's metadata record.
pub(crate) fn meta_scan_prefix() -> &'static [u8] {
    META_PREFIX
}

/// Encode the metadata key for `path`: `m/<path>`.
pub(crate) fn meta_key(path: &Path) -> Vec<u8> {
    let name = path.to_string_lossy();
    let mut key = Vec::with_capacity(META_PREFIX.len() + name.len());
    key.extend_from_slice(META_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key
}

/// Encode the content key for chunk `index` of `path`: `c/<path>/<index>`.
pub(crate) fn chunk_key(path: &Path, index: u64) -> Vec<u8> {
    let name = path.to_string_lossy();
    let mut key = Vec::with_capacity(CONTENT_PREFIX.len() + name.len() + 1 + INDEX_WIDTH);
    key.extend_from_slice(CONTENT_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key.push(b'/');
    key.extend_from_slice(format!("{index:0w$}", w = INDEX_WIDTH).as_bytes());
    key
}

/// Recover the file path from a metadata key produced by [`meta_key`].
pub(crate) fn path_from_meta_key(key: &[u8]) -> Option<PathBuf> {
    let rest = key.strip_prefix(META_PREFIX)?;
    Some(PathBuf::from(String::from_utf8_lossy(rest).into_owned()))
}

/// Encode a [`FileMeta`] into its fixed-size on-disk record.
pub(crate) fn encode_meta(meta: FileMeta) -> [u8; META_LEN] {
    let mut buf = [0u8; META_LEN];
    buf[0] = META_VERSION;
    buf[1..9].copy_from_slice(&meta.len.to_le_bytes());
    buf[9..13].copy_from_slice(&meta.chunk_size.to_le_bytes());
    buf
}

/// Decode a [`FileMeta`] from its on-disk record.
pub(crate) fn decode_meta(bytes: &[u8]) -> io::Result<FileMeta> {
    if bytes.len() != META_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("metadata record is {} bytes, expected {META_LEN}", bytes.len()),
        ));
    }
    if bytes[0] != META_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported metadata version {}", bytes[0]),
        ));
    }
    let len = u64::from_le_bytes(bytes[1..9].try_into().unwrap());
    let chunk_size = u32::from_le_bytes(bytes[9..13].try_into().unwrap());
    if chunk_size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "metadata records a zero chunk size",
        ));
    }
    Ok(FileMeta { len, chunk_size })
}

/// Number of chunks needed to store `len` bytes at `chunk_size`.
pub(crate) fn num_chunks(len: u64, chunk_size: u32) -> u64 {
    len.div_ceil(chunk_size as u64)
}

/// Inclusive `(first, last)` chunk indices overlapping a non-empty byte `range`.
///
/// Returns `None` for an empty range.
pub(crate) fn chunk_span(range: &Range<usize>, chunk_size: u32) -> Option<(u64, u64)> {
    if range.start >= range.end {
        return None;
    }
    let cs = chunk_size as u64;
    let first = range.start as u64 / cs;
    let last = (range.end as u64 - 1) / cs;
    Some((first, last))
}

/// A bounded LRU cache of decoded file chunks, shared by every file handle.
///
/// Keeping it bounded is what makes memory use flat regardless of index size;
/// cache hits also return without crossing the async bridge.
pub(crate) struct ChunkCache {
    inner: Option<Mutex<LruCache<(PathBuf, u64), OwnedBytes>>>,
}

impl ChunkCache {
    /// Create a cache holding at most `capacity` chunks. `capacity == 0` disables caching.
    pub(crate) fn new(capacity: usize) -> Self {
        let inner = NonZeroUsize::new(capacity).map(|cap| Mutex::new(LruCache::new(cap)));
        ChunkCache { inner }
    }

    /// Look up a cached chunk, refreshing its recency on a hit.
    pub(crate) fn get(&self, path: &Path, index: u64) -> Option<OwnedBytes> {
        let mutex = self.inner.as_ref()?;
        let mut cache = mutex.lock().unwrap();
        cache.get(&(path.to_path_buf(), index)).cloned()
    }

    /// Insert a chunk into the cache.
    pub(crate) fn put(&self, path: &Path, index: u64, bytes: OwnedBytes) {
        if let Some(mutex) = self.inner.as_ref() {
            mutex.lock().unwrap().put((path.to_path_buf(), index), bytes);
        }
    }

    /// Drop every cached chunk in `indices` for `path` — called when a file is
    /// rewritten or deleted.
    pub(crate) fn invalidate(&self, path: &Path, indices: Range<u64>) {
        if let Some(mutex) = self.inner.as_ref() {
            let mut cache = mutex.lock().unwrap();
            for index in indices {
                cache.pop(&(path.to_path_buf(), index));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_codec_round_trip() {
        let meta = FileMeta { len: 1_234_567, chunk_size: DEFAULT_CHUNK_SIZE };
        assert_eq!(decode_meta(&encode_meta(meta)).unwrap(), meta);
    }

    #[test]
    fn decode_meta_rejects_bad_records() {
        assert!(decode_meta(&[]).is_err());
        assert!(decode_meta(&[0u8; 13]).is_err()); // version 0
        let mut zero_cs = encode_meta(FileMeta { len: 10, chunk_size: 1 });
        zero_cs[9..13].copy_from_slice(&0u32.to_le_bytes());
        assert!(decode_meta(&zero_cs).is_err());
    }

    #[test]
    fn keys_round_trip() {
        let path = Path::new("abc123.idx");
        assert_eq!(path_from_meta_key(&meta_key(path)).as_deref(), Some(path));
        let key = chunk_key(path, 42);
        assert!(key.starts_with(b"c/abc123.idx/"));
        assert!(key.ends_with(b"0000000042"));
    }

    #[test]
    fn chunk_keys_sort_numerically() {
        let path = Path::new("seg.store");
        assert!(chunk_key(path, 9) < chunk_key(path, 10));
        assert!(chunk_key(path, 99) < chunk_key(path, 100));
    }

    #[test]
    fn num_chunks_is_ceil_division() {
        assert_eq!(num_chunks(0, 100), 0);
        assert_eq!(num_chunks(1, 100), 1);
        assert_eq!(num_chunks(100, 100), 1);
        assert_eq!(num_chunks(101, 100), 2);
        assert_eq!(num_chunks(250, 100), 3);
    }

    #[test]
    fn chunk_span_covers_the_right_chunks() {
        assert_eq!(chunk_span(&(0..0), 100), None);
        assert_eq!(chunk_span(&(5..5), 100), None);
        assert_eq!(chunk_span(&(0..1), 100), Some((0, 0)));
        assert_eq!(chunk_span(&(0..100), 100), Some((0, 0)));
        assert_eq!(chunk_span(&(0..101), 100), Some((0, 1)));
        assert_eq!(chunk_span(&(99..100), 100), Some((0, 0)));
        assert_eq!(chunk_span(&(100..200), 100), Some((1, 1)));
        assert_eq!(chunk_span(&(50..350), 100), Some((0, 3)));
    }
}
