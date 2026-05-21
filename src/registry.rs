//! The in-memory file registry.
//!
//! SlateDB is the durable backing store; this registry mirrors it so that
//! `exists`, length lookups, and write-once (`FileAlreadyExists`) checks need no
//! I/O. It is rebuilt on open by scanning the persisted metadata records, and
//! also holds purely in-memory lock markers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

/// What the registry knows about a path.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RegEntry {
    /// A content file persisted to SlateDB.
    File {
        /// File length in bytes.
        len: u64,
        /// Chunk size the file was written with.
        chunk_size: u32,
    },
    /// A process-local lock file. Never persisted — a crash clears it.
    Lock,
}

/// Authoritative in-memory map of virtual file paths to their state.
#[derive(Default)]
pub(crate) struct Registry {
    map: RwLock<HashMap<PathBuf, RegEntry>>,
}

impl Registry {
    /// Create an empty registry.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Bulk-insert file entries — used to rebuild the registry on open.
    pub(crate) fn load_files(&self, files: impl IntoIterator<Item = (PathBuf, u64, u32)>) {
        let mut map = self.map.write().unwrap();
        for (path, len, chunk_size) in files {
            map.insert(path, RegEntry::File { len, chunk_size });
        }
    }

    /// Look up the entry for `path`.
    pub(crate) fn get(&self, path: &Path) -> Option<RegEntry> {
        self.map.read().unwrap().get(path).copied()
    }

    /// Whether `path` exists as either a file or a held lock.
    pub(crate) fn contains(&self, path: &Path) -> bool {
        self.map.read().unwrap().contains_key(path)
    }

    /// Insert an empty file entry. Returns `true` if `path` already existed.
    pub(crate) fn insert_empty_file(&self, path: &Path, chunk_size: u32) -> bool {
        let mut map = self.map.write().unwrap();
        if map.contains_key(path) {
            return true;
        }
        map.insert(path.to_path_buf(), RegEntry::File { len: 0, chunk_size });
        false
    }

    /// Insert a lock marker. Returns `true` if the lock was already held.
    pub(crate) fn insert_lock(&self, path: &Path) -> bool {
        let mut map = self.map.write().unwrap();
        if map.contains_key(path) {
            return true;
        }
        map.insert(path.to_path_buf(), RegEntry::Lock);
        false
    }

    /// Record the final length of a written file (upsert).
    pub(crate) fn set_file(&self, path: &Path, len: u64, chunk_size: u32) {
        self.map
            .write()
            .unwrap()
            .insert(path.to_path_buf(), RegEntry::File { len, chunk_size });
    }

    /// Remove an entry, returning whatever was there.
    pub(crate) fn remove(&self, path: &Path) -> Option<RegEntry> {
        self.map.write().unwrap().remove(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_empty_file_reports_pre_existing() {
        let reg = Registry::new();
        assert!(!reg.insert_empty_file(Path::new("a"), 64));
        assert!(reg.insert_empty_file(Path::new("a"), 64));
        assert!(reg.contains(Path::new("a")));
    }

    #[test]
    fn locks_and_files_remove_independently() {
        let reg = Registry::new();
        assert!(!reg.insert_lock(Path::new(".x.lock")));
        assert!(reg.insert_lock(Path::new(".x.lock")));
        assert!(matches!(reg.remove(Path::new(".x.lock")), Some(RegEntry::Lock)));
        assert!(reg.remove(Path::new(".x.lock")).is_none());
    }

    #[test]
    fn set_file_upserts_length() {
        let reg = Registry::new();
        reg.set_file(Path::new("seg.idx"), 4096, 256);
        match reg.get(Path::new("seg.idx")) {
            Some(RegEntry::File { len, chunk_size }) => {
                assert_eq!((len, chunk_size), (4096, 256));
            }
            other => panic!("expected a file entry, got {other:?}"),
        }
    }

    #[test]
    fn load_files_populates_the_registry() {
        let reg = Registry::new();
        reg.load_files([
            (PathBuf::from("a"), 1, 64),
            (PathBuf::from("b"), 2, 64),
        ]);
        assert!(reg.contains(Path::new("a")));
        assert!(reg.contains(Path::new("b")));
    }
}
