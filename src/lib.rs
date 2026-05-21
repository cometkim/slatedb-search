//! # slatedb-search
//!
//! A [Tantivy](https://github.com/quickwit-oss/tantivy) [`Directory`] implementation
//! backed by [SlateDB](https://slatedb.io) — full-text search whose entire index
//! (segments, the document store, `meta.json`) lives in an object store.
//!
//! Tantivy's storage layer is the [`Directory`] trait. This crate implements it on top
//! of SlateDB's key/value API, so a normal Tantivy [`Index`] can index and search while
//! every byte is durably persisted to whatever object store SlateDB is pointed at
//! (S3, GCS, Azure, local disk, or in-memory for tests).
//!
//! [`Directory`]: tantivy::directory::Directory
//! [`Index`]: tantivy::Index
//!
//! ## Quick start
//!
//! ```no_run
//! use std::sync::Arc;
//! use slatedb_search::SlateDbDirectory;
//! use slatedb_search::object_store::memory::InMemory;
//! use tantivy::{Index, schema::{Schema, TEXT, STORED}};
//!
//! # fn main() -> std::io::Result<()> {
//! let store = Arc::new(InMemory::new());
//! let dir = SlateDbDirectory::open(store, "my-index")?;
//!
//! let mut schema = Schema::builder();
//! let title = schema.add_text_field("title", TEXT | STORED);
//! let index = Index::open_or_create(dir, schema.build()).unwrap();
//! # let _ = (title, index);
//! # Ok(())
//! # }
//! ```
//!
//! ## How it works
//!
//! Every index file is split into fixed-size **chunks** (256 KiB by default) stored under
//! `c/<path>/<index>` keys, with a small `m/<path>` metadata key recording the file's
//! length and chunk size. Range reads fetch only the chunks they touch, so memory stays
//! flat regardless of segment size. Tantivy's synchronous `Directory` API is bridged to
//! SlateDB's asynchronous API by a dedicated tokio runtime owned by the directory.
//!
//! See the crate README for the durability model and consistency guarantees.

mod directory;
mod error;
mod file_handle;
mod registry;
mod runtime;
mod storage;
mod writer;

pub use directory::{SlateDbDirectory, SlateDbDirectoryBuilder};

// Re-export the exact `object_store` and `bytes` versions SlateDB is built against, so
// callers construct object stores that are type-compatible with this crate's API.
pub use slatedb::bytes;
pub use slatedb::object_store;
/// SlateDB tuning knobs, accepted by [`SlateDbDirectoryBuilder::settings`].
pub use slatedb::Settings;
