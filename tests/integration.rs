//! End-to-end and directory-contract tests for `slatedb-search`.

use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use slatedb_search::SlateDbDirectory;
use slatedb_search::object_store::local::LocalFileSystem;
use slatedb_search::object_store::memory::InMemory;
use tantivy::collector::TopDocs;
use tantivy::directory::{Directory, TerminatingWrite, WatchCallback};
use tantivy::query::QueryParser;
use tantivy::schema::{Field, STORED, Schema, TEXT, Value};
use tantivy::{Index, IndexWriter, TantivyDocument, doc};

/// A directory backed by a fresh in-memory object store.
fn in_memory_dir() -> SlateDbDirectory {
    SlateDbDirectory::open(Arc::new(InMemory::new()), "idx").unwrap()
}

/// A small two-field schema plus its `(title, body)` fields.
fn book_schema() -> (Schema, Field, Field) {
    let mut builder = Schema::builder();
    let title = builder.add_text_field("title", TEXT | STORED);
    let body = builder.add_text_field("body", TEXT);
    (builder.build(), title, body)
}

/// Block until `cond` holds, or panic after five seconds.
fn wait_until(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("condition was not met within the timeout");
}

#[test]
fn index_search_roundtrip() {
    let (schema, title, body) = book_schema();
    let index = Index::open_or_create(in_memory_dir(), schema).unwrap();

    let mut writer: IndexWriter = index.writer(15_000_000).unwrap();
    writer
        .add_document(doc!(title => "Rust in Action", body => "systems programming in rust"))
        .unwrap();
    writer
        .add_document(doc!(title => "Search Engines", body => "full text search with tantivy"))
        .unwrap();
    writer.commit().unwrap();

    let searcher = index.reader().unwrap().searcher();
    assert_eq!(searcher.num_docs(), 2);

    let parser = QueryParser::for_index(&index, vec![title, body]);
    let hits = searcher
        .search(
            &parser.parse_query("tantivy").unwrap(),
            &TopDocs::with_limit(10).order_by_score(),
        )
        .unwrap();
    assert_eq!(hits.len(), 1);

    let retrieved: TantivyDocument = searcher.doc(hits[0].1).unwrap();
    assert_eq!(
        retrieved.get_first(title).and_then(|v| v.as_str()),
        Some("Search Engines"),
    );
}

#[test]
fn index_persists_across_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let (schema, title, body) = book_schema();

    // Write an index, then drop everything so the backend shuts down.
    {
        let store = Arc::new(LocalFileSystem::new_with_prefix(temp.path()).unwrap());
        let index = Index::open_or_create(
            SlateDbDirectory::open(store, "idx").unwrap(),
            schema.clone(),
        )
        .unwrap();
        let mut writer: IndexWriter = index.writer(15_000_000).unwrap();
        writer
            .add_document(doc!(title => "Persisted", body => "durable on object storage"))
            .unwrap();
        writer
            .add_document(doc!(title => "Reopened", body => "survives a process restart"))
            .unwrap();
        writer.commit().unwrap();
    }

    // Reopen the same object-store location with a brand-new directory.
    let store = Arc::new(LocalFileSystem::new_with_prefix(temp.path()).unwrap());
    let index = Index::open(SlateDbDirectory::open(store, "idx").unwrap()).unwrap();
    let searcher = index.reader().unwrap().searcher();
    assert_eq!(searcher.num_docs(), 2);

    let parser = QueryParser::for_index(&index, vec![title, body]);
    let hits = searcher
        .search(
            &parser.parse_query("durable").unwrap(),
            &TopDocs::with_limit(10).order_by_score(),
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
}

#[test]
fn directory_contract() {
    let dir = in_memory_dir();
    let path = Path::new("hello.txt");

    // A missing file is reported as missing by every accessor.
    assert!(!dir.exists(path).unwrap());
    assert!(dir.get_file_handle(path).is_err());
    assert!(dir.atomic_read(path).is_err());
    assert!(dir.delete(path).is_err());

    // open_write -> write -> terminate makes the file readable.
    let mut writer = dir.open_write(path).unwrap();
    writer.write_all(b"hello slatedb").unwrap();
    writer.terminate().unwrap();

    assert!(dir.exists(path).unwrap());
    let handle = dir.get_file_handle(path).unwrap();
    assert_eq!(handle.len(), 13);
    assert_eq!(&handle.read_bytes(0..13).unwrap()[..], b"hello slatedb");
    assert_eq!(&handle.read_bytes(6..13).unwrap()[..], b"slatedb");
    assert_eq!(&handle.read_bytes(0..0).unwrap()[..], b"");

    // A WORM directory rejects a second writer for the same path.
    assert!(dir.open_write(path).is_err());

    // atomic_write / atomic_read round-trip.
    let meta = Path::new("meta.json");
    dir.atomic_write(meta, b"{\"opstamp\":1}").unwrap();
    assert_eq!(dir.atomic_read(meta).unwrap(), b"{\"opstamp\":1}");

    // delete removes the file; deleting again errors.
    dir.delete(path).unwrap();
    assert!(!dir.exists(path).unwrap());
    assert!(dir.delete(path).is_err());
}

#[test]
fn reads_span_chunk_boundaries() {
    // A deliberately tiny chunk size stresses the chunk arithmetic.
    let dir = SlateDbDirectory::builder(Arc::new(InMemory::new()), "idx")
        .chunk_size(64)
        .open()
        .unwrap();
    let path = Path::new("big.bin");
    let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();

    let mut writer = dir.open_write(path).unwrap();
    writer.write_all(&data).unwrap();
    writer.terminate().unwrap();

    let handle = dir.get_file_handle(path).unwrap();
    assert_eq!(handle.len(), 1000);

    let ranges = [
        0..1000, // whole file, many chunks
        0..1,    // first byte
        999..1000, // last byte
        0..64,   // exactly the first chunk
        64..128, // exactly the second chunk
        60..70,  // straddles a chunk boundary
        50..350, // spans several chunks
        512..512, // empty range
        7..993,  // partial first and last chunk
    ];
    for range in ranges {
        let got = handle.read_bytes(range.clone()).unwrap();
        assert_eq!(&got[..], &data[range.clone()], "mismatch for range {range:?}");
    }

    // Reading past the end is an error, not a panic.
    assert!(handle.read_bytes(990..1001).is_err());
}

#[test]
fn atomic_write_handles_multi_chunk_payloads() {
    let dir = SlateDbDirectory::builder(Arc::new(InMemory::new()), "idx")
        .chunk_size(100)
        .open()
        .unwrap();
    let path = Path::new("meta.json");

    // Larger than one chunk, then smaller — exercises surplus-chunk cleanup.
    let big = vec![7u8; 350];
    dir.atomic_write(path, &big).unwrap();
    assert_eq!(dir.atomic_read(path).unwrap(), big);

    let small = vec![9u8; 20];
    dir.atomic_write(path, &small).unwrap();
    assert_eq!(dir.atomic_read(path).unwrap(), small);
}

#[test]
fn watch_fires_only_on_meta_json() {
    let dir = in_memory_dir();
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_for_cb = Arc::clone(&counter);
    let _handle = dir
        .watch(WatchCallback::new(move || {
            counter_for_cb.fetch_add(1, Ordering::SeqCst);
        }))
        .unwrap();

    // Writing some other file must not trigger the watch.
    dir.atomic_write(Path::new("other.json"), b"{}").unwrap();
    // Writing meta.json must.
    dir.atomic_write(Path::new("meta.json"), b"{}").unwrap();

    wait_until(|| counter.load(Ordering::SeqCst) == 1);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

#[test]
fn second_index_writer_is_rejected() {
    let (schema, _title, _body) = book_schema();
    let index = Index::open_or_create(in_memory_dir(), schema).unwrap();

    let _writer: IndexWriter = index.writer(15_000_000).unwrap();
    // The non-blocking index-writer lock is held; a second writer must fail.
    let second = index.writer::<TantivyDocument>(15_000_000);
    assert!(second.is_err());
}

#[test]
fn reader_reloads_after_commit() {
    let (schema, title, body) = book_schema();
    let index = Index::open_or_create(in_memory_dir(), schema).unwrap();
    // The default reload policy watches meta.json for commits.
    let reader = index.reader().unwrap();
    let mut writer: IndexWriter = index.writer(15_000_000).unwrap();

    writer
        .add_document(doc!(title => "first", body => "alpha"))
        .unwrap();
    writer.commit().unwrap();
    wait_until(|| reader.searcher().num_docs() == 1);

    writer
        .add_document(doc!(title => "second", body => "beta"))
        .unwrap();
    writer.commit().unwrap();
    wait_until(|| reader.searcher().num_docs() == 2);
}

#[tokio::test]
async fn usable_from_within_a_tokio_runtime() {
    // The synchronous directory API must work even when called from inside a
    // caller's own tokio runtime, without deadlocking the async/sync bridge.
    let (schema, title, body) = book_schema();
    let index = Index::open_or_create(in_memory_dir(), schema).unwrap();

    let mut writer: IndexWriter = index.writer(15_000_000).unwrap();
    writer
        .add_document(doc!(title => "async", body => "indexed from a tokio task"))
        .unwrap();
    writer.commit().unwrap();

    let searcher = index.reader().unwrap().searcher();
    assert_eq!(searcher.num_docs(), 1);
    let parser = QueryParser::for_index(&index, vec![title, body]);
    let hits = searcher
        .search(
            &parser.parse_query("tokio").unwrap(),
            &TopDocs::with_limit(10).order_by_score(),
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
}
