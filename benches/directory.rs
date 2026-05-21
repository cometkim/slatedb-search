//! Criterion benchmarks for the SlateDB-backed Tantivy directory.
//!
//! Run with `cargo bench`. All benchmarks use an in-memory object store so they
//! measure the directory, chunking, async bridge, and Tantivy itself — not disk.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use slatedb_search::SlateDbDirectory;
use slatedb_search::object_store::memory::InMemory;
use tantivy::collector::TopDocs;
use tantivy::directory::Directory;
use tantivy::query::QueryParser;
use tantivy::schema::{Field, STORED, Schema, TEXT};
use tantivy::{Index, IndexWriter, doc};

/// Filler text reused as document bodies; contains the benchmarked query terms.
const SAMPLE_TEXT: &str = "lorem ipsum dolor sit amet consectetur adipiscing elit sed do \
eiusmod tempor incididunt ut labore et dolore magna aliqua ut enim ad minim veniam quis";

/// Vocabulary size for the synthetic search corpus (`term0`..`term1999`).
const VOCAB_SIZE: u64 = 2_000;
/// Number of words in each synthetic document body.
const WORDS_PER_DOC: usize = 40;

/// A two-field schema plus its `(title, body)` fields.
fn bench_schema() -> (Schema, Field, Field) {
    let mut builder = Schema::builder();
    let title = builder.add_text_field("title", TEXT | STORED);
    let body = builder.add_text_field("body", TEXT);
    (builder.build(), title, body)
}

/// `read_bytes` on the chunked read path: cached vs uncached, single vs multi-chunk.
fn bench_read_bytes(c: &mut Criterion) {
    let data: Vec<u8> = (0..4 * 1024 * 1024).map(|i| i as u8).collect();
    let path = Path::new("data.bin");

    let cached = SlateDbDirectory::open(Arc::new(InMemory::new()), "bench").unwrap();
    cached.atomic_write(path, &data).unwrap();
    let cached_handle = cached.get_file_handle(path).unwrap();

    let uncached = SlateDbDirectory::builder(Arc::new(InMemory::new()), "bench")
        .chunk_cache_capacity(0)
        .open()
        .unwrap();
    uncached.atomic_write(path, &data).unwrap();
    let uncached_handle = uncached.get_file_handle(path).unwrap();

    let mut group = c.benchmark_group("read_bytes");

    // A 4 KiB read fully inside one 256 KiB chunk.
    group.throughput(Throughput::Bytes(4096));
    group.bench_function("4KiB_within_chunk_cached", |b| {
        b.iter(|| cached_handle.read_bytes(1_000_000..1_004_096).unwrap())
    });
    group.bench_function("4KiB_within_chunk_uncached", |b| {
        b.iter(|| uncached_handle.read_bytes(1_000_000..1_004_096).unwrap())
    });

    // A 1 MiB read spanning four chunks (exercises the gather path).
    group.throughput(Throughput::Bytes(1024 * 1024));
    group.bench_function("1MiB_across_chunks_cached", |b| {
        b.iter(|| cached_handle.read_bytes(0..1024 * 1024).unwrap())
    });
    group.bench_function("1MiB_across_chunks_uncached", |b| {
        b.iter(|| uncached_handle.read_bytes(0..1024 * 1024).unwrap())
    });

    group.finish();
}

/// `atomic_write`: chunk a payload, persist it, and flush durably.
fn bench_atomic_write(c: &mut Criterion) {
    let dir = SlateDbDirectory::open(Arc::new(InMemory::new()), "bench").unwrap();
    let path = Path::new("w.bin");
    let mut group = c.benchmark_group("atomic_write");

    for &size in &[64 * 1024usize, 1024 * 1024] {
        let data = vec![0xABu8; size];
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_function(format!("{}KiB", size / 1024), |b| {
            b.iter(|| dir.atomic_write(path, &data).unwrap());
        });
    }
    group.finish();
}

/// End-to-end: add 1,000 documents to a fresh index and commit.
fn bench_indexing(c: &mut Criterion) {
    const DOCS: usize = 1_000;
    let mut group = c.benchmark_group("indexing");
    group.throughput(Throughput::Elements(DOCS as u64));
    group.sample_size(10);
    group.bench_function("index_1000_docs", |b| {
        b.iter_batched(
            || {
                let (schema, title, body) = bench_schema();
                let dir = SlateDbDirectory::open(Arc::new(InMemory::new()), "bench").unwrap();
                let index = Index::open_or_create(dir, schema).unwrap();
                let writer: IndexWriter = index.writer(50_000_000).unwrap();
                (writer, title, body)
            },
            |(mut writer, title, body)| {
                for i in 0..DOCS {
                    writer
                        .add_document(doc!(
                            title => format!("document {i}"),
                            body => SAMPLE_TEXT,
                        ))
                        .unwrap();
                }
                writer.commit().unwrap();
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

/// A tiny xorshift PRNG — deterministic, dependency-free corpus generation.
fn xorshift(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Deterministic document body: `WORDS_PER_DOC` words drawn from a fixed
/// vocabulary, so the inverted index has realistic term and posting-list variety.
fn document_body(doc_id: u64) -> String {
    let mut state = doc_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut body = String::with_capacity(WORDS_PER_DOC * 9);
    for word in 0..WORDS_PER_DOC {
        if word > 0 {
            body.push(' ');
        }
        let term = xorshift(&mut state) % VOCAB_SIZE;
        write!(body, "term{term}").unwrap();
    }
    body
}

/// Build an `n`-document index over a fresh in-memory store, returning both so
/// the caller can run warm queries against the `Index` and cold queries by
/// reopening the store.
fn build_index(n: usize) -> (Index, Arc<InMemory>) {
    let store = Arc::new(InMemory::new());
    let (schema, title, body) = bench_schema();
    let directory = SlateDbDirectory::open(store.clone(), "bench").unwrap();
    let index = Index::open_or_create(directory, schema).unwrap();
    {
        let mut writer: IndexWriter = index.writer(50_000_000).unwrap();
        for i in 0..n {
            writer
                .add_document(doc!(
                    title => format!("document {i}"),
                    body => document_body(i as u64),
                ))
                .unwrap();
        }
        writer.commit().unwrap();
    }
    (index, store)
}

/// The `body` field of an index built by [`build_index`].
fn body_field(index: &Index) -> Field {
    index.schema().get_field("body").unwrap()
}

/// Full-text search latency: warm-cache queries at two index sizes and three
/// query shapes, plus a cold-cache query against a freshly opened directory.
fn bench_search(c: &mut Criterion) {
    let top10 = || TopDocs::with_limit(10).order_by_score();

    let (index_10k, _store_10k) = build_index(10_000);
    let (index_100k, _store_100k) = build_index(100_000);
    let searcher_10k = index_10k.reader().unwrap().searcher();
    let searcher_100k = index_100k.reader().unwrap().searcher();

    let parser_10k = QueryParser::for_index(&index_10k, vec![body_field(&index_10k)]);
    let parser_100k = QueryParser::for_index(&index_100k, vec![body_field(&index_100k)]);
    let single_10k = parser_10k.parse_query("term7").unwrap();
    let single_100k = parser_100k.parse_query("term7").unwrap();
    let or_100k = parser_100k.parse_query("term7 term42 term99").unwrap();
    let phrase_100k = parser_100k.parse_query("\"term7 term42\"").unwrap();

    // Warm cache: the steady-state query latency of a running service.
    let mut warm = c.benchmark_group("search_warm");
    warm.bench_function("10k_single_term", |b| {
        b.iter(|| searcher_10k.search(&single_10k, &top10()).unwrap());
    });
    warm.bench_function("100k_single_term", |b| {
        b.iter(|| searcher_100k.search(&single_100k, &top10()).unwrap());
    });
    warm.bench_function("100k_or_3_terms", |b| {
        b.iter(|| searcher_100k.search(&or_100k, &top10()).unwrap());
    });
    warm.bench_function("100k_phrase_2_terms", |b| {
        b.iter(|| searcher_100k.search(&phrase_100k, &top10()).unwrap());
    });
    warm.finish();

    // Cold cache: a directory opened fresh for every iteration, so each query
    // pays the full cost of pulling the term dictionary and postings out of
    // SlateDB through the async bridge (the "first query after open" case).
    let cold_store = {
        let (index, store) = build_index(100_000);
        drop(index); // close the building database; keep only its data
        store
    };
    let mut cold = c.benchmark_group("search_cold");
    cold.sample_size(10);
    cold.measurement_time(Duration::from_secs(4));
    cold.bench_function("100k_single_term", |b| {
        b.iter_batched(
            || {
                let directory = SlateDbDirectory::open(cold_store.clone(), "bench").unwrap();
                let index = Index::open(directory).unwrap();
                let searcher = index.reader().unwrap().searcher();
                let query = QueryParser::for_index(&index, vec![body_field(&index)])
                    .parse_query("term7")
                    .unwrap();
                (searcher, query)
            },
            |(searcher, query)| {
                searcher
                    .search(&query, &TopDocs::with_limit(10).order_by_score())
                    .unwrap()
            },
            BatchSize::PerIteration,
        );
    });
    cold.finish();
}

criterion_group!(
    benches,
    bench_read_bytes,
    bench_atomic_write,
    bench_indexing,
    bench_search,
);
criterion_main!(benches);
