# slatedb-search

A [Tantivy](https://github.com/quickwit-oss/tantivy) `Directory` backed by
[SlateDB](https://slatedb.io) — full-text search whose entire index lives in an
object store.

Tantivy is a Lucene-class full-text search library. SlateDB is an embedded
LSM key-value store that persists everything to object storage (S3, GCS, Azure,
local disk, or in-memory). `slatedb-search` implements Tantivy's storage
abstraction — the `Directory` trait — on top of SlateDB's key-value API. A
normal Tantivy `Index` then indexes and searches as usual, while every byte it
writes (segments, the document store, `meta.json`) is durably persisted through
SlateDB.

```
   Tantivy Index  ──uses──▶  Directory trait  ──implemented by──▶  SlateDbDirectory
                                                                         │
                                                                   SlateDB (LSM)
                                                                         │
                                                              object store / disk
```

## Quick start

```toml
[dependencies]
slatedb-search = "0.1"
tantivy = "0.26"
anyhow = "1"
```

```rust
use std::sync::Arc;

use slatedb_search::SlateDbDirectory;
use slatedb_search::object_store::memory::InMemory;
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{Schema, STORED, TEXT};
use tantivy::{Index, IndexWriter, doc};

fn main() -> anyhow::Result<()> {
    // Any `object_store` backend works; `InMemory` keeps this self-contained.
    let store = Arc::new(InMemory::new());

    let mut schema = Schema::builder();
    let title = schema.add_text_field("title", TEXT | STORED);
    let body = schema.add_text_field("body", TEXT);
    let schema = schema.build();

    // The SlateDB-backed directory — hand it to Tantivy like any other directory.
    let directory = SlateDbDirectory::open(store, "my-index")?;
    let index = Index::open_or_create(directory, schema)?;

    let mut writer: IndexWriter = index.writer(50_000_000)?;
    writer.add_document(doc!(
        title => "SlateDB",
        body => "An embedded storage engine built on object storage.",
    ))?;
    writer.commit()?;

    let searcher = index.reader()?.searcher();
    let parser = QueryParser::for_index(&index, vec![title, body]);
    let query = parser.parse_query("object storage")?;
    let hits = searcher.search(&query, &TopDocs::with_limit(10).order_by_score())?;
    println!("{} hit(s)", hits.len());
    Ok(())
}
```

The crate re-exports the exact `object_store` and `bytes` versions SlateDB is
built against, as `slatedb_search::object_store` and `slatedb_search::bytes` — use
them to construct your object store so the types stay compatible.

## How it works

### Chunked storage layout

Every Tantivy file is split into fixed-size **chunks** (256 KiB by default) and
stored under two key namespaces in SlateDB:

```
SlateDB key                value
─────────────────────────  ─────────────────────────────
m/<path>                   metadata: version, length, chunk size
c/<path>/0000000000        chunk 0
c/<path>/0000000001        chunk 1
c/<path>/0000000002        chunk 2 (final chunk, may be short)
```

A range read fetches only the chunks it overlaps, so memory use stays flat
regardless of how large a segment file grows. A bounded LRU cache keeps hot
chunks resident and lets repeated reads skip the database entirely.

### Synchronous trait, asynchronous database

Tantivy's `Directory` trait is synchronous; SlateDB's API is asynchronous. The
directory owns a dedicated multi-threaded tokio runtime on its own OS thread.
Synchronous directory methods dispatch futures onto it and block on a channel.
This works from ordinary synchronous code, from Tantivy's own merge threads, and
from inside a caller's `#[tokio::main]` — the calling thread only ever parks on a
channel while the work runs on the directory's runtime.

### In-memory registry

An in-memory registry mirrors which files exist and how long they are, rebuilt
on open by scanning the small `m/<path>` metadata records. `exists` checks and
file-length lookups therefore need no I/O.

## Durability & consistency

- **Commits are durable.** Tantivy writes all segment files, then calls
  `sync_directory()`, then atomically writes `meta.json`. `slatedb-search` buffers
  segment writes and flushes the whole commit to object storage at that
  boundary, so a crash either loses an entire commit or none of it — never a
  torn index.
- **Single writer.** SlateDB is single-writer; use one `SlateDbDirectory` per
  index path per process. Concurrent writers are prevented by SlateDB's epoch
  fencing.
- **Reader reload.** Writing `meta.json` triggers Tantivy's watch callbacks, so
  an `IndexReader` with the default reload policy picks up new commits within
  the same process.

## Configuration

```rust
use slatedb_search::SlateDbDirectory;

let directory = SlateDbDirectory::builder(store, "my-index")
    .chunk_size(256 * 1024)        // bytes per chunk (default: 256 KiB)
    .chunk_cache_capacity(256)     // cached chunks; 0 disables the cache
    .settings(slatedb_search::Settings::default()) // SlateDB tuning
    .open()?;
```

## Examples

```sh
# Library walkthrough: build an index, run queries.
cargo run --example basic_search

# A command-line search engine over a folder of .txt/.md files.
cargo run --example cli -- index  ./docs ./my-db
cargo run --example cli -- search ./my-db  object storage
```

## Benchmarks

A [Criterion](https://github.com/bheisler/criterion.rs) suite in `benches/`
covers the directory's hot paths — chunked `read_bytes` (cached vs. uncached),
`atomic_write`, end-to-end indexing, and full-text search (warm vs. cold cache,
several index sizes and query shapes):

```sh
cargo bench
```

All benchmarks run against an in-memory object store, so they measure the
directory, chunking, async bridge, and Tantivy itself rather than disk.

Representative full-text search latency (Apple Silicon, in-memory store, a
synthetic 2,000-term corpus — numbers are machine-specific):

| Query                        | Index      | Latency  |
|------------------------------|------------|----------|
| single term                  | 10K docs   | ~2.6 µs  |
| single term                  | 100K docs  | ~12 µs   |
| phrase (2 terms)             | 100K docs  | ~33 µs   |
| boolean OR (3 terms)         | 100K docs  | ~88 µs   |
| single term, **cold cache**  | 100K docs  | ~0.8 ms  |

Warm queries hit the chunk cache. A *cold* query — the first one after an index
is opened — instead pays to pull the term dictionary and postings out of SlateDB
through the async bridge: a one-time penalty of roughly 60× before the cache
fills, after which queries settle at the warm latency.

## Testing against real object storage

The benchmarks above run against an in-memory store, so they deliberately do
*not* capture object-storage latency. `docker/compose.yml` stands up a real test
environment for that:

- **[RustFS](https://github.com/rustfs/rustfs)** — an S3-compatible object store,
  the actual backend under test.
- **[Toxiproxy](https://github.com/Shopify/toxiproxy)** — sits in front of RustFS
  so the benchmark can inject realistic S3 round-trip latency.

```sh
bash scripts/s3-bench.sh
```

This brings up the stack and runs `examples/s3_bench.rs` — index a corpus,
reopen the index cold, and query it — at several injected-latency levels. Tear
the stack down afterwards with `docker compose -f docker/compose.yml down -v`.

Representative results (2,000-document index; Toxiproxy-simulated latency on
localhost RustFS, Apple Silicon — illustrative, not a substitute for testing
against your own object store):

| Added latency | index + commit | reopen (cold) | search (cold) | search (warm) |
|---------------|----------------|---------------|---------------|---------------|
| none          | 160 ms         | 135 ms        | 44 µs         | ~2 µs         |
| +30 ms RTT    | 896 ms         | 1.6 s         | 184 µs        | ~12 µs        |
| +80 ms RTT    | 2.0 s          | 3.6 s         | 204 µs        | ~12 µs        |

The shape of the result matters more than the absolute numbers: **object-storage
latency lands on *opening* the index, not on *querying* it.** A cold reopen is
~45 serial round-trips (SlateDB startup, the metadata scan, and Tantivy
segment-reader construction), so at +80 ms RTT it costs ~3.6 s. But once open,
search runs from the warmed chunk cache — sub-millisecond cold, microseconds
warm, almost independent of latency. Indexing cost is likewise a near-fixed
number of round-trips per commit, so larger write batches amortize it well
(20,000 documents commit in roughly the same wall time as 2,000).

The takeaway for deployment: keep the directory open in a long-lived process, or
warm it at startup — a cold-open-per-request model pays the round-trip tax every
time.

## Limitations

- **Cold open is round-trip-bound.** Opening an index performs many *serial*
  object-storage reads (see above). On a high-latency store this is the dominant
  cost; async/concurrent prefetch on the open path is the natural future work.
- **Buffered writes.** A file is buffered in memory before being chunked on
  `terminate`, so peak write memory is roughly one file. Read memory is already
  flat. Streaming writes are possible future work.
- **One writer per path per process.** Tantivy's in-process lock plus SlateDB's
  cross-process epoch fencing enforce this.
- **In-process watch.** Reader auto-reload works within a process; a separate
  read-only process should use `ReloadPolicy::Manual`.

## Assessment

A candid evaluation, since the architecture has real trade-offs worth stating
plainly.

**What this is.** `slatedb-search` is a *storage adapter* — a Tantivy `Directory` —
not a search engine in its own right. Tantivy does the indexing and querying;
this crate gives it durable, object-storage-backed storage. It is a single
library, not a distributed system.

**The core trade-off.** Tantivy's storage is immutable, write-once segment
files. SlateDB is an LSM-tree built for mutable key/value workloads. Nesting one
in the other is a deliberate mismatch: SlateDB compacts — and therefore
rewrites — index data that Tantivy never mutates, and reads pass through two
layers of object-storage indirection (Tantivy file → chunk → SlateDB key → SST →
object). SlateDB does earn part of its place — it packs Tantivy's many small
commit files into few objects (small objects are costly on S3) and hands the
crate durability, atomic commits, caching, and single-writer fencing for free.
But the purpose-built design for object-storage search — one segment per object,
range reads, and a query-time warmup that prefetches exactly the byte ranges a
query needs — is what [Quickwit](https://github.com/quickwit-oss/quickwit) does,
and it avoids the LSM layer entirely.

**The open path is serial.** Reads cross a synchronous bridge, one chunk at a
time, with no prefetch. The RustFS test above makes the consequence concrete:
opening an index cold is ~45 *serial* object-storage round-trips. Querying, once
open, is fast — but Quickwit's whole architecture (async reads, warmup, batched
concurrent fetch) exists to solve exactly the serial-round-trip problem, and
`read_bytes_async` is left unimplemented here.

**Versus Quickwit / GreptimeDB.** Those are production, distributed systems —
control plane, query planning, aggregations, separated compute. Quickwit is
purpose-built for object-storage search; GreptimeDB embeds Tantivy as one index
type inside its own object-storage engine. Measured against "search over object
storage at scale," this crate is a single-node component with a naive read path
and an LSM it does not strictly need — it is not a foundation for that.

**Where it does fit.** As an *embedded*, single-node search index that persists
to object storage with minimal operational surface — a library, not a cluster.
The genuine differentiator is integration: a search index co-located with
operational data in one SlateDB transactional domain, so application data and
its index can evolve together. That is something a separate search cluster
cannot offer, and it is the version of this project most worth pursuing.

**Verdict.** A competent proof of concept with a real niche — embedded,
SlateDB-integrated search — but an architecture that is not the right foundation
for a scale-out, Quickwit-class search engine. Use it accordingly.

## Versions

| Crate | Version |
|-------|---------|
| `tantivy` | 0.26 |
| `slatedb` | 0.13 |

## License

Licensed under either of Apache License 2.0 or MIT license at your option.
