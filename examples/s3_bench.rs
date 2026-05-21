//! Benchmark slatedb-search against a networked, S3-compatible object store.
//!
//! Connection details come from the environment:
//!
//! ```text
//! S3_ENDPOINT     e.g. http://localhost:9000
//! S3_ACCESS_KEY   access key id
//! S3_SECRET_KEY   secret access key
//! S3_BUCKET       bucket name (must already exist)
//! S3_REGION       optional, defaults to us-east-1
//! FTS_DOCS        optional document count, defaults to 2000
//! ```
//!
//! It reports indexing, cold-reopen, cold-search, and warm-search timings.
//! Intended to be driven by `scripts/s3-bench.sh`, which starts a RustFS +
//! Toxiproxy stack and varies the injected network latency.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use slatedb_search::SlateDbDirectory;
use slatedb_search::object_store::ObjectStore;
use slatedb_search::object_store::aws::AmazonS3Builder;
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{Field, STORED, Schema, TEXT};
use tantivy::{Index, IndexWriter, doc};

/// Read a required environment variable.
fn env(key: &str) -> Result<String> {
    std::env::var(key).with_context(|| format!("environment variable {key} must be set"))
}

/// Build an S3 object store pointing at the configured endpoint.
fn s3_store() -> Result<Arc<dyn ObjectStore>> {
    let region = std::env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let store = AmazonS3Builder::new()
        .with_endpoint(env("S3_ENDPOINT")?)
        .with_region(region)
        .with_access_key_id(env("S3_ACCESS_KEY")?)
        .with_secret_access_key(env("S3_SECRET_KEY")?)
        .with_bucket_name(env("S3_BUCKET")?)
        .with_allow_http(true) // local endpoint speaks plain HTTP
        .with_virtual_hosted_style_request(false) // path-style for a custom endpoint
        .build()
        .context("building the S3 object store")?;
    Ok(Arc::new(store))
}

/// A two-field schema plus its `(title, body)` fields.
fn schema() -> (Schema, Field, Field) {
    let mut builder = Schema::builder();
    let title = builder.add_text_field("title", TEXT | STORED);
    let body = builder.add_text_field("body", TEXT);
    (builder.build(), title, body)
}

/// A tiny xorshift PRNG for deterministic, dependency-free corpus generation.
fn xorshift(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Deterministic document body: 40 words drawn from a 2,000-term vocabulary.
fn document_body(doc_id: u64) -> String {
    let mut state = doc_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut body = String::with_capacity(360);
    for word in 0..40 {
        if word > 0 {
            body.push(' ');
        }
        body.push_str(&format!("term{}", xorshift(&mut state) % 2000));
    }
    body
}

/// Format a duration adaptively (µs / ms / s).
fn fmt(d: Duration) -> String {
    let micros = d.as_micros();
    if micros >= 1_000_000 {
        format!("{:>9.2} s", d.as_secs_f64())
    } else if micros >= 1_000 {
        format!("{:>8.1} ms", micros as f64 / 1000.0)
    } else {
        format!("{micros:>8} µs")
    }
}

fn main() -> Result<()> {
    let docs: usize = std::env::var("FTS_DOCS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000);
    let endpoint = env("S3_ENDPOINT")?;
    let bucket = env("S3_BUCKET")?;
    // A unique path per run yields a fresh index every time.
    let path = format!(
        "fts-{}",
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis()
    );
    let (schema, title, body) = schema();

    // ---- index + commit ----
    let started = Instant::now();
    let directory = SlateDbDirectory::open(s3_store()?, path.clone())
        .context("opening the SlateDB directory")?;
    let index = Index::open_or_create(directory, schema)?;
    {
        let mut writer: IndexWriter = index.writer(50_000_000)?;
        for i in 0..docs {
            writer.add_document(doc!(
                title => format!("document {i}"),
                body => document_body(i as u64),
            ))?;
        }
        writer.commit()?;
    }
    let index_elapsed = started.elapsed();
    drop(index); // close this directory's database

    // ---- reopen with a cold cache ----
    let started = Instant::now();
    let directory = SlateDbDirectory::open(s3_store()?, path.clone())
        .context("reopening the index")?;
    let index = Index::open(directory)?;
    let searcher = index.reader()?.searcher();
    let reopen_elapsed = started.elapsed();

    let parser = QueryParser::for_index(&index, vec![body]);
    let query = parser.parse_query("term7")?;
    let collector = || TopDocs::with_limit(10).order_by_score();

    // ---- cold search: first query, nothing cached ----
    let started = Instant::now();
    let hits = searcher.search(&query, &collector())?;
    let cold_elapsed = started.elapsed();

    // ---- warm search: steady state ----
    let mut warm = Vec::with_capacity(20);
    for _ in 0..20 {
        let started = Instant::now();
        searcher.search(&query, &collector())?;
        warm.push(started.elapsed());
    }
    warm.sort_unstable();
    let warm_median = warm[warm.len() / 2];

    println!("  endpoint        {endpoint}   bucket {bucket}");
    println!(
        "  corpus          {docs} documents, {} hits for \"term7\"",
        hits.len(),
    );
    println!(
        "  index + commit {}   ({:.0} docs/sec)",
        fmt(index_elapsed),
        docs as f64 / index_elapsed.as_secs_f64(),
    );
    println!("  reopen (cold)  {}", fmt(reopen_elapsed));
    println!("  search (cold)  {}", fmt(cold_elapsed));
    println!("  search (warm)  {}   (median of 20)", fmt(warm_median));
    Ok(())
}
