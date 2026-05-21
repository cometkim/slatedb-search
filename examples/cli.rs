//! A tiny command-line search engine over a folder of text files, with the
//! index stored in SlateDB.
//!
//! ```text
//! cargo run --example cli -- index  <docs-dir> <db-dir>
//! cargo run --example cli -- search <db-dir>   <query...>
//! ```
//!
//! `index` walks `<docs-dir>` for `.txt`/`.md` files and builds an index under
//! `<db-dir>`; `search` reopens that index in a fresh process and queries it.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use slatedb_search::SlateDbDirectory;
use slatedb_search::object_store::local::LocalFileSystem;
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{STORED, STRING, Schema, TEXT, Value};
use tantivy::{Index, IndexWriter, TantivyDocument, doc};

/// Key prefix for the index inside the SlateDB object store.
const INDEX_PREFIX: &str = "index";

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("index") if args.len() == 4 => cmd_index(&args[2], &args[3]),
        Some("search") if args.len() >= 4 => cmd_search(&args[2], &args[3..].join(" ")),
        _ => {
            eprintln!("usage:");
            eprintln!("  cli index  <docs-dir> <db-dir>    index .txt/.md files into SlateDB");
            eprintln!("  cli search <db-dir>   <query...>  search a previously built index");
            std::process::exit(2);
        }
    }
}

/// Build (or extend) an index under `db_dir` from the text files in `docs_dir`.
fn cmd_index(docs_dir: &str, db_dir: &str) -> anyhow::Result<()> {
    std::fs::create_dir_all(db_dir).with_context(|| format!("creating db directory {db_dir}"))?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(db_dir)?);
    let directory = SlateDbDirectory::open(store, INDEX_PREFIX)?;

    let mut schema_builder = Schema::builder();
    let path_field = schema_builder.add_text_field("path", STRING | STORED);
    let body_field = schema_builder.add_text_field("body", TEXT | STORED);
    let index = Index::open_or_create(directory, schema_builder.build())?;

    let mut files = Vec::new();
    collect_text_files(Path::new(docs_dir), &mut files)
        .with_context(|| format!("scanning {docs_dir}"))?;
    if files.is_empty() {
        bail!("no .txt or .md files found under {docs_dir}");
    }

    let mut writer: IndexWriter = index.writer(50_000_000)?;
    for file in &files {
        let contents = std::fs::read_to_string(file)
            .with_context(|| format!("reading {}", file.display()))?;
        writer.add_document(doc!(
            path_field => file.display().to_string(),
            body_field => contents,
        ))?;
    }
    writer.commit()?;

    println!("indexed {} file(s) into {db_dir}", files.len());
    Ok(())
}

/// Search the index under `db_dir` and print the top matches.
fn cmd_search(db_dir: &str, query_text: &str) -> anyhow::Result<()> {
    let store = Arc::new(LocalFileSystem::new_with_prefix(db_dir)?);
    let directory = SlateDbDirectory::open(store, INDEX_PREFIX)?;
    let index =
        Index::open(directory).with_context(|| format!("opening an index at {db_dir}"))?;

    let schema = index.schema();
    let path_field = schema.get_field("path")?;
    let body_field = schema.get_field("body")?;

    let searcher = index.reader()?.searcher();
    let query_parser = QueryParser::for_index(&index, vec![body_field]);
    let query = query_parser.parse_query(query_text)?;
    let hits = searcher.search(&query, &TopDocs::with_limit(10).order_by_score())?;

    println!("{} result(s) for {query_text:?}:\n", hits.len());
    for (score, address) in hits {
        let document: TantivyDocument = searcher.doc(address)?;
        let path = document
            .get_first(path_field)
            .and_then(|value| value.as_str())
            .unwrap_or("<unknown>");
        let snippet = document
            .get_first(body_field)
            .and_then(|value| value.as_str())
            .map(make_snippet)
            .unwrap_or_default();
        println!("  [{score:.3}] {path}");
        if !snippet.is_empty() {
            println!("          {snippet}");
        }
    }
    Ok(())
}

/// Recursively collect `.txt` and `.md` files under `dir`.
fn collect_text_files(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_text_files(&path, out)?;
        } else if matches!(path.extension().and_then(|e| e.to_str()), Some("txt" | "md")) {
            out.push(path);
        }
    }
    Ok(())
}

/// A one-line preview: the first ~100 characters with runs of whitespace collapsed.
fn make_snippet(body: &str) -> String {
    let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > 100 {
        let head: String = collapsed.chars().take(100).collect();
        format!("{head}…")
    } else {
        collapsed
    }
}
