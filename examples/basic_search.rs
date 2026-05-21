//! Build a Tantivy index whose storage is a SlateDB-backed directory, add a few
//! documents, and run queries against it.
//!
//! Run with:
//!
//! ```text
//! cargo run --example basic_search
//! ```

use std::sync::Arc;

use slatedb_search::SlateDbDirectory;
use slatedb_search::object_store::memory::InMemory;
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{STORED, Schema, TEXT, Value};
use tantivy::{Index, IndexWriter, TantivyDocument, doc};

fn main() -> anyhow::Result<()> {
    // An in-memory object store keeps this example self-contained. Swapping in
    // `object_store::local::LocalFileSystem` or an S3 store persists the index.
    let store = Arc::new(InMemory::new());

    // A schema with a stored, searchable title and a searchable body.
    let mut schema_builder = Schema::builder();
    let title = schema_builder.add_text_field("title", TEXT | STORED);
    let body = schema_builder.add_text_field("body", TEXT);
    let schema = schema_builder.build();

    // The SlateDB-backed directory — everything Tantivy writes lands in `store`.
    let directory = SlateDbDirectory::open(store, "demo-index")?;
    let index = Index::open_or_create(directory, schema)?;

    // Index a handful of documents and commit.
    let mut writer: IndexWriter = index.writer(50_000_000)?;
    writer.add_document(doc!(
        title => "The Rust Programming Language",
        body => "A language empowering everyone to build reliable and efficient software.",
    ))?;
    writer.add_document(doc!(
        title => "SlateDB",
        body => "An embedded key-value storage engine built on object storage.",
    ))?;
    writer.add_document(doc!(
        title => "Tantivy",
        body => "A fast full-text search engine library inspired by Apache Lucene.",
    ))?;
    writer.add_document(doc!(
        title => "Apache Lucene",
        body => "The search library that powers Elasticsearch and Solr.",
    ))?;
    writer.commit()?;

    let reader = index.reader()?;
    let searcher = reader.searcher();
    println!("indexed {} documents\n", searcher.num_docs());

    let query_parser = QueryParser::for_index(&index, vec![title, body]);
    for query_text in ["storage engine", "search library", "rust"] {
        let query = query_parser.parse_query(query_text)?;
        let hits = searcher.search(&query, &TopDocs::with_limit(3).order_by_score())?;
        println!("query {query_text:?} -> {} hit(s):", hits.len());
        for (score, address) in hits {
            let retrieved: TantivyDocument = searcher.doc(address)?;
            let title_text = retrieved
                .get_first(title)
                .and_then(|value| value.as_str())
                .unwrap_or("<untitled>");
            println!("  [{score:.3}] {title_text}");
        }
        println!();
    }

    Ok(())
}
