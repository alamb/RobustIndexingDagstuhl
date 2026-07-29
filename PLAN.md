# Robust Indexing Demo — Feature Roadmap

Demo companion to the "Robust Indexes for Cloud Data of Evolving Structure" outline.
Dataset: [JSONBench](https://github.com/ClickHouse/JSONBench)

## Stage 0 — Project scaffold (done)

Rust binary crate (`Cargo.toml`, `src/main.rs`). Nothing demo-specific yet.

## Stage 1 — JSON → Parquet ingest CLI with a Variant column (done)

Done

## Stage 1.5 — output visualization of queries (done)

Implemented as `cargo run -- query --input <dir> --query <SQL>` (`src/query.rs`).
Registers the input directory as a DataFusion table plus the `datafusion-variant`
UDFs, reports input/scanned/pruned files & rows, output row count and latency.
As expected, no pruning happens yet (no indexes exist).

`ingest` was also reworked: `--shred-fields` no longer uses Parquet's Variant
shredding. The `record` column is now always a full, untouched Variant, and
the requested fields are instead extracted (via `variant_get`) into separate,
plain top-level columns (`did`, `time_us`, `kind`, ...; dotted paths like
`commit.rev` are grouped into a nested `commit` struct column), so those
fields are ordinary, prunable Parquet columns.

## Add interactive output to the query CLI

Now, while  the query is executing, we want to show a progress bar of how many files have been scanned and how many rows have been scanned.
We should get the total lenghts of the progress bars based on file count and row count within the files



## Stage 3 — Embed distinct values index (done)

Implemented in `src/index.rs`, following the embedded-index pattern from the
[DataFusion blog post](https://datafusion.apache.org/blog/2025/07/14/user-defined-parquet-indexes/):
a per-field distinct-values index is serialized and appended to the output
Parquet file's body right after its last row group, with the byte
offset/length recorded in the footer's key/value metadata (`rid.indexes`,
a JSON array of `{field, kind, offset, length}` descriptors -- one entry per
embedded index, so a file can carry more than one field/kind over time).
`IndexKind`/`IndexBuilder` are structured so a second index kind (Stage 2's
tantivy full-text index, a future vector or geospatial index, ...) is just
another enum variant, not a rework of the embedding/footer-metadata plumbing.

`ingest --distinct-index-field <field>` (repeatable) builds the index during
ingest by observing each batch's already-shredded values for that field
(Utf8 only for now); `query`'s `run()` special-cases `SELECT DISTINCT <field>
FROM <table>` to read every input file's embedded index directly (a footer
read + a seek to the index's own byte range, no row group data) and answer
the query without building a DataFusion plan at all, falling back to a
normal scan if any input file lacks the index. This hard-codes/special-cases
just this one query shape in `query.rs` rather than wiring a general
`TableProvider`/pruning integration, per the plan below.



## Stage 2 — Embedded full-text index (tantivy) for the free-text field(s)

**Goal:** demonstrate a *local* (per-file) index living inside/alongside the
Parquet file, following the DataFusion embedded-index blog pattern.

- Build a tantivy index over `commit.record.text` (post text) for rows where
  `commit.collection == app.bsky.feed.post`, keyed by row index/row-id.
- Serialize the tantivy index segment(s) into a single blob, write it into
  the Parquet file body before the footer (or as a sidecar file first if
  that's simpler to bring up), record its offset/length in Parquet
  key/value footer metadata.
- Reader side: custom `TableProvider`/`ExecutionPlan` (or a standalone
  binary-search-style CLI query first) that, given a text predicate
  (`text LIKE '%...%'` / a search query), opens the embedded tantivy index,
  gets matching row-ids, and turns that into row-group/row selection —
  i.e. real predicate pushdown, not a full scan.
- CLI: `cargo run -- search --input <out.parquet> --query <text>`
- Deliverable: latency/rows-scanned comparison, full scan vs. index-assisted.


## Stage 4 — PDX layout for the embedded vector index

**Goal:** swap/augment the Stage 3 vector index's physical layout for the PDX
("PDX: A Data Layout for Vector Similarity Search") layout and integrate it
into the query path, to show the "local index internals are swappable"
argument from the outline.

- Implement (or vendor) a PDX-layout block for stored vectors.
- Wire it into the same embedded-index read path from Stage 3 so query code
  doesn't change, only the index internals + the distance-scan kernel.
- Deliverable: performance comparison vs. Stage 3's naive layout on the same
  query set.

## Stage 5 — Geospatial local index

**Goal:** round out the "textual, geospatial, vector" trio from the abstract.

- Identify/derive a geospatial field in the bsky data (may need a synthetic
  field if none exists natively) and build a simple bounding-box/R-tree-ish
  local index, embedded the same way.
- CLI: bounding-box query support.

## Stage 6 — Catalog-level digests

**Goal:** show first-level pruning *without opening files*, per the outline's
"Metadata Catalogs" section.

- Per-file digests: min/max for shredded columns, a Bloom filter for the
  text index, a bounding box for vector/geospatial indexes.
- A tiny "catalog" (could just be a JSON/Parquet sidecar listing files +
  digests) that a query planner consults first to skip whole files before
  even opening their footers.
- Deliverable: multi-file demo (ingest several JSONBench chunks) showing
  files pruned by catalog digest before per-file index lookup.

## Stage 7 — Query/benchmark harness tying it together

**Goal:** end-to-end story for the talk: ingest N files, run the query
patterns from the outline (metadata queries, "most recent value", text
search, vector search, combined predicates), report latency and bytes-read
with indexes on/off and shredding on/off.

---

## Open questions to revisit as we go

- Is there a better dataset to use 

- Sidecar file vs. true single-file embedding for Stages 2–5 — start with
  whichever is fastest to get correct, converge on single-file to match the
  "local index" story.
- How much of Stage 6/7 needs real DataFusion `TableProvider` integration
  vs. a hand-rolled query CLI that's good enough for a demo.
- Row-id addressing scheme shared across index types (row group + in-group
  offset vs. global row number) — decide once Stage 2 forces the question.



## Guiding references

- Variant shredding: Parquet Variant type + [arrow-rs `parquet-variant-compute`](https://github.com/apache/arrow-rs/tree/main/parquet-variant-compute)
  (`json_to_variant`, `shred_variant`, `ShreddedSchemaBuilder`).
- Embedded local indexes: [Embedding User-Defined Indexes in Apache Parquet Files](https://datafusion.apache.org/blog/2025/07/14/user-defined-parquet-indexes/)
  (DataFusion blog) — index bytes written into the file body before the Thrift
  footer, offset recorded in Parquet key/value footer metadata, a custom
  `TableProvider`/pruning layer reads it back for file- and row-group-level
  pushdown.
- Embedded vector index: [pq-vector](https://github.com/XiangpengHao/pq-vector)
  (XiangpengHao) — same embed-in-Parquet-footer pattern applied to vector search.
- Vector search layout: [PDX: A Data Layout for Vector Similarity Search](https://arxiv.org/abs/2503.04422)
  — candidate physical layout for the embedded vector index once we get to
  in-index search performance.



Now we will build a custom REPL CLI that wires in the `datafusion-variant` UDFs, so we can query the
the shredded Variant columns in the Parquet files we produce. This will be a separate binary
from the `RobustIndexingDagstuhl` ingest project called `query-demo`

A build of [`datafusion-cli`](https://github.com/apache/datafusion/tree/main/datafusion-cli)
(the official Apache DataFusion command line client) with
[`datafusion-variant`](https://github.com/datafusion-contrib/datafusion-variant) wired in, adding
SQL functions for the semi-structured **Variant** type (the same model used by Parquet/Iceberg
Variant, Spark, and Databricks).

## Why a separate build?

`datafusion-variant` isn't merged into upstream DataFusion, so its functions aren't available in
the stock `datafusion-cli` binary. Please vendor `datafusion-cli`'s source (pinned to the
[`54.1.0`](https://github.com/apache/datafusion/tree/54.1.0/datafusion-cli) release tag, which is
what `datafusion-variant` is currently built against) and registers `datafusion-variant`'s UDFs
alongside the CLI's own functions in `main.rs`.
