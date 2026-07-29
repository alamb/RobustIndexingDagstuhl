# Robust Indexing Dagstuhl Demo

Demo companion to the "Robust Indexes for Cloud Data of Evolving Structure"
outline (Boncz, Helmer, Lamb).

# Installation
1. Install Rust and Cargo (the Rust package manager) from [rustup.rs](https://rustup.rs/).

## Download Dataset

We use the Bluesky (`bsky`) sample from
[ClickHouse/JSONBench](https://github.com/ClickHouse/JSONBench): gzipped
newline-delimited JSON captured from the AT Protocol Jetstream firehose.

```bash
curl -o file_0001.json.gz  https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz
```

## Build

```bash
cargo build --release
```

The binary is `target/release/RobustIndexingDagstuhl`; the examples below use
`cargo run --release --` instead, which builds it if needed.

Example:

```bash
cargo run --release -- ingest \
  --input ~/data/bluesky/file_0001.json.gz \
  --output /tmp/bsky.parquet
```

```
Wrote 1000000 rows to /tmp/bsky.parquet
File size: 115.34 MB
Shredded fields: did, time_us, kind, commit.rev, commit.operation, commit.collection, commit.rkey, commit.cid

Per-column compressed size:
  record.typed_value.commit.value                              57.97 MB
  record.typed_value.commit.typed_value.cid.typed_value        30.64 MB
  record.typed_value.did.typed_value                           11.77 MB
  record.typed_value.commit.typed_value.rkey.typed_value       5.41 MB
  record.typed_value.commit.typed_value.rev.typed_value        5.00 MB
  record.typed_value.time_us.typed_value                       2.20 MB
  ...
```

Note `record.typed_value.commit.value` — the shredded-but-still-variable
leftover (mainly `commit.record`) — stays the largest column, which is the
point: the demo shreds the stable envelope fields out and leaves the
genuinely variable payload as Variant.

### See which fields can be shredded

```bash
cargo run --release -- ingest --list-shred-fields
```

### Choose a different set of fields to shred

```bash
cargo run --release -- ingest \
  --input ~/data/bluesky/file_0001.json.gz \
  --output /tmp/bsky_minimal.parquet \
  --shred-fields did,kind,commit.collection
```

### Baseline: no shredding (pure Variant column)

Useful for comparing against the shredded output above:

```bash
cargo run --release -- ingest \
  --input ~/data/bluesky/file_0001.json.gz \
  --output /tmp/bsky_unshredded.parquet \
  --shred-fields none
```

### Quick iteration on a subset

`--limit` stops after approximately that many records (rounded up to
`--batch-size`), handy while iterating instead of ingesting all 1M rows:

```bash
cargo run -- ingest \
  --input ~/data/bluesky/file_0001.json.gz \
  --output /tmp/bsky_small.parquet \
  --limit 5000 --batch-size 1000
```

### Other flags

- `--batch-size <N>` — records per Arrow RecordBatch / Parquet write (default 8192)
- `--compression <uncompressed|snappy|zstd>` — Parquet compression codec (default zstd)

Run `cargo run -- ingest --help` for the full list.
