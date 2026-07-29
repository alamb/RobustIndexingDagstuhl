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
  --input file_0001.json.gz \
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

## Field histogram

Before deciding which fields to shred, it's useful to know which fields are
even there, how often, and with what JSON type — since evolving-structure
datasets often have fields that are sometimes an object and sometimes a
string (or missing entirely). `histogram` walks a JSON-lines dataset (gzip
auto-detected from a `.gz` extension) and prints exactly that, sorted by how
often each field is present:

```bash
cargo run --release -- histogram --input ~/data/bluesky/file_0001.json.gz
```

```
Records processed: 1000000
Distinct fields: 42

Field                  Occurrences  ObjectOccurrences  ArrayOccurrences  StringOccurrences  NumberOccurrences
did                        1000000                  0                 0            1000000                  0
time_us                    1000000                  0                 0                  0            1000000
kind                       1000000                  0                 0            1000000                  0
commit                      950000             950000                 0                  0                  0
commit.record                90000                 12000                 0              5000              73000
...
```

Fields nested inside arrays are folded into the array's own path rather than
an indexed one — e.g. `tags` (an array of strings and objects) shows up as a
single row with both `ArrayOccurrences` and `StringOccurrences`, plus a
separate `tags.<key>` row for any object elements.

The output also ends with a distribution over *fields*: how many fields fall
into each bucket of "present in X% of records" (independent of any
`--min-occurrences`/`--top` filtering applied to the table above). The
buckets are log-ish rather than linear (0-0.001%, 0.001-0.01%, 0.01-0.1%,
0.1-10%, 10-50%, 50-100%), since real schemas tend to be a handful of
near-universal fields plus a long tail of increasingly rare ones that a
linear scale would flatten into a single bucket:

```
Field-frequency distribution (8 fields):

   0-0.001%                                            0
0.001-0.01%                                            0
  0.01-0.1%                                            0
    0.1-10%  #############                             2
     10-50%                                            0
    50-100%  ########################################  6
```

Finally, a distribution over how many distinct JSON types each field takes
on — the monomorphic-vs-polymorphic split that decides whether a field is a
good shredding candidate (a field that's sometimes an object and sometimes a
string is exactly the "evolving structure" case this demo is about):

```
Field type-diversity distribution (6 fields):

   1 type  ########################################  3
  2 types  #############                             1
  3 types  #############                             1
 4+ types  #############                             1
```

### Other flags

- `--gzip <true|false>` — force gzip decoding instead of auto-detecting from the file extension
- `--limit <N>` — stop after this many records
- `--min-occurrences <N>` — only print fields present in at least this many records (default 1)
- `--top <N>` — only print the top N fields by occurrence count

Run `cargo run -- histogram --help` for the full list.
