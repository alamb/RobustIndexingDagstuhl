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

This outputs a Parquet file with the default set of shredded fields (see below).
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


## The Variant type, briefly

A Variant is a single column type that can hold arbitrary JSON-shaped data (objects, arrays,
strings, numbers, booleans, null) without a fixed schema, while still being stored/queried
efficiently in a binary (metadata + value) encoding. It's useful for columns like event payloads,
HTTP headers, or API responses where the shape varies row to row.

In Arrow terms a Variant is a `Struct { metadata: Binary, value: Binary }` tagged with the
`arrow.variant` extension type. You generally don't construct that struct by hand — you get a
Variant column by calling `json_to_variant(...)` on a JSON string, or `cast_to_variant(...)` on
any already-typed column.

## Registered functions

| Function | Purpose |
|---|---|
| `json_to_variant(json_string)` | Parse a JSON string into a Variant |
| `cast_to_variant(any_value)` | Cast **any** Arrow value (struct, list, string, number, ...) into a Variant |
| `variant_to_json(variant)` | Render a Variant back out as a JSON string |
| `variant_pretty(variant)` | Debug-print a Variant's internal type tags (e.g. `Int8(30)`, `ShortString(...)`) — handy while exploring data |
| `variant_get(variant, path)` | Get a value at a dotted/bracket path, e.g. `'user.name'`, `'[0]'` — returns a Variant |
| `variant_get_field(variant, key [, type_hint])` | Get a single field by exact key (no dot-splitting); optional cast to a concrete type like `'Utf8'`/`'Int64'` |
| `variant_contains(variant, path)` | Does the path/key exist? |
| `is_variant_null(variant)` | Is this the JSON `null` variant? |
| `variant_object_keys(variant)` | List an object's keys |
| `variant_normalize(variant)` | Canonicalize an object's key ordering |
| `variant_object_construct(k1, v1, k2, v2, ...)` | Build a Variant object from key/value pairs (values must be Variants) |
| `variant_object_insert(variant, key, value)` | Return a new object with a key set/overwritten |
| `variant_object_delete(variant, key)` | Return a new object with a key removed |
| `variant_list_construct(v1, v2, ...)` | Build a Variant list |
| `variant_list_insert(variant, value)` | Return a new list with a value appended |
| `variant_list_delete(variant, index)` | Return a new list with the element at `index` removed |

## Examples

### 1. Convert JSON strings to Variant and back

```sql
> select variant_to_json(json_to_variant('{"name": "Alice", "age": 30}'));
+----------------------------------------------------------------+
| variant_to_json(json_to_variant(Utf8("{"name": "Alice", "age": 30}"))) |
+----------------------------------------------------------------+
| {"age":30,"name":"Alice"}                                       |
+----------------------------------------------------------------+
```

`variant_pretty` is useful while exploring, since it shows the underlying type of each value:

```sql
> select variant_pretty(json_to_variant('{"name": "Alice", "age": 30}'));
+----------------------------------------------------------------------+
| {"age": Int8(30), "name": ShortString(ShortString("Alice"))}         |
+----------------------------------------------------------------------+
```




## Credit

* [`apache/datafusion`](https://github.com/apache/datafusion) — DataFusion and `datafusion-cli`.
* [`datafusion-contrib/datafusion-variant`](https://github.com/datafusion-contrib/datafusion-variant) —
  the Variant scalar functions.
