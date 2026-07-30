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
mkdir -p bsky_json
curl -o bsky_json/file_0001.json.gz  https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz
```

Download all files:
```shell
mkdir -p bsky_json
wget --continue --timestamping --progress=dot:giga --directory-prefix bsky_json --input-file <(seq --format "https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_%04g.json.gz" 1 100)
```
## Build

```bash
cargo build --release
```

The binary is `target/release/rid`

## Step1: Convert all files to Parquet

`--input` also accepts a directory:

```bash
mkdir -p bsky
target/release/rid ingest --input bsky_json # writes output to bsky
```

## Step 2: query the Parquet files

```bash
target/release/rid query
```


## Ingest with index distinct index


./target/release/rid ingest --input bsky_json_5 --distinct-index-field kind --output bsky_idx

./target/release/rid query --example 4 --input bsky_idx

## Ingest with full text and distinct index

target/release/rid ingest --input bsky_json_5  --output bsky  # no index
target/release/rid ingest --input bsky_json_5  --output bsky_idx  --text-index-field commit.record.text  --distinct-index-field kind


2. Run the selective full-text example query (pruning)

target/release/rid query --input bsky --example 5
target/release/rid query --input bsky_idx --example 5





## Detail: Ingest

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

### Build a distinct-values index on a field

`--distinct-index-field` embeds a field's distinct-values index into the
output Parquet file's footer -- one file's worth of distinct values, right
next to the row groups they're drawn from -- following the pattern from
[Embedding User-Defined Indexes in Apache Parquet Files](https://datafusion.apache.org/blog/2025/07/14/user-defined-parquet-indexes/).
It's the first of what should grow into a small family of embedded index
kinds (see `src/index.rs`); today it only supports Utf8 fields among the
known shreddable fields (see `--list-shred-fields`):

```bash
cargo run --release -- ingest \
  --input file_0001.json.gz \
  --output /tmp/bsky.parquet \
  --distinct-index-field kind
```

Pass it more than once to index multiple fields. `query`'s `SELECT DISTINCT
<field> FROM <table>` reads this index back to answer the query without
scanning any row group data -- see the Query CLI section below.



### Build a full-text index on a field

`--text-index-field` embeds a [tantivy](https://github.com/quickwit-oss/tantivy)
full-text index over a field's text values into the output Parquet file,
keyed by `row_id`, using the same offset/length-in-footer embedding as
`--distinct-index-field`. Unlike that flag, `<field>` is a dotted path
resolved against the whole-record Variant rather than a known shredded
field -- the interesting text field in this dataset, `commit.record.text`
(post text), only exists inside `record`'s evolving, per-collection
structure. Rows where the path isn't present (e.g. any non-`app.bsky.feed.post`
row) are simply left out of the index:


1. Ingest with both index kinds embedded:
   target/release/rid ingest \
   --input bsky_json_100 \
   --output /tmp/bsky_demo \
   --text-index-field commit.record.text \
   --distinct-index-field commit.collection

2. Run the selective full-text example query
   target/release/rid query --input /tmp/bsky_demo --example 5
   Look for Served from the embedded full-text index for 'commit.record.text' ... zero-match files pruned entirely and the Rows scanned: 14 / Rows pruned:
   3,999,986 line in the report — that's the pruning payoff.

3. Contrast with a full scan (same term, but via --query with an extra clause so it doesn't match the strict fast-path shape, forcing the normal
   DataFusion path):
   target/release/rid query --input /tmp/bsky_demo --query \
   "SELECT * FROM bsky WHERE variant_get(record, 'commit.record.text', 'Utf8') LIKE '%voucher%' AND time_us > 0"

4. This will scan all 4,000,000 rows and take noticeably longer — good side-by-side for the demo.

5. Bonus — show a zero-match term prunes everything in milliseconds:
   target/release/rid query --input /tmp/bsky_demo --query \
   "SELECT * FROM bsky WHERE variant_get(record, 'commit.record.text', 'Utf8') LIKE '%zzznotarealword%'"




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

## Query CLI

`query` runs a SQL query against every Parquet file in a directory (registered
as a single table) and reports how many files/rows were scanned vs. pruned,
alongside the row count and latency:

```bash
cargo run --release -- query --input /tmp/bsky_dir
```

```
No --query given; running example query 'text-search':

Query: SELECT * FROM bsky WHERE variant_get(record, 'commit.collection', 'Utf8') = 'app.bsky.feed.post' AND variant_get(record, 'commit.record.text', 'Utf8') LIKE '%hello%' AND variant_get(record, 'time_us', 'Int64') > 1690000000000000

Input files: 1
Input files after pruning: 1
Rows pruned: 0
Input rows: 1,000,000
Rows scanned: 1,000,000
Rows filtered: 999,908

Rows returned: 92
Query latency: 828.53ms
```

As expected, no files/rows are pruned yet — there are no indexes to prune
with. Pass your own SQL with `--query`, or see the other built-in examples
with `--list-examples`. The `record` column is a full Variant
(shredded or not), read with `variant_get(record, '<dotted.path>', '<arrow
type>')`; fields passed to `ingest --shred-fields` are also queryable
directly as plain columns (e.g. `commit.collection = '...'`), which -- unlike
`variant_get` -- is eligible for real pruning once indexes/statistics exist.

Run `cargo run -- query --help` for the full list of flags.

### `SELECT DISTINCT <field>` from an embedded index

If every input file was ingested with `--distinct-index-field <field>` (see
above), `SELECT DISTINCT <field> FROM <table>` is answered straight from
each file's embedded index -- no row group data is scanned at all:

```bash
cargo run --release -- query --input /tmp/bsky_dir --query "SELECT DISTINCT kind FROM bsky"
```

```
Query: SELECT DISTINCT kind FROM bsky

Served from the embedded distinct-values index for 'kind' -- no row groups scanned.

  commit
  identity
  account

Input files: 1
Input files after pruning: 0
Rows pruned: 1,000,000
Input rows: 1,000,000
Rows scanned: 0
Rows filtered: 0

Rows returned: 3
Query latency: 1.2ms
```

If any input file is missing the index for that field, this falls back to a
normal (unindexed) scan instead, same as any other query. This is currently
special-cased in `query.rs` rather than going through a general DataFusion
`TableProvider`/pruning integration -- see `src/index.rs` for the embedding
format shared with `ingest`.

### Full-text search from an embedded index

If every input file was ingested with `--text-index-field <field>` (see
above), the exact shape `SELECT * FROM <table> WHERE variant_get(record,
'<field>', 'Utf8') LIKE '%<term>%'` is answered by searching each file's
embedded tantivy index for `<term>` (tokenized full-text search, not literal
substring matching) instead of a full scan: files with zero matches are
pruned entirely (never opened beyond the footer the index lookup itself
reads), and files with matches are read back with a Parquet row selection
covering only the matched rows.

```bash
cargo run --release -- query --input /tmp/bsky_dir --example 5  # 'text-index-search' -- see --list-examples
```

```
Query: SELECT * FROM bsky WHERE variant_get(record, 'commit.record.text', 'Utf8') LIKE '%voucher%'

Served from the embedded full-text index for 'commit.record.text' (term 'voucher') -- zero-match files pruned entirely, matched files read back with a row selection instead of a full scan.

  did=did:plc:pjd43exog5mscgzhwtqgr2zn time_us=1732206355858915 text="...Apothecary helm voucher."
  ...

Input files: 4
Input files after pruning: 4
Rows pruned: 3,999,986
Input rows: 4,000,000
Rows scanned: 14
Rows filtered: 0

Rows returned: 14
Query latency: 658.00ms
```

`voucher` was picked (against a 4-file, 4M-row sample) for being selective
enough to show dramatic pruning: a zero-match term prunes every file and
answers in ~12ms, versus several seconds for the equivalent full DataFusion
scan. As with `SELECT DISTINCT`, this is deliberately as strict as that
shape -- extra `WHERE` clauses fall through to a normal scan rather than
being silently ignored -- and falls back the same way if any input file is
missing the index.

## REPL

`rid repl` is a fuller, interactive SQL client for the same Variant data: a
vendored build of [`datafusion-cli`](https://github.com/apache/datafusion/tree/main/datafusion-cli)
with [`datafusion-variant`](https://github.com/datafusion-contrib/datafusion-variant)'s functions
registered alongside it (see `query/README.md` for the complete reference — all the Variant
functions, the Databricks-style `record:path` shorthand, and how Variant columns are auto-rendered
as JSON for display).

```bash
cargo run --release -- repl
```

Or one-shot with `-c`:

```bash
cargo run --release -- repl -c "
  create external table bsky stored as parquet location '/tmp/bsky.parquet';
  select row_id, record:did as did, record:commit.collection as collection
  from bsky order by row_id limit 3;
"
```

`--help` lists the full flag set (memory/disk limits, output format, object store profiling, ...),
unchanged from upstream `datafusion-cli`.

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
