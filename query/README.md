# `query` — DataFusion CLI + datafusion-variant

A build of [`datafusion-cli`](https://github.com/apache/datafusion/tree/main/datafusion-cli)
(the official Apache DataFusion command line client) with
[`datafusion-variant`](https://github.com/datafusion-contrib/datafusion-variant) wired in, adding
SQL functions for the semi-structured **Variant** type (the same model used by Parquet/Iceberg
Variant, Spark, and Databricks). This is what queries the shredded Variant columns produced by the
sibling `RobustIndexingDagstuhl` ingest crate.

## Why a separate build?

`datafusion-variant` isn't merged into upstream DataFusion, so its functions aren't available in
the stock `datafusion-cli` binary. This crate vendors `datafusion-cli`'s source (pinned to the
[`54.1.0`](https://github.com/apache/datafusion/tree/54.1.0/datafusion-cli) release tag, which is
what `datafusion-variant` is currently built against) and registers `datafusion-variant`'s UDFs
alongside the CLI's own functions in `main.rs`.

## Build & run

```sh
cargo build --release
./target/release/query
```

Or run in place with `cargo run --release --`. Pass `-c "<sql>"` for one-shot commands, `-f
<file>` to execute a `.sql` file, or no arguments to enter the REPL. See `query --help` for the
full flag list (memory/disk limits, output format, object store profiling, etc.) — these are
unchanged from upstream `datafusion-cli`.

## Querying `out1.parquet`'s shredded Variant column

This is the payoff use case: the sibling `RobustIndexingDagstuhl` ingest crate writes a Parquet
file with columns `row_id` (`UInt64`) and `record` — a real Parquet-level Variant column, shredded
by default into typed columns for `did`, `time_us`, `kind`, `commit.rev`, `commit.operation`,
`commit.collection`, `commit.rkey`, and `commit.cid`, with the genuinely variable remainder
(mainly `commit.record`, the post/like/follow payload) left as an unshredded Variant.

```sh
# from the repo root (RobustIndexingDagstuhl/), not from query/
cargo run --release -- ingest --input file_0001.json.gz --output out1.parquet
```

Point `query` at it and pull out individual shredded fields with `variant_get_field`/`variant_get`
(dot-path aware), and render the still-evolving `commit.record` payload as JSON with
`variant_to_json`:

```sql
> create external table bsky stored as parquet location '../out1.parquet';

> select row_id,
         variant_get_field(record, 'did', 'Utf8') as did,
         variant_get(record, 'commit.collection', 'Utf8') as collection,
         variant_to_json(variant_get(record, 'commit.record')) as post_json
  from bsky order by row_id limit 3;
```

Calling `variant_to_json`/`variant_pretty` on the **whole** `record` column instead returns `NULL`
for every row — shredded fields live in a separate `typed_value` column that whole-value
serialization doesn't reconstruct (path-based access does, which is why the query above extracts
`commit.record` with `variant_get` first). See "Known limitations" below.

Any Variant-typed result column is rendered as its JSON string by default in every output format
(Table/CSV/JSON/...) — that's a display-only transform this build applies just before printing, so
you don't need `variant_to_json` just to make a Variant value readable. That makes the `:`
shorthand (see "The `:` shorthand for `variant_get`" below) enough on its own for display:

```sql
> select row_id, record:did as did, record:commit.collection as collection, record:commit.record as post
  from bsky order by row_id limit 3;
```

`variant_to_json` is still the right call when you want the JSON text as an actual **value** —
e.g. to store it in a column, compare it, or (as below) nest it inside a `named_struct(...)` for
`--format json` output — rather than merely to look at it.

### Pretty-printed, one JSON blob per row

To reproduce a DuckDB-style "whole record as pretty JSON" view, reassemble the envelope with
DataFusion's native `named_struct(...)` (mixing in the shredded fields verbatim and the unshredded
remainder via `variant_to_json`), request `--format json`, and pretty-print with `jq` — the
`commit.record` field comes back double-encoded (a JSON string nested inside the struct), so
`jq`'s `fromjson` un-nests it one level:

```sh
./target/release/query -q --format json -c "
  create external table bsky stored as parquet location '../out1.parquet';
  select row_id, named_struct(
      'did', variant_get_field(record, 'did', 'Utf8'),
      'time_us', variant_get_field(record, 'time_us', 'Int64'),
      'kind', variant_get_field(record, 'kind', 'Utf8'),
      'commit', named_struct(
        'rev', variant_get(record, 'commit.rev', 'Utf8'),
        'operation', variant_get(record, 'commit.operation', 'Utf8'),
        'collection', variant_get(record, 'commit.collection', 'Utf8'),
        'rkey', variant_get(record, 'commit.rkey', 'Utf8'),
        'cid', variant_get(record, 'commit.cid', 'Utf8'),
        'record', variant_to_json(variant_get(record, 'commit.record'))
      )
    ) as record
  from bsky order by row_id limit 3;
" | jq '.[] | {row_id, record: (.record | .commit.record |= fromjson)}'
```

```json
{
  "row_id": 0,
  "record": {
    "did": "did:plc:yj3sjq3blzpynh27cumnp5ks",
    "time_us": 1732206349000167,
    "kind": "commit",
    "commit": {
      "rev": "3lbhtytnn2k2f",
      "operation": "create",
      "collection": "app.bsky.feed.post",
      "rkey": "3lbhtyteurk2y",
      "cid": "bafyreidblutgvj75o4q4akzyyejedjj6l3it6hgqwee6jpwv2wqph5fsgm",
      "record": {
        "$type": "app.bsky.feed.post",
        "createdAt": "2024-11-21T16:09:27.095Z",
        "langs": ["en"],
        "reply": {
          "parent": { "cid": "bafyrei...", "uri": "at://did:plc:.../app.bsky.feed.post/3lbhqo2rtys2z" },
          "root": { "cid": "bafyrei...", "uri": "at://did:plc:.../app.bsky.feed.post/3lbhqo2rtys2z" }
        },
        "text": "aaaaah.  LIght shines in a corner of WTF...."
      }
    }
  }
}
```

`variant_object_construct` can't do this reassembly directly today — it only accepts scalar
(literal) arguments, so it errors (`all arguments must be scalar`) as soon as its arguments come
from table columns rather than constants; `named_struct` plus `variant_to_json` is the workaround.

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

## The `:` shorthand for `variant_get`

Alongside the functions above, this build registers a
[`datafusion::logical_expr::planner::ExprPlanner`](https://docs.rs/datafusion/latest/datafusion/logical_expr/planner/trait.ExprPlanner.html)
(`src/variant_colon.rs`) for the Databricks/Snowflake-style `:` field-access operator, so
`record:commit.collection` works as shorthand for `variant_get(record, 'commit.collection')`:

```sql
> select row_id, record:did as did, record:commit.collection as collection
  from bsky order by row_id limit 3;
```

DataFusion's SQL parser already turns `<expr>:<path>` into a binary expression (the path can use
both dot and bracket notation, e.g. `a:b[0].c`) — it just has no built-in planner for it, since
there's no Variant type in core DataFusion. The registered planner maps it straight to
`variant_get`, wrapped in `variant_normalize()` to sidestep a schema-mismatch bug in
`variant_get`'s 2-argument form when the path resolves to a Parquet-shredded leaf (see "Known
limitations").

Like `variant_get`, the `:` operator returns a **Variant**, not a scalar — for display that's
enough on its own (see "Variant columns render as JSON" below), but for an actual scalar value
(e.g. to filter, sort, or do arithmetic on) reach for `variant_get_field(..., 'type_hint')` or cast
the JSON text from `variant_to_json(record:did)`.

Unlike Databricks, chaining a native cast directly (`record:did::string`) doesn't work here —
DataFusion's `CAST` doesn't know how to convert a Variant-tagged Struct to a scalar type
(`This feature is not implemented: Unsupported CAST from Struct(...) to Utf8View`); use
`variant_to_json`/`variant_get_field` instead.

## Variant columns render as JSON

Every output format (Table, CSV, JSON, ...) renders any Variant-typed result column as its JSON
string by default — the same string `variant_to_json()` would produce — instead of the raw
`{metadata: ..., value: ...}` binary encoding, which is why none of the examples above need to
call `variant_to_json` just to make a column readable. This is a display-only transform
(`render_variant_columns_as_json` in `src/print_format.rs`, applied once in the shared
`PrintFormat::print_batches` that every output format and the REPL/`-c`/`-f` paths all go through)
— it runs after the query has already produced its result and has no effect on what a `COPY`
writes to a file or what a downstream expression sees; call `variant_to_json` explicitly whenever
you need the JSON text as a value rather than merely to look at it.

Because it reuses the same whole-value serialization as `variant_to_json`, it inherits the same
gap: a column that's a Parquet-shredded **struct itself** (like the top-level `record` column,
where every field was shredded away) still displays as `NULL` — see "Known limitations" below.
Drill into a specific field first (`record:commit.record`, `variant_get(record, 'commit.record')`,
...), same as you would for `variant_to_json`.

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

### 2. Reading a JSON file — cast the parsed columns directly to Variant

DataFusion's JSON reader parses nested objects/arrays into native Arrow `Struct`/`List` types.
`cast_to_variant()` accepts any such value directly, no string round-trip needed:

```sh
$ cat events.json
{"id": 1, "payload": {"type": "click", "user": {"name": "Alice", "age": 30}, "tags": ["a", "b"]}}
{"id": 2, "payload": {"type": "view", "user": {"name": "Bob", "age": 25}, "tags": ["c"]}}
```

```sql
> create external table events stored as json location 'events.json';

> select id, variant_pretty(cast_to_variant(payload)) from events order by id;
+----+---------------------------------------------------------------------------------------------------------------+
| id | variant_pretty(cast_to_variant(events.payload))                                                               |
+----+---------------------------------------------------------------------------------------------------------------+
| 1  | {"tags": [ShortString("a"), ShortString("b")], "type": ShortString("click"), "user": {"age": Int64(30), ...}} |
| 2  | {"tags": [ShortString("c")], "type": ShortString("view"), "user": {"age": Int64(25), "name": ...}}            |
+----+---------------------------------------------------------------------------------------------------------------+

> select id, variant_get_field(cast_to_variant(payload), 'type', 'Utf8') as event_type
  from events order by id;
+----+------------+
| id | event_type |
+----+------------+
| 1  | click      |
| 2  | view       |
+----+------------+
```

### 3. Reading a Parquet/CSV file with a raw-JSON text column

An alternative to storing a Variant-typed column directly is to keep the semi-structured data as
plain JSON/text (e.g. a `payload_json TEXT` column in Parquet or CSV) and convert it to a Variant
**at query time** with `json_to_variant()`. This is simpler to reason about (no extension-type
metadata involved at all) and matches how
[`datafusion-variant`'s own tests](https://github.com/datafusion-contrib/datafusion-variant/tree/main/tests/test_files)
are written — but it's not required: see "Known limitations" below for what actually needs care
when storing Variant-typed columns in Parquet directly, as `out1.parquet` does.

```sql
> create external table events_csv stored as csv location 'events.csv' options ('has_header' 'true');

> copy (select * from events_csv) to 'events.parquet' stored as parquet;

> create external table events_p stored as parquet location 'events.parquet';

> select id,
         variant_get_field(json_to_variant(attrs_json), 'type', 'Utf8') as event_type,
         variant_to_json(variant_get(json_to_variant(attrs_json), 'user')) as user_json
  from events_p order by id;
+----+------------+----------------------------+
| id | event_type | user_json                  |
+----+------------+----------------------------+
| 1  | click      | {"age":30,"name":"Alice"}  |
| 2  | view       | {"age":25,"name":"Bob"}    |
+----+------------+----------------------------+
```

### 4. Paths, containment, and null-checking

```sql
> select variant_contains(json_to_variant('{"a": {"b": 1}}'), 'a.b');
true

> select variant_contains(json_to_variant('[10, 20, 30]'), '[1]');
true

> select is_variant_null(json_to_variant('null')), is_variant_null(json_to_variant('1'));
+------+-------+
| true | false |
+------+-------+

> select variant_object_keys(json_to_variant('{"a":1,"b":2}'));
[a, b]
```

`variant_get` splits the path on `.`/`[...]`; `variant_get_field` treats the key as a single
literal (useful for keys that themselves contain dots, e.g. OpenTelemetry attributes like
`http.response.status_code`):

```sql
> select variant_get_field(json_to_variant('{"http.response.status_code": 200}'),
                            'http.response.status_code', 'Int64');
200
```

### 5. Building and editing Variants

```sql
> select variant_pretty(
    variant_object_construct('name', json_to_variant('"Alice"'), 'age', json_to_variant('30'))
  );
{"age": Int8(30), "name": ShortString("Alice")}

> select variant_pretty(variant_object_insert(json_to_variant('{"a":1}'), 'b', json_to_variant('2')));
{"a": Int8(1), "b": Int8(2)}

> select variant_pretty(variant_object_delete(json_to_variant('{"a":1,"b":2}'), 'b'));
{"a": Int8(1)}

> select variant_pretty(variant_list_construct(json_to_variant('1'), json_to_variant('2')));
[Int8(1), Int8(2)]

> select variant_pretty(variant_list_insert(json_to_variant('[1,2]'), json_to_variant('3')));
[Int8(1), Int8(2), Int8(3)]

> select variant_pretty(variant_list_delete(json_to_variant('[1,2,3]'), 0));
[Int8(2), Int8(3)]
```

## Known limitations

**Reading *any* Variant column from Parquet needs a non-default DataFusion setting — already
handled for you.** DataFusion's default Parquet schema inference
(`datafusion.execution.parquet.skip_metadata`, default `true`) strips field-level Parquet
metadata — including the `ARROW:extension:name`/`ARROW:extension:metadata` tags that mark a
column as Variant — when it builds a table's schema. Every datafusion-variant UDF panics
(`Invalid argument error: Extension type name missing`) on a Variant column read this way,
regardless of whether the file was written by this CLI's own `COPY ... TO ... STORED AS PARQUET`
or, as with `out1.parquet`, by an external tool. This build sets
`datafusion.execution.parquet.skip_metadata = false` by default in `main.rs` (overridable via the
`DATAFUSION_EXECUTION_PARQUET_SKIP_METADATA` env var, same as upstream `datafusion-cli`'s other
defaults), so both cases just work; stock `datafusion-cli` would need
`SET datafusion.execution.parquet.skip_metadata = false;` run manually first.

**`variant_to_json`/`variant_pretty` return `NULL` for *any* column with shredding metadata,
even where there's real data to show.** You might expect them to at least return the unshredded
residual (the fields that weren't pulled into `typed_value`), but they don't attempt that
reconstruction at all — calling either function directly on a partially- or fully-shredded column
returns `NULL`/`Null` for every row, regardless of whether that row's residual is empty. For
example, if only `did`/`time_us`/`kind` are shredded (leaving `commit` itself untouched),
`variant_to_json(record)` still returns `NULL`, even though `variant_to_json(variant_get(record,
'commit'))` correctly returns `commit`'s full JSON. Path-based access (`variant_get`/
`variant_get_field`) is unaffected — it reads across `value`/`typed_value` correctly at every
level — which is why the `out1.parquet` examples above extract `commit.record` with `variant_get`
before calling `variant_to_json` on it, rather than calling `variant_to_json(record)` directly.

**`variant_get`/`variant_get_field`'s 2-argument form (no type hint) errors on a path that
resolves to a Parquet-shredded leaf.** `select variant_get(record, 'did') from bsky` fails with
`Invalid argument error: column types must match schema types, expected Struct("metadata": ...,
"value": ...) but found Struct("metadata": ..., "value": ..., "typed_value": ...)` — the
statically-planned return type assumes an unshredded `{metadata, value}` Variant, but the runtime
result for a shredded leaf still carries its `typed_value` column, and the two disagree. This
doesn't affect the 3-argument form (a type hint like `'Utf8'` sidesteps it entirely, since the
result is cast to a plain Arrow type instead of staying a Variant), and it doesn't affect paths
that resolve to an unshredded field (e.g. `commit.record`). It does affect the `:` operator above,
since bare `record:path` syntax has no room for a type hint — the registered planner works around
it by wrapping every `:` expansion in `variant_normalize(...)`, which re-serializes the result to
the plain unshredded form regardless of whether the path was shredded or not.

**`variant_object_construct`/`variant_list_construct` only accept scalar (literal) arguments.**
Passing a table column instead of a constant errors with `all arguments must be scalar, todo: how
do array arguments look like?`, so they can't currently reassemble a per-row object/list across a
table scan (only the literal-only examples above, with no `FROM` clause, work). DataFusion's own
`named_struct(...)`, combined with `variant_to_json(...)` for any Variant leaves, is the workaround
used in the `out1.parquet` example above.

## Version pinning

* `datafusion-cli` source is vendored from the
  [`54.1.0` tag](https://github.com/apache/datafusion/tree/54.1.0/datafusion-cli) of
  `apache/datafusion` (the latest version published to crates.io at the time of writing).
* `datafusion-variant` is pulled from its `main` branch via a pinned git revision (see
  `Cargo.toml`), because its published `0.1.0` crate on crates.io predates several of the
  functions documented above (it depends on an older, incompatible `datafusion` version). The
  pinned commit's own `Cargo.toml` targets `datafusion "54"` / `arrow "58.3"`, which is exactly
  what `datafusion-cli` 54.1.0 uses — so the two compile together as a single, unified dependency
  graph.

If you bump either dependency, make sure `arrow`/`arrow-schema`/`parquet` stay unified to a single
resolved version across the whole graph (`cargo tree -d` will show duplicates if not) — DataFusion
and `datafusion-variant` UDFs pass Arrow types across a trait boundary (`ScalarUDFImpl`), so two
different Arrow versions in the graph will fail to compile, not just warn.

## Credit

* [`apache/datafusion`](https://github.com/apache/datafusion) — DataFusion and `datafusion-cli`.
* [`datafusion-contrib/datafusion-variant`](https://github.com/datafusion-contrib/datafusion-variant) —
  the Variant scalar functions.
