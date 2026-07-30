//! Stage 1: JSON-lines (gzip) -> Parquet with a Variant column.
//!
//! The whole JSON record is stored, untouched, as a Variant. A configurable
//! subset of fields ("shred fields") is additionally extracted -- with
//! `parquet_variant_compute::variant_get` -- into separate, plain
//! (non-Variant) top-level columns (dotted paths like `commit.rev` are
//! grouped into a nested `commit` struct column), so that commonly-queried,
//! always-present fields get normal columnar encoding, statistics and
//! predicate pushdown, while the rest of the (structurally variable) record
//! stays available as semi-structured data in the untouched Variant column.
//!
//! Multiple input files are ingested in parallel, up to one per CPU core,
//! each with its own progress bar; per-file statistics are aggregated into a
//! single summary printed at the end rather than one per file.

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use anyhow::{Context, Result, bail};
use arrow::array::{Array, ArrayRef, RecordBatch, StringArray, StructArray, UInt64Array};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema};
use clap::{Args, ValueEnum};
use flate2::read::GzDecoder;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet_variant::VariantPath;
use parquet_variant_compute::{GetOptions, json_to_variant, variant_get};

use crate::index::{self, DistinctValuesBuilder, IndexBuilder};

/// Fields we know how to shred out of a bsky/JSONBench envelope, and the
/// type we shred them to. `did`/`time_us`/`kind` are present on every
/// record; the `commit.*` fields are present whenever `kind == "commit"`
/// (the vast majority of rows) but e.g. `commit.record`'s shape varies
/// wildly by `commit.collection` (post vs. like vs. follow vs. ...) which is
/// exactly the "evolving structure" part that stays inside the Variant.
const KNOWN_FIELDS: &[(&str, DataType, bool)] = &[
    ("did", DataType::Utf8, false),
    ("time_us", DataType::Int64, false),
    ("kind", DataType::Utf8, false),
    ("commit.rev", DataType::Utf8, true),
    ("commit.operation", DataType::Utf8, true),
    ("commit.collection", DataType::Utf8, true),
    ("commit.rkey", DataType::Utf8, true),
    ("commit.cid", DataType::Utf8, true),
];

const DEFAULT_SHRED_FIELDS: &str =
    "did,time_us,kind,commit.rev,commit.operation,commit.collection,commit.rkey,commit.cid";

#[derive(Args)]
pub struct IngestArgs {
    /// Path to an input gzipped JSON-lines file (e.g. file_0001.json.gz), or
    /// a directory of them (every *.gz file in the directory is ingested;
    /// --output must then be a directory too)
    #[arg(long, required_unless_present = "list_shred_fields")]
    input: Option<PathBuf>,

    /// Path to the output Parquet file. If --input resolves to more than one
    /// file, this is instead a directory that gets one same-named .parquet
    /// file per input file (created if it doesn't already exist)
    #[arg(long, default_value = "bsky")]
    output: PathBuf,

    /// Comma separated list of dotted field paths to extract into
    /// separate, plain top-level columns (dotted paths like `commit.rev`
    /// are grouped into a nested `commit` struct column; the `record`
    /// column is always a full, untouched Variant regardless of this
    /// setting), or "none" to skip the extra columns entirely. See
    /// --list-shred-fields for the set of fields this demo knows how to
    /// extract.
    #[arg(long, default_value = DEFAULT_SHRED_FIELDS)]
    shred_fields: String,

    /// Print the known shreddable fields and exit
    #[arg(long, default_value_t = false)]
    list_shred_fields: bool,

    /// Dotted field path to build a distinct-values index on (embedded in
    /// the output Parquet file's footer -- see `query`'s `SELECT DISTINCT
    /// <field>` handling). May be given more than once; must be one of the
    /// known shreddable fields (see --list-shred-fields) and must be Utf8.
    #[arg(long = "distinct-index-field")]
    distinct_index_field: Vec<String>,

    /// Dotted field path (resolved against the whole-record Variant, e.g.
    /// `commit.record.text`; unlike --distinct-index-field this need not be
    /// a known shreddable field) to build an embedded tantivy full-text
    /// index on, keyed by row_id. May be given more than once. Rows where
    /// the path isn't present (e.g. `commit.record.text` on a non-post row)
    /// are simply left out of the index.
    #[arg(long = "text-index-field")]
    text_index_field: Vec<String>,

    /// Number of JSON records per Arrow RecordBatch / Parquet write
    #[arg(long, default_value_t = 8192)]
    batch_size: usize,

    /// Stop after approximately this many records (rounded up to --batch-size)
    #[arg(long)]
    limit: Option<u64>,

    /// Parquet compression codec
    #[arg(long, value_enum, default_value_t = CompressionArg::Zstd)]
    compression: CompressionArg,
}

#[derive(Copy, Clone, ValueEnum)]
enum CompressionArg {
    Uncompressed,
    Snappy,
    Zstd,
}

impl From<CompressionArg> for Compression {
    fn from(value: CompressionArg) -> Self {
        match value {
            CompressionArg::Uncompressed => Compression::UNCOMPRESSED,
            CompressionArg::Snappy => Compression::SNAPPY,
            CompressionArg::Zstd => Compression::ZSTD(ZstdLevel::default()),
        }
    }
}

struct ShredField {
    path: &'static str,
    data_type: DataType,
    nullable: bool,
}

pub fn run(args: IngestArgs) -> Result<()> {
    if args.list_shred_fields {
        println!("Known shreddable fields:");
        for (path, data_type, nullable) in KNOWN_FIELDS {
            println!(
                "  {path:<20} {data_type:?}{}",
                if *nullable { " (nullable)" } else { "" }
            );
        }
        return Ok(());
    }

    let input = args
        .input
        .clone()
        .expect("required unless --list-shred-fields");
    let output = args.output.clone();
    let shred_fields = resolve_shred_fields(&args.shred_fields)?;
    let index_fields = resolve_index_fields(&args.distinct_index_field)?;
    let text_index_fields = resolve_text_index_fields(&args.text_index_field)?;

    let input_files = discover_input_files(&input)?;
    let single_file_mode = input_files.len() == 1;

    if !single_file_mode {
        if output.is_file() {
            bail!(
                "--output {} is an existing file, but --input {} resolved to {} files -- \
                 --output must be a directory",
                output.display(),
                input.display(),
                input_files.len()
            );
        }
        std::fs::create_dir_all(&output)
            .with_context(|| format!("creating output directory {}", output.display()))?;
    }

    let num_workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(input_files.len());

    let queue: Mutex<VecDeque<PathBuf>> = Mutex::new(input_files.iter().cloned().collect());
    let (tx, rx) = mpsc::channel::<(PathBuf, PathBuf, Result<FileStats>)>();
    let multi = MultiProgress::new();

    let overall = multi.add(ProgressBar::new(input_files.len() as u64));
    overall.set_style(
        ProgressStyle::with_template("{prefix:.bold} [{elapsed_precise}] files {pos}/{len}")
            .context("building progress bar style")?,
    );
    overall.set_prefix("overall");

    let (stats, failed, ok_count) = std::thread::scope(|scope| -> Result<_> {
        for _ in 0..num_workers {
            let tx = tx.clone();
            let queue = &queue;
            let multi = &multi;
            let output = &output;
            let shred_fields = &shred_fields;
            let index_fields = &index_fields;
            let text_index_fields = &text_index_fields;
            let args = &args;
            scope.spawn(move || {
                loop {
                    let input_file = queue.lock().unwrap().pop_front();
                    let Some(input_file) = input_file else { break };
                    let output_file = if single_file_mode {
                        output.clone()
                    } else {
                        output.join(parquet_output_name(&input_file))
                    };

                    let bar = multi.add(ProgressBar::new(0));
                    let result = ingest_one_file(
                        &input_file,
                        &output_file,
                        shred_fields,
                        index_fields,
                        text_index_fields,
                        args,
                        &bar,
                    );
                    multi.remove(&bar);

                    if tx.send((input_file, output_file, result)).is_err() {
                        break;
                    }
                }
            });
        }
        // Drop our own sender so the receive loop below ends once every
        // worker (each holding its own clone) has finished.
        drop(tx);

        let mut stats = AggregateStats::default();
        let mut failed: Vec<(PathBuf, String)> = Vec::new();
        let mut ok_count = 0usize;
        for (input_file, output_file, result) in rx {
            match result {
                Ok(file_stats) => {
                    stats.add(file_stats);
                    ok_count += 1;
                }
                Err(e) => {
                    // Plain eprintln! here gets clobbered by the progress bars'
                    // redraws; multi.println() prints above them instead.
                    let _ =
                        multi.println(format!("Error ingesting {}: {e:#}", input_file.display()));
                    // don't leave a truncated/invalid .parquet file behind for a
                    // failed input -- the ArrowWriter may already have created
                    // one and written a header before hitting the error.
                    let _ = std::fs::remove_file(&output_file);
                    failed.push((input_file, format!("{e:#}")));
                }
            }
            overall.inc(1);
        }
        failed.sort_by(|a, b| a.0.cmp(&b.0));
        Ok((stats, failed, ok_count))
    })?;
    overall.finish_and_clear();

    print_aggregate_summary(
        &output,
        &stats,
        &shred_fields,
        &index_fields,
        &text_index_fields,
        ok_count,
        input_files.len(),
    );

    if !failed.is_empty() {
        println!("\n{} file(s) failed to ingest:", failed.len());
        for (path, error) in &failed {
            println!("  {}: {error}", path.display());
        }
        bail!(
            "{} of {} input files failed to ingest",
            failed.len(),
            input_files.len()
        );
    }
    Ok(())
}

/// Resolve `--input` into the list of files to ingest: itself if it's a
/// file, or every `*.gz` file it contains (sorted) if it's a directory.
fn discover_input_files(input: &Path) -> Result<Vec<PathBuf>> {
    if input.is_dir() {
        let mut files: Vec<PathBuf> = std::fs::read_dir(input)
            .with_context(|| format!("reading input directory {}", input.display()))?
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.path())
            .filter(|path| path.is_file())
            .filter(|path| {
                path.extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"))
            })
            .collect();
        files.sort();
        if files.is_empty() {
            bail!("no .gz files found in input directory {}", input.display());
        }
        Ok(files)
    } else if input.is_file() {
        Ok(vec![input.to_path_buf()])
    } else {
        bail!(
            "--input {} is neither a file nor a directory",
            input.display()
        );
    }
}

/// Derive an output Parquet filename from an input filename, stripping a
/// trailing `.gz` and/or `.json` (e.g. `file_0001.json.gz` -> `file_0001.parquet`).
fn parquet_output_name(input: &Path) -> PathBuf {
    let file_name = input
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let stem = file_name.strip_suffix(".gz").unwrap_or(&file_name);
    let stem = stem.strip_suffix(".json").unwrap_or(stem);
    PathBuf::from(format!("{stem}.parquet"))
}

/// A `Read` wrapper that counts the total number of bytes read through it.
struct CountingReader<R> {
    inner: R,
    count: Arc<AtomicU64>,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.count.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

/// Per-file statistics, merged into an [`AggregateStats`] once the file
/// finishes.
struct FileStats {
    rows: u64,
    compressed_bytes: u64,
    uncompressed_bytes: u64,
    output_bytes: u64,
    column_sizes: BTreeMap<String, i64>,
}

/// Statistics summed across every input file, printed once at the end
/// instead of after each individual file.
#[derive(Default)]
struct AggregateStats {
    rows: u64,
    compressed_bytes: u64,
    uncompressed_bytes: u64,
    output_bytes: u64,
    column_sizes: BTreeMap<String, i64>,
}

impl AggregateStats {
    fn add(&mut self, file: FileStats) {
        self.rows += file.rows;
        self.compressed_bytes += file.compressed_bytes;
        self.uncompressed_bytes += file.uncompressed_bytes;
        self.output_bytes += file.output_bytes;
        for (path, size) in file.column_sizes {
            *self.column_sizes.entry(path).or_insert(0) += size;
        }
    }
}

fn progress_style() -> Result<ProgressStyle> {
    Ok(ProgressStyle::with_template(
        "{prefix:20.bold} {spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}) {msg}",
    )
    .context("building progress bar style")?
    .progress_chars("#>-"))
}

/// Ingest a single gzipped JSON-lines file into a single Parquet file.
/// `progress` is a bar already registered with the caller's `MultiProgress`;
/// this function owns its style/length/messages for the duration of the call.
fn ingest_one_file(
    input: &Path,
    output: &Path,
    shred_fields: &[ShredField],
    index_fields: &[ShredField],
    text_index_fields: &[String],
    args: &IngestArgs,
    progress: &ProgressBar,
) -> Result<FileStats> {
    let gz_file =
        File::open(input).with_context(|| format!("opening input file {}", input.display()))?;
    let compressed_bytes = gz_file
        .metadata()
        .with_context(|| format!("reading metadata for {}", input.display()))?
        .len();

    progress.set_length(compressed_bytes);
    progress.set_style(progress_style()?);
    progress.set_prefix(
        input
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned(),
    );

    let uncompressed_bytes = Arc::new(AtomicU64::new(0));
    let counting_reader = CountingReader {
        inner: GzDecoder::new(progress.wrap_read(gz_file)),
        count: Arc::clone(&uncompressed_bytes),
    };
    let reader = BufReader::new(counting_reader);

    let props = WriterProperties::builder()
        .set_compression(args.compression.into())
        .build();

    let mut writer: Option<ArrowWriter<File>> = None;
    let mut batch_lines: Vec<String> = Vec::with_capacity(args.batch_size);
    let mut next_row_id: u64 = 0;
    let mut total_rows: u64 = 0;
    let mut index_builders: Vec<IndexBuilder> = index_fields
        .iter()
        .map(|f| IndexBuilder::DistinctValues(DistinctValuesBuilder::new(f.path)))
        .collect();
    for field in text_index_fields {
        index_builders.push(IndexBuilder::FullText(index::TextIndexBuilder::new(field)?));
    }

    for line in reader.lines() {
        let line = line.context("reading a line of input")?;
        if line.is_empty() {
            continue;
        }
        batch_lines.push(line);

        if batch_lines.len() >= args.batch_size {
            let n = flush_batch(
                &mut writer,
                output,
                &props,
                shred_fields,
                &mut index_builders,
                &mut batch_lines,
                &mut next_row_id,
            )?;
            total_rows += n as u64;
            progress.set_message(format!("{total_rows} rows"));
            if args.limit.is_some_and(|limit| total_rows >= limit) {
                break;
            }
        }
    }
    if !batch_lines.is_empty() {
        let n = flush_batch(
            &mut writer,
            output,
            &props,
            shred_fields,
            &mut index_builders,
            &mut batch_lines,
            &mut next_row_id,
        )?;
        total_rows += n as u64;
        progress.set_message(format!("{total_rows} rows"));
    }
    progress.finish_and_clear();

    let mut writer = match writer {
        Some(writer) => writer,
        None => bail!("input file {} contained no records", input.display()),
    };
    index::embed_indexes(&mut writer, index_builders)?;
    writer.close()?;

    let output_bytes = std::fs::metadata(output)
        .with_context(|| format!("reading metadata for {}", output.display()))?
        .len();
    let column_sizes = read_column_sizes(output)?;

    Ok(FileStats {
        rows: total_rows,
        compressed_bytes,
        uncompressed_bytes: uncompressed_bytes.load(Ordering::Relaxed),
        output_bytes,
        column_sizes,
    })
}

/// Convert one batch of raw JSON-line strings into a `(row_id, ...shredded,
/// record)` RecordBatch and write it out, lazily creating the ArrowWriter
/// (whose schema depends on which fields are shredded) from the first batch.
/// Returns the number of rows written.
fn flush_batch(
    writer: &mut Option<ArrowWriter<File>>,
    output: &Path,
    props: &WriterProperties,
    shred_fields: &[ShredField],
    index_builders: &mut [IndexBuilder],
    lines: &mut Vec<String>,
    next_row_id: &mut u64,
) -> Result<usize> {
    let json_array: ArrayRef = Arc::new(StringArray::from(std::mem::take(lines)));
    let variant_array = json_to_variant(&json_array)?;
    let record_field = variant_array.field("record");
    let record_array: ArrayRef = variant_array.into();
    let n = record_array.len();

    let row_id_array: ArrayRef = Arc::new(UInt64Array::from_iter_values(
        *next_row_id..*next_row_id + n as u64,
    ));
    *next_row_id += n as u64;

    for builder in index_builders.iter_mut() {
        let values = get_shred_path(&record_array, builder.field(), &DataType::Utf8)?;
        builder.observe(&row_id_array, &values)?;
    }

    let mut fields = vec![Field::new("row_id", DataType::UInt64, false)];
    let mut arrays: Vec<ArrayRef> = vec![row_id_array];

    for (field, array) in build_shredded_columns(&record_array, shred_fields)? {
        fields.push(field);
        arrays.push(array);
    }

    fields.push(record_field);
    arrays.push(record_array);

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays)?;

    if writer.is_none() {
        let file = File::create(output)
            .with_context(|| format!("creating output file {}", output.display()))?;
        *writer = Some(ArrowWriter::try_new(file, schema, Some(props.clone()))?);
    }
    writer.as_mut().unwrap().write(&batch)?;

    Ok(n)
}

/// Extract `fields` out of `record` (the whole-record Variant) with
/// `variant_get`, into separate plain (non-Variant) top-level columns.
/// Fields with a dotted path (e.g. `commit.rev`) are grouped into a nested
/// struct column named after their first path segment (e.g. `commit`).
fn build_shredded_columns(
    record: &ArrayRef,
    fields: &[ShredField],
) -> Result<Vec<(Field, ArrayRef)>> {
    let mut top_level: Vec<(Field, ArrayRef)> = Vec::new();
    let mut groups: BTreeMap<&str, Vec<(FieldRef, ArrayRef)>> = BTreeMap::new();

    for field in fields {
        let array = get_shred_path(record, field.path, &field.data_type)?;
        match field.path.split_once('.') {
            None => top_level.push((
                Field::new(field.path, field.data_type.clone(), field.nullable),
                array,
            )),
            Some((prefix, suffix)) => groups.entry(prefix).or_default().push((
                Arc::new(Field::new(suffix, field.data_type.clone(), field.nullable)),
                array,
            )),
        }
    }

    for (prefix, sub_fields) in groups {
        let (sub_fields, sub_arrays): (Vec<_>, Vec<_>) = sub_fields.into_iter().unzip();
        let group_array = StructArray::try_new(Fields::from(sub_fields), sub_arrays, None)
            .with_context(|| format!("assembling shredded group '{prefix}'"))?;
        top_level.push((
            Field::new(prefix, group_array.data_type().clone(), false),
            Arc::new(group_array),
        ));
    }

    Ok(top_level)
}

/// Extract the value at `path` out of the whole-record `record` Variant
/// array, cast to `data_type`. Missing paths come back as nulls.
pub(crate) fn get_shred_path(
    record: &ArrayRef,
    path: &str,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let variant_path =
        VariantPath::try_from(path).with_context(|| format!("parsing shred path '{path}'"))?;
    let as_type = Arc::new(Field::new(path, data_type.clone(), true));
    let options = GetOptions::new_with_path(variant_path).with_as_type(Some(as_type));
    variant_get(record, options).with_context(|| format!("extracting shred path '{path}'"))
}

fn lookup_known_field(name: &str) -> Result<ShredField> {
    KNOWN_FIELDS
        .iter()
        .find(|(path, ..)| *path == name)
        .map(|(path, data_type, nullable)| ShredField {
            path,
            data_type: data_type.clone(),
            nullable: *nullable,
        })
        .ok_or_else(|| {
            let known: Vec<_> = KNOWN_FIELDS.iter().map(|(p, ..)| *p).collect();
            anyhow::anyhow!("unknown field '{name}'. Known fields: {}", known.join(", "))
        })
}

fn resolve_shred_fields(spec: &str) -> Result<Vec<ShredField>> {
    let spec = spec.trim();
    if spec.is_empty() || spec.eq_ignore_ascii_case("none") {
        return Ok(Vec::new());
    }
    spec.split(',')
        .map(str::trim)
        .map(lookup_known_field)
        .collect()
}

/// Resolve `--distinct-index-field` values into known fields, checked
/// up front for a Utf8 type (the only kind [`index::DistinctValuesBuilder`]
/// currently supports).
fn resolve_index_fields(specs: &[String]) -> Result<Vec<ShredField>> {
    specs
        .iter()
        .map(|name| {
            let field = lookup_known_field(name)?;
            if field.data_type != DataType::Utf8 {
                bail!(
                    "--distinct-index-field '{name}': distinct-values index only supports \
                     Utf8 fields, but '{name}' is {:?}",
                    field.data_type
                );
            }
            Ok(field)
        })
        .collect()
}

/// Resolve `--text-index-field` values: unlike `--distinct-index-field`,
/// these are dotted paths resolved against the whole-record Variant (not
/// restricted to [`KNOWN_FIELDS`]), since the interesting text fields (e.g.
/// `commit.record.text`) live inside `record`'s evolving, per-collection
/// structure rather than as a shredded top-level column. Just trims
/// whitespace; an unresolvable path fails when the first batch is indexed.
fn resolve_text_index_fields(specs: &[String]) -> Result<Vec<String>> {
    Ok(specs.iter().map(|s| s.trim().to_string()).collect())
}

/// Read a freshly-written Parquet file's footer and sum each column's
/// compressed size across all of its row groups.
fn read_column_sizes(output: &Path) -> Result<BTreeMap<String, i64>> {
    let file = File::open(output)?;
    let reader = SerializedFileReader::new(file)?;
    let metadata = reader.metadata();

    let mut sizes: BTreeMap<String, i64> = BTreeMap::new();
    for row_group in metadata.row_groups() {
        for column in row_group.columns() {
            *sizes.entry(column.column_path().string()).or_insert(0) += column.compressed_size();
        }
    }
    Ok(sizes)
}

fn print_aggregate_summary(
    output: &Path,
    stats: &AggregateStats,
    shred_fields: &[ShredField],
    index_fields: &[ShredField],
    text_index_fields: &[String],
    ok_files: usize,
    total_files: usize,
) {
    println!();
    println!(
        "Wrote {} rows across {ok_files} of {total_files} file(s) to {}",
        stats.rows,
        output.display()
    );
    println!(
        "Input size (.gz):      {}",
        human_bytes(stats.compressed_bytes)
    );
    println!(
        "Input size (JSON):     {}",
        human_bytes(stats.uncompressed_bytes)
    );
    println!("Output size (parquet): {}", human_bytes(stats.output_bytes));
    if shred_fields.is_empty() {
        println!("Shredded fields: none (pure Variant column)");
    } else {
        let names: Vec<_> = shred_fields.iter().map(|f| f.path).collect();
        println!("Shredded fields: {}", names.join(", "));
    }
    if index_fields.is_empty() {
        println!("Distinct-values indexes: none");
    } else {
        let names: Vec<_> = index_fields.iter().map(|f| f.path).collect();
        println!("Distinct-values indexes: {}", names.join(", "));
    }
    if text_index_fields.is_empty() {
        println!("Full-text indexes: none");
    } else {
        println!("Full-text indexes: {}", text_index_fields.join(", "));
    }

    println!();
    println!("Per-column compressed size (aggregate across all files):");
    let mut sorted: Vec<_> = stats.column_sizes.iter().collect();
    sorted.sort_by_key(|(_, size)| std::cmp::Reverse(**size));
    for (path, size) in sorted {
        println!("  {path:<60} {}", human_bytes(*size as u64));
    }
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} {}", UNITS[unit])
    } else {
        format!("{size:.2} {}", UNITS[unit])
    }
}
