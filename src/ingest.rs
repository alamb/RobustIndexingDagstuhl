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

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow::array::{Array, ArrayRef, RecordBatch, StringArray, StructArray, UInt64Array};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema};
use clap::{Args, ValueEnum};
use flate2::read::GzDecoder;
use indicatif::{ProgressBar, ProgressStyle};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet_variant::VariantPath;
use parquet_variant_compute::{GetOptions, json_to_variant, variant_get};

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
    #[arg(long, required_unless_present = "list_shred_fields")]
    output: Option<PathBuf>,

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
            println!("  {path:<20} {data_type:?}{}", if *nullable { " (nullable)" } else { "" });
        }
        return Ok(());
    }

    let input = args.input.clone().expect("required unless --list-shred-fields");
    let output = args.output.clone().expect("required unless --list-shred-fields");
    let shred_fields = resolve_shred_fields(&args.shred_fields)?;

    let input_files = discover_input_files(&input)?;

    if input_files.len() == 1 {
        ingest_one_file(&input_files[0], &output, &shred_fields, &args)?;
        return Ok(());
    }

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

    let mut total_rows: u64 = 0;
    let mut failed: Vec<PathBuf> = Vec::new();
    for (i, input_file) in input_files.iter().enumerate() {
        let output_file = output.join(parquet_output_name(input_file));
        println!(
            "[{}/{}] {} -> {}",
            i + 1,
            input_files.len(),
            input_file.display(),
            output_file.display()
        );
        // Don't let one bad file (corrupt data, an unsupported edge case, ...)
        // abort the whole batch -- report it and keep going.
        match ingest_one_file(input_file, &output_file, &shred_fields, &args) {
            Ok(rows) => total_rows += rows,
            Err(e) => {
                eprintln!("Error ingesting {}: {e:#}", input_file.display());
                // don't leave a truncated/invalid .parquet file behind for a
                // failed input -- the ArrowWriter may already have created
                // one and written a header before hitting the error.
                let _ = std::fs::remove_file(&output_file);
                failed.push(input_file.clone());
            }
        }
        println!();
    }

    println!(
        "Wrote {total_rows} rows across {} of {} files to {}",
        input_files.len() - failed.len(),
        input_files.len(),
        output.display()
    );
    if !failed.is_empty() {
        println!("\n{} file(s) failed to ingest:", failed.len());
        for path in &failed {
            println!("  {}", path.display());
        }
        bail!("{} of {} input files failed to ingest", failed.len(), input_files.len());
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
            .filter(|path| path.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("gz")))
            .collect();
        files.sort();
        if files.is_empty() {
            bail!("no .gz files found in input directory {}", input.display());
        }
        Ok(files)
    } else if input.is_file() {
        Ok(vec![input.to_path_buf()])
    } else {
        bail!("--input {} is neither a file nor a directory", input.display());
    }
}

/// Derive an output Parquet filename from an input filename, stripping a
/// trailing `.gz` and/or `.json` (e.g. `file_0001.json.gz` -> `file_0001.parquet`).
fn parquet_output_name(input: &Path) -> PathBuf {
    let file_name = input.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let stem = file_name.strip_suffix(".gz").unwrap_or(&file_name);
    let stem = stem.strip_suffix(".json").unwrap_or(stem);
    PathBuf::from(format!("{stem}.parquet"))
}

/// Ingest a single gzipped JSON-lines file into a single Parquet file.
/// Returns the number of rows written.
fn ingest_one_file(
    input: &Path,
    output: &Path,
    shred_fields: &[ShredField],
    args: &IngestArgs,
) -> Result<u64> {
    let gz_file =
        File::open(input).with_context(|| format!("opening input file {}", input.display()))?;
    let compressed_len = gz_file
        .metadata()
        .with_context(|| format!("reading metadata for {}", input.display()))?
        .len();

    let progress = ProgressBar::new(compressed_len);
    progress.set_style(
        ProgressStyle::with_template(
            "{spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, eta {eta}) -- {msg}",
        )
        .context("building progress bar style")?
        .progress_chars("#>-"),
    );

    let reader = BufReader::new(GzDecoder::new(progress.wrap_read(gz_file)));

    let props = WriterProperties::builder()
        .set_compression(args.compression.into())
        .build();

    let mut writer: Option<ArrowWriter<File>> = None;
    let mut batch_lines: Vec<String> = Vec::with_capacity(args.batch_size);
    let mut next_row_id: u64 = 0;
    let mut total_rows: u64 = 0;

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
            &mut batch_lines,
            &mut next_row_id,
        )?;
        total_rows += n as u64;
        progress.set_message(format!("{total_rows} rows"));
    }
    progress.finish_and_clear();

    match writer {
        Some(writer) => {
            writer.close()?;
        }
        None => bail!("input file {} contained no records", input.display()),
    }

    print_summary(output, total_rows, shred_fields)?;
    Ok(total_rows)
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
fn get_shred_path(record: &ArrayRef, path: &str, data_type: &DataType) -> Result<ArrayRef> {
    let variant_path =
        VariantPath::try_from(path).with_context(|| format!("parsing shred path '{path}'"))?;
    let as_type = Arc::new(Field::new(path, data_type.clone(), true));
    let options = GetOptions::new_with_path(variant_path).with_as_type(Some(as_type));
    variant_get(record, options).with_context(|| format!("extracting shred path '{path}'"))
}

fn resolve_shred_fields(spec: &str) -> Result<Vec<ShredField>> {
    let spec = spec.trim();
    if spec.is_empty() || spec.eq_ignore_ascii_case("none") {
        return Ok(Vec::new());
    }
    spec.split(',')
        .map(str::trim)
        .map(|name| {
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
                    anyhow::anyhow!(
                        "unknown shred field '{name}'. Known fields: {}",
                        known.join(", ")
                    )
                })
        })
        .collect()
}

fn print_summary(output: &Path, total_rows: u64, shred_fields: &[ShredField]) -> Result<()> {
    let file_size = std::fs::metadata(output)?.len();

    println!();
    println!("Wrote {total_rows} rows to {}", output.display());
    println!("File size: {}", human_bytes(file_size));
    if shred_fields.is_empty() {
        println!("Shredded fields: none (pure Variant column)");
    } else {
        let names: Vec<_> = shred_fields.iter().map(|f| f.path).collect();
        println!("Shredded fields: {}", names.join(", "));
    }

    let file = File::open(output)?;
    let reader = SerializedFileReader::new(file)?;
    let metadata = reader.metadata();

    let mut sizes: BTreeMap<String, i64> = BTreeMap::new();
    for row_group in metadata.row_groups() {
        for column in row_group.columns() {
            *sizes.entry(column.column_path().string()).or_insert(0) += column.compressed_size();
        }
    }

    println!();
    println!("Per-column compressed size:");
    let mut sorted: Vec<_> = sizes.into_iter().collect();
    sorted.sort_by_key(|(_, size)| std::cmp::Reverse(*size));
    for (path, size) in sorted {
        println!("  {path:<60} {}", human_bytes(size as u64));
    }

    Ok(())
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
