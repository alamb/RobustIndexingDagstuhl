//! Stage 1: JSON-lines (gzip) -> Parquet with a Variant column.
//!
//! The whole JSON record is stored as a Variant. A configurable subset of
//! fields ("shred fields") is additionally decomposed into typed columns
//! nested inside that Variant column (Parquet Variant shredding), so that
//! commonly-queried, always-present fields get normal columnar encoding and
//! predicate pushdown while the rest of the (structurally variable) record
//! stays available as semi-structured data.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow::array::{Array, ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use clap::{Args, ValueEnum};
use flate2::read::GzDecoder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet_variant_compute::{ShreddedSchemaBuilder, json_to_variant, shred_variant};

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
    /// Path to the input gzipped JSON-lines file (e.g. file_0001.json.gz)
    #[arg(long, required_unless_present = "list_shred_fields")]
    input: Option<PathBuf>,

    /// Path to the output Parquet file
    #[arg(long, required_unless_present = "list_shred_fields")]
    output: Option<PathBuf>,

    /// Comma separated list of dotted field paths to shred into typed
    /// columns inside the Variant, or "none" to store every record as a
    /// pure (unshredded) Variant. See --list-shred-fields for the set of
    /// fields this demo knows how to shred.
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

    let input = args.input.expect("required unless --list-shred-fields");
    let output = args.output.expect("required unless --list-shred-fields");

    let shred_fields = resolve_shred_fields(&args.shred_fields)?;
    let shred_type = if shred_fields.is_empty() {
        None
    } else {
        Some(build_shred_type(&shred_fields)?)
    };

    let gz_file =
        File::open(&input).with_context(|| format!("opening input file {}", input.display()))?;
    let reader = BufReader::new(GzDecoder::new(gz_file));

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
                &output,
                &props,
                shred_type.as_ref(),
                &mut batch_lines,
                &mut next_row_id,
            )?;
            total_rows += n as u64;
            if args.limit.is_some_and(|limit| total_rows >= limit) {
                break;
            }
        }
    }
    if !batch_lines.is_empty() {
        let n = flush_batch(
            &mut writer,
            &output,
            &props,
            shred_type.as_ref(),
            &mut batch_lines,
            &mut next_row_id,
        )?;
        total_rows += n as u64;
    }

    match writer {
        Some(writer) => {
            writer.close()?;
        }
        None => bail!("input file {} contained no records", input.display()),
    }

    print_summary(&output, total_rows, &shred_fields)?;
    Ok(())
}

/// Convert one batch of raw JSON-line strings into a `(row_id, record)`
/// RecordBatch and write it out, lazily creating the ArrowWriter (whose
/// schema depends on the Variant/shredding layout) from the first batch.
/// Returns the number of rows written.
fn flush_batch(
    writer: &mut Option<ArrowWriter<File>>,
    output: &Path,
    props: &WriterProperties,
    shred_type: Option<&DataType>,
    lines: &mut Vec<String>,
    next_row_id: &mut u64,
) -> Result<usize> {
    let json_array: ArrayRef = Arc::new(StringArray::from(std::mem::take(lines)));
    let variant_array = json_to_variant(&json_array)?;
    let record = match shred_type {
        Some(shred_type) => shred_variant(&variant_array, shred_type)?,
        None => variant_array,
    };

    let record_field = record.field("record");
    let record_array: ArrayRef = record.into();
    let n = record_array.len();

    let row_id_array: ArrayRef = Arc::new(UInt64Array::from_iter_values(
        *next_row_id..*next_row_id + n as u64,
    ));
    *next_row_id += n as u64;

    let schema = Arc::new(Schema::new(vec![
        Field::new("row_id", DataType::UInt64, false),
        record_field,
    ]));
    let batch = RecordBatch::try_new(schema.clone(), vec![row_id_array, record_array])?;

    if writer.is_none() {
        let file = File::create(output)
            .with_context(|| format!("creating output file {}", output.display()))?;
        *writer = Some(ArrowWriter::try_new(file, schema, Some(props.clone()))?);
    }
    writer.as_mut().unwrap().write(&batch)?;

    Ok(n)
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

fn build_shred_type(fields: &[ShredField]) -> Result<DataType> {
    let mut builder = ShreddedSchemaBuilder::new();
    for field in fields {
        builder = builder
            .with_path(field.path, (&field.data_type, field.nullable))
            .with_context(|| format!("adding shred path '{}'", field.path))?;
    }
    Ok(builder.build())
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
