//! Stage 1.5: run a SQL query against a directory of ingested Parquet files
//! and report how many files/rows were scanned vs. pruned.
//!
//! The Variant column written by `ingest` is named `record`; nested and
//! unshredded fields are read back with `variant_get(record, '<path>',
//! '<arrow type>')` from `datafusion-variant` (see `../query` for a fuller
//! reference REPL wired up with the same UDFs).

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Args;
use datafusion::arrow::datatypes::Schema;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::ScalarUDF;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanVisitor, accept};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_variant::{
    CastToVariantUdf, IsVariantNullUdf, JsonToVariantUdf, VariantContainsUdf, VariantGetFieldUdf,
    VariantGetUdf, VariantListConstruct, VariantListDelete, VariantListInsert,
    VariantNormalizeUdf, VariantObjectConstruct, VariantObjectDelete, VariantObjectInsert,
    VariantObjectKeys, VariantPretty, VariantToJsonUdf,
};
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::file::reader::{FileReader, SerializedFileReader};

/// Name of the top-level Variant column `ingest` writes each record into.
const VARIANT_COLUMN: &str = "record";

#[derive(Args)]
pub struct QueryArgs {
    /// Directory containing the input Parquet files to query
    #[arg(long, required_unless_present = "list_examples")]
    input: Option<PathBuf>,

    /// SQL query to run (table name: --table). If omitted, runs a built-in
    /// example query -- see --list-examples for the full set.
    #[arg(long)]
    query: Option<String>,

    /// Name the input directory is registered under as a SQL table
    #[arg(long, default_value = "bsky")]
    table: String,

    /// Print the built-in example queries and exit
    #[arg(long, default_value_t = false)]
    list_examples: bool,
}

pub fn run(args: QueryArgs) -> Result<()> {
    if args.list_examples {
        println!("Example queries (table name: {}):\n", args.table);
        for (name, sql) in example_queries(&args.table) {
            println!("  {name}:\n    {sql}\n");
        }
        return Ok(());
    }

    let input = args.input.expect("required unless --list-examples");
    if !input.is_dir() {
        bail!("--input {} is not a directory", input.display());
    }

    let files = discover_parquet_files(&input)?;
    if files.is_empty() {
        bail!("no .parquet files found in {}", input.display());
    }
    let input_files = files.len();
    let input_rows = total_input_rows(&files)?;

    let sql = match args.query {
        Some(sql) => sql,
        None => {
            let (name, sql) = example_queries(&args.table).remove(0);
            println!("No --query given; running example query '{name}':\n");
            sql
        }
    };

    // DataFusion's own Parquet schema inference (used by `CREATE EXTERNAL
    // TABLE`/`ListingTable`) drops the custom Arrow extension type metadata
    // that marks the `record` column as a Variant, so `variant_get` can't
    // recognize it. Read the schema directly with arrow-rs instead, which
    // preserves it, and hand it to DataFusion as an explicit schema.
    let schema = load_arrow_schema(&files[0])?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;
    runtime.block_on(run_query(
        &args.table,
        &input,
        &schema,
        &sql,
        input_files,
        input_rows,
    ))
}

fn load_arrow_schema(path: &Path) -> Result<Schema> {
    let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let meta = ArrowReaderMetadata::load(&file, Default::default())
        .with_context(|| format!("reading arrow schema for {}", path.display()))?;
    Ok(meta.schema().as_ref().clone())
}

fn discover_parquet_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .with_context(|| format!("reading input directory {}", dir.display()))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "parquet"))
        .collect();
    files.sort();
    Ok(files)
}

fn total_input_rows(files: &[PathBuf]) -> Result<u64> {
    let mut total = 0u64;
    for path in files {
        let file =
            File::open(path).with_context(|| format!("opening {}", path.display()))?;
        let reader = SerializedFileReader::new(file)
            .with_context(|| format!("reading parquet metadata for {}", path.display()))?;
        total += reader.metadata().file_metadata().num_rows() as u64;
    }
    Ok(total)
}

fn example_queries(table: &str) -> Vec<(&'static str, String)> {
    let col = VARIANT_COLUMN;
    vec![
        (
            "text-search",
            format!(
                "SELECT * FROM {table} \
                 WHERE variant_get({col}, 'commit.collection', 'Utf8') = 'app.bsky.feed.post' \
                   AND variant_get({col}, 'commit.record.text', 'Utf8') LIKE '%hello%' \
                   AND variant_get({col}, 'time_us', 'Int64') > 1690000000000000"
            ),
        ),
        (
            "collection-counts",
            format!(
                "SELECT variant_get({col}, 'commit.collection', 'Utf8') AS collection, count(*) AS n \
                 FROM {table} GROUP BY collection ORDER BY n DESC"
            ),
        ),
        (
            "recent-posts",
            format!(
                "SELECT variant_get({col}, 'did', 'Utf8') AS did, \
                        variant_get({col}, 'time_us', 'Int64') AS time_us \
                 FROM {table} \
                 WHERE variant_get({col}, 'commit.collection', 'Utf8') = 'app.bsky.feed.post' \
                 ORDER BY time_us DESC LIMIT 20"
            ),
        ),
    ]
}

async fn run_query(
    table: &str,
    input: &Path,
    schema: &Schema,
    sql: &str,
    input_files: usize,
    input_rows: u64,
) -> Result<()> {
    let ctx = SessionContext::new();
    register_variant_udfs(&ctx);

    let location = input.canonicalize().unwrap_or_else(|_| input.to_path_buf());
    ctx.register_parquet(
        table,
        &location.display().to_string(),
        ParquetReadOptions::new().schema(schema),
    )
    .await
    .context("registering input directory as a table")?;

    println!("Query: {sql}\n");

    let start = Instant::now();
    let df = ctx.sql(sql).await.context("planning query")?;
    let physical_plan = df
        .create_physical_plan()
        .await
        .context("creating physical plan")?;
    let task_ctx = ctx.task_ctx();
    let batches =
        datafusion::physical_plan::collect(Arc::clone(&physical_plan), task_ctx)
            .await
            .context("executing query")?;
    let elapsed = start.elapsed();

    let output_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();

    let mut scan_metrics = ScanMetrics::default();
    accept(physical_plan.as_ref(), &mut scan_metrics)
        .map_err(|e: DataFusionError| anyhow::anyhow!(e))
        .context("collecting execution metrics")?;

    print_report(input_files, input_rows, &scan_metrics, output_rows, elapsed);

    Ok(())
}

fn register_variant_udfs(ctx: &SessionContext) {
    for udf in [
        ScalarUDF::new_from_impl(CastToVariantUdf::default()),
        ScalarUDF::new_from_impl(IsVariantNullUdf::default()),
        ScalarUDF::new_from_impl(JsonToVariantUdf::default()),
        ScalarUDF::new_from_impl(VariantContainsUdf::default()),
        ScalarUDF::new_from_impl(VariantGetUdf::default()),
        ScalarUDF::new_from_impl(VariantGetFieldUdf::default()),
        ScalarUDF::new_from_impl(VariantListConstruct::default()),
        ScalarUDF::new_from_impl(VariantListDelete::default()),
        ScalarUDF::new_from_impl(VariantListInsert::default()),
        ScalarUDF::new_from_impl(VariantNormalizeUdf::default()),
        ScalarUDF::new_from_impl(VariantObjectConstruct::default()),
        ScalarUDF::new_from_impl(VariantObjectDelete::default()),
        ScalarUDF::new_from_impl(VariantObjectInsert::default()),
        ScalarUDF::new_from_impl(VariantObjectKeys::default()),
        ScalarUDF::new_from_impl(VariantPretty::default()),
        ScalarUDF::new_from_impl(VariantToJsonUdf::default()),
    ] {
        ctx.register_udf(udf);
    }
}

/// Rows/files actually visited by the Parquet scan, gathered from the
/// physical plan's `DataSourceExec` node(s) after execution.
#[derive(Default)]
struct ScanMetrics {
    rows_scanned: u64,
    files_pruned: u64,
}

impl ExecutionPlanVisitor for ScanMetrics {
    type Error = DataFusionError;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> std::result::Result<bool, Self::Error> {
        if plan.name() != "DataSourceExec" {
            return Ok(true);
        }
        let Some(node_metrics) = plan.metrics() else {
            return Ok(true);
        };

        self.rows_scanned += node_metrics.output_rows().unwrap_or(0) as u64;

        if let Some(MetricValue::PruningMetrics {
            pruning_metrics, ..
        }) = node_metrics.sum_by_name("files_ranges_pruned_statistics")
        {
            self.files_pruned += pruning_metrics.pruned() as u64;
        }

        Ok(true)
    }
}

fn print_report(
    input_files: usize,
    input_rows: u64,
    metrics: &ScanMetrics,
    output_rows: u64,
    elapsed: Duration,
) {
    let files_after_pruning = (input_files as u64).saturating_sub(metrics.files_pruned);
    let rows_pruned = input_rows.saturating_sub(metrics.rows_scanned);
    let rows_filtered = metrics.rows_scanned.saturating_sub(output_rows);

    println!("Input files: {}", format_count(input_files as u64));
    println!(
        "Input files after pruning: {}",
        format_count(files_after_pruning)
    );
    println!("Rows pruned: {}", format_count(rows_pruned));
    println!("Input rows: {}", format_count(input_rows));
    println!("Rows scanned: {}", format_count(metrics.rows_scanned));
    println!("Rows filtered: {}", format_count(rows_filtered));
    println!();
    println!("Rows returned: {}", format_count(output_rows));
    println!("Query latency: {elapsed:.2?}");
}

fn format_count(n: u64) -> String {
    let digits = n.to_string();
    let grouped: String = digits
        .as_bytes()
        .rchunks(3)
        .rev()
        .map(|chunk| std::str::from_utf8(chunk).unwrap())
        .collect::<Vec<_>>()
        .join(",");
    grouped
}
