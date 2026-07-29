//! Stage 1.5: run a SQL query against a directory of ingested Parquet files
//! and report how many files/rows were scanned vs. pruned.
//!
//! `ingest`'s shredded fields (`did`, `time_us`, `kind`, `commit.*`) are
//! ordinary top-level/struct columns and can be queried directly, e.g.
//! `commit.collection = '...'`. Anything else -- unshredded or evolving
//! fields, like `commit.record.text` -- only lives in the full Variant
//! column, `record`, and is read back with `variant_get(record, '<path>',
//! '<arrow type>')` from `datafusion-variant` (see `../query` for a fuller
//! reference REPL wired up with the same UDFs).
//!
//! Before executing, the query's (tree-style) physical plan is printed via
//! `EXPLAIN`. While it runs, a progress bar tracks rows/files scanned by
//! polling the same `DataSourceExec` metrics the final report reads --
//! they're updated in place as the scan proceeds, so re-reading them
//! mid-execution is safe.
//!
//! `SELECT DISTINCT <field> FROM <table>` is special-cased: if every input
//! file has a `distinct_values` index embedded for that field (see
//! `ingest --distinct-index-field` and `../index.rs`), it's answered
//! straight from those embedded indexes -- no row group data (or even a
//! DataFusion session) is touched at all. Anything else falls through to
//! the normal DataFusion path above.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Args;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionConfig;
use datafusion::logical_expr::{ExplainFormat, ScalarUDF};
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanVisitor, accept};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_variant::{
    CastToVariantUdf, IsVariantNullUdf, JsonToVariantUdf, VariantContainsUdf, VariantGetFieldUdf,
    VariantGetUdf, VariantListConstruct, VariantListDelete, VariantListInsert,
    VariantNormalizeUdf, VariantObjectConstruct, VariantObjectDelete, VariantObjectInsert,
    VariantObjectKeys, VariantPretty, VariantToJsonUdf,
};
use indicatif::{ProgressBar, ProgressStyle};
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::file::reader::{FileReader, SerializedFileReader};

use crate::index;

/// Name of the top-level Variant column `ingest` writes each record into.
const VARIANT_COLUMN: &str = "record";

#[derive(Args)]
pub struct QueryArgs {
    /// Directory containing the input Parquet files to query
    #[arg(long, default_value = "bsky")]
    input: PathBuf,

    /// SQL query to run (table name: --table)
    #[arg(long, conflicts_with = "example")]
    query: Option<String>,

    /// Run the Nth built-in example query instead of --query (1-based; see
    /// --list-examples). Defaults to 1 if neither --query nor --example is given.
    #[arg(long, value_name = "N", conflicts_with = "query")]
    example: Option<usize>,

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
        for (i, (name, sql)) in example_queries(&args.table).into_iter().enumerate() {
            println!("  {}. {name}:\n     {sql}\n", i + 1);
        }
        return Ok(());
    }

    let input = args.input;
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
            let n = args.example.unwrap_or(1);
            let examples = example_queries(&args.table);
            let index = n
                .checked_sub(1)
                .filter(|&i| i < examples.len())
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "--example {n} is out of range: there are {} example queries (see --list-examples)",
                        examples.len()
                    )
                })?;
            let (name, sql) = examples.into_iter().nth(index).unwrap();
            if args.example.is_some() {
                println!("Running example query {n} ('{name}'):\n");
            } else {
                println!("No --query given; running example query {n} ('{name}'):\n");
            }
            sql
        }
    };

    if let Some(field) = parse_select_distinct(&sql, &args.table) {
        let start = Instant::now();
        match try_distinct_index_query(&files, &field)? {
            Some(values) => {
                println!("Query: {sql}\n");
                println!(
                    "Served from the embedded distinct-values index for '{field}' -- \
                     no row groups scanned.\n"
                );
                for value in &values {
                    println!("  {value}");
                }
                println!();
                print_index_report(input_files, input_rows, values.len(), start.elapsed());
                return Ok(());
            }
            None => {
                println!(
                    "No embedded distinct-values index for '{field}' on all {input_files} \
                     input file(s) -- falling back to a full scan.\n"
                );
            }
        }
    }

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
                 WHERE commit.collection = 'app.bsky.feed.post' \
                   AND variant_get({col}, 'commit.record.text', 'Utf8') LIKE '%hello%' \
                   AND time_us > 1690000000000000"
            ),
        ),
        (
            "collection-counts",
            format!(
                "SELECT commit.collection AS collection, count(*) AS n \
                 FROM {table} GROUP BY collection ORDER BY n DESC"
            ),
        ),
        (
            "recent-posts",
            format!(
                "SELECT did, time_us \
                 FROM {table} \
                 WHERE commit.collection = 'app.bsky.feed.post' \
                 ORDER BY time_us DESC LIMIT 20"
            ),
        ),
        (
            "distinct-kind",
            format!("SELECT DISTINCT kind FROM {table}"),
        ),
    ]
}

/// Recognize `SELECT DISTINCT <field> FROM <table>` (optionally with a
/// trailing `;`), so it can be served straight from an embedded
/// distinct-values index instead of a normal scan. Anything else (extra
/// clauses, multiple columns, a different shape entirely, ...) returns
/// `None` and falls through to the regular DataFusion path.
fn parse_select_distinct(sql: &str, table: &str) -> Option<String> {
    let cleaned = sql.trim().trim_end_matches(';').trim();
    let tokens: Vec<&str> = cleaned.split_whitespace().collect();
    let [select, distinct, field, from, from_table] = tokens[..] else {
        return None;
    };
    if select.eq_ignore_ascii_case("select")
        && distinct.eq_ignore_ascii_case("distinct")
        && from.eq_ignore_ascii_case("from")
        && from_table.eq_ignore_ascii_case(table)
    {
        Some(field.to_string())
    } else {
        None
    }
}

/// Try to answer `SELECT DISTINCT <field> FROM <table>` purely from each
/// input file's embedded distinct-values index, without opening any row
/// group data. Returns `None` if any input file is missing the index for
/// `field`, so the caller can fall back to a normal scan.
fn try_distinct_index_query(files: &[PathBuf], field: &str) -> Result<Option<Vec<String>>> {
    let mut values: BTreeSet<String> = BTreeSet::new();
    for file in files {
        match index::read_distinct_values_index(file, field)? {
            Some(file_values) => values.extend(file_values),
            None => return Ok(None),
        }
    }
    Ok(Some(values.into_iter().collect()))
}

/// Report for a query served entirely from an embedded index: no row groups
/// (or even files, beyond their footers) were scanned. Shaped like
/// `print_report`'s output so the two are directly comparable.
fn print_index_report(input_files: usize, input_rows: u64, rows_returned: usize, elapsed: Duration) {
    println!("Input files: {}", format_count(input_files as u64));
    println!("Input files after pruning: {}", format_count(0));
    println!("Rows pruned: {}", format_count(input_rows));
    println!("Input rows: {}", format_count(input_rows));
    println!("Rows scanned: {}", format_count(0));
    println!("Rows filtered: {}", format_count(0));
    println!();
    println!("Rows returned: {}", format_count(rows_returned as u64));
    println!("Query latency: {elapsed:.2?}");
}

async fn run_query(
    table: &str,
    input: &Path,
    schema: &Schema,
    sql: &str,
    input_files: usize,
    input_rows: u64,
) -> Result<()> {
    let mut session_config = SessionConfig::new();
    // Render EXPLAIN output as a tree rather than the default indented form.
    session_config.options_mut().explain.format = ExplainFormat::Tree;
    let ctx = SessionContext::new_with_config(session_config);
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

    let explain_batches = ctx
        .sql(&format!("EXPLAIN {sql}"))
        .await
        .context("planning EXPLAIN")?
        .collect()
        .await
        .context("running EXPLAIN")?;
    println!(
        "{}",
        pretty_format_batches(&explain_batches).context("formatting EXPLAIN output")?
    );
    println!();

    let start = Instant::now();
    let df = ctx.sql(sql).await.context("planning query")?;
    let physical_plan = df
        .create_physical_plan()
        .await
        .context("creating physical plan")?;

    let progress = build_progress_bar(input_files, input_rows)?;
    let poll_plan = Arc::clone(&physical_plan);
    let poll_progress = progress.clone();
    let poll_task = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            update_progress(&poll_plan, &poll_progress, input_files, input_rows);
        }
    });

    let task_ctx = ctx.task_ctx();
    let batches_result =
        datafusion::physical_plan::collect(Arc::clone(&physical_plan), task_ctx).await;
    poll_task.abort();
    let batches = batches_result.context("executing query")?;
    let elapsed = start.elapsed();

    // One last snapshot in case execution finished between poll ticks.
    update_progress(&physical_plan, &progress, input_files, input_rows);
    progress.finish_and_clear();

    let output_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();

    let mut scan_metrics = ScanMetrics::default();
    accept(physical_plan.as_ref(), &mut scan_metrics)
        .map_err(|e: DataFusionError| anyhow::anyhow!(e))
        .context("collecting execution metrics")?;

    print_report(input_files, input_rows, &scan_metrics, output_rows, elapsed);

    Ok(())
}

/// Build the progress bar shown while the query executes: the bar itself
/// tracks rows scanned (the more granular signal), with the file count
/// shown alongside as a message.
fn build_progress_bar(input_files: usize, input_rows: u64) -> Result<ProgressBar> {
    let progress = ProgressBar::new(input_rows);
    progress.set_style(
        ProgressStyle::with_template(
            "{spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] rows {pos}/{len} -- {msg}",
        )
        .context("building progress bar style")?
        .progress_chars("#>-"),
    );
    progress.set_message(format!("files 0/{input_files}"));
    Ok(progress)
}

/// Re-read the `DataSourceExec` scan metrics from the (still executing)
/// physical plan and reflect the current rows/files scanned in `progress`.
fn update_progress(
    plan: &Arc<dyn ExecutionPlan>,
    progress: &ProgressBar,
    input_files: usize,
    input_rows: u64,
) {
    let mut metrics = ScanMetrics::default();
    if accept(plan.as_ref(), &mut metrics).is_err() {
        return;
    }
    progress.set_position(metrics.rows_scanned.min(input_rows));
    progress.set_message(format!(
        "files {}/{input_files}",
        metrics.files_matched.min(input_files as u64)
    ));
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
/// physical plan's `DataSourceExec` node(s). Can be read at any point during
/// execution (for the live progress bar) or after it completes (for the
/// final report) -- the underlying metrics are updated in place as the scan
/// runs.
#[derive(Default)]
struct ScanMetrics {
    /// Rows produced by the scan so far (post row-group/page pruning).
    rows_scanned: u64,
    /// Files that have started being read so far (i.e. not skipped by
    /// file-level pruning), whether or not they've finished.
    files_matched: u64,
    /// Files skipped entirely via file-level statistics, without opening them.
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
            self.files_matched += pruning_metrics.matched() as u64;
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
