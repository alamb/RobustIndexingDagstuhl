mod histogram;
mod index;
mod ingest;
mod query;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "rid",
    about = "Robust Indexes for Cloud Data of Evolving Structure -- demo CLI"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Ingest a JSONBench-style gzipped JSON-lines file into a Parquet file
    /// with a Variant column, shredding a configurable set of fields.
    Ingest(ingest::IngestArgs),
    /// Run a SQL query against a directory of ingested Parquet files and
    /// report how many files/rows were scanned vs. pruned.
    Query(query::QueryArgs),
    /// Print a histogram of field presence and JSON type across a
    /// line-by-line JSON dataset.
    Histogram(histogram::HistogramArgs),
    /// Launch the DataFusion + datafusion-variant REPL/CLI (vendored
    /// datafusion-cli, see query/README.md) for querying shredded Parquet
    /// Variant columns, e.g. `ingest`'s output.
    Repl(query_repl::ReplArgs),
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Ingest(args) => ingest::run(args),
        Command::Query(args) => query::run(args),
        Command::Histogram(args) => histogram::run(args),
        Command::Repl(args) => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            runtime
                .block_on(query_repl::run_repl(args))
                .map_err(|e| anyhow::anyhow!(e.to_string()))
        }
    }
}
