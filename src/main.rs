mod histogram;
mod ingest;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "robustindexing", about = "Robust Indexes for Cloud Data of Evolving Structure -- demo CLI")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Ingest a JSONBench-style gzipped JSON-lines file into a Parquet file
    /// with a Variant column, shredding a configurable set of fields.
    Ingest(ingest::IngestArgs),
    /// Print a histogram of field presence and JSON type across a
    /// line-by-line JSON dataset.
    Histogram(histogram::HistogramArgs),
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Ingest(args) => ingest::run(args),
        Command::Histogram(args) => histogram::run(args),
    }
}
