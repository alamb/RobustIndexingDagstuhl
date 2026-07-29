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
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Ingest(args) => ingest::run(args),
    }
}
