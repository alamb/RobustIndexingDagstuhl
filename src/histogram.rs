//! Field presence/type histogram for a line-by-line JSON dataset.
//!
//! Reads a JSON-lines file (optionally gzipped), walks every record's JSON
//! tree, and tallies, for each dotted field path, how many records contain
//! it and with which JSON type(s). Fields inside arrays are folded into the
//! same path as the array itself (no index component), so e.g. an array of
//! objects under `tags` contributes both an "array" type occurrence at
//! `tags` and, from its elements, entries at `tags.<key>`. This mirrors the
//! "evolving structure" scenario the rest of this demo cares about: a field
//! that is sometimes an object and sometimes a string shows up as one row
//! with both an ObjectOccurrences and a StringOccurrences count.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Args;
use flate2::read::GzDecoder;
use serde_json::Value;

const TYPE_COLUMNS: &[&str] = &["object", "array", "string", "number", "bool", "null"];

#[derive(Args)]
pub struct HistogramArgs {
    /// Path to the input JSON-lines file. Gzip is auto-detected from a
    /// ".gz" extension unless overridden with --gzip.
    #[arg(long)]
    input: PathBuf,

    /// Force gzip decoding on/off instead of auto-detecting from the file extension
    #[arg(long)]
    gzip: Option<bool>,

    /// Stop after this many records
    #[arg(long)]
    limit: Option<u64>,

    /// Only print fields present in at least this many records
    #[arg(long, default_value_t = 1)]
    min_occurrences: u64,

    /// Only print the top N fields by occurrence count
    #[arg(long)]
    top: Option<usize>,
}

#[derive(Default)]
struct PathStats {
    occurrences: u64,
    type_counts: BTreeMap<&'static str, u64>,
}

pub fn run(args: HistogramArgs) -> Result<()> {
    let gzip = args
        .gzip
        .unwrap_or_else(|| args.input.extension().is_some_and(|ext| ext == "gz"));

    let file = File::open(&args.input)
        .with_context(|| format!("opening input file {}", args.input.display()))?;
    let reader: Box<dyn Read> = if gzip {
        Box::new(GzDecoder::new(file))
    } else {
        Box::new(file)
    };
    let reader = BufReader::new(reader);

    let mut stats: HashMap<String, PathStats> = HashMap::new();
    let mut total_records: u64 = 0;
    let mut parse_errors: u64 = 0;
    let mut record_paths: HashMap<String, HashSet<&'static str>> = HashMap::new();

    for line in reader.lines() {
        let line = line.context("reading a line of input")?;
        if line.is_empty() {
            continue;
        }

        record_paths.clear();
        match serde_json::from_str::<Value>(&line) {
            Ok(value) => walk(&value, "", &mut record_paths),
            Err(_) => {
                parse_errors += 1;
                continue;
            }
        }

        for (path, types) in &record_paths {
            let entry = stats.entry(path.clone()).or_default();
            entry.occurrences += 1;
            for ty in types {
                *entry.type_counts.entry(ty).or_insert(0) += 1;
            }
        }

        total_records += 1;
        if args.limit.is_some_and(|limit| total_records >= limit) {
            break;
        }
    }

    print_field_table(
        total_records,
        parse_errors,
        &stats,
        args.min_occurrences,
        args.top,
    );
    print_distribution(&stats, total_records);
    print_type_diversity(&stats);
    Ok(())
}

/// Record, into `out`, the JSON type of every field reachable from `value`
/// via a dotted path rooted at `path` (empty for the record root). Array
/// elements are visited under the array's own path rather than an indexed
/// child path.
fn walk(value: &Value, path: &str, out: &mut HashMap<String, HashSet<&'static str>>) {
    match value {
        Value::Object(map) => {
            for (key, child_value) in map {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                out.entry(child_path.clone())
                    .or_default()
                    .insert(type_name(child_value));
                walk(child_value, &child_path, out);
            }
        }
        Value::Array(elements) => {
            for element in elements {
                out.entry(path.to_string())
                    .or_default()
                    .insert(type_name(element));
                walk(element, path, out);
            }
        }
        _ => {}
    }
}

fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn print_field_table(
    total_records: u64,
    parse_errors: u64,
    stats: &HashMap<String, PathStats>,
    min_occurrences: u64,
    top: Option<usize>,
) {
    println!("Records processed: {total_records}");
    if parse_errors > 0 {
        println!("Lines skipped (JSON parse error): {parse_errors}");
    }
    println!("Distinct fields: {}", stats.len());
    println!();

    let mut rows: Vec<_> = stats
        .iter()
        .filter(|(_, s)| s.occurrences >= min_occurrences)
        .collect();
    rows.sort_by(|(path_a, a), (path_b, b)| {
        b.occurrences
            .cmp(&a.occurrences)
            .then_with(|| path_a.cmp(path_b))
    });
    if let Some(top) = top {
        rows.truncate(top);
    }

    let active_columns: Vec<&str> = TYPE_COLUMNS
        .iter()
        .filter(|ty| rows.iter().any(|(_, s)| s.type_counts.contains_key(**ty)))
        .copied()
        .collect();

    let field_width = rows
        .iter()
        .map(|(path, _)| path.len())
        .max()
        .unwrap_or(5)
        .max(5);

    print!("{:<field_width$}  {:>11}", "Field", "Occurrences");
    for ty in &active_columns {
        let mut label = ty.to_string();
        if let Some(first) = label.get_mut(0..1) {
            first.make_ascii_uppercase();
        }
        print!("  {:>15}", format!("{label}Occurrences"));
    }
    println!();

    for (path, s) in &rows {
        print!("{path:<field_width$}  {:>11}", s.occurrences);
        for ty in &active_columns {
            print!("  {:>15}", s.type_counts.get(ty).copied().unwrap_or(0));
        }
        println!();
    }
}

// Bucket edges (percent of records a field is present in) and their labels.
// Log-ish spacing: most schemas are a handful of near-universal fields plus a
// long tail of increasingly rare ones, so linear 10-point buckets leave that
// tail invisible in one "0-10%" bucket. These edges spread it out instead.
const DISTRIBUTION_EDGES: &[(f64, &str)] = &[
    (0.0, "0"),
    (0.001, "0.001"),
    (0.01, "0.01"),
    (0.1, "0.1"),
    (10.0, "10"),
    (50.0, "50"),
    (100.0, "100"),
];
const DISTRIBUTION_BAR_WIDTH: usize = 40;

/// Print a bar chart of how many fields fall into each bucket of "present in
/// X% of records", using the (non-linear) edges in `DISTRIBUTION_EDGES`.
/// This is a distribution over *fields*, independent of any
/// --min-occurrences/--top filtering applied to the per-field table.
fn print_distribution(stats: &HashMap<String, PathStats>, total_records: u64) {
    if total_records == 0 || stats.is_empty() {
        return;
    }

    let num_buckets = DISTRIBUTION_EDGES.len() - 1;
    let mut bucket_counts = vec![0u64; num_buckets];
    for s in stats.values() {
        let pct = s.occurrences as f64 / total_records as f64 * 100.0;
        let bucket = (0..num_buckets)
            .find(|&i| pct < DISTRIBUTION_EDGES[i + 1].0)
            .unwrap_or(num_buckets - 1);
        bucket_counts[bucket] += 1;
    }
    let max_bucket_count = bucket_counts.iter().copied().max().unwrap_or(0);

    let label_width = (0..num_buckets)
        .map(|i| {
            format!(
                "{}-{}%",
                DISTRIBUTION_EDGES[i].1,
                DISTRIBUTION_EDGES[i + 1].1
            )
            .len()
        })
        .max()
        .unwrap_or(0);

    println!();
    println!("Field-frequency distribution ({} fields):", stats.len());
    println!();
    for (i, count) in bucket_counts.iter().enumerate() {
        let label = format!(
            "{}-{}%",
            DISTRIBUTION_EDGES[i].1,
            DISTRIBUTION_EDGES[i + 1].1
        );
        let filled = if max_bucket_count == 0 {
            0
        } else {
            (*count as f64 / max_bucket_count as f64 * DISTRIBUTION_BAR_WIDTH as f64).round()
                as usize
        };
        let bar = "#".repeat(filled);
        println!("{label:>label_width$}  {bar:<DISTRIBUTION_BAR_WIDTH$}  {count}");
    }
}

const MAX_TYPE_DIVERSITY_BUCKET: usize = 4;

/// Print a bar chart of how many fields are monomorphic vs. polymorphic:
/// how many appear as exactly 1 JSON type across the dataset, how many as
/// 2, 3, or 4-or-more (there are only 6 possible JSON types, so "4+" covers
/// the rest). Highly polymorphic fields are exactly the "evolving structure"
/// columns that are poor shredding candidates.
fn print_type_diversity(stats: &HashMap<String, PathStats>) {
    if stats.is_empty() {
        return;
    }

    let mut bucket_counts = [0u64; MAX_TYPE_DIVERSITY_BUCKET];
    for s in stats.values() {
        let num_types = s.type_counts.len().max(1);
        bucket_counts[num_types.min(MAX_TYPE_DIVERSITY_BUCKET) - 1] += 1;
    }
    let max_bucket_count = bucket_counts.iter().copied().max().unwrap_or(0);

    println!();
    println!(
        "Field type-diversity distribution ({} fields):",
        stats.len()
    );
    println!();
    for (i, count) in bucket_counts.iter().enumerate() {
        let label = if i + 1 == MAX_TYPE_DIVERSITY_BUCKET {
            format!("{}+ types", i + 1)
        } else {
            format!("{} type{}", i + 1, if i == 0 { "" } else { "s" })
        };
        let filled = if max_bucket_count == 0 {
            0
        } else {
            (*count as f64 / max_bucket_count as f64 * DISTRIBUTION_BAR_WIDTH as f64).round()
                as usize
        };
        let bar = "#".repeat(filled);
        println!("{label:>9}  {bar:<DISTRIBUTION_BAR_WIDTH$}  {count}");
    }
}
