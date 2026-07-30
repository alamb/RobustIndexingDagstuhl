//! Embedded per-file indexes: extra bytes written into a Parquet file's body
//! after its last row group but before the Thrift footer, with their
//! offset/length recorded in the footer's key/value metadata so a reader can
//! find them again without touching any row group data. Follows the pattern
//! from [Embedding User-Defined Indexes in Apache Parquet Files][blog].
//!
//! All of a file's index locations are recorded together under one footer
//! key ([`INDEX_METADATA_KEY`]) as a JSON array of [`IndexDescriptor`]s, so a
//! single file can carry more than one field/kind of index. Two kinds exist:
//! [`IndexKind::DistinctValues`] and [`IndexKind::FullText`] (a tantivy
//! index over one field's text values, keyed by `row_id`); adding another
//! means adding an [`IndexKind`] variant and a matching [`IndexBuilder`] arm.
//!
//! [blog]: https://datafusion.apache.org/blog/2025/07/14/user-defined-parquet-indexes/

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use arrow::array::{Array, ArrayRef, StringArray, UInt64Array};
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::{FileMetaData, KeyValue};
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::{Deserialize, Serialize};
use tantivy::collector::DocSetCollector;
use tantivy::directory::RamDirectory;
use tantivy::query::QueryParser;
use tantivy::schema::{STORED, Schema, TEXT, Value};
use tantivy::{Directory, Index, IndexSettings, IndexWriter, TantivyDocument, doc};

/// Footer key/value metadata key under which a file's embedded index
/// descriptors are recorded, as a JSON array.
const INDEX_METADATA_KEY: &str = "rid.indexes";

/// Kinds of embedded index this demo knows how to build/read.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexKind {
    DistinctValues,
    FullText,
}

/// Where one embedded index's bytes live within a Parquet file, recorded in
/// the footer so a reader can seek straight to them.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct IndexDescriptor {
    field: String,
    kind: IndexKind,
    offset: u64,
    length: u64,
}

/// Accumulates one field's distinct string values as batches stream past
/// during ingest of a single output file.
pub struct DistinctValuesBuilder {
    field: String,
    values: BTreeSet<String>,
}

impl DistinctValuesBuilder {
    pub fn new(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            values: BTreeSet::new(),
        }
    }

    /// Fold one batch's worth of this field's values into the running
    /// distinct set. `array` must already hold just this field's values
    /// (e.g. extracted from the record Variant), as a Utf8 array.
    fn observe(&mut self, array: &ArrayRef) -> Result<()> {
        let strings = array
            .as_any()
            .downcast_ref::<StringArray>()
            .with_context(|| {
                format!(
                    "distinct-values index on '{}': expected a Utf8 array",
                    self.field
                )
            })?;
        self.values
            .extend(strings.iter().flatten().map(str::to_string));
        Ok(())
    }
}

/// One file within a serialized tantivy index blob, so [`TextIndexBuilder`]'s
/// output can be reconstituted into an in-memory tantivy `Directory` on the
/// read side. Tantivy indexes are a handful of small files (`meta.json` plus
/// one set of segment component files per segment); this just concatenates
/// their bytes with a manifest recording each one's name/offset/length.
#[derive(Serialize, Deserialize)]
struct TantivyFileEntry {
    name: String,
    offset: u64,
    length: u64,
}

/// Builds a tantivy full-text index over one field's text values, keyed by
/// `row_id`, as batches stream past during ingest of a single output file.
/// Rows where the field is absent (e.g. non-post rows when indexing
/// `commit.record.text`, which only `app.bsky.feed.post` records carry) are
/// simply not added to the index.
///
/// Built in a tantivy `RamDirectory` (never touches disk); [`Self::finish`]
/// reads that directory's files back out and packs them into a single blob
/// (see [`TantivyFileEntry`]) for [`embed_indexes`] to write into the
/// Parquet file body, the same as [`DistinctValuesBuilder`]'s JSON bytes.
pub struct TextIndexBuilder {
    field: String,
    ram_directory: RamDirectory,
    index: Index,
    writer: IndexWriter,
    row_id_field: tantivy::schema::Field,
    text_field: tantivy::schema::Field,
}

impl TextIndexBuilder {
    pub fn new(field: impl Into<String>) -> Result<Self> {
        let field = field.into();

        let mut schema_builder = Schema::builder();
        let row_id_field = schema_builder.add_u64_field("row_id", STORED);
        let text_field = schema_builder.add_text_field("text", TEXT);
        let schema = schema_builder.build();

        let ram_directory = RamDirectory::create();
        let index = Index::create(ram_directory.clone(), schema, IndexSettings::default())
            .with_context(|| format!("creating in-memory tantivy index for '{field}'"))?;
        let writer: IndexWriter = index
            .writer(50_000_000)
            .with_context(|| format!("creating tantivy index writer for '{field}'"))?;

        Ok(Self {
            field,
            ram_directory,
            index,
            writer,
            row_id_field,
            text_field,
        })
    }

    /// Fold one batch's worth of `(row_id, text)` pairs into the tantivy
    /// index being built. `row_ids` and `text` must be parallel arrays (same
    /// length, same row order); a null `text` value skips that row.
    fn observe(&mut self, row_ids: &ArrayRef, text: &ArrayRef) -> Result<()> {
        let row_ids = row_ids
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("full-text index: expected a UInt64 row_id array")?;
        let text = text
            .as_any()
            .downcast_ref::<StringArray>()
            .with_context(|| {
                format!("full-text index on '{}': expected a Utf8 array", self.field)
            })?;
        for (row_id, value) in row_ids.iter().zip(text.iter()) {
            let (Some(row_id), Some(value)) = (row_id, value) else {
                continue;
            };
            self.writer
                .add_document(doc!(self.row_id_field => row_id, self.text_field => value))
                .with_context(|| format!("indexing row {row_id} for '{}'", self.field))?;
        }
        Ok(())
    }

    /// Commit the index and pack its files into a single self-describing
    /// blob: file bytes concatenated back to back, followed by a JSON
    /// manifest of `[{name, offset, length}, ...]`, followed by an 8-byte
    /// little-endian offset pointing at that manifest.
    fn finish(mut self) -> Result<Vec<u8>> {
        self.writer.commit().context("committing tantivy index")?;
        // Drop the writer (releasing its lock file) before reading the
        // directory's files back out.
        drop(self.writer);

        let mut files: Vec<PathBuf> = self
            .index
            .directory()
            .list_managed_files()
            .into_iter()
            .collect();
        files.sort();

        let mut blob = Vec::new();
        let mut manifest = Vec::with_capacity(files.len());
        for path in &files {
            let bytes = self
                .ram_directory
                .atomic_read(path)
                .with_context(|| format!("reading tantivy index file {path:?}"))?;
            manifest.push(TantivyFileEntry {
                name: path.to_string_lossy().into_owned(),
                offset: blob.len() as u64,
                length: bytes.len() as u64,
            });
            blob.extend_from_slice(&bytes);
        }

        let manifest_json =
            serde_json::to_vec(&manifest).context("serializing tantivy file manifest")?;
        let manifest_offset = blob.len() as u64;
        blob.extend_from_slice(&manifest_json);
        blob.extend_from_slice(&manifest_offset.to_le_bytes());
        Ok(blob)
    }
}

/// One field's index still being built for the file currently being
/// written. An enum (rather than a trait object) since every kind is known
/// statically -- add a variant here alongside a new [`IndexKind`] for future
/// index types.
pub enum IndexBuilder {
    DistinctValues(DistinctValuesBuilder),
    FullText(TextIndexBuilder),
}

impl IndexBuilder {
    pub fn field(&self) -> &str {
        match self {
            IndexBuilder::DistinctValues(b) => &b.field,
            IndexBuilder::FullText(b) => &b.field,
        }
    }

    /// Fold one batch's worth of this field's values (already extracted from
    /// the record Variant, see [`DistinctValuesBuilder::observe`]) into the
    /// index being built. `row_ids` is only used by [`IndexKind::FullText`]
    /// (a full-text index needs to know which row each value came from;
    /// [`IndexKind::DistinctValues`] doesn't care).
    pub fn observe(&mut self, row_ids: &ArrayRef, array: &ArrayRef) -> Result<()> {
        match self {
            IndexBuilder::DistinctValues(b) => b.observe(array),
            IndexBuilder::FullText(b) => b.observe(row_ids, array),
        }
    }

    fn kind(&self) -> IndexKind {
        match self {
            IndexBuilder::DistinctValues(_) => IndexKind::DistinctValues,
            IndexBuilder::FullText(_) => IndexKind::FullText,
        }
    }

    fn finish(self) -> Result<Vec<u8>> {
        match self {
            IndexBuilder::DistinctValues(b) => {
                let values: Vec<String> = b.values.into_iter().collect();
                serde_json::to_vec(&values).context("serializing distinct-values index")
            }
            IndexBuilder::FullText(b) => b.finish(),
        }
    }
}

/// Serialize every builder's accumulated index and write the bytes into
/// `writer` right after its last row group, then record their
/// offsets/lengths in the footer's key/value metadata so a reader can find
/// them again without scanning row group data.
///
/// `writer` must not have any unflushed rows buffered when this is called --
/// call it after the last `write()`/`flush()` and before `close()`.
pub fn embed_indexes(writer: &mut ArrowWriter<File>, builders: Vec<IndexBuilder>) -> Result<()> {
    if builders.is_empty() {
        return Ok(());
    }
    writer
        .flush()
        .context("flushing pending rows before embedding indexes")?;

    let mut descriptors = Vec::with_capacity(builders.len());
    for builder in builders {
        let field = builder.field().to_string();
        let kind = builder.kind();
        let bytes = builder.finish()?;
        let offset = writer.bytes_written() as u64;
        let length = bytes.len() as u64;
        writer
            .write_all(&bytes)
            .context("writing embedded index bytes")?;
        descriptors.push(IndexDescriptor {
            field,
            kind,
            offset,
            length,
        });
    }

    let json = serde_json::to_string(&descriptors).context("serializing index descriptors")?;
    writer.append_key_value_metadata(KeyValue::new(INDEX_METADATA_KEY.to_string(), json));
    Ok(())
}

fn read_index_descriptors(metadata: &FileMetaData) -> Result<Vec<IndexDescriptor>> {
    let Some(entry) = metadata
        .key_value_metadata()
        .into_iter()
        .flatten()
        .find(|kv| kv.key == INDEX_METADATA_KEY)
    else {
        return Ok(Vec::new());
    };
    let Some(value) = &entry.value else {
        return Ok(Vec::new());
    };
    serde_json::from_str(value).context("parsing embedded index descriptors")
}

/// Read one embedded index's raw bytes out of `path` -- just the footer
/// (for the descriptor) and a seek to the index's own byte range, no row
/// group data. Returns `None` if the file has no index of that `field`/`kind`
/// (e.g. it wasn't built with the matching `ingest --*-index-field` flag).
fn read_index_bytes(path: &Path, field: &str, kind: IndexKind) -> Result<Option<Vec<u8>>> {
    let meta_file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let reader = SerializedFileReader::new(meta_file)
        .with_context(|| format!("reading parquet metadata for {}", path.display()))?;
    let descriptors = read_index_descriptors(reader.metadata().file_metadata())?;
    let Some(descriptor) = descriptors
        .iter()
        .find(|d| d.field == field && d.kind == kind)
    else {
        return Ok(None);
    };

    let mut data_file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    data_file
        .seek(SeekFrom::Start(descriptor.offset))
        .with_context(|| format!("seeking to embedded index in {}", path.display()))?;
    let mut bytes = vec![0u8; descriptor.length as usize];
    data_file
        .read_exact(&mut bytes)
        .with_context(|| format!("reading embedded index bytes from {}", path.display()))?;
    Ok(Some(bytes))
}

/// Read one file's embedded distinct-values index for `field`, if present.
/// Returns `None` if the file has no such index (e.g. it wasn't built with
/// `ingest --distinct-index-field <field>`).
pub fn read_distinct_values_index(path: &Path, field: &str) -> Result<Option<Vec<String>>> {
    let Some(bytes) = read_index_bytes(path, field, IndexKind::DistinctValues)? else {
        return Ok(None);
    };
    let values: Vec<String> =
        serde_json::from_slice(&bytes).context("parsing embedded distinct-values index")?;
    Ok(Some(values))
}

/// Reconstruct the tantivy `Index` packed into a [`TextIndexBuilder::finish`]
/// blob: an in-memory `RamDirectory` populated with the blob's files, opened
/// as a tantivy index. No disk access, same as the build side.
fn open_text_index_blob(blob: &[u8]) -> Result<Index> {
    let trailer_start = blob
        .len()
        .checked_sub(8)
        .context("embedded full-text index blob is too short to contain a manifest trailer")?;
    let manifest_offset = u64::from_le_bytes(blob[trailer_start..].try_into().unwrap()) as usize;
    let manifest: Vec<TantivyFileEntry> =
        serde_json::from_slice(&blob[manifest_offset..trailer_start])
            .context("parsing embedded full-text index manifest")?;

    let ram_directory = RamDirectory::create();
    for entry in &manifest {
        let start = entry.offset as usize;
        let end = start + entry.length as usize;
        ram_directory
            .atomic_write(Path::new(&entry.name), &blob[start..end])
            .with_context(|| {
                format!(
                    "writing tantivy index file {} into RAM directory",
                    entry.name
                )
            })?;
    }
    Index::open(ram_directory).context("opening embedded tantivy index")
}

/// Read one file's embedded full-text index for `field`, if present, and
/// return the `row_id`s of rows whose text matches `term`. This is tokenized
/// full-text search (via tantivy's query parser and default tokenizer), not
/// literal SQL `LIKE` substring matching -- for a single bare word the two
/// agree closely enough for this demo. Returns `None` if the file has no
/// such index, so the caller can fall back to a normal scan.
pub fn search_text_index(path: &Path, field: &str, term: &str) -> Result<Option<BTreeSet<u64>>> {
    let Some(blob) = read_index_bytes(path, field, IndexKind::FullText)? else {
        return Ok(None);
    };
    let index = open_text_index_blob(&blob)?;
    let schema = index.schema();
    let row_id_field = schema
        .get_field("row_id")
        .context("embedded full-text index missing 'row_id' field")?;
    let text_field = schema
        .get_field("text")
        .context("embedded full-text index missing 'text' field")?;

    let reader = index
        .reader()
        .context("opening embedded full-text index reader")?;
    let searcher = reader.searcher();
    let query = QueryParser::for_index(&index, vec![text_field])
        .parse_query(term)
        .with_context(|| format!("parsing full-text search term '{term}'"))?;
    let doc_addresses = searcher
        .search(&query, &DocSetCollector)
        .context("searching embedded full-text index")?;

    let mut row_ids = BTreeSet::new();
    for doc_address in doc_addresses {
        let doc: TantivyDocument = searcher
            .doc(doc_address)
            .context("fetching matched document")?;
        if let Some(row_id) = doc.get_first(row_id_field).and_then(|v| v.as_u64()) {
            row_ids.insert(row_id);
        }
    }
    Ok(Some(row_ids))
}
