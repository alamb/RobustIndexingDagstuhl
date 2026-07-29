//! Embedded per-file indexes: extra bytes written into a Parquet file's body
//! after its last row group but before the Thrift footer, with their
//! offset/length recorded in the footer's key/value metadata so a reader can
//! find them again without touching any row group data. Follows the pattern
//! from [Embedding User-Defined Indexes in Apache Parquet Files][blog].
//!
//! All of a file's index locations are recorded together under one footer
//! key ([`INDEX_METADATA_KEY`]) as a JSON array of [`IndexDescriptor`]s, so a
//! single file can carry more than one field/kind of index. Only
//! [`IndexKind::DistinctValues`] exists today; adding another index type
//! means adding an [`IndexKind`] variant and a matching [`IndexBuilder`] arm.
//!
//! [blog]: https://datafusion.apache.org/blog/2025/07/14/user-defined-parquet-indexes/

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{Context, Result};
use arrow::array::{Array, ArrayRef, StringArray};
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::{FileMetaData, KeyValue};
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::{Deserialize, Serialize};

/// Footer key/value metadata key under which a file's embedded index
/// descriptors are recorded, as a JSON array.
const INDEX_METADATA_KEY: &str = "rid.indexes";

/// Kinds of embedded index this demo knows how to build/read.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexKind {
    DistinctValues,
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
        let strings = array.as_any().downcast_ref::<StringArray>().with_context(|| {
            format!(
                "distinct-values index on '{}': expected a Utf8 array",
                self.field
            )
        })?;
        self.values.extend(strings.iter().flatten().map(str::to_string));
        Ok(())
    }
}

/// One field's index still being built for the file currently being
/// written. An enum (rather than a trait object) since every kind is known
/// statically -- add a variant here alongside a new [`IndexKind`] for future
/// index types.
pub enum IndexBuilder {
    DistinctValues(DistinctValuesBuilder),
}

impl IndexBuilder {
    pub fn field(&self) -> &str {
        match self {
            IndexBuilder::DistinctValues(b) => &b.field,
        }
    }

    /// Fold one batch's worth of this field's values (already extracted from
    /// the record Variant, see [`DistinctValuesBuilder::observe`]) into the
    /// index being built.
    pub fn observe(&mut self, array: &ArrayRef) -> Result<()> {
        match self {
            IndexBuilder::DistinctValues(b) => b.observe(array),
        }
    }

    fn kind(&self) -> IndexKind {
        match self {
            IndexBuilder::DistinctValues(_) => IndexKind::DistinctValues,
        }
    }

    fn finish(self) -> Result<Vec<u8>> {
        match self {
            IndexBuilder::DistinctValues(b) => {
                let values: Vec<String> = b.values.into_iter().collect();
                serde_json::to_vec(&values).context("serializing distinct-values index")
            }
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

/// Read one file's embedded distinct-values index for `field`, if present --
/// just the footer and the index's own byte range, no row group data.
/// Returns `None` if the file has no such index (e.g. it wasn't built with
/// `ingest --distinct-index-field <field>`).
pub fn read_distinct_values_index(path: &Path, field: &str) -> Result<Option<Vec<String>>> {
    let meta_file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let reader = SerializedFileReader::new(meta_file)
        .with_context(|| format!("reading parquet metadata for {}", path.display()))?;
    let descriptors = read_index_descriptors(reader.metadata().file_metadata())?;
    let Some(descriptor) = descriptors
        .iter()
        .find(|d| d.field == field && d.kind == IndexKind::DistinctValues)
    else {
        return Ok(None);
    };

    let mut data_file =
        File::open(path).with_context(|| format!("opening {}", path.display()))?;
    data_file
        .seek(SeekFrom::Start(descriptor.offset))
        .with_context(|| format!("seeking to embedded index in {}", path.display()))?;
    let mut bytes = vec![0u8; descriptor.length as usize];
    data_file
        .read_exact(&mut bytes)
        .with_context(|| format!("reading embedded index bytes from {}", path.display()))?;
    let values: Vec<String> =
        serde_json::from_slice(&bytes).context("parsing embedded distinct-values index")?;
    Ok(Some(values))
}
