//! Borrowed Arrow column views used by both point reads and materialization.
use std::sync::Arc;

use arrow_array::Array;

use super::{
    ChildEntry, Entries, FileKey, LeafEntry, LeafValue, PrimaryValue, gc_graph, gc_graph_job,
    gc_source, gc_sweep, gc_work, values,
};
use crate::storage::analytics::{DirectoryKind, FileState, FormatError, PageSchema, ResultKind};

/// Typed columns of one decoded page. `entry` and `child` decode a single
/// row; full materialization uses the same row decoders.
// Short-lived borrowed views built per read; boxing would allocate per lookup.
#[allow(clippy::large_enum_variant)]
pub(super) enum Columns<'a> {
    Internal {
        lower: &'a arrow_array::BinaryArray,
        children: values::PageRefs<'a>,
    },
    Leaf {
        binding: &'a PageSchema,
        keys: &'a arrow_array::BinaryArray,
        values: LeafColumns<'a>,
    },
}
#[allow(clippy::large_enum_variant)]
pub(super) enum LeafColumns<'a> {
    GcWork(gc_work::Columns<'a>),
    GcSource(gc_source::Columns<'a>),
    GcGraph(gc_graph::Columns<'a>),
    GcGraphJob(gc_graph_job::Columns<'a>),
    GcSweep(gc_sweep::Columns<'a>),
    Primary(values::Primaries<'a>),
    File {
        data: values::DataFiles<'a>,
        deleted: values::Selections<'a>,
    },
    Operation {
        segment: values::Objects<'a>,
        record: &'a arrow_array::UInt64Array,
        revision: &'a arrow_array::UInt64Array,
    },
    Revision {
        segment: values::Objects<'a>,
        record: &'a arrow_array::UInt64Array,
        kind: &'a arrow_array::UInt8Array,
        schema: &'a arrow_array::FixedSizeBinaryArray,
    },
    Selection {
        page: values::Objects<'a>,
        start: &'a arrow_array::UInt64Array,
        end: &'a arrow_array::UInt64Array,
        cardinality: &'a arrow_array::UInt64Array,
    },
}
impl<'a> Columns<'a> {
    pub(super) fn new(
        binding: &'a PageSchema,
        s: &'a arrow_array::StructArray,
    ) -> Result<Self, FormatError> {
        use values::{column, structure};
        let nested = |i: usize| -> Result<&'a arrow_array::StructArray, FormatError> {
            structure(
                s.columns()
                    .get(i)
                    .ok_or(FormatError::Corruption("typed page field"))?
                    .as_ref(),
                true,
            )
        };
        if binding.level > 0 {
            return Ok(Self::Internal {
                lower: column(s, 0, false)?,
                children: values::PageRefs::new(nested(1)?)?,
            });
        }
        let values = match binding.directory {
            DirectoryKind::GcWork => LeafColumns::GcWork(gc_work::Columns::new(s)?),
            DirectoryKind::GcSource => LeafColumns::GcSource(gc_source::Columns::new(s)?),
            DirectoryKind::GcGraph => LeafColumns::GcGraph(gc_graph::Columns::new(s)?),
            DirectoryKind::GcGraphJob => LeafColumns::GcGraphJob(gc_graph_job::Columns::new(s)?),
            DirectoryKind::GcSweep => LeafColumns::GcSweep(gc_sweep::Columns::new(s)?),
            DirectoryKind::Primary => LeafColumns::Primary(values::Primaries::new(
                nested(1)?,
                nested(2)?,
                column(s, 3, false)?,
            )?),
            DirectoryKind::File => LeafColumns::File {
                data: values::DataFiles::new(nested(1)?)?,
                deleted: values::Selections::new(nested(2)?)?,
            },
            DirectoryKind::Operation => LeafColumns::Operation {
                segment: values::Objects::new(nested(1)?)?,
                record: column(s, 2, true)?,
                revision: column(s, 3, true)?,
            },
            DirectoryKind::Revision => LeafColumns::Revision {
                segment: values::Objects::new(nested(1)?)?,
                record: column(s, 2, true)?,
                kind: column(s, 3, true)?,
                schema: column(s, 4, true)?,
            },
            DirectoryKind::Selection => LeafColumns::Selection {
                page: values::Objects::new(nested(1)?)?,
                start: column(s, 2, true)?,
                end: column(s, 3, true)?,
                cardinality: column(s, 4, true)?,
            },
        };
        Ok(Self::Leaf {
            binding,
            keys: column(s, 0, true)?,
            values,
        })
    }

    /// Decode every row. Primary leaves parse and check their file-key table
    /// once and require every table entry to be used.
    pub(super) fn entries(&self, key_cap: usize) -> Result<Entries, FormatError> {
        match self {
            Self::Internal { lower, children } => (0..lower.len())
                .map(|r| {
                    Ok(ChildEntry {
                        lower: (!lower.is_null(r)).then(|| lower.value(r).to_vec()),
                        page: children.get(r)?,
                    })
                })
                .collect::<Result<_, FormatError>>()
                .map(Entries::Internal),
            Self::Leaf { keys, values, .. } => {
                let files = match values {
                    LeafColumns::Primary(p) => Some(p.table()?),
                    _ => None,
                };
                let mut used = vec![false; files.as_ref().map_or(0, Vec::len)];
                let entries = (0..keys.len())
                    .map(|r| {
                        if let LeafColumns::Primary(p) = values
                            && let Some(slot) = used.get_mut(p.location(r).0 as usize)
                        {
                            *slot = true;
                        }
                        self.entry(r, key_cap, files.as_deref())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if used.contains(&false) {
                    return Err(FormatError::Corruption("unused file reference"));
                }
                Ok(Entries::Leaf(entries))
            }
        }
    }

    /// Decode one leaf row. `files` is the parsed PK file-key table when the
    /// whole page is materialized; a single-row read resolves only its key.
    pub(super) fn entry(
        &self,
        r: usize,
        key_cap: usize,
        files: Option<&[FileKey]>,
    ) -> Result<LeafEntry, FormatError> {
        let Self::Leaf {
            binding,
            keys,
            values,
        } = self
        else {
            return Err(FormatError::Corruption("entry of an internal page"));
        };
        let value = match values {
            LeafColumns::GcWork(v) => LeafValue::GcWork(Arc::new(v.get(r)?)),
            LeafColumns::GcSource(v) => LeafValue::GcSource(Arc::new(v.get(r)?)),
            LeafColumns::GcGraph(v) => LeafValue::GcGraph(Arc::new(v.get(r)?)),
            LeafColumns::GcGraphJob(v) => LeafValue::GcGraphJob(Arc::new(v.get(r)?)),
            LeafColumns::GcSweep(v) => LeafValue::GcSweep(Arc::new(v.get(r)?)),
            LeafColumns::Primary(p) => {
                let (revision, mutation_ordinal) = p.stamp(r);
                let (index, ordinal) = p.location(r);
                let file = match files {
                    Some(files) => files
                        .get(index as usize)
                        .cloned()
                        .ok_or(FormatError::Corruption("file index"))?,
                    None => p.file(index as usize)?,
                };
                LeafValue::Primary(PrimaryValue {
                    revision,
                    mutation_ordinal,
                    location: (file, ordinal),
                })
            }
            LeafColumns::File { data, deleted } => LeafValue::File(FileState::new(
                &binding.table,
                &binding.history,
                data.get(r, key_cap)?,
                deleted.get(r)?,
            )?),
            LeafColumns::Operation {
                segment,
                record,
                revision,
            } => LeafValue::Operation {
                segment: segment.get(r)?,
                record_index: record.value(r),
                revision: revision.value(r),
            },
            LeafColumns::Revision {
                segment,
                record,
                kind,
                schema,
            } => LeafValue::Revision {
                segment: segment.get(r)?,
                record_index: record.value(r),
                kind: match kind.value(r) {
                    1 => ResultKind::Schema,
                    2 => ResultKind::Data,
                    _ => return Err(FormatError::Corruption("result kind")),
                },
                schema: values::hash_at(schema, r)?,
            },
            LeafColumns::Selection {
                page,
                start,
                end,
                cardinality,
            } => LeafValue::Selection {
                page: page.get(r)?,
                span_start: start.value(r),
                span_end: end.value(r),
                cardinality: cardinality.value(r),
            },
        };
        Ok(LeafEntry {
            key: keys.value(r).to_vec(),
            value,
        })
    }
}
