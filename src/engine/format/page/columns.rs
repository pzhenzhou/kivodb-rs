//! Borrowed Arrow column views used by both point reads and materialization.
use std::sync::Arc;

use arrow_array::Array;

use super::{
    ChildEntry, Entries, LeafEntry, LeafValue, gc_graph, gc_graph_job, gc_source, gc_sweep,
    gc_work, values,
};
use crate::format::{DirectoryKind, FormatError, PageSchema, ResultKind};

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
        keys: &'a arrow_array::BinaryArray,
        values: LeafColumns<'a>,
    },
}
#[allow(clippy::large_enum_variant)]
pub(super) enum LeafColumns<'a> {
    Files(values::Objects<'a>, &'a arrow_array::StructArray),
    Deletions(
        &'a arrow_array::UInt64Array,
        &'a arrow_array::UInt64Array,
        &'a arrow_array::StructArray,
    ),
    GcWork(gc_work::Columns<'a>),
    GcSource(gc_source::Columns<'a>),
    GcGraph(gc_graph::Columns<'a>),
    GcGraphJob(gc_graph_job::Columns<'a>),
    GcSweep(gc_sweep::Columns<'a>),
    Operation {
        segment: values::Objects<'a>,
        record: &'a arrow_array::UInt64Array,
        csn: &'a arrow_array::UInt64Array,
    },
    Revision {
        segment: values::Objects<'a>,
        record: &'a arrow_array::UInt64Array,
        kind: &'a arrow_array::UInt8Array,
        schema: &'a arrow_array::FixedSizeBinaryArray,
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
            DirectoryKind::Files => {
                LeafColumns::Files(values::Objects::new(nested(1)?)?, nested(2)?)
            }
            DirectoryKind::Deletions => LeafColumns::Deletions(
                column(s, 1, true)?,
                column(s, 2, true)?,
                column(s, 3, false)?,
            ),
            DirectoryKind::GcWork => LeafColumns::GcWork(gc_work::Columns::new(s)?),
            DirectoryKind::GcSource => LeafColumns::GcSource(gc_source::Columns::new(s)?),
            DirectoryKind::GcGraph => LeafColumns::GcGraph(gc_graph::Columns::new(s)?),
            DirectoryKind::GcGraphJob => LeafColumns::GcGraphJob(gc_graph_job::Columns::new(s)?),
            DirectoryKind::GcSweep => LeafColumns::GcSweep(gc_sweep::Columns::new(s)?),
            DirectoryKind::Operation => LeafColumns::Operation {
                segment: values::Objects::new(nested(1)?)?,
                record: column(s, 2, true)?,
                csn: column(s, 3, true)?,
            },
            DirectoryKind::Revision => LeafColumns::Revision {
                segment: values::Objects::new(nested(1)?)?,
                record: column(s, 2, true)?,
                kind: column(s, 3, true)?,
                schema: column(s, 4, true)?,
            },
        };
        Ok(Self::Leaf {
            keys: column(s, 0, true)?,
            values,
        })
    }

    /// Decode every row through the same typed accessors.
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
            Self::Leaf { keys, .. } => (0..keys.len())
                .map(|r| self.entry(r, key_cap))
                .collect::<Result<Vec<_>, _>>()
                .map(Entries::Leaf),
        }
    }

    pub(super) fn entry(&self, r: usize, _key_cap: usize) -> Result<LeafEntry, FormatError> {
        let Self::Leaf { keys, values } = self else {
            return Err(FormatError::Corruption("entry of an internal page"));
        };
        let value = match values {
            LeafColumns::Files(objects, stats) => LeafValue::FileShard {
                object: objects.get(r)?,
                summary: values::read_stats(stats, r)?,
            },
            LeafColumns::Deletions(rows, deleted, objects) => LeafValue::Deletion {
                rows: rows.value(r),
                deleted: deleted.value(r),
                object: if objects.is_null(r) {
                    None
                } else {
                    Some(values::Objects::new(&(*objects).slice(r, 1))?.get(0)?)
                },
            },
            LeafColumns::GcWork(v) => LeafValue::GcWork(Arc::new(v.get(r)?)),
            LeafColumns::GcSource(v) => LeafValue::GcSource(Arc::new(v.get(r)?)),
            LeafColumns::GcGraph(v) => LeafValue::GcGraph(Arc::new(v.get(r)?)),
            LeafColumns::GcGraphJob(v) => LeafValue::GcGraphJob(Arc::new(v.get(r)?)),
            LeafColumns::GcSweep(v) => LeafValue::GcSweep(Arc::new(v.get(r)?)),
            LeafColumns::Operation {
                segment,
                record,
                csn,
            } => LeafValue::Operation {
                segment: segment.get(r)?,
                record_index: record.value(r),
                csn: csn.value(r),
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
        };
        Ok(LeafEntry {
            key: keys.value(r).to_vec(),
            value,
        })
    }
}
