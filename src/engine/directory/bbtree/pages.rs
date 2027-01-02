//! Immutable PK index pages. The manifest owns one generation-bound root.
//! Descendants are history-bound and can be shared across successive roots.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, RecordBatch, UInt64Array};

use super::BbtreeDirectory;
use super::page_index::{PageWriter, Pages};
use super::persist::{self, StoredShard, ipc_error};
use super::value::Files;
use crate::common::config::ArtifactCaps;
use crate::directory::Generation;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::ObjectRef;
use crate::format::exact::{self, INDEX_FORMAT, INDEX_PAGE_ROWS};
use crate::format::page::{arrays, values};
use crate::format::zonemap::codec;

fn leaf(
    metadata: HashMap<String, String>,
    shards: &[StoredShard],
    files: &Files,
    range: Range<usize>,
) -> Result<RecordBatch, EngineError> {
    let schema = exact::snapshot_schema(metadata);
    let (file_count, numbers, cluster_mins, file_ids) = files.snapshot_columns(shards.len(), range);
    let objects = shards
        .iter()
        .map(|s| values::object(&s.object))
        .chain((0..file_count).map(|_| arrays::Cell::Null))
        .collect::<Vec<_>>();
    let columns: Vec<ArrayRef> = vec![
        arrays::array(schema.field(0), &objects).map_err(failure::corrupt)?,
        Arc::new(BinaryArray::from_iter(
            shards
                .iter()
                .map(|s| Some(s.local.lower.as_slice()))
                .chain((0..file_count).map(|_| None)),
        )),
        Arc::new(UInt64Array::from_iter(
            shards
                .iter()
                .map(|s| {
                    Some(match s.local.layout {
                        super::shard::ShardLayout::Fixed16 => 1,
                        super::shard::ShardLayout::Variable => 2,
                        super::shard::ShardLayout::Inline15 => 3,
                    })
                })
                .chain((0..file_count).map(|_| None)),
        )),
        numbers,
        cluster_mins,
        file_ids,
    ];
    RecordBatch::try_new(schema, columns).map_err(failure::corrupt)
}

pub(crate) struct IndexPage {
    pub name: String,
    pub bytes: Vec<u8>,
    pub children: Vec<Arc<ObjectRef>>,
    pub digest: [u8; 32],
    pub root: bool,
}

pub(crate) struct IndexPages<'a> {
    view: &'a BbtreeDirectory,
    checkpoint: u64,
    caps: ArtifactCaps,
    level: usize,
    start: usize,
    input: Vec<Arc<ObjectRef>>,
    output: Vec<Arc<ObjectRef>>,
    pages: Option<PageWriter>,
}

impl<'a> IndexPages<'a> {
    fn new(view: &'a BbtreeDirectory, checkpoint: u64, caps: ArtifactCaps) -> Self {
        Self {
            view,
            checkpoint,
            caps,
            level: 0,
            start: 0,
            input: Vec::new(),
            output: Vec::new(),
            pages: None,
        }
    }

    pub(crate) fn accept(
        &mut self,
        digest: [u8; 32],
        object: Arc<ObjectRef>,
    ) -> Result<(), EngineError> {
        if self.pages.is_none() {
            self.pages = Some(PageWriter::new(|| {
                self.view.resources.projection_writer(&self.view.directory)
            })?);
        }
        self.pages
            .as_mut()
            .expect("initialized page writer")
            .push(digest, &object)?;
        self.output.push(object);
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<Pages, EngineError> {
        self.pages
            .map(PageWriter::finish)
            .transpose()
            .map(Option::unwrap_or_default)
    }

    pub(crate) fn next_page(&mut self) -> Result<IndexPage, EngineError> {
        let shards = &self.view.remote.shards;
        let split = shards.len();
        loop {
            let count = if self.level == 0 {
                split + self.view.files.len()
            } else {
                self.input.len()
            };
            if self.start == count && !self.output.is_empty() {
                if self.level > 0 && self.output.len() >= count {
                    return Err(EngineError::ResourceExhausted {
                        resource: "PK index fanout",
                    });
                }
                self.input = std::mem::take(&mut self.output);
                self.start = 0;
                self.level += 1;
                continue;
            }
            let start = self.start;
            let mut end = (start + INDEX_PAGE_ROWS).min(count);
            // Keep dictionary boundaries independent of the number of shards.
            if self.level == 0 && start < split && (start > 0 || end < count) {
                end = end.min(split);
            }
            if self.level == 0 && start >= split && start < end && (start > 0 || end < count) {
                let bucket = self.view.files.entry(start - split).0 / INDEX_PAGE_ROWS as u64;
                while end > start + 1
                    && self.view.files.entry(end - split - 1).0 / INDEX_PAGE_ROWS as u64 != bucket
                {
                    end -= 1;
                }
            }
            loop {
                let root = start == 0 && end == count;
                let (generation, checkpoint) = if root {
                    (self.view.generation, self.checkpoint)
                } else {
                    (Generation(0), 0)
                };
                let mut fields =
                    persist::metadata(&self.view.identity, INDEX_FORMAT, generation, checkpoint);
                fields.insert("kivodb.level".into(), self.level.to_string());
                let (batch, children) = if self.level == 0 {
                    let group = &shards[start.min(split)..end.min(split)];
                    (
                        leaf(
                            fields,
                            group,
                            &self.view.files,
                            start.saturating_sub(split)..end.saturating_sub(split),
                        )?,
                        group.iter().map(|s| s.object.clone()).collect(),
                    )
                } else {
                    let objects = &self.input[start..end];
                    let schema = exact::snapshot_schema(fields);
                    let refs = objects
                        .iter()
                        .map(|o| values::object(o))
                        .collect::<Vec<_>>();
                    let mut columns =
                        vec![arrays::array(schema.field(0), &refs).map_err(failure::corrupt)?];
                    columns.extend(
                        schema
                            .fields()
                            .iter()
                            .skip(1)
                            .map(|f| arrow_array::new_null_array(f.data_type(), objects.len())),
                    );
                    (
                        RecordBatch::try_new(schema, columns).map_err(failure::corrupt)?,
                        objects.to_vec(),
                    )
                };
                let digest = exact::fingerprint(&batch).map_err(ipc_error)?;
                if !root
                    && let Some(object) = self.view.remote.pages.get(&digest)?
                    && object.length() <= self.caps.encoded
                {
                    self.accept(digest, object)?;
                    self.start = end;
                    break;
                }
                match codec::encode(&batch, self.caps) {
                    Err(crate::format::FormatError::ResourceExhausted(_)) if end > start + 1 => {
                        end = start + (end - start) / 2;
                        if self.level == 0 && start < split {
                            end = end.min(split);
                        }
                    }
                    result => {
                        let bytes = result.map_err(ipc_error)?;
                        self.start = end;
                        let name = if root {
                            "pk-index".into()
                        } else {
                            format!("pk-index-{}-{start}", self.level)
                        };
                        return Ok(IndexPage {
                            name,
                            bytes,
                            children,
                            digest,
                            root,
                        });
                    }
                }
            }
        }
    }
}

impl BbtreeDirectory {
    pub(crate) fn index_pages(
        &self,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> super::pages::IndexPages<'_> {
        super::pages::IndexPages::new(self, checkpoint, caps)
    }

    #[cfg(test)]
    pub(crate) fn snapshot_bytes(
        &self,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> Result<Vec<u8>, EngineError> {
        let page = self.index_pages(checkpoint, caps).next_page()?;
        if !page.root {
            return Err(failure::corrupt("test snapshot requires multiple pages"));
        }
        Ok(page.bytes)
    }
}
