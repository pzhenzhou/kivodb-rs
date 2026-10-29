//! GC reads owning references from bounded, authenticated metadata files.
use std::sync::Arc;

use arrow_array::StructArray;
use arrow_schema::{DataType, Schema};
use bytes::Bytes;

use super::{Layout, codec};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::ArtifactCaps;
use crate::object_store::{ObjectIdentity, VerifiedBytes};
use crate::storage::analytics::page::values;
use crate::storage::analytics::references;

pub(crate) fn children(
    verified: &VerifiedBytes,
    caps: ArtifactCaps,
) -> Result<Vec<ObjectIdentity>, EngineError> {
    let bytes = verified.bytes().as_slice();
    if bytes.len() < 18 || !bytes.starts_with(b"ARROW1") || !bytes.ends_with(b"ARROW1") {
        return Err(checkpoint::corrupt("zonemap graph framing"));
    }
    let length = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(checkpoint::corrupt)?,
    ) as usize;
    let start = bytes
        .len()
        .checked_sub(length + 10)
        .ok_or_else(|| checkpoint::corrupt("zonemap graph footer"))?;
    let footer =
        arrow_ipc::root_as_footer(&bytes[start..bytes.len() - 10]).map_err(checkpoint::corrupt)?;
    let wire = footer
        .schema()
        .ok_or_else(|| checkpoint::corrupt("zonemap graph schema"))?;
    let fields = wire
        .fields()
        .ok_or_else(|| checkpoint::corrupt("zonemap graph fields"))?;
    fn check(
        field: arrow_ipc::Field<'_>,
        depth: usize,
        nodes: &mut usize,
    ) -> Result<(), EngineError> {
        *nodes += 1;
        if depth > 5 || *nodes > 4096 || field.dictionary().is_some() || field.name().is_none() {
            return Err(checkpoint::corrupt("zonemap graph schema bound"));
        }
        let valid = match field.type_type() {
            arrow_ipc::Type::Int => field
                .type_as_int()
                .is_some_and(|value| [8, 16, 32, 64].contains(&value.bitWidth())),
            arrow_ipc::Type::Decimal => field.type_as_decimal().is_some_and(|value| {
                value.bitWidth() == 128
                    && (1..=38).contains(&value.precision())
                    && (0..=38).contains(&value.scale())
            }),
            arrow_ipc::Type::Timestamp => field.type_as_timestamp().is_some_and(|value| {
                value.unit() == arrow_ipc::TimeUnit::MICROSECOND && value.timezone() == Some("UTC")
            }),
            arrow_ipc::Type::FixedSizeBinary => field
                .type_as_fixed_size_binary()
                .is_some_and(|value| value.byteWidth() == 32),
            arrow_ipc::Type::Bool
            | arrow_ipc::Type::Binary
            | arrow_ipc::Type::Utf8
            | arrow_ipc::Type::Struct_ => true,
            _ => false,
        };
        if !valid {
            return Err(checkpoint::corrupt("zonemap graph type"));
        }
        if let Some(children) = field.children() {
            for child in children {
                check(child, depth + 1, nodes)?;
            }
        }
        Ok(())
    }
    let mut nodes = 0;
    for field in fields {
        check(field, 0, &mut nodes)?;
    }
    let actual = arrow_ipc::convert::fb_to_schema(wire);
    let metadata = actual.metadata();
    let get = |name: &str| {
        metadata
            .get(name)
            .ok_or_else(|| checkpoint::corrupt("zonemap graph binding"))
    };
    let kind = get("kivodb.format")?.as_str();
    let mut stats = Vec::new();
    let mut blooms = Vec::new();
    if kind == "analytics-zonemap-shard/1" {
        for field in actual.fields().iter().skip(12) {
            if let Some(key) = field.name().strip_prefix("bloom_") {
                if !stats.is_empty() {
                    return Err(checkpoint::corrupt("zonemap graph field order"));
                }
                blooms.push(key.parse().map_err(checkpoint::corrupt)?);
            } else {
                stats.push(field.clone());
            }
        }
    }
    let layout = Layout::new(
        get("kivodb.table")?,
        get("kivodb.history")?,
        Arc::new(Schema::new(stats)),
        blooms,
    )
    .map_err(checkpoint::corrupt)?;
    let expected = match kind {
        "analytics-zonemap-index/1" => layout.index,
        "analytics-zonemap-shard/1" => layout.shard,
        "analytics-deletions/1" => layout.deletions,
        "analytics-pk-index/1" => {
            crate::storage::analytics::exact::persist::snapshot_schema(metadata.clone())
        }
        _ => return Err(checkpoint::corrupt("zonemap graph format")),
    };
    let batch = codec::decode_authenticated(
        Bytes::copy_from_slice(bytes),
        expected,
        caps,
        if kind == "analytics-deletions/1" {
            1 << 24
        } else {
            65536
        },
    )
    .map_err(checkpoint::corrupt)?;
    let mut children = Vec::new();
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        if !matches!(field.data_type(), DataType::Struct(_)) {
            continue;
        }
        let array = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| checkpoint::corrupt("zonemap graph object"))?;
        use arrow_array::Array;
        for row in 0..array.len() {
            if array.is_null(row) {
                continue;
            }
            let slice = array.slice(row, 1);
            let object = values::Objects::new(&slice)
                .and_then(|objects| objects.get(0))
                .map_err(checkpoint::corrupt)?;
            children.push(references::identity(&object)?);
        }
    }
    references::unique(children)
}
