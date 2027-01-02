//! GC reads owning references from bounded, authenticated metadata files.
use std::sync::Arc;

use arrow_array::StructArray;
use arrow_schema::{DataType, Schema};
use bytes::Bytes;

use super::{Layout, codec};
use crate::common::config::ArtifactCaps;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::values;
use crate::format::references;
use crate::object_store::{ObjectIdentity, VerifiedBytes};

pub(crate) fn children(
    verified: &VerifiedBytes,
    caps: ArtifactCaps,
) -> Result<Vec<ObjectIdentity>, EngineError> {
    let bytes = verified.bytes().as_slice();
    if bytes.len() < 18 || !bytes.starts_with(b"ARROW1") || !bytes.ends_with(b"ARROW1") {
        return Err(failure::corrupt("zonemap graph framing"));
    }
    let length = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(failure::corrupt)?,
    ) as usize;
    let start = bytes
        .len()
        .checked_sub(length + 10)
        .ok_or_else(|| failure::corrupt("zonemap graph footer"))?;
    let footer =
        arrow_ipc::root_as_footer(&bytes[start..bytes.len() - 10]).map_err(failure::corrupt)?;
    let wire = footer
        .schema()
        .ok_or_else(|| failure::corrupt("zonemap graph schema"))?;
    codec::check_version(wire).map_err(crate::format::format_error)?;
    let fields = wire
        .fields()
        .ok_or_else(|| failure::corrupt("zonemap graph fields"))?;
    fn check(
        field: arrow_ipc::Field<'_>,
        depth: usize,
        nodes: &mut usize,
    ) -> Result<(), EngineError> {
        *nodes += 1;
        if depth > 5 || *nodes > 4096 || field.dictionary().is_some() || field.name().is_none() {
            return Err(failure::corrupt("zonemap graph schema bound"));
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
            arrow_ipc::Type::List if depth == 0 && field.name() == Some("patch_objects") => {
                field.type_as_list().is_some()
                    && field.children().is_some_and(|children| {
                        children.len() == 1
                            && children.get(0).type_type() == arrow_ipc::Type::Struct_
                    })
            }
            arrow_ipc::Type::Bool
            | arrow_ipc::Type::Binary
            | arrow_ipc::Type::Utf8
            | arrow_ipc::Type::Struct_ => true,
            _ => false,
        };
        if !valid {
            return Err(failure::corrupt("zonemap graph type"));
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
    let actual = arrow_ipc::convert::try_fb_to_schema(wire).map_err(failure::corrupt)?;
    let metadata = actual.metadata();
    let get = |name: &str| {
        metadata
            .get(name)
            .ok_or_else(|| failure::corrupt("zonemap graph binding"))
    };
    let kind = get("kivodb.format")?.as_str();
    let mut stats = Vec::new();
    let mut blooms = Vec::new();
    if kind == "analytics-zonemap-shard/5" {
        for field in actual.fields().iter().skip(super::BLOOMS) {
            if matches!(field.name().as_str(), "patch_objects" | "patch_index") {
                continue;
            }
            if let Some(key) = field.name().strip_prefix("bloom_") {
                if !stats.is_empty() {
                    return Err(failure::corrupt("zonemap graph field order"));
                }
                blooms.push(key.parse().map_err(failure::corrupt)?);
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
    .map_err(failure::corrupt)?;
    if matches!(kind, "analytics-zonemap-index/2" | "analytics-deletions/2") {
        let batch = codec::decode_authenticated(
            Bytes::copy_from_slice(bytes),
            layout.marker(kind == "analytics-zonemap-index/2"),
            caps,
            1,
        )
        .map_err(crate::format::format_error)?;
        return super::roots::page(&batch)
            .map_err(crate::format::format_error)?
            .iter()
            .map(|root| references::identity(root.pack().object()))
            .collect();
    }
    let expected = match kind {
        "analytics-zonemap-shard/5" => layout.shard,
        crate::format::exact::INDEX_FORMAT => {
            crate::format::exact::snapshot_schema(metadata.into())
        }
        _ => return Err(failure::corrupt("zonemap graph format")),
    };
    let batch = codec::decode_authenticated(
        Bytes::copy_from_slice(bytes),
        expected,
        caps,
        match kind {
            crate::format::exact::INDEX_FORMAT => crate::format::exact::INDEX_PAGE_ROWS,
            _ => 65536,
        },
    )
    .map_err(crate::format::format_error)?;
    let mut children = Vec::new();
    if batch.column_by_name("patch_objects").is_some() {
        use arrow_array::Array;
        let counts = batch
            .column_by_name("row_count")
            .and_then(|a| a.as_any().downcast_ref::<arrow_array::UInt64Array>())
            .ok_or_else(|| failure::corrupt("patch domain"))?;
        let shard = super::Shard::checked(batch.clone()).map_err(failure::corrupt)?;
        for row in 0..batch.num_rows() {
            if counts.is_null(row) {
                return Err(failure::corrupt("null patch domain"));
            }
            let refs = shard
                .patch_bindings(row, counts.value(row))
                .map_err(failure::corrupt)?;
            for object in refs.objects() {
                children.push(references::identity(object)?);
            }
        }
    }
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        if !matches!(field.data_type(), DataType::Struct(_)) {
            continue;
        }
        let array = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| failure::corrupt("zonemap graph object"))?;
        use arrow_array::Array;
        for row in 0..array.len() {
            if array.is_null(row) {
                continue;
            }
            let slice = array.slice(row, 1);
            let object = values::Objects::new(&slice)
                .and_then(|objects| objects.get(0))
                .map_err(failure::corrupt)?;
            children.push(references::identity(&object)?);
        }
    }
    references::unique(children)
}
