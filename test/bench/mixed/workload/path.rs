//! Generate a single member independently of the whole-document encoder.
use std::sync::atomic::Ordering;

use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use kivodb::api::{
    CommitPoint, IndexTracker, PathEdit, QueryRequest, Reader, RecordCursor, UpdatePaths,
    Visibility, Writer,
};
use kivodb::write::WriteTable;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Generator, Workload, WriteBatch, arrow_type_for_kind, encode_variant, variant_fields};
use crate::Result;
use crate::settings::Policy;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UpdatePath {
    column: String,
    segments: Vec<String>,
    attribute: String,
}

impl UpdatePath {
    pub(super) fn bind(&self, workload: &Workload, dynamic: bool) -> Result<usize> {
        if !workload.update_columns.is_empty() {
            return Err("update_path and update_columns are mutually exclusive".into());
        }
        if !dynamic || self.column != "value" || workload.columns.contains_key(&self.column) {
            return Err("update_path requires a generated Dynamic value".into());
        }
        // The canonical encoding uses a u16 depth and u32 lengths.
        let size = self
            .segments
            .iter()
            .try_fold(2usize, |n, s| n.checked_add(4)?.checked_add(s.len()));
        if !(1..=64).contains(&self.segments.len())
            || self.segments.iter().any(String::is_empty)
            || size.is_none_or(|n| n > 4096)
        {
            return Err("invalid update_path segments".into());
        }
        let mut matches = workload
            .attributes
            .iter()
            .enumerate()
            .filter(|(_, a)| a.name == self.attribute);
        let (index, attr) = matches.next().ok_or("unknown update_path attribute")?;
        if matches.next().is_some() || attr.name.is_empty() || attr.kind == "MIXED" {
            return Err("update_path requires one typed scalar attribute".into());
        }
        Ok(index)
    }
}

impl Generator {
    pub(super) fn path_write(
        &self,
        path: &UpdatePath,
        index: usize,
        keys: RecordBatch,
        frame: &RecordBatch,
        ids: &[i64],
    ) -> Result<WriteBatch> {
        let rows = ids.len();
        let raw = self.attributes[index].evaluate(frame)?.into_array(rows)?;
        let kind = arrow_type_for_kind(&self.workload.attributes[index].kind)?;
        let values = arrow_cast::cast(&raw, &kind)?;
        if values.null_count() != 0 {
            return Err("update_path cannot Set a SQL NULL".into());
        }
        if ids.iter().all(|id| *id >= 0) {
            // Report logical scalar bytes separately from Arrow allocation and WAL sizes.
            let bytes = match kind {
                DataType::Utf8 => values
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("invalid string path value")?
                    .iter()
                    .flatten()
                    .map(str::len)
                    .sum(),
                DataType::Boolean => rows,
                DataType::Int64 | DataType::Float64 => rows * 8,
                _ => return Err("unsupported update_path representation".into()),
            };
            self.path_update_rows
                .fetch_add(rows as u64, Ordering::Relaxed);
            self.path_value_bytes
                .fetch_add(bytes as u64, Ordering::Relaxed);
            self.generated_rows
                .fetch_add(rows as u64, Ordering::Relaxed);
            self.fields_per_row[1].fetch_add(rows as u64, Ordering::Relaxed);
            self.named_attr_rows[index].fetch_add(rows as u64, Ordering::Relaxed);
            self.seen_paths[index / 64].fetch_or(1u64 << (index % 64), Ordering::Relaxed);
        }
        Ok(WriteBatch::Paths(UpdatePaths {
            keys,
            field: path.column.clone(),
            edits: vec![PathEdit::SetPath {
                path: path.segments.clone(),
                values,
            }],
            timeout: None,
        }))
    }
}

const PROBE: &str = "__kivo_path_probe";

/// Compare both complete documents with independent generated preimages.
/// An untyped extraction also separates a present Variant null from SQL NULL.
async fn check_documents(
    table: &WriteTable,
    policies: &[Policy],
    point: CommitPoint,
    expected: &[Value],
) -> Result<()> {
    for policy in policies {
        let mut request = QueryRequest::new(format!(
            "SELECT variant_to_json(value), variant_get(value, '$.{PROBE}') \
             FROM dynamic_events WHERE event_id IN (-1,-2) ORDER BY event_id DESC"
        ));
        if *policy != Policy::RealTime {
            table.await_indexed(point.clone()).await?;
            request.visibility = Visibility::Indexed;
        }
        let mut cursor = table.query(request).await?;
        let mut seen = 0;
        while let Some(batch) = cursor.next().await? {
            let docs = arrow_cast::cast(batch.column(0), &DataType::Utf8)?;
            let docs = docs
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("path probe JSON type")?;
            for (row, doc) in docs.iter().enumerate() {
                let wanted = expected.get(seen).ok_or("extra path probe row")?;
                let actual: Value =
                    serde_json::from_str(doc.ok_or("missing path probe document")?)?;
                if &actual != wanted || batch.column(1).is_valid(row) != wanted.get(PROBE).is_some()
                {
                    return Err(format!("path probe mismatch at row {seen} for {policy:?}: expected {wanted}, got {actual}").into());
                }
                seen += 1;
            }
        }
        if seen != expected.len() {
            return Err("missing path probe rows".into());
        }
    }
    Ok(())
}

impl Generator {
    // Build the oracle from Insert and full Correct outside the timed write lane.
    pub fn probe_documents(&self) -> Result<Vec<Value>> {
        use super::{Mutation, SchemaPhase};
        let path = self
            .workload
            .update_path
            .as_ref()
            .ok_or("missing update_path")?;
        let documents = |op| -> Result<Vec<Value>> {
            let batch = self.batch(&[-1, -2], op, SchemaPhase::Evolved)?;
            let docs = parquet_variant_compute::variant_to_json(
                batch.column_by_name("value").ok_or("missing value")?,
            )?;
            docs.iter()
                .map(|s| Ok(serde_json::from_str(s.ok_or("null probe")?)?))
                .collect()
        };
        let mut expected = documents(Mutation::Insert)?;
        for (doc, correct) in expected.iter_mut().zip(documents(Mutation::Correct)?) {
            if doc.get(PROBE).is_some() || path.segments[0] == PROBE {
                return Err("reserved probe path in workload".into());
            }
            let mut node = doc;
            for key in &path.segments {
                if !node.is_object() {
                    *node = json!({});
                }
                node = &mut node[key.as_str()];
            }
            *node = correct
                .get(&path.attribute)
                .ok_or("missing corrected probe attribute")?
                .clone();
        }
        Ok(expected)
    }

    pub async fn verify_installed_paths(
        &self,
        table: &WriteTable,
        policies: &[Policy],
    ) -> Result<()> {
        let expected = self.probe_documents()?;
        check_documents(table, policies, table.watermarks()?.committed(), &expected).await
    }

    pub async fn verify_path(
        &self,
        table: &WriteTable,
        policies: &[Policy],
        point: CommitPoint,
    ) -> Result<()> {
        use super::{Mutation, SchemaPhase};
        let mut docs = self.probe_documents()?;
        check_documents(table, policies, point, &docs).await?;
        let keys = self.batch(&[-1], Mutation::Delete, SchemaPhase::Evolved)?;
        for (edit, after) in probe_edits()? {
            let result = table
                .update_paths(UpdatePaths {
                    keys: keys.clone(),
                    field: "value".into(),
                    edits: vec![edit],
                    timeout: None,
                })
                .await?;
            let object = docs[0].as_object_mut().ok_or("expected probe object")?;
            if let Some(after) = after {
                object.insert(PROBE.to_owned(), after);
            } else {
                object.remove(PROBE);
            }
            check_documents(table, policies, result.commit_point(), &docs).await?;
        }
        Ok(())
    }
}

/// The expected state after each edit distinguishes an absent key from
/// a present null. The last edit restores the two original probe documents.
pub fn probe_edits() -> Result<Vec<(PathEdit, Option<Value>)>> {
    let mut edits = Vec::new();
    for (nested, value, after) in [
        (false, Some(json!("set")), Some(json!("set"))),
        (false, None, None),
        (false, Some(Value::Null), Some(Value::Null)),
        (false, None, None),
        (true, Some(json!(7)), Some(json!({"child":7}))),
        (true, None, Some(json!({}))),
        (false, None, None),
    ] {
        let mut path = vec![PROBE.to_owned()];
        if nested {
            path.push("child".to_owned());
        }
        let edit = match value {
            Some(v) => PathEdit::SetPath {
                path,
                values: encode_variant(StringArray::from(vec![v.to_string()]), variant_fields())?,
            },
            None => PathEdit::UnsetPath { path },
        };
        edits.push((edit, after));
    }
    Ok(edits)
}
