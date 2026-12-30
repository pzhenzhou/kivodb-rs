use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use kivodb::api::QueryRequest;
use kivodb::common::config::ArtifactCaps;
use kivodb::common::schema::ValueMode;
use kivodb::ddl::parse_create_table;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value, json};
use sha2::{Digest, Sha256};

use crate::Result;
use crate::operation::Mutation;

#[path = "workload/path.rs"]
pub(super) mod path;
use path::UpdatePath;

pub enum WriteBatch {
    Put(RecordBatch),
    Delete(RecordBatch),
    Update(RecordBatch),
    Paths(kivodb::api::UpdatePaths),
}

pub const HOUR_US: i64 = 3_600_000_000;
pub const EPOCH_US: i64 = 1_735_689_600_000_000;

const DEVICE_SALT: u64 = 0x9e37_79b9_7f4a_7c15;
const SITE_SALT: u64 = 0xbf58_476d_1ce4_e5b9;
const EVENT_SALT: u64 = 0x94d0_49bb_1331_11eb;
const ATTR_SALT: u64 = 0xd6e8_feb8_6659_fd93;
const PERSON_SALT: u64 = 0xa24b_aed4_963e_e407;
const EXPERIMENT_SALT: u64 = 0x517c_c1b7_2722_0a95;
const WINDOW_SALT: u64 = 0x7f4a_7c15_9e37_79b9;
const PK_LOOKUP_SALT: u64 = 0x94d0_49bb_bf58_476d;

/// SplitMix64 finalizer. Stream coordinates keep generation independent of completion order.
pub fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// Controls whether the post-activation tail of sparse attribute paths is enabled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchemaPhase {
    Initial,
    Evolved,
}

fn default_window_hours() -> u64 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub id: String,
    pub sql: String,
    pub weight: u32,
    pub p99_ms: Option<u64>,
    #[serde(default)]
    pub params: Vec<Param>,
    #[serde(default = "default_window_hours")]
    pub window_hours: u64,
    #[serde(default)]
    pub lookback_hours: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Param {
    Start,
    End,
    User,
    Device,
    Experiment,
    PrimaryKeys,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub sql: String,
    pub expected: i64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryCheck {
    pub sql: String,
    pub expected_ids: Vec<i64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Attribute {
    pub name: String,
    pub kind: String,
    pub expr: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Workload {
    pub columns: BTreeMap<String, String>,
    pub window_counts_sql: Option<String>,
    pub file_descriptor: Option<ArtifactCaps>,
    pub queries: Vec<Query>,
    #[serde(default)]
    pub attributes: Vec<Attribute>,
    #[serde(default)]
    pub extra_paths: usize,
    /// Per-row queue budget for workloads with large variable-width fields.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_row_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub report_base_vortex_bytes: bool,
    #[serde(default)]
    pub checks: Vec<Check>,
    #[serde(default)]
    pub history_check: Option<HistoryCheck>,
    #[serde(default = "default_users")]
    pub users: u64,
    #[serde(default)]
    pub hot_percent: u32,
    #[serde(default = "default_late")]
    pub late_percent: u32,
    #[serde(default = "default_experiments")]
    pub experiments: u64,
    #[serde(default)]
    pub update_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_path: Option<UpdatePath>,
}

fn default_users() -> u64 {
    100_000
}

fn default_late() -> u32 {
    5
}

fn default_experiments() -> u64 {
    8
}

fn extra_attr_kind(index: usize) -> &'static str {
    match index % 3 {
        0 => "BIGINT",
        1 => "VARCHAR",
        _ => "DOUBLE",
    }
}

fn arrow_type_for_kind(kind: &str) -> Result<DataType> {
    match kind {
        "BIGINT" | "MIXED" => Ok(DataType::Int64),
        "VARCHAR" => Ok(DataType::Utf8),
        "DOUBLE" => Ok(DataType::Float64),
        "BOOLEAN" => Ok(DataType::Boolean),
        _ => Err(format!("unsupported attribute type {kind}").into()),
    }
}

type Expr = Arc<dyn PhysicalExpr>;

pub struct Generator {
    pub ddl: String,
    pub workload: Workload,
    keys: Vec<String>,
    frame: Arc<Schema>,
    columns: Vec<(String, Expr)>,
    attributes: Vec<Expr>,
    update_attribute: Option<usize>,
    path_update_rows: AtomicU64,
    path_value_bytes: AtomicU64,
    wide: bool,
    pub physical_columns: usize,
    seen_paths: Vec<AtomicU64>,
    fields_per_row: Vec<AtomicU64>,
    generated_rows: AtomicU64,
    named_attr_rows: Vec<AtomicU64>,
    seed: u64,
    rows_per_event_hour: u64,
    pk_lookup_batch: usize,
}

fn time_array(values: Vec<i64>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
}

impl Generator {
    pub fn load(
        schema: &Path,
        workload_path: &Path,
        seed: u64,
        rows_per_event_hour: u64,
        pk_lookup_batch: usize,
        query_filter: &[String],
    ) -> Result<Self> {
        let source = std::fs::read_to_string(schema)?;
        let mut workload: Workload = config::Config::builder()
            .add_source(config::File::from(workload_path))
            .build()?
            .try_deserialize()?;
        if !query_filter.is_empty() {
            for wanted in query_filter {
                if !workload.queries.iter().any(|q| q.id == *wanted) {
                    return Err(format!("unknown query id {wanted:?} in --queries").into());
                }
            }
            workload
                .queries
                .retain(|q| query_filter.iter().any(|wanted| wanted == &q.id));
        }
        if workload.queries.is_empty()
            || workload.queries.iter().any(|query| {
                query.weight == 0
                    || query.id.is_empty()
                    || query.window_hours == 0
                    || query.p99_ms.is_some_and(|ms| ms > 86_400_000)
            })
            || workload.queries.iter().enumerate().any(|(index, query)| {
                workload.queries[..index]
                    .iter()
                    .any(|other| other.id == query.id)
            })
            || workload.users == 0
            || workload.users > i64::MAX as u64
            || workload.hot_percent > 100
            || workload.late_percent > 100
            || workload.extra_paths > 4096
            || workload.experiments == 0
            || rows_per_event_hour == 0
        {
            return Err("invalid workload distribution or query identifiers".into());
        }
        let wide = source.contains("{{attributes}}");
        let mixed = workload.attributes.iter().any(|a| a.kind == "MIXED");
        if mixed && (wide || workload.columns.contains_key("value")) {
            return Err("MIXED requires a generated Dynamic value".into());
        }
        let mut declarations = Vec::with_capacity(workload.attributes.len() + workload.extra_paths);
        for attribute in &workload.attributes {
            if !attribute
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                || !matches!(
                    attribute.kind.as_str(),
                    "BIGINT" | "VARCHAR" | "DOUBLE" | "BOOLEAN" | "MIXED"
                )
            {
                return Err("invalid attribute name or type".into());
            }
            declarations.push(format!(
                "{} {}",
                attribute.name,
                if attribute.kind == "MIXED" {
                    "BIGINT"
                } else {
                    &attribute.kind
                }
            ));
        }
        declarations.extend(
            (0..workload.extra_paths)
                .map(|index| format!("attr_{index:03} {}", extra_attr_kind(index))),
        );
        let ddl = source.replace("{{attributes}}", &declarations.join(", "));
        let spec = parse_create_table(&ddl)?.spec;
        if mixed && spec.value.mode != ValueMode::Dynamic {
            return Err("MIXED requires a Dynamic value".into());
        }
        for name in workload.columns.keys() {
            if name != "value" && !spec.columns.contains_key(name) {
                return Err(format!("undeclared generator column {name}").into());
            }
        }
        for name in &workload.update_columns {
            if name != "value" && !spec.columns.contains_key(name) {
                return Err(format!("undeclared update_columns entry {name}").into());
            }
        }
        let update_attribute = workload
            .update_path
            .as_ref()
            .map(|path| path.bind(&workload, !wide && spec.value.mode == ValueMode::Dynamic))
            .transpose()?;
        for name in spec.columns.keys() {
            if !workload.columns.contains_key(name)
                && !(wide
                    && declarations
                        .iter()
                        .any(|decl| decl.split_whitespace().next() == Some(name.as_str())))
            {
                return Err(format!("missing generator for {name}").into());
            }
        }
        let frame = Arc::new(Schema::new(vec![
            Field::new("row_id", DataType::Int64, false),
            Field::new("sample", DataType::Int64, false),
            Field::new("device_sample", DataType::Int64, false),
            Field::new("site_sample", DataType::Int64, false),
            Field::new("event_sample", DataType::Int64, false),
            Field::new("attr_sample", DataType::Int64, false),
            Field::new("person", DataType::Int64, false),
            Field::new("device_uid", DataType::Utf8, false),
            Field::new("trace_hex", DataType::Utf8, false),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("corrected", DataType::Boolean, false),
            Field::new("probe", DataType::Boolean, false),
        ]));
        let df_schema = DFSchema::try_from(frame.as_ref().clone())?;
        let ctx = SessionContext::new();
        let compile =
            |sql: &str| ctx.create_physical_expr(ctx.parse_sql_expr(sql, &df_schema)?, &df_schema);
        let columns: Vec<(String, Expr)> = workload
            .columns
            .iter()
            .map(|(name, expr_sql)| Ok((name.clone(), compile(expr_sql)?)))
            .collect::<Result<_>>()?;
        let attributes: Vec<Expr> = workload
            .attributes
            .iter()
            .map(|attribute| compile(&attribute.expr))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let keys = spec
            .keys
            .get(&spec.primary_key)
            .ok_or("missing primary key")?
            .clone();
        // Maximum attributes per row: all named attributes + up to 2 extra paths (base + activated).
        let max_fields_per_row = workload.attributes.len() + 2;
        let mut generator = Self {
            ddl,
            seen_paths: (0..(workload.attributes.len() + workload.extra_paths).div_ceil(64))
                .map(|_| AtomicU64::new(0))
                .collect(),
            fields_per_row: (0..=max_fields_per_row)
                .map(|_| AtomicU64::new(0))
                .collect(),
            generated_rows: AtomicU64::new(0),
            update_attribute,
            path_update_rows: AtomicU64::new(0),
            path_value_bytes: AtomicU64::new(0),
            named_attr_rows: (0..workload.attributes.len())
                .map(|_| AtomicU64::new(0))
                .collect(),
            physical_columns: spec.columns.len() + 1,
            workload,
            keys,
            frame,
            columns,
            attributes,
            wide,
            seed,
            rows_per_event_hour,
            pk_lookup_batch: pk_lookup_batch.max(1),
        };
        for index in 0..generator.workload.queries.len() {
            let pk_offset = generator.workload.queries[index]
                .params
                .iter()
                .position(|param| *param == Param::PrimaryKeys)
                .unwrap_or(0);
            generator.workload.queries[index].sql =
                generator.sql_with_pk_offset(&generator.workload.queries[index].sql, pk_offset);
        }
        Ok(generator)
    }

    pub fn probe_extra_id(&self) -> i64 {
        if self.workload.extra_paths > 0 {
            -((self.workload.extra_paths - 1) as i64)
        } else {
            -636
        }
    }

    pub fn clock(&self, row_ordinal: u64) -> i64 {
        EPOCH_US
            + ((row_ordinal as u128 * HOUR_US as u128) / self.rows_per_event_hour as u128)
                .min((i64::MAX / 2) as u128) as i64
    }

    pub fn estimated_write_bytes(&self, batch_rows: usize, op: Mutation) -> usize {
        if matches!(op, Mutation::Delete) {
            return batch_rows * self.keys.len() * 16;
        }
        let per_row = if self.wide {
            self.physical_columns * 16
        } else {
            self.physical_columns * 16 + self.workload.attributes.len() * 24 + 64
        };
        batch_rows
            .saturating_mul(per_row.max(self.workload.estimated_row_bytes.unwrap_or_default()))
            .max(64)
    }

    pub fn path_sample(&self) -> Value {
        let total_rows = self.generated_rows.load(Ordering::Relaxed);
        let named_rates: BTreeMap<String, Value> = self
            .workload
            .attributes
            .iter()
            .zip(&self.named_attr_rows)
            .map(|(attr, counter)| {
                let rows = counter.load(Ordering::Relaxed);
                let rate = if total_rows > 0 {
                    rows as f64 / total_rows as f64
                } else {
                    0.0
                };
                (attr.name.clone(), json!({"rows": rows, "fraction": rate}))
            })
            .collect();
        let experiment_match_fraction = if self.workload.experiments > 0 {
            1.0 / self.workload.experiments as f64
        } else {
            0.0
        };
        let mut sample = json!({
            "distinct_generated_paths": self
                .seen_paths
                .iter()
                .map(|bits| u64::from(bits.load(Ordering::Relaxed).count_ones()))
                .sum::<u64>(),
            "generated_rows": total_rows,
            "generated_rows_by_field_count": self
                .fields_per_row
                .iter()
                .map(|count| count.load(Ordering::Relaxed))
                .collect::<Vec<_>>(),
            "named_attributes": named_rates,
            "configured_experiment_variants": self.workload.experiments,
            "expected_experiment_match_fraction": experiment_match_fraction,
        });
        if let Some(path) = &self.workload.update_path {
            sample["update_path"] = json!(path);
            sample["path_update_rows"] = json!(self.path_update_rows.load(Ordering::Relaxed));
            sample["path_value_bytes"] = json!(self.path_value_bytes.load(Ordering::Relaxed));
        }
        sample
    }

    pub fn window_counts(&self, end: i64) -> Option<QueryRequest> {
        let mut query = QueryRequest::new(self.workload.window_counts_sql.as_ref()?.clone());
        query.params = vec![time_array(vec![end - HOUR_US]), time_array(vec![end])];
        Some(query)
    }

    fn person(&self, sample: u64) -> i64 {
        let users = self.workload.users;
        let range = if sample % 100 < u64::from(self.workload.hot_percent) {
            (users / 100).max(1)
        } else {
            users
        };
        (mix(sample) % range) as i64
    }

    /// Deterministic 32-character uppercase hex UID (iPhone-style UDID/UUID)
    /// drawn from the configured device pool with hot-tail skew.
    fn device_uid(&self, sample: u64) -> String {
        let pool = self.workload.users.max(1);
        let range = if sample % 100 < u64::from(self.workload.hot_percent) {
            (pool / 5).max(1)
        } else {
            pool
        };
        let bucket = mix(sample) % range;
        let digest = Sha256::digest(bucket.to_le_bytes());
        let mut out = String::with_capacity(32);
        for byte in &digest[..16] {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{byte:02X}");
        }
        out
    }

    fn experiment_value(&self, ordinal: u64) -> String {
        if self.workload.experiments <= 1 {
            "experiment-a".to_owned()
        } else {
            let bucket = mix(self.seed ^ ordinal ^ EXPERIMENT_SALT) % self.workload.experiments;
            format!("experiment-{bucket}")
        }
    }

    pub fn request(
        &self,
        query: &Query,
        ordinal: u64,
        end: i64,
        row_clock: i64,
        hot_window_percent: u32,
        active_rows: usize,
    ) -> (QueryRequest, bool) {
        let span = (query.window_hours.max(1) as i64).saturating_mul(HOUR_US);
        let win_end = if query.lookback_hours == 0 {
            end
        } else {
            let sample = mix(self.seed ^ ordinal ^ WINDOW_SALT);
            if sample % 100 < u64::from(hot_window_percent) {
                end
            } else {
                let max_shift = (query.lookback_hours as i64)
                    .saturating_mul(HOUR_US)
                    .min(end.saturating_sub(EPOCH_US + span))
                    .max(0);
                if max_shift == 0 {
                    end
                } else {
                    let shift = (mix(sample) % (max_shift as u64 + 1)) as i64;
                    end.saturating_sub(shift)
                }
            }
        };
        let win_start = win_end.saturating_sub(span).max(EPOCH_US);

        let mut request = QueryRequest::new(query.sql.clone());
        let mut params = Vec::new();
        for param in &query.params {
            match param {
                Param::Start => params.push(time_array(vec![win_start])),
                Param::End => params.push(time_array(vec![win_end])),
                Param::User => params.push(Arc::new(Int64Array::from(vec![
                    self.person(mix(self.seed ^ ordinal ^ PERSON_SALT)),
                ])) as ArrayRef),
                Param::Device => params.push(Arc::new(StringArray::from(vec![
                    self.device_uid(mix(self.seed ^ ordinal ^ DEVICE_SALT)),
                ])) as ArrayRef),
                Param::Experiment => {
                    params.push(
                        Arc::new(StringArray::from(vec![self.experiment_value(ordinal)]))
                            as ArrayRef,
                    )
                }
                Param::PrimaryKeys => {
                    let upper = (row_clock.max(1)) as u64;
                    let active_span = (active_rows as u64).min(upper).max(1);
                    let active_lo = upper.saturating_sub(active_span);
                    for idx in 0..self.pk_lookup_batch {
                        let sample = mix(self.seed ^ ordinal ^ PK_LOOKUP_SALT ^ (idx as u64));
                        let key = if sample.is_multiple_of(2) {
                            active_lo + (mix(sample) % active_span)
                        } else {
                            mix(sample) % upper
                        } as i64;
                        params.push(Arc::new(Int64Array::from(vec![key])) as ArrayRef);
                    }
                }
            }
        }
        request.params = params;
        (request, win_end == end)
    }

    pub fn sql(&self, source: &str) -> String {
        self.sql_with_pk_offset(source, 0)
    }

    fn sql_with_pk_offset(&self, source: &str, pk_offset: usize) -> String {
        let mut sql = source.to_owned();
        for attribute in &self.workload.attributes {
            let expr = if self.wide {
                attribute.name.clone()
            } else {
                format!(
                    "try_variant_get(value, '$.{}', '{}')",
                    attribute.name,
                    if attribute.kind == "MIXED" {
                        "BIGINT"
                    } else {
                        &attribute.kind
                    }
                )
            };
            sql = sql.replace(&format!("{{{{{}}}}}", attribute.name), &expr);
        }
        for index in 0..self.workload.extra_paths {
            let key = format!("attr_{index:03}");
            let token = format!("{{{{{key}}}}}");
            if sql.contains(&token) {
                let kind = extra_attr_kind(index);
                let access = if self.wide {
                    key
                } else {
                    format!("try_variant_get(value, '$.{key}', '{kind}')")
                };
                sql = sql.replace(&token, &access);
            }
        }
        let payload = if self.wide {
            self.workload
                .attributes
                .iter()
                .map(|attribute| attribute.name.clone())
                .chain((0..self.workload.extra_paths).map(|index| format!("attr_{index:03}")))
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            "variant_to_json(value)".into()
        };
        let pk_list = (1..=self.pk_lookup_batch)
            .map(|idx| format!("${}", pk_offset + idx))
            .collect::<Vec<_>>()
            .join(",");
        sql.replace("{{payload}}", &payload)
            .replace("{{pk_list}}", &pk_list)
    }

    pub fn batch(&self, ids: &[i64], op: Mutation, phase: SchemaPhase) -> Result<RecordBatch> {
        match self.prepare(ids, op, phase)? {
            WriteBatch::Put(rows) | WriteBatch::Delete(rows) | WriteBatch::Update(rows) => Ok(rows),
            WriteBatch::Paths(_) => Err("path edits require a typed write request".into()),
        }
    }

    pub fn prepare(&self, ids: &[i64], op: Mutation, phase: SchemaPhase) -> Result<WriteBatch> {
        let corrected = matches!(op, Mutation::Correct | Mutation::Update);
        let keys_only =
            op == Mutation::Delete || (op == Mutation::Update && self.update_attribute.is_some());
        let partial_update =
            matches!(op, Mutation::Update) && !self.workload.update_columns.is_empty();
        let probe_extra_id = self.probe_extra_id();
        let samples: Vec<u64> = ids
            .iter()
            .map(|id| mix(*id as u64 ^ self.seed) >> 1)
            .collect();
        let device_samples: Vec<i64> = ids
            .iter()
            .map(|id| (mix(*id as u64 ^ self.seed ^ DEVICE_SALT) >> 1) as i64)
            .collect();
        let site_samples: Vec<i64> = ids
            .iter()
            .map(|id| (mix(*id as u64 ^ self.seed ^ SITE_SALT) >> 1) as i64)
            .collect();
        let event_samples: Vec<u64> = ids
            .iter()
            .map(|id| mix(*id as u64 ^ self.seed ^ EVENT_SALT) >> 1)
            .collect();
        let attr_samples: Vec<i64> = ids
            .iter()
            .map(|id| (mix(*id as u64 ^ self.seed ^ ATTR_SALT) >> 1) as i64)
            .collect();
        let people: Vec<i64> = ids
            .iter()
            .map(|id| self.person(mix(*id as u64 ^ self.seed ^ PERSON_SALT)))
            .collect();
        let device_uids: Vec<String> = ids
            .iter()
            .map(|id| self.device_uid(mix(*id as u64 ^ self.seed ^ DEVICE_SALT)))
            .collect();
        let trace_hexes: Vec<String> = ids
            .iter()
            .map(|id| format!("{:016x}", mix(*id as u64 ^ self.seed ^ ATTR_SALT)))
            .collect();
        let times = ids
            .iter()
            .zip(&samples)
            .map(|(&id, &sample)| {
                let late = if id >= 0 && sample % 100 < u64::from(self.workload.late_percent) {
                    ((sample % 90 + 1) as i64) * 60_000_000
                } else {
                    0
                };
                if id == probe_extra_id {
                    EPOCH_US
                } else if id == -11 {
                    EPOCH_US + HOUR_US
                } else if id < 0 {
                    EPOCH_US - id
                } else {
                    self.clock(id as u64) - late
                }
            })
            .collect();
        let frame = RecordBatch::try_new(
            self.frame.clone(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from_iter_values(
                    samples.iter().map(|sample| *sample as i64),
                )),
                Arc::new(Int64Array::from(device_samples)),
                Arc::new(Int64Array::from(site_samples)),
                Arc::new(Int64Array::from_iter_values(
                    event_samples.iter().map(|sample| *sample as i64),
                )),
                Arc::new(Int64Array::from(attr_samples)),
                Arc::new(Int64Array::from(people)),
                Arc::new(StringArray::from(device_uids)),
                Arc::new(StringArray::from(trace_hexes)),
                time_array(times),
                Arc::new(BooleanArray::from(vec![corrected; ids.len()])),
                Arc::new(BooleanArray::from_iter(ids.iter().map(|id| Some(*id < 0)))),
            ],
        )?;
        let mut columns = Vec::new();
        for (name, expr) in &self.columns {
            let include = if keys_only {
                self.keys.contains(name)
            } else if partial_update {
                self.keys.contains(name) || self.workload.update_columns.contains(name)
            } else {
                true
            };
            if include {
                let evaluated = expr.evaluate(&frame)?.into_array(ids.len())?;
                let array = if evaluated.data_type() == &DataType::Utf8View {
                    arrow_cast::cast(&evaluated, &DataType::Utf8)?
                } else {
                    evaluated
                };
                columns.push((Field::new(name, array.data_type().clone(), true), array));
            }
        }
        let include_value = !keys_only
            && (!partial_update || self.workload.update_columns.iter().any(|c| c == "value"))
            && !self.workload.columns.contains_key("value");
        if include_value {
            self.payload(&frame, &samples, &event_samples, phase, &mut columns)?;
        }
        let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
        let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        match op {
            Mutation::Delete => Ok(WriteBatch::Delete(rows)),
            Mutation::Insert | Mutation::Correct => Ok(WriteBatch::Put(rows)),
            Mutation::Update => match (self.update_attribute, &self.workload.update_path) {
                (Some(index), Some(path)) => self.path_write(path, index, rows, &frame, ids),
                (None, None) => Ok(WriteBatch::Update(rows)),
                _ => Err("unbound update_path".into()),
            },
        }
    }

    fn payload(
        &self,
        frame: &RecordBatch,
        samples: &[u64],
        event_samples: &[u64],
        phase: SchemaPhase,
        columns: &mut Vec<(Field, ArrayRef)>,
    ) -> Result<()> {
        let num_rows = frame.num_rows();
        let mut objects = vec![Map::new(); num_rows];
        let mut populated = vec![0usize; num_rows];
        let mut seen = vec![0u64; self.seen_paths.len()];
        let mut named_counts = vec![0u64; self.workload.attributes.len()];

        let probes = frame
            .column_by_name("probe")
            .ok_or("missing probe column")?
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or("probe column type")?;
        let is_non_probe_batch = probes.true_count() == 0;

        for (index, (attribute, expr)) in self
            .workload
            .attributes
            .iter()
            .zip(&self.attributes)
            .enumerate()
        {
            let evaluated = expr.evaluate(frame)?.into_array(num_rows)?;
            let target_type = arrow_type_for_kind(&attribute.kind)?;
            let array = arrow_cast::cast(&evaluated, &target_type)?;
            let valid_rows = num_rows - array.null_count();
            if valid_rows > 0 {
                seen[index / 64] |= 1u64 << (index % 64);
                named_counts[index] = valid_rows as u64;
                for (row, count) in populated.iter_mut().enumerate() {
                    *count += usize::from(array.is_valid(row));
                }
            }
            if self.wide {
                columns.push((Field::new(&attribute.name, target_type, true), array));
                continue;
            }
            for (row, object) in objects.iter_mut().enumerate() {
                if array.is_null(row) {
                    continue;
                }
                let scalar = ScalarValue::try_from_array(&array, row)?;
                let value = match scalar {
                    ScalarValue::Int64(Some(val)) if attribute.kind == "MIXED" && val % 5 == 0 => {
                        Value::from(format!("text{val}"))
                    }
                    ScalarValue::Int64(Some(val)) => Value::from(val),
                    ScalarValue::Utf8(Some(val)) => Value::from(val),
                    ScalarValue::Boolean(Some(val)) => Value::from(val),
                    ScalarValue::Float64(Some(val)) => {
                        let number =
                            Number::from_f64(val).ok_or("non-finite float attribute value")?;
                        Value::Number(number)
                    }
                    _ => return Err("invalid attribute expression".into()),
                };
                object.insert(attribute.name.clone(), value);
            }
        }

        let extra_count = self.workload.extra_paths;
        if extra_count > 0 {
            let base_count = extra_count.saturating_sub(64).max(1);
            let probe_extra_id = self.probe_extra_id();
            let ids = frame
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("row ID type")?;
            // Each non-probe row keeps a stable base path that never drifts on correction,
            // and optionally adds one newly activated path after SchemaPhase::Evolved.
            let mut row_extra_paths: Vec<Vec<usize>> = Vec::with_capacity(num_rows);
            for (row, (&id, &event_sample)) in ids.values().iter().zip(event_samples).enumerate() {
                let mut paths = Vec::with_capacity(2);
                if id < 0 {
                    if id == probe_extra_id && phase == SchemaPhase::Evolved {
                        paths.push(extra_count - 1);
                    }
                } else {
                    paths.push(id as usize % base_count);
                    if phase == SchemaPhase::Evolved
                        && extra_count > base_count
                        && event_sample.is_multiple_of(4)
                    {
                        let extra_tail = extra_count - base_count;
                        paths.push(base_count + (id as usize % extra_tail));
                    }
                }
                populated[row] += paths.len();
                for &path in &paths {
                    let bit_index = self.attributes.len() + path;
                    seen[bit_index / 64] |= 1u64 << (bit_index % 64);
                }
                row_extra_paths.push(paths);
            }

            if self.wide {
                let mut per_column_hits: Vec<Vec<(usize, u64)>> = vec![Vec::new(); extra_count];
                for (row, (paths, &sample)) in row_extra_paths.iter().zip(samples).enumerate() {
                    for &path in paths {
                        per_column_hits[path].push((row, sample));
                    }
                }
                for (path_index, hits) in per_column_hits.into_iter().enumerate() {
                    let name = format!("attr_{path_index:03}");
                    let kind = extra_attr_kind(path_index);
                    let array: ArrayRef = match kind {
                        "BIGINT" => {
                            let mut values = vec![None; num_rows];
                            for (row, sample) in hits {
                                values[row] = Some(sample as i64);
                            }
                            Arc::new(Int64Array::from(values))
                        }
                        "VARCHAR" => {
                            let mut values: Vec<Option<String>> = vec![None; num_rows];
                            for (row, sample) in hits {
                                values[row] = Some(format!("val-{}", sample % 1024));
                            }
                            Arc::new(StringArray::from(values))
                        }
                        _ => {
                            let mut values = vec![None; num_rows];
                            for (row, sample) in hits {
                                values[row] = Some(((sample % 10_000) as f64) / 100.0);
                            }
                            Arc::new(Float64Array::from(values))
                        }
                    };
                    columns.push((Field::new(name, arrow_type_for_kind(kind)?, true), array));
                }
            } else {
                for ((object, paths), &sample) in
                    objects.iter_mut().zip(&row_extra_paths).zip(samples)
                {
                    for &path in paths {
                        let name = format!("attr_{path:03}");
                        let value = match extra_attr_kind(path) {
                            "BIGINT" => Value::from(sample as i64),
                            "VARCHAR" => Value::from(format!("val-{}", sample % 1024)),
                            _ => {
                                let float_val = ((sample % 10_000) as f64) / 100.0;
                                Value::Number(
                                    Number::from_f64(float_val).expect("bounded finite float"),
                                )
                            }
                        };
                        object.insert(name, value);
                    }
                }
            }
        }

        if is_non_probe_batch {
            self.generated_rows
                .fetch_add(num_rows as u64, Ordering::Relaxed);
            for (count, total) in named_counts.into_iter().zip(&self.named_attr_rows) {
                if count != 0 {
                    total.fetch_add(count, Ordering::Relaxed);
                }
            }
            for (bits, total) in seen.into_iter().zip(&self.seen_paths) {
                if bits != 0 {
                    total.fetch_or(bits, Ordering::Relaxed);
                }
            }
            let mut histogram = vec![0u64; self.fields_per_row.len()];
            for field_count in populated {
                let bucket = field_count.min(histogram.len() - 1);
                histogram[bucket] += 1;
            }
            for (count, total) in histogram.into_iter().zip(&self.fields_per_row) {
                if count != 0 {
                    total.fetch_add(count, Ordering::Relaxed);
                }
            }
        }

        let variant_fields = variant_fields();
        let variant_field = Field::new("value", DataType::Struct(variant_fields.clone()), true)
            .with_metadata([
                ("ARROW:extension:name", "arrow.parquet.variant"),
                ("ARROW:extension:metadata", ""),
                ("kivodb.variant_encoding", "parquet.variant/1"),
            ]);
        if self.wide || (self.attributes.is_empty() && extra_count == 0) {
            columns.push((
                variant_field,
                Arc::new(StructArray::new_null(variant_fields, num_rows)),
            ));
            return Ok(());
        }
        let json_strings = StringArray::from_iter_values(
            objects
                .into_iter()
                .map(|object| Value::Object(object).to_string()),
        );
        columns.push((variant_field, encode_variant(json_strings, variant_fields)?));
        Ok(())
    }
}

fn variant_fields() -> Fields {
    ["metadata", "value"]
        .into_iter()
        .map(|name| Field::new(name, DataType::Binary, false))
        .collect()
}

fn encode_variant(json_strings: StringArray, variant_fields: Fields) -> Result<ArrayRef> {
    let encoded = parquet_variant_compute::json_to_variant(&(Arc::new(json_strings) as ArrayRef))?;
    let children: Vec<ArrayRef> = [encoded.metadata_column(), encoded.value_column()]
        .into_iter()
        .map(|child| {
            let cast = arrow_cast::cast(child, &DataType::Binary)?;
            let binary = cast
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("variant binary")?;
            Ok(Arc::new(BinaryArray::new(
                binary.offsets().clone(),
                binary.values().clone(),
                None,
            )) as ArrayRef)
        })
        .collect::<Result<_>>()?;
    let struct_array = StructArray::new(variant_fields, children, None);
    Ok(Arc::new(struct_array))
}
