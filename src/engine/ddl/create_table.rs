//! Lower a DataFusion-parsed `CREATE TABLE` SQL statement into a KivoDB `TableSpec`.

use std::collections::{BTreeMap, HashSet};

use datafusion::sql::parser::{DFParser, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    ColumnDef, ColumnOption, CreateTable, CreateTableOptions, Expr, Ident, IndexColumn,
    ObjectNamePart, OrderBySort, SqlOption, Statement as SqlStatement, TableConstraint, Value,
    WrappedCollection,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;

use super::types::{self, ParsedType};
use crate::catalog::{
    AnalyticsSpec, CatalogError, ColumnSpec, PhysicalLayoutSpec, TableSpec, ValueSpec,
};
use crate::common::config::{AnalyticsFormatLimits, SchemaLimits};
use crate::common::identity::TableHistory;
use crate::common::schema::ValueMode;

/// Compiled result of one `CREATE TABLE` SQL statement, ready for `Catalog::create_table`.
#[derive(Clone, Debug)]
pub struct CreateTablePlan {
    /// Validated KivoDB table declaration.
    pub spec: TableSpec,
    /// Whether the SQL included `IF NOT EXISTS`.
    pub if_not_exists: bool,
}

/// Explicit SQL table model declared via `WITH (model = '...')`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableModel {
    Kv,
    Hybrid,
    Nested,
}

#[derive(Default)]
struct TableOptions {
    model: Option<TableModel>,
    partition_key: Option<String>,
    sort_key: Option<String>,
    sort_by: Option<Vec<String>>,
    cluster_by: Option<Vec<String>>,
    bloom_keys: Option<Vec<String>>,
    value_nullable: Option<bool>,
}

enum DeclaredValue {
    Dynamic {
        nullable: bool,
    },
    Nested {
        nullable: bool,
        fields: BTreeMap<String, ColumnSpec>,
    },
}

struct ParsedColumn {
    name: String,
    spec: ColumnSpec,
    explicit_null: bool,
    explicit_not_null: bool,
}

/// Parse and validate one KivoDB `CREATE TABLE` SQL statement via DataFusion's SQL parser.
///
/// This function has no catalog or storage side effects. It returns
/// `CatalogError::InvalidInput` for malformed SQL or invalid KivoDB declarations,
/// and `CatalogError::Unsupported` for SQL DDL features that KivoDB does not support.
pub fn parse_create_table(sql: &str) -> Result<CreateTablePlan, CatalogError> {
    let limits = SchemaLimits::default();
    if sql.trim().is_empty() {
        return Err(CatalogError::InvalidInput("SQL statement is empty".into()));
    }
    if sql.len() > limits.max_definition_bytes {
        return Err(CatalogError::InvalidInput(format!(
            "SQL statement exceeds maximum definition size ({} bytes)",
            limits.max_definition_bytes
        )));
    }

    let statements = DFParser::parse_sql_with_dialect(sql, &GenericDialect {})
        .map_err(|error| CatalogError::InvalidInput(format!("SQL parse error: {error}")))?;
    let mut statements = statements.into_iter();
    let Some(first) = statements.next() else {
        return Err(CatalogError::InvalidInput("SQL statement is empty".into()));
    };
    if statements.next().is_some() {
        return Err(CatalogError::Unsupported(
            "multiple SQL statements in one CREATE TABLE call are not supported".into(),
        ));
    }

    let create_table = match first {
        DfStatement::Statement(statement) => match *statement {
            SqlStatement::CreateTable(create_table) => create_table,
            other => {
                return Err(CatalogError::Unsupported(format!(
                    "expected CREATE TABLE statement, got `{other}`"
                )));
            }
        },
        DfStatement::CreateExternalTable(_) => {
            return Err(CatalogError::Unsupported(
                "CREATE EXTERNAL TABLE is not supported; use CREATE TABLE".into(),
            ));
        }
        other => {
            return Err(CatalogError::Unsupported(format!(
                "expected CREATE TABLE statement, got `{other}`"
            )));
        }
    };

    lower_create_table(create_table, &limits)
}

fn lower_create_table(
    create_table: CreateTable,
    limits: &SchemaLimits,
) -> Result<CreateTablePlan, CatalogError> {
    reject_unsupported_modifiers(&create_table)?;

    let table_name = parse_bare_table_name(&create_table)?;
    let if_not_exists = create_table.if_not_exists;
    let options = parse_table_options(&create_table.table_options)?;

    let mut columns = BTreeMap::new();
    let mut declared_value: Option<DeclaredValue> = None;
    let mut inline_primary_keys = Vec::new();
    let mut raw_columns: BTreeMap<String, ParsedColumn> = BTreeMap::new();

    for column in &create_table.columns {
        parse_column(
            column,
            limits,
            &mut raw_columns,
            &mut declared_value,
            &mut inline_primary_keys,
        )?;
    }

    let mut keys: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut primary_key_name: Option<String> = None;

    if !inline_primary_keys.is_empty() {
        if inline_primary_keys.len() > 1 {
            return Err(CatalogError::InvalidInput(
                "multiple column-level PRIMARY KEY constraints are not allowed; use table-level PRIMARY KEY (...)".into(),
            ));
        }
        primary_key_name = Some("pk".into());
        keys.insert("pk".into(), inline_primary_keys);
    }

    for constraint in &create_table.constraints {
        parse_table_constraint(constraint, &mut keys, &mut primary_key_name)?;
    }

    let primary_key = primary_key_name.ok_or_else(|| {
        CatalogError::InvalidInput("CREATE TABLE requires a PRIMARY KEY declaration".into())
    })?;

    // Apply standard SQL PRIMARY KEY nullability: explicit NULL is an error;
    // omitted nullability on a PK column becomes NOT NULL.
    let pk_columns = keys
        .get(&primary_key)
        .expect("primary key name was inserted into keys")
        .clone();
    for pk_col in &pk_columns {
        if let Some(parsed) = raw_columns.get_mut(pk_col) {
            if parsed.explicit_null {
                return Err(CatalogError::InvalidInput(format!(
                    "PRIMARY KEY column `{}` cannot be NULL",
                    parsed.name
                )));
            }
            if !parsed.explicit_not_null {
                parsed.spec.nullable = false;
            }
        }
    }

    for (name, parsed) in raw_columns {
        columns.insert(name, parsed.spec);
    }

    let partition_key = resolve_partition_key(
        create_table.partition_by.as_deref(),
        options.partition_key.as_deref(),
        &mut keys,
    )?;

    let sort_key = resolve_sort_key(
        options.sort_key.as_deref(),
        options.sort_by.as_deref(),
        &mut keys,
    )?;

    let cluster_by = resolve_cluster_by(
        create_table.cluster_by.as_ref(),
        options.cluster_by.as_ref(),
    )?;

    let value_spec = resolve_table_model(
        options.model,
        declared_value,
        options.value_nullable,
        &columns,
        &keys,
    )?;

    let mut spec = TableSpec {
        analytics: None,
        name: table_name,
        columns,
        keys,
        primary_key,
        partition_key,
        sort_key,
        value: value_spec,
    };

    if cluster_by.is_some() || options.bloom_keys.is_some() {
        let bloom_keys = match options.bloom_keys {
            Some(names) => spec
                .resolve_key_ids(&names)
                .map_err(|error| CatalogError::InvalidInput(error.to_string()))?,
            None => Vec::new(),
        };
        spec.analytics = Some(AnalyticsSpec {
            layout: PhysicalLayoutSpec {
                cluster_by,
                bloom_keys,
            },
            limits: AnalyticsFormatLimits::correctness_profile(),
        });
    }

    // Validate the lowered spec through the canonical catalog compiler so callers
    // of `parse_create_table` observe the exact same schema and layout rules.
    spec.clone()
        .compile(
            TableHistory {
                table_id: "validation".into(),
                history_id: "validation".into(),
            },
            limits,
        )
        .map_err(|error| CatalogError::InvalidInput(error.to_string()))?;

    Ok(CreateTablePlan {
        spec,
        if_not_exists,
    })
}

fn reject_unsupported_modifiers(create_table: &CreateTable) -> Result<(), CatalogError> {
    if create_table.or_replace {
        return Err(CatalogError::Unsupported(
            "CREATE OR REPLACE TABLE is not supported".into(),
        ));
    }
    if create_table.temporary
        || create_table.transient
        || create_table.volatile
        || create_table.dynamic
    {
        return Err(CatalogError::Unsupported(
            "TEMPORARY/TRANSIENT/VOLATILE/DYNAMIC table modifiers are not supported".into(),
        ));
    }
    if create_table.external {
        return Err(CatalogError::Unsupported(
            "CREATE EXTERNAL TABLE is not supported; use CREATE TABLE".into(),
        ));
    }
    if create_table.global.is_some() {
        return Err(CatalogError::Unsupported(
            "GLOBAL/LOCAL table modifiers are not supported".into(),
        ));
    }
    if create_table.query.is_some() {
        return Err(CatalogError::Unsupported(
            "CREATE TABLE AS SELECT is not supported".into(),
        ));
    }
    if create_table.like.is_some() || create_table.clone.is_some() {
        return Err(CatalogError::Unsupported(
            "CREATE TABLE LIKE/CLONE is not supported".into(),
        ));
    }
    if create_table.order_by.is_some() {
        return Err(CatalogError::Unsupported(
            "ORDER BY clause on CREATE TABLE is not supported; use WITH (sort_key = '...') or WITH (sort_by = '...')"
                .into(),
        ));
    }
    if create_table.location.is_some()
        || create_table.file_format.is_some()
        || create_table.comment.is_some()
        || create_table.on_commit.is_some()
        || create_table.on_cluster.is_some()
        || create_table.primary_key.is_some()
        || create_table.strict
        || create_table.without_rowid
        || create_table.iceberg
        || create_table.copy_grants
        || create_table.enable_schema_evolution.is_some()
        || create_table.change_tracking.is_some()
        || create_table.data_retention_time_in_days.is_some()
        || create_table.max_data_extension_time_in_days.is_some()
        || create_table.default_ddl_collation.is_some()
        || create_table.with_aggregation_policy.is_some()
        || create_table.with_row_access_policy.is_some()
        || create_table.with_tags.is_some()
        || create_table.inherits.is_some()
        || create_table.partition_of.is_some()
        || create_table.for_values.is_some()
    {
        return Err(CatalogError::Unsupported(
            "unsupported CREATE TABLE clause or modifier".into(),
        ));
    }
    Ok(())
}

fn parse_bare_table_name(create_table: &CreateTable) -> Result<String, CatalogError> {
    if create_table.name.0.len() != 1 {
        return Err(CatalogError::InvalidInput(format!(
            "qualified table name `{}` is not supported; specify a bare table name",
            create_table.name
        )));
    }
    let Some(ObjectNamePart::Identifier(ident)) = create_table.name.0.first() else {
        return Err(CatalogError::InvalidInput(format!(
            "invalid table name `{}`",
            create_table.name
        )));
    };
    types::normalized_ident(ident)
}

fn parse_column(
    column: &ColumnDef,
    limits: &SchemaLimits,
    raw_columns: &mut BTreeMap<String, ParsedColumn>,
    declared_value: &mut Option<DeclaredValue>,
    inline_primary_keys: &mut Vec<String>,
) -> Result<(), CatalogError> {
    let column_name = types::normalized_ident(&column.name)?;
    let mut explicit_null = false;
    let mut explicit_not_null = false;
    let mut is_inline_pk = false;

    for option_def in &column.options {
        match &option_def.option {
            ColumnOption::Null => explicit_null = true,
            ColumnOption::NotNull => explicit_not_null = true,
            ColumnOption::PrimaryKey(pk) => {
                if pk.index_name.is_some()
                    || pk.index_type.is_some()
                    || !pk.index_options.is_empty()
                    || pk.characteristics.is_some()
                {
                    return Err(CatalogError::Unsupported(
                        "PRIMARY KEY index options or constraint characteristics are not supported"
                            .into(),
                    ));
                }
                is_inline_pk = true;
            }
            ColumnOption::Unique(_) => {
                return Err(CatalogError::Unsupported(
                    "UNIQUE column constraint is not supported; use PRIMARY KEY".into(),
                ));
            }
            other => {
                return Err(CatalogError::Unsupported(format!(
                    "unsupported column constraint `{other}` on column `{column_name}`"
                )));
            }
        }
    }

    if explicit_null && explicit_not_null {
        return Err(CatalogError::InvalidInput(format!(
            "column `{column_name}` cannot specify both NULL and NOT NULL"
        )));
    }

    // Standard SQL default: columns without NOT NULL are nullable.
    let nullable = !explicit_not_null;
    let parsed_type = types::parse_column_type(&column.data_type, nullable, 0, limits)?;

    if column_name == "value" {
        if is_inline_pk {
            return Err(CatalogError::InvalidInput(
                "reserved column `value` cannot be a PRIMARY KEY".into(),
            ));
        }
        if declared_value.is_some() {
            return Err(CatalogError::InvalidInput(
                "duplicate column `value`".into(),
            ));
        }
        *declared_value = Some(match parsed_type {
            ParsedType::Dynamic => DeclaredValue::Dynamic { nullable },
            ParsedType::Column(spec) if spec.type_name == "struct" => DeclaredValue::Nested {
                nullable: spec.nullable,
                fields: spec.fields,
            },
            ParsedType::Column(_) => {
                return Err(CatalogError::InvalidInput(
                    "reserved column `value` must have type DYNAMIC or STRUCT<...>".into(),
                ));
            }
        });
        return Ok(());
    }

    let spec = match parsed_type {
        ParsedType::Dynamic => {
            return Err(CatalogError::InvalidInput(format!(
                "DYNAMIC type is reserved for column `value`, not `{column_name}`"
            )));
        }
        ParsedType::Column(spec) => spec,
    };

    if is_inline_pk {
        inline_primary_keys.push(column_name.clone());
    }

    if raw_columns
        .insert(
            column_name.clone(),
            ParsedColumn {
                name: column_name.clone(),
                spec,
                explicit_null,
                explicit_not_null,
            },
        )
        .is_some()
    {
        return Err(CatalogError::InvalidInput(format!(
            "duplicate column `{column_name}`"
        )));
    }

    Ok(())
}

fn parse_table_constraint(
    constraint: &TableConstraint,
    keys: &mut BTreeMap<String, Vec<String>>,
    primary_key_name: &mut Option<String>,
) -> Result<(), CatalogError> {
    match constraint {
        TableConstraint::PrimaryKey(pk) => {
            if primary_key_name.is_some() {
                return Err(CatalogError::InvalidInput(
                    "table defines more than one PRIMARY KEY".into(),
                ));
            }
            if pk.index_name.is_some()
                || pk.index_type.is_some()
                || !pk.index_options.is_empty()
                || pk.characteristics.is_some()
            {
                return Err(CatalogError::Unsupported(
                    "PRIMARY KEY index options or constraint characteristics are not supported"
                        .into(),
                ));
            }
            let key_name = match &pk.name {
                Some(ident) => types::normalized_ident(ident)?,
                None => "pk".into(),
            };
            let columns = parse_index_columns(&pk.columns, "PRIMARY KEY")?;
            if keys.insert(key_name.clone(), columns).is_some() {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate key name `{key_name}`"
                )));
            }
            *primary_key_name = Some(key_name);
            Ok(())
        }
        TableConstraint::Index(index) => {
            if index.display_as_key && index.index_type.is_some() {
                return Err(CatalogError::Unsupported(
                    "index types (e.g. BTREE/HASH) are not supported on KEY".into(),
                ));
            }
            if index.index_type.is_some() || !index.index_options.is_empty() {
                return Err(CatalogError::Unsupported(
                    "index types and options are not supported on KEY/INDEX".into(),
                ));
            }
            let Some(name_ident) = &index.name else {
                return Err(CatalogError::InvalidInput(
                    "KEY/INDEX constraint requires an explicit key name".into(),
                ));
            };
            let key_name = types::normalized_ident(name_ident)?;
            let columns = parse_index_columns(&index.columns, &key_name)?;
            if keys.insert(key_name.clone(), columns).is_some() {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate key name `{key_name}`"
                )));
            }
            Ok(())
        }
        other => Err(CatalogError::Unsupported(format!(
            "unsupported table constraint `{other}`"
        ))),
    }
}

fn parse_index_columns(
    columns: &[IndexColumn],
    context: &str,
) -> Result<Vec<String>, CatalogError> {
    if columns.is_empty() {
        return Err(CatalogError::InvalidInput(format!(
            "key `{context}` requires at least one column"
        )));
    }
    let mut names = Vec::with_capacity(columns.len());
    for column in columns {
        if column.operator_class.is_some() {
            return Err(CatalogError::Unsupported(format!(
                "operator classes are not supported on key `{context}`"
            )));
        }
        if matches!(column.column.options.sort, Some(OrderBySort::Using(_))) {
            return Err(CatalogError::Unsupported(format!(
                "USING ordering is not supported on key `{context}`"
            )));
        }
        if matches!(column.column.options.sort, Some(OrderBySort::Desc)) {
            return Err(CatalogError::Unsupported(format!(
                "DESC ordering is not supported on key `{context}`; KivoDB keys are ascending"
            )));
        }
        if column.column.options.nulls_first.is_some() {
            return Err(CatalogError::Unsupported(format!(
                "NULLS FIRST/LAST is not supported on key `{context}`"
            )));
        }
        if column.column.with_fill.is_some() {
            return Err(CatalogError::Unsupported(format!(
                "WITH FILL is not supported on key `{context}`"
            )));
        }
        let Expr::Identifier(ident) = &column.column.expr else {
            return Err(CatalogError::InvalidInput(format!(
                "key `{context}` accepts only bare column names, got `{}`",
                column.column.expr
            )));
        };
        names.push(types::normalized_ident(ident)?);
    }
    Ok(names)
}

fn parse_table_options(options: &CreateTableOptions) -> Result<TableOptions, CatalogError> {
    let entries = match options {
        CreateTableOptions::None => return Ok(TableOptions::default()),
        CreateTableOptions::With(entries) => entries,
        other => {
            return Err(CatalogError::Unsupported(format!(
                "unsupported table options syntax `{other}`; use WITH (key = value, ...)"
            )));
        }
    };

    let mut parsed = TableOptions::default();
    let mut seen = HashSet::new();
    for entry in entries {
        let SqlOption::KeyValue { key, value } = entry else {
            return Err(CatalogError::Unsupported(format!(
                "unsupported WITH option `{entry}`"
            )));
        };
        let key_name = types::normalized_ident(key)?;
        if !seen.insert(key_name.clone()) {
            return Err(CatalogError::InvalidInput(format!(
                "duplicate WITH option `{key_name}`"
            )));
        }
        match key_name.as_str() {
            "model" => {
                let raw = expect_string_option(&key_name, value)?;
                parsed.model = Some(match raw.to_ascii_lowercase().as_str() {
                    "kv" => TableModel::Kv,
                    "hybrid" => TableModel::Hybrid,
                    "nested" => TableModel::Nested,
                    _ => {
                        return Err(CatalogError::InvalidInput(format!(
                            "unknown table model `{raw}`; expected `kv`, `hybrid`, or `nested`"
                        )));
                    }
                });
            }
            "partition_key" => {
                let raw = expect_string_option(&key_name, value)?;
                let key_ref = raw.trim().to_ascii_lowercase();
                if key_ref.is_empty() {
                    return Err(CatalogError::InvalidInput(
                        "WITH option `partition_key` cannot be empty".into(),
                    ));
                }
                parsed.partition_key = Some(key_ref);
            }
            "sort_key" => {
                let raw = expect_string_option(&key_name, value)?;
                let key_ref = raw.trim().to_ascii_lowercase();
                if key_ref.is_empty() {
                    return Err(CatalogError::InvalidInput(
                        "WITH option `sort_key` cannot be empty".into(),
                    ));
                }
                parsed.sort_key = Some(key_ref);
            }
            "sort_by" => {
                let raw = expect_string_option(&key_name, value)?;
                let columns = parse_csv_identifiers(&key_name, &raw, false)?;
                parsed.sort_by = Some(columns);
            }
            "cluster_by" => {
                let raw = expect_string_option(&key_name, value)?;
                // An explicit empty string maps to `Some(vec![])` (PK tie-break only).
                let columns = parse_csv_identifiers(&key_name, &raw, true)?;
                parsed.cluster_by = Some(columns);
            }
            "bloom_keys" => {
                let raw = expect_string_option(&key_name, value)?;
                let names = parse_csv_identifiers(&key_name, &raw, true)?;
                parsed.bloom_keys = Some(names);
            }
            "value_nullable" => {
                parsed.value_nullable = Some(expect_bool_option(&key_name, value)?);
            }
            other => {
                return Err(CatalogError::InvalidInput(format!(
                    "unknown WITH option `{other}`"
                )));
            }
        }
    }

    Ok(parsed)
}

fn expect_string_option(name: &str, expr: &Expr) -> Result<String, CatalogError> {
    match expr {
        Expr::Value(value_with_span) => match &value_with_span.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Ok(text.clone()),
            _ => Err(CatalogError::InvalidInput(format!(
                "WITH option `{name}` requires a string literal"
            ))),
        },
        _ => Err(CatalogError::InvalidInput(format!(
            "WITH option `{name}` requires a string literal"
        ))),
    }
}

fn expect_bool_option(name: &str, expr: &Expr) -> Result<bool, CatalogError> {
    match expr {
        Expr::Value(value_with_span) => match &value_with_span.value {
            Value::Boolean(flag) => Ok(*flag),
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => {
                match text.trim().to_ascii_lowercase().as_str() {
                    "true" => Ok(true),
                    "false" => Ok(false),
                    _ => Err(CatalogError::InvalidInput(format!(
                        "WITH option `{name}` requires a boolean (`true` or `false`)"
                    ))),
                }
            }
            _ => Err(CatalogError::InvalidInput(format!(
                "WITH option `{name}` requires a boolean (`true` or `false`)"
            ))),
        },
        _ => Err(CatalogError::InvalidInput(format!(
            "WITH option `{name}` requires a boolean (`true` or `false`)"
        ))),
    }
}

fn parse_csv_identifiers(
    option_name: &str,
    raw: &str,
    allow_empty: bool,
) -> Result<Vec<String>, CatalogError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        if allow_empty {
            return Ok(Vec::new());
        }
        return Err(CatalogError::InvalidInput(format!(
            "WITH option `{option_name}` requires at least one identifier"
        )));
    }
    let mut items = Vec::new();
    for part in trimmed.split(',') {
        let item = part.trim().to_ascii_lowercase();
        if item.is_empty() {
            return Err(CatalogError::InvalidInput(format!(
                "WITH option `{option_name}` contains an empty item"
            )));
        }
        items.push(item);
    }
    Ok(items)
}

fn resolve_partition_key(
    partition_by: Option<&Expr>,
    option_partition_key: Option<&str>,
    keys: &mut BTreeMap<String, Vec<String>>,
) -> Result<Option<String>, CatalogError> {
    if partition_by.is_some() && option_partition_key.is_some() {
        return Err(CatalogError::InvalidInput(
            "cannot specify both PARTITION BY clause and WITH (partition_key = ...)".into(),
        ));
    }
    if let Some(key_name) = option_partition_key {
        return Ok(Some(key_name.to_owned()));
    }
    let Some(expr) = partition_by else {
        return Ok(None);
    };
    let columns = extract_column_list_from_expr(expr, "PARTITION BY")?;
    let key_name = bind_or_register_key(keys, "partition", columns)?;
    Ok(Some(key_name))
}

fn resolve_sort_key(
    option_sort_key: Option<&str>,
    option_sort_by: Option<&[String]>,
    keys: &mut BTreeMap<String, Vec<String>>,
) -> Result<Option<String>, CatalogError> {
    if option_sort_key.is_some() && option_sort_by.is_some() {
        return Err(CatalogError::InvalidInput(
            "cannot specify both WITH (sort_key = ...) and WITH (sort_by = ...)".into(),
        ));
    }
    if let Some(key_name) = option_sort_key {
        return Ok(Some(key_name.to_owned()));
    }
    let Some(columns) = option_sort_by else {
        return Ok(None);
    };
    let key_name = bind_or_register_key(keys, "sort", columns.to_vec())?;
    Ok(Some(key_name))
}

fn resolve_cluster_by(
    clause_cluster_by: Option<&WrappedCollection<Vec<Expr>>>,
    option_cluster_by: Option<&Vec<String>>,
) -> Result<Option<Vec<String>>, CatalogError> {
    if clause_cluster_by.is_some() && option_cluster_by.is_some() {
        return Err(CatalogError::InvalidInput(
            "cannot specify both CLUSTER BY clause and WITH (cluster_by = ...)".into(),
        ));
    }
    if let Some(columns) = option_cluster_by {
        return Ok(Some(columns.clone()));
    }
    let Some(collection) = clause_cluster_by else {
        return Ok(None);
    };
    let exprs = match collection {
        WrappedCollection::Parentheses(exprs) | WrappedCollection::NoWrapping(exprs) => exprs,
    };
    if exprs.is_empty() {
        return Err(CatalogError::InvalidInput(
            "CLUSTER BY requires at least one column; use WITH (cluster_by = '') for PK-only ordering"
                .into(),
        ));
    }
    let mut columns = Vec::with_capacity(exprs.len());
    if exprs.len() == 1 {
        columns.extend(extract_column_list_from_expr(&exprs[0], "CLUSTER BY")?);
    } else {
        for expr in exprs {
            let ident = extract_single_ident(expr, "CLUSTER BY")?;
            columns.push(types::normalized_ident(ident)?);
        }
    }
    Ok(Some(columns))
}

fn extract_column_list_from_expr(expr: &Expr, clause: &str) -> Result<Vec<String>, CatalogError> {
    match expr {
        Expr::Identifier(ident) => Ok(vec![types::normalized_ident(ident)?]),
        Expr::Nested(inner) => extract_column_list_from_expr(inner, clause),
        Expr::Tuple(items) => {
            if items.is_empty() {
                return Err(CatalogError::InvalidInput(format!(
                    "{clause} requires at least one column"
                )));
            }
            let mut columns = Vec::with_capacity(items.len());
            for item in items {
                let ident = extract_single_ident(item, clause)?;
                columns.push(types::normalized_ident(ident)?);
            }
            Ok(columns)
        }
        other => Err(CatalogError::InvalidInput(format!(
            "{clause} accepts only bare column names, got `{other}`"
        ))),
    }
}

fn extract_single_ident<'a>(expr: &'a Expr, clause: &str) -> Result<&'a Ident, CatalogError> {
    match expr {
        Expr::Identifier(ident) => Ok(ident),
        Expr::Nested(inner) => extract_single_ident(inner, clause),
        other => Err(CatalogError::InvalidInput(format!(
            "{clause} accepts only bare column names, got `{other}`"
        ))),
    }
}

fn bind_or_register_key(
    keys: &mut BTreeMap<String, Vec<String>>,
    default_name: &str,
    columns: Vec<String>,
) -> Result<String, CatalogError> {
    if let Some((existing_name, _)) = keys.iter().find(|(_, existing)| **existing == columns) {
        return Ok(existing_name.clone());
    }
    if keys.contains_key(default_name) {
        return Err(CatalogError::InvalidInput(format!(
            "cannot auto-register key `{default_name}` because a key with that name already exists with different columns; reference an explicit KEY in WITH (...)"
        )));
    }
    keys.insert(default_name.into(), columns);
    Ok(default_name.into())
}

fn resolve_table_model(
    model: Option<TableModel>,
    declared_value: Option<DeclaredValue>,
    value_nullable_option: Option<bool>,
    columns: &BTreeMap<String, ColumnSpec>,
    keys: &BTreeMap<String, Vec<String>>,
) -> Result<ValueSpec, CatalogError> {
    if declared_value.is_some() && value_nullable_option.is_some() {
        return Err(CatalogError::InvalidInput(
            "cannot specify both `value` column declaration and WITH (value_nullable = ...)".into(),
        ));
    }

    match model {
        Some(TableModel::Kv) => {
            ensure_all_columns_are_key_members(columns, keys)?;
            match declared_value {
                Some(DeclaredValue::Dynamic { nullable }) => Ok(ValueSpec {
                    mode: ValueMode::Dynamic,
                    nullable,
                    fields: BTreeMap::new(),
                }),
                None => Ok(ValueSpec {
                    mode: ValueMode::Dynamic,
                    nullable: value_nullable_option.unwrap_or(true),
                    fields: BTreeMap::new(),
                }),
                Some(DeclaredValue::Nested { .. }) => Err(CatalogError::InvalidInput(
                    "model `kv` requires `value` to be DYNAMIC, not STRUCT".into(),
                )),
            }
        }
        Some(TableModel::Hybrid) => match declared_value {
            Some(DeclaredValue::Dynamic { nullable }) => Ok(ValueSpec {
                mode: ValueMode::Dynamic,
                nullable,
                fields: BTreeMap::new(),
            }),
            None => Ok(ValueSpec {
                mode: ValueMode::Dynamic,
                nullable: value_nullable_option.unwrap_or(true),
                fields: BTreeMap::new(),
            }),
            Some(DeclaredValue::Nested { .. }) => Err(CatalogError::InvalidInput(
                "model `hybrid` requires `value` to be DYNAMIC, not STRUCT".into(),
            )),
        },
        Some(TableModel::Nested) => {
            if value_nullable_option.is_some() {
                return Err(CatalogError::InvalidInput(
                    "WITH option `value_nullable` is not allowed for model `nested`; set NULL or NOT NULL on the `value` column".into(),
                ));
            }
            match declared_value {
                Some(DeclaredValue::Nested { nullable, fields }) => Ok(ValueSpec {
                    mode: ValueMode::Nested,
                    nullable,
                    fields,
                }),
                Some(DeclaredValue::Dynamic { .. }) => Err(CatalogError::InvalidInput(
                    "model `nested` requires `value` to be STRUCT<...>, not DYNAMIC".into(),
                )),
                None => Err(CatalogError::InvalidInput(
                    "model `nested` requires an explicit `value STRUCT<...>` column".into(),
                )),
            }
        }
        None => {
            if value_nullable_option.is_some() {
                return Err(CatalogError::InvalidInput(
                    "WITH option `value_nullable` requires explicit WITH (model = 'kv' | 'hybrid')"
                        .into(),
                ));
            }
            match declared_value {
                Some(DeclaredValue::Dynamic { nullable }) => Ok(ValueSpec {
                    mode: ValueMode::Dynamic,
                    nullable,
                    fields: BTreeMap::new(),
                }),
                Some(DeclaredValue::Nested { nullable, fields }) => Ok(ValueSpec {
                    mode: ValueMode::Nested,
                    nullable,
                    fields,
                }),
                None => Err(CatalogError::InvalidInput(
                    "table model is ambiguous: declare a `value` column (DYNAMIC or STRUCT<...>) or specify WITH (model = 'kv' | 'hybrid' | 'nested')".into(),
                )),
            }
        }
    }
}

fn ensure_all_columns_are_key_members(
    columns: &BTreeMap<String, ColumnSpec>,
    keys: &BTreeMap<String, Vec<String>>,
) -> Result<(), CatalogError> {
    let key_members: HashSet<&str> = keys
        .values()
        .flat_map(|cols| cols.iter().map(String::as_str))
        .collect();
    for column_name in columns.keys() {
        if !key_members.contains(column_name.as_str()) {
            return Err(CatalogError::InvalidInput(format!(
                "model `kv` does not allow non-key column `{column_name}`; add it to a KEY or use WITH (model = 'hybrid')"
            )));
        }
    }
    Ok(())
}
