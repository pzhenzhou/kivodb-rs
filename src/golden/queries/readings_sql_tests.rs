//! Independent typed results for the readings SQL feature contract.
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::DataType;

use crate::api::{QueryRequest, QueryableTracker, Reader, RecordCursor};
use crate::database::Database;
use crate::golden::{Result, Table, config, create, model, queries};
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

async fn values(
    table: &WriteTable,
    request: QueryRequest,
    ty: &DataType,
) -> Result<Vec<Option<String>>> {
    let sql = request.sql.clone();
    let mut cursor = table.query(request).await?;
    let mut values = Vec::new();
    while let Some(batch) = cursor.next().await? {
        let col = batch.column(1);
        assert_eq!(col.data_type(), ty, "{sql}");
        for row in 0..batch.num_rows() {
            values.push(if col.is_null(row) {
                None
            } else {
                Some(arrow_cast::display::array_value_to_string(col, row)?)
            });
        }
    }
    Ok(values)
}

#[tokio::test]
async fn readings_sql_features_return_typed_values() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::initialize(
        Arc::new(Memory::default()),
        config(&dir, "base"),
        "db".into(),
    )
    .await?;
    let table = create(&db, Table::Readings).await?;
    for sample in [0, 1, 10] {
        let receipt = model::fixture(Table::Readings, sample, 0, sample)
            .submit(&table)?
            .wait()
            .await?;
        assert_eq!(receipt.original.affected_rows, 1);
        table.await_queryable(receipt.revision()).await?;
    }
    // The three tags lists are [], ["x", NULL], and NULL. The static columns
    // are required, so use a typed NULL expression separately for each function.
    let cases = [
        (
            "substr(name,1,2)",
            DataType::Utf8,
            [Some(""), Some("中文"), Some("🛰")],
            "substr(NULLIF(name,name),1,2)",
            None,
        ),
        (
            "EXTRACT(MONTH FROM at)",
            DataType::Int32,
            [Some("12"), Some("1"), Some("12")],
            "EXTRACT(MONTH FROM NULLIF(at,at))",
            None,
        ),
        (
            "sha256(raw)",
            DataType::Binary,
            [
                Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
                Some("6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d"),
                Some("437cb43a30226e639b33d84533cfc3ddd970a40055b9c8c0bf7e3795cf184eb6"),
            ],
            "sha256(NULLIF(raw,raw))",
            None,
        ),
        (
            "cardinality(value.tags)",
            DataType::UInt64,
            [Some("0"), Some("2"), None],
            "cardinality(value.tags)",
            None,
        ),
        (
            "array_element(value.tags,1)",
            DataType::Utf8,
            [None, Some("x"), None],
            "array_element(value.tags,1)",
            None,
        ),
        (
            "array_has(value.tags,'x')",
            DataType::Boolean,
            [Some("false"), Some("true"), None],
            "array_has(value.tags,'x')",
            None,
        ),
        (
            "make_array(id,id)",
            DataType::new_list(DataType::Int64, true),
            [Some("[0, 0]"), Some("[1, 1]"), Some("[10, 10]")],
            "make_array(CAST(NULL AS BIGINT),CAST(NULL AS BIGINT))",
            Some("[, ]"),
        ),
    ];
    let mut errors = Vec::new();
    for (expression, ty, expected, null_expression, null_value) in cases {
        let request = queries::cases(Table::Readings)
            .into_iter()
            .find(|case| case.req.sql.contains(expression))
            .expect("readings SQL")
            .req;
        match values(&table, request, &ty).await {
            Ok(result) => assert_eq!(
                result,
                expected.map(|v| v.map(str::to_owned)),
                "{expression}"
            ),
            Err(error) => {
                errors.push(format!("{expression}: {error}"));
                continue;
            }
        }
        let sql = format!("SELECT id,{null_expression} FROM readings WHERE id=10");
        assert_eq!(
            values(&table, QueryRequest::new(sql), &ty).await?,
            [null_value.map(str::to_owned)],
            "{expression} NULL"
        );
    }
    db.close().await?;
    assert!(errors.is_empty(), "{errors:#?}");
    Ok(())
}
