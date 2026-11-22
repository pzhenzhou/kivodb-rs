//! Deterministically ordered user queries.
use super::Table;
use crate::api::QueryRequest;

pub(super) struct Case {
    pub id: &'static str,
    pub req: QueryRequest,
}
impl Case {
    pub fn new(id: &'static str, sql: impl Into<String>) -> Self {
        Self {
            id,
            req: QueryRequest::new(sql),
        }
    }

    /// Only classify the struct ordering differences reproduced in DataFusion.
    pub fn matches_n2(
        &self,
        actual: &super::oracle::Output,
        expected: &super::oracle::Output,
    ) -> bool {
        if actual.names != expected.names || actual.rows.len() != expected.rows.len() {
            return false;
        }
        match self.id {
            "F20" if self.req.sql.starts_with("SELECT count(value.loc),") => {
                matches!((&actual.rows[..], &expected.rows[..]), ([a], [b]) if a.len() == 4 && b.len() == 4 && a[..2] == b[..2])
            }
            "F23" => self.req.sql.starts_with(
                "SELECT id,value.loc AS ordered_value FROM readings ORDER BY ordered_value ",
            ),
            _ => false,
        }
    }
}
pub(super) fn cases(table: Table) -> Vec<Case> {
    let mut v = Vec::new();
    let mut add = |id, sql: &str| v.push(Case::new(id, sql));
    match table {
        Table::Telemetry => {
            let key = "tenant,device,ts";
            for (id, predicate) in [
                ("Q01", "tenant='t0' AND device='d0' AND ts=1"),
                ("Q01", "tenant='t0' AND device='d0' AND ts=2"),
                ("Q01", "tenant='never' AND device='never' AND ts=-1"),
                (
                    "Q02",
                    "(tenant='t0' AND device='d0' AND ts=1) OR (tenant='t1' AND device IN ('d1','d2') AND ts=2)",
                ),
                ("Q03", "tenant='t1'"),
                ("Q04", "tenant='t1' AND device='d3'"),
                ("Q05", "tenant='t1' AND device='d3' AND ts BETWEEN 1 AND 24"),
                ("Q06", "device='d3'"),
                ("Q07", "site='s2'"),
                ("Q12", "try_variant_get(value,'$.status','STRING')='alarm'"),
                ("Q17", "ts BETWEEN -24 AND -1"),
            ] {
                add(
                    id,
                    &format!("SELECT {key},site FROM telemetry WHERE {predicate} ORDER BY {key}"),
                );
            }
            add(
                "Q08",
                "SELECT tenant,count(*),count(DISTINCT device),min(ts),max(ts) FROM telemetry GROUP BY tenant ORDER BY tenant",
            );
            add(
                "Q09",
                "SELECT tenant,device,count(*),max(ts),count(DISTINCT site) FROM telemetry GROUP BY tenant,device ORDER BY tenant,device",
            );
            add(
                "Q10",
                "SELECT tenant,try_variant_get(value,'$.status','STRING') AS status,count(*) FROM telemetry GROUP BY tenant,status ORDER BY tenant,status NULLS FIRST",
            );
            add(
                "Q11",
                "SELECT tenant,device,count(t),sum(t),max(t),count(b) FROM (SELECT *,try_variant_get(value,'$.temp','BIGINT') AS t,try_variant_get(value,'$.battery','BIGINT') AS b FROM telemetry) GROUP BY tenant,device ORDER BY tenant,device",
            );
            add("Q13", "SELECT count(*) FROM telemetry");
            for filter in ["", "WHERE site='s2'"] {
                add(
                    "Q14",
                    &format!("SELECT {key} FROM telemetry {filter} ORDER BY {key} LIMIT 7"),
                );
            }
            add(
                "Q15",
                "SELECT tenant,device,ts,site,variant_to_json(value) AS payload FROM telemetry ORDER BY tenant,device,ts",
            );
            for (id, path) in [("Q16", "$.geo.zone"), ("Q19", "$.tags[0]")] {
                add(
                    id,
                    &format!(
                        "SELECT tenant,try_variant_get(value,'{path}','STRING') AS item,count(*) FROM telemetry GROUP BY tenant,item ORDER BY tenant,item NULLS FIRST"
                    ),
                );
            }
            add(
                "Q20",
                "SELECT sum(v) FROM (SELECT try_variant_get(value,'$.a.b.c.d.e','BIGINT') AS v FROM telemetry) WHERE v>0",
            );
            for kind in [
                "BIGINT",
                "DOUBLE",
                "STRING",
                "BOOLEAN",
                "INT",
                "BINARY",
                "TIMESTAMP",
            ] {
                add(
                    "F18",
                    &format!(
                        "SELECT tenant,device,ts,try_variant_get(value,'$','{kind}') AS result,CASE WHEN try_variant_get(value,'$','{kind}') IS NOT NULL THEN variant_get(value,'$','{kind}') END AS strict_result FROM telemetry ORDER BY {key}"
                    ),
                );
            }
            add(
                "F18",
                "SELECT variant_to_json(variant_get(value,'$.status')),variant_get(value,'$.status','STRING') FROM telemetry WHERE variant_get(value,'$.status','STRING') IS NOT NULL ORDER BY tenant,device,ts",
            );
            add(
                "E01",
                "SELECT variant_get(value,'$.temp','BIGINT') FROM telemetry WHERE try_variant_get(value,'$.temp','STRING')='hot'",
            );
            add(
                "F18",
                "SELECT tenant,device,ts,variant_get(value,'$.voltage','DECIMAL(12,2)') AS volts FROM telemetry ORDER BY tenant,device,ts",
            );
            add(
                "F18",
                "SELECT tenant,device,ts,try_variant_get(value,'$.voltage','DOUBLE') AS volts FROM telemetry WHERE try_variant_get(value,'$.voltage','DOUBLE') IS NOT NULL ORDER BY tenant,device,ts",
            );
            for sql in [
                "tenant=$1 AND device=$2 AND ts=$3",
                "tenant=$1 AND device=$2 AND ts BETWEEN $3 AND 24",
            ] {
                let mut case = Case::new(
                    "Q18",
                    format!("SELECT {key},site FROM telemetry WHERE {sql} ORDER BY {key}"),
                );
                case.req.params = vec![
                    std::sync::Arc::new(arrow_array::StringArray::from(vec!["t0"])),
                    std::sync::Arc::new(arrow_array::StringArray::from(vec!["d0"])),
                    std::sync::Arc::new(arrow_array::Int64Array::from(vec![1])),
                ];
                v.push(case);
            }
        }
        Table::Ledger => {
            for (id, p) in [
                (
                    "R01",
                    "account=X'00' AND at=to_timestamp_micros(1) AND seq=1",
                ),
                ("R02", "account=X'01'"),
                (
                    "R03",
                    "at BETWEEN to_timestamp_micros(-24) AND to_timestamp_micros(-1)",
                ),
                ("R04", "amount BETWEEN -2 AND 3 AND flag=true"),
                ("R06", "true"),
            ] {
                add(
                    id,
                    &format!(
                        "SELECT account,at,seq,amount,flag,variant_to_json(value) AS payload FROM ledger WHERE {p} ORDER BY account,at,seq"
                    ),
                );
            }
            add(
                "R05",
                "SELECT account,count(*),sum(amount),min(at),max(at) FROM ledger GROUP BY account ORDER BY account",
            );
        }
        Table::StaticCols => {
            add(
                "S01",
                "SELECT id,price,score,note,loc,tags,doc,variant_to_json(value) AS payload FROM static_cols ORDER BY id",
            );
            add(
                "S02",
                "SELECT id,price,note FROM static_cols WHERE price>0 OR score<1 ORDER BY id",
            );
            add(
                "S03",
                "SELECT note,count(*),count(price),sum(price) FROM static_cols GROUP BY note ORDER BY note NULLS FIRST",
            );
            add(
                "S04",
                "SELECT id FROM static_cols WHERE price IS NULL OR loc IS NULL OR tags IS NULL OR doc IS NULL ORDER BY id",
            );
            add(
                "S05",
                "SELECT id,try_variant_get(value,'$.status','STRING') AS status FROM static_cols ORDER BY id",
            );
        }
        Table::DynTypes => {
            let base = super::model::TYPE_BASE;
            add(
                "T01",
                "SELECT id,variant_to_json(value) AS json FROM dyn_types ORDER BY id",
            );
            // Decode the user-visible Variant to compare its scalar tags and coefficient/scale.
            add(
                "T01",
                "SELECT id,value AS v18_type FROM dyn_types ORDER BY id",
            );
            for (first, last, kind) in [
                (0, 5, "INT"),
                (6, 7, "BIGINT"),
                (8, 9, "DOUBLE"),
                (10, 11, "BOOLEAN"),
                (12, 13, "STRING"),
                (14, 15, "BINARY"),
                (16, 17, "TIMESTAMP"),
                (22, 53, "DECIMAL(38,2)"),
                (63, 65, "DECIMAL(18,4)"),
            ] {
                add(
                    "T02",
                    &format!(
                        "SELECT id,variant_get(value,'$','{kind}') AS result FROM dyn_types WHERE id BETWEEN {} AND {} ORDER BY id",
                        base + first,
                        base + last
                    ),
                );
            }
            for (path, kind, first, last) in [
                ("$.x", "INT", 18, 19),
                ("$[0]", "BIGINT", 20, 21),
                ("$.price", "DECIMAL(18,4)", 54, 56),
            ] {
                add(
                    "T03",
                    &format!(
                        "SELECT id,variant_get(value,'{path}','{kind}') AS result FROM dyn_types WHERE id BETWEEN {} AND {} ORDER BY id",
                        base + first,
                        base + last
                    ),
                );
            }
            add(
                "T04",
                &format!(
                    "SELECT id,try_variant_get(value,'$','BIGINT') AS result FROM dyn_types WHERE id BETWEEN {} AND {} ORDER BY id",
                    base + 18,
                    base + 21
                ),
            );
            add(
                "T05",
                "SELECT sum(variant_get(value,'$.price','DECIMAL(18,4)')) AS total FROM dyn_types WHERE variant_get(value,'$.price','DECIMAL(18,4)') > 1.2000",
            );
        }
        Table::Readings => return readings(),
    }
    v
}

fn readings() -> Vec<Case> {
    let mut v = vec![Case::new("F01", "SELECT * FROM readings ORDER BY id")];
    let mut filter = |id, p: String| {
        v.push(Case::new(
            id,
            format!("SELECT id FROM readings WHERE {p} ORDER BY id"),
        ))
    };
    for (col, lit) in [
        ("b", "true"),
        ("i32", "CAST(1 AS INT)"),
        ("u64", "CAST(1 AS BIGINT UNSIGNED)"),
        ("dec", "CAST(0.0001 AS DECIMAL(18,4))"),
        (
            "at",
            "arrow_cast(to_timestamp_micros(0), 'Timestamp(Microsecond, Some(\"UTC\"))')",
        ),
        ("raw", "X'00'"),
        ("name", "'case'"),
    ] {
        for op in ["=", "<>", "<", "<=", ">", ">="] {
            filter("F02", format!("{col} {op} {lit}"));
        }
        for expr in [
            format!("{col} BETWEEN {lit} AND {lit}"),
            format!("{col} IN ({lit})"),
            format!("{col} NOT IN ({lit})"),
        ] {
            filter("F03", expr);
        }
        filter(
            "F04",
            format!("NOT ({col} IS NULL) AND ({col} = {lit} OR {col} IS NOT NULL)"),
        );
    }
    for p in [
        "u64>9223372036854775808",
        "i32=-2147483648",
        "dec=0.0001",
        "at<to_timestamp_micros(0)",
    ] {
        filter("F05", p.into());
    }
    for p in [
        "CAST(i32 AS BIGINT)=1",
        "u64 + CAST(0 AS BIGINT UNSIGNED)>1",
        "lower(name)='case'",
        "date_trunc('day',CASE WHEN at BETWEEN to_timestamp_micros(-1000000000000000) AND to_timestamp_micros(5000000000000000) THEN at END)=to_timestamp_micros(0)",
    ] {
        filter("F06", p.into());
    }
    for p in [
        "value.f64=0.0",
        "value.f64>1",
        "isnan(value.f64)",
        "value.f64=CAST('inf' AS DOUBLE)",
    ] {
        filter("F07", p.into());
    }
    for col in ["i64", "f64", "tags", "loc", "doc", "nums"] {
        filter(
            "F04",
            format!("value.{col} IS NULL OR NOT (value.{col} IS NOT NULL)"),
        );
    }
    let mut sql = |id, s: &str| v.push(Case::new(id, s));
    sql(
        "F07",
        "SELECT id,value.f64 FROM readings ORDER BY value.f64,id",
    );
    for (id, exprs) in [
        (
            "F10",
            &[
                "lower(name)",
                "upper(name)",
                "length(name)",
                "char_length(name)",
                "octet_length(name)",
                "substr(name,1,2)",
                "concat(name,'x')",
                "name || 'y'",
                "trim(name)",
                "replace(name,'a','0')",
                "starts_with(name,'c')",
                "split_part(name,'a',1)",
                "name LIKE '\\%\\_' ESCAPE '\\'",
                "name ILIKE 'C%'",
                "name NOT LIKE '_x'",
                "regexp_like(name,'^c')",
                "regexp_replace(name,'a','A')",
            ][..],
        ),
        (
            "F11",
            &[
                "abs(CAST(i32 AS BIGINT))",
                "round(value.f64)",
                "floor(value.f64)",
                "ceil(value.f64)",
                "signum(i32)",
                "power(2,2)",
                "id%3",
                "((id+1)*2-2)/2",
                "greatest(i32,0)",
                "least(i32,0)",
            ],
        ),
        (
            "F12",
            &[
                "CAST(i32 AS BIGINT)",
                "CAST(u64 AS DECIMAL(20,0))",
                "CAST(dec AS DOUBLE)",
                "TRY_CAST(name AS BIGINT)",
                "CAST(at AS VARCHAR)",
                "TRY_CAST(raw AS VARCHAR)",
            ],
        ),
        (
            "F13",
            &[
                "date_trunc('day',CASE WHEN at BETWEEN to_timestamp_micros(-1000000000000000) AND to_timestamp_micros(5000000000000000) THEN at END)",
                "date_part('year',at)",
                "EXTRACT(MONTH FROM at)",
                "to_timestamp_micros(id)",
                "at + INTERVAL '1 day'",
                "to_char(at,'YYYY')",
            ],
        ),
        (
            "F14",
            &[
                "encode(raw,'hex')",
                "octet_length(encode(raw,'hex')) / 2",
                "sha256(raw)",
            ],
        ),
        (
            "F15",
            &[
                "CASE WHEN b THEN 1 ELSE 0 END",
                "coalesce(value.i64,0)",
                "nullif(i32,0)",
            ],
        ),
        (
            "F16",
            &[
                "value.loc.zone",
                "cardinality(value.tags)",
                "array_element(value.tags,1)",
                "array_has(value.tags,'x')",
                "make_array(id,id)",
            ],
        ),
        ("F17", &["length(value.doc)", "value.doc LIKE '%a%'"]),
    ] {
        for e in exprs {
            sql(
                id,
                &format!("SELECT id,{e} AS result FROM readings ORDER BY id"),
            );
        }
    }
    sql(
        "F16",
        "SELECT id,unnest(value.tags) AS tag FROM readings ORDER BY id,tag NULLS FIRST",
    );
    for col in [
        "b",
        "i32",
        "id",
        "u64",
        "dec",
        "at",
        "raw",
        "name",
        "value.f64",
        "value.i64",
        "value.doc",
        "value.tags",
        "value.nums",
        "value.loc",
    ] {
        sql(
            "F20",
            &format!(
                "SELECT count({col}),count(DISTINCT {col}),min({col}),max({col}) FROM readings"
            ),
        );
        for order in [
            "ASC NULLS FIRST",
            "DESC NULLS LAST",
            "ASC NULLS LAST",
            "DESC NULLS FIRST",
        ] {
            sql(
                "F23",
                &format!(
                    "SELECT id,{col} AS ordered_value FROM readings ORDER BY ordered_value {order},id LIMIT 7 OFFSET 1"
                ),
            );
        }
    }
    sql(
        "F21",
        "SELECT sum(i32),round(avg(i32),6),sum(dec),avg(dec) FROM readings",
    );
    sql("F21", "SELECT sum(u64),avg(u64) FROM readings WHERE u64<=1");
    sql(
        "F21",
        "SELECT sum(value.f64),round(avg(value.f64),6) FROM readings WHERE value.f64 IN (0,1.25)",
    );
    sql(
        "F22",
        "SELECT bool_and(b),bool_or(b),array_agg(i32 ORDER BY id),string_agg(name,',' ORDER BY id) FROM readings",
    );
    sql(
        "F23",
        "SELECT b,count(*) FROM readings GROUP BY b HAVING count(*)>1 ORDER BY b",
    );
    sql("F23", "SELECT DISTINCT name FROM readings ORDER BY name");
    sql(
        "F24",
        "SELECT id,row_number() OVER w,rank() OVER w,lag(i32) OVER w,lead(i32) OVER w,first_value(i32) OVER w,sum(CAST(i32 AS BIGINT)) OVER (PARTITION BY b ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM readings WINDOW w AS (PARTITION BY b ORDER BY id) ORDER BY id",
    );
    for p in [
        "id IN (SELECT id FROM x WHERE b)",
        "EXISTS (SELECT 1 FROM x WHERE x.id=r.id AND b)",
        "id=(SELECT min(id) FROM x)",
    ] {
        sql(
            "F30",
            &format!(
                "WITH x AS (SELECT * FROM readings) SELECT id FROM readings r WHERE {p} ORDER BY id"
            ),
        );
    }
    for op in ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"] {
        sql(
            "F31",
            &format!(
                "SELECT id FROM readings WHERE b {op} SELECT id FROM readings WHERE i32=1 ORDER BY id"
            ),
        );
    }
    sql(
        "F32",
        "SELECT a.id,b.id FROM readings a JOIN readings b ON a.name=b.name AND a.id<b.id ORDER BY a.id,b.id",
    );
    sql(
        "F33",
        "SELECT id FROM readings JOIN (VALUES (1),(2)) AS v(k) ON id=k ORDER BY id",
    );
    for (id, e) in [
        ("E02", "SELECT id/0 FROM readings"),
        ("E03", "SELECT CAST('abc' AS BIGINT) FROM readings"),
        ("E04", "SELECT CAST(-2147483648 AS INT) / CAST(-1 AS INT)"),
        ("E05", "SELECT unknown_column FROM readings"),
    ] {
        sql(id, e);
    }
    for case in &mut v {
        case.req.threads = Some(std::num::NonZeroUsize::MIN);
    }
    v
}

pub(super) fn spill() -> Vec<Case> {
    let mut v = Vec::new();
    for sql in [
        "SELECT tenant,device,ts,variant_to_json(value) AS payload FROM telemetry ORDER BY payload,tenant,device,ts",
        "SELECT site,try_variant_get(value,'$.status','STRING') AS status,count(*) FROM telemetry GROUP BY site,status ORDER BY site,status",
    ] {
        let mut case = Case::new("Q21", sql);
        // External sort reserves 10 MiB for merging before accepting a batch.
        case.req.memory_bytes = Some(if sql.contains("GROUP BY") {
            48 << 20
        } else {
            16 << 20
        });
        case.req.threads = Some(std::num::NonZeroUsize::MIN);
        v.push(case);
    }
    v
}

#[cfg(test)]
mod readings_sql_tests;
