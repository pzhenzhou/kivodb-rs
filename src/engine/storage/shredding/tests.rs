use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, BooleanArray, RecordBatch, StructArray};
use arrow_schema::{DataType, Schema};
use parquet_variant::{Variant, VariantBuilderExt, VariantPath};
use parquet_variant_compute::{ShreddedSchemaBuilder, VariantArray, VariantArrayBuilder};

use super::{field, part, select, statistics, structure, unpack};
use crate::common::config::FileWriteConfig;
use crate::storage;
use crate::write::allocation_probe;

#[test]
fn residual_path_empty_typed_object_retains_row_domain() {
    let present = BooleanArray::from(vec![true, false, true]);
    let physical = StructArray::from(vec![
        field("value", Arc::new(BinaryArray::new_null(3)), true),
        field("object_present", Arc::new(present), false),
        field(
            "typed_value",
            Arc::new(StructArray::new_empty_fields(3, None)),
            false,
        ),
    ]);
    let logical = unpack(&physical, false).unwrap();
    let typed = structure(part(structure(&logical).unwrap(), "typed_value").unwrap()).unwrap();
    assert_eq!(typed.len(), 3);
    assert!(typed.fields().is_empty());
    assert_eq!(
        typed.nulls().unwrap().iter().collect::<Vec<_>>(),
        [true, false, true]
    );
}

#[test]
fn statistics_kinds_record_physical_coverage() {
    use arrow_array::{ArrayRef, RecordBatch};
    use arrow_schema::{DataType, Schema};
    use parquet_variant::{
        Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8, VariantDecimal16,
    };
    use parquet_variant_compute::VariantArrayBuilder;

    use crate::common::config::FileWriteConfig;
    use crate::storage::shredding::{self, ShredOutcome, statistics};

    assert_eq!(statistics::tag(&DataType::Int8), None);
    assert_eq!(statistics::tag(&DataType::Int16), None);
    assert_eq!(statistics::tag(&DataType::Decimal128(9, 1)), None);
    assert_eq!(statistics::physical_tag(&DataType::Int8), Some(8));
    assert_eq!(statistics::physical_tag(&DataType::Int16), Some(9));
    assert_eq!(
        statistics::physical_tag(&DataType::Decimal128(9, 1)),
        Some(10)
    );
    assert_eq!(
        statistics::physical_tag(&DataType::Decimal128(18, 2)),
        Some(11)
    );
    assert_eq!(
        statistics::physical_tag(&DataType::Decimal128(38, 3)),
        Some(12)
    );

    let mut builder = VariantArrayBuilder::new(6);
    for row in 0..6i8 {
        let mut obj = builder.new_object();
        // Complete narrow types (including a JSON null on row 5)
        if row == 5 {
            obj.insert("i8_ok", Variant::Null);
            obj.insert("i16_ok", Variant::Null);
            obj.insert("d4_ok", Variant::Null);
            obj.insert("d8_ok", Variant::Null);
            obj.insert("d16_ok", Variant::Null);
        } else {
            obj.insert("i8_ok", row);
            obj.insert("i16_ok", i16::from(row) + 1_000);
            obj.insert(
                "d4_ok",
                VariantDecimal4::try_new(i32::from(row) * 10 + 5, 1).unwrap(),
            );
            obj.insert(
                "d8_ok",
                VariantDecimal8::try_new(i64::from(row) * 100 + 25, 2).unwrap(),
            );
            obj.insert(
                "d16_ok",
                VariantDecimal16::try_new(i128::from(row) * 1000 + 125, 3).unwrap(),
            );
        }
        // Narrow types with residual: string residual and decimal scale mismatch
        if row == 0 {
            obj.insert("i8_res", "oops");
            obj.insert("d4_scale_res", VariantDecimal4::try_new(1234, 2).unwrap());
        } else {
            obj.insert("i8_res", row);
            obj.insert("d4_scale_res", VariantDecimal4::try_new(123, 1).unwrap());
        }
        obj.finish();
    }
    let variant = builder.build();
    let metadata = arrow_cast::cast(variant.metadata_column(), &DataType::Binary).unwrap();
    let value = arrow_cast::cast(variant.value_column(), &DataType::Binary).unwrap();
    let v_field = crate::storage::variant_field("f_2", true);
    let DataType::Struct(children) = v_field.data_type() else {
        panic!("variant struct");
    };
    let column: ArrayRef =
        Arc::new(StructArray::try_new(children.clone(), vec![metadata, value], None).unwrap());
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(vec![v_field])), vec![column.clone()]).unwrap();

    let config = FileWriteConfig {
        shred_max_fields: 16,
        shred_min_percent: 50,
        ..Default::default()
    };
    let (shredded, outcome) = shredding::encode(&batch, &config, config.scratch_bytes).unwrap();
    assert_eq!(outcome, ShredOutcome::Shredded);
    let layout = shredded.schema_ref().field(0).data_type();
    let replacements = super::shred_replacements(&column.slice(0, 2), layout).unwrap();
    assert_eq!(
        replacements.as_ref(),
        shredded.column(0).slice(0, 2).as_ref()
    );
    let stats_bytes = statistics::collect(layout, &column, 16 * 1024).unwrap();

    assert_eq!(
        stats_bytes,
        statistics::packed(shredded.column(0), statistics::LIMIT).unwrap()
    );

    // Complete paths must record flags=1 (Some(Bounds { values: None })) under their physical tags.
    for (name, expected_tag) in [
        ("i8_ok", 8u8),
        ("i16_ok", 9u8),
        ("d4_ok", 10u8),
        ("d8_ok", 11u8),
        ("d16_ok", 12u8),
    ] {
        let key = statistics::key([name]).unwrap();
        let bounds = statistics::lookup(&stats_bytes, &key, expected_tag)
            .unwrap_or_else(|| panic!("expected complete stats for {name} (tag {expected_tag})"));
        assert_eq!(bounds.nulls, 1, "{name} nulls");
        assert!(
            bounds.values.is_none(),
            "{name} must have flags=1 (no min/max)"
        );
    }

    // Read-side tag isolation: SQL target tag 3 (Int64) must NOT match Int8 (tag 8),
    // and SQL target tag 4 (Float64) must NOT match Decimal128(9, 1) (tag 10).
    let i8_key = statistics::key(["i8_ok"]).unwrap();
    assert!(statistics::lookup(&stats_bytes, &i8_key, 3).is_none());
    let d4_key = statistics::key(["d4_ok"]).unwrap();
    assert!(statistics::lookup(&stats_bytes, &d4_key, 4).is_none());

    // Residual paths (string residual and decimal scale mismatch) must record flags=0 -> None.
    let i8_res_key = statistics::key(["i8_res"]).unwrap();
    assert!(statistics::lookup(&stats_bytes, &i8_res_key, 8).is_none());
    let d4_res_key = statistics::key(["d4_scale_res"]).unwrap();
    assert!(statistics::lookup(&stats_bytes, &d4_res_key, 10).is_none());
}

fn batch(builder: VariantArrayBuilder) -> RecordBatch {
    let variant = builder.build();
    let field = storage::variant_field("f_2", true);
    let DataType::Struct(children) = field.data_type() else {
        panic!("variant struct")
    };
    let arrays = vec![
        super::binary(variant.metadata_column()).unwrap(),
        super::binary(variant.value_column()).unwrap(),
    ];
    let column = StructArray::try_new(children.clone(), arrays, variant.nulls().cloned()).unwrap();
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(column)]).unwrap()
}

fn check_bytes(input: &RecordBatch) -> ArrayRef {
    let config = FileWriteConfig {
        shred_max_fields: 32,
        shred_min_percent: 10,
        ..Default::default()
    };
    let (packed, outcome) = super::encode(input, &config, config.scratch_bytes).unwrap();
    assert_eq!(outcome, super::ShredOutcome::Shredded);
    let column = packed.column(0);
    for cap in (0..512).chain([1024, statistics::LIMIT - 1, statistics::LIMIT, usize::MAX]) {
        let bytes = statistics::packed(column, cap).unwrap();
        assert!(bytes.len() <= cap.min(statistics::LIMIT));
        assert_eq!(
            bytes,
            statistics::collect(column.data_type(), input.column(0), cap).unwrap(),
            "cap {cap}"
        );
    }
    column.clone()
}

#[test]
fn packed_bounds_preserve_missing_null_casts_and_ordered_prefixes() {
    let mut builder = VariantArrayBuilder::new(10);
    for row in 0..9 {
        let mut object = builder.new_object();
        object.insert("flag", row % 2 == 0);
        object.insert("bytes", Variant::Binary(&[row as u8, 255]));
        object.insert("int", row - 4);
        object.insert(
            "word",
            if row == 5 {
                "longer than the previous bound"
            } else {
                "aa"
            },
        );
        object.insert(
            "time",
            Variant::TimestampMicros("2024-01-01T00:00:00Z".parse().unwrap()),
        );
        object.insert("zeros", if row == 0 { -0.0 } else { 0.0 });
        object.insert("negative", -2.5 * f64::from(row));
        if row != 3 {
            let mut nested = object.new_object("nested");
            match row {
                0 => nested.insert("x", Variant::Null),
                2 => (),
                6 => nested.insert("x", 7i8),
                7 => nested.insert("x", 9i16),
                _ => nested.insert("x", i64::from(row)),
            }
            nested.finish();
        }
        object.finish();
    }
    builder.append_null();
    let input = batch(builder);
    let column = check_bytes(&input);
    let stats = statistics::packed(&column, statistics::LIMIT).unwrap();
    let key = statistics::key(["nested", "x"]).unwrap();
    assert!(statistics::lookup(&stats, &key, 3).is_none());
    let key = statistics::key(["zeros"]).unwrap();
    let zeros = statistics::lookup(&stats, &key, 4).unwrap();
    assert_eq!(zeros.nulls, 1);
    let (lo, hi) = zeros.values.unwrap();
    assert_eq!(lo, 0x7fffffffffffffffu64.to_be_bytes());
    assert_eq!(hi, 0x8000000000000000u64.to_be_bytes());

    let decoded = super::decode(column, input.schema_ref().field(0)).unwrap();
    let original = VariantArray::try_new(input.column(0).as_ref()).unwrap();
    let result = VariantArray::try_new(decoded.as_ref()).unwrap();
    for row in 0..original.len() {
        assert_eq!(original.is_null(row), result.is_null(row));
        if !original.is_null(row) {
            assert_eq!(original.value(row), result.value(row), "row {row}");
        }
    }
}

#[test]
fn packed_incomplete_bounds_preserve_prefix_at_nonfinite_or_oversized_values() {
    let mut builder = VariantArrayBuilder::new(4);
    let huge = "x".repeat(statistics::LIMIT);
    for row in 0..4 {
        let mut object = builder.new_object();
        for (name, value) in [
            ("nan", f64::NAN),
            ("pos", f64::INFINITY),
            ("neg", f64::NEG_INFINITY),
        ] {
            object.insert(name, if row == 2 { value } else { row as f64 });
        }
        object.insert("string", if row == 2 { huge.as_str() } else { "a" });
        object.finish();
    }
    let packed = check_bytes(&batch(builder));
    let stats = statistics::packed(&packed, usize::MAX).unwrap();
    assert!(!stats.is_empty());
    for name in ["nan", "pos", "neg", "string"] {
        let key = statistics::key([name]).unwrap();
        assert!(statistics::lookup(&stats, &key, if name == "string" { 5 } else { 4 }).is_none());
    }
}

#[test]
fn survey_charges_repeated_paths_and_breaks_ties_by_arrow_type_and_name() {
    let mut builder = VariantArrayBuilder::new(2);
    for row in 0..2 {
        let mut obj = builder.new_object();
        obj.insert("b", true);
        if row == 0 {
            obj.insert("a", 100i64)
        } else {
            obj.insert("a", 1i8)
        }
        obj.finish();
    }
    let array = builder.build();
    let config = FileWriteConfig {
        shred_max_fields: 1,
        shred_min_percent: 100,
        ..Default::default()
    };
    // Two distinct one-byte paths, three distinct kinds. The final existing
    // field still requires 257 bytes of headroom without consuming them.
    let budget = 2 * (256 + 65) + 3 * 192 + 257;
    assert!(matches!(
        select::select(&array, &config, budget - 1).unwrap(),
        select::Selection::BudgetExceeded
    ));
    let expected = ShreddedSchemaBuilder::new()
        .with_path(VariantPath::default().join("a"), &DataType::Int8)
        .unwrap()
        .build();
    let select::Selection::Schema(schema) = select::select(&array, &config, budget).unwrap() else {
        panic!("expected schema")
    };
    assert_eq!(schema, expected);
}

#[test]
fn repeated_fields_allocate_per_path_and_reuse_metadata() {
    let rows = 8192;
    let mut builder = VariantArrayBuilder::new(rows);
    for row in 0..rows {
        let mut obj = builder.new_object();
        for name in ["a", "b", "c", "d", "e", "f", "g", "h"] {
            obj.insert(name, row as i64);
        }
        obj.finish();
    }
    let input = batch(builder);
    let original = VariantArray::try_new(input.column(0).as_ref()).unwrap();
    let config = FileWriteConfig {
        shred_max_fields: 8,
        ..Default::default()
    };
    allocation_probe::start();
    let selection = select::select(&original, &config, 16 << 20);
    let counts = allocation_probe::stop();
    assert!(matches!(selection.unwrap(), select::Selection::Schema(_)));
    assert!(counts.calls < rows as u64, "survey allocations {counts:?}");
    let (packed, _) = super::encode(&input, &config, config.scratch_bytes).unwrap();
    let column = packed.column(0);
    let metadata = part(structure(column).unwrap(), "metadata").unwrap();
    assert!(Arc::ptr_eq(metadata, original.metadata_column()));
    assert_eq!(
        statistics::packed(column, statistics::LIMIT).unwrap(),
        statistics::collect(column.data_type(), input.column(0), statistics::LIMIT).unwrap()
    );
}

#[test]
fn m9_resolved_replacements_preserve_packed_layout() {
    let mut base = VariantArrayBuilder::new(16);
    for row in 0..16i64 {
        let mut object = base.new_object();
        let mut nested = object.new_object("nested");
        nested.insert("x", row);
        nested.finish();
        object.finish();
    }
    let column = check_bytes(&batch(base));
    let mut changed = VariantArrayBuilder::new(6);
    changed.append_null();
    changed.append_value(Variant::Null);
    changed.new_object().finish();
    changed.new_list().finish();
    let mut object = changed.new_object();
    object.new_object("nested").finish();
    object.finish();
    let mut object = changed.new_object();
    let mut nested = object.new_object("nested");
    nested.insert("x", "changed type");
    nested.finish();
    object.finish();
    let input = batch(changed);
    let packed = super::shred_replacements(input.column(0), column.data_type()).unwrap();
    assert_eq!(packed.data_type(), column.data_type());
    assert_eq!(packed.len(), 6);
    let decoded = super::decode(packed, input.schema_ref().field(0)).unwrap();
    let original = VariantArray::try_new(input.column(0).as_ref()).unwrap();
    let result = VariantArray::try_new(decoded.as_ref()).unwrap();
    for row in 0..original.len() {
        assert_eq!(original.is_null(row), result.is_null(row));
        if !original.is_null(row) {
            assert_eq!(original.value(row), result.value(row), "row {row}");
        }
    }
}
