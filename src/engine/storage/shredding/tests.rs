use std::sync::Arc;

use arrow_array::{Array, BinaryArray, BooleanArray, StructArray};

use super::{field, part, structure, unpack};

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
    let stats_bytes = statistics::collect(layout, &column, 16 * 1024).unwrap();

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
