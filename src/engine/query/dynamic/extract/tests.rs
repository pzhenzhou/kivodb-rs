use std::sync::Arc;

use arrow_array::{Array, Decimal128Array, Float64Array, Int8Array, Int16Array, Int64Array};
use arrow_schema::DataType;
use parquet_variant::{
    Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8, VariantPath, VariantPathElement,
};
use parquet_variant_compute::VariantArrayBuilder;

use super::{extract_variant_path, widen_typed_array};

fn field_path(name: &str) -> VariantPath<'_> {
    VariantPath::from_iter([VariantPathElement::field(name)])
}

#[test]
fn widening_matches_variant_get() {
    // 1. Decimal4 (precision 9) and Decimal8 (precision 18) across scales 0..=3 for 0..=99_999
    //    plus negative, SQL NULL, JSON null, and missing path rows.
    for scale in 0u8..=3 {
        let mut v_builder = VariantArrayBuilder::new(100_005);
        let mut dec4_values: Vec<Option<i128>> = Vec::with_capacity(100_005);
        let mut dec8_values: Vec<Option<i128>> = Vec::with_capacity(100_005);

        // Row 0: SQL NULL root
        v_builder.append_null();
        dec4_values.push(None);
        dec8_values.push(None);

        // Row 1: missing paths
        v_builder.new_object().finish();
        dec4_values.push(None);
        dec8_values.push(None);

        // Row 2: explicit JSON null
        {
            let mut obj = v_builder.new_object();
            obj.insert("d4", Variant::Null);
            obj.insert("d8", Variant::Null);
            obj.finish();
        }
        dec4_values.push(None);
        dec8_values.push(None);

        // Row 3: negative decimal
        {
            let mut obj = v_builder.new_object();
            obj.insert("d4", VariantDecimal4::try_new(-12_345, scale).unwrap());
            obj.insert(
                "d8",
                VariantDecimal8::try_new(-98_765_432_109, scale).unwrap(),
            );
            obj.finish();
        }
        dec4_values.push(Some(-12_345));
        dec8_values.push(Some(-98_765_432_109));

        // Rows 4..=100_003: 0..=99_999
        for n in 0i32..=99_999 {
            let mut obj = v_builder.new_object();
            obj.insert("d4", VariantDecimal4::try_new(n, scale).unwrap());
            obj.insert(
                "d8",
                VariantDecimal8::try_new(i64::from(n) * 1_000 + 7, scale).unwrap(),
            );
            obj.finish();
            dec4_values.push(Some(i128::from(n)));
            dec8_values.push(Some(i128::from(n) * 1_000 + 7));
        }

        let variant_arr: arrow_array::ArrayRef = Arc::new(v_builder.build().into_inner());

        let d4_phys: arrow_array::ArrayRef = Arc::new(
            Decimal128Array::from(dec4_values)
                .with_precision_and_scale(9, scale as i8)
                .unwrap(),
        );
        let d4_widened = widen_typed_array(&d4_phys, &DataType::Float64).unwrap();
        let d4_ref =
            extract_variant_path(&variant_arr, field_path("d4"), &DataType::Float64, "d4").unwrap();
        let w4 = d4_widened.as_any().downcast_ref::<Float64Array>().unwrap();
        let r4 = d4_ref.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(w4.len(), r4.len());
        for i in 0..w4.len() {
            assert_eq!(w4.is_null(i), r4.is_null(i), "d4 scale={scale} row={i}");
            if !w4.is_null(i) {
                assert_eq!(
                    w4.value(i).to_bits(),
                    r4.value(i).to_bits(),
                    "d4 bit mismatch scale={scale} row={i}"
                );
            }
        }

        let d8_phys: arrow_array::ArrayRef = Arc::new(
            Decimal128Array::from(dec8_values)
                .with_precision_and_scale(18, scale as i8)
                .unwrap(),
        );
        let d8_widened = widen_typed_array(&d8_phys, &DataType::Float64).unwrap();
        let d8_ref =
            extract_variant_path(&variant_arr, field_path("d8"), &DataType::Float64, "d8").unwrap();
        let w8 = d8_widened.as_any().downcast_ref::<Float64Array>().unwrap();
        let r8 = d8_ref.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(w8.len(), r8.len());
        for i in 0..w8.len() {
            assert_eq!(w8.is_null(i), r8.is_null(i), "d8 scale={scale} row={i}");
            if !w8.is_null(i) {
                assert_eq!(
                    w8.value(i).to_bits(),
                    r8.value(i).to_bits(),
                    "d8 bit mismatch scale={scale} row={i}"
                );
            }
        }
    }

    // 2. Int8 and Int16 boundary values, SQL NULL, JSON null, missing path -> Int64 & Float64.
    let i8_cases = [i8::MIN, -1, 0, 1, i8::MAX];
    let i16_cases = [i16::MIN, -1, 0, 1, i16::MAX];
    let mut v_builder = VariantArrayBuilder::new(8);
    let mut i8_vals = vec![None, None, None];
    let mut i16_vals = vec![None, None, None];
    v_builder.append_null();
    v_builder.new_object().finish();
    {
        let mut obj = v_builder.new_object();
        obj.insert("b", Variant::Null);
        obj.insert("s", Variant::Null);
        obj.finish();
    }
    for (&b, &s) in i8_cases.iter().zip(&i16_cases) {
        let mut obj = v_builder.new_object();
        obj.insert("b", b);
        obj.insert("s", s);
        obj.finish();
        i8_vals.push(Some(b));
        i16_vals.push(Some(s));
    }
    let variant_arr: arrow_array::ArrayRef = Arc::new(v_builder.build().into_inner());
    let i8_phys: arrow_array::ArrayRef = Arc::new(Int8Array::from(i8_vals));
    let i16_phys: arrow_array::ArrayRef = Arc::new(Int16Array::from(i16_vals));

    for (name, phys) in [("b", i8_phys), ("s", i16_phys)] {
        let w_i64 = widen_typed_array(&phys, &DataType::Int64).unwrap();
        let r_i64 =
            extract_variant_path(&variant_arr, field_path(name), &DataType::Int64, name).unwrap();
        assert_eq!(
            w_i64.as_any().downcast_ref::<Int64Array>().unwrap(),
            r_i64.as_any().downcast_ref::<Int64Array>().unwrap(),
            "{name} -> Int64"
        );

        let w_f64 = widen_typed_array(&phys, &DataType::Float64).unwrap();
        let r_f64 =
            extract_variant_path(&variant_arr, field_path(name), &DataType::Float64, name).unwrap();
        let wf = w_f64.as_any().downcast_ref::<Float64Array>().unwrap();
        let rf = r_f64.as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..wf.len() {
            assert_eq!(wf.is_null(i), rf.is_null(i));
            if !wf.is_null(i) {
                assert_eq!(wf.value(i).to_bits(), rf.value(i).to_bits());
            }
        }
    }
}
