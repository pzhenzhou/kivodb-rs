//! Every matched DataFusion row must survive native zone falsification.
use vortex::mask::Mask;

use super::*;
use crate::query::source::filter::ScanFilter;

#[tokio::test]
async fn m9_zoned_scalar_matrix() {
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let mut cases = scalar_cases();
    for (kind, values) in &mut cases {
        if *kind == "Utf8" {
            values.push(ScalarValue::Utf8(Some("a".repeat(256))))
        }
        if *kind == "Binary" {
            values.push(ScalarValue::Binary(Some(vec![255; 256])))
        }
    }
    cases.push((
        "Utf8View",
        vec![
            ScalarValue::Utf8View(None),
            ScalarValue::Utf8View(Some("".into())),
            ScalarValue::Utf8View(Some("a".repeat(256))),
        ],
    ));
    for (name, samples) in cases {
        let values = ScalarValue::iter_to_array(
            samples
                .iter()
                .flat_map(|v| std::iter::repeat_n(v.clone(), 8192)),
        )
        .unwrap();
        let n = values.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("v", values.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from_iter_values(0..n as u64)), values],
        )
        .unwrap();
        let array = session
            .arrow()
            .from_arrow_record_batch(batch.clone(), &schema)
            .unwrap();
        let mut bytes = Vec::new();
        session
            .write_options()
            .write(&mut bytes, array.to_array_stream())
            .await
            .unwrap();
        let file = session.open_options().open_buffer(bytes).unwrap();
        let layout = file.footer().layout().slot(2).unwrap().unwrap();
        let reader = layout
            .new_reader(
                "v".into(),
                file.segment_source(),
                &session,
                &Default::default(),
            )
            .unwrap();
        let mut skipped = 0;
        for (label, predicate) in predicates(&samples, &schema) {
            let filter = ScanFilter::new(Some(&predicate), &schema, 2, None);
            let expressions = filter.zone_filters(&session);
            if name == "Float64" {
                assert!(expressions.is_empty());
                continue;
            }
            let expected = predicate.evaluate(&batch).unwrap().into_array(n).unwrap();
            let expected = expected.as_any().downcast_ref::<BooleanArray>().unwrap();
            for (index, expression) in expressions {
                assert_eq!(*index, 1);
                let bound = expression.clone().bind(layout.dtype()).unwrap();
                let mask = reader
                    .pruning_evaluation(&(0..n as u64), &bound, Mask::new_true(n))
                    .unwrap()
                    .await
                    .unwrap();
                for i in (0..n).step_by(8192) {
                    let range = i as u64..(i + 8192) as u64;
                    let local = reader
                        .pruning_evaluation(&range, &bound, Mask::new_true(8192))
                        .unwrap()
                        .await
                        .unwrap();
                    assert_eq!(
                        mask.slice(i..i + 8192).all_false(),
                        local.all_false(),
                        "{name} {label} at {i}"
                    );
                    if local.all_false() {
                        skipped += 1;
                        assert!(
                            expected.is_null(i) || !expected.value(i),
                            "{name} {label} at {i}"
                        );
                    }
                }
            }
        }
        if name != "Float64" {
            assert!(skipped > 0, "no proofs for {name}");
        }
    }
}
