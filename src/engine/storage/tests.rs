use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, StructBuilder};
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray, TimestampNanosecondArray, UInt16Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet_variant::{
    Variant, VariantBuilder, VariantDecimal4, VariantDecimal8, VariantDecimal16,
};
use tokio::runtime::Builder;
use vortex::io::runtime::tokio::TokioRuntime;

use super::{StorageError, VortexCodec};
use crate::common::config::StorageLimits;

#[test]
fn checkpoint_codec_preserves_physical_schema_and_dynamic_nulls() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let input = physical_batch();
        for batch in [
            input.clone(),
            input.slice(1, 4),
            input.slice(0, 0),
            over_block_batch(),
        ] {
            let bytes = codec.encode(batch.clone()).await.unwrap();
            let restored = codec
                .restore(bytes, batch.schema(), batch.num_rows())
                .await
                .unwrap();
            assert_values(&batch, &restored);
        }
    });
}

#[test]
fn checkpoint_codec_rejects_bad_descriptors_types_and_limits() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let batch = physical_batch();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        assert!(matches!(
            codec.restore(bytes.clone(), batch.schema(), 7).await,
            Err(StorageError::Corruption(_))
        ));
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        fields[0] = Arc::new(fields[0].as_ref().clone().with_metadata(HashMap::new()));
        assert!(matches!(
            codec.restore(bytes, Arc::new(Schema::new(fields)), 8).await,
            Err(StorageError::Corruption(_))
        ));
        assert!(matches!(
            codec.restore(vec![1, 2, 3], batch.schema(), 8).await,
            Err(StorageError::Corruption(_))
        ));
        let unsupported =
            RecordBatch::try_from_iter([("u16", Arc::new(UInt16Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        assert!(matches!(
            codec.encode(unsupported).await,
            Err(StorageError::Unsupported(_))
        ));
        let bounded = VortexCodec::new(
            StorageLimits {
                max_variant_nodes: 1,
                ..StorageLimits::default()
            },
            TokioRuntime::current(),
        )
        .unwrap();
        assert!(matches!(
            bounded.encode(batch.clone()).await,
            Err(StorageError::ResourceExhausted {
                resource: "Variant nodes",
                ..
            })
        ));
        let limits = StorageLimits {
            max_file_bytes: 128,
            max_schema_bytes: 128,
            ..StorageLimits::default()
        };
        let small = VortexCodec::new(limits, TokioRuntime::current()).unwrap();
        assert!(matches!(
            small.encode(batch).await,
            Err(StorageError::ResourceExhausted { .. })
        ));
    });
}

#[test]
fn checkpoint_decimal_precision_is_not_rounded() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let array = Decimal128Array::from(vec![Some(12345), None])
            .with_precision_and_scale(12, 3)
            .unwrap();
        let batch = RecordBatch::try_from_iter([("amount", Arc::new(array) as ArrayRef)]).unwrap();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_eq!(restored, batch);
    });
}

#[test]
fn analytics_physical_columns_preserve_stamps_row_order_and_variant() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let input = physical_batch();
        // Exercise the target top-level names and system columns. Final file
        // ordinals are implicit positions, never an extra business column.
        let mut fields = vec![
            Field::new("__kivo_revision", DataType::UInt64, false),
            Field::new("__kivo_mutation_ordinal", DataType::UInt64, false),
        ];
        fields.extend(
            input
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(i, field)| field.as_ref().clone().with_name(format!("f_{}", i + 1))),
        );
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(UInt64Array::from(vec![u64::MAX; input.num_rows()])),
            Arc::new(UInt64Array::from(vec![7, 1, 5, 0, 6, 2, 4, 3])),
        ];
        arrays.extend(input.columns().iter().cloned());
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let bytes = codec.encode(batch.clone()).await.unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_values(&batch, &restored);
        assert_eq!(
            restored
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[7, 1, 5, 0, 6, 2, 4, 3]
        );
    });
}

mod checksum;
mod data_write;
mod dynamic;

mod fixtures;
use fixtures::{assert_values, over_block_batch, physical_batch, variant_at};
