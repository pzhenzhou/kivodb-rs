//! Keep the native byte min/max accumulator and sliding-window implementation.
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field, SortOptions};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{Result, ScalarValue, internal_err};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

use super::aggregate_keys;

#[derive(Debug, PartialEq, Eq, Hash)]
struct StructExtremum {
    native: Arc<AggregateUDF>,
    signature: Signature,
    ty: DataType,
}

pub(super) fn function(native: Arc<AggregateUDF>, ty: DataType) -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::from(StructExtremum {
        native,
        signature: Signature::exact(vec![ty.clone()], Volatility::Immutable),
        ty,
    }))
}

impl StructExtremum {
    fn accumulator_for(
        &self,
        mut args: AccumulatorArgs,
        sliding: bool,
    ) -> Result<Box<dyn Accumulator>> {
        args.return_field = Arc::new(Field::new("key", DataType::Binary, true));
        let inner = if sliding {
            self.native.create_sliding_accumulator(args)?
        } else {
            self.native.accumulator(args)?
        };
        let converter = RowConverter::new(vec![SortField::new_with_options(
            self.ty.clone(),
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        )])?;
        Ok(Box::new(Extremum {
            inner,
            converter,
            ty: self.ty.clone(),
        }))
    }
}

impl AggregateUDFImpl for StructExtremum {
    fn name(&self) -> &str {
        self.native.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.ty.clone())
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.accumulator_for(args, false)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.accumulator_for(args, true)
    }
}

#[derive(Debug)]
struct Extremum {
    inner: Box<dyn Accumulator>,
    converter: RowConverter,
    ty: DataType,
}

impl Accumulator for Extremum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner
            .update_batch(&[aggregate_keys(&self.converter, values)?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.inner.evaluate()? {
            ScalarValue::Binary(Some(bytes)) => {
                let parser = self.converter.parser();
                let columns = self.converter.convert_rows([parser.parse(&bytes)])?;
                ScalarValue::try_from_array(&columns[0], 0)
            }
            ScalarValue::Binary(None) => ScalarValue::try_new_null(&self.ty),
            _ => internal_err!("binary extremum returned a different type"),
        }
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner
            .retract_batch(&[aggregate_keys(&self.converter, values)?])
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.inner.size() + self.converter.size()
    }
}
