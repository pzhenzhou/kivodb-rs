//! Recover explicit nulls and original types after Arrow's permissive SQL casts.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, BooleanArray, StructArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::DataType;
use parquet_variant::Variant;
use parquet_variant_compute::{VariantArray, VariantValueArrayBuilder};

use super::{Error, binary, field, invalid, node, part, select, structure};

struct Child<'a> {
    name: &'a str,
    ordinal: usize,
    target: Target<'a>,
}

enum Target<'a> {
    Object {
        typed: &'a StructArray,
        residual: &'a ArrayRef,
        children: Vec<Child<'a>>,
    },
    Leaf {
        typed: &'a ArrayRef,
        residual: Option<Box<Residual>>,
    },
}

// Most paths are complete. Only allocate a builder for the first exception.
struct Residual {
    builder: VariantValueArrayBuilder,
    next: usize,
}

impl Residual {
    fn pad(&mut self, end: usize) {
        for _ in self.next..end {
            self.builder.append_null();
        }
        self.next = end;
    }
}

impl<'a> Target<'a> {
    fn bind(array: &'a StructArray) -> Result<Self, Error> {
        let typed = part(array, "typed_value")?;
        let Some(object) = typed.as_any().downcast_ref::<StructArray>() else {
            return Ok(Self::Leaf {
                typed,
                residual: None,
            });
        };
        let mut children = Vec::with_capacity(object.num_columns());
        for (ordinal, child) in object.fields().iter().enumerate() {
            children.push(Child {
                name: child.name(),
                ordinal,
                target: Self::bind(structure(object.column(ordinal))?)?,
            });
        }
        children.sort_unstable_by_key(|child| child.name);
        Ok(Self::Object {
            typed: object,
            residual: part(array, "value")?,
            children,
        })
    }

    fn visit(&mut self, row: usize, value: Variant<'_, '_>) {
        match self {
            Self::Object { children, .. } => {
                let Variant::Object(object) = value else {
                    return;
                };
                // Object fields are ordered by UTF-8 name independently of dictionary order.
                let mut targets = children.iter_mut().peekable();
                for (name, value) in object.iter() {
                    while targets.peek().is_some_and(|child| child.name < name) {
                        targets.next();
                    }
                    if let Some(child) = targets.next_if(|child| child.name == name) {
                        child.target.visit(row, value);
                    }
                    if targets.len() == 0 {
                        break;
                    }
                }
            }
            Self::Leaf { typed, residual } => {
                if typed.is_valid(row)
                    && select::scalar(&value).is_some_and(|kind| kind.matches(typed.data_type()))
                {
                    return;
                }
                let other = residual.get_or_insert_with(|| {
                    Box::new(Residual {
                        builder: VariantValueArrayBuilder::new(typed.len()),
                        next: 0,
                    })
                });
                other.pad(row);
                other.builder.append_value(value);
                other.next += 1;
            }
        }
    }

    fn finish(self, metadata: Option<ArrayRef>) -> Result<ArrayRef, Error> {
        let mut columns = Vec::new();
        if let Some(bytes) = metadata {
            columns.push(field("metadata", bytes, false));
        }
        let len = match self {
            Self::Object {
                typed,
                residual,
                mut children,
            } => {
                children.sort_unstable_by_key(|child| child.ordinal);
                let mut fields = Vec::with_capacity(children.len());
                for child in children {
                    fields.push(field(child.name, child.target.finish(None)?, false));
                }
                let present =
                    BooleanArray::from_iter((0..typed.len()).map(|i| Some(typed.is_valid(i))));
                columns.push(field("value", binary(residual)?, true));
                columns.push(field("object_present", Arc::new(present), false));
                columns.push(field(
                    "typed_value",
                    node(fields, None, typed.len())?,
                    false,
                ));
                typed.len()
            }
            Self::Leaf { typed, residual } => {
                let mut typed = typed.clone();
                let bytes: ArrayRef = if let Some(mut other) = residual {
                    other.pad(typed.len());
                    let array = other.builder.build().map_err(invalid)?;
                    // A valid residual replaces even a successful SQL cast.
                    let validity = array.nulls().map_or_else(
                        || BooleanBuffer::new_set(array.len()),
                        |nulls| nulls.inner().clone(),
                    );
                    let mask = BooleanArray::new(validity, None);
                    typed = arrow_select::nullif::nullif(typed.as_ref(), &mask).map_err(invalid)?;
                    binary(&(Arc::new(array) as ArrayRef))?
                } else {
                    Arc::new(BinaryArray::new_null(typed.len()))
                };
                if let DataType::Decimal32(p, s) | DataType::Decimal64(p, s) = typed.data_type() {
                    typed =
                        arrow_cast::cast(&typed, &DataType::Decimal128(*p, *s)).map_err(invalid)?;
                }
                let len = typed.len();
                columns.push(field("value", bytes, true));
                columns.push(field("typed_value", typed, true));
                len
            }
        };
        node(columns, None, len)
    }
}

pub(super) fn pack(array: &StructArray, source: &VariantArray) -> Result<ArrayRef, Error> {
    let mut root = Target::bind(array)?;
    for row in 0..source.len() {
        if !source.is_null(row) {
            root.visit(row, source.try_value(row).map_err(invalid)?);
        }
    }
    let mut bytes = binary(source.metadata_column())?;
    if source.inner().null_count() != 0 {
        let metadata = bytes
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| invalid("Variant metadata"))?;
        bytes = Arc::new(BinaryArray::from_iter_values((0..source.len()).map(|i| {
            if source.is_null(i) {
                &[]
            } else {
                metadata.value(i)
            }
        })));
    }
    root.finish(Some(bytes))
}
