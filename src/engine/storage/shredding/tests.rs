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
