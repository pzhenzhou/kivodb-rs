//! Memory retained by arrays that can share backing allocations.
use std::collections::HashSet;

use arrow_array::ArrayRef;

pub(crate) fn retained_bytes<'a>(columns: impl IntoIterator<Item = &'a ArrayRef>) -> usize {
    // IPC decoding can give hundreds of columns slices of one allocation.
    // Arrow's recursive size includes that allocation once per buffer.
    fn duplicates(
        data: &arrow_data::ArrayData,
        seen: &mut HashSet<std::ptr::NonNull<u8>>,
    ) -> usize {
        let buffers = data
            .buffers()
            .iter()
            .chain(data.nulls().map(|n| n.buffer()));
        let repeated = buffers
            .filter(|b| !seen.insert(b.data_ptr()))
            .map(|b| b.capacity())
            .sum::<usize>();
        repeated
            + data
                .child_data()
                .iter()
                .map(|child| duplicates(child, seen))
                .sum::<usize>()
    }
    let mut seen = HashSet::new();
    columns
        .into_iter()
        .map(|array| {
            array
                .get_array_memory_size()
                .saturating_sub(duplicates(&array.to_data(), &mut seen))
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array};

    use super::*;

    #[test]
    fn slices_charge_the_shared_values_buffer_once() {
        let source = Int64Array::from_iter_values(0..2048);
        let left: ArrayRef = Arc::new(source.slice(10, 1));
        let right: ArrayRef = Arc::new(source.slice(20, 1));
        let expected = left.get_array_memory_size() + right.get_array_memory_size()
            - source.to_data().buffers()[0].capacity();
        assert_eq!(retained_bytes([&left, &right]), expected);

        let independent: ArrayRef = Arc::new(Int64Array::from_iter_values(0..2048));
        assert_eq!(
            retained_bytes([&left, &independent]),
            left.get_array_memory_size() + independent.get_array_memory_size()
        );
    }
}
