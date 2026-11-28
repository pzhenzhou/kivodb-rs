//! Range reads and fault controls of the database's in-memory object fixture.
use std::ops::Range;

use super::publication_tests::Memory;
use crate::object_store::{MetadataObjects, ObjectBytes, ObjectError, ObjectKey, WriteCondition};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RangeRead {
    pub key: ObjectKey,
    pub range: Range<u64>,
}

#[derive(Default)]
pub(crate) struct RangeReads {
    pub requests: Vec<RangeRead>,
    pub flip_next: usize,
}

#[tokio::test]
async fn b1_1_memory_ranges_are_bounded_pinned_and_counted() {
    let memory = Memory::default();
    let model: Vec<u8> = (0..64).collect();
    let pin = memory
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/test/data-0").unwrap(),
            ObjectBytes::new(model.clone(), model.len()).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    for range in [0..1, 7..23, 63..64, 0..64] {
        let bytes = memory
            .read_range(&pin, range.start, range.end, model.len())
            .await
            .unwrap();
        assert_eq!(
            bytes.as_ref(),
            &model[range.start as usize..range.end as usize]
        );
        assert_eq!(
            memory.ranges.lock().unwrap().requests.last().unwrap(),
            &RangeRead {
                key: pin.key.clone(),
                range,
            }
        );
    }
    let count = memory.ranges.lock().unwrap().requests.len();
    for (start, end) in [(0, 0), (8, 7), (63, 65), (u64::MAX, u64::MAX)] {
        assert!(matches!(
            memory.read_range(&pin, start, end, 64).await,
            Err(ObjectError::InvalidInput(_))
        ));
    }
    assert!(matches!(
        memory.read_range(&pin, 0, 64, 63).await,
        Err(ObjectError::ResourceExhausted)
    ));
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), count);
    memory.ranges.lock().unwrap().flip_next = 2;
    for corrupt in [true, true, false] {
        let actual = memory.read_range(&pin, 7, 23, 16).await.unwrap();
        let mut expected = model[7..23].to_vec();
        if corrupt {
            expected[0] ^= 1;
        }
        assert_eq!(actual.as_ref(), expected);
    }
    let mut wrong_length = pin.clone();
    wrong_length.length += 1;
    assert!(matches!(
        memory.read_range(&wrong_length, 0, 1, 1).await,
        Err(ObjectError::Corruption(_))
    ));
    memory
        .put(
            pin.key.clone(),
            ObjectBytes::new(vec![9; 64], 64).unwrap(),
            WriteCondition::IfVersion(pin.version.clone()),
        )
        .await
        .unwrap();
    assert!(matches!(
        memory.read_range(&pin, 0, 1, 1).await,
        Err(ObjectError::PreconditionFailed)
    ));
    memory.objects.lock().unwrap().remove(&pin.key);
    assert!(matches!(
        memory.read_range(&pin, 0, 1, 1).await,
        Err(ObjectError::NotFound)
    ));
}
