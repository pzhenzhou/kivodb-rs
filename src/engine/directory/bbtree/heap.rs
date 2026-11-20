//! Variable-key leaf payload layout adapted from bbtree-mmap heap_pages.rs at
//! revision 1c72bd27994ed0a38694b029618e80115e22644f (MIT OR Apache-2.0).
//! Kivo only stores variable keys here; values are fixed initialized byte arrays.
use bbtree::InlineKeyStrategy;
use bbtree::file::{LeafBytes, WriterLeaf};

use super::variable::VarBytes;

pub(super) struct HeapPages;
impl HeapPages {
    fn layout<S: InlineKeyStrategy<<VarBytes as bbtree::file::Storable>::InWriter>>(
        leaf: &WriterLeaf<'_, VarBytes, [u8; 32], S>,
        mut place: impl FnMut(usize, usize, &[u8]),
    ) -> usize {
        let page = leaf.heap_page_size();
        let mut top = 0;
        for entry in leaf.entries() {
            let key = entry.key().expect("variable key slot").bytes();
            if key.len() > page - top % page {
                top = top.next_multiple_of(page);
            }
            place(entry.key_slot().expect("variable key slot"), top, key);
            top += key.len();
        }
        top.next_multiple_of(page)
    }
}
// SAFETY: every variable slot is replaced by a span into the initialized heap
// bytes following its leaf. The shard builder bounds keys and total leaf payload
// below u32::MAX. The fixed 32-byte values contain no pointers or padding.
unsafe impl LeafBytes<VarBytes, [u8; 32]> for HeapPages {
    fn len<S: InlineKeyStrategy<<VarBytes as bbtree::file::Storable>::InWriter>>(
        leaf: &WriterLeaf<'_, VarBytes, [u8; 32], S>,
    ) -> usize {
        Self::layout(leaf, |_, _, _| {})
    }

    fn write<S: InlineKeyStrategy<<VarBytes as bbtree::file::Storable>::InWriter>>(
        leaf: &WriterLeaf<'_, VarBytes, [u8; 32], S>,
        page: &mut [u8],
        bytes: &mut [u8],
    ) {
        Self::layout(leaf, |slot, offset, key| {
            let relative =
                u32::try_from(page.len() + offset - slot).expect("bounded leaf heap offset");
            let length = u32::try_from(key.len()).expect("bounded PK bytes");
            page[slot..slot + 8].copy_from_slice(&VarBytes::encode(length, relative));
            bytes[offset..offset + key.len()].copy_from_slice(key);
        });
    }
}
