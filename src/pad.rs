//! Cache-line padding helpers for false-sharing experiments.

use crate::sync::AtomicUsize;

/// Approximate cache line size used for padding experiments.
pub const CACHE_LINE: usize = 64;

/// Atomic index with no intentional padding (prone to false sharing when adjacent).
#[repr(C)]
pub struct UnpaddedIndex {
    pub value: AtomicUsize,
}

impl UnpaddedIndex {
    pub fn new(v: usize) -> Self {
        Self {
            value: AtomicUsize::new(v),
        }
    }
}

/// Atomic index isolated on its own cache line.
#[repr(C, align(64))]
pub struct PaddedIndex {
    pub value: AtomicUsize,
}

impl PaddedIndex {
    pub fn new(v: usize) -> Self {
        Self {
            value: AtomicUsize::new(v),
        }
    }
}

/// Trait so SPSC can be generic over padded vs unpadded index storage.
pub trait IndexCell: Send + Sync {
    fn new(v: usize) -> Self;
    fn load(&self, order: crate::sync::Ordering) -> usize;
    fn store(&self, v: usize, order: crate::sync::Ordering);
}

impl IndexCell for UnpaddedIndex {
    #[inline]
    fn new(v: usize) -> Self {
        UnpaddedIndex::new(v)
    }

    #[inline]
    fn load(&self, order: crate::sync::Ordering) -> usize {
        self.value.load(order)
    }

    #[inline]
    fn store(&self, v: usize, order: crate::sync::Ordering) {
        self.value.store(v, order);
    }
}

impl IndexCell for PaddedIndex {
    #[inline]
    fn new(v: usize) -> Self {
        PaddedIndex::new(v)
    }

    #[inline]
    fn load(&self, order: crate::sync::Ordering) -> usize {
        self.value.load(order)
    }

    #[inline]
    fn store(&self, v: usize, order: crate::sync::Ordering) {
        self.value.store(v, order);
    }
}
