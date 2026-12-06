//! Bounded single-producer / single-consumer ring (Lamport / FastForward-style).
//!
//! The producer owns `tail` (next write index). The consumer owns `head` (next
//! read index). Slots are published with `Release` stores on the index the
//! other side observes with `Acquire`. That pairing is enough for SPSC: there
//! is no CAS contention and no need for `SeqCst` on the hot path.
//!
//! Capacity must be a power of two so masking replaces modulo.

use std::mem::MaybeUninit;

use crate::pad::{IndexCell, PaddedIndex, UnpaddedIndex};
use crate::sync::{with_mut, with_ref, Ordering, UnsafeCell};

/// Bounded SPSC queue parameterized by index padding.
///
/// `repr(C)` keeps `head` and `tail` adjacent for the unpadded experiment.
#[repr(C)]
pub struct SpscQueue<T, I: IndexCell = PaddedIndex> {
    buf: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
    /// Next slot the consumer will read.
    head: I,
    /// Next slot the producer will write.
    tail: I,
}

/// Padded SPSC: head and tail live on separate cache lines.
pub type SpscPadded<T> = SpscQueue<T, PaddedIndex>;

/// Unpadded SPSC: head and tail sit adjacent (false sharing under load).
pub type SpscUnpadded<T> = SpscQueue<T, UnpaddedIndex>;

impl<T, I: IndexCell> SpscQueue<T, I> {
    /// Create a queue with `capacity` slots. Capacity must be a power of two and >= 2.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity >= 2, "capacity must be >= 2");
        assert!(
            capacity.is_power_of_two(),
            "capacity must be a power of two"
        );
        let mut buf = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            buf.push(UnsafeCell::new(MaybeUninit::uninit()));
        }
        Self {
            buf: buf.into_boxed_slice(),
            mask: capacity - 1,
            head: I::new(0),
            tail: I::new(0),
        }
    }

    pub fn capacity(&self) -> usize {
        self.mask + 1
    }

    /// Try to push. Returns `Err(value)` if full.
    #[inline]
    pub fn try_push(&self, value: T) -> Result<(), T> {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        if tail.wrapping_sub(head) > self.mask {
            return Err(value);
        }
        let idx = tail & self.mask;
        with_mut(&self.buf[idx], |slot| {
            *slot = MaybeUninit::new(value);
        });
        // Release: publish the write before advancing tail for the consumer.
        self.tail.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Try to pop. Returns `None` if empty.
    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        let idx = head & self.mask;
        let value = with_ref(&self.buf[idx], |slot| {
            // SAFETY: slot was written by try_push and not yet consumed.
            unsafe { slot.assume_init_read() }
        });
        // Release: publish consumption before advancing head for the producer.
        self.head.store(head.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    pub fn len(&self) -> usize {
        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);
        tail.wrapping_sub(head)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_full(&self) -> bool {
        self.len() > self.mask
    }
}

// SAFETY: SPSC invariants - one producer thread and one consumer thread.
unsafe impl<T: Send, I: IndexCell> Send for SpscQueue<T, I> {}
unsafe impl<T: Send, I: IndexCell> Sync for SpscQueue<T, I> {}

impl<T, I: IndexCell> Drop for SpscQueue<T, I> {
    fn drop(&mut self) {
        while self.try_pop().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_pop_fifo() {
        let q = SpscPadded::new(4);
        q.try_push(1).unwrap();
        q.try_push(2).unwrap();
        assert_eq!(q.try_pop(), Some(1));
        assert_eq!(q.try_pop(), Some(2));
        assert_eq!(q.try_pop(), None);
    }

    #[test]
    fn fills_and_rejects() {
        let q = SpscPadded::new(2);
        assert!(q.try_push(10).is_ok());
        assert!(q.try_push(20).is_ok());
        assert_eq!(q.try_push(30), Err(30));
        assert_eq!(q.try_pop(), Some(10));
        assert!(q.try_push(30).is_ok());
    }
}
