//! Bounded multi-producer / multi-consumer ring (Vyukov-style).
//!
//! Each slot carries a sequence number. A producer claims a position with CAS
//! on `enqueue_pos`, waits until that slot's sequence matches the claimed
//! position (empty and ready), writes data, then stores `pos + 1` with
//! `Release`. Consumers mirror that on `dequeue_pos` and expect sequence
//! `pos + 1` before reading.
//!
//! Contended CAS on shared positions is why MPMC loses to SPSC at the same
//! concurrency: every producer fights every other producer for the next index.

use std::mem::MaybeUninit;

use crate::pad::PaddedIndex;
use crate::sync::{with_mut, with_ref, AtomicUsize, Ordering, UnsafeCell};

struct Cell<T> {
    sequence: AtomicUsize,
    data: UnsafeCell<MaybeUninit<T>>,
}

/// Bounded MPMC queue.
#[repr(C)]
pub struct MpmcQueue<T> {
    buf: Box<[Cell<T>]>,
    mask: usize,
    enqueue_pos: PaddedIndex,
    dequeue_pos: PaddedIndex,
}

impl<T> MpmcQueue<T> {
    /// Create a queue with `capacity` slots. Capacity must be a power of two and >= 2.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity >= 2, "capacity must be >= 2");
        assert!(
            capacity.is_power_of_two(),
            "capacity must be a power of two"
        );
        let mut buf = Vec::with_capacity(capacity);
        for i in 0..capacity {
            buf.push(Cell {
                sequence: AtomicUsize::new(i),
                data: UnsafeCell::new(MaybeUninit::uninit()),
            });
        }
        Self {
            buf: buf.into_boxed_slice(),
            mask: capacity - 1,
            enqueue_pos: PaddedIndex::new(0),
            dequeue_pos: PaddedIndex::new(0),
        }
    }

    pub fn capacity(&self) -> usize {
        self.mask + 1
    }

    /// Try to push. Returns `Err(value)` if full (or momentarily contended).
    #[inline]
    pub fn try_push(&self, value: T) -> Result<(), T> {
        let mut pos = self.enqueue_pos.value.load(Ordering::Relaxed);
        loop {
            let cell = &self.buf[pos & self.mask];
            let seq = cell.sequence.load(Ordering::Acquire);
            let dif = seq as isize - pos as isize;
            if dif == 0 {
                match self.enqueue_pos.value.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        with_mut(&cell.data, |slot| {
                            *slot = MaybeUninit::new(value);
                        });
                        cell.sequence.store(pos.wrapping_add(1), Ordering::Release);
                        return Ok(());
                    }
                    Err(actual) => pos = actual,
                }
            } else if dif < 0 {
                return Err(value);
            } else {
                pos = self.enqueue_pos.value.load(Ordering::Relaxed);
            }
        }
    }

    /// Try to pop. Returns `None` if empty (or momentarily contended).
    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        let mut pos = self.dequeue_pos.value.load(Ordering::Relaxed);
        loop {
            let cell = &self.buf[pos & self.mask];
            let seq = cell.sequence.load(Ordering::Acquire);
            let dif = seq as isize - pos as isize - 1;
            if dif == 0 {
                match self.dequeue_pos.value.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let value = with_ref(&cell.data, |slot| {
                            // SAFETY: producer published with sequence == pos + 1.
                            unsafe { slot.assume_init_read() }
                        });
                        cell.sequence.store(
                            pos.wrapping_add(self.mask).wrapping_add(1),
                            Ordering::Release,
                        );
                        return Some(value);
                    }
                    Err(actual) => pos = actual,
                }
            } else if dif < 0 {
                return None;
            } else {
                pos = self.dequeue_pos.value.load(Ordering::Relaxed);
            }
        }
    }
}

// SAFETY: cell protocol serializes access to each slot.
unsafe impl<T: Send> Send for MpmcQueue<T> {}
unsafe impl<T: Send> Sync for MpmcQueue<T> {}

impl<T> Drop for MpmcQueue<T> {
    fn drop(&mut self) {
        while self.try_pop().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_pop_fifo() {
        let q = MpmcQueue::new(4);
        q.try_push(1).unwrap();
        q.try_push(2).unwrap();
        assert_eq!(q.try_pop(), Some(1));
        assert_eq!(q.try_pop(), Some(2));
        assert_eq!(q.try_pop(), None);
    }

    #[test]
    fn fills_and_rejects() {
        let q = MpmcQueue::new(2);
        assert!(q.try_push(10).is_ok());
        assert!(q.try_push(20).is_ok());
        assert_eq!(q.try_push(30), Err(30));
        assert_eq!(q.try_pop(), Some(10));
        assert!(q.try_push(30).is_ok());
    }
}
