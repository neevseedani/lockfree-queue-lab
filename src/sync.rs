//! Atomic and cell primitives that switch to loom under `--features loom`.

#[cfg(feature = "loom")]
pub use loom::cell::UnsafeCell;
#[cfg(feature = "loom")]
pub use loom::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(feature = "loom"))]
pub use std::cell::UnsafeCell;
#[cfg(not(feature = "loom"))]
pub use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(feature = "loom")]
pub fn with_mut<T, R>(cell: &UnsafeCell<T>, f: impl FnOnce(&mut T) -> R) -> R {
    cell.with_mut(|ptr| {
        // SAFETY: loom tracks the access; callers uphold queue exclusivity.
        f(unsafe { &mut *ptr })
    })
}

#[cfg(not(feature = "loom"))]
pub fn with_mut<T, R>(cell: &UnsafeCell<T>, f: impl FnOnce(&mut T) -> R) -> R {
    // SAFETY: callers uphold exclusive access invariants of the queue.
    f(unsafe { &mut *cell.get() })
}

#[cfg(feature = "loom")]
pub fn with_ref<T, R>(cell: &UnsafeCell<T>, f: impl FnOnce(&T) -> R) -> R {
    cell.with(|ptr| {
        // SAFETY: loom tracks the access; callers uphold queue exclusivity.
        f(unsafe { &*ptr })
    })
}

#[cfg(not(feature = "loom"))]
pub fn with_ref<T, R>(cell: &UnsafeCell<T>, f: impl FnOnce(&T) -> R) -> R {
    // SAFETY: callers uphold exclusive access invariants of the queue.
    f(unsafe { &*cell.get() })
}
