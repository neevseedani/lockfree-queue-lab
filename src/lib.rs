//! Lock-free bounded ring buffers: SPSC, MPMC, and a mutex baseline.
//!
//! # Memory ordering
//!
//! Hot paths use `Acquire` / `Release` pairs so a write to a slot happens-before
//! the consumer sees the updated index. `SeqCst` is not required for these
//! algorithms and would only add fence cost. `Relaxed` is used for the index a
//! thread exclusively owns (SPSC head for the consumer, SPSC tail for the
//! producer) and for CAS progress loads in MPMC.
//!
//! # Padding
//!
//! Producer and consumer indices that live on the same cache line thrash under
//! load (false sharing). `SpscPadded` isolates them; `SpscUnpadded` keeps them
//! adjacent so benchmarks can show the cost.

pub mod mpmc;
pub mod mutex_queue;
pub mod pad;
pub mod spsc;
pub mod sync;

pub use mpmc::MpmcQueue;
pub use mutex_queue::MutexQueue;
pub use pad::{PaddedIndex, UnpaddedIndex, CACHE_LINE};
pub use spsc::{SpscPadded, SpscQueue, SpscUnpadded};
