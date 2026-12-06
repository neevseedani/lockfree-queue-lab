//! Property tests: FIFO order under single-threaded and concurrent use.

use lockfree_queue_lab::{MpmcQueue, MutexQueue, SpscPadded};
use proptest::collection::vec;
use proptest::prelude::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn spsc_preserves_order(values in vec(any::<u32>(), 0..200)) {
        let q = SpscPadded::new(256);
        for &v in &values {
            while q.try_push(v).is_err() {
                let _ = q.try_pop();
            }
        }
        let mut out = Vec::with_capacity(values.len());
        while out.len() < values.len() {
            if let Some(v) = q.try_pop() {
                out.push(v);
            }
        }
        prop_assert_eq!(out, values);
    }

    #[test]
    fn mpmc_preserves_order(values in vec(any::<u32>(), 0..200)) {
        let q = MpmcQueue::new(256);
        for &v in &values {
            while q.try_push(v).is_err() {
                let _ = q.try_pop();
            }
        }
        let mut out = Vec::with_capacity(values.len());
        while out.len() < values.len() {
            if let Some(v) = q.try_pop() {
                out.push(v);
            }
        }
        prop_assert_eq!(out, values);
    }

    #[test]
    fn mutex_preserves_order(values in vec(any::<u32>(), 0..200)) {
        let q = MutexQueue::new(256);
        for &v in &values {
            while q.try_push(v).is_err() {
                let _ = q.try_pop();
            }
        }
        let mut out = Vec::with_capacity(values.len());
        while out.len() < values.len() {
            if let Some(v) = q.try_pop() {
                out.push(v);
            }
        }
        prop_assert_eq!(out, values);
    }
}

#[test]
fn spsc_concurrent_fifo() {
    let q = Arc::new(SpscPadded::new(1024));
    let n = 50_000u64;
    let qp = Arc::clone(&q);
    let producer = thread::spawn(move || {
        for i in 0..n {
            while qp.try_push(i).is_err() {
                std::hint::spin_loop();
            }
        }
    });
    let qc = Arc::clone(&q);
    let consumer = thread::spawn(move || {
        let mut expect = 0u64;
        while expect < n {
            if let Some(v) = qc.try_pop() {
                assert_eq!(v, expect);
                expect += 1;
            } else {
                std::hint::spin_loop();
            }
        }
    });
    producer.join().unwrap();
    consumer.join().unwrap();
}

#[test]
fn mpmc_concurrent_no_loss() {
    let producers = 4usize;
    let consumers = 4usize;
    let per_prod = 10_000u64;
    let total = producers as u64 * per_prod;
    let q = Arc::new(MpmcQueue::new(1024));
    let sum_in = Arc::new(AtomicU64::new(0));
    let sum_out = Arc::new(AtomicU64::new(0));
    let popped = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::new();
    for p in 0..producers {
        let q = Arc::clone(&q);
        let sum_in = Arc::clone(&sum_in);
        handles.push(thread::spawn(move || {
            let base = p as u64 * per_prod;
            for i in 0..per_prod {
                let v = base + i;
                while q.try_push(v).is_err() {
                    std::hint::spin_loop();
                }
                sum_in.fetch_add(v, Ordering::Relaxed);
            }
        }));
    }
    for _ in 0..consumers {
        let q = Arc::clone(&q);
        let sum_out = Arc::clone(&sum_out);
        let popped = Arc::clone(&popped);
        handles.push(thread::spawn(move || loop {
            if let Some(v) = q.try_pop() {
                sum_out.fetch_add(v, Ordering::Relaxed);
                if popped.fetch_add(1, Ordering::Relaxed) + 1 >= total {
                    break;
                }
            } else if popped.load(Ordering::Relaxed) >= total {
                break;
            } else {
                std::hint::spin_loop();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(popped.load(Ordering::Relaxed), total);
    assert_eq!(
        sum_in.load(Ordering::Relaxed),
        sum_out.load(Ordering::Relaxed)
    );
}
