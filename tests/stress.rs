//! Multi-thread stress: many ops, bounded queues, no lost or duplicated items.

use lockfree_queue_lab::{MpmcQueue, MutexQueue, SpscPadded, SpscUnpadded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn stress_spsc_padded(ops: u64) {
    let q = Arc::new(SpscPadded::new(512));
    let sum_in = Arc::new(AtomicU64::new(0));
    let sum_out = Arc::new(AtomicU64::new(0));
    let count_out = Arc::new(AtomicU64::new(0));

    let qp = Arc::clone(&q);
    let sum_in_p = Arc::clone(&sum_in);
    let prod = thread::spawn(move || {
        for i in 0..ops {
            while qp.try_push(i).is_err() {
                std::hint::spin_loop();
            }
            sum_in_p.fetch_add(i, Ordering::Relaxed);
        }
    });

    let qc = Arc::clone(&q);
    let sum_out_c = Arc::clone(&sum_out);
    let count_out_c = Arc::clone(&count_out);
    let cons = thread::spawn(move || {
        while count_out_c.load(Ordering::Relaxed) < ops {
            if let Some(v) = qc.try_pop() {
                sum_out_c.fetch_add(v, Ordering::Relaxed);
                count_out_c.fetch_add(1, Ordering::Relaxed);
            } else {
                std::hint::spin_loop();
            }
        }
    });

    prod.join().unwrap();
    cons.join().unwrap();
    assert_eq!(
        sum_in.load(Ordering::Relaxed),
        sum_out.load(Ordering::Relaxed)
    );
    assert_eq!(count_out.load(Ordering::Relaxed), ops);
}

fn stress_spsc_unpadded(ops: u64) {
    let q = Arc::new(SpscUnpadded::new(512));
    let done = Arc::new(AtomicU64::new(0));
    let qp = Arc::clone(&q);
    let prod = thread::spawn(move || {
        for i in 0..ops {
            while qp.try_push(i).is_err() {
                std::hint::spin_loop();
            }
        }
    });
    let qc = Arc::clone(&q);
    let done_c = Arc::clone(&done);
    let cons = thread::spawn(move || {
        let mut expect = 0u64;
        while expect < ops {
            if let Some(v) = qc.try_pop() {
                assert_eq!(v, expect);
                expect += 1;
            } else {
                std::hint::spin_loop();
            }
        }
        done_c.store(1, Ordering::Release);
    });
    prod.join().unwrap();
    cons.join().unwrap();
    assert_eq!(done.load(Ordering::Acquire), 1);
}

fn stress_mpmc(producers: usize, consumers: usize, per_prod: u64) {
    let total = producers as u64 * per_prod;
    let q = Arc::new(MpmcQueue::new(1024));
    let pushed = Arc::new(AtomicU64::new(0));
    let popped = Arc::new(AtomicU64::new(0));
    let sum_in = Arc::new(AtomicU64::new(0));
    let sum_out = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::new();
    for p in 0..producers {
        let q = Arc::clone(&q);
        let pushed = Arc::clone(&pushed);
        let sum_in = Arc::clone(&sum_in);
        handles.push(thread::spawn(move || {
            let base = (p as u64) * per_prod;
            for i in 0..per_prod {
                let v = base + i;
                while q.try_push(v).is_err() {
                    std::hint::spin_loop();
                }
                sum_in.fetch_add(v, Ordering::Relaxed);
                pushed.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for _ in 0..consumers {
        let q = Arc::clone(&q);
        let popped = Arc::clone(&popped);
        let sum_out = Arc::clone(&sum_out);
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
    assert_eq!(pushed.load(Ordering::Relaxed), total);
    assert_eq!(popped.load(Ordering::Relaxed), total);
    assert_eq!(
        sum_in.load(Ordering::Relaxed),
        sum_out.load(Ordering::Relaxed)
    );
}

fn stress_mutex(producers: usize, consumers: usize, per_prod: u64) {
    let total = producers as u64 * per_prod;
    let q = Arc::new(MutexQueue::new(1024));
    let popped = Arc::new(AtomicU64::new(0));
    let sum_in = Arc::new(AtomicU64::new(0));
    let sum_out = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for p in 0..producers {
        let q = Arc::clone(&q);
        let sum_in = Arc::clone(&sum_in);
        handles.push(thread::spawn(move || {
            let base = (p as u64) * per_prod;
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
        let popped = Arc::clone(&popped);
        let sum_out = Arc::clone(&sum_out);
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

#[test]
fn stress_spsc_padded_1m() {
    stress_spsc_padded(1_000_000);
}

#[test]
fn stress_spsc_unpadded_1m() {
    stress_spsc_unpadded(1_000_000);
}

#[test]
fn stress_mpmc_2x2() {
    stress_mpmc(2, 2, 50_000);
}

#[test]
fn stress_mpmc_4x4() {
    stress_mpmc(4, 4, 25_000);
}

#[test]
fn stress_mutex_4x4() {
    stress_mutex(4, 4, 25_000);
}

#[test]
fn stress_runs_under_time_budget() {
    let start = Instant::now();
    stress_spsc_padded(100_000);
    stress_mpmc(2, 2, 20_000);
    assert!(start.elapsed() < Duration::from_secs(30));
}
