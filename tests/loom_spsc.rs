//! Loom model checks for the SPSC queue.
//!
//! ```text
//! cargo test --test loom_spsc --release --features loom
//! ```

#![cfg(feature = "loom")]

use lockfree_queue_lab::SpscPadded;
use loom::sync::Arc;
use loom::thread;

#[test]
fn loom_spsc_ping_pong() {
    loom::model(|| {
        let q = Arc::new(SpscPadded::new(2));
        let qp = Arc::clone(&q);
        let t1 = thread::spawn(move || {
            qp.try_push(1).expect("push 1");
            while qp.try_push(2).is_err() {
                thread::yield_now();
            }
        });
        let qc = Arc::clone(&q);
        let t2 = thread::spawn(move || {
            let mut got = Vec::new();
            while got.len() < 2 {
                if let Some(v) = qc.try_pop() {
                    got.push(v);
                } else {
                    thread::yield_now();
                }
            }
            assert_eq!(got, vec![1, 2]);
        });
        t1.join().unwrap();
        t2.join().unwrap();
    });
}

#[test]
fn loom_spsc_single_item() {
    loom::model(|| {
        let q = Arc::new(SpscPadded::new(2));
        let qp = Arc::clone(&q);
        let t1 = thread::spawn(move || {
            qp.try_push(7).expect("push");
        });
        let qc = Arc::clone(&q);
        let t2 = thread::spawn(move || {
            let mut v = None;
            for _ in 0..16 {
                v = qc.try_pop();
                if v.is_some() {
                    break;
                }
                thread::yield_now();
            }
            assert_eq!(v, Some(7));
        });
        t1.join().unwrap();
        t2.join().unwrap();
    });
}
