//! Throughput and latency benches for SPSC / MPMC / mutex queues.
//!
//! ```text
//! cargo run --release --bin queue-bench
//! ```

use lockfree_queue_lab::{MpmcQueue, MutexQueue, SpscPadded, SpscUnpadded};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const CAP: usize = 4096;
const LATENCY_CAP: usize = 2;
const WARMUP: Duration = Duration::from_millis(200);
const MEASURE: Duration = Duration::from_secs(2);
const LATENCY_SAMPLES: usize = 200_000;

struct LatencyStats {
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((p / 100.0) * (sorted.len() as f64 - 1.0)).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn latency_stats(mut samples: Vec<u64>) -> LatencyStats {
    samples.sort_unstable();
    LatencyStats {
        p50_ns: percentile(&samples, 50.0),
        p95_ns: percentile(&samples, 95.0),
        p99_ns: percentile(&samples, 99.0),
    }
}

fn machine_line() -> String {
    let arch = std::env::consts::ARCH;
    let os = std::env::consts::OS;
    let cpu = {
        #[cfg(target_os = "macos")]
        {
            std::process::Command::new("sysctl")
                .args(["-n", "machdep.cpu.brand_string"])
                .output()
                .ok()
                .and_then(|o| String::from_utf8(o.stdout).ok())
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| "unknown".into())
        }
        #[cfg(not(target_os = "macos"))]
        {
            "see /proc/cpuinfo".to_string()
        }
    };
    format!("{os}/{arch} ({cpu})")
}

trait BenchQueue: Send + Sync + 'static {
    fn try_push(&self, v: u64) -> Result<(), u64>;
    fn try_pop(&self) -> Option<u64>;
}

macro_rules! impl_bench_queue {
    ($t:ty) => {
        impl BenchQueue for $t {
            #[inline]
            fn try_push(&self, v: u64) -> Result<(), u64> {
                <$t>::try_push(self, v)
            }
            #[inline]
            fn try_pop(&self) -> Option<u64> {
                <$t>::try_pop(self)
            }
        }
    };
}

impl_bench_queue!(SpscPadded<u64>);
impl_bench_queue!(SpscUnpadded<u64>);
impl_bench_queue!(MpmcQueue<u64>);
impl_bench_queue!(MutexQueue<u64>);

fn run_pair<Q: BenchQueue>(
    producers: usize,
    consumers: usize,
    q: Arc<Q>,
    duration: Duration,
) -> u64 {
    let stop = Arc::new(AtomicBool::new(false));
    let ops = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    for p in 0..producers {
        let q = Arc::clone(&q);
        let stop = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut v = p as u64;
            while !stop.load(Ordering::Relaxed) {
                match q.try_push(v) {
                    Ok(()) => v = v.wrapping_add(producers as u64),
                    Err(_) => std::hint::spin_loop(),
                }
            }
        }));
    }
    for _ in 0..consumers {
        let q = Arc::clone(&q);
        let stop = Arc::clone(&stop);
        let ops = Arc::clone(&ops);
        handles.push(thread::spawn(move || {
            let mut local = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if q.try_pop().is_some() {
                    local += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
            ops.fetch_add(local, Ordering::Relaxed);
        }));
    }

    thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        let _ = h.join();
    }
    ops.load(Ordering::Relaxed)
}

fn run_throughput<Q: BenchQueue>(
    name: &str,
    producers: usize,
    consumers: usize,
    make: impl Fn() -> Arc<Q>,
) {
    let _ = run_pair(producers, consumers, make(), WARMUP);
    let q = make();
    let t0 = Instant::now();
    let total = run_pair(producers, consumers, q, MEASURE);
    let elapsed = t0.elapsed().as_secs_f64();
    let mops = (total as f64 / elapsed) / 1_000_000.0;
    println!(
        "{name:16} {producers}p/{consumers}c  {:>10.2} Mops/s  ({total} ops in {elapsed:.2}s)",
        mops
    );
}

/// Handoff latency with capacity 2 so the producer cannot race far ahead.
fn run_latency<Q: BenchQueue>(name: &str, make: impl Fn() -> Arc<Q>) {
    let q = make();
    let epoch = Instant::now();
    let starts: Arc<Vec<AtomicU64>> =
        Arc::new((0..LATENCY_SAMPLES).map(|_| AtomicU64::new(0)).collect());

    let qp = Arc::clone(&q);
    let starts_p = Arc::clone(&starts);
    let producer = thread::spawn(move || {
        for i in 0..LATENCY_SAMPLES {
            starts_p[i].store(epoch.elapsed().as_nanos() as u64, Ordering::Relaxed);
            while qp.try_push(i as u64).is_err() {
                std::hint::spin_loop();
            }
        }
    });

    let qc = Arc::clone(&q);
    let starts_c = Arc::clone(&starts);
    let consumer = thread::spawn(move || {
        let mut samples = Vec::with_capacity(LATENCY_SAMPLES);
        let mut got = 0usize;
        while got < LATENCY_SAMPLES {
            if let Some(i) = qc.try_pop() {
                let idx = i as usize;
                let start = starts_c[idx].load(Ordering::Relaxed);
                let now = epoch.elapsed().as_nanos() as u64;
                samples.push(now.saturating_sub(start));
                got += 1;
            } else {
                std::hint::spin_loop();
            }
        }
        samples
    });

    producer.join().unwrap();
    let samples = consumer.join().unwrap();
    let stats = latency_stats(samples);
    println!(
        "{name:16} latency  p50={:>6} ns  p95={:>6} ns  p99={:>6} ns  (n={LATENCY_SAMPLES}, cap={LATENCY_CAP})",
        stats.p50_ns, stats.p95_ns, stats.p99_ns
    );
}

fn main() {
    println!("lockfree-queue-lab bench");
    println!("machine: {}", machine_line());
    println!("throughput capacity={CAP}, latency capacity={LATENCY_CAP}");
    println!("warmup={WARMUP:?}, measure={MEASURE:?}");
    println!();

    println!("== throughput ==");
    run_throughput("spsc-padded", 1, 1, || Arc::new(SpscPadded::new(CAP)));
    run_throughput("spsc-unpadded", 1, 1, || Arc::new(SpscUnpadded::new(CAP)));
    run_throughput("mpmc", 1, 1, || Arc::new(MpmcQueue::new(CAP)));
    run_throughput("mpmc", 2, 2, || Arc::new(MpmcQueue::new(CAP)));
    run_throughput("mpmc", 4, 4, || Arc::new(MpmcQueue::new(CAP)));
    run_throughput("mutex", 1, 1, || Arc::new(MutexQueue::new(CAP)));
    run_throughput("mutex", 2, 2, || Arc::new(MutexQueue::new(CAP)));
    run_throughput("mutex", 4, 4, || Arc::new(MutexQueue::new(CAP)));

    println!();
    println!("== handoff latency (cap={LATENCY_CAP}, timestamp before push -> after pop) ==");
    run_latency("spsc-padded", || Arc::new(SpscPadded::new(LATENCY_CAP)));
    run_latency("spsc-unpadded", || Arc::new(SpscUnpadded::new(LATENCY_CAP)));
    run_latency("mpmc-1/1", || Arc::new(MpmcQueue::new(LATENCY_CAP)));
    run_latency("mutex-1/1", || Arc::new(MutexQueue::new(LATENCY_CAP)));
}
