# lockfree-queue-lab brief

SPSC/MPMC lock-free ring buffers in Rust, measured and explained.

## Scope
- Queues: bounded SPSC (Lamport / FastForward-style), bounded MPMC (Vyukov or similar), mutex baseline for comparison.
- Correctness: loom or model-check where practical; stress tests under ASAN/TSAN if available; property tests for FIFO.
- Benchmarks: throughput (ops/s) and latency histograms for 1/1, 2/2, 4/4 producers/consumers; padded vs unpadded false sharing. Real numbers, machine noted.
- README explains memory ordering (Acquire/Release vs SeqCst), cache-line padding, and why SPSC beats MPMC.

## Done when
Tests + CI on Linux and macOS; README with results table from real runs, how to run, layout. No invented numbers.
