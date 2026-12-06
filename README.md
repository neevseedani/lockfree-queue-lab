# lockfree-queue-lab

Bounded SPSC and MPMC lock-free ring buffers in Rust, with a mutex baseline, measured throughput/latency, and notes on memory ordering and false sharing.

## Results

Measured with `cargo run --release --bin queue-bench` on **macos/aarch64 (Apple M4)**. Throughput uses capacity 4096, 200 ms warmup, 2 s measure. Handoff latency uses capacity 2 so the producer cannot race far ahead of the consumer (n=200000).

### Throughput (Mops/s)

| Queue | 1p/1c | 2p/2c | 4p/4c |
|---|---:|---:|---:|
| spsc-padded | 163.40 | - | - |
| spsc-unpadded | 26.68 | - | - |
| mpmc | 269.45 | 25.39 | 3.82 |
| mutex | 5.66 | 20.12 | 27.61 |

SPSC is 1/1 only by construction.

### Handoff latency (ns)

| Queue | p50 | p95 | p99 |
|---|---:|---:|---:|
| spsc-padded | 83 | 125 | 125 |
| spsc-unpadded | 83 | 125 | 209 |
| mpmc 1/1 | 125 | 167 | 167 |
| mutex 1/1 | 250 | 2166 | 3667 |

### Takeaways

- **Padding:** unpadded SPSC keeps `head` and `tail` on the same cache line. Under sustained 1/1 load that false sharing cuts throughput from 163 to 27 Mops/s on this machine.
- **SPSC vs MPMC:** at 1/1 the Vyukov MPMC can match or beat Lamport SPSC on throughput here (uncontended CAS is cheap on M4). SPSC still wins on p50 handoff latency and needs no CAS. Under 2/2 and 4/4, MPMC pays for shared `enqueue_pos` / `dequeue_pos` CAS contention and collapses; a mutex can overtake via parking instead of spinning.
- **Why use SPSC when you can:** one producer and one consumer never fight over an index. Acquire/Release on the opposite index is enough. MPMC adds per-slot sequence numbers and CAS so many threads can share one ring - that generality costs under load.

## Memory ordering

Hot paths use **Acquire/Release**, not SeqCst.

- SPSC: the producer writes the slot, then `Release`-stores `tail`. The consumer `Acquire`-loads `tail` before reading the slot. Symmetrically, the consumer `Release`-stores `head` after taking an item so the producer sees free space only after the read.
- MPMC: a producer claims a position with CAS, waits until the slot sequence equals that position, writes the payload, then `Release`-stores `sequence = pos + 1`. Consumers wait for `sequence == pos + 1`, read, then publish `sequence = pos + capacity`.
- SeqCst would add a full fence on every handoff without buying correctness for these algorithms. Relaxed is used for the index a thread exclusively owns (SPSC) and for CAS progress loads (MPMC).

## Run

```bash
# Use an older SDK if the MacOSX27 linker fails with tapi errors:
# export SDKROOT=/Library/Developer/CommandLineTools/SDKs/MacOSX26.sdk

cargo test
cargo test --test loom_spsc --release --features loom
cargo run --release --bin queue-bench
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
```

## Layout

```
src/lib.rs           crate root and ordering notes
src/spsc.rs          Lamport-style SPSC (padded / unpadded indices)
src/mpmc.rs          Vyukov-style bounded MPMC
src/mutex_queue.rs   Mutex + VecDeque baseline
src/pad.rs           cache-line padded vs unpadded index cells
src/sync.rs          std vs loom atomics behind --features loom
src/bin/queue_bench.rs
tests/fifo.rs        proptest FIFO + concurrent checks
tests/stress.rs      multi-thread stress (sums / counts)
tests/loom_spsc.rs   loom model checks (feature = loom)
.github/workflows/ci.yml
```
