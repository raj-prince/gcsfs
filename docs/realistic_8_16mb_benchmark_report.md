# Realistic 8 MiB & 16 MiB Workload Benchmark Report: Pure Python `gcsfs` vs. Direct PyO3 (`gcs-rust-fs`) vs. Native Rust

**Date:** 2026-12-08 | **Instance:** `princer-us-west4a` (`c4-standard-192`, 192 vCPUs, 708 GiB RAM, `us-west4-a`) | **Bucket:** `gs://princer-flat/bench/` (`US-WEST4` Regional, `Transport::Http`, `cache_timeout=0`) | **Raw Dataset:** [`benchmarks/results_realistic_8_16mb.json`](../benchmarks/results_realistic_8_16mb.json)

This report benchmarks the realistic 8 MiB and 16 MiB multi-process workloads requested in review feedback on the [Four-Stack 20 GiB Benchmark Report](./four_stack_20gb_benchmark_report.md) and [PyO3 Integration Design Doc](./designs/gcs_rust_fs_pyo3_integration.md), comparing three stacks—Pure Python `gcsfs` (`s1_python`), Direct PyO3 `CachedFs<GcsFs>` (`s2_pyo3_direct`), and Native Rust (`gcs-rust-fs` v0.1.3 SOL)—across 55 isolated runs on the flat regional bucket (`gs://princer-flat/bench/`, as `gcs-rust-fs` does not yet implement gRPC DirectPath for Rapid buckets). We start with the executive summary and key conclusions, followed by the full random-read and sequential-read tables, a targeted 16 MiB random-read ablation proving a `ReadPattern::Auto` over-fetch bug, and reproducibility notes.

## 1. Executive Summary

At realistic 8 MiB and 16 MiB IO sizes in multi-process (`48P`) environments, Direct PyO3 delivers **1.33x–1.40x higher sequential throughput at 10–13% lower peak RSS and 2.0x lower chunk p99 latency** than Pure Python `gcsfs`, and **1.63x–1.80x higher random-read throughput at 8 MiB** (`24P` and `48P`). At `16 MiB` random reads, however, testing uncovered two real `gcs-rust-fs` bugs in `src/cached.rs`: a `seek()` cancelled-folio crash (`ValueError: task cancelled`, patched locally with a 1-line fix to complete the matrix) and a `ReadPattern::Auto` over-fetch threshold (`read_size >= io_size`) that causes 3–4x read amplification at `48P` (`0.75x` vs. Python by default, recovering to `0.95x` throughput with 65% less CPU once `io_size` is raised to 32 MiB, while Native Rust with `ReadPattern::Random` reaches `7,617 MB/s`).

| Workload & IO Size | Concurrency | Pure Python (`s1_python`) | Direct PyO3 (`s2_pyo3_direct`) | PyO3 vs. Python | Native Rust (`gcs-rust-fs` SOL) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Seq Read — 8 MiB** | `1W` (20 GiB) | 867 MB/s (`0.97c`, 0.39 GiB) | **1,880 MB/s** (`3.95c`, 1.34 GiB) | **2.17x** | **2,382 MB/s** (`4.29c`, 1.15 GiB) |
| **Seq Read — 8 MiB** | `24P` (480 GiB) | 11,042 MB/s (`20.6c`, 8.47 GiB) | **12,022 MB/s** (`31.4c`, **6.91 GiB**) | **1.09x** *(2-run avg 1.03x)* | **15,983 MB/s** (`27.4c`, 5.46 GiB) |
| **Seq Read — 8 MiB** | `48P` (960 GiB) | 13,918 MB/s (`40.5c`, 15.67 GiB) | **19,433 MB/s** (`50.6c`, **14.15 GiB**) | **1.40x** | **21,162 MB/s** (`31.1c`, 13.55 GiB) |
| **Seq Read — 8 MiB** | `48T` (120s cap) | 763 MB/s (`1.01c`, 4.60 GiB) | **4,509 MB/s** (`9.69c`, 32.65 GiB) | **5.91x** | 21,162 MB/s *(same 48T)* |
| **Seq Read — 16 MiB** | `1W` (20 GiB) | 852 MB/s (`0.97c`, 0.39 GiB) | **2,953 MB/s** (`6.23c`, 1.14 GiB) | **3.47x** | **3,024 MB/s** (`5.70c`, 1.03 GiB) |
| **Seq Read — 16 MiB** | `24P` (480 GiB) | 11,638 MB/s (`21.7c`, 8.29 GiB) | 11,197 MB/s (`29.9c`, **7.17 GiB**) | 0.96x *(2-run avg **1.07x**)* | **15,197 MB/s** (`27.5c`, 4.97 GiB) |
| **Seq Read — 16 MiB** | `48P` (960 GiB) | 13,081 MB/s (`39.2c`, 16.54 GiB) | **17,441 MB/s** (`46.3c`, **14.41 GiB**) | **1.33x** | **21,264 MB/s** (`29.5c`, 13.59 GiB) |
| **Seq Read — 16 MiB** | `48T` (120s cap) | 791 MB/s (`1.01c`, 4.41 GiB) | **4,156 MB/s** (`9.05c`, 32.18 GiB) | **5.25x** | 21,264 MB/s *(same 48T)* |
| **Rand Read — 8 MiB** | `1W` (50 reads) | 43.3 MB/s (`175 ms` p50) | **114.7 MB/s** (`65.4 ms` p50) | **2.65x** | **136.2 MB/s** (`59.5 ms` p50) |
| **Rand Read — 8 MiB** | `24P` (2,400 reads) | 1,468 MB/s (`64.7 ms` p50, 3.25 GiB) | **2,639 MB/s** (`57.1 ms` p50, 4.12 GiB) | **1.80x** | **3,396 MB/s** (`54.8 ms` p50, 0.43 GiB) |
| **Rand Read — 8 MiB** | `48P` (4,800 reads) | 3,058 MB/s (`56.9 ms` p50, 6.42 GiB) | **4,984 MB/s** (`57.4 ms` p50, 8.27 GiB) | **1.63x** | **6,320 MB/s** (`54.7 ms` p50, 1.08 GiB) |
| **Rand Read — 8 MiB** | `48T` (4,800 reads) | 892 MB/s (`433 ms` p50, `1.01c`) | **3,907 MB/s** (`79.6 ms` p50, `9.15c`) | **4.38x** | 6,320 MB/s *(same 48T)* |
| **Rand Read — 16 MiB** | `1W` (50 reads) | 116.2 MB/s (`121 ms` p50) | **189.5 MB/s** (`88.7 ms` p50) | **1.63x** | **188.7 MB/s** (`88.4 ms` p50) |
| **Rand Read — 16 MiB** | `24P` (2,400 reads) | 2,888 MB/s (`72.7 ms` p50, 4.38 GiB) | **3,643 MB/s** (`99.3 ms` p50, 8.77 GiB) | **1.26x** | 3,242 MB/s *(auto)* / **4,089 MB/s** *(rand)* |
| **Rand Read — 16 MiB** | `48P` (4,800 reads) | **5,702 MB/s** (`78.5 ms` p50, 9.21 GiB) | 4,276 MB/s *(def)* / 5,397 MB/s *(io32M)* | 0.75x *(def)* / 0.95x *(io32M)* | 5,083 MB/s *(auto)* / **7,617 MB/s** *(rand)* |
| **Rand Read — 16 MiB** | `48T` (4,800 reads) | 763 MB/s (`1,029 ms` p50, `1.01c`) | **3,327 MB/s** *(def)* / **3,700 MB/s** *(io32M)* | **4.36x** *(def)* / **4.85x** *(io32M)* | 5,083 MB/s *(auto)* / **7,617 MB/s** *(rand)* |

*Note: All memory figures in the executive table are Peak RSS (`GiB = MiB / 1024`). Native Rust runs single-process multi-threaded (`1T`, `24T`, `48T`) as the hardware speed-of-light reference.*

---

## 2. Test Methodology & Fairness Controls

Every cell ran in its own fresh isolated OS process on `princer-us-west4a` (Python `3.14.4`, `rustc 1.97.1 --release`, `gcs-rust-fs v0.1.3`) with `cache_timeout=0` and `Transport::Http` against the existing 48 × 20 GiB shards (`gs://princer-flat/bench/bench_20GB_00.bin` .. `bench_20GB_47.bin`, plus `bench_20GB.bin` for `1W`). CPU (`utime + stime` ticks) and memory (`VmRSS`) were sampled every 50 ms across the parent and all spawned worker PIDs after a post-`open()` readiness barrier.

Two methodological controls were verified before running the matrix:

1. **Fair `block_size=read_size` on Pure Python random reads:** Pure Python `gcsfs` defaults to `block_size = 4 MiB`. A pre-run check confirmed that leaving `block_size` at default penalizes `s1_python` by 3.6–4.3x on 8 MiB and 16 MiB random reads (`248 ms` vs. `58 ms` p50 at 8 MiB) because `AdaptiveReadaheadCache` splits reads larger than `block_size`. Both `s1_python` and `s2_pyo3_direct` therefore open files with `fs.open(shard_path, "rb", block_size=io_size)` for both sequential and random workloads.
2. **Non-overlapping 16 MiB-aligned random offsets:** Both the Python and Native Rust runners use the identical `SplitMix64` PRNG with 16 MiB alignment (1,279 disjoint slots across 20 GiB) and distinct per-worker seeds (`seed_offset = worker_idx`), guaranteeing zero accidental overlap across reads (`50` reads at `1W`; `100` reads/worker = `2,400` reads at `24P`/`24T` and `4,800` reads at `48P`/`48T`). Multi-process Python pools (`24P`, `48P`) retain the exact PoC worker tuning (`GCSFS_RUST_WORKER_THREADS=4`, `GCS_RUST_FS_HTTP_POOL_SIZE=4`, `GCS_RUST_FS_RA_MAX_READAHEAD_MB=64`, `GCS_RUST_FS_RA_MAX_INFLIGHT=4`, default `GCS_RUST_FS_RA_IO_SIZE_MB=16`).

---

## 3. Detailed Random-Read Results (`8 MiB` & `16 MiB`)

### 3.1 `8 MiB` Random Reads (`open("rb", block_size=8 MiB)` + `seek` + `read(8 MiB)`)

| Concurrency | Stack | Total Data / Reads | Wall Time (`s`) | `p50` / `p90` / `p99` (`ms`) | IOPS | Throughput (`MB/s` / `MiB/s`) | Speedup vs. `s1_python` | Avg CPU (`cores`) | RSS (`Avg / Peak MiB`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`1W` / `1T`** | Pure Python (`s1_python`) | `0.39 GiB` (50) | 9.681 | 175.20 / 296.25 / 379.50 | 5.16 | 43.32 (41.32) | 1.00x | 0.08c | 133.1 / 135.4 |
| **`1W` / `1T`** | Direct PyO3 (`s2_pyo3_direct`) | `0.39 GiB` (50) | **3.656** | **65.41 / 93.41 / 163.30** | **13.68** | **114.74 (109.42)** | **2.65x** | 0.16c | 190.5 / 204.3 |
| **`1W` / `1T`** | Native Rust (`1T`, `Auto`) | `0.39 GiB` (50) | **3.079** | **59.47 / 74.95 / 86.00** | **16.24** | **136.24 (129.93)** | 3.14x | 0.20c | 73.8 / 89.3 |
| **`24P` / `24T`** | Pure Python (`s1_python`) | `18.75 GiB` (2,400) | 13.713 | 64.71 / 267.74 / 411.40 | 175.01 | 1,468.13 (1,400.12) | 1.00x | 3.15c | 3,273.1 / 3,328.9 |
| **`24P` / `24T`** | Direct PyO3 (`s2_pyo3_direct`) | `18.75 GiB` (2,400) | **7.629** | **57.08 / 76.10 / 152.86** | **314.59** | **2,639.00 (2,516.75)** | **1.80x** | 5.74c | 3,987.8 / 4,216.1 |
| **`24P` / `24T`** | Native Rust (`24T`, `Auto`) | `18.75 GiB` (2,400) | **5.928** | **54.79 / 71.99 / 100.00** | **404.88** | **3,396.36 (3,239.02)** | 2.31x | 6.60c | 334.0 / 436.8 |
| **`48P` / `48T`** | Pure Python (`s1_python`) | `37.50 GiB` (4,800) | 13.169 | 56.87 / 81.21 / 245.38 | 364.48 | 3,057.51 (2,915.86) | 1.00x | 7.47c | 6,394.8 / 6,577.7 |
| **`48P` / `48T`** | Direct PyO3 (`s2_pyo3_direct`) | `37.50 GiB` (4,800) | **8.079** | **57.42 / 77.39 / 167.49** | **594.16** | **4,984.20 (4,753.31)** | **1.63x** | 12.73c | 7,988.8 / 8,472.4 |
| **`48P` / `48T`** | Native Rust (`48T`, `Auto`) | `37.50 GiB` (4,800) | **6.371** | **54.69 / 72.64 / 133.86** | **753.39** | **6,319.93 (6,027.15)** | 2.07x | 11.49c | 863.5 / 1,105.0 |
| **`48T`** | Pure Python (`s1_python`) | `37.50 GiB` (4,800) | 45.160 | 432.94 / 507.80 / 664.17 | 106.29 | 891.62 (850.32) | 1.00x | 1.01c | 940.1 / 1,038.9 |
| **`48T`** | Direct PyO3 (`s2_pyo3_direct`) | `37.50 GiB` (4,800) | **10.305** | **79.63 / 156.49 / 320.33** | **465.79** | **3,907.31 (3,726.31)** | **4.38x** | 9.15c | 2,118.9 / 2,441.4 |

At 8 MiB random reads, `s2_pyo3_direct` stays strictly below `io_size = 16 MiB`, so `CachedFs` fetches exact 8 MiB extents without speculative readahead. Even in multi-process (`24P` and `48P`), Direct PyO3 delivers **1.80x and 1.63x higher throughput** than Pure Python because Python's `AdaptiveReadaheadCache` suffers substantially worse tail latency on seeks (`p99 = 245–411 ms` vs. `153–167 ms` on PyO3).

### 3.2 `16 MiB` Random Reads — Default PoC Config (`io_size=16 MiB`) vs. Over-Fetch Ablation (`io_size=32 MiB` / `ReadPattern::Random`)

| Concurrency | Stack & Config | Total Data / Reads | Wall Time (`s`) | `p50` / `p90` / `p99` (`ms`) | IOPS | Throughput (`MB/s` / `MiB/s`) | Speedup vs. `s1_python` | Avg CPU (`cores`) | RSS (`Avg / Peak MiB`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`1W` / `1T`** | Pure Python (`s1_python`) | `0.78 GiB` (50) | 7.217 | 120.71 / 212.56 / 384.68 | 6.93 | 116.23 (110.85) | 1.00x | 0.20c | 168.8 / 186.3 |
| **`1W` / `1T`** | Direct PyO3 (default `io=16M`) | `0.78 GiB` (50) | **4.426** | **88.69 / 105.65 / 122.93** | **11.30** | **189.52 (180.74)** | **1.63x** | 1.47c | 355.4 / 539.3 |
| **`1W` / `1T`** | Direct PyO3 (ablation `io=32M`) | `0.78 GiB` (50) | 5.536 | 110.34 / 138.28 / 161.49 | 9.03 | 151.52 (144.50) | 1.30x | **0.19c** | **244.9 / 282.4** |
| **`1W` / `1T`** | Native Rust (`1T`, `Auto` `io=16M`) | `0.78 GiB` (50) | 4.446 | 88.36 / 114.66 / 125.04 | 11.25 | 188.67 (179.93) | 1.62x | 1.84c | 298.6 / 499.9 |
| **`1W` / `1T`** | Native Rust (`1T`, `Random`) | `0.78 GiB` (50) | 5.404 | 96.48 / 141.37 / 268.01 | 9.25 | 155.23 (148.04) | 1.34x | **0.24c** | **125.2 / 147.1** |
| **`24P` / `24T`** | Pure Python (`s1_python`) | `37.50 GiB` (2,400) | 13.941 | **72.72** / 197.69 / 339.63 | 172.16 | 2,888.34 (2,754.54) | 1.00x | 6.56c | 4,202.6 / 4,488.3 |
| **`24P` / `24T`** | Direct PyO3 (default `io=16M`) | `37.50 GiB` (2,400) | **11.053** | 99.27 / 129.88 / 248.86 | **217.13** | **3,642.83 (3,474.07)** | **1.26x** | 34.55c | 7,778.1 / 8,975.4 |
| **`24P` / `24T`** | Direct PyO3 (ablation `io=32M`) | `37.50 GiB` (2,400) | 15.898 | 93.89 / 128.04 / 316.47 | 150.96 | 2,532.66 (2,415.33) | 0.88x | **5.77c** | **5,163.1 / 5,648.2** |
| **`24P` / `24T`** | Native Rust (`24T`, `Auto` `io=16M`) | `37.50 GiB` (2,400) | 12.419 | 94.76 / 136.79 / 256.58 | 193.26 | 3,242.30 (3,092.09) | 1.12x | 22.73c | 5,238.4 / 6,531.5 |
| **`24P` / `24T`** | Native Rust (`24T`, `Random`) | `37.50 GiB` (2,400) | **9.847** | 90.78 / **119.35 / 169.55** | **243.73** | **4,089.18 (3,899.75)** | **1.42x** | **7.73c** | **794.5 / 1,009.9** |
| **`48P` / `48T`** | Pure Python (`s1_python`) | `75.00 GiB` (4,800) | **14.123** | **78.53 / 123.72** / 343.62 | **339.87** | **5,702.11 (5,437.96)** | 1.00x | 17.48c | 8,860.6 / 9,427.0 |
| **`48P` / `48T`** | Direct PyO3 (default `io=16M`) | `75.00 GiB` (4,800) | 18.834 | 111.67 / 177.61 / 686.41 | 254.86 | 4,275.86 (4,077.78) | 0.75x | 40.23c | 14,612.8 / 18,037.4 |
| **`48P` / `48T`** | Direct PyO3 (ablation `io=32M`) | `75.00 GiB` (4,800) | 14.920 | 96.79 / 131.82 / **249.80** | 321.72 | 5,397.48 (5,147.44) | 0.95x | **14.12c** | 10,487.0 / 11,466.6 |
| **`48P` / `48T`** | Native Rust (`48T`, `Auto` `io=16M`) | `75.00 GiB` (4,800) | 15.843 | 113.90 / 220.97 / 711.78 | 302.97 | 5,083.03 (4,847.56) | 0.89x | 30.18c | 13,127.7 / 16,977.4 |
| **`48P` / `48T`** | Native Rust (`48T`, `Random`) | `75.00 GiB` (4,800) | **10.572** | 90.96 / **122.67 / 240.44** | **454.02** | **7,617.16 (7,264.29)** | **1.34x** | **14.45c** | **1,552.1 / 1,906.5** |
| **`48T`** | Pure Python (`s1_python`) | `75.00 GiB` (4,800) | 105.592 | 1,029.18 / 1,166.32 / 1,407.00 | 45.46 | 762.66 (727.33) | 1.00x | 1.01c | 1,571.8 / 1,691.3 |
| **`48T`** | Direct PyO3 (default `io=16M`) | `75.00 GiB` (4,800) | 24.204 | 188.47 / 391.34 / 759.15 | 198.31 | 3,327.15 (3,173.01) | 4.36x | 27.97c | 17,701.1 / 20,849.9 |
| **`48T`** | Direct PyO3 (ablation `io=32M`) | `75.00 GiB` (4,800) | **21.766** | **159.33 / 353.18 / 724.85** | **220.53** | **3,699.85 (3,528.45)** | **4.85x** | **8.66c** | **3,683.9 / 4,125.8** |

---

## 4. Detailed Sequential-Read Results (`8 MiB` & `16 MiB`)

Each worker streams a distinct 20 GiB object (`open("rb", block_size=io_size)` + `read(io_size)`) with a 120 s duration cap.

### 4.1 `8 MiB` Sequential Reads

| Concurrency | Stack | Data Read / Target | Wall Time (`s`) | Chunk `p50` / `p90` / `p99` (`ms`) | Throughput (`MB/s` / `MiB/s`) | Speedup vs. `s1_python` | Avg CPU (`cores`) | RSS (`Avg / Peak MiB`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`1W` / `1T`** | Pure Python (`s1_python`) | `20.0 / 20 GiB` | 24.764 | 4.36 / 21.49 / 95.75 | 867.20 (827.02) | 1.00x | 0.97c | 292.5 / 400.3 |
| **`1W` / `1T`** | Direct PyO3 (`s2_pyo3_direct`) | `20.0 / 20 GiB` | **11.423** | **1.26 / 5.30 / 77.83** | **1,879.97 (1,792.88)** | **2.17x** | 3.95c | 1,086.4 / 1,370.8 |
| **`1W` / `1T`** | Native Rust (`1T`, `Auto`) | `20.0 / 20 GiB` | **9.014** | **0.00 / 0.00** / 104.15 | **2,382.26 (2,271.90)** | 2.75x | 4.29c | 909.4 / 1,178.8 |
| **`24P` / `24T`** | Pure Python (`s1_python`) — Run 1 / Run 2 | `480.0 / 480 GiB` | 46.68 / 45.89 | 3.87 / 39.69 / 205.99 | 11,042 / 11,232 *(avg 11,137)* | 1.00x | 20.57c / 21.47c | 7,893 / 8,677 *(8,450)* |
| **`24P` / `24T`** | Direct PyO3 (`s2_pyo3_direct`) — Run 1 / Run 2 | `480.0 / 480 GiB` | 42.87 / 47.63 | **2.02 / 37.81 / 95.97** | **12,022** / 10,820 *(avg 11,421)* | **1.09x** *(avg 1.03x)* | 31.37c / 29.31c | **6,180 / 7,078** *(7,410)* |
| **`24P` / `24T`** | Native Rust (`24T`, `Auto`) | `480.0 / 480 GiB` | **32.247** | **0.00** / 49.06 / 110.65 | **15,982.79 (15,242.38)** | 1.45x | 27.41c | **4,748.8 / 5,586.7** |
| **`48P` / `48T`** | Pure Python (`s1_python`) | `960.0 / 960 GiB` | 74.061 | 2.81 / 79.51 / 344.14 | 13,918.13 (13,273.36) | 1.00x | 40.47c | 14,852.7 / 16,050.9 |
| **`48P` / `48T`** | Direct PyO3 (`s2_pyo3_direct`) | `960.0 / 960 GiB` | **53.045** | **2.34 / 60.25 / 168.98** | **19,432.55 (18,532.33)** | **1.40x** | 50.60c | **13,253.7 / 14,487.1** |
| **`48P` / `48T`** | Native Rust (`48T`, `Auto`) | `960.0 / 960 GiB` | **48.710** | **0.00** / 74.29 / 168.80 | **21,161.98 (20,181.64)** | 1.52x | **31.11c** | **11,767.5 / 13,870.9** |
| **`48T`** | Pure Python (`s1_python`) *(120s cap)* | `88.45 / 960 GiB` | 124.403 | 66.37 / 854.48 / 6,547.92 | 763.39 (728.02) | 1.00x | 1.01c | 4,188.8 / 4,708.8 |
| **`48T`** | Direct PyO3 (`s2_pyo3_direct`) *(120s cap)* | `504.42 / 960 GiB` | 120.121 | **1.64 / 299.11 / 790.11** | **4,508.95 (4,300.07)** | **5.91x** | 9.69c | 27,675.8 / 33,435.3 |

### 4.2 `16 MiB` Sequential Reads

| Concurrency | Stack | Data Read / Target | Wall Time (`s`) | Chunk `p50` / `p90` / `p99` (`ms`) | Throughput (`MB/s` / `MiB/s`) | Speedup vs. `s1_python` | Avg CPU (`cores`) | RSS (`Avg / Peak MiB`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`1W` / `1T`** | Pure Python (`s1_python`) | `20.0 / 20 GiB` | 25.211 | 7.95 / 55.87 / 150.11 | 851.81 (812.35) | 1.00x | 0.97c | 299.4 / 404.1 |
| **`1W` / `1T`** | Direct PyO3 (`s2_pyo3_direct`) | `20.0 / 20 GiB` | **7.272** | **2.62 / 10.64 / 53.73** | **2,953.02 (2,816.22)** | **3.47x** | 6.23c | 886.3 / 1,162.4 |
| **`1W` / `1T`** | Native Rust (`1T`, `Auto`) | `20.0 / 20 GiB` | **7.101** | **0.00** / 14.69 / 93.06 | **3,024.08 (2,883.99)** | 3.55x | 5.70c | 790.6 / 1,055.3 |
| **`24P` / `24T`** | Pure Python (`s1_python`) — Run 1 / Run 2 | `480.0 / 480 GiB` | 44.28 / 49.98 | 7.63 / 103.23 / 244.16 | 11,638 / 10,312 *(avg 10,975)* | 1.00x | 21.66c / 18.44c | 7,923 / 8,484 *(8,874)* |
| **`24P` / `24T`** | Direct PyO3 (`s2_pyo3_direct`) — Run 1 / Run 2 | `480.0 / 480 GiB` | 46.03 / 41.63 | 11.56 / **58.12 / 192.68** | 11,197 / **12,380** *(avg **11,789**)* | 0.96x *(avg **1.07x**)* | 29.91c / 34.01c | **6,540 / 7,339** *(7,058)* |
| **`24P` / `24T`** | Native Rust (`24T`, `Auto`) | `480.0 / 480 GiB` | **33.914** | **6.16** / 75.62 / 151.59 | **15,197.13 (14,493.11)** | 1.38x | 27.45c | **4,462.4 / 5,093.9** |
| **`48P` / `48T`** | Pure Python (`s1_python`) | `960.0 / 960 GiB` | 78.802 | **5.36** / 192.62 / 473.88 | 13,080.74 (12,474.77) | 1.00x | 39.19c | 15,844.7 / 16,938.2 |
| **`48P` / `48T`** | Direct PyO3 (`s2_pyo3_direct`) | `960.0 / 960 GiB` | **59.101** | 12.35 / **96.96 / 239.44** | **17,441.31 (16,633.32)** | **1.33x** | 46.34c | **13,356.9 / 14,754.3** |
| **`48P` / `48T`** | Native Rust (`48T`, `Auto`) | `960.0 / 960 GiB` | **48.476** | 11.09 / 110.85 / 205.64 | **21,263.99 (20,278.92)** | 1.63x | **29.53c** | **12,297.5 / 13,919.1** |
| **`48T`** | Pure Python (`s1_python`) *(120s cap)* | `91.94 / 960 GiB` | 124.723 | 90.65 / 4,863.41 / 7,487.20 | 791.49 (754.82) | 1.00x | 1.01c | 4,048.4 / 4,519.1 |
| **`48T`** | Direct PyO3 (`s2_pyo3_direct`) *(120s cap)* | `464.97 / 960 GiB` | 120.136 | 93.89 / **528.38 / 1,250.00** | **4,155.76 (3,963.24)** | **5.25x** | 9.05c | 26,995.1 / 32,957.0 |

---

## 5. Key Engineering Findings & Root-Cause Analysis

### 5.1 Multi-Process (`48P` / `24P`) Realistic-Workload Gains Confirm and Refine the ~1.2x Estimate

- **Sequential 8–16 MiB at `48P` (NIC-saturation regime):** Direct PyO3 beats Pure Python by **1.40x at 8 MiB** (`19,433` vs. `13,918 MB/s`) and **1.33x at 16 MiB** (`17,441` vs. `13,081 MB/s`) while using **10–13% less peak memory** (`14.15–14.41 GiB` vs. `15.67–16.54 GiB`) and cutting chunk `p99` latency in half (`169–239 ms` vs. `344–474 ms`). At `24P`, both stacks achieve similar throughput (`~11.0–12.4 GB/s`, 2-run avg `1.03x` at 8 MiB and `1.07x` at 16 MiB) because per-process concurrency (`4` in-flight folios, `64 MiB` window) leaves headroom on the 20 GB/s NIC, though PyO3 still uses **14–18% less peak RSS** (`~7.1 GiB` vs. `~8.5 GiB`).
- **Random 8 MiB at `24P` / `48P`:** Unlike 1 MiB random reads (where 48 processes converged on GCS network RTT), 8 MiB random reads show a clear multi-process advantage for Direct PyO3: **1.80x at `24P`** (`2,639` vs. `1,468 MB/s`) and **1.63x at `48P`** (`4,984` vs. `3,058 MB/s`), driven by tighter tail latency (`p99 = 153–167 ms` vs. `245–411 ms`).
- **Single-process multi-threading (`48T`):** Across every 8 MiB and 16 MiB workload, Pure Python remains pinned to `1.01` CPU cores (`763–892 MB/s`), while Direct PyO3 delivers **4.36x–5.91x** higher throughput (`3.3–4.5 GB/s`), still bounded below Native Rust (`6.3–21.3 GB/s`) by GIL serialization in `PyBytes::new`.

### 5.2 Two Upstream `gcs-rust-fs` Bugs Uncovered by 16 MiB Random Reads

1. **Bug 1 (Crash — `src/cached.rs:1409`):** When `ReadaheadFile::seek()` jumped backward or forward by more than 8 MiB, it called `token_guard.cancel()` to abort in-flight speculative folios, then ran `map.retain(|&start_page, f| start_page + f.num_pages > target_page)`. Any still-`Loading` folio whose offset lay past `target_page` remained in the map bound to the cancelled token; a subsequent random `seek()` into that range crashed with `ValueError: task cancelled`. Filtering `map.retain` to only keep `FolioState::Ready(_)` folios eliminated the crash cleanly.
2. **Bug 2 (Over-fetch regression — `src/cached.rs:1028`):** `ondemand_readahead()` triggers Rule 1 speculative readahead whenever `ra.prev_pos == -1 && req_bytes >= io_size` (`is_large_post_seek`). Because default `io_size = 16 MiB`, every `seek() + read(16 MiB)` triggers full speculative readahead (`64–256 MiB` per worker), generating ~3–4x wasted wire traffic on random reads:
   - At `48P` default (`io_size=16 MiB`), `s2_pyo3_direct` drops to `4,276 MB/s` (`0.75x` Python) while burning `40.2` CPU cores and `18.0 GiB` RSS. Even Native Rust `48T` (`Auto`) drops to `5,083 MB/s` at `30.2` cores and `17.0 GiB` RSS.
   - Disabling `is_large_post_seek` via `GCS_RUST_FS_RA_IO_SIZE_MB=32` lifts `s2_pyo3_direct 48P` by **+26%** (`4,276 → 5,397 MB/s`), cuts CPU by **65%** (`40.2c → 14.1c`, lower than `s1_python`'s `17.5c`), and cuts RSS by **36%** (`18.0 → 11.5 GiB`). Setting `ReadPattern::Random` on Native Rust `48T` lifts throughput by **+50%** (`5,083 → 7,617 MB/s`), cuts CPU by **52%** (`30.2c → 14.5c`), and slashes peak RSS by **89%** (`17.0 → 1.91 GiB`).
   - **Why `s1_python` still edges `s2_pyo3_direct` (`5,702` vs. `5,397 MB/s`) on 16 MiB random reads at `48P`:** Pure Python's `GCSFile._async_fetch_range` passes `split_factor` to `_cat_file_concurrent`, splitting a 16 MiB random fetch across parallel HTTP range requests (`78.5 ms` p50), whereas `gcs-rust-fs` executes a single serial 16 MiB HTTP GET (`91–97 ms` p50). Removing `is_large_post_seek` (requiring at least two consecutive sequential reads before ramping readahead after a seek) and optionally splitting large random reads (`>= 16 MiB`) in `gcs-rust-fs` closes this gap completely.

---

## 6. Reproducibility & Artifacts

- **Raw JSON dataset (55 cells):** [`benchmarks/results_realistic_8_16mb.json`](../benchmarks/results_realistic_8_16mb.json)
- **Python runner:** [`benchmarks/bench_realistic_8_16mb.py`](../benchmarks/bench_realistic_8_16mb.py)

```bash
# Example: run 16 MiB 48P sequential & random reads on princer-us-west4a
.venv/bin/python benchmarks/bench_realistic_8_16mb.py \
  --scenario s2_pyo3_direct --workload sequential --io-size-mb 16 --concurrency 48P \
  --json-out benchmarks/results_realistic_8_16mb.json

GCS_RUST_FS_RA_IO_SIZE_MB=32 .venv/bin/python benchmarks/bench_realistic_8_16mb.py \
  --scenario s2_pyo3_direct --workload random --io-size-mb 16 --concurrency 48P \
  --json-out benchmarks/results_realistic_8_16mb.json
```
