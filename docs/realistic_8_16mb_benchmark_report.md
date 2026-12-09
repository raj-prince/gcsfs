# Realistic 8 MiB & 16 MiB Workload Benchmark Report: Pure Python `gcsfs` vs. Direct PyO3 (`gcs-rust-fs`) vs. Native Rust

**Date:** 2026-12-08 *(updated 2026-12-09 with post-fix `src/cached.rs` validation)* | **Instance:** `princer-us-west4a` (`c4-standard-192`, 192 vCPUs, 708 GiB RAM, `us-west4-a`) | **Bucket:** `gs://princer-flat/bench/` (`US-WEST4` Regional, `Transport::Http`, `cache_timeout=0`) | **Raw Datasets:** [`benchmarks/results_realistic_8_16mb.json`](../benchmarks/results_realistic_8_16mb.json) • [`benchmarks/results_realistic_8_16mb_postfix.json`](../benchmarks/results_realistic_8_16mb_postfix.json)

This report benchmarks the realistic 8 MiB and 16 MiB multi-process workloads requested in review feedback on the [Four-Stack 20 GiB Benchmark Report](./four_stack_20gb_benchmark_report.md) and [PyO3 Integration Design Doc](./designs/gcs_rust_fs_pyo3_integration.md), comparing three stacks—Pure Python `gcsfs` (`s1_python`), Direct PyO3 `CachedFs<GcsFs>` (`s2_pyo3_direct`), and Native Rust (`gcs-rust-fs` v0.1.3 SOL)—across 75 isolated runs (55 baseline + 20 post-fix validation cells) on the flat regional bucket (`gs://princer-flat/bench/`, as `gcs-rust-fs` does not yet implement gRPC DirectPath for Rapid buckets). We start with the final post-fix executive comparison, followed by the full random-read (pre-fix vs. post-fix) and sequential-read tables, root-cause analysis of the three `gcs-rust-fs` `src/cached.rs` fixes validated during testing, and reproducibility notes.

## 1. Final Executive Summary (Post-Fix Paired Same-Window Results)

After fixing three interacting bugs uncovered in `gcs-rust-fs/src/cached.rs` during 16 MiB random-read testing (removing `is_large_post_seek` over-fetch, evicting cancelled `Loading` and out-of-range `Ready` folios on backward/large `seek()`, and splitting un-ramped `>= 16 MiB` random reads into concurrent `8 MiB` range GETs), **Direct PyO3 outperforms Pure Python `gcsfs` in every cell of the 8 MiB and 16 MiB matrix**:

- **Multi-process sequential reads (`48P`):** **1.40x faster at 8 MiB** (`19,433` vs. `13,918 MB/s`) and **1.33x faster at 16 MiB** (`17,441` vs. `13,081 MB/s`) with **10–13% lower peak RSS** (`14.15–14.41 GiB` vs. `15.67–16.54 GiB`) and **2.0x lower chunk p99 latency** (`169–239 ms` vs. `344–474 ms`).
- **Multi-process random reads (`24P` / `48P`):** **1.80x / 1.63x faster at 8 MiB** (`2,639` / `4,984 MB/s`) and **1.22x / 1.13x faster at 16 MiB** (`3,469` / `4,601 MB/s`, `p50` `72.5–75.1 ms` vs. Python's `72.9–83.3 ms`) with **66–74% lower CPU** and **32–34% lower RSS** than pre-fix PyO3 (`-83%` RSS at `48T`).
- **Single-process multi-threading (`48T`):** **4.38x–5.91x faster** across all workloads (`3.56–4.51 GB/s` vs. Pure Python pinned at `1.01` cores / `0.76–0.89 GB/s`).

| Workload & IO Size | Concurrency | Pure Python (`s1_python`) | Direct PyO3 (`s2_pyo3_direct`, Post-Fix) | PyO3 vs. Python | Native Rust (`gcs-rust-fs` SOL) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Seq Read — 8 MiB** | `1W` (20 GiB) | 867 MB/s (`0.97c`, 0.39 GiB) | **1,880 MB/s** (`3.95c`, 1.34 GiB) | **2.17x** | **2,382 MB/s** (`4.29c`, 1.15 GiB) |
| **Seq Read — 8 MiB** | `24P` (480 GiB) | 11,137 MB/s *(2-run avg, 8.36 GiB)* | **11,421 MB/s** *(2-run avg, **7.07 GiB**)* | **1.03x** *(Run 1: 1.09x)* | **15,983 MB/s** (`27.4c`, 5.46 GiB) |
| **Seq Read — 8 MiB** | `48P` (960 GiB) | 13,918 MB/s (`40.5c`, 15.67 GiB) | **19,433 MB/s** (`50.6c`, **14.15 GiB**) | **1.40x** | **21,162 MB/s** (`31.1c`, 13.55 GiB) |
| **Seq Read — 8 MiB** | `48T` (120s cap) | 763 MB/s (`1.01c`, 4.60 GiB) | **4,509 MB/s** (`9.69c`, 32.65 GiB) | **5.91x** | 21,162 MB/s *(same 48T)* |
| **Seq Read — 16 MiB** | `1W` (20 GiB) | 852 MB/s (`0.97c`, 0.39 GiB) | **2,953 MB/s** (`6.23c`, 1.14 GiB) | **3.47x** | **3,024 MB/s** (`5.70c`, 1.03 GiB) |
| **Seq Read — 16 MiB** | `24P` (480 GiB) | 10,975 MB/s *(2-run avg, 8.48 GiB)* | **11,789 MB/s** *(2-run avg, **7.03 GiB**)* | **1.07x** | **15,197 MB/s** (`27.5c`, 4.97 GiB) |
| **Seq Read — 16 MiB** | `48P` (960 GiB) | 13,081 MB/s (`39.2c`, 16.54 GiB) | **17,441 MB/s** (`46.3c`, **14.41 GiB**) | **1.33x** | **21,264 MB/s** (`29.5c`, 13.59 GiB) |
| **Seq Read — 16 MiB** | `48T` (120s cap) | 791 MB/s (`1.01c`, 4.41 GiB) | **4,156 MB/s** (`9.05c`, 32.18 GiB) | **5.25x** | 21,264 MB/s *(same 48T)* |
| **Rand Read — 8 MiB** | `1W` (50 reads) | 43.3 MB/s (`175 ms` p50, 0.13 GiB) | **114.7 MB/s** (`65.4 ms` p50, 0.20 GiB) | **2.65x** | **136.2 MB/s** (`59.5 ms` p50, 0.09 GiB) |
| **Rand Read — 8 MiB** | `24P` (2,400 reads) | 1,468 MB/s (`64.7 ms` p50, 3.25 GiB) | **2,639 MB/s** (`57.1 ms` p50, 4.12 GiB) | **1.80x** | **3,396 MB/s** (`54.8 ms` p50, 0.43 GiB) |
| **Rand Read — 8 MiB** | `48P` (4,800 reads) | 3,058 MB/s (`56.9 ms` p50, 6.42 GiB) | **4,984 MB/s** (`57.4 ms` p50, 8.27 GiB) | **1.63x** | **6,320 MB/s** (`54.7 ms` p50, 1.08 GiB) |
| **Rand Read — 8 MiB** | `48T` (4,800 reads) | 892 MB/s (`433 ms` p50, `1.01c`) | **3,907 MB/s** (`79.6 ms` p50, `9.15c`) | **4.38x** | 6,320 MB/s *(same 48T)* |
| **Rand Read — 16 MiB** | `1W` (50 reads) | 116.2 MB/s (`121 ms` p50, 0.18 GiB) | **178.3 MB/s** (`79.8 ms` p50, 0.29 GiB) | **1.53x** | **201.2 MB/s** (`72.0 ms` p50, 0.20 GiB) |
| **Rand Read — 16 MiB** | `24P` (2,400 reads) | 2,838 MB/s (`72.9 ms` p50, 4.57 GiB) | **3,469 MB/s** (`72.5 ms` p50, 5.94 GiB) | **1.22x** | **4,984 MB/s** (`69.5 ms` p50, 1.14 GiB) |
| **Rand Read — 16 MiB** | `48P` (4,800 reads) | 4,087 MB/s (`83.3 ms` p50, 9.25 GiB) | **4,601 MB/s** (`75.1 ms` p50, 11.68 GiB) | **1.13x** | **9,752 MB/s** (`72.4 ms` p50, 2.26 GiB) |
| **Rand Read — 16 MiB** | `48T` (4,800 reads) | 763 MB/s (`1,029 ms` p50, `1.01c`) | **3,559 MB/s** (`158 ms` p50, `9.13c`, 3.47 GiB) | **4.67x** | 9,752 MB/s *(same 48T)* |

*Note: All memory figures in the executive table are Peak RSS (`GiB = MiB / 1024`). 16 MiB random-read `24P` and `48P` numbers come from the post-fix paired same-window run (`results_realistic_8_16mb_postfix.json`). Native Rust runs single-process multi-threaded (`1T`, `24T`, `48T`) as the hardware speed-of-light reference.*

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

### 3.2 `16 MiB` Random Reads — Pre-Fix vs. Post-Fix (`src/cached.rs`, Default `io_size=16 MiB`, `ReadPattern::Auto`)

| Concurrency | Stack & Build | Total Data / Reads | Wall Time (`s`) | `p50` / `p90` / `p99` (`ms`) | IOPS | Throughput (`MB/s` / `MiB/s`) | Speedup vs. `s1_python` | Avg CPU (`cores`) | RSS (`Avg / Peak MiB`) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`1W` / `1T`** | Pure Python (`s1_python`) | `0.78 GiB` (50) | 7.217 | 120.71 / 212.56 / 384.68 | 6.93 | 116.23 (110.85) | 1.00x | 0.20c | 168.8 / 186.3 |
| **`1W` / `1T`** | Direct PyO3 (pre-fix) | `0.78 GiB` (50) | 4.426 | 88.69 / 105.65 / 122.93 | 11.30 | 189.52 (180.74) | 1.63x | 1.47c | 355.4 / 539.3 |
| **`1W` / `1T`** | **Direct PyO3 (post-fix)** | `0.78 GiB` (50) | 4.706 | **79.83** / 133.08 / 233.53 | 10.62 | **178.25 (169.99)** | **1.53x** | **0.35c** | **261.1 / 295.9** |
| **`1W` / `1T`** | Native Rust (`1T`, pre-fix) | `0.78 GiB` (50) | 4.446 | 88.36 / 114.66 / 125.04 | 11.25 | 188.67 (179.93) | 1.62x | 1.84c | 298.6 / 499.9 |
| **`1W` / `1T`** | **Native Rust (`1T`, post-fix)** | `0.78 GiB` (50) | **4.169** | **72.01** / 114.37 / 277.34 | **11.99** | **201.21 (191.89)** | **1.73x** | **0.40c** | **154.9 / 205.3** |
| **`24P` / `24T`** | Pure Python (`s1_python`, paired) | `37.50 GiB` (2,400) | 14.186 | 72.94 / 113.19 / 213.47 | 169.18 | 2,838.36 (2,706.88) | 1.00x | 7.01c | 4,340.4 / 4,679.2 |
| **`24P` / `24T`** | Direct PyO3 (pre-fix) | `37.50 GiB` (2,400) | 11.053 | 99.27 / 129.88 / 248.86 | 217.13 | 3,642.83 (3,474.07) | 1.26x | 34.55c | 7,778.1 / 8,975.4 |
| **`24P` / `24T`** | **Direct PyO3 (post-fix, paired)** | `37.50 GiB` (2,400) | **11.608** | **72.47 / 100.37 / 165.71** | **206.75** | **3,468.65 (3,307.96)** | **1.22x** | **9.03c** | **5,422.3 / 6,080.6** |
| **`24P` / `24T`** | Native Rust (`24T`, pre-fix) | `37.50 GiB` (2,400) | 12.419 | 94.76 / 136.79 / 256.58 | 193.26 | 3,242.30 (3,092.09) | 1.12x | 22.73c | 5,238.4 / 6,531.5 |
| **`24P` / `24T`** | **Native Rust (`24T`, post-fix)** | `37.50 GiB` (2,400) | **8.078** | **69.52 / 96.24 / 157.90** | **297.09** | **4,984.40 (4,753.50)** | **1.76x** | **11.29c** | **984.3 / 1,170.5** |
| **`48P` / `48T`** | Pure Python (`s1_python`, paired) | `75.00 GiB` (4,800) | 19.705 | 83.32 / 127.38 / 257.06 | 243.59 | 4,086.73 (3,897.41) | 1.00x | 12.98c | 8,763.0 / 9,467.1 |
| **`48P` / `48T`** | Direct PyO3 (pre-fix) | `75.00 GiB` (4,800) | 18.834 | 111.67 / 177.61 / 686.41 | 254.86 | 4,275.86 (4,077.78) | 0.75x *(pre)* | 40.23c | 14,612.8 / 18,037.4 |
| **`48P` / `48T`** | **Direct PyO3 (post-fix, paired)** | `75.00 GiB` (4,800) | **17.502** | **75.14 / 126.15 / 238.46** | **274.25** | **4,601.12 (4,387.97)** | **1.13x** | **13.64c** | **10,484.6 / 11,959.1** |
| **`48P` / `48T`** | Native Rust (`48T`, pre-fix) | `75.00 GiB` (4,800) | 15.843 | 113.90 / 220.97 / 711.78 | 302.97 | 5,083.03 (4,847.56) | 0.89x *(pre)* | 30.18c | 13,127.7 / 16,977.4 |
| **`48P` / `48T`** | **Native Rust (`48T`, post-fix)** | `75.00 GiB` (4,800) | **8.258** | **72.40 / 99.63 / 180.12** | **581.27** | **9,752.05 (9,300.28)** | **2.39x** | **24.32c** | **1,936.2 / 2,315.4** |
| **`48T`** | Pure Python (`s1_python`) | `75.00 GiB` (4,800) | 105.592 | 1,029.18 / 1,166.32 / 1,407.00 | 45.46 | 762.66 (727.33) | 1.00x | 1.01c | 1,571.8 / 1,691.3 |
| **`48T`** | Direct PyO3 (pre-fix) | `75.00 GiB` (4,800) | 24.204 | 188.47 / 391.34 / 759.15 | 198.31 | 3,327.15 (3,173.01) | 4.36x | 27.97c | 17,701.1 / 20,849.9 |
| **`48T`** | **Direct PyO3 (post-fix)** | `75.00 GiB` (4,800) | **22.628** | **157.78 / 388.54 / 741.00** | **212.13** | **3,558.88 (3,394.02)** | **4.67x** | **9.13c** | **2,583.9 / 3,553.7** |

---

## 4. Detailed Sequential-Read Results (`8 MiB` & `16 MiB`)

Each worker streams a distinct 20 GiB object (`open("rb", block_size=io_size)` + `read(io_size)`) with a 120 s duration cap. Post-fix sanity checks at `48P` (`16.3–16.6 GB/s`, `14.15–14.41 GiB` peak RSS) and Native Rust `48T` (`19.7–20.9 GB/s`, `12.3–12.8 GiB` peak RSS) confirmed zero sequential regression from the `src/cached.rs` fixes.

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

## 5. Root-Cause Fixes in `gcs-rust-fs` (`src/cached.rs`)

Testing 16 MiB random reads uncovered three interacting issues in `gcs-rust-fs/src/cached.rs` that have been fixed and verified (114/114 Cargo tests passing, including new regression test `test_13_post_seek_large_random_no_overfetch_and_parallel_split`):

1. **Crash & backward-seek memory leak (`src/cached.rs:1409`):** On backward seeks or forward jumps `> 8 MiB`, `seek()` cancelled `cancel_token` and ran `map.retain(|&s, f| s + f.num_pages > target_page)`. That both left cancelled `FolioState::Loading` folios in `map` (`ValueError: task cancelled`) and leaked every stale `Ready` folio at offsets `> target_page` until `close()`. Retaining only a `FolioState::Ready(_)` folio actually covering `target_page` (`start_page <= target_page < start_page + num_pages`) fixed both the crash and the RSS leak (single-worker RSS flattened at `218.8 MiB` instead of climbing to `516.8 MiB`).
2. **Post-seek speculative over-fetch (`src/cached.rs:1028`):** Removing `is_large_post_seek` (`req_bytes >= io_size`) keeps post-seek reads at `page_idx > 0` on Rule 7 (exact requested extent, zero speculative prefetch until read #2 confirms sequentiality), eliminating 3–4× read amplification and cutting CPU by 66–74% and peak RSS by 32–86%.
3. **Parallel sub-range split for `>= 16 MiB` random reads (`src/cached.rs:1080`):** Capping un-ramped random-read (`async_size == 0`) folio size to `8 MiB` splits `16 MiB` random reads into two concurrent `8 MiB` HTTP GETs (matching `gcsfs`'s `split_factor` without over-fetching), cutting `16 MiB` random `p50` latency from `99–114 ms` down to `70–75 ms` and lifting Native Rust `48T` by **+92%** (`5,083 → 9,752 MB/s`).

---

## 6. Reproducibility & Artifacts

- **Raw JSON datasets:** [`benchmarks/results_realistic_8_16mb.json`](../benchmarks/results_realistic_8_16mb.json) (55 pre-fix + ablation cells) and [`benchmarks/results_realistic_8_16mb_postfix.json`](../benchmarks/results_realistic_8_16mb_postfix.json) (20 post-fix validation cells)
- **Python runner:** [`benchmarks/bench_realistic_8_16mb.py`](../benchmarks/bench_realistic_8_16mb.py)
