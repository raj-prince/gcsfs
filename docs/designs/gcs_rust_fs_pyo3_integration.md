# gcsfs Integration with gcs-rust-fs via PyO3 Native Binding

*   **Author:** Prince Kumar (@princer)
*   **Status:** Draft
*   **Date:** 2026-11-30

--------------------------------------------------------------------------------

## Overview

This document provides the as-built integration design for binding gcsfs to the Rust gcs-rust-fs library (v0.1.1) through a native PyO3 extension module (`gcs_rust_fs_py`), as implemented and benchmarked in PR #9 (`raj-prince/gcsfs#9`, branch `gcsfs_gron` at commit `47b9955`), together with a production gap register capturing the architectural constraints that must be resolved before upstreaming. We start with the Python execution bottlenecks and integration goals, followed by the Critical User Journeys and the PyO3 FFI, runtime, and GCSFile delegation architecture, after which we document rejected integration alternatives, non-functional constraints, the production gap register, and the file-level implementation inventory.

The background work spans three earlier artifacts on the `gcsfs_gron` branch: the initial v0.1.0 PoC writeup ([`docs/gcs_rust_fs_poc.md`](../gcs_rust_fs_poc.md)), the four-stack 20 GiB benchmark design plan ([`four_stack_20gb_benchmark_plan.md`](./four_stack_20gb_benchmark_plan.md)), and the full benchmark report ([`docs/four_stack_20gb_benchmark_report.md`](../four_stack_20gb_benchmark_report.md)). PR #9 validates an opt-in native execution path (`use_rust_fs=True`) covering `info`, `cat_file`, `pipe_file`, `simple_upload`, and stateful `open` handles (`GCSFile`) in two PyO3 topologies: in-process `CachedFs<GcsFs>` and out-of-process `RemoteFs` over Unix Domain Sockets (UDS). Upstream packaging, full credential forwarding, fork safety, bucket-layout coexistence, and remaining filesystem mutations (`ls`, `find`, `rm`, `cp_file`, `mv`) are explicitly out of scope for the as-built binding and tracked in the production gap register.

## The Problem

In standard gcsfs, callers interact with a synchronous Python filesystem interface (`GCSFileSystem` and `GCSFile`) layered over an `asyncio` and `aiohttp` implementation. Every synchronous call bridges from the caller thread onto a single background `fsspecIO` event-loop thread via `fsspec.asyn.sync` and `asyncio.run_coroutine_threadsafe`. Under high-throughput AI/ML data loading and checkpointing workloads, this architecture creates three measurable bottlenecks:

1.  **Single-thread event-loop serialization**: All Python threads in a process funnel through one `fsspecIO` loop thread and one Python GIL. On a `c4-standard-192` VM reading `20 GiB` objects from a co-located regional bucket (`US-WEST4`, HTTP/JSON), pure Python gcsfs achieves `774.43 MB/s` with `1` worker (`0.96` CPU cores) and degrades to `655.74 MB/s` at `24` threads and `647.16 MB/s` at `48` threads because CPU utilization remains pinned at `1.01` cores.
2.  **Cross-thread scheduling and double-buffering overhead**: Routing synchronous calls through `fsspecIO` into an external async runtime adds four cross-thread wakeups and three GIL acquisitions per operation. At the file-handle layer, `AbstractBufferedFile` buffers reads and writes in Python even when an underlying native client already manages adaptive readahead and multipart upload buffering, duplicating both memory copies and control-plane `info()` RPCs on `open()`.
3.  **High per-worker CPU and memory cost at multi-process scale**: Scaling around the GIL with multi-processing (`24P` and `48P`) forces pure Python gcsfs to maintain independent `aiohttp` pools, Python prefetcher state, and interpreter heaps per process (`15.59 GiB` peak RSS at `48P` for `16,631.72 MB/s`), leaving a throughput gap relative to the `20.98 GB/s` host NIC ceiling demonstrated by native Rust (`gcs-rust-fs`).

Callers need to keep the existing `GCSFileSystem` and `GCSFile` API unchanged while offloading HTTP connection pooling, drop-behind readahead, streaming uploads, and concurrent I/O execution to `gcs-rust-fs` through a thin PyO3 native extension.

## Goals

The as-built PyO3 integration in PR #9 targets five concrete objectives:

*   **Preserve the caller-facing `GCSFileSystem` and `GCSFile` contract behind an opt-in flag**: Route `info`, `cat_file`, `pipe_file`, `simple_upload`, and stateful `open()` (`read`, `seek`, `tell`, `write`, `flush`, `close`, `discard`) through `gcs_rust_fs_py` when `use_rust_fs=True` (or `GCSFS_USE_RUST_FS=1`) without changing application code or breaking default pure-Python behavior when disabled.
*   **Eliminate `fsspecIO` thread hops and Python double-buffering on the synchronous fast path**: Release the Python GIL immediately via `py.detach()` and drive Tokio directly with `runtime.block_on(...)`, keeping `fs._loop` uninitialized (`None`) across filesystem construction, metadata lookup, one-shot reads/writes, and `GCSFile` open/read/seek/write/close lifecycles.
*   **Support both in-process and shared-sidecar PyO3 topologies through one extension module**: Expose a single `gcs_rust_fs_py` API backed by either in-process `CachedFs<GcsFs>` (Mode 1 drop-behind readahead, default 48-client HTTP pool) or `RemoteFs` over a Unix Domain Socket pool (`rust_uds_path`, default 16 channels) connected to a shared `gcsfs-sidecar` daemon.
*   **Match native Rust I/O scaling and cut client resource overhead**: Reach at least `3 GB/s` on single-worker `20 GiB` sequential reads (`3,425.15 MB/s` measured, `4.42x` over pure Python), scale multi-threaded single-process reads above `5 GB/s` (`5,745.57 MB/s` at `24T`, `8.76x` over pure Python), and saturate the `20 GB/s` NIC in multi-process runs (`20,257.41 MB/s` Direct and `20,420.30 MB/s` UDS `RemoteFs` at `48P`) with lower client RSS than pure Python gcsfs (`14.56 GiB` Direct and `8.57 GiB` client RSS for UDS `RemoteFs` vs. `15.59 GiB` pure Python).
*   **Document all productionization gaps honestly**: Record every shortcut in the PR #9 PoC (credential propagation, fork safety, bucket-layout bypass, read-side GIL copy, cache coherence, consistency checks, and packaging) so upstream productionization has an unambiguous checklist.

## Non-Goals

The following capabilities are explicitly out of scope for the PR #9 as-built PyO3 binding and are not designed for implementation in this document:

*   **Full `GCSFileSystem` API parity**: Directory listing and tree operations (`ls`, `find`, `glob`, `du`), mutations (`rm`, `cp_file`, `mv`, `mkdir`, `rmdir`, `touch`), and extended attributes (`getxattr`, `setxattr`) remain on the existing Python `aiohttp` / gRPC paths.
*   **Credential and HTTP client option forwarding**: Passing `GCSFileSystem`'s Python `token`, `google.auth.credentials.Credentials`, `project`, `requester_pays`, `session_kwargs` proxy settings, or custom `timeout` values into `gcs-rust-fs` is not implemented; the Rust backend initializes credentials via `GcsFs::builder().from_env()`.
*   **Zonal (Rapid), Rapid Cache Ultra (RCU), and Hierarchical Namespace (HNS) coexistence**: Routing Zonal or RCU buckets to `ZonalFile`/MRD or preserving HNS directory semantics while `use_rust_fs=True` is out of scope; `ExtendedGcsFileSystem` currently short-circuits bucket-layout lookup when `use_rust_fs=True`.
*   **Arbitrary generation preconditions (`if_generation_match > 0`)**: Only `WriteMode::Overwrite` (`None`) and `WriteMode::Create` (`0`) are supported because `gcs-rust-fs` v0.1.1 does not expose arbitrary generation match preconditions on `WriteOptions`.
*   **Upstream wheel packaging and PyPI release mechanics**: Building manylinux/macOS wheels, publishing `gcs-rust-fs` to crates.io instead of using a local path dependency, and deciding whether `gcs_rust_fs_py` ships as an optional extra or separate package are deferred to a follow-up packaging design.
*   **Pure-Python `grpc.aio` UDS backend (`gcsfs/uds_grpc_backend.py`)**: Although PR #9 includes `use_uds_grpc=True` as a benchmark comparator (Scenario 3), this document focuses on the PyO3 native binding (`gcs_rust_fs_py` and `gcsfs/rust_backend.py`) and references the Python `grpc.aio` client only in the Alternatives Considered comparison.

## Open Questions

The items below represent unresolved production gaps in the as-built PR #9 binding that remain open for future upstreaming decisions:

*   **Question 1 (Credential and client-config bridging)**: How should `GCSFileSystem` pass Python `google.auth` credentials (including refreshable tokens, anonymous access, service account dicts, and custom projects) across PyO3 into `gcs-rust-fs`, and what cache key should replace the process-global `(transport, endpoint, uds_path)` key in `FS_CACHE` so distinct filesystem instances do not share credentials?
*   **Question 2 (`os.fork()` safety for the Tokio runtime)**: `#[pymodule] fn gcs_rust_fs_py` currently calls `init_runtime()` eagerly at Python import time, spawning 32 Tokio worker threads that deadlock if the caller forks afterwards. Should production builds defer Tokio initialization until first use, register `os.register_at_fork` cleanup hooks, or expose an explicit per-PID runtime guard?
*   **Question 3 (Zero-copy read handoff across PyO3)**: Writes avoid GIL-held copies via `PyBackedBytes` and `Bytes::from_owner`, but reads still call `PyBytes::new(py, &data)`, copying up to `8 MiB` under the GIL and capping single-process `24T`/`48T` throughput at ~5.6–5.7 GB/s. Should `RustGcsFile` add `readinto(memoryview)` or return a Python buffer-protocol wrapper over `bytes::Bytes` to eliminate read-side GIL copies?
*   **Question 4 (`ExtendedGcsFileSystem` bucket-layout routing)**: How should `use_rust_fs=True` coexist with Zonal (Rapid), RCU, and HNS buckets without re-introducing a `fsspecIO` hop in `ExtendedGcsFileSystem._open` or silently downgrading specialized buckets to `STANDARD / NON_HIERARCHICAL`?
*   **Question 5 (Dual metadata cache coherence and server-side write metadata)**: Should `CachedFs` `DirCache` be disabled when `gcsfs.dircache` is active (avoiding stale entries after Python-side `rm`/`mv`/`cp_file`), and can `gcs-rust-fs` return the server-assigned `ObjectStat` (`generation`, `md5Hash`, `crc32c`) from `pipe_file` and `File::close()` so gcsfs stops synthesizing local hashes and discarding `GCSFile.checker` state?
*   **Question 6 (`GCSFS_USE_RUST_FS=1` env-var loop bypass and `GCSFile` pickling)**: In PR #9, `GCSFileSystem.__init__` computes `bypass_async_loop` from the `use_rust_fs` argument before checking `os.environ.get("GCSFS_USE_RUST_FS")`, so env-only opt-in still spawns `fsspecIO`. In addition, `GCSFile` pickling (`__getstate__`/`__setstate__`) and `GCSFile.discard()` do not preserve or abort `_rust_file`. Should these fixes land in PR #9 or in the follow-up productionization PR?
*   **Question 7 (Crate dependency and wheel packaging)**: How should `rust/gcs_rust_fs_py/Cargo.toml` decouple from the local path dependency (`/home/princer_google_com/dev/gcs-rust-fs`) and distribute prebuilt PyO3 wheels alongside pure-Python `gcsfs` (`hatchling`)?

## Critical User Journeys (CUJs)

### CUJ 1: Direct In-Process Sequential Read (`open` + `read`) Without Starting `fsspecIO`

*   **Given**: A `GCSFileSystem(use_rust_fs=True, rust_transport="http", cache_timeout=0)` instance with `gcs_rust_fs_py` installed and valid ambient GCP credentials (ADC or GCE metadata server) targeting a regional GCS bucket.
*   **When**: The caller opens a `20 GiB` object via `with fs.open(path, "rb") as f:` and reads sequential `8 MiB` chunks until EOF (`f.read(8 * 1024 * 1024)`).
*   **Then**: `fs._loop` remains `None` for the entire lifecycle; `open()` performs a single metadata RPC and seeds `GCSFile._details` and `size` without a duplicate `fs.info()` call; each `read()` releases the GIL via `py.detach()`, pulls prefetched bytes from `CachedFs<GcsFs>` Mode 1 drop-behind readahead, and returns `bytes` at `~3.4 GB/s` single-worker or `~20.3 GB/s` across `48` spawned processes.

### CUJ 2: Random-Access Read (`open` + `seek` + `read`) Without Readahead Amplification

*   **Given**: An open `GCSFile` in `"rb"` mode backed by `RustGcsFile` (`use_rust_fs=True`) over a large object.
*   **When**: The caller executes non-sequential `f.seek(offset, whence)` followed by `f.read(1048576)` (`1 MiB`) and queries `f.tell()`.
*   **Then**: `seek()` forwards `SeekFrom` into the Rust `File` handle under `py.detach()`, resetting internal readahead/stream state and updating the atomic cursor; `tell()` returns the updated byte offset without acquiring the Tokio mutex; and `read(1 MiB)` fetches the exact requested range without amplifying to a `16 MiB` readahead folio.

### CUJ 3: One-Shot and Streaming Writes (`pipe_file` and `open("wb")` / `open("xb")`)

*   **Given**: A `GCSFileSystem(use_rust_fs=True, rust_transport="http")` instance and an in-memory `bytes` payload (for example, a `200 MiB` checkpoint or multi-chunk stream).
*   **When**: The caller invokes `fs.pipe_file(path, payload, mode="create")` or writes chunks through `with fs.open(path, "wb", content_type=..., metadata=...) as f: f.write(chunk)`.
*   **Then**: `PyBackedBytes` transfers a zero-copy `Bytes::from_owner(data)` slice across the FFI boundary without allocating or copying the payload under the GIL; `mode="create"` or `if_generation_match=0` maps to `WriteMode::Create` and raises `FileExistsError` on conflict; and `close()` or `pipe_file()` commits the object and invalidates the Python directory cache synchronously without starting `fsspecIO`.

### CUJ 4: Uncached Metadata Lookup (`info`) and Error Translation

*   **Given**: A `GCSFileSystem(use_rust_fs=True, cache_timeout=0)` instance querying existing files, virtual directory prefixes, and missing paths.
*   **When**: The caller invokes `fs.info(path)` (or `await fs._info(path)` in async mode).
*   **Then**: `cache_timeout == 0` propagates `uncached=True` to `gcs_rust_fs_py`, bypassing `CachedFs` `DirCache` to execute a live `GcsFs::info` lookup; file and directory entries map to gcsfs dictionary keys (`name`, `bucket`, `type`, `size`, `generation`, `metageneration`, `storageClass`, `crc32c`, `md5Hash`, `metadata`, `mtime`, `ctime`); and `ErrorKind::NotFound` translates to Python `FileNotFoundError`.

### CUJ 5: Shared Out-of-Process Sidecar Access via PyO3 `RemoteFs` (`rust_uds_path`)

*   **Given**: A running `gcsfs-sidecar` daemon listening on a Unix Domain Socket (e.g., `/tmp/gcsfs-sidecar-bench.sock`) and multiple spawned Python worker processes (`24P` or `48P`) initialized with `GCSFileSystem(use_rust_fs=True, rust_uds_path="/tmp/gcsfs-sidecar-bench.sock")`.
*   **When**: All worker processes concurrently execute `info`, `cat_file`, `pipe_file`, and `open` reads/writes.
*   **Then**: Each worker reuses the exact same `gcsfs/rust_backend.py` and `gcs_rust_fs_py` entry points, dispatches to `RustBackend::RemoteUds(Arc<RemoteFs>)` over a pooled 16-channel UDS client with `fs._loop is None`, shares the sidecar's centralized GCS HTTP pool and readahead engine, and holds per-worker client RSS to `~179–187 MiB` while reaching `20,420.30 MB/s` aggregate read throughput at `48P`.

## Technical Plan (Architecture)

### 1. System Topology and Component Boundaries

The PyO3 integration treats `GCSFileSystem` and `GCSFile` like a thin virtual filesystem (VFS) facade: instead of buffering file bytes in Python's `AbstractBufferedFile` and funneling calls through `fsspec`'s background `asyncio` thread (`fsspecIO`), opt-in callers delegate supported operations directly across an in-process C-ABI extension (`gcs_rust_fs_py`) into a multi-threaded Rust Tokio runtime backed by `gcs-rust-fs` v0.1.1.

```mermaid
flowchart LR
    subgraph PyLayer["Python Layer (gcsfs)"]
        Caller["Caller (info / cat_file / pipe_file / open)"]
        ExtFS["ExtendedGcsFileSystem & GCSFileSystem (core.py, extended_gcsfs.py)"]
        FileObj["GCSFile (cache_type=none, _rust_file)"]
        Adapter["Python Adapter (rust_backend.py)"]
        Legacy["Python aiohttp / fsspecIO (ls, find, rm, cp_file, mv)"]
    end

    subgraph PyO3Layer["PyO3 Native Extension (gcs_rust_fs_py / lib.rs)"]
        SyncAPI["Direct Sync FFI (py.detach + runtime.block_on)"]
        AsyncAPI["Async FFI (pyo3-async-runtimes future_into_py)"]
        Handle["RustGcsFile (Arc AsyncMutex Box dyn File + AtomicU64 pos)"]
        Cache["Process-Global FS_CACHE (transport, endpoint, uds_path)"]
    end

    subgraph RustLayer["gcs-rust-fs v0.1.1 Backends"]
        Direct["RustBackend::Direct (CachedFs of GcsFs, Mode 1 Readahead, 48 HTTP Pool)"]
        Remote["RustBackend::RemoteUds (RemoteFs, 16 UDS Channels)"]
        Sidecar["Shared gcsfs-sidecar Daemon (CachedFs of GcsFs)"]
    end

    GCS[("Google Cloud Storage (HTTP/JSON + StorageControl gRPC)")]

    Caller --> ExtFS
    ExtFS -->|"use_rust_fs=True (sync fast path)"| Adapter
    ExtFS -->|"open() -> GCSFile"| FileObj
    FileObj -->|"read / seek / tell / write / flush / close"| Handle
    ExtFS -->|"unmigrated ops"| Legacy
    Adapter -->|"asynchronous=False"| SyncAPI
    Adapter -->|"asynchronous=True"| AsyncAPI
    SyncAPI --> Cache
    AsyncAPI --> Cache
    Handle --> Cache
    Cache -->|"uds_path is None"| Direct
    Cache -->|"uds_path is Some"| Remote
    Direct --> GCS
    Remote -->|"Unix Domain Socket"| Sidecar
    Sidecar --> GCS
    Legacy --> GCS
```

To ground the full call flow with a concrete example, consider a Python data loader opening a `20 GiB` shard with `fs = GCSFileSystem(use_rust_fs=True, rust_transport="http", cache_timeout=0)` and streaming `8 MiB` reads:

1.  `GCSFileSystem.__init__` detects `use_rust_fs=True`, prevents `AsyncFileSystem` from initializing `self._loop`, and rebinds `self.info`, `self.cat_file`, and `self.pipe_file` to `_direct_*_sync` methods right after `bind_gcs_sync_methods(self)`.
2.  `fs.open(path, "rb")` enters `ExtendedGcsFileSystem._open`, which skips `_sync_lookup_bucket_layout` and constructs `GCSFile` directly.
3.  `GCSFile.__init__` forces `cache_type = "none"`, opens `self._rust_file` via `RustGcsFile.open_sync` before calling `super().__init__()`, extracts the `Entry` metadata cached during open (`rust_file_info`), passes `size` into `super().__init__()`, and restores `self._details` so `AbstractBufferedFile` does not issue a second `info()` RPC.
4.  Each `f.read(8 * 1024 * 1024)` calls `self._rust_file.read(8388608)`. Inside `lib.rs`, `py.detach()` releases the Python GIL and blocks the calling OS thread on Tokio's runtime while `CachedFs<GcsFs>` serves bytes from its Mode 1 drop-behind readahead folios (or `RemoteFs` streams frames from `gcsfs-sidecar`). Once the `Bytes` slice is ready, `lib.rs` updates the atomic cursor (`pos`), re-acquires the GIL, and copies the slice into a Python `PyBytes` object.
5.  `f.close()` calls `rust_file.close()` directly inside `_close_impl()`, marks `self.forced = True` and `self.closed = True`, and returns without invoking `super().close()` or checking `self.gcsfs.loop`. Across the entire lifecycle, `fs._loop` remains `None`.

### 2. PyO3 Native Extension (`rust/gcs_rust_fs_py`)

#### Crate Packaging and Runtime Initialization

The native extension is compiled as a `cdylib` crate (`gcs_rust_fs_py` v0.1.1) using `maturin>=1.7,<2.0` (`rust/gcs_rust_fs_py/pyproject.toml`) targeting Python `>=3.10`. Its Cargo dependencies (`rust/gcs_rust_fs_py/Cargo.toml`) are `pyo3 = "0.29"` (`extension-module`), `pyo3-async-runtimes = "0.29"` (`tokio-runtime`), `tokio = "1"` (`rt-multi-thread`, `sync`), `bytes = "1"`, and `gcs-rust-fs = { version = "0.1.1", path = "/home/princer_google_com/dev/gcs-rust-fs" }`.

When Python imports `gcs_rust_fs_py`, `#[pymodule] fn gcs_rust_fs_py` invokes `init_runtime()`, which builds a multi-threaded Tokio runtime with `enable_all()` and `GCSFS_RUST_WORKER_THREADS` workers (default `32`) and registers it globally via `pyo3_async_runtimes::tokio::init(builder)`. The module exports six top-level functions (`info`, `info_async`, `cat_file`, `cat_file_async`, `pipe_file`, `pipe_file_async`) and one stateful class (`RustGcsFile`).

#### Dual Execution Surfaces: Direct Sync (`py.detach`) vs. Async Bridge (`future_into_py`)

Standard `gcsfs` synchronous methods normally route through `fsspec.asyn.sync`, which submits a coroutine to the single `fsspecIO` background loop thread. In the v0.1.0 PoC, pairing `fsspecIO` with `pyo3_async_runtimes::tokio::future_into_py` produced a double event-loop hop (`Caller -> fsspecIO -> Tokio -> fsspecIO -> Caller`, four cross-thread wakeups and three GIL acquisitions per call).

PR #9 resolves this by splitting entry points into two explicit surfaces:

*   **Direct synchronous surface (`info`, `cat_file`, `pipe_file`, and all `RustGcsFile` I/O methods)**: Releases the GIL immediately via `py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(...))`. Caller OS threads block inside Tokio directly without touching `fsspecIO`, allowing up to `N` Python threads to enter Rust and issue concurrent I/O in parallel.
*   **Async coroutine surface (`info_async`, `cat_file_async`, `pipe_file_async`)**: Wraps Tokio futures with `pyo3_async_runtimes::tokio::future_into_py(py, async move { ... })` for callers using `GCSFileSystem(asynchronous=True)` or fallback paths like `simple_upload` and `cat_file(..., concurrency > 1)`. The GIL is re-acquired via `Python::attach` only at completion to construct the returned `PyDict` or `PyBytes`.

#### Dual-Mode `RustBackend` and Process-Global `FS_CACHE`

`lib.rs` abstracts over in-process and sidecar topologies through an internal enum:

```text
enum RustBackend {
    Direct(Arc<CachedFs<GcsFs>>),
    RemoteUds(Arc<RemoteFs>),
}
```

Backends are cached process-wide in `FS_CACHE: StdMutex<Option<HashMap<CacheKey, RustBackend>>>` where `CacheKey = (transport, endpoint, uds_path)`. On each operation, `get_backend(transport, endpoint, uds_path)` resolves the backend in strict precedence order:

1.  **Remote UDS mode (Scenario 4)**: If `uds_path` or `GCSFS_RUST_UDS_PATH` is non-empty, `get_backend` looks up `("uds", "", sock_path)` in `FS_CACHE`. On miss, it drops the mutex lock, connects via `RemoteFs::connect_uds_with_pool_size(&sock_path, uds_pool_size())`, re-acquires the lock, and caches `RustBackend::RemoteUds(Arc::new(remote))`.
2.  **Direct in-process mode (Scenario 2)**: Otherwise, `transport` normalizes `"http"`, `"json"`, or `"rest"` (case-insensitive) to `Transport::Http` and defaults all other values to `Transport::Grpc`. `endpoint` falls back to `STORAGE_EMULATOR_HOST`, discarding empty values and the default `"https://storage.googleapis.com"`. On cache miss for `(trans_str, resolved_endpoint, "")`, `get_backend` builds `GcsFs::builder().from_env()`, applies `transport`, `http_pool_size(http_pool_size())`, and optional `endpoint`, wraps the client in `CachedFs::new(gcs, build_cache_config())`, and caches `RustBackend::Direct(Arc::new(cached))`.

On `RustBackend::Direct`, `info(path, uncached=true)` calls `cached.inner().info(path)` directly to bypass `CachedFs`'s internal `DirCache` while keeping Mode 1 readahead active for file reads. On `RustBackend::RemoteUds`, `uncached` is ignored client-side because cache policy is controlled by the `gcsfs-sidecar` daemon flags. Because `FS_CACHE`'s mutex is released across the async `.build().await` / `.connect_uds_with_pool_size().await` calls, cold concurrent startup from multiple threads may briefly construct duplicate clients, with the last inserter winning while earlier `Arc` handles remain safely valid until dropped.

#### Tunable Runtime and Readahead Constants

| Constant | Description | Default value |
| :--- | :--- | :--- |
| `GCSFS_USE_RUST_FS` | Enables the PyO3 Rust backend on `GCSFileSystem` when `"1"` | `"0"` (disabled) |
| `GCSFS_RUST_UDS_PATH` | Unix Domain Socket path selecting `RustBackend::RemoteUds` | None (Direct mode) |
| `GCSFS_RUST_WORKER_THREADS` | Tokio multi-threaded runtime worker count initialized on import | `32` |
| `GCS_RUST_FS_HTTP_POOL_SIZE` | Striped GCS HTTP client count inside `GcsFs` (Direct mode) | `48` |
| `GCS_RUST_FS_UDS_POOL_SIZE` | Pooled HTTP/2 channels opened by `RemoteFs` to `gcsfs-sidecar` | `16` |
| `GCS_RUST_FS_RA_IO_SIZE_MB` | `ReadaheadConfig.io_size` and `max_folio_size` (MiB) | `16` (`16 MiB`) |
| `GCS_RUST_FS_RA_MAX_READAHEAD_MB` | `ReadaheadConfig.max_readahead` per open read handle (MiB) | `256` (`256 MiB`) |
| `GCS_RUST_FS_RA_MAX_INFLIGHT` | Maximum concurrent background prefetch tasks per handle | `24` |

`build_cache_config()` additionally fixes `page_size = 256 KiB`, `max_inflight_bytes = 4 GiB`, and `cache = None` (Mode 1 drop-behind readahead without cross-handle data caching).

### 3. Buffer Semantics, Schema Normalization, and Error Mapping

#### Zero-Copy Writes vs. GIL-Held Read Copies

*   **Writes (`pipe_file`, `pipe_file_async`, `RustGcsFile::write`)**: All write functions take `data: PyBackedBytes` and construct `Bytes::from_owner(data)` before releasing the GIL. `PyBackedBytes` holds a reference-counted pointer to the underlying Python `bytes` object without allocating a `Vec<u8>` or copying bytes under the GIL. When the async upload finishes and drops the `Bytes` handle, `PyBackedBytes` decrements the Python reference count. In `rust_backend.py`, non-`bytes` inputs (`bytearray` or `memoryview`) are coerced via `bytes(data)` before crossing FFI.
*   **Reads (`cat_file`, `cat_file_async`, `RustGcsFile::read`, `RustGcsFile::read_range`)**: After Tokio completes the read and returns a Rust `bytes::Bytes`, `lib.rs` re-acquires the GIL and invokes `PyBytes::new(py, &data)`. This allocates a new Python `bytes` object and performs a `memcpy` of up to `8 MiB` while holding the GIL. That single-process GIL serialization is the exact ceiling limiting `24T` and `48T` single-process PyO3 reads to `~5.6–5.7 GB/s` compared to `20.26–20.42 GB/s` across `48P` processes.

#### Path Generation Formatting and Metadata Translation

`format_path_with_generation(path, generation)` appends `#{generation}` whenever a non-empty `generation` argument is provided and `path` does not already contain `#`.

`entry_to_py_dict` in `lib.rs` converts `gcs_rust_fs::Entry` and `ObjectStat` into a Python `dict` matching `gcsfs`'s camelCase metadata contract, after which `_finalize_info_dict` in `gcsfs/rust_backend.py` parses `mtime` and `ctime` timestamps via `fs._parse_timestamp(...)`:

| `gcs-rust-fs` Source Field | `gcsfs` Dict Key | Encoding / Transform |
| :--- | :--- | :--- |
| `entry.path` / `entry.size` | `name`, `size` | UTF-8 string, `u64` integer |
| `EntryKind::Directory` | `type`, `storageClass`, `bucket` | `"directory"`, `"DIRECTORY"`, prefix before first `/` |
| `EntryKind::File` + `stat.bucket` | `type`, `bucket` | `"file"`, `stat.bucket` (or prefix before `/` if empty) |
| `stat.generation`, `stat.metageneration` | `generation`, `metageneration` | Decimal string (`to_string()`) |
| `stat.content_type`, `content_encoding`, `cache_control`, `content_disposition`, `content_language` | `contentType`, `contentEncoding`, `cacheControl`, `contentDisposition`, `contentLanguage` | Omitted if empty / `None` |
| `stat.storage_class`, `stat.etag`, `stat.kms_key`, `stat.component_count` | `storageClass`, `etag`, `kmsKeyName`, `componentCount` | Omitted if empty / `None` |
| `stat.crc32c_base64()`, `stat.md5_hash` | `crc32c`, `md5Hash` | Base64 string, omitted if `None` |
| `stat.time_created`, `stat.updated`, `stat.custom_time` | `timeCreated`, `updated`, `customTime` | RFC 3339 string; Python adds `ctime` and `mtime` `datetime` |
| `stat.metadata` | `metadata` | `dict[str, str]`, omitted if empty |

#### Error Translation (`to_py_err`)

| `gcs_rust_fs::ErrorKind` | Python Exception |
| :--- | :--- |
| `NotFound` | `FileNotFoundError` |
| `PermissionDenied`, `Unauthenticated` | `PermissionError` |
| `IsADirectory` / `NotADirectory` | `IsADirectoryError` / `NotADirectoryError` |
| `AlreadyExists` | `FileExistsError` |
| `InvalidPath`, `InvalidRange`, `InvalidConfig`, `Closed` | `ValueError` |
| `Unsupported` | `NotImplementedError` |
| `Timeout` | `TimeoutError` |
| Any other error kind | `IOError` (`OSError`) |

### 4. Stateful `RustGcsFile` and Python Integration (`rust_backend.py`, `core.py`, `extended_gcsfs.py`)

#### `RustGcsFile` State Model

`RustGcsFile` wraps a trait object returned by `RustBackend::open`:

```text
struct RustGcsFile {
    inner: Arc<AsyncMutex<Box<dyn File>>>,
    pos: AtomicU64,
    size: Option<u64>,
    entry: Option<Entry>,
}
```

At `open_sync`, `lib.rs` snapshots `file.size()`, `file.tell()`, and an `Entry` containing `file.path()`, `size`, and `file.stat().cloned()`. Because `entry` and `size` are captured during `open_sync`, `RustGcsFile.info()` and `RustGcsFile.size()` serve metadata synchronously without a second GCS RPC. `RustGcsFile.tell()` reads `self.pos.load(Ordering::Relaxed)` without locking the async mutex or entering Tokio. `read(size)`, `seek(pos, whence)`, `read_range(start, end)`, `write(data)`, `flush()`, and `close()` each clone `self.inner`, release the GIL with `py.detach()`, lock the Tokio `AsyncMutex`, and run on the shared Tokio runtime (`read` and `seek` update `self.pos` from `guard.tell()` / returned position; `write` increments `self.pos` via `fetch_add`).

#### Python Adapter Layer (`gcsfs/rust_backend.py`)

`gcsfs/rust_backend.py` isolates all imports and argument conversions from `core.py`:

*   **Lazy import guard (`_require_rust_bridge`)**: Imports `gcs_rust_fs_py` at module load inside a `try/except ImportError` block and raises an actionable `ImportError` (with the `maturin develop` build command) only when a caller actually enables `use_rust_fs=True`.
*   **Write precondition translation (`_resolve_rust_write_mode`)**: Maps `mode="create"` or `if_generation_match=0` to `"create"` (`WriteMode::Create`), maps `None` to `"overwrite"` (`WriteMode::Overwrite`), and raises `NotImplementedError` for any non-zero `if_generation_match`.
*   **Metadata normalization and cache flags**: Stringifies custom metadata values via `_normalize_metadata`, drops `None` entries, passes `uncached=(getattr(fs, "cache_timeout", None) == 0)` to `info` / `info_async`, and passes `uds_path=getattr(fs, "rust_uds_path", None)` across all functions.
*   **Synthetic pipe response (`_validate_and_build_pipe_response`)**: Because `gcs_rust_fs::FileSystem::pipe_file` returns `Result<()>` without server object metadata, `rust_backend.py` constructs `{"size": len(payload), "generation": None}`. When `consistency` is `"size"` or `"md5"`, it computes the hash locally over `payload` and validates it against the synthetic dict (tracked as Gap 6 below).

#### Eliminating `fsspecIO` in `GCSFileSystem` and `ExtendedGcsFileSystem`

Keeping `fs._loop` uninitialized (`None`) across the entire lifecycle required four coordinated hooks in `gcsfs/core.py` and `gcsfs/extended_gcsfs.py`:

1.  **Suppressing `AsyncFileSystem` loop creation**: In `GCSFileSystem.__init__`, `bypass_async_loop = bool(use_rust_fs or use_uds_grpc)` passes `asynchronous=True` to `super().__init__()` and then restores `self.asynchronous = asynchronous`, preventing `fsspec`'s base class from spawning `fsspecIO`. It also fixes `cache_timeout` assignment (`cache_timeout if cache_timeout is not None else ...`) so `cache_timeout=0` is preserved instead of coerced to `None`.
2.  **Avoiding lazy `self.loop` in `ExtendedGcsFileSystem` finalizer**: `ExtendedGcsFileSystem.__init__` passes `self._loop` instead of the `self.loop` property into `weakref.finalize(self, self._finalize_mrd_pool_cache, self._loop, self._mrd_pool_cache)`.
3.  **Rebinding direct sync methods after `bind_gcs_sync_methods(self)`**: `gcsfs` binds per-instance `asyn.sync_wrapper` methods inside `bind_gcs_sync_methods(self)` (which would shadow class-level sync overrides). Immediately afterwards, `GCSFileSystem.__init__` assigns `self.info = self._direct_info_sync`, `self.cat_file = self._direct_cat_file_sync`, and `self.pipe_file = self._direct_pipe_file_sync`.
    *   `_direct_info_sync` checks Python's parent and path `dircache` first (preserving cached hits), falls back to `asyn.sync` only for bucket-root paths (no `"/"`) or `asynchronous=True`, and otherwise calls `rust_info_sync`.
    *   `_direct_cat_file_sync` short-circuits empty ranges to `b""` and calls `rust_cat_file_sync` when `not self.asynchronous` and `concurrency == 1`.
    *   `_direct_pipe_file_sync` calls `rust_pipe_file_sync` and invalidates `self._parent(path)` synchronously without consulting `self.loop`.
4.  **Short-circuiting `ExtendedGcsFileSystem` bucket-layout lookups**: When `getattr(self, "use_rust_fs", False) is True`, `_lookup_bucket_layout` returns `BucketLayout(STANDARD, NONE, NON_HIERARCHICAL)` without network I/O, and `_open` skips `_sync_lookup_bucket_layout` and constructs `GCSFile` directly.

#### Unified `GCSFile` Delegation (`self._rust_file`)

PR #9 replaces earlier separate `_rust_reader` / `_rust_writer` branches with a single delegate handle `self._rust_file` guarded by `getattr(gcsfs, "use_rust_fs", False) is True` (strict identity prevents `unittest.mock.MagicMock` attributes from matching):

1.  **Open (`GCSFile.__init__`)**: Sets `self.cache_type, self.cache_source = "none", "none"`, skips accessing `gcsfs.loop`, and skips `_start_deferred_close_worker()`. In `"rb"` mode, it opens `self._rust_file` via `rust_open_file` *before* `super().__init__()`, retrieves `preloaded_det = rust_file_info(gcsfs, self._rust_file)`, passes `size=preloaded_det["size"]` into `super().__init__()`, and restores `self._details = preloaded_det` immediately afterwards so `AbstractBufferedFile` avoids a redundant `info()` call. In `"wb"` / `"xb"` mode, it opens `self._rust_file` after `content_type`, `metadata`, and `blocksize` are initialized.
2.  **Read, Seek, Tell, Range Fetch**: `read(length=-1)` normalizes `length < 0` or `None` to Rust `None` (read to EOF), delegates to `self._rust_file.read(req_len)`, and increments `self.loc`. `seek(loc, whence=0)` validates `"rb"` mode and open state, forwards to `self._rust_file.seek(int(loc), int(whence))`, and updates `self.loc`. `tell()` returns `int(self._rust_file.tell())`. `_fetch_range(start, end)` delegates to `self._rust_file.read_range(start, end)`.
3.  **Write and Flush**: `write(data)` coerces non-`bytes`/`bytearray` buffers via `bytes(data)`, delegates to `self._rust_file.write(data)`, calls `self.checker.update(memoryview(data))`, and advances `self.loc` and `self.offset`. `flush(force=False)` enforces `forced` state and forwards `"wb"`/`"xb"` flushes to `self._rust_file.flush()`.
4.  **Close and Discard**: `GCSFile.close()` checks `getattr(self, "_rust_file", None) is None` and reads `_loop` instead of `loop` so it never triggers deferred closing or spawns `fsspecIO`. `_close_impl()` calls `rust_file.close()`, clears `self._rust_file = None`, sets `self.forced = True` and `self.closed = True`, and synchronously calls `self.gcsfs.invalidate_cache(self.path)` when closing a write handle with `autocommit=True`. `discard()` drops `self._rust_file = None`, clears `self.location`, and sets `self.closed = True`.

#### Async Path and Non-Migrated Operations

When `self.asynchronous=True`, `_info`, `_cat_file_sequential`, `_pipe_file`, and `simple_upload` call `rust_info`, `rust_cat_file`, and `rust_pipe_file` (`*_async` PyO3 coroutines). All operations outside `{info, cat_file, pipe_file, simple_upload, open}`—including `ls`, `find`, `glob`, `rm`, `cp_file`, `mv`, and `mkdir`—stay on the existing Python `aiohttp` / gRPC paths and will lazily start `fsspecIO` if invoked.

### 5. Measured Scale, Performance, and Resource Characteristics

Benchmarks on a GCE `c4-standard-192` VM (`us-west4-a`, `708 GiB` RAM, Python `3.14.4`, `rustc 1.97.1`) against regional bucket `gs://princer-flat` (`US-WEST4`, `Transport::Http`, `cache_timeout=0`, `bench_20GB.bin` and `48 x 20 GiB` shards) quantify how the PyO3 architecture behaves across concurrency regimes (`docs/four_stack_20gb_benchmark_report.md` on `origin/gcsfs_gron`):

*   **Single-worker sequential read (`20 GiB`, `8 MiB` chunks)**: Direct PyO3 (`s2_pyo3_direct`) achieves `3,425.15 MB/s` (`6.27 s`, `6.42` cores, `1.36 GiB` peak RSS)—`4.42x` faster than pure Python `gcsfs` (`774.43 MB/s`, `0.96` cores) and `83.4%` of Native Rust (`4,106.42 MB/s`). PyO3 `RemoteFs` UDS (`s4_pyo3_remotefs`) reaches `2,791.67 MB/s` (`3.60x`) with only `0.98` client cores and `176.7 MiB` client peak RSS (offloading `5.24` cores and `1.70 GiB` RSS to the shared sidecar).
*   **Single-process multi-threaded sequential read (`24T` / `48T`)**: Direct PyO3 reaches `5,745.57 MB/s` (`24T`) and `5,567.89 MB/s` (`48T`), and PyO3 `RemoteFs` reaches `5,573.73 MB/s` (`24T`) and `5,369.23 MB/s` (`48T`)—`8.3x–8.8x` faster than pure Python (`655.74` / `647.16 MB/s`, pinned at `1.01` cores). Both PyO3 modes plateau near `~5.6 GB/s` inside a single process because `PyBytes::new(py, &data)` serializes `8 MiB` read copies behind one GIL.
*   **Multi-process sequential read (`24P` / `48P`, `spawn` workers)**: With one GIL per worker process, Direct PyO3 reaches `17,107.49 MB/s` at `24P` (`7.07 GiB` peak RSS vs. `8.33 GiB` pure Python) and `20,257.41 MB/s` at `48P` (`14.56 GiB` peak RSS vs. `15.59 GiB` pure Python). PyO3 `RemoteFs` reaches `18,598.15 MB/s` at `24P` and `20,420.30 MB/s` at `48P` (`97.4%` of Native Rust `48T`'s `20,976.12 MB/s`) with `4.49 GiB` (`24P`) and `8.57 GiB` (`48P`) total client RSS across 24–48 processes while multiplexing into one shared `gcsfs-sidecar` (whose default `384 MiB` per-handle readahead drives `31.5–53.3 GiB` sidecar RSS unless capped via `GCS_RUST_FS_RA_MAX_READAHEAD_MB`).
*   **Metadata (`info`) and random/write latency (`1T`)**: Uncached `info()` `p50` is `25.95 ms` (`0.01` cores) for Direct PyO3 and `26.64 ms` (`0.04` cores) for PyO3 `RemoteFs`, trailing pure Python (`22.24 ms`, `0.08` cores) by `~3.7–4.4 ms` while using `~8x` less CPU. `1 MiB` random reads (`50` reads) measure `44.43 ms` `p50` (`22.80 MB/s`) Direct and `41.12 ms` `p50` (`25.27 MB/s`) UDS `RemoteFs` vs. `39.11 ms` (`26.95 MB/s`) pure Python. On `200 MiB` writes, Direct PyO3 `pipe_file` reaches `219.24 MB/s` (`0.957 s`, `1.47x` faster than pure Python's `148.97 MB/s`), while streaming `open("wb")` sits at parity (`99.53 MB/s` Direct and `102.06 MB/s` UDS `RemoteFs` vs. `105.02 MB/s` pure Python).

### 6. Production Gap Register (As-Built Limitations and Failure Modes)

The following eight gaps are present in PR #9 (`origin/gcsfs_gron` @ `47b9955`) and must be tracked before moving `use_rust_fs` out of experimental status:

1.  **Credential and client-config isolation**: `get_backend` initializes `GcsFs::builder().from_env()` and keys `FS_CACHE` only by `(transport, endpoint, uds_path)`. Passing `token="anon"`, raw OAuth tokens, `google.auth.credentials.Credentials`, service account dicts, `project`, `requester_pays`, proxy `session_kwargs`, or `version_aware` to `GCSFileSystem` has no effect on the Rust backend, and distinct `GCSFileSystem` instances share one cached Rust client.
2.  **`os.fork()` deadlock hazard**: Eager `init_runtime()` inside `#[pymodule] fn gcs_rust_fs_py` spawns 32 Tokio threads at Python `import` time. Forking after import leaves the child process with deadlocked Tokio workers and potentially locked `FS_CACHE` mutexes. Callers must currently use `multiprocessing.get_context("spawn")`.
3.  **Zonal, RCU, and HNS bucket-layout bypass**: `ExtendedGcsFileSystem._lookup_bucket_layout` and `_open` unconditionally return `STANDARD / NON_HIERARCHICAL` and `GCSFile` whenever `use_rust_fs=True`, silently disabling Zonal `ZonalFile` (MRD), Rapid Cache Ultra, and HNS directory routing.
4.  **Read-side GIL copy ceiling (`PyBytes::new`)**: Every read copies up to `8 MiB` under the GIL into a new `bytes` object, capping single-process multi-threaded scaling (`24T` / `48T`) to `~5.6–5.7 GB/s`. Eliminating this bottleneck requires `readinto(memoryview)` or a Python buffer-protocol object owning `bytes::Bytes`.
5.  **Dual metadata cache coherence (`dircache` vs. `CachedFs` `DirCache`)**: Because `ls`, `find`, `rm`, `cp_file`, `mv`, and `mkdir` remain in Python while `RustBackend::Direct` enables `CachedFs` `DirCache` by default, deleting or moving an object through Python can leave stale entries in Rust's `DirCache` when `cache_timeout != 0`.
6.  **Synthetic write responses, unvalidated `GCSFile.checker`, and non-aborting `discard()`**: `pipe_file` returns `{"size": len(payload), "generation": None}` and `_validate_and_build_pipe_response` hashes `payload` locally against itself rather than validating server-returned `md5Hash` or `crc32c`. On `GCSFile.write()`, `self.checker.update(...)` runs on every write chunk, but `_close_impl()` never validates `self.checker` because `File::close()` returns no `ObjectStat`. `GCSFile.discard()` clears `self._rust_file = None` without issuing a resumable-upload abort request.
7.  **Environment-only loop bypass bug and missing `GCSFile` pickling**: In `GCSFileSystem.__init__`, `bypass_async_loop = bool(use_rust_fs or use_uds_grpc)` runs before checking `os.environ.get("GCSFS_USE_RUST_FS", "0") == "1"`, so enabling Rust exclusively via environment variable still starts `fsspecIO`. In addition, `GCSFile` pickling (`__getstate__` / `__setstate__`) does not strip or reopen `_rust_file`.
8.  **Machine-local crate dependency and wheel distribution**: `rust/gcs_rust_fs_py/Cargo.toml` references `path = "/home/princer_google_com/dev/gcs-rust-fs"`, and root `pyproject.toml` builds `gcsfs` as pure Python via `hatchling` with no optional wheel packaging or CI release pipeline for `gcs_rust_fs_py`.

## Alternatives Considered

### Alternative A: Route Synchronous PyO3 Calls Through `fsspecIO` and `pyo3-async-runtimes` (`future_into_py`)

*   **Pros**: Sounds attractive because `gcsfs` already exposes `asyn.sync_wrapper` for every async method; keeping only `*_async` PyO3 functions in `lib.rs` avoids duplicating sync and async FFI entry points and avoids rebinding `self.info`, `self.cat_file`, and `self.pipe_file` in `GCSFileSystem.__init__`.
*   **Cons**: Every synchronous call crosses two event loops (`Caller -> fsspecIO asyncio thread -> Tokio worker pool -> fsspecIO -> Caller`), paying four cross-thread wakeups and three GIL acquisitions per operation. All Python threads serialize on the single `fsspecIO` thread. In the v0.1.0 PoC benchmark (`docs/gcs_rust_fs_poc.md`), this hop made `1 MiB` single-stream `rust_http` reads slower (`37.82 ms` p50) than pure Python `aiohttp` (`33.61 ms` p50), compared to `29.49 ms` p50 once replaced with direct `py.detach()` + `runtime.block_on(...)`.
*   **Reason for Rejection**: Rejected by author: direct `py.detach()` synchronous entry points remove the `fsspecIO` thread hop, keep `fs._loop` uninitialized (`None`), and unlock `3,425.15 MB/s` single-worker and `5,745.57 MB/s` `24T` sequential reads.

### Alternative B: Retain `AbstractBufferedFile` Caching (`cache_type="readahead"` / `"adaptive"`) in Front of `RustGcsFile`

*   **Pros**: Sounds attractive because `GCSFile` only needs `_fetch_range` and `_upload_chunk` hooks without overriding `read`, `seek`, `tell`, `write`, `flush`, or `_close_impl` in `gcsfs/core.py`.
*   **Cons**: `AbstractBufferedFile` intercepts `f.read()` and either launches Python's `BackgroundPrefetcher` on `fsspecIO` (which routes through `_cat_file_concurrent` and bypasses `RustGcsFile` completely) or dispatches stateless `_fetch_range(start, end)` calls (`read_range`), bypassing `CachedFs` Mode 1 stateful `ReadaheadFile` prefetching, adding extra Python memory copies, and issuing a duplicate `fs.info()` RPC inside `GCSFile.__init__`.
*   **Reason for Rejection**: Rejected by author: forcing `cache_type="none"` and delegating `GCSFile` operations directly to `self._rust_file` avoids double-buffering, preserves `CachedFs` Mode 1 readahead and post-`seek()` single-read isolation, and keeps `open("rb")` to one metadata RPC.

### Alternative C: Pure-Python `grpc.aio` Client Over UDS Sidecar (`gcsfs/uds_grpc_backend.py`) Instead of PyO3

*   **Pros**: Keeps `gcsfs` 100% pure Python with no Rust extension compilation or platform wheels inside `gcsfs`, using generated protobuf stubs (`gcsfs/_proto/`) and `grpcio` to talk to the same out-of-process `gcsfs-sidecar` daemon over Unix Domain Sockets.
*   **Cons**: Evaluated head-to-head against PyO3 `RemoteFs` on the identical `gcsfs-sidecar` daemon (`docs/four_stack_20gb_benchmark_report.md`), Python `grpc.aio` requires a per-PID background `asyncio` loop thread and Python-side protobuf/stream frame buffering (`bytearray`). Single-worker `20 GiB` reads drop to `959.21 MB/s` vs. `2,791.67 MB/s` for PyO3 `RemoteFs` (`2.91x` slower) and `3,425.15 MB/s` for Direct PyO3 (`3.57x` slower); `24T`/`48T` reads stall at `1,300.95–1,322.75 MB/s` (`2.01–2.16` client cores) vs. `5,369–5,746 MB/s`; and `48P` reaches only `11,601.92 MB/s` (slower than pure Python `gcsfs`'s `16,631.72 MB/s`) while consuming `2.0x` more client peak RSS (`17.23 GiB` vs. `8.57 GiB`) and `40%` more client CPU (`67.29` vs. `48.10` cores) than PyO3 `RemoteFs`.
*   **Reason for Rejection**: Rejected by author as the primary high-throughput integration path: PyO3 (`Direct` or `RemoteFs` over UDS) delivers `1.76x–2.91x` higher throughput than Python `grpc.aio` UDS while cutting client memory by `50–57%` and client CPU by `29–40%`. `uds_grpc_backend.py` remains in PR #9 solely as a benchmark comparator.

### Alternative D: Copy Write Payloads Across PyO3 as `Vec<u8>` Instead of Zero-Copy `PyBackedBytes`

*   **Pros**: Simple PyO3 function signature (`data: Vec<u8>`) that accepts any Python sequence of bytes without invoking `Bytes::from_owner`.
*   **Cons**: PyO3 allocates a new Rust `Vec<u8>` and copies the entire payload (`1 MiB` to `200 MiB`) while holding the Python GIL on every `pipe_file` or `RustGcsFile.write` call, increasing write CPU time and blocking concurrent Python threads.
*   **Reason for Rejection**: Rejected by author: accepting `data: PyBackedBytes` and calling `Bytes::from_owner(data)` transfers a reference-counted view into `bytes::Bytes` in $O(1)$ time with zero GIL-held copies, reducing `1–4 MiB` write CPU time by `3.4x–4.1x` and reaching `219.24 MB/s` on `200 MiB` `pipe_file`.

--------------------------------------------------------------------------------

## Non-Functional Requirements

### Security, Authentication, and Trust Boundaries
*   **Ambient Credentials Only in PR #9**: `get_backend` loads GCP credentials exclusively through `GcsFs::builder().from_env()` (Application Default Credentials or GCE metadata server) and ignores `GCSFileSystem.token`, `project`, and `requester_pays`. In UDS sidecar mode (`rust_uds_path`), all connected client processes inherit the identity and IAM permissions of the `gcsfs-sidecar` daemon; socket file permissions on the host govern local access.
*   **Shared Backend Cache Isolation**: Because `FS_CACHE` is process-global and keyed only by `(transport, endpoint, uds_path)`, PR #9 is suitable only for single-identity processes until credential-aware cache keying is implemented.

### Concurrency, Fork Safety, and Memory Bounds
*   **Process Spawn Requirement**: Because `init_runtime()` starts `32` Tokio threads on module import, multi-process Python callers must use `multiprocessing.get_context("spawn")` rather than `fork`.
*   **Per-Handle and Sidecar Memory Budgeting**: In Direct mode, default `ReadaheadConfig` caps per-handle readahead at `256 MiB` and global inflight prefetch bytes at `4 GiB` (`14.56 GiB` peak RSS across `48P`). In UDS sidecar mode, `gcsfs-sidecar`'s default `384 MiB` per-handle readahead reaches `31.5–53.3 GiB` sidecar RSS across `24–48` concurrent `20 GiB` streams unless bounded via `GCS_RUST_FS_RA_MAX_READAHEAD_MB` (e.g., `64`).

### Rollout, Backward Compatibility, and Rollback
*   **Opt-In Feature Flag (`use_rust_fs=False` Default)**: Standard `GCSFileSystem` behavior is unchanged unless callers explicitly pass `use_rust_fs=True` or set `GCSFS_USE_RUST_FS=1`.
*   **Lazy Extension Import**: `gcsfs/rust_backend.py` catches `ImportError` on `import gcs_rust_fs_py` so environments without the compiled Rust extension continue operating normally on pure Python `gcsfs`.
*   **Instant Rollback**: Disabling `use_rust_fs=False` (or unsetting `GCSFS_USE_RUST_FS`) reverts all operations to the existing `aiohttp` / `ExtendedGcsFileSystem` paths with zero data-format or storage migration.

--------------------------------------------------------------------------------

### Additional Resources

*   PR #9 (`raj-prince/gcsfs#9`, branch `origin/gcsfs_gron` @ `47b9955`): `POC: GCSFS with Gron FS`
*   Initial v0.1.0 PoC prototype writeup: [`docs/gcs_rust_fs_poc.md`](../gcs_rust_fs_poc.md)
*   Four-stack `20 GiB` benchmark design plan: [`four_stack_20gb_benchmark_plan.md`](./four_stack_20gb_benchmark_plan.md)
*   Four-stack `20 GiB` benchmark report: [`docs/four_stack_20gb_benchmark_report.md`](../four_stack_20gb_benchmark_report.md)
*   Rust backend crate: `gcs-rust-fs` (`v0.1.1`)

### Future Improvements

*   **Zero-copy read handoff (`readinto` / Python buffer protocol)**: Expose a PyO3 buffer-protocol wrapper over `bytes::Bytes` or implement `GCSFile.readinto(memoryview)` so `24T`/`48T` single-process multi-threaded reads break past the `~5.6 GB/s` GIL `memcpy` ceiling.
*   **Lazy, fork-safe Tokio runtime and credential-scoped clients**: Defer Tokio thread pool creation until first call, guard against `os.fork()` via PID tracking or `os.register_at_fork`, and accept credential/token providers and `project` from `GCSFileSystem` with per-identity cache keys.
*   **Upstream `gcs-rust-fs` metadata and write parity**: Race `GetObject` ahead of `ListObjects` (`tokio::select!`) to close the `~3.7 ms` `info()` latency gap, pre-allocate `BytesMut` from HTTP `Content-Length` on full-object `cat_file`, and return server `ObjectStat` (`generation`, `crc32c`, `md5Hash`) from `pipe_file` and `File::close()` so `gcsfs` performs real server-side consistency validation.
*   **`ExtendedGcsFileSystem` coexistence and broader API coverage**: Preserve Zonal (`ZonalFile`/MRD), RCU, and HNS routing alongside `use_rust_fs=True`, reconcile `gcsfs.dircache` with `CachedFs` `DirCache`, fix the `GCSFS_USE_RUST_FS=1` `bypass_async_loop` ordering bug, and publish `gcs-rust-fs` to crates.io with prebuilt wheels for `gcs_rust_fs_py`.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

This section enumerates every file created or modified in PR #9 (`origin/gcsfs_gron` @ `47b9955`) for the `gcs-rust-fs` PyO3 native binding, distinguishing the core runtime files (`1–7`) from the companion benchmark harness, comparator, and documentation artifacts (`8`). Relative links below resolve from `docs/designs/`.

### Target Files to Create/Modify

#### 1. [`rust/gcs_rust_fs_py/Cargo.toml`](../../rust/gcs_rust_fs_py/Cargo.toml) & [`rust/gcs_rust_fs_py/Cargo.lock`](../../rust/gcs_rust_fs_py/Cargo.lock) (Create)

*   **Type / Scope**: Rust Native Extension Manifest and Dependency Lockfile
*   **Proposed Changes**:
    *   Declare crate `gcs_rust_fs_py` (`version = "0.1.1"`, `edition = "2021"`, `publish = false`) with `[lib] name = "gcs_rust_fs_py", crate-type = ["cdylib"]`.
    *   Depend on `gcs-rust-fs = { version = "0.1.1", path = "/home/princer_google_com/dev/gcs-rust-fs" }`, `pyo3 = { version = "0.29", features = ["extension-module"] }`, `pyo3-async-runtimes = { version = "0.29", features = ["tokio-runtime"] }`, `tokio = { version = "1", features = ["rt-multi-thread", "sync"] }`, and `bytes = "1"`.
    *   Commit `Cargo.lock` to pin all transitive Rust crate versions.
*   **Rationale**: Defines the compiled `cdylib` extension crate linking `gcs-rust-fs` v0.1.1 (`CachedFs` Mode 1 readahead + `RemoteFs` UDS client) with PyO3 `0.29` and a multi-threaded Tokio runtime.

#### 2. [`rust/gcs_rust_fs_py/pyproject.toml`](../../rust/gcs_rust_fs_py/pyproject.toml) (Create)

*   **Type / Scope**: Python Extension Build Configuration (`maturin`)
*   **Proposed Changes**:
    *   Configure `[build-system]` using `maturin>=1.7,<2.0`.
    *   Declare `[project]` `name = "gcs-rust-fs-py"`, `version = "0.1.0"`, `requires-python = ">=3.10"`, and `[tool.maturin] module-name = "gcs_rust_fs_py"`, `features = ["pyo3/extension-module"]`.
*   **Rationale**: Builds and installs `gcs_rust_fs_py` cleanly into the active Python environment via `maturin develop --release` without modifying `gcsfs`'s root `hatchling` build configuration.

#### 3. [`rust/gcs_rust_fs_py/src/lib.rs`](../../rust/gcs_rust_fs_py/src/lib.rs) (Create)

*   **Type / Scope**: PyO3 Native Extension Implementation (`667` lines)
*   **Proposed Changes**:
    *   **Runtime & Backend Cache**:
        *   Initialize the global multi-threaded Tokio runtime in `init_runtime()` from `#[pymodule] fn gcs_rust_fs_py` using `GCSFS_RUST_WORKER_THREADS` (default `32`).
        *   Define `enum RustBackend { Direct(Arc<CachedFs<GcsFs>>), RemoteUds(Arc<RemoteFs>) }` stored in `static FS_CACHE: StdMutex<Option<HashMap<(String, String, String), RustBackend>>>`.
        *   Implement `get_backend(transport, endpoint, uds_path)`: connect via `RemoteFs::connect_uds_with_pool_size` (`GCS_RUST_FS_UDS_POOL_SIZE`, default `16`) when `uds_path` or `GCSFS_RUST_UDS_PATH` is set; otherwise build `GcsFs::builder().from_env().transport(...).http_pool_size(...)` (`GCS_RUST_FS_HTTP_POOL_SIZE`, default `48`) and wrap with `CachedFs::new(gcs, build_cache_config())` (Mode 1 drop-behind readahead: `page_size=256 KiB`, `io_size`/`max_folio_size` from `GCS_RUST_FS_RA_IO_SIZE_MB` default `16`, `max_readahead` from `GCS_RUST_FS_RA_MAX_READAHEAD_MB` default `256`, `max_inflight` from `GCS_RUST_FS_RA_MAX_INFLIGHT` default `24`, `max_inflight_bytes=4 GiB`, `cache=None`).
    *   **Translation Helpers**:
        *   `to_py_err(FsError) -> PyErr` mapping `ErrorKind` variants to Python built-in exception types.
        *   `format_path_with_generation(path, generation) -> String` appending `#{generation}` when absent.
        *   `entry_to_py_dict(py, &Entry) -> PyResult<Bound<PyDict>>` projecting `Entry` and `ObjectStat` into `gcsfs`'s camelCase metadata dict.
        *   `build_write_options(mode, content_type, metadata, block_size) -> WriteOptions` mapping `"create"`/`"xb"`/`"x"` to `WriteMode::Create` and all others to `WriteMode::Overwrite`.
    *   **Exported Module Functions**:
        *   `info(path, generation=None, transport=None, endpoint=None, uncached=false, uds_path=None)` and `info_async(...)`: when `uncached=true` on `Direct`, call `cached.inner().info(&target)` directly to bypass `DirCache`.
        *   `cat_file(path, start=None, end=None, generation=None, transport=None, endpoint=None, uds_path=None)` and `cat_file_async(...)`: read byte range via `ByteRange::new(start, end)` and return `PyBytes::new(py, &data)`.
        *   `pipe_file(path, data: PyBackedBytes, content_type=None, metadata=None, mode=None, transport=None, endpoint=None, uds_path=None)` and `pipe_file_async(...)`: wrap `data` zero-copy via `Bytes::from_owner(data)` before releasing the GIL.
        *   All synchronous functions release the GIL via `py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(...))`; async functions bridge via `pyo3_async_runtimes::tokio::future_into_py`.
    *   **Exported Stateful Class `RustGcsFile`**:
        *   Hold `inner: Arc<AsyncMutex<Box<dyn File>>>`, `pos: AtomicU64`, `size: Option<u64>`, and `entry: Option<Entry>`.
        *   Expose `#[staticmethod] open_sync(path, mode="rb", content_type=None, metadata=None, block_size=None, generation=None, transport=None, endpoint=None, uds_path=None) -> RustGcsFile` snapshotting `size`, `pos`, and `Entry` during open.
        *   Expose `read(size=None) -> PyBytes`, `seek(pos, whence=0) -> u64`, `tell() -> u64` (lock-free `AtomicU64`), `size() -> Option<u64>`, `info() -> PyAny` (dict or `None`), `read_range(start=None, end=None) -> PyBytes`, `write(data: PyBackedBytes) -> usize` (zero-copy `Bytes::from_owner`), `flush() -> ()`, and `close() -> ()`.
*   **Rationale**: Provides the complete native FFI surface bridging Python callers to both in-process `CachedFs<GcsFs>` and UDS `RemoteFs` without touching `fsspecIO`.

#### 4. [`gcsfs/rust_backend.py`](../../gcsfs/rust_backend.py) (Create)

*   **Type / Scope**: Python Adapter Module (`259` lines)
*   **Proposed Changes**:
    *   Guard `import gcs_rust_fs_py` with `try/except ImportError` and expose `_require_rust_bridge()` raising an actionable build hint if invoked without the extension installed.
    *   Implement `_resolve_rust_write_mode(mode, if_generation_match)` (rejecting `if_generation_match not in (None, 0)` with `NotImplementedError`), `_normalize_metadata(metadata)`, `_finalize_info_dict(fs, raw)` (parsing `mtime` and `ctime` via `fs._parse_timestamp`), `rust_file_info(fs, handle)`, and `_validate_and_build_pipe_response(payload, consistency)`.
    *   Implement async (`rust_info`, `rust_cat_file`, `rust_pipe_file`) and direct sync (`rust_info_sync`, `rust_cat_file_sync`, `rust_pipe_file_sync`, `rust_open_file`) adapters forwarding `fs.rust_transport`, `fs._endpoint`, `uncached=(fs.cache_timeout == 0)`, and `uds_path=getattr(fs, "rust_uds_path", None)`.
*   **Rationale**: Keeps PyO3 import handling, precondition checks, metadata normalization, and response translation cleanly separated from `gcsfs/core.py`.

#### 5. [`gcsfs/core.py`](../../gcsfs/core.py) (Modify)

*   **Type / Scope**: Core `GCSFileSystem`, `GCSFile`, and `simple_upload` Integration
*   **Proposed Changes**:
    *   **`GCSFileSystem.__init__`**: Add `use_rust_fs=False`, `rust_transport="grpc"`, `rust_uds_path=None` (plus comparator parameters `use_uds_grpc=False`, `uds_socket_path=None`) with env fallbacks `GCSFS_USE_RUST_FS` and `GCSFS_RUST_UDS_PATH`. Pass `asynchronous=True` to `super().__init__()` when `bypass_async_loop` is true and restore `self.asynchronous` afterwards so `self._loop` stays `None`. Fix `self.cache_timeout` assignment so `0` is not replaced with `None`. Rebind `self.info`, `self.cat_file`, and `self.pipe_file` to `_direct_info_sync`, `_direct_cat_file_sync`, and `_direct_pipe_file_sync` right after `bind_gcs_sync_methods(self)`.
    *   **Direct sync and async FS methods**: Implement `_direct_info_sync` (preserving Python `dircache` hits and falling back to `asyn.sync` for bucket roots/async mode), `_direct_cat_file_sync` (empty-range short-circuit when `concurrency == 1`), and `_direct_pipe_file_sync` (synchronous `self.invalidate_cache(self._parent(path))`). Route `_info`, `_cat_file_sequential`, `_pipe_file`, and `simple_upload` to `rust_info`, `rust_cat_file`, and `rust_pipe_file` when `self.use_rust_fs` is true.
    *   **`GCSFile` unified delegation (`self._rust_file`)**: Check `getattr(gcsfs, "use_rust_fs", False) is True`. Force `cache_type, cache_source = "none", "none"`, avoid accessing `gcsfs.loop`, and skip `_start_deferred_close_worker()`. Open `self._rust_file` before `super().__init__()` in `"rb"` mode to pass `size` and restore `self._details = preloaded_det` (1 RPC instead of 2); open `self._rust_file` after metadata/blocksize initialization in `"wb"`/`"xb"` mode. Override `read`, `seek`, `tell`, `write`, `flush`, `_fetch_range`, `close`, `_close_impl`, and `discard` to delegate directly to `self._rust_file`, checking `_loop` in `close()` and synchronously invalidating cache on write close without calling `super().close()`.
*   **Rationale**: Integrates the PyO3 backend behind the existing `GCSFileSystem` and `GCSFile` API while keeping `fs._loop is None` and removing `AbstractBufferedFile` double-buffering.

#### 6. [`gcsfs/extended_gcsfs.py`](../../gcsfs/extended_gcsfs.py) (Modify)

*   **Type / Scope**: `ExtendedGcsFileSystem` Loop-Avoidance and Open Routing
*   **Proposed Changes**:
    *   Pass `self._loop` instead of `self.loop` into `weakref.finalize` inside `ExtendedGcsFileSystem.__init__`.
    *   When `getattr(self, "use_rust_fs", False) is True` (or `use_uds_grpc is True`), short-circuit `_lookup_bucket_layout` to `BucketLayout(StorageClass.STANDARD, CachingTier.NONE, NamespaceLayout.NON_HIERARCHICAL)` and skip `_sync_lookup_bucket_layout` in `_open` to instantiate `GCSFile` directly.
*   **Rationale**: Prevents `ExtendedGcsFileSystem` from lazily initializing `fsspecIO` during construction or `open()` in the PR #9 PoC.

#### 7. [`gcsfs/tests/test_gcs_rust_fs_poc.py`](../../gcsfs/tests/test_gcs_rust_fs_poc.py) (Create)

*   **Type / Scope**: Unit and Integration Test Suite (`449` lines, 25 parameterized test cases)
*   **Proposed Changes**:
    *   Implement `rust_testbench_endpoint` fixture supporting live GCS (`GCSFS_TEST_BUCKET`) or local `storage-testbench` with an HTTP/1.1 + HTTP/2 TCP multiplexer and fake GCE metadata server.
    *   Cover `info` (files, directories, `FileNotFoundError`), `cat_file` ranges (`grpc` and `http`, positive/negative/empty slices), `pipe_file` (`mode="create"` -> `FileExistsError`), `open` read/write handles (single-shot and multi-chunk), `seek`/`tell` + `assert fs._loop is None` (`test_open_seek_tell_and_zero_fsspec_loop`), and end-to-end UDS `RemoteFs` against `gcsfs-sidecar` (`test_uds_sidecar_scenarios_3_and_4`).
*   **Rationale**: Validates behavioral parity across both PyO3 topologies (`Direct` and `RemoteUds`) and enforces the zero-`fsspecIO` invariant.

#### 8. Companion Benchmark, Comparator, and Documentation Files in PR #9 (Create)

*   **Type / Scope**: Performance Harnesses, Scenario 3 Comparator, and Design/Benchmark Docs
*   **Files**:
    *   [`rust/gcs_rust_fs_py/bench_live_regional.py`](../../rust/gcs_rust_fs_py/bench_live_regional.py): `1 MiB` and `4 MiB` live regional benchmark (`python_aiohttp` vs. `rust_http`).
    *   [`benchmarks/bench_four_stacks_20gb.py`](../../benchmarks/bench_four_stacks_20gb.py) & [`benchmarks/results_four_stacks_20gb.json`](../../benchmarks/results_four_stacks_20gb.json): Four-stack `20 GiB` benchmark driver (`1`, `24T`, `24P`, `48T`, `48P`, `/proc/<pid>` CPU and RSS sampler) and captured dataset.
    *   [`gcsfs/uds_grpc_backend.py`](../../gcsfs/uds_grpc_backend.py) and `gcsfs/_proto/{__init__.py,filesystem_pb2.py,filesystem_pb2_grpc.py}`: Scenario 3 pure-Python `grpc.aio` UDS comparator and generated protobuf stubs (evaluated in Alternative C).
    *   [`docs/gcs_rust_fs_poc.md`](../gcs_rust_fs_poc.md), [`docs/designs/four_stack_20gb_benchmark_plan.md`](./four_stack_20gb_benchmark_plan.md), [`docs/four_stack_20gb_benchmark_report.md`](../four_stack_20gb_benchmark_report.md), and this integration design document (`docs/designs/gcs_rust_fs_pyo3_integration.md`).
*   **Rationale**: Completes the full 18-file PR #9 inventory and preserves reproducible benchmarks and architectural records alongside the core PyO3 implementation.

### Verification Plan

*   **Compilation/Build**:
    *   Build and install the PyO3 extension in release mode: `maturin develop --release --manifest-path rust/gcs_rust_fs_py/Cargo.toml`
    *   (For UDS `RemoteFs` tests) Build `gcsfs-sidecar` from the `gcs-rust-fs` repository: `cargo build --release --bin gcsfs-sidecar`
*   **Unit & Integration Tests**:
    *   Run the 25-case PyO3 test suite against `storage-testbench` or a live regional bucket: `GCSFS_TEST_BUCKET=princer-flat pytest gcsfs/tests/test_gcs_rust_fs_poc.py -v`
    *   Verify zero regressions on default pure-Python paths (`use_rust_fs=False`): `pytest gcsfs/tests/test_core.py gcsfs/tests/test_extended_gcsfs.py`
*   **Static Analysis & Linting**:
    *   Rust linting: `cargo clippy --manifest-path rust/gcs_rust_fs_py/Cargo.toml -- -D warnings`
    *   Python linting: `flake8 gcsfs/rust_backend.py gcsfs/core.py gcsfs/extended_gcsfs.py gcsfs/tests/test_gcs_rust_fs_poc.py`
*   **E2E / Performance Verification**:
    *   Confirm `fs._loop is None` after `open`, `read`, `seek`, `write`, `pipe_file`, and `close` in both Direct and UDS `RemoteFs` modes.
    *   Reproduce `20 GiB` scaling (`1`, `24T`, `24P`, `48T`, `48P`) via `python benchmarks/bench_four_stacks_20gb.py --scenarios s2_pyo3_direct,s4_pyo3_remotefs --max-duration-secs 120`.

--------------------------------------------------------------------------------

*Drafted with EGM*
