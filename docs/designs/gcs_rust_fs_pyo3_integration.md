# gcsfs Integration with gcs-rust-fs via PyO3 Native Binding

**Author:** Prince Kumar (@princer) | **Status:** Draft | **Date:** 2026-12-01 | **Reference:** PR #9 (`raj-prince/gcsfs#9`, `gcsfs_gron` @ `47b9955`)

This document describes the as-built architecture for binding gcsfs to the Rust `gcs-rust-fs` crate (v0.1.1) via a native PyO3 extension (`gcs_rust_fs_py`), along with the production gaps that remain before upstreaming. We start with the Python bottlenecks and scope, followed by the end-to-end architecture, PyO3 FFI mechanics, and `GCSFileSystem`/`GCSFile` integration, after which we summarize measured performance, rejected alternatives, the production gap register, and the PR #9 file inventory.

Prior work on `gcsfs_gron` includes the v0.1.0 PoC writeup ([`docs/gcs_rust_fs_poc.md`](../gcs_rust_fs_poc.md)), the four-stack 20 GiB benchmark plan ([`four_stack_20gb_benchmark_plan.md`](./four_stack_20gb_benchmark_plan.md)), and the benchmark report ([`docs/four_stack_20gb_benchmark_report.md`](../four_stack_20gb_benchmark_report.md)).

---

## 1. Problem and Scope

Standard gcsfs exposes synchronous `GCSFileSystem` and `GCSFile` APIs over an `asyncio`/`aiohttp` implementation by bridging every synchronous call onto a single background event-loop thread (`fsspecIO`) via `fsspec.asyn.sync`. On high-throughput workloads (20 GiB sequential reads in `US-WEST4`, `c4-standard-192`, HTTP/JSON), this design hits three limits:

- Single-thread event-loop serialization pins pure Python gcsfs to 0.96–1.01 CPU cores inside a process: throughput reaches 774 MB/s on 1 worker and drops to 656 MB/s at 24 threads and 647 MB/s at 48 threads.
- Routing synchronous calls through `fsspecIO` into an async Rust runtime adds four cross-thread wakeups and three GIL acquisitions per call, while `AbstractBufferedFile` duplicates buffering and issues a redundant `info()` RPC on `open("rb")`.
- Scaling around the GIL via multi-processing (`48P`) replicates Python heaps and `aiohttp` pools per worker (15.59 GiB peak RSS for 16.63 GB/s), trailing the 20.98 GB/s host NIC ceiling achieved by native Rust.

**In scope (PR #9 as-built):** An opt-in native backend (`use_rust_fs=True` or `GCSFS_USE_RUST_FS=1`) that keeps the caller-facing `GCSFileSystem` and `GCSFile` API fixed for `info`, `cat_file`, `pipe_file`, `simple_upload`, and stateful `open()` handles (`read`, `seek`, `tell`, `write`, `flush`, `close`, `discard`). One extension module supports two execution topologies: in-process `CachedFs<GcsFs>` (Direct mode) and out-of-process `RemoteFs` over Unix Domain Sockets (`rust_uds_path`, Sidecar mode).

**Non-goals:** Directory listings and mutations (`ls`, `find`, `glob`, `du`, `rm`, `cp_file`, `mv`, `mkdir`, `rmdir`, `touch`, `xattr`), forwarding Python `GCSFileSystem` credentials or HTTP options, Zonal/RCU/HNS bucket coexistence, arbitrary preconditions (`if_generation_match > 0`), PyPI wheel packaging, and the pure-Python `grpc.aio` UDS comparator (`gcsfs/uds_grpc_backend.py`, covered only under Alternatives).

---

## 2. System Architecture and Call Flow

The binding treats `GCSFileSystem` and `GCSFile` as a thin VFS facade: opt-in operations cross an in-process C-ABI extension (`gcs_rust_fs_py`) directly into a multi-threaded Tokio runtime instead of buffering in Python or hopping through `fsspecIO`.

```mermaid
flowchart LR
    subgraph PyLayer["Python Layer (gcsfs)"]
        Caller["Caller (info / cat_file / pipe_file / open)"]
        ExtFS["ExtendedGcsFileSystem & GCSFileSystem (core.py, extended_gcsfs.py)"]
        FileObj["GCSFile (cache_type=none, _rust_file)"]
        Adapter["Python Adapter (rust_backend.py)"]
        Legacy["Python aiohttp / fsspecIO (ls, find, rm, cp_file, mv)"]
    end

    subgraph PyO3Layer["PyO3 Extension (gcs_rust_fs_py / lib.rs)"]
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
    ExtFS -->|"use_rust_fs=True"| Adapter
    ExtFS -->|"open()"| FileObj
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

For example, when a data loader opens a 20 GiB shard with `GCSFileSystem(use_rust_fs=True, rust_transport="http", cache_timeout=0)` and streams 8 MiB reads:

1. `GCSFileSystem.__init__` suppresses `AsyncFileSystem` loop creation and rebinds `self.info`, `self.cat_file`, and `self.pipe_file` to `_direct_*_sync` after `bind_gcs_sync_methods(self)`.
2. `fs.open(path, "rb")` skips `_sync_lookup_bucket_layout` in `ExtendedGcsFileSystem._open` and constructs `GCSFile` directly.
3. `GCSFile.__init__` forces `cache_type="none"`, opens `self._rust_file` via `RustGcsFile.open_sync` before `super().__init__()`, injects the open-time `size`, and restores `self._details` so `AbstractBufferedFile` skips a second `info()` RPC.
4. Each `f.read(8 MiB)` enters `RustGcsFile.read`, drops the GIL via `py.detach()`, blocks on Tokio while `CachedFs<GcsFs>` serves prefetched Mode 1 folios (or `RemoteFs` streams from `gcsfs-sidecar`), updates the atomic cursor, and copies the slice into `PyBytes`.
5. `f.close()` calls `rust_file.close()` directly in `_close_impl()`, sets `self.forced = True` and `self.closed = True`, and returns without invoking `super().close()` or touching `self.gcsfs.loop`. Across the entire lifecycle, `fs._loop` stays `None`.

---

## 3. PyO3 Native Extension (`rust/gcs_rust_fs_py`)

The extension builds as a `cdylib` (`gcs_rust_fs_py` v0.1.1) via `maturin>=1.7,<2.0` (`pyo3` 0.29 with `extension-module`, `pyo3-async-runtimes` 0.29 with `tokio-runtime`, `tokio` 1 multi-thread, `bytes` 1, and `gcs-rust-fs` 0.1.1).

**Runtime and FFI execution model.** On module import, `#[pymodule] fn gcs_rust_fs_py` calls `init_runtime()`, creating a global multi-threaded Tokio runtime (`GCSFS_RUST_WORKER_THREADS`, default 32) registered with `pyo3_async_runtimes::tokio::init`. It exports six functions (`info`, `cat_file`, `pipe_file`, plus `*_async` variants) and one class (`RustGcsFile`):

- **Direct sync path** (`info`, `cat_file`, `pipe_file`, and all `RustGcsFile` methods): immediately releases the GIL via `py.detach(|| runtime.block_on(...))` so multiple Python threads enter Tokio concurrently without hopping through `fsspecIO`.
- **Async bridge path** (`info_async`, `cat_file_async`, `pipe_file_async`): wraps Tokio futures with `pyo3_async_runtimes::tokio::future_into_py` for `asynchronous=True` callers, `simple_upload`, and `cat_file(..., concurrency > 1)`, re-acquiring the GIL (`Python::attach`) only to construct the Python return value.

**Backend dispatch (`RustBackend`) and `FS_CACHE`.** A process-global `FS_CACHE: StdMutex<Option<HashMap<CacheKey, RustBackend>>>` keyed by `(transport, endpoint, uds_path)` holds `Direct(Arc<CachedFs<GcsFs>>)` or `RemoteUds(Arc<RemoteFs>)`. In `get_backend()`, a non-empty `uds_path` (or `GCSFS_RUST_UDS_PATH`) takes precedence and connects via `RemoteFs::connect_uds_with_pool_size`. Otherwise, `"http"`/`"json"`/`"rest"` selects `Transport::Http` (all other values select `Transport::Grpc`), `endpoint` falls back to `STORAGE_EMULATOR_HOST` (ignoring empty strings and `https://storage.googleapis.com`), and `GcsFs::builder().from_env()` is wrapped in `CachedFs` with Mode 1 drop-behind readahead (`page_size=256 KiB`, `max_inflight_bytes=4 GiB`, `cache=None`). Passing `uncached=true` on `Direct` calls `cached.inner().info()` directly to bypass `DirCache`; on `RemoteUds`, cache policy is controlled by the sidecar flags. The `FS_CACHE` lock is dropped during async client construction, so cold concurrent threads can race once with last-writer-wins semantics.

| Environment Variable | Purpose | Default |
| :--- | :--- | :--- |
| `GCSFS_USE_RUST_FS` | Enables Rust backend when `"1"` | `"0"` |
| `GCSFS_RUST_UDS_PATH` | UDS socket path selecting `RemoteFs` sidecar mode | None (Direct) |
| `GCSFS_RUST_WORKER_THREADS` | Tokio worker thread count initialized on import | `32` |
| `GCS_RUST_FS_HTTP_POOL_SIZE` | Striped GCS HTTP clients inside `GcsFs` (Direct) | `48` |
| `GCS_RUST_FS_UDS_POOL_SIZE` | Pooled HTTP/2 channels opened by `RemoteFs` | `16` |
| `GCS_RUST_FS_RA_IO_SIZE_MB` | `ReadaheadConfig` `io_size` and `max_folio_size` (MiB) | `16` |
| `GCS_RUST_FS_RA_MAX_READAHEAD_MB` | Per-handle `max_readahead` window (MiB) | `256` |
| `GCS_RUST_FS_RA_MAX_INFLIGHT` | Max concurrent background prefetch tasks per handle | `24` |

**Buffer handoff semantics.** Writes (`pipe_file`, `pipe_file_async`, `RustGcsFile::write`) accept `PyBackedBytes` and wrap the Python `bytes` buffer in $O(1)$ via `Bytes::from_owner(data)` with zero allocation or copy under the GIL (non-`bytes` inputs are coerced in `rust_backend.py`). Reads (`cat_file`, `cat_file_async`, `RustGcsFile::read`, `read_range`) call `PyBytes::new(py, &data)` after Tokio completes, allocating and copying up to 8 MiB while holding the GIL (`Python::attach` in `cat_file_async`). That single-core GIL allocation/copy wall explains why single-process PyO3 reads plateau at ~5.6 GB/s at `24T`/`48T`—and why `asynchronous=True` (`cat_file_async`) hits the same ceiling rather than bypassing it (while `fs.open()` / `RustGcsFile` is sync-only)—whereas `48P` multi-process reads give each worker its own GIL and saturate the 20 GB/s NIC.

**Path, metadata, and error translation.** `format_path_with_generation` appends `#{generation}` when absent. `entry_to_py_dict` projects `gcs_rust_fs::Entry`/`ObjectStat` to gcsfs's camelCase dict schema, and `_finalize_info_dict` in `rust_backend.py` parses `mtime` and `ctime` via `fs._parse_timestamp`. `to_py_err` translates Rust `ErrorKind` variants to Python exceptions:

| `gcs-rust-fs` Source | Python Mapping (`lib.rs` + `rust_backend.py`) |
| :--- | :--- |
| `EntryKind::Directory` | `type="directory"`, `storageClass="DIRECTORY"`, `bucket` from prefix before `/` |
| `EntryKind::File` + `ObjectStat` | `name`, `size`, `bucket`, stringified `generation`/`metageneration`, optional `contentType`/`contentEncoding`/`cacheControl`/`contentDisposition`/`contentLanguage`/`storageClass`/`etag`/`kmsKeyName`/`componentCount`/`metadata`, base64 `crc32c` & `md5Hash`, RFC 3339 `timeCreated`/`updated`/`customTime` (+ parsed `ctime`/`mtime`) |
| `NotFound` / `AlreadyExists` | `FileNotFoundError` / `FileExistsError` |
| `PermissionDenied`, `Unauthenticated` | `PermissionError` |
| `IsADirectory` / `NotADirectory` | `IsADirectoryError` / `NotADirectoryError` |
| `InvalidPath`, `InvalidRange`, `InvalidConfig`, `Closed` | `ValueError` |
| `Unsupported` / `Timeout` / Other | `NotImplementedError` / `TimeoutError` / `IOError` |

---

## 4. Python Integration (`rust_backend.py`, `core.py`, `extended_gcsfs.py`)

**Stateful `RustGcsFile` handle.** `RustGcsFile` stores `inner: Arc<AsyncMutex<Box<dyn File>>>`, an `AtomicU64` cursor `pos`, and open-time snapshots of `size` and `Entry`. `info()` and `size()` return open-time metadata without a second RPC, and `tell()` reads `pos` with `Ordering::Relaxed` without locking the async mutex. `read`, `seek` (`whence` 0/1/2), `read_range`, `write`, `flush`, and `close` clone `inner`, release the GIL, lock the Tokio mutex, and execute on Tokio.

**Disabling `fsspecIO` (`fs._loop = None`).** In `fsspec`, `asynchronous=False` (sync caller) makes `AsyncFileSystem.__init__` spawn a background `fsspecIO` thread (`self._loop = loop or get_loop()`), whereas `asynchronous=True` assumes the caller owns its own event loop and leaves `self._loop = None`. Four hooks across `core.py` and `extended_gcsfs.py` keep `fsspecIO` disabled on the Rust path:

1. `GCSFileSystem.__init__` temporarily passes `asynchronous=True` to `super().__init__()` when `bypass_async_loop` is set so `get_loop()` is skipped, then restores `self.asynchronous` (`False`) and preserves `cache_timeout=0` instead of coercing it to `None`.
2. `ExtendedGcsFileSystem.__init__` passes raw `self._loop` instead of `self.loop` to `weakref.finalize` (avoiding `AsyncFileSystem.loop`'s PID fork-safety check during cleanup).
3. Immediately after `bind_gcs_sync_methods(self)`, `GCSFileSystem.__init__` rebinds `self.info`, `self.cat_file`, and `self.pipe_file` to `_direct_info_sync` (checks `dircache` first; falls back to `asyn.sync` for bucket roots or async mode), `_direct_cat_file_sync` (empty-range short-circuit when `concurrency == 1`), and `_direct_pipe_file_sync` (calls `invalidate_cache(self._parent(path))` synchronously).
4. `ExtendedGcsFileSystem._lookup_bucket_layout` and `_open` short-circuit when `use_rust_fs is True`, skipping `_sync_lookup_bucket_layout` and instantiating `GCSFile` directly.

**Unified `GCSFile._rust_file` delegation and fallback behavior.** Guarded by strict identity (`getattr(gcsfs, "use_rust_fs", False) is True`) so `MagicMock` tests never trigger Rust, `GCSFile` replaces separate reader/writer branches with one handle `self._rust_file`, forces `cache_type="none"`, and skips `_start_deferred_close_worker()`. `read`, `seek`, `tell`, `write`, `flush`, `_fetch_range`, `close` (reading `_loop` instead of `loop`), `_close_impl` (invalidating `self.path` cache synchronously on write autocommit without calling `super().close()`), and `discard` delegate directly to `self._rust_file`. `gcsfs/rust_backend.py` owns lazy `ImportError` handling for `gcs_rust_fs_py`, `_resolve_rust_write_mode` (`create`/`if_generation_match=0` -> `"create"`, non-zero -> `NotImplementedError`), metadata stringification, `uncached=(fs.cache_timeout == 0)` and `rust_uds_path` forwarding, and synthetic pipe responses. Because `AsyncFileSystem.loop` is not lazy (it simply returns `self._loop`), leaving `self._loop = None` does **not** make `fsspecIO` lazily optional: in `asynchronous=False` mode, calling any unmigrated sync method (`ls`, `rm`, `find`, `mv`, bucket-root `info`, or `cat_file(..., concurrency>1)`) raises `RuntimeError: Loop is not running`. Under `asynchronous=True`, `_info`, `_cat_file_sequential`, `_pipe_file`, and `simple_upload` call the `*_async` PyO3 entry points, and unmigrated async methods (`await fs._ls(...)`) run on the caller's own `asyncio` loop.

---

## 5. Measured Performance Summary (`US-WEST4`, `20 GiB`)

Full methodology and per-workload tables live in [`docs/four_stack_20gb_benchmark_report.md`](../four_stack_20gb_benchmark_report.md) (`c4-standard-192`, `gs://princer-flat`, `Transport::Http`, `cache_timeout=0`, 8 MiB sequential chunks):

- **Single-worker sequential read (20 GiB):** Direct PyO3 reaches 3,425 MB/s (6.27 s, 6.42 cores, 1.36 GiB peak RSS)—4.42x over pure Python (774 MB/s, 0.96 cores) and 83.4% of Native Rust (4,106 MB/s). PyO3 `RemoteFs` UDS reaches 2,792 MB/s (3.60x) with 0.98 client cores and 177 MiB client RSS.
- **Multi-threaded single-process read (`24T` / `48T`):** Direct PyO3 hits 5,746 / 5,568 MB/s and PyO3 `RemoteFs` hits 5,574 / 5,369 MB/s (8.3x–8.8x over pure Python's 656 / 647 MB/s), capped by GIL serialization on `PyBytes::new`.
- **Multi-process read (`24P` / `48P`, `spawn`):** Direct PyO3 reaches 17,107 / 20,257 MB/s with lower RSS than pure Python (7.07 / 14.56 GiB vs. 8.33 / 15.59 GiB). PyO3 `RemoteFs` reaches 18,598 / 20,420 MB/s (97.4% of Native Rust `48T`) at 4.49 / 8.57 GiB total client RSS across 24–48 processes into one shared `gcsfs-sidecar` (bound sidecar RSS with `GCS_RUST_FS_RA_MAX_READAHEAD_MB=64`; default 384 MiB/handle uses 31.5–53.3 GiB).
- **Metadata, random reads, and writes (`1T`):** Uncached `info()` p50 is 25.95 ms Direct (0.01 cores) and 26.64 ms UDS (0.04 cores) vs. 22.24 ms pure Python (0.08 cores), reflecting upstream `tokio::join!` waiting on `ListObjects` instead of racing `GetObject` (`tokio::select!`). 1 MiB random reads measure 44.43 ms Direct and 41.12 ms UDS vs. 39.11 ms pure Python. On 200 MiB writes, Direct PyO3 `pipe_file` hits 219.24 MB/s (1.47x over pure Python's 148.97 MB/s), while streaming `open("wb")` sits near parity (99.5–102.1 MB/s vs. 105.0 MB/s).

---

## 6. Alternatives Considered

- **Route sync PyO3 calls through `fsspecIO` + `future_into_py`:** Attractive because it reuses `asyn.sync_wrapper` with only `*_async` Rust entry points. Ruled out because every call incurs four cross-thread wakeups and three GIL acquisitions, making 1 MiB `rust_http` reads slower (37.82 ms p50) than pure Python (33.61 ms) vs. 29.49 ms with direct `py.detach()`. *Rejected by author.*
- **Keep `AbstractBufferedFile` caching in front of `RustGcsFile`:** Attractive because `GCSFile` only hooks `_fetch_range` and `_upload_chunk`. Ruled out because `AbstractBufferedFile` triggers Python `BackgroundPrefetcher` on `fsspecIO` or stateless range fetches that bypass `CachedFs` Mode 1 stateful readahead, add extra copies, and issue a duplicate `info()` RPC on `open("rb")`. *Rejected by author.*
- **Pure-Python `grpc.aio` UDS client (`gcsfs/uds_grpc_backend.py`) instead of PyO3:** Attractive because `gcsfs` stays pure Python with no compiled wheels. Benchmarked against the exact same `gcsfs-sidecar` daemon, it runs 2.91x slower at 1 worker (959 vs. 2,792 MB/s), stalls at 1,301–1,323 MB/s on `24T`/`48T`, and peaks at 11,602 MB/s on `48P` (slower than pure Python `gcsfs`) while consuming 2.0x the client RSS (17.23 vs. 8.57 GiB) and 40% more client CPU (67.29 vs. 48.10 cores) than PyO3 `RemoteFs`. *Rejected by author as the primary binding; kept in PR #9 as a benchmark comparator.*
- **Copy write buffers as `Vec<u8>` instead of `PyBackedBytes`:** Simpler PyO3 signature, but allocates and copies up to 200 MiB under the GIL on every write. Switching to `PyBackedBytes` + `Bytes::from_owner` cut 1–4 MiB write CPU by 3.4x–4.1x. *Rejected by author.*

---

## 7. Production Gap Register and Rollout Constraints

All nine gaps below exist in PR #9 (`47b9955`) and must be resolved before removing experimental status:

| Gap | As-Built PR #9 Behavior and Risk | Open Production Resolution |
| :--- | :--- | :--- |
| 1. Auth & config isolation | `get_backend` uses `GcsFs::builder().from_env()` and keys `FS_CACHE` only by `(transport, endpoint, uds_path)`, ignoring `GCSFileSystem` `token`, `project`, `requester_pays`, proxy, and `version_aware`; distinct instances share one client. | Bridge Python `google.auth` credentials/options across PyO3 and key `FS_CACHE` by identity/config scope; define trust boundary for shared UDS sockets. |
| 2. `os.fork()` deadlock | `#[pymodule]` calls `init_runtime()` eagerly at import, spawning 32 Tokio threads that deadlock child processes if forked. | Defer Tokio initialization until first use and add PID-tracking or `os.register_at_fork` guards. |
| 3. Bucket-layout bypass | `ExtendedGcsFileSystem._lookup_bucket_layout` and `_open` hardcode `STANDARD / NON_HIERARCHICAL` and `GCSFile`, breaking Zonal/MRD, RCU, and HNS routing. | Preserve layout-aware dispatch for Zonal, RCU, and HNS without re-introducing `fsspecIO` hops on standard buckets. |
| 4. Read-side GIL copy | `PyBytes::new(py, &data)` allocates and copies up to 8 MiB under the GIL, capping single-process reads at ~5.6 GB/s for both `24T`/`48T` and `asynchronous=True` (`cat_file_async`). | Add `GCSFile.readinto(memoryview)` copying outside the GIL, return a `__buffer__` wrapper owning `bytes::Bytes`, or target free-threaded Python (`3.14t`). |
| 5. Dual metadata cache drift | `ls`, `rm`, `cp_file`, `mv`, and `mkdir` remain in Python while `RustBackend::Direct` enables `CachedFs` `DirCache`, risking stale Rust metadata when `cache_timeout != 0`. | Disable Rust `DirCache` when `gcsfs.dircache` is active or unify mutations and cache invalidation. |
| 6. Synthetic write checks & `discard()` | `pipe_file` returns `generation: None` and validates locally hashed bytes against itself; `GCSFile.write` updates `self.checker` without validating on `close()`; `discard()` drops `_rust_file` without aborting uploads. | Return server `ObjectStat` (`generation`, `crc32c`, `md5Hash`) from `gcs-rust-fs` `pipe_file` / `File::close()` and expose upload abort on `discard()`. |
| 7. Unmigrated sync calls crash | `bypass_async_loop` leaves `self._loop = None` and `AsyncFileSystem.loop` is not lazy; any unmigrated sync call (`ls`, `rm`, `find`, `mv`, bucket-root `info`, `cat_file(..., concurrency>1)`) raises `RuntimeError: Loop is not running`. | Override `@property def loop` to lazily call `get_loop()` on first sync fallback when `not self.asynchronous`, or migrate remaining operations to Rust. |
| 8. Env-only loop bug & pickling | `GCSFileSystem.__init__` computes `bypass_async_loop` from the `use_rust_fs` arg before reading `GCSFS_USE_RUST_FS=1`, so env-only opt-in still spawns `fsspecIO`. `GCSFile` pickling does not handle `_rust_file`. | Resolve `GCSFS_USE_RUST_FS` before `super().__init__()` and strip/reopen `_rust_file` in `GCSFile` pickling hooks. |
| 9. Packaging & crates.io | `Cargo.toml` uses local path `/home/princer_google_com/dev/gcs-rust-fs`; root `pyproject.toml` builds pure Python via `hatchling` with no wheel pipeline. | Publish `gcs-rust-fs` to crates.io and ship `gcs_rust_fs_py` as an optional prebuilt wheel extra (`pip install gcsfs[rust]`). |

**Rollout and runtime guards:** Default `use_rust_fs=False` preserves existing behavior; `rust_backend.py` catches `ImportError` lazily when the extension is absent; rollback is an immediate flag flip with no storage migration. Multi-process callers on PR #9 must use `multiprocessing.get_context("spawn")`. Upstream `gcs-rust-fs` improvements (racing `GetObject` via `tokio::select!` and pre-allocating `BytesMut` from `Content-Length`) will additionally close the 3.7 ms `info()` latency gap and reduce 4 MiB read CPU.

---

## 8. File Inventory (PR #9) and Verification

Relative links resolve from `docs/designs/`.

| File | Action | Role in PR #9 (`47b9955`) |
| :--- | :--- | :--- |
| [`rust/gcs_rust_fs_py/Cargo.toml`](../../rust/gcs_rust_fs_py/Cargo.toml), [`Cargo.lock`](../../rust/gcs_rust_fs_py/Cargo.lock) | Create | `cdylib` manifest (`gcs-rust-fs` 0.1.1, PyO3 0.29, Tokio 1) and lockfile |
| [`rust/gcs_rust_fs_py/pyproject.toml`](../../rust/gcs_rust_fs_py/pyproject.toml) | Create | `maturin` build config for `gcs_rust_fs_py` (`requires-python >=3.10`) |
| [`rust/gcs_rust_fs_py/src/lib.rs`](../../rust/gcs_rust_fs_py/src/lib.rs) | Create | PyO3 module (667 lines): Tokio runtime, `RustBackend`/`FS_CACHE`, sync/async FFI, `RustGcsFile`, schema & error mappers |
| [`gcsfs/rust_backend.py`](../../gcsfs/rust_backend.py) | Create | Python adapter (259 lines): lazy bridge import, mode/metadata helpers, `rust_*` sync/async entry points |
| [`gcsfs/core.py`](../../gcsfs/core.py) | Modify | `GCSFileSystem` flags, `bypass_async_loop`, `_direct_*_sync` rebinding, `GCSFile._rust_file` delegation, `simple_upload` hook |
| [`gcsfs/extended_gcsfs.py`](../../gcsfs/extended_gcsfs.py) | Modify | `self._loop` finalizer fix and short-circuiting `_lookup_bucket_layout` / `_open` when `use_rust_fs is True` |
| [`gcsfs/tests/test_gcs_rust_fs_poc.py`](../../gcsfs/tests/test_gcs_rust_fs_poc.py) | Create | 25 parameterized tests covering `info`, `cat_file`, `pipe_file`, `open`/`seek`/`tell`, `fs._loop is None`, and UDS `RemoteFs` |
| [`gcsfs/uds_grpc_backend.py`](../../gcsfs/uds_grpc_backend.py), `gcsfs/_proto/*` (3 files) | Create | Scenario 3 pure-Python `grpc.aio` UDS comparator and generated protobuf stubs |
| [`rust/gcs_rust_fs_py/bench_live_regional.py`](../../rust/gcs_rust_fs_py/bench_live_regional.py), [`benchmarks/bench_four_stacks_20gb.py`](../../benchmarks/bench_four_stacks_20gb.py), [`results_four_stacks_20gb.json`](../../benchmarks/results_four_stacks_20gb.json) | Create | Regional `1–4 MiB` and four-stack `20 GiB` benchmark harnesses (`/proc/<pid>` CPU/RSS sampler) and raw JSON dataset |
| [`docs/gcs_rust_fs_poc.md`](../gcs_rust_fs_poc.md), [`docs/designs/four_stack_20gb_benchmark_plan.md`](./four_stack_20gb_benchmark_plan.md), [`docs/four_stack_20gb_benchmark_report.md`](../four_stack_20gb_benchmark_report.md), [`docs/designs/gcs_rust_fs_pyo3_integration.md`](./gcs_rust_fs_pyo3_integration.md) | Create | PoC writeup, benchmark plan, benchmark report, and this PyO3 integration design doc |

```bash
# Build PyO3 extension (and optional sidecar binary from gcs-rust-fs for UDS tests)
maturin develop --release --manifest-path rust/gcs_rust_fs_py/Cargo.toml

# Run PyO3 integration suite (storage-testbench or live bucket) + default regression tests
GCSFS_TEST_BUCKET=princer-flat pytest gcsfs/tests/test_gcs_rust_fs_poc.py -v
pytest gcsfs/tests/test_core.py gcsfs/tests/test_extended_gcsfs.py

# Static analysis and live 20 GiB scaling check
cargo clippy --manifest-path rust/gcs_rust_fs_py/Cargo.toml -- -D warnings
flake8 gcsfs/rust_backend.py gcsfs/core.py gcsfs/extended_gcsfs.py gcsfs/tests/test_gcs_rust_fs_poc.py
python benchmarks/bench_four_stacks_20gb.py --scenarios s2_pyo3_direct,s4_pyo3_remotefs --max-duration-secs 120
```

---

*Drafted with EGM*
