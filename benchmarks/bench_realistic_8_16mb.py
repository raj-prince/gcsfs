#!/usr/bin/env python3
"""Realistic 8 MiB & 16 MiB Workload Benchmark Suite (Flat Bucket, US-WEST4, HTTP).

Benchmarks Pure Python `gcsfs` (`s1_python`) vs. Direct PyO3 `CachedFs<GcsFs>` (`s2_pyo3_direct`)
on 8 MiB and 16 MiB sequential and random reads across 1W, 24P, 48P, and 48T.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import gcsfs

CLK_TCK = int(os.sysconf("SC_CLK_TCK"))


def _read_pid_ticks_and_rss_kb(pid: int) -> tuple[int, int] | None:
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as f:
            stat_str = f.read()
        rparen = stat_str.rfind(")")
        if rparen < 0:
            return None
        fields = stat_str[rparen + 2 :].split()
        ticks = int(fields[11]) + int(fields[12])

        rss_kb = 0
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
                    break
        return ticks, rss_kb
    except OSError:
        return None


class ProcessResourceSampler:
    """Samples CPU ticks and VmRSS across client PID(s) at 50ms intervals."""

    def __init__(self, client_pids: list[int] | None = None, interval_s: float = 0.05) -> None:
        self.client_pids = list(client_pids) if client_pids else [os.getpid()]
        self.interval_s = interval_s
        self._stop_evt = threading.Event()
        self._thread: threading.Thread | None = None
        self._t_start = 0.0
        self._init_ticks: dict[int, int] = {}
        self._last_ticks: dict[int, int] = {}
        self._rss_samples_kb: list[int] = []

    def _sample_once(self, is_init: bool = False) -> None:
        rss_sum = 0
        for pid in self.client_pids:
            res = _read_pid_ticks_and_rss_kb(pid)
            if res is not None:
                ticks, rss_kb = res
                if is_init or pid not in self._init_ticks:
                    self._init_ticks[pid] = ticks
                self._last_ticks[pid] = ticks
                rss_sum += rss_kb
        self._rss_samples_kb.append(rss_sum)

    def _run_loop(self) -> None:
        while not self._stop_evt.wait(self.interval_s):
            self._sample_once(is_init=False)

    def start(self) -> ProcessResourceSampler:
        self._t_start = time.perf_counter()
        self._sample_once(is_init=True)
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> dict[str, float]:
        self._stop_evt.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._sample_once(is_init=False)
        wall_s = max(1e-6, time.perf_counter() - self._t_start)

        delta_ticks = sum(
            max(0, self._last_ticks.get(pid, 0) - init_t)
            for pid, init_t in self._init_ticks.items()
        )
        cpu_cores = (delta_ticks / CLK_TCK) / wall_s
        avg_rss_mib = (
            (sum(self._rss_samples_kb) / len(self._rss_samples_kb)) / 1024.0
            if self._rss_samples_kb
            else 0.0
        )
        peak_rss_mib = (
            max(self._rss_samples_kb) / 1024.0 if self._rss_samples_kb else 0.0
        )
        return {
            "avg_cpu_pct": round(cpu_cores * 100.0, 1),
            "avg_cpu_cores": round(cpu_cores, 2),
            "avg_rss_mib": round(avg_rss_mib, 1),
            "peak_rss_mib": round(peak_rss_mib, 1),
        }


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (p / 100.0) * (len(sorted_vals) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = rank - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def generate_random_offsets(
    file_size: int, read_size: int, count: int, seed_offset: int = 0
) -> list[int]:
    """Deterministic SplitMix64 16 MiB-aligned non-overlapping offsets (identical to Rust)."""
    align = max(16 * 1024 * 1024, read_size)
    slots = max(1, (file_size - read_size) // align)
    if count > slots:
        raise ValueError(f"Requested {count} unique slots, but only {slots} available")
    mask = (1 << 64) - 1
    state = (0x9E37_79B9_7F4A_7C15 + seed_offset * 0xBF58_476D_1CE4_E5B9) & mask
    used: set[int] = set()
    offsets: list[int] = []
    while len(offsets) < count:
        state = (state + 0x9E37_79B9_7F4A_7C15) & mask
        z = state
        z = ((z ^ (z >> 30)) * 0xBF58_476D_1CE4_E5B9) & mask
        z = ((z ^ (z >> 27)) * 0x94D0_49BB_1331_11EB) & mask
        z = z ^ (z >> 31)
        slot = z % slots
        if slot not in used:
            used.add(slot)
            offsets.append(int(slot * align))
    return offsets


def shard_path_for_worker(base_path: str, worker_idx: int, total_workers: int) -> str:
    if total_workers <= 1:
        return base_path
    if base_path.endswith(".bin"):
        stem = base_path[:-4]
        return f"{stem}_{worker_idx:02d}.bin"
    return f"{base_path}_{worker_idx:02d}"


def make_fs(scenario: str) -> gcsfs.GCSFileSystem:
    if scenario == "s1_python":
        return gcsfs.GCSFileSystem(
            use_rust_fs=False,
            use_uds_grpc=False,
            cache_timeout=0,
        )
    if scenario == "s2_pyo3_direct":
        return gcsfs.GCSFileSystem(
            use_rust_fs=True,
            rust_transport="http",
            rust_uds_path=None,
            cache_timeout=0,
        )
    raise ValueError(f"Unknown scenario: {scenario}")


_MP_BARRIER: Any = None


def _init_mp_pool(barrier: Any) -> None:
    global _MP_BARRIER
    _MP_BARRIER = barrier
    # Match exact multi-process tuning from the original PoC (bench_four_stacks_20gb.py)
    os.environ.setdefault("GCSFS_RUST_WORKER_THREADS", "4")
    os.environ.setdefault("GCS_RUST_FS_HTTP_POOL_SIZE", "4")
    os.environ.setdefault("GCS_RUST_FS_RA_MAX_READAHEAD_MB", "64")
    os.environ.setdefault("GCS_RUST_FS_RA_MAX_INFLIGHT", "4")


def _parse_concurrency(spec: str) -> tuple[int, str]:
    if spec == "1" or spec == "1W" or spec == "1T":
        return 1, "thread"
    if spec.endswith("T"):
        return int(spec[:-1]), "thread"
    if spec.endswith("P"):
        return int(spec[:-1]), "process"
    return int(spec), "thread"


def _rand_worker_fn(
    scenario: str,
    shard_path: str,
    read_size: int,
    num_reads: int,
    max_duration_secs: float,
    worker_idx: int,
    barrier: Any,
) -> tuple[int, float, list[float]]:
    f = None
    try:
        fs = make_fs(scenario)
        info = fs.info(shard_path)
        file_size = int(info["size"])
        offsets = generate_random_offsets(file_size, read_size, num_reads, seed_offset=worker_idx)
        f = fs.open(shard_path, "rb", block_size=read_size)
    except BaseException:
        try:
            barrier.abort()
        except Exception:
            pass
        if f is not None:
            f.close()
        raise

    try:
        barrier.wait()
        t_start = time.perf_counter()
        total_bytes = 0
        lats_ms: list[float] = []
        for off in offsets:
            now = time.perf_counter()
            if now - t_start >= max_duration_secs:
                break
            t0 = now
            f.seek(off)
            chunk = f.read(read_size)
            lats_ms.append((time.perf_counter() - t0) * 1000.0)
            if len(chunk) != read_size:
                raise RuntimeError(
                    f"Short random read on {shard_path}@{off}: got {len(chunk)}, expected {read_size}"
                )
            total_bytes += len(chunk)
        elapsed = time.perf_counter() - t_start
        return total_bytes, elapsed, lats_ms
    finally:
        f.close()


def _mp_rand_pool_task(
    args: tuple[str, str, int, int, float, int]
) -> tuple[int, float, list[float]]:
    scenario, shard_path, read_size, num_reads, max_duration_secs, worker_idx = args
    return _rand_worker_fn(
        scenario, shard_path, read_size, num_reads, max_duration_secs, worker_idx, _MP_BARRIER
    )


def _seq_worker_fn(
    scenario: str,
    shard_path: str,
    chunk_size: int,
    max_duration_secs: float,
    barrier: Any,
) -> tuple[int, float, list[float]]:
    f = None
    try:
        fs = make_fs(scenario)
        f = fs.open(shard_path, "rb", block_size=chunk_size)
    except BaseException:
        try:
            barrier.abort()
        except Exception:
            pass
        if f is not None:
            f.close()
        raise

    try:
        barrier.wait()
        t_start = time.perf_counter()
        total_bytes = 0
        lats_ms: list[float] = []
        while True:
            now = time.perf_counter()
            if now - t_start >= max_duration_secs:
                break
            t0 = now
            data = f.read(chunk_size)
            t1 = time.perf_counter()
            if not data:
                break
            total_bytes += len(data)
            lats_ms.append((t1 - t0) * 1000.0)
        elapsed = time.perf_counter() - t_start
        return total_bytes, elapsed, lats_ms
    finally:
        f.close()


def _mp_seq_pool_task(args: tuple[str, str, int, float]) -> tuple[int, float, list[float]]:
    scenario, shard_path, chunk_size, max_duration_secs = args
    return _seq_worker_fn(scenario, shard_path, chunk_size, max_duration_secs, _MP_BARRIER)


def run_random(
    scenario: str,
    base_path: str,
    concurrency_spec: str,
    io_size_mb: int,
    num_reads: int,
    max_duration_secs: float,
) -> dict[str, Any]:
    num_workers, mode = _parse_concurrency(concurrency_spec)
    read_size = io_size_mb * 1024 * 1024
    shards = [shard_path_for_worker(base_path, i, num_workers) for i in range(num_workers)]

    if mode == "thread":
        make_fs(scenario).info(shards[0])
        barrier = threading.Barrier(num_workers + 1)
        with ThreadPoolExecutor(max_workers=num_workers) as ex:
            futs = [
                ex.submit(
                    _rand_worker_fn,
                    scenario,
                    shards[i],
                    read_size,
                    num_reads,
                    max_duration_secs,
                    i,
                    barrier,
                )
                for i in range(num_workers)
            ]
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                for fut in futs:
                    fut.result()
                raise
            sampler = ProcessResourceSampler(client_pids=[os.getpid()], interval_s=0.05).start()
            results = [fut.result() for fut in futs]
            resources = sampler.stop()
    else:
        ctx = mp.get_context("spawn")
        barrier = ctx.Barrier(num_workers + 1)
        tasks = [
            (scenario, shards[i], read_size, num_reads, max_duration_secs, i)
            for i in range(num_workers)
        ]
        with ctx.Pool(
            processes=num_workers, initializer=_init_mp_pool, initargs=(barrier,)
        ) as pool:
            worker_pids = [
                p.pid for p in getattr(pool, "_pool", []) if getattr(p, "pid", None) is not None
            ]
            async_res = pool.map_async(_mp_rand_pool_task, tasks)
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                async_res.get()
                raise
            sampler = ProcessResourceSampler(
                client_pids=[os.getpid()] + worker_pids, interval_s=0.05
            ).start()
            results = async_res.get()
            resources = sampler.stop()

    total_bytes = sum(r[0] for r in results)
    wall_s = max(r[1] for r in results)
    all_lats: list[float] = []
    for r in results:
        all_lats.extend(r[2])
    all_lats.sort()

    total_reads = len(all_lats)
    target_reads = num_workers * num_reads
    capped = total_reads < target_reads
    mean_ms = sum(all_lats) / total_reads if total_reads else 0.0
    mb_s = (total_bytes / 1e6) / wall_s if wall_s > 0 else 0.0
    mib_s = (total_bytes / (1024.0 * 1024.0)) / wall_s if wall_s > 0 else 0.0
    iops = total_reads / wall_s if wall_s > 0 else 0.0

    res = {
        "scenario": scenario,
        "workload": "random",
        "io_size_mb": io_size_mb,
        "concurrency": concurrency_spec,
        "workers": num_workers,
        "mode": mode,
        "reads_per_worker_target": num_reads,
        "completed_reads": total_reads,
        "target_reads": target_reads,
        "time_capped": capped,
        "total_bytes": total_bytes,
        "total_gib": round(total_bytes / (1024.0**3), 2),
        "wall_s": round(wall_s, 3),
        "mean_ms": round(mean_ms, 2),
        "p50_ms": round(percentile(all_lats, 50.0), 2),
        "p90_ms": round(percentile(all_lats, 90.0), 2),
        "p99_ms": round(percentile(all_lats, 99.0), 2),
        "iops": round(iops, 2),
        "mb_s": round(mb_s, 2),
        "mib_s": round(mib_s, 2),
        "resources": resources,
    }
    cap_tag = f" [CAPPED @ {max_duration_secs:g}s]" if capped else ""
    print(
        f"[RANDOM {io_size_mb}MiB | {concurrency_spec:>3s} | {scenario:<14s}] "
        f"{total_reads}/{target_reads} reads ({res['total_gib']} GiB) in {res['wall_s']}s -> "
        f"{res['mb_s']} MB/s ({res['mib_s']} MiB/s), IOPS={res['iops']}, "
        f"p50={res['p50_ms']}ms p90={res['p90_ms']}ms p99={res['p99_ms']}ms | "
        f"CPU={resources['avg_cpu_cores']}c, RSS={resources['avg_rss_mib']}/{resources['peak_rss_mib']} MiB{cap_tag}",
        flush=True,
    )
    return res


def run_sequential(
    scenario: str,
    base_path: str,
    concurrency_spec: str,
    io_size_mb: int,
    max_duration_secs: float,
) -> dict[str, Any]:
    num_workers, mode = _parse_concurrency(concurrency_spec)
    chunk_size = io_size_mb * 1024 * 1024
    shards = [shard_path_for_worker(base_path, i, num_workers) for i in range(num_workers)]

    if mode == "thread":
        make_fs(scenario).info(shards[0])
        barrier = threading.Barrier(num_workers + 1)
        with ThreadPoolExecutor(max_workers=num_workers) as ex:
            futs = [
                ex.submit(
                    _seq_worker_fn,
                    scenario,
                    shards[i],
                    chunk_size,
                    max_duration_secs,
                    barrier,
                )
                for i in range(num_workers)
            ]
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                for fut in futs:
                    fut.result()
                raise
            sampler = ProcessResourceSampler(client_pids=[os.getpid()], interval_s=0.05).start()
            results = [fut.result() for fut in futs]
            resources = sampler.stop()
    else:
        ctx = mp.get_context("spawn")
        barrier = ctx.Barrier(num_workers + 1)
        tasks = [(scenario, shards[i], chunk_size, max_duration_secs) for i in range(num_workers)]
        with ctx.Pool(
            processes=num_workers, initializer=_init_mp_pool, initargs=(barrier,)
        ) as pool:
            worker_pids = [
                p.pid for p in getattr(pool, "_pool", []) if getattr(p, "pid", None) is not None
            ]
            async_res = pool.map_async(_mp_seq_pool_task, tasks)
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                async_res.get()
                raise
            sampler = ProcessResourceSampler(
                client_pids=[os.getpid()] + worker_pids, interval_s=0.05
            ).start()
            results = async_res.get()
            resources = sampler.stop()

    total_bytes = sum(r[0] for r in results)
    wall_s = max(r[1] for r in results)
    all_lats: list[float] = []
    for r in results:
        all_lats.extend(r[2])
    all_lats.sort()

    target_bytes = num_workers * 20 * (1024**3)
    total_gib = total_bytes / (1024.0**3)
    mb_s = (total_bytes / 1e6) / wall_s if wall_s > 0 else 0.0
    mib_s = (total_bytes / (1024.0 * 1024.0)) / wall_s if wall_s > 0 else 0.0
    capped = total_bytes < target_bytes
    mean_ms = sum(all_lats) / len(all_lats) if all_lats else 0.0

    res = {
        "scenario": scenario,
        "workload": "sequential",
        "io_size_mb": io_size_mb,
        "concurrency": concurrency_spec,
        "workers": num_workers,
        "mode": mode,
        "total_bytes": total_bytes,
        "total_gib": round(total_gib, 2),
        "target_gib": num_workers * 20,
        "time_capped": capped,
        "wall_s": round(wall_s, 3),
        "mean_ms": round(mean_ms, 2),
        "p50_ms": round(percentile(all_lats, 50.0), 2),
        "p90_ms": round(percentile(all_lats, 90.0), 2),
        "p99_ms": round(percentile(all_lats, 99.0), 2),
        "mb_s": round(mb_s, 2),
        "mib_s": round(mib_s, 2),
        "resources": resources,
    }
    cap_tag = f" [CAPPED @ {max_duration_secs:g}s]" if capped else ""
    print(
        f"[SEQ    {io_size_mb}MiB | {concurrency_spec:>3s} | {scenario:<14s}] "
        f"{res['total_gib']}/{res['target_gib']} GiB in {res['wall_s']}s -> "
        f"{res['mb_s']} MB/s ({res['mib_s']} MiB/s), "
        f"chunk p50={res['p50_ms']}ms p90={res['p90_ms']}ms p99={res['p99_ms']}ms | "
        f"CPU={resources['avg_cpu_cores']}c, RSS={resources['avg_rss_mib']}/{resources['peak_rss_mib']} MiB{cap_tag}",
        flush=True,
    )
    return res


def main() -> None:
    parser = argparse.ArgumentParser(description="Realistic 8 MiB / 16 MiB Flat-Bucket Benchmark")
    parser.add_argument("--path", default="gs://princer-flat/bench/bench_20GB.bin")
    parser.add_argument("--scenario", required=True, choices=["s1_python", "s2_pyo3_direct"])
    parser.add_argument("--workload", required=True, choices=["random", "sequential"])
    parser.add_argument("--io-size-mb", type=int, required=True)
    parser.add_argument("--concurrency", required=True)
    parser.add_argument("--rand-reads", type=int, default=None)
    parser.add_argument("--max-duration-secs", type=float, default=120.0)
    parser.add_argument("--json-out", required=True)
    parser.add_argument("--tag", default=None, help="Optional extra key suffix (e.g. ablation tag)")
    args = parser.parse_args()

    if args.workload == "random":
        n_reads = args.rand_reads
        if n_reads is None:
            n_reads = 50 if args.concurrency in ("1", "1W", "1T") else 100
        result = run_random(
            args.scenario,
            args.path,
            args.concurrency,
            args.io_size_mb,
            n_reads,
            args.max_duration_secs,
        )
    else:
        result = run_sequential(
            args.scenario,
            args.path,
            args.concurrency,
            args.io_size_mb,
            args.max_duration_secs,
        )

    all_results: dict[str, Any] = {}
    if os.path.exists(args.json_out):
        try:
            with open(args.json_out, "r", encoding="utf-8") as f:
                all_results = json.load(f)
        except Exception:
            all_results = {}

    key = f"{args.workload}_{args.io_size_mb}mib_{args.concurrency}_{args.scenario}"
    if args.tag:
        key = f"{key}_{args.tag}"
    all_results[key] = result

    os.makedirs(os.path.dirname(os.path.abspath(args.json_out)), exist_ok=True)
    with open(args.json_out, "w", encoding="utf-8") as f:
        json.dump(all_results, f, indent=2)


if __name__ == "__main__":
    main()
