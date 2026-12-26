"""MeetMind AI — ASR Overhead Regression Benchmark & Diagnostic (Q-0f F3).

Measures pure pipeline service overhead using StubProvider (0 network latency, 0 API cost):
1. In-process Redis micro-benchmark (PING, XADD MAXLEN ~5000, XREADGROUP)
   to isolate Docker-on-Windows WSL2 socket virtualization noise from application code.
2. Evaluates pipeline overhead across three execution modes:
   - production: ASR_BENCHMARK_MODE=0, tracemalloc disabled
   - stats: ASR_BENCHMARK_MODE=1, tracemalloc enabled
   - stats_no_tm: ASR_BENCHMARK_MODE=1, tracemalloc disabled
3. Computes per-stage latencies (parse, timeline, speaker, dedupe, serialize, xadd)
   and overall service-added latency (P50, P95, P99).
4. Provides --assert-p95-ms N flag returning exit code 1 if service-added P95 > N
   for automated use in git bisect run.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import platform
import socket
import statistics
import subprocess
import sys
import time
import urllib.request
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path

import redis.asyncio as aioredis
from dotenv import load_dotenv

if sys.platform == "win32":
    with contextlib.suppress(Exception):
        import ctypes

        ctypes.windll.winmm.timeBeginPeriod(1)

REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")

for p in (
    REPO_ROOT / "backend" / "gateway",
    REPO_ROOT / "backend" / "asr",
    REPO_ROOT / "backend" / "security",
    REPO_ROOT / "packages" / "shared-schemas" / "schemas_py",
):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from meetmind_schemas.events import encode_audio_frame  # noqa: E402
from meetmind_schemas.keys import (  # noqa: E402
    ACTIVE_MEETINGS_SET_KEY,
    audio_stream_key,
    events_stream_key,
    meeting_session_key,
    out_stream_key,
)

logger = logging.getLogger("overhead_bench")


def compute_percentiles(vals: list[float]) -> dict[str, float]:
    """Compute P50, P95, P99, max, mean from sample list."""
    if not vals:
        return {"n": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}
    s = sorted(vals)
    n = len(s)
    p50_idx = int(n * 0.50)
    p95_idx = min(n - 1, int(n * 0.95))
    p99_idx = min(n - 1, int(n * 0.99))
    return {
        "n": n,
        "p50": round(s[p50_idx], 3),
        "p95": round(s[p95_idx], 3),
        "p99": round(s[p99_idx], 3),
        "max": round(s[-1], 3),
        "mean": round(statistics.mean(s), 3),
    }


def get_free_port() -> int:
    """Acquire a free local loopback TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def run_redis_microbench(
    redis_url: str,
    iterations: int = 100,
) -> dict[str, dict[str, float]]:
    """Measure raw Redis round-trip latency for PING, XADD, and XREADGROUP."""
    r = aioredis.from_url(
        redis_url,
        decode_responses=False,
        socket_timeout=10.0,
        socket_connect_timeout=10.0,
        retry_on_timeout=True,
    )
    scratch_stream = f"mm:test:overhead_scratch:{uuid.uuid4().hex[:8]}"
    scratch_group = "bench_group"

    ping_lats: list[float] = []
    xadd_lats: list[float] = []
    xread_lats: list[float] = []

    try:
        # 1. Measure PING
        for _ in range(iterations):
            t0 = time.perf_counter()
            await r.ping()
            ping_lats.append((time.perf_counter() - t0) * 1000.0)

        # Create consumer group for XREADGROUP
        dummy_env = json.dumps({"test": "data" * 20}).encode()
        await r.xadd(scratch_stream, {"payload": dummy_env}, maxlen=5000)
        with contextlib.suppress(Exception):
            await r.xgroup_create(scratch_stream, scratch_group, id="0", mkstream=True)

        # 2. Measure XADD with MAXLEN ~5000
        for _ in range(iterations):
            t0 = time.perf_counter()
            await r.xadd(
                scratch_stream,
                {"payload": dummy_env},
                maxlen=5000,
                approximate=True,
            )
            xadd_lats.append((time.perf_counter() - t0) * 1000.0)

        # 3. Measure XREADGROUP
        for _ in range(iterations):
            t0 = time.perf_counter()
            await r.xreadgroup(
                scratch_group,
                "consumer_1",
                {scratch_stream: ">"},
                count=1,
                block=5,
            )
            xread_lats.append((time.perf_counter() - t0) * 1000.0)

    finally:
        with contextlib.suppress(Exception):
            await r.delete(scratch_stream)
        await r.aclose()

    return {
        "ping": compute_percentiles(ping_lats),
        "xadd_maxlen5000": compute_percentiles(xadd_lats),
        "xreadgroup": compute_percentiles(xread_lats),
    }


@dataclass
class SingleRunResult:
    mode: str
    repeat_idx: int
    duration_s: float
    chunks_sent: int
    finals_processed: int
    interims_processed: int
    service_added: dict[str, float]
    publish_lat: dict[str, float]
    stages: dict[str, dict[str, float]]
    loop_lag: dict[str, float]
    private_bytes_mb: float
    tracemalloc_mb: float


async def run_single_repeat(
    mode: str,
    repeat_idx: int,
    duration_s: float,
    redis_url: str,
) -> SingleRunResult:
    """Execute a single benchmark run under the specified mode."""
    health_port = get_free_port()
    tenant_id = "default"
    meeting_id = f"mtg_ovh_{uuid.uuid4().hex[:8]}"

    # Configure worker environment
    env = dict(os.environ)
    env["ASR_PROVIDER"] = "stub"
    env["ASR_HEALTH_PORT"] = str(health_port)
    env["REDIS_URL"] = redis_url
    env["ASR_RECONCILE_INTERVAL_MS"] = "100"
    env["ASR_OWNER_LEASE_TTL_MS"] = "15000"
    env["ASR_WORKER_MAX_MEETING_SECONDS"] = "3600"
    env["ASR_STUB_FAULT_CONFIG"] = json.dumps({"latency_ms": 0.0, "final_delay_ms": 0.0})

    if mode == "production":
        env["ASR_BENCHMARK_MODE"] = "0"
        env["ASR_DISABLE_TRACEMALLOC"] = "1"
    elif mode == "stats":
        env["ASR_BENCHMARK_MODE"] = "1"
        env["ASR_DISABLE_TRACEMALLOC"] = "0"
    elif mode == "stats_no_tm":
        env["ASR_BENCHMARK_MODE"] = "1"
        env["ASR_DISABLE_TRACEMALLOC"] = "1"
    else:
        raise ValueError(f"Unknown mode: {mode}")

    # Launch worker subprocess
    asr_proc = subprocess.Popen(
        [sys.executable, "-m", "meetmind_asr"],
        env=env,
        cwd=str(REPO_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )

    r = aioredis.from_url(
        redis_url,
        decode_responses=False,
        socket_timeout=10.0,
        socket_connect_timeout=10.0,
        retry_on_timeout=True,
    )
    a_key = audio_stream_key(tenant_id, meeting_id)
    e_key = events_stream_key(tenant_id, meeting_id)
    o_key = out_stream_key(tenant_id, meeting_id)
    s_key = meeting_session_key(tenant_id, meeting_id)

    try:
        # Wait for worker healthz endpoint to become ready
        ready = False
        for _ in range(50):
            await asyncio.sleep(0.1)
            if asr_proc.poll() is not None:
                out = asr_proc.stdout.read().decode(errors="replace") if asr_proc.stdout else ""
                raise RuntimeError(f"ASR worker exited early (code {asr_proc.returncode}):\n{out}")
            try:
                req = urllib.request.Request(f"http://127.0.0.1:{health_port}/healthz")
                with urllib.request.urlopen(req, timeout=1.0) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except Exception:
                pass

        if not ready:
            raise TimeoutError("ASR worker health endpoint failed to become ready")

        # Register meeting in active set, session state, and lifecycle stream
        session_data = {
            "meeting_id": meeting_id,
            "tenant_id": tenant_id,
            "sample_rate": 16000,
            "channels": 1,
            "language": "en",
            "keyterms": [],
            "created_at": int(time.time() * 1000),
        }
        await r.set(s_key, json.dumps(session_data), ex=3600)
        await r.sadd(ACTIVE_MEETINGS_SET_KEY, f"{tenant_id}|{meeting_id}")
        await r.xadd(
            "mm:system:lifecycle",
            {"event": "meeting_active", "tenant": tenant_id, "meeting_id": meeting_id},
        )

        # Wait up to 5s for pipeline to be active on worker
        pipeline_started = False
        for _ in range(50):
            await asyncio.sleep(0.1)
            try:
                req = urllib.request.Request(f"http://127.0.0.1:{health_port}/healthz?verbose=1")
                with urllib.request.urlopen(req, timeout=1.0) as resp:
                    h_data = json.loads(resp.read().decode())
                    if meeting_id in h_data.get("metrics", {}).get("pipelines", {}):
                        pipeline_started = True
                        break
            except Exception:
                pass

        if not pipeline_started:
            raise TimeoutError(f"Worker did not start pipeline for meeting {meeting_id}")

        # Stream audio chunks at 100ms pacing
        target_chunks = int(duration_s * 10)  # 10 chunks per second
        chunk_bytes = b"\x00" * 3200  # 100ms 16kHz mono PCM16

        client_seq = 0
        t_start = time.time()
        for i in range(target_chunks):
            client_seq += 1
            now_ms = int(time.time() * 1000)
            frame = encode_audio_frame(
                client_seq=client_seq,
                capture_ts_ms=now_ms,
                payload=chunk_bytes,
            )
            await r.xadd(a_key, {"audio_data": frame}, maxlen=5000, approximate=True)

            # Accurate pacing
            target_time = t_start + ((i + 1) * 0.1)
            sleep_s = target_time - time.time()
            if sleep_s > 0.001:
                await asyncio.sleep(sleep_s)

        # Allow worker 2.0s to finish remaining chunks
        await asyncio.sleep(2.0)
        await r.xadd(
            "mm:system:lifecycle",
            {"event": "meeting_ended", "tenant": tenant_id, "meeting_id": meeting_id},
        )
        await asyncio.sleep(0.5)

        # Query metrics from /healthz?verbose=1
        req = urllib.request.Request(f"http://127.0.0.1:{health_port}/healthz?verbose=1&snapshot=1")
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))

        metrics = data.get("metrics", {})
        bench_pct = metrics.get("bench_percentiles") or {}
        raw_samples = bench_pct.get("raw_samples") or {}

        # Extract service added latency
        if raw_samples.get("service_added"):
            svc_pct = compute_percentiles(raw_samples["service_added"])
        elif metrics.get("service_added_latencies"):
            svc_pct = metrics["service_added_latencies"]
        else:
            svc_pct = {"p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}

        # Extract publish latency
        if raw_samples.get("publish"):
            pub_pct = compute_percentiles(raw_samples["publish"])
        elif metrics.get("publish_latencies"):
            pub_pct = metrics["publish_latencies"]
        else:
            pub_pct = {"p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}

        # Extract per-stage latencies
        stage_map: dict[str, dict[str, float]] = {}
        for stg in ("parse", "timeline", "speaker", "dedupe", "serialize", "xadd"):
            raw_stg = raw_samples.get(f"stage_{stg}")
            if raw_stg:
                stage_map[stg] = compute_percentiles(raw_stg)
            elif metrics.get("stage_timings", {}).get(stg):
                stage_map[stg] = metrics["stage_timings"][stg]
            else:
                stage_map[stg] = {"p50": 0.0, "p95": 0.0, "p99": 0.0}

        # Loop lag
        loop_lag = metrics.get("loop_lag_stats") or {
            "p50": metrics.get("loop_lag_ms", 0.0),
            "p95": metrics.get("max_loop_lag_ms", 0.0),
        }

        # Memory
        tm_info = metrics.get("tracemalloc", {})
        tm_mb = float(tm_info.get("current_mb", 0.0))

        priv_mb = 0.0
        with contextlib.suppress(Exception):
            import psutil

            proc = psutil.Process(asr_proc.pid)
            priv_mb = round(proc.memory_info().private / (1024 * 1024), 2)

        totals = metrics.get("totals", {})
        return SingleRunResult(
            mode=mode,
            repeat_idx=repeat_idx,
            duration_s=duration_s,
            chunks_sent=client_seq,
            finals_processed=totals.get("finals", 0),
            interims_processed=totals.get("interim_words", 0),
            service_added=svc_pct,
            publish_lat=pub_pct,
            stages=stage_map,
            loop_lag=loop_lag,
            private_bytes_mb=priv_mb,
            tracemalloc_mb=tm_mb,
        )

    finally:
        # Clean up worker and redis keys
        asr_proc.terminate()
        try:
            asr_proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            asr_proc.kill()
            asr_proc.wait()

        with contextlib.suppress(Exception):
            await r.srem(ACTIVE_MEETINGS_SET_KEY, f"{tenant_id}|{meeting_id}")
            await r.delete(a_key, e_key, o_key, s_key)
        await r.aclose()


async def run_overhead_bench(
    modes: list[str],
    repeats: int,
    duration_s: float,
    redis_url: str,
    assert_p95_ms: float | None = None,
    json_out: Path | None = None,
) -> bool:
    """Run full overhead benchmark suite across requested modes and repeats."""
    print("=" * 110)
    print(" MEETMIND AI — COMPONENT #2 ASR OVERHEAD REGRESSION BENCHMARK (Q-0f F3)")
    print(
        f" Redis URL: {redis_url} | OS: {platform.system()} {platform.release()} | "
        f"Python: {platform.python_version()}"
    )
    print("=" * 110)

    # 1. Redis micro-benchmark
    print("\n[Step 1/2] Running in-process Redis micro-benchmark (100 iterations each)...")
    redis_micro = await run_redis_microbench(redis_url, iterations=100)
    print("-" * 75)
    print(
        f"{'Redis Operation':<20} | {'P50 (ms)':<10} | {'P95 (ms)':<10} | "
        f"{'P99 (ms)':<10} | {'Max (ms)':<10}"
    )
    print("-" * 75)
    for op, stats in redis_micro.items():
        print(
            f"{op:<20} | {stats.get('p50', 0):<10.3f} | {stats.get('p95', 0):<10.3f} | "
            f"{stats.get('p99', 0):<10.3f} | {stats.get('max', 0):<10.3f}"
        )
    print("-" * 75)

    # 2. Pipeline overhead bench across modes and repeats
    print(
        f"\n[Step 2/2] Running pipeline benchmark across modes {modes} "
        f"({repeats} repeats of {duration_s:.0f}s)..."
    )
    all_results: list[SingleRunResult] = []

    for m in modes:
        for r_idx in range(1, repeats + 1):
            print(
                f"  --> Executing mode='{m}' repeat={r_idx}/{repeats} "
                f"(duration={duration_s:.0f}s)...",
                end="",
                flush=True,
            )
            res = await run_single_repeat(
                mode=m,
                repeat_idx=r_idx,
                duration_s=duration_s,
                redis_url=redis_url,
            )
            all_results.append(res)
            print(
                f" done. Service P95: {res.service_added.get('p95', 0):.2f}ms | "
                f"Loop Lag P50: {res.loop_lag.get('p50', 0):.2f}ms"
            )

    # Display comparison table
    print("\n" + "=" * 110)
    print(" PIPELINE OVERHEAD BENCHMARK RESULTS TABLE")
    print("=" * 110)
    hdr = (
        f"{'Mode':<12} | {'Rep':<3} | {'Svc P50':<8} | {'Svc P95':<8} | "
        f"{'Parse':<7} | {'Timeline':<8} | {'Speaker':<7} | {'Dedupe':<7} | "
        f"{'Serialize':<9} | {'XADD':<7} | {'Lag P50':<7} | {'Priv MB':<7}"
    )
    print(hdr)
    print("-" * 110)

    mode_p95s: dict[str, list[float]] = {m: [] for m in modes}
    for r in all_results:
        stg = r.stages
        svc_p50 = r.service_added.get("p50", 0.0)
        svc_p95 = r.service_added.get("p95", 0.0)
        mode_p95s[r.mode].append(svc_p95)

        p_p50 = stg.get("parse", {}).get("p50", 0.0)
        tl_p50 = stg.get("timeline", {}).get("p50", 0.0)
        spk_p50 = stg.get("speaker", {}).get("p50", 0.0)
        dd_p50 = stg.get("dedupe", {}).get("p50", 0.0)
        ser_p50 = stg.get("serialize", {}).get("p50", 0.0)
        xa_p50 = stg.get("xadd", {}).get("p50", 0.0)
        lag_p50 = r.loop_lag.get("p50", 0.0)

        print(
            f"{r.mode:<12} | {r.repeat_idx:<3} | {svc_p50:<8.2f} | {svc_p95:<8.2f} | "
            f"{p_p50:<7.2f} | {tl_p50:<8.2f} | {spk_p50:<7.2f} | {dd_p50:<7.2f} | "
            f"{ser_p50:<9.2f} | {xa_p50:<7.2f} | {lag_p50:<7.2f} | {r.private_bytes_mb:<7.1f}"
        )
    print("-" * 110)

    # Summary by mode
    print("\nMODE SUMMARY (Median Service-Added P95):")
    for m, p95_list in mode_p95s.items():
        med = statistics.median(p95_list) if p95_list else 0.0
        print(
            f"  - {m:<15}: Median P95 = {med:.2f} ms "
            f"(Min: {min(p95_list):.2f}, Max: {max(p95_list):.2f})"
        )

    # Serialize JSON
    out_payload = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "redis_microbench": redis_micro,
        "runs": [asdict(r) for r in all_results],
        "summary": {
            m: {
                "median_p95_ms": round(statistics.median(p95s), 3) if p95s else 0.0,
                "min_p95_ms": round(min(p95s), 3) if p95s else 0.0,
                "max_p95_ms": round(max(p95s), 3) if p95s else 0.0,
            }
            for m, p95s in mode_p95s.items()
        },
    }

    if json_out:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
        print(f"\n[INFO] Machine-readable results saved to: {json_out}")

    # Check --assert-p95-ms flag if provided (gated on median across runs per F5 semantics)
    passed = True
    if assert_p95_ms is not None:
        all_p95s = [r.service_added.get("p95", 0.0) for r in all_results]
        max_p95 = max(all_p95s) if all_p95s else 0.0
        med_p95 = statistics.median(all_p95s) if all_p95s else 0.0
        print(
            f"\n[ASSERT] --assert-p95-ms = {assert_p95_ms:.2f} ms | "
            f"Median P95 = {med_p95:.2f} ms | Max observed P95 = {max_p95:.2f} ms"
        )
        if med_p95 > assert_p95_ms:
            passed = False
            print(
                f"[ASSERT] FAILED: Median observed P95 ({med_p95:.2f} ms) "
                f"exceeds threshold ({assert_p95_ms:.2f} ms)"
            )
        else:
            print("[ASSERT] PASSED: Median observed P95 within threshold.")

    return passed


def main() -> None:
    parser = argparse.ArgumentParser(description="MeetMind AI ASR Overhead Regression Benchmark")
    parser.add_argument(
        "--modes",
        type=str,
        default="production,stats,stats_no_tm",
        help="Comma-separated modes: production,stats,stats_no_tm (default: all three)",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
        help="Number of repeats per mode (default: 5)",
    )
    parser.add_argument(
        "--duration-s",
        type=float,
        default=300.0,
        help="Duration in seconds per repeat (default: 300.0s = 5 minutes)",
    )
    parser.add_argument(
        "--redis-url",
        type=str,
        default="redis://127.0.0.1:6379/0",
        help="Redis URL to use (default: redis://127.0.0.1:6379/0)",
    )
    parser.add_argument(
        "--assert-p95-ms",
        type=float,
        default=None,
        help="Non-zero exit code if observed service-added P95 > N ms (for git bisect)",
    )
    parser.add_argument(
        "--json-out",
        type=str,
        default="logs/overhead_bench.json",
        help="Output JSON file path (default: logs/overhead_bench.json)",
    )
    args = parser.parse_args()

    mode_list = [m.strip() for m in args.modes.split(",") if m.strip()]
    json_path = Path(args.json_out).resolve() if args.json_out else None

    success = asyncio.run(
        run_overhead_bench(
            modes=mode_list,
            repeats=args.repeats,
            duration_s=args.duration_s,
            redis_url=args.redis_url,
            assert_p95_ms=args.assert_p95_ms,
            json_out=json_path,
        )
    )
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
