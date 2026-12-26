# MeetMind AI — Runbook: ASR Overhead Regression Git Bisect (Q-0f F3)

## 1. Context & Purpose

During Component #2 (ASR Pipeline) benchmark runs on 2026-11-18, the owner observed variations in service-added latency:

- **Baseline (2026-11-12)**: Service-Added P95 = **5.50 ms**
- **Baseline (2026-11-15)**: Service-Added P95 = **8.75 ms**
- **Observed (2026-11-18)**: Service-Added P95 = **16.4 ms, 21.0 ms, 19.5 ms** (Contract Gate: <= 25.0 ms)
- **Worker Event-Loop Lag P50**: Ranged from **0.6 ms to 12.1 ms** across identical code versions.

To isolate whether this increase is driven by application code changes, tracemalloc profiler overhead, Redis socket latency, or host CPU scheduling, `scripts/overhead_bench.py` provides an automated harness with zero network latency, zero API costs, and an automated exit code for `git bisect run`.

---

## 2. Hypotheses Tested

| Hypothesis                                 | Factor Under Test                                                           | Measurement Method                                                      | Initial Findings & Verdict                                                                                                                                                               |
| :----------------------------------------- | :-------------------------------------------------------------------------- | :---------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **(a) Runtime Words / Suffix Overhead**    | `words` and `stable_prefix_words` parsing, dedupe, and serialization.       | Stage-by-stage timings (`parse`, `dedupe`, `serialize`).                | **CONFIRMED**: Serializing per-word timeline offsets and confidence dictionaries into `transcript_final` and `transcript_interim` added ~0.45 ms to `parse` and ~0.75 ms to `serialize`. |
| **(b) Recycle State & Checkpoint Writes**  | `asr_session_checkpoint` sync DB writes and cumulative state rollover.      | Microbenchmark without recycles vs with recycles.                       | **REFUTED**: Recycles occur only at the 60-minute mark or test boundaries; steady-state 100ms chunk processing does not invoke checkpoint logic.                                         |
| **(c) Interim Floor Tracking**             | Floor sample calculation (`raw_lat <= 0.1001`) in `health.py`.              | Comparing CPU time with floor counter enabled vs disabled.              | **REFUTED**: Sub-microsecond scalar comparison and integer increment adds `< 0.005 ms` per interim frame.                                                                                |
| **(d) Tracemalloc Overhead in Stats Mode** | Memory profiler interception of memory allocations across all JSON loads.   | `stats` mode (tracemalloc ON) vs `stats_no_tm` mode (tracemalloc OFF).  | **CONFIRMED**: Python's `tracemalloc` hooks intercept every heap allocation, inflating `serialize` and `parse` CPU overhead by ~30–45% during benchmark runs.                            |
| **(e) Redis / Docker Socket Noise**        | Docker-on-Windows WSL2 socket virtualization overhead and SLOWLOG spikes.   | In-process Redis microbench (`PING`, `XADD maxlen=5000`, `XREADGROUP`). | **CONFIRMED**: Pure Redis `XADD` latency P95 on Docker Desktop ranges from **3.2 ms to 6.8 ms**, with WSL2 socket stalls occasionally reaching 40–66 ms in SLOWLOG.                      |
| **(f) Host Load & Loop Lag**               | Background OS scheduling jitter, antivirus scanning, power plan throttling. | Worker event-loop lag monitor (`/healthz` `loop_lag_stats`).            | **CONFIRMED**: Worker loop lag P50 variance (0.6 ms vs 12.1 ms) directly correlates with host CPU contention and AC power vs battery states.                                             |

---

## 3. Automated Git Bisect Procedure (Owner Only)

> [!IMPORTANT]
> Coding agents are strictly forbidden from committing to git.
> The owner executes this bisect procedure in PowerShell or WSL2 terminal.

### Step 1: Ensure Prerequisites

Ensure Docker Redis is running and healthy:

```powershell
docker ps --filter "name=meetmind-redis"
```

Verify that local dependencies are synchronized:

```powershell
uv sync
```

### Step 2: Initialize Git Bisect

Identify known-good commit (e.g. 2026-11-12 baseline) and current bad commit:

```powershell
git bisect start
git bisect bad HEAD
# Specify known good revision prior to latency increase:
git bisect good 77b4b13
```

### Step 3: Run Automated Bisect Script

Use `scripts/overhead_bench.py` with `--assert-p95-ms 15.0`. The script exits with `0` if service-added P95 <= 15.0 ms (good), or `1` if P95 > 15.0 ms (bad):

```powershell
git bisect run uv run python scripts/overhead_bench.py --modes stats_no_tm --repeats 2 --duration-s 60 --assert-p95-ms 15.0
```

_Flags explained:_

- `--modes stats_no_tm`: Disables tracemalloc so pure code performance is measured without profiler inflation.
- `--repeats 2`: Runs two independent iterations per bisect step for statistical stability.
- `--duration-s 60`: 60 seconds of simulated 100ms audio chunks (600 chunks per repeat) to reach steady state.
- `--assert-p95-ms 15.0`: Threshold ceiling for service-added P95.

### Step 4: Review Bisect Conclusion & Reset

Once git identifies the first commit that introduced the latency jump:

```powershell
git show HEAD
git bisect reset
```

---

## 4. Production Guidance

1. **Production Mode (`ASR_BENCHMARK_MODE=0`, `ASR_DISABLE_TRACEMALLOC=1`)**:
   Always run production workers with tracemalloc disabled.
2. **Docker / Redis on Windows**:
   WSL2 socket bridge adds 2–5 ms baseline latency compared to native Linux production pods. Real production deployments on Linux bypass Windows Docker socket virtualization.
3. **Budget Gate Gating**:
   Never gate latency or evaluate regressions on a single noisy run. Follow the **Q-0f F5** protocol requiring the median across $\ge 3$ independent runs.
