#!/usr/bin/env python3
"""MeetMind AI — Compare ASR Benchmark Runs (Q-0f F2).

Offline comparison utility for ASR latency and stability benchmark runs.
Supports both:
  1. Machine-readable JSON artifacts (bench_{mode}_{region}_{timestamp}.json)
  2. Plain-text log files (*.log) via regex fallback parsing (handles UTF-16 and UTF-8).

Per-run metrics extracted:
  - Date & Mode
  - End-to-End Latency P50 & P95
  - Interim Latency P50
  - Per-Unique-Utterance P50, P95, and 95% Bootstrap CI
  - Service-Added Latency P50, P95, P99
  - Per-Stage Latency P50 & P95 (parse, timeline, speaker, dedupe, serialize, xadd)
  - Worker & Harness Event-Loop Lag P50 & P95
  - Memory: Private Bytes at T+10s & Final, Tracemalloc at T+10s & Final
  - Floor Sample Ratio
  - Network Baseline P50 (TCP, TLS, WS Upgrade, Ping RTT)

Statistical summary across runs:
  - Run-to-Run Range (Max - Min) per numeric metric
  - Coefficient of Variation (CV% = std / mean * 100) per numeric metric

Ground Rules: DATA ONLY. No verdicts.
"""

from __future__ import annotations

import argparse
import glob
import json
import math
import re
import statistics
import sys
from pathlib import Path
from typing import Any


def parse_json_artifact(path: Path) -> dict[str, Any]:
    """Parse benchmark data from machine-readable JSON."""
    data = json.loads(path.read_text(encoding="utf-8"))
    hl = data.get("headline_figures", {})
    e2e = hl.get("end_to_end_latency", {})
    interim = hl.get("interim_latency", {})
    svc = hl.get("service_added_latency", {})
    uniq = hl.get("per_unique_utterance", {})
    stages = data.get("stage_timings", {})
    lags = data.get("loop_lags", {})
    w_lag = lags.get("worker", {})
    h_lag = lags.get("harness", {})
    mem = data.get("memory", {})
    floor = data.get("floor_samples", {})
    net = data.get("network_baseline", {})

    return {
        "source": path.name,
        "date": data.get("timestamp", path.stem.split("_")[-1]),
        "mode": data.get("mode", "unknown"),
        "region": data.get("region", "unknown"),
        "e2e_p50": float(e2e.get("p50", 0.0)) if e2e.get("p50") is not None else None,
        "e2e_p95": float(e2e.get("p95", 0.0)) if e2e.get("p95") is not None else None,
        "interim_p50": (float(interim.get("p50", 0.0)) if interim.get("p50") is not None else None),
        "uniq_p50": float(uniq.get("p50", 0.0)) if uniq.get("p50") is not None else None,
        "uniq_p95": float(uniq.get("p95", 0.0)) if uniq.get("p95") is not None else None,
        "uniq_ci": uniq.get("ci_95"),
        "svc_p50": float(svc.get("p50", 0.0)) if svc.get("p50") is not None else None,
        "svc_p95": float(svc.get("p95", 0.0)) if svc.get("p95") is not None else None,
        "svc_p99": float(svc.get("p99", 0.0)) if svc.get("p99") is not None else None,
        "stages": {
            stg: {
                "p50": float(s.get("p50", 0.0)),
                "p95": float(s.get("p95", 0.0)),
            }
            for stg, s in stages.items()
            if isinstance(s, dict)
        },
        "worker_lag_p50": (float(w_lag.get("p50", 0.0)) if w_lag.get("p50") is not None else None),
        "worker_lag_p95": (float(w_lag.get("p95", 0.0)) if w_lag.get("p95") is not None else None),
        "harness_lag_p50": (float(h_lag.get("p50", 0.0)) if h_lag.get("p50") is not None else None),
        "harness_lag_p95": (float(h_lag.get("p95", 0.0)) if h_lag.get("p95") is not None else None),
        "mem_t10_priv": mem.get("private_bytes_t10s_mb"),
        "mem_final_priv": mem.get("private_bytes_final_mb"),
        "mem_t10_tm": mem.get("tracemalloc_t10s_mb"),
        "mem_final_tm": mem.get("tracemalloc_final_mb"),
        "floor_ratio": (
            float(floor.get("floor_ratio", 0.0)) if floor.get("floor_ratio") is not None else None
        ),
        "net_tcp_p50": (
            float(net.get("tcp_ms", {}).get("p50", 0.0)) if net.get("tcp_ms") else None
        ),
        "net_tls_p50": (
            float(net.get("tls_ms", {}).get("p50", 0.0)) if net.get("tls_ms") else None
        ),
        "net_ws_p50": (
            float(net.get("ws_upgrade_ms", {}).get("p50", 0.0))
            if net.get("ws_upgrade_ms")
            else None
        ),
        "net_ping_p50": (
            float(net.get("ping_rtt_ms", {}).get("p50", 0.0)) if net.get("ping_rtt_ms") else None
        ),
    }


def parse_log_file(path: Path) -> dict[str, Any]:
    """Parse benchmark metrics from plain text log using regexes."""
    raw = path.read_bytes()
    # Decode UTF-16 if BOM is present, else UTF-8
    encoding = "utf-16" if raw.startswith(b"\xff\xfe") else "utf-8"
    txt = raw.decode(encoding, errors="ignore")

    # Mode extraction
    mode_m = re.search(r"Run Mode:\s*(\w+)", txt, re.IGNORECASE)
    mode = (
        mode_m.group(1).lower() if mode_m else ("soak" if "soak" in path.name.lower() else "stats")
    )

    # Region extraction
    reg_m = re.search(r"Region:\s*'(\w+)'", txt) or re.search(r"Target Region:\s*(\w+)", txt)
    region = reg_m.group(1).lower() if reg_m else "in"

    # Date from header or file mtime
    date_m = re.search(r"(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2})", txt)
    date_str = (
        date_m.group(1)
        if date_m
        else path.stem.replace("q0a_", "").replace("q0e_", "").replace("q0f_", "")
    )

    # Headline latencies
    e2e_m = re.search(r"End-to-End Latency\s*:\s*P50=([\d\.]+)ms\s*\|\s*P95=([\d\.]+)ms", txt)
    e2e_p50 = float(e2e_m.group(1)) if e2e_m else None
    e2e_p95 = float(e2e_m.group(2)) if e2e_m else None

    int_m = re.search(r"Interim Latency\s*:\s*P50=([\d\.]+)ms", txt)
    interim_p50 = float(int_m.group(1)) if int_m else None

    uniq_pat = (
        r"E2E Latency:\s*P50=([\d\.]+)ms\s*\|\s*P95=([\d\.]+)ms\s*"
        r"\[95% Bootstrap CI:\s*([\d\.]+)ms,\s*([\d\.]+)ms\]"
    )
    uniq_m = re.search(uniq_pat, txt)
    uniq_p50 = float(uniq_m.group(1)) if uniq_m else None
    uniq_p95 = float(uniq_m.group(2)) if uniq_m else None
    uniq_ci = [float(uniq_m.group(3)), float(uniq_m.group(4))] if uniq_m else None

    svc_pat = (
        r"Service-Added Latency\s*:\s*P50=\s*([\d\.]+)ms\s*\|\s*"
        r"P95=\s*([\d\.]+)ms\s*\|\s*P99=\s*([\d\.]+)ms"
    )
    svc_m = re.search(svc_pat, txt)
    svc_p50 = float(svc_m.group(1)) if svc_m else None
    svc_p95 = float(svc_m.group(2)) if svc_m else None
    svc_p99 = float(svc_m.group(3)) if svc_m else None

    # Pipeline stages
    stages: dict[str, dict[str, float]] = {}
    for stg in ["parse", "timeline", "speaker", "dedupe", "serialize", "xadd"]:
        stg_m = re.search(
            r"Stage\s+" + stg + r"\s*:\s*P50=([\d\.]+)ms\s*\|\s*P95=([\d\.]+)ms",
            txt,
        )
        if stg_m:
            stages[stg] = {
                "p50": float(stg_m.group(1)),
                "p95": float(stg_m.group(2)),
            }

    # Loop lags
    w_lag_m = re.search(
        r"ASR Worker Process.*?Event-Loop Lag:\s*P50=([\d\.]+)ms\s*\|\s*P95=([\d\.]+)ms",
        txt,
        re.DOTALL,
    )
    worker_lag_p50 = float(w_lag_m.group(1)) if w_lag_m else None
    worker_lag_p95 = float(w_lag_m.group(2)) if w_lag_m else None

    h_lag_m = re.search(
        r"Bench Harness Process.*?Event-Loop Lag:\s*P50=([\d\.]+)ms\s*\|\s*P95=([\d\.]+)ms",
        txt,
        re.DOTALL,
    )
    harness_lag_p50 = float(h_lag_m.group(1)) if h_lag_m else None
    harness_lag_p95 = float(h_lag_m.group(2)) if h_lag_m else None

    # Memory: T+10s sample and final sample
    t10_m = re.search(r"\[T\+\s*10s\].*?TM:\s*([\d\.]+)\s*MB\s*\|\s*Priv:\s*([\d\.]+)\s*MB", txt)
    mem_t10_tm = float(t10_m.group(1)) if t10_m else None
    mem_t10_priv = float(t10_m.group(2)) if t10_m else None

    fin_priv_m = re.search(r"Sampled Private Bytes:.*?final=([\d\.]+)\s*MB", txt)
    mem_final_priv = float(fin_priv_m.group(1)) if fin_priv_m else None

    fin_tm_m = re.search(r"Sampled Tracemalloc:.*?final=([\d\.]+)\s*MB", txt)
    mem_final_tm = float(fin_tm_m.group(1)) if fin_tm_m else None

    # Fallback to last [T+...s] sample if summary was truncated
    if mem_final_priv is None:
        last_priv_m = re.findall(r"Priv:\s*([\d\.]+)\s*MB", txt)
        if last_priv_m:
            mem_final_priv = float(last_priv_m[-1])
    if mem_final_tm is None:
        last_tm_m = re.findall(r"TM:\s*([\d\.]+)\s*MB", txt)
        if last_tm_m:
            mem_final_tm = float(last_tm_m[-1])

    # Floor samples
    floor_m = re.search(r"Interim Floor Samples:\s*(\d+)\s*\(([\d\.]+)%\)", txt)
    floor_ratio = (float(floor_m.group(2)) / 100.0) if floor_m else None

    # Network baseline
    tcp_m = re.search(r"TCP (?:Connect Time\s*:)?\s*P50=([\d\.]+)ms", txt)
    net_tcp_p50 = float(tcp_m.group(1)) if tcp_m else None

    tls_m = re.search(r"TLS (?:Handshake\s*:)?\s*P50=([\d\.]+)ms", txt)
    net_tls_p50 = float(tls_m.group(1)) if tls_m else None

    ws_m = re.search(r"WS Upgrade\s*:\s*P50=([\d\.]+)ms", txt) or re.search(
        r"WS Upgrade.*?([\d\.]+)", txt
    )
    net_ws_p50 = float(ws_m.group(1)) if ws_m else None

    ping_m = re.search(r"Ping RTT\s*:\s*P50=([\d\.]+)ms", txt) or re.search(
        r"Ping RTT P50.*?([\d\.]+)", txt
    )
    net_ping_p50 = float(ping_m.group(1)) if ping_m else None

    return {
        "source": path.name,
        "date": date_str,
        "mode": mode,
        "region": region,
        "e2e_p50": e2e_p50,
        "e2e_p95": e2e_p95,
        "interim_p50": interim_p50,
        "uniq_p50": uniq_p50,
        "uniq_p95": uniq_p95,
        "uniq_ci": uniq_ci,
        "svc_p50": svc_p50,
        "svc_p95": svc_p95,
        "svc_p99": svc_p99,
        "stages": stages,
        "worker_lag_p50": worker_lag_p50,
        "worker_lag_p95": worker_lag_p95,
        "harness_lag_p50": harness_lag_p50,
        "harness_lag_p95": harness_lag_p95,
        "mem_t10_priv": mem_t10_priv,
        "mem_final_priv": mem_final_priv,
        "mem_t10_tm": mem_t10_tm,
        "mem_final_tm": mem_final_tm,
        "floor_ratio": floor_ratio,
        "net_tcp_p50": net_tcp_p50,
        "net_tls_p50": net_tls_p50,
        "net_ws_p50": net_ws_p50,
        "net_ping_p50": net_ping_p50,
    }


def compute_column_dispersion(
    values: list[float | None],
) -> tuple[float | None, float | None]:
    """Compute (range, cv_percent) for a numeric list ignoring None."""
    valid = [v for v in values if v is not None and not math.isnan(v)]
    if not valid:
        return None, None
    rng = max(valid) - min(valid)
    if len(valid) < 2:
        return rng, 0.0
    mean_val = statistics.mean(valid)
    if mean_val == 0.0:
        return rng, 0.0
    stdev_val = statistics.stdev(valid)
    cv_pct = (stdev_val / abs(mean_val)) * 100.0
    return rng, cv_pct


def format_val(val: float | None, fmt: str = "{:.2f}") -> str:
    """Format numeric value or return '-'."""
    if val is None or math.isnan(val):
        return "-"
    return fmt.format(val)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Compare ASR benchmark runs across JSON and log artifacts."
    )
    parser.add_argument(
        "paths",
        type=str,
        nargs="*",
        default=[
            "logs/q0a_stats30_india.log",
            "logs/q0a_soak60_india.log",
            "logs/q0e_soak65_india.log",
            "logs/q0f_stats30_india.log",
        ],
        help="List of JSON or log file paths / globs to compare",
    )
    args = parser.parse_args()

    # Expand globs
    resolved_files: list[Path] = []
    seen = set()
    for p_arg in args.paths:
        for matched in glob.glob(p_arg):
            path_obj = Path(matched)
            if path_obj.is_file() and path_obj.resolve() not in seen:
                seen.add(path_obj.resolve())
                resolved_files.append(path_obj)

    if not resolved_files:
        print("ERROR: No benchmark files matched the input paths.", file=sys.stderr)
        sys.exit(1)

    runs = []
    for f in resolved_files:
        try:
            if f.suffix.lower() == ".json":
                runs.append(parse_json_artifact(f))
            else:
                runs.append(parse_log_file(f))
        except Exception as exc:
            print(f"Warning: Failed to parse {f}: {exc}", file=sys.stderr)

    if not runs:
        print("ERROR: No runs could be successfully parsed.", file=sys.stderr)
        sys.exit(1)

    print("=" * 175)
    print("MEETMIND AI — ASR BENCHMARK RUN COMPARISON (Q-0f F2) — DATA ONLY")
    print(f"Total Runs Compared: {len(runs)}")
    print("=" * 175)

    # Table 1: Headline Latencies, Unique Utterance & Service Added
    print("\n--- TABLE 1: HEADLINE LATENCY & SERVICE-ADDED OVERHEAD (ms) ---")
    h1 = [
        "Run Artifact",
        "Mode",
        "E2E P50",
        "E2E P95",
        "Interim P50",
        "Uniq P50",
        "Uniq P95 [95% CI]",
        "Svc P50",
        "Svc P95",
        "Svc P99",
    ]
    f1 = "{:<25} {:<7} {:<9} {:<9} {:<11} {:<9} {:<28} {:<9} {:<9} {:<9}"
    print(f1.format(*h1))
    print("-" * 140)
    for r in runs:
        ci_s = f"[{r['uniq_ci'][0]:.1f}, {r['uniq_ci'][1]:.1f}]" if r["uniq_ci"] else ""
        u_p95_s = f"{format_val(r['uniq_p95'])} {ci_s}" if r["uniq_p95"] is not None else "-"
        print(
            f1.format(
                r["source"],
                r["mode"],
                format_val(r["e2e_p50"]),
                format_val(r["e2e_p95"]),
                format_val(r["interim_p50"]),
                format_val(r["uniq_p50"]),
                u_p95_s,
                format_val(r["svc_p50"]),
                format_val(r["svc_p95"]),
                format_val(r["svc_p99"]),
            )
        )

    # Table 2: Pipeline Stages (P50 / P95)
    print("\n--- TABLE 2: IN-PROCESS PIPELINE STAGE TIMINGS (ms: P50 / P95) ---")
    h2 = [
        "Run Artifact",
        "Parse",
        "Timeline",
        "Speaker",
        "Dedupe",
        "Serialize",
        "Xadd",
    ]
    f2 = "{:<25} {:<16} {:<16} {:<16} {:<16} {:<16} {:<16}"
    print(f2.format(*h2))
    print("-" * 125)

    def s_fmt(target_stg: dict[str, Any], name: str) -> str:
        d = target_stg.get(name)
        if not d:
            return "-"
        return f"{d['p50']:.2f} / {d['p95']:.2f}"

    for r in runs:
        stg = r["stages"]
        print(
            f2.format(
                r["source"],
                s_fmt(stg, "parse"),
                s_fmt(stg, "timeline"),
                s_fmt(stg, "speaker"),
                s_fmt(stg, "dedupe"),
                s_fmt(stg, "serialize"),
                s_fmt(stg, "xadd"),
            )
        )

    # Table 3: Loop Lags, Memory & Network Baseline
    print("\n--- TABLE 3: EVENT-LOOP LAGS (ms), MEMORY (MB) & NETWORK BASELINE (ms) ---")
    h3 = [
        "Run Artifact",
        "W-Lag P50/95",
        "H-Lag P50/95",
        "Priv T+10s",
        "Priv Final",
        "TM T+10s",
        "TM Final",
        "Floor%",
        "TCP P50",
        "Ping P50",
    ]
    f3 = "{:<25} {:<15} {:<15} {:<11} {:<11} {:<10} {:<10} {:<8} {:<9} {:<9}"
    print(f3.format(*h3))
    print("-" * 135)
    for r in runs:
        w_lag_s = (
            f"{format_val(r['worker_lag_p50'])}/{format_val(r['worker_lag_p95'])}"
            if r["worker_lag_p50"] is not None
            else "-"
        )
        h_lag_s = (
            f"{format_val(r['harness_lag_p50'])}/{format_val(r['harness_lag_p95'])}"
            if r["harness_lag_p50"] is not None
            else "-"
        )
        fl_s = f"{r['floor_ratio'] * 100:.1f}%" if r["floor_ratio"] is not None else "-"
        print(
            f3.format(
                r["source"],
                w_lag_s,
                h_lag_s,
                format_val(r["mem_t10_priv"], "{:.1f}"),
                format_val(r["mem_final_priv"], "{:.1f}"),
                format_val(r["mem_t10_tm"], "{:.2f}"),
                format_val(r["mem_final_tm"], "{:.2f}"),
                fl_s,
                format_val(r["net_tcp_p50"]),
                format_val(r["net_ping_p50"]),
            )
        )

    # Table 4: Dispersion Summary (Range & Coefficient of Variation)
    print("\n--- TABLE 4: RUN-TO-RUN RANGE & COEFFICIENT OF VARIATION (CV%) ---")
    metrics_to_track: list[tuple[str, list[float | None]]] = [
        ("End-to-End Latency P50 (ms)", [r["e2e_p50"] for r in runs]),
        ("End-to-End Latency P95 (ms)", [r["e2e_p95"] for r in runs]),
        ("Interim Latency P50 (ms)", [r["interim_p50"] for r in runs]),
        ("Unique-Utterance P95 (ms)", [r["uniq_p95"] for r in runs]),
        ("Service Overhead P95 (ms)", [r["svc_p95"] for r in runs]),
        ("Stage Parse P50 (ms)", [r["stages"].get("parse", {}).get("p50") for r in runs]),
        ("Stage Serialize P50 (ms)", [r["stages"].get("serialize", {}).get("p50") for r in runs]),
        ("Stage Dedupe P50 (ms)", [r["stages"].get("dedupe", {}).get("p50") for r in runs]),
        ("Stage XADD P50 (ms)", [r["stages"].get("xadd", {}).get("p50") for r in runs]),
        ("Stage XADD P95 (ms)", [r["stages"].get("xadd", {}).get("p95") for r in runs]),
        ("Worker Loop Lag P50 (ms)", [r["worker_lag_p50"] for r in runs]),
        ("Worker Private Bytes T+10s (MB)", [r["mem_t10_priv"] for r in runs]),
        ("Worker Private Bytes Final (MB)", [r["mem_final_priv"] for r in runs]),
        ("Worker Tracemalloc Final (MB)", [r["mem_final_tm"] for r in runs]),
        ("Network Ping P50 (ms)", [r["net_ping_p50"] for r in runs]),
    ]

    h4 = ["Metric", "N Valid", "Min", "Max", "Range (Max-Min)", "Mean", "StdDev", "CV%"]
    f4 = "{:<34} {:<8} {:<10} {:<10} {:<16} {:<10} {:<10} {:<8}"
    print(f4.format(*h4))
    print("-" * 115)

    for name, vals in metrics_to_track:
        valid = [v for v in vals if v is not None and not math.isnan(v)]
        if not valid:
            print(f4.format(name, "0", "-", "-", "-", "-", "-", "-"))
            continue
        n_v = len(valid)
        min_v = min(valid)
        max_v = max(valid)
        rng, cv = compute_column_dispersion(valid)
        mean_v = statistics.mean(valid)
        std_v = statistics.stdev(valid) if len(valid) >= 2 else 0.0
        cv_str = f"{cv:.1f}%" if cv is not None else "-"
        print(
            f4.format(
                name,
                str(n_v),
                f"{min_v:.2f}",
                f"{max_v:.2f}",
                f"{rng:.2f}" if rng is not None else "-",
                f"{mean_v:.2f}",
                f"{std_v:.2f}",
                cv_str,
            )
        )

    print("=" * 175)


if __name__ == "__main__":
    main()
