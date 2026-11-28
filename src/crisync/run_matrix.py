"""Automated paired multi-seed experiment runner for CriSync-SDN."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time

import pandas as pd

from crisync.crisync_policy import ALL_MAIN_POLICIES, PolicyName
from crisync.delay_quantiles import GBDTQuantilePredictor, build_lagged_delay_dataset
from crisync.schemas import DeliveryRecord, RunManifest
from crisync.simulator import run_screening_simulation
from crisync.stream_transport import run_live_udp_stream_test
from crisync.trace_builder import build_multi_stream_specs, build_trace


def _git_commit_short(repo_root: Path) -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(repo_root),
            stderr=subprocess.DEVNULL,
            text=True,
        )
        return out.strip() or "unknown"
    except Exception:
        return "unknown"


def summarize_deliveries(records: list[DeliveryRecord], manifest: RunManifest) -> dict[str, object]:
    """Compute run-level summary metrics (Section 12.4) without packet pseudoreplication."""
    if not records:
        return {**manifest.to_dict(), "total_packets": 0}

    df = pd.DataFrame([r.to_dict() for r in records])
    em = df[df["patient_criticality"] == 2]
    el = df[df["patient_criticality"] == 1]
    st = df[df["patient_criticality"] == 0]

    def _p99(sub: pd.DataFrame) -> float:
        vals = sub.loc[sub["delivered"], "e2e_latency_ms"].dropna()
        return round(float(vals.quantile(0.99)), 4) if len(vals) else float("nan")

    def _p95(sub: pd.DataFrame) -> float:
        vals = sub.loc[sub["delivered"], "e2e_latency_ms"].dropna()
        return round(float(vals.quantile(0.95)), 4) if len(vals) else float("nan")

    def _mean(sub: pd.DataFrame) -> float:
        vals = sub.loc[sub["delivered"], "e2e_latency_ms"].dropna()
        return round(float(vals.mean()), 4) if len(vals) else float("nan")

    def _dmr(sub: pd.DataFrame) -> float:
        return round(float(sub["deadline_missed"].mean()), 5) if len(sub) else 0.0

    # Jain fairness index across routine (stable) stream delivery throughput
    if len(st) > 0:
        per_stream = st.groupby("stream_id")["delivered"].sum().to_numpy(dtype=float)
        denom = len(per_stream) * float((per_stream ** 2).sum())
        jain = float((per_stream.sum() ** 2) / denom) if denom > 0 else 1.0
    else:
        jain = 1.0

    return {
        **manifest.to_dict(),
        "total_packets": int(len(df)),
        "delivered_packets": int(df["delivered"].sum()),
        "delivery_ratio": round(float(df["delivered"].mean()), 5),
        "emergency_count": int(len(em)),
        "emergency_dmr": _dmr(em),
        "emergency_mean_ms": _mean(em),
        "emergency_p95_ms": _p95(em),
        "emergency_p99_ms": _p99(em),
        "elevated_dmr": _dmr(el),
        "elevated_p99_ms": _p99(el),
        "stable_dmr": _dmr(st),
        "stable_p99_ms": _p99(st),
        "mean_aoi_ms": round(float(df["aoi_ms"].mean()), 4),
        "p99_aoi_ms": round(float(df["aoi_ms"].quantile(0.99)), 4),
        "mean_divergence": round(float(df["divergence"].mean()), 4),
        "total_bytes_sent": int(df["bytes_sent"].sum()),
        "routine_jain_fairness": round(jain, 4),
        "infeasibility_rate": round(float(df["infeasible"].mean()), 5),
    }


def train_calibrated_predictor(
    raw_dir: Path,
    seed: int = 20261126,
    allow_wfdb_download: bool = False,
) -> tuple[GBDTQuantilePredictor, dict[str, dict[str, float]]]:
    """Chronologically train and calibrate the GBDT quantile delay predictor."""
    specs = build_multi_stream_specs(topology="tree")
    cal_events = build_trace(
        run_id="CALIBRATION_TRACE",
        seed=seed,
        duration_s=60.0,
        specs=specs,
        raw_dir=raw_dir,
        allow_wfdb_download=allow_wfdb_download,
    )
    _, _, windows, next_delays = run_screening_simulation(
        run_id="CALIBRATION_SIM",
        events=cal_events,
        policy="B1_STATIC_QOS",
        seed=seed,
        regime="burst",
        load_level=0.60,
        duration_s=60.0,
    )
    dataset = build_lagged_delay_dataset(windows, next_delays)
    predictor = GBDTQuantilePredictor(random_state=seed)
    report = predictor.fit_chronological(dataset)
    return predictor, report


def run_experiment_matrix(
    repo_root: Path,
    mode: str = "smoke",
    allow_wfdb_download: bool = False,
    run_live_stream: bool = True,
) -> dict[str, object]:
    """Execute the full CriSync-SDN pipeline: traces -> calibration -> live UDP -> matrix."""
    t_start = time.perf_counter()
    results_dir = repo_root / "results"
    raw_logs_dir = results_dir / "raw_runs"
    tables_dir = results_dir / "tables"
    summaries_dir = results_dir / "summaries"
    raw_data_dir = repo_root / "data" / "raw"
    for d in (raw_logs_dir, tables_dir, summaries_dir, raw_data_dir):
        d.mkdir(parents=True, exist_ok=True)

    git_commit = _git_commit_short(repo_root)

    if mode == "smoke":
        topologies = ["tree"]
        loads = [0.60, 0.85]
        regimes = ["burst", "link_fail"]
        seeds = [20261126, 20261127, 20261128]
        duration_s = 12.0
    else:
        topologies = ["tree", "mesh"]
        loads = [0.30, 0.60, 0.85]
        regimes = ["stable", "burst", "jitter_loss", "link_fail"]
        seeds = [20261126 + i for i in range(5)]
        duration_s = 30.0

    # 1. Train & chronologically calibrate quantile delay predictor
    predictor, cal_report = train_calibrated_predictor(
        raw_dir=raw_data_dir,
        seed=seeds[0],
        allow_wfdb_download=allow_wfdb_download,
    )
    (summaries_dir / "quantile_calibration_report.json").write_text(
        json.dumps(cal_report, indent=2), encoding="utf-8"
    )

    # 2. Real end-to-end UDP packet data-stream test (Sender -> Forwarder -> Sink)
    live_summaries: list[dict[str, object]] = []
    if run_live_stream:
        live_specs = build_multi_stream_specs(topology="tree")
        live_events = build_trace(
            run_id="LIVE_UDP_TRACE",
            seed=seeds[0],
            duration_s=3.0,
            specs=live_specs,
            raw_dir=raw_data_dir,
            allow_wfdb_download=allow_wfdb_download,
        )
        for live_policy in ("B0_PERIODIC_FIFO", "CS_CRISYNC_SDN"):
            live_res = run_live_udp_stream_test(
                events=live_events,
                run_id=f"LIVE_{live_policy}",
                policy=live_policy,  # type: ignore[arg-type]
                regime="burst",
                load_level=0.75,
                seed=seeds[0],
                replay_speed=8.0,
                log_dir=raw_logs_dir,
                verbose=True,
            )
            live_summaries.append(live_res)
        (summaries_dir / "live_udp_stream_verification.json").write_text(
            json.dumps(live_summaries, indent=2), encoding="utf-8"
        )

    # 3. Paired multi-seed matrix across B0-B5 and CriSync-SDN + ablations
    policies: list[PolicyName] = list(ALL_MAIN_POLICIES) + [
        "ABL_NO_PRED",
        "ABL_MEAN_DELAY",
        "ABL_SCALAR_PRIORITY",
        "ABL_FIXED_INTERVAL",
        "ABL_NO_SHIELD",
    ]
    run_rows: list[dict[str, object]] = []
    manifests: list[dict[str, object]] = []

    for topo in topologies:
        specs = build_multi_stream_specs(topology=topo)
        for regime in regimes:
            for load in loads:
                for seed in seeds:
                    trace_id = f"{topo}_{regime}_load{int(load*100)}_s{seed}"
                    events = build_trace(
                        run_id=trace_id,
                        seed=seed,
                        duration_s=duration_s,
                        specs=specs,
                        raw_dir=raw_data_dir,
                        allow_wfdb_download=False,
                    )
                    for policy in policies:
                        run_id = f"{trace_id}__{policy}"
                        manifest = RunManifest(
                            run_id=run_id,
                            seed=seed,
                            topology=topo,
                            regime=regime,
                            load_level=load,
                            loss_rate=0.0,
                            policy=policy,
                            duration_s=duration_s,
                            warmup_s=0.0,
                            deadline_scale=1.0,
                            predictor_version=predictor.version if predictor.fitted else "rolling_p99_v1",
                            git_commit=git_commit,
                            created_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                        )
                        manifests.append(manifest.to_dict())

                        use_pred = predictor if policy in ("CS_CRISYNC_SDN", "ABL_FIXED_INTERVAL", "ABL_NO_SHIELD", "ABL_SCALAR_PRIORITY") else None
                        t_pol0 = time.perf_counter()
                        deliveries, _, _, _ = run_screening_simulation(
                            run_id=run_id,
                            events=events,
                            policy=policy,
                            seed=seed,
                            regime=regime,
                            load_level=load,
                            duration_s=duration_s,
                            predictor=use_pred,
                        )
                        cpu_ms = (time.perf_counter() - t_pol0) * 1000.0
                        summary = summarize_deliveries(deliveries, manifest)
                        summary["controller_sim_ms"] = round(cpu_ms, 2)
                        run_rows.append(summary)

    run_df = pd.DataFrame(run_rows)
    run_summary_csv = tables_dir / "crisync_run_summaries.csv"
    run_df.to_csv(run_summary_csv, index=False)
    try:
        run_df.to_parquet(tables_dir / "crisync_run_summaries.parquet", index=False)
    except Exception:
        pass
    pd.DataFrame(manifests).to_csv(tables_dir / "run_manifests.csv", index=False)

    elapsed_s = round(time.perf_counter() - t_start, 2)
    return {
        "mode": mode,
        "total_runs": len(run_df),
        "elapsed_seconds": elapsed_s,
        "run_summary_csv": str(run_summary_csv),
        "calibration_report": cal_report,
        "live_stream_summaries": live_summaries,
    }
