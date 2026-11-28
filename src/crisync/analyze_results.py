"""Statistical analysis, paired inference, and publication figures for CriSync-SDN."""

from __future__ import annotations

import json
from pathlib import Path
import os

_MPL_CACHE = Path(__file__).resolve().parents[2] / ".cache" / "matplotlib"
_MPL_CACHE.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("MPLCONFIGDIR", str(_MPL_CACHE))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy import stats


def cliffs_delta(x: np.ndarray, y: np.ndarray) -> float:
    """Compute non-parametric Cliff's delta effect size (x vs y)."""
    nx, ny = len(x), len(y)
    if nx == 0 or ny == 0:
        return 0.0
    diff = x[:, None] - y[None, :]
    return float((np.sum(diff > 0) - np.sum(diff < 0)) / (nx * ny))


def paired_bootstrap_ci(diffs: np.ndarray, n_boot: int = 1000, seed: int = 42) -> tuple[float, float]:
    """Return 95% bootstrap confidence interval for mean paired difference."""
    if len(diffs) == 0:
        return float("nan"), float("nan")
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot, dtype=float)
    n = len(diffs)
    for b in range(n_boot):
        sample = rng.choice(diffs, size=n, replace=True)
        means[b] = float(np.mean(sample))
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def holm_adjust(p_values: list[float]) -> list[float]:
    """Holm-Bonferroni step-down multiplicity correction."""
    m = len(p_values)
    if m == 0:
        return []
    indexed = sorted(enumerate(p_values), key=lambda t: t[1])
    adjusted = [1.0] * m
    prev_max = 0.0
    for rank, (orig_idx, p) in enumerate(indexed):
        val = min(1.0, (m - rank) * p)
        prev_max = max(prev_max, val)
        adjusted[orig_idx] = prev_max
    return adjusted


def _df_to_markdown(df: pd.DataFrame) -> str:
    cols = list(df.columns)
    lines = [
        "| " + " | ".join(str(c) for c in cols) + " |",
        "| " + " | ".join("---" for _ in cols) + " |",
    ]
    for _, row in df.iterrows():
        vals = [f"{v:.4f}" if isinstance(v, float) else str(v) for v in row]
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines)


def analyze_experiment_results(repo_root: Path) -> dict[str, object]:
    """Run paired comparisons, Holm correction, plots, and audit report."""
    tables_dir = repo_root / "results" / "tables"
    figures_dir = repo_root / "results" / "figures"
    summaries_dir = repo_root / "results" / "summaries"
    figures_dir.mkdir(parents=True, exist_ok=True)

    run_df = pd.read_csv(tables_dir / "crisync_run_summaries.csv")

    # 1. Policy-level aggregate table
    agg_df = (
        run_df.groupby("policy", as_index=False)
        .agg(
            runs=("run_id", "count"),
            emergency_dmr_mean=("emergency_dmr", "mean"),
            emergency_dmr_median=("emergency_dmr", "median"),
            emergency_p99_mean_ms=("emergency_p99_ms", "mean"),
            emergency_p99_median_ms=("emergency_p99_ms", "median"),
            mean_aoi_ms=("mean_aoi_ms", "mean"),
            routine_jain_fairness=("routine_jain_fairness", "mean"),
            total_bytes_mean=("total_bytes_sent", "mean"),
            infeasibility_rate=("infeasibility_rate", "mean"),
        )
        .sort_values(["emergency_dmr_mean", "emergency_p99_mean_ms"])
        .reset_index(drop=True)
    )
    agg_path = tables_dir / "policy_aggregate_summary.csv"
    agg_df.to_csv(agg_path, index=False)

    # 2. Paired comparison: CS_CRISYNC_SDN vs every comparator on matched (topology, regime, load_level, seed)
    pair_keys = ["topology", "regime", "load_level", "seed"]
    cs_df = run_df[run_df["policy"] == "CS_CRISYNC_SDN"].set_index(pair_keys)

    comp_rows = []
    raw_p_dmr = []
    raw_p_p99 = []

    other_policies = [p for p in run_df["policy"].unique() if p != "CS_CRISYNC_SDN"]
    for pol in other_policies:
        other_df = run_df[run_df["policy"] == pol].set_index(pair_keys)
        common = cs_df.index.intersection(other_df.index)
        if len(common) == 0:
            continue
        cs_sub = cs_df.loc[common]
        ot_sub = other_df.loc[common]

        # Positive reduction means CriSync-SDN has LOWER DMR / LOWER P99
        diff_dmr = (ot_sub["emergency_dmr"] - cs_sub["emergency_dmr"]).to_numpy(dtype=float)
        diff_p99 = (ot_sub["emergency_p99_ms"] - cs_sub["emergency_p99_ms"]).to_numpy(dtype=float)

        ci_dmr = paired_bootstrap_ci(diff_dmr)
        ci_p99 = paired_bootstrap_ci(diff_p99)

        if np.allclose(diff_dmr, 0.0):
            p_dmr = 1.0
        else:
            p_dmr = float(stats.wilcoxon(diff_dmr, zero_method="wilcox").pvalue)
        if np.allclose(diff_p99, 0.0):
            p_p99 = 1.0
        else:
            p_p99 = float(stats.wilcoxon(diff_p99, zero_method="wilcox").pvalue)

        raw_p_dmr.append(p_dmr)
        raw_p_p99.append(p_p99)

        comp_rows.append(
            {
                "comparator": pol,
                "n_pairs": int(len(common)),
                "dmr_reduction_mean": round(float(np.mean(diff_dmr)), 5),
                "dmr_ci95_low": round(ci_dmr[0], 5),
                "dmr_ci95_high": round(ci_dmr[1], 5),
                "dmr_cliffs_delta": round(cliffs_delta(ot_sub["emergency_dmr"].to_numpy(), cs_sub["emergency_dmr"].to_numpy()), 4),
                "dmr_p_raw": round(p_dmr, 6),
                "p99_reduction_ms_mean": round(float(np.mean(diff_p99)), 4),
                "p99_ci95_low_ms": round(ci_p99[0], 4),
                "p99_ci95_high_ms": round(ci_p99[1], 4),
                "p99_cliffs_delta": round(cliffs_delta(ot_sub["emergency_p99_ms"].to_numpy(), cs_sub["emergency_p99_ms"].to_numpy()), 4),
                "p99_p_raw": round(p_p99, 6),
            }
        )

    if comp_rows:
        adj_dmr = holm_adjust(raw_p_dmr)
        adj_p99 = holm_adjust(raw_p_p99)
        for row, ad, ap in zip(comp_rows, adj_dmr, adj_p99):
            row["dmr_p_holm"] = round(ad, 6)
            row["p99_p_holm"] = round(ap, 6)

    paired_df = pd.DataFrame(comp_rows)
    paired_path = tables_dir / "paired_crisync_vs_baselines.csv"
    paired_df.to_csv(paired_path, index=False)

    # 3. Figures: Policy comparison (Emergency DMR & Emergency P99)
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    plot_df = agg_df.copy()
    short_names = [p.replace("_PERIODIC_FIFO", "").replace("_CRISYNC_SDN", "") for p in plot_df["policy"]]

    axes[0].barh(short_names, plot_df["emergency_dmr_mean"] * 100.0, color="#176b87")
    axes[0].set_xlabel("Emergency Deadline-Miss Ratio (%)")
    axes[0].set_title("Emergency DMR by Policy (Lower is Better)")
    axes[0].grid(axis="x", alpha=0.3)

    axes[1].barh(short_names, plot_df["emergency_p99_mean_ms"], color="#2f7d57")
    axes[1].set_xlabel("Emergency P99 Latency (ms)")
    axes[1].set_title("Emergency P99 E2E Latency (Lower is Better)")
    axes[1].grid(axis="x", alpha=0.3)

    plt.tight_layout()
    fig_path = figures_dir / "policy_dmr_and_p99_comparison.png"
    plt.savefig(fig_path, dpi=200, bbox_inches="tight")
    plt.close(fig)

    # 4. Write Markdown audit report
    cal_file = summaries_dir / "quantile_calibration_report.json"
    cal_data = json.loads(cal_file.read_text(encoding="utf-8")) if cal_file.exists() else {}
    live_file = summaries_dir / "live_udp_stream_verification.json"
    live_data = json.loads(live_file.read_text(encoding="utf-8")) if live_file.exists() else []

    report_lines = [
        "# CriSync-SDN Automated Experimental Audit Report",
        "",
        f"- Total matched simulation runs: **{len(run_df)}**",
        f"- Policies evaluated: **{run_df['policy'].nunique()}**",
        "",
        "## 1. Live End-to-End UDP Data Stream Verification",
        "",
    ]
    for item in live_data:
        report_lines.append(
            f"- **{item['policy']}**: sent `{item['packets_sent']}` UDP packets "
            f"(held/yielded `{item['packets_held_yielded']}`), forwarded `{item['forwarder_packets_forwarded']}`, "
            f"received at sink `{item['sink_packets_received']}`, emergency P99 `{item['emergency_p99_ms']} ms`, "
            f"emergency DMR `{item['emergency_dmr']}`."
        )

    report_lines.extend(["", "## 2. Policy Aggregate Summary", "", _df_to_markdown(agg_df)])
    if not paired_df.empty:
        report_lines.extend(["", "## 3. Paired Comparison (CriSync-SDN vs Comparators)", "", _df_to_markdown(paired_df)])
    if cal_data:
        report_lines.extend(["", "## 4. Chronological Quantile Predictor Calibration", "", "```json", json.dumps(cal_data, indent=2), "```"])

    report_path = summaries_dir / "crisync_audit_report.md"
    report_path.write_text("\n".join(report_lines) + "\n", encoding="utf-8")

    # 5. Export consolidated Excel workbook with exact output names as tab names
    excel_path = repo_root / "results" / "CriSync_SDN_Outputs.xlsx"
    manifests_path = tables_dir / "run_manifests.csv"
    manifests_df = pd.read_csv(manifests_path) if manifests_path.exists() else pd.DataFrame()

    cal_rows = []
    for key, val in cal_data.items():
        if isinstance(val, dict):
            cal_rows.append({"split_metric": key, **val})
    cal_df = pd.DataFrame(cal_rows)

    live_summary_rows = []
    for item in live_data:
        row = {k: v for k, v in item.items() if k != "sample_packets"}
        live_summary_rows.append(row)
    live_summary_df = pd.DataFrame(live_summary_rows)

    raw_logs_dir = repo_root / "results" / "raw_runs"
    b0_jsonl = raw_logs_dir / "LIVE_B0_PERIODIC_FIFO_B0_PERIODIC_FIFO_deliveries.jsonl"
    cs_jsonl = raw_logs_dir / "LIVE_CS_CRISYNC_SDN_CS_CRISYNC_SDN_deliveries.jsonl"
    b0_df = pd.read_json(b0_jsonl, lines=True) if b0_jsonl.exists() else pd.DataFrame()
    cs_df = pd.read_json(cs_jsonl, lines=True) if cs_jsonl.exists() else pd.DataFrame()

    sheets: list[tuple[str, pd.DataFrame]] = [
        ("policy_aggregate_summary", agg_df),
        ("paired_crisync_vs_baselines", paired_df),
        ("crisync_run_summaries", run_df),
        ("run_manifests", manifests_df),
        ("quantile_calibration_report", cal_df),
        ("live_udp_stream_verification", live_summary_df),
        ("LIVE_B0_PERIODIC_FIFO", b0_df),
        ("LIVE_CS_CRISYNC_SDN", cs_df),
    ]

    with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
        for sheet_name, df_sheet in sheets:
            safe_df = df_sheet if not df_sheet.empty else pd.DataFrame({"info": ["No rows"]})
            safe_df.to_excel(writer, sheet_name=sheet_name[:31], index=False)
            ws = writer.sheets[sheet_name[:31]]
            ws.freeze_panes = "A2"
            for col_cells in ws.columns:
                max_len = max((len(str(c.value)) if c.value is not None else 0) for c in col_cells)
                ws.column_dimensions[col_cells[0].column_letter].width = min(42, max(12, max_len + 3))

    return {
        "aggregate_csv": str(agg_path),
        "paired_csv": str(paired_path),
        "figure_png": str(fig_path),
        "audit_report_md": str(report_path),
        "excel_xlsx": str(excel_path),
        "excel_sheets": [name[:31] for name, _ in sheets],
        "aggregate_table": agg_df.to_dict(orient="records"),
    }
