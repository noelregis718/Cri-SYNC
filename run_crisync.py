r"""One-command CLI entrypoint for the full CriSync-SDN pipeline.

Usage:
    .\.venv\Scripts\python.exe run_crisync.py
    .\.venv\Scripts\python.exe run_crisync.py --mode full
    .\.venv\Scripts\python.exe run_crisync.py --stream-only
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

# Ensure `src/` is importable when executed directly from repo root
REPO_ROOT = Path(__file__).resolve().parent
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from crisync.analyze_results import analyze_experiment_results
from crisync.run_matrix import run_experiment_matrix
from crisync.stream_transport import run_live_udp_stream_test
from crisync.trace_builder import build_multi_stream_specs, build_trace


def main() -> int:
    parser = argparse.ArgumentParser(description="CriSync-SDN One-Command Pipeline")
    parser.add_argument(
        "--mode",
        choices=["smoke", "full"],
        default="smoke",
        help="Experiment matrix scale: 'smoke' (fast) or 'full' (multi-topology/regime/seed).",
    )
    parser.add_argument(
        "--wfdb-download",
        action="store_true",
        help="Download MIT-BIH (100) and BIDMC (bidmc01) from PhysioNet if missing.",
    )
    parser.add_argument(
        "--stream-only",
        action="store_true",
        help="Run only the live end-to-end UDP packet data-stream test.",
    )
    parser.add_argument(
        "--skip-stream",
        action="store_true",
        help="Skip the live UDP socket test and run only offline matrix + analysis.",
    )
    args = parser.parse_args()

    print("=" * 72)
    print("CriSync-SDN: Criticality- & Risk-Aware Adaptive Synchronization")
    print("=" * 72)

    if args.stream_only:
        specs = build_multi_stream_specs(topology="tree")
        events = build_trace(
            run_id="LIVE_STREAM_CLI",
            seed=20261126,
            duration_s=3.0,
            specs=specs,
            raw_dir=REPO_ROOT / "data" / "raw",
            allow_wfdb_download=args.wfdb_download,
        )
        log_dir = REPO_ROOT / "results" / "raw_runs"
        for pol in ("B0_PERIODIC_FIFO", "CS_CRISYNC_SDN"):
            print(f"\n--- Live UDP Data Stream Test ({pol}) ---")
            res = run_live_udp_stream_test(
                events=events,
                run_id=f"LIVE_{pol}",
                policy=pol,  # type: ignore[arg-type]
                regime="burst",
                load_level=0.75,
                seed=20261126,
                replay_speed=8.0,
                log_dir=log_dir,
                verbose=True,
            )
            for line in res["sample_packets"]:  # type: ignore[attr-defined]
                print(line)
            print(
                f"  Summary: sent={res['packets_sent']} held={res['packets_held_yielded']} "
                f"forwarded={res['forwarder_packets_forwarded']} sink_recv={res['sink_packets_received']} "
                f"em_P99={res['emergency_p99_ms']}ms em_DMR={res['emergency_dmr']}"
            )
            print(f"  JSONL log: {res['jsonl_log']}")
        return 0

    print(f"\n[1/2] Running pipeline (mode={args.mode}, live_udp={not args.skip_stream})...")
    matrix_out = run_experiment_matrix(
        repo_root=REPO_ROOT,
        mode=args.mode,
        allow_wfdb_download=args.wfdb_download,
        run_live_stream=not args.skip_stream,
    )

    if matrix_out["live_stream_summaries"]:
        print("\nLive End-to-End UDP Data Stream (Sender -> SoftwareSDNForwarder -> Sink):")
        for item in matrix_out["live_stream_summaries"]:  # type: ignore[attr-defined]
            print(f"  * Policy={item['policy']} ({item['forwarder_addr']} -> {item['sink_addr']})")
            for line in item["sample_packets"][:3]:
                print("  " + line)
            print(
                f"    sent={item['packets_sent']}, held/yielded={item['packets_held_yielded']}, "
                f"forwarded={item['forwarder_packets_forwarded']}, sink_received={item['sink_packets_received']}, "
                f"em_P99={item['emergency_p99_ms']} ms, em_DMR={item['emergency_dmr']}"
            )

    print("\n[2/2] Running statistical analysis & generating figures...")
    analysis_out = analyze_experiment_results(REPO_ROOT)

    print(
        f"\nCompleted {matrix_out['total_runs']} matched simulation runs in {matrix_out['elapsed_seconds']}s."
    )
    print("\nPolicy Aggregate Summary (sorted by Emergency DMR, Emergency P99):")
    for row in analysis_out["aggregate_table"]:  # type: ignore[attr-defined]
        print(
            f"  {row['policy']:20s} | em_DMR={row['emergency_dmr_mean']:.4f} "
            f"| em_P99={row['emergency_p99_mean_ms']:7.2f} ms "
            f"| AoI={row['mean_aoi_ms']:7.2f} ms "
            f"| Jain={row['routine_jain_fairness']:.3f} "
            f"| infeas={row['infeasibility_rate']:.4f}"
        )

    print("\nSaved Artifacts:")
    print(f"  - Excel Workbook: {analysis_out['excel_xlsx']}")
    print(f"  - Run Summaries : {matrix_out['run_summary_csv']}")
    print(f"  - Policy Table  : {analysis_out['aggregate_csv']}")
    print(f"  - Paired Tests  : {analysis_out['paired_csv']}")
    print(f"  - Figure        : {analysis_out['figure_png']}")
    print(f"  - Audit Report  : {analysis_out['audit_report_md']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
