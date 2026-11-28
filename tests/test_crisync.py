"""Unit, property, and end-to-end stream tests for CriSync-SDN."""

from __future__ import annotations

from pathlib import Path
import sys

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from crisync.crisync_policy import CriSyncController
from crisync.delay_quantiles import GBDTQuantilePredictor, build_lagged_delay_dataset, evaluate_quantile_calibration
from crisync.mininet_topology import build_ovs_qos_commands
from crisync.ryu_crisync import build_openflow_rule_plan
from crisync.schemas import ControlDecision, PathWindow, StreamEvent
from crisync.simulator import run_screening_simulation
from crisync.stream_transport import run_live_udp_stream_test
from crisync.trace_builder import build_trace


def test_lexicographic_urgency_strictness():
    """Property test: stable patient NEVER outranks emergency patient regardless of slack."""
    ctrl = CriSyncController(policy="CS_CRISYNC_SDN")
    em = StreamEvent("R1", 1, 0, 0.0, "P1", "D1", "ECG_001", "ECG", 1.0, 256, "emergency", 2, 0, 120.0)
    st = StreamEvent("R1", 2, 0, 0.0, "P2", "D2", "RESP_001", "RESP", 0.5, 128, "stable", 0, 2, 2000.0)
    # Even if stable has huge negative slack and higher device criticality, emergency comes first
    assert ctrl.urgency_key(em, slack_ms=50.0, divergence=0.0) < ctrl.urgency_key(st, slack_ms=-500.0, divergence=10.0)


def test_safety_shield_emits_sla_infeasible():
    """Safety shield must emit SLA_INFEASIBLE when no path/queue can meet deadline."""
    ctrl = CriSyncController(policy="CS_CRISYNC_SDN")
    ev = StreamEvent("R1", 1, 0, 0.0, "P1", "D1", "ECG_001", "ECG", 1.0, 256, "emergency", 2, 2, 20.0)
    windows = {
        "PATH_A": PathWindow(0, "PATH_A", 80.0, 120.0, 150.0, 10.0, 5.0, 5000, 92.0, 2.0, 0.0, True, 20.0),
        "PATH_B": PathWindow(0, "PATH_B", 90.0, 130.0, 160.0, 10.0, 5.0, 4000, 88.0, 1.0, 0.0, True, 50.0),
    }
    decs = ctrl.decide_batch(epoch=0, now_ms=0.0, events=[ev], path_windows=windows)
    assert len(decs) == 1
    assert decs[0].action == "SLA_INFEASIBLE"
    assert decs[0].reason_code == "SHIELD_SLA_INFEASIBLE"


def test_quantile_predictor_chronological_calibration():
    events = build_trace("CAL_TEST", seed=123, duration_s=45.0)
    _, _, windows, next_delays = run_screening_simulation(
        run_id="CAL_SIM", events=events, policy="B1_STATIC_QOS", seed=123, regime="burst", duration_s=45.0
    )
    df = build_lagged_delay_dataset(windows, next_delays)
    pred = GBDTQuantilePredictor(random_state=123)
    report = pred.fit_chronological(df)
    assert pred.fitted
    assert "gbdt_q99_test" in report
    diag = evaluate_quantile_calibration(np.array([10.0, 20.0, 30.0]), np.array([15.0, 25.0, 28.0]), 0.95)
    assert 0.0 <= diag["empirical_coverage"] <= 1.0


def test_live_udp_end_to_end_stream(tmp_path: Path):
    """End-to-end UDP test: Sender -> SoftwareSDNForwarder -> StreamSink writes real JSONL."""
    events = build_trace("UDP_TEST", seed=77, duration_s=1.5)
    summary = run_live_udp_stream_test(
        events=events,
        run_id="TEST_UDP",
        policy="CS_CRISYNC_SDN",
        regime="burst",
        load_level=0.50,
        seed=77,
        replay_speed=15.0,
        log_dir=tmp_path,
        verbose=False,
    )
    assert summary["packets_sent"] > 0
    assert summary["forwarder_packets_in"] == summary["packets_sent"]
    assert summary["sink_packets_received"] > 0
    log_path = Path(str(summary["jsonl_log"]))
    assert log_path.exists() and log_path.stat().st_size > 0


def test_ryu_rule_plan_and_ovs_commands():
    dec = ControlDecision(
        epoch=1,
        stream_id="ECG_001",
        policy="CS_CRISYNC_SDN",
        predictor_version="v1",
        q95_ms=12.0,
        q99_ms=18.0,
        slack_ms=40.0,
        action="FORCE_SEND",
        next_interval_ms=80.0,
        path_id="PATH_A",
        queue="Q3",
        replicate=False,
        reason_code="SHIELD_FORCE_CRITICAL",
    )
    plans = build_openflow_rule_plan(dec, {"ECG_001": 5001})
    assert len(plans) == 3
    assert all(p.queue_id == 3 and p.match_udp_dst == 5001 for p in plans)
    cmds = build_ovs_qos_commands("s1-eth2")
    assert len(cmds) == 1 and any("linux-htb" in arg for arg in cmds[0])
