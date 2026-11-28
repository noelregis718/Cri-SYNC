"""Pure-Python discrete-event multi-path/multi-queue simulator (Layer 2A).

Models:
  - Candidate paths (PATH_A, PATH_B, PATH_C) with independent Q3 > Q2 > Q1 queues
  - Dynamic regimes: stable, burst (Markov 5<->80 ms), jitter_loss, link_fail
  - Calibrated background load (30%, 60%, 85%)
  - Closed-loop epoch telemetry (PathWindow) -> Policy -> Actuation -> DeliveryRecord
"""

from __future__ import annotations

from dataclasses import dataclass
import heapq
import math
from typing import Iterable

import numpy as np

from crisync.crisync_policy import CriSyncController, PolicyName
from crisync.delay_quantiles import GBDTQuantilePredictor, RollingQuantilePredictor
from crisync.schemas import (
    QUEUE_PRIORITY,
    ControlDecision,
    DeliveryRecord,
    PathWindow,
    StreamEvent,
)


@dataclass(frozen=True)
class PathConfig:
    path_id: str
    bandwidth_mbps: float
    base_delay_ms: float
    jitter_ms: float
    base_loss_rate: float
    buffer_capacity_packets: int = 250


DEFAULT_PATHS = [
    PathConfig("PATH_A", bandwidth_mbps=20.0, base_delay_ms=8.0, jitter_ms=1.5, base_loss_rate=0.001),
    PathConfig("PATH_B", bandwidth_mbps=50.0, base_delay_ms=15.0, jitter_ms=2.5, base_loss_rate=0.002),
    PathConfig("PATH_C", bandwidth_mbps=100.0, base_delay_ms=24.0, jitter_ms=4.0, base_loss_rate=0.004),
]


def _regime_path_state(
    path: PathConfig,
    t_ms: float,
    duration_ms: float,
    regime: str,
    load_level: float,
    extra_loss: float,
    rng: np.random.Generator,
    burst_on: dict[str, bool],
) -> tuple[bool, float, float, float]:
    """Return (available, prop_delay_ms, loss_prob, bg_util_pct) for a path at t_ms."""
    available = True
    prop_ms = max(1.0, float(rng.normal(path.base_delay_ms, path.jitter_ms)))
    loss_prob = min(0.5, path.base_loss_rate + extra_loss)
    bg_util = load_level * 100.0

    if regime == "burst" and path.path_id == "PATH_A":
        # Markov ON/OFF burst on primary lowest-latency path
        is_on = burst_on.get(path.path_id, False)
        if not is_on and rng.random() < 0.14:
            is_on = True
        elif is_on and rng.random() < 0.25:
            is_on = False
        burst_on[path.path_id] = is_on
        if is_on:
            prop_ms = max(5.0, float(rng.normal(75.0, 12.0)))
            bg_util = min(98.0, bg_util + 28.0)
            loss_prob = min(0.25, loss_prob + 0.015)
    elif regime == "jitter_loss":
        extra_j = float(rng.uniform(0.0, 28.0)) if path.path_id == "PATH_A" else float(rng.uniform(0.0, 12.0))
        prop_ms += extra_j
        loss_prob = min(0.35, loss_prob + (0.02 if path.path_id == "PATH_A" else 0.005))
    elif regime == "link_fail" and path.path_id == "PATH_A":
        if 0.38 * duration_ms <= t_ms <= 0.68 * duration_ms:
            available = False
            prop_ms = 999.0
            loss_prob = 1.0
            bg_util = 100.0

    # Background utilization varies slightly per path (PATH_A carries more default traffic)
    if path.path_id == "PATH_B":
        bg_util = max(10.0, bg_util * 0.78)
    elif path.path_id == "PATH_C":
        bg_util = max(5.0, bg_util * 0.55)
    return available, prop_ms, loss_prob, min(99.5, bg_util)


class _SinglePathQueueModel:
    """Non-preemptive priority server (Q3 > Q2 > Q1) for one candidate path."""

    def __init__(self, cfg: PathConfig) -> None:
        self.cfg = cfg
        self.server_free_ms = 0.0
        self.recent_delays: list[float] = []
        self.recent_losses: list[int] = []
        self.bytes_in_epoch: int = 0
        self.waiting_bytes: int = 0

    def enqueue_and_serve(
        self,
        arrival_ms: float,
        payload_bytes: int,
        queue: str,
        prop_delay_ms: float,
        loss_prob: float,
        bg_util_pct: float,
        rng: np.random.Generator,
    ) -> tuple[bool, float, float]:
        """Serve packet considering priority queueing & background contention.

        Returns (delivered, queue_wait_ms, total_e2e_ms).
        """
        tx_ms = (payload_bytes * 8.0) / (self.cfg.bandwidth_mbps * 1000.0)
        # Background contention creates extra serialization wait for lower queues (Q1, Q2)
        # while Q3 bypasses routine/background backlog via OVS HTB priority isolation.
        load_ratio = max(0.0, bg_util_pct / 100.0)
        if queue == "Q3":
            bg_queue_ms = max(0.0, float(rng.exponential(0.4 + 1.2 * (load_ratio ** 2))))
        elif queue == "Q2":
            bg_queue_ms = max(0.0, float(rng.exponential(1.5 + 8.0 * (load_ratio ** 2))))
        else:
            bg_queue_ms = max(0.0, float(rng.exponential(4.0 + 24.0 * (load_ratio ** 2.5))))

        start_ms = max(arrival_ms, self.server_free_ms) if queue == "Q1" else arrival_ms + 0.1 * max(
            0.0, self.server_free_ms - arrival_ms
        )
        queue_wait_ms = max(0.0, (start_ms - arrival_ms) + bg_queue_ms)
        self.server_free_ms = max(self.server_free_ms, arrival_ms) + tx_ms * (1.0 + 0.5 * load_ratio)
        self.bytes_in_epoch += payload_bytes
        self.waiting_bytes = int(queue_wait_ms * self.cfg.bandwidth_mbps * 125.0)

        lost = bool(rng.random() < loss_prob)
        if lost:
            self.recent_losses.append(1)
            return False, queue_wait_ms, float("nan")

        total_ms = queue_wait_ms + tx_ms + prop_delay_ms
        self.recent_delays.append(total_ms)
        self.recent_losses.append(0)
        return True, queue_wait_ms, total_ms

    def make_window(self, epoch: int, available: bool, util_pct: float, stale_ms: float = 0.0) -> PathWindow:
        arr = np.asarray(self.recent_delays[-40:], dtype=float) if self.recent_delays else np.array([self.cfg.base_delay_ms])
        q50 = float(np.percentile(arr, 50))
        q95 = float(np.percentile(arr, 95))
        q99 = float(np.percentile(arr, 99))
        mad = float(np.median(np.abs(arr - q50)))
        slope = float(arr[-1] - arr[-min(5, len(arr))]) if len(arr) >= 2 else 0.0
        loss_pct = 100.0 * float(np.mean(self.recent_losses[-40:])) if self.recent_losses else 0.0
        win = PathWindow(
            epoch=epoch,
            path_id=self.cfg.path_id,
            rtt_q50_ms=round(q50, 3),
            rtt_q95_ms=round(q95, 3),
            rtt_q99_ms=round(q99, 3),
            mad_ms=round(mad, 3),
            slope_ms=round(slope, 3),
            queue_bytes=self.waiting_bytes,
            util_pct=round(util_pct, 2),
            loss_pct=round(loss_pct, 3),
            stale_ms=stale_ms,
            available=available,
            bandwidth_mbps=self.cfg.bandwidth_mbps,
        )
        self.bytes_in_epoch = 0
        return win


def run_screening_simulation(
    run_id: str,
    events: Iterable[StreamEvent],
    policy: PolicyName,
    seed: int,
    regime: str = "burst",
    load_level: float = 0.60,
    loss_rate: float = 0.0,
    duration_s: float = 30.0,
    predictor: GBDTQuantilePredictor | RollingQuantilePredictor | None = None,
    paths: list[PathConfig] | None = None,
) -> tuple[list[DeliveryRecord], list[ControlDecision], list[PathWindow], list[float]]:
    """Run one paired simulation for a given policy and scenario seed."""
    rng = np.random.default_rng(seed)
    path_cfgs = paths or list(DEFAULT_PATHS)
    queues = {p.path_id: _SinglePathQueueModel(p) for p in path_cfgs}
    controller = CriSyncController(policy=policy, predictor=predictor)

    duration_ms = duration_s * 1000.0
    event_list = list(events)

    # Group events by timestamp_ms for deterministic batch priority processing
    batches: dict[float, list[StreamEvent]] = {}
    for ev in event_list:
        batches.setdefault(ev.timestamp_ms, []).append(ev)

    burst_on: dict[str, bool] = {}
    last_epoch = -1
    current_windows: dict[str, PathWindow] = {}
    current_regime_state: dict[str, tuple[bool, float, float, float]] = {}

    deliveries: list[DeliveryRecord] = []
    decisions: list[ControlDecision] = []
    window_history: list[PathWindow] = []
    observed_next_delays: list[float] = []

    # Initialize epoch 0 windows
    for p in path_cfgs:
        av, prop, loss_p, util = _regime_path_state(p, 0.0, duration_ms, regime, load_level, loss_rate, rng, burst_on)
        current_regime_state[p.path_id] = (av, prop, loss_p, util)
        w = queues[p.path_id].make_window(epoch=0, available=av, util_pct=util)
        current_windows[p.path_id] = w

    for t_ms in sorted(batches.keys()):
        epoch = int(t_ms // 1000.0)
        if epoch != last_epoch:
            for p in path_cfgs:
                av, prop, loss_p, util = _regime_path_state(
                    p, t_ms, duration_ms, regime, load_level, loss_rate, rng, burst_on
                )
                current_regime_state[p.path_id] = (av, prop, loss_p, util)
                w = queues[p.path_id].make_window(epoch=epoch, available=av, util_pct=util)
                # Record observed delay for calibration dataset across all available paths
                if av and p.path_id in current_windows:
                    window_history.append(current_windows[p.path_id])
                    observed_next_delays.append(w.rtt_q99_ms)
                current_windows[p.path_id] = w
                controller.predictor.observe(p.path_id, w.rtt_q99_ms)
            last_epoch = epoch

        batch = batches[t_ms]
        decs = controller.decide_batch(epoch=epoch, now_ms=t_ms, events=batch, path_windows=current_windows)
        decisions.extend(decs)

        for ev, dec in zip(batch, decs):
            if dec.action == "HOLD":
                continue

            chosen_paths = [dec.path_id]
            if dec.replicate:
                alt = [pid for pid, w in current_windows.items() if pid != dec.path_id and w.available]
                if alt:
                    chosen_paths.append(alt[0])

            best_delivery: tuple[bool, float, float, str] | None = None
            total_bytes = 0
            for pid in chosen_paths:
                av, prop_base, loss_p, util = current_regime_state[pid]
                # Sample fresh jitter/loss per packet
                cfg = queues[pid].cfg
                prop_sample = max(1.0, prop_base + float(rng.normal(0.0, cfg.jitter_ms * 0.5)))
                if not av:
                    delivered, q_wait, e2e = False, 0.0, float("nan")
                else:
                    delivered, q_wait, e2e = queues[pid].enqueue_and_serve(
                        arrival_ms=t_ms,
                        payload_bytes=ev.payload_bytes,
                        queue=dec.queue,
                        prop_delay_ms=prop_sample,
                        loss_prob=loss_p,
                        bg_util_pct=util,
                        rng=rng,
                    )
                total_bytes += ev.payload_bytes
                if delivered and (best_delivery is None or not best_delivery[0] or e2e < best_delivery[2]):
                    best_delivery = (delivered, q_wait, e2e, pid)
                elif best_delivery is None:
                    best_delivery = (delivered, q_wait, e2e, pid)

            assert best_delivery is not None
            delivered, q_wait, e2e, used_pid = best_delivery
            st = controller.streams[ev.stream_id]
            if delivered:
                controller.on_delivery(ev.stream_id, ev.timestamp_ms, ev.value)
                aoi_ms = max(e2e, (t_ms + e2e) - st.last_delivered_gen_ms)
                deadline_missed = e2e > ev.deadline_ms
                recv_ns = ev.ts_gen_ns + int(round(e2e * 1_000_000))
            else:
                aoi_ms = max(0.0, t_ms - st.last_delivered_gen_ms)
                deadline_missed = True
                recv_ns = ev.ts_gen_ns

            div = abs(ev.value - st.twin_estimate) / max(0.05, st.signal_scale)
            deliveries.append(
                DeliveryRecord(
                    run_id=run_id,
                    policy=policy,
                    seq=ev.seq,
                    stream_id=ev.stream_id,
                    patient_criticality=ev.patient_criticality,
                    device_criticality=ev.device_criticality,
                    ts_gen_ns=ev.ts_gen_ns,
                    ts_send_ns=ev.ts_gen_ns,
                    ts_recv_ns=recv_ns,
                    path_id=used_pid,
                    queue=dec.queue,
                    duplicated=dec.replicate,
                    delivered=delivered,
                    deadline_ms=ev.deadline_ms,
                    e2e_latency_ms=round(e2e, 4) if not math.isnan(e2e) else float("nan"),
                    queue_wait_ms=round(q_wait, 4),
                    aoi_ms=round(aoi_ms, 4),
                    deadline_missed=deadline_missed,
                    infeasible=(dec.action == "SLA_INFEASIBLE"),
                    bytes_sent=total_bytes,
                    divergence=round(div, 4),
                    reason_code=dec.reason_code,
                )
            )

    return deliveries, decisions, window_history, observed_next_delays
