"""CriSync-SDN control policy, safety shield, and baseline comparators.

Implements Sections 10.3-10.6 and 12.3 of the CriSync-SDN proposal:
  - Lexicographic urgency ordering (patient > device > -slack > divergence > -id)
  - Adaptive synchronization interval law T_i(t+1)
  - Two-stage joint (interval, path, queue, replicate) selection
  - Deterministic safety shield + explicit SLA_INFEASIBLE reporting
  - Baselines B0-B5 and CriSync-SDN ablations
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Literal

from crisync.delay_quantiles import DelayQuantileEstimate, GBDTQuantilePredictor, RollingQuantilePredictor
from crisync.schemas import (
    DEFAULT_INTERVAL_BOUNDS_MS,
    QUEUE_BY_CLASS,
    ControlDecision,
    PathWindow,
    StreamEvent,
)

PolicyName = Literal[
    "B0_PERIODIC_FIFO",
    "B1_STATIC_QOS",
    "B2_DELAY_ROUTING",
    "B3_AGE_SYNC",
    "B4_PBS_PRED",
    "B5_EDF_MAXWEIGHT",
    "CS_CRISYNC_SDN",
    "ABL_NO_PRED",
    "ABL_MEAN_DELAY",
    "ABL_SCALAR_PRIORITY",
    "ABL_FIXED_INTERVAL",
    "ABL_NO_SHIELD",
]

ALL_MAIN_POLICIES: list[PolicyName] = [
    "B0_PERIODIC_FIFO",
    "B1_STATIC_QOS",
    "B2_DELAY_ROUTING",
    "B3_AGE_SYNC",
    "B4_PBS_PRED",
    "B5_EDF_MAXWEIGHT",
    "CS_CRISYNC_SDN",
]

QUEUE_DELAY_ESTIMATE_MS = {
    "Q3": 0.5,
    "Q2": 3.0,
    "Q1": 10.0,
}

# Residual capacity weight needed per queue under congestion
QUEUE_OPTIONS = ("Q3", "Q2", "Q1")


@dataclass
class StreamControlState:
    """Per-stream state tracked across epochs by the controller."""

    stream_id: str
    patient_criticality: int
    device_criticality: int
    deadline_ms: float
    interval_ms: float
    last_delivered_gen_ms: float = 0.0
    last_sent_ms: float = -1e9
    last_value: float = 0.0
    twin_estimate: float = 0.0
    signal_scale: float = 0.5
    consecutive_holds: int = 0
    history_values: list[float] = field(default_factory=list)


class CriSyncController:
    """Closed-loop controller implementing CriSync-SDN and all comparator policies."""

    def __init__(
        self,
        policy: PolicyName = "CS_CRISYNC_SDN",
        predictor: GBDTQuantilePredictor | RollingQuantilePredictor | None = None,
        eta: float = 0.18,
        beta: float = 0.12,
        gamma: float = 0.06,
        delta_rep_ms: float = 18.0,
        enable_replication: bool = True,
    ) -> None:
        self.policy = policy
        self.predictor = predictor or RollingQuantilePredictor()
        self.eta = eta
        self.beta = beta
        self.gamma = gamma
        self.delta_rep_ms = delta_rep_ms
        self.enable_replication = enable_replication
        self.streams: dict[str, StreamControlState] = {}
        self._epoch_base_pred_cache: dict[tuple[int, str], DelayQuantileEstimate] = {}

    def clear_epoch_cache(self) -> None:
        self._epoch_base_pred_cache.clear()

    def get_or_init_state(self, event: StreamEvent) -> StreamControlState:
        st = self.streams.get(event.stream_id)
        if st is None:
            t_min, t_max = DEFAULT_INTERVAL_BOUNDS_MS[event.patient_criticality]
            init_t = 0.5 * (t_min + t_max) if event.patient_criticality < 2 else 100.0
            st = StreamControlState(
                stream_id=event.stream_id,
                patient_criticality=event.patient_criticality,
                device_criticality=event.device_criticality,
                deadline_ms=event.deadline_ms,
                interval_ms=init_t,
                last_value=event.value,
                twin_estimate=event.value,
            )
            self.streams[event.stream_id] = st
        return st

    def on_delivery(self, stream_id: str, gen_ms: float, delivered_value: float) -> None:
        st = self.streams.get(stream_id)
        if st is not None:
            st.last_delivered_gen_ms = max(st.last_delivered_gen_ms, gen_ms)
            st.twin_estimate = delivered_value

    def urgency_key(
        self,
        event: StreamEvent,
        slack_ms: float,
        divergence: float,
    ) -> tuple:
        """Eq. (4): strict lexicographic urgency order."""
        if self.policy == "ABL_SCALAR_PRIORITY":
            # Ablation: collapse into a scalar weighted score (can trade routine for emergency)
            scalar = 1.5 * event.patient_criticality + 0.8 * event.device_criticality - 0.05 * slack_ms + 0.5 * divergence
            return (-scalar, event.stream_id)
        if self.policy == "B5_EDF_MAXWEIGHT":
            # Earliest Deadline First / AoI max-weight
            return (slack_ms, -divergence, event.stream_id)
        return (
            -event.patient_criticality,
            -event.device_criticality,
            slack_ms,  # smaller slack -> more urgent (-slack descending == slack ascending)
            -divergence,
            event.stream_id,
        )

    def _compute_divergence(self, st: StreamControlState, current_value: float) -> float:
        st.history_values.append(current_value)
        if len(st.history_values) > 50:
            st.history_values = st.history_values[-50:]
        sigma = max(0.05, float(pd_std(st.history_values)))
        st.signal_scale = sigma
        return abs(current_value - st.twin_estimate) / (sigma + 1e-6)

    def _predict_one_step_divergence(self, st: StreamControlState, current_value: float) -> float:
        """Linear extrapolation predictor used by B4 (PBS-like state predictor)."""
        if len(st.history_values) < 2:
            return self._compute_divergence(st, current_value)
        slope = st.history_values[-1] - st.history_values[-2]
        pred_next = current_value + slope
        return abs(pred_next - st.twin_estimate) / (st.signal_scale + 1e-6)

    def _estimate_path_queue_delay(
        self,
        win: PathWindow,
        queue: str,
        use_mean: bool = False,
    ) -> tuple[DelayQuantileEstimate, float]:
        # Scale queue wait estimate by utilization and queue class
        util_scale = 1.0 + max(0.0, (win.util_pct - 50.0) / 25.0)
        q_factor = QUEUE_DELAY_ESTIMATE_MS[queue] * (util_scale if queue != "Q3" else 0.4 * util_scale)
        cache_key = (win.epoch, win.path_id)
        base_est = self._epoch_base_pred_cache.get(cache_key)
        if base_est is None:
            base_est = self.predictor.predict(win, queue_factor_ms=0.0)
            self._epoch_base_pred_cache[cache_key] = base_est
        est = DelayQuantileEstimate(
            q50_ms=base_est.q50_ms + q_factor,
            q95_ms=base_est.q95_ms + q_factor,
            q99_ms=base_est.q99_ms + q_factor,
            q99_calibrated_ms=base_est.q99_calibrated_ms + q_factor,
            predictor_version=base_est.predictor_version,
        )
        delay_for_slack = est.q50_ms if use_mean else est.q99_calibrated_ms
        return est, delay_for_slack

    def _adapt_interval(
        self,
        st: StreamControlState,
        norm_slack: float,
    ) -> float:
        t_min, t_max = DEFAULT_INTERVAL_BOUNDS_MS[st.patient_criticality]
        if self.policy in ("B0_PERIODIC_FIFO", "B1_STATIC_QOS", "B2_DELAY_ROUTING", "ABL_FIXED_INTERVAL"):
            return st.interval_ms
        # Eq. (5): T_i(t+1) = clip(T_i(t) * exp(eta*s_bar - beta*c_p - gamma*c_i), T_min, T_max)
        exponent = self.eta * norm_slack - self.beta * st.patient_criticality - self.gamma * st.device_criticality
        exponent = max(-0.5, min(0.5, exponent))
        new_t = st.interval_ms * math.exp(exponent)
        return max(t_min, min(t_max, new_t))

    def decide_batch(
        self,
        epoch: int,
        now_ms: float,
        events: list[StreamEvent],
        path_windows: dict[str, PathWindow],
    ) -> list[ControlDecision]:
        """Rank simultaneous events and produce joint decisions for each."""
        available_paths = [p for p in path_windows.values() if p.available]
        if not available_paths:
            available_paths = list(path_windows.values())

        # Precompute tentative slack and divergence for lexicographic ordering
        scored: list[tuple[tuple, StreamEvent, StreamControlState, float, float]] = []
        for ev in events:
            st = self.get_or_init_state(ev)
            aoi_ms = max(0.0, now_ms - st.last_delivered_gen_ms)
            div = (
                self._predict_one_step_divergence(st, ev.value)
                if self.policy == "B4_PBS_PRED"
                else self._compute_divergence(st, ev.value)
            )
            best_win = min(available_paths, key=lambda w: w.rtt_q99_ms)
            _, est_d = self._estimate_path_queue_delay(
                best_win,
                QUEUE_BY_CLASS[ev.patient_criticality],
                use_mean=(self.policy == "ABL_MEAN_DELAY"),
            )
            tentative_slack = ev.deadline_ms - (0.2 + est_d) - 0.1 * aoi_ms
            key = self.urgency_key(ev, tentative_slack, div)
            scored.append((key, ev, st, aoi_ms, div))

        scored.sort(key=lambda item: item[0])

        # Track per-(path, queue) residual bandwidth budget in this epoch
        residual_util: dict[str, float] = {
            p.path_id: max(0.0, 100.0 - p.util_pct) for p in path_windows.values()
        }

        decisions: list[ControlDecision] = []
        for _, ev, st, aoi_ms, div in scored:
            dec = self._decide_single(
                epoch=epoch,
                now_ms=now_ms,
                ev=ev,
                st=st,
                aoi_ms=aoi_ms,
                div=div,
                path_windows=path_windows,
                available_paths=available_paths,
                residual_util=residual_util,
            )
            decisions.append(dec)
        return decisions

    def _decide_single(
        self,
        epoch: int,
        now_ms: float,
        ev: StreamEvent,
        st: StreamControlState,
        aoi_ms: float,
        div: float,
        path_windows: dict[str, PathWindow],
        available_paths: list[PathWindow],
        residual_util: dict[str, float],
    ) -> ControlDecision:
        default_path = available_paths[0].path_id if "PATH_A" not in path_windows else (
            "PATH_A" if path_windows["PATH_A"].available else available_paths[0].path_id
        )
        time_since_send = now_ms - st.last_sent_ms
        timer_expired = time_since_send >= st.interval_ms - 1e-6

        # --- Baseline B0: Periodic + shortest path + FIFO (Q1) ---
        if self.policy == "B0_PERIODIC_FIFO":
            win = path_windows[default_path]
            est, _ = self._estimate_path_queue_delay(win, "Q1", use_mean=True)
            st.last_sent_ms = now_ms
            return ControlDecision(
                epoch, ev.stream_id, self.policy, est.predictor_version,
                est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - est.q99_calibrated_ms,
                "SEND", st.interval_ms, win.path_id, "Q1", False, "B0_PERIODIC_FIFO",
            )

        # --- Baseline B1: Fixed interval + static criticality queue ---
        if self.policy == "B1_STATIC_QOS":
            win = path_windows[default_path]
            q = QUEUE_BY_CLASS[ev.patient_criticality]
            est, _ = self._estimate_path_queue_delay(win, q, use_mean=True)
            st.last_sent_ms = now_ms
            return ControlDecision(
                epoch, ev.stream_id, self.policy, est.predictor_version,
                est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - est.q99_calibrated_ms,
                "SEND", st.interval_ms, win.path_id, q, False, "B1_STATIC_QOS",
            )

        # --- Baseline B2: Measured-delay routing only (no queue adaptation, no suppression) ---
        if self.policy == "B2_DELAY_ROUTING":
            win = min(available_paths, key=lambda w: w.rtt_q50_ms)
            est, _ = self._estimate_path_queue_delay(win, "Q1", use_mean=True)
            st.last_sent_ms = now_ms
            return ControlDecision(
                epoch, ev.stream_id, self.policy, est.predictor_version,
                est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - est.q50_ms,
                "SEND", st.interval_ms, win.path_id, "Q1", False, "B2_MEASURED_MIN_RTT",
            )

        # --- Baseline B3: AoI/event adaptive interval only (shortest path, FIFO) ---
        if self.policy == "B3_AGE_SYNC":
            win = path_windows[default_path]
            est, _ = self._estimate_path_queue_delay(win, "Q1", use_mean=True)
            should_send = ev.patient_criticality == 2 or timer_expired or div > 1.2 or aoi_ms >= 0.7 * ev.deadline_ms
            next_t = self._adapt_interval(st, (ev.deadline_ms - aoi_ms) / max(1.0, ev.deadline_ms))
            st.interval_ms = next_t
            if not should_send:
                st.consecutive_holds += 1
                return ControlDecision(
                    epoch, ev.stream_id, self.policy, est.predictor_version,
                    est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - aoi_ms,
                    "HOLD", next_t, win.path_id, "Q1", False, "B3_ROUTINE_DEFER",
                )
            st.consecutive_holds = 0
            st.last_sent_ms = now_ms
            return ControlDecision(
                epoch, ev.stream_id, self.policy, est.predictor_version,
                est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - aoi_ms,
                "SEND", next_t, win.path_id, "Q1", False, "B3_AOI_TRIGGER",
            )

        # --- Baseline B4: PBS-like state-prediction + spatial urgency (send/no-send, fixed path/Q) ---
        if self.policy == "B4_PBS_PRED":
            win = path_windows[default_path]
            est, _ = self._estimate_path_queue_delay(win, "Q2" if ev.patient_criticality >= 1 else "Q1", use_mean=True)
            # Send if predicted state divergence or AoI exceeds threshold
            send_flag = ev.patient_criticality == 2 or div > 0.9 or aoi_ms > 0.65 * ev.deadline_ms
            if not send_flag and st.consecutive_holds < 3:
                st.consecutive_holds += 1
                return ControlDecision(
                    epoch, ev.stream_id, self.policy, "pbs_state_pred_v1",
                    est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - aoi_ms,
                    "HOLD", st.interval_ms, win.path_id, "Q1", False, "B4_PBS_HOLD",
                )
            st.consecutive_holds = 0
            st.last_sent_ms = now_ms
            return ControlDecision(
                epoch, ev.stream_id, self.policy, "pbs_state_pred_v1",
                est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - aoi_ms,
                "SEND", st.interval_ms, win.path_id,
                "Q2" if ev.patient_criticality >= 1 else "Q1", False, "B4_PBS_SEND",
            )

        # --- Baseline B5: EDF / Max-Weight on fixed path, dynamic queue ---
        if self.policy == "B5_EDF_MAXWEIGHT":
            win = path_windows[default_path]
            q = QUEUE_BY_CLASS[ev.patient_criticality]
            est, _ = self._estimate_path_queue_delay(win, q, use_mean=False)
            st.last_sent_ms = now_ms
            return ControlDecision(
                epoch, ev.stream_id, self.policy, est.predictor_version,
                est.q95_ms, est.q99_calibrated_ms, ev.deadline_ms - (aoi_ms + est.q95_ms),
                "SEND", st.interval_ms, win.path_id, q, False, "B5_EDF_SCHEDULE",
            )

        # --- Full CriSync-SDN (and ablations) ---
        use_mean = self.policy == "ABL_MEAN_DELAY"
        use_shield = self.policy != "ABL_NO_SHIELD"

        # Enumerate candidate (path, queue) pairs
        candidates: list[tuple[PathWindow, str, DelayQuantileEstimate, float, float]] = []
        allowed_queues = (
            ("Q3", "Q2", "Q1")
            if ev.patient_criticality == 2
            else (("Q2", "Q1") if ev.patient_criticality == 1 else ("Q1", "Q2"))
        )
        for win in available_paths:
            for q in allowed_queues:
                est, pred_delay = self._estimate_path_queue_delay(win, q, use_mean=use_mean)
                prep_ms = (ev.payload_bytes * 8.0) / (win.bandwidth_mbps * 1000.0)
                slack = ev.deadline_ms - (prep_ms + pred_delay)
                # Bandwidth / capacity check (Eq. 8): require >= 1% residual capacity for non-emergency
                cap_ok = residual_util.get(win.path_id, 0.0) >= (0.0 if ev.patient_criticality == 2 else 2.0)
                candidates.append((win, q, est, slack, 1.0 if cap_ok else 0.0))

        feasible = [c for c in candidates if c[3] >= 0.0 and c[4] > 0.5]

        # Stage 1 & Stage 2 selection
        if feasible:
            # Stage 1: protect critical feasibility (maximize slack margin / lowest tail delay),
            # Stage 2: for stable/elevated streams, prefer cheaper path/queue (save Q3 & low-RTT path for critical)
            if ev.patient_criticality == 2:
                chosen = min(feasible, key=lambda c: (-c[3], c[2].q99_calibrated_ms, c[0].path_id))
            else:
                # Yield-aware Stage 2: routine streams prefer Q1/Q2 and less-utilized path if slack remains safe
                chosen = min(
                    feasible,
                    key=lambda c: (
                        0 if c[1] == QUEUE_BY_CLASS[ev.patient_criticality] else 1,
                        c[0].util_pct,
                        -c[3],
                    ),
                )
            win, q, est, slack, _ = chosen
            infeasible_flag = False
        else:
            # Safety shield infeasibility: choose least-bad candidate but emit SLA_INFEASIBLE
            chosen = max(candidates, key=lambda c: (c[3], -c[2].q99_calibrated_ms))
            win, q, est, slack, _ = chosen
            infeasible_flag = use_shield

        norm_slack = max(-1.0, min(1.0, slack / max(1.0, ev.deadline_ms)))
        next_t = self._adapt_interval(st, norm_slack)
        st.interval_ms = next_t

        # Yield-aware bandwidth release for routine (stable) streams when congested & safe
        divergence_trigger = div > (0.75 if ev.patient_criticality == 2 else 1.5)
        shield_force = use_shield and (slack < 0.25 * ev.deadline_ms or aoi_ms >= 0.70 * ev.deadline_ms)

        if (
            ev.patient_criticality == 0
            and not timer_expired
            and not divergence_trigger
            and not shield_force
            and win.util_pct > 55.0
            and st.consecutive_holds < 4
        ):
            st.consecutive_holds += 1
            return ControlDecision(
                epoch, ev.stream_id, self.policy, est.predictor_version,
                est.q95_ms, est.q99_calibrated_ms, slack,
                "HOLD", next_t, win.path_id, q, False, "YIELD_BANDWIDTH_ROUTINE",
            )

        st.consecutive_holds = 0
        st.last_sent_ms = now_ms
        residual_util[win.path_id] = max(0.0, residual_util.get(win.path_id, 0.0) - 0.8)

        # Optional emergency replication across two disjoint paths when slack is tight
        replicate = (
            self.enable_replication
            and ev.patient_criticality == 2
            and not infeasible_flag
            and 0.0 <= slack < self.delta_rep_ms
            and len(available_paths) >= 2
        )

        if infeasible_flag:
            action, reason = "SLA_INFEASIBLE", "SHIELD_SLA_INFEASIBLE"
        elif replicate:
            action, reason = "REPLICATE", "SHIELD_CRITICAL_REPLICATE"
        elif shield_force and q == "Q3" and ev.patient_criticality == 2:
            action, reason = "FORCE_SEND", "SHIELD_FORCE_CRITICAL"
        elif win.path_id != default_path:
            action, reason = "REROUTE", "RISK_AWARE_REROUTE"
        elif q != QUEUE_BY_CLASS[ev.patient_criticality]:
            action, reason = "UPGRADE_QUEUE", "SHIELD_QUEUE_UPGRADE"
        else:
            action, reason = "SEND", "CRISYNC_NOMINAL"

        return ControlDecision(
            epoch, ev.stream_id, self.policy, est.predictor_version,
            est.q95_ms, est.q99_calibrated_ms, slack,
            action, next_t, win.path_id, q, replicate, reason,
        )


def pd_std(values: list[float]) -> float:
    if len(values) < 2:
        return 0.5
    mean = sum(values) / len(values)
    var = sum((x - mean) ** 2 for x in values) / len(values)
    return math.sqrt(var)
