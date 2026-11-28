"""Canonical schemas and constants for CriSync-SDN."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

PATIENT_CLASS_TO_INT = {"stable": 0, "elevated": 1, "emergency": 2}
INT_TO_PATIENT_CLASS = {v: k for k, v in PATIENT_CLASS_TO_INT.items()}

DEFAULT_DEADLINES_MS = {
    2: 120.0,   # emergency (ECG)
    1: 350.0,   # elevated (PPG / SpO2)
    0: 2000.0,  # stable (RESP / temperature)
}

DEFAULT_INTERVAL_BOUNDS_MS = {
    2: (40.0, 200.0),    # emergency
    1: (100.0, 500.0),   # elevated
    0: (400.0, 2000.0),  # stable
}

QUEUE_BY_CLASS = {2: "Q3", 1: "Q2", 0: "Q1"}
QUEUE_PRIORITY = {"Q3": 3, "Q2": 2, "Q1": 1}


@dataclass(frozen=True)
class StreamEvent:
    """Canonical physiological or synthetic stream event."""

    run_id: str
    seq: int
    ts_gen_ns: int
    timestamp_ms: float
    patient_id_pseudo: str
    device_id: str
    stream_id: str
    signal: str
    value: float
    payload_bytes: int
    patient_class: str
    patient_criticality: int  # 0=stable, 1=elevated, 2=emergency
    device_criticality: int   # 0..2
    deadline_ms: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class PathWindow:
    """Telemetry window emitted for a candidate path at an epoch."""

    epoch: int
    path_id: str
    rtt_q50_ms: float
    rtt_q95_ms: float
    rtt_q99_ms: float
    mad_ms: float
    slope_ms: float
    queue_bytes: int
    util_pct: float
    loss_pct: float
    stale_ms: float
    available: bool = True
    bandwidth_mbps: float = 20.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ControlDecision:
    """Policy decision for one stream at a control epoch."""

    epoch: int
    stream_id: str
    policy: str
    predictor_version: str
    q95_ms: float
    q99_ms: float
    slack_ms: float
    action: str  # SEND, HOLD, FORCE_SEND, REROUTE, UPGRADE_QUEUE, REPLICATE, SLA_INFEASIBLE
    next_interval_ms: float
    path_id: str
    queue: str
    replicate: bool
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeliveryRecord:
    """Observed packet/event delivery record from simulator or live sink."""

    run_id: str
    policy: str
    seq: int
    stream_id: str
    patient_criticality: int
    device_criticality: int
    ts_gen_ns: int
    ts_send_ns: int
    ts_recv_ns: int
    path_id: str
    queue: str
    duplicated: bool
    delivered: bool
    deadline_ms: float
    e2e_latency_ms: float
    queue_wait_ms: float
    aoi_ms: float
    deadline_missed: bool
    infeasible: bool
    bytes_sent: int
    divergence: float = 0.0
    reason_code: str = "OK"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RunManifest:
    """Immutable manifest describing a single experimental run."""

    run_id: str
    seed: int
    topology: str
    regime: str
    load_level: float
    loss_rate: float
    policy: str
    duration_s: float
    warmup_s: float
    deadline_scale: float
    predictor_version: str
    git_commit: str
    created_utc: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
