"""Trace and scenario factory for CriSync-SDN.

Supports:
1. Real PhysioNet MIT-BIH (mitdb) and BIDMC (bidmc) records via `wfdb` when
   locally cached or downloadable.
2. Deterministic seeded physiological-like synthetic streams (ECG/PPG/RESP)
   with ramp, burst, and event dynamics so experiments run offline reproducibly.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd

from crisync.schemas import DEFAULT_DEADLINES_MS, StreamEvent


@dataclass(frozen=True)
class StreamSpec:
    stream_id: str
    patient_id_pseudo: str
    device_id: str
    signal: str
    patient_class: str
    patient_criticality: int
    device_criticality: int
    base_hz: float
    payload_bytes: int
    deadline_ms: float


DEFAULT_STREAM_SPECS = [
    StreamSpec(
        stream_id="ECG_001",
        patient_id_pseudo="PAT_A",
        device_id="DEV_ECG_01",
        signal="ECG",
        patient_class="emergency",
        patient_criticality=2,
        device_criticality=2,
        base_hz=10.0,
        payload_bytes=256,
        deadline_ms=DEFAULT_DEADLINES_MS[2],
    ),
    StreamSpec(
        stream_id="PPG_001",
        patient_id_pseudo="PAT_B",
        device_id="DEV_PPG_01",
        signal="PPG",
        patient_class="elevated",
        patient_criticality=1,
        device_criticality=1,
        base_hz=4.0,
        payload_bytes=192,
        deadline_ms=DEFAULT_DEADLINES_MS[1],
    ),
    StreamSpec(
        stream_id="RESP_001",
        patient_id_pseudo="PAT_C",
        device_id="DEV_RESP_01",
        signal="RESP",
        patient_class="stable",
        patient_criticality=0,
        device_criticality=0,
        base_hz=1.0,
        payload_bytes=128,
        deadline_ms=DEFAULT_DEADLINES_MS[0],
    ),
]


def build_multi_stream_specs(
    topology: str = "tree",
    class_mix: tuple[float, float, float] = (0.2, 0.3, 0.5),
) -> list[StreamSpec]:
    """Build realistic multi-patient stream specifications for tree/mesh runs."""
    host_count = 6 if topology == "tree" else 9
    em_frac, el_frac, _ = class_mix
    n_em = max(1, round(host_count * em_frac))
    n_el = max(1, round(host_count * el_frac))
    n_st = max(1, host_count - n_em - n_el)

    specs: list[StreamSpec] = []
    idx = 1
    for _ in range(n_em):
        specs.append(
            StreamSpec(
                stream_id=f"ECG_{idx:03d}",
                patient_id_pseudo=f"PAT_{idx:03d}",
                device_id=f"DEV_ECG_{idx:03d}",
                signal="ECG",
                patient_class="emergency",
                patient_criticality=2,
                device_criticality=2,
                base_hz=10.0,
                payload_bytes=256,
                deadline_ms=DEFAULT_DEADLINES_MS[2],
            )
        )
        idx += 1
    for _ in range(n_el):
        specs.append(
            StreamSpec(
                stream_id=f"PPG_{idx:03d}",
                patient_id_pseudo=f"PAT_{idx:03d}",
                device_id=f"DEV_PPG_{idx:03d}",
                signal="PPG",
                patient_class="elevated",
                patient_criticality=1,
                device_criticality=1,
                base_hz=5.0,
                payload_bytes=192,
                deadline_ms=DEFAULT_DEADLINES_MS[1],
            )
        )
        idx += 1
    for _ in range(n_st):
        specs.append(
            StreamSpec(
                stream_id=f"RESP_{idx:03d}",
                patient_id_pseudo=f"PAT_{idx:03d}",
                device_id=f"DEV_RESP_{idx:03d}",
                signal="RESP",
                patient_class="stable",
                patient_criticality=0,
                device_criticality=0,
                base_hz=2.0,
                payload_bytes=128,
                deadline_ms=DEFAULT_DEADLINES_MS[0],
            )
        )
        idx += 1
    return specs


def try_load_wfdb_waveforms(
    raw_dir: Path,
    duration_s: float,
    allow_download: bool = False,
) -> dict[str, tuple[np.ndarray, float]]:
    """Attempt to load MIT-BIH 100 (ECG) and BIDMC bidmc01 (PPG/RESP)."""
    waveforms: dict[str, tuple[np.ndarray, float]] = {}
    try:
        import wfdb  # type: ignore
    except ImportError:
        return waveforms

    targets = [
        ("ECG", "mitdb", "100", raw_dir / "mit_bih", 0),
        ("PPG", "bidmc", "bidmc01", raw_dir / "bidmc", 1),
        ("RESP", "bidmc", "bidmc01", raw_dir / "bidmc", 0),
    ]
    for sig_name, db_dir, rec_id, dest_dir, ch_idx in targets:
        rec_base = dest_dir / rec_id
        hea_path = dest_dir / f"{rec_id}.hea"
        if not hea_path.exists() and allow_download:
            dest_dir.mkdir(parents=True, exist_ok=True)
            try:
                wfdb.dl_database(db_dir, dl_dir=str(dest_dir), records=[rec_id])
            except Exception:
                continue
        if hea_path.exists():
            try:
                rec = wfdb.rdrecord(str(rec_base))
                fs = float(rec.fs)
                n_samples = min(int(duration_s * fs) + 1, rec.p_signal.shape[0])
                col = min(ch_idx, rec.p_signal.shape[1] - 1)
                vals = np.nan_to_num(rec.p_signal[:n_samples, col], nan=0.0)
                waveforms[sig_name] = (vals, fs)
            except Exception:
                continue
    return waveforms


def _synthetic_waveform_value(signal: str, t_sec: float, rng: np.random.Generator) -> float:
    """Generate physiological-like ECG/PPG/RESP waveform sample at time t_sec."""
    if signal == "ECG":
        # Periodic QRS-like spike + P/T wave + burst episodes
        phase = (t_sec * 1.2) % 1.0
        qrs = 1.4 * np.exp(-((phase - 0.30) / 0.025) ** 2)
        t_wave = 0.35 * np.exp(-((phase - 0.55) / 0.07) ** 2)
        p_wave = 0.18 * np.exp(-((phase - 0.14) / 0.04) ** 2)
        arrhythmia_burst = 0.45 * np.sin(2 * np.pi * 6.0 * t_sec) if (int(t_sec) % 17 in (5, 6)) else 0.0
        return float(p_wave + qrs + t_wave + arrhythmia_burst + rng.normal(0.0, 0.03))
    if signal == "PPG":
        phase = (t_sec * 1.2) % 1.0
        systolic = 0.9 * np.exp(-((phase - 0.25) / 0.09) ** 2)
        dicrotic = 0.4 * np.exp(-((phase - 0.50) / 0.12) ** 2)
        return float(0.2 + systolic + dicrotic + rng.normal(0.0, 0.02))
    # RESP: slow sinusoidal breathing
    return float(0.5 + 0.35 * np.sin(2 * np.pi * 0.25 * t_sec) + rng.normal(0.0, 0.015))


def build_trace(
    run_id: str,
    seed: int,
    duration_s: float = 30.0,
    specs: Iterable[StreamSpec] | None = None,
    deadline_scale: float = 1.0,
    raw_dir: Path | None = None,
    allow_wfdb_download: bool = False,
) -> list[StreamEvent]:
    """Build a deterministic, chronologically ordered canonical StreamEvent list."""
    rng = np.random.default_rng(seed)
    stream_specs = list(specs) if specs is not None else list(DEFAULT_STREAM_SPECS)

    wfdb_data: dict[str, tuple[np.ndarray, float]] = {}
    if raw_dir is not None:
        wfdb_data = try_load_wfdb_waveforms(raw_dir, duration_s, allow_download=allow_wfdb_download)

    raw_rows: list[tuple[float, int, int, StreamSpec, float]] = []
    for spec in stream_specs:
        step_ms = 1000.0 / spec.base_hz
        t_ms = 0.0
        while t_ms < duration_s * 1000.0 - 1e-9:
            t_sec = t_ms / 1000.0
            if spec.signal in wfdb_data:
                arr, fs = wfdb_data[spec.signal]
                idx = min(int(t_sec * fs), len(arr) - 1)
                val = float(arr[idx])
            else:
                val = _synthetic_waveform_value(spec.signal, t_sec, rng)
            raw_rows.append(
                (
                    round(t_ms, 6),
                    -spec.patient_criticality,
                    -spec.device_criticality,
                    spec,
                    val,
                )
            )
            t_ms += step_ms

    # Deterministic lexicographic chronological order (time asc, patient desc, device desc, id asc)
    raw_rows.sort(key=lambda r: (r[0], r[1], r[2], r[3].stream_id))

    events: list[StreamEvent] = []
    for seq, (t_ms, _, _, spec, val) in enumerate(raw_rows, start=1):
        events.append(
            StreamEvent(
                run_id=run_id,
                seq=seq,
                ts_gen_ns=int(round(t_ms * 1_000_000)),
                timestamp_ms=t_ms,
                patient_id_pseudo=spec.patient_id_pseudo,
                device_id=spec.device_id,
                stream_id=spec.stream_id,
                signal=spec.signal,
                value=round(val, 6),
                payload_bytes=spec.payload_bytes,
                patient_class=spec.patient_class,
                patient_criticality=spec.patient_criticality,
                device_criticality=spec.device_criticality,
                deadline_ms=round(spec.deadline_ms * deadline_scale, 3),
            )
        )
    return events


def events_to_dataframe(events: list[StreamEvent]) -> pd.DataFrame:
    """Convert canonical StreamEvent list to a pandas DataFrame."""
    return pd.DataFrame([e.to_dict() for e in events])
