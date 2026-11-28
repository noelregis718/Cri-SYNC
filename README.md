# CriSync-SDN

**Criticality- and Risk-Aware Interval-Adaptive Synchronization with Yield-Aware Network Control for Software-Defined Healthcare IoT**

## One-Command Terminal Execution

Run the entire pipeline (trace factory → quantile delay predictor calibration → live end-to-end UDP packet data-stream test → multi-seed policy comparison across `B0`–`B5` + `CriSync-SDN` + ablations → paired statistics & figures):

```powershell
.\crisync.bat
```

Or with explicit Python invocation / options:

```powershell
# Fast smoke pipeline (live UDP stream + paired multi-seed matrix + analysis)
.\.venv\Scripts\python.exe run_crisync.py

# Test ONLY the live end-to-end UDP data stream (Sender -> SoftwareSDNForwarder -> Sink)
.\.venv\Scripts\python.exe run_crisync.py --stream-only

# Download real MIT-BIH (100) & BIDMC (bidmc01) PhysioNet records and run full matrix
.\.venv\Scripts\python.exe run_crisync.py --wfdb-download --mode full
```

## Architecture

- `src/crisync/schemas.py` — Canonical `StreamEvent`, `PathWindow`, `ControlDecision`, `DeliveryRecord`, and `RunManifest` schemas.
- `src/crisync/trace_builder.py` — MIT-BIH / BIDMC (`wfdb`) and seeded physiological trace builder.
- `src/crisync/delay_quantiles.py` — Rolling P95/P99 baseline + conformal-calibrated `GradientBoostingRegressor(loss="quantile")` with chronological train/cal/test splits.
- `src/crisync/crisync_policy.py` — Strict lexicographic urgency (`patient > device > -slack > divergence`), adaptive interval law, two-stage action choice, deterministic safety shield (`SLA_INFEASIBLE`), baselines `B0`–`B5`, and ablations.
- `src/crisync/simulator.py` — Discrete-event multi-path/multi-queue simulator (`stable`, `burst`, `jitter_loss`, `link_fail`).
- `src/crisync/stream_transport.py` — Real localhost UDP end-to-end data stream (`StreamSender` → `SoftwareSDNForwarder` with `Q3>Q2>Q1` priority queues → `StreamSink` with `monotonic_ns` timestamps and JSONL logs).
- `src/crisync/ryu_crisync.py` & `src/crisync/mininet_topology.py` — Phase 2B Linux/Ubuntu OpenFlow 1.3 Ryu controller and Mininet/OVS HTB QoS topology launcher (`scripts/run_mininet_linux.sh`).
- `src/crisync/run_matrix.py` & `src/crisync/analyze_results.py` — Paired multi-seed runner, bootstrap 95% CIs, Wilcoxon + Holm correction, Cliff's delta, and plots.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest -v
```
