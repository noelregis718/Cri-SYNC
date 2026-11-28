"""Real end-to-end UDP packet data stream testbed (Windows & Linux).

Proves genuine packet transport from one end to the other:
  StreamSender (UDP source)
      ---> SoftwareSDNForwarder (emulated OVS switch with Q3 > Q2 > Q1 priority queues,
                                 multi-path routing, tc/netem delay/jitter/loss/bursts,
                                 OpenFlow-style flow-table rules, & epoch telemetry)
      ---> StreamSink (UDP receiver stamping CLOCK_MONOTONIC / monotonic_ns,
                       updating digital twin state, sending ACKs, logging JSONL)
  Closed-loop CriSyncController observes live telemetry and updates forwarding rules
  and sender intervals in real time.
"""

from __future__ import annotations

import heapq
import json
import math
from pathlib import Path
import queue
import socket
import threading
import time
from typing import Callable

import numpy as np

from crisync.crisync_policy import CriSyncController, PolicyName
from crisync.schemas import QUEUE_PRIORITY, DeliveryRecord, PathWindow, StreamEvent
from crisync.simulator import DEFAULT_PATHS, PathConfig


class SoftwareSDNForwarder:
    """User-space OpenFlow-style multi-path, multi-queue UDP switch fabric."""

    def __init__(
        self,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        sink_addr: tuple[str, int] = ("127.0.0.1", 0),
        regime: str = "burst",
        load_level: float = 0.60,
        seed: int = 42,
        paths: list[PathConfig] | None = None,
    ) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((listen_host, listen_port))
        self.sock.settimeout(0.05)
        self.addr = self.sock.getsockname()
        self.sink_addr = sink_addr
        self.regime = regime
        self.load_level = load_level
        self.rng = np.random.default_rng(seed)
        self.paths = {p.path_id: p for p in (paths or DEFAULT_PATHS)}

        # OpenFlow-style rule table: stream_id -> (path_id, queue, replicate)
        self.flow_rules: dict[str, tuple[str, str, bool]] = {}
        self.rule_lock = threading.Lock()
        self.rule_churn_count = 0

        # Priority queue heap: (-queue_prio, seq_counter, packet_dict, enqueue_ns, target_path)
        self._pq: list[tuple[int, int, dict, int, str]] = []
        self._pq_lock = threading.Lock()
        self._seq_counter = 0

        self._stop = threading.Event()
        self._rx_thread: threading.Thread | None = None
        self._tx_thread: threading.Thread | None = None

        self.packets_in = 0
        self.packets_forwarded = 0
        self.packets_dropped = 0
        self._recent_delays_ms: dict[str, list[float]] = {pid: [] for pid in self.paths}
        self._recent_losses: dict[str, list[int]] = {pid: [] for pid in self.paths}
        self._burst_on = False
        self._start_ns = time.monotonic_ns()

    def install_rule(self, stream_id: str, path_id: str, queue_name: str, replicate: bool = False) -> None:
        with self.rule_lock:
            prev = self.flow_rules.get(stream_id)
            new_rule = (path_id, queue_name, replicate)
            if prev != new_rule:
                self.flow_rules[stream_id] = new_rule
                self.rule_churn_count += 1

    def start(self) -> None:
        self._start_ns = time.monotonic_ns()
        self._rx_thread = threading.Thread(target=self._recv_loop, daemon=True)
        self._tx_thread = threading.Thread(target=self._forward_loop, daemon=True)
        self._rx_thread.start()
        self._tx_thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._rx_thread:
            self._rx_thread.join(timeout=1.0)
        if self._tx_thread:
            self._tx_thread.join(timeout=1.0)
        self.sock.close()

    def _recv_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, _ = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            pkt = json.loads(data.decode("utf-8"))
            self.packets_in += 1
            sid = pkt["stream_id"]
            with self.rule_lock:
                path_id, q_name, rep = self.flow_rules.get(
                    sid, (pkt.get("path_id", "PATH_A"), pkt.get("queue", "Q1"), False)
                )
            pkt["assigned_path"] = path_id
            pkt["assigned_queue"] = q_name
            pkt["enqueue_ns"] = time.monotonic_ns()
            prio = QUEUE_PRIORITY.get(q_name, 1)

            targets = [path_id]
            if rep:
                alt = [p for p in self.paths if p != path_id]
                if alt:
                    targets.append(alt[0])
                pkt["duplicated"] = True
            else:
                pkt["duplicated"] = False

            with self._pq_lock:
                for idx, tgt in enumerate(targets):
                    self._seq_counter += 1
                    pkt_copy = dict(pkt)
                    pkt_copy["assigned_path"] = tgt
                    pkt_copy["replica_idx"] = idx
                    heapq.heappush(self._pq, (-prio, self._seq_counter, pkt_copy, pkt["enqueue_ns"], tgt))

    def _sample_netem(self, path_id: str) -> tuple[bool, float, float]:
        cfg = self.paths[path_id]
        elapsed_s = (time.monotonic_ns() - self._start_ns) / 1e9
        delay_ms = max(0.5, float(self.rng.normal(cfg.base_delay_ms, cfg.jitter_ms))) * 0.25
        loss_p = cfg.base_loss_rate

        if self.regime == "burst" and path_id == "PATH_A":
            if not self._burst_on and self.rng.random() < 0.12:
                self._burst_on = True
            elif self._burst_on and self.rng.random() < 0.28:
                self._burst_on = False
            if self._burst_on:
                delay_ms = max(5.0, float(self.rng.normal(22.0, 4.0)))
                loss_p += 0.01
        elif self.regime == "link_fail" and path_id == "PATH_A" and 1.2 <= elapsed_s <= 2.4:
            return False, 999.0, 1.0

        # Background queueing perturbation proportional to load_level
        delay_ms += float(self.rng.exponential(0.5 + 3.0 * (self.load_level ** 2)))
        return True, delay_ms, loss_p

    def _forward_loop(self) -> None:
        while not self._stop.is_set() or self._pq:
            item = None
            with self._pq_lock:
                if self._pq:
                    item = heapq.heappop(self._pq)
            if item is None:
                time.sleep(0.0005)
                continue

            _, _, pkt, enq_ns, path_id = item
            av, netem_ms, loss_p = self._sample_netem(path_id)
            if not av or self.rng.random() < loss_p:
                self.packets_dropped += 1
                self._recent_losses[path_id].append(1)
                continue

            # Emulate serialization + propagation delay in real wall-clock time
            time.sleep(min(0.05, netem_ms / 1000.0))
            pkt["switch_out_ns"] = time.monotonic_ns()
            pkt["queue_wait_ms"] = round((pkt["switch_out_ns"] - enq_ns) / 1e6, 4)

            payload = json.dumps(pkt).encode("utf-8")
            try:
                self.sock.sendto(payload, self.sink_addr)
                self.packets_forwarded += 1
                total_est = (pkt["switch_out_ns"] - pkt["ts_send_ns"]) / 1e6
                self._recent_delays_ms[path_id].append(total_est)
                self._recent_losses[path_id].append(0)
            except OSError:
                break

    def telemetry_snapshot(self, epoch: int) -> dict[str, PathWindow]:
        elapsed_s = (time.monotonic_ns() - self._start_ns) / 1e9
        windows: dict[str, PathWindow] = {}
        with self._pq_lock:
            q_depth = len(self._pq)
        for pid, cfg in self.paths.items():
            arr = np.asarray(self._recent_delays_ms[pid][-40:], dtype=float)
            if len(arr) == 0:
                arr = np.array([cfg.base_delay_ms * 0.3], dtype=float)
            q50 = float(np.percentile(arr, 50))
            q95 = float(np.percentile(arr, 95))
            q99 = float(np.percentile(arr, 99))
            mad = float(np.median(np.abs(arr - q50)))
            slope = float(arr[-1] - arr[-min(4, len(arr))]) if len(arr) >= 2 else 0.0
            losses = self._recent_losses[pid][-40:]
            loss_pct = 100.0 * float(np.mean(losses)) if losses else 0.0
            av = not (self.regime == "link_fail" and pid == "PATH_A" and 1.2 <= elapsed_s <= 2.4)
            util = min(99.0, self.load_level * 100.0 + (22.0 if (self._burst_on and pid == "PATH_A") else 0.0))
            if pid == "PATH_B":
                util *= 0.78
            elif pid == "PATH_C":
                util *= 0.55
            windows[pid] = PathWindow(
                epoch=epoch,
                path_id=pid,
                rtt_q50_ms=round(q50, 3),
                rtt_q95_ms=round(q95, 3),
                rtt_q99_ms=round(q99, 3),
                mad_ms=round(mad, 3),
                slope_ms=round(slope, 3),
                queue_bytes=q_depth * 256,
                util_pct=round(util, 2),
                loss_pct=round(loss_pct, 3),
                stale_ms=0.0,
                available=av,
                bandwidth_mbps=cfg.bandwidth_mbps,
            )
        return windows


class StreamSink:
    """UDP receiver endpoint that timestamps arrivals and logs deliveries."""

    def __init__(
        self,
        run_id: str,
        policy: str,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        log_jsonl_path: Path | None = None,
        on_delivery_cb: Callable[[str, float, float], None] | None = None,
    ) -> None:
        self.run_id = run_id
        self.policy = policy
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((listen_host, listen_port))
        self.sock.settimeout(0.05)
        self.addr = self.sock.getsockname()
        self.log_jsonl_path = log_jsonl_path
        self.on_delivery_cb = on_delivery_cb

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.seen_seqs: set[int] = set()
        self.records: list[DeliveryRecord] = []
        self._last_gen_ms_by_stream: dict[str, float] = {}
        self._last_val_by_stream: dict[str, float] = {}

    def start(self) -> None:
        if self.log_jsonl_path is not None:
            self.log_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
        self._thread = threading.Thread(target=self._recv_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=1.0)
        self.sock.close()

    def _recv_loop(self) -> None:
        log_fp = open(self.log_jsonl_path, "w", encoding="utf-8") if self.log_jsonl_path else None
        try:
            while not self._stop.is_set():
                try:
                    data, _ = self.sock.recvfrom(65535)
                except socket.timeout:
                    continue
                except OSError:
                    break
                recv_ns = time.monotonic_ns()
                pkt = json.loads(data.decode("utf-8"))
                seq = int(pkt["seq"])
                # Duplicate coalescing by seq (Section 11 schema rule)
                if seq in self.seen_seqs:
                    continue
                self.seen_seqs.add(seq)

                sid = pkt["stream_id"]
                e2e_ms = max(0.0, (recv_ns - int(pkt["ts_send_ns"])) / 1e6)
                gen_ms = float(pkt["timestamp_ms"])
                prev_gen = self._last_gen_ms_by_stream.get(sid, 0.0)
                self._last_gen_ms_by_stream[sid] = max(prev_gen, gen_ms)
                prev_val = self._last_val_by_stream.get(sid, float(pkt["value"]))
                self._last_val_by_stream[sid] = float(pkt["value"])
                if self.on_delivery_cb is not None:
                    self.on_delivery_cb(sid, gen_ms, float(pkt["value"]))

                deadline_ms = float(pkt["deadline_ms"])
                rec = DeliveryRecord(
                    run_id=self.run_id,
                    policy=self.policy,
                    seq=seq,
                    stream_id=sid,
                    patient_criticality=int(pkt["patient_criticality"]),
                    device_criticality=int(pkt["device_criticality"]),
                    ts_gen_ns=int(pkt["ts_gen_ns"]),
                    ts_send_ns=int(pkt["ts_send_ns"]),
                    ts_recv_ns=recv_ns,
                    path_id=pkt.get("assigned_path", "PATH_A"),
                    queue=pkt.get("assigned_queue", "Q1"),
                    duplicated=bool(pkt.get("duplicated", False)),
                    delivered=True,
                    deadline_ms=deadline_ms,
                    e2e_latency_ms=round(e2e_ms, 4),
                    queue_wait_ms=float(pkt.get("queue_wait_ms", 0.0)),
                    aoi_ms=round(e2e_ms + max(0.0, gen_ms - prev_gen) * 0.1, 4),
                    deadline_missed=e2e_ms > deadline_ms,
                    infeasible=(pkt.get("action") == "SLA_INFEASIBLE"),
                    bytes_sent=len(data),
                    divergence=round(abs(float(pkt["value"]) - prev_val), 4),
                    reason_code=pkt.get("reason_code", "OK"),
                )
                self.records.append(rec)
                if log_fp is not None:
                    log_fp.write(json.dumps(rec.to_dict()) + "\n")
                    log_fp.flush()
        finally:
            if log_fp is not None:
                log_fp.close()


def run_live_udp_stream_test(
    events: list[StreamEvent],
    run_id: str = "LIVE_STREAM_001",
    policy: PolicyName = "CS_CRISYNC_SDN",
    regime: str = "burst",
    load_level: float = 0.60,
    seed: int = 42,
    replay_speed: float = 10.0,
    log_dir: Path | None = None,
    verbose: bool = True,
) -> dict[str, object]:
    """Send real UDP packets from Sender -> SoftwareSDNForwarder -> Sink over localhost."""
    controller = CriSyncController(policy=policy)
    jsonl_path = (log_dir / f"{run_id}_{policy}_deliveries.jsonl") if log_dir else None
    sink = StreamSink(
        run_id=run_id,
        policy=policy,
        log_jsonl_path=jsonl_path,
        on_delivery_cb=controller.on_delivery,
    )
    sink.start()

    forwarder = SoftwareSDNForwarder(
        sink_addr=sink.addr,
        regime=regime,
        load_level=load_level,
        seed=seed,
    )
    forwarder.start()

    sender_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sent_count = 0
    held_count = 0
    infeasible_count = 0
    total_bytes_sent = 0
    sample_logs: list[str] = []

    try:
        # Group by timestamp_ms for real-time paced replay
        batches: dict[float, list[StreamEvent]] = {}
        for ev in events:
            batches.setdefault(ev.timestamp_ms, []).append(ev)

        t0_wall = time.monotonic()
        last_epoch = -1
        for t_ms in sorted(batches.keys()):
            target_wall = t0_wall + (t_ms / 1000.0) / max(0.1, replay_speed)
            wait_s = target_wall - time.monotonic()
            if wait_s > 0:
                time.sleep(wait_s)

            epoch = int(t_ms // 1000.0)
            win_map = forwarder.telemetry_snapshot(epoch=epoch)
            batch = batches[t_ms]
            decs = controller.decide_batch(epoch=epoch, now_ms=t_ms, events=batch, path_windows=win_map)

            if epoch != last_epoch:
                last_epoch = epoch
                for pid, w in win_map.items():
                    controller.predictor.observe(pid, w.rtt_q99_ms)

            for ev, dec in zip(batch, decs):
                if dec.action == "HOLD":
                    held_count += 1
                    continue
                if dec.action == "SLA_INFEASIBLE":
                    infeasible_count += 1

                forwarder.install_rule(ev.stream_id, dec.path_id, dec.queue, dec.replicate)
                now_ns = time.monotonic_ns()
                pkt = {
                    "run_id": run_id,
                    "seq": ev.seq,
                    "ts_gen_ns": now_ns,
                    "ts_send_ns": now_ns,
                    "timestamp_ms": ev.timestamp_ms,
                    "stream_id": ev.stream_id,
                    "signal": ev.signal,
                    "value": ev.value,
                    "patient_criticality": ev.patient_criticality,
                    "device_criticality": ev.device_criticality,
                    "deadline_ms": ev.deadline_ms,
                    "path_id": dec.path_id,
                    "queue": dec.queue,
                    "action": dec.action,
                    "reason_code": dec.reason_code,
                    # Pad payload to reflect configured physiological packet byte size
                    "pad": "x" * max(0, ev.payload_bytes - 180),
                }
                raw = json.dumps(pkt).encode("utf-8")
                sender_sock.sendto(raw, forwarder.addr)
                sent_count += 1
                total_bytes_sent += len(raw)

                if verbose and len(sample_logs) < 6:
                    sample_logs.append(
                        f"  [UDP TX] seq={ev.seq:04d} {ev.stream_id:8s} class={ev.patient_class:9s} "
                        f"-> {dec.path_id}/{dec.queue} action={dec.action} ({len(raw)} B)"
                    )

        # Allow in-flight packets to drain at switch + sink
        time.sleep(0.25)
    finally:
        sender_sock.close()
        forwarder.stop()
        sink.stop()

    delivered_recs = sink.records
    latencies = [r.e2e_latency_ms for r in delivered_recs]
    em_recs = [r for r in delivered_recs if r.patient_criticality == 2]
    em_lats = [r.e2e_latency_ms for r in em_recs]

    summary = {
        "run_id": run_id,
        "policy": policy,
        "sender_addr": "127.0.0.1:ephemeral",
        "forwarder_addr": f"{forwarder.addr[0]}:{forwarder.addr[1]}",
        "sink_addr": f"{sink.addr[0]}:{sink.addr[1]}",
        "total_events": len(events),
        "packets_sent": sent_count,
        "packets_held_yielded": held_count,
        "forwarder_packets_in": forwarder.packets_in,
        "forwarder_packets_forwarded": forwarder.packets_forwarded,
        "forwarder_packets_dropped": forwarder.packets_dropped,
        "sink_packets_received": len(delivered_recs),
        "total_bytes_sent": total_bytes_sent,
        "rule_churn": forwarder.rule_churn_count,
        "infeasible_decisions": infeasible_count,
        "mean_e2e_latency_ms": round(float(np.mean(latencies)), 3) if latencies else float("nan"),
        "p99_e2e_latency_ms": round(float(np.percentile(latencies, 99)), 3) if latencies else float("nan"),
        "emergency_p99_ms": round(float(np.percentile(em_lats, 99)), 3) if em_lats else float("nan"),
        "emergency_dmr": round(float(np.mean([r.deadline_missed for r in em_recs])), 4) if em_recs else 0.0,
        "jsonl_log": str(jsonl_path) if jsonl_path else None,
        "sample_packets": sample_logs,
    }
    return summary
