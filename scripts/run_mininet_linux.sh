#!/usr/bin/env bash
set -euo pipefail

# Phase 2B Ubuntu 22.04 LTS Runner (Mininet + OVS + Ryu 4.34)
# Usage: sudo bash scripts/run_mininet_linux.sh [tree|mesh]

TOPO="${1:-tree}"
export PYTHONPATH="$(pwd)/src:${PYTHONPATH:-}"

echo "[1/3] Starting Ryu OpenFlow 1.3 CriSync controller..."
ryu-manager --observe-links src/crisync/ryu_crisync.py &
RYU_PID=$!
trap 'kill ${RYU_PID} 2>/dev/null || true' EXIT

sleep 2
echo "[2/3] Launching Mininet + Open vSwitch (${TOPO}) topology with HTB queues..."
python3 -m crisync.mininet_topology --topology "${TOPO}"
