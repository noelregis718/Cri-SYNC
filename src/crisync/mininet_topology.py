"""Mininet + Open vSwitch topology and OVS HTB QoS configuration (Phase 2B Linux).

Run on Ubuntu 22.04 with root privileges alongside `ryu-manager`:
    sudo python3 -m crisync.mininet_topology --topology tree --regime burst
"""

from __future__ import annotations

import argparse
import subprocess
from typing import Any


def build_ovs_qos_commands(iface: str, total_rate_bps: int = 20_000_000) -> list[list[str]]:
    """Build deterministic ovs-vsctl commands for Q1 (routine), Q2 (elevated), Q3 (critical)."""
    q1_max = int(total_rate_bps * 0.40)
    q2_min = int(total_rate_bps * 0.20)
    q2_max = int(total_rate_bps * 0.75)
    q3_min = int(total_rate_bps * 0.50)
    q3_max = total_rate_bps
    return [
        [
            "ovs-vsctl",
            "--",
            "set",
            "Port",
            iface,
            "qos=@crisyncqos",
            "--",
            "--id=@crisyncqos",
            "create",
            "QoS",
            "type=linux-htb",
            f"other-config:max-rate={total_rate_bps}",
            "queues:1=@q1",
            "queues:2=@q2",
            "queues:3=@q3",
            "--",
            "--id=@q1",
            "create",
            "Queue",
            "other-config:min-rate=1000000",
            f"other-config:max-rate={q1_max}",
            "other-config:priority=3",
            "--",
            "--id=@q2",
            "create",
            "Queue",
            f"other-config:min-rate={q2_min}",
            f"other-config:max-rate={q2_max}",
            "other-config:priority=2",
            "--",
            "--id=@q3",
            "create",
            "Queue",
            f"other-config:min-rate={q3_min}",
            f"other-config:max-rate={q3_max}",
            "other-config:priority=1",
        ]
    ]


def launch_mininet_topology(topology: str = "tree", controller_ip: str = "127.0.0.1", controller_port: int = 6653) -> Any:
    """Create and start a Mininet topology connected to the Ryu OpenFlow 1.3 controller."""
    try:
        from mininet.link import TCLink  # type: ignore
        from mininet.net import Mininet  # type: ignore
        from mininet.node import OVSSwitch, RemoteController  # type: ignore
    except ImportError as exc:
        raise RuntimeError(
            "Mininet is only supported on Linux (Ubuntu 22.04) with mininet + openvswitch-switch installed."
        ) from exc

    net = Mininet(controller=RemoteController, switch=OVSSwitch, link=TCLink, autoSetMacs=True)
    net.addController("c0", ip=controller_ip, port=controller_port)

    if topology == "tree":
        s1 = net.addSwitch("s1", protocols="OpenFlow13")
        s2 = net.addSwitch("s2", protocols="OpenFlow13")
        s3 = net.addSwitch("s3", protocols="OpenFlow13")
        src = net.addHost("h1", ip="10.0.0.1/24")
        sink = net.addHost("h2", ip="10.0.0.2/24")
        net.addLink(src, s1, bw=50, delay="1ms")
        net.addLink(s1, s2, bw=20, delay="8ms", jitter="1ms")   # PATH_A
        net.addLink(s1, s3, bw=50, delay="15ms", jitter="3ms")  # PATH_B
        net.addLink(s2, s3, bw=100, delay="10ms", jitter="2ms")
        net.addLink(s3, sink, bw=100, delay="1ms")
    else:
        switches = [net.addSwitch(f"s{i}", protocols="OpenFlow13") for i in range(1, 6)]
        src = net.addHost("h1", ip="10.0.0.1/24")
        sink = net.addHost("h2", ip="10.0.0.2/24")
        net.addLink(src, switches[0], bw=50, delay="1ms")
        net.addLink(switches[0], switches[1], bw=20, delay="8ms")
        net.addLink(switches[0], switches[2], bw=50, delay="15ms")
        net.addLink(switches[0], switches[3], bw=100, delay="24ms")
        net.addLink(switches[1], switches[4], bw=20, delay="4ms")
        net.addLink(switches[2], switches[4], bw=50, delay="4ms")
        net.addLink(switches[3], switches[4], bw=100, delay="4ms")
        net.addLink(switches[4], sink, bw=100, delay="1ms")

    net.start()
    for sw in net.switches:
        for intf in sw.intfList():
            if intf.name != "lo" and "-" in intf.name:
                for cmd in build_ovs_qos_commands(intf.name):
                    subprocess.run(cmd, check=False)
    return net


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="CriSync-SDN Mininet/OVS Launcher (Linux)")
    parser.add_argument("--topology", choices=["tree", "mesh"], default="tree")
    args = parser.parse_args()
    network = launch_mininet_topology(topology=args.topology)
    print(f"Mininet {args.topology} topology started. Press Enter to stop...")
    try:
        input()
    finally:
        network.stop()
