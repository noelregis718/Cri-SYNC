"""Ryu OpenFlow 1.3 controller application for CriSync-SDN (Phase 2B Linux).

Launch on Ubuntu 22.04 with Ryu 4.34:
    ryu-manager --observe-links src/crisync/ryu_crisync.py

Also provides `OpenFlowRulePlan` and `build_openflow_rule_plan` so path/queue
mapping logic is verifiable on Windows without a live Ryu/OVS runtime.
"""

from __future__ import annotations

from dataclasses import dataclass

from crisync.crisync_policy import CriSyncController
from crisync.schemas import ControlDecision, PathWindow

OVS_QUEUE_IDS = {"Q1": 1, "Q2": 2, "Q3": 3}

# Example switch-to-switch out-port map for a 3-OVS tree/mesh testbed
DEFAULT_PATH_OUTPORTS = {
    "PATH_A": {1: 2, 2: 2, 3: 1},
    "PATH_B": {1: 3, 2: 2, 3: 1},
    "PATH_C": {1: 4, 3: 2},
}


@dataclass(frozen=True)
class OpenFlowRulePlan:
    dpid: int
    priority: int
    match_udp_dst: int
    out_port: int
    queue_id: int
    action_label: str


def build_openflow_rule_plan(
    decision: ControlDecision,
    udp_port_by_stream: dict[str, int],
    path_outports: dict[str, dict[int, int]] | None = None,
) -> list[OpenFlowRulePlan]:
    """Translate a CriSync ControlDecision into OpenFlow 1.3 SetQueue+Output rules."""
    port_map = (path_outports or DEFAULT_PATH_OUTPORTS).get(decision.path_id, {})
    dst_port = udp_port_by_stream.get(decision.stream_id, 5001)
    q_id = OVS_QUEUE_IDS.get(decision.queue, 1)
    prio = 300 if q_id == 3 else (200 if q_id == 2 else 100)

    plans: list[OpenFlowRulePlan] = []
    for dpid, out_port in port_map.items():
        plans.append(
            OpenFlowRulePlan(
                dpid=dpid,
                priority=prio,
                match_udp_dst=dst_port,
                out_port=out_port,
                queue_id=q_id,
                action_label=decision.action,
            )
        )
    return plans


# Ryu runtime binding (loaded only when `ryu` is installed in Linux Phase 2B)
try:
    from ryu.base import app_manager  # type: ignore
    from ryu.controller import ofp_event  # type: ignore
    from ryu.controller.handler import CONFIG_DISPATCHER, MAIN_DISPATCHER, set_ev_cls  # type: ignore
    from ryu.lib import hub  # type: ignore
    from ryu.ofproto import ofproto_v1_3  # type: ignore

    RYU_AVAILABLE = True
except ImportError:
    RYU_AVAILABLE = False


if RYU_AVAILABLE:

    class CriSyncRyuApp(app_manager.RyuApp):  # type: ignore[misc]
        """OpenFlow 1.3 controller enforcing CriSync-SDN path + OVS queue actions."""

        OFP_VERSIONS = [ofproto_v1_3.OFP_VERSION]

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.datapaths = {}
            self.controller = CriSyncController(policy="CS_CRISYNC_SDN")
            self.port_stats = {}
            self.monitor_thread = hub.spawn(self._monitor_loop)

        @set_ev_cls(ofp_event.EventOFPStateChange, [MAIN_DISPATCHER, CONFIG_DISPATCHER])
        def _state_change_handler(self, ev):
            dp = ev.datapath
            if ev.state == MAIN_DISPATCHER:
                self.datapaths[dp.id] = dp
            elif dp.id in self.datapaths:
                del self.datapaths[dp.id]

        @set_ev_cls(ofp_event.EventOFPSwitchFeatures, CONFIG_DISPATCHER)
        def switch_features_handler(self, ev):
            dp = ev.msg.datapath
            parser = dp.ofproto_parser
            ofp = dp.ofproto
            match = parser.OFPMatch()
            actions = [parser.OFPActionOutput(ofp.OFPP_CONTROLLER, ofp.OFPCML_NO_BUFFER)]
            inst = [parser.OFPInstructionActions(ofp.OFPIT_APPLY_ACTIONS, actions)]
            dp.send_msg(parser.OFPFlowMod(datapath=dp, priority=0, match=match, instructions=inst))

        def _monitor_loop(self):
            while True:
                for dp in list(self.datapaths.values()):
                    parser = dp.ofproto_parser
                    dp.send_msg(parser.OFPPortStatsRequest(dp, 0, dp.ofproto.OFPP_ANY))
                    dp.send_msg(parser.OFPEchoRequest(dp, data=b"crisync-rtt"))
                hub.sleep(1.0)

        @set_ev_cls(ofp_event.EventOFPPortStatsReply, MAIN_DISPATCHER)
        def _port_stats_reply_handler(self, ev):
            dpid = ev.msg.datapath.id
            self.port_stats[dpid] = [
                {
                    "port_no": stat.port_no,
                    "tx_bytes": stat.tx_bytes,
                    "tx_dropped": stat.tx_dropped,
                    "tx_errors": stat.tx_errors,
                }
                for stat in ev.msg.body
            ]

        def install_crisync_flow(self, dp, rule: OpenFlowRulePlan):
            parser = dp.ofproto_parser
            ofp = dp.ofproto
            match = parser.OFPMatch(eth_type=0x0800, ip_proto=17, udp_dst=rule.match_udp_dst)
            actions = [
                parser.OFPActionSetQueue(rule.queue_id),
                parser.OFPActionOutput(rule.out_port),
            ]
            inst = [parser.OFPInstructionActions(ofp.OFPIT_APPLY_ACTIONS, actions)]
            mod = parser.OFPFlowMod(
                datapath=dp,
                priority=rule.priority,
                match=match,
                instructions=inst,
                hard_timeout=5,
            )
            dp.send_msg(mod)
            dp.send_msg(parser.OFPBarrierRequest(dp))
