"""
This MITM drops a % of packets
"""

import random
from typing import Optional, Set, Tuple

from tests.cpp.ymq.py_mitm.mitm_types import IP, MITM, TCP, MITMInterface, TCPConnection


class RandomlyDropPacketsMITM(MITM):
    def __init__(self, drop_percentage: str) -> None:
        self._drop_percentage = float(drop_percentage)
        self._dropped_segments: Set[Tuple[int, int]] = set()

    def proxy(
        self,
        interface: MITMInterface,
        pkt: IP,
        sender: TCPConnection,
        client_conn: Optional[TCPConnection],
        server_conn: TCPConnection,
    ) -> bool:
        # never the same segment twice: TCP doubles its wait at each loss, so repeats can outlast the test's time limit
        segment = (sender.remote_port, pkt[TCP].seq)
        if segment not in self._dropped_segments and random.random() < self._drop_percentage:
            self._dropped_segments.add(segment)
            return False

        if sender == client_conn or client_conn is None:
            interface.send(server_conn.rewrite(pkt))
        elif sender == server_conn:
            interface.send(client_conn.rewrite(pkt))
        return True
