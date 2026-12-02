import unittest

from scaler.protocol.capnp import UnitCounts
from scaler.utility.formatter import format_unit_counts


def _received(**counts: int) -> UnitCounts:
    """Unit counts as the monitor receives them: decoded from the wire, not built in memory."""
    return UnitCounts.from_bytes(UnitCounts(**counts).to_bytes())


class TestFormatUnitCounts(unittest.TestCase):
    def test_names_the_non_zero_states_in_lifecycle_order(self) -> None:
        """Zero states are left out, so a steady fleet reads as one state."""
        self.assertEqual(format_unit_counts(_received(active=4)), "4 active")
        self.assertEqual(
            format_unit_counts(_received(pending=1, active=2, draining=3, stopping=4)),
            "1 pending, 2 active, 3 draining, 4 stopping",
        )

    def test_reads_none_when_every_state_is_zero(self) -> None:
        self.assertEqual(format_unit_counts(_received()), "none")
