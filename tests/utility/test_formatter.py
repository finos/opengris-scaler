import unittest

from scaler.protocol.capnp import UnitCounts
from scaler.utility.formatter import format_bytes, format_microseconds, format_unit_counts


def _received(**counts: int) -> UnitCounts:
    """Unit counts as the monitor receives them: decoded from the wire, not built in memory."""
    return UnitCounts.from_bytes(UnitCounts(**counts).to_bytes())


class TestFormatBytes(unittest.TestCase):
    def test_each_unit(self) -> None:
        self.assertEqual(format_bytes(0), "0B")
        self.assertEqual(format_bytes(1023), "1023B")
        self.assertEqual(format_bytes(1536), "1K")
        self.assertEqual(format_bytes(1.5 * 1024**2), "1.5M")
        self.assertEqual(format_bytes(1024**3), "1.0G")
        self.assertEqual(format_bytes(1024**4), "1.0T")

    def test_a_pebibyte_or_more_stays_in_tebibytes(self) -> None:
        self.assertEqual(format_bytes(1024**5), "1024.0T")


class TestFormatMicroseconds(unittest.TestCase):
    def test_each_unit(self) -> None:
        self.assertEqual(format_microseconds(500), "0.5ms")
        self.assertEqual(format_microseconds(2_500), "2ms")
        self.assertEqual(format_microseconds(999_999_999), "999s")

    def test_a_thousand_seconds_or_more_stays_in_seconds(self) -> None:
        self.assertEqual(format_microseconds(5_000_000_000), "5000s")


class TestFormatUnitCounts(unittest.TestCase):
    def test_names_the_non_zero_states_in_lifecycle_order(self) -> None:
        """Zero states are left out, so a steady fleet reads as one state."""
        self.assertEqual(format_unit_counts(_received(active=4)), "4 active")
        self.assertEqual(
            format_unit_counts(_received(creating=5, pending=1, active=2, draining=3, abandoned=6, stopping=4)),
            "5 creating, 1 pending, 2 active, 3 draining, 6 abandoned, 4 stopping",
        )

    def test_reads_none_when_every_state_is_zero(self) -> None:
        self.assertEqual(format_unit_counts(_received()), "none")
