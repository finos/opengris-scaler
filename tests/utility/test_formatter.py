import unittest

from scaler.utility.formatter import format_bytes, format_microseconds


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
