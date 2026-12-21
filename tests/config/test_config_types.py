import unittest

from scaler.config.types.address import AddressConfig
from scaler.config.types.http import HTTPConfig
from scaler.config.types.worker import WorkerCapabilities, WorkerNames, format_capabilities, parse_capabilities


class TestConfigTypes(unittest.TestCase):
    """Tests for individual ConfigType helper classes."""

    def test_http_config_from_string(self) -> None:
        """Test HTTPConfig.from_string parses host:port correctly."""
        cfg = HTTPConfig.from_string("0.0.0.0:50001")
        self.assertEqual(cfg.host, "0.0.0.0")
        self.assertEqual(cfg.port, 50001)
        self.assertEqual(str(cfg), "0.0.0.0:50001")

    def test_http_config_ipv6(self) -> None:
        """Test HTTPConfig.from_string handles IPv6 addresses via rpartition."""
        cfg = HTTPConfig.from_string("::1:8080")
        self.assertEqual(cfg.port, 8080)

    def test_http_config_validation(self) -> None:
        """Test HTTPConfig.from_string raises ValueError for malformed strings."""
        with self.assertRaises(ValueError):
            HTTPConfig.from_string("no-port-here")
        with self.assertRaises(ValueError):
            HTTPConfig.from_string("0.0.0.0:notanumber")

    def test_address_config_validation(self) -> None:
        """Test AddressConfig.from_string raises ValueError for malformed strings."""
        with self.assertRaises(ValueError):
            AddressConfig.from_string("this-is-not-a-valid-address")
        with self.assertRaises(ValueError):
            AddressConfig.from_string("tcp://127.0.0.1")
        with self.assertRaises(ValueError):
            AddressConfig.from_string("badprotocol://127.0.0.1:1234")

        cfg = AddressConfig.from_string("ipc://a-valid-path")
        self.assertEqual(cfg.host, "a-valid-path")

    def test_address_config_ws(self) -> None:
        cfg = AddressConfig.from_string("ws://127.0.0.1:8765/")
        self.assertEqual(cfg.host, "127.0.0.1")
        self.assertEqual(cfg.port, 8765)
        self.assertEqual(cfg.path, "/")
        self.assertEqual(str(cfg), "ws://127.0.0.1:8765/")

    def test_address_config_ws_with_path(self) -> None:
        cfg = AddressConfig.from_string("ws://127.0.0.1:9000/ymq/v1")
        self.assertEqual(cfg.path, "/ymq/v1")
        self.assertEqual(str(cfg), "ws://127.0.0.1:9000/ymq/v1")

    def test_address_config_ws_invalid(self) -> None:
        with self.assertRaises(ValueError):
            AddressConfig.from_string("ws://127.0.0.1")

    def test_worker_names_config_value(self) -> None:
        """Test the WorkerNames ConfigType class."""
        wn = WorkerNames.from_string(" worker1 , worker2 ")
        self.assertEqual(wn.names, ["worker1", "worker2"])
        self.assertEqual(str(wn), "worker1,worker2")
        self.assertEqual(len(wn), 2)
        wn_empty = WorkerNames.from_string("")
        self.assertEqual(wn_empty.names, [])

    def test_worker_capabilities_config_value(self) -> None:
        """Test the WorkerCapabilities ConfigType class."""
        wc = WorkerCapabilities.from_string(" gpu=2, linux ")
        self.assertEqual(wc.capabilities, {"gpu": 2, "linux": -1})
        self.assertIn("gpu=2", str(wc))
        self.assertIn("linux", str(wc))

    def test_worker_capabilities_invalid_input(self) -> None:
        """Test that WorkerCapabilities raises an error for non-integer values."""
        with self.assertRaises(ValueError):
            WorkerCapabilities.from_string("gpu=two")

    def test_worker_capabilities_invalid_value_in_string(self) -> None:
        """Test that WorkerCapabilities.from_string raises a helpful ValueError for non-integer values."""
        with self.assertRaisesRegex(ValueError, "Expected an integer, but got 'MostPowerful'"):
            WorkerCapabilities.from_string("linux,cpu=MostPowerful")

    def test_worker_capabilities_empty_string(self) -> None:
        """Test that an empty capabilities string parses to no capabilities."""
        self.assertEqual(WorkerCapabilities.from_string("").capabilities, {})

    def test_worker_capabilities_single_pair(self) -> None:
        """Test that a single name=value entry parses correctly, including surrounding whitespace."""
        self.assertEqual(WorkerCapabilities.from_string("a=1").capabilities, {"a": 1})
        self.assertEqual(WorkerCapabilities.from_string(" a = 1 ").capabilities, {"a": 1})

    def test_worker_capabilities_empty_name(self) -> None:
        """Test that capability entries with an empty name are rejected."""
        for text in ["=", "=1", "a,=", "gpu,=1", "a,", ",", " ", " = 1"]:
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, "capability name cannot be an empty string"):
                    WorkerCapabilities.from_string(text)

    def test_worker_capabilities_empty_value(self) -> None:
        """Test that an explicit '=' without an integer value is rejected."""
        for text in ["a=", "a= ", "linux,a="]:
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, "Expected an integer, but got"):
                    WorkerCapabilities.from_string(text)

    def test_format_capabilities(self) -> None:
        """Test that flag capabilities are written as bare names and valued ones as name=value."""
        self.assertEqual(format_capabilities({"linux": -1, "cpu": 4}), "linux,cpu=4")
        self.assertEqual(format_capabilities({}), "")

    def test_capabilities_round_trip(self) -> None:
        """Test that parsing a formatted string gives back the same capabilities, whichever form was parsed."""
        for text in ["", "linux", "linux,cpu=4", "gpu=0", "linux=-1,cpu=4", "cpu=-2"]:
            with self.subTest(text=text):
                capabilities = parse_capabilities(text)
                self.assertEqual(parse_capabilities(format_capabilities(capabilities)), capabilities)
                self.assertEqual(
                    WorkerCapabilities.from_string(str(WorkerCapabilities(capabilities))).capabilities, capabilities
                )

    def test_worker_capabilities_str_matches_format(self) -> None:
        """Test that the config value prints the shorthand form, and an empty string when there are none."""
        self.assertEqual(str(WorkerCapabilities.from_string("linux=-1,cpu=4")), "linux,cpu=4")
        self.assertEqual(str(WorkerCapabilities()), "")

    def test_worker_capabilities_multiple_equals(self) -> None:
        """Test that only the first '=' separates name and value, so 'a=1=2' has a non-integer value."""
        with self.assertRaisesRegex(ValueError, "Expected an integer, but got '1=2'"):
            WorkerCapabilities.from_string("a=1=2")


if __name__ == "__main__":
    unittest.main()
