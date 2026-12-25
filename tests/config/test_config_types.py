import dataclasses
import pickle
import unittest

from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.config.types.http import HTTPConfig
from scaler.config.types.worker import WorkerNames
from scaler.utility.capability import capabilities_to_list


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
        with self.assertRaisesRegex(ValueError, "type tcp should have `port`"):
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

    def test_capabilities_to_list_sorts_mutable_and_frozen_sets(self) -> None:
        names = {"linux", "gpu", "cpu"}
        self.assertEqual(capabilities_to_list(names), ["cpu", "gpu", "linux"])
        self.assertEqual(capabilities_to_list(frozenset(names)), ["cpu", "gpu", "linux"])

    def test_capabilities_config_round_trip(self) -> None:
        parsed = CapabilitiesConfig.from_string(" linux, GPU_1-v2.0,linux ")
        self.assertEqual(parsed.capabilities, {"GPU_1-v2.0", "linux"})
        self.assertEqual(str(parsed), "GPU_1-v2.0,linux")
        self.assertEqual(CapabilitiesConfig.from_string(str(parsed)), parsed)
        self.assertEqual(str(CapabilitiesConfig()), "")
        self.assertEqual(CapabilitiesConfig.from_string("").capabilities, set())

    def test_capabilities_config_is_immutable_across_pickling(self) -> None:
        names = {"gpu"}
        config = CapabilitiesConfig.from_set(names)
        names.clear()
        for value in (config, pickle.loads(pickle.dumps(config))):
            self.assertEqual(value.capabilities, {"gpu"})
            self.assertIsInstance(value.capabilities, frozenset)
            with self.assertRaises(dataclasses.FrozenInstanceError):
                setattr(value, "capabilities", frozenset())

    def test_capabilities_config_accepts_frozen_sets_and_key_views(self) -> None:
        for names in (frozenset({"gpu"}), {"gpu": 1}.keys()):
            with self.subTest(names=names):
                config = CapabilitiesConfig.from_set(names)
                self.assertIsInstance(config.capabilities, frozenset)
                self.assertEqual(config.capabilities, {"gpu"})

    def test_capabilities_config_requires_a_set_of_strings(self) -> None:
        empty_mapping: dict[str, int] = {}
        for value in (empty_mapping, {"gpu": 1}, "", "gpu", ["gpu"], {1}, {1: "gpu"}.keys()):
            with self.subTest(value=value), self.assertRaises(TypeError):
                CapabilitiesConfig.from_set(value)  # type: ignore[arg-type]

    def test_capabilities_config_constructor_requires_valid_frozen_names(self) -> None:
        self.assertEqual(CapabilitiesConfig(frozenset({"gpu"})), CapabilitiesConfig.from_set({"gpu"}))
        for value in ({"gpu"}, {"gpu": 1}, "gpu", ["gpu"], frozenset({1})):
            with self.subTest(value=value), self.assertRaises(TypeError):
                CapabilitiesConfig(value)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            CapabilitiesConfig(frozenset({"gpu=1"}))

    def test_capabilities_config_rejects_invalid_names(self) -> None:
        for name in ("", " gpu", "gpu,linux", "gpu=1", "a b", "gπu", "a/b", "gpu\n"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "Invalid capability name"):
                CapabilitiesConfig.from_set({name})

        for text in (" ", ",gpu", "gpu,", "a,,b", "gpu=1", "linux,=", "a b", "gπu"):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "Invalid capability name"):
                CapabilitiesConfig.from_string(text)


if __name__ == "__main__":
    unittest.main()
