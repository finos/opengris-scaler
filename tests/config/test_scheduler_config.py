import unittest
from typing import Any, Dict, List, Tuple
from unittest.mock import mock_open, patch

from scaler.config.section.scheduler import SchedulerConfig
from scaler.config.types.address import AddressConfig


def _config(**overrides: Any) -> SchedulerConfig:
    kwargs: Dict[str, Any] = dict(
        bind_address=AddressConfig.from_string("tcp://127.0.0.1:0"),
        object_storage_address=AddressConfig.from_string("tcp://127.0.0.1:0"),
    )
    kwargs.update(overrides)
    return SchedulerConfig(**kwargs)


class TestSchedulerConfigValidation(unittest.TestCase):
    def test_negative_load_balance_interval_seconds_disables_balancing(self) -> None:
        # create_async_loop_routine treats a negative interval as "disabled"; the config must accept it so
        # a user can turn load balancing off, rather than crash the scheduler at startup (which then only
        # surfaces to clients as an opaque connection error).
        self.assertEqual(_config(load_balance_interval_seconds=-1).load_balance_interval_seconds, -1)

    def test_zero_load_balance_interval_seconds_rejected(self) -> None:
        # Zero would busy-loop the balancer; a user disabling it means a negative value.
        with self.assertRaises(ValueError):
            _config(load_balance_interval_seconds=0)

    def test_positive_load_balance_interval_seconds_accepted(self) -> None:
        self.assertEqual(_config(load_balance_interval_seconds=5).load_balance_interval_seconds, 5)

    def test_non_positive_timeouts_rejected(self) -> None:
        for field in ("client_timeout_seconds", "worker_timeout_seconds"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                _config(**{field: 0})


class TestProtectedFlag(unittest.TestCase):
    def test_a_client_cannot_stop_the_cluster_by_default(self) -> None:
        addresses = b"[scheduler]\nbind_address = 'tcp://127.0.0.1:0'\nobject_storage_address = 'tcp://127.0.0.1:0'\n"
        cases: List[Tuple[List[str], bytes, bool]] = [
            ([], b"", True),
            (["-p"], b"", True),
            (["--protected"], b"protected = false", True),
            (["--no-protected"], b"", False),
            (["--no-protected"], b"protected = true", False),
            ([], b"protected = false", False),
        ]
        for argv, toml, protected in cases:
            with (
                self.subTest(argv=argv, toml=toml),
                patch("sys.argv", ["scaler_scheduler", "--config", "file", *argv]),
                patch("builtins.open", mock_open(read_data=addresses + toml)),
            ):
                self.assertIs(SchedulerConfig.parse("scaler_scheduler", "scheduler").protected, protected)


if __name__ == "__main__":
    unittest.main()
