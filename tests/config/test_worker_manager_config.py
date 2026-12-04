import runpy
import unittest
from unittest.mock import patch

from scaler.config import defaults
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerManagerID


def _config() -> WorkerManagerConfig:
    return WorkerManagerConfig(
        scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),
        worker_manager_id=WorkerManagerID.from_string("m"),
    )


class TestMaxTaskConcurrency(unittest.TestCase):
    def test_the_default_is_one_when_the_cpu_count_is_unknown(self) -> None:
        with patch("os.cpu_count", return_value=None):
            fresh_defaults = runpy.run_path(defaults.__file__)

        self.assertEqual(fresh_defaults["DEFAULT_MAX_TASK_CONCURRENCY"], 1)


class TestDrainTimeout(unittest.TestCase):
    def test_a_drain_has_no_deadline_by_default(self) -> None:
        self.assertEqual(_config().drain_timeout_seconds, NO_LIMIT)

    def test_a_value_below_no_deadline_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            WorkerManagerConfig(
                scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),
                worker_manager_id=WorkerManagerID.from_string("m"),
                drain_timeout_seconds=NO_LIMIT - 1,
            )
