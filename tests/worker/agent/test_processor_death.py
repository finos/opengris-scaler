import os
import signal
import sys
import time
import unittest
from typing import Tuple

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.config.defaults import DEFAULT_HEARTBEAT_INTERVAL_SECONDS
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name

RESULT_TIMEOUT_SECONDS = 60


@unittest.skipIf(sys.platform == "win32", "sends SIGKILL to a processor")
class TestIdleProcessorDeath(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.cluster = SchedulerClusterCombo(n_workers=1)
        self.addCleanup(self.cluster.shutdown)

    def test_a_worker_takes_the_next_task_after_its_idle_processor_died(self) -> None:
        """The OS may kill an idle processor that still holds the memory of its last task."""
        with Client(self.cluster.scheduler_address) as client:
            dead_pid, worker_pid = client.submit(get_pids).result(RESULT_TIMEOUT_SECONDS)

            os.kill(dead_pid, signal.SIGKILL)  # pyrefly: ignore[missing-attribute, unused-ignore]
            time.sleep(2 * DEFAULT_HEARTBEAT_INTERVAL_SECONDS)  # the worker notices it at its next heartbeat

            for _ in range(2):
                pid, next_worker_pid = client.submit(get_pids).result(RESULT_TIMEOUT_SECONDS)
                self.assertNotEqual(pid, dead_pid)
                self.assertEqual(next_worker_pid, worker_pid, "the worker itself must survive")


def get_pids() -> Tuple[int, int]:
    return os.getpid(), os.getppid()


if __name__ == "__main__":
    unittest.main()
