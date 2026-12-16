import multiprocessing
import os
import signal
import sys
import tempfile
import time
import unittest

import psutil
from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.worker_manager.native.worker_manager import NativeWorkerManager
from tests.utility.utility import logging_test_name

# Short, so the scheduler forgets the killed worker instead of assigning the next task to it.
WORKER_TIMEOUT_SECONDS = 5

# Longer than the test: only the exit of the worker's process can make the manager replace it in time.
UNIT_TIMEOUT_SECONDS = 3600

REPLACEMENT_TIMEOUT_SECONDS = 60

HEARTBEAT_INTERVAL_SECONDS = 1
# A few heartbeat intervals: a manager whose loop runs touches its liveness file in each.
LIVENESS_WAIT_SECONDS = 3


def _processor_pid() -> int:
    return os.getpid()


class TestNativeWorkerSupervision(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def test_a_killed_worker_is_replaced(self) -> None:
        """A killed worker sends nothing: its manager sees its process exit and replaces it at once."""
        combo = SchedulerClusterCombo(n_workers=0, worker_timeout_seconds=WORKER_TIMEOUT_SECONDS)
        manager_process = multiprocessing.get_context("spawn").Process(
            target=NativeWorkerManager(
                NativeWorkerManagerConfig(
                    worker_manager_config=WorkerManagerConfig(
                        scheduler_address=AddressConfig.from_string(combo.scheduler_address),
                        worker_manager_id=WorkerManagerID(b"supervision-test"),
                        max_task_concurrency=1,
                        unit_timeout_seconds=UNIT_TIMEOUT_SECONDS,
                    ),
                    worker_config=WorkerConfig(heartbeat_interval_seconds=1),
                )
            ).run
        )
        try:
            manager_process.start()
            with Client(scheduler_address=combo.scheduler_address) as client:
                processor_pid = client.submit(_processor_pid).result(timeout=REPLACEMENT_TIMEOUT_SECONDS)
                agent = psutil.Process(processor_pid).parent()
                assert agent is not None
                agent.kill()

                replacement_pid = client.submit(_processor_pid).result(timeout=REPLACEMENT_TIMEOUT_SECONDS)
                self.assertNotEqual(replacement_pid, processor_pid)
        finally:
            manager_process.terminate()
            manager_process.join()
            combo.shutdown()

    @unittest.skipIf(sys.platform == "win32", "SIGSTOP is POSIX")
    def test_a_stopped_manager_stops_touching_its_liveness_file(self) -> None:
        """A liveness probe reads a hung manager from the file, which changes only while the event loop runs."""
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        liveness_file = os.path.join(directory.name, "alive")
        manager_process = multiprocessing.get_context("spawn").Process(
            target=NativeWorkerManager(
                NativeWorkerManagerConfig(
                    worker_manager_config=WorkerManagerConfig(
                        scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),  # no scheduler: idle
                        worker_manager_id=WorkerManagerID(b"liveness-test"),
                        liveness_file=liveness_file,
                    ),
                    worker_config=WorkerConfig(heartbeat_interval_seconds=HEARTBEAT_INTERVAL_SECONDS),
                )
            ).run
        )
        manager_process.start()
        self.addCleanup(manager_process.join)
        self.addCleanup(manager_process.kill)
        assert manager_process.pid is not None

        def touched_while(seconds: float) -> bool:
            before = os.stat(liveness_file).st_mtime_ns
            time.sleep(seconds)
            return os.stat(liveness_file).st_mtime_ns != before

        deadline = time.monotonic() + REPLACEMENT_TIMEOUT_SECONDS
        while not os.path.exists(liveness_file) and time.monotonic() < deadline:
            time.sleep(0.1)
        self.assertTrue(touched_while(LIVENESS_WAIT_SECONDS))

        os.kill(manager_process.pid, signal.SIGSTOP)  # pyrefly: ignore[missing-attribute, unused-ignore]
        self.assertFalse(touched_while(LIVENESS_WAIT_SECONDS))

        os.kill(manager_process.pid, signal.SIGCONT)  # pyrefly: ignore[missing-attribute, unused-ignore]
        self.assertTrue(touched_while(LIVENESS_WAIT_SECONDS))
