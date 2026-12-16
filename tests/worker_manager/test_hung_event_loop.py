import asyncio
import multiprocessing
import os
import tempfile
import time
import unittest
from unittest.mock import patch

from typing_extensions import override

from scaler import SchedulerClusterCombo
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.process_bootstrap import bootstrap_process
from scaler.worker_manager import runner
from scaler.worker_manager.native.worker_manager import NativeWorkerManager, NativeWorkerProvisioner
from tests.utility.utility import logging_test_name

WATCHDOG_TIMEOUT_SECONDS = 4

# Long enough for a manager that never resets its watchdog to be gone.
HEALTHY_SECONDS = 2 * WATCHDOG_TIMEOUT_SECONDS

EXIT_TIMEOUT_SECONDS = 60


async def _create_unit_then_hang(_provisioner: NativeWorkerProvisioner, _unit_id: str) -> None:
    await asyncio.sleep(HEALTHY_SECONDS)
    time.sleep(2 * EXIT_TIMEOUT_SECONDS)  # blocks the event loop


def _run_worker_manager(scheduler_address: str, log_path: str) -> None:
    """Run a native worker manager whose first unit, which the scheduler asks for at once, ends in a hang."""
    bootstrap_process(log_paths=(log_path,))
    config = NativeWorkerManagerConfig(
        worker_manager_config=WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string(scheduler_address),
            worker_manager_id=WorkerManagerID(b"hung-event-loop-test"),
            max_task_concurrency=1,
        )
    )
    with (
        patch.object(runner, "WORKER_MANAGER_WATCHDOG_TIMEOUT_SECONDS", WATCHDOG_TIMEOUT_SECONDS),
        patch.object(NativeWorkerProvisioner, "create_unit", _create_unit_then_hang),
    ):
        NativeWorkerManager(config).run()


class TestHungEventLoop(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def test_a_worker_manager_whose_event_loop_hangs_exits(self) -> None:
        """It stays while its event loop runs, then exits with code 1 and the blocking call in its log."""
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        log_path = os.path.join(directory.name, "worker_manager.log")
        combo = SchedulerClusterCombo(n_workers=0)
        manager_process = multiprocessing.get_context("spawn").Process(
            target=_run_worker_manager, args=(combo.scheduler_address, log_path)
        )
        try:
            started_at = time.monotonic()
            manager_process.start()
            manager_process.join(EXIT_TIMEOUT_SECONDS)

            self.assertGreater(time.monotonic() - started_at, HEALTHY_SECONDS)
            self.assertEqual(manager_process.exitcode, 1)
            with open(log_path) as log:
                self.assertIn(_create_unit_then_hang.__name__, log.read())
        finally:
            if manager_process.is_alive():
                manager_process.kill()
                manager_process.join()
            combo.shutdown()
