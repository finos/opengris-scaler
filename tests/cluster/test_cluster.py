import gc
import multiprocessing
import socket
import unittest
from unittest import mock

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.cluster.scheduler import SchedulerProcess
from scaler.config.types.address import AddressConfig
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name

# a worker that cannot reach its worker manager never runs the task
TASK_TIMEOUT_SECONDS = 30


class TestCluster(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def test_a_constructor_that_raises_leaves_no_error_on_collection(self) -> None:
        """A combo whose constructor raised before starting anything is collected without its __del__ raising."""
        malformed_address = "127.0.0.1:2345"
        cases = [
            (TypeError, {"unknown_argument": 1}),
            (TypeError, {"scheduler_address": "tcp://127.0.0.1:0", "address": "tcp://127.0.0.1:0"}),
            (ValueError, {"scheduler_address": malformed_address}),
            (ValueError, {"object_storage_address": malformed_address}),
            (ValueError, {"monitor_address": malformed_address}),
        ]
        for expected_error, kwargs in cases:
            with self.subTest(kwargs=kwargs), mock.patch("sys.unraisablehook") as unraisable_hook:
                with self.assertRaises(expected_error):
                    SchedulerClusterCombo(n_workers=1, **kwargs)  # type: ignore[arg-type]
                gc.collect()

                unraisable_hook.assert_not_called()

    def test_manual_storage_address(self) -> None:
        N_TASKS = 8
        N_WORKERS = N_TASKS

        combo = SchedulerClusterCombo(
            scheduler_address="tcp://127.0.0.1:0", object_storage_address="tcp://127.0.0.1:0", n_workers=N_WORKERS
        )

        with Client(scheduler_address=combo.scheduler_address) as client:
            future = client.submit(round, 3.14)
            self.assertEqual(future.result(), round(3.14))

        combo.shutdown()

    def test_workers_dial_the_port_their_worker_manager_bound(self) -> None:
        """The worker manager binds its children address on port 0, and its workers reach it and run a task."""
        combo = SchedulerClusterCombo(n_workers=1)
        try:
            with Client(scheduler_address=combo.scheduler_address) as client:
                self.assertEqual(client.submit(abs, -3).result(timeout=TASK_TIMEOUT_SECONDS), 3)
        finally:
            combo.shutdown()

    def test_scheduler_listens_once_constructed(self) -> None:
        """The combo returns only after its scheduler accepts connections, so a client with a short timeout fits."""
        combo = SchedulerClusterCombo(n_workers=1)
        try:
            port = AddressConfig.from_string(combo.scheduler_address).port
            assert port is not None
            socket.create_connection(("127.0.0.1", port)).close()
        finally:
            combo.shutdown()

    def test_failed_startup_stops_started_processes(self) -> None:
        """A scheduler that fails to bind makes the combo raise and stop the object storage server it started."""
        with socket.socket() as taken:
            taken.bind(("127.0.0.1", 0))
            taken.listen()
            port = taken.getsockname()[1]

            with self.assertRaises(RuntimeError):
                SchedulerClusterCombo(scheduler_address=f"tcp://127.0.0.1:{port}", n_workers=1)

        leaked = multiprocessing.active_children()
        for process in leaked:
            process.terminate()
            process.join()
        self.assertEqual(leaked, [])

    def test_failed_scheduler_start_stops_started_processes(self) -> None:
        """A scheduler that fails to start makes the combo raise that error and stop the object storage server."""
        try:
            with mock.patch.object(SchedulerProcess, "start", side_effect=RuntimeError("scheduler failed to start")):
                with self.assertRaisesRegex(RuntimeError, "scheduler failed to start"):
                    SchedulerClusterCombo(n_workers=1)
        finally:
            leaked = multiprocessing.active_children()
            for process in leaked:
                process.terminate()
                process.join()
        self.assertEqual(leaked, [])

    def test_wait_until_ready_returns_the_bound_address_again(self) -> None:
        """A second wait_until_ready on a running process returns the address the first one got."""
        combo = SchedulerClusterCombo(n_workers=1)
        try:
            self.assertEqual(combo._object_storage.wait_until_ready(), combo._object_storage_address)
            assert combo._scheduler is not None
            self.assertEqual(combo._scheduler.wait_until_ready().bind_address, combo._scheduler_address)
        finally:
            combo.shutdown()
