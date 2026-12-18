import pickle
import time
import unittest
import warnings

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name


def dummy(n: int) -> int:
    time.sleep(n)
    return n * n


def busy_dummy(n: int) -> int:
    start_time = time.time()
    while time.time() - start_time < n:
        pass

    return n * n


class TestProfiling(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.cluster = SchedulerClusterCombo(n_workers=2, per_worker_task_queue_size=2, event_loop="builtin")
        self.address = self.cluster.scheduler_address
        self.client = Client(scheduler_address=self.address)

    @override
    def tearDown(self) -> None:
        self.client.disconnect()
        self.cluster.shutdown()

    def test_the_profiling_parameter_is_deprecated(self) -> None:
        """Libraries still pass it, and a client inside a task must not repeat the warning."""
        with self.assertWarnsRegex(DeprecationWarning, "every task is profiled") as caught:
            client = Client(scheduler_address=self.address, profiling=True)
        self.addCleanup(client.disconnect)
        self.assertEqual(caught.filename, __file__)

        with warnings.catch_warnings():
            warnings.simplefilter("error")
            pickle.loads(pickle.dumps(client)).disconnect()

    def test_future_completed(self) -> None:
        fut = self.client.submit(dummy, 1)
        fut.result()

        task_time = fut.profiling_info().duration_s
        assert task_time > 0

    def test_future_incomplete(self) -> None:
        fut = self.client.submit(dummy, 1)

        # Raises error because future is not done
        with self.assertRaises(ValueError):
            _ = fut.profiling_info().duration_s

    def test_cpu_time_busy(self) -> None:
        fut = self.client.submit(busy_dummy, 1)
        fut.result()

        cpu_time = fut.profiling_info().cpu_time_s
        assert cpu_time > 0

    def test_cpu_time_sleep(self) -> None:
        fut = self.client.submit(dummy, 1)
        fut.result()

        cpu_time = fut.profiling_info().cpu_time_s
        assert cpu_time < 1
