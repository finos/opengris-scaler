import time
import unittest
from typing import Any
from unittest.mock import patch

import cloudpickle
from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.client.future import ScalerFuture
from scaler.client.serializer.mixins import Serializer
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name

# How long the scheduler waits for a client's heartbeat before disconnecting it.
SCHEDULER_CLIENT_TIMEOUT_SECONDS = 2

# How long it takes to serialize or deserialize a slow object. Must be noticeably longer than the scheduler's client
# timeout, so that a client that (de)serializes these objects on its agent's event loop gets disconnected.
SERIALIZATION_DURATION_SECONDS = SCHEDULER_CLIENT_TIMEOUT_SECONDS + 1

CLIENT_HEARTBEAT_INTERVAL_SECONDS = 1

# psutil readings outside what a heartbeat's cpu field holds (a UInt16 in tenths of a percent), as macOS gives when
# the agent's first two heartbeats measure CPU over a fraction of a millisecond
OUT_OF_RANGE_CPU_PERCENTS = (7000.0, -0.1)


class SlowObject:
    """An object that takes a significant amount of time to serialize and deserialize."""


def slow_task(value: SlowObject) -> SlowObject:
    return value


class SlowSerializer(Serializer):
    """
    A serializer that takes a significant amount of time to process `SlowObject` instances.

    This emulates the (de)serialization of very large objects without requiring the memory to hold these.
    """

    @staticmethod
    def serialize(obj: Any) -> bytes:
        if isinstance(obj, SlowObject):
            SlowSerializer.busy_wait()

        return cloudpickle.dumps(obj)

    @staticmethod
    def deserialize(payload: bytes) -> Any:
        obj = cloudpickle.loads(payload)

        if isinstance(obj, SlowObject):
            SlowSerializer.busy_wait()

        return obj

    @staticmethod
    def busy_wait() -> None:
        # Busy loops instead of sleeping, as (de)serializing a large object is CPU bound.
        deadline = time.monotonic() + SERIALIZATION_DURATION_SECONDS
        while time.monotonic() < deadline:
            pass


class TestClientHeartbeat(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.combo = SchedulerClusterCombo(
            n_workers=1, event_loop="builtin", client_timeout_seconds=SCHEDULER_CLIENT_TIMEOUT_SECONDS
        )
        self.address = self.combo.get_scheduler_address()

    @override
    def tearDown(self) -> None:
        self.combo.shutdown()

    def test_client_long_blocking_io(self) -> None:
        """Serializing or receiving task objects must not prevent the client agent's event loop to send heart-beats."""

        RESULT_TIMEOUT_SECONDS = 60

        with Client(
            self.address, serializer=SlowSerializer(), heartbeat_interval_seconds=CLIENT_HEARTBEAT_INTERVAL_SECONDS
        ) as client:
            # Serializing the argument, and deserializing the result, both take longer than the scheduler's client
            # timeout.

            # Registering a callback forces the result object to be deserialized as soon as the task finishes, on the
            # agent's event loop.
            future: ScalerFuture = client.submit(slow_task, SlowObject())
            future.add_done_callback(lambda _: None)

            self.assertIsInstance(future.result(timeout=RESULT_TIMEOUT_SECONDS), SlowObject)

            # The client must still be connected to the scheduler, i.e. it kept exchanging heartbeats while fetching the
            # result object.
            self.assertEqual(client.submit(round, 3.14).result(timeout=RESULT_TIMEOUT_SECONDS), 3)

    def test_out_of_range_cpu_reading(self) -> None:
        """A CPU reading beyond what a heartbeat holds does not stop the client agent."""
        for cpu_percent in OUT_OF_RANGE_CPU_PERCENTS:
            with self.subTest(cpu_percent=cpu_percent), patch("psutil.Process.cpu_percent", return_value=cpu_percent):
                with Client(self.address, heartbeat_interval_seconds=CLIENT_HEARTBEAT_INTERVAL_SECONDS) as client:
                    self.assertEqual(client.submit(round, 3.14).result(), 3)


if __name__ == "__main__":
    unittest.main()
