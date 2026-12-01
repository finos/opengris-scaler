import unittest
from unittest import mock

from scaler.config.section.scheduler import SchedulerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.protocol.capnp import TelemetryBatch, TelemetryBatchList
from scaler.scheduler.scheduler import Scheduler
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from tests.utility.utility import logging_test_name

HOST = "127.0.0.1"


class TestObjectStorageTelemetryPull(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.scheduler = Scheduler(
            SchedulerConfig(
                bind_address=AddressConfig(SocketType.tcp, HOST, OS_PICKED_PORT),
                object_storage_address=AddressConfig(SocketType.tcp, HOST, OS_PICKED_PORT),
            )
        )
        self.addCleanup(self.scheduler._connector_storage.destroy)
        self.addCleanup(self.scheduler._binder_monitor.destroy)
        self.addCleanup(self.scheduler._binder.destroy)

        self.forwarder = mock.Mock()
        self.scheduler._telemetry_forwarder = self.forwarder

    async def __pull_twice(self, answer: TelemetryBatchList) -> mock.AsyncMock:
        take_telemetry = mock.AsyncMock(return_value=answer)
        with mock.patch.object(self.scheduler._connector_storage, "take_telemetry", take_telemetry):
            await self.scheduler._Scheduler__relay_object_storage_telemetry()  # type: ignore[attr-defined]
            await self.scheduler._Scheduler__relay_object_storage_telemetry()  # type: ignore[attr-defined]
        return take_telemetry

    async def test_a_relaying_server_is_pulled_every_time_and_its_batches_forwarded(self) -> None:
        batch = TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=b"spans")
        take_telemetry = await self.__pull_twice(TelemetryBatchList(batches=[batch], relays=True))

        self.assertEqual(take_telemetry.await_count, 2)
        self.assertEqual(self.forwarder.forward.call_count, 2)

    async def test_a_server_that_does_not_relay_is_pulled_once(self) -> None:
        """A server that exports itself, or exports nothing, says so on the first pull, and is not pulled again."""
        take_telemetry = await self.__pull_twice(TelemetryBatchList(batches=[], relays=False))

        self.assertEqual(take_telemetry.await_count, 1)
        self.forwarder.forward.assert_not_called()
