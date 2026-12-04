import asyncio
import unittest
from unittest import mock

from typing_extensions import override

from scaler.config.section.scheduler import SchedulerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.protocol.capnp import TelemetryBatch, TelemetryBatchList
from scaler.scheduler.scheduler import Scheduler
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from tests.utility.utility import logging_test_name

HOST = "127.0.0.1"
REPLY_DELAY_SECONDS = 0.2
SHORT_TIMEOUT_SECONDS = 0.05


class TestObjectStorageTelemetryPull(unittest.IsolatedAsyncioTestCase):
    @override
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

    async def test_a_reply_slower_than_the_storage_timeout_is_still_forwarded(self) -> None:
        """The server empties its buffer when it handles the pull, so a late reply holds telemetry nothing else has."""
        connector = self.scheduler._connector_storage
        batch = TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=b"spans")
        reply = TelemetryBatchList(batches=[batch], relays=True).to_bytes()

        # shortens the storage timeout in case the pull uses it again, so this test catches it in well under 5s
        with (
            mock.patch.object(connector, "_YMQAsyncObjectStorageConnector__send_request", mock.AsyncMock()),
            mock.patch("scaler.scheduler.scheduler.STORAGE_TOTALS_TIMEOUT_SECONDS", SHORT_TIMEOUT_SECONDS, create=True),
        ):
            pull = asyncio.ensure_future(self.scheduler._Scheduler__relay_object_storage_telemetry())  # type: ignore
            await asyncio.sleep(REPLY_DELAY_SECONDS)
            connector._YMQAsyncObjectStorageConnector__answer_telemetry_request(reply)  # type: ignore[attr-defined]
            await pull

        self.forwarder.forward.assert_called_once()
