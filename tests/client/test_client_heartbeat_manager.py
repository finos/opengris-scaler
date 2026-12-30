import time
import unittest
from concurrent.futures import Future
from unittest.mock import AsyncMock, MagicMock, patch

from typing_extensions import override

from scaler.client.agent.heartbeat_manager import ClientHeartbeatManager
from scaler.config.constants import HEARTBEAT_ECHO_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncConnector
from scaler.protocol.capnp import ClientHeartbeatEcho
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name

DEATH_TIMEOUT_SECONDS = 60


class TestClientHeartbeatManager(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.connector = AsyncMock(spec=AsyncConnector)
        self.heartbeat_manager = ClientHeartbeatManager(DEATH_TIMEOUT_SECONDS, Future[AddressConfig]())
        self.heartbeat_manager.register(self.connector)

    async def test_the_next_heartbeat_waits_for_the_echo(self) -> None:
        await self.heartbeat_manager.routine()
        await self.heartbeat_manager.routine()

        self.assertEqual(self.connector.send.await_count, 1)

    async def test_the_scheduler_gets_the_heartbeat_again_when_its_echo_is_lost(self) -> None:
        """A cut link can lose the echo: the next heartbeat leaves once the echo is overdue."""
        await self.heartbeat_manager.routine()
        self.heartbeat_manager._start_timestamp_nanoseconds = time.time_ns() - int(
            (HEARTBEAT_ECHO_TIMEOUT_SECONDS + 1) * 1e9
        )
        await self.heartbeat_manager.routine()

        self.assertEqual(self.connector.send.await_count, 2)

    async def test_the_latency_counts_from_the_first_heartbeat_since_the_echo(self) -> None:
        """A heartbeat sent again keeps the first one's send time, so a slow scheduler shows its whole delay."""
        object_storage_address = Future[AddressConfig]()
        object_storage_address.set_result(AddressConfig.from_string("tcp://127.0.0.1:2346"))
        heartbeat_manager = ClientHeartbeatManager(DEATH_TIMEOUT_SECONDS, object_storage_address)
        heartbeat_manager.register(self.connector)
        sent_at = time.time_ns()
        overdue_nanoseconds = int((HEARTBEAT_ECHO_TIMEOUT_SECONDS + 1) * 1e9)
        with patch("time.time_ns", return_value=sent_at):
            await heartbeat_manager.routine()
        with patch("time.time_ns", return_value=sent_at + overdue_nanoseconds):
            await heartbeat_manager.routine()
            await heartbeat_manager.on_heartbeat_echo(MagicMock(spec=ClientHeartbeatEcho))

        self.assertEqual(self.connector.send.await_count, 2)
        self.assertEqual(heartbeat_manager._latency_microseconds, overdue_nanoseconds // 2 // 1_000)


if __name__ == "__main__":
    unittest.main()
