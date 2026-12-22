import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from typing_extensions import override

from scaler.config.constants import HEARTBEAT_ECHO_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io.mixins import AsyncConnector, AsyncObjectStorageConnector
from scaler.protocol.capnp import WorkerHeartbeat, WorkerHeartbeatEcho
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.worker.agent.heartbeat_manager import VanillaHeartbeatManager
from scaler.worker.agent.mixins import ProcessorManager, TaskManager, TimeoutManager
from scaler.worker.agent.processor_holder import ProcessorHolder
from tests.utility.utility import logging_test_name


class TestVanillaHeartbeatManager(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.heartbeat_manager = VanillaHeartbeatManager(
            object_storage_address=AddressConfig.from_string("tcp://127.0.0.1:2346"),
            capabilities=CapabilitiesConfig.from_set({"gpu", "cpu"}),
            task_queue_size=10,
            worker_manager_id=WorkerManagerID(b"test_manager"),
        )
        self.connector_external = AsyncMock(spec=AsyncConnector)
        self.connector_manager = AsyncMock(spec=AsyncConnector)
        task_manager = MagicMock(spec=TaskManager)
        task_manager.get_queued_size.return_value = 0
        task_manager.is_draining.return_value = False
        self.processor_manager = MagicMock(spec=ProcessorManager)
        self.processor_manager.processors.return_value = list[ProcessorHolder]()
        self.processor_manager.can_accept_task.return_value = True
        self.heartbeat_manager.register(
            self.connector_external,
            self.connector_manager,
            AsyncMock(spec=AsyncObjectStorageConnector),
            task_manager,
            MagicMock(spec=TimeoutManager),
            self.processor_manager,
        )

    async def test_heartbeat_sends_sorted_capabilities(self) -> None:
        await self.heartbeat_manager.routine()
        heartbeat = self.connector_external.send.call_args[0][0]
        self.assertEqual(list(heartbeat.capabilities), ["cpu", "gpu"])

    async def test_the_manager_gets_a_heartbeat_while_the_scheduler_has_not_echoed(self) -> None:
        """The manager judges liveness by these heartbeats, so a silent scheduler must not silence them."""
        await self.heartbeat_manager.routine()
        await self.heartbeat_manager.routine()

        self.assertEqual(self.connector_manager.send.await_count, 2)
        self.assertIsInstance(self.connector_manager.send.call_args[0][0], WorkerHeartbeat)
        self.assertEqual(self.connector_external.send.await_count, 1, "the scheduler still waits for its echo")

    async def test_the_scheduler_gets_the_heartbeat_again_when_its_echo_is_lost(self) -> None:
        """A cut link can lose the echo: the next heartbeat leaves once the echo is overdue."""
        await self.heartbeat_manager.routine()
        self.heartbeat_manager._start_timestamp_nanoseconds -= int((HEARTBEAT_ECHO_TIMEOUT_SECONDS + 1) * 1e9)
        await self.heartbeat_manager.routine()

        self.assertEqual(self.connector_external.send.await_count, 2)

    async def test_the_latency_counts_from_the_first_heartbeat_since_the_echo(self) -> None:
        """A heartbeat sent again keeps the first one's send time, so a slow scheduler shows its whole delay."""
        sent_at = time.time_ns()
        overdue_nanoseconds = int((HEARTBEAT_ECHO_TIMEOUT_SECONDS + 1) * 1e9)
        with patch("time.time_ns", return_value=sent_at):
            await self.heartbeat_manager.routine()
        with patch("time.time_ns", return_value=sent_at + overdue_nanoseconds):
            await self.heartbeat_manager.routine()
            await self.heartbeat_manager.on_heartbeat_echo(MagicMock(spec=WorkerHeartbeatEcho))

        self.assertEqual(self.connector_external.send.await_count, 2)
        self.assertEqual(self.heartbeat_manager._latency_microseconds, overdue_nanoseconds // 2 // 1_000)

    async def test_the_scheduler_gets_the_next_heartbeat_after_its_echo(self) -> None:
        await self.heartbeat_manager.routine()
        await self.heartbeat_manager.on_heartbeat_echo(MagicMock(spec=WorkerHeartbeatEcho))
        await self.heartbeat_manager.routine()

        self.assertEqual(self.connector_external.send.await_count, 2)

    async def test_the_task_lock_is_set_while_the_worker_cannot_take_a_task(self) -> None:
        for can_accept_task in (True, False):
            with self.subTest(can_accept_task=can_accept_task):
                self.processor_manager.can_accept_task.return_value = can_accept_task
                await self.heartbeat_manager.routine()

                self.assertEqual(self.connector_manager.send.call_args[0][0].taskLock, not can_accept_task)


if __name__ == "__main__":
    unittest.main()
