import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from typing_extensions import override

from scaler.config.constants import HEARTBEAT_ECHO_TIMEOUT_SECONDS
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io.mixins import AsyncConnector, AsyncObjectStorageConnector
from scaler.protocol.capnp import ObjectStorageAddress, ProcessorStatus, WorkerHeartbeat, WorkerHeartbeatEcho
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.worker.agent.mixins import TimeoutManager
from scaler.worker_manager.proxy.heartbeat_manager import HeartbeatManager
from scaler.worker_manager.proxy.mixins import ProcessorStatusProvider
from scaler.worker_manager.proxy.task_manager import TaskManager
from tests.utility.utility import logging_test_name


def _make_heartbeat_manager() -> HeartbeatManager:
    provider = MagicMock(spec=ProcessorStatusProvider)
    provider.get_processor_statuses.return_value = list[ProcessorStatus]()
    return HeartbeatManager(
        object_storage_address=None,
        capabilities=CapabilitiesConfig.from_set({"gpu", "cpu"}),
        task_queue_size=10,
        worker_manager_id=WorkerManagerID(b"test_manager"),
        processor_status_provider=provider,
    )


class TestHeartbeatManagerTaskLock(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.hm = _make_heartbeat_manager()
        self.connector_external = AsyncMock(spec=AsyncConnector)
        self.connector_manager = AsyncMock(spec=AsyncConnector)
        self.connector_storage = AsyncMock(spec=AsyncObjectStorageConnector)
        self.task_manager = MagicMock(spec=TaskManager)
        self.task_manager.get_queued_size.return_value = 0
        self.timeout_manager = MagicMock(spec=TimeoutManager)
        self.task_manager.is_draining.return_value = False
        self.hm.register(
            self.connector_external,
            self.connector_manager,
            self.connector_storage,
            self.task_manager,
            self.timeout_manager,
        )

    async def test_task_lock_false_when_semaphore_free(self) -> None:
        self.task_manager.can_accept_task.return_value = True
        with patch("psutil.virtual_memory") as mock_vm, patch("psutil.Process"):
            mock_vm.return_value.available = 0
            await self.hm.routine()

        self.connector_external.send.assert_called_once()
        sent: WorkerHeartbeat = self.connector_external.send.call_args[0][0]
        self.assertIsInstance(sent, WorkerHeartbeat)
        self.assertFalse(sent.taskLock)
        self.assertEqual(list(sent.capabilities), ["cpu", "gpu"])

    async def test_task_lock_true_when_semaphore_locked(self) -> None:
        self.task_manager.can_accept_task.return_value = False
        with patch("psutil.virtual_memory") as mock_vm, patch("psutil.Process"):
            mock_vm.return_value.available = 0
            await self.hm.routine()

        self.connector_external.send.assert_called_once()
        sent: WorkerHeartbeat = self.connector_external.send.call_args[0][0]
        self.assertIsInstance(sent, WorkerHeartbeat)
        self.assertTrue(sent.taskLock)

    async def test_the_manager_gets_a_heartbeat_while_the_scheduler_has_not_echoed(self) -> None:
        """The manager judges liveness by these heartbeats, so a silent scheduler must not silence them."""
        self.task_manager.can_accept_task.return_value = True
        self.hm._start_timestamp_nanoseconds = time.time_ns()  # a heartbeat that waits for its echo
        with patch("psutil.virtual_memory") as mock_vm, patch("psutil.Process"):
            mock_vm.return_value.available = 0
            await self.hm.routine()

        self.connector_manager.send.assert_called_once()
        self.connector_external.send.assert_not_called()

    async def test_the_scheduler_gets_the_heartbeat_again_when_its_echo_is_lost(self) -> None:
        """A cut link can lose the echo: the next heartbeat leaves once the echo is overdue."""
        self.task_manager.can_accept_task.return_value = True
        self.hm._start_timestamp_nanoseconds = time.time_ns() - int((HEARTBEAT_ECHO_TIMEOUT_SECONDS + 1) * 1e9)
        with patch("psutil.virtual_memory") as mock_vm, patch("psutil.Process"):
            mock_vm.return_value.available = 0
            await self.hm.routine()

        self.connector_external.send.assert_called_once()

    async def test_the_latency_counts_from_the_first_heartbeat_since_the_echo(self) -> None:
        """A heartbeat sent again keeps the first one's send time, so a slow scheduler shows its whole delay."""
        self.task_manager.can_accept_task.return_value = True
        echo = WorkerHeartbeatEcho(objectStorageAddress=ObjectStorageAddress(scheme="tcp", host="127.0.0.1", port=1))
        sent_at = time.time_ns()
        overdue_nanoseconds = int((HEARTBEAT_ECHO_TIMEOUT_SECONDS + 1) * 1e9)
        with patch("psutil.virtual_memory") as mock_vm, patch("psutil.Process"):
            mock_vm.return_value.available = 0
            with patch("time.time_ns", return_value=sent_at):
                await self.hm.routine()
            with patch("time.time_ns", return_value=sent_at + overdue_nanoseconds):
                await self.hm.routine()
                await self.hm.on_heartbeat_echo(echo)

        self.assertEqual(self.connector_external.send.await_count, 2)
        self.assertEqual(self.hm._latency_microseconds, overdue_nanoseconds // 2 // 1_000)
