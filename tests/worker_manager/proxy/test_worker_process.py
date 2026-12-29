import asyncio
import os
import unittest
from typing import Any, List
from unittest import mock

from typing_extensions import override

from scaler import SchedulerClusterCombo
from scaler.config.defaults import DEFAULT_IO_THREADS, DEFAULT_PER_WORKER_QUEUE_SIZE
from scaler.config.types.address import AddressConfig, SocketType
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import (
    BaseMessage,
    OtelBatch,
    ProcessorStatus,
    Task,
    TaskCancel,
    UnitAdmit,
    UnitHello,
    WorkerDisconnectNotification,
    WorkerHeartbeat,
    WorkerHeartbeatEcho,
)
from scaler.utility.identifiers import TaskID, WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from scaler.worker_manager.proxy.mixins import ExecutionBackend, ProcessorStatusProvider, TaskDeserializer
from scaler.worker_manager.proxy.task_manager import TaskManager
from scaler.worker_manager.proxy.worker_process import WorkerProcess
from tests.utility.otel.test_otel import FAST_EXPORT_ENVIRONMENT
from tests.utility.utility import logging_test_name

UNIT_ID = "proxy-unit-under-test"
TIMEOUT_SECONDS = 60
IDLE_ROUTINE_SECONDS = 0.1


class _IdleStatusProvider(ProcessorStatusProvider):
    def set_task_manager(self, task_manager: TaskManager) -> None:
        pass

    def get_processor_statuses(self) -> List[ProcessorStatus]:
        return []


class _IdleExecutionBackend(ExecutionBackend):
    async def execute(self, task: Task) -> asyncio.Future[Any]:
        raise AssertionError("no task is submitted")

    async def on_cancel(self, task_cancel: TaskCancel) -> None:
        raise AssertionError("no task is submitted")

    def on_cleanup(self, task_id: TaskID) -> None:
        pass

    async def routine(self) -> None:
        await asyncio.sleep(IDLE_ROUTINE_SECONDS)

    def register(self, load_task_inputs: TaskDeserializer) -> None:
        pass


class _FakeManager:
    """Plays a proxy worker manager that relays: echoes its one worker's heartbeats and records its telemetry."""

    def __init__(self, address: AddressConfig) -> None:
        self.address = address
        self.relayed: List[OtelBatch] = []
        self.heartbeat = asyncio.Event()
        self.disconnected = asyncio.Event()
        self._backend = get_network_backend_from_env(io_threads=1)
        self._binder = self._backend.create_async_binder(identity=b"fake-manager", callback=self._on_receive)

    async def bind(self) -> None:
        await self._binder.bind(self.address)
        assert self._binder.address is not None
        self.address = self._binder.address

    async def run(self) -> None:
        while True:
            await self._binder.routine()

    def destroy(self) -> None:
        self._binder.destroy()

    async def _on_receive(self, source: bytes, message: BaseMessage) -> None:
        if isinstance(message, OtelBatch):
            self.relayed.append(message)
        elif isinstance(message, UnitHello):
            await self._binder.send(source, UnitAdmit(), detached=True)
        elif isinstance(message, WorkerHeartbeat):
            await self._binder.send(source, WorkerHeartbeatEcho(), detached=True)
            self.heartbeat.set()
        elif isinstance(message, WorkerDisconnectNotification):
            self.disconnected.set()


def _worker(combo: SchedulerClusterCombo, manager: _FakeManager) -> WorkerProcess:
    return WorkerProcess(
        name="proxy_relay",
        address=AddressConfig.from_string(combo.get_address()),
        object_storage_address=None,
        capabilities=CapabilitiesConfig(),
        base_concurrency=1,
        heartbeat_interval_seconds=1,
        death_timeout_seconds=TIMEOUT_SECONDS,
        task_queue_size=DEFAULT_PER_WORKER_QUEUE_SIZE,
        io_threads=DEFAULT_IO_THREADS,
        event_loop="builtin",
        worker_manager_id=WorkerManagerID(b"fake-manager"),
        worker_manager_address=manager.address,
        unit_id=UNIT_ID,
        otel_relay=True,
        otel_endpoint=None,
        processor_status_provider_factory=_IdleStatusProvider,
        execution_backend_factory=_IdleExecutionBackend,
    )


class TestProxyWorkerOtelRelay(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    async def test_a_proxy_worker_relays_its_telemetry_to_its_manager(self) -> None:
        """The worker's telemetry reaches the manager that accepted relay, not the scheduler, which has no endpoint."""
        combo = SchedulerClusterCombo(n_workers=0)
        manager = _FakeManager(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await manager.bind()
        manager_task = asyncio.ensure_future(manager.run())
        with mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT):
            worker = _worker(combo, manager)
            worker.start()
        loop = asyncio.get_running_loop()
        try:
            await asyncio.wait_for(manager.heartbeat.wait(), TIMEOUT_SECONDS)

            # the worker sends what it still buffers ahead of its exit notification
            await loop.run_in_executor(None, combo.shutdown)
            await asyncio.wait_for(manager.disconnected.wait(), TIMEOUT_SECONDS)
            await loop.run_in_executor(None, worker.join, TIMEOUT_SECONDS)

            self.assertTrue(manager.relayed, "the manager received none of the worker's telemetry")
        finally:
            if worker.is_alive():
                worker.kill()
                worker.join()
            manager_task.cancel()
            manager.destroy()
            combo.shutdown()
