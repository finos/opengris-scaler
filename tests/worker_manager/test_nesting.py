import asyncio
import multiprocessing
import os
import signal
import sys
import tempfile
import time
import unittest
from multiprocessing.synchronize import Event as EventType
from typing import Any, List, Optional
from unittest import mock

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.io.network_backends import get_network_backend_from_env
from scaler.io.ymq_async_connector import YMQAsyncConnector
from scaler.protocol.capnp import (
    BaseMessage,
    OtelBatch,
    UnitAdmit,
    UnitDraining,
    UnitHello,
    UnitShutdown,
    WorkerManagerCommand,
    WorkerManagerDisconnectNotification,
    WorkerManagerHeartbeat,
    WorkerManagerHeartbeatEcho,
)
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from scaler.worker_manager.native.worker_manager import NativeWorkerManager
from tests.utility.utility import logging_test_name

UNIT_ID = "unit-under-test"
TASK_SECONDS = 5
TIMEOUT_SECONDS = 60

UNUSED_PORT = 1  # reserved, so that no service takes it

# Well below the 51 s after which YMQ gives up a dial.
STOP_WHILE_DIALING_SECONDS = 20

# Long enough for the child to start a worker and run the task, had it been asked for one.
NO_WORKER_WAIT_SECONDS = 5

# Long enough for a child that drained when its parent left to stop its worker.
PARENT_DOWN_SECONDS = 5


def _add(a: int, b: int) -> int:
    return a + b


def _record_start_then_sleep(start_log_path: str, seconds: int) -> None:
    with open(start_log_path, "a") as start_log:
        start_log.write(f"{os.getpid()}\n")
    time.sleep(seconds)


def _sleep_then_check_ready_file(start_log_path: str, seconds: int, ready_file: str) -> bool:
    """Returns whether the ready file is there when the task ends."""
    _record_start_then_sleep(start_log_path, seconds)
    return os.path.exists(ready_file)


class _FakeParent:
    """Plays a cloud worker manager: asks its one child for `task_concurrency` workers on every heartbeat, until
    `shutdown_requested` tells it to shut the child down instead."""

    def __init__(self, address: AddressConfig, ready_file: Optional[str] = None) -> None:
        self.address = address
        self.task_concurrency = 0
        self.forwards_otel_batches = False
        self.shutdown_requested = False
        self.child_draining = asyncio.Event()
        self.child_gone = asyncio.Event()
        self.received: List[str] = []
        self.relayed: List[OtelBatch] = []
        self._ready_file = ready_file
        self.ready_file_at_first_heartbeat: Optional[bool] = None
        self.ready_file_at_notification: Optional[bool] = None
        self._backend = get_network_backend_from_env(io_threads=1)
        self._binder = self._backend.create_async_binder(identity=b"fake-parent", callback=self._on_receive)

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
        assert source == UNIT_ID.encode(), "the child dials with its unit id as identity"
        self.received.append(type(message).__name__)
        if isinstance(message, OtelBatch):
            self.relayed.append(message)
            return

        if isinstance(message, WorkerManagerDisconnectNotification):
            if self._ready_file is not None:
                self.ready_file_at_notification = os.path.exists(self._ready_file)
            self.child_gone.set()
            return

        if isinstance(message, UnitDraining):
            self.child_draining.set()
            return

        if isinstance(message, UnitHello):
            answer = UnitShutdown() if self.shutdown_requested else UnitAdmit()
            await self._binder.send(source, answer, detached=True)
            return

        assert isinstance(message, WorkerManagerHeartbeat)
        if self._ready_file is not None and self.ready_file_at_first_heartbeat is None:
            self.ready_file_at_first_heartbeat = os.path.exists(self._ready_file)
        echo = WorkerManagerHeartbeatEcho(forwardsOtelBatches=self.forwards_otel_batches)
        await self._binder.send(source, echo, detached=True)
        if self.shutdown_requested:
            await self._binder.send(source, UnitShutdown(), detached=True)
            return

        request = WorkerManagerCommand.DesiredTaskConcurrencyRequest(
            taskConcurrency=self.task_concurrency, capabilities=[]
        )
        await self._binder.send(
            source, WorkerManagerCommand(setDesiredTaskConcurrencyRequests=[request]), detached=True
        )


def _run_child_without_parent(dialing: EventType) -> None:
    """Runs a child manager whose parent address nobody listens on, and sets `dialing` once it dials."""
    connect = YMQAsyncConnector.connect

    async def connect_and_tell(connector: YMQAsyncConnector, *args: Any, **kwargs: Any) -> None:
        dialing.set()
        await connect(connector, *args, **kwargs)

    nobody = AddressConfig(SocketType.tcp, "127.0.0.1", UNUSED_PORT)
    with mock.patch.object(YMQAsyncConnector, "connect", connect_and_tell):
        NativeWorkerManager(
            NativeWorkerManagerConfig(
                worker_manager_config=WorkerManagerConfig(
                    scheduler_address=nobody,
                    worker_manager_id=WorkerManagerID.from_string("nesting-test"),
                    max_task_concurrency=1,
                ),
                worker_config=WorkerConfig(),
                parent_address=nobody,
                unit_id=UNIT_ID,
            )
        ).run()


def _child_manager_process(
    combo: SchedulerClusterCombo, parent: _FakeParent, ready_file: Optional[str] = None
) -> multiprocessing.process.BaseProcess:
    return multiprocessing.get_context("spawn").Process(
        target=NativeWorkerManager(
            NativeWorkerManagerConfig(
                worker_manager_config=WorkerManagerConfig(
                    scheduler_address=AddressConfig.from_string(combo.scheduler_address),
                    worker_manager_id=WorkerManagerID.from_string("nesting-test"),
                    max_task_concurrency=1,
                ),
                worker_config=WorkerConfig(heartbeat_interval_seconds=1),
                parent_address=parent.address,
                unit_id=UNIT_ID,
                ready_file=ready_file,
            )
        ).run
    )


class TestChildManager(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    async def test_a_child_manager_runs_the_workers_its_parent_asks_for(self) -> None:
        """The task waits while the parent asks for no worker, and runs once the parent asks for one."""
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()  # the child dials the address the parent bound
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent)
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            with Client(scheduler_address=combo.scheduler_address) as client:
                future = client.submit(_add, 2, 3)
                await asyncio.sleep(NO_WORKER_WAIT_SECONDS)
                self.assertFalse(future.done())

                parent.task_concurrency = 1
                result = await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS)

            self.assertEqual(result, 5)
            self.assertIn("WorkerManagerHeartbeat", parent.received)
        finally:
            if child_process.is_alive():
                child_process.terminate()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()

    async def test_a_child_manager_drains_its_running_task_before_it_exits(self) -> None:
        """UnitShutdown lets the running task finish once, then the child reports its fleet gone."""
        ready_directory = tempfile.TemporaryDirectory()
        ready_file = os.path.join(ready_directory.name, "ready")
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT), ready_file)
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent, ready_file)
        start_log_fd, start_log_path = tempfile.mkstemp(prefix="scaler_drain_", suffix=".log")
        os.close(start_log_fd)
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            with Client(scheduler_address=combo.scheduler_address) as client:
                future = client.submit(_sleep_then_check_ready_file, start_log_path, TASK_SECONDS, ready_file)
                while os.path.getsize(start_log_path) == 0:
                    await asyncio.sleep(0.1)

                with open(ready_file) as ready:
                    self.assertEqual(ready.read().strip(), str(child_process.pid), "the ready file holds the pid")

                parent.shutdown_requested = True
                ready_file_during_drain = await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS)

            self.assertTrue(ready_file_during_drain, "the ready file stays while a worker drains")
            with open(start_log_path) as start_log:
                self.assertEqual(len(start_log.readlines()), 1, "the drained task must run once, not restart")

            await asyncio.wait_for(parent.child_gone.wait(), TIMEOUT_SECONDS)
            self.assertFalse(parent.ready_file_at_notification, "the ready file goes before the notification")
            await loop.run_in_executor(None, child_process.join, TIMEOUT_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()
            os.unlink(start_log_path)
            ready_directory.cleanup()

    @unittest.skipIf(sys.platform == "win32", "SIGTERM drains only on POSIX")
    async def test_a_child_manager_drains_on_sigterm_and_tells_its_parent_at_once(self) -> None:
        """The parent hears UnitDraining before the task ends, heartbeats during the drain, then the notification."""
        ready_directory = tempfile.TemporaryDirectory()
        ready_file = os.path.join(ready_directory.name, "ready")
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT), ready_file)
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent, ready_file)
        start_log_fd, start_log_path = tempfile.mkstemp(prefix="scaler_sigterm_", suffix=".log")
        os.close(start_log_fd)
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            with Client(scheduler_address=combo.scheduler_address) as client:
                future = client.submit(_sleep_then_check_ready_file, start_log_path, TASK_SECONDS, ready_file)
                while os.path.getsize(start_log_path) == 0:
                    await asyncio.sleep(0.1)

                assert child_process.pid is not None
                os.kill(child_process.pid, signal.SIGTERM)
                await asyncio.wait_for(parent.child_draining.wait(), TASK_SECONDS)
                self.assertFalse(future.done(), "the parent hears of the drain before the task ends")

                ready_file_during_drain = await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS)

            self.assertTrue(ready_file_during_drain, "the ready file stays while a worker drains")
            with open(start_log_path) as start_log:
                self.assertEqual(len(start_log.readlines()), 1, "the drained task must run once, not restart")

            await asyncio.wait_for(parent.child_gone.wait(), TIMEOUT_SECONDS)
            self.assertFalse(parent.ready_file_at_notification, "the ready file goes before the notification")
            await loop.run_in_executor(None, child_process.join, TIMEOUT_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
            draining_at = parent.received.index("UnitDraining")
            notified_at = parent.received.index("WorkerManagerDisconnectNotification")
            self.assertIn("WorkerManagerHeartbeat", parent.received[draining_at:notified_at], "heartbeats go on")
            self.assertFalse(os.path.exists(ready_file))
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()
            os.unlink(start_log_path)
            ready_directory.cleanup()

    @unittest.skipIf(sys.platform == "win32", "SIGTERM reaches a process only on POSIX")
    async def test_a_child_manager_that_still_dials_its_parent_ends_on_sigterm(self) -> None:
        """The handler is there before the dial: the first process of a container ignores SIGTERM without one."""
        dialing = multiprocessing.get_context("spawn").Event()
        child_process = multiprocessing.get_context("spawn").Process(target=_run_child_without_parent, args=(dialing,))
        child_process.start()
        try:
            loop = asyncio.get_running_loop()
            self.assertTrue(await loop.run_in_executor(None, dialing.wait, TIMEOUT_SECONDS))

            assert child_process.pid is not None
            os.kill(child_process.pid, signal.SIGTERM)
            await loop.run_in_executor(None, child_process.join, STOP_WHILE_DIALING_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
        finally:
            child_process.kill()
            child_process.join()

    async def test_a_child_manager_told_to_shut_down_first_never_marks_itself_ready(self) -> None:
        """A manager restarted in a retired resource removes a stale ready file and never writes a new one."""
        ready_directory = tempfile.TemporaryDirectory()
        ready_file = os.path.join(ready_directory.name, "ready")
        with open(ready_file, "w") as stale:
            stale.write("1\n")
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT), ready_file)
        await parent.bind()  # the child dials the address the parent bound
        parent.shutdown_requested = True
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent, ready_file)
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            await asyncio.wait_for(parent.child_gone.wait(), TIMEOUT_SECONDS)
            self.assertFalse(parent.ready_file_at_first_heartbeat, "the stale ready file goes on start")
            self.assertFalse(parent.ready_file_at_notification)
            await loop.run_in_executor(None, child_process.join, TIMEOUT_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
            self.assertFalse(os.path.exists(ready_file))
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()
            ready_directory.cleanup()

    async def test_a_child_manager_keeps_its_worker_while_its_parent_restarts(self) -> None:
        """A task submitted while the parent is gone runs, and the parent that returns admits the child."""
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent)
        restarted_parent = _FakeParent(parent.address)
        restarted_parent_task: Optional[asyncio.Future[None]] = None
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            with Client(scheduler_address=combo.scheduler_address) as client:
                future = client.submit(_add, 1, 1)
                self.assertEqual(await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS), 2)

                parent_task.cancel()
                parent.destroy()
                await asyncio.sleep(PARENT_DOWN_SECONDS)
                future = client.submit(_add, 2, 3)
                self.assertEqual(await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS), 5)

            await restarted_parent.bind()
            restarted_parent_task = asyncio.ensure_future(restarted_parent.run())
            async with asyncio.timeout(TIMEOUT_SECONDS):
                # A child says hello before each heartbeat until it hears that it is admitted.
                while restarted_parent.received[-2:] != ["WorkerManagerHeartbeat", "WorkerManagerHeartbeat"]:
                    await asyncio.sleep(0.1)
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            if restarted_parent_task is not None:
                restarted_parent_task.cancel()
            restarted_parent.destroy()
            combo.shutdown()
