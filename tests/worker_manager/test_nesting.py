import asyncio
import logging
import multiprocessing
import os
import signal
import socket
import sys
import tempfile
import time
import unittest
from typing import Callable, Dict, List, Optional

import psutil
from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import (
    BaseMessage,
    UnitAdmit,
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
from scaler.worker_manager import runner as runner_module
from scaler.worker_manager.native.worker_manager import NativeWorkerManager
from tests.utility.utility import logging_test_name
from tests.worker_manager import parent_subject

UNIT_ID = "unit-under-test"
TASK_SECONDS = 5
TIMEOUT_SECONDS = 60

# Long enough for the child to start a worker and run the task, had it been asked for one.
NO_WORKER_WAIT_SECONDS = 5

POLL_INTERVAL_SECONDS = 0.1

# Long enough that YMQ's own reconnect retries, which back off to 25.6 s, are mid-backoff when the parent returns.
PARENT_DOWN_SECONDS = 14
# A child dials every second and heartbeats every second, so a returned parent hears from it within 2 s.
PARENT_REACHED_WITHIN_SECONDS = 5
# YMQ's own retry reaches the parent about 25 s after the reset, and the child relinks 30 s after the last message.
RESET_PARENT_REACHED_WITHIN_SECONDS = 20
# A stopped parent leaves this long of the child's heartbeats unread, so its death resets the link.
STOPPED_PARENT_SECONDS = 2
# A child stuck reconnecting to a stranger grew by 1 GiB a second: stop it long before that hurts the machine.
MAX_CHILD_MEMORY_BYTES = 1024 * 1024 * 1024
# A child that waits this long for its parent warns and dials again: a few times within a drain of TASK_SECONDS.
SHORT_RELINK_SECONDS = 2
# A child's dial fails this fast while the parent is away, with the exit notification queued on it.
SHORT_DIAL_TIMEOUT_SECONDS = 1
# Longer than a failing dial, so that the notification sent on it is lost.
PARENT_AWAY_AFTER_SIGTERM_SECONDS = 3
# Outlasts the parent's absence and the child's redial, so that the child still drains when the parent returns.
AWAY_TASK_SECONDS = 12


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

    def __init__(
        self, address: AddressConfig, ready_file: Optional[str] = None, identity: bytes = b"fake-parent"
    ) -> None:
        self.address = address
        self.task_concurrency = 0
        self.shutdown_requested = False
        self.child_gone = asyncio.Event()
        self.received: List[str] = []
        self._ready_file = ready_file
        self.ready_file_at_first_heartbeat: Optional[bool] = None
        self.ready_file_at_notification: Optional[bool] = None
        self._backend = get_network_backend_from_env(io_threads=1)
        self._binder = self._backend.create_async_binder(identity=identity, callback=self._on_receive)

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

        if isinstance(message, WorkerManagerDisconnectNotification):
            if self._ready_file is not None:
                self.ready_file_at_notification = os.path.exists(self._ready_file)
            self.child_gone.set()
            return

        if isinstance(message, UnitHello):
            answer = UnitShutdown() if self.shutdown_requested else UnitAdmit()
            await self._binder.send(source, answer, detached=True)
            return

        assert isinstance(message, WorkerManagerHeartbeat)
        if self._ready_file is not None and self.ready_file_at_first_heartbeat is None:
            self.ready_file_at_first_heartbeat = os.path.exists(self._ready_file)
        await self._binder.send(source, WorkerManagerHeartbeatEcho(), detached=True)
        if self.shutdown_requested:
            await self._binder.send(source, UnitShutdown(), detached=True)
            return

        request = WorkerManagerCommand.DesiredTaskConcurrencyRequest(
            taskConcurrency=self.task_concurrency, capabilities=[]
        )
        await self._binder.send(
            source, WorkerManagerCommand(setDesiredTaskConcurrencyRequests=[request]), detached=True
        )


def _child_manager_process(
    combo: SchedulerClusterCombo,
    parent_address: AddressConfig,
    ready_file: Optional[str] = None,
    runner_constants: Optional[Dict[str, int]] = None,
    log_path: Optional[str] = None,
) -> multiprocessing.process.BaseProcess:
    manager = NativeWorkerManager(
        NativeWorkerManagerConfig(
            worker_manager_config=WorkerManagerConfig(
                scheduler_address=AddressConfig.from_string(combo.scheduler_address),
                worker_manager_id=WorkerManagerID.from_string("nesting-test"),
                max_task_concurrency=1,
            ),
            worker_config=WorkerConfig(heartbeat_interval_seconds=1),
            parent_address=parent_address,
            unit_id=UNIT_ID,
            ready_file=ready_file,
        )
    )
    if runner_constants is None:
        return multiprocessing.get_context("spawn").Process(target=manager.run)
    return multiprocessing.get_context("spawn").Process(
        target=_run_child_manager, args=(manager, runner_constants, log_path)
    )


def _run_child_manager(manager: NativeWorkerManager, runner_constants: Dict[str, int], log_path: Optional[str]) -> None:
    """Run the child with other waits in its runner, logging to `log_path`."""
    if log_path is not None:
        logging.basicConfig(filename=log_path, level=logging.INFO)
    for name, value in runner_constants.items():
        setattr(runner_module, name, value)
    manager.run()


def _live_workers(child_process: multiprocessing.process.BaseProcess) -> List[psutil.Process]:
    """The child's worker processes, without zombies and without the multiprocessing resource tracker."""
    return [
        child
        for child in psutil.Process(child_process.pid).children()
        if child.status() != psutil.STATUS_ZOMBIE and "resource_tracker" not in " ".join(child.cmdline())
    ]


async def _wait_until(predicate: Callable[[], bool], timeout_seconds: float) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while not predicate():
        if time.monotonic() > deadline:
            return False
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    return True


def _free_tcp_address() -> AddressConfig:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return AddressConfig(SocketType.tcp, "127.0.0.1", probe.getsockname()[1])


async def _start_parent_process(identity: str, address: AddressConfig) -> asyncio.subprocess.Process:
    parent = await asyncio.create_subprocess_exec(
        sys.executable, "-m", parent_subject.SUBJECT_MODULE, identity, repr(address), stdout=asyncio.subprocess.PIPE
    )
    assert parent.stdout is not None
    assert (await parent.stdout.readline()).strip() == b"bound"
    return parent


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
        child_process = _child_manager_process(combo, parent.address)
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
        child_process = _child_manager_process(combo, parent.address, ready_file)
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
    async def test_a_child_manager_leaves_its_parent_and_drains_on_sigterm(self) -> None:
        """SIGTERM tells the parent at once that the unit is gone and ends its heartbeats, then the task finishes."""
        ready_directory = tempfile.TemporaryDirectory()
        ready_file = os.path.join(ready_directory.name, "ready")
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT), ready_file)
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent.address, ready_file)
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
                await asyncio.wait_for(parent.child_gone.wait(), TASK_SECONDS)
                self.assertFalse(future.done(), "the parent hears of the exit before the task ends")
                heartbeats_at_notification = parent.received.count("WorkerManagerHeartbeat")

                ready_file_during_drain = await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS)

            self.assertTrue(ready_file_during_drain, "the ready file stays while a worker drains")
            with open(start_log_path) as start_log:
                self.assertEqual(len(start_log.readlines()), 1, "the drained task must run once, not restart")

            await loop.run_in_executor(None, child_process.join, TIMEOUT_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
            self.assertEqual(parent.received.count("WorkerManagerHeartbeat"), heartbeats_at_notification)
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

    @unittest.skipIf(sys.platform == "win32", "SIGTERM drains only on POSIX")
    async def test_a_child_manager_that_left_its_parent_dials_it_no_more(self) -> None:
        """While the child drains after SIGTERM, its parent says nothing more: the child neither warns nor dials it."""
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        log_fd, log_path = tempfile.mkstemp(prefix="scaler_drain_", suffix=".log")
        os.close(log_fd)
        start_log_fd, start_log_path = tempfile.mkstemp(prefix="scaler_drain_start_", suffix=".log")
        os.close(start_log_fd)
        relink = {"WORKER_MANAGER_PARENT_RELINK_SECONDS": SHORT_RELINK_SECONDS}
        child_process = _child_manager_process(combo, parent.address, runner_constants=relink, log_path=log_path)
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            with Client(scheduler_address=combo.scheduler_address) as client:
                future = client.submit(_record_start_then_sleep, start_log_path, TASK_SECONDS)
                while os.path.getsize(start_log_path) == 0:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)

                assert child_process.pid is not None
                os.kill(child_process.pid, signal.SIGTERM)
                await asyncio.wait_for(parent.child_gone.wait(), TASK_SECONDS)
                await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS)

            await loop.run_in_executor(None, child_process.join, TIMEOUT_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
            with open(log_path) as log:
                after_sigterm = log.read().split("received SIGTERM", 1)[1]
            self.assertNotIn("dialing it again", after_sigterm)
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()
            os.unlink(log_path)
            os.unlink(start_log_path)

    @unittest.skipIf(sys.platform == "win32", "SIGTERM drains only on POSIX")
    async def test_a_child_manager_tells_the_parent_that_comes_back_that_it_left(self) -> None:
        """The exit notification of a SIGTERM while the parent is away goes down with the failing dial.

        The child sends it again to the parent that answers, and sends no heartbeat.
        """
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        dial_timeout = {"WORKER_MANAGER_PARENT_DIAL_TIMEOUT_SECONDS": SHORT_DIAL_TIMEOUT_SECONDS}
        child_process = _child_manager_process(combo, parent.address, runner_constants=dial_timeout)
        restarted_parent = _FakeParent(parent.address, identity=b"restarted-parent")
        restarted_parent_task: Optional[asyncio.Future[None]] = None
        start_log_fd, start_log_path = tempfile.mkstemp(prefix="scaler_away_", suffix=".log")
        os.close(start_log_fd)
        loop = asyncio.get_running_loop()
        try:
            child_process.start()

            with Client(scheduler_address=combo.scheduler_address) as client:
                future = client.submit(_record_start_then_sleep, start_log_path, AWAY_TASK_SECONDS)
                while os.path.getsize(start_log_path) == 0:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)

                parent_task.cancel()
                parent.destroy()
                await asyncio.sleep(SHORT_DIAL_TIMEOUT_SECONDS)  # the child dials the parent that is gone
                assert child_process.pid is not None
                os.kill(child_process.pid, signal.SIGTERM)
                await asyncio.sleep(PARENT_AWAY_AFTER_SIGTERM_SECONDS)

                await restarted_parent.bind()
                restarted_parent_task = asyncio.ensure_future(restarted_parent.run())
                await asyncio.wait_for(restarted_parent.child_gone.wait(), PARENT_REACHED_WITHIN_SECONDS)
                self.assertEqual(restarted_parent.received, ["WorkerManagerDisconnectNotification"])
                await loop.run_in_executor(None, future.result, TIMEOUT_SECONDS)

            await loop.run_in_executor(None, child_process.join, TIMEOUT_SECONDS)
            self.assertEqual(child_process.exitcode, 0)
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            if restarted_parent_task is not None:
                restarted_parent_task.cancel()
            restarted_parent.destroy()
            combo.shutdown()
            os.unlink(start_log_path)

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
        child_process = _child_manager_process(combo, parent.address, ready_file)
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

    async def test_a_child_manager_keeps_its_workers_while_its_parent_restarts(self) -> None:
        """A task submitted while the parent is gone runs.

        The parent, restarted 14 s later, hears from the child within 5 s.
        """
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()
        parent.task_concurrency = 1
        combo = SchedulerClusterCombo(n_workers=0)
        parent_task = asyncio.ensure_future(parent.run())
        child_process = _child_manager_process(combo, parent.address)
        restarted_parent = _FakeParent(parent.address, identity=b"restarted-parent")
        restarted_parent_task: Optional[asyncio.Future[None]] = None
        loop = asyncio.get_running_loop()
        try:
            child_process.start()
            with Client(scheduler_address=combo.scheduler_address) as client:
                first = client.submit(_add, 1, 1)
                self.assertEqual(await loop.run_in_executor(None, first.result, TIMEOUT_SECONDS), 2)

                parent_task.cancel()
                parent.destroy()

                second = client.submit(_add, 2, 3)
                self.assertEqual(await loop.run_in_executor(None, second.result, TIMEOUT_SECONDS), 5)

            await asyncio.sleep(PARENT_DOWN_SECONDS)
            await restarted_parent.bind()
            restarted_parent.task_concurrency = 1
            restarted_parent_task = asyncio.ensure_future(restarted_parent.run())
            self.assertTrue(await _wait_until(lambda: bool(restarted_parent.received), PARENT_REACHED_WITHIN_SECONDS))
            self.assertTrue(child_process.is_alive())
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            parent_task.cancel()
            if restarted_parent_task is not None:
                restarted_parent_task.cancel()
            restarted_parent.destroy()
            combo.shutdown()

    @unittest.skipIf(sys.platform == "win32", "needs SIGSTOP to keep the parent from reading the child's heartbeats")
    async def test_a_child_manager_relinks_when_its_parent_dies_with_unread_heartbeats(self) -> None:
        """A parent killed while the child's heartbeats sit unread resets the link, which YMQ retries on its own.

        The child keeps its worker, and does not loop on the restarted parent's new identity.
        The parent, restarted 14 s later, hears from it.
        """
        address = _free_tcp_address()
        combo = SchedulerClusterCombo(n_workers=0)
        parents: List[asyncio.subprocess.Process] = []
        child_process = _child_manager_process(combo, address)
        try:
            parents.append(await _start_parent_process("first-parent", address))
            child_process.start()
            self.assertTrue(await _wait_until(lambda: len(_live_workers(child_process)) == 1, TIMEOUT_SECONDS))
            worker = _live_workers(child_process)[0]

            os.kill(parents[0].pid, signal.SIGSTOP)  # pyrefly: ignore[missing-attribute, unused-ignore]
            await asyncio.sleep(STOPPED_PARENT_SECONDS)
            os.kill(parents[0].pid, signal.SIGKILL)  # pyrefly: ignore[missing-attribute, unused-ignore]
            await parents[0].wait()
            await asyncio.sleep(PARENT_DOWN_SECONDS)

            parents.append(await _start_parent_process("restarted-parent", address))
            restarted_stdout = parents[1].stdout
            assert restarted_stdout is not None
            heartbeat = asyncio.ensure_future(restarted_stdout.readline())
            child_memory = psutil.Process(child_process.pid)
            deadline = time.monotonic() + RESET_PARENT_REACHED_WITHIN_SECONDS
            while not heartbeat.done() and time.monotonic() < deadline:
                self.assertLess(child_memory.memory_info().rss, MAX_CHILD_MEMORY_BYTES)
                await asyncio.sleep(POLL_INTERVAL_SECONDS)

            self.assertTrue(heartbeat.done(), "the restarted parent heard nothing from the child")
            self.assertEqual(heartbeat.result().strip(), b"heartbeat")
            self.assertTrue(
                worker.is_running() and worker.status() != psutil.STATUS_ZOMBIE, "the child kept its worker"
            )
        finally:
            if child_process.is_alive():
                child_process.kill()
                child_process.join()
            for parent in parents:
                if parent.returncode is None:
                    parent.kill()
                    await parent.wait()
            combo.shutdown()
