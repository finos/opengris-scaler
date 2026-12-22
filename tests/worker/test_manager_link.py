import asyncio
import os
import subprocess
import sys
import time
import unittest
from typing import List, Optional
from unittest import mock

import psutil
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import Span, Status
from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.config.defaults import (
    DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
    DEFAULT_IO_THREADS,
    DEFAULT_LOGGING_LEVEL,
    DEFAULT_LOGGING_PATHS,
    DEFAULT_PER_WORKER_QUEUE_SIZE,
    DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
)
from scaler.config.types.address import AddressConfig, SocketType
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import (
    BaseMessage,
    OtelBatch,
    UnitAdmit,
    UnitHello,
    UnitShutdown,
    WorkerDisconnectNotification,
    WorkerHeartbeat,
    WorkerHeartbeatEcho,
)
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from scaler.utility.otel import empty_trace_context
from scaler.worker.worker import Worker
from tests.utility.otel.test_otel import FAST_EXPORT_ENVIRONMENT, WINDOWS_STOP_LOSES_OTEL_BATCHES
from tests.utility.utility import logging_test_name

if sys.platform == "win32":
    import _winapi

UNIT_ID = "unit-under-test"
TIMEOUT_SECONDS = 60
POLL_INTERVAL_SECONDS = 0.01

# longer than the test runs, so the worker still holds the task when it stops
LONG_TASK_SECONDS = 600


class _FakeManager:
    """Plays a worker manager: admits its one worker, echoes each heartbeat, and records what the worker sends."""

    def __init__(self, address: AddressConfig, refuse: bool = False) -> None:
        self.address = address
        self.refuse = refuse
        self.received: List[str] = []
        self.relayed: List[OtelBatch] = []
        self.worker_pid: Optional[int] = None
        self.children_at_disconnect: Optional[List[psutil.Process]] = None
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
        assert source == UNIT_ID.encode(), "the worker dials with its unit id as identity"
        self.received.append(type(message).__name__)

        if isinstance(message, OtelBatch):
            self.relayed.append(message)
        elif isinstance(message, UnitHello):
            await self._binder.send(source, UnitShutdown() if self.refuse else UnitAdmit(), detached=True)
        elif isinstance(message, WorkerHeartbeat):
            await self._binder.send(source, WorkerHeartbeatEcho(), detached=True)
            self.heartbeat.set()
        elif isinstance(message, WorkerDisconnectNotification):
            # a real manager reaps the worker on this message: on Windows with TerminateProcess, which orphans children
            assert self.worker_pid is not None
            self.children_at_disconnect = _live_children(self.worker_pid)
            self.disconnected.set()


def noop_sleep(seconds: float) -> float:
    # a Python function: Python 3.11 cannot read the signature of the builtin time.sleep, which submit needs
    time.sleep(seconds)
    return seconds


def _relayed_spans(manager: _FakeManager, name: str) -> List[Span]:
    spans: List[Span] = []
    for batch in manager.relayed:
        if OtelBatch.Signal(batch.signal) != OtelBatch.Signal.traces:
            continue
        for resource_spans in ExportTraceServiceRequest.FromString(bytes(batch.payload)).resource_spans:
            for scope_spans in resource_spans.scope_spans:
                spans.extend(span for span in scope_spans.spans if span.name == name)
    return spans


async def _wait_for_relayed_span(manager: _FakeManager, name: str) -> Span:
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while not (spans := _relayed_spans(manager, name)):
        assert time.monotonic() < deadline, f"timed out waiting for a relayed {name} span"
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
    return spans[0]


def _live_children(pid: int) -> List[psutil.Process]:
    """The children of a process that have not exited."""
    return [child for child in psutil.Process(pid).children(recursive=True) if _is_live(child)]


def _is_live(process: psutil.Process) -> bool:
    if sys.platform == "win32":  # psutil takes a process for running while Windows lists it, a moment past its exit
        try:
            handle = _winapi.OpenProcess(_winapi.SYNCHRONIZE, False, process.pid)
        except OSError:  # Windows no longer lists it
            return False
        try:
            return _winapi.WaitForSingleObject(handle, 0) == _winapi.WAIT_TIMEOUT
        finally:
            _winapi.CloseHandle(handle)

    try:
        return process.status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


def _worker(combo: SchedulerClusterCombo, manager: _FakeManager, otel_relay: bool = False) -> Worker:
    return Worker(
        event_loop="builtin",
        name="manager_link",
        address=AddressConfig.from_string(combo.scheduler_address),
        object_storage_address=None,
        preload=None,
        capabilities=CapabilitiesConfig(),
        io_threads=DEFAULT_IO_THREADS,
        task_queue_size=DEFAULT_PER_WORKER_QUEUE_SIZE,
        heartbeat_interval_seconds=1,
        garbage_collect_interval_seconds=DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
        trim_memory_threshold_bytes=DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
        death_timeout_seconds=TIMEOUT_SECONDS,
        hard_processor_suspend=False,
        otel_relay=otel_relay,
        otel_endpoint=None,
        logging_paths=DEFAULT_LOGGING_PATHS,
        logging_level=DEFAULT_LOGGING_LEVEL,
        worker_manager_id=WorkerManagerID(b"fake-manager"),
        worker_manager_address=manager.address,
        unit_id=UNIT_ID,
        trace_context=empty_trace_context(),
    )


class TestWorkerManagerLink(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    async def test_a_worker_heartbeats_its_manager_and_reports_its_exit(self) -> None:
        """The worker heartbeats its manager, and reports its exit only once its processors have exited."""
        combo = SchedulerClusterCombo(n_workers=0)
        manager = _FakeManager(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await manager.bind()  # the worker dials the address the manager bound
        manager_task = asyncio.ensure_future(manager.run())
        worker = _worker(combo, manager)
        loop = asyncio.get_running_loop()
        try:
            worker.start()
            manager.worker_pid = worker.pid
            await asyncio.wait_for(manager.heartbeat.wait(), TIMEOUT_SECONDS)

            # Closing the scheduler ends the worker through its teardown on every platform; terminate() would not on
            # Windows, where it is TerminateProcess.
            await loop.run_in_executor(None, combo.shutdown)
            await asyncio.wait_for(manager.disconnected.wait(), TIMEOUT_SECONDS)
            await loop.run_in_executor(None, worker.join, TIMEOUT_SECONDS)
            self.assertEqual(manager.children_at_disconnect, [], "the worker reported its exit before its processors")
        finally:
            if worker.is_alive():
                worker.kill()
                worker.join()
            manager_task.cancel()
            manager.destroy()
            combo.shutdown()

    @unittest.skipIf(sys.platform == "win32", WINDOWS_STOP_LOSES_OTEL_BATCHES)
    async def test_a_worker_that_stops_holding_a_task_ends_its_task_span_as_an_error(self) -> None:
        # A fake manager, because a real one loses the worker's last batch as it stops: see #1129.
        combo = SchedulerClusterCombo(n_workers=0)
        manager = _FakeManager(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await manager.bind()
        manager_task = asyncio.ensure_future(manager.run())
        with mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT):
            worker = _worker(combo, manager, otel_relay=True)
            worker.start()
        manager.worker_pid = worker.pid
        client = Client(address=combo.get_address())
        loop = asyncio.get_running_loop()
        try:
            client.submit(noop_sleep, LONG_TASK_SECONDS)
            await _wait_for_relayed_span(manager, "scaler.worker.queued")  # it ends as the task reaches a processor

            worker.terminate()
            await asyncio.wait_for(manager.disconnected.wait(), TIMEOUT_SECONDS)

            worker_task = await _wait_for_relayed_span(manager, "scaler.worker.task")
            self.assertEqual(worker_task.status.code, Status.STATUS_CODE_ERROR)
            self.assertEqual([event.name for event in worker_task.events], ["worker_exited"])
        finally:
            await loop.run_in_executor(None, client.disconnect)
            if worker.is_alive():
                worker.kill()
            worker.join()
            manager_task.cancel()
            manager.destroy()
            combo.shutdown()

    async def test_an_admitted_worker_records_its_admission_on_its_start_span(self) -> None:
        """The start span of an admitted worker carries an admitted event, and ends OK once it reaches the scheduler."""
        combo = SchedulerClusterCombo(n_workers=0)
        manager = _FakeManager(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await manager.bind()
        manager_task = asyncio.ensure_future(manager.run())
        with mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT):
            worker = _worker(combo, manager, otel_relay=True)
            worker.start()
        manager.worker_pid = worker.pid
        try:
            start = await _wait_for_relayed_span(manager, "scaler.worker.start")
            self.assertEqual(start.status.code, Status.STATUS_CODE_OK)
            self.assertEqual([event.name for event in start.events], ["admitted"])
        finally:
            if worker.is_alive():
                worker.kill()
            worker.join()
            manager_task.cancel()
            manager.destroy()
            combo.shutdown()

    @unittest.skipIf(sys.platform == "win32", WINDOWS_STOP_LOSES_OTEL_BATCHES)
    async def test_a_refused_worker_ends_its_start_span_without_an_error(self) -> None:
        """A refusal is the manager's decision, not a fault: the start span carries a refused event and no error."""
        combo = SchedulerClusterCombo(n_workers=0)
        manager = _FakeManager(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT), refuse=True)
        await manager.bind()
        manager_task = asyncio.ensure_future(manager.run())
        with mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT):
            worker = _worker(combo, manager, otel_relay=True)
            worker.start()
        manager.worker_pid = worker.pid
        try:
            start = await _wait_for_relayed_span(manager, "scaler.worker.start")
            self.assertEqual(start.status.code, Status.STATUS_CODE_UNSET)
            self.assertEqual([event.name for event in start.events], ["refused"])
        finally:
            if worker.is_alive():
                worker.kill()
            worker.join()
            manager_task.cancel()
            manager.destroy()
            combo.shutdown()

    async def test_a_refused_worker_quits_without_serving(self) -> None:
        """A worker the manager refuses at its hello sends no heartbeat, so it never dials the scheduler."""
        combo = SchedulerClusterCombo(n_workers=0)
        manager = _FakeManager(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT), refuse=True)
        await manager.bind()
        manager_task = asyncio.ensure_future(manager.run())
        worker = _worker(combo, manager)
        loop = asyncio.get_running_loop()
        try:
            worker.start()
            manager.worker_pid = worker.pid
            await asyncio.wait_for(manager.disconnected.wait(), TIMEOUT_SECONDS)
            await loop.run_in_executor(None, worker.join, TIMEOUT_SECONDS)
            self.assertEqual(manager.received, ["UnitHello", "WorkerDisconnectNotification"])
            self.assertEqual(worker.exitcode, 0)
        finally:
            if worker.is_alive():
                worker.kill()
                worker.join()
            manager_task.cancel()
            manager.destroy()
            combo.shutdown()


class TestLiveChildren(unittest.TestCase):
    def test_a_running_child_is_live(self) -> None:
        """A child that has not exited counts as live."""
        child = subprocess.Popen([sys.executable, "-c", "input()"], stdin=subprocess.PIPE)
        self.addCleanup(child.communicate, b"\n")

        self.assertIn(child.pid, [process.pid for process in _live_children(os.getpid())])

    def test_an_exited_child_is_not_live(self) -> None:
        """A child stops counting as live the moment it exits, though Windows can list it a moment longer."""
        child = subprocess.Popen([sys.executable, "-c", "input()"], stdin=subprocess.PIPE)
        process = psutil.Process(child.pid)
        child.communicate(b"\n")

        self.assertFalse(_is_live(process))

    @unittest.skipIf(sys.platform == "win32", "zombie processes are POSIX only")
    def test_an_exited_child_still_listed_is_not_live(self) -> None:
        """A child that exited but stays listed as a zombie does not count as live."""
        child = subprocess.Popen([sys.executable, "-c", "pass"])
        self.addCleanup(child.wait)
        process = psutil.Process(child.pid)
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while process.status() != psutil.STATUS_ZOMBIE:  # exited, and left unreaped until the cleanup
            self.assertLess(time.monotonic(), deadline, "the child did not exit")
            time.sleep(POLL_INTERVAL_SECONDS)

        self.assertNotIn(child.pid, [process.pid for process in _live_children(os.getpid())])
