import asyncio
import errno
import functools
import time
import unittest
from concurrent.futures import Future
from typing import Any, Awaitable, Callable, Optional, Set, Type, cast
from unittest.mock import Mock, patch

from typing_extensions import override

from scaler.client.agent.agent_future import AgentFuture
from scaler.client.agent.client_agent import ClientAgent
from scaler.client.agent.future_manager import ClientFutureManager
from scaler.client.agent.heartbeat_manager import ClientHeartbeatManager
from scaler.client.serializer.default import DefaultSerializer
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncConnector, NetworkBackend
from scaler.io.ymq import ConnectorSocketClosedByRemoteEndError, ErrorCode
from scaler.protocol.capnp import BaseMessage, ClientDisconnect, TaskLog
from scaler.utility.exceptions import ClientQuitError, DisconnectedError, ObjectStorageException
from scaler.utility.identifiers import ClientID

SCHEDULER = "tcp://127.0.0.1:1"
OBJECT_STORAGE = "tcp://127.0.0.1:2"
TIMEOUT_SECONDS = 1
WALL_CLOCK_JUMP_SECONDS = 3600

CONNECTION_CLOSED = ConnectorSocketClosedByRemoteEndError(ErrorCode.ConnectorSocketClosedByRemoteEnd, "closed")


class _FakeConnector:
    """Connects and then waits for messages, unless it is given an error to raise instead."""

    callback: Callable[[BaseMessage], Awaitable[None]]  # set by the agent

    def __init__(
        self, address: str, connect_error: Optional[Exception] = None, routine_error: Optional[Exception] = None
    ) -> None:
        self.address = AddressConfig.from_string(address)
        self.is_destroyed = False

        self._connect_error = connect_error
        self._routine_error = routine_error

    async def connect(self, *_args: Any, **_kwargs: Any) -> None:
        if self._connect_error is not None:
            raise self._connect_error

    async def routine(self) -> None:
        if self._routine_error is not None:
            raise self._routine_error

        await asyncio.Event().wait()

    async def send(self, message: BaseMessage, *, detached: bool) -> None:
        pass

    def destroy(self) -> None:
        self.is_destroyed = True


class _BusySchedulerConnector(_FakeConnector):
    """A scheduler that sends messages for a while, but never gets to answer a heartbeat."""

    MESSAGE_INTERVAL_SECONDS = 0.1
    BUSY_SECONDS = 2 * TIMEOUT_SECONDS

    def __init__(self) -> None:
        super().__init__(SCHEDULER)
        self._idle_at = time.monotonic() + self.BUSY_SECONDS

    @override
    async def routine(self) -> None:
        await asyncio.sleep(self.MESSAGE_INTERVAL_SECONDS)
        if time.monotonic() < self._idle_at:
            await self.callback(TaskLog(taskId=b"", logType=TaskLog.LogType.stdout, content=""))


class _LeavingClientConnector(_FakeConnector):
    """A client that calls `disconnect()`."""

    @override
    async def routine(self) -> None:
        await self.callback(ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect))


class _DetachingConnector(_FakeConnector):
    """Sends a detached message as YMQ's connector does: in the next iteration of the event loop."""

    def __init__(self, address: str) -> None:
        super().__init__(address)
        self.sent_message_types: Set[Type[BaseMessage]] = set()

    @override
    async def send(self, message: BaseMessage, *, detached: bool) -> None:
        assert detached
        self._sending = asyncio.ensure_future(self._send(message))

    async def _send(self, message: BaseMessage) -> None:
        if not self.is_destroyed:
            self.sent_message_types.add(type(message))


class TestClientHeartbeatManager(unittest.IsolatedAsyncioTestCase):
    async def test_a_process_that_was_stopped_is_disconnected(self) -> None:
        """Such as a suspended laptop. The messages that it reads first are from before the scheduler dropped it."""
        manager = ClientHeartbeatManager(TIMEOUT_SECONDS, storage_address_future=Future())
        manager.register(connector_external=cast(AsyncConnector, _FakeConnector(SCHEDULER)))
        await manager.routine()

        with patch("time.monotonic", return_value=time.monotonic() + 2 * TIMEOUT_SECONDS):
            manager.notice_scheduler_activity()
            with self.assertRaisesRegex(DisconnectedError, "did not answer"):
                await manager.routine()

    async def test_a_wall_clock_jump_does_not_disconnect(self) -> None:
        """Such as an NTP correction. Only the time that passed counts toward the death timeout."""
        manager = ClientHeartbeatManager(TIMEOUT_SECONDS, storage_address_future=Future())
        manager.register(connector_external=cast(AsyncConnector, _FakeConnector(SCHEDULER)))

        with patch("time.time", return_value=time.time() + WALL_CLOCK_JUMP_SECONDS):
            manager.notice_scheduler_activity()
            await manager.routine()


class TestClientAgentEnd(unittest.IsolatedAsyncioTestCase):
    """Whatever ends the agent, every future and every later call of the client raises one error that says why."""

    async def test_the_scheduler_cannot_be_reached(self) -> None:
        for connect_error, reason in (
            (CONNECTION_CLOSED, f": {CONNECTION_CLOSED.message}"),
            (TimeoutError(), f" within {TIMEOUT_SECONDS} seconds"),
        ):
            with self.subTest(connect_error=type(connect_error).__name__):
                await self._run_agent(scheduler=_FakeConnector(SCHEDULER, connect_error=connect_error))
                self._assert_end(DisconnectedError, f"cannot connect to scheduler {SCHEDULER}{reason}")

    async def test_the_object_storage_cannot_be_reached(self) -> None:
        await self._run_agent(object_storage=_FakeConnector(OBJECT_STORAGE, connect_error=CONNECTION_CLOSED))
        self._assert_end(
            DisconnectedError, f"cannot connect to object storage {OBJECT_STORAGE}: {CONNECTION_CLOSED.message}"
        )

    async def test_the_scheduler_is_silent(self) -> None:
        await self._run_agent()
        self._assert_end(DisconnectedError, f"scheduler {SCHEDULER} did not answer for {TIMEOUT_SECONDS} seconds")

    async def test_a_scheduler_that_sends_anything_is_not_silent(self) -> None:
        start = time.monotonic()
        await self._run_agent(scheduler=_BusySchedulerConnector())
        self._assert_end(DisconnectedError, f"scheduler {SCHEDULER} did not answer for {TIMEOUT_SECONDS} seconds")
        self.assertGreater(time.monotonic() - start, _BusySchedulerConnector.BUSY_SECONDS)

    async def test_the_scheduler_closes_the_connection(self) -> None:
        await self._run_agent(scheduler=_FakeConnector(SCHEDULER, routine_error=CONNECTION_CLOSED))
        self._assert_end(
            DisconnectedError, f"lost the connection to scheduler {SCHEDULER}: {CONNECTION_CLOSED.message}"
        )

    async def test_the_object_storage_is_lost(self) -> None:
        lost = ObjectStorageException("connection failure to object storage server.")
        await self._run_agent(object_storage=_FakeConnector(OBJECT_STORAGE, routine_error=lost))
        self._assert_end(DisconnectedError, f"lost the connection to object storage {OBJECT_STORAGE}")

    async def test_the_client_disconnects(self) -> None:
        await self._run_agent(client=_FakeConnector(SCHEDULER, routine_error=ClientQuitError("disconnected")))
        self._assert_end(ClientQuitError, "disconnected")

    async def test_the_client_tells_the_scheduler_that_it_leaves(self) -> None:
        """Without this message, the scheduler keeps the tasks and objects of the client until its timeout."""
        scheduler = _DetachingConnector(SCHEDULER)
        await self._run_agent(client=_LeavingClientConnector(SCHEDULER), scheduler=scheduler)
        self.assertIn(ClientDisconnect, scheduler.sent_message_types)

    async def test_a_defect_is_also_raised_in_the_agent(self) -> None:
        with self.assertRaisesRegex(TypeError, "a defect"):
            await self._run_agent(scheduler=_FakeConnector(SCHEDULER, routine_error=TypeError("a defect")))

        self._assert_end(DisconnectedError, "the client stopped: TypeError('a defect')")

    def test_too_many_open_files(self) -> None:
        """The client raises why the agent has no event loop, instead of waiting for it."""
        agent = self._create_agent(*(_FakeConnector(SCHEDULER) for _ in range(3)))
        with patch("asyncio.new_event_loop", side_effect=OSError(errno.EMFILE, "Too many open files")):
            agent.run()

        with self.assertRaisesRegex(OSError, "Too many open files"):
            agent._loop.result(timeout=0)

    async def _run_agent(
        self,
        client: Optional[_FakeConnector] = None,
        scheduler: Optional[_FakeConnector] = None,
        object_storage: Optional[_FakeConnector] = None,
    ) -> None:
        """Runs an agent until one of its connectors ends it, with a coroutine that is still running by then."""
        client = client or _FakeConnector(SCHEDULER)
        scheduler = scheduler or _FakeConnector(SCHEDULER)
        object_storage = object_storage or _FakeConnector(OBJECT_STORAGE)
        agent = self._create_agent(client, scheduler, object_storage)

        self.running_future = AgentFuture(asyncio.sleep(TIMEOUT_SECONDS * 1000))
        self.future_manager.add_agent_future(self.running_future, asyncio.get_running_loop())

        try:
            await agent._run()
        finally:
            await asyncio.sleep(0)  # a cancelled coroutine ends in the next iteration
            self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()}, "they would keep a browser busy")
            self.assertTrue(client.is_destroyed and scheduler.is_destroyed and object_storage.is_destroyed)

    def _create_agent(
        self, client: _FakeConnector, scheduler: _FakeConnector, object_storage: _FakeConnector
    ) -> ClientAgent:
        def create(
            connector: _FakeConnector, identity: bytes, callback: Callable[[BaseMessage], Awaitable[None]]
        ) -> Any:
            connector.callback = callback
            return connector

        backend = Mock(spec=NetworkBackend)
        backend.create_async_connector.side_effect = functools.partial(create, scheduler)
        backend.create_async_object_storage_connector.return_value = object_storage

        self.future_manager = ClientFutureManager(DefaultSerializer())
        return ClientAgent(
            identity=ClientID.generate_client_id(),
            scheduler_address=AddressConfig.from_string(SCHEDULER),
            network_backend=backend,
            future_manager=self.future_manager,
            timeout_seconds=TIMEOUT_SECONDS,
            heartbeat_interval_seconds=TIMEOUT_SECONDS,
            serializer=DefaultSerializer(),
            internal_connector_factory=functools.partial(create, client),
            object_storage_address=OBJECT_STORAGE,
        )

    def _assert_end(self, exception_type: type, message: str) -> None:
        raised_by_calls = self.future_manager.get_end()

        for exception in (raised_by_calls, self.running_future.exception(timeout=0)):
            self.assertIs(type(exception), exception_type)
            self.assertEqual(str(exception), message)


if __name__ == "__main__":
    unittest.main()
