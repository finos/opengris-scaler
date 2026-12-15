import abc
import asyncio
from concurrent.futures import Future
from typing import Any, Callable, Coroutine, Optional, TypeVar

from scaler.client.agent.agent_future import AgentFuture
from scaler.io.mixins import AsyncObjectStorageConnector, SyncConnector
from scaler.protocol.capnp import (
    ClientDisconnect,
    ClientHeartbeatEcho,
    ClientShutdownResponse,
    GraphTask,
    ObjectInstruction,
    Task,
    TaskCancelConfirm,
    TaskResult,
)

T = TypeVar("T")


class ClientAgentBridge(abc.ABC):
    """Bridges a synchronous ``Client`` to an asynchronous ``ClientAgent``.

    Implementations encapsulate the lifecycle of the agent (start/stop/wait)
    and expose a ``SyncConnector``-compatible handle that delivers messages
    from the ``Client`` to the agent's receive handler.
    """

    @abc.abstractmethod
    def start(self) -> None:
        """Start the agent. Must be called exactly once, before any other method."""

    @property
    @abc.abstractmethod
    def connector(self) -> SyncConnector:
        """Return the ``SyncConnector`` the ``Client`` uses to talk to the agent.

        Only valid after ``start()`` has returned.
        """

    @abc.abstractmethod
    def is_alive(self) -> bool:
        """Return True if the agent is still running."""

    @abc.abstractmethod
    def join(self) -> None:
        """Wait for the agent to fully stop. Safe to call multiple times."""

    @abc.abstractmethod
    def run_in_agent(self, coroutine: Coroutine[Any, Any, T]) -> Future[T]:
        """Run a coroutine on the agent's event loop, and return a future that completes with its result.

        If the agent ends first, the future completes with what ended it.

        Can be called from any thread, including from the agent's event loop itself.
        """

    @abc.abstractmethod
    def run_callbacks(self, callbacks: Callable[[], None]) -> None:
        """Run the done callbacks of a future, which may use the client or take longer than the client timeout.

        Runs them outside of the agent's event loop wherever a thread can start.
        """

    @abc.abstractmethod
    async def object_storage_connector(self) -> AsyncObjectStorageConnector:
        """Return the agent's object storage connector, once it is connected.

        Must be awaited from the agent's event loop, e.g. from within ``run_in_agent()``.
        """


class HeartbeatManager(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def notice_scheduler_activity(self) -> None:
        """The scheduler sent a message, of any type: while it is busy, its heartbeat echoes come late."""
        raise NotImplementedError()

    @abc.abstractmethod
    async def send_heartbeat(self) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_heartbeat_echo(self, heartbeat: ClientHeartbeatEcho) -> None:
        raise NotImplementedError()


class TimeoutManager(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def update_last_seen_time(self) -> None:
        raise NotImplementedError()


class ObjectManager(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    async def on_object_instruction(self, object_instruction: ObjectInstruction) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def on_task_result(self, result: TaskResult) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def clear_all_objects(self) -> None:
        raise NotImplementedError()


class TaskManager(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    async def on_new_task(self, task: Task) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_new_graph_task(self, task: GraphTask) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_task_result(self, result: TaskResult) -> None:
        raise NotImplementedError()


class FutureManager(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def add_future(self, future: Future[Any]) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def cancel_all_futures(self, timeout_seconds: Optional[float] = None) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def add_agent_future(self, future: AgentFuture[Any], loop: asyncio.AbstractEventLoop) -> None:
        """Starts `future` on the agent's event loop, or completes it with what ended the agent."""
        raise NotImplementedError()

    @abc.abstractmethod
    def end_all_futures(self, end: Exception) -> None:
        """Completes every future with what ended the agent, also the ones that are added later."""
        raise NotImplementedError()

    @abc.abstractmethod
    def get_end(self) -> Optional[Exception]:
        """Returns what ended the agent, None while it runs.

        A new exception each time, as the one that a call raises keeps the frames of its caller alive.
        """
        raise NotImplementedError()

    @abc.abstractmethod
    def on_task_result(self, result: TaskResult) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def on_task_cancel_confirm(self, cancel_confirm: TaskCancelConfirm) -> None:
        raise NotImplementedError()


class DisconnectManager(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    async def on_client_disconnect(self, disconnect: ClientDisconnect) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_client_shutdown_response(self, response: ClientShutdownResponse) -> None:
        raise NotImplementedError()
