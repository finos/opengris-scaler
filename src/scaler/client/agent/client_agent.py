import asyncio
import concurrent.futures
import logging
import sys
import threading
from typing import Awaitable, Callable, Optional

from typing_extensions import override

from scaler.client.agent.disconnect_manager import ClientDisconnectManager
from scaler.client.agent.future_manager import ClientFutureManager
from scaler.client.agent.heartbeat_manager import ClientHeartbeatManager
from scaler.client.agent.object_manager import ClientObjectManager
from scaler.client.agent.task_manager import ClientTaskManager
from scaler.client.serializer.mixins import Serializer
from scaler.config.common.security import SecurityConfig
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncConnector, AsyncObjectStorageConnector, ConnectorRemoteType, NetworkBackend
from scaler.io.ymq import YMQException
from scaler.protocol.capnp import (
    BaseMessage,
    ClientDisconnect,
    ClientHeartbeatEcho,
    ClientShutdownResponse,
    GraphTask,
    ObjectInstruction,
    Task,
    TaskCancel,
    TaskCancelConfirm,
    TaskLog,
    TaskResult,
)
from scaler.utility.event_loop import create_async_loop_routine, run_task_forever
from scaler.utility.exceptions import ClientQuitException, DisconnectedError, ObjectStorageException
from scaler.utility.identifiers import ClientID

logger = logging.getLogger(__name__)


class ClientAgent(threading.Thread):
    def __init__(
        self,
        identity: ClientID,
        scheduler_address: AddressConfig,
        network_backend: NetworkBackend,
        future_manager: ClientFutureManager,
        timeout_seconds: int,
        heartbeat_interval_seconds: int,
        serializer: Serializer,
        internal_connector_factory: Callable[..., AsyncConnector],
        object_storage_address: Optional[str] = None,
        security_config: Optional[SecurityConfig] = None,
    ) -> None:
        threading.Thread.__init__(self, daemon=True)

        self._timeout_seconds = timeout_seconds
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._serializer = serializer
        self._security_config = security_config

        self._identity = identity
        self._scheduler_address = scheduler_address
        self._network_backend = network_backend

        self._object_storage_address: concurrent.futures.Future[AddressConfig] = concurrent.futures.Future()

        if object_storage_address is not None:
            self._object_storage_address.set_result(AddressConfig.from_string(object_storage_address))

        # The agent's thread sets the loop, and the client's thread, which may get there first, waits on the future.
        self._loop: concurrent.futures.Future[asyncio.AbstractEventLoop] = concurrent.futures.Future()

        self._future_manager = future_manager

        self._connector_internal: AsyncConnector = internal_connector_factory(
            identity=self._identity, callback=self.__on_receive_from_client
        )

        self._connector_external: AsyncConnector = self._network_backend.create_async_connector(
            identity=self._identity, callback=self.__on_receive_from_scheduler
        )

        self._connector_storage = self._network_backend.create_async_object_storage_connector(identity=self._identity)

        self._disconnect_manager: ClientDisconnectManager
        self._heartbeat_manager: ClientHeartbeatManager
        self._task_manager: ClientTaskManager

    def __initialize(self) -> None:
        self._disconnect_manager = ClientDisconnectManager()
        self._heartbeat_manager = ClientHeartbeatManager(
            death_timeout_seconds=self._timeout_seconds, storage_address_future=self._object_storage_address
        )
        self._object_manager = ClientObjectManager(identity=self._identity)
        self._task_manager = ClientTaskManager()

        # register all managers
        self._disconnect_manager.register(
            connector_internal=self._connector_internal, connector_external=self._connector_external
        )
        self._object_manager.register(
            connector_internal=self._connector_internal, connector_external=self._connector_external
        )
        self._task_manager.register(
            connector_external=self._connector_external,
            object_manager=self._object_manager,
            future_manager=self._future_manager,
        )
        self._heartbeat_manager.register(connector_external=self._connector_external)

    @override
    def run(self) -> None:
        try:
            event_loop = asyncio.new_event_loop()
        except OSError as e:  # too many open files
            self._loop.set_exception(e)
            return

        run_task_forever(event_loop, self._run())

    async def _run(self) -> None:
        self._loop.set_result(asyncio.get_running_loop())

        try:
            self.__initialize()
            await self.__get_loops()
        except (ClientQuitException, DisconnectedError) as e:
            self.__end(e)
        except YMQException as e:
            self.__end(DisconnectedError(f"lost the connection to scheduler {self._scheduler_address!r}: {e.message}"))
        except ObjectStorageException:
            self.__end(DisconnectedError(f"lost the connection to object storage {self._connector_storage.address!r}"))
        except BaseException as e:
            self.__end(DisconnectedError(f"the client stopped: {e!r}"))
            raise

    def get_event_loop(self) -> asyncio.AbstractEventLoop:
        """Can be called from any thread, but blocks until the agent starts its event loop."""
        return self._loop.result()

    async def get_object_storage_connector(self) -> AsyncObjectStorageConnector:
        """Returns the agent's object storage connector, or blocks until it is connected."""

        await self._connector_storage.wait_until_connected()
        return self._connector_storage

    async def __on_receive_from_client(self, message: BaseMessage) -> None:
        if isinstance(message, ClientDisconnect):
            await self._disconnect_manager.on_client_disconnect(message)
            return

        if isinstance(message, ObjectInstruction):
            await self._object_manager.on_object_instruction(message)
            return

        if isinstance(message, Task):
            await self._task_manager.on_new_task(message)
            return

        if isinstance(message, TaskCancel):
            await self._task_manager.on_cancel_task(message)
            return

        if isinstance(message, GraphTask):
            await self._task_manager.on_new_graph_task(message)
            return

        raise TypeError(f"Unknown {message=}")

    async def __on_receive_from_scheduler(self, message: BaseMessage) -> None:
        self._heartbeat_manager.notice_scheduler_activity()

        if isinstance(message, ClientShutdownResponse):
            await self._disconnect_manager.on_client_shutdown_response(message)
            return

        if isinstance(message, ClientHeartbeatEcho):
            await self._heartbeat_manager.on_heartbeat_echo(message)
            return

        if isinstance(message, TaskLog):
            log_type = sys.stdout if message.logType == TaskLog.LogType.stdout else sys.stderr
            print(message.content, file=log_type, end="")
            return

        if isinstance(message, TaskResult):
            await self._task_manager.on_task_result(message)
            return

        if isinstance(message, TaskCancelConfirm):
            await self._task_manager.on_task_cancel_confirm(message)
            return

        raise TypeError(f"Unknown {message=}")

    async def __get_loops(self) -> None:
        await self.__connect(
            f"scheduler {self._scheduler_address!r}",
            self._connector_external.connect(
                self._scheduler_address, ConnectorRemoteType.Binder, security_config=self._security_config
            ),
        )
        await self._heartbeat_manager.send_heartbeat()

        loops = [
            self.__connect_object_storage(),
            create_async_loop_routine(self._connector_storage.routine, 0),
            create_async_loop_routine(self._connector_external.routine, 0),
            create_async_loop_routine(self._connector_internal.routine, 0),
            create_async_loop_routine(self._heartbeat_manager.routine, self._heartbeat_interval_seconds),
        ]

        loop_tasks = [asyncio.ensure_future(loop) for loop in loops]
        try:
            await asyncio.gather(*loop_tasks)
        finally:
            # gather re-raises the first error but leaves the other loops running: a browser's event loop outlives them
            for loop_task in loop_tasks:
                loop_task.cancel()
            await asyncio.gather(*loop_tasks, return_exceptions=True)

    async def __connect_object_storage(self) -> None:
        """Connects the object storage connector, once the scheduler has provided its address."""

        address = await asyncio.wrap_future(self._object_storage_address)
        await self.__connect(
            f"object storage {address!r}",
            self._connector_storage.connect(address, security_config=self._security_config),
        )

    async def __connect(self, peer: str, connection: Awaitable[None]) -> None:
        logger.info(f"ClientAgent: connect to {peer}")
        try:
            async with asyncio.timeout(self._timeout_seconds):
                await connection
        except TimeoutError as e:
            raise DisconnectedError(f"cannot connect to {peer} within {self._timeout_seconds} seconds") from e
        except YMQException as e:
            raise DisconnectedError(f"cannot connect to {peer}: {e.message}") from e

    def __end(self, end: Exception) -> None:
        """Completes every future with `end`, which is also what the next calls of the client raise."""
        if isinstance(end, DisconnectedError):
            logger.error(f"ClientAgent: {end}")

        self._connector_external.destroy()
        self._connector_internal.destroy()
        self._connector_storage.destroy()

        # Last, as a script may exit on the error: a thread that is in a YMQ call by then aborts the process.
        self._future_manager.end_all_futures(end)
