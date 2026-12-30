import sys
import time
from concurrent.futures import Future
from typing import Optional

try:
    import psutil
except ModuleNotFoundError:
    if sys.platform != "emscripten":
        raise
    psutil = None

from scaler.client.agent.mixins import HeartbeatManager, ObjectManager
from scaler.config.constants import HEARTBEAT_ECHO_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig, SocketType
from scaler.io.mixins import AsyncConnector
from scaler.protocol.capnp import ClientHeartbeat, ClientHeartbeatEcho, Resource
from scaler.protocol.helpers import to_capnp_cpu
from scaler.utility.exceptions import DisconnectedError
from scaler.utility.mixins import Looper
from scaler.utility.network_util import get_hostname


class ClientHeartbeatManager(Looper, HeartbeatManager):
    def __init__(self, death_timeout_seconds: int, storage_address_future: Future[AddressConfig]) -> None:
        self._death_timeout_seconds = death_timeout_seconds
        self._object_storage_address = storage_address_future

        self._process = psutil.Process() if psutil is not None else None

        self._last_scheduler_contact = time.time()
        self._start_timestamp_nanoseconds = 0
        self._first_sent_at_nanoseconds = 0  # the first heartbeat since the last echo: a heartbeat sent again keeps it
        self._latency_microseconds = 0
        self._connected = False

        self._connector_external: AsyncConnector
        self._object_manager: Optional[ObjectManager] = None

    def register(self, connector_external: AsyncConnector) -> None:
        self._connector_external = connector_external

    async def send_heartbeat(self) -> None:
        if self._process is not None:
            cpu = to_capnp_cpu(self._process.cpu_percent())
            rss = self._process.memory_info().rss
        else:
            cpu = 0
            rss = 0
        await self._connector_external.send(
            ClientHeartbeat(
                resource=Resource(cpu=cpu, rss=rss),
                latencyMicroseconds=self._latency_microseconds,
                hostname=get_hostname(),
            ),
            detached=True,
        )

    def notice_scheduler_activity(self) -> None:
        # After a longer silence this process did not run, and the scheduler dropped it: `routine()` ends the client.
        now = time.time()
        if now - self._last_scheduler_contact <= self._death_timeout_seconds:
            self._last_scheduler_contact = now

    async def on_heartbeat_echo(self, heartbeat: ClientHeartbeatEcho) -> None:
        if not self._connected:
            self._connected = True

        if self._start_timestamp_nanoseconds == 0:
            # not handling echo if we didn't send out heartbeat
            return

        self._latency_microseconds = int(((time.time_ns() - self._first_sent_at_nanoseconds) / 2) // 1_000)
        self._start_timestamp_nanoseconds = 0
        self._first_sent_at_nanoseconds = 0

        if self._object_storage_address.done():
            return

        object_storage_address_message = heartbeat.objectStorageAddress
        scheme = SocketType(object_storage_address_message.scheme)
        self._object_storage_address.set_result(
            AddressConfig(scheme, object_storage_address_message.host, object_storage_address_message.port)
        )

    async def routine(self) -> None:
        # On Pyodide the agent shares the single asyncio event loop with the
        # user's notebook code. Any long synchronous block in user code (large
        # cloudpickle (de)serialization, pargraph graph walking, big numpy
        # result hand-off) freezes the loop, so this routine cannot run. By
        # the time the loop is unblocked, ``time.time() - last_scheduler_contact``
        # already exceeds the death timeout and this self-check would falsely
        # raise, killing the agent mid-computation. The scheduler still runs
        # its own dead-client cleanup over the WebSocket, and the user can
        # interrupt the kernel manually, so skip the local check in browser.
        if sys.platform != "emscripten":
            if time.time() - self._last_scheduler_contact > self._death_timeout_seconds:
                raise DisconnectedError(
                    f"scheduler {self._connector_external.address!r} did not answer for "
                    f"{self._death_timeout_seconds} seconds"
                )

        echo_waited_seconds = (time.time_ns() - self._start_timestamp_nanoseconds) / 1e9
        if self._start_timestamp_nanoseconds != 0 and echo_waited_seconds < HEARTBEAT_ECHO_TIMEOUT_SECONDS:
            return  # the scheduler has not echoed the last heartbeat yet

        await self.send_heartbeat()
        self._start_timestamp_nanoseconds = time.time_ns()
        if self._first_sent_at_nanoseconds == 0:
            self._first_sent_at_nanoseconds = self._start_timestamp_nanoseconds
