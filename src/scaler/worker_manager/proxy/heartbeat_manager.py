import time
from typing import TYPE_CHECKING, Optional

import psutil

from scaler.config.common.security import SecurityConfig
from scaler.config.constants import HEARTBEAT_ECHO_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig, SocketType
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io.mixins import AsyncConnector, AsyncObjectStorageConnector
from scaler.protocol.capnp import Resource, WorkerHeartbeat, WorkerHeartbeatEcho, WorkerState
from scaler.protocol.helpers import to_capnp_cpu
from scaler.utility.capability import capabilities_to_list
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.memory import get_memory_limit_and_available, get_process_memory
from scaler.utility.mixins import Looper
from scaler.worker.agent.mixins import HeartbeatManager as HeartbeatManagerMixin
from scaler.worker.agent.mixins import TimeoutManager
from scaler.worker_manager.proxy.mixins import ProcessorStatusProvider

if TYPE_CHECKING:
    from scaler.worker_manager.proxy.task_manager import TaskManager


class HeartbeatManager(Looper, HeartbeatManagerMixin):
    def __init__(
        self,
        object_storage_address: Optional[AddressConfig],
        capabilities: CapabilitiesConfig,
        task_queue_size: int,
        worker_manager_id: WorkerManagerID,
        processor_status_provider: ProcessorStatusProvider,
        security_config: Optional[SecurityConfig] = None,
    ) -> None:
        self._capabilities = capabilities
        self._task_queue_size = task_queue_size
        self._worker_manager_id = worker_manager_id
        self._processor_status_provider = processor_status_provider
        self._security_config = security_config

        self._agent_process = psutil.Process()

        self._connector_external: AsyncConnector
        self._connector_manager: AsyncConnector
        self._connector_storage: AsyncObjectStorageConnector
        self._task_manager: "TaskManager"
        self._timeout_manager: TimeoutManager

        self._start_timestamp_nanoseconds = 0
        self._first_sent_at_nanoseconds = 0  # the first heartbeat since the last echo: a heartbeat sent again keeps it
        self._latency_microseconds = 0

        self._object_storage_address: Optional[AddressConfig] = object_storage_address

    def register(
        self,
        connector_external: AsyncConnector,
        connector_manager: AsyncConnector,
        connector_storage: AsyncObjectStorageConnector,
        worker_task_manager: "TaskManager",
        timeout_manager: TimeoutManager,
    ) -> None:
        self._connector_external = connector_external
        self._connector_manager = connector_manager
        self._connector_storage = connector_storage
        self._task_manager = worker_task_manager
        self._timeout_manager = timeout_manager
        self._processor_status_provider.set_task_manager(worker_task_manager)

    async def on_heartbeat_echo(self, heartbeat: WorkerHeartbeatEcho) -> None:
        if self._start_timestamp_nanoseconds == 0:
            return

        self._latency_microseconds = int(((time.time_ns() - self._first_sent_at_nanoseconds) / 2) // 1_000)
        self._start_timestamp_nanoseconds = 0
        self._first_sent_at_nanoseconds = 0
        self._timeout_manager.update_last_seen_time()

        if self._object_storage_address is None:
            address_message = heartbeat.objectStorageAddress
            scheme = SocketType(address_message.scheme)
            self._object_storage_address = AddressConfig(scheme, address_message.host, address_message.port)
            await self._connector_storage.connect(self._object_storage_address, security_config=self._security_config)

    def get_object_storage_address(self) -> Optional[AddressConfig]:
        return self._object_storage_address

    async def routine(self) -> None:
        try:
            agent_cpu = to_capnp_cpu(self._agent_process.cpu_percent())
            agent_rss = get_process_memory(self._agent_process)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            agent_cpu = 0
            agent_rss = 0

        mem_limit, mem_available = get_memory_limit_and_available()

        heartbeat = WorkerHeartbeat(
            agent=Resource(cpu=agent_cpu, rss=agent_rss),
            rssFree=mem_available,
            memLimit=mem_limit,
            queueSize=self._task_queue_size,
            queuedTasks=self._task_manager.get_queued_size(),
            latencyMicroseconds=self._latency_microseconds,
            taskLock=not self._task_manager.can_accept_task(),
            processors=self._processor_status_provider.get_processor_statuses(),
            capabilities=capabilities_to_list(self._capabilities.capabilities),
            workerManagerID=self._worker_manager_id,
            state=WorkerState.draining if self._task_manager.is_draining() else WorkerState.active,
        )
        # The manager judges liveness by these heartbeats, so they never wait on the scheduler's echo.
        await self._connector_manager.send(heartbeat, detached=True)

        echo_waited_seconds = (time.time_ns() - self._start_timestamp_nanoseconds) / 1e9
        if self._start_timestamp_nanoseconds != 0 and echo_waited_seconds < HEARTBEAT_ECHO_TIMEOUT_SECONDS:
            return  # the scheduler has not echoed the last heartbeat yet

        await self._connector_external.send(heartbeat, detached=True)
        self._start_timestamp_nanoseconds = time.time_ns()
        if self._first_sent_at_nanoseconds == 0:
            self._first_sent_at_nanoseconds = self._start_timestamp_nanoseconds
