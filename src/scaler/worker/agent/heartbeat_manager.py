import time
from typing import Optional, Tuple

import psutil

from scaler.config.common.security import SecurityConfig
from scaler.config.constants import HEARTBEAT_ECHO_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig, SocketType
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io.mixins import AsyncConnector, AsyncObjectStorageConnector
from scaler.protocol.capnp import ProcessorStatus, Resource, WorkerHeartbeat, WorkerHeartbeatEcho, WorkerState
from scaler.protocol.helpers import to_capnp_cpu
from scaler.utility.capability import capabilities_to_list
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.memory import get_memory_limit_and_available, get_process_memory
from scaler.utility.mixins import Looper
from scaler.utility.network_util import get_hostname
from scaler.worker.agent.mixins import HeartbeatManager, ProcessorManager, TaskManager, TimeoutManager
from scaler.worker.agent.processor_holder import ProcessorHolder


def _host_network_counters() -> Tuple[int, int]:
    """Host-wide bytes sent and received, 0 where the host has no counters to read.

    Every worker on a host reports the same pair, so the monitor reads it once per hostname, never summed.
    A missing counter is not a reason to stop a heartbeat the scheduler needs.
    """
    try:
        counters = psutil.net_io_counters()
    except (RuntimeError, OSError):
        return 0, 0
    if counters is None:
        return 0, 0
    return counters.bytes_sent, counters.bytes_recv


class VanillaHeartbeatManager(Looper, HeartbeatManager):
    def __init__(
        self,
        object_storage_address: Optional[AddressConfig],
        capabilities: CapabilitiesConfig,
        task_queue_size: int,
        worker_manager_id: WorkerManagerID,
        security_config: Optional[SecurityConfig] = None,
    ) -> None:
        self._agent_process = psutil.Process()
        self._capabilities = capabilities
        self._task_queue_size = task_queue_size
        self._worker_manager_id = worker_manager_id
        self._security_config = security_config

        self._connector_external: AsyncConnector
        self._connector_manager: AsyncConnector
        self._connector_storage: AsyncObjectStorageConnector
        self._worker_task_manager: TaskManager
        self._timeout_manager: TimeoutManager
        self._processor_manager: ProcessorManager

        self._start_timestamp_nanoseconds = 0
        self._first_sent_at_nanoseconds = 0  # the first heartbeat since the last echo: a heartbeat sent again keeps it
        self._latency_microseconds = 0

        self._object_storage_address: Optional[AddressConfig] = object_storage_address

    def register(
        self,
        connector_external: AsyncConnector,
        connector_manager: AsyncConnector,
        connector_storage: AsyncObjectStorageConnector,
        worker_task_manager: TaskManager,
        timeout_manager: TimeoutManager,
        processor_manager: ProcessorManager,
    ) -> None:
        self._connector_external = connector_external
        self._connector_manager = connector_manager
        self._connector_storage = connector_storage
        self._worker_task_manager = worker_task_manager
        self._timeout_manager = timeout_manager
        self._processor_manager = processor_manager

    async def on_heartbeat_echo(self, heartbeat: WorkerHeartbeatEcho) -> None:
        if self._start_timestamp_nanoseconds == 0:
            # not handling echo if we didn't send out heartbeat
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

    async def routine(self) -> None:
        processors = self._processor_manager.processors()

        for processor_holder in processors:
            try:
                status = processor_holder.process().status()
            except psutil.NoSuchProcess:
                # The OS process has already exited; treat as dead so it gets cleaned up.
                status = psutil.STATUS_DEAD
            if status in {psutil.STATUS_ZOMBIE, psutil.STATUS_DEAD}:
                await self._processor_manager.on_failing_processor(processor_holder.processor_id(), status)

        processors = self._processor_manager.processors()  # refreshes for removed dead and zombie processors

        mem_limit, mem_available = get_memory_limit_and_available()
        net_sent, net_recv = _host_network_counters()

        queued_tasks = self._worker_task_manager.get_queued_size()

        # TODO: add task queue size to WorkerHeartbeat
        heartbeat = WorkerHeartbeat(
            agent=Resource(
                cpu=to_capnp_cpu(self._agent_process.cpu_percent()), rss=get_process_memory(self._agent_process)
            ),
            rssFree=mem_available,
            memLimit=mem_limit,
            queueSize=self._task_queue_size,
            queuedTasks=queued_tasks,
            latencyMicroseconds=self._latency_microseconds,
            taskLock=not self._processor_manager.can_accept_task(),
            processors=[self.__get_processor_status_from_holder(processor) for processor in processors],
            capabilities=capabilities_to_list(self._capabilities.capabilities),
            workerManagerID=self._worker_manager_id,
            hostname=get_hostname(),
            netSentBytes=net_sent,
            netRecvBytes=net_recv,
            state=WorkerState.draining if self._worker_task_manager.is_draining() else WorkerState.active,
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

    def get_object_storage_address(self) -> Optional[AddressConfig]:
        return self._object_storage_address

    @staticmethod
    def __get_processor_status_from_holder(processor: ProcessorHolder) -> ProcessorStatus:
        process = processor.process()

        try:
            resource = Resource(cpu=to_capnp_cpu(process.cpu_percent()), rss=get_process_memory(process))
        except (psutil.ZombieProcess, psutil.NoSuchProcess):
            # Assumes dead/missing processes do not use any resources.
            resource = Resource(cpu=0, rss=0)

        task = processor.task()

        return ProcessorStatus(
            pid=processor.pid(),
            initialized=processor.initialized(),
            hasTask=task is not None,
            suspended=processor.suspended(),
            resource=resource,
            currentTaskId=bytes(task.taskId) if task is not None else b"",
            taskAgeSeconds=processor.task_age_seconds(),
        )
