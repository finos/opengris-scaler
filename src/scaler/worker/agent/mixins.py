import abc
from typing import List, Optional

from scaler.config.types.address import AddressConfig
from scaler.protocol.capnp import (
    ObjectInstruction,
    ProcessorInitialized,
    Task,
    TaskCancel,
    TaskResult,
    WorkerHeartbeatEcho,
)
from scaler.utility.identifiers import ProcessorID, TaskID
from scaler.utility.metadata.profile_result import ProfileResult
from scaler.worker.agent.processor_holder import ProcessorHolder


class HeartbeatManagerMixin(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    async def on_heartbeat_echo(self, heartbeat: WorkerHeartbeatEcho) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def get_object_storage_address(self) -> Optional[AddressConfig]:
        raise NotImplementedError()


class TimeoutManagerMixin(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def update_last_seen_time(self) -> None:
        raise NotImplementedError()


class TaskManagerMixin(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    async def on_task_new(self, task: Task) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_task_result(self, result: TaskResult) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_cancel_task(self, task_cancel: TaskCancel) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def on_task_ending(self, task_id: TaskID) -> None:
        """The task left its processor and its result follows: it must not be resumed meanwhile."""
        raise NotImplementedError()

    @abc.abstractmethod
    def get_queued_size(self) -> int:
        raise NotImplementedError()

    @abc.abstractmethod
    def drain(self) -> None:
        """start no new task from now on: the scheduler takes back the queued ones"""
        raise NotImplementedError()

    @abc.abstractmethod
    def is_draining(self) -> bool:
        raise NotImplementedError()


class ProcessorManagerMixin(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def can_accept_task(self) -> bool:
        raise NotImplementedError()

    @abc.abstractmethod
    async def wait_until_can_accept_task(self) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_processor_initialized(
        self, processor_id: ProcessorID, processor_initialized: ProcessorInitialized
    ) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_task(self, task: Task) -> bool:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_cancel_task(self, task_id: TaskID) -> Optional[Task]:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_failing_processor(self, processor_id: ProcessorID, process_status: str) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_suspend_task(self, task_id: TaskID) -> bool:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_resume_task(self, task_id: TaskID) -> bool:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_task_result(self, processor_id: ProcessorID, task_result: TaskResult) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_external_object_instruction(self, instruction: ObjectInstruction) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def on_internal_object_instruction(self, processor_id: ProcessorID, instruction: ObjectInstruction) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    async def destroy(self, reason: str) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def current_processor_is_initialized(self) -> bool:
        raise NotImplementedError()

    @abc.abstractmethod
    def current_task(self) -> Optional[Task]:
        raise NotImplementedError()

    @abc.abstractmethod
    def current_task_id(self) -> Optional[TaskID]:
        raise NotImplementedError()

    @abc.abstractmethod
    def processors(self) -> List[ProcessorHolder]:
        raise NotImplementedError()


class ProfilingManagerMixin(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def on_process_start(self, pid: int) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def on_process_end(self, pid: int) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def on_task_start(self, pid: int, task_id: TaskID) -> None:
        raise NotImplementedError()

    @abc.abstractmethod
    def on_task_end(self, pid: int, task_id: TaskID) -> ProfileResult:
        raise NotImplementedError()
