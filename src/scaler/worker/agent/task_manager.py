import asyncio
import dataclasses
import enum
import logging
from typing import Callable, Dict, List, Optional

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import Span, SpanKind, Status, StatusCode

from scaler.io.mixins import AsyncConnector
from scaler.protocol.capnp import Task, TaskCancel, TaskCancelConfirm, TaskCancelConfirmType, TaskResult, TaskResultType
from scaler.utility.identifiers import TaskID
from scaler.utility.metadata.task_flags import retrieve_task_flags_from_task
from scaler.utility.mixins import Looper
from scaler.utility.otel import extract_trace_context, inject_trace_context
from scaler.utility.otel.semantic_conventions import (
    TASK_ID_ATTRIBUTE,
    WORKER_EXITED_EVENT,
    WORKER_QUEUED_SPAN,
    WORKER_TASK_CANCELED_EVENT,
    WORKER_TASK_ENDING_EVENT,
    WORKER_TASK_SPAN,
    WORKER_TASK_SUSPENDED_EVENT,
)
from scaler.utility.queues.stable_priority_queue import StablePriorityQueue
from scaler.worker.agent.mixins import ProcessorManager, TaskManager

logger = logging.getLogger(__name__)

tracer = trace.get_tracer(__name__)


RESULT_STATUS: Dict[TaskResultType, StatusCode] = {
    TaskResultType.success: StatusCode.OK,
    TaskResultType.failed: StatusCode.ERROR,
    TaskResultType.failedWorkerDied: StatusCode.ERROR,
}


class _TaskState(enum.Enum):
    WAITING = enum.auto()  # received, never started
    RUNNING = enum.auto()  # on the current processor
    SUSPENDED = enum.auto()  # paused on its own processor for a higher-priority task
    ENDING = enum.auto()  # off its processor, its result not yet reported


@dataclasses.dataclass
class _TaskEntry:
    task: Task
    priority: int  # higher runs first
    state: _TaskState
    # the worker task span's context, with the client's baggage, from receipt to the result or cancel sent back
    context: Context
    queued_span: Optional[Span] = None  # open while the task waits in a queue for a processor


class _TaskTable:
    """Every task on the worker with its state: the only place that holds them.

    Keeps the waiting and suspended tasks in priority queues, so picking the next one costs O(log n). Only this class
    writes the queues, so they always agree with the entries.
    """

    def __init__(self) -> None:
        self._entries: Dict[TaskID, _TaskEntry] = {}

        # StablePriorityQueue hands out the lowest key first, the oldest among equal keys: keys are negated priorities.
        self._waiting_task_ids: StablePriorityQueue[int, TaskID] = StablePriorityQueue()
        self._suspended_task_ids: StablePriorityQueue[int, TaskID] = StablePriorityQueue()
        self._runnable_added = asyncio.Event()
        self._draining = False  # a draining table hands out only suspended tasks

    def __len__(self) -> int:
        return len(self._entries)

    def get(self, task_id: TaskID) -> Optional[_TaskEntry]:
        return self._entries.get(task_id)

    def entries(self) -> List[_TaskEntry]:
        return list(self._entries.values())

    def waiting_count(self) -> int:
        return len(self._waiting_task_ids)

    def drain(self) -> None:
        self._draining = True

    def is_draining(self) -> bool:
        return self._draining

    def add(self, task: Task, priority: int, context: Context) -> _TaskEntry:
        entry = _TaskEntry(task=task, priority=priority, state=_TaskState.WAITING, context=context)
        self._entries[task.taskId] = entry
        self.__add_to_queue(entry)
        return entry

    def set_state(self, entry: _TaskEntry, state: _TaskState) -> None:
        self.__remove_from_queue(entry)
        entry.state = state
        self.__add_to_queue(entry)

    def remove(self, entry: _TaskEntry) -> None:
        self.__remove_from_queue(entry)
        self._entries.pop(entry.task.taskId)

    async def wait_for_next(self) -> _TaskEntry:
        """The highest priority first, a suspended task before a waiting one of equal priority, then the oldest."""
        while (entry := self.__next()) is None:
            self._runnable_added.clear()
            await self._runnable_added.wait()
        return entry

    def __next(self) -> Optional[_TaskEntry]:
        suspended = self.__head(self._suspended_task_ids)
        waiting = None if self._draining else self.__head(self._waiting_task_ids)
        if waiting is None or (suspended is not None and suspended.priority >= waiting.priority):
            return suspended
        return waiting

    def __head(self, task_ids: StablePriorityQueue[int, TaskID]) -> Optional[_TaskEntry]:
        if not task_ids:
            return None
        _, task_id = task_ids.max_priority_item()
        return self._entries[task_id]

    def __add_to_queue(self, entry: _TaskEntry) -> None:
        task_ids = self.__queue_for(entry.state)
        if task_ids is None:
            return
        task_ids.put(-entry.priority, entry.task.taskId)
        self._runnable_added.set()

    def __remove_from_queue(self, entry: _TaskEntry) -> None:
        task_ids = self.__queue_for(entry.state)
        if task_ids is not None:
            task_ids.remove(entry.task.taskId)

    def __queue_for(self, state: _TaskState) -> Optional[StablePriorityQueue[int, TaskID]]:
        match state:
            case _TaskState.WAITING:
                return self._waiting_task_ids
            case _TaskState.SUSPENDED:
                return self._suspended_task_ids
            case _TaskState.RUNNING | _TaskState.ENDING:
                return None


class VanillaTaskManager(Looper, TaskManager):
    def __init__(self, on_drained: Callable[[], None]) -> None:
        self._on_drained = on_drained

        self._tasks = _TaskTable()

        self._connector_external: AsyncConnector
        self._processor_manager: ProcessorManager

    def register(self, connector: AsyncConnector, processor_manager: ProcessorManager) -> None:
        self._connector_external = connector
        self._processor_manager = processor_manager

    async def on_task_new(self, task: Task) -> None:
        held = self._tasks.get(task.taskId)
        if held is not None:
            # a scheduler that declared this worker dead takes it back as a new one, and sends its tasks again
            logger.warning(f"the scheduler sent task_id={task.taskId.hex()} again, keeping it ({held.state.name})")
            return

        parent_context = extract_trace_context(task.traceContext)
        span = tracer.start_span(
            WORKER_TASK_SPAN,
            context=parent_context,
            kind=SpanKind.CONSUMER,
            attributes={TASK_ID_ATTRIBUTE: task.taskId.hex()},
        )
        task_context = trace.set_span_in_context(span, parent_context)
        # the processor nests under this span, and receives the client's baggage with it
        task.traceContext = inject_trace_context(task_context)

        entry = self._tasks.add(task, self.__get_task_priority(task), task_context)
        self.__start_queued_span(entry)

        await self.__suspend_if_priority_is_higher(entry)

    async def on_cancel_task(self, task_cancel: TaskCancel) -> None:
        task_id = task_cancel.taskId
        entry = self._tasks.get(task_id)

        if entry is None:
            await self.__send_cancel_confirm(task_id, TaskCancelConfirmType.cancelNotFound)
            return

        if entry.state == _TaskState.ENDING or (entry.state != _TaskState.WAITING and not task_cancel.flags.force):
            # an ending task's result is on its way; a task on a processor, running or suspended, needs force
            await self.__send_cancel_confirm(task_id, TaskCancelConfirmType.cancelFailed)
            return

        self._tasks.remove(entry)
        if entry.state != _TaskState.WAITING:
            await self._processor_manager.on_cancel_task(task_id)

        self.__end_spans(entry, StatusCode.UNSET, WORKER_TASK_CANCELED_EVENT)
        await self.__send_cancel_confirm(task_id, TaskCancelConfirmType.canceled)
        self.__notify_if_drained()

    def on_task_ending(self, task_id: TaskID) -> None:
        entry = self._tasks.get(task_id)
        assert entry is not None, f"ending a task this worker does not hold: {task_id!r}"
        self._tasks.set_state(entry, _TaskState.ENDING)
        trace.get_current_span(entry.context).add_event(WORKER_TASK_ENDING_EVENT)

    async def on_task_result(self, result: TaskResult) -> None:
        # A task off the current processor, finished or dead, is set ENDING first: the entry is running or ending.
        entry = self._tasks.get(result.taskId)
        assert entry is not None, f"result for a task this worker does not hold: {result.taskId!r}"
        self._tasks.remove(entry)
        self.__end_spans(
            entry, RESULT_STATUS.get(result.resultType, StatusCode.UNSET), TaskResultType(result.resultType).name
        )
        await self._connector_external.send(result, detached=True)
        self.__notify_if_drained()

    async def routine(self) -> None:
        await self.__processing_task()

    def end_task_spans(self) -> None:
        """End the span of every task still held, as the worker exits without sending their results."""
        for entry in self._tasks.entries():
            self.__end_spans(entry, StatusCode.ERROR, WORKER_EXITED_EVENT)

    def get_queued_size(self) -> int:
        return self._tasks.waiting_count()

    def drain(self) -> None:
        self._tasks.drain()
        self.__notify_if_drained()

    def is_draining(self) -> bool:
        return self._tasks.is_draining()

    def __notify_if_drained(self) -> None:
        # after the result or confirm is sent: on_drained may stop the worker
        if self._tasks.is_draining() and len(self._tasks) == 0:
            self._on_drained()

    async def __processing_task(self) -> None:
        await self._processor_manager.wait_until_can_accept_task()

        entry = await self._tasks.wait_for_next()
        if not self._processor_manager.can_accept_task():
            return  # the idle processor died, so the next call of the routine waits for the one that replaces it

        resume = entry.state == _TaskState.SUSPENDED
        self._tasks.set_state(entry, _TaskState.RUNNING)
        self.__end_queued_span(entry)

        if resume:
            await self._processor_manager.on_resume_task(entry.task.taskId)
        else:
            await self._processor_manager.on_task(entry.task)

    async def __suspend_if_priority_is_higher(self, new_entry: _TaskEntry) -> None:
        current_task = self._processor_manager.current_task()

        if current_task is None:
            return

        running = self._tasks.get(current_task.taskId)
        assert running is not None, f"the current task is not on this worker: {current_task.taskId!r}"

        if new_entry.priority <= running.priority:
            return

        self._tasks.set_state(running, _TaskState.SUSPENDED)
        self.__start_queued_span(running)
        trace.get_current_span(running.context).add_event(WORKER_TASK_SUSPENDED_EVENT)
        await self._processor_manager.on_suspend_task(current_task.taskId)

    async def __send_cancel_confirm(self, task_id: TaskID, cancel_confirm_type: TaskCancelConfirmType) -> None:
        await self._connector_external.send(
            TaskCancelConfirm(taskId=task_id, cancelConfirmType=cancel_confirm_type), detached=True
        )

    @staticmethod
    def __start_queued_span(entry: _TaskEntry) -> None:
        entry.queued_span = tracer.start_span(WORKER_QUEUED_SPAN, context=entry.context)

    @staticmethod
    def __end_queued_span(entry: _TaskEntry) -> None:
        if entry.queued_span is not None:
            entry.queued_span.end()
            entry.queued_span = None

    @staticmethod
    def __end_spans(entry: _TaskEntry, status: StatusCode, outcome: str) -> None:
        VanillaTaskManager.__end_queued_span(entry)
        span = trace.get_current_span(entry.context)
        span.add_event(outcome)
        span.set_status(Status(status))
        span.end()

    @staticmethod
    def __get_task_priority(task: Task) -> int:
        priority = retrieve_task_flags_from_task(task).priority

        if priority < 0:
            raise ValueError(f"invalid task priority, must be positive or zero, got {priority}")

        return priority
