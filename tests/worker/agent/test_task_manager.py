import asyncio
import unittest
from typing import Any, List, Optional
from unittest import mock
from unittest.mock import AsyncMock, MagicMock

from opentelemetry.context import Context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from typing_extensions import override

from scaler.protocol.capnp import Task, TaskCancel, TaskCancelConfirm, TaskCancelConfirmType, TaskResult, TaskResultType
from scaler.utility.identifiers import ClientID, TaskID
from scaler.utility.metadata.task_flags import TaskFlags
from scaler.utility.otel import empty_trace_context
from scaler.worker.agent import task_manager as task_manager_module
from scaler.worker.agent.task_manager import VanillaTaskManager, _TaskState, _TaskTable

NEXT_TIMEOUT_SECONDS = 1
SETTLE_SECONDS = 0.01  # long enough for a routine that is not blocked to run
LOW_PRIORITY = 0
HIGH_PRIORITY = 3


def _task(name: str, priority: int) -> Task:
    return Task(
        taskId=TaskID(name.encode()),
        source=ClientID(b"client"),
        metadata=TaskFlags(priority=priority).serialize(),
        funcObjectId=b"",
        functionArgs=[],
        capabilities=[],
        traceContext=empty_trace_context(),
    )


class TestTaskTable(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        self.table = _TaskTable()

    async def __next_task_id(self) -> TaskID:
        entry = await asyncio.wait_for(self.table.wait_for_next(), NEXT_TIMEOUT_SECONDS)
        return entry.task.taskId

    async def test_the_highest_priority_comes_first(self) -> None:
        self.table.add(_task("low", LOW_PRIORITY), LOW_PRIORITY, Context())
        high = self.table.add(_task("high", HIGH_PRIORITY), HIGH_PRIORITY, Context())
        self.assertEqual(await self.__next_task_id(), high.task.taskId)

    async def test_the_oldest_comes_first_among_equal_priorities(self) -> None:
        first = self.table.add(_task("first", LOW_PRIORITY), LOW_PRIORITY, Context())
        self.table.add(_task("second", LOW_PRIORITY), LOW_PRIORITY, Context())
        self.assertEqual(await self.__next_task_id(), first.task.taskId)

    async def test_a_suspended_task_comes_before_a_waiting_one_of_equal_priority(self) -> None:
        self.table.add(_task("waiting", LOW_PRIORITY), LOW_PRIORITY, Context())
        suspended = self.table.add(_task("suspended", LOW_PRIORITY), LOW_PRIORITY, Context())
        self.table.set_state(suspended, _TaskState.SUSPENDED)
        self.assertEqual(await self.__next_task_id(), suspended.task.taskId)

    async def test_a_waiting_task_of_higher_priority_comes_before_a_suspended_one(self) -> None:
        suspended = self.table.add(_task("suspended", LOW_PRIORITY), LOW_PRIORITY, Context())
        self.table.set_state(suspended, _TaskState.SUSPENDED)
        waiting = self.table.add(_task("waiting", HIGH_PRIORITY), HIGH_PRIORITY, Context())
        self.assertEqual(await self.__next_task_id(), waiting.task.taskId)

    async def test_running_and_removed_tasks_are_not_next(self) -> None:
        running = self.table.add(_task("running", HIGH_PRIORITY), HIGH_PRIORITY, Context())
        self.table.set_state(running, _TaskState.RUNNING)
        removed = self.table.add(_task("removed", HIGH_PRIORITY), HIGH_PRIORITY, Context())
        self.table.remove(removed)
        waiting = self.table.add(_task("waiting", LOW_PRIORITY), LOW_PRIORITY, Context())

        self.assertEqual(await self.__next_task_id(), waiting.task.taskId)
        self.assertEqual(self.table.waiting_count(), 1)
        self.assertEqual(len(self.table), 2)

    async def test_an_ending_task_is_held_but_not_next(self) -> None:
        """A suspended task whose processor ends is never resumed, and stays held until its result arrives."""
        ending = self.table.add(_task("ending", HIGH_PRIORITY), HIGH_PRIORITY, Context())
        self.table.set_state(ending, _TaskState.SUSPENDED)
        self.table.set_state(ending, _TaskState.ENDING)
        waiting = self.table.add(_task("waiting", LOW_PRIORITY), LOW_PRIORITY, Context())

        self.assertEqual(await self.__next_task_id(), waiting.task.taskId)
        self.assertIs(self.table.get(ending.task.taskId), ending)

    async def test_wait_for_next_waits_until_a_task_can_run(self) -> None:
        next_entry = asyncio.ensure_future(self.table.wait_for_next())
        await asyncio.sleep(0.01)
        self.assertFalse(next_entry.done())

        added = self.table.add(_task("added", LOW_PRIORITY), LOW_PRIORITY, Context())
        self.assertIs(await asyncio.wait_for(next_entry, NEXT_TIMEOUT_SECONDS), added)


class TestTaskSentAgain(unittest.IsolatedAsyncioTestCase):
    """A scheduler that declared the worker dead takes it back as a new worker, and may send it a task it holds."""

    @override
    def setUp(self) -> None:
        self.started: List[TaskID] = []
        self.current_task: Optional[Task] = None

        # The processor slot is a real lock, as in the worker's processor manager: a routine holding it blocks the next.
        self.task_slot = asyncio.Lock()
        processor_manager = MagicMock()
        processor_manager.wait_until_can_accept_task = self.task_slot.acquire
        processor_manager.current_task.side_effect = lambda: self.current_task
        processor_manager.on_task = AsyncMock(side_effect=self.__start)

        self.connector = AsyncMock()
        self.task_manager = VanillaTaskManager(on_drained=MagicMock())
        self.task_manager.register(connector=self.connector, processor_manager=processor_manager)

    def __start(self, task: Task) -> None:
        self.started.append(task.taskId)
        self.current_task = task

    async def __start_next(self) -> None:
        await asyncio.wait_for(self.task_manager.routine(), NEXT_TIMEOUT_SECONDS)

    async def __finish(self, task: Task) -> None:
        """The processor sends the task's result and frees its slot."""
        self.current_task = None
        await self.task_manager.on_task_result(MagicMock(taskId=task.taskId, resultType=TaskResultType.success))
        self.task_slot.release()

    def __sent(self) -> List[Any]:
        return [call.args[0] for call in self.connector.send.call_args_list]

    async def test_a_running_task_sent_again_keeps_running_and_answers_once(self) -> None:
        task = _task("task", LOW_PRIORITY)
        await self.task_manager.on_task_new(task)
        await self.__start_next()

        await self.task_manager.on_task_new(task)
        await self.task_manager.on_cancel_task(
            TaskCancel(taskId=task.taskId, flags=TaskCancel.TaskCancelFlags(force=False))
        )
        await self.__finish(task)

        confirm, result = self.__sent()
        assert isinstance(confirm, TaskCancelConfirm)
        self.assertEqual(TaskCancelConfirmType(confirm.cancelConfirmType.value), TaskCancelConfirmType.cancelFailed)
        self.assertEqual(result.taskId, task.taskId)
        self.assertEqual(self.started, [task.taskId])

    async def test_a_waiting_task_sent_again_runs_once(self) -> None:
        running, waiting = _task("running", LOW_PRIORITY), _task("waiting", LOW_PRIORITY)
        await self.task_manager.on_task_new(running)
        await self.__start_next()
        await self.task_manager.on_task_new(waiting)
        await self.task_manager.on_task_new(waiting)

        await self.__finish(running)
        await self.__start_next()
        await self.__finish(waiting)

        with self.assertRaises(TimeoutError):  # nothing is left to start
            await asyncio.wait_for(self.task_manager.routine(), SETTLE_SECONDS)
        self.assertEqual(self.started, [running.taskId, waiting.taskId])


class TestVanillaTaskManager(unittest.IsolatedAsyncioTestCase):
    async def test_a_task_off_its_processor_marks_it_on_its_span_before_its_result(self) -> None:
        """The worker task span shows when the task left its processor, apart from when its result was sent."""
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        patcher = mock.patch.object(task_manager_module, "tracer", provider.get_tracer(__name__))
        patcher.start()
        self.addCleanup(patcher.stop)
        processor_manager = AsyncMock()
        processor_manager.current_task = MagicMock(return_value=None)
        task_manager = VanillaTaskManager(on_drained=MagicMock())
        task_manager.register(AsyncMock(), processor_manager)

        task = _task("ending", LOW_PRIORITY)
        await task_manager.on_task_new(task)
        task_manager.on_task_ending(task.taskId)
        await task_manager.on_task_result(
            TaskResult(taskId=task.taskId, resultType=TaskResultType.failed, metadata=b"", results=[])
        )

        (worker_task,) = [span for span in exporter.get_finished_spans() if span.name == "scaler.worker.task"]
        self.assertEqual([event.name for event in worker_task.events], ["ending", "failed"])

    async def test_a_forced_cancel_of_an_ending_task_fails_and_its_result_is_sent(self) -> None:
        """An ending task's result is already on its way: a forced cancel fails, like the proxy's REPORTING state."""
        connector_external = AsyncMock()
        processor_manager = AsyncMock()
        processor_manager.current_task = MagicMock(return_value=None)

        task_manager = VanillaTaskManager(on_drained=MagicMock())
        task_manager.register(connector_external, processor_manager)

        task = _task("ending", LOW_PRIORITY)
        await task_manager.on_task_new(task)
        task_manager.on_task_ending(task.taskId)

        await task_manager.on_cancel_task(TaskCancel(taskId=task.taskId, flags=TaskCancel.TaskCancelFlags(force=True)))
        result = TaskResult(taskId=task.taskId, resultType=TaskResultType.failed, metadata=b"", results=[])
        await task_manager.on_task_result(result)

        sent = [call.args[0] for call in connector_external.send.await_args_list]
        confirm = next(message for message in sent if isinstance(message, TaskCancelConfirm))
        self.assertEqual(confirm.cancelConfirmType, TaskCancelConfirmType.cancelFailed)
        self.assertTrue(any(isinstance(message, TaskResult) for message in sent))
        processor_manager.on_cancel_task.assert_not_awaited()
