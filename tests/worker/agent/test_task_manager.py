import asyncio
import unittest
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
from scaler.utility.telemetry import empty_trace_context
from scaler.worker.agent import task_manager as task_manager_module
from scaler.worker.agent.task_manager import VanillaTaskManager, _TaskState, _TaskTable

NEXT_TIMEOUT_SECONDS = 1
LOW_PRIORITY = 0
HIGH_PRIORITY = 3


def _task(name: str, priority: int) -> Task:
    return Task(
        taskId=TaskID(name.encode()),
        source=ClientID(b"client"),
        metadata=TaskFlags(priority=priority).serialize(),
        funcObjectId=b"",
        functionArgs=[],
        capabilities={},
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
