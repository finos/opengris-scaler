import asyncio
import inspect
import threading
import time
import unittest
from typing import List, Optional
from unittest.mock import Mock

from opentelemetry import trace
from typing_extensions import override

from scaler.client.agent.agent_future import AgentFuture
from scaler.client.agent.future_manager import ClientFutureManager
from scaler.client.agent.mixins import ClientAgentBridge
from scaler.client.future import ScalerFuture
from scaler.client.object_buffer import ObjectBuffer
from scaler.client.serializer.default import DefaultSerializer
from scaler.io.mixins import SyncConnector
from scaler.protocol.capnp import Task, TaskCancel, TaskCancelConfirm, TaskCancelConfirmType
from scaler.utility.exceptions import DisconnectedError, ObjectStorageException
from scaler.utility.identifiers import ClientID, ObjectID, TaskID

LOCK_TIMEOUT_SECONDS = 5
CANCEL_TIMEOUT_SECONDS = 0.5


async def _add(x: int, y: int) -> int:
    await asyncio.sleep(0)
    return x + y


async def _fail(exception: Exception) -> None:
    await asyncio.sleep(0)
    raise exception


class TestClientFutureManager(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        self.manager = ClientFutureManager(DefaultSerializer())

    async def test_an_agent_future_completes_with_its_coroutine(self) -> None:
        loop = asyncio.get_running_loop()
        succeeding, failing = AgentFuture(_add(1, 2)), AgentFuture(_fail(ValueError("a defect")))
        self.manager.add_agent_future(succeeding, loop)
        self.manager.add_agent_future(failing, loop)

        self.assertEqual(await asyncio.wrap_future(succeeding), 3)
        with self.assertRaisesRegex(ValueError, "a defect"):
            await asyncio.wrap_future(failing)

    async def test_a_lost_object_storage_ends_a_future_with_the_agent(self) -> None:
        """The user gets the error that names the object storage, not the one of the connector."""
        future = AgentFuture(_fail(ObjectStorageException("connector is not connected.")))
        self.manager.add_agent_future(future, asyncio.get_running_loop())

        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(0.1):
                await asyncio.shield(asyncio.wrap_future(future))

        self.manager.end_all_futures(DisconnectedError("lost the connection"))
        self.assertIsInstance(future.exception(timeout=0), DisconnectedError)

    async def test_a_future_that_comes_after_the_end_completes_with_it(self) -> None:
        self.manager.end_all_futures(DisconnectedError("lost the connection"))

        coroutine = _add(1, 2)
        agent_future = AgentFuture(coroutine)
        self.manager.add_agent_future(agent_future, asyncio.get_running_loop())

        task_future = self._create_task_future()
        self.manager.add_future(task_future)

        self.assertIsInstance(agent_future.exception(timeout=0), DisconnectedError)
        self.assertIsInstance(task_future.exception(timeout=0), DisconnectedError)
        self.assertEqual(inspect.getcoroutinestate(coroutine), inspect.CORO_CLOSED)

    async def test_every_caller_gets_its_own_exception(self) -> None:
        """A shared one would collect the frames of all its callers, with everything that they hold."""
        futures = [self._create_task_future() for _ in range(2)]
        for future in futures:
            self.manager.add_future(future)

        self.assertIsNone(self.manager.get_end())
        self.manager.end_all_futures(DisconnectedError("lost the connection"))

        exceptions = [self.manager.get_end(), self.manager.get_end(), *(future.exception() for future in futures)]
        self.assertEqual({repr(exception) for exception in exceptions}, {"DisconnectedError('lost the connection')"})
        self.assertEqual(len({id(exception) for exception in exceptions}), len(exceptions))

    async def test_a_cancel_confirm_does_not_hold_the_lock_while_it_waits_for_the_future(self) -> None:
        """`concurrent.futures.wait()` holds the future's lock and takes this one, to start the download of a result."""
        future = self._create_task_future()
        self.manager.add_future(future)
        agent = threading.Thread(
            target=self.manager.on_task_cancel_confirm, args=(self._confirm_cancel(future),), daemon=True
        )

        with future._condition:
            agent.start()
            agent.join(0.1)
            self.assertTrue(agent.is_alive())
            self.assertTrue(self.manager._lock.acquire(timeout=0))
            self.manager._lock.release()

        agent.join(LOCK_TIMEOUT_SECONDS)
        self.assertTrue(future.cancelled())

    async def test_every_cancel_is_requested_before_the_first_wait(self) -> None:
        """Newest first, as a worker that stops a running task starts its next one. A graph is canceled as a whole."""
        connector, graph_task_id = Mock(spec=SyncConnector), TaskID.generate_task_id()
        futures = [
            *(self._create_task_future(connector) for _ in range(2)),
            *(self._create_task_future(connector, graph_task_id) for _ in range(3)),
            self._create_task_future(connector),
        ]
        for future in futures:
            self.manager.add_future(future)

        expected_task_ids = [futures[5].task_id, graph_task_id, futures[1].task_id, futures[0].task_id]
        requested_task_ids: List[TaskID] = []

        def confirm_after_the_last_request(task_cancel: TaskCancel) -> None:
            requested_task_ids.append(task_cancel.taskId)
            if len(requested_task_ids) == len(expected_task_ids):
                for future in futures:
                    self.manager.on_task_cancel_confirm(self._confirm_cancel(future))

        connector.send.side_effect = confirm_after_the_last_request
        self.manager.cancel_all_futures(timeout_seconds=CANCEL_TIMEOUT_SECONDS)

        self.assertEqual(requested_task_ids, expected_task_ids)

    async def test_cancel_all_futures_gives_up_on_a_scheduler_that_does_not_confirm(self) -> None:
        futures = [self._create_task_future() for _ in range(3)]
        for future in futures:
            self.manager.add_future(future)

        start = time.monotonic()
        self.manager.cancel_all_futures(timeout_seconds=CANCEL_TIMEOUT_SECONDS)

        self.assertLess(time.monotonic() - start, CANCEL_TIMEOUT_SECONDS * len(futures))
        self.assertTrue(all(future.cancelled() for future in futures))

    @staticmethod
    def _confirm_cancel(future: ScalerFuture[int]) -> TaskCancelConfirm:
        return TaskCancelConfirm(taskId=future.task_id, cancelConfirmType=TaskCancelConfirmType.canceled)

    @staticmethod
    def _create_task_future(
        connector: Optional[SyncConnector] = None, group_task_id: Optional[TaskID] = None
    ) -> ScalerFuture[int]:
        client_id = ClientID.generate_client_id()
        return ScalerFuture(
            task=Task(
                taskId=TaskID.generate_task_id(),
                source=client_id,
                metadata=b"",
                funcObjectId=ObjectID.generate_object_id(client_id),
                functionArgs=[],
                capabilities=[],
            ),
            is_delayed=True,
            group_task_id=group_task_id,
            serializer=DefaultSerializer(),
            connector_agent=connector or Mock(spec=SyncConnector),
            object_buffer=Mock(spec=ObjectBuffer),
            bridge=Mock(spec=ClientAgentBridge),
            span=trace.INVALID_SPAN,
        )


if __name__ == "__main__":
    unittest.main()
