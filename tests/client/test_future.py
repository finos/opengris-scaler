import math
import operator
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import CancelledError, Future, InvalidStateError, TimeoutError, as_completed
from queue import SimpleQueue
from threading import Event
from typing import Any, NoReturn, Tuple
from unittest.mock import Mock

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.client.agent.mixins import ClientAgentBridge
from scaler.client.future import ScalerFuture
from scaler.client.object_buffer import ObjectBuffer
from scaler.client.serializer.default import DefaultSerializer
from scaler.io.mixins import SyncConnector
from scaler.protocol.capnp import Task, TaskResultType
from scaler.utility.exceptions import WorkerDiedError
from scaler.utility.identifiers import ClientID, ObjectID, TaskID
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import CLUSTER_READY_TIMEOUT_SECONDS, logging_test_name, wait_until_workers_ready

# outlasts the cancel request, which a task that returns at once can beat once the workers are ready
CANCELLED_TASK_SECONDS = 60

RESULT_TIMEOUT_SECONDS = 60

CALLBACK_AT_EXIT_SCRIPT = """
import atexit, sys, time
from scaler import Client

client = Client(sys.argv[1])
atexit.register(client.disconnect)
client.submit(time.sleep, 60).add_done_callback(lambda future: print("cancelled:", future.cancelled()))
"""


def noop_sleep(sec: int) -> None:
    time.sleep(sec)


class TestFuture(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self._workers = 3
        self.cluster = SchedulerClusterCombo(n_workers=self._workers, event_loop="builtin")
        self.addCleanup(self.cluster.shutdown)
        wait_until_workers_ready(self.cluster.monitor_address, self._workers, CLUSTER_READY_TIMEOUT_SECONDS)
        self.address = self.cluster.get_address()

    def test_callback(self) -> None:
        done_called_event = Event()

        def on_done_callback(fut: ScalerFuture[float]) -> None:
            self.assertTrue(fut.done())
            self.assertAlmostEqual(fut.result(), 4.0)
            done_called_event.set()

        with Client(address=self.address) as client:
            fut = client.submit(math.sqrt, 16.0)
            fut.add_done_callback(on_done_callback)
            done_called_event.wait()  # wait for the callback to be called, DO NOT call result().

    def test_callback_uses_client(self) -> None:
        """A callback can submit a task and wait for its result, as with a ThreadPoolExecutor."""
        results: SimpleQueue[float] = SimpleQueue()

        with Client(address=self.address) as client:
            client.submit(math.sqrt, 16.0).add_done_callback(
                lambda future: results.put(client.submit(math.sqrt, future.result()).result())
            )

            self.assertEqual(results.get(timeout=RESULT_TIMEOUT_SECONDS), 2.0)

    def test_callback_disconnects_the_client(self) -> None:
        """A callback can disconnect its own client."""
        outcomes: SimpleQueue[str] = SimpleQueue()

        def disconnect(_: ScalerFuture[float]) -> None:
            try:
                client.disconnect()
                outcomes.put("disconnected")
            except BaseException as e:
                outcomes.put(repr(e))

        client = Client(address=self.address)
        client.submit(math.sqrt, 16.0).add_done_callback(disconnect)

        self.assertEqual(outcomes.get(timeout=RESULT_TIMEOUT_SECONDS), "disconnected")

    def test_callback_at_exit(self) -> None:
        """The callbacks of cancelled tasks also run when the client disconnects while the interpreter exits."""
        script = subprocess.run(
            [sys.executable, "-c", CALLBACK_AT_EXIT_SCRIPT, self.address],
            capture_output=True,
            text=True,
            timeout=RESULT_TIMEOUT_SECONDS,
        )
        self.assertEqual((script.returncode, script.stdout, script.stderr), (0, "cancelled: True\n", ""))

    def test_as_completed(self) -> None:
        with Client(address=self.address) as client:
            fut = client.submit(math.sqrt, 100.0)

            for finished in as_completed([fut], timeout=5):
                self.assertAlmostEqual(finished.result(), 10.0)

    def test_state(self) -> None:
        with Client(address=self.address) as client:
            fut = client.submit(noop_sleep, 0.5)
            self.assertTrue(fut.running())
            self.assertFalse(fut.done())

            fut.result()

            self.assertFalse(fut.running())
            self.assertTrue(fut.done())

    def test_cancel(self) -> None:
        with Client(address=self.address) as client:
            fut = client.submit(noop_sleep, CANCELLED_TASK_SECONDS)
            self.assertTrue(fut.cancel())

            self.assertTrue(fut.cancelled())
            self.assertTrue(fut.done())

            with self.assertRaises(CancelledError):
                fut.result()

            fut = client.submit(math.sqrt, 16)
            fut.result()

            # cancel() should fail on a completed future.
            self.assertFalse(fut.cancel())
            self.assertFalse(fut.cancelled())

    def test_exception(self) -> None:
        with Client(address=self.address) as client:
            fut = client.submit(math.sqrt, "16")

            with self.assertRaises(TypeError):
                fut.result()

            self.assertTrue(fut.done())

            self.assertIsInstance(fut.exception(), TypeError)

    def test_client_disconnected(self) -> None:
        with Client(address=self.address) as client:
            fut = client.submit(noop_sleep, 10.0)

        with self.assertRaises(CancelledError):
            fut.result()


class TestMockedFuture(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def test_callback_error_is_ignored(self) -> None:
        """A callback's exception never reaches the caller, also when the future is already done."""

        def fail(_: ScalerFuture[int]) -> NoReturn:
            raise ValueError("this callback fails")

        _client_id, future, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=1)
        future.add_done_callback(fail)
        future.set_result(1)
        future.add_done_callback(fail)

        self.assertEqual(future.result(), 1)

    def test_mocked_success(self) -> None:
        task_result = "Task result"
        client_id, future, _connector_agent, object_buffer = self.__create_mocked_future(future_result=task_result)

        # Future should be running

        self.assertTrue(future.running())
        self.assertFalse(future.done())
        self.assertFalse(future.cancelled())

        with self.assertRaises(TimeoutError):
            future.result(timeout=0)

        with self.assertRaises(TimeoutError):
            future.exception(timeout=0)

        # Future is done, but result should not have been fetched yet

        future.set_result_ready(ObjectID.generate_object_id(client_id), TaskResultType.success)

        self.assertFalse(future.running())
        self.assertTrue(future.done())
        self.assertFalse(future.cancelled())

        object_buffer.fetch_object.assert_not_called()

        # Future is done, the result should have been fetched, then deleted

        self.assertEqual(future.result(), task_result)
        self.assertIsNone(future.exception())

        object_buffer.fetch_object.assert_called_once()
        self.assertTrue(object_buffer.fetch_object.call_args.kwargs["delete_after_fetch"])

        # Cannot cancel a finished future

        self.assertFalse(future.cancel())

    def test_mocked_as_completed(self) -> None:
        """Ensure that a task result notifies as_completed waiters."""

        task_result = "Task result"
        client_id, future, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=task_result)

        it = as_completed([future])

        future.set_result_ready(ObjectID.generate_object_id(client_id), TaskResultType.success)

        # The iterator should yield the finished future

        finished = next(it)
        self.assertEqual(finished.result(), task_result)

    def test_mocked_task_failure(self) -> None:
        exception = ValueError()
        client_id, future, _connector_agent, object_buffer = self.__create_mocked_future(future_result=exception)

        # Future is failing with an exception, the exception object has been fetched

        future.set_result_ready(ObjectID.generate_object_id(client_id), TaskResultType.failed)

        self.assertFalse(future.running())
        self.assertTrue(future.done())
        self.assertFalse(future.cancelled())

        object_buffer.fetch_object.assert_not_called()

        # Future is done and the exception has been fetched, then deleted

        self.assertRaises(ValueError, future.result)
        self.assertIsInstance(future.exception(), ValueError)

        object_buffer.fetch_object.assert_called_once()
        self.assertTrue(object_buffer.fetch_object.call_args.kwargs["is_exception"])

        # Cannot cancel a failed future

        self.assertFalse(future.cancel())

    def test_mocked_worker_failure(self) -> None:
        exception = WorkerDiedError()

        client_id, future, _connector_agent, object_buffer = self.__create_mocked_future(future_result=exception)

        # Future is failing with a local exception, shouldn't reach the object-storage server.

        future.set_exception(exception)

        self.assertFalse(future.running())
        self.assertTrue(future.done())
        self.assertFalse(future.cancelled())

        self.assertRaises(WorkerDiedError, future.result)
        self.assertIsInstance(future.exception(), WorkerDiedError)

        object_buffer.fetch_object.assert_not_called()

    def test_mocked_cancel(self) -> None:
        client_id, future, _connector_agent, object_buffer = self.__create_mocked_future(future_result=None)

        # Cancel the future

        # Mock the client immediately receiving the cancel confirmation after the task cancellation request
        def on_connector_send(_message) -> None:
            threading.Thread(target=future.set_canceled).start()

        _connector_agent.send.side_effect = on_connector_send

        self.assertTrue(future.cancel())

        self.assertFalse(future.running())
        self.assertTrue(future.done())
        self.assertTrue(future.cancelled())

        self.assertRaises(CancelledError, future.result)
        self.assertRaises(CancelledError, future.exception)

        # Receiving a future result from the scheduler should not change the cancelled state.
        # That might happen if the future get cancelled while the cluster is finishing the task's computation.

        with self.assertRaises(InvalidStateError):
            future.set_result_ready(ObjectID.generate_object_id(client_id), TaskResultType.success)

        object_buffer.fetch_object.assert_not_called()

    def test_mocked_cancel_concurrent(self) -> None:
        """
        Simulate a very specific cancellation case, where the client tries to cancel a future that just finished,
        but for which it hasn't received the result yet. In this scenario, `future.cancel()` returns `False` and the
        task finishes normally.
        """

        task_result = "Task result"
        client_id, future, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=task_result)
        task_result_id = ObjectID.generate_object_id(client_id)

        # Cancel the finishing future

        # Mock the client receiving the task result immediately after the cancellation request
        def on_connector_send(_message) -> None:
            threading.Thread(target=lambda: future.set_result_ready(task_result_id, TaskResultType.success)).start()

        _connector_agent.send.side_effect = on_connector_send

        self.assertFalse(future.cancel())

        self.assertFalse(future.running())
        self.assertTrue(future.done())
        self.assertFalse(future.cancelled())

        self.assertEqual(future.result(), task_result)

    def test_mocked_cancel_as_completed(self) -> None:
        """Ensure that a canceled future notifies as_completed waiters."""

        client_id, future, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=None)

        it = as_completed([future])

        future.set_canceled()

        # The iterator should yield the canceled future

        finished = next(it)
        self.assertTrue(finished.cancelled())

    @staticmethod
    def __create_mocked_future(
        future_result: Any, is_delayed: bool = True
    ) -> Tuple[ClientID, ScalerFuture[Any], Mock, Mock]:
        client_id = ClientID.generate_client_id()
        connector_agent = Mock(spec=SyncConnector)
        object_buffer = Mock(spec=ObjectBuffer)

        def fetch_object(object_id: ObjectID, is_exception: bool, delete_after_fetch: bool) -> Future[Any]:
            # The object storage server is not available, the result is returned immediately.
            fetched: Future[Any] = Future()
            fetched.set_result(future_result)
            return fetched

        object_buffer.fetch_object.side_effect = fetch_object

        task = Task(
            taskId=TaskID.generate_task_id(),
            source=client_id,
            metadata=b"",
            funcObjectId=ObjectID.generate_object_id(client_id),
            functionArgs=[],
            capabilities={},
        )

        bridge = Mock(spec=ClientAgentBridge)
        bridge.run_callbacks.side_effect = operator.call

        future = ScalerFuture(
            task=task,
            is_delayed=is_delayed,
            group_task_id=None,
            serializer=DefaultSerializer(),
            connector_agent=connector_agent,
            object_buffer=object_buffer,
            bridge=bridge,
        )

        future.set_running_or_notify_cancel()

        return client_id, future, connector_agent, object_buffer
