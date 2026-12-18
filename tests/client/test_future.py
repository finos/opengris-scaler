import math
import operator
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import (
    FIRST_EXCEPTION,
    CancelledError,
    Future,
    InvalidStateError,
    TimeoutError,
    as_completed,
    wait,
)
from queue import SimpleQueue
from threading import Event
from typing import Any, List, NoReturn, Set, Tuple
from unittest.mock import Mock

from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import Span, StatusCode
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
DOWNLOAD_SECONDS = 0.1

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
        self.address = self.cluster.scheduler_address

    def test_callback(self) -> None:
        done_called_event = Event()

        def on_done_callback(fut: ScalerFuture[float]) -> None:
            self.assertTrue(fut.done())
            self.assertAlmostEqual(fut.result(), 4.0)
            done_called_event.set()

        with Client(scheduler_address=self.address) as client:
            fut = client.submit(math.sqrt, 16.0)
            fut.add_done_callback(on_done_callback)
            done_called_event.wait()  # wait for the callback to be called, DO NOT call result().

    def test_callback_uses_client(self) -> None:
        """A callback can submit a task and wait for its result, as with a ThreadPoolExecutor."""
        results: SimpleQueue[float] = SimpleQueue()

        with Client(scheduler_address=self.address) as client:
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

        client = Client(scheduler_address=self.address)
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
        with Client(scheduler_address=self.address) as client:
            fut = client.submit(math.sqrt, 100.0)

            for finished in as_completed([fut], timeout=5):
                self.assertAlmostEqual(finished.result(), 10.0)

    def test_state(self) -> None:
        with Client(scheduler_address=self.address) as client:
            fut = client.submit(noop_sleep, 0.5)
            self.assertTrue(fut.running())
            self.assertFalse(fut.done())

            fut.result()

            self.assertFalse(fut.running())
            self.assertTrue(fut.done())

    def test_cancel(self) -> None:
        with Client(scheduler_address=self.address) as client:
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
        with Client(scheduler_address=self.address) as client:
            fut = client.submit(math.sqrt, "16")

            with self.assertRaises(TypeError):
                fut.result()

            self.assertTrue(fut.done())

            self.assertIsInstance(fut.exception(), TypeError)

    def test_client_disconnected(self) -> None:
        with Client(scheduler_address=self.address) as client:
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

    def test_mocked_state_waits_for_the_result(self) -> None:
        """Python 3.15 awaits a future by reading `_state` and `_result`, without calling `result()`."""

        future, download = self.__create_ended_future()
        self.assertTrue(future.done())
        self.assertFalse(future.running())
        self.assertNotEqual(future._state, "FINISHED")
        self.assertIn("state=finished, result not fetched yet", repr(future))

        future.add_done_callback(lambda _: None)  # starts the download
        download.set_result("Task result")
        self.assertEqual((future._state, future._result), ("FINISHED", "Task result"))
        self.assertIn("state=finished returned str", repr(future))

    def test_mocked_timeout_of_an_ended_task(self) -> None:
        """`done()` promises that `result()` and `exception()` raise no `TimeoutError`."""

        for method_name in ("result", "exception"):
            with self.subTest(method_name=method_name):
                future, download = self.__create_ended_future()
                threading.Timer(DOWNLOAD_SECONDS, download.set_result, ("Task result",)).start()

                getattr(future, method_name)(timeout=0)
                self.assertEqual(future.result(timeout=0), "Task result")

    def test_mocked_ended_task_counts_once(self) -> None:
        """`wait()` and `as_completed()` add their waiter also to the futures of tasks that ended before."""

        def wait_for_all(futures: List[ScalerFuture[Any]]) -> Set[Future[Any]]:
            return wait(futures).done

        for function in (wait_for_all, as_completed):
            with self.subTest(function=function.__name__):
                ended, download = self.__create_ended_future()
                _client_id, running, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=None)
                download.set_result(1)
                threading.Timer(DOWNLOAD_SECONDS, running.set_result, (2,)).start()

                self.assertEqual(set(function([ended, running])), {ended, running})

    def test_mocked_wait_lets_the_agent_continue(self) -> None:
        """`wait()` holds the locks of its futures while it reads them, and the agent needs them for the next result."""

        ended, download = self.__create_ended_future()
        client_id, running, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=2)
        not_done: List[Any] = []

        def wait_for_first_exception() -> None:
            not_done.append(wait([ended, running], return_when=FIRST_EXCEPTION).not_done)

        waiting = threading.Thread(target=wait_for_first_exception, daemon=True)
        waiting.start()
        waiting.join(DOWNLOAD_SECONDS)

        def agent() -> None:
            running.set_result_ready(ObjectID.generate_object_id(client_id), TaskResultType.success)
            download.set_result(1)

        threading.Thread(target=agent, daemon=True).start()
        waiting.join(RESULT_TIMEOUT_SECONDS)
        self.assertEqual(not_done, [set()])

    def test_mocked_force_cancel_keeps_a_result(self) -> None:
        """A task that ends while `clear()` or `disconnect()` cancels the others keeps its result."""

        _client_id, future, _connector_agent, _object_buffer = self.__create_mocked_future(future_result=None)
        outcomes: List[Any] = []
        future.add_done_callback(lambda future: outcomes.append(future.result()))
        future.set_result(1)

        future.force_set_canceled()

        self.assertEqual(outcomes, [1])
        self.assertEqual(future.result(), 1)

        # Nobody can fetch the result of this one anymore.

        ended, _download = self.__create_ended_future()
        ended.force_set_canceled()
        self.assertTrue(ended.cancelled())

    def __create_ended_future(self) -> Tuple[ScalerFuture[Any], Future[Any]]:
        """The future of a task that has ended, and the download of its result, which the test completes."""

        client_id, future, _connector_agent, object_buffer = self.__create_mocked_future(future_result=None)
        download: Future[Any] = Future()
        object_buffer.fetch_object.side_effect = None
        object_buffer.fetch_object.return_value = download
        future.set_result_ready(ObjectID.generate_object_id(client_id), TaskResultType.success)
        return future, download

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
            span=trace.INVALID_SPAN,
        )

        future.set_running_or_notify_cancel()

        return client_id, future, connector_agent, object_buffer


class TestFutureSpan(unittest.TestCase):
    """A future ends the span it carries once, when the client learns the task's outcome."""

    @override
    def setUp(self) -> None:
        self.exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(self.exporter))
        self.tracer = provider.get_tracer(__name__)

    def test_the_span_ends_when_the_result_is_ready_before_a_delayed_result_is_fetched(self) -> None:
        future, object_buffer = self.__future(is_delayed=True)
        future.set_result_ready(ObjectID.generate_object_id(ClientID.generate_client_id()), TaskResultType.success)

        (span,) = self.__finished()
        self.assertEqual(span.status.status_code, StatusCode.OK)
        object_buffer.fetch_object.assert_not_called()

    def test_a_failed_task_ends_the_span_with_an_error_once(self) -> None:
        future, object_buffer = self.__future(is_delayed=False)
        fetched: Future[Any] = Future()
        object_buffer.fetch_object.return_value = fetched
        future.set_result_ready(ObjectID.generate_object_id(ClientID.generate_client_id()), TaskResultType.failed)
        fetched.set_result(ValueError("task failed"))

        (span,) = self.__finished()
        self.assertEqual(span.status.status_code, StatusCode.ERROR)

    def test_a_worker_death_ends_the_span_with_an_error(self) -> None:
        future, _ = self.__future(is_delayed=False)
        future.set_exception(WorkerDiedError("worker died"))

        (span,) = self.__finished()
        self.assertEqual(span.status.status_code, StatusCode.ERROR)

    def test_a_cancel_ends_the_span_without_an_error(self) -> None:
        future, _ = self.__future(is_delayed=False)
        future.set_canceled()
        future.force_set_canceled()

        (span,) = self.__finished()
        self.assertEqual(span.status.status_code, StatusCode.UNSET)

    def test_a_disconnect_after_the_result_is_ready_keeps_the_ended_span(self) -> None:
        future, _ = self.__future(is_delayed=True)
        future.set_result_ready(ObjectID.generate_object_id(ClientID.generate_client_id()), TaskResultType.success)
        future.force_set_canceled()

        (span,) = self.__finished()
        self.assertEqual(span.status.status_code, StatusCode.OK)

    def test_the_span_stays_open_while_the_task_runs(self) -> None:
        self.__future(is_delayed=False)
        self.assertEqual(self.__finished(), [])

    def __finished(self) -> List[ReadableSpan]:
        return list(self.exporter.get_finished_spans())

    def __future(self, is_delayed: bool) -> Tuple[ScalerFuture[Any], Mock]:
        client_id = ClientID.generate_client_id()
        object_buffer = Mock(spec=ObjectBuffer)
        span: Span = self.tracer.start_span("task")
        future = ScalerFuture(
            task=Task(
                taskId=TaskID.generate_task_id(),
                source=client_id,
                metadata=b"",
                funcObjectId=ObjectID.generate_object_id(client_id),
                functionArgs=[],
                capabilities={},
            ),
            is_delayed=is_delayed,
            group_task_id=None,
            serializer=DefaultSerializer(),
            connector_agent=Mock(spec=SyncConnector),
            object_buffer=object_buffer,
            bridge=Mock(spec=ClientAgentBridge),
            span=span,
        )
        future.set_running_or_notify_cancel()
        return future, object_buffer
