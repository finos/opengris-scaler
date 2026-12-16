import asyncio
import functools
import logging
import multiprocessing
import os
import random
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import CancelledError, ThreadPoolExecutor
from multiprocessing.context import SpawnProcess
from typing import Any, Callable, Dict, List, NoReturn, Optional, Tuple, Type
from unittest.mock import patch

import numpy as np
from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.config.common.logging import LoggingConfig
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import CLIENT_DISCONNECT_CANCEL_TIMEOUT_SECONDS
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.worker import WorkerCapabilities
from scaler.utility.exceptions import DisconnectedError, MissingObjectError, ProcessorDiedError
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.scoped_logger import ScopedLogger
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import get_hostname
from scaler.worker.preload import PreloadSpecError, _parse_preload_spec, execute_preload
from scaler.worker_manager.native.worker_manager import NativeWorkerManager
from tests.utility.utility import logging_test_name

RESULT_TIMEOUT_SECONDS = 60
DISCONNECT_TIMEOUT_SECONDS = 10


def noop(sec: int) -> int:
    return sec * 1


def noop_sleep(sec: int) -> int:
    time.sleep(sec)
    return sec


def heavy_function(sec: int, payload: bytes) -> int:
    return len(payload) * sec


def raise_exception(foo: int) -> None:
    if foo == 11:
        raise ValueError("foo cannot be 100")


def get_preloaded_value() -> Optional[str]:
    """Function that retrieves value set by preload"""
    from tests.utility.utility import get_global_value

    return get_global_value()


class TestClient(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self._workers = 3
        self.combo = SchedulerClusterCombo(n_workers=self._workers, event_loop="builtin")
        self.address = self.combo.scheduler_address
        # self.address = f"tcp://127.0.0.1:2345"

    @override
    def tearDown(self) -> None:
        self.combo.shutdown()
        pass

    def test_one_submit(self) -> None:
        with Client(self.address) as client:
            with ScopedLogger("submitting 1 task"):
                future1 = client.submit(noop, 1)

            self.assertEqual(future1.result(), 1)

    def test_one_map(self) -> None:
        with Client(self.address) as client:
            with ScopedLogger("mapping 1 task"):
                result = client.map(noop, [1, 2])

            self.assertEqual(result, [1, 2])

    def test_submit_and_map(self) -> None:
        with Client(self.address) as client:
            tasks = [random.randint(0, 100) for _ in range(100)]
            with ScopedLogger(f"submitting {len(tasks)} tasks using map"):
                map_results = client.map(noop, tasks)

            self.assertEqual(map_results, tasks)

            with ScopedLogger(f"submitting {len(tasks)} tasks using submit"):
                futures = [client.submit(noop, i) for i in tasks]
                submit_results = [future.result() for future in futures]

            self.assertEqual(submit_results, tasks)

    def test_noop_submit(self) -> None:
        with Client(self.address) as client:
            tasks = [random.randint(0, 100) for _ in range(10000)]
            with ScopedLogger(f"submit {len(tasks)} noop tasks"):
                futures = [client.submit(noop, i) for i in tasks]

            with ScopedLogger(f"gather {len(futures)} results"):
                results = [future.result() for future in futures]

            self.assertEqual(results, tasks)

    def test_noop_map(self) -> None:
        with Client(self.address) as client:
            tasks = [random.randint(0, 100) for _ in range(10000)]
            with ScopedLogger(f"submit {len(tasks)} noop tasks"):
                results = client.map(noop, tasks)

            self.assertEqual(results, tasks)

    def test_client_gets_the_exception_of_the_task(self) -> None:
        """As with ProcessPoolExecutor, also when the client defines the class or when it is not an `Exception`."""

        class LocallyDefinedError(Exception):
            pass

        def fail(error_type: Type[BaseException]) -> NoReturn:
            raise error_type("boom")

        with Client(self.address) as client:
            for error_type in (LocallyDefinedError, asyncio.CancelledError):
                with self.subTest(error_type=error_type.__name__):
                    error = client.submit(fail, error_type).exception(timeout=RESULT_TIMEOUT_SECONDS)
                    self.assertIsInstance(error, error_type)
                    self.assertEqual(str(error), "boom")

    def test_a_value_that_cannot_be_sent_raises_at_the_call(self) -> None:
        """A capability or keyword name that the protocol cannot carry raises in the call, and the client goes on."""
        unsendable = (
            ({"memory": 4e9}, TypeError),
            ({"gpu": "1"}, TypeError),
            ({1: 1}, TypeError),
            ({"gpu": 2**64}, OverflowError),
        )
        with Client(self.address) as client:
            for capabilities, error in unsendable:
                with self.subTest(capabilities=capabilities), self.assertRaises(error):
                    client.submit_verbose(round, (1.5,), {}, capabilities=capabilities)  # type: ignore[arg-type]

            with self.assertRaises(TypeError):
                client.submit_verbose(round, (1.5,), {1: 0})  # type: ignore[dict-item]

            self.assertEqual(client.submit(round, 1.5).result(), 2)

    def test_a_map_that_cannot_serialize_an_item(self) -> None:
        """A map() that cannot serialize an item raises, and leaves no future that would block the disconnect."""
        client = Client(self.address)
        with self.assertRaises(TypeError):
            client.map(abs, [1, 2, threading.Lock()])

        disconnect = threading.Thread(target=client.disconnect, daemon=True)
        disconnect.start()
        disconnect.join(timeout=DISCONNECT_TIMEOUT_SECONDS)
        self.assertFalse(disconnect.is_alive())

    def test_several_threads_submit(self) -> None:
        """Threads that submit through one client at the same time all get their results, as with an Executor."""
        n_threads, n_tasks = 8, 200

        with Client(self.address) as client, ThreadPoolExecutor(n_threads) as threads:

            def submit_all(thread_i: int) -> List[int]:
                futures = [client.submit(noop, thread_i * n_tasks + task_i) for task_i in range(n_tasks)]
                return [future.result(timeout=RESULT_TIMEOUT_SECONDS) for future in futures]

            results = list(threads.map(submit_all, range(n_threads)))

        self.assertEqual(
            [result for thread_results in results for result in thread_results], list(range(n_threads * n_tasks))
        )

    def test_noop_cancel(self) -> None:
        with Client(self.address) as client:
            tasks = [10, 1, 1] * 10
            with ScopedLogger(f"submit {len(tasks)} noop and cancel tasks"):
                futures = [client.submit(noop_sleep, i) for i in tasks]
                assert isinstance(futures, list)

                for future in futures:
                    future.cancel()

                time.sleep(3)

        time.sleep(1)

    def test_cancel_unassigned(self) -> None:
        # Cancels a graph task that hasn't been assigned to a worker yet.
        combo = SchedulerClusterCombo(n_workers=0, event_loop="builtin")

        with Client(combo.scheduler_address) as client:
            future = client.submit(round, 31.416)

            time.sleep(0.15)

            future.cancel()

        combo.shutdown()

    def test_heavy_object(self) -> None:
        with Client(self.address) as client:
            size = 500_000_000
            number_of_tasks = 10000
            tasks = [random.randint(0, 100) for _ in range(number_of_tasks)]

            with ScopedLogger(f"submit {number_of_tasks} tasks that read one object of 500 MB"):
                payload = client.send_object(b"1" * size)
                results = client.map(heavy_function, tasks, [payload] * number_of_tasks)

            expected = [task * size for task in tasks]
            self.assertEqual(results, expected)

    def test_very_large_payload(self) -> None:
        def func(data: bytes) -> bytes:
            return data

        with Client(self.address) as client:
            payload = os.urandom(2**29 + 300)  # 512MB + 300B
            future = client.submit(func, payload)

            result = future.result()

            self.assertTrue(payload == result)

    def test_sleep(self) -> None:
        with Client(self.address) as client:
            time.sleep(5)

            tasks = [10, 1, 1] * 10
            # tasks = [10] * 10
            with ScopedLogger(f"submit {len(tasks)} sleep and balance tasks"):
                futures = [client.submit(noop_sleep, i) for i in tasks]

            # time.sleep(60)
            # print(f"number of futures: {len(futures)}")
            # print(f"number of states: {Counter([future._state for future in futures])}")
            with ScopedLogger(f"gather {len(futures)} results"):
                results = [future.result() for future in futures]

            self.assertEqual(results, tasks)

    def test_raise_exception(self) -> None:
        with Client(self.address) as client:
            tasks = [i for i in range(100)]
            with ScopedLogger(f"submit {len(tasks)} tasks, raise 1 of the tasks"):
                futures = [client.submit(raise_exception, i) for i in tasks]

            with self.assertRaises(ValueError), ScopedLogger(f"gather {len(futures)} results"):
                _ = [future.result() for future in futures]

    def test_function(self) -> None:
        def func_args(a: int, b: int, c: int, d: int = 0) -> Tuple[int, int, int, int]:
            return a, b, c, d

        def func_args2(a: int, b: int, *, c: int, d: int = 0) -> Tuple[int, int, int, int]:
            return a, b, c, d

        with Client(self.address) as client:
            with ScopedLogger("test mix of positional and keyword arguments and with some arguments default value"):
                self.assertEqual(client.submit(func_args, 1, c=4, b=2).result(), (1, 2, 4, 0))

            with ScopedLogger("test all keyword arguments"):
                self.assertEqual(client.submit(func_args, d=5, b=3, c=1, a=4).result(), (4, 3, 1, 5))

            with ScopedLogger("test mix of positional and keyword arguments with override default value"):
                self.assertEqual(client.submit(func_args, 1, c=4, b=2, d=6).result(), (1, 2, 4, 6))

            with ScopedLogger("test partial function"):
                self.assertEqual(client.submit(functools.partial(func_args, 5, 6), 1, 2).result(), (5, 6, 1, 2))

            with ScopedLogger("test keyword only arguments"):
                self.assertEqual(client.submit(func_args2, 1, c=4, b=2, d=6).result(), (1, 2, 4, 6))

    def test_submit_passes_arguments_as_given(self) -> None:
        """submit(fn, *args, **kwargs) returns what fn(*args, **kwargs) returns."""

        def variadic(*args: Any, **kwargs: Any) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
            return args, kwargs

        calls: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]] = [
            (variadic, (1, 2), {"fn": 3, "self": 4}),
            (sorted, ([1, 3, 2],), {"reverse": True}),
            (int, ("ff",), {"base": 16}),  # inspect.signature() cannot read this builtin on every Python version
        ]
        with Client(self.address) as client:
            for fn, args, kwargs in calls:
                with self.subTest(fn=fn.__name__):
                    self.assertEqual(client.submit(fn, *args, **kwargs).result(), fn(*args, **kwargs))

    def test_arguments_that_do_not_fit_fail_the_task(self) -> None:
        """As with an Executor, submit() returns a future whatever the arguments, and result() raises the TypeError."""

        def func(a: int, b: int = 0) -> int:
            return a + b

        calls: List[Tuple[Tuple[Any, ...], Dict[str, Any]]] = [((), {}), ((1, 2), {"b": 3}), ((1, 2), {"typo": 3})]
        with Client(self.address) as client:
            for args, kwargs in calls:
                with self.subTest(args=args, kwargs=kwargs):
                    future = client.submit(func, *args, **kwargs)
                    with self.assertRaises(TypeError):
                        future.result()

    def test_map(self) -> None:
        def func(x: int, y: int) -> int:
            return x * y

        with Client(self.address) as client:
            result = client.starmap(func, [(1, 2), (3, 4), (5, 6), (7, 8)])
            self.assertEqual(result, [2, 12, 30, 56])

    def test_map_of_nothing(self) -> None:
        """map() and starmap() of an empty iterable return an empty list."""
        with Client(self.address) as client:
            self.assertEqual(client.map(noop, []), [])
            self.assertEqual(client.starmap(noop, []), [])

    def test_failing_map_cancels_its_other_tasks(self) -> None:
        """As with Executor.map(), a failed map() leaves its workers free and its client connected."""
        long_task_seconds = 60

        def fail_or_sleep(sec: int) -> None:
            if sec == 0:
                raise ValueError("this task fails at once")
            time.sleep(sec)

        with Client(self.address) as client:
            with self.assertRaises(ValueError):
                client.map(fail_or_sleep, [0, *([long_task_seconds] * self._workers * 2)])

            self.assertEqual(client.submit(noop, 1).result(timeout=long_task_seconds / 2), 1)

    def test_more_tasks(self) -> None:
        def func(a: int) -> int:
            time.sleep(random.randint(1, 10))
            return a * 2

        with Client(self.address) as client:
            client.map(func, range(self._workers * 2))

    def test_context_manager(self) -> None:
        with Client(self.address) as client:
            self.assertEqual(client.submit(noop, 1).result(), 1)

    def test_no_disconnect(self) -> None:
        with Client(self.address) as client:
            self.assertEqual(client.submit(noop, 1).result(), 1)

    def test_extra_disconnects(self) -> None:
        with Client(self.address) as client:
            self.assertEqual(client.submit(noop, 1).result(), 1)
            client.disconnect()
            client.disconnect()
            client.disconnect()

    def test_ctrl_c_during_an_upload(self) -> None:
        """Nobody confirms the cancel of a task that the client did not send, so `disconnect()` must not wait for it."""
        with Client(self.address) as client:
            with patch.object(client._object_buffer, "commit_send_objects", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    client.submit(noop, 1)
                with self.assertRaises(KeyboardInterrupt):
                    client.map(noop, [1])
                with self.assertRaises(KeyboardInterrupt):
                    client.get({"a": 1, "b": (noop, "a")}, ["b"])

            start = time.monotonic()
        self.assertLess(time.monotonic() - start, CLIENT_DISCONNECT_CANCEL_TIMEOUT_SECONDS)

    def test_processor_died(self) -> None:
        def func() -> None:
            time.sleep(1)
            os._exit(1)  # noqa

        with Client(self.address) as client:
            with self.assertRaisesRegex(ProcessorDiedError, "died with exit code 1"):
                client.submit(func).result()

    def test_an_error_names_the_worker_that_it_comes_from(self) -> None:
        """Also when the task's process died, which is all that a worker of another Python version may leave."""

        def die() -> None:
            os._exit(1)

        with Client(self.address) as client:
            for error in [client.submit(int, "x").exception(), client.submit(die).exception()]:
                assert error is not None
                with self.subTest(type(error).__name__):
                    self.assertEqual(getattr(error, "worker_info").host, get_hostname())
                    self.assertTrue(error.__notes__[-1].startswith(f"Worker host {get_hostname()}, Python"))

    def test_non_hashable_client(self) -> None:
        def func(a: List[int]) -> List[int]:
            return a * 2

        with Client(self.address) as client:
            client.submit(func, [1, 2, 3, 4, 5])

    def test_each_call_sends_its_function_and_arguments_as_they_are(self) -> None:
        """As with ProcessPoolExecutor, a change between two calls reaches the second one."""

        class Counter:
            count = 1

            def __call__(self) -> int:
                return self.count

        array = np.zeros(3)
        counter = Counter()
        numbers = [1]
        add_up = functools.partial(sum, numbers)

        with Client(self.address) as client:
            futures = [client.submit(np.max, array), client.submit(counter), client.submit(add_up)]
            array[0] = 7
            counter.count = 2
            numbers.append(5)
            futures += [client.submit(np.max, array), client.submit(counter), client.submit(add_up)]

            self.assertEqual([future.result() for future in futures], [0, 1, 1, 7, 2, 6])

    def test_tasks_do_not_share_their_arguments(self) -> None:
        """As with ProcessPoolExecutor, what a task changes in an argument stays in that task."""

        def append(items: List[int], item: int) -> List[int]:
            items.append(item)
            return items

        numbers = range(self._workers * 3)  # enough for a worker to run several of them
        changed_once = [[number] for number in numbers]
        items: List[int] = []
        graph: Dict[str, Any] = {"items": items, **{str(number): number for number in numbers}}
        graph.update({f"append {number}": (append, "items", str(number)) for number in numbers})

        with Client(self.address) as client:
            self.assertEqual(client.map(append, [items] * len(numbers), numbers), changed_once)
            self.assertEqual(client.map(append, [[] for _ in numbers], numbers), changed_once)
            self.assertEqual(list(client.get(graph, [f"append {number}" for number in numbers]).values()), changed_once)

    def test_tasks_do_not_share_what_their_function_holds(self) -> None:
        """As with ProcessPoolExecutor, such as the random number generator of an object whose method is submitted."""

        class Counter:
            count = 0

            def increment(self, amount: int) -> int:
                self.count += amount
                return self.count

            __call__ = increment

        def append(items: List[int], item: int) -> List[int]:
            items.append(item)
            return items

        ones = [1] * (self._workers * 3)  # enough for a worker to run several of them
        with Client(self.address) as client:
            self.assertEqual(client.map(Counter().increment, ones), ones)
            self.assertEqual(client.map(Counter(), ones), ones)
            self.assertEqual(client.map(functools.partial(append, []), ones), [[1]] * len(ones))

    def test_tasks_of_a_processor_share_a_sent_object(self) -> None:
        """A reference saves deserializing a large object for every task."""

        def count_calls(calls: List[None]) -> Tuple[int, int]:
            calls.append(None)
            return os.getpid(), len(calls)

        with Client(self.address) as client:
            counts = client.map(count_calls, [client.send_object([])] * self._workers * 3)

        self.assertEqual(len(set(counts)), len(counts))

    def test_tasks_of_a_processor_share_a_client(self) -> None:
        """A nested task would otherwise wait for a new connection."""

        def get_identity(client: Client) -> Tuple[int, bytes]:
            return os.getpid(), client.identity

        with Client(self.address) as client:
            identities = client.map(get_identity, [client] * self._workers * 3)

        self.assertEqual(len(set(identities)), len({pid for pid, _ in identities}))

    def test_send_object(self) -> None:
        def func(a: str) -> int:
            return len(a)

        with Client(self.address) as client:
            ref1 = client.send_object("abcdef")
            self.assertEqual(client.submit(func, ref1).result(), 6)

            ref2 = client.send_object("123456789")
            self.assertEqual(client.map(func, [ref1, ref2]), [6, 9])

    def test_send_object2(self) -> None:
        def add(a: List[int], b: List[int]) -> List[int]:
            return a + b

        with Client(scheduler_address=self.address) as client:
            ref = client.send_object([1, 2, 3, 4, 5], name="large_object")

            fut = client.submit(add, ref, [6])
            self.assertEqual(fut.result(), [1, 2, 3, 4, 5, 6])
            self.assertEqual(client.submit(add, b=ref, a=[0]).result(), [0, 1, 2, 3, 4, 5])

    @unittest.skipIf(
        sys.platform == "win32",
        "hangs on Windows: client teardown blocks forever waiting on a killed peer's socket "
        "shutdown; see https://github.com/finos/opengris-scaler/issues/912",
    )
    def test_scheduler_crash(self) -> None:
        client_timeout_seconds = 5
        with Client(scheduler_address=self.address, timeout_seconds=client_timeout_seconds) as client:
            future = client.submit(noop, 10)

            assert self.combo._scheduler is not None
            self.combo._scheduler.kill()

            time.sleep(5)

            with self.assertRaises(DisconnectedError):
                future.result()

            with self.assertRaises(DisconnectedError):
                client.submit(noop, 10)

    def test_responsiveness(self) -> None:
        MAX_DELAY_SECONDS = 0.3

        # Makes sure the cluster has the time to start up.
        with Client(self.address) as client:
            client.submit(pow, 1, 1).result()

        try:
            connect_start_time = time.time()
            client = Client(self.address)
            self.assertLess(time.time() - connect_start_time, MAX_DELAY_SECONDS)

            submit_start_time = time.time()
            future = client.submit(pow, 2, 3)
            self.assertLess(time.time() - submit_start_time, MAX_DELAY_SECONDS)

            result_start_time = time.time()
            self.assertEqual(future.result(), 8)
            self.assertLess(time.time() - result_start_time, MAX_DELAY_SECONDS)
        finally:
            disconnect_start_time = time.time()
            client.disconnect()
            self.assertLess(time.time() - disconnect_start_time, MAX_DELAY_SECONDS)

    def test_clear(self) -> None:
        with Client(self.address) as client:
            finished_future = client.submit(round, 3.14)
            finished_future.result()

            unread_future = client.submit(round, 3.14)
            while not unread_future.done():
                time.sleep(0.01)

            arg_reference = client.send_object(0.5)
            unfinished_future = client.submit(noop_sleep, arg_reference)

            client.clear()

            # clear() cancels all running futures
            self.assertFalse(finished_future.cancelled())
            with self.assertRaises(CancelledError):
                unfinished_future.result()
            self.assertTrue(unfinished_future.cancelled())

            # clear() deletes the results that nobody has read
            with self.assertRaises(MissingObjectError):
                unread_future.result(timeout=RESULT_TIMEOUT_SECONDS)

            # using an old reference should fail
            with self.assertRaises(MissingObjectError):
                client.submit(noop_sleep, arg_reference).result()

            # but new tasks should work fine
            self.assertEqual(client.submit(round, 3.14).result(), 3.0)

    def test_client_no_address_outside_worker(self) -> None:
        """Test that creating a Client without an address outside worker context raises ValueError."""
        with self.assertRaises(ValueError) as context:
            Client()

        self.assertIn("No scheduler address provided", str(context.exception))
        self.assertIn("not running inside a worker context", str(context.exception))


class TestClientPreload(unittest.TestCase):
    # Separate class for preload functionality with separate cluster to avoid interfering with time-sensitive tests

    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.combo = SchedulerClusterCombo(n_workers=0, event_loop="builtin")

    @override
    def tearDown(self) -> None:
        self.combo.shutdown()

    def _create_preload_cluster(self, preload: str, logging_paths: Tuple[str, ...] = ("/dev/stdout",)) -> SpawnProcess:
        base_config = self.combo._worker_manager.config
        base_worker_config = base_config.worker_config
        base_logging_config = base_config.logging_config
        preload_manager = NativeWorkerManager(
            NativeWorkerManagerConfig(
                worker_manager_config=WorkerManagerConfig(
                    scheduler_address=self.combo._scheduler_address,
                    worker_manager_id=WorkerManagerID.from_string("test_manager"),
                    object_storage_address=self.combo._object_storage_address,
                    max_task_concurrency=1,
                ),
                worker_config=WorkerConfig(
                    per_worker_capabilities=WorkerCapabilities({}),
                    per_worker_task_queue_size=base_worker_config.per_worker_task_queue_size,
                    heartbeat_interval_seconds=base_worker_config.heartbeat_interval_seconds,
                    death_timeout_seconds=base_worker_config.death_timeout_seconds,
                    garbage_collect_interval_seconds=base_worker_config.garbage_collect_interval_seconds,
                    trim_memory_threshold_bytes=base_worker_config.trim_memory_threshold_bytes,
                    hard_processor_suspend=base_worker_config.hard_processor_suspend,
                    io_threads=base_worker_config.io_threads,
                    event_loop=base_worker_config.event_loop,
                    preload=preload,
                ),
                logging_config=LoggingConfig(
                    paths=logging_paths, level=base_logging_config.level, config_file=base_logging_config.config_file
                ),
            )
        )
        return multiprocessing.get_context("spawn").Process(target=preload_manager.run)

    def test_preload_success(self) -> None:
        preload_process = self._create_preload_cluster(
            preload="tests.utility.utility:setup_global_value('test_preload_value')"
        )

        try:
            preload_process.start()
            time.sleep(2)

            with Client(self.combo.scheduler_address) as client:
                # Submit a task that should access the preloaded global value
                future = client.submit(get_preloaded_value)
                result = future.result()

                # Verify the preloaded value is accessible
                self.assertEqual(result, "test_preload_value")
        finally:
            preload_process.terminate()
            preload_process.join()

    def test_preload_failure(self) -> None:
        # For checking if the failure was logged, Processor will create log_path-{pid}
        log_file = tempfile.NamedTemporaryFile(mode="w+", delete=False, suffix=".log")
        log_path = log_file.name
        log_dir = os.path.dirname(log_path)
        log_basename = os.path.basename(log_path)

        try:
            preload_process = self._create_preload_cluster(
                preload="tests.utility.utility:failing_preload()", logging_paths=(log_path,)
            )

            try:
                preload_process.start()
                time.sleep(10)

                # Find processor log files by looking for files with PID suffixes
                processor_log_content = ""
                for file in os.listdir(log_dir):
                    if file.startswith(log_basename + "-") and file != log_basename:
                        processor_log_path = os.path.join(log_dir, file)
                        with open(processor_log_path, "r") as f:
                            processor_log_content += f.read()

                # Verify that the preload failure was logged properly
                self.assertIn("preloading: tests.utility.utility:failing_preload with args", processor_log_content)

                # If we reach here without any other exceptions, the test is successful
            finally:
                preload_process.terminate()
                preload_process.join()
        finally:
            # Clean up log files. On Windows the logging handlers may still hold an open
            # handle on the log files even after preload_process.join(), which makes
            # os.unlink raise PermissionError (WinError 32, sharing violation). Skip the
            # cleanup in that case; OS will reap the temp files later.
            try:
                os.unlink(log_path)
                for file in os.listdir(log_dir):
                    if file.startswith(log_basename + "-") and file != log_basename:
                        os.unlink(os.path.join(log_dir, file))
            except OSError as exc:
                logging.warning(f"could not clean up preload log files: {exc}")

    def test_parse_preload_spec_error(self) -> None:
        # Test that _parse_preload_spec raises PreloadSpecError for invalid specs
        with self.assertRaises(PreloadSpecError) as cm:
            _parse_preload_spec("module_without_colon")

        self.assertIn("preload must be in 'module.sub:func(...)' format", str(cm.exception))

    def test_parse_preload_spec_refuses_unpacked_keyword_arguments(self) -> None:
        with self.assertRaises(PreloadSpecError) as cm:
            _parse_preload_spec("tests.utility.utility:setup_global_value(**{'value': 'a'})")

        self.assertIn("must be named", str(cm.exception))

    def test_execute_preload_error(self) -> None:
        # Test that execute_preload raises PreloadSpecError for non-callable targets
        with self.assertRaises(PreloadSpecError) as cm:
            execute_preload("sys:version")  # sys.version is a string, not callable

        self.assertIn("Preload target must be callable", str(cm.exception))
