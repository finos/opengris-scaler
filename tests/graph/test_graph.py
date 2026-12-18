import graphlib
import logging
import math
import time
import unittest
from typing import Any, Dict, List, NoReturn, Tuple

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.utility.exceptions import MissingObjectError
from scaler.utility.graph.optimization import cull_graph
from scaler.utility.logging.scoped_logger import ScopedLogger
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import CLUSTER_READY_TIMEOUT_SECONDS, logging_test_name, wait_until_workers_ready


def inc(i: int) -> int:
    return i + 1


def add(a: int, b: int) -> int:
    return a + b


def minus(a: float, b: float) -> float:
    return a - b


def inc_error(i: int) -> NoReturn:
    assert isinstance(i, int)
    time.sleep(1)
    raise ValueError("Compute Error")


def add_sleep(a: int, b: int) -> int:
    time.sleep(5)
    return a + b


class TestGraph(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self._workers = 3
        self.combo = SchedulerClusterCombo(n_workers=self._workers, event_loop="builtin")
        self.addCleanup(self.combo.shutdown)
        wait_until_workers_ready(self.combo.monitor_address, self._workers, CLUSTER_READY_TIMEOUT_SECONDS)
        self.address = self.combo.scheduler_address

    def test_graph(self) -> None:
        # fmt: off
        graph = {
            "a": 2,
            "b": 2,
            "c": (inc, "a"),
            "d": (add, "a", "b"),
            "e": (minus, "d", "c")
        }
        # fmt: on

        with Client(self.address) as client:
            with ScopedLogger("test normal graph"):
                result = client.get(graph, ["e"])
                self.assertEqual(result, {"e": 1})

            with self.assertRaises(graphlib.CycleError):
                client.get({"b": (inc, "c"), "c": (inc, "b")}, ["b", "c"])

    def test_graph_duplicated_dependency(self) -> None:
        # a node can use the same dependency for several of its arguments, "c" below depends on "b" twice, and "d"
        # makes sure the scheduler keeps scheduling the nodes that come after such a node
        # fmt: off
        graph = {
            "a": 2,
            "b": (inc, "a"),  # b = a + 1 = 3
            "c": (add, "b", "b"),  # c = b + b = 6
            "d": (inc, "c"),  # d = c + 1 = 7
        }
        # fmt: on

        with Client(scheduler_address=self.address) as client:
            with ScopedLogger("test graph with duplicated dependency"):
                futures = client.get(graph, keys=["c", "d"], block=False)
                self.assertEqual(futures["c"].result(timeout=30.0), 6)
                self.assertEqual(futures["d"].result(timeout=30.0), 7)

    def test_graph_duplicated_dependency_on_failure(self) -> None:
        # same duplicated dependency as above ("c" depends on "b" twice), but here a sibling "d" fails while "c"
        # is still in flight, so "c" gets cleaned up through the graph-abort path instead of the normal success
        # path; both paths clean the intermediate result the same way and used to hit the same error
        # fmt: off
        graph = {
            "a": 2,
            "b": (inc, "a"),  # b = a + 1 = 3
            "c": (add_sleep, "b", "b"),  # c = b + b = 6, but stays running for a few seconds
            "d": (inc_error, "a"),  # d fails after ~1 second and aborts the whole graph while "c" is running
        }
        # fmt: on

        with Client(scheduler_address=self.address) as client:
            # without a clean abort the graph would leak and this call would hang instead of raising
            with ScopedLogger("test duplicated dependency abort"), self.assertRaises(ValueError):
                client.get(graph, keys=["c", "d"])

    def test_graph_fail(self) -> None:
        # fmt: off
        graph = {
            "a": 2,
            "b": 2,
            "c": (inc_error, "a"),
            "d": (add_sleep, "a", "b"),
            "e": (minus, "d", "c")}
        # fmt: on

        with Client(self.address) as client:
            with ScopedLogger("test graph node fail"), self.assertRaises(ValueError):
                client.get(graph, ["e"])

            with ScopedLogger("test client stays connected"):
                self.assertEqual(client.get({"a": 2, "b": (inc, "a")}, ["b"]), {"b": 3})

    def test_graph_fail_2(self) -> None:
        # fmt: off
        graph = {
            "a": 2,
            "b": 2,
            "c": (math.sqrt, "a"),  # c = sqft(a)
            "d": (add_sleep, "a", "b"),  # d = a + b (sleep for 5 seconds)
            "e": (minus, "d", "c")}  # e = d - c
        # fmt: on

        with Client(self.address) as client:
            with ScopedLogger("test graph node should restore from failure"):
                futures = client.get(graph, ["e"], block=False)
                futures["e"].result(timeout=15.0)

    def test_graph_return_order(self) -> None:
        # fmt: off
        graph = {
            "a": 2,
            "b": 2,
            "c": (inc, "a"),  # c = a + 1 = 2 + 1 = 3
            "d": (add, "a", "b"),  # d = a + b = 2 + 2 = 4
            "e": (minus, "d", "c"),  # e = d - c = 4 - 3 = 1
        }
        # fmt: on

        with Client(scheduler_address=self.address) as client:
            with self.assertRaises(KeyError):
                client.get(graph, keys=["e", "d", "c", "c"])

            with ScopedLogger("test graph return order"):
                results = client.get(graph, keys=["e", "d", "c"])
                self.assertEqual(results, {"e": 1, "d": 4, "c": 3})

    def test_get_data_key(self) -> None:
        def func(a: List[int]) -> List[int]:
            return a

        # If we don't sleep, then cluster will shutdown before OSS address get exchanged
        # between scheduler and cluster. Thus, cluster will wait OSS address for a long time.
        time.sleep(2)
        with Client(self.address) as client:
            result = client.get({"a": (func, "b"), "b": [1]}, keys=["b"])
            self.assertEqual(result["b"], [1])

    def test_reference_data_key(self) -> None:
        with Client(scheduler_address=self.address) as client:
            obj_ref = client.send_object(5, name="foobar")

            # fmt: off
            graph = {
                "a": 2,
                "b": obj_ref,
                "c": (inc, "a"),  # c = a + 1 = 2 + 1 = 3
                "d": (add, "a", "b"),  # d = a + b = 2 + 5 = 7
                "e": (minus, "d", "c"),  # e = d - c = 7 - 3 = 4
            }
            # fmt: on

            with ScopedLogger("test reference data key"):
                results = client.get(graph, keys=["e", "d", "c"])
                self.assertEqual(results, {"e": 4, "d": 7, "c": 3})

    def test_a_reference_to_an_object_that_the_client_does_not_hold(self) -> None:
        """As submit(), get() raises at once: the graph would wait forever for an object that was deleted."""
        with Client(scheduler_address=self.address) as client, Client(scheduler_address=self.address) as other_client:
            cleared_reference = client.send_object(5)
            client.clear()

            for reference in (cleared_reference, other_client.send_object(5)):
                with self.assertRaises(MissingObjectError):
                    client.get({"a": reference, "b": (inc, "a")}, keys=["b"])

    def test_keys_can_be_any_iterable(self) -> None:
        with Client(scheduler_address=self.address) as client:
            self.assertEqual(client.get({"a": 1, "b": (inc, "a")}, keys=iter(["b", "a"])), {"b": 2, "a": 1})

    def test_none_value(self) -> None:
        def func(a: int, optional_param_can_be_none: None) -> int:
            return a

        with Client(scheduler_address=self.address) as client:
            # fmt: off
            graph = {
                "None": None,
                "a": 1,
                "b": (func, "a", "None")
            }
            # fmt: on

            with ScopedLogger("test None value in graph"):
                results = client.get(graph, keys=["b"])
                self.assertEqual(results, {"b": 1})

    def test_cancel(self) -> None:
        def func(a: int) -> int:
            time.sleep(5)
            return a

        with Client(scheduler_address=self.address) as client:
            # fmt: off
            graph = {
                "a": 1,
                "b": (func, "a")
            }
            # fmt: on

            futures = client.get(graph, keys=["b"], block=False)

            time.sleep(1)
            futures["b"].cancel()

    def test_cancel_unassigned(self) -> None:
        # Cancels a graph task that hasn't been assigned to a worker yet.
        combo = SchedulerClusterCombo(n_workers=0, event_loop="builtin")

        # fmt: off
        graph = {
            "a": 3.14,
            "b": (round, "a"),
            "c": (minus, "a", "b")
        }
        # fmt: on

        with Client(scheduler_address=combo.scheduler_address) as client:
            future = client.get(graph, ["c"], block=False)["c"]

            time.sleep(0.15)

            future.cancel()

        combo.shutdown()

    def test_client_quit(self) -> None:
        def func(a: int) -> int:
            time.sleep(10)
            return a

        with Client(scheduler_address=self.address) as client:
            # fmt: off
            graph = {
                "a": 1,
                "b": (func, "a")
            }
            # fmt: on

            futures = client.get(graph, keys=["b"], block=False)

            time.sleep(4)

        self.assertTrue(all(f.cancelled() for f in futures.values()))

    def test_cull_graph(self) -> None:
        # fmt: off
        graph: Dict[str, Tuple[Any, ...]] = {
            "a": (lambda *_: None,),
            "b": (lambda *_: None, "a"),
            "c": (lambda *_: None, "a"),
            "d": (lambda *_: None, "b"),
            "e": (lambda *_: None, "b", "c"),
            "f": (lambda *_: None, "c"),
        }
        # fmt: on

        def filter_keys(_graph: Dict[str, Tuple[Any, ...]], keys: List[str]) -> Dict[str, Tuple[Any, ...]]:
            return {key: value for key, value in _graph.items() if key in keys}

        self.assertEqual(cull_graph(graph, ["d"]), filter_keys(graph, ["a", "b", "d"]))
        self.assertEqual(cull_graph(graph, ["e"]), filter_keys(graph, ["a", "b", "c", "e"]))
        self.assertEqual(cull_graph(graph, ["f"]), filter_keys(graph, ["a", "c", "f"]))
        self.assertEqual(cull_graph(graph, ["d", "e", "f"]), graph)

    def test_graph_error(self) -> None:
        def raise_exception(*args: object) -> NoReturn:
            raise ValueError("some error")

        # fmt: off
        graph: Dict[str, Tuple[Any, ...]] = {
            "a": (lambda *_: None,),
            "b": (lambda *_: time.sleep(1), "a"),
            "c": (lambda *_: time.sleep(2), "a"),
            "d": (lambda *_: time.sleep(3), "a"),
            "e": (raise_exception, "b", "c"),
            "f": (lambda *_: time.sleep(2), "e", "d"),
            "g": (lambda *_: time.sleep(1), "f"),
        }
        # fmt: on

        with Client(scheduler_address=self.address) as client:
            futures = client.get(graph, keys=["e", "f", "g"], block=False)

            time.sleep(4)
            for k, fut in futures.items():
                with self.assertRaises(ValueError):
                    fut.result()
                logging.info(f"Raised ValueError exception for {k}")
