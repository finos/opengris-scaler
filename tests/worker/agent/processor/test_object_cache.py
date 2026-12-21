import functools
import time
import traceback
import unittest
from typing import Any, Callable, Dict
from unittest.mock import Mock, patch

import cloudpickle
from typing_extensions import override

from scaler.client.serializer.default import DefaultSerializer
from scaler.client.serializer.mixins import Serializer
from scaler.config.defaults import CLEANUP_INTERVAL_SECONDS
from scaler.utility.exceptions import DeserializeObjectError
from scaler.utility.identifiers import ClientID, ObjectID
from scaler.worker.agent.processor.object_cache import ObjectCache

CLEANUP_PASSES_TO_WAIT = 2
GARBAGE_COLLECT_INTERVAL_SECONDS = 60
WALL_CLOCK_JUMP_SECONDS = 3600


def _make_cache() -> ObjectCache:
    # We construct the cache but never start the thread; ``add_object`` and
    # ``get_object`` do not require ``run()``.
    return ObjectCache(garbage_collect_interval_seconds=60, trim_memory_threshold_bytes=10**9)


def _make_object_id() -> ObjectID:
    return ObjectID(b"\x00" * 16 + b"\x01" * 16)


class ObjectCacheDeserializeFailureTest(unittest.TestCase):
    """Regression test for the ``UnboundLocalError`` that crashed the
    processor when ``deserialize`` raised (e.g. worker missing ``numpy``
    while the client sends a numpy array). ``add_object`` must record the
    failure and ``get_object`` must surface it as ``DeserializeObjectError``
    rather than allowing the processor to crash with an unbound local."""

    @override
    def setUp(self) -> None:
        self.client = ClientID(b"Client|test")
        self.object_id = _make_object_id()
        self.cache = _make_cache()

        self.serializer: Any = Mock(spec=Serializer)
        self.cache.add_serializer(self.client, self.serializer)

    def test_add_object_does_not_raise_when_deserialize_fails(self) -> None:
        self.serializer.deserialize.side_effect = ModuleNotFoundError("No module named 'numpy'")

        # Must not raise (and crucially must not raise UnboundLocalError).
        self.cache.add_object(self.client, self.object_id, b"payload-bytes")

        self.assertTrue(self.cache.has_object(self.object_id))

    def test_get_object_after_failed_deserialize_raises_deserialize_error(self) -> None:
        self.serializer.deserialize.side_effect = ModuleNotFoundError("No module named 'numpy'")
        self.cache.add_object(self.client, self.object_id, b"payload-bytes")

        with self.assertRaises(DeserializeObjectError) as ctx:
            self.cache.get_object(self.object_id)
        self.assertIn("ModuleNotFoundError", str(ctx.exception))
        self.assertIn("numpy", str(ctx.exception))

    def test_the_error_of_an_object_does_not_grow_with_every_task(self) -> None:
        """One error serves all tasks that use the object, and each raise would add its frames to the traceback."""
        self.serializer.deserialize.side_effect = ModuleNotFoundError("No module named 'numpy'")
        self.cache.add_object(self.client, self.object_id, b"payload-bytes")

        frame_counts = []
        for _ in range(2):
            try:
                self.cache.get_object(self.object_id)
            except DeserializeObjectError as error:
                frame_counts.append(len(traceback.extract_tb(error.__traceback__)))

        self.assertEqual(frame_counts, [2, 2])

    def test_copy_object_raises_deserialize_error(self) -> None:
        self.serializer.deserialize.side_effect = ModuleNotFoundError("No module named 'numpy'")
        self.cache.add_payload(self.object_id, b"payload-bytes")

        with self.assertRaises(DeserializeObjectError) as ctx:
            self.cache.copy_object(self.client, self.object_id)
        self.assertIn("ModuleNotFoundError", str(ctx.exception))

    def test_get_object_after_successful_deserialize_returns_value(self) -> None:
        self.serializer.deserialize.return_value = {"hello": "world"}
        self.cache.add_object(self.client, self.object_id, b"payload-bytes")

        self.assertEqual(self.cache.get_object(self.object_id), {"hello": "world"})


class ObjectCacheFunctionTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.client = ClientID(b"Client|test")
        self.object_id = _make_object_id()
        self.cache = _make_cache()
        self.cache.add_serializer(self.client, DefaultSerializer())

    def test_tasks_share_a_function_or_class_only(self) -> None:
        """What another callable holds would carry the changes of one task to the next."""

        class Adder:
            def add(self, number: int) -> int:
                return number

        callables: Dict[Callable[..., Any], bool] = {
            (lambda: None): True,
            Adder: True,
            Adder().add: False,
            functools.partial(sum, [1]): False,
        }
        for function, is_shared in callables.items():
            with self.subTest(function=function):
                self.cache.add_function(self.object_id, cloudpickle.dumps(function))
                functions = [self.cache.get_function(self.client, self.object_id) for _ in range(2)]
                self.assertEqual(functions[0] is functions[1], is_shared)

    def test_get_function_raises_deserialize_error(self) -> None:
        self.cache.add_function(self.object_id, b"not a pickle")

        with self.assertRaises(DeserializeObjectError):
            self.cache.get_function(self.client, self.object_id)


class ObjectCacheSerializerTest(unittest.TestCase):
    def test_has_the_serializer_until_it_is_deleted(self) -> None:
        """The processor downloads what the cache does not have, for every task."""
        client = ClientID(b"Client|test")
        serializer_id = ObjectID.generate_serializer_object_id(client)
        cache = _make_cache()
        self.assertFalse(cache.has_object(serializer_id))

        cache.add_object(client, serializer_id, cloudpickle.dumps(DefaultSerializer()))
        self.assertTrue(cache.has_object(serializer_id))
        self.assertEqual(cache.deserialize(client, cache.serialize(client, "value")), "value")

        cache.del_object(serializer_id)
        self.assertFalse(cache.has_object(serializer_id))


class ObjectCacheGarbageCollectIntervalTest(unittest.TestCase):
    def test_the_interval_counts_the_time_that_passed(self) -> None:
        """A wall clock set back does not hold off the next garbage collection."""
        cache = ObjectCache(
            garbage_collect_interval_seconds=GARBAGE_COLLECT_INTERVAL_SECONDS, trim_memory_threshold_bytes=10**12
        )

        with (
            patch("time.time", return_value=time.time() - WALL_CLOCK_JUMP_SECONDS),
            patch("time.monotonic", return_value=time.monotonic() + GARBAGE_COLLECT_INTERVAL_SECONDS),
            patch("gc.collect") as collect,
        ):
            cache._ObjectCache__clean_memory()  # type: ignore[attr-defined]

        collect.assert_called_once_with()


class ObjectCacheMemoryTrimTest(unittest.TestCase):
    def test_trimming_memory_keeps_the_cache_running_and_its_objects(self) -> None:
        """A cleanup pass above the trim threshold neither kills the thread nor empties the cache."""
        client = ClientID(b"Client|test")
        object_id = _make_object_id()
        serializer: Any = Mock(spec=Serializer)
        serializer.deserialize.return_value = "value"

        cache = ObjectCache(garbage_collect_interval_seconds=0, trim_memory_threshold_bytes=0)
        cache.add_serializer(client, serializer)
        cache.add_object(client, object_id, b"payload-bytes")

        cache.start()
        self.addCleanup(cache.join)
        self.addCleanup(cache.destroy)
        time.sleep(CLEANUP_INTERVAL_SECONDS * CLEANUP_PASSES_TO_WAIT)

        self.assertTrue(cache.is_alive())
        self.assertEqual(cache.get_object(object_id), "value")


if __name__ == "__main__":
    unittest.main()
