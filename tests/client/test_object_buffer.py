"""Unit tests for what ``ObjectBuffer`` serializes and uploads, and what it does only once.

These tests use stub connectors so they exercise the buffering / dedup logic
without spinning up a scheduler or object-storage server.
"""

import asyncio
import functools
import unittest
from concurrent.futures import Future
from typing import Any, Coroutine, Dict, List, Tuple, TypeVar

import numpy as np

from scaler.client.object_buffer import ObjectBuffer, ObjectCache
from scaler.client.serializer.default import DefaultSerializer
from scaler.protocol.capnp import BaseMessage
from scaler.utility.identifiers import ClientID, ObjectID

T = TypeVar("T")


class _FakeAgentConnector:
    """Minimal SyncConnector stub that records sent BaseMessages."""

    def __init__(self) -> None:
        self.sent: List[BaseMessage] = []

    def send(self, message: BaseMessage) -> None:
        self.sent.append(message)


class _FakeStorageConnector:
    """Minimal AsyncObjectStorageConnector stub that records set_object calls."""

    def __init__(self) -> None:
        self.calls: List[Tuple[ObjectID, int]] = []  # (object_id, payload_size)

    async def set_object(self, object_id: ObjectID, payload: bytes) -> None:
        self.calls.append((object_id, len(payload)))


class _FakeAgentBridge:
    """Minimal ClientAgentBridge stub that runs the object storage accesses synchronously."""

    def __init__(self, connector_storage: _FakeStorageConnector) -> None:
        self._connector_storage = connector_storage

    def run_in_agent(self, coroutine: Coroutine[Any, Any, T]) -> Future[T]:
        result: Future[T] = Future()
        result.set_result(asyncio.run(coroutine))
        return result

    async def object_storage_connector(self) -> _FakeStorageConnector:
        return self._connector_storage


def _make_buffer() -> Tuple[ObjectBuffer, _FakeAgentConnector, _FakeStorageConnector]:
    agent = _FakeAgentConnector()
    storage = _FakeStorageConnector()
    buf = ObjectBuffer(
        identity=ClientID.generate_client_id("test"),
        serializer=DefaultSerializer(),
        connector_agent=agent,  # type: ignore[arg-type]
        bridge=_FakeAgentBridge(storage),  # type: ignore[arg-type]
    )
    # The constructor uploads the serializer object eagerly; clear those so the
    # tests below only see the calls they themselves trigger.
    agent.sent.clear()
    storage.calls.clear()
    return buf, agent, storage


class _Box:
    def __init__(self, values: List[int]) -> None:
        self.values = values


class TestObjectBufferDedup(unittest.TestCase):
    def test_a_call_serializes_the_same_object_once(self) -> None:
        buf, _agent, storage = _make_buffer()
        shared = np.zeros(10_000, dtype=np.float64)

        call_cache: Dict[int, ObjectCache] = {}
        caches = [buf.buffer_send_object(shared, None, call_cache) for _ in range(5)]
        buf.commit_send_objects()

        for cache in caches:
            self.assertIs(cache, caches[0])
        self.assertEqual([object_id for object_id, _ in storage.calls], [caches[0].object_id])

    def test_the_next_call_sends_a_changed_object_as_it_is(self) -> None:
        buf, _agent, storage = _make_buffer()
        box = _Box([1, 2, 3])
        first = buf.buffer_send_object(box, None, {})
        buf.commit_send_objects()

        box.values.append(4)
        second = buf.buffer_send_object(box, None, {})
        buf.commit_send_objects()

        self.assertEqual(DefaultSerializer.deserialize(second.object_payload).values, [1, 2, 3, 4])
        self.assertEqual([object_id for object_id, _ in storage.calls], [first.object_id, second.object_id])

    def test_the_next_call_sends_a_changed_function_as_it_is(self) -> None:
        buf, _agent, storage = _make_buffer()
        numbers = [1]
        add_up = functools.partial(sum, numbers)
        buf.buffer_send_function(add_up, {})
        buf.commit_send_objects()

        numbers.append(5)
        cache = buf.buffer_send_function(add_up, {})
        buf.commit_send_objects()

        self.assertEqual(DefaultSerializer.deserialize(cache.object_payload)(), 6)
        self.assertEqual(len(storage.calls), 2)

    def test_distinct_content_gets_distinct_uploads(self) -> None:
        buf, _agent, storage = _make_buffer()

        zeros = buf.buffer_send_object(np.zeros(100), None, {})
        ones = buf.buffer_send_object(np.ones(100), None, {})
        buf.commit_send_objects()

        self.assertNotEqual(zeros.object_id, ones.object_id)
        self.assertEqual(len(storage.calls), 2)

    def test_equal_content_is_uploaded_once(self) -> None:
        """Within one commit and across commits, for the same object and for another one with the same bytes."""
        buf, _agent, storage = _make_buffer()
        shared = np.zeros(100)

        caches = [buf.buffer_send_object(shared, None, {}), buf.buffer_send_object(np.zeros(100), None, {})]
        buf.commit_send_objects()
        caches.append(buf.buffer_send_object(shared, None, {}))
        buf.commit_send_objects()

        self.assertEqual(len({cache.object_id for cache in caches}), 1)
        self.assertEqual(len(storage.calls), 1)

    def test_equal_functions_are_uploaded_once(self) -> None:
        buf, _agent, storage = _make_buffer()

        def fn(x: Any) -> Any:
            return x

        caches = [buf.buffer_send_function(fn, {}) for _ in range(2)]
        buf.commit_send_objects()

        self.assertEqual(caches[0].object_id, caches[1].object_id)
        self.assertEqual(len(storage.calls), 1)

    def test_clear_uploads_the_same_content_again(self) -> None:
        """The storage dropped the old object, and a new ID cannot collide with one that clear() is still deleting."""
        buf, _agent, storage = _make_buffer()
        shared = np.ones(1024, dtype=np.uint8)
        before = buf.buffer_send_object(shared, None, {})
        buf.commit_send_objects()

        buf.clear()
        after = buf.buffer_send_object(shared, None, {})
        buf.commit_send_objects()

        self.assertNotEqual(before.object_id, after.object_id)
        self.assertEqual(len(storage.calls), 2)


if __name__ == "__main__":
    unittest.main()
