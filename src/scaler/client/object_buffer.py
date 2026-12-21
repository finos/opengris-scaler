import asyncio
import concurrent.futures
import dataclasses
import hashlib
import pickle
import threading
from typing import Any, Callable, Dict, List, Optional, Set

import cloudpickle

from scaler.client.agent.mixins import ClientAgentBridge
from scaler.client.serializer.mixins import Serializer
from scaler.io.mixins import SyncConnector
from scaler.protocol.capnp import ObjectInstruction, ObjectMetadata
from scaler.utility.exceptions import MissingObjectError
from scaler.utility.identifiers import ClientID, ObjectID
from scaler.utility.serialization import deserialize_failure


@dataclasses.dataclass
class ObjectCache:
    object_id: ObjectID
    object_type: ObjectMetadata.ObjectContentType
    object_name: bytes
    object_payload: bytes


class ObjectBuffer:
    def __init__(
        self, identity: ClientID, serializer: Serializer, connector_agent: SyncConnector, bridge: ClientAgentBridge
    ) -> None:
        self._identity = identity
        self._serializer = serializer

        self._connector_agent = connector_agent
        self._bridge = bridge

        # Several threads may submit at once. Re-entrant, as serializing an argument may use the same client again.
        self._lock = threading.RLock()

        self._valid_object_ids: Set[ObjectID] = set()
        self._pending_objects: List[ObjectCache] = list()

        # Equal payloads share one random ID: one minted after clear() cannot collide with one clear() still deletes.
        self._payload_hash_to_object_id: Dict[bytes, ObjectID] = {}

        self._serializer_object_id = self.__send_serializer()

    def buffer_send_function(self, fn: Callable[..., Any], call_cache: Dict[int, ObjectCache]) -> ObjectCache:
        """Serialize `fn` as it is now, unless `call_cache` holds it, see `buffer_send_object()`."""
        with self._lock:
            if id(fn) not in call_cache:
                call_cache[id(fn)] = self.__buffer_send_serialized_object(self.__construct_function(fn))

            return call_cache[id(fn)]

    def buffer_send_object(self, obj: Any, name: Optional[str], call_cache: Dict[int, ObjectCache]) -> ObjectCache:
        """
        Serialize `obj` as it is now, unless `call_cache` holds it.

        `call_cache` maps the `id()` of what the current call of the client already serialized.
        A later call starts with an empty one, as the user may have changed the objects in between.
        """
        with self._lock:
            if id(obj) not in call_cache:
                call_cache[id(obj)] = self.__buffer_send_serialized_object(self.__construct_object(obj, name))

            return call_cache[id(obj)]

    def commit_send_objects(self) -> None:
        with self._lock:
            if not self._pending_objects:
                return

            object_instructions_to_send = [
                (obj_cache.object_id, obj_cache.object_type, obj_cache.object_name, len(obj_cache.object_payload))
                for obj_cache in self._pending_objects
            ]

            self._connector_agent.send(
                ObjectInstruction(
                    instructionType=ObjectInstruction.ObjectInstructionType.create,
                    objectUser=self._identity,
                    objectMetadata=ObjectMetadata(
                        objectIds=[object_id for object_id, _, _, _ in object_instructions_to_send],
                        objectTypes=[object_type for _, object_type, _, _ in object_instructions_to_send],
                        objectNames=[object_name for _, _, object_name, _ in object_instructions_to_send],
                        objectSizes=[size for _, _, _, size in object_instructions_to_send],
                    ),
                )
            )

            # Do the actual uploads within the agent's asyncio loop.
            #
            # All of the uploads are started before waiting for any of them, so that these pipeline instead of being
            # uploaded one round-trip at a time.

            pending_uploads = [
                self._bridge.run_in_agent(self.__set_object(obj_cache.object_id, obj_cache.object_payload))
                for obj_cache in self._pending_objects
            ]

            for pending_upload in pending_uploads:
                _ = pending_upload.result()

            self._pending_objects.clear()

    def add_result_object(self, object_id: ObjectID) -> None:
        """Adds a task's result, which `fetch_object()` can fetch until `clear()` deletes it."""
        self._valid_object_ids.add(object_id)

    def fetch_object(
        self, object_id: ObjectID, is_exception: bool, delete_after_fetch: bool
    ) -> concurrent.futures.Future[Any]:
        """
        Starts fetching and deserializing an object from the object storage server.

        If `is_exception` is True, the object is deserialized using the exception deserializer. Otherwise, the object is
        deserialized using the user-defined deserializer.
        """

        # Do the actual object download within the agent's asyncio loop

        return self._bridge.run_in_agent(self.__get_object(object_id, is_exception, delete_after_fetch))

    def clear(self) -> None:
        """
        remove all committed and pending objects.
        """

        with self._lock:
            self._pending_objects.clear()

            # the Clear instruction does not clear the serializer.
            self._valid_object_ids.clear()
            self._valid_object_ids.add(self._serializer_object_id)

            self._payload_hash_to_object_id.clear()

            self._connector_agent.send(
                ObjectInstruction(
                    instructionType=ObjectInstruction.ObjectInstructionType.clear,
                    objectUser=self._identity,
                    objectMetadata=ObjectMetadata(objectIds=()),
                )
            )

    def is_valid_object_id(self, object_id: ObjectID) -> bool:
        return object_id in self._valid_object_ids

    async def __set_object(self, object_id: ObjectID, payload: bytes) -> None:
        connector_storage = await self._bridge.object_storage_connector()
        await connector_storage.set_object(object_id, payload)

    async def __get_object(self, object_id: ObjectID, is_exception: bool, delete_after_fetch: bool) -> Any:
        connector_storage = await self._bridge.object_storage_connector()

        if not self.is_valid_object_id(object_id):  # the server would wait until somebody sends this object again
            raise MissingObjectError("the client has cleared the result of this task")

        payload = await connector_storage.get_object(object_id)
        self._valid_object_ids.discard(object_id)

        if delete_after_fetch:
            await connector_storage.delete_object(object_id)

        deserializer: Callable[[bytes], Any] = deserialize_failure if is_exception else self._serializer.deserialize

        # Deserializing a large object takes a significant amount of time, so it does not run on the agent's event
        # loop.
        try:
            deserialization = asyncio.get_running_loop().run_in_executor(None, deserializer, payload)
        except RuntimeError:  # no thread can start anymore while the interpreter waits for the script's last threads
            return deserializer(payload)

        return await deserialization

    def __construct_serializer(self) -> ObjectCache:
        serializer_payload = cloudpickle.dumps(self._serializer, protocol=pickle.HIGHEST_PROTOCOL)
        object_id = ObjectID.generate_serializer_object_id(self._identity)
        serializer_cache = ObjectCache(
            object_id, ObjectMetadata.ObjectContentType.serializer, b"serializer", serializer_payload
        )

        return serializer_cache

    def __construct_function(self, fn: Callable[..., Any]) -> ObjectCache:
        function_payload = self._serializer.serialize(fn)
        object_id = self.__object_id_for_payload(function_payload)
        function_cache = ObjectCache(
            object_id,
            ObjectMetadata.ObjectContentType.object,
            getattr(fn, "__name__", f"<func {repr(object_id)}>").encode(),
            function_payload,
        )

        return function_cache

    def __construct_object(self, obj: Any, name: Optional[str]) -> ObjectCache:
        object_payload = self._serializer.serialize(obj)
        object_id = self.__object_id_for_payload(object_payload)
        name_bytes = name.encode() if name else f"<obj {repr(object_id)}>".encode()
        object_cache = ObjectCache(object_id, ObjectMetadata.ObjectContentType.object, name_bytes, object_payload)

        return object_cache

    def __object_id_for_payload(self, payload: bytes) -> ObjectID:
        # Reuse the object ID already minted for this exact payload (so the upload is skipped);
        # mint a fresh random ID the first time a payload is seen this session.
        payload_hash = hashlib.md5(payload).digest()
        object_id = self._payload_hash_to_object_id.get(payload_hash)
        if object_id is None or object_id not in self._valid_object_ids:
            object_id = ObjectID.generate_object_id(self._identity)
            self._payload_hash_to_object_id[payload_hash] = object_id
        return object_id

    def __buffer_send_serialized_object(self, object_cache: ObjectCache) -> ObjectCache:
        # Skip the upload if we already sent this object_id this session. _valid_object_ids is
        # assumed to reflect server state, which holds because the client only sends
        # create/clear and its objects live until it clear()s or disconnects (both reset
        # _valid_object_ids). The lone gap -- the scheduler wrongly declaring a live client
        # dead, then the client re-buffering an equal object -- would stall that task, never
        # corrupt data.
        if object_cache.object_id not in self._valid_object_ids:
            self._pending_objects.append(object_cache)
            self._valid_object_ids.add(object_cache.object_id)

        return object_cache

    def __send_serializer(self) -> ObjectID:
        serialized_serializer = self.__construct_serializer()
        self.__buffer_send_serialized_object(serialized_serializer)
        self.commit_send_objects()

        return serialized_serializer.object_id
