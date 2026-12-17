import ctypes
import gc
import logging
import multiprocessing
import sys
import threading
import time
from types import FunctionType
from typing import Any, Callable, Dict, Optional, Union

import cloudpickle
import psutil
from typing_extensions import override

from scaler.client.serializer.mixins import Serializer
from scaler.config.defaults import CLEANUP_INTERVAL_SECONDS
from scaler.utility.exceptions import DeserializeObjectError
from scaler.utility.identifiers import ClientID, ObjectID

logger = logging.getLogger(__name__)


class ObjectCache(threading.Thread):
    def __init__(self, garbage_collect_interval_seconds: int, trim_memory_threshold_bytes: int) -> None:
        threading.Thread.__init__(self)

        self._serializers: Dict[ObjectID, Serializer] = dict()

        self._garbage_collect_interval_seconds = garbage_collect_interval_seconds
        self._previous_garbage_collect_time = time.monotonic()
        self._trim_memory_threshold_bytes = trim_memory_threshold_bytes

        self._cached_objects: Dict[ObjectID, Any] = {}
        self._cached_objects_alive_since: Dict[ObjectID, float] = dict()
        self._cached_payloads: Dict[ObjectID, bytes] = {}
        self._cached_functions: Dict[ObjectID, Union[FunctionType, type, bytes]] = {}  # bytes: to be copied
        self._process = psutil.Process(multiprocessing.current_process().pid)
        # malloc_trim is glibc-only: macOS and Windows skip the optional RSS-trim hook
        self._libc: Optional[ctypes.CDLL]
        if sys.platform == "linux":
            self._libc = ctypes.cdll.LoadLibrary("libc.so.6")
        else:
            self._libc = None

        self._stop_event = threading.Event()

    @override
    def run(self) -> None:
        try:
            while not self._stop_event.wait(timeout=CLEANUP_INTERVAL_SECONDS):
                self.__clean_memory()
        finally:
            self.__clear()  # gracefully destroy all cached objects

    def destroy(self) -> None:
        self._stop_event.set()

    def add_serializer(self, client: ClientID, serializer: Serializer) -> None:
        self._serializers[ObjectID.generate_serializer_object_id(client)] = serializer

    def serialize(self, client: ClientID, obj: Any) -> bytes:
        return self.get_serializer(client).serialize(obj)

    def deserialize(self, client: ClientID, payload: bytes) -> Any:
        return self.get_serializer(client).deserialize(payload)

    def add_object(self, client: ClientID, object_id: ObjectID, object_bytes: bytes) -> None:

        if object_id.is_serializer():
            self.add_serializer(client, cloudpickle.loads(object_bytes))
        else:
            try:
                deserialized = self.__deserialize(client, object_id, object_bytes)
            except DeserializeObjectError as error:
                logger.exception(f"failed to deserialize received {object_id!r}, length={len(object_bytes)}")
                deserialized = error

            self._cached_objects[object_id] = deserialized
            self._cached_objects_alive_since[object_id] = time.monotonic()

    def add_payload(self, object_id: ObjectID, payload: bytes) -> None:
        self._cached_payloads[object_id] = payload

    def add_function(self, object_id: ObjectID, payload: bytes) -> None:
        self._cached_functions[object_id] = payload

    def del_object(self, object_id: ObjectID) -> None:
        self._serializers.pop(object_id, None)
        self._cached_objects_alive_since.pop(object_id, None)
        self._cached_objects.pop(object_id, None)
        self._cached_payloads.pop(object_id, None)
        self._cached_functions.pop(object_id, None)

    def has_object(self, object_id: ObjectID) -> bool:
        return object_id in self._cached_objects or object_id in self._serializers

    def has_payload(self, object_id: ObjectID) -> bool:
        return object_id in self._cached_payloads

    def has_function(self, object_id: ObjectID) -> bool:
        return object_id in self._cached_functions

    def copy_object(self, client: ClientID, object_id: ObjectID) -> Any:
        """A new copy of the object, which its task may change without another task seeing it."""
        return self.__deserialize(client, object_id, self._cached_payloads[object_id])

    def get_function(self, client: ClientID, object_id: ObjectID) -> Callable[..., Any]:
        """Tasks share a function or a class. Any other callable holds data, so each task gets its own copy."""
        function = self._cached_functions[object_id]
        if not isinstance(function, bytes):
            return function

        function = self.__deserialize(client, object_id, function)
        if isinstance(function, (FunctionType, type)):
            self._cached_functions[object_id] = function

        return function

    def get_object(self, object_id: ObjectID) -> Any:
        if object_id not in self._cached_objects:
            raise ValueError(f"cannot get object for {object_id!r}")

        obj = self._cached_objects[object_id]

        self._cached_objects_alive_since[object_id] = time.monotonic()

        if isinstance(obj, DeserializeObjectError):
            raise obj.with_traceback(None)  # the cached error must not collect the frames of every task

        return obj

    def get_serializer(self, client: ClientID) -> Serializer:
        serializer = self._serializers.get(ObjectID.generate_serializer_object_id(client))

        if serializer is None:
            raise DeserializeObjectError(f"cannot get serializer for {client!r}")

        return serializer

    def __deserialize(self, client: ClientID, object_id: ObjectID, payload: bytes) -> Any:
        try:
            return self.deserialize(client, payload)
        except Exception as error:
            raise DeserializeObjectError(
                f"failed to deserialize {object_id!r}: {type(error).__name__}: {error}"
            ) from error

    def __clean_memory(self) -> None:
        if time.monotonic() - self._previous_garbage_collect_time < self._garbage_collect_interval_seconds:
            return

        self._previous_garbage_collect_time = time.monotonic()

        gc.collect()

        if self._process.memory_info().rss < self._trim_memory_threshold_bytes:
            return

        if self._libc is not None:
            self._libc.malloc_trim(0)

    def __clear(self) -> None:
        self._cached_objects.clear()
        self._cached_objects_alive_since.clear()
        self._cached_payloads.clear()
        self._cached_functions.clear()
