import logging
import threading
from datetime import timedelta
from typing import Callable, Optional

import zmq

from scaler.config.types.address import AddressConfig
from scaler.io.mixins import SyncSubscriber
from scaler.io.utility import deserialize
from scaler.protocol.capnp import BaseMessage

logger = logging.getLogger(__name__)


class ZMQSyncSubscriber(SyncSubscriber):
    def __init__(
        self,
        # quoted: pyzmq < 26 has no SyncContext at runtime
        context: "zmq.SyncContext",
        identity: bytes,
        address: AddressConfig,
        callback: Callable[[BaseMessage], None],
        timeout: Optional[timedelta] = None,
    ) -> None:
        super().__init__()

        self._stop_event = threading.Event()

        self._zmq_context: zmq.SyncContext = context
        self._identity = identity
        self._address = address
        self._callback = callback
        self._timeout = timeout

        self.__initialize()

    def __close(self) -> None:
        self._socket.close()

    def __stop_polling(self) -> None:
        self._stop_event.set()

    def destroy(self) -> None:
        self.__stop_polling()

    def run(self) -> None:
        while not self._stop_event.is_set():
            self.__routine_polling()

        self.__close()

    def __initialize(self) -> None:
        self._socket = self._zmq_context.socket(zmq.SUB)
        self._socket.setsockopt(zmq.RCVHWM, 0)

        if self._timeout is None:
            self._socket.setsockopt(zmq.RCVTIMEO, -1)
        else:
            timeout_milliseconds = int(self._timeout.total_seconds() * 1000)
            self._socket.setsockopt(zmq.RCVTIMEO, timeout_milliseconds)

        # Subscribe to all messages: ZMQAsyncPublisher / YMQAsyncPublisher send payloads
        # without a topic prefix, so the subscription filter must be empty to match.
        self._socket.subscribe(b"")
        self._socket.connect(repr(self._address))

    def __routine_polling(self) -> None:
        try:
            self.__routine_receive(self._socket.recv(copy=False).bytes)
        except zmq.Again:
            assert self._timeout is not None
            raise TimeoutError(f"Cannot connect to {self._address!r} in {self._timeout.total_seconds()} seconds")

    def __routine_receive(self, payload: bytes) -> None:
        result: Optional[BaseMessage] = deserialize(payload)
        if result is None:
            logger.error(f"received unknown message: {payload!r}")
            return None

        self._callback(result)
