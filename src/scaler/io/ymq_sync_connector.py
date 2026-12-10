import logging
from typing import Optional

from scaler.config.common.security import SecurityConfig
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import SyncConnector
from scaler.io.utility import deserialize, serialize
from scaler.io.ymq import Bytes, ConnectorSocket, ErrorCode, IOContext, SocketStopRequestedError
from scaler.io.ymq.utils import to_tls_config
from scaler.protocol.capnp import BaseMessage

logger = logging.getLogger(__name__)


class YMQSyncConnector(SyncConnector):
    def __init__(
        self,
        context: IOContext,
        identity: bytes,
        address: AddressConfig,
        security_config: Optional[SecurityConfig] = None,
    ) -> None:
        self._ymq_context: Optional[IOContext] = context
        self._identity = identity
        self._address = address

        self._socket: Optional[ConnectorSocket] = None
        self._socket = ConnectorSocket.connect(
            self._ymq_context, self._identity.decode(), repr(self._address), tls_config=to_tls_config(security_config)
        )

    def __del__(self) -> None:
        self.destroy()

    def destroy(self) -> None:
        if self._socket is None:
            return

        self._socket.shutdown()

        self._socket = None
        self._ymq_context = None

    @property
    def address(self) -> AddressConfig:
        return self._address

    @property
    def identity(self) -> bytes:
        return self._identity

    def send(self, message: BaseMessage) -> None:
        # one read of self._socket: destroy() on another thread may clear it between a check and a use
        socket = self._socket
        if socket is None:
            return

        socket.send_message_sync(Bytes(serialize(message)))

    def receive(self) -> Optional[BaseMessage]:
        socket = self._socket
        if socket is None:
            raise SocketStopRequestedError(ErrorCode.SocketStopRequested, "connector is destroyed")

        payload_data = socket.recv_message_sync().payload.data

        if payload_data is None:
            return None

        return self.__compose_message(payload_data)

    def __compose_message(self, payload: bytes) -> Optional[BaseMessage]:
        result: Optional[BaseMessage] = deserialize(payload)
        if result is None:
            logger.error(f"received unknown message: {payload!r}")
            return None

        return result
