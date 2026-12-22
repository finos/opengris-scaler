from typing import Optional

from scaler.config.common.security import SecurityConfig
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncPublisher
from scaler.io.utility import serialize
from scaler.io.ymq import BinderSocket, Bytes, IOContext
from scaler.io.ymq.utils import to_tls_config
from scaler.protocol.capnp import BaseMessage


class YMQAsyncPublisher(AsyncPublisher):
    def __init__(self, context: IOContext, identity: bytes) -> None:
        self._ymq_context: Optional[IOContext] = context
        self._identity = identity
        self._address: Optional[AddressConfig] = None
        self._socket: Optional[BinderSocket] = BinderSocket(self._ymq_context, self._identity.decode())

    async def bind(self, address: AddressConfig, security_config: Optional[SecurityConfig] = None) -> None:
        assert self._socket is not None

        bound_address = await self._socket.bind_to(repr(address), to_tls_config(security_config))
        self._address = AddressConfig.from_string(repr(bound_address))

    def __del__(self) -> None:
        self.destroy()

    def destroy(self) -> None:
        if self._socket is None:
            return

        self._socket.shutdown()

        self._socket = None
        self._ymq_context = None

    @property
    def identity(self) -> bytes:
        return self._identity

    @property
    def address(self) -> Optional[AddressConfig]:
        return self._address

    async def send(self, message: BaseMessage) -> None:
        if self._socket is None:
            return

        self._socket.send_multicast_message(Bytes(serialize(message)))
