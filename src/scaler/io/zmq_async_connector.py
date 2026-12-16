from typing import Awaitable, Callable, Optional

import zmq
import zmq.asyncio

from scaler.config.common.security import SecurityConfig
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncConnector, ConnectorRemoteType
from scaler.io.network_backends import ZMQNetworkBackend
from scaler.io.utility import deserialize, serialize
from scaler.protocol.capnp import BaseMessage


class ZMQAsyncConnector(AsyncConnector):
    def __init__(
        self, context: zmq.asyncio.Context, identity: bytes, callback: Callable[[BaseMessage], Awaitable[None]]
    ) -> None:
        self._zmq_context = context
        self._identity = identity
        self._address: Optional[AddressConfig] = None
        self._socket: Optional[zmq.asyncio.Socket] = None

        self._callback: Callable[[BaseMessage], Awaitable[None]] = callback

    def __del__(self) -> None:
        self.destroy()

    def destroy(self) -> None:
        if self._socket is None:
            return

        if self._socket.closed:
            return

        self._socket.close(linger=1)

    async def connect(
        self, address: AddressConfig, remote_type: ConnectorRemoteType, security_config: Optional[SecurityConfig] = None
    ) -> None:
        ZMQNetworkBackend.raise_if_unsupported(address, security_config)

        self._address = address
        self.__create_socket()
        assert self._socket is not None

        self._socket.connect(repr(self._address))

    @property
    def identity(self) -> bytes:
        return self._identity

    @property
    def socket(self) -> zmq.asyncio.Socket:
        assert self._socket is not None
        return self._socket

    @property
    def address(self) -> Optional[AddressConfig]:
        return self._address

    async def routine(self) -> None:
        message: Optional[BaseMessage] = await self.receive()
        if message is None:
            return

        await self._callback(message)

    async def receive(self) -> Optional[BaseMessage]:
        if self._zmq_context.closed:
            return None

        if self._socket is None:
            return None

        if self._socket.closed:
            return None

        payload = await self._socket.recv(copy=False)
        result: Optional[BaseMessage] = deserialize(payload.bytes)
        if result is None:
            return None

        return result

    async def send(self, message: BaseMessage, *, detached: bool) -> None:
        # `detached` is ignored: ZMQ sockets are always fire-and-forget
        if self._socket is None:
            return

        await self._socket.send(serialize(message), copy=False)

    def __create_socket(self) -> None:
        assert self._socket is None

        self._socket = self._zmq_context.socket(zmq.DEALER)
        assert self._socket is not None

        self._socket.setsockopt(zmq.IDENTITY, self._identity)
        self._socket.setsockopt(zmq.SNDHWM, 0)
        self._socket.setsockopt(zmq.RCVHWM, 0)
