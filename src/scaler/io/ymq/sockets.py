import asyncio
from typing import Any, Callable, Optional, Union

from scaler.io.ymq import _ymq
from scaler.io.ymq.utils import call_async, call_sync, start_async


class _AsyncReceiver:
    """Runs one native receive at a time, and hands the receive of a cancelled caller to the next caller.

    A native receive cannot be cancelled: left behind, it would take the next message and drop it.
    """

    def __init__(self, recv_message: Callable[[Callable[[Union[_ymq.Message, Exception]], None]], None]) -> None:
        self._recv_message = recv_message
        self._lock = asyncio.Lock()
        self._pending_receive: Optional[asyncio.Future[_ymq.Message]] = None

    async def recv_message(self) -> _ymq.Message:
        async with self._lock:
            if self._pending_receive is None:
                self._pending_receive = start_async(self._recv_message)

            try:
                message = await asyncio.shield(self._pending_receive)
            except asyncio.CancelledError:
                # the receive stays pending, even if already done, for the next caller
                raise
            except BaseException:
                self._pending_receive = None
                raise

            self._pending_receive = None
            return message


class BinderSocket:
    __doc__ = _ymq.BinderSocket.__doc__

    _base: _ymq.BinderSocket

    def __init__(self, context: _ymq.IOContext, identity: str) -> None:
        self._base = _ymq.BinderSocket(context, identity)
        self._receiver = _AsyncReceiver(self._base.recv_message)

    @property
    def identity(self) -> str:
        return self._base.identity

    async def bind_to(self, address: str, tls_config: Optional[_ymq.TLSConfig] = None) -> _ymq.Address:
        return await call_async(self._base.bind_to, address, tls_config)

    def bind_to_sync(
        self, address: str, tls_config: Optional[_ymq.TLSConfig] = None, /, timeout: Optional[float] = None
    ) -> _ymq.Address:
        return call_sync(self._base.bind_to, timeout, address, tls_config)

    async def send_message(self, remote_identity: str, message_payload: _ymq.Bytes) -> None:
        await call_async(self._base.send_message, remote_identity, message_payload)

    def send_message_sync(
        self, remote_identity: str, message_payload: _ymq.Bytes, /, timeout: Optional[float] = None
    ) -> None:
        call_sync(self._base.send_message, timeout, remote_identity, message_payload)

    def send_multicast_message(self, message_payload: _ymq.Bytes, remote_prefix: Optional[str] = None) -> None:
        self._base.send_multicast_message(message_payload, remote_prefix)

    async def recv_message(self) -> _ymq.Message:
        return await self._receiver.recv_message()

    def recv_message_sync(self, /, timeout: Optional[float] = None) -> _ymq.Message:
        return call_sync(self._base.recv_message, timeout)

    def close_connection(self, remote_identity: str) -> None:
        self._base.close_connection(remote_identity)

    def shutdown(self) -> None:
        self._base.shutdown()


class ConnectorSocket:
    __doc__ = _ymq.ConnectorSocket.__doc__

    _base: _ymq.ConnectorSocket

    def __init__(self, base: _ymq.ConnectorSocket) -> None:
        self._base = base
        self._receiver = _AsyncReceiver(self._base.recv_message)

    @staticmethod
    def connect(
        context: _ymq.IOContext,
        identity: str,
        address: str,
        max_retry_times: int = _ymq.DEFAULT_MAX_RETRY_TIMES,
        init_retry_delay: int = _ymq.DEFAULT_INIT_RETRY_DELAY,
        tls_config: Optional[_ymq.TLSConfig] = None,
    ) -> "ConnectorSocket":
        base_socket: Optional[_ymq.ConnectorSocket] = None

        def create(callback: Callable[[Optional[Exception]], None], *args: Any, **kwargs: Any) -> None:
            nonlocal base_socket
            base_socket = _ymq.ConnectorSocket.connect(callback, *args, **kwargs)

        call_sync(create, None, context, identity, address, max_retry_times, init_retry_delay, tls_config)
        assert base_socket is not None

        return ConnectorSocket(base_socket)

    @staticmethod
    async def async_connect(
        context: _ymq.IOContext,
        identity: str,
        address: str,
        max_retry_times: int = _ymq.DEFAULT_MAX_RETRY_TIMES,
        init_retry_delay: int = _ymq.DEFAULT_INIT_RETRY_DELAY,
        tls_config: Optional[_ymq.TLSConfig] = None,
    ) -> "ConnectorSocket":
        base_socket: Optional[_ymq.ConnectorSocket] = None

        def create(callback: Callable[[Optional[Exception]], None], *args: Any, **kwargs: Any) -> None:
            nonlocal base_socket
            base_socket = _ymq.ConnectorSocket.connect(callback, *args, **kwargs)

        await call_async(create, context, identity, address, max_retry_times, init_retry_delay, tls_config)
        assert base_socket is not None

        return ConnectorSocket(base_socket)

    @staticmethod
    def bind(
        context: _ymq.IOContext, identity: str, address: str, tls_config: Optional[_ymq.TLSConfig] = None
    ) -> "ConnectorSocket":
        base_socket: Optional[_ymq.ConnectorSocket] = None

        def create(callback: Callable[[Union[_ymq.Address, Exception]], None], *args: Any, **kwargs: Any) -> None:
            nonlocal base_socket
            base_socket = _ymq.ConnectorSocket.bind(callback, *args, **kwargs)

        call_sync(create, None, context, identity, address, tls_config)
        assert base_socket is not None

        return ConnectorSocket(base_socket)

    @property
    def identity(self) -> str:
        return self._base.identity

    async def send_message(self, message_payload: _ymq.Bytes) -> None:
        await call_async(self._base.send_message, message_payload)

    def send_message_sync(self, message_payload: _ymq.Bytes, /, timeout: Optional[float] = None) -> None:
        call_sync(self._base.send_message, timeout, message_payload)

    async def recv_message(self) -> _ymq.Message:
        return await self._receiver.recv_message()

    def recv_message_sync(self, /, timeout: Optional[float] = None) -> _ymq.Message:
        return call_sync(self._base.recv_message, timeout)

    def shutdown(self) -> None:
        self._base.shutdown()
