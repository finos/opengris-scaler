import asyncio
import collections
import gc
import pathlib
import socket
import struct
import unittest
from typing import Any, Awaitable, Callable, Deque, Dict, List, Union

from typing_extensions import override

from scaler.config.types.address import AddressConfig
from scaler.io.ymq import (
    MAGIC_STRING,
    BinderSocket,
    Bytes,
    ConnectionLostError,
    ConnectorSocket,
    ErrorCode,
    InvalidAddressFormatError,
    IOContext,
    Message,
    TLSConfig,
)
from scaler.io.ymq.sockets import _AsyncReceiver

# Reuse the self-signed certificate/key pair shipped for the C++ OpenSSL tests.
_OPENSSL_TEST_DIR = pathlib.Path(__file__).resolve().parents[2] / "cpp" / "wrapper" / "openssl"
_CERT_CHAIN = str(_OPENSSL_TEST_DIR / "sample_cert.pem")
_PRIVATE_KEY = str(_OPENSSL_TEST_DIR / "sample_private_key.pem")

# More than loopback's buffers hold for a peer that does not read, Windows' 16 MB maximum receive window included.
_STALLED_SEND_BYTES = 64 * 1024 * 1024
# Windows completes at most two sends to a peer that does not read, whatever their size (Microsoft KB 214397).
_STALLED_SENDS = 3
_SEND_SETTLE_SECONDS = 0.2
_SEND_FAIL_TIMEOUT_SECONDS = 5.0
_RECV_SETTLE_SECONDS = 0.2
_RECV_TIMEOUT_SECONDS = 5.0

# Peer bytes that make a YMQ socket abort the connection itself, so the abort cancels the in-flight write on every OS.
# A reset is not enough: the OS can fail the write first, which reports success (see MessageConnection::onWriteDone).
_UNALLOCATABLE_FRAME_HEADER = struct.pack("<Q", 2**64 - 1)  # no buffer holds a frame this long


def _ymq_frame(payload: bytes) -> bytes:
    return struct.pack("<Q", len(payload)) + payload


class TestSockets(unittest.IsolatedAsyncioTestCase):
    async def test_basic(self) -> None:
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")
        self.assertEqual(binder.identity, "binder")

        address = await binder.bind_to("tcp://127.0.0.1:0")

        connector = ConnectorSocket.connect(ctx, "connector", repr(address))
        self.assertEqual(connector.identity, "connector")

        await connector.send_message(Bytes(b"payload"))
        msg = await binder.recv_message()

        assert msg.address is not None
        self.assertEqual(msg.address.data, b"connector")
        self.assertEqual(msg.payload.data, b"payload")

    async def test_connector_send_under_an_aborted_connection_raises_connection_lost(self) -> None:
        """A connection lost under a send raises ConnectionLostError, and the connector can send again."""
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(_SEND_FAIL_TIMEOUT_SECONDS)

            connector = ConnectorSocket.connect(
                IOContext(), "connector", f"tcp://127.0.0.1:{listener.getsockname()[1]}"
            )
            self.addCleanup(connector.shutdown)
            peer, _ = listener.accept()

            with peer:
                payload = b"x" * _STALLED_SEND_BYTES
                sends = [asyncio.ensure_future(connector.send_message(Bytes(payload))) for _ in range(_STALLED_SENDS)]
                await self._assert_abort_raises_connection_lost(peer, MAGIC_STRING + _UNALLOCATABLE_FRAME_HEADER, sends)

            # the connector was not stopped: it reconnects, and the next send arrives
            new_peer, _ = await asyncio.get_running_loop().run_in_executor(None, listener.accept)
            with new_peer:
                new_peer.settimeout(_SEND_FAIL_TIMEOUT_SECONDS)
                await connector.send_message(Bytes(b"again"))
                expected = MAGIC_STRING + _ymq_frame(b"connector") + _ymq_frame(b"again")
                received = b""
                while len(received) < len(expected):
                    received += await asyncio.get_running_loop().run_in_executor(None, new_peer.recv, len(expected))
                self.assertEqual(received, expected)

    async def test_binder_send_under_an_aborted_connection_raises_connection_lost(self) -> None:
        """A connection lost under a binder's send raises ConnectionLostError, since nobody stopped the binder."""
        binder = BinderSocket(IOContext(), "binder")
        self.addCleanup(binder.shutdown)
        address = await binder.bind_to("tcp://127.0.0.1:0")

        with socket.create_connection(("127.0.0.1", AddressConfig.from_string(repr(address)).port)) as peer:
            peer.sendall(MAGIC_STRING + _ymq_frame(b"peer"))

            # queued until the peer has identified itself, then in flight, as the peer never reads
            payload = b"x" * _STALLED_SEND_BYTES
            sends = [asyncio.ensure_future(binder.send_message("peer", Bytes(payload))) for _ in range(_STALLED_SENDS)]
            await self._assert_abort_raises_connection_lost(peer, _UNALLOCATABLE_FRAME_HEADER, sends)

    async def _assert_abort_raises_connection_lost(
        self, peer: socket.socket, abort_bytes: bytes, sends: list[asyncio.Task[None]]
    ) -> None:
        await asyncio.sleep(_SEND_SETTLE_SECONDS)
        self.assertFalse(sends[-1].done(), f"the peer never reads, so the last send should be in flight: {sends[-1]!r}")

        peer.sendall(abort_bytes)

        with self.assertRaises(ConnectionLostError) as exc:
            await asyncio.wait_for(sends[-1], _SEND_FAIL_TIMEOUT_SECONDS)
        self.assertEqual(exc.exception.code, ErrorCode.ConnectionLost)

        # the earlier sends succeed where the OS took them whole (Windows), else they raise ConnectionLostError too
        for result in await asyncio.gather(*sends[:-1], return_exceptions=True):
            self.assertTrue(result is None or isinstance(result, ConnectionLostError), repr(result))

    async def test_invalid_address(self) -> None:
        ctx = IOContext()

        with self.assertRaises(InvalidAddressFormatError) as exc:
            await BinderSocket(ctx, "binder").bind_to("invalid_address")
        self.assertEqual(exc.exception.code, ErrorCode.InvalidAddressFormat)

    async def test_routing(self) -> None:
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")

        address = await binder.bind_to("tcp://127.0.0.1:0")

        connector1 = ConnectorSocket.connect(ctx, "connector1", repr(address))
        connector2 = ConnectorSocket.connect(ctx, "connector2", repr(address))

        await binder.send_message("connector2", Bytes(b"2"))
        await binder.send_message("connector1", Bytes(b"1"))

        msg1 = await connector1.recv_message()
        self.assertEqual(msg1.payload.data, b"1")

        msg2 = await connector2.recv_message()
        self.assertEqual(msg2.payload.data, b"2")

    async def test_pingpong(self) -> None:
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")

        address = await binder.bind_to("tcp://127.0.0.1:0")

        connector = ConnectorSocket.connect(ctx, "connector", repr(address))

        async def binder_routine(binder: BinderSocket, limit: int) -> bool:
            i = 0
            while i < limit:
                await binder.send_message("connector", Bytes(f"{i}".encode()))
                msg = await binder.recv_message()
                assert msg.payload.data is not None

                recv_i = int(msg.payload.data.decode())
                if recv_i - i > 1:
                    return False
                i = recv_i + 1
            return True

        async def connector_routine(connector: ConnectorSocket, limit: int) -> bool:
            i = 0
            while True:
                msg = await connector.recv_message()
                assert msg.payload.data is not None
                recv_i = int(msg.payload.data.decode())
                if recv_i - i > 1:
                    return False
                i = recv_i + 1
                await connector.send_message(Bytes(f"{i}".encode()))

                # when the connector sends `limit - 1`, we're done
                if i >= limit - 1:
                    break
            return True

        binder_success, connector_success = await asyncio.gather(
            binder_routine(binder, 100), connector_routine(connector, 100)
        )

        if not binder_success:
            self.fail("binder failed")

        if not connector_success:
            self.fail("connector failed")

    async def test_big_message(self) -> None:
        # Remove slow asyncio routine warnings
        loop = asyncio.get_event_loop()
        loop.slow_callback_duration = 0.5

        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")
        self.assertEqual(binder.identity, "binder")

        address = await binder.bind_to("tcp://127.0.0.1:0")

        connector = ConnectorSocket.connect(ctx, "connector", repr(address))
        self.assertEqual(connector.identity, "connector")

        for _ in range(10):
            await connector.send_message(Bytes(b"." * 500_000_000))
            msg = await binder.recv_message()

            assert msg.address is not None
            self.assertEqual(msg.address.data, b"connector")
            self.assertEqual(msg.payload.data, b"." * 500_000_000)

    async def test_multicast(self) -> None:
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")

        address = await binder.bind_to("tcp://127.0.0.1:0")

        connector1 = ConnectorSocket.connect(ctx, "connector1", repr(address))
        connector2 = ConnectorSocket.connect(ctx, "connector2", repr(address))

        # make sure all connectors are connected

        await connector1.send_message(Bytes(b"ready1"))
        await connector2.send_message(Bytes(b"ready2"))

        await binder.recv_message()
        await binder.recv_message()

        # send a broadcast message

        binder.send_multicast_message(Bytes(b"all"))

        msg1 = await connector1.recv_message()
        msg2 = await connector2.recv_message()
        self.assertEqual(msg1.payload.data, b"all")
        self.assertEqual(msg2.payload.data, b"all")

        # send a multicast message only matching connector 1

        binder.send_multicast_message(Bytes(b"filtered"), "connector1")

        msg1 = await connector1.recv_message()
        self.assertEqual(msg1.payload.data, b"filtered")

        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(connector2.recv_message(), timeout=0.2)  # connector2 should not receive anything

    async def test_tls(self) -> None:
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")

        tls_config = TLSConfig(cert_chain=_CERT_CHAIN, private_key=_PRIVATE_KEY)

        # Only provide a certificate chain and private key to the binder (server).
        bound_address = await binder.bind_to("tls://127.0.0.1:0", tls_config)
        self.assertEqual(repr(bound_address)[:6], "tls://")

        connector = ConnectorSocket.connect(ctx, "connector", repr(bound_address))
        self.assertEqual(connector.identity, "connector")

        # Connector -> Binder
        await connector.send_message(Bytes(b"secret-payload"))
        msg = await asyncio.wait_for(binder.recv_message(), timeout=5.0)

        assert msg.address is not None
        self.assertEqual(msg.address.data, b"connector")
        self.assertEqual(msg.payload.data, b"secret-payload")

        # Binder -> Connector
        await binder.send_message("connector", Bytes(b"secret-reply"))
        msg = await asyncio.wait_for(connector.recv_message(), timeout=5.0)
        self.assertEqual(msg.payload.data, b"secret-reply")

    async def test_binder_recv_after_a_cancelled_recv_gets_every_message(self) -> None:
        """A cancelled binder recv_message() leaves the next message to the next recv_message()."""
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")
        self.addCleanup(binder.shutdown)
        address = await binder.bind_to("tcp://127.0.0.1:0")
        connector = ConnectorSocket.connect(ctx, "connector", repr(address))
        self.addCleanup(connector.shutdown)

        await self._cancel_pending_recv(binder.recv_message)

        await connector.send_message(Bytes(b"first"))
        await connector.send_message(Bytes(b"second"))

        first = await asyncio.wait_for(binder.recv_message(), _RECV_TIMEOUT_SECONDS)
        second = await asyncio.wait_for(binder.recv_message(), _RECV_TIMEOUT_SECONDS)
        self.assertEqual(first.payload.data, b"first")
        self.assertEqual(second.payload.data, b"second")

    async def test_connector_recv_after_a_cancelled_recv_gets_every_message(self) -> None:
        """A cancelled connector recv_message() leaves the next message to the next recv_message()."""
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")
        self.addCleanup(binder.shutdown)
        address = await binder.bind_to("tcp://127.0.0.1:0")
        connector = ConnectorSocket.connect(ctx, "connector", repr(address))
        self.addCleanup(connector.shutdown)

        # the binder only routes to a connector that has identified itself
        await connector.send_message(Bytes(b"ready"))
        await asyncio.wait_for(binder.recv_message(), _RECV_TIMEOUT_SECONDS)

        await self._cancel_pending_recv(connector.recv_message)

        await binder.send_message("connector", Bytes(b"first"))
        await binder.send_message("connector", Bytes(b"second"))

        first = await asyncio.wait_for(connector.recv_message(), _RECV_TIMEOUT_SECONDS)
        second = await asyncio.wait_for(connector.recv_message(), _RECV_TIMEOUT_SECONDS)
        self.assertEqual(first.payload.data, b"first")
        self.assertEqual(second.payload.data, b"second")

    async def test_concurrent_recvs_get_one_message_each(self) -> None:
        """Concurrent recv_message() calls on one socket each get their own message, in order."""
        ctx = IOContext()
        binder = BinderSocket(ctx, "binder")
        self.addCleanup(binder.shutdown)
        address = await binder.bind_to("tcp://127.0.0.1:0")
        connector = ConnectorSocket.connect(ctx, "connector", repr(address))
        self.addCleanup(connector.shutdown)

        recvs = [asyncio.ensure_future(binder.recv_message()) for _ in range(2)]
        await connector.send_message(Bytes(b"first"))
        await connector.send_message(Bytes(b"second"))

        first, second = await asyncio.wait_for(asyncio.gather(*recvs), _RECV_TIMEOUT_SECONDS)
        self.assertEqual(first.payload.data, b"first")
        self.assertEqual(second.payload.data, b"second")

    async def _cancel_pending_recv(self, recv_message: Callable[[], Awaitable[Message]]) -> None:
        recv = asyncio.ensure_future(recv_message())
        await asyncio.sleep(_RECV_SETTLE_SECONDS)
        self.assertFalse(recv.done(), f"nothing was sent, so the receive should be pending: {recv!r}")

        recv.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await recv


class TestAsyncReceiver(unittest.IsolatedAsyncioTestCase):
    """Timings no real socket can force: a message or an error that completes the receive as its caller is cancelled."""

    @override
    def setUp(self) -> None:
        self._callbacks: Deque[Callable[[Union[Message, Exception]], None]] = collections.deque()
        self._receiver = _AsyncReceiver(self._callbacks.append)

    async def test_message_arriving_as_the_caller_is_cancelled_goes_to_the_next_caller(self) -> None:
        """A message that completes the receive of a caller already being cancelled is kept for the next caller."""
        recv = asyncio.ensure_future(self._receiver.recv_message())
        await asyncio.sleep(0)
        self.assertEqual(len(self._callbacks), 1)

        message = Message(address=None, payload=b"payload")
        self._callbacks.popleft()(message)
        recv.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await recv

        self.assertIs(await asyncio.wait_for(self._receiver.recv_message(), _RECV_TIMEOUT_SECONDS), message)
        self.assertEqual(len(self._callbacks), 0, "the kept message must not start another native receive")

    async def test_failed_receive_is_not_reused(self) -> None:
        """A receive that failed raises once, and the next recv_message() starts a new native receive."""
        recv = asyncio.ensure_future(self._receiver.recv_message())
        await asyncio.sleep(0)
        self._callbacks.popleft()(ConnectionLostError(ErrorCode.ConnectionLost, "lost"))
        with self.assertRaises(ConnectionLostError):
            await asyncio.wait_for(recv, _RECV_TIMEOUT_SECONDS)

        recv = asyncio.ensure_future(self._receiver.recv_message())
        await asyncio.sleep(0)
        self.assertEqual(len(self._callbacks), 1)
        message = Message(address=None, payload=b"payload")
        self._callbacks.popleft()(message)
        self.assertIs(await asyncio.wait_for(recv, _RECV_TIMEOUT_SECONDS), message)

    async def test_kept_receive_failing_with_no_caller_is_not_reported_as_unread(self) -> None:
        """A closing socket fails the kept receive: asyncio must not log that nobody retrieved its exception."""
        reported: List[Dict[str, Any]] = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: reported.append(context))

        recv = asyncio.ensure_future(self._receiver.recv_message())
        await asyncio.sleep(0)
        recv.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await recv

        self._callbacks.popleft()(ConnectionLostError(ErrorCode.ConnectionLost, "lost"))
        await asyncio.sleep(0)
        del self._receiver, recv
        gc.collect()

        self.assertEqual(reported, [])
