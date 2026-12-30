import asyncio
import contextlib
import socket
import subprocess
import sys
import unittest
from unittest.mock import AsyncMock

from typing_extensions import override

from scaler.config.types.address import AddressConfig
from scaler.io.mixins import ConnectorRemoteType
from scaler.io.ymq import MAGIC_STRING, ConnectorSocketClosedByRemoteEndError, IOContext
from scaler.io.ymq_async_connector import YMQAsyncConnector
from scaler.io.ymq_async_object_storage_connector import YMQAsyncObjectStorageConnector
from scaler.utility.network_util import OS_PICKED_PORT
from tests.io import peer_identity_subject

TIMEOUT_SECONDS = 0.5
RECEIVE_TIMEOUT_SECONDS = 10
# A connector that dials again does so within milliseconds.
REDIAL_WINDOW_SECONDS = 0.5
PREVIOUS_MAGIC_STRING = MAGIC_STRING[:-1] + bytes([MAGIC_STRING[-1] - 1])

# The subject waits up to 30 s for the receive to fail, and exits at once when it grows too much.
PEER_IDENTITY_SUBJECT_TIMEOUT_SECONDS = 60


class TestConnect(unittest.IsolatedAsyncioTestCase):
    """A connector tries for 51 s to reach its peer. The event loop must stay free meanwhile."""

    @override
    def setUp(self) -> None:
        # a bound socket that never listens refuses every connection, and no other process can take its port
        refusing_socket = self.enterContext(socket.socket(socket.AddressFamily.AF_INET, socket.SocketKind.SOCK_STREAM))
        refusing_socket.bind(("127.0.0.1", OS_PICKED_PORT))
        self.address = AddressConfig.from_string(f"tcp://127.0.0.1:{refusing_socket.getsockname()[1]}")

    async def test_a_connector_leaves_the_event_loop_free(self) -> None:
        connector = YMQAsyncConnector(IOContext(), identity=b"connector", callback=AsyncMock())

        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(TIMEOUT_SECONDS):
                await connector.connect(self.address, ConnectorRemoteType.Binder)

    async def test_an_object_storage_connector_leaves_the_event_loop_free(self) -> None:
        connector = YMQAsyncObjectStorageConnector(IOContext(), identity=b"connector")

        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(TIMEOUT_SECONDS):
                await connector.connect(self.address)

        self.assertFalse(connector.is_connected())


@unittest.skipIf(sys.platform == "win32", "needs SIGSTOP to keep the peer from reading its socket")
class TestPeerIdentity(unittest.TestCase):
    def test_a_peer_back_under_another_identity_ends_the_connection(self) -> None:
        """A peer that dies with unread bytes resets the link, and another process then listens at its address.

        The pending receive fails with ConnectorSocketClosedByRemoteEnd.
        The connector does not reconnect to the stranger in a loop.
        The scenario runs in a subprocess, which ends itself if it grows past 512 MiB.
        """
        completed = subprocess.run(
            [sys.executable, "-m", peer_identity_subject.SUBJECT_MODULE],
            capture_output=True,
            text=True,
            timeout=PEER_IDENTITY_SUBJECT_TIMEOUT_SECONDS,
        )
        self.assertEqual(
            completed.returncode,
            peer_identity_subject.EXIT_CLOSED_BY_REMOTE_END,
            f"stdout: {completed.stdout}\nstderr: {completed.stderr[-2000:]}",
        )


class TestProtocolMismatch(unittest.IsolatedAsyncioTestCase):
    async def test_a_peer_of_another_version_ends_the_connector(self) -> None:
        """A peer that sends another magic string fails the pending receive, and the connector does not dial again."""
        connection_count = 0

        async def answer_as_the_previous_version(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            nonlocal connection_count
            connection_count += 1
            writer.write(PREVIOUS_MAGIC_STRING)
            with contextlib.suppress(ConnectionError):
                await reader.read()  # until the connector closes its end
            writer.close()

        server = await asyncio.start_server(answer_as_the_previous_version, "127.0.0.1", OS_PICKED_PORT)
        async with server:
            address = AddressConfig.from_string(f"tcp://127.0.0.1:{server.sockets[0].getsockname()[1]}")
            connector = YMQAsyncConnector(IOContext(), identity=b"connector", callback=AsyncMock())
            await connector.connect(address, ConnectorRemoteType.Binder)

            with self.assertRaises(ConnectorSocketClosedByRemoteEndError):
                async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
                    await connector.receive()

            await asyncio.sleep(REDIAL_WINDOW_SECONDS)
            connector.destroy()

        self.assertEqual(connection_count, 1)


if __name__ == "__main__":
    unittest.main()
