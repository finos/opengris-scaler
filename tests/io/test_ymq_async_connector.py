import asyncio
import socket
import unittest
from unittest.mock import AsyncMock

from typing_extensions import override

from scaler.config.types.address import AddressConfig
from scaler.io.mixins import ConnectorRemoteType
from scaler.io.ymq import IOContext
from scaler.io.ymq_async_connector import YMQAsyncConnector
from scaler.io.ymq_async_object_storage_connector import YMQAsyncObjectStorageConnector
from scaler.utility.network_util import OS_PICKED_PORT

TIMEOUT_SECONDS = 0.5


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


if __name__ == "__main__":
    unittest.main()
