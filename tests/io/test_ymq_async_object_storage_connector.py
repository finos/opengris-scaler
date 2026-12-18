import asyncio
import unittest
from unittest import mock

from typing_extensions import override

from scaler.config.types.address import AddressConfig
from scaler.io.ymq import Bytes, ConnectionLostError, ConnectorSocket, ErrorCode, IOContext, SocketStopRequestedError
from scaler.io.ymq_async_object_storage_connector import YMQAsyncObjectStorageConnector
from scaler.utility.exceptions import ObjectStorageException
from scaler.utility.identifiers import ClientID, ObjectID


class TestLostConnection(unittest.IsolatedAsyncioTestCase):
    """Whoever notices the loss first, `routine()` must raise it: that is what ends the agent that runs it."""

    @override
    async def asyncSetUp(self) -> None:
        self.object_id = ObjectID.generate_object_id(ClientID.generate_client_id("test"))

        self.stopped = asyncio.Event()
        self.socket = mock.Mock(spec=ConnectorSocket)
        self.socket.recv_message = self._receive_until_stopped
        self.socket.shutdown.side_effect = self.stopped.set

        self.connector = YMQAsyncObjectStorageConnector(mock.Mock(spec=IOContext), identity=b"connector")
        with mock.patch.object(ConnectorSocket, "async_connect", return_value=self.socket):
            await self.connector.connect(AddressConfig.from_string("tcp://127.0.0.1:1"))

    async def _receive_until_stopped(self) -> None:
        await self.stopped.wait()
        raise SocketStopRequestedError(ErrorCode.SocketStopRequested, "stopped")

    async def _lose_connection(self, _message: Bytes) -> None:
        raise ConnectionLostError(ErrorCode.ConnectionLost, "connection lost")

    async def test_a_request_notices_the_loss_while_the_routine_waits(self) -> None:
        self.socket.send_message = self._lose_connection
        routine = asyncio.ensure_future(self.connector.routine())
        await asyncio.sleep(0)

        with self.assertRaises(ObjectStorageException):
            await self.connector.set_object(self.object_id, b"payload")

        with self.assertRaises(ObjectStorageException):
            await routine

    async def test_a_request_notices_the_loss_before_the_routine_runs(self) -> None:
        self.socket.send_message = self._lose_connection

        with self.assertRaises(ObjectStorageException):
            await self.connector.set_object(self.object_id, b"payload")

        with self.assertRaises(ObjectStorageException):
            await self.connector.routine()

        await self.connector.routine()  # raises a loss once

    async def test_a_request_that_waits_for_another_one_fails_too(self) -> None:
        self.socket.send_message = self._lose_connection

        results = await asyncio.gather(
            *(self.connector.set_object(self.object_id, b"payload") for _ in range(3)), return_exceptions=True
        )

        self.assertEqual([type(result) for result in results], [ObjectStorageException] * 3)


if __name__ == "__main__":
    unittest.main()
