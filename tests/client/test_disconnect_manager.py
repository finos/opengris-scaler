import unittest
from unittest.mock import AsyncMock

from scaler.client.agent.disconnect_manager import ClientDisconnectManager
from scaler.protocol.capnp import ClientDisconnect, ClientShutdownResponse
from scaler.utility.exceptions import ClientShutdownException


class TestClientDisconnectManager(unittest.IsolatedAsyncioTestCase):
    async def test_a_refused_shutdown_disconnects_the_client(self) -> None:
        """Client.shutdown() ends the client also when it is refused, so it tells the scheduler that it is leaving."""
        connector_internal, connector_external = AsyncMock(), AsyncMock()
        manager = ClientDisconnectManager()
        manager.register(connector_internal=connector_internal, connector_external=connector_external)

        with self.assertRaises(ClientShutdownException):
            await manager.on_client_shutdown_response(ClientShutdownResponse(accepted=False))

        self.assertFalse(connector_internal.send.await_args.args[0].accepted)
        (disconnect,) = connector_external.send.await_args.args
        self.assertEqual(disconnect.disconnectType, ClientDisconnect.DisconnectType.disconnect)
