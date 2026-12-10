from scaler.client.agent.mixins import DisconnectManager
from scaler.io.mixins import AsyncConnector
from scaler.protocol.capnp import ClientDisconnect, ClientShutdownResponse
from scaler.utility.exceptions import ClientQuitException, ClientShutdownException


class ClientDisconnectManager(DisconnectManager):
    def __init__(self) -> None:
        self._connector_internal: AsyncConnector
        self._connector_external: AsyncConnector

    def register(self, connector_internal: AsyncConnector, connector_external: AsyncConnector) -> None:
        self._connector_internal = connector_internal
        self._connector_external = connector_external

    async def on_client_disconnect(self, disconnect: ClientDisconnect) -> None:
        await self._connector_external.send(disconnect, detached=True)

        if disconnect.disconnectType == ClientDisconnect.DisconnectType.disconnect:
            raise ClientQuitException("client disconnecting")

    async def on_client_shutdown_response(self, response: ClientShutdownResponse) -> None:
        await self._connector_internal.send(response, detached=True)

        if not response.accepted:
            # The client ends anyway: sent after its last heartbeat, this lets the scheduler drop it for good.
            disconnect = ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect)
            await self._connector_external.send(disconnect, detached=True)

        raise ClientShutdownException("cluster shutting down")
