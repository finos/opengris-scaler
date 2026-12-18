import asyncio
import logging
from typing import Dict, Optional, Tuple

from scaler.config.common.security import SecurityConfig
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncObjectStorageConnector, ObjectStorageTotals
from scaler.io.ymq import Bytes, ConnectorSocket, IOContext, YMQException
from scaler.io.ymq.utils import to_tls_config
from scaler.protocol.capnp import ObjectRequestHeader, ObjectResponseHeader, TelemetryBatchList
from scaler.protocol.helpers import from_capnp_object_id, to_capnp_object_id
from scaler.utility.exceptions import ObjectStorageException
from scaler.utility.identifiers import ObjectID
from scaler.utility.telemetry import trace_context_field

logger = logging.getLogger(__name__)

_CONNECTION_FAILURE = "connection failure to object storage server."


class YMQAsyncObjectStorageConnector(AsyncObjectStorageConnector):
    """An asyncio connector that uses YMQ to connect to a Scaler's object storage instance."""

    RESPONSE_HEADER_LENGTH = 80

    def __init__(self, context: IOContext, identity: bytes) -> None:
        self._ymq_context: Optional[IOContext] = context
        self._identity = identity
        self._address: Optional[AddressConfig] = None

        self._connected_event = asyncio.Event()

        self._next_request_id = 0
        self._pending_get_requests: Dict[ObjectID, asyncio.Future[bytes]] = {}
        self._pending_info_request: Optional[asyncio.Future[ObjectStorageTotals]] = None
        self._pending_telemetry_request: Optional[asyncio.Future[TelemetryBatchList]] = None

        self._lock = asyncio.Lock()
        self._socket: Optional[ConnectorSocket] = None
        self._lost_by_request = False  # a request lost the connection, and `routine()` has not raised that yet

    def __del__(self) -> None:
        self.destroy()

    async def connect(self, address: AddressConfig, security_config: Optional[SecurityConfig] = None) -> None:
        self._address = address

        if self.is_connected():
            raise ObjectStorageException("connector is already connected.")

        assert self._ymq_context is not None
        self._socket = await ConnectorSocket.async_connect(
            self._ymq_context, self._identity.decode(), repr(address), tls_config=to_tls_config(security_config)
        )
        self._connected_event.set()

    async def wait_until_connected(self) -> None:
        await self._connected_event.wait()

    def is_connected(self) -> bool:
        return self._connected_event.is_set()

    def destroy(self) -> None:
        if self._socket is None:
            return

        self._socket.shutdown()

        self._socket = None
        self._ymq_context = None

    @property
    def address(self) -> Optional[AddressConfig]:
        return self._address

    async def routine(self) -> None:
        await self.wait_until_connected()

        response = await self.__receive_response()
        if response is None:
            return

        header, payload = response

        if header.responseType == ObjectResponseHeader.ObjectResponseType.infoGetTotalOK:
            self.__answer_info_request(payload)
            return

        if header.responseType == ObjectResponseHeader.ObjectResponseType.telemetryGetOK:
            self.__answer_telemetry_request(payload)
            return

        if header.responseType != ObjectResponseHeader.ObjectResponseType.getOK:
            return

        pending_get_future = self._pending_get_requests.pop(from_capnp_object_id(header.objectID), None)

        if pending_get_future is None:
            logger.warning(f"unknown get-ok response for unrequested object_id={repr(header.objectID)}.")
            return

        pending_get_future.set_result(payload)

    async def set_object(self, object_id: ObjectID, payload: bytes) -> None:
        await self.__send_request(object_id, len(payload), ObjectRequestHeader.ObjectRequestType.setObject, payload)

    async def get_object(self, object_id: ObjectID, max_payload_length: int = 2**64 - 1) -> bytes:
        pending_get_future = self._pending_get_requests.get(object_id)

        if pending_get_future is None:
            pending_get_future = asyncio.Future()
            self._pending_get_requests[object_id] = pending_get_future

            await self.__send_request(
                object_id, max_payload_length, ObjectRequestHeader.ObjectRequestType.getObject, None
            )

        return await pending_get_future

    async def delete_object(self, object_id: ObjectID) -> None:
        await self.__send_request(object_id, 0, ObjectRequestHeader.ObjectRequestType.deleteObject, None)

    async def duplicate_object_id(self, object_id: ObjectID, new_object_id: ObjectID) -> None:
        object_id_payload = to_capnp_object_id(object_id).to_bytes()

        await self.__send_request(
            new_object_id,
            len(object_id_payload),
            ObjectRequestHeader.ObjectRequestType.duplicateObjectID,
            object_id_payload,
        )

    async def info_get_total(self) -> ObjectStorageTotals:
        """What the storage server holds. One request may be in flight: the answer carries no request id."""
        if self._pending_info_request is not None:
            raise ObjectStorageException("an info-get-total request is already in flight.")

        self._pending_info_request = asyncio.get_running_loop().create_future()
        try:
            await self.__send_request(
                ObjectID(b"\x00" * 32), 0, ObjectRequestHeader.ObjectRequestType.infoGetTotal, None
            )
            return await self._pending_info_request
        finally:
            self._pending_info_request = None

    async def take_telemetry(self) -> TelemetryBatchList:
        """The telemetry the storage server buffered to relay, and whether it relays at all.

        One request may be in flight, as for info_get_total.
        """
        if self._pending_telemetry_request is not None:
            raise ObjectStorageException("a telemetry-get request is already in flight.")

        self._pending_telemetry_request = asyncio.get_running_loop().create_future()
        try:
            await self.__send_request(
                ObjectID(b"\x00" * 32), 0, ObjectRequestHeader.ObjectRequestType.telemetryGet, None
            )
            return await self._pending_telemetry_request
        finally:
            self._pending_telemetry_request = None

    def __answer_telemetry_request(self, payload: bytes) -> None:
        pending = self._pending_telemetry_request
        if pending is None or pending.done():
            logger.warning("unrequested telemetry-get response.")
            return

        pending.set_result(TelemetryBatchList.from_bytes(payload))

    def __answer_info_request(self, payload: bytes) -> None:
        pending = self._pending_info_request
        if pending is None or pending.done():
            logger.warning("unrequested info-get-total response.")
            return

        pending.set_result(ObjectStorageTotals.from_payload(payload))

    async def __send_request(
        self,
        object_id: ObjectID,
        payload_length: int,
        request_type: ObjectRequestHeader.ObjectRequestType,
        payload: Optional[bytes],
    ) -> None:
        request_id = self._next_request_id
        self._next_request_id += 1
        self._next_request_id %= 2**64 - 1  # UINT64_MAX

        header = ObjectRequestHeader(
            objectID=to_capnp_object_id(object_id),
            payloadLength=payload_length,
            requestID=request_id,
            requestType=request_type,
            **trace_context_field(),
        )

        async with self._lock:
            try:
                await self.__send(header.to_bytes())

                if payload is not None:
                    await self.__send(payload)
            except YMQException as e:
                if self._socket is not None:  # `routine()` has not noticed the loss
                    self._socket.shutdown()  # ends its wait for a response
                    self._socket = None
                    self._lost_by_request = True
                raise ObjectStorageException(_CONNECTION_FAILURE) from e

    async def __receive_response(self) -> Optional[Tuple[ObjectResponseHeader, bytes]]:
        if self._lost_by_request:
            self._lost_by_request = False
            raise ObjectStorageException(_CONNECTION_FAILURE)

        if self._socket is None:
            return None

        try:
            header_data = await self.__receive()
            assert len(header_data) == self.RESPONSE_HEADER_LENGTH
            header = ObjectResponseHeader.from_bytes(header_data)

            payload = await self.__receive() if header.payloadLength > 0 else b""
            assert len(payload) == header.payloadLength
        except YMQException as e:
            self._socket = None
            self._lost_by_request = False
            raise ObjectStorageException(_CONNECTION_FAILURE) from e

        return header, payload

    async def __send(self, data: bytes) -> None:
        await self.__get_socket().send_message(Bytes(data))

    async def __receive(self) -> bytes:
        data = (await self.__get_socket().recv_message()).payload.data
        assert data is not None
        return data

    def __get_socket(self) -> ConnectorSocket:
        """Must be called for every message, as the connection may be lost or closed between two of them."""
        if self._socket is None:
            raise ObjectStorageException("connector is not connected.")

        return self._socket
