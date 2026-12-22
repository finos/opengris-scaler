import gc
import unittest
from unittest import mock

from typing_extensions import override

from scaler.config.types.address import AddressConfig
from scaler.io import ymq
from scaler.io.ymq import ConnectorSocketClosedByRemoteEndError
from scaler.io.ymq_sync_connector import YMQSyncConnector


class YMQSyncConnectorConnectFailureTest(unittest.TestCase):
    def test_a_failed_connect_is_collected_without_an_error(self) -> None:
        """A connector whose connect raised is garbage collected without its destructor raising."""
        connect_error = ConnectorSocketClosedByRemoteEndError(
            ymq.ErrorCode.ConnectorSocketClosedByRemoteEnd, "Retried times has reached maximum"
        )

        with mock.patch("scaler.io.ymq_sync_connector.ConnectorSocket.connect", side_effect=connect_error):
            with mock.patch("sys.unraisablehook") as unraisable_hook:
                with self.assertRaises(ConnectorSocketClosedByRemoteEndError):
                    YMQSyncConnector(
                        context=mock.Mock(),
                        identity=b"test-connector",
                        address=AddressConfig.from_string("tcp://127.0.0.1:0"),
                    )
                gc.collect()

        unraisable_hook.assert_not_called()


class YMQConnectorShutDownTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.context = ymq.IOContext()
        self.binder = ymq.BinderSocket(self.context, "binder")
        self.address = repr(self.binder.bind_to_sync("tcp://127.0.0.1:0"))
        # a binder left alive dead-locks on the GIL in __del__ at interpreter exit
        self.addCleanup(self.binder.shutdown)

    def test_a_shut_down_socket_raises_on_send_and_receive(self) -> None:
        """send and receive on a connector socket another thread shut down raise SocketStopRequestedError."""
        socket = ymq.ConnectorSocket.connect(self.context, "connector", self.address)
        socket.shutdown()

        with self.assertRaises(ymq.SocketStopRequestedError):
            socket.send_message_sync(ymq.Bytes(b"payload"))
        with self.assertRaises(ymq.SocketStopRequestedError):
            socket.recv_message_sync()

    def test_receive_after_destroy_raises(self) -> None:
        """receive() on a destroyed YMQSyncConnector raises SocketStopRequestedError instead of returning None."""
        connector = YMQSyncConnector(
            context=self.context, identity=b"connector", address=AddressConfig.from_string(self.address)
        )
        connector.destroy()

        with self.assertRaises(ymq.SocketStopRequestedError):
            connector.receive()
