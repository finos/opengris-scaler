import os
import socket
import threading
import unittest
from unittest import mock

from scaler.config.constants import OTLP_ENDPOINT_ENV
from scaler.protocol.capnp import TelemetryBatch
from scaler.utility.logging.utility import setup_logger
from scaler.utility.telemetry_forwarder import TelemetryForwarder
from tests.utility.utility import logging_test_name

HOST = "127.0.0.1"
REQUEST_BUFFER_BYTES = 65536
NOT_HTTP_REPLY = b"NOT-HTTP\r\n\r\n"
REPLIES_BEFORE_CHECK = 2


class TestTelemetryForwarder(unittest.TestCase):
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def test_an_endpoint_without_a_scheme_fails_at_start(self) -> None:
        with mock.patch.dict(os.environ, {OTLP_ENDPOINT_ENV: "collector:4318"}):
            with self.assertRaisesRegex(ValueError, "http:// or https://"):
                TelemetryForwarder()

    def test_a_collector_that_does_not_speak_http_does_not_stop_forwarding(self) -> None:
        collector = socket.create_server((HOST, 0))
        self.addCleanup(collector.close)
        replied = threading.Semaphore(0)

        def reply_not_http() -> None:
            for _ in range(REPLIES_BEFORE_CHECK):
                connection, _ = collector.accept()
                with connection:
                    connection.recv(REQUEST_BUFFER_BYTES)
                    connection.sendall(NOT_HTTP_REPLY)
                replied.release()

        threading.Thread(target=reply_not_http, daemon=True).start()

        port = collector.getsockname()[1]
        with mock.patch.dict(os.environ, {OTLP_ENDPOINT_ENV: f"http://{HOST}:{port}"}):
            forwarder = TelemetryForwarder()
        self.addCleanup(forwarder.stop)

        for _ in range(REPLIES_BEFORE_CHECK):
            forwarder.forward(TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=b"spans"))
        for _ in range(REPLIES_BEFORE_CHECK):
            self.assertTrue(replied.acquire(timeout=5))

        # the second batch reaching the collector shows the thread outlived the first bad reply
        assert forwarder._thread is not None
        self.assertTrue(forwarder._thread.is_alive())
