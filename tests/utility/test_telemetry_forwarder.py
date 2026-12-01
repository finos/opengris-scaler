import os
import socket
import threading
import time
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
SHORT_FORWARD_TIMEOUT_SECONDS = 0.5
SMALL_QUEUE_CAPACITY = 4
# stop() joins for one forward timeout; more than that means it waited on the full queue too
STOP_DEADLINE_SECONDS = SHORT_FORWARD_TIMEOUT_SECONDS * 1.5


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

    def test_stop_on_a_full_queue_returns_within_one_forward_timeout_and_reports_unsent_batches(self) -> None:
        """A collector that never answers keeps the queue full; stop() does not wait for room, and logs what is lost."""
        collector = socket.create_server((HOST, 0))
        self.addCleanup(collector.close)
        port = collector.getsockname()[1]

        with (
            mock.patch.dict(os.environ, {OTLP_ENDPOINT_ENV: f"http://{HOST}:{port}"}),
            mock.patch("scaler.utility.telemetry_forwarder.FORWARD_TIMEOUT_SECONDS", SHORT_FORWARD_TIMEOUT_SECONDS),
            mock.patch("scaler.utility.telemetry_forwarder.FORWARD_QUEUE_CAPACITY", SMALL_QUEUE_CAPACITY),
        ):
            forwarder = TelemetryForwarder()
            batch = TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=b"spans")
            forwarder.forward(batch)
            connection, _ = collector.accept()  # the thread is now inside its first POST, waiting for a reply
            self.addCleanup(connection.close)
            for _ in range(SMALL_QUEUE_CAPACITY):
                forwarder.forward(batch)

            with self.assertLogs("scaler.utility.telemetry_forwarder", "WARNING") as logs:
                start = time.monotonic()
                forwarder.stop()
                elapsed = time.monotonic() - start

        self.assertLess(elapsed, STOP_DEADLINE_SECONDS)
        self.assertTrue(any("unsent at stop" in line for line in logs.output), logs.output)
