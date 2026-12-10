import os
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, List, Tuple
from unittest import mock

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from typing_extensions import override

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
QUEUED_TRACE_BATCHES = 5
WAIT_SECONDS = 5


class TestTelemetryForwarder(unittest.TestCase):
    @override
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

        # one at a time, so the forwarder cannot join them into one POST
        for _ in range(REPLIES_BEFORE_CHECK):
            forwarder.forward(TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=b"spans"))
            self.assertTrue(replied.acquire(timeout=WAIT_SECONDS))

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

    def test_batches_the_thread_took_but_has_not_sent_count_as_unsent_at_stop(self) -> None:
        """A batch the thread took from the queue and is still posting at stop is lost, so it counts as unsent."""
        posting = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def hang(forwarder: TelemetryForwarder, url: str, payload: bytes) -> None:
            posting.set()
            release.wait(WAIT_SECONDS)

        with (
            mock.patch.dict(os.environ, {OTLP_ENDPOINT_ENV: f"http://{HOST}:1"}),
            mock.patch("scaler.utility.telemetry_forwarder.FORWARD_TIMEOUT_SECONDS", SHORT_FORWARD_TIMEOUT_SECONDS),
            mock.patch("scaler.utility.telemetry_forwarder.FORWARD_QUEUE_CAPACITY", SMALL_QUEUE_CAPACITY),
            mock.patch.object(TelemetryForwarder, "_TelemetryForwarder__post", hang),
        ):
            forwarder = TelemetryForwarder()
            batch = TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=b"spans")
            forwarder.forward(batch)
            self.assertTrue(posting.wait(WAIT_SECONDS))  # the thread holds the first batch in its POST
            for _ in range(SMALL_QUEUE_CAPACITY - 1):
                forwarder.forward(batch)

            with self.assertLogs("scaler.utility.telemetry_forwarder", "WARNING") as logs:
                forwarder.stop()

        self.assertTrue(any(f"{SMALL_QUEUE_CAPACITY} unsent at stop" in line for line in logs.output), logs.output)

    def test_batches_queued_behind_a_post_go_out_as_one_post_per_signal(self) -> None:
        """A busy cluster sends a batch per task; the forwarder joins the queued ones so one POST carries them all."""
        posts: List[Tuple[str, bytes]] = []
        first_post_held = threading.Event()
        release_first_post = threading.Event()

        class Collector(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                posts.append((self.path, self.rfile.read(int(self.headers["Content-Length"]))))
                if len(posts) == 1:
                    first_post_held.set()
                    release_first_post.wait(WAIT_SECONDS)
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            @override
            def log_message(self, format: str, *args: Any) -> None:
                pass

        collector = ThreadingHTTPServer((HOST, 0), Collector)
        threading.Thread(target=collector.serve_forever, daemon=True).start()
        self.addCleanup(collector.server_close)
        self.addCleanup(collector.shutdown)

        with mock.patch.dict(os.environ, {OTLP_ENDPOINT_ENV: f"http://{HOST}:{collector.server_port}"}):
            forwarder = TelemetryForwarder()
        self.addCleanup(forwarder.stop)

        def trace_batch(batch_i: int) -> TelemetryBatch:
            request = ExportTraceServiceRequest()
            request.resource_spans.add().schema_url = str(batch_i)
            return TelemetryBatch(signal=TelemetryBatch.Signal.traces, payload=request.SerializeToString())

        forwarder.forward(trace_batch(0))
        self.assertTrue(first_post_held.wait(WAIT_SECONDS))
        for batch_i in range(1, QUEUED_TRACE_BATCHES + 1):
            forwarder.forward(trace_batch(batch_i))
        forwarder.forward(TelemetryBatch(signal=TelemetryBatch.Signal.metrics, payload=b""))
        release_first_post.set()
        forwarder.stop()

        self.assertEqual(sorted(path for path, _ in posts), ["/v1/metrics", "/v1/traces", "/v1/traces"])
        merged = ExportTraceServiceRequest.FromString(posts[1][1] if posts[1][0] == "/v1/traces" else posts[2][1])
        self.assertEqual(
            [resource.schema_url for resource in merged.resource_spans],
            [str(batch_i) for batch_i in range(1, QUEUED_TRACE_BATCHES + 1)],
        )
