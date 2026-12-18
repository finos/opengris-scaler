"""Forwards relayed OTLP export requests to the collector from a thread, so a slow collector never blocks the loop."""

import http.client
import logging
import os
import queue
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Dict, List, Optional, Tuple

from opentelemetry.util.re import parse_env_headers

from scaler.config.constants import (
    FORWARD_MERGE_BYTES,
    FORWARD_QUEUE_CAPACITY,
    FORWARD_TIMEOUT_SECONDS,
    OTLP_ENDPOINT_ENV,
    OTLP_HEADERS_ENV,
)
from scaler.protocol.capnp import TelemetryBatch
from scaler.utility.telemetry import is_export_configured

logger = logging.getLogger(__name__)


OTLP_HTTP_SCHEMES = frozenset({"http", "https"})

SIGNAL_PATHS: Dict[TelemetryBatch.Signal, str] = {
    TelemetryBatch.Signal.traces: "/v1/traces",
    TelemetryBatch.Signal.metrics: "/v1/metrics",
    TelemetryBatch.Signal.logs: "/v1/logs",
}


class TelemetryForwarder:
    """POSTs each relayed batch unparsed to the collector's OTLP/HTTP endpoint; a full queue drops and counts."""

    def __init__(self) -> None:
        self._endpoint = os.environ[OTLP_ENDPOINT_ENV].rstrip("/") if is_export_configured() else ""
        if self._endpoint and urllib.parse.urlsplit(self._endpoint).scheme not in OTLP_HTTP_SCHEMES:
            raise ValueError(f"{OTLP_ENDPOINT_ENV}={self._endpoint!r} must start with http:// or https://")
        self._headers = {
            "Content-Type": "application/x-protobuf",
            **parse_env_headers(os.environ.get(OTLP_HEADERS_ENV, ""), liberal=True),
        }

        # a None entry stops the thread
        self._queue: queue.Queue[Optional[Tuple[str, bytes]]] = queue.Queue(maxsize=FORWARD_QUEUE_CAPACITY)
        self._thread: Optional[threading.Thread] = None

        self._dropped = 0
        self._taken = 0  # batches the thread took from the queue and has not posted yet
        self._failing = False
        self._warned_no_endpoint = False

    def forward(self, batch: TelemetryBatch) -> None:
        if not self._endpoint:
            if not self._warned_no_endpoint:
                logger.warning(f"received relayed telemetry, but {OTLP_ENDPOINT_ENV} is not set: dropping it")
                self._warned_no_endpoint = True
            return

        if self._thread is None:
            self._thread = threading.Thread(target=self.__run, name="TelemetryForwarder", daemon=True)
            self._thread.start()

        # copied here, on the event loop: the thread never reads the message the binder received
        url = self._endpoint + SIGNAL_PATHS[TelemetryBatch.Signal(batch.signal)]
        try:
            self._queue.put_nowait((url, bytes(batch.payload)))
        except queue.Full:
            self._dropped += 1
            if self._dropped == 1:
                logger.warning(f"telemetry forward queue is full at {FORWARD_QUEUE_CAPACITY} batches, dropping")

    def stop(self) -> None:
        if self._thread is None:
            return
        try:
            self._queue.put_nowait(None)
            stop_queued = True
        except queue.Full:
            stop_queued = False  # the thread is a daemon that dies at exit, and the join below still bounds the wait
        self._thread.join(FORWARD_TIMEOUT_SECONDS)

        # a thread still running has not reached the queued stop, which is no batch
        unsent = self._queue.qsize() + self._taken - (1 if stop_queued and self._thread.is_alive() else 0)
        if self._dropped or unsent:
            logger.warning(
                f"dropped {self._dropped} relayed telemetry batch(es) on a full forward queue, {unsent} unsent at stop"
            )

    def __run(self) -> None:
        stopping = False
        while not stopping:
            payloads_by_url, stopping = self.__take_queued()
            self._taken = sum(len(payloads) for payloads in payloads_by_url.values())
            # joined OTLP protobuf requests parse as one request holding all their resources
            for url, payloads in payloads_by_url.items():
                self.__post(url, b"".join(payloads))
                self._taken -= len(payloads)

    def __take_queued(self) -> Tuple[Dict[str, List[bytes]], bool]:
        """Wait for a batch, then take what else is queued up to FORWARD_MERGE_BYTES; True once the stop is taken."""
        payloads_by_url: Dict[str, List[bytes]] = {}
        taken_bytes = 0
        entry = self._queue.get()
        while entry is not None:
            url, payload = entry
            payloads_by_url.setdefault(url, []).append(payload)
            taken_bytes += len(payload)
            if taken_bytes >= FORWARD_MERGE_BYTES:
                return payloads_by_url, False
            try:
                entry = self._queue.get_nowait()
            except queue.Empty:
                return payloads_by_url, False
        return payloads_by_url, True

    def __post(self, url: str, payload: bytes) -> None:
        request = urllib.request.Request(url, data=payload, headers=self._headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=FORWARD_TIMEOUT_SECONDS):
                pass
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
            if not self._failing:
                logger.warning(f"cannot forward relayed telemetry to {url!r}: {e}")
                self._failing = True
            return

        if self._failing:
            logger.info(f"forwarding relayed telemetry to {self._endpoint!r} again")
            self._failing = False
