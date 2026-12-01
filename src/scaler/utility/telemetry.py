"""OpenTelemetry setup for Scaler processes.

Instrumentation calls the OpenTelemetry API everywhere; the API is a no-op until `configure_telemetry` installs the SDK.
"""

import contextlib
import dataclasses
import enum
import logging
import os
import socket
import uuid
from typing import Any, Awaitable, Dict, Generator, List, Optional, Tuple

from opentelemetry import propagate
from opentelemetry.context import Context, attach, detach

from scaler.about import __version__
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import (
    BAGGAGE_ENV,
    BAGGAGE_HEADER,
    OTEL_ENVIRONMENT_PREFIX,
    OTLP_ENDPOINT_ENV,
    RELAY_SEND_INTERVAL_SECONDS,
    SDK_DISABLED_ENV,
    TRACEPARENT_ENV,
    TRACEPARENT_HEADER,
    TRACESTATE_ENV,
    TRACESTATE_HEADER,
)
from scaler.io.mixins import AsyncConnector
from scaler.protocol.capnp import TraceContext
from scaler.utility.event_loop import create_async_loop_routine
from scaler.utility.logging.utility import LoggingLevel
from scaler.utility.semantic_conventions import (
    HOST_NAME_ATTRIBUTE,
    SERVICE_NAMESPACE,
    UNIT_ID_ATTRIBUTE,
    WORKER_MANAGER_ID_ATTRIBUTE,
)
from scaler.utility.telemetry_relay import TelemetryRelayBuffer, TelemetryRelaySender

logger = logging.getLogger(__name__)

# OpenTelemetry's environment variable carrier: a process started inside a trace finds its parent here
HEADER_TO_ENVIRONMENT = {
    TRACEPARENT_HEADER: TRACEPARENT_ENV,
    TRACESTATE_HEADER: TRACESTATE_ENV,
    BAGGAGE_HEADER: BAGGAGE_ENV,
}


# the installed SDK (telemetry_sdk.InstalledSDK), set once per process; `None` while telemetry is off
_installed_sdk: Optional[Any] = None

# where a relaying process's exporters put their requests, for the process to send to its parent
_relay_buffer: Optional[TelemetryRelayBuffer] = None


class ServiceName(enum.Enum):
    SCHEDULER = "scaler-scheduler"
    WORKER = "scaler-worker"
    PROCESSOR = "scaler-processor"
    WORKER_MANAGER = "scaler-worker-manager"
    OBJECT_STORAGE = "scaler-object-storage"


@dataclasses.dataclass(frozen=True)
class TelemetryService:
    """What a process reports itself as: the service name and the resource attributes that identify it."""

    name: ServiceName
    attributes: Dict[str, str] = dataclasses.field(default_factory=dict)
    relay: bool = False  # the parent forwards, so without an endpoint of its own the process relays to it
    # replaces OTEL_EXPORTER_OTLP_ENDPOINT for this process, and so for the processes it starts
    otlp_endpoint: Optional[str] = None


# a process with no endpoint of its own, kept until its parent says whether it forwards: see relay_to_parent()
_deferred_service: Optional[Tuple[TelemetryService, str]] = None


def resource_attributes(service: TelemetryService) -> Dict[str, str]:
    """What every Scaler process reports itself as; the SDK adds the process ID."""
    return {
        "service.name": service.name.value,
        "service.namespace": SERVICE_NAMESPACE,
        "service.version": __version__,
        "service.instance.id": uuid.uuid4().hex,
        HOST_NAME_ATTRIBUTE: socket.gethostname(),
        **service.attributes,
    }


def object_storage_telemetry(otlp_endpoint: Optional[str]) -> Optional[Tuple[Dict[str, str], bool]]:
    """The object storage server's resource attributes, and whether it exports directly; `None` exports nothing.

    Without an endpoint, the server relays once the scheduler first pulls its telemetry, which only an exporting
    scheduler does. The server's C++ SDK reads every other setting from `OTEL_*` variables.
    """
    if otlp_endpoint is not None:
        os.environ[OTLP_ENDPOINT_ENV] = otlp_endpoint
    if os.environ.get(SDK_DISABLED_ENV, "").lower() == "true":
        return None
    return resource_attributes(TelemetryService(ServiceName.OBJECT_STORAGE)), is_export_configured()


def worker_manager_service(worker_manager_config: WorkerManagerConfig, unit_id: Optional[str]) -> TelemetryService:
    attributes = {WORKER_MANAGER_ID_ATTRIBUTE: str(worker_manager_config.worker_manager_id)}
    if unit_id is not None:
        attributes[UNIT_ID_ATTRIBUTE] = unit_id
    return TelemetryService(ServiceName.WORKER_MANAGER, attributes, otlp_endpoint=worker_manager_config.otlp_endpoint)


def empty_trace_context() -> TraceContext:
    """A trace context with no span; a locally built message reads every field it sets, so all three are set."""
    return TraceContext(traceparent="", tracestate="", baggage="")


def _carrier_to_trace_context(carrier: Dict[str, str]) -> TraceContext:
    return TraceContext(
        traceparent=carrier.get(TRACEPARENT_HEADER, ""),
        tracestate=carrier.get(TRACESTATE_HEADER, ""),
        baggage=carrier.get(BAGGAGE_HEADER, ""),
    )


def inject_trace_context(context: Optional[Context] = None) -> TraceContext:
    """The W3C headers of `context`, or of the current context, all empty when there is nothing to carry."""
    carrier: Dict[str, str] = {}
    propagate.inject(carrier, context=context)
    return _carrier_to_trace_context(carrier)


def trace_context_field(context: Optional[Context] = None) -> Dict[str, TraceContext]:
    """The `traceContext` field of an outgoing message: none when there is nothing to carry, which costs nothing."""
    carrier: Dict[str, str] = {}
    propagate.inject(carrier, context=context)
    return {"traceContext": _carrier_to_trace_context(carrier)} if carrier else {}


def extract_trace_context(trace_context: TraceContext) -> Context:
    """The context a `TraceContext` carries; a message sent without one decodes to all three headers empty."""
    headers = {
        TRACEPARENT_HEADER: trace_context.traceparent,
        TRACESTATE_HEADER: trace_context.tracestate,
        BAGGAGE_HEADER: trace_context.baggage,
    }
    return propagate.extract({header: value for header, value in headers.items() if value})


@contextlib.contextmanager
def attached(context: Context) -> Generator[None, None, None]:
    """Make `context` current inside the block, so the log records and spans there belong to its trace."""
    token = attach(context)
    try:
        yield
    finally:
        detach(token)


def otel_environment() -> Dict[str, str]:
    """This process's OpenTelemetry settings, for a process it starts elsewhere to export the same way."""
    return {name: value for name, value in os.environ.items() if name.startswith(OTEL_ENVIRONMENT_PREFIX)}


def trace_context_environment() -> Dict[str, str]:
    """The current trace context as environment variables, for a process started elsewhere to join the trace."""
    carrier: Dict[str, str] = {}
    propagate.inject(carrier)
    return {
        HEADER_TO_ENVIRONMENT[header]: value for header, value in carrier.items() if header in HEADER_TO_ENVIRONMENT
    }


def process_start_context() -> Context:
    """The trace context this process was started inside, from its environment; empty when it was not."""
    carrier = {header: os.environ[name] for header, name in HEADER_TO_ENVIRONMENT.items() if os.environ.get(name)}
    return propagate.extract(carrier)


def is_export_configured() -> bool:
    """True when this process exports telemetry directly to a collector."""
    if os.environ.get(SDK_DISABLED_ENV, "").lower() == "true":
        return False
    return bool(os.environ.get(OTLP_ENDPOINT_ENV))


def configure_telemetry(service: TelemetryService, logging_level: str) -> None:
    """Install the SDK for traces, metrics, and the `scaler` logger, when the process exports or relays.

    An endpoint of its own wins: the process exports over OTLP/HTTP. Without one, a process whose parent forwards
    (`service.relay`) relays into a buffer it sends to its parent, and any other process waits for relay_to_parent().
    Safe to call again after logging is reconfigured: the SDK is installed once, the log handler is re-attached. The
    SDK reads every other setting (sampler, headers, intervals) from `OTEL_*` variables.
    """
    global _deferred_service

    if service.otlp_endpoint is not None:
        os.environ[OTLP_ENDPOINT_ENV] = service.otlp_endpoint

    if is_export_configured():
        _install(dataclasses.replace(service, relay=False), logging_level)
    elif service.relay:
        _install(service, logging_level)
    else:
        _deferred_service = (service, logging_level)


def relay_to_parent() -> None:
    """Relay this process's telemetry to its parent, which forwards it; a no-op for a process that already exports."""
    if _installed_sdk is not None or _deferred_service is None:
        return
    service, logging_level = _deferred_service
    _install(dataclasses.replace(service, relay=True), logging_level)


def accepts_relayed_telemetry() -> bool:
    """True when this process exports, directly or by relaying, so the processes it supervises may relay to it."""
    return _installed_sdk is not None


def _install(service: TelemetryService, logging_level: str) -> None:
    global _installed_sdk, _relay_buffer

    try:
        from scaler.utility import telemetry_sdk
    except ImportError as e:
        if service.relay:
            # relaying is the default, not something this process was told to do: carry on without telemetry
            logger.warning("not relaying telemetry: the OpenTelemetry SDK is missing, install opengris-scaler[otel]")
            return
        raise ImportError(
            "telemetry is configured but the OpenTelemetry SDK is missing: install opengris-scaler[otel]"
        ) from e

    if _installed_sdk is None:
        _relay_buffer = TelemetryRelayBuffer() if service.relay else None
        _installed_sdk = telemetry_sdk.install_sdk(resource_attributes(service), _relay_buffer)
        if service.name == ServiceName.WORKER_MANAGER:
            telemetry_sdk.instrument_aws_api_calls()
        destination = "its parent" if service.relay else repr(os.environ[OTLP_ENDPOINT_ENV])
        logger.info(f"exporting telemetry as {service.name.value!r} to {destination}")

    telemetry_sdk.attach_log_handler(_installed_sdk.logger_provider, LoggingLevel[logging_level].value)


def relay_buffer() -> Optional[TelemetryRelayBuffer]:
    """The buffer this process relays to its parent through, `None` when it does not relay."""
    return _relay_buffer


def relay_routines(connector: AsyncConnector) -> List[Awaitable[None]]:
    """The loop that sends this process's buffered telemetry over `connector`, none when the process does not relay."""
    if _relay_buffer is None:
        return []
    sender = TelemetryRelaySender(_relay_buffer, connector)
    return [create_async_loop_routine(sender.routine, RELAY_SEND_INTERVAL_SECONDS)]


async def send_remaining_telemetry(connector: Optional[AsyncConnector]) -> None:
    """Flush and send what a relaying process still buffers, before its connector closes on exit."""
    if _relay_buffer is None or connector is None:
        return
    flush_telemetry()
    for batch in _relay_buffer.drain():
        await connector.send(batch, detached=True)


def flush_telemetry() -> None:
    """Hand every finished span, metric, and log record to the exporters, before a process may be killed."""
    if _installed_sdk is not None:
        _installed_sdk.flush()
