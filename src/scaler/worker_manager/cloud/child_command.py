import os
import re
from typing import Dict, Optional

from scaler.config.common.cloud_children import CloudChildrenConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import (
    OTLP_ENDPOINT_ENV,
    OTLP_EXPORTER_ENV_PREFIX,
    OTLP_HEADERS_ENV,
    WORKER_MANAGER_UNIT_CONTROLLER_INTERVAL_SECONDS,
)
from scaler.config.types.address import AddressConfig
from scaler.utility.network_util import resolve_port_zero
from scaler.utility.telemetry import is_export_configured, otel_environment, trace_context_environment
from scaler.worker_manager.local_process import LOCAL_PROCESS_STOP_TIMEOUT_SECONDS

# a requirement line that installs opengris-scaler with extras, e.g. "opengris-scaler[otel,aws]>=2.9"
SCALER_REQUIREMENT_EXTRAS = re.compile(r"^\s*opengris[-_.]scaler\s*\[([^\]]*)\]", re.IGNORECASE)
TELEMETRY_EXTRAS = frozenset({"otel", "all"})

# kept by a unit exporting to advertised_otlp_endpoint: per-signal endpoints override it, certificates are local files
UNIT_EXPORTER_SETTINGS = frozenset(
    {OTLP_HEADERS_ENV, "OTEL_EXPORTER_OTLP_TIMEOUT", "OTEL_EXPORTER_OTLP_COMPRESSION", "OTEL_EXPORTER_OTLP_PROTOCOL"}
)

# past its drain deadline, the parent waits for the child to notice the same deadline and stop each worker by force
CHILD_DRAIN_TIMEOUT_MARGIN_SECONDS = (
    WORKER_MANAGER_UNIT_CONTROLLER_INTERVAL_SECONDS + LOCAL_PROCESS_STOP_TIMEOUT_SECONDS
)


def load_requirements_content(requirements_txt: str) -> str:
    """Return requirements file content, reading from disk if requirements_txt is a file path."""
    if os.path.isfile(requirements_txt):
        with open(requirements_txt) as f:
            return f.read()
    return requirements_txt


def format_capabilities(capabilities: Dict[str, int]) -> str:
    """
    Reverse of `parse_capabilities`: convert a capabilities dict into a
    comma-separated capability string (e.g. "linux,cpu=4").
    Values equal to -1 are emitted as flag-style entries (no `=value`).
    """
    parts = []
    for name, value in capabilities.items():
        if value == -1:
            parts.append(name)
        else:
            parts.append(f"{name}={value}")
    return ",".join(parts)


def child_link_arguments(
    children_address: AddressConfig,
    cloud_children_config: CloudChildrenConfig,
    unit_id: str,
    task_concurrency: int,
    drain_timeout_seconds: int,
) -> str:
    """The command line arguments that make a child native manager serve this manager as unit `unit_id`.

    `children_address` is the address this manager bound; an advertised address naming port 0 takes its port.
    """
    advertised_address = cloud_children_config.advertised_children_address
    parent_address = (
        children_address if advertised_address is None else resolve_port_zero(advertised_address, children_address)
    )
    return (
        f"--parent-address {parent_address} "
        f"--unit-id {unit_id} "
        f"--max-task-concurrency {task_concurrency} "
        f"--drain-timeout-seconds {drain_timeout_seconds}"
    )


def unit_environment(worker_manager_config: WorkerManagerConfig) -> Dict[str, str]:
    """The environment a unit starts with: this manager's OpenTelemetry settings, and the trace of the unit create
    starting it, so the unit's manager and workers sample, batch, and describe telemetry the same way.

    A unit relays to this manager and gets none of its OTEL_EXPORTER_OTLP_ settings, unless advertised_otlp_endpoint
    makes it export: then it exports there with UNIT_EXPORTER_SETTINGS."""
    environment = {**otel_environment(), **trace_context_environment()}
    exporter_names = [name for name in environment if name.startswith(OTLP_EXPORTER_ENV_PREFIX)]
    exporter_settings = {name: environment.pop(name) for name in exporter_names}
    if worker_manager_config.advertised_otlp_endpoint is None:
        return environment

    environment.update({name: value for name, value in exporter_settings.items() if name in UNIT_EXPORTER_SETTINGS})
    environment[OTLP_ENDPOINT_ENV] = worker_manager_config.advertised_otlp_endpoint
    return environment


def check_unit_requirements_support_telemetry(
    requirements_content: Optional[str], worker_manager_config: WorkerManagerConfig
) -> None:
    """Fail at start when units would export telemetry but their requirements leave out the OpenTelemetry SDK.

    A unit given an endpoint without the SDK exits at start, and one that relays loses its telemetry."""
    # a unit relays to this manager, which forwards when it exports; whether the scheduler forwards is not known yet
    units_export = worker_manager_config.advertised_otlp_endpoint is not None or (
        worker_manager_config.telemetry_relay and is_export_configured()
    )
    if requirements_content is None or not units_export:
        return

    for line in requirements_content.splitlines():
        match = SCALER_REQUIREMENT_EXTRAS.match(line)
        if match is None:
            continue
        extras = {extra.strip().lower() for extra in match.group(1).split(",")}
        if extras & TELEMETRY_EXTRAS:
            return

    raise ValueError(
        "units export telemetry (--advertised-otlp-endpoint is set, "
        "or they relay to this worker manager, which exports), "
        "but their requirements install opengris-scaler without the otel extra: "
        "require opengris-scaler[otel]"
    )
