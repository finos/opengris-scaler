import dataclasses
from typing import Optional

from scaler.config import defaults
from scaler.config.config_class import ConfigClass
from scaler.config.constants import NO_LIMIT
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.network_util import resolve_port_zero


@dataclasses.dataclass
class WorkerManagerConfig(ConfigClass):
    scheduler_address: AddressConfig = dataclasses.field(
        metadata=dict(positional=True, required=True, help="scheduler address the worker manager itself connects to")
    )

    worker_manager_id: WorkerManagerID = dataclasses.field(
        metadata=dict(short="-wmi", required=True, help="worker manager ID to identify this manager")
    )

    advertised_scheduler_address: Optional[AddressConfig] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-asa",
            help=(
                "scheduler address forwarded to spawned workers; defaults to scheduler_address if not set. "
                "Use this when the manager and workers are on different networks (e.g. NAT/EC2 setups) "
                "and the manager's local address is not reachable from remote workers."
            ),
        ),
    )

    object_storage_address: Optional[AddressConfig] = dataclasses.field(
        default=None,
        metadata=dict(short="-osa", help="specify the object storage server address, e.g.: tcp://localhost:2346"),
    )

    max_task_concurrency: int = dataclasses.field(
        default=defaults.DEFAULT_MAX_TASK_CONCURRENCY,
        metadata=dict(short="-mtc", help="maximum number of workers that can be started, -1 means no limit"),
    )

    scale_down_cooldown_seconds: float = dataclasses.field(
        default=defaults.DEFAULT_WORKER_MANAGER_SCALE_DOWN_COOLDOWN_SECONDS,
        metadata=dict(
            short="-sdc",
            help=(
                "minimum number of seconds a scale-down must be requested for before it is honored, "
                "to avoid flapping under intermittent load. 0 disables the cooldown."
            ),
        ),
    )

    drain_timeout_seconds: int = dataclasses.field(
        default=defaults.DEFAULT_WORKER_MANAGER_DRAIN_TIMEOUT_SECONDS,
        metadata=dict(
            short="-drt",
            help=(
                "seconds a unit may take to finish its running tasks after it is told to drain, before the "
                "worker manager destroys it by force. 0 ends a drain at once, "
                "-1 lets a drain run until the running tasks finish"
            ),
        ),
    )

    unit_timeout_seconds: int = dataclasses.field(
        default=defaults.DEFAULT_WORKER_MANAGER_UNIT_TIMEOUT_SECONDS,
        metadata=dict(
            short="-uts",
            help=(
                "seconds a unit may go without a heartbeat before the worker manager counts it as lost, "
                "destroys it by force, and replaces it. "
                "Also how long a worker manager keeps its units while its parent answers no heartbeat"
            ),
        ),
    )

    children_address: Optional[AddressConfig] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-ca",
            help=(
                "address this worker manager binds for its units to dial. "
                "Defaults to 127.0.0.1 on port 0. On port 0, the units dial the port the OS picked. "
                "A worker manager whose units are remote resources "
                "(EC2 instances, ECS tasks, OCI container instances, EKS pods) "
                "needs an address those resources can reach."
            ),
        ),
    )

    otel_endpoint: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-oe",
            help=(
                "OTLP/HTTP endpoint this worker manager exports telemetry to, in place of OTEL_EXPORTER_OTLP_ENDPOINT; "
                "its workers use it too, unless otel_advertised_endpoint is set"
            ),
        ),
    )

    otel_relay: bool = dataclasses.field(
        default=True,
        metadata=dict(
            short="-or",
            help=(
                "relay the telemetry of this worker manager, its workers, and their processors up to the scheduler, "
                "when they have no OTLP endpoint of their own and the scheduler has one; false exports nothing instead"
            ),
        ),
    )

    otel_advertised_endpoint: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-oae",
            help=(
                "OTLP/HTTP endpoint the workers and processors this worker manager starts export telemetry to, local "
                "or in cloud units, in place of the worker manager's own; e.g. the collector's address seen through NAT"
            ),
        ),
    )

    @property
    def effective_advertised_scheduler_address(self) -> AddressConfig:
        if self.advertised_scheduler_address is None:
            return self.scheduler_address

        return resolve_port_zero(self.advertised_scheduler_address, self.scheduler_address)

    def __post_init__(self) -> None:
        if not self.worker_manager_id:
            raise ValueError("worker_manager_id cannot be empty.")
        if self.max_task_concurrency != -1 and self.max_task_concurrency < 0:
            raise ValueError("max_task_concurrency must be -1 (no limit) or a non-negative integer.")
        if self.scale_down_cooldown_seconds < 0:
            raise ValueError("scale_down_cooldown_seconds must be a non-negative number.")
        if self.drain_timeout_seconds < NO_LIMIT:
            raise ValueError("drain_timeout_seconds must be -1 (no deadline) or a non-negative number.")
        if self.unit_timeout_seconds <= 0:
            raise ValueError("unit_timeout_seconds must be a positive number.")
