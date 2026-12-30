import argparse
import dataclasses
from typing import Optional

from scaler.config import defaults
from scaler.config.common.logging import LoggingConfig
from scaler.config.common.policy import AllocationUnion, EvenLoadAllocationConfig, ScalingUnion, VanillaScalingConfig
from scaler.config.common.security import SecurityConfig
from scaler.config.config_class import ConfigClass
from scaler.config.types.address import AddressConfig
from scaler.utility.event_loop import EventLoopType


@dataclasses.dataclass
class SchedulerConfig(ConfigClass):
    bind_address: AddressConfig = dataclasses.field(
        metadata=dict(positional=True, required=True, help="scheduler address to bind to, e.g.: `tcp://0.0.0.0:6378`")
    )
    object_storage_address: AddressConfig = dataclasses.field(
        metadata=dict(
            short="-osa",
            required=True,
            help="specify the object storage server address for scheduler to connect to, e.g.: tcp://127.0.0.1:6379",
        )
    )
    advertised_object_storage_address: Optional[AddressConfig] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-aosa",
            help=(
                "advertised object storage address forwarded to clients/workers; defaults to object_storage_address. "
                "Use this when scheduler is local/private but clients/workers connect via public IP/port."
            ),
        ),
    )
    monitor_address: Optional[AddressConfig] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-ma",
            help="monitor address to bind; defaults to the scheduler port + 2, e.g. tcp://localhost:2347 for "
            "tcp://localhost:2345, or port 0 when the scheduler binds port 0",
        ),
    )
    status_report_interval_seconds: int = dataclasses.field(
        default=defaults.STATUS_REPORT_INTERVAL_SECONDS,
        metadata=dict(
            short="-sri",
            help="number of seconds between scheduler status reports to the monitors (scaler_top / scaler_gui). "
            "Each report serializes every worker and processor, so raise this to cut monitoring overhead when "
            "running thousands of workers or tasks.",
        ),
    )
    object_report_limit: int = dataclasses.field(
        default=defaults.OBJECT_REPORT_LIMIT,
        metadata=dict(
            short="-orl",
            help="how many of the biggest objects each status report carries, which is how many the web GUI "
            "can page through. They are taken by size class, so the smallest size in the list is reached "
            "part way. Each one costs the report about 240 bytes.",
        ),
    )
    protected: bool = dataclasses.field(
        default=True,
        metadata=dict(
            short="-p",
            action=argparse.BooleanOptionalAction,
            help="protect the scheduler and the workers from being shut down by a client",
        ),
    )
    client_timeout_seconds: int = dataclasses.field(
        default=defaults.DEFAULT_CLIENT_TIMEOUT_SECONDS,
        metadata=dict(short="-ct", help="discard client when timeout seconds reached"),
    )
    worker_timeout_seconds: int = dataclasses.field(
        default=defaults.DEFAULT_WORKER_TIMEOUT_SECONDS,
        metadata=dict(short="-wt", help="discard worker when timeout seconds reached"),
    )
    load_balance_interval_seconds: int = dataclasses.field(
        default=defaults.DEFAULT_LOAD_BALANCE_INTERVAL_SECONDS,
        metadata=dict(
            short="-ls",
            help="number of seconds between load balance operations in scheduler; a negative value disables it",
        ),
    )
    load_balance_trigger_times: int = dataclasses.field(
        default=defaults.DEFAULT_LOAD_BALANCE_TRIGGER_TIMES,
        metadata=dict(
            short="-lbt",
            help="exact number of repeated load balance advices when trigger load balance operation in scheduler",
        ),
    )
    event_loop: str = dataclasses.field(
        default="builtin",
        metadata=dict(short="-el", choices=EventLoopType.allowed_types(), help="select the event loop type"),
    )

    io_threads: int = dataclasses.field(
        default=defaults.DEFAULT_IO_THREADS,
        metadata=dict(short="-it", help="set the number of io threads for io backend"),
    )
    otel_endpoint: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-oe",
            help=(
                "OTLP/HTTP endpoint the scheduler exports telemetry to, and forwards relayed telemetry to, in place of "
                "OTEL_EXPORTER_OTLP_ENDPOINT"
            ),
        ),
    )
    logging_config: LoggingConfig = dataclasses.field(default_factory=LoggingConfig)

    allocation: AllocationUnion = dataclasses.field(
        default_factory=EvenLoadAllocationConfig,
        metadata=dict(discriminator="policy", help=f"allocation policy (default: {EvenLoadAllocationConfig._tag})"),
    )
    scaling: ScalingUnion = dataclasses.field(
        default_factory=VanillaScalingConfig,
        metadata=dict(
            discriminator="policy",
            help=f"scaling policy (default: {VanillaScalingConfig._tag}). Waterfall requires managers in TOML.",
        ),
    )

    security: SecurityConfig = dataclasses.field(default_factory=SecurityConfig)

    def __post_init__(self) -> None:
        if self.client_timeout_seconds <= 0 or self.worker_timeout_seconds <= 0:
            raise ValueError("All timeout second values must be positive.")
        # A negative load_balance_interval_seconds disables load balancing (create_async_loop_routine treats a
        # negative interval as "off"); zero would busy-loop the balancer, so only zero is rejected.
        if self.load_balance_interval_seconds == 0:
            raise ValueError(
                "load_balance_interval_seconds must be non-zero (use a negative value to disable balancing)."
            )
        if self.load_balance_trigger_times <= 0:
            raise ValueError("load_balance_trigger_times must be a positive integer.")
        if self.status_report_interval_seconds <= 0:
            raise ValueError("status_report_interval_seconds must be positive.")
