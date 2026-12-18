import dataclasses
from typing import Optional

from scaler.config.common.logging import LoggingConfig
from scaler.config.common.security import SecurityConfig
from scaler.config.config_class import ConfigClass
from scaler.config.types.address import AddressConfig


@dataclasses.dataclass
class ObjectStorageServerConfig(ConfigClass):
    bind_address: AddressConfig = dataclasses.field(
        metadata=dict(
            positional=True, help="specify the object storage server address to listen to, e.g. tcp://localhost:2345."
        )
    )
    identity: str = dataclasses.field(default="ObjectStorageServer")
    logging_config: LoggingConfig = dataclasses.field(default_factory=LoggingConfig)
    security: SecurityConfig = dataclasses.field(default_factory=SecurityConfig)
    otlp_endpoint: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            short="-oe",
            help=(
                "OTLP/HTTP endpoint the object storage server exports telemetry to, in place of "
                "OTEL_EXPORTER_OTLP_ENDPOINT; without one, it relays through the scheduler"
            ),
        ),
    )
