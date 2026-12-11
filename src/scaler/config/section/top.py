import dataclasses

from scaler.config.common.security import SecurityConfig
from scaler.config.config_class import ConfigClass
from scaler.config.types.address import AddressConfig


@dataclasses.dataclass
class TopConfig(ConfigClass):
    monitor_address: AddressConfig = dataclasses.field(
        metadata=dict(positional=True, help="scheduler monitor address to connect to")
    )
    timeout_seconds: float = dataclasses.field(default=5, metadata={"short": "-t", "help": "timeout seconds"})
    security: SecurityConfig = dataclasses.field(default_factory=SecurityConfig)

    def __post_init__(self) -> None:
        if self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a positive number.")
