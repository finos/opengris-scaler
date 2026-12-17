import dataclasses
from typing import Dict, List, Self

from scaler.config.mixins import ConfigType


@dataclasses.dataclass
class WorkerNames(ConfigType):
    """Parses a comma-separated string of worker names into a list."""

    names: List[str] = dataclasses.field(default_factory=list)

    @classmethod
    def from_string(cls, value: str) -> Self:
        if not value:
            return cls([])
        names = [name.strip() for name in value.split(",")]
        return cls(names)

    def __str__(self) -> str:
        if self.names:
            return ",".join(self.names)
        return "<empty>"

    def __len__(self) -> int:
        return len(self.names)


def parse_capabilities(value: str) -> Dict[str, int]:
    """Parse a capability string such as "linux,cpu=4" into a dict.

    A bare name is a flag capability and gets the value -1, so "linux" and "linux=-1" are the same capability.
    An empty string has no capabilities.
    """
    capabilities: Dict[str, int] = {}
    if not value:
        return capabilities
    for item in value.split(","):
        name, separator, capability_value = item.partition("=")
        name = name.strip()
        if name == "":
            raise ValueError(f"Invalid capability '{item}': capability name cannot be an empty string.")
        if separator == "":
            capabilities[name] = -1
        else:
            try:
                capabilities[name] = int(capability_value)
            except ValueError:
                raise ValueError(
                    f"Invalid capability value for '{name}'. Expected an integer, but got '{capability_value}'."
                )
    return capabilities


def format_capabilities(capabilities: Dict[str, int]) -> str:
    """Format capabilities as a string that `parse_capabilities` reads back, such as "linux,cpu=4".

    A flag capability (value -1) is written as a bare name. No capabilities give an empty string.
    """
    return ",".join(name if value == -1 else f"{name}={value}" for name, value in capabilities.items())


@dataclasses.dataclass
class WorkerCapabilities(ConfigType):
    """Parses a string of worker capabilities."""

    capabilities: Dict[str, int] = dataclasses.field(default_factory=dict)

    @classmethod
    def from_string(cls, value: str) -> Self:
        return cls(parse_capabilities(value))

    def __str__(self) -> str:
        return format_capabilities(self.capabilities)
