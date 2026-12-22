import collections.abc
import dataclasses
from typing import Self

from scaler.config.mixins import ConfigType
from scaler.utility.capability import Capabilities, FrozenCapabilities, validate_capabilities


@dataclasses.dataclass(frozen=True)
class CapabilitiesConfig(ConfigType):
    """An immutable snapshot of capability names."""

    capabilities: FrozenCapabilities = frozenset()

    def __post_init__(self) -> None:
        if not isinstance(self.capabilities, frozenset):
            raise TypeError("Capabilities must be a frozenset of names")
        validate_capabilities(self.capabilities)

    @classmethod
    def from_set(cls, capabilities: Capabilities) -> Self:
        if not isinstance(capabilities, collections.abc.Set):
            raise TypeError("Capabilities must be a set of names")
        return cls(frozenset(capabilities))

    @classmethod
    def from_string(cls, value: str) -> Self:
        return cls.from_set({name.strip() for name in value.split(",")}) if value else cls()

    def __str__(self) -> str:
        return ",".join(sorted(self.capabilities))
