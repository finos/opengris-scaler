import collections.abc
import dataclasses
import re
from typing import AbstractSet, Self

from scaler.config.mixins import ConfigType


def validate_capabilities(capabilities: AbstractSet[str]) -> None:
    _require_set(capabilities)
    _validate_names(capabilities)


def capabilities_to_list(capabilities: AbstractSet[str]) -> list[str]:
    return sorted(capabilities)


@dataclasses.dataclass(frozen=True)
class CapabilitiesConfig(ConfigType):
    """An immutable snapshot of capability names."""

    capabilities: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not isinstance(self.capabilities, frozenset):
            raise TypeError("Capabilities must be a frozenset of names")
        _validate_names(self.capabilities)

    @classmethod
    def from_set(cls, capabilities: AbstractSet[str]) -> Self:
        _require_set(capabilities)
        return cls(frozenset(capabilities))

    @classmethod
    def from_string(cls, value: str) -> Self:
        return cls.from_set({name.strip() for name in value.split(",")}) if value else cls()

    def __str__(self) -> str:
        return ",".join(sorted(self.capabilities))


def _require_set(capabilities: AbstractSet[str]) -> None:
    if not isinstance(capabilities, collections.abc.Set):
        raise TypeError("Capabilities must be a set of names")


def _validate_names(capabilities: AbstractSet[str]) -> None:
    for name in capabilities:
        if not isinstance(name, str):
            raise TypeError("Capability names must be strings")
        if not re.fullmatch(r"[A-Za-z0-9._-]+", name):
            raise ValueError(
                f"Invalid capability name {name!r}. Use one or more letters, digits, dots, underscores or hyphens only."
            )
